"""Tests for daemon.py — config loading, PidFile, dispatch, socket lifecycle."""

import asyncio
import os
import socket
import sys
import textwrap
from pathlib import Path

import pytest

from suze.management.daemon import (
    Daemon,
    DaemonConfig,
    CoordinatorConfig,
    PidFile,
    _resolve,
    _sd_notify,
    load_config,
)
from suze.management.backends.scheduler import Scheduler
from tests.management.conftest import make_req, TinySource


# ---------------------------------------------------------------------------
# PidFile
# ---------------------------------------------------------------------------


def test_pidfile_acquire_release(tmp_path):
    pf = PidFile(tmp_path / "daemon.pid")
    pf.acquire()
    assert (tmp_path / "daemon.pid").read_text().strip() == str(os.getpid())
    pf.release()


def test_pidfile_double_acquire_raises(tmp_path):
    """A second PidFile on the same path must fail while the first holds it."""
    path = tmp_path / "daemon.pid"
    pf1 = PidFile(path)
    pf1.acquire()
    pf2 = PidFile(path)
    try:
        with pytest.raises(RuntimeError, match="another daemon holds"):
            pf2.acquire()
    finally:
        pf1.release()


# ---------------------------------------------------------------------------
# _sd_notify
# ---------------------------------------------------------------------------


def test_sd_notify_noop_without_env(monkeypatch):
    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    assert _sd_notify("READY=1") is False


def test_sd_notify_sends_dgram(monkeypatch, tmp_path):
    """Real datagram socket; verify bytes arrive."""
    sock_path = tmp_path / "notify.sock"

    server = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    server.bind(str(sock_path))

    try:
        monkeypatch.setenv("NOTIFY_SOCKET", str(sock_path))
        assert _sd_notify("READY=1") is True
        server.settimeout(1.0)
        data = server.recv(1024)
        assert data == b"READY=1"
    finally:
        server.close()


# ---------------------------------------------------------------------------
# load_config — TOML parsing
# ---------------------------------------------------------------------------


def test_load_config_minimal(tmp_path, monkeypatch):
    monkeypatch.setenv("SUZE_SOCKET", str(tmp_path / "d.sock"))
    cfg_file = tmp_path / "a.toml"
    cfg_file.write_text(
        textwrap.dedent(
            """
        [daemon]
        socket = \""""
            + str(tmp_path / "d.sock")
            + """\"
        pidfile = \""""
            + str(tmp_path / "d.pid")
            + """\"
        socket_mode = "0600"

        [coordinator]
        backend = "suze.management.backends.scheduler:Scheduler"

        [[pipelines]]
        entry = "tests.management.conftest:TEST_REQ_A"
    """
        )
    )

    cfg = load_config([cfg_file])
    assert isinstance(cfg, DaemonConfig)
    assert cfg.socket == tmp_path / "d.sock"
    assert cfg.pidfile == tmp_path / "d.pid"
    assert len(cfg.pipelines) == 1
    assert cfg.pipelines[0].request.request_id == "cfg-a"


def test_load_config_merges_multiple_files(tmp_path):
    a = tmp_path / "a.toml"
    b = tmp_path / "b.toml"
    a.write_text(
        textwrap.dedent(
            """
        [daemon]
        socket = "/tmp/a.sock"

        [[pipelines]]
        entry = "tests.management.conftest:TEST_REQ_A"
    """
        )
    )
    b.write_text(
        textwrap.dedent(
            """
        [daemon]
        socket_mode = "0666"

        [[pipelines]]
        entry = "tests.management.conftest:TEST_REQ_B"
    """
        )
    )

    cfg = load_config([a, b])
    assert len(cfg.pipelines) == 2
    assert cfg.socket_mode == 0o666


def test_load_config_pipeline_ids_unique(tmp_path):
    cfg_file = tmp_path / "a.toml"
    cfg_file.write_text(
        textwrap.dedent(
            """
        [daemon]
        socket = "/tmp/x.sock"

        [[pipelines]]
        entry = "tests.management.conftest:TEST_REQ_A"

        [[pipelines]]
        entry = "tests.management.conftest:TEST_REQ_B"
    """
        )
    )
    cfg = load_config([cfg_file])
    ids = [e.request.request_id for e in cfg.pipelines]
    assert len(ids) == len(set(ids))


# ---------------------------------------------------------------------------
# _resolve
# ---------------------------------------------------------------------------


def test_resolve_happy_path():
    from suze.management.protocol import Coordinator
    from suze.management.backends.scheduler import Scheduler as S

    obj = _resolve("suze.management.backends.scheduler:Scheduler", Coordinator)
    assert obj is S


def test_resolve_bad_spec_raises_value_error():
    with pytest.raises(ValueError, match="module:request"):
        _resolve("no_colon_here", object)


def test_resolve_wrong_type_raises_type_error():
    with pytest.raises(TypeError, match="should be a"):
        _resolve("suze.management.backends.scheduler:Scheduler", int)


# ---------------------------------------------------------------------------
# Daemon._dispatch — command routing
# ---------------------------------------------------------------------------


@pytest.fixture
def daemon_for_dispatch(monkeypatch, tmp_path, tiny_source):
    """Build a Daemon with a registered pipeline (no socket bound)."""
    monkeypatch.setenv("SUZE_SOCKET", str(tmp_path / "d.sock"))

    cfg = DaemonConfig(
        socket=tmp_path / "d.sock",
        pidfile=tmp_path / "d.pid",
        socket_mode=0o600,
        coordinator_config=CoordinatorConfig(Scheduler, {}),
        report_interval=0,
        pipelines=[],
    )
    d = Daemon(cfg, install_signals=False)
    # Register the pipeline synchronously (bypass _register_pipelines since
    # it's async and requires coordinator.add)
    pid = d.manager.register_pipeline(make_req(tiny_source, request_id="p1"))
    asyncio.run(
        d.coordinator.add(
            pipeline_id=pid,
            trigger=__import__(
                "suze.management.protocol", fromlist=["Trigger"]
            ).Trigger.INTERVAL,
            interval=60,
        )
    )
    d._registered_pid = pid
    return d


def test_dispatch_unknown_cmd(daemon_for_dispatch):
    resp = asyncio.run(
        daemon_for_dispatch._dispatch({"cmd": "nope", "args": {}, "id": "1"})
    )
    assert resp["ok"] is False
    assert "unknown cmd" in resp["error"]
    assert resp["protocol"] == 1


def test_dispatch_ping(daemon_for_dispatch):
    resp = asyncio.run(
        daemon_for_dispatch._dispatch({"cmd": "ping", "args": {}, "id": "1"})
    )
    assert resp["ok"] is True
    assert resp["result"]["status"] == "ok"
    assert resp["result"]["pid"] == os.getpid()
    assert resp["result"]["uptime"] >= 0


def test_dispatch_list(daemon_for_dispatch):
    resp = asyncio.run(
        daemon_for_dispatch._dispatch({"cmd": "list", "args": {}, "id": "1"})
    )
    assert resp["ok"] is True
    assert "pipelines" in resp["result"]
    assert "coordinator" in resp["result"]
    assert "backend" in resp["result"]
    assert resp["result"]["backend"]["name"] == "Scheduler"


def test_dispatch_status_found(daemon_for_dispatch):
    pid = daemon_for_dispatch._registered_pid
    resp = asyncio.run(
        daemon_for_dispatch._dispatch(
            {"cmd": "status", "args": {"pipeline_id": pid}, "id": "1"}
        )
    )
    assert resp["ok"] is True
    assert "pipeline" in resp["result"]


def test_dispatch_status_not_found(daemon_for_dispatch):
    resp = asyncio.run(
        daemon_for_dispatch._dispatch(
            {"cmd": "status", "args": {"pipeline_id": "nope"}, "id": "1"}
        )
    )
    assert resp["ok"] is False
    assert "no pipeline" in resp["error"]


def test_dispatch_view(daemon_for_dispatch, monkeypatch):
    """_cmd_view calls render(request, format=...) from suze.meta.view."""
    from suze.management import daemon as daemon_mod

    fake = lambda req, format="mermaid": f"rendered-{format}"
    monkeypatch.setattr(daemon_mod, "render", fake)

    pid = daemon_for_dispatch._registered_pid
    resp = asyncio.run(
        daemon_for_dispatch._dispatch(
            {"cmd": "view", "args": {"pipeline_id": pid}, "id": "1"}
        )
    )
    assert resp["ok"] is True
    assert resp["result"]["content"] == "rendered-mermaid"


def test_dispatch_pause_missing_raises(daemon_for_dispatch):
    """pause on a pipeline that isn't running raises ValueError."""
    pid = daemon_for_dispatch._registered_pid
    resp = asyncio.run(
        daemon_for_dispatch._dispatch(
            {"cmd": "pause", "args": {"pipeline_id": pid}, "id": "1"}
        )
    )
    assert resp["ok"] is False
    assert "not running" in resp["error"]


def test_dispatch_enable_disable(daemon_for_dispatch):
    pid = daemon_for_dispatch._registered_pid
    resp = asyncio.run(
        daemon_for_dispatch._dispatch(
            {"cmd": "disable", "args": {"pipeline_id": pid}, "id": "1"}
        )
    )
    assert resp["ok"] is True
    assert resp["result"] == {"disabled": pid}
    resp = asyncio.run(
        daemon_for_dispatch._dispatch(
            {"cmd": "enable", "args": {"pipeline_id": pid}, "id": "1"}
        )
    )
    assert resp["ok"] is True


def test_dispatch_report(daemon_for_dispatch):
    resp = asyncio.run(
        daemon_for_dispatch._dispatch({"cmd": "report", "args": {}, "id": "1"})
    )
    assert resp["ok"] is True
    assert resp["result"]["version"] == 1
    assert "pipelines" in resp["result"]


def test_dispatch_shutdown(daemon_for_dispatch):
    """_cmd_shutdown schedules stop_event; returns immediately."""

    async def _run():
        resp = await daemon_for_dispatch._dispatch(
            {"cmd": "shutdown", "args": {}, "id": "1"}
        )
        assert resp["ok"] is True
        assert resp["result"] == {"shutting_down": True}
        # stop_event is scheduled — wait briefly
        await asyncio.sleep(0.3)
        return daemon_for_dispatch.stop_event.is_set()

    assert asyncio.run(_run()) is True


# ---------------------------------------------------------------------------
# Full socket lifecycle — end-to-end
# ---------------------------------------------------------------------------


def test_daemon_socket_serves_ping(tmp_path, monkeypatch, roundtrip):
    """Start a real daemon on a tmp socket, ping it, stop it."""
    sock = tmp_path / "daemon.sock"
    pidfile = tmp_path / "daemon.pid"
    monkeypatch.setenv("SUZE_SOCKET", str(sock))

    cfg = DaemonConfig(
        socket=sock,
        pidfile=pidfile,
        socket_mode=0o600,
        coordinator_config=CoordinatorConfig(Scheduler, {}),
        report_interval=0,
        pipelines=[],
    )

    async def _run():
        d = Daemon(cfg, install_signals=False)
        serve_task = asyncio.create_task(d.serve())
        # wait for socket
        for _ in range(50):
            if sock.exists():
                break
            await asyncio.sleep(0.02)
        assert sock.exists(), "socket not created"
        assert sock.stat().st_mode & 0o777 == 0o600

        resp = await roundtrip(
            sock,
            {
                "cmd": "ping",
                "args": {},
                "id": "t1",
                "protocol": 1,
            },
        )
        assert resp["ok"] is True
        assert resp["result"]["status"] == "ok"

        # tear down
        d.stop_event.set()
        await asyncio.wait_for(serve_task, timeout=3.0)

    asyncio.run(_run())
    assert not sock.exists()  # cleaned up


def test_daemon_refuses_when_socket_in_use(tmp_path, monkeypatch):
    """A live socket must block a second daemon on the same path."""
    sock = tmp_path / "daemon.sock"
    pidfile = tmp_path / "daemon.pid"
    monkeypatch.setenv("SUZE_SOCKET", str(sock))

    cfg = DaemonConfig(
        socket=sock,
        pidfile=pidfile,
        socket_mode=0o600,
        coordinator_config=CoordinatorConfig(Scheduler, {}),
        report_interval=0,
        pipelines=[],
    )

    async def _run():
        d1 = Daemon(cfg, install_signals=False)
        task1 = asyncio.create_task(d1.serve())
        for _ in range(50):
            if sock.exists():
                break
            await asyncio.sleep(0.02)

        # second daemon must fail on _start_socket
        d2 = Daemon(cfg, install_signals=False)
        with pytest.raises(RuntimeError, match="another daemon is listening"):
            await d2._start_socket()

        d1.stop_event.set()
        await asyncio.wait_for(task1, timeout=3.0)

    asyncio.run(_run())
