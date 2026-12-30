"""Suze daemon: owns PipelineManager, Scheduler, and the admin socket.

Run modes:
  - `suze daemon --config a.toml`  (dev; foreground)
  - systemd `Type=notify` with $NOTIFY_SOCKET (prod; watchdog enabled)

Lifecycle:
  startup -> import factories -> bind socket -> start scheduler -> notify READY
  run     -> await stop_event; serve CLI commands concurrently
  shutdown-> stop scheduler -> cancel active -> close socket -> exit
"""

import asyncio
import errno
import importlib
import fcntl
import json
import os
import signal
import socket
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

try:
    import tomllib  # py3.11+
except ImportError:
    import tomli as tomllib  # type: ignore

from suze.management.manage import PipelineManager
from suze.management.protocol import (
    encode,
    decode,
    new_envelope,
    PROTOCOL_VERSION,
    REPORT_VERSION,
    PIPELINE_FIELDS,
    COORDINATOR_FIELDS,
    Coordinator,
)
from suze.core.partition import Partitioner
from suze.management.client import default_socket
from suze.core.request import DataRequest
from suze.meta.log import get_logger
from suze.meta.view import render

logger = get_logger("daemon")

# TODO split this file


# ---------- config ----------


@dataclass
class CoordinatorConfig:
    backend: object
    config: dict = field(default_factory=dict)


@dataclass
class DaemonConfig:
    socket: Path
    pidfile: Path
    socket_mode: int
    coordinator_config: CoordinatorConfig
    report_interval: int
    pipelines: List["PipelineConfig"]


@dataclass
class PipelineConfig:
    request: DataRequest
    partition: dict
    config: dict


def _resolve(spec: str, cls):
    if ":" not in spec:
        raise ValueError(f"factory {spec!r} must be 'module:request'")
    mod_name, name = spec.split(":", 1)

    mod = importlib.import_module(mod_name)
    obj = getattr(mod, name)
    msg = f"{spec!r} should be a {cls.__name__}, got {type(obj).__name__}"
    if isinstance(obj, type):
        if not issubclass(obj, cls):
            raise TypeError(msg)
    elif not isinstance(obj, cls):
        raise TypeError(msg)
    return obj


def _resolve_entry(spec: str) -> DataRequest:
    return _resolve(spec, DataRequest)


def _resolve_backend(spec):
    return _resolve(spec, Coordinator)


def load_config(paths: List[Path]) -> DaemonConfig:
    merged: dict = {"pipelines": []}
    for p in paths:
        with p.open("rb") as f:
            data = tomllib.load(f)
        for key, val in data.items():
            if key == "pipelines":
                for entry in val:
                    merged["pipelines"].append(entry)
            else:
                merged[key] = {**merged.get(key, {}), **val}

    daemon = merged.get("daemon", {})
    coordinator = merged.get("coordinator", {})
    spec = coordinator.pop("backend", "suze.management.backends.scheduler:Scheduler")
    scheduler_backend = _resolve_backend(spec)

    socket_path = Path(daemon.get("socket", default_socket()))
    pidfile = Path(
        os.environ.get("SUZE_PIDFILE", daemon.get("pidfile", str(socket_path) + ".pid"))
    )

    entries: List[PipelineConfig] = []
    for raw in merged["pipelines"]:
        entry = _resolve_entry(raw.pop("entry"))
        partition = raw.pop("partition", {})
        entries.append(
            PipelineConfig(
                request=entry,
                partition=Partitioner(**partition),
                config=raw,
            )
        )

    return DaemonConfig(
        socket=socket_path,
        pidfile=pidfile,
        socket_mode=int(daemon.get("socket_mode", "0600"), 8),
        coordinator_config=CoordinatorConfig(scheduler_backend, coordinator),
        report_interval=int(daemon.get("report_interval", 0)),
        pipelines=entries,
    )


# ---------- sd_notify shim ----------


def _sd_notify(state: str) -> bool:
    """Notify systemd. Returns True if a notification was delivered."""
    addr = os.environ.get("NOTIFY_SOCKET")
    if not addr:
        return False
    if addr[0] == "@":
        addr = "\0" + addr[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
            s.connect(addr)
            s.sendall(state.encode())
        return True
    except OSError:
        return False


# ---------- pidfile ----------


class PidFile:
    def __init__(self, path: Path):
        self.path = path
        self._fd: Optional[int] = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            if e.errno in (errno.EACCES, errno.EAGAIN):
                raise RuntimeError(
                    f"another daemon holds {self.path} (pid "
                    f"{os.read(self._fd, 32).decode().strip()})"
                )
            raise
        os.ftruncate(self._fd, 0)
        os.write(self._fd, f"{os.getpid()}\n".encode())

    def release(self) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
                os.close(self._fd)
            finally:
                self._fd = None


# ---------- the daemon ----------


class Daemon:
    def __init__(self, cfg: DaemonConfig, *, install_signals: bool = True):
        self.cfg = cfg
        self.manager = PipelineManager()
        scheduler = cfg.coordinator_config.backend
        scheduler_config = cfg.coordinator_config.config
        self.coordinator = scheduler(self.manager, **scheduler_config)
        self._coordinator_name = scheduler.__name__
        self.stop_event = asyncio.Event()
        self._server: Optional[asyncio.AbstractServer] = None
        self._pidfile = PidFile(cfg.pidfile)
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._report_task: Optional[asyncio.Task] = None
        # R2: start_time lives here so _cmd_ping/_cmd_report work without _amain
        self._start_time = time.time()
        # R3: tests opt out of signal handlers
        self._install_signals = install_signals

        # register the pipelines before `serve`
        # so we can handle them if the server
        # sends us a taks before `add`
        #
        # Shards share config params
        # beware of drift when increading/decreasing batch size
        self.shard_config = {}
        for entry in self.cfg.pipelines:
            partitioner = entry.partition
            partitions = partitioner.plan(entry.request)
            for partition in partitions:
                pipeline_id = self.manager.register_pipeline(partition.request)
                self.shard_config[pipeline_id] = entry.config

    # ----- lifecycle -----

    async def serve(self) -> None:
        self._pidfile.acquire()
        try:
            self._install_signal_handlers()
            await self._start_socket()
            await self.coordinator.start()
            await self._register_pipelines()
            self._start_heartbeat()
            self._start_report_loop()
            _sd_notify("READY=1")
            logger.info(
                "suze daemon ready: %d pipelines, socket=%s",
                len(self.cfg.pipelines),
                self.cfg.socket,
            )
            await self.stop_event.wait()
        finally:
            await self._shutdown()

    async def _shutdown(self) -> None:
        logger.info("shutting down")
        _sd_notify("STOPPING=1")
        if self._report_task:
            self._report_task.cancel()
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
        await self.coordinator.stop()  # cancels active pipelines via manager
        if self._server:
            self._server.close()
            await self._server.wait_closed()
        try:
            self.cfg.socket.unlink(missing_ok=True)
        except OSError:
            pass
        self._pidfile.release()
        logger.info("shutdown complete")

    # ----- signals -----

    def _install_signal_handlers(self) -> None:
        if not self._install_signals:
            return
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._on_stop_signal, sig)
        loop.add_signal_handler(signal.SIGUSR1, self._on_report_signal)

    def _on_stop_signal(self, sig: signal.Signals) -> None:
        logger.info("received %s; stopping", sig.name)
        self.stop_event.set()

    def _on_report_signal(self) -> None:
        self._dump_report(reason="SIGUSR1")

    # ----- socket -----

    async def _start_socket(self) -> None:
        path = self.cfg.socket
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            if await self._probe_socket(path):
                raise RuntimeError(f"another daemon is listening on {path}")
            path.unlink(missing_ok=True)
        self._server = await asyncio.start_unix_server(
            self._handle_client, path=str(path)
        )
        os.chmod(path, self.cfg.socket_mode)

    @staticmethod
    async def _probe_socket(path: Path) -> bool:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_unix_connection(str(path)), timeout=0.5
            )
            writer.close()
            await writer.wait_closed()
            return True
        except (
            ConnectionRefusedError,
            FileNotFoundError,
            OSError,
            asyncio.TimeoutError,
        ):
            return False

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not line:
                return
            msg = decode(line)
            response = await self._dispatch(msg)
            writer.write(encode(response))
            await writer.drain()
        except asyncio.TimeoutError:
            writer.write(
                encode(
                    {"ok": False, "protocol": PROTOCOL_VERSION, "error": "read timeout"}
                )
            )
        except Exception as e:
            logger.exception("client handler failed")
            try:
                writer.write(
                    encode({"ok": False, "protocol": PROTOCOL_VERSION, "error": str(e)})
                )
            except Exception:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    # ----- command dispatch -----

    async def _dispatch(self, msg: dict) -> dict:
        cmd = msg.get("cmd", "")
        args = msg.get("args", {})
        env = {"id": msg.get("id"), "protocol": PROTOCOL_VERSION}
        handler = getattr(self, f"_cmd_{cmd}", None)
        if handler is None:
            return {**env, "ok": False, "error": f"unknown cmd: {cmd}"}
        try:
            result = await handler(**args)
            return {**env, "ok": True, "result": result}
        except Exception as e:
            logger.warning("cmd %s failed: %s", cmd, e)
            return {**env, "ok": False, "error": str(e)}

    async def _cmd_ping(self) -> dict:
        return {
            "status": "ok",
            "pid": os.getpid(),
            "uptime": time.time() - self._start_time,
        }

    async def _cmd_list(self) -> dict:
        return {
            "pipelines": self._pipeline_summaries(),
            "coordinator": self.coordinator.summaries(),
            "backend": {
                "name": self._coordinator_name,
                "data": self.coordinator.report(),
            },
        }

    async def _cmd_status(self, pipeline_id: str) -> dict:
        out = {}
        if pipeline_id in self.manager.pipelines:
            full = self.manager.get_pipeline_status(pipeline_id)
            out["pipeline"] = {k: full[k] for k in PIPELINE_FIELDS if k in full}
        summary = self.coordinator.summaries().get(pipeline_id)
        if summary is not None:
            out["coordinator"] = {
                k: summary[k] for k in COORDINATOR_FIELDS if k in summary
            }
            out["backend"] = self.coordinator.entry_report(pipeline_id)
        if not out:
            raise KeyError(f"no pipeline or coordinator entry: {pipeline_id}")
        return out

    async def _cmd_view(self, pipeline_id: str, format: str = "mermaid") -> dict:
        state = self.manager.pipelines.get(pipeline_id)
        if state is None:
            raise KeyError(f"no pipeline: {pipeline_id}")
        request = self.manager._requests[pipeline_id].get(state.tail_request_id)
        if request is None:
            raise KeyError(f"request for {pipeline_id} not available")
        out = render(request, format=format)
        return {"format": format, "content": str(out)}

    async def _cmd_pause(self, pipeline_id: str) -> dict:
        self.manager.pause_pipeline(pipeline_id)
        return {"paused": pipeline_id}

    async def _cmd_resume(self, pipeline_id: str) -> dict:
        self.manager.resume_pipeline(pipeline_id)
        return {"resumed": pipeline_id}

    async def _cmd_cancel(self, pipeline_id: str, reason: str = "cli") -> dict:
        await self.manager.cancel_pipeline(pipeline_id, reason)
        return {"cancelled": pipeline_id}

    async def _cmd_trigger(self, pipeline_id: str) -> dict:
        asyncio.create_task(self.coordinator.request_run(pipeline_id))
        return {
            "triggered": pipeline_id,
        }

    async def _cmd_enable(self, pipeline_id: str) -> dict:
        await self.coordinator.set_enabled(pipeline_id, True)
        return {"enabled": pipeline_id}

    async def _cmd_disable(self, pipeline_id: str) -> dict:
        await self.coordinator.set_enabled(pipeline_id, False)
        return {"disabled": pipeline_id}

    async def _cmd_report(self) -> dict:
        return self._build_report()

    async def _cmd_shutdown(self) -> dict:
        asyncio.get_running_loop().call_later(0.2, self.stop_event.set)
        return {"shutting_down": True}

    # ----- scheduler integration -----

    async def _register_pipelines(self) -> None:
        for pipeline_id, config in self.shard_config.items():
            await self.coordinator.add(pipeline_id=pipeline_id, **config)

    # ----- reporting -----
    def _pipeline_summaries(self) -> dict:
        out = {}
        for pid, state in self.manager.pipelines.items():
            # status dict is already canonical; project to the wire fields
            full = state.to_dict()
            out[pid] = {k: full[k] for k in PIPELINE_FIELDS}
        return out

    def _build_report(self) -> dict:
        coord = self.coordinator.summaries()
        return {
            "version": REPORT_VERSION,
            "timestamp": datetime.now().isoformat(),
            "pid": os.getpid(),
            "uptime": time.time() - self._start_time,
            "pipelines": self._pipeline_summaries(),
            "coordinator": {
                pid: {k: s[k] for k in COORDINATOR_FIELDS if k in s}
                for pid, s in coord.items()
            },
            "backend": {
                "name": self._coordinator_name,
                "data": self.coordinator.report(),  # opaque
            },
        }

    def _dump_report(self, reason: str) -> None:
        try:
            logger.info("report (%s): %s", reason, json.dumps(self._build_report()))
        except Exception:
            logger.exception("report dump failed")

    def _start_report_loop(self) -> None:
        if self.cfg.report_interval <= 0:
            return

        async def loop():
            while True:
                await asyncio.sleep(self.cfg.report_interval)
                self._dump_report("interval")

        self._report_task = asyncio.create_task(loop(), name="Report")

    def _start_heartbeat(self) -> None:
        interval = int(os.environ.get("WATCHDOG_USEC", "0")) / 1_000_000 / 3
        if interval <= 0:
            return

        async def beat():
            while True:
                _sd_notify("WATCHDOG=1")
                await asyncio.sleep(interval)

        self._heartbeat_task = asyncio.create_task(beat(), name="Heartbeat")


# ---------- entry point ----------


async def _amain(cfg: DaemonConfig) -> int:
    daemon = Daemon(cfg)
    try:
        await daemon.serve()
        return 0
    except Exception as e:
        logger.error("daemon failed: %s", e)
        _sd_notify(f"STATUS=fatal: {e}")
        return 1


def main(config_paths: List[str]) -> int:
    paths = [Path(p) for p in config_paths]
    try:
        cfg = load_config(paths)
    except Exception as e:
        print(f"config error: {e}", file=sys.stderr)
        return 2
    try:
        return asyncio.run(_amain(cfg))
    except KeyboardInterrupt:
        return 0
