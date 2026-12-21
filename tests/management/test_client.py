"""Tests for client.py — socket discovery and round-trip over a real socket."""

import asyncio
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from suze.management.client import Client, default_socket
from suze.management.protocol import encode, decode, new_envelope, RemoteError


# ---------------------------------------------------------------------------
# default_socket
# ---------------------------------------------------------------------------

def test_default_socket_honors_env(monkeypatch, tmp_path):
    target = tmp_path / "env.sock"
    monkeypatch.setenv("SUZE_SOCKET", str(target))
    assert default_socket() == target


def test_default_socket_prefers_cwd_dot_suze(monkeypatch, tmp_path):
    monkeypatch.delenv("SUZE_SOCKET", raising=False)
    dev = tmp_path / ".suze" / "suze.sock"
    dev.parent.mkdir(parents=True)
    dev.touch()
    monkeypatch.chdir(tmp_path)
    assert default_socket() == dev


def test_default_socket_falls_back_to_tmp(monkeypatch, tmp_path):
    monkeypatch.delenv("SUZE_SOCKET", raising=False)
    monkeypatch.chdir(tmp_path)  # no .suze/ here
    assert default_socket() == Path("/tmp/suze.sock")


# ---------------------------------------------------------------------------
# Client over a real Unix socket
# ---------------------------------------------------------------------------

@pytest.fixture
def echo_server(unix_socket_path):
    """Start a Unix socket server that replies ok=True with echo(args)."""

    async def handle(reader, writer):
        line = await reader.readline()
        msg = decode(line)
        reply = {
            "id": msg.get("id"),
            "protocol": 1,
            "ok": True,
            "result": {"echo": msg.get("args")},
        }
        writer.write(encode(reply))
        await writer.drain()
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    async def start():
        return await asyncio.start_unix_server(handle, path=str(unix_socket_path))

    return start


def test_client_roundtrip(unix_socket_path, echo_server):
    async def _run():
        server = await echo_server()
        try:
            c = Client(socket_path=unix_socket_path, timeout=2.0)
            # Client.call is sync — drive it inside our event loop via _call
            result = await c._call("ping", {"x": 1})
            return result
        finally:
            server.close()
            await server.wait_closed()

    result = asyncio.run(_run())
    assert result == {"echo": {"x": 1}}


def test_client_remote_error(unix_socket_path):
    """Server replies ok=False → client raises RemoteError."""

    async def handle(reader, writer):
        await reader.readline()
        writer.write(encode({
            "id": "x", "protocol": 1, "ok": False, "error": "boom",
        }))
        await writer.drain()
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

    async def _run():
        server = await asyncio.start_unix_server(handle, path=str(unix_socket_path))
        try:
            c = Client(socket_path=unix_socket_path, timeout=2.0)
            with pytest.raises(RemoteError) as exc_info:
                await c._call("ping", {})
            return exc_info.value
        finally:
            server.close()
            await server.wait_closed()

    err = asyncio.run(_run())
    assert err.message == "boom"


def test_client_missing_socket_raises_connection_error(tmp_path):
    c = Client(socket_path=tmp_path / "nope.sock", timeout=1.0)
    with pytest.raises(ConnectionError, match="cannot reach daemon"):
        asyncio.run(c._call("ping", {}))


def test_client_empty_reply_raises_connection_error(unix_socket_path):
    async def handle(reader, writer):
        await reader.readline()
        writer.close()  # close without reply

    async def _run():
        server = await asyncio.start_unix_server(handle, path=str(unix_socket_path))
        try:
            c = Client(socket_path=unix_socket_path, timeout=1.0)
            with pytest.raises(ConnectionError, match="without reply"):
                await c._call("ping", {})
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(_run())


def test_client_timeout(unix_socket_path):
    async def handle(reader, writer):
        await reader.readline()
        await asyncio.sleep(5)  # way past client timeout
        writer.close()

    async def _run():
        server = await asyncio.start_unix_server(handle, path=str(unix_socket_path))
        try:
            c = Client(socket_path=unix_socket_path, timeout=0.1)
            with pytest.raises(asyncio.TimeoutError):
                await c._call("ping", {})
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(_run())


def test_client_call_wrapper_runs_sync(unix_socket_path, echo_server):
    """Client.call is synchronous (asyncio.run under the hood)."""

    async def start():
        return await echo_server()

    loop = asyncio.new_event_loop()
    try:
        server = loop.run_until_complete(start())
        try:
            c = Client(socket_path=unix_socket_path, timeout=2.0)
            # Cannot call inside a running loop — this is the outer loop
            result = c.call("ping", a=1)
            assert result == {"echo": {"a": 1}}
        finally:
            server.close()
            loop.run_until_complete(server.wait_closed())
    finally:
        loop.close()
