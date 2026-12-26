"""Unit tests for protocol.py."""

import json

import pytest

from suze.management.protocol import (
    PROTOCOL_VERSION,
    REPORT_VERSION,
    PIPELINE_FIELDS,
    COORDINATOR_FIELDS,
    Coordinator,
    ProtocolError,
    RemoteError,
    decode,
    encode,
    new_envelope,
)


def test_new_envelope_shape():
    env = new_envelope("ping")
    assert env["cmd"] == "ping"
    assert env["args"] == {}
    assert env["protocol"] == PROTOCOL_VERSION
    assert isinstance(env["id"], str) and env["id"]


def test_new_envelope_args_default_empty():
    assert new_envelope("x")["args"] == {}


def test_new_envelope_ids_unique():
    a = new_envelope("x")
    b = new_envelope("x")
    assert a["id"] != b["id"]


def test_encode_appends_newline():
    out = encode({"a": 1})
    assert out.endswith(b"\n")


def test_encode_decode_roundtrip():
    msg = {"cmd": "x", "args": {"k": "v"}, "id": "1", "protocol": 1}
    assert decode(encode(msg)) == msg


def test_encode_non_serializable_uses_str():
    out = encode({"protocol": 1, "x": object()})
    decoded = decode(out)
    # str(object) contains "at 0x"
    assert "0x" in decoded["x"]


def test_decode_unicode():
    msg = {"s": "héllo 世界", "protocol": 1}
    assert decode(encode(msg)) == msg


def test_protocol_fields_are_tuples():
    assert isinstance(PIPELINE_FIELDS, tuple)
    assert isinstance(COORDINATOR_FIELDS, tuple)


def test_remote_error_message_attr():
    e = RemoteError("boom")
    assert e.message == "boom"
    assert str(e) == "boom"


def test_protocol_error_is_exception():
    with pytest.raises(ProtocolError):
        raise ProtocolError("x")


def test_coordinator_protocol_runtime_checkable():
    """Coordinator is @runtime_checkable — isinstance checks work."""

    class Fake:
        async def start(self): ...
        async def stop(self): ...
        async def add(self, *a, **k): ...
        async def remove(self, *a, **k): ...
        async def request_run(self, *a, **k): ...
        async def set_enabled(self, *a, **k): ...
        def summaries(self):
            return {}

        def report(self):
            return {}

        def entry_report(self, *a, **k):
            return {}

    assert isinstance(Fake(), Coordinator)


def test_report_version_int():
    assert isinstance(REPORT_VERSION, int)
