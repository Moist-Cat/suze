"""Wire protocol for the daemon <-> CLI socket."""

import json
import uuid
from typing import Any, Optional, Protocol, runtime_checkable
from enum import Enum

from suze.core.request import DataRequest

PROTOCOL_VERSION = 1

REPORT_VERSION = 1

# Canonical per-pipeline summary. Must be derivable from
# PipelineManager.get_pipeline_status() for any backend.
PIPELINE_FIELDS = (
    "status",
    "started_at",
    "completed_at",
    "progress",
    "error",
)

# Canonical per-coordinator-entry summary. Every backend must be able to
# answer these two questions; anything richer goes in `backend.data`.
COORDINATOR_FIELDS = ("enabled", "last_status")


class Trigger(Enum):
    TTL = "ttl"
    INTERVAL = "interval"
    CRON = "cron"


@runtime_checkable
class Coordinator(Protocol):
    """Owns *when/whether* a pipeline runs. Delegates *how* to PipelineManager."""

    # lifecycle
    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    # registration — `request` is handed over once; backends that can't use
    # it (remote) may ignore it if the daemon registers independently.
    async def add(
        self,
        pipeline_id: str,
        request: DataRequest,
        partition: "PartitionConfig | None" = None,
        **config: Any,
    ) -> None: ...
    async def remove(self, pipeline_id: str) -> None: ...

    # control
    async def request_run(self, pipeline_id: str) -> str: ...
    async def set_enabled(self, pipeline_id: str, enabled: bool) -> None: ...

    # canonical introspection
    def summaries(self) -> dict: ...
    def report(self) -> dict: ...
    def entry_report(self, pipeline_id: str) -> dict: ...


def new_envelope(cmd: str, args: Optional[dict] = None) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "protocol": PROTOCOL_VERSION,
        "cmd": cmd,
        "args": args or {},
    }


def encode(msg: dict) -> bytes:
    return (json.dumps(msg, default=str) + "\n").encode()


def decode(line: bytes) -> dict:
    msg = json.loads(line.decode())
    if msg["protocol"] > PROTOCOL_VERSION:
        raise ProtocolError(f"Incompatible version {PROTOCOL_VERSION}")
    return msg


class ProtocolError(Exception):
    pass


class RemoteError(Exception):
    """Raised on the client when the daemon returns ok=false."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message
