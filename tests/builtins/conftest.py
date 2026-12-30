import fnmatch
from pathlib import Path

import pytest


import fnmatch
from pathlib import Path

import pytest
from hypothesis import HealthCheck, settings

settings.register_profile(
    "suze",
    max_examples=80,
    deadline=500,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.load_profile("suze")


class FakeStorage:
    """In-memory Storage with a separate binary lane.

    ``files`` stores text; ``files_bytes`` stores raw bytes. Reads fall through
    between them so text reads on binary data fail loudly (correct) and
    binary reads on text data succeed (convenient).
    """

    def __init__(self):
        self.files: dict[str, str] = {}
        self.files_bytes: dict[str, bytes] = {}
        self.dirs: set[str] = set()
        self.writes: list[tuple] = []

    async def read_text(self, path: str) -> str:
        path = str(path)

        if path in self.files:
            return self.files[path]
        if path in self.files_bytes:
            return self.files_bytes[path].decode("utf-8")
        raise FileNotFoundError(path)

    async def write_text(self, path: str, content: str, *, mode: str = "w") -> None:
        path = str(path)

        if mode == "a" and path in self.files:
            self.files[path] += content
        else:
            self.files[path] = content
        self.writes.append((path, content, mode))

    async def read_bytes(self, path: str) -> bytes:
        path = str(path)

        if path in self.files_bytes:
            return self.files_bytes[path]
        if path in self.files:
            return self.files[path].encode("utf-8")
        raise FileNotFoundError(path)

    async def write_bytes(self, path: str, content: bytes) -> None:
        path = str(path)

        self.files_bytes[path] = content
        self.writes.append((path, content, "wb"))

    async def exists(self, path: str) -> bool:
        path = str(path)

        return path in self.files or path in self.files_bytes

    async def list_paths(self, path: str, glob: str = "*") -> list[str]:
        prefix = (path.rstrip("/") + "/") if path else ""
        all_paths = set(self.files) | set(self.files_bytes)
        return sorted(
            str(p) for p in all_paths
            if p.startswith(prefix) and fnmatch.fnmatch(p[len(prefix):], glob)
        )

    async def mkdir(self, path: str) -> None:
        self.dirs.add(path)


@pytest.fixture
def storage():
    return FakeStorage()
