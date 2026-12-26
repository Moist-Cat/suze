import fnmatch
from pathlib import Path

import pytest


class FakeStorage:
    """In-memory Storage. Ordered by insertion; ``list_paths`` is sorted so
    tests don't depend on OS glob order."""

    def __init__(self):
        self.files: dict[str, str] = {}
        self.dirs: set[str] = set()
        self.writes: list[tuple[str, str, str]] = []

    async def read_text(self, path: str) -> str:
        if path not in self.files:
            raise FileNotFoundError(path)
        return self.files[path]

    async def write_text(self, path: str, content: str, *, mode: str = "w") -> None:
        if mode == "a" and path in self.files:
            self.files[path] += content
        else:
            self.files[path] = content
        self.writes.append((path, content, mode))

    async def exists(self, path: str) -> bool:
        return path in self.files

    async def list_paths(self, path: str, glob: str = "*") -> list[str]:
        prefix = (path.rstrip("/") + "/") if path else ""
        return sorted(
            p for p in self.files
            if p.startswith(prefix) and fnmatch.fnmatch(p[len(prefix):], glob)
        )

    async def mkdir(self, path: str) -> None:
        self.dirs.add(path)


@pytest.fixture
def storage():
    return FakeStorage()
