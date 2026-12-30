from __future__ import annotations
import asyncio
from pathlib import Path
from fnmatch import fnmatch

try:
    import aiofiles
except ImportError:
    aiofiles = None

from suze.meta.deps import requires


class Storage:
    # ---- text ----
    async def read_text(self, path: str, mode: str = "r") -> str: ...
    async def write_text(self, path: str, content: str, *, mode: str = "w") -> None: ...

    # ---- bytes (bronze contract) ----
    async def read_bytes(self, path: str) -> bytes:
        return await self.read_text(path, "rb")

    async def write_bytes(self, path: str, content: bytes) -> None:
        await self.write_text(path, content, mode="wb")

    async def exists(self, path: str) -> bool: ...
    async def list_paths(self, path: str, glob: str = "*") -> list[str]: ...
    async def mkdir(self, path: str) -> None: ...

    def _create_batch(self, fn, glob="*", max_concurrency=50):  # was missing self
        sem = asyncio.Semaphore(max_concurrency)

        async def _limited(path: str):
            async with sem:
                return await fn(path)

        return [_limited(p) for p in self.list_paths(self._batch_dir, glob)]

    def __str__(self):
        return self.__class__.__name__


class MemoryStorage(Storage):
    """In-memory Storage for tests and prototyping.

    Single backing store: ``files_bytes: dict[str, bytes]``. Public and
    mutable — tests may inspect or pre-populate directly. ``files`` is a
    read-only text view for convenience.

    Paths are stored as-given (``/a/b`` and ``a/b`` are distinct, matching
    ``LocalStorage``). ``Path`` objects are accepted everywhere — coerced
    via ``str()`` at the storage boundary.

    Example:
        >>> s = MemoryStorage()
        >>> await s.write_text("/x.txt", "hi")
        >>> await s.read_text("/x.txt")
        'hi'
        >>> s.files
        {'/x.txt': 'hi'}

        # Pre-populate for a test
        >>> s.files_bytes["/d/a.json"] = b'[{"k": 1}]'
    """

    def __init__(self):
        self.files_bytes: dict[str, bytes] = {}
        self.dirs: set[str] = set()
        self.writes: list[tuple[str, bytes, str]] = []

    @property
    def files(self) -> dict[str, str]:
        """Read-only text view of the backing store. For binary, use
        ``files_bytes``."""
        return {
            k: v.decode("utf8", errors="replace") for k, v in self.files_bytes.items()
        }

    async def read_bytes(self, path) -> bytes:
        key = str(path)
        if key not in self.files_bytes:
            raise FileNotFoundError(key)
        return self.files_bytes[key]

    async def write_bytes(self, path, content: bytes) -> None:
        key = str(path)
        self.files_bytes[key] = content
        self.writes.append((key, content, "wb"))

    async def read_text(self, path, mode="r"):
        raw = await self.read_bytes(path)
        return raw if mode.endswith("b") else raw.decode("utf8")

    async def write_text(self, path, content, *, mode="w"):
        key = str(path)
        raw = content if isinstance(content, bytes) else content.encode("utf8")
        if mode.endswith("a") and key in self.files_bytes:
            self.files_bytes[key] += raw
        else:
            self.files_bytes[key] = raw
        self.writes.append((key, raw, mode))

    async def exists(self, path) -> bool:
        return str(path) in self.files_bytes

    async def list_paths(self, path, glob="*") -> list[str]:
        prefix = (str(path).rstrip("/") + "/") if str(path) else ""
        return sorted(
            p
            for p in self.files_bytes
            if p.startswith(prefix) and fnmatch(p[len(prefix) :], glob)
        )

    async def mkdir(self, path) -> None:
        self.dirs.add(str(path))


@requires(
    "aiofiles", hint="pip install aiofiles # for suze.builtins.storage.LocalStorage"
)
class LocalStorage(Storage):
    async def read_text(self, path, mode="r"):
        encoding = {"encoding": "utf8"} if not mode.endswith("b") else {}
        async with aiofiles.open(path, mode, **encoding) as f:
            return await f.read()

    async def write_text(self, path, content, *, mode="w"):
        encoding = {"encoding": "utf8"} if not mode.endswith("b") else {}
        async with aiofiles.open(path, mode, **encoding) as f:
            await f.write(content)

    async def read_bytes(self, path):
        async with aiofiles.open(path, "rb") as f:
            return await f.read()

    async def write_bytes(self, path, content):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        async with aiofiles.open(path, "wb") as f:
            await f.write(content)

    async def exists(self, path):
        return Path(path).exists()

    async def list_paths(self, path, glob="*"):
        return [str(p) for p in Path(path).glob(glob) if p.is_file()]

    async def mkdir(self, path):
        Path(path).mkdir(parents=True, exist_ok=True)


class S3Storage(Storage):
    """State is config: client + bucket + prefix."""

    def __init__(self, client, bucket: str, prefix: str = ""):
        self.client = client
        self.bucket = bucket
        self.prefix = prefix.rstrip("/") + "/" if prefix else ""

    def _key(self, path: str) -> str:
        return self.prefix + str(path).lstrip("/")

    async def read_bytes(self, path):
        resp = await self.client.get_object(Bucket=self.bucket, Key=self._key(path))
        return await resp["Body"].read()

    async def write_bytes(self, path, content):
        await self.client.put_object(
            Bucket=self.bucket, Key=self._key(path), Body=content
        )

    async def read_text(self, path, mode="r"):
        raw = await self.read_bytes(path)
        return raw if mode.endswith("b") else raw.decode("utf8")

    async def write_text(self, path, content, *, mode="w"):
        raw = content if isinstance(content, bytes) else content.encode("utf8")
        await self.write_bytes(path, raw)

    async def exists(self, path):
        try:
            await self.client.head_object(Bucket=self.bucket, Key=self._key(path))
            return True
        except Exception:
            return False

    async def list_paths(self, path, glob="*"):
        prefix = self._key(str(path).rstrip("/") + "/")
        resp = await self.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        keys = [o["Key"][len(self.prefix) :] for o in resp.get("Contents", [])]
        if glob in ("*", "*.*"):
            return keys
        return [k for k in keys if fnmatch(Path(k).name, glob)]

    async def mkdir(self, path):
        return  # implicit
