from __future__ import annotations
import asyncio
from pathlib import Path
from typing import Protocol, runtime_checkable

try:
    import aiofiles
except ImportError:
    aiofiles = None


@runtime_checkable
class Storage(Protocol):
    async def read_text(self, path: str) -> str: ...
    async def write_text(self, path: str, content: str, *, mode: str = "w") -> None: ...
    async def exists(self, path: str) -> bool: ...
    async def list_paths(self, path: str, glob: str = "*") -> list[str]: ...
    async def mkdir(self, path: str) -> None: ...


class LocalStorage:
    async def read_text(self, path):
        async with aiofiles.open(path, "r", encoding="utf8") as f:
            return await f.read()

    async def write_text(self, path, content, *, mode="w"):
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        async with aiofiles.open(path, mode, encoding="utf8") as f:
            await f.write(content)

    async def exists(self, path):
        return Path(path).exists()

    async def list_paths(self, path, glob="*"):
        return [str(p) for p in Path(path).glob(glob) if p.is_file()]

    async def mkdir(self, path):
        Path(path).mkdir(parents=True, exist_ok=True)


class S3Storage:
    """State is *config*: client + bucket + prefix. No per-write state."""

    def __init__(self, client, bucket: str, prefix: str = ""):
        self.client = client  # aioboto3 / aiobotocore client
        self.bucket = bucket
        self.prefix = prefix.rstrip("/") + "/" if prefix else ""

    def _key(self, path: str) -> str:
        return self.prefix + path.lstrip("/")

    async def read_text(self, path):
        resp = await self.client.get_object(Bucket=self.bucket, Key=self._key(path))
        return (await resp["Body"].read()).decode("utf8")

    async def write_text(self, path, content, *, mode="w"):
        if mode == "a" and await self.exists(path):
            content = (await self.read_text(path)) + content
        await self.client.put_object(
            Bucket=self.bucket, Key=self._key(path), Body=content.encode("utf8")
        )

    async def exists(self, path):
        try:
            await self.client.head_object(Bucket=self.bucket, Key=self._key(path))
            return True
        except Exception:
            return False

    async def list_paths(self, path, glob="*"):
        prefix = self._key(path.rstrip("/") + "/")
        resp = await self.client.list_objects_v2(Bucket=self.bucket, Prefix=prefix)
        # glob is path-local; keys are relative to the prefix
        keys = [o["Key"][len(self.prefix) :] for o in resp.get("Contents", [])]
        if glob in ("*", "*.*"):
            return keys
        from fnmatch import fnmatch

        return [k for k in keys if fnmatch(Path(k).name, glob)]

    async def mkdir(self, path):
        return  # S3 prefixes are implicit
