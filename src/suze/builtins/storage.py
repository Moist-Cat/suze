from __future__ import annotations
import asyncio
from pathlib import Path
from fnmatch import fnmatch

try:
    import aiofiles
except ImportError:
    aiofiles = None


class Storage:
    async def read_text(self, path: str, mode: str = "r") -> str: ...
    async def write_text(self, path: str, content: str, *, mode: str = "w") -> None: ...
    async def exists(self, path: str) -> bool: ...
    async def list_paths(self, path: str, glob: str = "*") -> list[str]: ...
    async def mkdir(self, path: str) -> None: ...

    async def read_file(self, path, binary: bool = False):
        return self.read_text(path, "r" if not binary else "rb")

    async def write_file(self, path, content, binary: bool = False):
        self.write_text(path, content, "w" if not binary else "wb")

    def _create_batch(fn, glob="*", max_concurrency: int = 50):
        sem = asyncio.Semaphore(max_concurrency)

        async def _limited(path: Path):
            async with sem:
                return await fn(path)

        reqs = [_limited(p) for p in self.list_paths(path, glob)]
        return reqs

    async def read_dir(self, path, glob="*", max_concurrency: int = 50):
        data = await asyncio.gather(
            *self._create_batch(self.read_text, glob, max_concurrency)
        )
        return data

    async def write_dir(self, path, glob="*", max_concurrency: int = 50):
        await asyncio.gather(
            *self._create_batch(self.write_text, glob, max_concurrency)
        )
        return data

    def __str__(self):
        return self.__class__.__name__


class LocalStorage(Storage):
    async def read_text(self, path, mode="r"):
        encoding = {"encoding": "utf8"} if not mode.endswith("b") else {}
        async with aiofiles.open(path, mode, **encoding) as f:
            return await f.read()

    async def write_text(self, path, content, *, mode="w"):
        encoding = {"encoding": "utf8"} if not mode.endswith("b") else {}
        async with aiofiles.open(path, mode, **encoding) as f:
            await f.write(content)

    async def exists(self, path):
        return Path(path).exists()

    async def list_paths(self, path, glob="*"):
        return [str(p) for p in Path(path).glob(glob) if p.is_file()]

    async def mkdir(self, path):
        Path(path).mkdir(parents=True, exist_ok=True)


class S3Storage(Storage):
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

        return [k for k in keys if fnmatch(Path(k).name, glob)]

    async def mkdir(self, path):
        return  # S3 prefixes are implicit
