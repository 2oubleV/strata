"""Object store access for raw (bronze) files.

One small interface over ``pyarrow.fs`` so that the same code talks to MinIO,
Cloudflare R2 or a plain directory (tests, ``STRATA_ENV=fs``). Iceberg data and
metadata do not go through here: Spark and DuckDB handle those themselves.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import pyarrow.fs as pafs

from strata.config import Settings

_CHUNK = 4 * 1024 * 1024


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: int


class ObjectStore:
    """Keys are relative to the bucket (or to the directory standing in for it)."""

    def __init__(self, filesystem: pafs.FileSystem, root: str) -> None:
        self._fs = filesystem
        self._root = root.rstrip("/")

    @classmethod
    def from_settings(cls, settings: Settings) -> ObjectStore:
        if settings.is_object_store_s3:
            endpoint = urlparse(str(settings.s3_endpoint))
            filesystem = pafs.S3FileSystem(
                endpoint_override=endpoint.netloc,
                scheme=endpoint.scheme or "https",
                access_key=settings.s3_access_key_id,
                secret_key=settings.s3_secret_access_key,
                region=settings.s3_region,
                allow_bucket_creation=settings.env == "local",
                allow_bucket_deletion=False,
                # The SDK default gives up when no byte arrives for 3 seconds.
                # Listing a whole bucket with weeks of data can take longer on a
                # small MinIO: it failed three task runs of the August 2025
                # backfill (retention on the 14th, export_serving on the 25th
                # and the 26th) before this was set.
                request_timeout=60,
                connect_timeout=10,
            )
            return cls(filesystem, settings.bucket)
        root = settings.local_object_root
        root.mkdir(parents=True, exist_ok=True)
        return cls(pafs.LocalFileSystem(), str(root))

    def _path(self, key: str) -> str:
        return f"{self._root}/{key.lstrip('/')}"

    def ensure_root(self) -> None:
        """Create the bucket (local MinIO) or directory if it does not exist."""
        if self._fs.get_file_info(self._root).type == pafs.FileType.NotFound:
            self._fs.create_dir(self._root)

    def exists(self, key: str) -> bool:
        return self._fs.get_file_info(self._path(key)).type == pafs.FileType.File

    def size(self, key: str) -> int | None:
        info = self._fs.get_file_info(self._path(key))
        return info.size if info.type == pafs.FileType.File else None

    def put_file(self, local: Path, key: str) -> None:
        target = self._path(key)
        parent = target.rsplit("/", 1)[0]
        self._fs.create_dir(parent, recursive=True)
        with local.open("rb") as src, self._fs.open_output_stream(target) as dst:
            while chunk := src.read(_CHUNK):
                dst.write(chunk)

    def get_file(self, key: str, local: Path) -> None:
        local.parent.mkdir(parents=True, exist_ok=True)
        partial = local.with_name(local.name + ".part")
        with self._fs.open_input_stream(self._path(key)) as src, partial.open("wb") as dst:
            while chunk := src.read(_CHUNK):
                dst.write(chunk)
        partial.replace(local)

    def list(self, prefix: str) -> list[ObjectInfo]:
        base = self._path(prefix)
        if self._fs.get_file_info(base).type == pafs.FileType.NotFound:
            return []
        selector = pafs.FileSelector(base, recursive=True, allow_not_found=True)
        offset = len(self._root) + 1
        return sorted(
            (
                ObjectInfo(key=info.path[offset:], size=info.size)
                for info in self._fs.get_file_info(selector)
                if info.type == pafs.FileType.File
            ),
            key=lambda obj: obj.key,
        )

    def total_bytes(self, prefix: str) -> int:
        return sum(obj.size for obj in self.list(prefix))

    def delete_prefix(self, prefix: str) -> int:
        """Delete every object under ``prefix``. Returns the number of objects removed."""
        objects = self.list(prefix)
        for obj in objects:
            self._fs.delete_file(self._path(obj.key))
        base = self._path(prefix)
        # Directory markers only exist on a real filesystem; S3 has nothing left to remove.
        if isinstance(self._fs, pafs.LocalFileSystem) and Path(base).is_dir():
            self._fs.delete_dir(base)
        return len(objects)
