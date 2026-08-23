"""A local-filesystem backend.

This is the storage the Library Management System typically starts life on:
uploaded documents dropped under a directory on the application server. It
is also the realistic *source* of a migration onto Ceph.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path

from library_storage.backends.base import StorageBackend, compute_etag
from library_storage.models import ObjectMeta


class LocalFilesystemBackend(StorageBackend):
    """Stores each object as a file, plus a sidecar ``.meta`` JSON file.

    Keys may contain ``/`` and are mapped to a nested directory layout. The
    root directory is created on demand.
    """

    def __init__(self, root: str | os.PathLike[str], name: str = "local") -> None:
        self.name = name
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        # Keep keys inside the root; reject traversal.
        p = (self.root / key).resolve()
        if not str(p).startswith(str(self.root.resolve())):
            raise ValueError(f"key escapes storage root: {key!r}")
        return p

    def _meta_path(self, key: str) -> Path:
        p = self._path(key)
        return p.with_name(p.name + ".meta")

    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> ObjectMeta:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        self._meta_path(key).write_text(json.dumps({"content_type": content_type}))
        return self.head(key)

    def get(self, key: str) -> bytes:
        try:
            return self._path(key).read_bytes()
        except FileNotFoundError:
            raise KeyError(f"{self.name}: no such object {key!r}") from None

    def delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)
        self._meta_path(key).unlink(missing_ok=True)

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def head(self, key: str) -> ObjectMeta:
        path = self._path(key)
        if not path.is_file():
            raise KeyError(f"{self.name}: no such object {key!r}")
        content_type = "application/octet-stream"
        meta_path = self._meta_path(key)
        if meta_path.is_file():
            try:
                content_type = json.loads(meta_path.read_text()).get(
                    "content_type", content_type
                )
            except (ValueError, OSError):
                pass
        data = path.read_bytes()
        return ObjectMeta(
            key=key,
            size=len(data),
            etag=compute_etag(data),
            content_type=content_type,
        )

    def list(self, prefix: str = "") -> Iterator[ObjectMeta]:
        root = self.root.resolve()
        for dirpath, _dirs, files in os.walk(root):
            for fname in sorted(files):
                if fname.endswith(".meta"):
                    continue
                full = Path(dirpath) / fname
                key = str(full.relative_to(root)).replace(os.sep, "/")
                if key.startswith(prefix):
                    yield self.head(key)
