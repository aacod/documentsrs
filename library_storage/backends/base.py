"""The storage backend contract.

Every concrete backend (local filesystem, in-memory, Ceph RGW) implements
this small object-store interface. The migration engine is written purely
against this contract, which is what lets a live migration run between any
two backends -- and lets the whole thing be tested without a real cluster.
"""

from __future__ import annotations

import abc
import hashlib
from collections.abc import Iterator

from library_storage.models import ObjectMeta


def compute_etag(data: bytes) -> str:
    """Content checksum used across backends (md5 hex, S3-compatible)."""
    return hashlib.md5(data).hexdigest()


class StorageBackend(abc.ABC):
    """A minimal key/blob object store."""

    #: Human-readable name, used in logs and migration reports.
    name: str = "backend"

    @abc.abstractmethod
    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> ObjectMeta:
        """Store ``data`` under ``key``, overwriting any existing object."""

    @abc.abstractmethod
    def get(self, key: str) -> bytes:
        """Return the bytes stored under ``key``.

        Raises :class:`KeyError` if the object does not exist.
        """

    @abc.abstractmethod
    def delete(self, key: str) -> None:
        """Remove ``key``. A no-op if the object is already absent."""

    @abc.abstractmethod
    def exists(self, key: str) -> bool:
        """Return whether ``key`` is present."""

    @abc.abstractmethod
    def head(self, key: str) -> ObjectMeta:
        """Return metadata for ``key`` without transferring its body.

        Raises :class:`KeyError` if the object does not exist.
        """

    @abc.abstractmethod
    def list(self, prefix: str = "") -> Iterator[ObjectMeta]:
        """Yield metadata for every object whose key starts with ``prefix``."""

    # -- convenience ---------------------------------------------------------

    def inventory(self, prefix: str = "") -> dict[str, ObjectMeta]:
        """Snapshot the keyspace as ``{key: ObjectMeta}``."""
        return {meta.key: meta for meta in self.list(prefix)}

    def copy_object_to(self, key: str, dest: "StorageBackend") -> ObjectMeta:
        """Copy a single object into ``dest`` and return the written meta."""
        src_meta = self.head(key)
        data = self.get(key)
        return dest.put(key, data, content_type=src_meta.content_type)
