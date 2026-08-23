"""An in-memory backend used by tests and for local development.

It is a faithful implementation of :class:`StorageBackend`, so migrations
exercised against it exercise exactly the same engine code paths that run
against Ceph in production.
"""

from __future__ import annotations

from collections.abc import Iterator

from library_storage.backends.base import StorageBackend, compute_etag
from library_storage.models import ObjectMeta


class InMemoryBackend(StorageBackend):
    def __init__(self, name: str = "memory") -> None:
        self.name = name
        self._data: dict[str, bytes] = {}
        self._ctype: dict[str, str] = {}

    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> ObjectMeta:
        self._data[key] = bytes(data)
        self._ctype[key] = content_type
        return self.head(key)

    def get(self, key: str) -> bytes:
        try:
            return self._data[key]
        except KeyError:
            raise KeyError(f"{self.name}: no such object {key!r}") from None

    def delete(self, key: str) -> None:
        self._data.pop(key, None)
        self._ctype.pop(key, None)

    def exists(self, key: str) -> bool:
        return key in self._data

    def head(self, key: str) -> ObjectMeta:
        if key not in self._data:
            raise KeyError(f"{self.name}: no such object {key!r}")
        data = self._data[key]
        return ObjectMeta(
            key=key,
            size=len(data),
            etag=compute_etag(data),
            content_type=self._ctype.get(key, "application/octet-stream"),
        )

    def list(self, prefix: str = "") -> Iterator[ObjectMeta]:
        for key in sorted(self._data):
            if key.startswith(prefix):
                yield self.head(key)
