"""Storage backends for the Library Management System."""

from library_storage.backends.base import StorageBackend, compute_etag
from library_storage.backends.local import LocalFilesystemBackend
from library_storage.backends.memory import InMemoryBackend

__all__ = [
    "StorageBackend",
    "compute_etag",
    "LocalFilesystemBackend",
    "InMemoryBackend",
    "CephRGWBackend",
]


def __getattr__(name: str):
    # Lazy so importing the package never hard-requires boto3.
    if name == "CephRGWBackend":
        from library_storage.backends.ceph import CephRGWBackend

        return CephRGWBackend
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
