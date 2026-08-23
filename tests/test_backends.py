"""Backend contract tests, run against every non-cluster backend."""

from __future__ import annotations

import pytest

from library_storage.backends.local import LocalFilesystemBackend
from library_storage.backends.memory import InMemoryBackend


@pytest.fixture(params=["memory", "local"])
def backend(request, tmp_path):
    if request.param == "memory":
        return InMemoryBackend()
    return LocalFilesystemBackend(tmp_path / "store")


def test_put_get_roundtrip(backend):
    meta = backend.put("books/dune.pdf", b"spice", content_type="application/pdf")
    assert meta.key == "books/dune.pdf"
    assert meta.size == 5
    assert meta.content_type == "application/pdf"
    assert backend.get("books/dune.pdf") == b"spice"


def test_head_reports_checksum_and_size(backend):
    backend.put("a.txt", b"hello world")
    meta = backend.head("a.txt")
    assert meta.size == 11
    # md5("hello world")
    assert meta.etag == "5eb63bbbe01eeed093cb22bb8f5acdc3"


def test_missing_get_raises_keyerror(backend):
    with pytest.raises(KeyError):
        backend.get("nope")
    with pytest.raises(KeyError):
        backend.head("nope")


def test_exists_and_delete(backend):
    backend.put("x", b"1")
    assert backend.exists("x")
    backend.delete("x")
    assert not backend.exists("x")
    # delete is idempotent
    backend.delete("x")


def test_list_and_inventory_by_prefix(backend):
    backend.put("docs/a", b"1")
    backend.put("docs/b", b"22")
    backend.put("other/c", b"333")
    keys = {m.key for m in backend.list("docs/")}
    assert keys == {"docs/a", "docs/b"}
    inv = backend.inventory()
    assert set(inv) == {"docs/a", "docs/b", "other/c"}


def test_copy_object_to(backend):
    dest = InMemoryBackend(name="dest")
    backend.put("k", b"payload", content_type="text/plain")
    meta = backend.copy_object_to("k", dest)
    assert meta.content_type == "text/plain"
    assert dest.get("k") == b"payload"


def test_local_backend_rejects_traversal(tmp_path):
    backend = LocalFilesystemBackend(tmp_path / "store")
    with pytest.raises(ValueError):
        backend.put("../escape", b"x")
