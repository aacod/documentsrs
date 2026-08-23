"""End-to-end tests for the live migration engine.

These run entirely against in-memory backends, so they cover exactly the
engine logic that drives a real source -> Ceph migration, without needing a
cluster.
"""

from __future__ import annotations

import pytest

from library_storage.backends.memory import InMemoryBackend
from library_storage.migration.migrator import (
    LiveMigrator,
    MigratingStorage,
    MigrationError,
)
from library_storage.models import MigrationPhase


def seed(backend, n=5):
    for i in range(n):
        backend.put(f"docs/record-{i:03}.pdf", f"body-{i}".encode(), "application/pdf")


def full_run(migrator):
    migrator.prepare()
    migrator.bulk_copy()
    migrator.catch_up()
    migrator.verify()
    migrator.cutover()
    return migrator.commit()


def test_happy_path_migrates_all_objects():
    src, dst = InMemoryBackend("src"), InMemoryBackend("dst")
    seed(src, 5)
    m = LiveMigrator(src, dst)
    stats = full_run(m)
    assert stats.phase is MigrationPhase.COMMITTED
    assert stats.verified == 5
    assert src.inventory().keys() == dst.inventory().keys()
    for key in src.inventory():
        assert src.get(key) == dst.get(key)


def test_bulk_copy_is_idempotent_and_resumable():
    src, dst = InMemoryBackend(), InMemoryBackend()
    seed(src, 3)
    m = LiveMigrator(src, dst)
    m.prepare()
    m.bulk_copy()
    # Running again should copy nothing new but still succeed.
    m.bulk_copy()
    assert dst.inventory().keys() == src.inventory().keys()


def test_writes_during_migration_reach_destination_via_journal():
    src, dst = InMemoryBackend(), InMemoryBackend()
    seed(src, 3)
    m = LiveMigrator(src, dst)
    storage = MigratingStorage(m)

    m.prepare()
    m.bulk_copy()
    # A librarian adds and deletes documents mid-migration through the facade.
    storage.put("docs/new-arrival.pdf", b"fresh", "application/pdf")
    storage.delete("docs/record-000.pdf")

    m.catch_up()
    m.verify()  # would raise if journal changes were not mirrored
    m.cutover()
    stats = m.commit()

    assert stats.phase is MigrationPhase.COMMITTED
    assert dst.exists("docs/new-arrival.pdf")
    assert not dst.exists("docs/record-000.pdf")


def test_verify_fails_on_divergence_and_keeps_source_authoritative():
    src, dst = InMemoryBackend(), InMemoryBackend()
    seed(src, 2)
    m = LiveMigrator(src, dst)
    m.prepare()
    m.bulk_copy()
    # Corrupt the destination behind the engine's back.
    dst.put("docs/record-000.pdf", b"corrupted")
    with pytest.raises(MigrationError):
        m.verify()
    assert m.stats.mismatches
    # Never cut over on a failed verify.
    assert not m.destination_is_active


def test_reads_follow_authoritative_side_across_cutover():
    src, dst = InMemoryBackend(), InMemoryBackend()
    src.put("k", b"v1")
    m = LiveMigrator(src, dst)
    storage = MigratingStorage(m)

    assert storage.get("k") == b"v1"          # pre-migration: source
    m.prepare(); m.bulk_copy(); m.catch_up(); m.verify()
    assert storage.get("k") == b"v1"          # still source before cutover
    m.cutover(); m.commit()
    assert storage.get("k") == b"v1"          # now served from destination
    # Post-commit writes land on the destination only.
    storage.put("k", b"v2")
    assert dst.get("k") == b"v2"


def test_abort_before_cutover_leaves_source_live():
    src, dst = InMemoryBackend(), InMemoryBackend()
    seed(src, 2)
    m = LiveMigrator(src, dst)
    m.prepare()
    m.bulk_copy()
    m.abort()
    assert m.stats.phase is MigrationPhase.ABORTED
    assert not m.destination_is_active


def test_cannot_commit_without_cutover():
    src, dst = InMemoryBackend(), InMemoryBackend()
    seed(src, 1)
    m = LiveMigrator(src, dst)
    m.prepare()
    m.bulk_copy()
    with pytest.raises(MigrationError):
        m.commit()


def test_source_and_destination_must_differ():
    b = InMemoryBackend()
    with pytest.raises(ValueError):
        LiveMigrator(b, b)


def test_prefix_scopes_the_migration():
    src, dst = InMemoryBackend(), InMemoryBackend()
    src.put("include/a", b"1")
    src.put("exclude/b", b"2")
    m = LiveMigrator(src, dst, prefix="include/")
    full_run(m)
    assert dst.exists("include/a")
    assert not dst.exists("exclude/b")


def test_progress_hook_is_invoked():
    src, dst = InMemoryBackend(), InMemoryBackend()
    seed(src, 2)
    seen = []
    m = LiveMigrator(src, dst, progress_hook=lambda s: seen.append(s.phase))
    full_run(m)
    assert MigrationPhase.BULK_COPY in seen
    assert MigrationPhase.COMMITTED in seen
