"""Runnable demo of a live migration -- no Ceph cluster required.

It seeds a source with some 'library documents', starts a migration to a
second backend, performs application writes *while the migration is in
flight* (through the live facade), then verifies, cuts over, and commits --
printing the phase-by-phase progress.

Run it with::

    python examples/demo_live_migration.py

To see the same flow against a real Ceph cluster, swap ``InMemoryBackend``
for ``CephRGWBackend`` (see ``library_storage/cli.py``).
"""

from __future__ import annotations

from library_storage.backends.memory import InMemoryBackend
from library_storage.migration.migrator import LiveMigrator, MigratingStorage
from library_storage.models import MigrationStats


def show(stats: MigrationStats) -> None:
    print(
        f"  [{stats.phase.value:9}] "
        f"copied {stats.objects_copied}/{stats.objects_total}  "
        f"pending={stats.journal_pending}  verified={stats.verified}"
    )


def main() -> None:
    source = InMemoryBackend("filesystem")     # where the library lives today
    ceph = InMemoryBackend("ceph-rgw")         # stands in for the Ceph bucket

    for i in range(8):
        source.put(f"scans/book-{i:03}.pdf", f"scan-{i}".encode(), "application/pdf")

    migrator = LiveMigrator(source, ceph, progress_hook=show)
    app_storage = MigratingStorage(migrator)   # the LMS talks to this

    print("prepare + bulk copy:")
    migrator.prepare()
    migrator.bulk_copy()

    print("application stays live -- writes during migration:")
    app_storage.put("scans/book-999.pdf", b"just-scanned", "application/pdf")
    app_storage.delete("scans/book-000.pdf")

    print("catch up + verify:")
    migrator.catch_up()
    migrator.verify()

    print("cutover + commit:")
    migrator.cutover()
    migrator.commit()

    print("\nResult: library documents now served from Ceph.")
    print("  keys on ceph:", sorted(ceph.inventory()))
    assert app_storage.get("scans/book-999.pdf") == b"just-scanned"
    assert not ceph.exists("scans/book-000.pdf")


if __name__ == "__main__":
    main()
