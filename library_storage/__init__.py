"""Storage layer for the Library Management System (Project 17860).

This package adds a document/object storage abstraction to the Library
Management System described in ``srslibrary.pdf`` and, on top of it, a
**live data migration** feature that relocates the library's stored
documents (scanned records, e-books, digitised archives) onto a Ceph
cluster while the system stays online -- no maintenance window required.

Public surface:

* :class:`library_storage.backends.base.StorageBackend` -- backend contract.
* :class:`library_storage.backends.ceph.CephRGWBackend` -- Ceph RADOS
  Gateway (S3) backend.
* :class:`library_storage.migration.migrator.LiveMigrator` -- the live
  migration engine.
* :class:`library_storage.migration.migrator.MigratingStorage` -- a storage
  facade the running application talks to while a migration is in flight; it
  keeps reads and writes serving correctly throughout every phase.
"""

from library_storage.models import (
    MigrationPhase,
    MigrationStats,
    ObjectMeta,
)

__all__ = [
    "MigrationPhase",
    "MigrationStats",
    "ObjectMeta",
]

__version__ = "1.0.0"
