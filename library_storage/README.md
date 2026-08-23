# Ceph Storage — Live Data Migration

Zero-downtime migration of the **Library Management System's** stored
documents (scanned records, e-books, digitised archives — the kind of
material the SRS in [`srslibrary.pdf`](../srslibrary.pdf) describes the
system managing) onto a **Ceph** cluster.

The library typically starts life storing uploaded documents on the
application server's local filesystem. As the collection grows this becomes
a single point of failure and a scaling wall. Ceph solves that — replicated,
self-healing object storage — but you cannot take a library catalogue
offline for hours to copy it. This feature migrates the data **while the
system stays live**.

## How the live migration works

The engine moves data between any two storage backends through six ordered
phases, and a facade keeps the running application serving correctly the
whole time.

| Phase | What happens | App impact |
|-------|--------------|------------|
| `prepare`   | Arm a change journal, snapshot the source keyspace | none |
| `bulk_copy` | Background copy of the snapshot to Ceph (idempotent, resumable) | none — reads/writes still served |
| `catch_up`  | Replay writes journaled during the copy until the backlog drains | none |
| `verify`    | Compare **every** object by size + md5 checksum, source vs. Ceph | none |
| `cutover`   | Freeze writes, final journal drain, flip the active side to Ceph | brief write pause (last few objects only) |
| `commit`    | Ceph is authoritative; retire the journal and source | none |

Guarantees:

- **Reads always return current data** — routed to the authoritative side.
- **Writes are never lost** — before cutover they hit the source and are
  journaled (and dual-written to Ceph if the object is already there);
  after cutover they go straight to Ceph.
- **No silent corruption** — `commit` is impossible unless `verify` found
  the destination byte-for-byte equivalent across the whole keyspace.
- **Reversible** — `abort` any time before commit leaves the source live and
  untouched.

The only writer-visible pause is the final drain during `cutover`, whose
duration is the time to copy the handful of objects changed since the last
catch-up round — not the size of the library.

## Architecture

```
                       ┌────────────────────────┐
   Library Mgmt System │    MigratingStorage     │  (object-store facade)
        ───────────────►  reads: authoritative   │
                       │  writes: dual + journal  │
                       └───────────┬──────────────┘
                                   │ drives
                          ┌────────▼─────────┐
                          │   LiveMigrator   │  prepare→…→commit
                          └───┬─────────┬────┘
                    reads/copy│         │journal replay
              ┌───────────────▼──┐   ┌──▼─────────────────┐
              │  source backend  │   │  CephRGWBackend    │
              │ (local / current)│   │ (RADOS Gateway/S3) │
              └──────────────────┘   └────────────────────┘
```

`StorageBackend` is a small object-store contract (`put/get/delete/exists/
head/list`). The migrator is written purely against it, so a migration can
run between any two backends and the whole flow is testable without a
cluster. Backends provided:

- `CephRGWBackend` — talks S3 to the Ceph **RADOS Gateway** via `boto3`.
- `LocalFilesystemBackend` — the typical migration source.
- `InMemoryBackend` — demos and tests.

## Usage

### Command line

```bash
python -m library_storage.cli \
    --source-local ./var/library-uploads \
    --ceph-endpoint http://rgw.ceph.local:8080 \
    --ceph-access-key "$RGW_ACCESS_KEY" \
    --ceph-secret-key "$RGW_SECRET_KEY" \
    --ceph-bucket library-documents
```

Runs every phase, prints progress, and exits non-zero (leaving the source
authoritative) if verification fails.

### Programmatic — keeping the app live

```python
from library_storage.backends.local import LocalFilesystemBackend
from library_storage.backends.ceph import CephRGWBackend
from library_storage.migration.migrator import LiveMigrator, MigratingStorage

source = LocalFilesystemBackend("/var/library-uploads")
ceph = CephRGWBackend(
    endpoint_url="http://rgw.ceph.local:8080",
    access_key="…", secret_key="…", bucket="library-documents",
)

migrator = LiveMigrator(source, ceph)
storage = MigratingStorage(migrator)   # <- the LMS uses this everywhere

migrator.prepare()
migrator.bulk_copy()
# ... the application keeps calling storage.put()/get()/delete() throughout ...
migrator.catch_up()
migrator.verify()
migrator.cutover()
migrator.commit()
```

### Runnable demo (no cluster needed)

```bash
PYTHONPATH=. python examples/demo_live_migration.py
```

## Ceph setup notes

Create an RGW user and bucket for the library:

```bash
radosgw-admin user create --uid=library --display-name="Library Storage"
# use the returned access_key / secret_key above
```

`CephRGWBackend` creates the bucket on first use if it does not exist, uses
path-style addressing and SigV4 (what RGW expects), and reads the object
md5 from the S3 ETag for verification.

## Tests

```bash
pip install pytest
python -m pytest
```

The suite (`tests/`) covers the backend contract, journal coalescing, and
the full migration flow — including application writes and deletes performed
*during* the migration, verification failure handling, prefix scoping, and
abort/rollback. It runs against in-memory backends, exercising the exact
engine paths used against a live Ceph cluster.
