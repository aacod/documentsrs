"""Command-line entry point for live-migrating library documents to Ceph.

Example -- migrate everything under a local upload directory into a Ceph
bucket, live::

    python -m library_storage.cli \\
        --source-local ./var/library-uploads \\
        --ceph-endpoint http://rgw.ceph.local:8080 \\
        --ceph-access-key ACCESS \\
        --ceph-secret-key SECRET \\
        --ceph-bucket library-documents

The command runs the full phase sequence, printing progress, and exits
non-zero if verification fails (leaving the source authoritative).
"""

from __future__ import annotations

import argparse
import sys

from library_storage.backends.local import LocalFilesystemBackend
from library_storage.backends.memory import InMemoryBackend
from library_storage.migration.migrator import LiveMigrator, MigrationError
from library_storage.models import MigrationStats


def _build_source(args: argparse.Namespace):
    if args.source_local:
        return LocalFilesystemBackend(args.source_local, name="source-local")
    if args.source_memory:
        return InMemoryBackend(name="source-memory")
    raise SystemExit("a source is required: --source-local PATH")


def _build_destination(args: argparse.Namespace):
    if args.dest_memory:
        return InMemoryBackend(name="dest-memory")
    if not args.ceph_endpoint:
        raise SystemExit("a destination is required: --ceph-endpoint ... (or --dest-memory)")
    from library_storage.backends.ceph import CephRGWBackend

    return CephRGWBackend(
        endpoint_url=args.ceph_endpoint,
        access_key=args.ceph_access_key,
        secret_key=args.ceph_secret_key,
        bucket=args.ceph_bucket,
        region=args.ceph_region,
    )


def _print_progress(stats: MigrationStats) -> None:
    sys.stderr.write(
        f"\r[{stats.phase.value:9}] "
        f"objects {stats.objects_copied}/{stats.objects_total} "
        f"bytes {stats.bytes_copied}/{stats.bytes_total} "
        f"pending={stats.journal_pending} verified={stats.verified}   "
    )
    sys.stderr.flush()


def run_migration(migrator: LiveMigrator) -> MigrationStats:
    """Run every phase in order. Raises MigrationError on failure."""
    migrator.prepare()
    migrator.bulk_copy()
    migrator.catch_up()
    migrator.verify()
    migrator.cutover()
    return migrator.commit()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="library_storage.cli",
        description="Live-migrate Library Management System documents onto Ceph.",
    )
    src = parser.add_argument_group("source")
    src.add_argument("--source-local", metavar="PATH", help="local filesystem source root")
    src.add_argument("--source-memory", action="store_true", help="in-memory source (demo/tests)")

    dst = parser.add_argument_group("destination (Ceph RGW / S3)")
    dst.add_argument("--ceph-endpoint", help="RADOS Gateway endpoint URL")
    dst.add_argument("--ceph-access-key", default="", help="RGW access key")
    dst.add_argument("--ceph-secret-key", default="", help="RGW secret key")
    dst.add_argument("--ceph-bucket", default="library-documents", help="target bucket")
    dst.add_argument("--ceph-region", default="default", help="RGW region/zonegroup")
    dst.add_argument("--dest-memory", action="store_true", help="in-memory destination (demo/tests)")

    parser.add_argument("--prefix", default="", help="only migrate keys under this prefix")
    parser.add_argument(
        "--catch-up-threshold",
        type=int,
        default=0,
        help="max pending journal entries tolerated before cutover",
    )
    args = parser.parse_args(argv)

    source = _build_source(args)
    destination = _build_destination(args)
    migrator = LiveMigrator(
        source,
        destination,
        prefix=args.prefix,
        progress_hook=_print_progress,
        catch_up_threshold=args.catch_up_threshold,
    )

    try:
        stats = run_migration(migrator)
    except MigrationError as exc:
        sys.stderr.write("\n")
        migrator.abort()
        print(f"migration failed and was aborted: {exc}", file=sys.stderr)
        return 1

    sys.stderr.write("\n")
    print(
        f"migration committed: {stats.verified} object(s) now served from "
        f"{destination.name!r}",
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
