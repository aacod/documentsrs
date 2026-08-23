"""Value objects shared across the storage and migration layers."""

from __future__ import annotations

import enum
from dataclasses import dataclass, field


class MigrationPhase(str, enum.Enum):
    """Lifecycle of a live migration.

    The phases run in order. A migration may be aborted from any phase up
    to (and including) ``VERIFY``; once ``CUTOVER`` succeeds the destination
    is authoritative and only :meth:`commit` finalises it.
    """

    IDLE = "idle"
    PREPARE = "prepare"          # inventory the source, arm the change journal
    BULK_COPY = "bulk_copy"      # background copy of the inventory snapshot
    CATCH_UP = "catch_up"        # replay writes journaled during bulk copy
    VERIFY = "verify"            # checksum/size compare source vs destination
    CUTOVER = "cutover"          # quiesce writes, final drain, flip active side
    COMMITTED = "committed"      # destination is authoritative, source retired
    ABORTED = "aborted"          # rolled back, source remains authoritative
    FAILED = "failed"            # unrecoverable error, operator must intervene


@dataclass(frozen=True)
class ObjectMeta:
    """Metadata describing a single stored object.

    ``etag`` is a content checksum (md5 hex digest) used both for
    integrity verification after copy and to detect whether an object
    changed while the migration was running.
    """

    key: str
    size: int
    etag: str
    content_type: str = "application/octet-stream"

    def matches(self, other: "ObjectMeta") -> bool:
        """Two copies of an object are equal when size and checksum agree."""
        return self.size == other.size and self.etag == other.etag


@dataclass
class MigrationStats:
    """Mutable progress counters, surfaced to operators and tests."""

    phase: MigrationPhase = MigrationPhase.IDLE
    objects_total: int = 0
    objects_copied: int = 0
    bytes_total: int = 0
    bytes_copied: int = 0
    journal_pending: int = 0
    verified: int = 0
    mismatches: list[str] = field(default_factory=list)
    error: str | None = None

    @property
    def copy_fraction(self) -> float:
        if self.bytes_total == 0:
            return 1.0
        return self.bytes_copied / self.bytes_total

    def as_dict(self) -> dict:
        return {
            "phase": self.phase.value,
            "objects_total": self.objects_total,
            "objects_copied": self.objects_copied,
            "bytes_total": self.bytes_total,
            "bytes_copied": self.bytes_copied,
            "copy_fraction": round(self.copy_fraction, 4),
            "journal_pending": self.journal_pending,
            "verified": self.verified,
            "mismatches": list(self.mismatches),
            "error": self.error,
        }
