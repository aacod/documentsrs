"""A change journal that keeps a live migration consistent.

While the bulk copy runs, the application keeps serving: librarians add
scanned records, delete superseded ones, replace damaged scans. Those
mutations must reach the destination too, or the Ceph copy would be stale
the moment it finished.

The journal records every mutation (a ``put`` or ``delete`` on a key) that
happens after the inventory snapshot is taken. The migrator drains it
repeatedly during the catch-up phase and one final time under a write
freeze at cutover, so the destination converges on the source exactly.

The journal deliberately stores only *keys*, not payloads: the freshest
bytes are always re-read from the source at drain time, which keeps memory
bounded and makes repeated drains idempotent.
"""

from __future__ import annotations

import enum
import threading
from dataclasses import dataclass


class ChangeKind(str, enum.Enum):
    PUT = "put"
    DELETE = "delete"


@dataclass(frozen=True)
class Change:
    kind: ChangeKind
    key: str


class ChangeJournal:
    """Thread-safe, coalescing journal of pending mutations.

    Coalescing: repeated changes to the same key collapse to the latest
    intent (a later delete supersedes an earlier put and vice versa), so the
    drain cost is bounded by the number of *distinct* changed keys, not the
    number of writes.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pending: dict[str, ChangeKind] = {}
        self._armed = False

    def arm(self) -> None:
        """Begin recording. Called once the inventory snapshot is taken."""
        with self._lock:
            self._armed = True
            self._pending.clear()

    def record_put(self, key: str) -> None:
        with self._lock:
            if self._armed:
                self._pending[key] = ChangeKind.PUT

    def record_delete(self, key: str) -> None:
        with self._lock:
            if self._armed:
                self._pending[key] = ChangeKind.DELETE

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def drain(self) -> list[Change]:
        """Atomically take and clear the current batch of pending changes."""
        with self._lock:
            batch = [Change(kind, key) for key, kind in self._pending.items()]
            self._pending.clear()
            return batch

    def requeue(self, changes: list[Change]) -> None:
        """Put changes back (e.g. a drain failed) without losing newer intent."""
        with self._lock:
            for change in changes:
                # Do not clobber a fresher intent recorded since the drain.
                self._pending.setdefault(change.key, change.kind)
