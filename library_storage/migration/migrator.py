"""The live data migration engine and its live-serving facade.

``LiveMigrator`` drives a migration between any two
:class:`~library_storage.backends.base.StorageBackend` instances through
the phases in :class:`~library_storage.models.MigrationPhase`.

``MigratingStorage`` is what the running Library Management System talks to
*during* a migration. It presents the ordinary object-store interface, but
underneath it dual-writes to source and destination and reads from whichever
side is authoritative, so users never see downtime or a half-copied library.

The design goal is a *live* migration:

* **Reads** always succeed and always return current data.
* **Writes** always succeed and are never lost, in any phase.
* **Cutover** freezes writes only for the final, tiny journal drain -- a
  window measured in the time it takes to copy the last few changed
  objects, not the whole corpus.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator

from library_storage.backends.base import StorageBackend
from library_storage.migration.journal import ChangeJournal, ChangeKind
from library_storage.models import MigrationPhase, MigrationStats, ObjectMeta

ProgressHook = Callable[[MigrationStats], None]


class MigrationError(RuntimeError):
    """Raised when a migration cannot proceed or fails verification."""


class LiveMigrator:
    """Drives a zero-downtime migration from ``source`` to ``destination``.

    Typical use::

        migrator = LiveMigrator(source, ceph_backend)
        storage = MigratingStorage(migrator)   # app talks to this
        migrator.prepare()
        migrator.bulk_copy()
        migrator.catch_up()
        migrator.verify()
        migrator.cutover()
        migrator.commit()

    Every phase is separately callable so an operator can pause, inspect
    :attr:`stats`, and resume -- or :meth:`abort` before cutover.
    """

    def __init__(
        self,
        source: StorageBackend,
        destination: StorageBackend,
        *,
        prefix: str = "",
        progress_hook: ProgressHook | None = None,
        catch_up_threshold: int = 0,
        max_catch_up_rounds: int = 100,
    ) -> None:
        if source is destination:
            raise ValueError("source and destination must differ")
        self.source = source
        self.destination = destination
        self.prefix = prefix
        self.progress_hook = progress_hook
        self.catch_up_threshold = catch_up_threshold
        self.max_catch_up_rounds = max_catch_up_rounds

        self.journal = ChangeJournal()
        self.stats = MigrationStats()
        self._inventory: dict[str, ObjectMeta] = {}
        self._write_frozen = False
        self._lock = threading.RLock()

    # -- phase: prepare ------------------------------------------------------

    def prepare(self) -> MigrationStats:
        """Arm the journal and snapshot the source keyspace.

        Ordering matters: the journal is armed *before* the inventory is
        read, so any write that races the snapshot is captured by the
        journal even if it also lands in the inventory (the catch-up drain
        is idempotent, so a redundant recopy is harmless).
        """
        with self._lock:
            self._set_phase(MigrationPhase.PREPARE)
            self.journal.arm()
            self._inventory = self.source.inventory(self.prefix)
            self.stats.objects_total = len(self._inventory)
            self.stats.bytes_total = sum(m.size for m in self._inventory.values())
            self.stats.objects_copied = 0
            self.stats.bytes_copied = 0
            self._emit()
            return self.stats

    # -- phase: bulk copy ----------------------------------------------------

    def bulk_copy(self) -> MigrationStats:
        """Copy the inventory snapshot to the destination.

        Idempotent and resumable: an object already present at the
        destination with a matching checksum is skipped, so re-running after
        an interruption only copies what is missing or changed.
        """
        with self._lock:
            if self.stats.phase not in (MigrationPhase.PREPARE, MigrationPhase.BULK_COPY):
                raise MigrationError(f"cannot bulk_copy from phase {self.stats.phase.value}")
            self._set_phase(MigrationPhase.BULK_COPY)
            for key, src_meta in self._inventory.items():
                if self._already_current(key, src_meta):
                    self.stats.objects_copied += 1
                    self.stats.bytes_copied += src_meta.size
                    self._emit()
                    continue
                self._copy_one(key)
                self.stats.objects_copied += 1
                self.stats.bytes_copied += src_meta.size
                self._emit()
            return self.stats

    # -- phase: catch up -----------------------------------------------------

    def catch_up(self) -> MigrationStats:
        """Replay journaled changes until the backlog is small and stable.

        Runs bounded rounds; each round drains the journal to the
        destination. Stops when pending changes fall to
        ``catch_up_threshold`` (default 0 -- fully drained). New writes that
        arrive mid-round are simply picked up by the next round.
        """
        with self._lock:
            if self.stats.phase not in (MigrationPhase.BULK_COPY, MigrationPhase.CATCH_UP):
                raise MigrationError(f"cannot catch_up from phase {self.stats.phase.value}")
            self._set_phase(MigrationPhase.CATCH_UP)
            for _ in range(self.max_catch_up_rounds):
                self._drain_journal()
                self.stats.journal_pending = self.journal.pending_count()
                self._emit()
                if self.stats.journal_pending <= self.catch_up_threshold:
                    return self.stats
            raise MigrationError(
                "catch-up did not converge: destination cannot keep up with "
                "the write rate. Reduce load or raise catch_up_threshold."
            )

    # -- phase: verify -------------------------------------------------------

    def verify(self) -> MigrationStats:
        """Compare every source object against the destination.

        A migration must not commit unless the destination is byte-for-byte
        equivalent (size + checksum) for the whole keyspace. Any mismatch is
        recorded and raises, keeping the source authoritative.
        """
        with self._lock:
            self._set_phase(MigrationPhase.VERIFY)
            self._drain_journal()  # settle any last changes before comparing
            self.stats.verified = 0
            self.stats.mismatches = []
            for src_meta in self.source.list(self.prefix):
                try:
                    dst_meta = self.destination.head(src_meta.key)
                except KeyError:
                    self.stats.mismatches.append(f"missing at destination: {src_meta.key}")
                    continue
                if not src_meta.matches(dst_meta):
                    self.stats.mismatches.append(
                        f"checksum/size mismatch: {src_meta.key}"
                    )
                else:
                    self.stats.verified += 1
                self._emit()
            if self.stats.mismatches:
                raise MigrationError(
                    f"verification failed for {len(self.stats.mismatches)} object(s)"
                )
            return self.stats

    # -- phase: cutover ------------------------------------------------------

    def cutover(self) -> MigrationStats:
        """Freeze writes, do the final drain, and make the destination active.

        This is the only phase that blocks writers, and only for the final
        drain of a journal that catch-up already reduced to near-empty.
        After cutover, :class:`MigratingStorage` serves reads and writes from
        the destination.
        """
        with self._lock:
            if self.stats.phase not in (MigrationPhase.VERIFY, MigrationPhase.CATCH_UP):
                raise MigrationError(f"cannot cutover from phase {self.stats.phase.value}")
            self._write_frozen = True
            try:
                self._drain_journal()
                self.stats.journal_pending = self.journal.pending_count()
                if self.stats.journal_pending:
                    raise MigrationError("journal non-empty after freeze; aborting cutover")
                self._set_phase(MigrationPhase.CUTOVER)
            finally:
                # Writes resume immediately -- now against the destination.
                self._write_frozen = False
            self._emit()
            return self.stats

    # -- phase: commit / abort ----------------------------------------------

    def commit(self) -> MigrationStats:
        """Finalise: destination is authoritative; the journal is retired."""
        with self._lock:
            if self.stats.phase != MigrationPhase.CUTOVER:
                raise MigrationError("commit is only valid after a successful cutover")
            self.journal = ChangeJournal()
            self._set_phase(MigrationPhase.COMMITTED)
            self._emit()
            return self.stats

    def abort(self) -> MigrationStats:
        """Roll back. Legal any time before commit; the source stays live."""
        with self._lock:
            if self.stats.phase in (MigrationPhase.COMMITTED,):
                raise MigrationError("cannot abort a committed migration")
            self._write_frozen = False
            self.journal = ChangeJournal()
            self._set_phase(MigrationPhase.ABORTED)
            self._emit()
            return self.stats

    # -- internals -----------------------------------------------------------

    def _already_current(self, key: str, src_meta: ObjectMeta) -> bool:
        try:
            return self.destination.head(key).matches(src_meta)
        except KeyError:
            return False

    def _copy_one(self, key: str) -> None:
        try:
            self.source.copy_object_to(key, self.destination)
        except KeyError:
            # Deleted between inventory and copy; catch-up/verify handle it.
            self.destination.delete(key)

    def _drain_journal(self) -> None:
        batch = self.journal.drain()
        failed = []
        for change in batch:
            try:
                if change.kind is ChangeKind.DELETE:
                    self.destination.delete(change.key)
                else:
                    self.source.copy_object_to(change.key, self.destination)
            except KeyError:
                # Source object vanished; mirror the deletion.
                self.destination.delete(change.key)
            except Exception:
                failed.append(change)
        if failed:
            self.journal.requeue(failed)

    def _set_phase(self, phase: MigrationPhase) -> None:
        self.stats.phase = phase

    def _emit(self) -> None:
        if self.progress_hook is not None:
            self.progress_hook(self.stats)

    # -- live routing (used by MigratingStorage) -----------------------------

    @property
    def destination_is_active(self) -> bool:
        return self.stats.phase in (MigrationPhase.CUTOVER, MigrationPhase.COMMITTED)

    @property
    def writes_frozen(self) -> bool:
        return self._write_frozen


class MigratingStorage(StorageBackend):
    """Object-store facade the application uses during a migration.

    * Before cutover: reads come from the source (authoritative); writes go
      to the source and are journaled so catch-up mirrors them to the
      destination. Once an object exists on the destination it is
      dual-written, keeping the Ceph copy warm.
    * During the cutover freeze: writes briefly block until the flip
      completes (sub-second in practice), then proceed.
    * After cutover/commit: reads and writes go straight to the destination
      (Ceph). The source can then be decommissioned.
    """

    def __init__(self, migrator: LiveMigrator, *, freeze_poll: float = 0.01) -> None:
        self.name = "migrating"
        self._m = migrator
        self._freeze_poll = freeze_poll

    def _active(self) -> StorageBackend:
        return self._m.destination if self._m.destination_is_active else self._m.source

    def _await_unfrozen(self) -> None:
        import time

        while self._m.writes_frozen:
            time.sleep(self._freeze_poll)

    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> ObjectMeta:
        self._await_unfrozen()
        if self._m.destination_is_active:
            return self._m.destination.put(key, data, content_type=content_type)
        meta = self._m.source.put(key, data, content_type=content_type)
        # Keep the destination copy warm if it already holds this key.
        if self._m.destination.exists(key):
            self._m.destination.put(key, data, content_type=content_type)
        self._m.journal.record_put(key)
        return meta

    def get(self, key: str) -> bytes:
        return self._active().get(key)

    def delete(self, key: str) -> None:
        self._await_unfrozen()
        if self._m.destination_is_active:
            self._m.destination.delete(key)
            return
        self._m.source.delete(key)
        self._m.destination.delete(key)
        self._m.journal.record_delete(key)

    def exists(self, key: str) -> bool:
        return self._active().exists(key)

    def head(self, key: str) -> ObjectMeta:
        return self._active().head(key)

    def list(self, prefix: str = "") -> Iterator[ObjectMeta]:
        return self._active().list(prefix)
