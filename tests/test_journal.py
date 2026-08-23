"""Tests for the change journal that keeps migrations consistent."""

from __future__ import annotations

from library_storage.migration.journal import ChangeJournal, ChangeKind


def test_journal_records_only_when_armed():
    j = ChangeJournal()
    j.record_put("a")  # not armed yet -> ignored
    assert j.pending_count() == 0
    j.arm()
    j.record_put("a")
    assert j.pending_count() == 1


def test_arm_clears_previous_pending():
    j = ChangeJournal()
    j.arm()
    j.record_put("a")
    j.arm()
    assert j.pending_count() == 0


def test_coalesces_repeated_changes_to_same_key():
    j = ChangeJournal()
    j.arm()
    j.record_put("a")
    j.record_put("a")
    j.record_delete("a")  # latest intent wins
    batch = j.drain()
    assert len(batch) == 1
    assert batch[0].kind is ChangeKind.DELETE
    assert batch[0].key == "a"


def test_drain_clears_pending():
    j = ChangeJournal()
    j.arm()
    j.record_put("a")
    j.record_put("b")
    assert len(j.drain()) == 2
    assert j.pending_count() == 0


def test_requeue_does_not_clobber_fresher_intent():
    j = ChangeJournal()
    j.arm()
    j.record_put("a")
    batch = j.drain()
    # A newer change to 'a' arrives before the failed batch is requeued.
    j.record_delete("a")
    j.requeue(batch)
    remaining = {c.key: c.kind for c in j.drain()}
    assert remaining["a"] is ChangeKind.DELETE
