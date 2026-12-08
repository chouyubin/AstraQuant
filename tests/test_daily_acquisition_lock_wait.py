"""CONTROLLED wait on the shared per-owner analysis lock (D12).

The daily acquisition shares the analysis snapshot lock with the ordinary
analysis and minute-observation refresh paths, so a momentary overlap is
normal. A single non-blocking attempt turned that overlap into a failed
research round, so the acquisition now waits a bounded time before reporting
PAPER_DAILY_ACQUISITION_BUSY.

Only the lock hold is controlled here: the original owner, SOURCE rights,
attempt guard, Snapshot import and DATA settlement still run on the same
controlled in-process transport as the sibling suites, and no provider,
account or network path is touched.
"""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest

import aq_next.data.paper_daily_acquisition as daily_acquisition
from aq_next.data.paper_daily_acquisition import (
    _ANALYSIS_LOCK_WAIT_SECONDS,
    acquire_daily_snapshot_from_runtime,
)
from aq_next.data.paper_market_data import PaperMarketDataError

from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_source_consumer_binding import (  # noqa: F401 - shared fixture
    DAILY_FACTS_PURPOSE,
    daily_source_host,
)
from test_paper_daily_acquisition import (  # noqa: F401 - shared fixtures
    MODEL_SOURCE_USE,
    acquisition_case,
)

TASK_KEY = "DAILY-LOCK-WAIT-CONTROLLED"


def _controlled_host(case, monkeypatch):
    """The sibling clock seam plus the fixed clock source the host reads back."""
    # The original runtime host compares the clock's fixed source object while
    # the shared controlled clock only models the reading, so the fixed source
    # the host reads back is supplied here. It stays one inert object: the host
    # only compares its identity, so still only the clock transport seam is
    # controlled, never a stored receipt, settlement result or observation.
    _controlled_host_clock(case, monkeypatch)
    monkeypatch.setattr(
        type(case.clock), "_source",
        SimpleNamespace(server="CONTROLLED-DAILY-OWNER-CLOCK"), raising=False,
    )


class _PreHeldLock:
    """The real owner Lock, held by this thread and optionally freed later.

    A timer armed before the call could expire during the owner checks that
    run in front of the lock attempt and silently turn the wait into a
    no-op, so the short release is armed at the attempt itself. Every attempt
    and its measured block time are recorded; the delegate stays the original
    Lock so its state and release remain the production ones.
    """

    def __init__(self, real, *, release_after=None):
        self._real = real
        self._release_after = release_after
        self._held = False
        self.attempts = []
        self.waited = 0.0

    def hold(self):
        assert self._real.acquire(blocking=False) is True
        self._held = True

    def acquire(self, blocking=True, timeout=-1):
        self.attempts.append(timeout)
        if self._held and blocking and self._release_after is not None:
            threading.Thread(target=self._release_soon, daemon=True).start()
        started = time.monotonic()
        acquired = self._real.acquire(blocking=blocking, timeout=timeout)
        self.waited = time.monotonic() - started
        if acquired:
            self._held = False
        return acquired

    def _release_soon(self):
        time.sleep(self._release_after)
        self._real.release()

    def release(self):
        return self._real.release()

    @property
    def locked(self):
        return self._real.locked()


def _acquire(case):
    return acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key=TASK_KEY),
    )


def _files(case):
    store = case.market._runtime._snapshot_store
    return sorted(path.name for path in store.import_dir.glob("*.json"))


def test_momentary_analysis_lock_hold_is_waited_out_and_acquisition_succeeds(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host(case, monkeypatch)
    real = case.market._analysis_snapshot_lock
    hold = 0.15  # bounded analysis/minute overlap, well below the budget
    pre_held = _PreHeldLock(real, release_after=hold)
    monkeypatch.setattr(case.market, "_analysis_snapshot_lock", pre_held)
    files_before = _files(case)

    pre_held.hold()
    try:
        snapshot = _acquire(case)
    finally:
        if real.locked():
            real.release()

    assert pre_held.attempts == [_ANALYSIS_LOCK_WAIT_SECONDS]
    assert pre_held.waited >= hold * 0.5, pre_held.waited
    assert real.locked() is False
    assert len(_files(case)) == len(files_before) + 1
    # The waited-out acquisition is a real one: the controlled EF wire ran and
    # the original runtime receipt was recorded.
    assert sorted(call["fqt"] for call in case.daily_calls) == ["0", "1"]
    assert case.market._daily_acquisition_receipts
    assert case.market.provider is None
    assert snapshot.content_hash


def test_held_analysis_lock_times_out_into_paper_daily_acquisition_busy(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host(case, monkeypatch)
    real = case.market._analysis_snapshot_lock
    pre_held = _PreHeldLock(real)
    monkeypatch.setattr(case.market, "_analysis_snapshot_lock", pre_held)
    files_before = _files(case)

    pre_held.hold()
    try:
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_ACQUISITION_BUSY"):
            _acquire(case)
    finally:
        if real.locked():
            real.release()

    # Only a wait the whole named budget could not satisfy still becomes BUSY;
    # the holder is never displaced and nothing reached a source.
    assert pre_held.attempts == [_ANALYSIS_LOCK_WAIT_SECONDS]
    assert pre_held.waited >= _ANALYSIS_LOCK_WAIT_SECONDS * 0.9, pre_held.waited
    assert case.daily_calls == [] and case.preflight_requests == []
    assert case.factory_calls == case.usage_calls == 0 and case.budget is None
    assert _files(case) == files_before


def test_busy_failure_releases_the_analysis_lock_without_source_work(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host(case, monkeypatch)
    # The leak is what this test proves, so the budget is shortened only to
    # keep the permanent-hold case fast.
    monkeypatch.setattr(daily_acquisition, "_ANALYSIS_LOCK_WAIT_SECONDS", 0.4)
    lock = case.market._analysis_snapshot_lock
    assert lock.acquire(blocking=False) is True

    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_ACQUISITION_BUSY"):
        _acquire(case)
    lock.release()

    # A rejected round must not leave the shared lock held, and it must not
    # have started source work whose settlement would run behind it.
    assert lock.locked() is False
    assert case.daily_calls == [] and case.preflight_requests == []
    assert case.factory_calls == case.usage_calls == 0 and case.budget is None
    assert case.market._daily_acquisition_receipts == {}


def test_successful_acquisition_releases_the_analysis_lock_for_the_next_round(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host(case, monkeypatch)
    lock = case.market._analysis_snapshot_lock

    first = _acquire(case)
    assert lock.locked() is False, "successful acquisition leaked the analysis lock"
    second = _acquire(case)
    assert first.snapshot_id and second.snapshot_id
    assert lock.locked() is False, "second round leaked the analysis lock"
    assert sorted(call["fqt"] for call in case.daily_calls) == ["0", "0", "1", "1"]
