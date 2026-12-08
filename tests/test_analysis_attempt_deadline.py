"""Original attempt and saved-policy deadline fences, without dispatch/import."""

from contextlib import contextmanager
import json
from types import SimpleNamespace

import pytest

from aq_next.data import analysis_snapshot_acquisition as acquisition
from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError, build_configured_daily_paper_factories
from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard
from aq_next.data.personal_research_policy import validate_personal_research_attempt
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import BudgetRequestType, BudgetStore, BudgetedProviderError, ReservationStatus
from aq_next.providers.data import DataUsageCapability
from aq_next.providers.secret_store import ProtectedSecretStore
from test_analysis_snapshot_refresh import ACCOUNT, AT, GRANT, _usage, refresh_case  # noqa: F401


_REQUEST_ID = "CONTROLLED_MONOTONIC_DEADLINE"
_INSTRUMENT = "CN.SH.600519"
_EXPIRED = "ANALYSIS_SOURCE_REFRESH_EXPIRED"
_REVISION_CHANGED = "CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"
_START, _END = 10_000.0, 10_120.0


def _request(basis="RAW", attempt=1):
    return {
        "provider_id": AKSHARE_PROVIDER_ID, "provider_contract_id": AKSHARE_TENCENT_CONTRACT_ID,
        "domain": "MARKET", "instrument_id": _INSTRUMENT, "price_basis": basis,
        "operation": "DAILY_HISTORY", "endpoint_role": "TENCENT_DAILY", "attempt": attempt,
        "endpoint_url": "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
        "begin": "2026-10-22", "end": "2026-10-23", "wire_begin": "2026-10-22", "wire_end": "2026-10-23",
    }


class _Round:
    def __init__(self, monkeypatch):
        self.now = _START
        self.events = []
        self.cross_on = None
        # Replace the module's reference, not Python's time module or any
        # provider, trusted wall ClockReading, or BudgetStore timer.
        monkeypatch.setattr(acquisition, "time", SimpleNamespace(monotonic=self.monotonic))

    def monotonic(self):
        self.events.append(("monotonic", self.now))
        return self.now

    def mark(self, name):
        self.events.append((name, self.now))
        if name == self.cross_on:
            self.cross_on = None
            self.now = _END

    def arm(self, label):
        self.events.clear()
        self.now = _END - 0.25
        self.cross_on = label


def _guard(case, round_time, *, guard_type=acquisition.AnalysisSnapshotAttemptGuard, light=False):
    if light:
        # Same established ClockReading, exposed as an in-process cached sample.
        # Do not patch any globally shared trusted or wall-clock implementation.
        sample = case.market._clock

        class SampleOnlyClock:
            def __call__(self):
                pytest.fail("light wait must not refresh the clock")

            def commit_reading(self):
                round_time.mark("cached sample")
                return sample()

        case.market._clock = SampleOnlyClock()

    def host_current():
        round_time.mark("host")
        case.lease.assert_owner()

    def verify_sample(reading):
        assert reading == ClockReading(AT, AT, "CONTROLLED_ANALYSIS_CLOCK")
        round_time.mark("verified sample")

    def preflight(request):
        if guard_type is _DailySourceAttemptGuard:
            assert request["daily_source_request_id"] == _REQUEST_ID
            assert request["daily_instrument_ids"] == [_INSTRUMENT]
        else:
            assert request["analysis_request_id"] == _REQUEST_ID
            assert request["analysis_instrument_ids"] == [_INSTRUMENT]
        validate_personal_research_attempt(request)
        basis = request["price_basis"]
        round_time.mark("preflight " + basis)
        return {"provider_id": "CONTROLLED_LOCAL_ONLY", "price_basis": basis}

    def capability(*, source_config, max_input_bytes):
        if case.budget is None:
            case.budget = BudgetStore(case.root / "model-budget.sqlite3", profile_lease=case.lease)
        return DataUsageCapability.after_entitlement_preflight(
            store=case.budget, grant_id=GRANT, grant_version=1, account_id=ACCOUNT,
            source_config=source_config, max_input_bytes=max_input_bytes,
        )

    guard = guard_type(
        owner=case.market, instrument_ids=(_INSTRUMENT,), request_id=_REQUEST_ID,
        assert_current=host_current, preflight_data_usage=preflight,
        data_usage_capability_factory=capability, verify_source_clock=verify_sample,
        assert_wait_current=(lambda: round_time.mark("light host")) if light else None,
    )
    assert guard.deadline == _END and acquisition.ROUND_SECONDS == 120
    return guard


def _saved_personal_factory(case, monkeypatch, round_time):
    # One test-only blank AUTH/AQ source settings entry, same disposable Lease.
    # Use original settings parsing, policy revision and Lease validation. Never
    # authorize provider construction or call the platform's protected storage.
    path = case.root / "data-sources.dpapi"
    contents = ""

    def save(store, value):
        nonlocal contents
        assert store.path == path
        entries = json.loads(value)["connections"]
        assert set(entries) == {"AKSHARE"} and not any(entries["AKSHARE"]["credentials"].values())
        contents = value
        path.write_bytes(b"fixture marker, not protected contents")

    def read(store):
        assert store.path == path
        round_time.mark("settings read")
        if any(name in {"preflight RAW", "cached sample", "close action"} for name, _ in round_time.events):
            round_time.mark("final settings read")
        return contents

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    settings = DataSourceSettings(case.root, profile_lease=case.lease)
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    factory, = build_configured_daily_paper_factories(case.root, "AKSHARE", profile_lease=case.lease)
    return settings, factory


def _assert_terminal(case, guard, *statuses, code=_EXPIRED):
    assert guard.closed and len(guard.pending) == guard.attempts == len(statuses)
    assert guard.cancelled_code == (_EXPIRED if code == _EXPIRED else None)
    item_ids = [item["usage_id"] for item in guard.pending]
    for item, expected in zip(guard.pending, statuses, strict=True):
        assert item["settled"] and item["started"] is (expected is ReservationStatus.INDETERMINATE)

    def receipts():
        return [case.budget.reservation(GRANT, request_id) for request_id in item_ids]

    original = receipts()
    for record, expected in zip(original, statuses, strict=True):
        assert record.request_type is BudgetRequestType.DATA_PROVIDER_CALL
        assert record.status is expected and record.error_code == code
    usage = _usage(case)
    assert usage.used_calls == len(statuses) and usage.dispatched_calls == usage.succeeded_calls == 0
    assert usage.failed_calls == statuses.count(ReservationStatus.FAILED)
    assert usage.indeterminate_calls == statuses.count(ReservationStatus.INDETERMINATE)
    guard.fail_pending(0, "CONTROLLED_REPEAT_CLEANUP_NOT_RECORDED")
    guard.finish(success=False)
    assert receipts() == original and _usage(case) == usage
    assert not case.store.import_dir.exists() and case.runtime._issued_snapshots == {}
    assert case.worker_markers == case.daily_calls == case.financial_transport.calls == []


@pytest.mark.parametrize(("light", "cross_on", "expected"), [
    (False, "verified sample", ["host", "verified sample"]),
    (True, "cached sample", ["light host", "cached sample"]),
])
def test_expiry_after_original_current_checks_is_sticky_and_no_attempt(refresh_case, monkeypatch, light, cross_on, expected):
    timer = _Round(monkeypatch)
    guard = _guard(refresh_case, timer, light=light)
    current = guard.check_wait_current if light else guard.current
    timer.now = _END - 0.25
    current()  # same positive threshold and unchanged ClockReading
    timer.arm(cross_on)
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        current()
    assert [name for name, _ in timer.events if name != "monotonic"] == expected
    assert timer.events[-1] == ("monotonic", _END)
    latched = list(timer.events)
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        current()
    assert timer.events == latched and guard.blockers == {_EXPIRED}
    guard.finish(success=False)
    assert guard.attempts == 0 and guard.pending == [] and refresh_case.budget is None


def test_original_late_before_wire_cannot_start_or_ack(refresh_case, monkeypatch):
    case = refresh_case
    timer = _Round(monkeypatch)
    guard = _guard(case, timer)
    marks = []
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        with guard(_request()) as before_wire:
            timer.arm("preflight RAW")
            before_wire()
            marks.append("SIMULATED_BEGIN_ACK")
    assert marks == [] and timer.events[-1] == ("monotonic", _END)
    guard.finish(success=False)
    _assert_terminal(case, guard, ReservationStatus.FAILED)


def test_original_late_publish_cannot_continue_and_keeps_prior_policy_rotation(refresh_case, monkeypatch):
    case = refresh_case
    timer = _Round(monkeypatch)
    guard = _guard(case, timer)
    for attempt, basis in enumerate(("RAW", "RESEARCH_ADJUSTED"), 1):
        with guard(_request(basis, attempt)) as before_wire:
            before_wire()
            before_wire.validate_result()
    old, current = (item["capability"] for item in guard.pending)
    assert old.grant_id == current.grant_id == GRANT
    with pytest.raises(BudgetedProviderError, match="BUDGET_POLICY_STALE"):
        old.read_usage_status()
    assert current.read_usage_status().active
    timer.now = _END - 0.25
    timer.events.clear()
    guard.assert_publishable(
        after_current=lambda: timer.mark("publication context"),
    )  # exact pending checks, final current, then original context check
    assert [name for name, _ in timer.events if name != "monotonic"] == [
        "preflight RAW", "preflight RESEARCH_ADJUSTED", "host", "verified sample",
        "publication context",
    ]
    timer.arm("publication context")
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        guard.assert_publishable(
            after_current=lambda: timer.mark("publication context"),
        )
    assert timer.events[-1] == ("monotonic", _END)
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        guard.finish(success=True)
    assert not any(item["settled"] for item in guard.pending)
    guard.fail_pending(0, _EXPIRED)
    guard.finish(success=False)
    _assert_terminal(case, guard, ReservationStatus.INDETERMINATE, ReservationStatus.INDETERMINATE)


@pytest.mark.parametrize("pending_count", [0, 1])
def test_publishability_runs_final_scope_check_with_empty_or_partial_pending(
    refresh_case, monkeypatch, pending_count,
):
    case = refresh_case
    timer = _Round(monkeypatch)
    guard = _guard(case, timer)
    if pending_count:
        # Reserve one RAW request without starting the wire. A partial pending
        # set must still run the same final whole-scope publication callback.
        with guard(_request("RAW", 1)):
            pass

    timer.events.clear()
    guard.assert_publishable(after_current=lambda: timer.mark("complete source rights"))

    expected = ["preflight RAW"] if pending_count else []
    assert [name for name, _ in timer.events if name != "monotonic"] == [
        *expected, "host", "verified sample", "complete source rights",
    ]
    guard.finish(success=False)


@pytest.mark.parametrize(("phase", "started"), [("begin", False), ("result", True), ("active wait", False), ("exit", True)])
def test_personal_exact_attempt_deadline_after_original_final_saved_check(refresh_case, monkeypatch, phase, started):
    case = refresh_case
    timer = _Round(monkeypatch)
    _, factory = _saved_personal_factory(case, monkeypatch, timer)
    native = _guard(case, timer, guard_type=_DailySourceAttemptGuard, light=phase == "active wait")
    guarded = factory._personal_attempt_guard(native)
    callbacks_returned = []
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        with guarded(_request()) as check:
            assert native.pending[0]["started"] is False
            if started:
                # An in-process indication only, not an ACK or a wire attempt.
                timer.now = _END - 0.25
                check()
                assert native.pending[0]["started"] is True
            timer.arm("final settings read")
            action = {"begin": check, "result": check.validate_result, "active wait": check.check_current}.get(phase)
            if action is None:
                timer.mark("close action")
            else:
                action()
                callbacks_returned.append(phase)
    assert timer.events[-2:] == [("final settings read", _END - 0.25), ("monotonic", _END)]
    assert callbacks_returned == []
    native.finish(success=False)
    _assert_terminal(case, native, ReservationStatus.INDETERMINATE if started else ReservationStatus.FAILED)


def test_personal_idle_scope_checks_after_saved_policy_exit_without_an_attempt(refresh_case, monkeypatch):
    timer = _Round(monkeypatch)
    _, factory = _saved_personal_factory(refresh_case, monkeypatch, timer)
    native = _guard(refresh_case, timer, light=True)
    guarded = factory._personal_attempt_guard(native)
    timer.arm("final settings read")
    with pytest.raises(acquisition.AnalysisSnapshotAcquisitionError, match=_EXPIRED):
        guarded.check_wait_current()
    assert [mark for mark, _ in timer.events if mark != "monotonic"] == [
        "settings read", "light host", "cached sample", "settings read", "final settings read",
    ]
    assert timer.events[-1] == ("monotonic", _END)
    assert native.attempts == 0 and native.pending == [] and refresh_case.budget is None
    native.finish(success=False)


def test_personal_existing_post_check_refusal_does_not_record_a_start(refresh_case, monkeypatch):
    case = refresh_case
    timer = _Round(monkeypatch)
    settings, factory = _saved_personal_factory(case, monkeypatch, timer)
    native = _guard(case, timer, guard_type=_DailySourceAttemptGuard)
    guarded = factory._personal_attempt_guard(native)
    original_preflight = native.preflight

    def rotate_during_final_check(request):
        result = original_preflight(request)
        settings.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT"})
        return result

    with pytest.raises(ConfiguredDailyPaperError, match=_REVISION_CHANGED):
        with guarded(_request()) as check:
            native.preflight = rotate_during_final_check
            check()
    assert timer.now == _START  # this is the existing saved-policy refusal, not expiry
    native.finish(success=False)
    _assert_terminal(case, native, ReservationStatus.FAILED, code=_REVISION_CHANGED)


def test_personal_duck_typed_legacy_callback_does_not_get_owned_extension(refresh_case, monkeypatch):
    timer = _Round(monkeypatch)
    _, factory = _saved_personal_factory(refresh_case, monkeypatch, timer)
    calls = []

    class Legacy:
        def _assert_round_open(self):
            pytest.fail("a caller-supplied hook is not the native guard")

        def check_wait_current(self):
            calls.append("idle")

        @contextmanager
        def __call__(self, identity):
            calls.append(("enter", identity["attempt"]))

            def before_wire():  # strict old no-keyword ABI
                calls.append("begin")

            before_wire.validate_result = lambda: calls.append("result")
            before_wire.check_current = lambda: calls.append("wait")
            yield before_wire
            calls.append("exit")

    wrapped = factory._personal_attempt_guard(Legacy())
    timer.now = _END
    wrapped.check_wait_current()
    with wrapped(_request()) as check:
        check.check_current()
        check.validate_result()
        assert calls == ["idle", ("enter", 1), "wait", "result"]
        check()
    assert calls == ["idle", ("enter", 1), "wait", "result", "begin", "exit"]
    assert refresh_case.budget is None and not refresh_case.store.import_dir.exists()


@pytest.mark.parametrize("replace_after_wrapper", [False, True])
def test_personal_owned_class_refuses_substituted_callback_implementation(refresh_case, monkeypatch, replace_after_wrapper):
    timer = _Round(monkeypatch)
    _, factory = _saved_personal_factory(refresh_case, monkeypatch, timer)
    native = _guard(refresh_case, timer, guard_type=_DailySourceAttemptGuard)
    wrapped = factory._personal_attempt_guard(native) if replace_after_wrapper else None

    def substituted(*_args):
        pytest.fail("a substitute cannot issue the owned callback")

    monkeypatch.setattr(_DailySourceAttemptGuard, "__call__", substituted)
    with pytest.raises(ConfiguredDailyPaperError, match="CONFIGURED_DAILY_PAPER_CONFIG_INVALID"):
        if wrapped is None:
            factory._personal_attempt_guard(native)
        else:
            with wrapped(_request()):
                pytest.fail("substituted native callback reached before-wire admission")
    assert native.attempts == 0 and native.pending == [] and refresh_case.budget is None
