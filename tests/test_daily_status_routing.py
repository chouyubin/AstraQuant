"""Original local DAILY status confirmation and wait, without a running App."""
import base64
import hashlib
from dataclasses import replace
import json
from threading import RLock
from types import MethodType, SimpleNamespace

import pytest

from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.paper_daily_order_facts import resolve_daily_order_facts
from aq_next.data.paper_daily_source_consumer import daily_order_event
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT
from aq_next.execution.evidence_backoff import EvidenceBackoff
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_application import PaperApplication, _daily_missing_before_completion, _fill_command_key
from aq_next.paper_session import create_paper_runtime, recover_paper_runtime
from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING, LedgerError, PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_paper_daily_order_facts import DAY, DAYS, DECISION, INSTRUMENT_ID, ControlledClock
from test_snapshot_source_evidence import CUTOFF, _case
from test_transaction_ledger import make as make_nondaily, terms as nondaily_terms


LATE = "2026-09-22T08:00:00+08:00"
STRATEGY = "CONTROLLED-DAILY-STATUS"


def _accepted(profile, lease):
    policy = paper_default_daily_policy_from_config(
        policy_id="controlled-daily-status", known_at=DECISION,
        instruments=("600000.SH",), max_order_quantity=1000, max_position_lots=10,
        max_cash_fraction="0.20", participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    clock = ControlledClock()
    store = PaperLedgerStore(
        profile / "paper.sqlite3", policies={policy.policy_id: policy},
        calendars={"controlled-calendar": DAYS}, profile_lease=lease, clock=clock,
    )
    store.initialize("controlled-daily-status-account", "100000.00", origin="PAPER_DEFAULT")
    store.control("controlled-start", store.snapshot()["version"], "resume")
    terms = daily_order_terms(
        policy, instrument_id=INSTRUMENT_ID, side="BUY", quantity=100, target_date=DAY,
        decision_at=DECISION, knowledge_cutoff=DECISION, trading_days=DAYS,
        calendar_id="controlled-calendar", strategy_id=STRATEGY, limit_price="10.00",
    )
    receipt = store.accept("controlled-initial-accept", store.snapshot()["version"], terms)
    assert receipt["state"] == "ACCEPTED" and receipt["timing_status"] == "VERIFIED"
    return store, clock, terms, receipt["order_id"]


def _cold_snapshot(store):
    document, _, _ = _case()
    saved = store.import_json(canonical(document), knowledge_cutoff=CUTOFF, source_origin=SourceOrigin.OBSERVED_FREE)
    return store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)


def _conflicting_snapshot(store):
    # Corrupt only an original cold fixture's in-memory evidence body so
    # the production validator, not a stub, supplies the CONFLICT code.
    cold = _cold_snapshot(store)
    evidence = json.loads(cold.source_evidence_json)
    first_hash = next(iter(evidence["bodies"]))
    evidence["bodies"][first_hash] = base64.b64encode(b'{"rc":1}').decode("ascii")
    return replace(cold, source_evidence_json=canonical(evidence))


def _native_runtime(ledger, *, recover=False):
    profile, lease = ledger.path.parent, ledger.profile_lease
    snapshots = SnapshotStore(profile / "imports", profile_lease=lease)
    coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=lease)

    def no_research():
        pytest.fail("this local component does not use a model or research clock")

    factory = recover_paper_runtime if recover else create_paper_runtime
    runtime = factory(
        profile_dir=profile, profile_lease=lease, snapshot_store=snapshots, budget_client=object(),
        ledger=ledger, coordinator=coordinator, strategy_version=STRATEGY,
        configuration_digest="a" * 64, research_clock=no_research,
    )
    return runtime, coordinator, snapshots


def _proof(runtime, jobs, ledger):
    return runtime.read_ledger(), ledger.event_facts(), jobs.event_facts(), runtime._session_store.load()


def _assert_nonfinancial_status(before, after, order_id, status, evidence):
    assert after["orders"][order_id] == dict(
        before["orders"][order_id], state=status, result={"reason": evidence["kind"], "evidence": evidence},
    )
    assert after["version"] == before["version"] + 1
    for field in ("cash", "available_cash", "lots", "realized_pnl", "policy_bindings", "calendar_bindings", "tail_enabled"):
        assert after[field] == before[field]


@pytest.mark.parametrize(("kind", "code", "order_state"), [
    ("MISSING", "DAILY_OPEN_SOURCE_EVIDENCE_MISSING", "AWAITING_EVIDENCE"),
    ("CONFLICT", "DAILY_OPEN_SOURCE_EVIDENCE_INVALID", "UNRESOLVED"),
])
def test_exact_late_status_keeps_original_ledger_session_and_cold_replay(tmp_path, kind, code, order_state):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, terms, order_id = _accepted(tmp_path, lease)
        runtime, coordinator, snapshots = _native_runtime(ledger)
        previous = _proof(runtime, coordinator, ledger)
        before = previous[0]
        clock.value = LATE
        evidence = resolve_daily_order_facts(
            ledger_snapshot=before, order_id=order_id,
            source_snapshot=None if kind == "MISSING" else _conflicting_snapshot(snapshots), reading=clock(),
        )
        assert evidence == {
            "kind": kind, "origin": "OBSERVED_FREE", "definition": "LOCAL_DAILY_EVIDENCE_STATUS",
            "code": code, "instrument_id": INSTRUMENT_ID, "target_date": DAY,
            "policy_id": terms.policy_id, "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
            "available_at": LATE, "execution_policy_digest": before["orders"][order_id]["execution_policy_digest"],
        }
        key = _fill_command_key(order_id, evidence)
        receipt = runtime.confirm(key, order_id, evidence)
        persisted = _proof(runtime, coordinator, ledger)
        _assert_nonfinancial_status(before, persisted[0], order_id, order_state, evidence)
        assert receipt["state"] == order_state and receipt["version"] == persisted[0]["version"]
        assert receipt["fill_progress"] == before["orders"][order_id]["fill_progress"]
        recorded = ledger.command_receipt(key)
        assert recorded["status"] == "COMMITTED" and recorded["result"] == receipt
        assert recorded["request"] == {
            "expected_version": before["version"],
            "payload": {"action": "CONFIRM", "order_id": order_id, "evidence": evidence},
        }
        prefix = previous[2]["rows"]
        assert persisted[2]["rows"][:len(prefix)] == prefix
        job, = persisted[2]["rows"][len(prefix):]
        assert job["key"] == "confirm:" + key and job["body"] == {"order_id": order_id, "evidence": evidence}
        (session_key, label, handle, _, _), = persisted[3][1]
        assert (session_key, label) == ("confirmation:" + key, "CONFIRMATION")
        assert handle["event_evidence"] == evidence and handle["receipt"] == receipt
        assert runtime.confirm(key, order_id, dict(evidence)) == receipt
        assert _proof(runtime, coordinator, ledger) == persisted
        policies, calendars = ledger.policies, ledger.calendars
    assert lease.lifecycle_state == "CLOSED"

    # Cold stand-alone owners on the same disposable profile, not App startup.
    with ProfileLease.acquire(tmp_path) as next_lease:
        reopened = PaperLedgerStore(ledger.path, policies=policies, calendars=calendars, profile_lease=next_lease, clock=clock)
        recovered, jobs, _ = _native_runtime(reopened, recover=True)
        assert recovered.confirm(key, order_id, dict(evidence)) == receipt
        with pytest.raises(ApplicationRuntimeError, match="CONFIRMATION_REPLAY_CONFLICT"):
            recovered.confirm(key, order_id, dict(evidence, code="DAILY_OPEN_CHANGED"))
        assert _proof(recovered, jobs, reopened) == persisted
    assert next_lease.lifecycle_state == "CLOSED"


def test_exact_status_next_to_mode_shape_and_locked_availability_refusals(tmp_path):
    class Lookalike(dict):
        pass

    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, _, order_id = _accepted(tmp_path, lease)
        runtime, jobs, _ = _native_runtime(ledger)
        before = _proof(runtime, jobs, ledger)
        clock.value = LATE
        evidence = resolve_daily_order_facts(ledger_snapshot=before[0], order_id=order_id, source_snapshot=None, reading=clock())
        bad = [
            dict(evidence, price="1.00"), dict(evidence, simulation_quantity=999),
            dict(evidence, fees="0.00"), dict(evidence, execution_mode="LIVE"),
            dict(evidence, kind="EVENT"), dict(evidence, definition="OTHER"),
            dict(evidence, available_at="2026-09-22T00:00:00Z"),
            dict(evidence, available_at="2026-09-22T08:00:00"),
            dict(evidence, execution_policy_digest=evidence["execution_policy_digest"].upper()),
            dict(evidence, target_date=DAY.replace("-", "")), dict(evidence, instrument_id="600000.SH"),
            dict(evidence, code="not_a_code"), dict(evidence, code=True), Lookalike(evidence),
            {key: val for key, val in evidence.items() if key != "code"},
        ]
        for index, packet in enumerate(bad):
            with pytest.raises(ApplicationRuntimeError, match="PAPER_SIMULATION_MODE_REQUIRED"):
                runtime.confirm(f"invalid-envelope-{index}", order_id, packet)
        assert _proof(runtime, jobs, ledger) == before

        # A labelled EVENT uses the old path and its real financial validator.
        with pytest.raises(LedgerError, match="PAPER_DAILY_BAR_EVIDENCE_INVALID"):
            runtime.confirm("labelled-fake-event", order_id, dict(evidence, kind="EVENT", execution_mode="PAPER_SIMULATION"))
        with pytest.raises(LedgerError, match="EVENT_BINDING_INVALID"):
            runtime.confirm("wrong-order-policy", order_id, dict(evidence, policy_id="foreign"))
        with pytest.raises(LedgerError, match="EVENT_BINDING_INVALID"):
            runtime.confirm("wrong-order-digest", order_id, dict(evidence, execution_policy_digest="f" * 64))
        clock.value = "2026-09-22T07:59:59+08:00"
        key = _fill_command_key(order_id, evidence)
        with pytest.raises(LedgerError, match="EVENT_NOT_YET_KNOWN"):
            runtime.confirm(key, order_id, evidence)
        assert ledger.command_receipt(key)["status"] == "ABSENT"
        assert runtime.read_ledger() == before[0] and runtime._session_store.load() == before[3]
        # Same original Coordinator plan, same bytes, exactly at knowledge time.
        clock.value = LATE
        assert runtime.confirm(key, order_id, evidence)["state"] == "AWAITING_EVIDENCE"


def test_new_route_refuses_non_daily_book_and_old_direct_status_still_works(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        store, clock = make_nondaily(tmp_path, profile_lease=lease)
        order_terms = nondaily_terms(instrument_id=INSTRUMENT_ID)
        order_id = store.accept("non-daily-order", store.snapshot()["version"], order_terms)["order_id"]
        runtime, _, _ = _native_runtime(store)
        before = runtime.read_ledger()
        clock.value = "2026-09-15T16:00:00+08:00"
        evidence = dict(
            kind="MISSING", origin="OBSERVED_FREE", definition="LOCAL_DAILY_EVIDENCE_STATUS",
            code="DAILY_OPEN_SOURCE_EVIDENCE_MISSING", instrument_id=INSTRUMENT_ID,
            target_date=order_terms.target_date, policy_id=order_terms.policy_id, timing_policy_id=DAILY_NEXT_OPEN_TIMING,
            available_at=clock.value, execution_policy_digest="a" * 64,
        )
        with pytest.raises(LedgerError, match="PAPER_DAILY_STATUS_ORDER_BINDING_INVALID"):
            runtime.confirm("not-a-daily-status", order_id, evidence)
        assert runtime.read_ledger() == before and runtime._session_store.load()[1] == []
        assert store.command_receipt("not-a-daily-status")["status"] == "ABSENT"

    legacy = tmp_path / "legacy-direct"
    legacy.mkdir()
    with ProfileLease.acquire(legacy) as lease:
        ledger, clock, _, order_id = _accepted(legacy, lease)
        before = ledger.snapshot()
        clock.value = LATE
        status = resolve_daily_order_facts(ledger_snapshot=before, order_id=order_id, source_snapshot=None, reading=clock())
        status.pop("definition")
        status.pop("code")  # Legacy original direct Ledger DTO, never the new Runtime route.
        result = ledger.confirm("unflagged-direct", before["version"], order_id, status)
        assert result["state"] == "AWAITING_EVIDENCE"
        _assert_nonfinancial_status(before, ledger.snapshot(), order_id, "AWAITING_EVIDENCE", status)


def test_genuine_held_exit_missing_retains_sell_allocation(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, terms, first = _accepted(tmp_path, lease)
        snapshots = SnapshotStore(tmp_path / "imports", profile_lease=lease)
        clock.value = f"{DAY}T16:01:00+08:00"
        seed = resolve_daily_order_facts(
            ledger_snapshot=ledger.snapshot(), order_id=first, source_snapshot=_cold_snapshot(snapshots), reading=clock(),
        )
        assert seed["kind"] == "EVENT"
        assert ledger.confirm("controlled-create-held-lot", ledger.snapshot()["version"], first, seed)["state"] == "FILLED"
        original_policy = ledger.policies[terms.policy_id]
        exit_policy = build_daily_held_exit_policy(
            original_daily_policy=original_policy, current_risk_policy=original_policy,
            held_instrument_ids=(INSTRUMENT_ID,), policy_id="controlled-held-exit-status",
            calendar_id=terms.calendar_id, calendar_digest=hashlib.sha256(canonical(list(DAYS)).encode()).hexdigest(),
            scope_id="controlled-root-scope", configuration_id="a" * 64,
        )
        assert exit_policy.manifest()["implementation"] == "paper-default-policy/11"
        ledger.policies[exit_policy.policy_id] = exit_policy
        ledger.bind_execution_policy("original-exit-bind", ledger.snapshot()["version"], policy=exit_policy,
                                     calendar_id=terms.calendar_id, calendar_days=DAYS)
        close = daily_order_terms(
            exit_policy, instrument_id=INSTRUMENT_ID, side="SELL", quantity=100, target_date=DAYS[2],
            decision_at=clock.value, knowledge_cutoff=clock.value, trading_days=DAYS,
            calendar_id=terms.calendar_id, strategy_id=STRATEGY, limit_price="10.00",
        )
        order_id = ledger.accept("controlled-accepted-held-exit", ledger.snapshot()["version"], close)["order_id"]
        runtime, _, _ = _native_runtime(ledger)
        before = runtime.read_ledger()
        assert before["lots"] and before["orders"][order_id]["lot_allocations"]
        clock.value = f"{DAYS[2]}T15:35:00+08:00"
        evidence = resolve_daily_order_facts(ledger_snapshot=before, order_id=order_id, source_snapshot=None, reading=clock())
        assert runtime.confirm(_fill_command_key(order_id, evidence), order_id, evidence)["state"] == "AWAITING_EVIDENCE"
        _assert_nonfinancial_status(before, runtime.read_ledger(), order_id, "AWAITING_EVIDENCE", evidence)


def test_original_bare_worker_discards_cached_early_status_and_only_follows_a_fill(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, _, order_id = _accepted(tmp_path, lease)
        runtime, jobs, snapshots = _native_runtime(ledger)
        before = _proof(runtime, jobs, ledger)
        source_calls, maintenance = [], []
        timer = SimpleNamespace(now=0)
        market = SimpleNamespace(_reading=clock)
        cold = None

        def resolve(book, key):
            if clock.value < f"{DAY}T15:35:00+08:00":
                return daily_order_event(market, book, key)  # no owner or acquisition on this original early path
            source_calls.append(clock.value)
            return resolve_daily_order_facts(ledger_snapshot=book, order_id=key, source_snapshot=cold, reading=clock())

        market.resolve_daily_order = resolve
        # No App is constructed. The original deterministic pump body runs on
        # an inert holder with original Runtime and Ledger order validation.
        host = SimpleNamespace(
            _runtime=runtime, _profile_lease=lease, _event_resolver=None, _lock=RLock(),
            _evidence_backoff=EvidenceBackoff(timer=lambda: timer.now),
            _spec=SimpleNamespace(account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7", paper_fill_ready=False),
            _daily_pending_fill_market_owner=lambda: market,
            _maintain_daily_scope_held_exit_bindings=lambda: maintenance.append(runtime.read_ledger()["orders"][order_id]["state"]),
        )
        host._daily_pending_fill_order_is_bound = MethodType(PaperApplication._daily_pending_fill_order_is_bound, host)
        pump = PaperApplication._process_pending_fills.__wrapped__
        clock.value = f"{DAY}T15:34:59+08:00"
        early = daily_order_event(market, before[0], order_id)
        assert early["kind"] == "MISSING"
        order = before[0]["orders"][order_id]
        replay = dict(order, terms=dict(order["terms"], replay_clock_contract_id=DAILY_REPLAY_DUAL_TIME_CONTRACT))
        assert not _daily_missing_before_completion(replay, early)  # pure classification only; no replay run
        pump(host)
        assert source_calls == [] and maintenance == ["ACCEPTED"]
        assert _proof(runtime, jobs, ledger) == before and host._fill_errors == {}
        assert host._evidence_backoff.snapshot()[0]["reason"] == "EVIDENCE_NOT_YET_OBSERVED"

        # Passing 15:35 on the actual clock does not upgrade a cached early DTO.
        clock.value = f"{DAY}T15:35:00+08:00"
        host._pending_fill_evidence[order_id] = early
        pump(host)
        assert not host._pending_fill_evidence and source_calls == []
        assert _proof(runtime, jobs, ledger) == before and host._fill_errors == {}
        timer.now = 5
        pump(host)
        assert source_calls == [clock.value]  # fixture data boundary, not a provider call
        assert maintenance == ["ACCEPTED"] * 3 and host._fill_errors == {}
        assert runtime.read_ledger()["orders"][order_id]["state"] == "AWAITING_EVIDENCE"

        cold = _cold_snapshot(snapshots)
        timer.now = 20
        clock.value = f"{DAY}T16:01:00+08:00"
        pump(host)
        assert maintenance == ["ACCEPTED"] * 3 + ["AWAITING_EVIDENCE", "FILLED"]
        assert runtime.read_ledger()["lots"][0]["quantity"] == 100


def _pending_metadata_component_holder(runtime, lease, clock, *, maintenance, resolver):
    book = runtime.read_ledger()
    market = SimpleNamespace(_reading=clock)
    market.resolve_daily_order = resolver
    holder = SimpleNamespace(
        _runtime=runtime, _profile_lease=lease, _event_resolver=None, _lock=RLock(),
        _closed=False, _evidence_backoff=EvidenceBackoff(), _pending_fill_evidence={},
        _pending_phase_confirmations={},
        _spec=SimpleNamespace(
            account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
            account_id=book["account_id"], paper_fill_ready=False,
        ),
        _daily_pending_fill_market_owner=lambda: market,
        _maintain_daily_scope_held_exit_bindings=maintenance,
    )
    holder._current_runtime_strategy_identity = MethodType(
        PaperApplication._current_runtime_strategy_identity, holder,
    )
    holder._daily_pending_fill_order_is_bound = MethodType(
        PaperApplication._daily_pending_fill_order_is_bound, holder,
    )
    return holder, market, book


def _book_without_binding_metadata(book):
    return {key: value for key, value in book.items()
            if key not in {"version", "policy_bindings", "calendar_bindings"}}


def _native_application_metadata_bind(holder, runtime, ledger, *, command_key, policy_id):
    before = ledger.snapshot()
    policy = paper_default_daily_policy_from_config(
        policy_id=policy_id, known_at=DECISION, instruments=("600000.SH",),
        max_order_quantity=1000, max_position_lots=10, max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    receipt = PaperApplication._bind_execution_policy(
        holder, command_key=command_key, policy=policy,
        calendar_id="controlled-calendar", calendar_days=DAYS,
    )
    after = ledger.snapshot()
    assert receipt["status"] == "BOUND"
    assert type(after["version"]) is int and after["version"] > before["version"]
    assert after["policy_bindings"] != before["policy_bindings"]
    assert _book_without_binding_metadata(after) == _book_without_binding_metadata(before)
    assert ledger.command_receipt(command_key)["status"] == "COMMITTED"
    assert runtime._session_store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key=command_key,
    ) is not None
    return after["version"]


@pytest.mark.parametrize(("maintenance_mode", "event_mode"), [
    ("NOOP", "NONE"), ("BIND", "NONE"), ("BIND", "EARLY_MISSING"),
])
def test_pending_fill_uses_fresh_native_book_after_only_verified_binding_metadata_write(
    tmp_path, monkeypatch, maintenance_mode, event_mode,
):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, _, order_id = _accepted(tmp_path, lease)
        runtime, _, _ = _native_runtime(ledger)
        clock.value = f"{DAY}T15:34:59+08:00"
        seen, early_events, maintenance_versions = [], [], []

        def resolve(book, received_order_id):
            seen.append((book, received_order_id, canonical(book)))
            assert received_order_id == order_id
            assert PaperApplication._daily_pending_fill_order_is_bound(
                holder, book, received_order_id, book["orders"][received_order_id],
            ) is True
            if event_mode == "NONE":
                return None
            event = daily_order_event(market, book, received_order_id)
            early_events.append(event)
            return event

        def maintain():
            if maintenance_mode == "NOOP":
                return None
            version = _native_application_metadata_bind(
                holder, runtime, ledger,
                command_key="controlled-pending-fill-metadata-bind",
                policy_id="controlled-daily-status-alternate",
            )
            maintenance_versions.append(version)
            return version

        holder, market, before = _pending_metadata_component_holder(
            runtime, lease, clock, maintenance=maintain, resolver=resolve,
        )
        original_read = ApplicationRuntime.read_ledger
        read_count = 0

        def native_read_spy(owner):
            nonlocal read_count
            if owner is runtime:
                read_count += 1
            return original_read(owner)

        monkeypatch.setattr(ApplicationRuntime, "read_ledger", native_read_spy)
        PaperApplication._process_pending_fills.__wrapped__(holder)
        after = original_read(runtime)
        passed_book = seen[0][0]
        assert len(seen) == 1 and seen[0][1] == order_id
        assert canonical(passed_book) == canonical(after)  # canonical native after-cut, not a forged cut
        assert seen[0][2] == canonical(after)
        assert after["orders"][order_id] == before["orders"][order_id]
        assert after["orders"][order_id]["state"] == "ACCEPTED"
        if maintenance_mode == "NOOP":
            assert read_count == 2 and maintenance_versions == []
            assert canonical(before) == canonical(passed_book)
        else:
            assert read_count == 3 and len(maintenance_versions) == 1
            assert type(maintenance_versions[0]) is int and maintenance_versions[0] == after["version"]
            assert before["version"] < passed_book["version"]
            assert _book_without_binding_metadata(before) == _book_without_binding_metadata(passed_book)
        if event_mode == "EARLY_MISSING":
            assert early_events and early_events[0]["kind"] == "MISSING"
            assert order_id not in holder._pending_fill_evidence  # existing early-MISSING discard is unchanged
        else:
            assert holder._pending_fill_evidence == {}
        assert passed_book["account_id"] == holder._spec.account_id and holder._fill_errors == {}


@pytest.mark.parametrize("failure_kind", ["READ_ERROR", "MISMATCHED_BOOK"])
def test_pending_fill_defers_on_failed_or_mismatched_fresh_cut(tmp_path, monkeypatch, failure_kind):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, _, order_id = _accepted(tmp_path, lease)
        runtime, _, _ = _native_runtime(ledger)
        before = runtime.read_ledger()
        resolver_calls = []
        cached_evidence = {"kind": "MISSING", "available_at": f"{DAY}T15:35:00+08:00"}
        holder, _, _ = _pending_metadata_component_holder(
            runtime, lease, clock, maintenance=lambda: None,
            resolver=lambda book, received: resolver_calls.append((book, received)),
        )

        def maintain():
            return _native_application_metadata_bind(
                holder, runtime, ledger,
                command_key="controlled-pending-fill-refresh-bind",
                policy_id="controlled-daily-status-refresh-failure",
            )

        holder._maintain_daily_scope_held_exit_bindings = maintain
        holder._pending_fill_evidence[order_id] = cached_evidence
        original_read = ApplicationRuntime.read_ledger
        read_count = 0

        def intercept_refresh(owner):
            nonlocal read_count
            if owner is runtime:
                read_count += 1
                if read_count == 2:
                    if failure_kind == "READ_ERROR":
                        raise ApplicationRuntimeError("CONTROLLED_REFRESH_READ_FAILURE")
                    # Test-only adversary: native Session verification succeeds first,
                    # then a copy models a changed financial field in the returned cut.
                    changed = dict(original_read(owner))
                    changed["cash"] = "0.00" if changed["cash"] != "0.00" else "0.01"
                    return changed
            return original_read(owner)

        monkeypatch.setattr(ApplicationRuntime, "read_ledger", intercept_refresh)
        PaperApplication._process_pending_fills.__wrapped__(holder)
        after = original_read(runtime)
        assert read_count == 2 and resolver_calls == []
        assert holder._fill_errors["__ledger__"] == (
            "FILL_LEDGER_REFRESH_READ_FAILED" if failure_kind == "READ_ERROR"
            else "DAILY_HELD_EXIT_BOOK_REFRESH_MISMATCH"
        )
        assert holder._pending_fill_evidence[order_id] is cached_evidence
        assert after["account_id"] == before["account_id"] == holder._spec.account_id
        assert type(after["version"]) is int and after["version"] > before["version"]
        assert _book_without_binding_metadata(after) == _book_without_binding_metadata(before)
        assert after["orders"][order_id]["state"] == "ACCEPTED"


def test_pending_fill_receipt_first_pass_still_skips_metadata_maintenance(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, _, order_id = _accepted(tmp_path, lease)
        runtime, _, _ = _native_runtime(ledger)
        holder, _, before = _pending_metadata_component_holder(
            runtime, lease, clock,
            maintenance=lambda: pytest.fail("receipt-first work must not maintain metadata"),
            resolver=lambda *_: pytest.fail("receipt-first work must not resolve source"),
        )
        PaperApplication._process_pending_fills.__wrapped__(holder, receipt_first_only=True)
        assert runtime._ledger.command_receipt("controlled-pending-fill-metadata-bind")["status"] == "ABSENT"
        assert runtime.read_ledger()["orders"][order_id]["state"] == before["orders"][order_id]["state"] == "ACCEPTED"


def test_pending_local_daily_status_does_not_probe_next_order_with_its_old_book(tmp_path):
    """Observe the App-to-resolver cut, not the native source-consumer gate."""
    with ProfileLease.acquire(tmp_path) as lease:
        ledger, clock, terms, first_accepted_id = _accepted(tmp_path, lease)
        second_accepted = ledger.accept(
            "controlled-second-daily-accept", ledger.snapshot()["version"], terms,
        )
        second_accepted_id = second_accepted["order_id"]
        assert second_accepted_id != first_accepted_id
        assert second_accepted["state"] == "ACCEPTED" and second_accepted["timing_status"] == "VERIFIED"
        first_id, second_id = sorted((first_accepted_id, second_accepted_id))
        runtime, coordinator, _ = _native_runtime(ledger)
        clock.value = LATE  # Freeze available_at so the same evidence replays the exact key.
        tick = "first"
        second_probes = []

        def cut(book):
            return book["version"], hashlib.sha256(canonical(book).encode("utf-8")).hexdigest()[:12]

        def resolve(book, order_id):
            if order_id == first_id:
                return resolve_daily_order_facts(
                    ledger_snapshot=book, order_id=order_id, source_snapshot=None, reading=clock(),
                )
            assert order_id == second_id
            current = runtime.read_ledger()
            second_probes.append((tick, cut(book), cut(current)))
            # Mirror just the consumer's stale-cut refusal. Even on a match,
            # stop here: no source owner, Snapshot/RAW read, or second confirmation.
            if canonical(book) != canonical(current):
                raise PaperMarketDataError("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
            return None

        holder, _, before = _pending_metadata_component_holder(
            runtime, lease, clock, maintenance=lambda: None, resolver=resolve,
        )
        holder._evidence_backoff = EvidenceBackoff(timer=lambda: 0)
        assert set(before["orders"]) == {first_id, second_id}
        for order_id in (first_id, second_id):
            order = before["orders"][order_id]
            assert order["state"] == "ACCEPTED" and order["terms"] == terms.persisted()
            assert holder._daily_pending_fill_order_is_bound(before, order_id, order)
        assert json.loads(before["policy_bindings"][terms.policy_id])["implementation"] == "paper-default-policy/10"
        evidence = resolve_daily_order_facts(
            ledger_snapshot=before, order_id=first_id, source_snapshot=None, reading=clock(),
        )
        assert evidence["kind"] == "MISSING" and evidence["available_at"] == LATE

        def second_backoff():
            return next(
                (entry for entry in holder._evidence_backoff.snapshot() if entry["order_id"] == second_id), None,
            )

        pump = PaperApplication._process_pending_fills.__wrapped__
        pump(holder)
        committed = _proof(runtime, coordinator, ledger)
        after = committed[0]
        _assert_nonfinancial_status(before, after, first_id, "AWAITING_EVIDENCE", evidence)
        assert after["orders"][second_id] == before["orders"][second_id]
        key = _fill_command_key(first_id, evidence)
        recorded = ledger.command_receipt(key)
        assert recorded["status"] == "COMMITTED"
        assert recorded["request"] == {
            "expected_version": before["version"],
            "payload": {"action": "CONFIRM", "order_id": first_id, "evidence": evidence},
        }
        receipt = recorded["result"]
        assert receipt["state"] == "AWAITING_EVIDENCE" and receipt["version"] == after["version"]
        assert receipt["fill_progress"] == before["orders"][first_id]["fill_progress"]
        assert runtime.confirm(key, first_id, dict(evidence)) == receipt
        assert _proof(runtime, coordinator, ledger) == committed

        first_backoff = second_backoff()
        first_error = holder._fill_errors.get(second_id)
        # Either a current same-tick cut or a clean defer is valid. A defer
        # cannot spend the second claim: the immediate fresh tick is still due.
        expected_tick = "first" if second_probes else "next"
        tick = "next"
        # Exercise the original cached-evidence path on the fresh cut too.
        # This exact replay has the current Book version, not a new write.
        holder._pending_fill_evidence[first_id] = dict(evidence)
        pump(holder)
        assert not holder._pending_fill_evidence
        current_cut = cut(after)
        assert second_probes == [(expected_tick, current_cut, current_cut)], {
            "second_probes": second_probes, "first_backoff": first_backoff,
            "first_error": first_error, "next_backoff": second_backoff(),
        }
        assert first_error is None and not holder._fill_errors
        if first_backoff is not None:
            assert first_backoff["attempt_count"] == int(expected_tick == "first")
            assert first_backoff["reason"] == "EVIDENCE_NOT_YET_OBSERVED"
        assert second_backoff()["attempt_count"] == 1
        assert second_backoff()["reason"] == "EVIDENCE_NOT_YET_OBSERVED"
        assert _proof(runtime, coordinator, ledger) == committed
