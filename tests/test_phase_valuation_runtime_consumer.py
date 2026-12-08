"""Bounded Runtime consumer tests for the original phase valuation owner."""
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock, Thread, local
from types import SimpleNamespace

import pytest

from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import Snapshot, SnapshotSource, SourceOrigin
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import ClockReading
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_paper_phase_valuation import controlled_registry
from test_paper_phase_order_v2_consumer import _policy_and_manifest


DAY = "2026-09-14"
ACCOUNT = "account.controlled"
HELD = "CN.SH.600000"
TARGET = "CN.SH.688001"
SCOPE = "3" * 64


class _Clock:
    def __init__(self, moment):
        self.reading = ClockReading(moment, moment, "CONTROLLED_CLOCK")

    def commit_reading(self):
        return self.reading


class _ScopeReader:
    def __init__(self):
        self.digest = SCOPE

    def __call__(self):
        return self.digest


class _Ledger:
    def __init__(self, clock, *, version=2, lots=None):
        self.clock = clock
        self.state = {
            "account_id": ACCOUNT, "version": version, "cash": "1000.00",
            "lots": lots or [{
                "instrument_id": HELD, "quantity": 100, "cost": "900.00",
                "sellable_date": DAY,
            }],
            "orders": {},
        }

    def snapshot(self):
        return dict(self.state)


def _snapshot(cutoff):
    return Snapshot(
        schema="AQN-SNAPSHOT/1", snapshot_id="issued-snapshot",
        revision_id="issued-revision", supersedes=None, snapshot_at=cutoff,
        timezone="Asia/Shanghai", knowledge_cutoff=cutoff,
        source=SnapshotSource("controlled.snapshot", SourceOrigin.OBSERVED_FREE,
                              None, None, None),
        content_hash="d" * 64, stored_path=Path("/tmp/controlled-snapshot.json"),
        instruments=(), calendar=(), raw_prices=(), research_prices=(),
        financials=(), event_responses=(), issues=(),
    )


def _runtime(phase_id, *, cutoff=None, legacy_resolver=None, empty_catalog=False):
    moment = datetime.fromisoformat(
        f"{DAY}T{'09:18:00' if phase_id == 'OPEN_AUCTION' else '15:07:00' if phase_id == 'FIXED_PRICE_MATCH' else '10:00:00'}+08:00"
    )
    clock = _Clock(moment)
    ledger = _Ledger(clock)
    if empty_catalog:
        from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry

        registry = PhaseEvidenceProviderRegistry()
        state = {"reads": 0, "revalidates": 0}
    else:
        registry, state = controlled_registry()
    owner = ObservedPaperMarketData(
        ("600000.SH", "688001.SH"), clock, phase_evidence_registry=registry,
    )
    runtime = object.__new__(ApplicationRuntime)
    runtime._ledger = ledger
    runtime._coordinator = None
    runtime._snapshot_store = object()
    runtime.profile_lease = object()
    runtime._phase_valuation_binding = None
    runtime._phase_valuation_run = local()
    runtime._phase_valuation_display_lock = Lock()
    runtime._phase_valuation_display_result = None
    runtime._valuation_resolver = legacy_resolver or (lambda *_args: (_ for _ in ()).throw(AssertionError("legacy resolver used")))
    runtime._verify_issued_snapshot = lambda snap: None

    policy, _phase_manifest = _policy_and_manifest()
    scope_reader = _ScopeReader()
    coordinator = SimpleNamespace(
        _phase_selection_resolver=owner,
        _phase_selection_resources_scope_digest=scope_reader,
    )
    runtime._coordinator = coordinator
    owner._runtime = runtime
    resources = SimpleNamespace(
        snapshot_store=runtime._snapshot_store,
        snapshot_resolver=owner.snapshot,
        ledger_clock=clock,
    )
    application = SimpleNamespace(
        _runtime=runtime, _profile_lease=runtime.profile_lease,
        _spec=SimpleNamespace(policy=policy),
    )
    runtime._bind_phase_valuation_consumer(application, resources, owner, scope_reader)
    runtime._scope_reader = scope_reader
    snapshot = _snapshot(cutoff or moment)
    return runtime, owner, registry, state, snapshot, clock


@pytest.mark.parametrize("phase_id,price_kind", [
    ("OPEN_AUCTION", "PREVIOUS_CLOSE"),
    ("FIXED_PRICE_MATCH", "OFFICIAL_CLOSE"),
])
def test_runtime_uses_live_original_owner_and_exposes_only_weight_evidence(phase_id, price_kind):
    runtime, owner, registry, source_state, snapshot, _clock = _runtime(phase_id)
    entries, refs = runtime._weighted_position_evidence(
        snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
        state=runtime._ledger.snapshot(), target_date=DAY,
    )
    assert len(entries) == 1 and len(refs) == 1
    value = entries[0]["value"]
    assert value["position"] == "FLAT"
    assert value["current_weight_bps"] == 0
    assert value["mark_price_kind"] == price_kind
    assert value["mark_reference_date"] == ("2026-09-11" if phase_id == "OPEN_AUCTION" else DAY)
    assert value["mark_event_time"].endswith("T15:00:00+08:00")
    assert value["mark_verified_at"] != value["mark_event_time"]
    assert "price" not in value and "cash" not in value and "quantity" not in value
    assert "order_id" not in value and "order_ids" not in value
    assert registry._issued_phase_valuations
    assert source_state["reads"] == 1
    assert runtime._phase_valuation_display_result is runtime._phase_valuation_run.context["result"]


def test_display_revalidates_scope_generation_locally_without_acquiring_marks():
    runtime, _owner, _registry, source_state, snapshot, clock = _runtime("FIXED_PRICE_MATCH")
    runtime._weighted_position_evidence(
        snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
        state=runtime._ledger.snapshot(), target_date=DAY,
    )
    before_reads = source_state["reads"]
    before_revalidations = source_state["revalidates"]

    current = runtime.phase_valuation_display_context(clock.reading)
    assert current["result"] is runtime._phase_valuation_display_result
    assert source_state["reads"] == before_reads
    assert source_state["revalidates"] > before_revalidations

    runtime._scope_reader.digest = "4" * 64
    stale = runtime.phase_valuation_display_context(clock.reading)
    assert stale["result"] is None
    assert stale["status"] == "PHASE_VALUATION_BINDING_MISMATCH"
    assert source_state["reads"] == before_reads


def test_runtime_preserves_continuous_resolver_and_does_not_issue_reference_marks():
    calls = []

    def old_resolver(symbols, target_date):
        calls.append((symbols, target_date))
        raise RuntimeError("controlled continuous resolver")

    runtime, _owner, _registry, source_state, snapshot, _clock = _runtime(
        "CONTINUOUS", legacy_resolver=old_resolver,
    )
    with pytest.raises(ApplicationRuntimeError, match="PAPER_VALUATION_MARKS_UNAVAILABLE"):
        runtime._weighted_position_evidence(
            snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
            state=runtime._ledger.snapshot(), target_date=DAY,
        )
    assert len(calls) == 1
    assert source_state["reads"] == 0


def test_missing_phase_evidence_fails_closed_without_legacy_fallback():
    runtime, _owner, _registry, source_state, snapshot, _clock = _runtime(
        "OPEN_AUCTION", empty_catalog=True,
    )
    with pytest.raises(ApplicationRuntimeError, match="PHASE_VALUATION_SOURCE_NOT_READY"):
        runtime._weighted_position_evidence(
            snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
            state=runtime._ledger.snapshot(), target_date=DAY,
        )
    assert source_state["reads"] == 0
    assert not getattr(runtime._phase_valuation_run, "context", None)


def test_unbound_runtime_rejects_reference_phase_without_legacy_fallback():
    calls = []

    def old_resolver(symbols, target_date):
        calls.append((symbols, target_date))
        return {}

    runtime, _owner, _registry, source_state, snapshot, _clock = _runtime(
        "OPEN_AUCTION", legacy_resolver=old_resolver,
    )
    runtime._phase_valuation_binding = None

    with pytest.raises(ApplicationRuntimeError, match="PHASE_VALUATION_SOURCE_NOT_READY"):
        runtime._weighted_position_evidence(
            snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
            state=runtime._ledger.snapshot(), target_date=DAY,
        )
    assert calls == []
    assert source_state["reads"] == 0
    assert not getattr(runtime._phase_valuation_run, "context", None)
def test_runtime_rejects_reference_available_after_snapshot_cutoff():
    # Previous close occurred at 15:00 on the prior trading day. A snapshot
    # cut off before that event cannot receive the later mark as PIT evidence.
    cutoff = datetime.fromisoformat("2026-09-11T14:59:00+08:00")
    runtime, _owner, _registry, source_state, snapshot, _clock = _runtime(
        "OPEN_AUCTION", cutoff=cutoff,
    )
    with pytest.raises(ApplicationRuntimeError, match="PHASE_VALUATION_SNAPSHOT_CUTOFF_MISMATCH"):
        runtime._weighted_position_evidence(
            snapshot, (TARGET,), now=datetime.fromisoformat(f"{DAY}T09:18:00+08:00"),
            state=runtime._ledger.snapshot(), target_date=DAY,
        )
    assert source_state["reads"] == 1
    assert not getattr(runtime._phase_valuation_run, "context", None)


@pytest.mark.parametrize("change,code", [
    ("rights", "GENERATION_CHANGED"),
    ("ledger", "PHASE_VALUATION_BINDING_MISMATCH"),
    ("snapshot", "PHASE_VALUATION_SNAPSHOT_BINDING_MISMATCH"),
    ("expiry", "VERIFICATION_STALE"),
])
def test_dispatch_fence_revalidates_owner_ledger_snapshot_and_expiry(change, code):
    runtime, _owner, registry, source_state, snapshot, clock = _runtime("FIXED_PRICE_MATCH")
    runtime._weighted_position_evidence(
        snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
        state=runtime._ledger.snapshot(), target_date=DAY,
    )
    context = runtime._phase_valuation_run.context
    if change == "rights":
        source_state["rights"] += 1
    elif change == "ledger":
        runtime._ledger.state["version"] += 1
    elif change == "snapshot":
        changed = _snapshot(snapshot.knowledge_cutoff)
        with pytest.raises(ApplicationRuntimeError, match=code):
            runtime._assert_phase_valuation_current(changed, context=context)
        return
    else:
        clock.reading = ClockReading(
            clock.reading.lower + timedelta(seconds=121),
            clock.reading.upper + timedelta(seconds=121), clock.reading.origin,
        )
    with pytest.raises(ApplicationRuntimeError, match=code):
        runtime._assert_phase_valuation_current(snapshot, context=context)
    assert source_state["reads"] == 1


def test_team_attempt_guard_captures_scope_across_threads_and_restores_original_hook():
    runtime, _owner, _registry, source_state, snapshot, _clock = _runtime("OPEN_AUCTION")
    runtime._weighted_position_evidence(
        snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
        state=runtime._ledger.snapshot(), target_date=DAY,
    )
    context = runtime._phase_valuation_run.context
    calls = []
    router = SimpleNamespace(_check_news_dispatch=lambda: calls.append("original"))
    original = router._check_news_dispatch
    with runtime._team_phase_dispatch_guard(
        SimpleNamespace(_role_router=router), snapshot=snapshot, context=context,
    ):
        errors = []
        source_state["rights"] += 1

        def dispatch_attempt():
            try:
                router._check_news_dispatch()
            except Exception as exc:  # capture the worker-thread denial
                errors.append(exc)

        worker = Thread(target=dispatch_attempt)
        worker.start()
        worker.join(timeout=2)
        assert not worker.is_alive()
        assert len(errors) == 1
        assert getattr(errors[0], "code", None) == "PHASE_VALUATION_OWNER_GENERATION_CHANGED"
        assert calls == []
    assert router._check_news_dispatch is original


def test_assembled_runtime_and_snapshot_store_send_bound_reference_evidence(tmp_path):
    """Prove the issued mark reaches a model through the assembled Runtime path."""
    from datetime import datetime
    from http.server import ThreadingHTTPServer
    import json
    import threading
    from types import SimpleNamespace

    import _lease_support
    import test_runtime_chain as runtime_fixture
    from aq_next.data.paper_market_data import ObservedPaperMarketData
    from test_paper_phase_order_v2_consumer import _policy_and_manifest

    lease = _lease_support.open_for(tmp_path)
    server = ThreadingHTTPServer(("127.0.0.1", 0), runtime_fixture.ModelHandler)
    server.requests = []
    server.actions = {"phase-runtime-assembled": "HOLD"}
    server.target_weights = {"phase-runtime-assembled": 0}
    server.blocked = set()
    server.started = threading.Event()
    server.release = threading.Event()
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    class PhaseClock(runtime_fixture.VirtualClock):
        def commit_reading(self):
            current = datetime.fromisoformat(self.value)
            return ClockReading(current, current, "SYNTHETIC")

    clock = PhaseClock("2026-09-15T09:18:00+08:00")
    runtime = None
    try:
        runtime, _profile, snapshots, _client, _budget, _ledger_policy = runtime_fixture._build_paper(
            tmp_path, f"http://127.0.0.1:{server.server_port}/v1", clock,
            decision_schema_version=2,
        )
        policy, _phase_manifest = _policy_and_manifest()
        registry, source_state = controlled_registry()
        owner = ObservedPaperMarketData(
            ("600519.SH", "000001.SZ"), clock, phase_evidence_registry=registry,
        )
        owner.bind_runtime(runtime)
        scope_reader = lambda: SCOPE
        runtime._coordinator._phase_selection_resolver = owner
        runtime._coordinator._phase_selection_resources_scope_digest = scope_reader
        resources = SimpleNamespace(
            snapshot_store=snapshots, snapshot_resolver=owner.snapshot,
            ledger_clock=clock,
        )
        application = SimpleNamespace(
            _runtime=runtime, _profile_lease=runtime.profile_lease,
            _spec=SimpleNamespace(policy=policy),
        )
        runtime._bind_phase_valuation_consumer(application, resources, owner, scope_reader)

        snapshot = runtime.import_snapshot(
            runtime_fixture._snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        result = runtime.research_snapshot(
            snapshot, task_id="phase-runtime-assembled",
            expires_at=datetime.fromisoformat("2026-09-15T09:25:00+08:00"),
            symbols=("600519.SH",), mode="PAPER",
        )

        assert result.intents[0].action == "HOLD"
        assert result.intents[0].target_weight_bps == 0
        assert len(server.requests) == 1
        user_content = server.requests[0][2]["messages"][1]["content"]
        evidence = json.loads(user_content.split("\nEvidence:\n", 1)[1])
        position = next(row for row in evidence["entries"] if row["kind"] == "POSITION_STATE")
        assert position["value"]["mark_price_kind"] == "PREVIOUS_CLOSE"
        assert position["value"]["mark_event_time"] == "2026-09-14T15:00:00+08:00"
        assert position["value"]["mark_verified_at"] == "2026-09-15T09:18:00+08:00"
        assert not {"cash", "quantity", "order_id", "order_ids"} & set(position["value"])
        assert source_state["reads"] == 1
        # Issuance, model-start, both client pre-dispatch gates, post-model and
        # research completion all use the original local-owner validator.
        assert source_state["revalidates"] >= 6
        assert runtime._phase_valuation_display_context["snapshot"] is snapshot
        assert "_execute_prepared" not in runtime._budget_client.__dict__
    finally:
        if runtime is not None:
            closer = getattr(runtime, "close", None)
            if callable(closer):
                closer()
        server.release.set()
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=2)
        _lease_support.clear(lease)
