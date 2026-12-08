"""Real resolver/worker/runtime/ledger chain; only source and time are controlled."""
from threading import RLock
from types import SimpleNamespace

import pytest

from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.evidence_backoff import EvidenceBackoff
from aq_next.paper_application import PaperApplication
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.runtime_activity import RuntimeActivity
from test_paper_simulation_deadline import _make, _persistent_runtime

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


class ControlledProvider(EfinanceAshareProvider):
    provider_id = "CONTROLLED_MINUTE_PROVIDER"

    def __init__(self):
        self.calls = 0

    def fetch_intraday(self, *_args, **_kwargs):
        self.calls += 1
        return ({"instrument_id": "CN.SH.600519", "symbol": "600519.SH",
                 "event_time": "2026-09-22T10:01:00+08:00", "open": "10.00",
                 "high": "10.00", "low": "10.00", "close": "10.00",
                 "volume": 1000, "amount": "10000.00"},)


def _worker(runtime, market):
    app = object.__new__(PaperApplication)
    # A bare __new__ fixture still has to carry the exact issued Lease and
    # profile root the Runtime's own PaperSessionStore holds: write admission
    # resolves through session.operation_guard() and rejects anything else.
    app._profile_dir = runtime._profile_dir
    app._profile_lease = runtime._session_store._profile_lease
    app._event_resolver = market
    app._spec = SimpleNamespace(paper_fill_ready=True)
    app._runtime = runtime
    app._activity = RuntimeActivity()
    app._lock = RLock()
    app._scheduler_error = None
    app._evidence_backoff = EvidenceBackoff(timer=lambda: 0)
    return app


@pytest.fixture
def prepared(tmp_path):
    policy, ledger, coordinator, clock = _make(tmp_path)
    with _lease_support.current() as lease:
        runtime = _persistent_runtime(tmp_path, ledger, coordinator, clock, lease)
        accepted = runtime.submit_manual_order(
            command_key="buy", instrument_id="CN.SH.600519", side="BUY", quantity=100,
            limit_price="10.00", policy_id=policy.policy_id, calendar_id="calendar@1",
        )
        market = ObservedPaperMarketData(("600519.SH",), clock)
        market.provider = ControlledProvider()
        yield SimpleNamespace(policy=policy, ledger=ledger, runtime=runtime, clock=clock,
                              market=market, lease=lease, order_id=accepted["order_id"],
                              app=_worker(runtime, market), profile=tmp_path)


def test_original_post_response_evidence_matures_without_refetch_or_timestamp_rewrite(prepared):
    case = prepared
    case.clock.set("2026-09-22T10:01:10+08:00", "2026-09-22T10:01:12+08:00")
    case.app._process_pending_fills()
    evidence = case.app._pending_fill_evidence[case.order_id].copy()
    assert evidence["available_at"] == "2026-09-22T10:01:12+08:00"
    assert case.ledger.snapshot()["orders"][case.order_id]["state"] == "ACCEPTED"
    for _ in range(100):
        case.clock.set("2026-09-22T10:01:11+08:00", "2026-09-22T10:01:13+08:00")
        case.app._process_pending_fills()
    assert case.market.provider.calls == 1
    assert case.app._pending_fill_evidence[case.order_id] == evidence
    assert case.app._evidence_backoff.snapshot()[0]["reason"] == "WAITING_FOR_KNOWLEDGE_TIME"
    case.clock.set("2026-09-22T10:01:12+08:00", "2026-09-22T10:01:14+08:00")
    case.app._process_pending_fills()
    order = case.ledger.snapshot()["orders"][case.order_id]
    assert order["state"] == "FILLED" and order["reserved_cash"] == "0.00"
    assert case.market.provider.calls == 1
    assert case.app._pending_fill_evidence == {}


def test_quote_whose_availability_crosses_deadline_expires_without_late_fill(prepared):
    case = prepared
    case.clock.set("2026-09-22T10:06:59+08:00", "2026-09-22T10:07:01+08:00")
    case.app._process_pending_fills()
    assert case.app._pending_fill_evidence[case.order_id]["available_at"] == "2026-09-22T10:07:01+08:00"
    case.clock.set("2026-09-22T10:07:00+08:00", "2026-09-22T10:07:02+08:00")
    case.app._process_pending_fills()
    state = case.ledger.snapshot()
    assert state["orders"][case.order_id]["state"] == "EXPIRED_UNFILLED"
    assert state["cash"] == state["available_cash"] == "100000.00"
    assert state["lots"] == []
    assert case.market.provider.calls == 1
    assert case.app._pending_fill_evidence == {}


def test_restart_observes_again_and_never_backdates_an_unpersisted_candidate(prepared):
    case = prepared
    case.clock.set("2026-09-22T10:01:10+08:00", "2026-09-22T10:01:12+08:00")
    case.app._process_pending_fills()
    reopened = PaperLedgerStore(case.ledger.path, profile_lease=_lease_support.for_path(case.ledger.path), policies={case.policy.policy_id: case.policy},
                               calendars=case.ledger.calendars, clock=case.clock)
    recovered = _persistent_runtime(case.profile, reopened,
        PaperCoordinator(reopened, case.profile / "jobs.sqlite3", profile_lease=reopened.profile_lease), case.clock, case.lease, recover=True)
    restarted = _worker(recovered, case.market)
    case.clock.set("2026-09-22T10:01:11+08:00", "2026-09-22T10:01:13+08:00")
    restarted._process_pending_fills()
    assert restarted._pending_fill_evidence[case.order_id]["available_at"] == "2026-09-22T10:01:13+08:00"
    assert case.market.provider.calls == 2
    assert reopened.snapshot()["orders"][case.order_id]["state"] == "ACCEPTED"
    case.clock.set("2026-09-22T10:01:13+08:00", "2026-09-22T10:01:15+08:00")
    restarted._process_pending_fills()
    assert reopened.snapshot()["orders"][case.order_id]["state"] == "FILLED"
    assert case.market.provider.calls == 2
