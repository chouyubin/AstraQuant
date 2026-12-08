"""CONTROLLED adapter seam; local quote rows are not natural market evidence."""
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal

from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.akshare_free_market_data import MinuteQuote
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.round_attribution import diagnose_round_attribution
from aq_next.paper_application import _acceptance_receipt_summary, _research_outcome
from aq_next.paper_scheduler import PaperScheduler
from aq_next.paper_session import create_paper_runtime
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.ledger import ClockReading
from test_runtime_chain import _build_paper, bound_scheduler, VirtualClock, CALENDAR, model_server
from test_paper_session import CONFIGURATION_DIGEST, _recover
from test_snapshot_document_seam import _quote
from test_paper_scheduler import _manifest, _clock
from test_round_attribution import original_rows
from test_round_attribution_maintenance import maintain, preview


class ControlledCommitClock(VirtualClock):
    def __call__(self):
        at = datetime.fromisoformat(self.value)
        return ClockReading(at, at, "CONTROLLED_TEST_CLOCK")

    def commit_reading(self):
        return self()


def test_v2_success_uses_actual_snapshot_and_valuation_adapters_then_maintains_and_recovers(tmp_path, model_server):
    server, url = model_server
    clock = ControlledCommitClock("2026-09-15T09:31:02+08:00")
    manifest = replace(_manifest(), calendar_id="runtime-calendar@1", run_times=("09:30:00",),
                       window_start="09:30:00", window_end="09:40:00", freeze_time="15:00:00")
    base, profile, snapshots, client, _budget, _policy = _build_paper(tmp_path, url, clock,
        decision_schema_version=2, origin="PAPER_DEFAULT", schedule_manifest=manifest)
    ledger = base._ledger
    policy = paper_default_policy_from_config(policy_id="controlled-observed-policy@1",
        known_at="2026-09-14T18:00:00+08:00", instruments=("600519.SH",), max_position_lots=10)
    ledger.policies[policy.policy_id] = policy
    ledger.bind_execution_policy("controlled-observed-bind", ledger.snapshot()["version"], policy=policy,
        calendar_id="runtime-calendar@1", calendar_days=CALENDAR)
    lease = ledger.profile_lease
    market = ObservedPaperMarketData(("600519.SH",), clock)
    provider_calls = []

    class LocalQuoteProvider:
        provider_id = "CONTROLLED_LOCAL_QUOTE_ROWS"
        supports_bounded_valuation = True
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, symbols, *, begin, end, adjusted=False):
            provider_calls.append(("daily", adjusted))
            assert tuple(symbols) == ("600519.SH",) and end == "2026-09-14"
            quote = _quote("CN.SH.600519", "600519.SH", adjusted=adjusted)
            return (replace(quote, trade_date=date(2026, 9, 14), open=Decimal("10"), high=Decimal("10"),
                            low=Decimal("10"), close=Decimal("10")),)

        def fetch_intraday(self, symbols, *, minutes, deadline):
            provider_calls.append(("minute", minutes))
            assert tuple(symbols) == ("600519.SH",) and minutes == 1
            return (MinuteQuote("CN.SH.600519", "600519.SH", "2026-09-15 09:30:00",
                "10.00", "10.00", "10.00", "10.00", 10000, "100000.00", "RAW_AKSHARE_SINA"),)

    market.provider = LocalQuoteProvider()
    coordinator = PaperCoordinator(ledger, profile / "jobs.sqlite3", profile_lease=ledger.profile_lease,
        valuation_resolver=market.valuation_marks)
    runtime = create_paper_runtime(profile_dir=profile, profile_lease=lease, snapshot_store=snapshots,
        budget_client=client, ledger=ledger, coordinator=coordinator, strategy_version="B-SYNTHETIC@1",
        configuration_digest=CONFIGURATION_DIGEST, research_clock=lambda: clock.value,
        decision_schema_version=2, valuation_resolver=market.valuation_marks)
    market.bind_runtime(runtime)
    # ``_build_paper`` bound the scheduler to *its* runtime (``base``).  This
    # round runs through a second runtime on the same profile/Lease, and every
    # guarded call refuses execution until that runtime owns the same scheduler.
    runtime.bind_emergency_control_owner(bound_scheduler(base))
    saved = {}

    def runner(task):
        server.actions[task.task_key] = "BUY"
        server.target_weights[task.task_key] = 1000
        snapshot = market.snapshot(task)
        # Origin is assigned by the actual adapter/importer. No fixture changes
        # SourceOrigin or deserializes a self-declared provider origin.
        result = runtime.research_snapshot(snapshot, task_id=task.task_key,
            expires_at=datetime.fromisoformat("2026-09-15T09:35:00+08:00"), symbols=("600519.SH",), mode="PAPER")
        receipt = runtime.accept_intent(result, instrument_id="CN.SH.600519", target_date="2026-09-15",
            policy_id=policy.policy_id, calendar_id="runtime-calendar@1")
        row = dict(instrument_id="CN.SH.600519", action="BUY", status=receipt["state"],
                   receipt=_acceptance_receipt_summary(receipt), sizing=receipt["sizing"])
        row["receipt"].pop("sizing", None)
        saved.update(snapshot=snapshot, result=result, receipt=receipt)
        return _research_outcome(result, automatic_acceptance="COMPLETED",
            acceptance_binding=dict(task_key=task.task_key, schedule_id=task.schedule_id,
                manifest_version=task.manifest_version, target_date="2026-09-15", policy_id=policy.policy_id,
                calendar_id="runtime-calendar@1"), automatic_acceptances=[row])

    # A profile owns exactly one scheduler, so reuse the instance ``_build_paper``
    # created and bound to this runtime instead of creating a second one
    # (``SCHEDULER_ALREADY_EXISTS`` / ``PAPER_EMERGENCY_STOP_OWNER_CONFLICT``).
    # It was built with a placeholder runner; this round needs the real one.
    scheduler = bound_scheduler(base)
    scheduler._runner = runner
    try:
        tick = scheduler.tick(_clock("2026-09-15T09:30:01"))
        assert tick["status"] == "SUCCEEDED", tick
        before = original_rows(profile)
        diagnostic = diagnose_round_attribution(runtime, scheduler)
        assert diagnostic["rows"][0]["status"] == "ROUND_SOURCE_PROVEN", diagnostic
        assert original_rows(profile) == before
        assert saved["result"].intent_for("CN.SH.600519").decision_schema_version == 2
        assert saved["result"].provenance.data_origin == "OBSERVED_FREE"
        assert provider_calls[:2] == [("daily", False), ("daily", True)] and ("minute", 1) in provider_calls
        before_calls = list(provider_calls), len(server.requests)
        receipt = maintain(runtime, scheduler, preview(runtime, scheduler))
        recovered = _recover(profile, snapshots, client, policy, clock, lease, decision_schema_version=2)
        # ``_recover`` builds a fresh runtime with an empty owner slot; the guard
        # still refuses every trading call until this same scheduler is bound.
        recovered.bind_emergency_control_owner(scheduler)
        assert maintain(recovered, scheduler, dict(order_id=receipt["order_id"], proof_digest=receipt["proof_digest"],
            expected_ledger_version=receipt["version"] - 1, command_key="controlled-maintenance")) == receipt
        assert (provider_calls, len(server.requests)) == before_calls, "maintenance/recovery never refetch data or call a model"
        assert diagnose_round_attribution(recovered, scheduler)["rows"][0]["status"] == "ROUND_SOURCE_RECORDED"
    finally:
        lease.close()
