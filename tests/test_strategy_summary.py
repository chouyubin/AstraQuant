from __future__ import annotations

from copy import deepcopy

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.strategy_summary import (
    StrategySummaryError,
    StrategySummaryService,
)


ACCOUNT_A = "account-strategy-summary-a"
ACCOUNT_B = "account-strategy-summary-b"
STRATEGY_OLD = "STRATV-OLD"
PRESET_DIGEST = "a" * 64


class _Ledger:
    def __init__(self, lease, account_id, orders):
        self._profile_lease = lease
        self.account_id = account_id
        self._orders = orders

    def snapshot(self):
        return {"account_id": self.account_id, "orders": deepcopy(self._orders)}


class _StrategyStore:
    def __init__(self, lease, account_id):
        self._profile_lease = lease
        self.account_id = account_id

    def list_executable_presets(self, *, expected_account_id):
        if expected_account_id != self.account_id:
            return []
        return [{
            "account_id": self.account_id,
            "preset_id": "PRESET-OLD",
            "preset_version": 1,
            "preset_digest": PRESET_DIGEST,
            "title": "Approved baseline",
            "created_at": "2026-09-01T09:00:00+08:00",
            "preset": {"strategy_version": STRATEGY_OLD},
        }]

    def snapshot(self, *, model_ready):
        return {
            "strategy": {
                "current": {
                    "version_id": "STRATV-CURRENT",
                    "title": "Current draft",
                    "content": "Current text must not relabel old runs.",
                },
                "versions": [{
                    "version_id": "STRATV-CURRENT",
                    "title": "Current draft",
                    "content": "Current text must not relabel old runs.",
                    "content_hash": "b" * 64,
                    "state": "DRAFT",
                }],
            },
        }


class _ReportOwner:
    def __init__(self, lease, account_id):
        self._profile_lease = lease
        self.account_id = account_id

    def list_runs(self):
        return [{
            "run_id": "run-old-1",
            "task_id": "task-old-1",
            "strategy_version": STRATEGY_OLD,
            "status": "COMPLETED",
            "created_at": "2026-10-01T09:30:00+08:00",
            "completed_at": "2026-10-01T09:32:00+08:00",
            "intent_actions": ({
                "instrument_id": "CN.SH.600000",
                "action": "BUY",
            },),
        }]

    def get_binding(self, run_id):
        return {
            "run_id": run_id,
            "account_id": self.account_id,
            "strategy_version": STRATEGY_OLD,
            "preset_id": "PRESET-OLD",
            "preset_version": "1",
            "preset_digest": PRESET_DIGEST,
            "binding_hash": "c" * 64,
        }


def _ledger_orders():
    return {
        "buy-1": {
            "terms": {
                "instrument_id": "CN.SH.600000",
                "side": "BUY",
                "quantity": 100,
                "target_date": "2026-10-01",
                "strategy_id": STRATEGY_OLD,
            },
            "accepted_at": "2026-10-01T09:33:00+08:00",
            "state": "FILLED",
            "fill_progress": {"fills": [{
                "quantity": 100,
                "gross": "10000.00",
                "fees": "2.50",
                "cost_basis": "0.00",
                "price": "100.00",
                "occurred_at": "2026-10-01T09:34:00+08:00",
                "raw_facts_digest": "d" * 64,
            }]},
        },
        "sell-1": {
            "terms": {
                "instrument_id": "CN.SH.600000",
                "side": "SELL",
                "quantity": 40,
                "target_date": "2026-10-02",
                "strategy_id": STRATEGY_OLD,
            },
            "accepted_at": "2026-10-02T10:00:00+08:00",
            "state": "FILLED",
            "fill_progress": {"fills": [{
                "quantity": 40,
                "gross": "4200.00",
                "fees": "3.25",
                "cost_basis": "4184.25",
                "price": "105.00",
                "occurred_at": "2026-10-02T10:01:00+08:00",
                "raw_facts_digest": "e" * 64,
            }]},
        },
    }


def _service(root, lease, account_id=ACCOUNT_A, *, model_explainer=None):
    return StrategySummaryService(
        root,
        lease,
        account_id=account_id,
        ledger=_Ledger(lease, account_id, _ledger_orders()),
        strategy_store=_StrategyStore(lease, account_id),
        report_owner=_ReportOwner(lease, account_id),
        model_explainer=model_explainer,
    )


def test_summary_uses_exact_ledger_facts_and_never_substitutes_current_strategy(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        calls = []
        service = _service(
            root,
            lease,
            model_explainer=lambda facts: calls.append(deepcopy(facts)) or {
                "suggestions": ["Review the observed sell flow."],
                "strategy_or_risk_changes_applied": True,
            },
        )
        summary = service.execute("generate", {
            "start_date": "2026-10-01",
            "end_date": "2026-10-02",
        })["summary"]

        assert summary["status"] == "PARTIAL"
        assert summary["metrics"]["orders"]["accepted_count"] == 2
        assert summary["metrics"]["fills"]["count"] == 2
        assert summary["metrics"]["actual_fees"]["value"] == "5.75"
        assert summary["metrics"]["realized_pnl"]["value"] == "12.50"
        assert summary["metrics"]["realized_pnl"]["basis"] == "SELL_GROSS_MINUS_FEES_MINUS_COST_BASIS"
        assert summary["position_changes"]["by_instrument"]["CN.SH.600000"]["net_fill_quantity"] == 60
        assert summary["return_pct"]["value"] is None
        assert summary["max_drawdown_pct"]["value"] is None

        group, = summary["strategy_groups"]
        assert group["strategy_version"] == STRATEGY_OLD
        assert group["approved_strategy"]["status"] == "EXACT_APPROVED_PRESET"
        assert group["approved_strategy"]["strategy_description"] == "Approved baseline"
        assert group["approved_strategy"]["strategy_version_record"] is None
        assert "Current text must not relabel old runs." not in str(group)
        assert group["metrics"]["actual_fees"]["value"] == "5.75"
        assert group["research_deviation"]["causal_attribution"] == "NOT_PROVEN"
        assert group["research_deviation"]["aggregate_differences"] == [{
            "instrument_id": "CN.SH.600000",
            "side": "SELL",
            "actionable_intent_count": 0,
            "accepted_order_count": 1,
            "difference": 1,
        }]

        assert calls and calls[0]["metrics"] == summary["metrics"]
        assert summary["advice"]["authority"] == "ADVISORY_ONLY"
        assert summary["advice"]["strategy_or_risk_changes_applied"] is False
        assert {"source": "DailyNavSnapshotStore", "reason": "OWNER_NOT_BOUND"} in summary["missing"]

        stored = service.get(summary["summary_id"])
        assert stored == summary
        listed = service.execute("list", {"limit": 10})
        assert [row["summary_id"] for row in listed["summaries"]] == [summary["summary_id"]]
        repeated = service.generate({
            "start_date": "2026-10-01",
            "end_date": "2026-10-02",
        })
        assert repeated == summary


def test_summary_journal_is_account_scoped_and_cursor_cannot_cross_accounts(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        service_a = _service(root, lease, ACCOUNT_A)
        summary = service_a.generate("2026-10-01", "2026-10-02")
        service_b = _service(root, lease, ACCOUNT_B)

        assert service_b.get(summary["summary_id"]) is None
        assert service_b.list()["summaries"] == []
        service_a.generate("2026-10-02", "2026-10-02")
        cursor = service_a.list(limit=1)["next_cursor"]
        if cursor is not None:
            try:
                service_b.list(limit=1, cursor=cursor)
            except StrategySummaryError as exc:
                assert exc.code == "CURSOR_INVALID"
            else:
                raise AssertionError("cross-account summary cursor was accepted")


def test_execute_rejects_extra_fields_and_missing_nav_does_not_become_zero_return(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        service = _service(root, lease)
        try:
            service.execute("generate", {
                "start_date": "2026-10-01",
                "end_date": "2026-10-02",
                "risk_policy": {},
            })
        except StrategySummaryError as exc:
            assert exc.code == "REQUEST_FIELDS_INVALID"
        else:
            raise AssertionError("extra financial or risk input was accepted")

        summary = service.generate("2026-10-01", "2026-10-02")
        assert summary["return_pct"] == {
            "value": None,
            "status": "UNAVAILABLE",
            "reason": "OWNER_NOT_BOUND",
        }
        assert summary["max_drawdown_pct"]["value"] is None
