from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.account_review import AccountReviewService
from aq_next.research.strategy_summary import StrategySummaryError, StrategySummaryService
from aq_next.research.fill_profit import sell_realized_pnl


ACCOUNT = "account-fill-profit"
OTHER_ACCOUNT = "account-other"
START = "2026-10-17"
SELL_DAY = "2026-10-18"
END = "2026-10-19"
NOW = datetime(2026, 10, 19, 9, 0, tzinfo=timezone(timedelta(hours=8)))


@pytest.mark.parametrize("gross", ["1e999", "NaN", "1.001"])
def test_invalid_money_fact_is_unknown_instead_of_crashing(gross):
    assert sell_realized_pnl({
        "gross": gross, "fees": "1.00", "cost_basis": "2.00",
        "raw_facts_digest": "a" * 64,
    }) == (None, "SELL_GROSS_FACT_UNKNOWN")


def test_missing_readonly_summary_does_not_create_a_store_or_ignore_invalid_path(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        service = _strategy_service(root, lease, {})
        assert service.list()["summaries"] == []
        assert not service.db_path.exists()
        service.db_path.mkdir()
        with pytest.raises(StrategySummaryError, match="SUMMARY_STORE_UNAVAILABLE"):
            service.list()


class _Ledger:
    def __init__(self, account_id, orders):
        self.account_id = account_id
        self.orders = orders

    def snapshot(self):
        return {"account_id": self.account_id, "orders": deepcopy(self.orders)}


def _fill(*, quantity, gross, fees, cost_basis, occurred_at, digest="a" * 64):
    fill = {
        "quantity": quantity,
        "gross": gross,
        "fees": fees,
        "cost_basis": cost_basis,
        "price": "105.00",
        "occurred_at": occurred_at,
        "raw_facts_digest": digest,
    }
    return fill


def _order(*, side, accepted_at, fills, target_date, state="PARTIALLY_FILLED", with_progress=True):
    order = {
        "terms": {
            "instrument_id": "CN.SH.600000",
            "side": side,
            "quantity": 100,
            "target_date": target_date,
            "strategy_id": "STRAT-TEST",
        },
        "accepted_at": accepted_at,
        "state": state,
    }
    if with_progress:
        order["fill_progress"] = {"fills": fills}
    else:
        order["result"] = {
            "gross": "4200.00",
            "fees": "3.25",
            "confirmed_at": accepted_at,
        }
    return order


def _cross_day_orders(*, missing_cost=False, legacy_full=False):
    orders = {
        "buy-previous": _order(
            side="BUY",
            accepted_at=f"{START}T09:30:00+08:00",
            target_date=START,
            state="FILLED",
            fills=[_fill(
                quantity=100,
                gross="10000.00",
                fees="5.00",
                cost_basis="0.00",
                occurred_at=f"{START}T09:31:00+08:00",
                digest="b" * 64,
            )],
        ),
        "sell-current": _order(
            side="SELL",
            accepted_at=f"{SELL_DAY}T10:00:00+08:00",
            target_date=SELL_DAY,
            fills=[_fill(
                quantity=40,
                gross="4200.00",
                fees="3.25",
                cost_basis=None if missing_cost else "4020.00",
                occurred_at=f"{SELL_DAY}T10:01:00+08:00",
                digest="c" * 64,
            )],
        ),
        "sell-next": _order(
            side="SELL",
            accepted_at=f"{END}T10:00:00+08:00",
            target_date=END,
            fills=[_fill(
                quantity=10,
                gross="1000.00",
                fees="1.00",
                cost_basis="900.00",
                occurred_at=f"{END}T10:01:00+08:00",
                digest="d" * 64,
            )],
        ),
    }
    if legacy_full:
        orders["legacy-full-sell"] = _order(
            side="SELL",
            accepted_at=f"{SELL_DAY}T11:00:00+08:00",
            target_date=SELL_DAY,
            state="FILLED",
            fills=[],
            with_progress=False,
        )
    return orders


def _account_service(root, lease, orders, *, account_id=ACCOUNT, max_records=300, ledger_account_id=None):
    return AccountReviewService(
        root,
        lease,
        account_id=account_id,
        ledger=_Ledger(ledger_account_id or account_id, orders),
        clock=lambda: NOW,
        max_records=max_records,
    )


def _strategy_service(root, lease, orders, *, account_id=ACCOUNT, max_records=5000, ledger_account_id=None):
    return StrategySummaryService(
        root,
        lease,
        account_id=account_id,
        ledger=_Ledger(ledger_account_id or account_id, orders),
        strategy_store=None,
        report_owner=None,
        max_records=max_records,
    )


def test_account_daily_realized_pnl_uses_cross_day_partial_sell_facts_only(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        service = _account_service(root, lease, _cross_day_orders())
        report = service.execute("generate", {"date": SELL_DAY})["report"]
        daily = report["sections"]["orders_and_fills"]["daily_realized_pnl"]

        assert daily["status"] == "KNOWN"
        assert daily["value"] == "176.75"
        assert daily["time_basis"] == "LEDGER_FILL_OCCURRED_AT_ASIA_SHANGHAI"
        assert daily["basis"] == "SELL_GROSS_MINUS_FEES_MINUS_COST_BASIS"
        assert [row["order_id"] for row in daily["contributions"]] == ["sell-current"]
        assert daily["contributions"][0]["gross"] == "4200.00"
        assert daily["contributions"][0]["fees"] == "3.25"
        assert daily["contributions"][0]["cost_basis"] == "4020.00"
        assert daily["contributions"][0]["evidence_sha256"] == "c" * 64
        assert report["sections"]["orders_and_fills"]["fees"] == {
            "value": "3.25",
            "status": "KNOWN",
            "currency": "CNY",
        }


def test_account_missing_cost_legacy_full_and_wrong_account_stay_unknown(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        missing_cost = _account_service(
            root, lease, _cross_day_orders(missing_cost=True), account_id="account-missing-cost",
        ).execute("generate", {"date": SELL_DAY})["report"]
        daily = missing_cost["sections"]["orders_and_fills"]["daily_realized_pnl"]
        assert daily["status"] == "UNAVAILABLE"
        assert daily["value"] is None
        assert "SELL_COST_BASIS_UNKNOWN" in daily["unknown_reasons"]

        missing_time_orders = _cross_day_orders()
        missing_time_orders["sell-current"]["fill_progress"]["fills"][0]["occurred_at"] = None
        missing_time = _account_service(
            root, lease, missing_time_orders, account_id="account-missing-time",
        ).execute("generate", {"date": SELL_DAY})["report"]
        daily = missing_time["sections"]["orders_and_fills"]["daily_realized_pnl"]
        assert daily["status"] == "UNAVAILABLE"
        assert daily["value"] is None
        assert "FILL_TIME_UNKNOWN" in daily["unknown_reasons"]

        missing_evidence_orders = _cross_day_orders()
        missing_evidence_orders["sell-current"]["fill_progress"]["fills"][0]["raw_facts_digest"] = None
        missing_evidence = _account_service(
            root, lease, missing_evidence_orders, account_id="account-missing-evidence",
        ).execute("generate", {"date": SELL_DAY})["report"]
        daily = missing_evidence["sections"]["orders_and_fills"]["daily_realized_pnl"]
        assert daily["status"] == "UNAVAILABLE"
        assert daily["value"] is None
        assert "SELL_RAW_FACT_UNAVAILABLE" in daily["unknown_reasons"]

        legacy = _account_service(
            root, lease, _cross_day_orders(legacy_full=True), account_id="account-legacy",
        ).execute("generate", {"date": SELL_DAY})["report"]
        daily = legacy["sections"]["orders_and_fills"]["daily_realized_pnl"]
        assert daily["status"] == "PARTIAL"
        assert daily["value"] is None
        assert "LEGACY_FULL_SELL_SPLIT_UNAVAILABLE" in daily["unknown_reasons"]

        mismatched = _account_service(
            root, lease, _cross_day_orders(), account_id="account-mismatch",
            ledger_account_id=OTHER_ACCOUNT,
        ).execute("generate", {"date": SELL_DAY})["report"]
        daily = mismatched["sections"]["orders_and_fills"]["daily_realized_pnl"]
        assert daily["status"] == "UNAVAILABLE"
        assert daily["value"] is None
        assert daily["reason"] == "LEDGER_UNAVAILABLE_OR_ACCOUNT_MISMATCH"


def test_account_order_scan_truncation_prevents_a_false_daily_total(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        service = _account_service(
            root, lease, _cross_day_orders(), account_id="account-truncated", max_records=1,
        )
        report = service.execute("generate", {"date": SELL_DAY})["report"]
        daily = report["sections"]["orders_and_fills"]["daily_realized_pnl"]

        assert daily["status"] == "UNAVAILABLE"
        assert daily["value"] is None
        assert "LEDGER_ORDER_SCAN_TRUNCATED" in daily["unknown_reasons"]
        assert daily["contributions"] == []


def test_strategy_summary_derives_sell_realized_pnl_and_keeps_unknowns(tmp_path):
    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        summary = _strategy_service(root, lease, _cross_day_orders()).generate(START, SELL_DAY)
        realized = summary["metrics"]["realized_pnl"]
        assert realized["status"] == "KNOWN"
        assert realized["value"] == "176.75"
        assert realized["basis"] == "SELL_GROSS_MINUS_FEES_MINUS_COST_BASIS"
        assert realized["source_fields"] == [
            "Ledger.fill_progress.fills[].gross",
            "Ledger.fill_progress.fills[].fees",
            "Ledger.fill_progress.fills[].cost_basis",
        ]

        missing_cost = _strategy_service(
            root, lease, _cross_day_orders(missing_cost=True), account_id="account-strategy-missing",
        ).generate(START, SELL_DAY)
        realized = missing_cost["metrics"]["realized_pnl"]
        assert realized["status"] == "INCOMPLETE"
        assert realized["value"] is None
        assert any(
            row.get("reason") == "SELL_COST_BASIS_UNKNOWN"
            for row in missing_cost["missing"]
        )

        legacy = _strategy_service(
            root, lease, _cross_day_orders(legacy_full=True),
            account_id="account-strategy-legacy",
        ).generate(START, SELL_DAY)
        assert legacy["metrics"]["realized_pnl"]["value"] is None
        assert any(
            row.get("reason") == "LEGACY_FULL_SELL_SPLIT_UNAVAILABLE"
            for row in legacy["missing"]
        )

        mismatched = _strategy_service(
            root, lease, _cross_day_orders(), account_id="account-strategy-mismatch",
            ledger_account_id=OTHER_ACCOUNT,
        ).generate(START, SELL_DAY)
        realized = mismatched["metrics"]["realized_pnl"]
        assert realized["status"] == "UNAVAILABLE"
        assert realized["value"] is None
        assert any(
            row.get("reason") == "LEDGER_ACCOUNT_MISMATCH"
            for row in mismatched["missing"]
        )

        truncated = _strategy_service(
            root, lease, _cross_day_orders(), account_id="account-strategy-truncated",
            max_records=1,
        ).generate(START, SELL_DAY)
        realized = truncated["metrics"]["realized_pnl"]
        assert realized["status"] == "INCOMPLETE"
        assert realized["value"] is None
        assert any(
            row.get("reason") == "LEDGER_ORDER_SCAN_TRUNCATED"
            for row in truncated["missing"]
        )


def test_review_explanation_receives_known_daily_pnl_without_a_false_unavailable_limitation(tmp_path):
    captured = []

    def explain(facts):
        captured.append(facts)
        return "Only the supplied verified facts are explained."

    root = tmp_path / "profile"
    with ProfileLease.acquire(root) as lease:
        service = AccountReviewService(
            root, lease, account_id=ACCOUNT,
            ledger=_Ledger(ACCOUNT, _cross_day_orders()),
            model_explainer=explain, clock=lambda: NOW,
        )
        report = service.generate(SELL_DAY)

    assert len(captured) == 1
    pnl = captured[0]["sections"]["orders_and_fills"]["daily_realized_pnl"]
    assert pnl["status"] == "KNOWN"
    assert pnl["value"] == "176.75"
    assert not any("Daily realized PnL is unavailable" in line for line in captured[0]["limitations"])
    assert report["sections"]["judgment_and_deviations"]["advisory_only"] is True
