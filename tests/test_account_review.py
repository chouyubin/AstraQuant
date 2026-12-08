from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import sqlite3

import pytest

from aq_next.contracts import digest
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.account_review import AccountReviewError, AccountReviewService


REVIEW_DATE = "2026-10-18"


class FakeLedger:
    def __init__(self, account_id, orders):
        self._snapshot = {
            "account_id": account_id,
            "version": 7,
            "orders": orders,
            "lots": [{"lot_id": f"{account_id}-lot", "instrument_id": "CN.SH.TEST", "quantity": 100}],
            "realized_pnl": "73.00",
            "cash": "10000.00",
        }
        self.reads = 0

    def snapshot(self):
        self.reads += 1
        return deepcopy(self._snapshot)


class FakeTeamRecords:
    def __init__(self, account_id):
        self._account_id = account_id

    def list_runs(self):
        return [{
            "run_id": f"run-{self._account_id}",
            "task_id": f"task-{self._account_id}",
            "snapshot_ref": f"snapshot-{self._account_id}",
            "snapshot_hash": "a" * 64,
            "strategy_version": f"STRAT-{self._account_id}",
            "data_origin": "SYNTHETIC",
            "mode": "PAPER",
            "status": "COMPLETE",
            "result_id": f"result-{self._account_id}",
            "limitations": [],
            "created_at": f"{REVIEW_DATE}T09:00:00+08:00",
            "completed_at": f"{REVIEW_DATE}T09:01:00+08:00",
        }]

    def list_roles(self):
        return [{
            "record_id": f"role-{self._account_id}",
            "run_id": f"run-{self._account_id}",
            "task_id": f"task-{self._account_id}",
            "role_id": "market_analyst",
            "role_kind": "ANALYST",
            "status": "COMPLETE",
            "conclusion": {"stance": self._account_id},
            "evidence_refs": [],
            "counter_evidence": [],
            "limitations": [],
            "created_at": f"{REVIEW_DATE}T09:00:00+08:00",
            "completed_at": f"{REVIEW_DATE}T09:01:00+08:00",
            "persisted_at": f"{REVIEW_DATE}T09:01:01+08:00",
        }]


class FakeStrategy:
    def __init__(self, account_id):
        self.account_id = account_id

    def snapshot(self, *, model_ready):
        assert model_ready is False
        return {
            "strategy": {
                "current": {
                    "version_id": f"strategy-version-{self.account_id}",
                    "strategy_id": "STRAT-DEFAULT",
                    "version": 1,
                    "title": f"Strategy {self.account_id}",
                    "content_hash": "b" * 64,
                    "state": "ACTIVE",
                    "created_at": f"{REVIEW_DATE}T08:00:00+08:00",
                },
                "versions": [],
            }
        }


class FakeRiskEvents:
    def __init__(self, account_id):
        self.account_id = account_id

    def query(self, **kwargs):
        assert kwargs["filters"] == {"from_day": REVIEW_DATE, "to_day": REVIEW_DATE}
        return {
            "events": [{
                "event_id": 1,
                "account_id": self.account_id,
                "type": "RISK_EVALUATED",
                "ts": f"{REVIEW_DATE}T09:02:00+08:00",
                "trading_day": REVIEW_DATE,
                "severity": "INFO",
                "symbol": "CN.SH.TEST",
                "payload": {"outcome": "PASS"},
                "references": {"account_id": self.account_id},
                "time_basis": "TRUSTED_RECEIPT",
                "digest": "c" * 64,
            }],
            "next_since": None,
            "has_more": False,
            "latest_event_id": 1,
            "generation": "generation-1",
            "through_event_id": 1,
        }


class FakeRiskLocks:
    def history(self, *, limit):
        assert limit > 0
        return [
            {"account_id": "account-a", "lock_id": "lock-a", "rule": "R1",
             "trading_day": REVIEW_DATE, "triggered_at": f"{REVIEW_DATE}T09:03:00+08:00",
             "mode": "RESEARCH_ONLY", "status": "ACTIVE"},
            {"account_id": "account-b", "lock_id": "lock-b", "rule": "R2",
             "trading_day": REVIEW_DATE, "triggered_at": f"{REVIEW_DATE}T09:03:00+08:00",
             "mode": "RESEARCH_ONLY", "status": "ACTIVE"},
        ]


def _order(account_id):
    if account_id == "account-b":
        return {}
    return {
        f"order-{account_id}": {
            "terms": {
                "target_date": REVIEW_DATE,
                "instrument_id": "CN.SH.TEST",
                "side": "BUY",
                "quantity": 100,
            },
            "state": "FILLED",
            "accepted_at": f"{REVIEW_DATE}T10:00:00+08:00",
            "fill_progress": {
                "fills": [{
                    "quantity": 100,
                    "price": "10.00",
                    "gross": "1000.00",
                    "fees": "5.00",
                    "occurred_at": f"{REVIEW_DATE}T10:01:00+08:00",
                    "raw_facts_digest": "d" * 64,
                }],
            },
        },
    }


def _service(root, lease, account_id, clock, model_calls):
    return AccountReviewService(
        root,
        lease,
        account_id=account_id,
        ledger=FakeLedger(account_id, _order(account_id)),
        team_record_store=FakeTeamRecords(account_id),
        strategy_store=FakeStrategy(account_id),
        risk_event_stream=FakeRiskEvents(account_id),
        risk_lock_store=FakeRiskLocks(),
        control_profile_reader=lambda selected: {
            "account_id": selected,
            "record_id": f"control-{selected}",
            "version": 3,
            "configuration_digest": "e" * 64,
            "updated_at": f"{REVIEW_DATE}T08:30:00+08:00",
            "profile": {"display_name": selected, "api_key": "should-not-escape"},
        },
        model_explainer=lambda facts: model_calls.append(deepcopy(facts)) or "仅供参考，不执行策略变更。",
        clock=clock,
    )


def test_daily_review_isolated_and_idempotent_for_two_account_profiles(tmp_path):
    root_a = tmp_path / "profile-a"
    root_b = tmp_path / "profile-b"
    root_a.mkdir()
    root_b.mkdir()
    now = [datetime(2026, 10, 19, 9, 0, tzinfo=timezone(timedelta(hours=8)))]
    model_calls_a = []
    model_calls_b = []

    with ProfileLease.acquire(root_a) as lease_a, ProfileLease.acquire(root_b) as lease_b:
        service_a = _service(root_a, lease_a, "account-a", lambda: now[0], model_calls_a)
        service_b = _service(root_b, lease_b, "account-b", lambda: now[0], model_calls_b)

        report_a = service_a.execute("generate", {"date": REVIEW_DATE})["report"]
        report_b = service_b.execute("generate", {"date": REVIEW_DATE})["report"]

        assert report_a["account_id"] == "account-a"
        assert report_b["account_id"] == "account-b"
        assert report_a["status"] == report_b["status"] == "PARTIAL"
        assert report_a["sections"]["orders_and_fills"]["order_count"] == 1
        assert report_b["sections"]["orders_and_fills"]["order_count"] == 0
        assert report_a["sections"]["orders_and_fills"]["fees"] == {
            "value": "5.00", "status": "KNOWN", "currency": "CNY"
        }
        assert report_a["sections"]["orders_and_fills"]["daily_realized_pnl"]["value"] == "0.00"
        assert report_a["sections"]["orders_and_fills"]["daily_realized_pnl"]["status"] == "KNOWN"
        assert report_a["sections"]["strategy_and_research"]["runs"][0]["run_id"] == "run-account-a"
        assert report_b["sections"]["strategy_and_research"]["runs"][0]["run_id"] == "run-account-b"
        assert [row["lock_id"] for row in report_a["sections"]["risk_and_control"]["locks"]] == ["lock-a"]
        assert [row["lock_id"] for row in report_b["sections"]["risk_and_control"]["locks"]] == ["lock-b"]
        assert report_a["sections"]["risk_and_control"]["control_profile"]["profile"] == {
            "display_name": "account-a"
        }
        assert report_a["sections"]["judgment_and_deviations"]["advisory_only"] is True
        assert report_a["strategy_change_requires_user_approval"] is True

        # Changing generation time alone must not create a duplicate report or
        # invoke the model transport again for the same source cut.
        now[0] += timedelta(seconds=30)
        repeated_a = service_a.generate(REVIEW_DATE)
        assert repeated_a["review_id"] == report_a["review_id"]
        assert repeated_a["revision"] == report_a["revision"] == 1
        assert len(model_calls_a) == 1
        assert len(model_calls_b) == 1

        assert service_a.get(report_b["review_id"]) is None
        assert [row["account_id"] for row in service_a.list_reports()["reports"]] == ["account-a"]
        assert [row["account_id"] for row in service_b.list_reports()["reports"]] == ["account-b"]
        assert "should-not-escape" not in str(model_calls_a)
        assert "Bearer" not in str(report_a["sections"]["judgment_and_deviations"])


def test_generate_rejects_future_and_malformed_dates(tmp_path):
    root = tmp_path / "profile"
    root.mkdir()
    now = datetime(2026, 10, 19, 9, 0, tzinfo=timezone(timedelta(hours=8)))
    with ProfileLease.acquire(root) as lease:
        service = AccountReviewService(
            root, lease, account_id="account-a", ledger=FakeLedger("account-a", {}),
            clock=lambda: now,
        )
        with pytest.raises(AccountReviewError, match="REVIEW_DATE_IN_FUTURE"):
            service.generate("2026-10-20")
        with pytest.raises(AccountReviewError, match="REVIEW_DATE_INVALID"):
            service.generate("2026-2-18")


def test_team_record_window_is_read_only_and_verifies_owner_hash(tmp_path):
    root = tmp_path / "profile"
    root.mkdir()
    path = root / "research-team-records.sqlite3"
    payload = {
        "run_id": "run-account-a",
        "task_id": "task-account-a",
        "created_at": "2026-10-17T16:30:00+00:00",
        "strategy_version": "STRAT-A",
    }
    with ProfileLease.acquire(root) as lease:
        db = sqlite3.connect(path)
        try:
            db.execute(
                "CREATE TABLE team_run_records (run_id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                "snapshot_hash TEXT NOT NULL,payload TEXT NOT NULL,payload_hash TEXT NOT NULL,created_at TEXT NOT NULL)"
            )
            db.execute(
                "INSERT INTO team_run_records VALUES(?,?,?,?,?,?)",
                (
                    payload["run_id"], payload["task_id"], "f" * 64,
                    json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                    digest(payload), payload["created_at"],
                ),
            )
            db.commit()
        finally:
            db.close()
        before = path.read_bytes()

        class TeamOwner:
            _profile_lease = lease

            def __init__(self):
                self.path = path

        service = AccountReviewService(
            root, lease, account_id="account-a", ledger=FakeLedger("account-a", {})
        )
        rows, truncated, unknown_time = service._team_rows(
            TeamOwner(), "team_run_records", "run_id", REVIEW_DATE
        )

        assert [row["run_id"] for row in rows] == ["run-account-a"]
        assert not truncated
        assert unknown_time == 0
        assert path.read_bytes() == before
