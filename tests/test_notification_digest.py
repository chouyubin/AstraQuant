from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import threading
import time
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import aq_next.notifications as notification_module
from aq_next.execution.risk_event_stream import RiskEventStream
from aq_next.notifications import AccountNotificationCenter
from aq_next.paper_background_host import BackgroundHostPreferences
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.host_preferences import HostPreferences
from aq_next.persistence.profile_lease import ProfileLease


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DEFAULTS = {
    "keep_awake": False,
    "login_autostart": False,
    "windows_notifications": False,
}


class _Clock:
    def __init__(self, value: datetime):
        self._lock = threading.Lock()
        self._value = value

    def __call__(self) -> datetime:
        with self._lock:
            return self._value

    def set(self, value: datetime) -> None:
        with self._lock:
            self._value = value


class _ExecutionAdapter:
    def request_keep_awake(self):
        return True

    def release_keep_awake(self):
        return True


class _RegistryAdapter:
    def __init__(self):
        self.values = {}

    def read_run_value(self, name):
        return self.values.get(name)

    def write_run_value(self, name, command):
        self.values[name] = command

    def remove_run_value(self, name, expected_command):
        if self.values.get(name) == expected_command:
            self.values.pop(name, None)


class _NotificationAdapter:
    def __init__(self):
        self.calls = []

    def show(self, notification_id, title, message, timeout_seconds):
        self.calls.append((notification_id, title, message, timeout_seconds))
        return True


def _wait_for(predicate, *, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError("condition was not reached before timeout")


def _fill_event(event_id: int, account_id: str, order_key: str, *, side: str):
    return {
        "event_id": event_id,
        "account_id": account_id,
        "type": "ORDER_ACCEPTED",
        "severity": "INFO",
        "symbol": "600519.SH",
        "cache_integrity": "VERIFIED",
        "payload": {
            "order_key": order_key,
            "side": side,
            "instrument_id": "600519.SH",
        },
    }


def _trade_events(account_id: str):
    return [
        _fill_event(1, account_id, "order-1", side="BUY"),
        {
            "event_id": 2, "account_id": account_id, "type": "FILL_RECORDED",
            "severity": "INFO", "symbol": "600519.SH", "cache_integrity": "VERIFIED",
            "payload": {"fill_key": "fill-1", "order_key": "order-1", "quantity": 100, "price": "10.00"},
        },
        _fill_event(3, account_id, "order-2", side="SELL"),
        {
            "event_id": 4, "account_id": account_id, "type": "FILL_RECORDED",
            "severity": "INFO", "symbol": "600519.SH", "cache_integrity": "VERIFIED",
            "payload": {"fill_key": "fill-2", "order_key": "order-2", "quantity": 50, "price": "11.00"},
        },
        {
            "event_id": 5, "account_id": account_id, "type": "RISK_BLOCKED",
            "severity": "BLOCK", "cache_integrity": "VERIFIED", "payload": {},
        },
    ]


def test_account_notification_center_batches_fills_and_keeps_traceable_items(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    now = _Clock(datetime(2026, 10, 19, 10, 0, tzinfo=_SHANGHAI))
    account_a = AccountNotificationCenter(profile, lease, "account-a")
    account_b = AccountNotificationCenter(profile, lease, "account-b")
    generation = "controlled-stream-generation"
    account_a.set_cursor(generation, 0)
    try:
        account_a.ingest_events(
            generation,
            _trade_events("account-a"),
            now=now(),
            digest_interval_minutes=15,
            windows_enabled=True,
        )
        first_page = account_a.list_notifications(limit=10)
        assert [item["kind"] for item in first_page["items"]] == ["IMPORTANT"]
        assert first_page["items"][0]["source_events"][0]["event_id"] == 5
        assert account_a.status(digest_interval_minutes=15)["pending_trade_count"] == 2

        pending_windows = account_a.claim_windows_dispatches()
        assert len(pending_windows) == 1
        account_a.complete_windows_dispatch(
            pending_windows[0]["notification_id"], "SENT",
        )

        now.set(now() + timedelta(minutes=16))
        account_a.ingest_events(
            generation,
            [],
            now=now(),
            digest_interval_minutes=15,
            windows_enabled=True,
        )
        newest = account_a.list_notifications(limit=1)
        digest = newest["items"][0]
        assert digest["kind"] == "TRADE_DIGEST"
        assert digest["source_completeness"] == "COMPLETE"
        assert [source["event_id"] for source in digest["source_events"]] == [2, 4]
        assert "成交汇总（2 笔）" in digest["title"]
        assert "买入 600519.SH 100 股 @ 10.00" in digest["message"]
        assert newest["next_cursor"] == "2"

        older = account_a.list_notifications(limit=1, cursor=newest["next_cursor"])
        assert older["items"][0]["kind"] == "IMPORTANT"
        assert older["next_cursor"] is None
        dispatches = account_a.claim_windows_dispatches()
        assert [item["notification_id"] for item in dispatches] == [digest["notification_id"]]
        account_a.complete_windows_dispatch(digest["notification_id"], "SENT")

        account_a.ingest_events(
            generation,
            _trade_events("account-a"),
            now=now(),
            digest_interval_minutes=15,
            windows_enabled=True,
        )
        assert account_a.status(digest_interval_minutes=15)["item_count"] == 2
        ack = account_a.ack([digest["notification_id"], older["items"][0]["notification_id"]])
        assert ack["acknowledged_count"] == 2

        restarted = AccountNotificationCenter(profile, lease, "account-a")
        persisted = restarted.list_notifications(limit=10)["items"]
        assert len(persisted) == 2
        assert all(item["read"] is True for item in persisted)
        assert all(item["windows_delivery"] == "SENT" for item in persisted)
        assert restarted.claim_windows_dispatches() == []

        account_b.set_cursor(generation, 0)
        account_b.ingest_events(
            generation,
            [
                {
                    "event_id": 6, "account_id": "account-b", "type": "RISK_LOCK_TRIGGERED",
                    "severity": "BLOCK", "cache_integrity": "LEGACY_UNVERIFIED", "payload": {},
                },
                {
                    "event_id": 7, "account_id": "account-b", "type": "FILL_RECORDED",
                    "severity": "INFO", "symbol": "600000.SH",
                    "cache_integrity": "LEGACY_UNVERIFIED",
                    "payload": {"fill_key": "fill-b-1", "order_key": "order-b-1", "quantity": 200},
                },
            ],
            now=now(),
            digest_interval_minutes=15,
            windows_enabled=False,
        )
        now.set(now() + timedelta(minutes=16))
        account_b.ingest_events(
            generation,
            [],
            now=now(),
            digest_interval_minutes=15,
            windows_enabled=False,
        )
        account_b_items = account_b.list_notifications(limit=10)["items"]
        assert {item["kind"] for item in account_b_items} == {"IMPORTANT", "TRADE_DIGEST"}
        assert all(item["windows_delivery"] == "SUPPRESSED" for item in account_b_items)
        assert all(item["source_completeness"] == "INCOMPLETE" for item in account_b_items)
        assert all("incomplete" in item["message"].lower() or "不完整" in item["message"]
                   for item in account_b_items)
        assert account_b.claim_windows_dispatches() == []
        assert account_b.status(digest_interval_minutes=15)["unread_count"] == 2
        assert account_a.path != account_b.path
    finally:
        lease.close()


def test_host_persists_immediate_alert_and_does_not_resend_after_restart(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    initialized = workbench.execute(
        "initialize_account",
        {"command_key": "notification-center-init", "initial_cash": "100000.00"},
    )
    account_id = initialized["account_id"]
    stream = RiskEventStream(profile / "paper-risk.sqlite3", profile_lease=lease)
    bootstrap._paper_application = SimpleNamespace(
        _risk_components={"event_stream": stream},
    )
    preferences = HostPreferences(lease)
    preferences.save({**_DEFAULTS, "windows_notifications": True})
    clock = _Clock(datetime(2026, 10, 19, 15, 0, tzinfo=_SHANGHAI))
    notifications = _NotificationAdapter()
    service = BackgroundHostPreferences(
        bootstrap,
        [sys.executable, "-m", "aq_next.desktop", "--profile-root", str(profile)],
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=notifications,
        poll_interval_seconds=0.05,
        notification_clock=clock,
    )
    service._start_account_review_schedule = lambda: None
    service2 = None
    bootstrap2 = None
    lease2 = None
    try:
        started = service.start()
        assert started["notification_config"]["digest_interval_minutes"] == 15
        assert service.config() == {
            "account_id": account_id,
            "digest_interval_minutes": 15,
        }
        assert service.config({"digest_interval_minutes": 12}) == {
            "account_id": account_id,
            "digest_interval_minutes": 12,
        }
        assert service.config(None) == {
            "account_id": account_id,
            "digest_interval_minutes": 12,
        }
        _wait_for(
            lambda: service._notification_center is not None
            and service._notification_center.cursor_initialized()
            and service._notification_center.cursor()["generation"] is None
        )
        assert service._notification_center._account_id == account_id
        event = stream.append_event(
            "notification-center-test", 1, "ORDER_REJECTED",
            trading_day=None,
            account_id=account_id,
            payload={
                "order_key": "order-rejected-1",
                "reservation_key": "notification-test-1",
                "instrument_id": "600519.SH",
                "side": "BUY",
                "quantity": 100,
                "limit_price": "10.00",
                "decision_key": "decision-1",
                "codes": ["RISK_BLOCK"],
            },
            severity="BLOCK",
        )
        source_event = stream.query(since_event_id=0, limit=100)["events"][-1]
        assert source_event["account_id"] == account_id
        try:
            _wait_for(lambda: len(notifications.calls) == 1)
        except AssertionError as exc:
            raise AssertionError(
                f"{exc}; status={service.status()}; "
                f"items={service._notification_center.list_notifications(limit=10)}; "
                f"source_event={source_event}"
            ) from exc
        first_items = service.list({"limit": 10, "cursor": None})["items"]
        alert = first_items[0]
        assert alert["kind"] == "IMPORTANT"
        assert alert["read"] is False
        assert alert["source_events"] == [{
            "generation": alert["source_events"][0]["generation"],
            "event_id": event["event_id"],
            "type": "ORDER_REJECTED",
        }]
        assert alert["windows_delivery"] == "SENT"
        assert "RISK_BLOCK" not in alert["message"]
        assert service.ack({"notification_ids": [alert["notification_id"]]})["acknowledged_count"] == 1
        service.close(timeout_seconds=3.0)
        bootstrap._paper_application = None
        bootstrap.close()
        lease.close()

        lease2 = ProfileLease.acquire(profile)
        bootstrap2 = create_bootstrap_application(profile, lease2)
        stream2 = RiskEventStream(profile / "paper-risk.sqlite3", profile_lease=lease2)
        bootstrap2._paper_application = SimpleNamespace(
            _risk_components={"event_stream": stream2},
        )
        notifications2 = _NotificationAdapter()
        service2 = BackgroundHostPreferences(
            bootstrap2,
            [sys.executable, "-m", "aq_next.desktop", "--profile-root", str(profile)],
            execution_adapter=_ExecutionAdapter(),
            registry_adapter=_RegistryAdapter(),
            notification_adapter=notifications2,
            poll_interval_seconds=0.05,
            notification_clock=clock,
        )
        service2._start_account_review_schedule = lambda: None
        service2.start()
        def restart_caught_up():
            items = service2.list({"limit": 10, "cursor": None})["items"]
            return items if items and items[0]["windows_delivery"] == "SENT" else None
        persisted = _wait_for(restart_caught_up)
        assert persisted[0]["notification_id"] == alert["notification_id"]
        assert persisted[0]["read"] is True
        assert notifications2.calls == []
    finally:
        if service2 is not None:
            service2.close(timeout_seconds=3.0)
        if bootstrap2 is not None:
            bootstrap2._paper_application = None
            bootstrap2.close()
        if lease2 is not None:
            lease2.close()
        if service is not None:
            # close() is idempotent after the first shutdown.
            service.close(timeout_seconds=3.0)
        if getattr(bootstrap, "_profile_lease", None) is lease:
            bootstrap._paper_application = None
            try:
                bootstrap.close()
            except Exception:
                pass
        try:
            lease.close()
        except Exception:
            pass


def test_warn_recoverable_error_is_immediate_but_warn_hold_is_not(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    center = AccountNotificationCenter(profile, lease, "account-a")
    generation = "recoverable-warn-stream"
    center.set_cursor(generation, 0)
    try:
        center.ingest_events(
            generation,
            [
                {
                    "event_id": 1, "account_id": "account-a",
                    "type": "SCHEDULE_TASK_FINISHED", "severity": "WARN",
                    "cache_integrity": "VERIFIED", "payload": {"status": "HOLD"},
                },
                {
                    "event_id": 2, "account_id": "account-a",
                    "type": "ERROR_RECOVERABLE", "severity": "WARN",
                    "cache_integrity": "VERIFIED", "payload": {"code": "GRAPH_RESEARCH_FAILED"},
                },
            ],
            now=datetime(2026, 10, 19, 10, 0, tzinfo=_SHANGHAI),
            digest_interval_minutes=15,
            windows_enabled=True,
        )
        result = center.list_notifications(limit=10)
        assert len(result["items"]) == 1
        item = result["items"][0]
        assert item["source_events"] == [{
            "generation": generation, "event_id": 2, "type": "ERROR_RECOVERABLE",
        }]
        assert item["importance"] == "HIGH"
        assert "GRAPH_RESEARCH_FAILED" not in item["message"]
    finally:
        lease.close()


def test_archive_keeps_old_notifications_pageable_acknowledgeable_and_deduped(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    center = AccountNotificationCenter(profile, lease, "account-a")
    now = datetime(2026, 10, 19, 10, 0, tzinfo=_SHANGHAI)
    try:
        event_rows = [
            {
                "generation": f"strategy-optimization:OPT-{index:024d}",
                "event_id": 1,
                "type": "STRATEGY_CANDIDATE_PENDING",
            }
            for index in range(1103)
        ]
        for offset in range(0, len(event_rows), 100):
            center.ingest_source_notifications(
                event_rows[offset:offset + 100], now=now, windows_enabled=True,
                source_cursor_name="strategy_optimization",
                source_cursor="opaque-cursor" if offset == 1100 else None,
            )

        restarted = AccountNotificationCenter(profile, lease, "account-a")
        assert restarted.source_cursor("strategy_optimization") == "opaque-cursor"
        assert restarted.status(digest_interval_minutes=15)["archived_item_count"] == 103
        all_items = []
        cursor = None
        while True:
            page = restarted.list_notifications(limit=100, cursor=cursor)
            all_items.extend(page["items"])
            cursor = page["next_cursor"]
            if cursor is None:
                break
        assert len(all_items) == 1103
        assert [item["sequence"] for item in all_items] == list(range(1103, 0, -1))
        oldest = all_items[-1]
        restarted.suppress_pending_windows()

        duplicate = restarted.ingest_source_notifications(
            [event_rows[0]], now=now, windows_enabled=False,
        )
        assert duplicate["ingested_count"] == 0
        restarted.ingest_source_notifications(
            [{
                "generation": "strategy-optimization:OPT-new-notification",
                "event_id": 1,
                "type": "STRATEGY_CANDIDATE_PENDING",
            }],
            now=now,
            windows_enabled=False,
        )
        assert restarted.list_notifications(limit=1)["items"][0]["sequence"] == 1104

        ack = restarted.ack([oldest["notification_id"]])
        assert ack == {
            "acknowledged": [oldest["notification_id"]],
            "acknowledged_count": 1,
        }
        restarted_after_ack = AccountNotificationCenter(profile, lease, "account-a")
        archived_oldest = restarted_after_ack.list_notifications(limit=1, cursor="2")["items"]
        assert archived_oldest[0]["sequence"] == 1
        assert archived_oldest[0]["read"] is True
        assert archived_oldest[0]["windows_delivery"] == "SUPPRESSED"
    finally:
        lease.close()


def test_notification_v1_migration_preserves_known_history_gap(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    center = AccountNotificationCenter(profile, lease, "account-a")
    try:
        legacy = center._empty_state(center._profile_digest, center._account_digest)
        for key in (
            "source_cursors", "history_gap_count", "archive_item_count",
            "archive_first_sequence", "archive_last_sequence", "archive_dispatch_page",
        ):
            legacy.pop(key)
        legacy["schema"] = "AQN-ACCOUNT-NOTIFICATION-CENTER/1"
        legacy["next_sequence"] = 1201
        center.path.parent.mkdir(parents=True, exist_ok=True)
        center.path.write_text(json.dumps(legacy), encoding="utf-8")

        status = center.status(digest_interval_minutes=15)
        assert status["history_gap_count"] == 1200
        assert status["archived_item_count"] == 0
        center.set_cursor(None, 0)
        persisted = json.loads(center.path.read_text(encoding="utf-8"))
        assert persisted["schema"] == "AQN-ACCOUNT-NOTIFICATION-CENTER/2"
        assert persisted["history_gap_count"] == 1200
        assert persisted["archive_item_count"] == 0
    finally:
        lease.close()


def test_archive_dispatch_claim_and_completion_update_old_page(tmp_path, monkeypatch):
    monkeypatch.setattr(notification_module, "_MAX_ITEMS", 2)
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    center = AccountNotificationCenter(profile, lease, "account-a")
    now = datetime(2026, 10, 19, 10, 0, tzinfo=_SHANGHAI)
    try:
        center.ingest_source_notifications(
            [
                {
                    "generation": f"strategy-optimization:OPT-{index:024d}",
                    "event_id": 1,
                    "type": "STRATEGY_CANDIDATE_PENDING",
                }
                for index in range(4)
            ],
            now=now,
            windows_enabled=True,
        )
        with center._lock, lease.operation(), lease.commit_operation():
            state = center._read_locked()
            for item in state["items"]:
                item["windows_delivery"] = "SUPPRESSED"
            center._write_locked(state)

        claimed = center.claim_windows_dispatches(limit=2)
        assert [item["sequence"] for item in claimed] == [1, 2]
        for item in claimed:
            center.complete_windows_dispatch(
                item["notification_id"],
                "SENT" if item["sequence"] == 1 else "ERROR",
            )
        archived = center.list_notifications(limit=2, cursor="3")["items"]
        assert [item["sequence"] for item in archived] == [2, 1]
        assert [item["windows_delivery"] for item in archived] == ["ERROR", "SENT"]
    finally:
        lease.close()
