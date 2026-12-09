"""Product-facing acceptance, using isolated local accounts and explicit source fixtures."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from aq_next.research.short_term_screener import hard_screen
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.weixin_context_assembler import assemble_weixin_context, prompt_size, render
from aq_next.weixin_memory_store import active_memory, handle_memory_command, recall_research_refs
from aq_next.weixin_watchdog import SourceCircuit, backup_receipt_freshness, due_daily_canary
from test_personal_weixin import http_sandbox, post


def test_preference_replaces_and_keeps_receipt_and_forget_is_scoped(tmp_path):
    alpha = SandboxMultiAgentStore(tmp_path, "a")
    beta = SandboxMultiAgentStore(tmp_path, "b")
    assert "M0001" in handle_memory_command(alpha, "记住：简洁回答")
    assert "M0002" in handle_memory_command(alpha, "记住：详细回答")
    assert "没" in handle_memory_command(beta, "/memory")
    assert active_memory(alpha) == ["回答偏好：详细"]
    with alpha._lock:
        assert alpha._load_unlocked()["weixin_memory"][0]["status"] == "SUPERSEDED"
    assert "未保存" in handle_memory_command(alpha, "记住：海特高新持仓 500 股")
    assert "未保存" in handle_memory_command(alpha, "记住：实时股价 10.01 元")
    assert "M0002" in handle_memory_command(alpha, "忘掉 M0002")
    assert active_memory(alpha) == []


def test_100_rounds_budget_and_old_fact_immunity_with_real_saved_exclusion(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "qa")
    history, size_at = [], {}
    now = datetime(2026, 12, 8, 7, tzinfo=timezone.utc)
    for turn in range(1, 101):
        if turn == 3:
            assert "M0001" in handle_memory_command(team, "记住：避开科创板")
        if turn == 5:
            history.append({"content": "目前持仓 500 股，股价 17.20 元。"})
        history.append({"content": "跟踪公告。历史工具返回 bars: [" + "RAW_OHLCV" * 1000 + "]"})
        positions = [{"symbol": "002023.SZ", "quantity": 500}] if turn < 25 else []
        layers = assemble_weixin_context({"messages": history, "discipline": [
            {"value": row} for row in active_memory(team)
        ]}, {"positions": positions}, goal="研究 002023.SZ")
        payload = render(layers)
        size_at[turn] = prompt_size([{"role": "user", "content": payload}])
        assert size_at[turn] < 8000 and "RAW_OHLCV" not in payload
        if turn == 30:
            assert layers["ledger_current_only"]["positions"] == [] and "500" not in payload
        if turn == 98:
            market = [{"symbol": "688001.SH", "name": "样本一", "price": "10.12", "amount": "250000000",
                       "as_of": now.isoformat(), "low": "9.99", "high": "10.50", "volume": "500000"}]
            rows, reasons = hard_screen(market, permitted={"688001.SH"}, cash="100000", now=now,
                                        disciplines=active_memory(team))
            assert rows == [] and reasons == {"DISCIPLINE_OR_SPECIAL_TREATMENT": 1}
    assert size_at[100] <= size_at[15] + 120


def test_scoped_recall_only_recent_three_no_raw_money_or_other_binding():
    base = {"status": "COMPLETED", "summary": "可用资金 99999。", "verified_symbols": ["002023.SZ"]}
    rows = [{**base, "day": f"2026-12-0{i}", "run_id": f"{i:016X}"} for i in range(1, 6)]
    rows.append({**base, "day": "2026-12-08", "run_id": "AAAAAAAAAAAAAAAA", "weixin_delivery_thread": "other"})
    refs = recall_research_refs(rows, "002023.SZ", thread="mine")
    assert len(refs) == 3 and not any("99999" in row["text"] or "AAAAAAAAAAAAAAAA" in row["text"] for row in refs)
    assert "2026-12-05" in refs[0]["text"]
    assert recall_research_refs(rows, "600519.SH") == []


def test_source_circuit_and_daily_canary_are_bounded():
    tick = [123.0]
    circuit = SourceCircuit(lambda: tick[0])
    for i in range(5):
        circuit.record("quotes", False)
        tick[0] += 1
        assert circuit.open("quotes") == (i >= 2)
    assert not circuit.open("news")
    assert not circuit.open("other-account")
    tick[0] += 301
    assert not circuit.open("quotes")
    now = datetime(2026, 12, 8, 1, 0, tzinfo=timezone.utc)
    assert due_daily_canary({}, (now - timedelta(seconds=1)).timestamp()) is None
    assert due_daily_canary({}, now.timestamp()) == "2026-12-08"
    assert due_daily_canary({"last_daily_canary": {"day": "2026-12-08"}}, now.timestamp()) is None


def test_backup_canary_uses_only_age_of_bound_success_receipt():
    now = datetime(2026, 12, 8, 1, tzinfo=timezone.utc)
    schema = "AQN-PROFILE-BACKUP-SCHEDULE/1"
    for hours, expected in [(0, "FRESH"), (36, "FRESH"), (37, "STALE"), (-1, "UNVERIFIED")]:
        receipt = {"schema": schema, "status": "failed", "error_code": "PROFILE_SNAPSHOT_BUSY",
                   "last_success_at": (now - timedelta(hours=hours)).isoformat()}
        assert backup_receipt_freshness(lambda: receipt, now) == expected
    assert backup_receipt_freshness(lambda: {"schema": schema}, now) == "NO_SUCCESS_RECEIPT"
    assert backup_receipt_freshness(lambda: {"schema": schema, "last_success_at": "bad"}, now) == "UNVERIFIED"
    assert backup_receipt_freshness(lambda: None, now) == "UNVERIFIED"


def test_authenticated_poll_projects_the_host_backup_receipt_once(tmp_path, monkeypatch):
    from aq_next import personal_weixin, web

    today = datetime(2026, 12, 8, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(personal_weixin.time, "time", lambda: today.timestamp())
    calls = []

    def read_backup_status():
        calls.append(1)
        return {"schema": "AQN-PROFILE-BACKUP-SCHEDULE/1", "last_success_at": today.isoformat(),
                "last_success_bundle_ref": "private-backup-reference"}

    # Supply only the backup reader for a loopback fixture; retain the same
    # handler, bridge bearers and account path as the normal product.
    monkeypatch.setattr(web.Handler, "_personal_weixin_backup_schedule_status", lambda self: read_backup_status())
    with http_sandbox(tmp_path) as (wb, url, csrf):
        wb.execute("local_sandbox_enable", {"initial_cash": "100000", "start_automatic": False})
        prefix = "/api/personal-weixin/"
        rc, enabled = post(url, prefix + "enable", {"notifications_enabled": True}, **{"X-AQN-CSRF": csrf})
        assert rc == 200, enabled
        bearer = {"Authorization": "Bearer " + json.loads(Path(enabled["connection_file"]).read_text())["token"]}
        rc, body = post(url, prefix + "bridge/message", {
            "account_id": "wx-test", "sender_id": "owner", "message_id": "bind-canary",
            "text": "绑定 " + enabled["pairing_code"],
        }, **bearer)
        assert rc == 200, body
        assert post(url, prefix + "bridge/poll")[0] == 401
        assert calls == []
        assert post(url, prefix + "bridge/poll", **bearer)[0] == 200
        assert post(url, prefix + "bridge/poll", **bearer)[0] == 200
        assert calls == [1]
        snapshot = wb.personal_weixin._read()["last_daily_canary"]
        assert snapshot["backup_freshness"] == "FRESH"
        assert "private-backup-reference" not in json.dumps(snapshot)
        wb.close()


def test_memory_governance_on_authenticated_http_is_zero_model_and_survives_new_thread(tmp_path, monkeypatch):
    from aq_next import sandbox_session_dispatcher

    def forbidden(*_, **__):
        raise AssertionError("Unexpected model dispatch for memory command")

    monkeypatch.setattr(sandbox_session_dispatcher, "predict_dispatch", forbidden)
    with http_sandbox(tmp_path) as (wb, url, csrf):
        wb.execute("local_sandbox_enable", {"initial_cash": "100000", "start_automatic": False})
        prefix = "/api/personal-weixin/"
        enabled = post(url, prefix + "enable", {"notifications_enabled": True}, **{"X-AQN-CSRF": csrf})[1]
        bearer = {"Authorization": "Bearer " + json.loads(Path(enabled["connection_file"]).read_text())["token"]}
        def send(mid, text):
            rc, body = post(url, prefix + "bridge/message", {
                "account_id": "wx-test", "sender_id": "owner", "message_id": mid, "text": text,
            }, **bearer)
            assert rc == 200, body
            return body["text"]
        send("bind", "绑定 " + enabled["pairing_code"])
        assert "未保存" in send("no-hold", "请记住：海特高新目前持仓 500 股")
        assert "M0001" in send("memo", "记住：避开科创板")
        send("new", "/new")
        assert "避开" not in send("list", "/memory")
        assert "科创板" in send("list2", "/memory")
        assert "已忘掉" in send("forget", "忘掉 M0001")
        assert "还没有" in send("empty", "/memory")
        rc, _ = post(url, prefix + "bridge/poll", **bearer)
        assert rc == 200
        assert wb.personal_weixin._read().get("last_daily_canary", {}).get("ledger") == "READABLE" or (
            datetime.now(timezone.utc) + timedelta(hours=8)).hour < 9
        assert not wb._local_sandbox_store().status()["orders"]
        wb.close()


def test_canary_checks_only_approved_primary_and_one_compatible_backup(monkeypatch):
    from io import BytesIO
    from urllib.error import HTTPError
    from urllib.parse import urlsplit

    from aq_next import sandbox_multi_agent
    from aq_next.providers import openai_compatible as provider
    from aq_next.weixin_watchdog import probe_model_directories

    calls = []
    grants = [{"service_id": name, "model": name, "connection_id": name, "weixin": True}
              for name in ("backup", "unapproved", "different_protocol", "primary")]

    class Team:
        def bind_cloud_context(self, _settings, selection, *, weixin):
            assert weixin
            grant = next(row for row in grants if row["service_id"] == selection.get("service_id", "primary"))
            if grant["service_id"] == "unapproved":
                return grant
            return {**grant, "_cloud_grant_check": lambda config, key: None}

        def sandbox_cloud_permissions(self, _settings, _view):
            return {"grants": grants}

    def lookup(_settings, *, requested_service, requested_model):
        config = provider.LLMProviderConfig(
            provider_type="openai-compatible", base_url=f"https://{requested_service}.invalid/v1",
            protocol="openai-responses" if requested_service == "different_protocol" else "openai-chat-completions",
            deployment="USER_CONFIGURED_REMOTE", quick_model=requested_model, max_retries=3,
        )
        return config, "isolated-fixture", {"remote": True, "connection_id": requested_service}

    def opener(request, *, timeout):
        parts = urlsplit(request.full_url)
        calls.append((parts.hostname, request.method, parts.path, request.data, timeout))
        if parts.hostname == "backup.invalid":
            raise HTTPError(request.full_url, 401, "private", {}, None)
        return BytesIO(b'{"data":[{"id":"primary"}]}')

    monkeypatch.setattr(sandbox_multi_agent, "_resolve_model_route", lookup)
    monkeypatch.setattr(provider, "_DEFAULT_OPENER", opener)
    assert probe_model_directories(Team(), object()) == {"primary": "MODEL_LISTED", "backup": "AUTH_FAILED"}
    assert calls == [(name, "GET", "/v1/models", None, 4.0) for name in ("primary.invalid", "backup.invalid")]


def test_daily_model_canary_never_blocks_bridge_or_repeats_today(tmp_path, monkeypatch):
    from threading import Event
    from time import monotonic, sleep

    from aq_next import personal_weixin

    today = datetime(2026, 12, 8, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(personal_weixin.time, "time", lambda: today.timestamp())
    started, release = Event(), Event()
    calls = []

    def check(_store):
        calls.append(1)
        started.set()
        assert release.wait(5)
        return {"primary": "MODEL_LISTED", "backup": "DIRECTORY_UNAVAILABLE"}

    with http_sandbox(tmp_path) as (wb, url, csrf):
        monkeypatch.setattr(wb, "_personal_weixin_model_directory_canary", check)
        wb.execute("local_sandbox_enable", {"initial_cash": "100000", "start_automatic": False})
        prefix = "/api/personal-weixin/"
        rc, enabled = post(url, prefix + "enable", {"notifications_enabled": True}, **{"X-AQN-CSRF": csrf})
        assert rc == 200, enabled
        bearer = {"Authorization": "Bearer " + json.loads(Path(enabled["connection_file"]).read_text())["token"]}
        assert post(url, prefix + "bridge/message", {"account_id": "wx-test", "sender_id": "owner",
                    "message_id": "bind-probe", "text": "绑定 " + enabled["pairing_code"]}, **bearer)[0] == 200
        try:
            assert post(url, prefix + "bridge/poll")[0] == 401
            assert calls == []
            assert post(url, prefix + "bridge/poll", **bearer)[0] == 200
            assert started.wait(2)
            assert post(url, prefix + "bridge/message", {"account_id": "wx-test", "sender_id": "owner",
                        "message_id": "balance-probe", "text": "查余额"}, **bearer)[0] == 200
            assert post(url, prefix + "bridge/poll", **bearer)[0] == 200
            assert calls == [1] and "model_directory" not in wb.personal_weixin._read()["last_daily_canary"]
        finally:
            release.set()
        deadline = monotonic() + 3
        while True:
            # Same owner lock as the worker publishing the atomic receipt.
            with wb.personal_weixin._lock:
                view = wb.personal_weixin._read()["last_daily_canary"].get("model_directory")
            if view or monotonic() >= deadline:
                break
            sleep(.02)
        assert view == {"observed_at": int(today.timestamp()), "primary": "MODEL_LISTED",
                        "backup": "DIRECTORY_UNAVAILABLE"}
        wb.close()


def test_preopen_host_reads_without_opening_a_channel_or_changing_account(tmp_path):
    from threading import RLock
    from types import SimpleNamespace
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.paper_background_host import BackgroundHostPreferences
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.weixin_watchdog import PreopenCanary

    now = datetime(2026, 12, 8, 0, 45, tzinfo=timezone.utc)
    ledger = LocalSandboxStore(tmp_path)
    ledger.enable(initial_cash="100000")
    with ProfileLease.acquire(tmp_path) as lease:
        host = BackgroundHostPreferences.__new__(BackgroundHostPreferences)
        host._lease = lease
        host._root = tmp_path
        host._application = SimpleNamespace(_close_workbench=None)
        host._guard = RLock()
        host._backup_schedule = host._backup_service = None
        before = {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
        canary = PreopenCanary()
        assert canary.tick(now, host._sample_weixin_preopen)
        row = canary.status(now)["last"]
        assert row["ledger"] == "live_ok"
        assert row["login"] == row["delivery"] == row["market"] == row["model"] == "not_observed"
        assert row["storage"] == {"hot_conversation_bytes": 0, "archive_bytes": 0, "backup_bytes": None}
        assert {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == before


def test_health_states_do_not_promote_a_local_ack_to_live_delivery():
    from aq_next.weixin_watchdog import receipt_health

    now = 10000
    assert receipt_health(None, now) == "not_observed"
    assert receipt_health(now + 1, now) == "not_observed"
    assert receipt_health(now - 10, now) == "recent"
    assert receipt_health(now - 1000, now, live_probe=True) == "historical"
    assert receipt_health(now - 2, now, live_probe=True) == "live_ok"


def test_isolated_soak_metrics_and_fake_local_calendar(tmp_path):
    from math import ceil
    from time import perf_counter_ns
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.sandbox_scheduled_tasks import run_due_scheduled_tasks
    from aq_next.weixin_durable_queue import enqueue_research
    from aq_next.weixin_watchdog import PreopenCanary, backup_tree_bytes, storage_totals

    base = datetime(2026, 11, 2, 0, 45, tzinfo=timezone.utc)
    team = SandboxMultiAgentStore(tmp_path, "soak-fixture")
    ledger = LocalSandboxStore(tmp_path, "soak-fixture")
    ledger.enable(initial_cash="100000")
    before = ledger.path.read_bytes()
    backup = tmp_path / "backups"
    backup.mkdir()
    bridge = {"messages": {}}
    canary = PreopenCanary()
    accepted, terminal, dispatch, latencies, samples, sampled_days = [], [], [], [], [], []
    duplicate_acks = 0

    def worker(task):
        assert task["read_only"] is True
        dispatch.append(task["run_id"])
        return {"reply": "合成只读研究结果，不提供交易建议。", "verified_symbols": ["002023.SZ"]}

    def observe(now):
        sampled_days.append(now.date().isoformat())
        return {"storage": storage_totals(team._load_unlocked(), bridge, backup_bytes=backup_tree_bytes(backup))}

    for day in range(30):
        tick = base + timedelta(days=day)
        if day in (1, 9, 16):  # Host was off during these weekday windows.
            assert not canary.tick(tick + timedelta(hours=3), observe)
        else:
            assert not canary.tick(tick - timedelta(seconds=1), observe)
            assert canary.tick(tick, observe) is (tick.weekday() < 5)
            assert not canary.tick(tick + timedelta(minutes=1), observe)
        assert not canary.tick(tick + timedelta(minutes=15), observe)
        for slot in range(4):
            moment = tick + timedelta(minutes=slot + 60)
            idx = day * 4 + slot + 1
            request = {"thread": "synthetic-thread", "request_id": f"WX-{idx:064x}",
                       "goal": "合成只读研究", "kind": "short_term", "now": moment, "notify_weixin": False}
            start = perf_counter_ns()
            ack = enqueue_research(team, **request)
            latencies.append((perf_counter_ns() - start) / 1_000_000)
            assert ack.startswith("已受理")
            run_id = ack.split("#")[1][:16]
            accepted.append(run_id)
            assert enqueue_research(team, **request) == ack
            duplicate_acks += 1
            [run] = run_due_scheduled_tasks(team, run_agent=worker, now=moment)
            assert run["status"] == "COMPLETED" and run["run_id"] == run_id
            terminal.append(run["run_id"])
            assert enqueue_research(team, **request) == ack
            assert run_due_scheduled_tasks(team, run_agent=worker, now=moment) == []
            bridge["messages"][str(idx)] = {"summary": "合成受理回执", "run_id": run_id}
        if day in (0, 6, 13, 20, 29):
            (backup / f"fixture-{day}.bin").write_bytes(b"B" * 1024)
        with team._lock:
            state = team._load_unlocked()
        samples.append({"day": day + 1, "accepted": len(accepted),
                        **storage_totals(state, bridge, backup_bytes=backup_tree_bytes(backup))})

    latencies.sort()
    dupe_terminal = len(terminal) - len(set(terminal))
    unauthorized_write = int(ledger.path.read_bytes() != before)
    assert len(accepted) == len(set(accepted)) == len(terminal) == 120
    assert terminal == dispatch == accepted and not dupe_terminal and not unauthorized_write
    assert len(sampled_days) == 19 and duplicate_acks == 120
    assert latencies[ceil(.95 * len(latencies)) - 1] <= 2000
    assert samples[-1]["archive_bytes"] > 0 and samples[-1]["backup_bytes"] == 5120
    metrics = {
        "clock": "SYNTHETIC_30_DAYS", "transport": "DIRECT_DURABLE_ADMISSION_NO_LIVE_CHANNEL",
        "accepted": len(accepted), "duplicate_requests_same_ack": duplicate_acks,
        "terminal": len(terminal), "duplicate_terminal": dupe_terminal,
        "unauthorized_ledger_writes": unauthorized_write, "preopen_samples": len(sampled_days),
        "missed_weekday_windows_not_replayed": 3,
        "acceptance_ms": {**{f"p{p}": round(latencies[ceil(p / 100 * len(latencies)) - 1], 3)
                              for p in (50, 95, 99)}, "max": round(latencies[-1], 3)},
        "storage_growth": samples, "storage_scope": "logical hot ACK and report bytes; physical fixture backup file lengths",
    }
    print("WEIXIN_SYNTHETIC_SOAK_METRICS=" + json.dumps(metrics, sort_keys=True))
