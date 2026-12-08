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
        while not (view := wb.personal_weixin._read()["last_daily_canary"].get("model_directory")) and monotonic() < deadline:
            sleep(.02)
        assert view == {"observed_at": int(today.timestamp()), "primary": "MODEL_LISTED",
                        "backup": "DIRECTORY_UNAVAILABLE"}
        wb.close()
