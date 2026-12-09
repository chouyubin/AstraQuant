from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Event
import time

from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import run_due_scheduled_tasks
from aq_next.weixin_durable_queue import enqueue_research, prune_transport_state
from test_personal_weixin import http_sandbox, post

PREFIX = "/api/personal-weixin/"


def test_ad_hoc_ack_duplicate_and_send_claim_survives_lost_gateway(tmp_path, monkeypatch):
    started, release = Event(), Event()
    calls = []
    with http_sandbox(tmp_path) as (wb, url, csrf):
        def research(_store, _team, _settings, task):
            assert task["ad_hoc_kind"] == "short_term" and task["read_only"] is True
            calls.append(task)
            started.set()
            assert release.wait(8)
            return {"reply": "只读测试报告", "verified_symbols": ["002023.SZ"]}
        monkeypatch.setattr(wb, "_run_scheduled_research", research)
        try:
            wb.execute("local_sandbox_enable", {"initial_cash": "100000"})
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            enabled = post(url, PREFIX + "enable", {"notifications_enabled": True}, **{"X-AQN-CSRF": csrf})[1]
            token = json.loads(Path(enabled["connection_file"]).read_text())["token"]

            def bridge(action, body=None):
                rc, data = post(url, PREFIX + "bridge/" + action, body, Authorization="Bearer " + token)
                assert rc == 200, data
                return data

            def send(mid, text):
                return bridge("message", {"account_id": "test", "sender_id": "owner", "message_id": mid, "text": text})["text"]

            send("bind", "绑定 " + enabled["pairing_code"])
            goal = "帮我找3支适合短线买入的股票"
            ack = send("once", goal)
            assert "已受理" in ack and send("once", goal) == ack
            assert started.wait(6) and len(calls) == 1
            assert team.status()["scheduled_tasks"] == [] and bridge("poll")["deliveries"] == []
            release.set()
            limit = time.monotonic() + 5
            while not (queued := bridge("poll")["deliveries"]) and time.monotonic() < limit:
                time.sleep(.02)
            [event] = queued
            run_id = re.search(r"#([A-F0-9]{16})", ack)[1]
            assert event["id"] == "TASKRUN-" + run_id
            assert bridge("claim", {"id": event["id"]}) == {"claimed": True}
            assert bridge("claim", {"id": event["id"]}) == {"claimed": False}
            hidden = wb.personal_weixin._read()
            hidden["deliveries"][event["id"]]["send_claimed_at"] = time.time() - 121
            wb.personal_weixin._save(hidden)
            assert not bridge("poll")["deliveries"]
            assert "WEIXIN_DELIVERY_UNKNOWN" == wb.personal_weixin._read()["last_delivery"]["error"]
            assert "只读测试报告" in send("details", f"详情 #{run_id}")
            assert not store.status()["orders"] and len(calls) == 1
        finally:
            release.set()
            wb.close()


def test_process_kill_after_running_claim_creates_only_one_interrupted_terminal(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "sandbox-test")
    moment = datetime.now(timezone.utc)
    command = "WX-" + "a" * 64
    kwargs = {"thread": "isolated-thread", "request_id": command, "goal": "完整盘后复盘",
              "kind": "close_review", "now": moment}
    ack = enqueue_research(team, **kwargs)
    assert enqueue_research(team, **kwargs, existing_only=True) == ack
    snippet = """
from datetime import datetime
from pathlib import Path
import sys, time
from aq_next.sandbox_scheduled_tasks import _claim_queued_weixin_run
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
store = SandboxMultiAgentStore(sys.argv[1], 'sandbox-test')
task, run = _claim_queued_weixin_run(store, datetime.fromisoformat(sys.argv[2]))
marker = Path(sys.argv[3])
pending = marker.with_suffix(".tmp")
pending.write_text(run['run_id'], encoding="ascii")
pending.replace(marker)
time.sleep(60)
"""
    marker = tmp_path / "claimed"
    path = str(Path(__file__).resolve().parents[1] / "src")
    child = subprocess.Popen([sys.executable, "-c", snippet, str(tmp_path), moment.isoformat(), str(marker)],
                             env={**os.environ, "PYTHONPATH": path})
    try:
        deadline = time.monotonic() + 5
        while not marker.exists() and child.poll() is None and time.monotonic() < deadline:
            time.sleep(.02)
        assert marker.exists()
        claimed = marker.read_text(encoding="ascii").strip()
        assert claimed and claimed in ack
    finally:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=6)
    reopened = SandboxMultiAgentStore(tmp_path, "sandbox-test")
    def must_not_rerun(*_):
        raise AssertionError("orphan cannot replay")
    run_due_scheduled_tasks(reopened, run_agent=must_not_rerun, now=moment + timedelta(seconds=121))
    run_due_scheduled_tasks(reopened, run_agent=must_not_rerun, now=moment + timedelta(seconds=122))
    [interrupted] = reopened.status()["scheduled_task_runs"]
    assert interrupted["status"] == "INTERRUPTED"
    assert interrupted["run_id"] in ack
    assert enqueue_research(reopened, **kwargs) == ack


def test_pruning_only_expired_queue_data():
    age = 31 * 86400
    state = {"messages": {"old": {"at": 1}, "recent": {"at": age - 1}, "legacy": {}},
             "deliveries": {"old": {"at": 1, "delivery_state": "UNKNOWN"}}}
    assert prune_transport_state(state, age)
    assert set(state["messages"]) == {"recent", "legacy"}
    assert not state["deliveries"]


def test_heartbeat_means_poll_not_external_login():
    from aq_next.weixin_watchdog import bridge_heartbeat, record_bridge_poll

    state = {"enabled": True, "notifications_enabled": True}
    assert bridge_heartbeat(state, 1000) == "UNOBSERVED"
    assert record_bridge_poll(state, 1000)
    assert not record_bridge_poll(state, 1030)
    assert bridge_heartbeat(state, 1060) == "RECENT"
    assert bridge_heartbeat(state, 1121) == "STALE"
