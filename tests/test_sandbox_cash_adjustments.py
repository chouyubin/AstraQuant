"""Cash movements in the isolated sandbox ledger."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import pytest

from aq_next.desktop import start_backend
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import LOCK_FILE_NAME, ProfileLease
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.web import handler_for_bootstrap
from test_account_review_http import _csrf_token, _post
from test_local_sandbox_paper import _post_json
from sandbox_book_fixture import fill_at_book
from test_sprint3b_risk import sandbox_team as risk_sandbox_team


def test_w3_peak_drawdown_includes_fees_only_once_and_preserves_old_segment():
    from aq_next.sandbox_analytics import segment_attribution

    def point(equity, unrealized, count):
        return dict(total_equity=equity, unrealized_pnl=unrealized, net_cash_flows="0", fill_count=count,
                    corporate_action_ids=[], sandbox_day="2026-12-04")

    points = [point("100", "0", 0), point("120", "20", 0), point("90", "0", 1), point("95", "5", 1)]
    scans = [dict(segment_id=seg, receipt_ref=str(i), checkpoint=points[i], baseline={},
                  high_water_mark={"equity": peak, "net_cash_flows": "0"})
             for i, (seg, peak) in enumerate([("a", "100"), ("a", "120"), ("a", "120"), ("b", "95")])]
    fill = dict(fill_id="SBX-F-01", order_id="ord", symbol="002023.SZ", realized_pnl="-10", fees={"total": "2"})
    first, second = segment_attribution(scans, points[-1], [fill], {}, "b")
    assert first["until_next_anchor"] == "未解释"
    loss = first["drawdown"]
    assert (loss["peak_ref"], loss["trough_ref"], loss["drawdown_pct"]) == ("1", "2", "25.00")
    assert [Decimal(loss[k]) for k in ("realized_pnl", "unrealized_change", "fees_included", "unexplained")] == [-10, -20, 2, 0]
    assert loss["contributions"][0]["status"] == "未解释"
    assert second["drawdown"]["drawdown_pct"] == "0.00"
    assert first["high_water_mark"]["equity"] == "120"


def test_w3_day_opening_and_reanchor_gaps_keep_unexplained_receipts():
    from aq_next.sandbox_analytics import segment_attribution, uncovered_day_facts

    day = "2026-12-04"
    fills = [{"fill_id": ref, "sandbox_day": day} for ref in ("before-first-scan", "between-segments")]
    action = {"action_id": "opening-dividend", "ex_date": day}
    cash = {"early-deposit": {"sandbox_day": day}}
    def scan(segment, count):
        return {"segment_id": segment, "receipt_ref": segment, "baseline": {}, "high_water_mark": {},
                "checkpoint": {"fill_count": count, "total_equity": "100", "unrealized_pnl": "0",
                               "net_cash_flows": "0", "cash_adjustment_ids": list(cash), "corporate_action_ids": [action["action_id"]]}}
    scans = [scan("first", 1), scan("second", 2)]
    snapshot = {**scans[-1]["checkpoint"], "sandbox_day": day}
    actions = {action["action_id"]: action}
    result = segment_attribution(scans, snapshot, fills, actions, "second")
    assert all(s["contributions"] == [] for s in result)
    refs = uncovered_day_facts(day, result, fills, actions, cash)
    assert {r["fact_ref"] for r in refs} == {"before-first-scan", "between-segments", "early-deposit", "opening-dividend"}
    assert all(r["status"] == "未解释" for r in refs)


def test_w3_eod_reopens_authoritative_fill_and_recovers_pending_edges(tmp_path, monkeypatch):
    from sandbox_book_fixture import BOOK_SESSION
    from aq_next import local_sandbox_paper
    from aq_next.sandbox_multi_agent import run_eod_review

    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: BOOK_SESSION.date().isoformat())
    original_clock = local_sandbox_paper._market_now
    monkeypatch.setattr(local_sandbox_paper, "_market_now", lambda dt=None: original_clock(dt or BOOK_SESSION))
    store = LocalSandboxStore(tmp_path, "edge-test")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    before = store.enable(initial_cash="20000")
    team.evaluate_circuit(before["sandbox_day"], before["total_equity"], snapshot=before)
    ticket = {"symbol": "002023.SZ", "side": "BUY", "quantity": 100, "command_key": "prop-PROP-test",
              "card_id": "CARD-AAAAAAAA", "limit_price": "8.04", "trusted_decision_ref": "TEAM-forged"}
    execution = fill_at_book(store, ticket, price="8.04")
    fill = execution["fill"]
    assert execution["order"]["card_id"] == fill["card_id"] == "CARD-AAAAAAAA"
    import json
    directory = tmp_path / "workspace" / "symbols"
    directory.mkdir(parents=True)
    (directory / "002023.SZ_card_CARD-AAAAAAAA.json").write_text(json.dumps({
        "symbol": fill["symbol"], "card_id": fill["card_id"], "receipt_ref": fill["order_id"]}), encoding="utf-8")
    team.record_run({"run_id": "TEAM-forged", "symbol": fill["symbol"], "execution_receipt": {"order_id": fill["order_id"]}})
    assert fill["order_id"] not in team.status()["order_decisions"]
    forged = run_eod_review(team_store=team, sandbox_store=store, force=True, now_dt=BOOK_SESSION)["review"]
    assert forged["attribution"][0]["contributions"][0]["status"] == "未解释"
    assert not team.status()["pending_attribution"]
    proposal = {"run_id": "TEAM-test", "proposal_id": "PROP-test", "symbol": fill["symbol"], "side": "BUY", "status": "PENDING"}
    team.record_run({"run_id": "TEAM-test", "symbol": fill["symbol"]}, proposal=proposal)
    replay = store.submit_order(ticket, trusted_decision_ref="TEAM-test", now_dt=BOOK_SESSION)
    assert replay["cached"] and "trusted_decision_ref" not in replay["order"]
    team.resolve_proposal("PROP-test", status="EXECUTED", execution_receipt={"order_id": fill["order_id"]})
    trusted_ticket = {**ticket, "command_key": "auto-TEAM-test"}
    team.submit_auto_order_if_allowed(store, trusted_ticket, symbol=fill["symbol"], trigger="USER_CHAT",
                                      explicit_auto=True, trusted_decision_ref="TEAM-test", now_dt=BOOK_SESSION)
    fill = fill_at_book(store, trusted_ticket, price="8.04")["fill"]
    assert fill["trusted_decision_ref"] == "TEAM-test"
    result = run_eod_review(team_store=team, sandbox_store=store, force=True, now_dt=BOOK_SESSION)
    assert [r["status"] for r in result["review"]["attribution"][0]["contributions"]] == ["未解释", "已绑定"]
    reopened = SandboxMultiAgentStore(tmp_path, store.account_id)
    assert reopened.status()["pending_attribution"][0]["fill_id"] == fill["fill_id"]

    class BrokenIndex:
        def _record_verified_edge(self, **kwargs):
            raise ValueError("damaged index")

    reopened.flush_attribution(store, BrokenIndex())
    assert reopened.status()["pending_attribution"]
    reopened.record_run({"run_id": "TEAM-risk", "symbol": fill["symbol"], "created_at": BOOK_SESSION.isoformat(),
                         "risk_check": {"side": "BUY", "verdict": "BLOCKED", "reasons": ["RISK_CASH"]}})
    class MissingFillLedger:
        account_id = store.account_id

        def fills_since(self, cursor):
            return []

    from aq_next.persistence.knowledge import KnowledgeStore
    with ProfileLease.acquire(tmp_path) as lease:
        knowledge = KnowledgeStore(tmp_path, profile_lease=lease)
        reopened.flush_attribution(MissingFillLedger(), knowledge)
        assert [r["fill_id"] for r in reopened.status()["pending_attribution"]] == [fill["fill_id"]]
        reopened.flush_attribution(store, knowledge)
        assert reopened.status()["pending_attribution"] == []
        run_eod_review(team_store=reopened, sandbox_store=store, force=True, profile_lease=lease, now_dt=BOOK_SESSION)
    import sqlite3
    with sqlite3.connect(tmp_path / "research-knowledge.sqlite3") as db:
        assert db.execute("SELECT decision_ref,relation,decision_action,outcome_ref FROM knowledge_edges "
                          "WHERE account_id='sandbox:edge-test' ORDER BY decision_ref").fetchall() == [
            ("TEAM-risk", "prevented", "BUY", "RISK-TEAM-risk"), ("TEAM-test", "caused", "BUY", fill["fill_id"])]
        assert db.execute("SELECT trade_day,segment_id FROM knowledge_edges WHERE outcome_ref=?",
                          (fill["fill_id"],)).fetchone() == (
            fill["sandbox_day"], result["review"]["attribution"][0]["segment_id"])


def test_chat_proposal_approval_indexes_the_bound_fill(tmp_path, monkeypatch):
    from sandbox_book_fixture import BOOK_SESSION
    from aq_next.persistence.knowledge import KnowledgeStore
    from aq_next.sandbox_agent_tools import _decide_proposal, build_business_tools

    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", BOOK_SESSION.isoformat)
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", BOOK_SESSION.date().isoformat)
    monkeypatch.setattr("aq_next.sandbox_multi_agent._now_dt", lambda: BOOK_SESSION)
    sandbox = LocalSandboxStore(tmp_path, "chat-edge")
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    before = sandbox.enable()
    team.evaluate_circuit(before["sandbox_day"], before["total_equity"], snapshot=before)
    ticket = {"symbol": "600000.SH", "side": "BUY", "quantity": 100, "limit_price": "8.00",
              "execution_mode": "IMMEDIATE_OR_PENDING"}
    team.record_run({"run_id": "TEAM-chat", "symbol": ticket["symbol"]}, proposal={
        **ticket, "proposal_id": "PROP-chat", "run_id": "TEAM-chat", "status": "PENDING",
    })
    with ProfileLease.acquire(tmp_path) as lease:
        tools = build_business_tools(sandbox, team, {"profile_lease": lease},
                                     {"message": "批准提案 PROP-chat 并生成复盘"}, channel="weixin")
        draft = tools["manage_proposals"](action="approve", proposal_id="PROP-chat")["data"]
        assert draft["status"] == "DRAFT" and draft["_draft_card"]["requires_explicit_confirmation"]
        approved = _decide_proposal(team, sandbox, draft["_draft_card"]["proposal_id"], "approve")["data"]
        filled = fill_at_book(sandbox, {**ticket, "command_key": "SANDBOX-PROPOSAL-PROP-chat"}, price="8.00")
        assert filled["fill"]["order_id"] == approved["order"]["order_id"]
        assert filled["fill"]["trusted_decision_ref"] == "TEAM-chat"
        assert tools["run_eod_review"](force=True)["data"]["causal_index_status"] == "CURRENT"
        knowledge = KnowledgeStore(tmp_path, profile_lease=lease)
        import sqlite3
        from contextlib import closing
        with closing(sqlite3.connect(knowledge.path)) as db:
            assert db.execute("SELECT decision_ref, relation, outcome_ref FROM knowledge_edges").fetchall() == [
                ("TEAM-chat", "caused", filled["fill"]["fill_id"]),
            ]


def test_real_same_day_reset_isolates_peak_fill_cursor_and_stale_scan(tmp_path, monkeypatch):
    from aq_next import local_sandbox_paper
    from aq_next.sandbox_multi_agent import run_eod_review
    from sandbox_book_fixture import BOOK_SESSION
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: BOOK_SESSION.date().isoformat())
    original_clock = local_sandbox_paper._market_now
    monkeypatch.setattr(local_sandbox_paper, "_market_now", lambda dt=None: original_clock(dt or BOOK_SESSION))
    store = LocalSandboxStore(tmp_path, "generations")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO"}})
    old = store.enable(initial_cash="100000")
    def scan(snap):
        return team.evaluate_circuit(snap["sandbox_day"], snap["total_equity"], snapshot=snap)
    scan(old)
    fill_at_book(store, {"symbol": "002023.SZ", "side": "BUY", "quantity": 100, "limit_price": "8.04"}, price="8.04")
    scan(store.status())
    fresh = store.reset(initial_cash="10000")
    assert fresh["ledger_generation"] == old["ledger_generation"] + 1
    assert scan(fresh)["cumulative_drawdown_pct"] == 0
    with pytest.raises(LocalSandboxError) as stale:
        scan(old)
    assert stale.value.code == "SANDBOX_STALE_LEDGER_GENERATION"
    receipt = fill_at_book(store, {"symbol": "002023.SZ", "side": "BUY", "quantity": 100, "limit_price": "8.04"}, price="8.04")
    report = run_eod_review(team_store=team, sandbox_store=store, force=True, now_dt=BOOK_SESSION)["review"]
    assert report["attribution_status"] == "未解释"
    assert report["day_ledger_generations"] == [1, 2]
    assert len(report["attribution"]) == 1
    assert [r["fill_id"] for r in report["attribution"][0]["contributions"]] == [receipt["fill"]["fill_id"]]
    assert team.status()["autopilot"]["execution_mode"] == "FULL_AUTO"


def test_derived_scan_write_conflict_preserves_circuit_and_single_ledger_read(tmp_path, monkeypatch):
    import sqlite3
    from datetime import datetime
    from aq_next.sandbox_multi_agent import run_eod_review
    store = LocalSandboxStore(tmp_path, "locked-journal")
    snap = store.enable(initial_cash="10000")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO"}})
    team.evaluate_circuit(snap["sandbox_day"], snap["total_equity"], snapshot=snap)
    rows, gap = team.scan_journal.read_day(1, snap["sandbox_day"])
    assert len(rows) == 1 and not gap
    before = team.file_path.read_bytes()
    with sqlite3.connect(team.scan_journal.path) as blocker:
        blocker.execute("BEGIN EXCLUSIVE")
        team.evaluate_circuit(snap["sandbox_day"], snap["total_equity"], snapshot=snap)
        assert team.file_path.read_bytes() == before
        trip = team.evaluate_circuit(snap["sandbox_day"], "8000", snapshot={**snap, "total_equity": "8000"})
        assert trip["tripped"] and team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"
        _, gap = team.scan_journal.read_day(1, snap["sandbox_day"])
        assert gap
    calls = []
    load = store._load_unlocked
    def counted():
        calls.append(1)
        return load()
    monkeypatch.setattr(store, "_load_unlocked", counted)
    moment = datetime.fromisoformat(snap["sandbox_day"] + "T15:05:00+08:00")
    review = run_eod_review(team_store=team, sandbox_store=store, force=True, now_dt=moment)["review"]
    assert len(calls) == 1 and review["scan_journal_gap"] and review["attribution_status"] == "未解释"


def test_legacy_scans_survive_busy_import_and_bounded_review_retains_latest(tmp_path):
    import sqlite3
    from datetime import datetime
    from aq_next.sandbox_analytics import risk_checkpoint
    from aq_next.sandbox_multi_agent import run_eod_review
    store = LocalSandboxStore(tmp_path, "older-account")
    snapshot = store.enable(initial_cash="10000")
    with store._lock:
        old = store._load_unlocked()
        old.pop("ledger_generation")
        store._save_unlocked(old)
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    moment = datetime.fromisoformat(snapshot["sandbox_day"] + "T15:05:00+08:00")
    with team._lock:
        state = team._load_unlocked()
        state["risk_segment"] = "original"
        state["risk_scans"] = [
            {"account_id": store.account_id, "trade_day": snapshot["sandbox_day"], "segment_id": "original",
             "receipt_ref": f"SCAN-{i}", "baseline": {}, "high_water_mark": {}, "checkpoint": risk_checkpoint(snapshot)}
            for i in range(2049)]
        team._save_unlocked(state)
    with sqlite3.connect(team.scan_journal.path) as locked:
        locked.execute("BEGIN EXCLUSIVE")
        team.migrate_risk_scans()
        assert len(team._load_unlocked()["risk_scans"]) == 2049
    review = run_eod_review(team_store=team, sandbox_store=store, now_dt=moment, force=True)["review"]
    assert review["attribution"][0]["start_receipt"] == "SCAN-1"
    assert review["scan_journal_gap"] and review["ledger_generation"] == 1
    assert team._load_unlocked()["risk_scans"] == []
    assert team.status()["risk_scans"][-1]["receipt_ref"] == "SCAN-2048"


def test_protective_stop_submits_during_scan_journal_conflict(risk_sandbox_team):
    import sqlite3
    from aq_next.sandbox_multi_agent import run_observation_cycle
    from test_sprint3b_risk import PRIOR_SESSION, SESSION, seed_holding
    sandbox, team, clock = risk_sandbox_team
    seed_holding(sandbox)
    team.evaluate_circuit(PRIOR_SESSION.date().isoformat(), "115000")
    team.scan_journal.read_day(1, PRIOR_SESSION.date().isoformat())
    clock["now"] = SESSION
    with sqlite3.connect(team.scan_journal.path) as locked:
        locked.execute("BEGIN EXCLUSIVE")
        cycle = run_observation_cycle(
            sandbox_store=sandbox, team_store=team, now_dt=SESSION, allow_network_quotes=False,
            quote_fetcher=lambda _: {"last_price": "7.25", "prev_close": "8.00", "as_of": SESSION.isoformat()},
            llm_invoker=lambda *_: pytest.fail("stop invoked a model"),
        )
        run, = cycle["triggered_runs"]
        assert run["trigger"] == "DIRECT_STOP_LOSS"
        receipt = sandbox.order_receipt(run["execution_receipt"]["order_id"], now_dt=SESSION)
        assert receipt["order"]["side"] == "SELL" and receipt["order"]["trusted_decision_ref"] == run["run_id"]
        assert team.scan_journal.read_day(1, SESSION.date().isoformat())[1]


def test_cash_adjustments_keep_positions_orders_fills_and_frozen_cash(tmp_path):
    store = LocalSandboxStore(tmp_path, "cash-test")
    store.enable(initial_cash="20000")
    fill_at_book(store, {
        "symbol": "002023.SZ", "side": "BUY", "quantity": 1000,
        "limit_price": "8.05", "reference_price": "8.04",
    }, price="8.04")
    order = store.submit_order({
        "symbol": "002023.SZ", "side": "BUY", "quantity": 500,
        "limit_price": "7.50", "reference_price": "8.04",
    })["order"]
    before = store.pause()
    deposit = {"action": "deposit", "amount": "5000", "command_key": "deposit"}
    with ThreadPoolExecutor(max_workers=2) as executor:
        first, second = executor.map(store.adjust_cash, (deposit, deposit))
    assert first["adjustment"] == second["adjustment"]
    assert sorted((first["replayed"], second["replayed"])) == [False, True]
    funded = store.status()
    assert funded["contributed_capital"] == "25000.00"
    assert funded["net_cash_flows"] == "5000.00"
    assert Decimal(funded["total_equity"]) - Decimal(before["total_equity"]) == 5000

    with pytest.raises(LocalSandboxError, match="挂单冻结资金不能提取") as insufficient:
        store.adjust_cash({
            "action": "withdraw", "amount": Decimal(funded["available_cash"]) + Decimal("0.01"),
            "command_key": "too-much",
        })
    assert insufficient.value.code == "SANDBOX_INSUFFICIENT_CASH"
    assert store.status() == funded
    with pytest.raises(LocalSandboxError) as conflict:
        store.adjust_cash({**deposit, "amount": "6000"})
    assert conflict.value.code == "SANDBOX_CASH_COMMAND_CONFLICT"

    adjustment = store.adjust_cash({"action": "set_available", "amount": 0, "command_key": "zero"})
    reopened = LocalSandboxStore(tmp_path, "cash-test")
    after = reopened.status()
    assert after == adjustment["sandbox"]
    assert after["available_cash"] == "0.00"
    assert after["reserved_cash"] == before["reserved_cash"] == "3755.04"
    assert after["status"] == "PAUSED"
    for field in ("initial_cash", "positions", "orders", "fills", "realized_pnl", "unrealized_pnl",
                  "cumulative_pnl", "total_fees", "pending_order_count"):
        assert after[field] == before[field]
    events = [event for event in after["events"] if event["kind"] == "CASH_ADJUSTED"]
    assert [event["command_key"] for event in events] == ["deposit", "zero"]
    assert events[-1]["delta"] == adjustment["adjustment"]["delta"]
    assert reopened.adjust_cash({**deposit, "amount": "5000.00"})["sandbox"] == after
    reopened.resume()
    cancelled = reopened.cancel_order(order["order_id"])["sandbox"]
    assert cancelled["available_cash"] == before["reserved_cash"]
    assert cancelled["reserved_cash"] == "0.00"


@pytest.mark.parametrize("amount", [None, True, "NaN", "Infinity", "-1", "0", "1.001", "100000001"])
def test_deposit_rejects_invalid_amount_without_writing(tmp_path, amount):
    store = LocalSandboxStore(tmp_path)
    store.enable()
    before = store.path.read_bytes()
    with pytest.raises(LocalSandboxError) as error:
        store.adjust_cash({"action": "deposit", "amount": amount, "command_key": "invalid"})
    assert error.value.code == "SANDBOX_CASH_AMOUNT_INVALID"
    assert store.path.read_bytes() == before


def test_drawdown_excludes_cash_movements_but_counts_market_loss(tmp_path):
    store = LocalSandboxStore(tmp_path, "cash-circuit")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO", "drawdown_circuit_pct": 5}})
    store.enable(initial_cash="20000")
    fill_at_book(store, {
        "symbol": "002023.SZ", "side": "BUY", "quantity": 1000,
        "limit_price": "8.04", "reference_price": "8.04",
    }, price="8.04")

    def evaluate():
        snapshot = store.status()
        return team.evaluate_circuit(
            snapshot["sandbox_day"], snapshot["total_equity"], net_cash_flows=snapshot["net_cash_flows"],
        )

    snapshot = store.status()
    team.evaluate_circuit(snapshot["sandbox_day"], snapshot["total_equity"])
    store.adjust_cash({"action": "withdraw", "amount": "10000", "command_key": "withdraw"})
    assert evaluate()["drawdown_pct"] == 0
    assert team.status()["autopilot"]["execution_mode"] == "FULL_AUTO"
    store.adjust_cash({"action": "deposit", "amount": "11000", "command_key": "deposit"})
    assert evaluate()["drawdown_pct"] == 0
    store.update_price_and_match(symbol="002023.SZ", price="6.80")
    assert evaluate()["tripped"]
    old_scans = team.status()["risk_scans"]
    snapshot = store.status()
    team.reset_circuit(snapshot["sandbox_day"], snapshot["total_equity"], net_cash_flows=snapshot["net_cash_flows"])
    assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"
    assert evaluate()["drawdown_pct"] == 0
    scans = SandboxMultiAgentStore(tmp_path, store.account_id).status()["risk_scans"]
    assert scans[:-1] == old_scans
    assert scans[-1]["segment_id"] != old_scans[-1]["segment_id"]
    assert scans[-1]["high_water_mark"]["equity"] == snapshot["total_equity"]


def test_cash_adjustment_http_route_requires_csrf_and_uses_only_sandbox(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        app = create_bootstrap_application(tmp_path, lease)
        backend = start_backend(handler=handler_for_bootstrap(app))
        try:
            token = _csrf_token(backend.url)
            url = backend.url.rstrip("/") + "/api/local-sandbox/cash/adjust"
            payload = {"action": "deposit", "amount": "200.25", "command_key": "http-deposit"}
            assert _post_json(url, "invalid", payload)[0] == 403
            status, error = _post_json(url, token, payload)
            assert (status, error["code"]) == (409, "SANDBOX_NOT_ENABLED")
            status, initial = _post(backend.url, token, "local_sandbox_enable", {})
            assert status == 200, initial

            def other_files():
                return {path: path.read_bytes() for path in tmp_path.rglob("*")
                        if path.is_file() and path.name != LOCK_FILE_NAME
                        and "local-sandbox-paper" not in path.parts}

            before = other_files()
            status, result = _post_json(url, token, payload)
            assert status == 200, result
            assert result["sandbox"]["strict_paper_untouched"]
            assert result["sandbox"]["net_cash_flows"] == "200.25"
            assert result["adjustment"]["delta"] == "200.25"
            assert "multi_agent" in result["sandbox"]
            assert _post_json(url, token, payload)[1]["replayed"]
            status, error = _post_json(url, token, {**payload, "action": "withdraw"})
            assert (status, error["code"]) == (409, "SANDBOX_CASH_COMMAND_CONFLICT")
            assert other_files() == before
        finally:
            backend.close()
            app.close()
