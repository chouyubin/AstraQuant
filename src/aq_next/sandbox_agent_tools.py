"""Business tool suite that mirrors every client-side sandbox capability.

Each tool is a thin adapter: it validates its own arguments, asks
``sandbox_action_policy`` whether the action may run on this channel, and then
delegates to the existing ledger / team store / analytics owners. No tool
re-implements a trading rule, and no tool writes a ledger directly.

Tools that land in ``HIGH_RISK_CONFIRM`` return a ``_draft_card`` instead of
acting. The agent runtime lifts that card into an ``ACTION_CONFIRM`` reply, so
desktop and Weixin both confirm through the same persisted card.

Import note: this module stays free of module-level imports of the large
sandbox modules to keep the agent runtime's import graph unchanged; every
heavy dependency is imported inside the function that needs it.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal, InvalidOperation
import re
import secrets

from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.sandbox_action_policy import ActionTier, evaluate_action_policy, tier_of

MAX_NOTE_CHARS = 4000
MAX_DISCIPLINE_CHARS = 600
MAX_DISCIPLINES = 12
CHANNEL_DESKTOP = "desktop"
CHANNEL_WEIXIN = "weixin"

_CONFIRM_ACTIONS = {
    "order": "模拟委托",
    "cancel_orders": "撤销挂单",
    "proposal": "提案",
    "clear_watchlist": "清空自选",
    "adjust_cash": "资金调整",
    "corporate_action": "分红送转",
    "sandbox_reset": "重置沙盒",
    "scheduled_task_confirm": "定时任务落地",
    "cooldown_cancel": "冷静期拦截",
}

_ACTION_SCHEMAS = {
    "manage_watchlist": ("list", "add", "remove", "clear_all", "get"),
    "manage_symbol_strategy": ("get", "list", "set_stop_loss", "set_take_profit", "set_target_position",
                               "set_entry_range", "set_auto_trade", "clear"),
    "manage_autopilot_config": ("get", "set"),
    "manage_proposals": ("list", "approve", "ignore"),
    "sandbox_lifecycle_control": ("status", "pause", "resume", "reset"),
    "manage_scheduled_tasks": ("list", "runs", "create", "update", "pause", "resume", "delete",
                               "run_now", "catch_up", "dismiss_missed"),
    "manage_intraday_alerts": ("list", "create", "update", "pause", "resume", "delete"),
}

_AUTOPILOT_FIELDS = {
    "enabled": "bool",
    "execution_mode": ("SEMI_AUTO", "FULL_AUTO"),
    "poll_interval_minutes": "int",
    "poll_interval_seconds": "int",
    "max_single_order_amount": "number",
    "max_position_pct": "number",
    "stop_loss_pct": "number",
    "take_profit_pct": "number",
    "max_daily_auto_trades": "int",
    "min_confidence": "number",
    "drawdown_circuit_pct": "number",
    "trading_hours_only": "bool",
    "direct_stop_take_exit": "bool",
    "eod_review_enabled": "bool",
}

_SYMBOL_TEXT = re.compile(r"^\d{6}\.(?:SH|SZ|BJ)$")


def _error(code, message):
    return {"ok": False, "error_code": code, "message": message, "data": {}}


def _ok(data):
    return {"ok": True, "data": data}


def _command_key(prefix, *parts):
    """Stable idempotency key so a retried confirmation cannot double apply."""
    return f"{prefix}-" + secrets.token_hex(8).upper() + "-" + "-".join(str(part)[:24] for part in parts)


def _decimal(value, *, code, minimum=None, maximum=None):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise LocalSandboxError(code, "请输入有效数值。") from None
    if not number.is_finite():
        raise LocalSandboxError(code, "请输入有效数值。")
    if minimum is not None and number < minimum:
        raise LocalSandboxError(code, "数值低于允许范围。")
    if maximum is not None and number > maximum:
        raise LocalSandboxError(code, "数值高于允许范围。")
    return number


def _symbol(value):
    text = str(value or "").strip().upper()
    if not _SYMBOL_TEXT.fullmatch(text):
        raise LocalSandboxError("SANDBOX_SYMBOL_INVALID", "请使用带交易所后缀的 A 股代码，如 000001.SZ。")
    return text


def _denied(decision):
    """Turn a policy refusal into a tool result the model can report honestly."""
    return {"ok": False, "error_code": "ACTION_POLICY_" + (decision.get("reason") or decision["decision"]),
            "message": decision.get("summary") or "该操作未通过权限校验。",
            "data": {}, "policy": decision}


def _guard(action, message, channel, read_only, sub_action=None):
    """Return (decision, None) when allowed, or (decision, tool_result) when refused."""
    decision = evaluate_action_policy(action, message, channel, read_only, sub_action)
    if decision["decision"] in {"DENY", "CLARIFY"}:
        return decision, _denied(decision)
    return decision, None


def _card(action, message, channel, read_only, sub_action=None, *, policy_action=None, **payload):
    """Build a confirmation card labelled with the tier of the policy action.

    ``action`` names the card kind the desktop/Weixin confirm flow understands
    (``order``, ``clear_watchlist``, ``sandbox_reset``...). It is not always the
    registered policy action, so the tier lookup uses ``policy_action``.
    """
    tier = tier_of(policy_action or action, sub_action, message)
    card = {"kind": "ACTION_CONFIRM", "action": action, "policy_tier": tier.value,
            "channel": channel, "requires_explicit_confirmation": True, **payload}
    card["summary"] = payload.get("summary") or _CONFIRM_ACTIONS.get(action, "高风险操作") + "待确认。"
    return card


def _draft(card):
    """Wrap a built card in the tool envelope the agent runtime unwraps."""
    return _ok({"status": "DRAFT", "_draft_card": card})


def _tier_gate(action, message, channel, read_only, sub_action=None, *, card_action=None, **draft_payload):
    """Confirm-tier actions draft a card; execute-tier actions fall through."""
    decision, refused = _guard(action, message, channel, read_only, sub_action)
    if refused is not None:
        return decision, refused
    if decision["decision"] == "CONFIRM":
        return decision, _card(card_action or action, message, channel, read_only, sub_action,
                               policy_action=action, **draft_payload)
    return decision, None


def _now(team_store):
    from aq_next.sandbox_multi_agent import _now_dt

    return _now_dt()


# ---------------------------------------------------------------------------
# Account, review, market and health
# ---------------------------------------------------------------------------

def build_system_health_report(sandbox_store, team_store, runtime=None):
    """Key-free remote checkup. Never reads a credential value, only its presence."""
    runtime = runtime or {}
    snapshot = sandbox_store.status()
    team = team_store.status(worker_running=bool(runtime.get("worker_running")))
    autopilot = team["autopilot"]
    tasks = team["scheduled_tasks"]
    cooldown_count = runtime.get("cooldown_count")
    if cooldown_count is None:
        cooldown_count = len([row for row in team.get("scheduled_cooldowns") or ()
                              if row.get("status") == "PENDING"])
    pending = team["pending_proposals"]
    open_orders = [order for order in snapshot.get("orders") or () if order.get("state") == "PENDING"]

    sources = runtime.get("source_settings")
    pingan_state, minute_order = "UNKNOWN", list(runtime.get("minute_source_order") or ())
    if sources is not None:
        try:
            verified = bool(sources.pingan_skill_verified_api_key())
        except Exception:
            verified = False
        pingan_state = "VERIFIED" if verified else "NOT_CONFIGURED"
        try:
            status = sources.public_status()
            minute_order = list(status.get("minute_source_order") or minute_order)
        except Exception:
            pass

    weixin = runtime.get("weixin_status") or {}
    model = runtime.get("model_status") or {}
    lines = [
        "【系统体检】",
        f"沙盒：{snapshot.get('status')} · 第 {snapshot.get('sandbox_day')} 个沙盒日 · "
        f"持仓 {len(snapshot.get('positions') or ())} 只 · 挂单 {len(open_orders)} 笔",
        f"默认模型：{(model.get('model') or '未配置')} · 云端上下文授权："
        f"{'已授权' if model.get('remote_authorized') else '未授权'}",
        f"平安投研：{'已校验 API Key' if pingan_state == 'VERIFIED' else '未配置或未校验'}",
        f"分钟盘源顺序：{' → '.join(minute_order) if minute_order else '使用内置默认顺序'}",
        f"个人微信：{weixin.get('state') or '未启用'}",
        "自动盯盘：" + ("已开启" if autopilot["enabled"] else "已关闭")
        + f" · 执行 {autopilot['execution_mode']} · 今日自动交易 {autopilot['today_auto_trades']}"
        f"/{autopilot['max_daily_auto_trades']}",
    ]
    if autopilot.get("circuit_tripped_at"):
        lines.append(f"回撤熔断：已触发 · {autopilot.get('circuit_reason') or ''}".rstrip(" ·"))
    else:
        lines.append(f"回撤熔断：未触发 · 阈值 {autopilot['drawdown_circuit_pct']}%")
    active = [task for task in tasks if task.get("status") == "ACTIVE"]
    missed = [task for task in tasks if task.get("status") == "MISSED"]
    lines.append(f"定时任务：活跃 {len(active)} · 漏跑 {len(missed)} · 冷静期待执行 {cooldown_count}")
    lines.append(f"待审提案 {len(pending)} 笔 · 待确认挂单 {len(open_orders)} 笔")
    return {
        "ok": True,
        "schema": "AQN-SANDBOX-SYSTEM-HEALTH/1",
        "observed_at": _now(team_store).isoformat(),
        "sandbox": {"status": snapshot.get("status"), "sandbox_day": snapshot.get("sandbox_day"),
                    "position_count": len(snapshot.get("positions") or ()),
                    "open_order_count": len(open_orders),
                    "enabled": bool(snapshot.get("enabled"))},
        "model": model,
        "pingan": {"state": pingan_state, "minute_source_order": minute_order},
        "weixin": weixin,
        "autopilot": {key: autopilot.get(key) for key in (
            "enabled", "execution_mode", "poll_interval_seconds", "max_single_order_amount",
            "max_position_pct", "max_daily_auto_trades", "today_auto_trades",
            "drawdown_circuit_pct", "circuit_tripped_at", "circuit_reason", "worker_running")},
        "tasks": {"active": len(active), "missed": len(missed),
                  "missed_ids": [row["task_id"] for row in missed],
                  "cooldown_pending": cooldown_count},
        "proposals": {"pending": len(pending)},
        "summary": "\n".join(lines),
        "sandbox_only": True,
        "broker_enabled": False,
        "live_enabled": False,
    }


def _market_quote(runtime, symbol):
    from aq_next.market_terminal import read_pingan_realtime_overlay

    client = runtime.get("pingan_client")
    if client is None:
        raise LocalSandboxError("PINGAN_SKILL_NOT_CONFIGURED", "平安投研未配置可用凭据或网络。")
    overlay = read_pingan_realtime_overlay(symbol, client=client)
    if overlay is None:
        raise LocalSandboxError("NO_DATA", "平安接口未返回该标的的实时快照。")
    return {"ok": True, "data": overlay, "source": "平安证券 AI Skill",
            "authority": "RESEARCH_INPUT_ONLY", "execution_evidence": False}


# ---------------------------------------------------------------------------
# Tool builder
# ---------------------------------------------------------------------------

def build_business_tools(sandbox_store, team_store, runtime=None, payload=None, *, remote=False,
                         read_only=False, channel=CHANNEL_DESKTOP, sync_display_watchlist=None):
    """Return {tool_name: callable} bound to one account, channel and message."""
    runtime = dict(runtime or {})
    payload = dict(payload or {})
    message = str(payload.get("message") or "")

    def policy(action, sub_action=None):
        return _guard(action, message, channel, read_only, sub_action)

    def resolved_symbol(value):
        resolver = runtime.get("resolver")
        symbol = _symbol(value)
        if resolver is not None:
            match = resolver.resolve_query(symbol).get("match")
            if not match or match.get("symbol") != symbol:
                raise LocalSandboxError("SANDBOX_SYMBOL_INVALID", "请先核验证券代码。")
        return symbol

    # -- history / analytics / review -------------------------------------
    def get_sandbox_history(kind="orders", limit=20, cursor=None, symbol=None, side=None):
        _, refused = policy("get_sandbox_history")
        if refused:
            return refused
        page = sandbox_store.history_page(kind=kind, limit=limit, cursor=cursor,
                                          symbol=symbol, side=side)
        if remote:
            page.pop("cursor", None)
            page["items"] = [{key: row.get(key) for key in ("order_id", "symbol", "side", "quantity", "limit_price",
                                                            "state", "filled_quantity", "created_at", "fill_id",
                                                            "price", "notional", "fees", "filled_at")
                              if key in row} for row in page.get("items") or ()]
            page["amounts_redacted"] = True
        return _ok(page)

    def get_sandbox_analytics(benchmark="000300.SH", include_benchmark=True):
        _, refused = policy("get_sandbox_analytics")
        if refused:
            return refused
        from aq_next.sandbox_analytics import analytics, benchmark_closes

        state = sandbox_store.analytics_state()
        days = state.get("nav_history", {}).get("days", {})
        prices = benchmark_closes(benchmark, days) if include_benchmark else {}
        report = analytics(state, benchmark, prices)
        if remote:
            report = {key: value for key, value in report.items()
                      if key in {"schema", "days", "benchmark", "return_pct", "max_drawdown_pct",
                                 "win_rate", "trade_count", "generated_at"}
                      or isinstance(value, (int, str, bool))}
            report["amounts_redacted"] = True
        return _ok(report)

    def run_eod_review(force=False):
        _, refused = policy("run_eod_review")
        if refused:
            return refused
        from aq_next.sandbox_multi_agent import run_eod_review as perform_review

        result = perform_review(
            sandbox_store=sandbox_store, team_store=team_store, force=bool(force), origin_channel=channel,
        )
        review = result.get("review")
        return _ok({"status": result.get("status"), "summary": (review or {}).get("summary"),
                    "day": (review or {}).get("day")})

    # -- market ------------------------------------------------------------
    def get_market_quote(symbol):
        _, refused = policy("get_market_quote")
        if refused:
            return refused
        return _market_quote(runtime, resolved_symbol(symbol))

    def get_intraday_kline(symbol, interval="5m", limit=48):
        _, refused = policy("get_intraday_kline")
        if refused:
            return refused
        target_symbol = resolved_symbol(symbol)
        bounded_limit = max(20, min(240, int(limit or 48)))
        minute_order = None
        if runtime.get("profile_root") is not None and runtime.get("profile_lease") is not None:
            try:
                from aq_next.data.source_settings import DataSourceSettings
                minute_order = DataSourceSettings(
                    runtime["profile_root"], profile_lease=runtime["profile_lease"],
                ).minute_source_order()
            except Exception:
                minute_order = None
        terminal = runtime.get("market_terminal")
        if terminal is not None:
            try:
                payload_out = terminal.read(
                    target_symbol, interval=interval, limit=bounded_limit,
                    minute_source_order=minute_order,
                )
            except TypeError:
                payload_out = terminal.read(target_symbol, interval=interval, limit=bounded_limit)
        else:
            if runtime.get("allow_network_quotes", True) is False:
                raise LocalSandboxError("NETWORK_DISABLED", "当前已关闭联网行情，无法获取分钟盘数据。")
            from aq_next.market_terminal import MarketTerminal, MarketTerminalError
            svc = MarketTerminal()
            try:
                payload_out = svc.read(
                    target_symbol, interval=interval, limit=bounded_limit,
                    minute_source_order=minute_order,
                )
            except MarketTerminalError as exc:
                raise LocalSandboxError(exc.code, f"分钟盘数据暂不可用（{exc.code}）。") from None
        bars = payload_out.get("bars") or []
        summary_extra = _summarize_intraday_bars(bars, interval)
        pingan = runtime.get("pingan_client")
        if pingan is not None:
            try:
                from aq_next.market_terminal import read_pingan_realtime_overlay
                overlay = read_pingan_realtime_overlay(target_symbol, client=pingan)
                if isinstance(overlay, Mapping) and overlay.get("price") is not None:
                    summary_extra["pingan_realtime_price"] = overlay["price"]
                    summary_extra["pingan_realtime_as_of"] = overlay.get("as_of")
            except Exception:
                pass
        data_meta = payload_out.get("data") or {}
        out = {**payload_out, **summary_extra, "authority": "RESEARCH_INPUT_ONLY",
               "execution_evidence": False, "paper_data_eligible": False,
               "minute_source": data_meta.get("upstream") or data_meta.get("source_key") or "TERMINAL",
               "minute_failover_order": data_meta.get("minute_failover_order") or minute_order}
        if len(bars) > 12:
            out["bars"] = bars[-12:]
        return _ok(out)

    def get_system_health():
        _, refused = policy("get_system_health")
        if refused:
            return refused
        report = build_system_health_report(sandbox_store, team_store, runtime)
        report.pop("ok", None)
        return _ok(report)

    # -- trading -----------------------------------------------------------
    def cancel_sandbox_order(order_id=None, all_pending=False, symbol=None):
        sub = "all" if all_pending else "single"
        decision, draft = _tier_gate(
            "cancel_sandbox_order", message, channel, read_only, sub,
            summary="确认撤销沙盒待成交挂单。",
        )
        if draft is not None:
            if decision["decision"] != "CONFIRM":
                return draft
            orders = sandbox_store.status().get("orders") or ()
            targets = [row for row in orders if row.get("state") == "PENDING"
                       and (all_pending or (order_id and row.get("order_id") == order_id)
                            or (symbol and row.get("symbol") == resolved_symbol(symbol)))]
            if not targets:
                return _error("SANDBOX_ORDER_NOT_FOUND", "当前没有匹配的待成交挂单。")
            draft["orders"] = [{key: row.get(key) for key in ("order_id", "symbol", "side", "quantity", "state")}
                               for row in targets]
            draft["action"] = "cancel_orders"
            draft["summary"] = f"确认撤销 {len(targets)} 笔待成交的沙盒挂单。"
            return _draft(draft)
        return _error("SANDBOX_ORDER_NOT_FOUND", "当前没有匹配的待成交挂单。")

    def propose_close_position(symbol):
        decision, draft = _tier_gate(
            "propose_close_position", message, channel, read_only, card_action="order",
            summary=f"确认卖出 {symbol} 的全部可卖股数（模拟）。",
        )
        if draft is None:
            return _error("SANDBOX_POSITION_NOT_FOUND", "当前没有该标的的持仓。")
        if decision["decision"] != "CONFIRM" or draft.get("ok") is False:
            return draft
        symbol = resolved_symbol(symbol)
        position = next((row for row in sandbox_store.status().get("positions") or ()
                         if row.get("symbol") == symbol), None)
        if position is None:
            return _error("SANDBOX_POSITION_NOT_FOUND", f"{symbol} 当前没有持仓。")
        available = int(position.get("available_quantity") or 0)
        if available <= 0:
            return _error("SANDBOX_T1_LOCKED", f"{symbol} 当前可卖为 0，请核对 T+1 锁定或卖单冻结。")
        draft["order"] = {
            "symbol": symbol, "side": "SELL", "quantity": available,
            "limit_price": position.get("last_price"),
            "expected_available_quantity": available,
            "close_position": True,
        }
        draft["summary"] = (f"确认卖出 {symbol} 全部可卖 {available} 股（模拟），"
                            f"参考现价 ¥{position.get('last_price')}。")
        return _draft(draft)

    def propose_cash_adjustment(action, amount, reason=""):
        decision, draft = _tier_gate(
            "propose_cash_adjustment", message, channel, read_only, action, card_action="adjust_cash",
            summary="确认调整模拟现金。",
        )
        if draft is None:
            return _error("SANDBOX_CASH_ACTION_INVALID", "请选择追加、提取或调整可用资金。")
        if decision["decision"] != "CONFIRM" or draft.get("ok") is False:
            return draft
        if action not in {"deposit", "withdraw", "set_available"}:
            return _error("SANDBOX_CASH_ACTION_INVALID", "请选择追加、提取或调整可用资金。")
        value = _decimal(amount, code="SANDBOX_CASH_AMOUNT_INVALID",
                         minimum=Decimal("0") if action == "set_available" else Decimal("0.01"),
                         maximum=Decimal("1000000000"))
        draft["payload"] = {"action": action, "amount": format(value.quantize(Decimal("0.01")), "f")}
        draft["summary"] = (f"确认{'追加' if action == 'deposit' else '提取' if action == 'withdraw' else '调整可用资金到'}"
                            f" ¥{value.quantize(Decimal('0.01'))}（模拟账户）。" + (f" 原因：{reason}" if reason else ""))
        return _draft(draft)

    def propose_corporate_action(symbol, kind, cash_per_share=None, shares_per_10=None, note=""):
        decision, draft = _tier_gate(
            "propose_corporate_action", message, channel, read_only, kind, card_action="corporate_action",
            summary="确认登记分红送转（模拟记账）。",
        )
        if draft is None:
            return _error("SANDBOX_CORPORATE_ACTION_INVALID", "请说明分红或送转方案。")
        if decision["decision"] != "CONFIRM" or draft.get("ok") is False:
            return draft
        request = {"symbol": resolved_symbol(symbol), "kind": kind}
        if cash_per_share is not None:
            request["cash_per_share"] = format(_decimal(
                cash_per_share, code="SANDBOX_CORPORATE_ACTION_INVALID", minimum=Decimal("0")).normalize(), "f")
        if shares_per_10 is not None:
            request["shares_per_10"] = format(_decimal(
                shares_per_10, code="SANDBOX_CORPORATE_ACTION_INVALID", minimum=Decimal("0")).normalize(), "f")
        if note:
            request["note"] = str(note)[:200]
        draft["payload"] = request
        draft["summary"] = f"确认登记 {request['symbol']} 的分红送转（模拟记账）。"
        return _draft(draft)

    def sandbox_lifecycle_control(action):
        decision, refused = policy("sandbox_lifecycle_control", action)
        if refused is not None:
            return refused
        if decision["decision"] == "CONFIRM":
            return _draft(_card("sandbox_reset", message, channel, read_only, action,
                                policy_action="sandbox_lifecycle_control",
                                summary="确认重置沙盒：全部持仓、挂单与账本将按初始资金重建。"))
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        if action == "status":
            snapshot = sandbox_store.status()
            return _ok({key: snapshot.get(key) for key in ("status", "enabled", "sandbox_day",
                                                           "total_equity", "available_cash")})
        verb = {"pause": sandbox_store.pause, "resume": sandbox_store.resume}
        if action not in verb:
            return _error("SANDBOX_TASK_ACTION_INVALID", "支持 status / pause / resume / reset。")
        result = verb[action]()
        return _ok({"status": result.get("status"), "summary": f"沙盒已{'暂停' if action == 'pause' else '恢复'}。"})

    def undo_last_action():
        decision, refused = policy("undo_last_action")
        if refused is not None:
            return refused
        from aq_next.sandbox_chat_actions import undo_sandbox_action

        receipts = [row for row in team_store.status().get("action_receipts") or () if row.get("undoable")]
        if not receipts:
            return _error("SANDBOX_UNDO_UNAVAILABLE", "当前会话没有可撤销的沙盒操作。")
        result = undo_sandbox_action(team_store, receipts[-1]["receipt_id"],
                                     sync_display_watchlist=sync_display_watchlist)
        return _ok({key: result.get(key) for key in ("kind", "summary", "receipt_id")})

    # -- watchlist and per-symbol strategy ---------------------------------
    def manage_watchlist(action="list", symbols=None):
        decision, refused = policy("manage_watchlist", action)
        if refused is not None:
            return refused
        from aq_next.sandbox_chat_actions import change_watchlist

        if action == "list":
            rows = team_store.status().get("watchlist_items") or ()
            return _ok({"watchlist": [{"symbol": row["symbol"], "name": row.get("name"),
                                       "monitor_enabled": row.get("monitor_enabled", True),
                                       "auto_trade_enabled": row.get("auto_trade_enabled", True)}
                                      for row in rows],
                        "count": len(rows)})
        if action == "clear_all":
            items = team_store.status().get("watchlist_items") or ()
            if not items:
                return _message("自选已经是空的。")
            if decision["decision"] == "CONFIRM":
                syms = [row["symbol"] for row in items]
                card = _card("clear_watchlist", message, channel, read_only, action,
                             policy_action="manage_watchlist",
                             confirmation_text="确认清空自选",
                             clear_watchlist_symbols=syms,
                             summary=f"将移出全部 {len(items)} 只自选。")
                card["watched_symbols"] = syms
                return _draft(card)
            result = change_watchlist(team_store, "remove", list(items),
                                      sync_display_watchlist=sync_display_watchlist)
            return _ok({"summary": result.get("summary"), "removed": len(items)})
        if action not in {"add", "remove"}:
            return _error("SANDBOX_WATCHLIST_ACTION_INVALID", "支持 list / add / remove / clear_all。")
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        wanted = [_symbol(value) for value in (symbols or ())]
        if not wanted:
            return _error("SANDBOX_SYMBOL_INVALID", "请提供要加入或移出的证券代码。")
        items = [{"symbol": symbol, "name": symbol} for symbol in wanted]
        if action == "add":
            resolver = runtime.get("resolver")
            if resolver is not None:
                for item in items:
                    match = resolver.resolve_query(item["symbol"]).get("match")
                    if not match:
                        return _error("SANDBOX_SYMBOL_INVALID", f"{item['symbol']} 未能核验。")
                    item["name"] = match.get("name") or item["symbol"]
            result = change_watchlist(team_store, "add", items,
                                      sync_display_watchlist=sync_display_watchlist)
        else:
            result = change_watchlist(team_store, "remove", items,
                                      sync_display_watchlist=sync_display_watchlist)
        return _ok({"summary": result.get("summary"), "action": action, "symbols": wanted})

    def manage_symbol_strategy(action="get", symbol=None, stop_loss_price=None, take_profit_price=None,
                               target_position_pct=None, entry_low=None, entry_high=None,
                               auto_trade_enabled=None):
        decision, refused = policy("manage_symbol_strategy", action)
        if refused is not None:
            return refused
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        strategies = team_store.status().get("symbol_strategies") or {}
        if action in {"get", "list"}:
            if symbol:
                card = strategies.get(_symbol(symbol))
                return _ok({"strategy": card}) if card else _error(
                    "SANDBOX_STRATEGY_NOT_FOUND", f"{_symbol(symbol)} 还没有策略卡。")
            return _ok({"strategies": strategies, "count": len(strategies)})
        target = resolved_symbol(symbol) if symbol else None
        if not target:
            return _error("SANDBOX_SYMBOL_INVALID", "请提供证券代码。")
        if action == "clear":
            result = team_store.delete_symbol_strategy(target)
            return _ok({"summary": f"已移除 {target} 的策略卡。", "result": result})
        patch = {}
        if action == "set_stop_loss":
            patch["stop_loss_price"] = float(_decimal(stop_loss_price, code="SANDBOX_STRATEGY_INVALID",
                                                     minimum=Decimal("0.001")))
        elif action == "set_take_profit":
            patch["take_profit_price"] = float(_decimal(take_profit_price, code="SANDBOX_STRATEGY_INVALID",
                                                       minimum=Decimal("0.001")))
        elif action == "set_target_position":
            patch["target_position_pct"] = float(_decimal(target_position_pct, code="SANDBOX_STRATEGY_INVALID",
                                                        minimum=Decimal("0"), maximum=Decimal("100")))
        elif action == "set_entry_range":
            low = _decimal(entry_low, code="SANDBOX_STRATEGY_INVALID", minimum=Decimal("0.001"))
            high = _decimal(entry_high, code="SANDBOX_STRATEGY_INVALID", minimum=Decimal("0.001"))
            if low > high:
                return _error("SANDBOX_STRATEGY_INVALID", "建仓区间下限不能高于上限。")
            patch["entry_low"], patch["entry_high"] = float(low), float(high)
        elif action == "set_auto_trade":
            if type(auto_trade_enabled) is not bool:
                return _error("SANDBOX_STRATEGY_INVALID", "请说明开启或关闭自动交易。")
            team_store.update_watchlist_item(target, auto_trade_enabled=auto_trade_enabled)
            patch["auto_trade_enabled"] = auto_trade_enabled
        else:
            return _error("SANDBOX_STRATEGY_INVALID", "不支持该策略修改动作。")
        card = team_store.upsert_symbol_strategy(target, patch)
        return _ok({"symbol": target, "strategy": card, "patch": patch,
                    "summary": f"已更新 {target} 的策略参数。"})

    # -- autopilot / observation / proposals -------------------------------
    def manage_autopilot_config(action="get", **fields):
        decision, refused = policy("manage_autopilot_config", action)
        if refused is not None:
            return refused
        if action == "get":
            autopilot = team_store.status()["autopilot"]
            return _ok({key: autopilot.get(key) for key in _AUTOPILOT_FIELDS})
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        patch = {}
        for key, value in fields.items():
            if key not in _AUTOPILOT_FIELDS or value is None:
                continue
            expected = _AUTOPILOT_FIELDS[key]
            if isinstance(expected, tuple):
                if value not in expected:
                    return _error("SANDBOX_AUTOPILOT_CONFIG_INVALID", f"{key} 只接受 {'/'.join(expected)}。")
            elif expected == "bool":
                if type(value) is not bool:
                    return _error("SANDBOX_AUTOPILOT_CONFIG_INVALID", f"{key} 需要布尔值。")
            elif expected == "int":
                if type(value) is not int or type(value) is bool:
                    return _error("SANDBOX_AUTOPILOT_CONFIG_INVALID", f"{key} 需要整数。")
            elif expected == "number":
                if type(value) not in (int, float) or type(value) is bool:
                    return _error("SANDBOX_AUTOPILOT_CONFIG_INVALID", f"{key} 需要数值。")
            patch[key] = value
        if not patch:
            return _error("SANDBOX_AUTOPILOT_CONFIG_INVALID", "请提供要修改的风控参数。")
        if decision["decision"] == "CONFIRM":
            card = _card("full_auto", message, channel, read_only, action,
                         policy_action="manage_autopilot_config",
                         autopilot=patch,
                         summary="确认开启沙盒全自动交易。")
            return _draft(card)
        result = team_store.update_config({"autopilot": patch})
        return _ok({"autopilot": {key: result["autopilot"].get(key) for key in patch},
                    "summary": "已更新自动盯盘与风控参数。"})

    def trigger_observation_now():
        _, refused = policy("trigger_observation_now")
        if refused is not None:
            return refused
        from aq_next.sandbox_multi_agent import run_observation_cycle

        result = run_observation_cycle(
            profile_root=runtime.get("profile_root"), profile_lease=runtime.get("profile_lease"),
            settings_store=runtime.get("settings_store"), sandbox_store=sandbox_store,
            team_store=team_store, quote_fetcher=runtime.get("quote_fetcher"),
            news_fetcher=runtime.get("news_fetcher"), llm_invoker=runtime.get("llm_invoker"),
            allow_network_quotes=runtime.get("allow_network_quotes", True),
            stop_requested=(runtime.get("cancel_event").is_set
                            if runtime.get("cancel_event") is not None else None),
        )
        return _ok({key: result.get(key) for key in ("status", "summary", "cycle_at", "matched_orders",
                                                     "exits", "proposals")})

    def manage_proposals(action="list", proposal_id=None):
        decision, refused = policy("manage_proposals", action)
        if refused is not None:
            return refused
        pending = team_store.status().get("pending_proposals") or ()
        if action == "list":
            return _ok({"proposals": [{key: row.get(key) for key in (
                "proposal_id", "symbol", "side", "quantity", "limit_price", "created_at", "expires_at")}
                for row in pending], "count": len(pending)})
        if not proposal_id:
            return _error("SANDBOX_PROPOSAL_NOT_FOUND", "请提供提案编号。")
        verb = "批准" if action == "approve" else "忽略"
        if decision["decision"] == "CONFIRM":
            return _draft(_card("proposal", message, channel, read_only, action,
                                policy_action="manage_proposals", proposal_id=proposal_id,
                                summary=f"确认{verb}提案 {proposal_id}（模拟）。"))
        result = _decide_proposal(team_store, sandbox_store, proposal_id, action)
        return result

    # -- long-term memory --------------------------------------------------
    def save_research_note_or_preference(kind="discipline", text=None, symbols=None):
        decision, refused = policy("save_research_note_or_preference", kind)
        if refused is not None:
            return refused
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        body = str(text or "").strip()
        if not 1 <= len(body) <= MAX_NOTE_CHARS:
            return _error("SANDBOX_NOTE_INVALID", f"请提供 1 至 {MAX_NOTE_CHARS} 字的笔记或纪律。")
        if kind == "discipline":
            saved = team_store.add_trading_discipline(body[:MAX_DISCIPLINE_CHARS])
            return _ok({"kind": "discipline", "disciplines": saved["disciplines"],
                        "summary": "已记住这条选股与交易纪律，之后的手动研判和定时任务会自动带上。"})
        from aq_next.sandbox_chat_knowledge import _library

        root = runtime.get("profile_root")
        if root is None:
            return _error("SANDBOX_NOTE_INVALID", "当前入口没有可写的笔记库。")
        account = sandbox_store.account_id
        note_id = _library(root, account, create=True).save_note(body)
        return _ok({"kind": "note", "note_id": note_id,
                    "summary": "已存入当前账户的长期研究笔记。"})

    def switch_runtime_preferences(kind="model", service_id=None, model=None, minute_source_order=None):
        decision, refused = policy("switch_runtime_preferences", kind)
        if refused is not None:
            return refused
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        if kind == "model":
            # Only a route the settings already hold may be selected; keys never move.
            route = {"service_id": str(service_id or "default").strip()[:128],
                     "model": str(model or "").strip()[:512]}
            if not route["model"]:
                return _error("SANDBOX_DEFAULT_CHAT_MODEL_INVALID", "请提供已配置的模型名称。")
            update = team_store.update_config({"default_chat_model": route})
            return _ok({"default_chat_model": update.get("default_chat_model"),
                        "summary": "已切换默认对话模型（不改动任何 API Key 或云授权）。"})
        if kind == "minute_source_order":
            sources = runtime.get("source_settings")
            if sources is None or not hasattr(sources, "save_minute_source_order"):
                return _error("MARKET_SOURCE_ORDER_UNAVAILABLE", "当前入口不支持调整分钟盘源顺序。")
            order = [str(value).upper() for value in (minute_source_order or ())]
            result = sources.save_minute_source_order(order)
            return _ok({"minute_source_order": result, "summary": "已更新分钟盘源优先级。"})
        return _error("SANDBOX_PREFERENCE_INVALID", "支持 model / minute_source_order。")

    def manage_intraday_alerts(action="list", rule_id=None, kind=None, symbol=None, low=None, high=None,
                               pct=None, window_minutes=None, cooldown_seconds=None,
                               notify_weixin=None, notify_desktop=None, name=None):
        decision, refused = policy("manage_intraday_alerts", action)
        if refused is not None:
            return refused
        if decision["decision"] == "CLARIFY":
            return _denied(decision)
        from aq_next.sandbox_intraday_alerts import manage_intraday_alerts as _manage_alerts
        req = {k: v for k, v in (
            ("action", action), ("rule_id", rule_id), ("kind", kind), ("symbol", symbol),
            ("low", low), ("high", high), ("pct", pct), ("window_minutes", window_minutes),
            ("cooldown_seconds", cooldown_seconds), ("notify_weixin", notify_weixin),
            ("notify_desktop", notify_desktop), ("name", name),
        ) if v is not None}
        return _ok(_manage_alerts(team_store, req, sandbox_store=sandbox_store))

    suite = {
        "get_sandbox_history": get_sandbox_history,
        "get_sandbox_analytics": get_sandbox_analytics,
        "run_eod_review": run_eod_review,
        "get_market_quote": get_market_quote,
        "get_intraday_kline": get_intraday_kline,
        "get_system_health": get_system_health,
        "cancel_sandbox_order": cancel_sandbox_order,
        "propose_close_position": propose_close_position,
        "propose_cash_adjustment": propose_cash_adjustment,
        "propose_corporate_action": propose_corporate_action,
        "sandbox_lifecycle_control": sandbox_lifecycle_control,
        "undo_last_action": undo_last_action,
        "manage_watchlist": manage_watchlist,
        "manage_symbol_strategy": manage_symbol_strategy,
        "manage_autopilot_config": manage_autopilot_config,
        "trigger_observation_now": trigger_observation_now,
        "manage_proposals": manage_proposals,
        "manage_intraday_alerts": manage_intraday_alerts,
        "save_research_note_or_preference": save_research_note_or_preference,
        "switch_runtime_preferences": switch_runtime_preferences,
    }
    if not read_only:
        return suite
    # A read-only run cannot even see a write contract, so the model never
    # proposes a mutation that policy would then refuse at call time.
    readable = {name for name in suite if tier_of(name) is ActionTier.READ_ONLY}
    return {name: callback for name, callback in suite.items() if name in readable}


def _summarize_intraday_bars(bars, interval):
    """Compute session VWAP, short-window returns, and latest volume ratio."""
    if not bars:
        return {}
    last = bars[-1]
    day = str(last.get("time") or "")[:10]
    session = [b for b in bars if str(b.get("time") or "")[:10] == day] or bars[-12:]
    total_pv, total_vol = Decimal("0"), Decimal("0")
    for bar in session:
        try:
            typical = (Decimal(str(bar["high"])) + Decimal(str(bar["low"])) + Decimal(str(bar["close"]))) / Decimal("3")
            vol = Decimal(str(bar.get("volume") or 0))
            if vol > 0:
                total_pv += typical * vol
                total_vol += vol
        except (InvalidOperation, KeyError, TypeError, ValueError):
            continue
    vwap = format((total_pv / total_vol).quantize(Decimal("0.01")), "f") if total_vol > 0 else str(last.get("close") or "")
    step = int(str(interval or "5m")[:-1]) if str(interval or "").endswith("m") else 5

    def _ret(minutes):
        steps = max(1, minutes // max(1, step))
        if len(bars) <= steps:
            return None
        try:
            prev = Decimal(str(bars[-1 - steps]["close"]))
            cur = Decimal(str(bars[-1]["close"]))
            return round(float((cur - prev) / prev * Decimal("100")), 2) if prev > 0 else None
        except (InvalidOperation, KeyError, TypeError, ValueError):
            return None

    avg_vol = sum(int(b.get("volume") or 0) for b in session[:-1]) / max(1, len(session) - 1)
    last_vol = int(last.get("volume") or 0)
    above = None
    try:
        above = Decimal(str(last["close"])) >= Decimal(vwap) if vwap else None
    except (InvalidOperation, KeyError, TypeError, ValueError):
        pass
    return {
        "price": last.get("close"),
        "as_of": last.get("time"),
        "vwap": vwap,
        "above_vwap": above,
        "return_5m_pct": _ret(5),
        "return_15m_pct": _ret(15),
        "latest_volume_ratio": round(last_vol / avg_vol, 2) if avg_vol > 0 else None,
    }


def _message(summary):
    return {"ok": True, "data": {"summary": summary}}


def _decide_proposal(team_store, sandbox_store, proposal_id, action):
    """Approve or ignore one pending proposal through the ledger owner."""
    from aq_next.sandbox_dispatch_actions import order_status_text

    proposal = team_store.get_proposal(proposal_id)
    if proposal is None:
        return _error("SANDBOX_PROPOSAL_NOT_FOUND", f"未找到待确认提案 {proposal_id}。")
    if proposal.get("status") != "PENDING":
        return _error("SANDBOX_PROPOSAL_ALREADY_RESOLVED", f"提案 {proposal_id} 已是 {proposal.get('status')}。")
    if action == "ignore":
        team_store.resolve_proposal(proposal_id, status="DISMISSED", note="用户忽略该提案")
        return _ok({"proposal_id": proposal_id, "status": "DISMISSED", "summary": f"已忽略提案 {proposal_id}。"})
    ticket = {key: proposal[key] for key in ("symbol", "side", "quantity", "limit_price") if key in proposal}
    if not ticket.get("quantity") or not ticket.get("limit_price"):
        return _error("SANDBOX_ORDER_INVALID", "提案缺少股数或限价，未提交委托。")
    try:
        result = sandbox_store.submit_order({**ticket, "execution_mode": "IMMEDIATE_OR_PENDING",
                                             "command_key": f"SANDBOX-PROPOSAL-{proposal_id}"})
    except LocalSandboxError as exc:
        team_store.resolve_proposal(proposal_id, status="REJECTED", note=str(exc))
        raise
    order = result.get("order") or {}
    team_store.resolve_proposal(proposal_id, status="APPROVED", execution_receipt={
        "order_id": order.get("order_id"), "status": result.get("status")},
        note="用户批准该提案")
    return _ok({"proposal_id": proposal_id, "order": order, "status": result.get("status"),
                "summary": f"已批准提案 {proposal_id} · {order.get('order_id')} · "
                           f"{order_status_text(order, result.get('status'))}"})


_DESCRIPTIONS = {
    "get_sandbox_history": "分页读取模拟账户的委托或成交历史",
    "get_sandbox_analytics": "读取模拟账户的绩效统计与回撤指标",
    "run_eod_review": "生成当日收盘复盘",
    "get_market_quote": "读取平安实时参考行情（仅供研究）",
    "get_intraday_kline": "读取容灾后的分钟 K 线并计算均价与短期动量",
    "get_system_health": "零密钥系统体检：沙盒、模型授权、数据源、微信、盯盘、定时任务与提案",
    "cancel_sandbox_order": "撤销沙盒待成交挂单，需确认",
    "propose_close_position": "卖出某标的全部可卖股数，需确认",
    "propose_cash_adjustment": "追加/提取/调整模拟现金，需确认",
    "propose_corporate_action": "登记分红送转的模拟记账，需确认",
    "sandbox_lifecycle_control": "查看/暂停/恢复/重置沙盒（重置需确认）",
    "undo_last_action": "撤销上一步可撤销的沙盒操作",
    "manage_watchlist": "查看/单只增删/清空自选（清空需确认）",
    "manage_symbol_strategy": "查看或修改单票止损、止盈、目标仓位、建仓区间与自动交易开关",
    "manage_autopilot_config": "查看或修改自动盯盘与风控参数（开启全自动需确认）",
    "trigger_observation_now": "立即执行一次盯盘巡检",
    "manage_proposals": "查看/批准/忽略待审提案（批准需确认）",
    "manage_intraday_alerts": "查看/创建/修改/暂停/删除盘中价格区间、日内涨跌幅、短时波动与止损止盈提醒",
    "save_research_note_or_preference": "保存长期选股与交易纪律，或写入研究笔记",
    "switch_runtime_preferences": "仅在已配置的模型或分钟盘源顺序之间切换，绝不改凭据",
}


def plan_tool_schemas():
    """Fixed argument contracts for the business suite, as the runtime expects.

    Returns ``{name: (description, required, properties)}``. Kept next to the
    implementation so a policy tier change and its advertised schema land in the
    same commit.
    """
    text = {"type": "string", "maxLength": 600}
    number = {"type": "number", "exclusiveMinimum": 0}
    integer = {"type": "integer", "minimum": 1}
    symbol = {"type": "string", "pattern": r"^[0-9]{6}\.(?:SH|SZ|BJ)$"}
    boolean = {"type": "boolean"}

    def choice(*values):
        return {"type": "string", "enum": values}

    contracts = {
        "get_sandbox_history": ({"kind": choice("orders", "fills"), "limit": {**integer, "maximum": 100},
                                 "cursor": text, "symbol": symbol, "side": choice("BUY", "SELL")}, ()),
        "get_sandbox_analytics": ({"benchmark": text, "include_benchmark": boolean}, ()),
        "run_eod_review": ({"force": boolean}, ()),
        "get_market_quote": ({"symbol": symbol}, ("symbol",)),
        "get_intraday_kline": ({"symbol": symbol, "interval": choice("1m", "5m", "15m", "30m", "60m"),
                                "limit": {**integer, "maximum": 240}}, ("symbol",)),
        "get_system_health": ({}, ()),
        "cancel_sandbox_order": ({"order_id": text, "all_pending": boolean, "symbol": symbol}, ()),
        "propose_close_position": ({"symbol": symbol}, ("symbol",)),
        "propose_cash_adjustment": ({"action": choice("deposit", "withdraw", "set_available"),
                                     "amount": number, "reason": text}, ("action", "amount")),
        "propose_corporate_action": ({"symbol": symbol, "kind": choice("cash_dividend", "share_dividend",
                                                                      "split", "reverse_split"),
                                      "cash_per_share": number, "shares_per_10": number, "note": text},
                                     ("symbol", "kind")),
        "sandbox_lifecycle_control": ({"action": _e("status", "pause", "resume", "reset")}, ("action",)),
        "undo_last_action": ({}, ()),
        "manage_watchlist": ({"action": _e("list", "add", "remove", "clear_all"),
                              "symbols": {"type": "array", "items": symbol, "maxItems": 20}}, ()),
        "manage_symbol_strategy": ({"action": _e(*_ACTION_SCHEMAS["manage_symbol_strategy"]), "symbol": symbol,
                                    "stop_loss_price": number, "take_profit_price": number,
                                    "target_position_pct": number, "entry_low": number, "entry_high": number,
                                    "auto_trade_enabled": boolean}, ()),
        "manage_autopilot_config": ({"action": _e("get", "set"), **_autopilot_properties()}, ()),
        "trigger_observation_now": ({}, ()),
        "manage_proposals": ({"action": _e("list", "approve", "ignore"), "proposal_id": text}, ()),
        "manage_intraday_alerts": ({"action": _e("list", "create", "update", "pause", "resume", "delete"),
                                    "rule_id": text,
                                    "kind": _e("price_range", "intraday_pct", "short_window_pct", "stop_take_hit"),
                                    "symbol": text, "low": number, "high": number, "pct": number,
                                    "window_minutes": {**integer, "maximum": 240},
                                    "cooldown_seconds": {**integer, "minimum": 60, "maximum": 3600},
                                    "notify_weixin": boolean, "notify_desktop": boolean, "name": text}, ()),
        "save_research_note_or_preference": ({"kind": _e("discipline", "note"), "text": text,
                                              "symbols": {"type": "array", "items": symbol, "maxItems": 20}},
                                             ("text",)),
        "switch_runtime_preferences": ({"kind": _e("model", "minute_source_order"), "service_id": text,
                                        "model": text,
                                        "minute_source_order": {"type": "array", "items": text, "maxItems": 5}}, ()),
    }
    return {name: (_DESCRIPTIONS[name], required, properties)
            for name, (properties, required) in contracts.items()}


def _e(*values):
    return {"type": "string", "enum": values}


def _autopilot_properties():
    return {
        "enabled": {"type": "boolean"},
        "execution_mode": _e("SEMI_AUTO", "FULL_AUTO"),
        "poll_interval_minutes": {"type": "integer", "minimum": 1, "maximum": 240},
        "poll_interval_seconds": {"type": "integer", "minimum": 10, "maximum": 14400},
        "max_single_order_amount": number_or_none(),
        "max_position_pct": percent(),
        "stop_loss_pct": percent(),
        "take_profit_pct": percent(),
        "max_daily_auto_trades": {"type": "integer", "minimum": 0, "maximum": 100},
        "min_confidence": {"type": "number", "minimum": 0, "maximum": 1},
        "drawdown_circuit_pct": percent(),
        "trading_hours_only": {"type": "boolean"},
        "direct_stop_take_exit": {"type": "boolean"},
        "eod_review_enabled": {"type": "boolean"},
    }


def number_or_none():
    return {"type": "number", "exclusiveMinimum": 0}


def percent():
    return {"type": "number", "minimum": 0, "maximum": 100}
