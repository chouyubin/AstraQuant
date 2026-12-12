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
from hashlib import sha256
import json
from pathlib import Path
import re
import secrets
from threading import Lock

from aq_next.agent_task_dispatch import _DISPATCH_CENTERS as _DISPATCH_CENTERS
from aq_next.agent_task_dispatch import dispatch_snapshot, shared_dispatch_center, v2_research_roles
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.sandbox_action_policy import ActionTier, autopilot_patch_decision, evaluate_action_policy, tier_of
from aq_next.unified_memory import ROLE_KEYS

MAX_NOTE_CHARS = 4000
MAX_DISCIPLINE_CHARS = 600
MAX_DISCIPLINES = 12
CHANNEL_DESKTOP = "desktop"
CHANNEL_WEIXIN = "weixin"
_WORKSPACE_LOCK = Lock()
_RESEARCH_ACTIONS = {
    "build_execution_card": ("preview", "create", "get_latest"),
    "manage_dispatch_tasks": ("list", "status", "get", "roles", "submit", "cancel"),
}
_ROUTING_STATE_FIELDS = ("model_routing_mode", "primary_model", "role_model_bindings", "fallback_models")
_MODEL_TOKEN = r"[\w./:-]+(?:@[\w.-]+)?"
_ROLE_NAMES = dict(zip(("助手", "盯盘", "研究", "复盘"), ROLE_KEYS))


def parse_advisor_config(message):
    """Bind chat configuration changes to the user's own mode, model or preset."""
    text = re.sub(r"^(?:(?:请|帮我|给我|麻烦)\s*)+", "", message.strip()).rstrip("。！!")
    if re.fullmatch(r"(?:查(?:看|询)?|看看|列出|显示)\s*(?:自定义)?策略(?:预设|方案|模板)?", text):
        return "manage_strategy_presets", {"action": "list"}
    if re.fullmatch(r"(?:查(?:看|询)?|看看|显示)\s*(?:当前)?模型路由", text):
        return "manage_model_routing", {"action": "get"}
    preset = re.fullmatch(r"(?:保存|新建)\s*(?:自定义)?策略\s*[「“]?([^「」“”：:\n]{1,64})[」”]?\s*[:：]\s*(.+)", text)
    if preset:
        return "manage_strategy_presets", {"action": "save", "name": preset[1].strip(), "prompt": preset[2]}
    preset = re.fullmatch(r"(?:使用|应用|启用|采用|切换到)\s*(?:自定义)?策略\s*[「“]?([^「」“”\n]{1,64})[」”]?", text)
    if preset:
        return "manage_strategy_presets", {"action": "use", "name": preset[1].strip()}
    mode = re.fullmatch(
        r"(?:切换|切|改|设置)\s*(?:模型路由|路由模式|模型模式)?\s*(?:到|成|为)?\s*"
        r"(single|per_role|单模型全包|分角色定制|分角色)\s*(?:模式)?", text, re.I,
    )
    if mode:
        value = "single" if mode[1].lower() in {"single", "单模型全包"} else "per_role"
        return "manage_model_routing", {"action": "set", "mode": value}
    change = re.fullmatch(
        rf"(?:切换|切|改|设置)\s*(?:到)?\s*(主力|备选|备用|{'|'.join((*ROLE_KEYS, *_ROLE_NAMES))})"
        rf"\s*(?:模型)?\s*(?:到|成|为|[:：])?\s*({_MODEL_TOKEN}(?:\s*[、,，]\s*{_MODEL_TOKEN})*)",
        text, re.I,
    )
    if change:
        target, models = change[1].lower(), re.split(r"\s*[、,，]\s*", change[2])
        if target in {"备选", "备用"}:
            return "manage_model_routing", {"action": "set", "fallback_models": models}
        if len(models) == 1:
            field = {"primary_model": models[0]} if target == "主力" else {
                "role": _ROLE_NAMES.get(target, target), "role_model": models[0],
            }
            return "manage_model_routing", {"action": "set", **field}
    return None


def _read_workspace_json(path):
    assert_owned_directory(path.parent, allow_missing=True)
    if assert_regular_owned_file(path, allow_missing=True) is None:
        return None
    return json.loads(path.read_text(encoding="utf-8"))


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
            status = sources.public_status()
            minute_order = list(status.get("minute_source_order") or minute_order)
            if type(status.get("pingan_verified")) is bool:
                pingan_state = "VERIFIED" if status["pingan_verified"] else "NOT_CONFIGURED"
        except Exception:
            pingan_state = "FAILED"

    weixin = runtime.get("weixin_status") or {}
    model = runtime.get("model_status") or {}
    lines = [
        "【系统体检】",
        f"沙盒：{snapshot.get('status')} · 第 {snapshot.get('sandbox_day')} 个沙盒日 · "
        f"持仓 {len(snapshot.get('positions') or ())} 只 · 挂单 {len(open_orders)} 笔",
        f"默认模型：{(model.get('model') or '未配置')} · 云端上下文授权："
        f"{'已授权' if model.get('remote_authorized') else '未授权'}",
        "平安投研：" + {"VERIFIED": "已校验 API Key", "NOT_CONFIGURED": "未配置或未校验",
                       "FAILED": "检查失败", "UNKNOWN": "状态未知"}[pingan_state],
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
        from aq_next.sandbox_analytics import analytics_with_benchmark

        report = analytics_with_benchmark(sandbox_store.analytics_state(), benchmark, include_benchmark)
        if remote:
            report.pop("curve")
            # Average trade P&L and fees are account currency amounts.
            report["metrics"] = {key: value for key, value in report["metrics"].items()
                                 if key not in {"average_trade_pnl", "total_fees"}}
            report["amounts_redacted"] = True
        return _ok(report)

    def run_eod_review(force=False):
        _, refused = policy("run_eod_review")
        if refused:
            return refused
        from aq_next.sandbox_multi_agent import run_eod_review as perform_review

        result = perform_review(
            sandbox_store=sandbox_store, team_store=team_store, force=bool(force), origin_channel=channel,
            profile_lease=runtime.get("profile_lease"),
        )
        review = result.get("review")
        return _ok({"status": result.get("status"), "causal_index_status": result["causal_index_status"],
                    "summary": (review or {}).get("summary"),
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
        if result.get("kind") == "ACTION_CONFIRM":
            return _draft({**result, "channel": channel, "requires_explicit_confirmation": True,
                           "policy_tier": ActionTier.HIGH_RISK_CONFIRM.value})
        receipt = result["receipt"]
        return _ok({**result, "changed": True, "receipt_id": receipt["receipt_id"],
                    "summary": "已撤销：" + receipt["summary"]})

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
                return _ok({"summary": "自选已经是空的。", "changed": False})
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
            return _ok({"summary": result.get("summary"), "removed": len(items), "changed": bool(result["receipt_id"])})
        if action not in {"add", "remove"}:
            return _error("SANDBOX_WATCHLIST_ACTION_INVALID", "支持 list / add / remove / clear_all。")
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
        return _ok({"summary": result.get("summary"), "action": action, "symbols": wanted,
                    "changed": bool(result["receipt_id"])})

    def manage_symbol_strategy(action="get", symbol=None, stop_loss_price=None, take_profit_price=None,
                               target_position_pct=None, entry_low=None, entry_high=None,
                               auto_trade_enabled=None):
        decision, refused = policy("manage_symbol_strategy", action)
        if refused is not None:
            return refused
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
            summary = f"已移除 {target} 的策略卡。" if result["changed"] else f"{target} 没有策略卡。"
            return _ok({**result, "summary": summary, "result": result})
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
            from aq_next.sandbox_action_policy import matches_auto_trade_switch

            if type(auto_trade_enabled) is not bool:
                return _error("SANDBOX_STRATEGY_INVALID", "请说明开启或关闭自动交易。")
            if not matches_auto_trade_switch(message, target, team_store._directory.lookup_name(target), auto_trade_enabled):
                return _error("AUTO_TRADE_INTENT_REQUIRED", "请明确指定证券及开启或关闭自动交易。")
            return _ok(team_store.update_watchlist_item(target, auto_trade_enabled=auto_trade_enabled, record_receipt=True))
        else:
            return _error("SANDBOX_STRATEGY_INVALID", "不支持该策略修改动作。")
        card = team_store.upsert_symbol_strategy(target, patch, record_receipt=True)
        return _ok({"symbol": target, **card, "patch": patch,
                    "summary": f"已更新 {target} 的策略参数。"})

    # -- autopilot / observation / proposals -------------------------------
    def manage_autopilot_config(action="get", **fields):
        decision, refused = policy("manage_autopilot_config", action)
        if refused is not None:
            return refused
        if action == "get":
            autopilot = team_store.status()["autopilot"]
            return _ok({key: autopilot.get(key) for key in _AUTOPILOT_FIELDS})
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
        from aq_next.sandbox_chat_actions import change_config

        with team_store._lock:
            current = team_store.status()["autopilot"]
            verdict = autopilot_patch_decision(message, patch, current)
            if verdict == "DENY":
                return _error("ACTION_POLICY_DENIED", "原句未明确授权此项自动盯盘或风控修改。")
            if verdict == "CONFIRM":
                full = (patch.get("execution_mode") == "FULL_AUTO" and patch.get("enabled", True)
                        and patch.keys() <= {"execution_mode", "enabled"})
                card = _card("full_auto" if full else "update_config", message, channel, read_only, action,
                             policy_action="manage_autopilot_config", autopilot=patch,
                             policy_tier=ActionTier.HIGH_RISK_CONFIRM.value,
                             summary="请在桌面核对并确认模拟配置：" + "，".join(f"{key}={value}" for key, value in patch.items()))
                return _draft(card)
            result = change_config(team_store, patch)
            return _ok({**result, "changed": bool(result["receipt_id"]), "autopilot": patch})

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
        return _ok({key: result[key] for key in ("status", "summary", "cycle_at", "reason",
                                                 "matched_orders_count", "triggered_runs") if key in result})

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
        body = str(text or "").strip()
        if not 1 <= len(body) <= MAX_NOTE_CHARS:
            return _error("SANDBOX_NOTE_INVALID", f"请提供 1 至 {MAX_NOTE_CHARS} 字的笔记或纪律。")
        if kind == "discipline":
            saved = team_store.add_trading_discipline(body[:MAX_DISCIPLINE_CHARS])
            return _ok({"kind": "discipline", "changed": True, "disciplines": saved["disciplines"],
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
        if kind == "model":
            # Only a route the settings already hold may be selected; keys never move.
            route = {"service_id": str(service_id or "default").strip()[:128],
                     "model": str(model or "").strip()[:512]}
            if not route["model"]:
                return _error("SANDBOX_DEFAULT_CHAT_MODEL_INVALID", "请提供已配置的模型名称。")
            update = team_store.update_config({"default_chat_model": route}, preserve_circuit=True)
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

    def advisor_policy(tool, arguments, read_action):
        action = arguments["action"]
        _, refusal = policy(tool, action)
        if refusal is not None:
            return refusal
        if action != read_action and parse_advisor_config(message) != (tool, arguments):
            return _error("ADVISOR_CONFIG_INTENT_REQUIRED", "请在原指令中明确指定要保存的策略或模型路由。")
        return None

    def manage_strategy_presets(action="list", name=None, prompt=None):
        if action not in {"list", "save", "use"}:
            return _error("INVALID_ARGUMENT", "策略操作支持查询、启用和保存。")
        fields = {key: value for key, value in (("name", name), ("prompt", prompt)) if value is not None}
        refusal = advisor_policy("manage_strategy_presets", {"action": action, **fields}, "list")
        if refusal is not None:
            return refusal
        from aq_next.strategy_presets import StrategyPresetStore

        store = StrategyPresetStore(team_store.profile_root)
        try:
            if action == "save":
                preset_id = "custom-" + sha256(name.encode("utf-8")).hexdigest()[:24]
                preset = store.save_custom_preset({"preset_id": preset_id, **fields})
                return _ok({"preset": preset, "summary": f"已保存策略「{preset['name']}」。"})
            result = store.list_presets()
            if action == "use":
                matches = [row for row in result["presets"] if name in (row["name"], row["preset_id"])]
                if len(matches) != 1:
                    return _error("STRATEGY_PRESET_NOT_UNIQUE", "请用唯一的策略名称或 ID 指定方案。")
                active = store.set_active_presets([matches[0]["preset_id"]])
                return _ok({"active_preset_ids": active, "summary": f"已启用策略「{matches[0]['name']}」。"})
        except (ValueError, OSError):
            return _error("STRATEGY_PRESET_CONFIG_FAILED", "策略设置未保存，请在桌面核对后重试。")
        active = set(result["active_preset_ids"])
        labels = [row["name"] + ("（已启用）" if row["preset_id"] in active else "") for row in result["presets"]]
        return _ok({**result, "summary": "策略方案：" + "、".join(labels)})

    def manage_model_routing(action="get", mode=None, primary_model=None, role=None, role_model=None, fallback_models=None):
        if action not in {"get", "set"}:
            return _error("INVALID_ARGUMENT", "模型路由操作支持查询和修改。")
        fields = {key: value for key, value in (
            ("mode", mode), ("primary_model", primary_model), ("role", role), ("role_model", role_model),
            ("fallback_models", fallback_models),
        ) if value is not None}
        refusal = advisor_policy("manage_model_routing", {"action": action, **fields}, "get")
        if refusal is not None:
            return refusal
        if action == "set":
            from aq_next.providers.personal_home_chat import chat_options

            requested = [model for model in (primary_model, role_model, *(fallback_models or ())) if model]
            routes = {}
            settings = runtime.get("settings_store")
            if requested and settings is None:
                return _error("MODEL_ROUTING_NOT_CONFIGURED", "请先在设置中保存模型。")
            options = chat_options(settings, {})["models"] if requested else []
            for token in requested:
                model, _, service = token.partition("@")
                matches = [row for row in options if row["model"].casefold() == model.casefold()
                           and (not service or service in (row["service_id"], row["connection_id"]))]
                if len(matches) != 1:
                    return _error("MODEL_ROUTE_NOT_UNIQUE", "请选择已保存的唯一模型，重名时请使用「模型名@服务ID」。")
                routes[token] = {key: matches[0][key] for key in ("model", "connection_id", "service_id")}
            with team_store._lock:
                bindings = team_store.status()["role_model_bindings"] if role else None
                if role:
                    bindings = {**bindings, role: routes[role_model]}
                written = team_store.configure_model_routing(
                    mode=mode, primary_model=routes.get(primary_model), role_bindings=bindings,
                    fallback_models=[routes[token] for token in fallback_models] if fallback_models is not None else None,
                )
                read_back = team_store.status()
                if any(read_back[key] != value for key, value in written.items()):
                    return _error("MODEL_ROUTING_READ_BACK_MISMATCH", "模型设置未能核对成功，请在桌面设置中检查。")
        else:
            read_back = team_store.status()
        routing = {key: read_back[key] for key in _ROUTING_STATE_FIELDS}
        primary = (routing["primary_model"] or {}).get("model", "未设置")
        backups = "、".join(row["model"] for row in routing["fallback_models"]) or "未设置"
        role_names = {key: label for label, key in _ROLE_NAMES.items()}
        roles = "、".join(f"{role_names.get(key, '其他分工')} {row['model']}"
                          for key, row in routing["role_model_bindings"].items()) or "未设置"
        mode_label = "一个模型处理全部工作" if routing["model_routing_mode"] == "single" else "按分工使用不同模型"
        return _ok({**routing, "summary": f"当前模型设置 · {mode_label} · 主用 {primary} · 备用 {backups} · 分工 {roles}。"})

    def manage_intraday_alerts(action="list", rule_id=None, kind=None, symbol=None, low=None, high=None,
                               pct=None, window_minutes=None, cooldown_seconds=None,
                               notify_weixin=None, notify_desktop=None, name=None):
        decision, refused = policy("manage_intraday_alerts", action)
        if refused is not None:
            return refused
        from aq_next.sandbox_intraday_alerts import (
            grounded_alert_action, manage_intraday_alerts as _manage_alerts, parse_intraday_alert_command,
        )

        if not grounded_alert_action(message, action, rule_id):
            return _denied({**decision, "decision": "DENY", "reason": "ALERT_INTENT_REQUIRED",
                            "summary": "请在当前消息中明确说明盘中提醒的操作和编号。"})
        req = {k: v for k, v in (
            ("action", action), ("rule_id", rule_id), ("kind", kind), ("symbol", symbol),
            ("low", low), ("high", high), ("pct", pct), ("window_minutes", window_minutes),
            ("cooldown_seconds", cooldown_seconds), ("notify_weixin", notify_weixin),
            ("notify_desktop", notify_desktop), ("name", name),
        ) if v is not None}
        if action in {"create", "update"}:
            parsed = parse_intraday_alert_command(
                message, runtime.get("resolver") or team_store._directory,
                shared_context=team_store.get_shared_context(), session_id=payload.get("thread_id"),
            ) or {}
            if action == "update":
                req["rule_id"] = rule_id.upper()
                matches = req == parsed
            else:
                matches = parsed.get("action") == "create" and all(parsed.get(key) == value for key, value in req.items())
            if not matches:
                return _denied({**decision, "decision": "DENY", "reason": "ALERT_INTENT_REQUIRED",
                                "summary": "提醒的字段和值须与原句明确指定的内容一致。"})
            req = parsed
        result = _manage_alerts(team_store, req, sandbox_store=sandbox_store, session_id=payload.get("thread_id"))
        sync_worker = (runtime.get("thread_context") or {}).get("sync_intraday_worker")
        if action != "list" and sync_worker is not None:
            sync_worker()
        return _ok(result)

    def compute_quant_indicators(symbol, interval="1d", limit=90, bars=None):
        _, refused = policy("compute_quant_indicators")
        if refused:
            return refused
        from aq_next.data.freshness import assess_market_freshness
        from aq_next.market_terminal import MarketTerminal, MarketTerminalError
        from aq_next.quant_toolkit import compute_technical_indicators

        symbol = _symbol(symbol)
        if bars is None:
            terminal = runtime.get("market_terminal")
            if terminal is None:
                if runtime.get("allow_network_quotes", True) is False:
                    return _error("NETWORK_DISABLED", "当前未提供行情终端，且已关闭联网行情。")
                terminal = MarketTerminal()
            try:
                market = terminal.read(symbol, interval=interval, limit=limit)
            except MarketTerminalError as exc:
                return _error(exc.code, str(exc))
            bars = market.get("bars")
            freshness = market.get("freshness")
        else:
            freshness = None
        if not bars:
            return _error("NO_DATA", "没有可用于计算的 K 线。")
        try:
            indicators = compute_technical_indicators(bars)
        except ValueError as exc:
            return _error("INVALID_ARGUMENT", str(exc))
        if freshness is None:
            freshness = assess_market_freshness(source=None, observed_at=indicators["latest_time"])
        return _ok({"symbol": symbol, "interval": interval, "indicators": indicators,
                    "freshness": freshness, "execution_evidence": False})

    def screen_quant_candidates(rules, universe_rows=None):
        _, refused = policy("screen_quant_candidates")
        if refused:
            return refused
        from aq_next.quant_toolkit import screen_candidates

        if universe_rows is None:
            return _error("NO_DATA", "请先取得候选池的指标、基本面或 K 线，再按规则筛选。")
        try:
            return _ok(screen_candidates(universe_rows, rules))
        except (TypeError, ValueError) as exc:
            return _error("INVALID_ARGUMENT", str(exc))

    def run_readonly_factor(factor_name, code, data_context=None, timeout_seconds=10, expected_version=None, *, _preview_only=False):
        _, refused = policy("run_readonly_factor")
        if refused:
            return refused
        from aq_next.execution_card import _sensitive
        from aq_next.quant_toolkit import preview_readonly_factor_script, run_readonly_factor_script

        root = runtime.get("profile_root")
        preview = read_only or _preview_only
        if root is None and not preview:
            return _error("TOOL_UNAVAILABLE", "当前入口没有可归档因子的工作区。")
        if contains_sensitive_home_text(code) or _sensitive(data_context):
            return _error("FACTOR_REJECTED", "因子源码或数据包含敏感内容，请先脱敏。")
        version = {"expected_version": expected_version} if expected_version is not None else {}
        params = dict(factor_name=factor_name, code=code, data_context=data_context or {}, timeout_seconds=timeout_seconds)
        result = (preview_readonly_factor_script(**params) if preview else
                  run_readonly_factor_script(root, **params, **version))
        if not result["ok"]:
            return _error(result["status"], result["error"])
        if not preview and result.get("result_path"):
            result = {**result, "changed": True, "summary": f"因子 {factor_name} 的结果已归档。"}
        return _ok(result)

    def build_execution_card(action="create", *, symbol, **fields):
        _, refused = policy("build_execution_card", action)
        if refused:
            return refused
        from aq_next.ashare_symbol_resolver import AshareSymbolResolver
        from aq_next.execution_card import (
            archive_execution_card, build_execution_card as build_card,
            render_execution_card_markdown, render_weixin_brief,
        )

        if action not in _RESEARCH_ACTIONS["build_execution_card"]:
            return _error("INVALID_ARGUMENT", "执行卡操作支持 preview、create、get_latest。")
        root = runtime.get("profile_root")
        if root is None and action != "preview":
            return _error("TOOL_UNAVAILABLE", "当前入口没有执行卡工作区。")
        try:
            symbol = _symbol(symbol)
            if action == "create":
                resolver = runtime.get("resolver")
                if resolver is None:
                    resolver = AshareSymbolResolver(root, allow_network=False)
                match = resolver.resolve_query(symbol).get("match")
                if not match or match.get("symbol") != symbol:
                    return _error("SANDBOX_SYMBOL_INVALID", "请先核验证券代码。")
            if action == "get_latest":
                path = Path(root) / "workspace" / "symbols" / f"{symbol}_latest_card.json"
                with _WORKSPACE_LOCK:
                    card = _read_workspace_json(path)
                if card is None:
                    return _error("NO_DATA", f"{symbol} 尚无已归档执行卡。")
            else:
                if "direction" not in fields:
                    return _error("INVALID_ARGUMENT", "请提供执行卡方向：BUY、SELL、HOLD 或 WATCH。")
                card = build_card(symbol=symbol, **fields)
            if remote and action == "get_latest":
                card = {key: value for key, value in card.items() if key not in {
                    "account_equity", "available_cash", "risk_budget_pct", "risk_amount", "position_sizing",
                    "suggested_shares", "max_position_pct", "sizing_assumptions",
                }}
            data = {"card": card, "weixin_brief": render_weixin_brief(card, report_hint=action != "preview")}
            if action == "create":
                with _WORKSPACE_LOCK:
                    paths = archive_execution_card(root, card)
                data["artifact_paths"] = {kind: str(path) for kind, path in paths.items()}
            else:
                data["markdown"] = render_execution_card_markdown(card)
        except LocalSandboxError as exc:
            return _error(exc.code, str(exc))
        except (OSError, TypeError, ValueError, InvalidOperation) as exc:
            return _error("TOOL_FAILED", str(exc))
        return _ok(data)

    def manage_dispatch_tasks(action="list", task_id=None, goal=None, symbols=None,
                              kind="deep_research", role_key="researcher"):
        if action == "status":
            action = "get"
        _, refused = policy("manage_dispatch_tasks", action)
        if refused:
            return refused
        if action not in _RESEARCH_ACTIONS["manage_dispatch_tasks"]:
            return _error("INVALID_ARGUMENT", "派发任务操作支持 list、get、roles、submit、cancel。")
        if action == "roles":
            return _ok({"roles": list(v2_research_roles())})
        root = runtime.get("profile_root")
        if root is None:
            return _error("TOOL_UNAVAILABLE", "当前入口没有派发任务工作区。")
        if action in {"get", "cancel"} and not task_id:
            return _error("INVALID_ARGUMENT", "请提供派发任务编号。")
        if action == "submit" and (not isinstance(goal, str) or not goal.strip() or role_key not in ROLE_KEYS):
            return _error("INVALID_ARGUMENT", "请提供派发任务目标和有效角色。")
        if action == "submit" and kind == "team_research" and not symbols:
            return _error("INVALID_ARGUMENT", "多角色研判需要至少一个证券代码。")
        task_id = task_id.upper() if task_id else None

        def project(task):
            if not remote:
                return task
            return {key: task[key] for key in ("task_id", "status", "research_status", "stage", "progress", "symbols")
                    if key in task}

        try:
            lease = runtime.get("profile_lease")
            if action == "list":
                return _ok({"tasks": [project(task) for task in dispatch_snapshot(root, profile_lease=lease)]})
            if action == "get":
                task = dispatch_snapshot(root, task_id, profile_lease=lease)
            elif action == "submit":
                center = shared_dispatch_center(root, profile_lease=lease)
                task = center.submit_task(goal=goal, symbols=[_symbol(symbol) for symbol in symbols or ()],
                                          kind=kind, role_key=role_key, origin_channel=channel,
                                          runner=run_dispatched_research)
            elif action == "cancel":
                task = shared_dispatch_center(root, profile_lease=lease).cancel_task(task_id)
                if task is not None:
                    if not task["changed"]:
                        return _error("INVALID_ARGUMENT", f"未取消 {task_id}：{task['reason']}（{task['status']}）。")
                    return _ok({"task": project(task), "changed": True, "summary": f"取消派发任务：{task['status']}"})
        except (OSError, ValueError) as exc:
            return _error("TOOL_FAILED", str(exc))
        return _ok({"task": project(task)}) if task is not None else _error("NO_DATA", "未找到该派发任务。")

    def run_dispatched_research(task, signal, report_progress):
        from aq_next.agent_task_dispatch import classify_route_mode, research_status_for_result, run_configured_quant_dispatch
        from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn

        if task["symbols"] and (task["kind"] == "team_research" or (
                task["kind"] == "deep_research" and task["role_key"] == "researcher"
                and ((len(task["symbols"]) > 1 and classify_route_mode(task["goal"]) == "dispatched_team") or re.search(
                    r"多角色|联席|多智能体|多代理|团队|深度研究|逐票|multi[- ](?:role|agent)", task["goal"], re.I,
                )))):
            return run_configured_quant_dispatch(
                task, signal, report_progress, sandbox=sandbox_store, team=team_store, runtime=runtime, payload=payload,
            )
        report_progress("research", 20)
        goal = task["goal"]
        if task["symbols"]:
            goal += "\n研判标的：" + "、".join(task["symbols"])
        result = run_configured_sandbox_agent_turn(
            goal, sandbox_store=sandbox_store, team_store=team_store,
            runtime=runtime, payload={**payload, "message": goal, "channel": task["origin_channel"]},
            read_only=True, cancel_event=signal, allow_proposals=False, role_key=task["role_key"],
        )
        if result["status"] != "SUCCESS":
            raise LocalSandboxError(result.get("detail") or "TOOL_FAILED", result["reply"])
        report_progress("research_complete", 90)
        from aq_next.home_conversation import redact_home_data

        return {"reply": result["reply"], "verified_symbols": result.get("verified_symbols", []),
                **{key: redact_home_data(result[key]) for key in ("quant_fallback", "model_failure", "degraded") if key in result},
                "research_status": research_status_for_result(result)}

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
        "manage_strategy_presets": manage_strategy_presets,
        "manage_model_routing": manage_model_routing,
        "compute_quant_indicators": compute_quant_indicators,
        "screen_quant_candidates": screen_quant_candidates,
        "run_readonly_factor": run_readonly_factor,
        "build_execution_card": build_execution_card,
        "manage_dispatch_tasks": manage_dispatch_tasks,
    }
    if not read_only:
        return suite
    # A read-only run cannot even see a write contract, so the model never
    # proposes a mutation that policy would then refuse at call time.
    readable = {name for name in suite if tier_of(name) is ActionTier.READ_ONLY or name in _RESEARCH_ACTIONS}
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
                                             "command_key": f"SANDBOX-PROPOSAL-{proposal_id}"},
                                            trusted_decision_ref=proposal.get("run_id"))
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
    "manage_strategy_presets": "查询、启用或保存用户指定的选股策略方案",
    "manage_model_routing": "查询或修改已配置模型的主力、备选与角色路由",
    "compute_quant_indicators": "用终端或已提供的 K 线计算均线、MACD、RSI、ATR，返回行情新鲜度",
    "screen_quant_candidates": "按均线、量比、RSI、估值等规则筛选有证据的候选池",
    "run_readonly_factor": "用 compute(data) 计算只读因子并在本地归档结果",
    "build_execution_card": "预览、归档或读取最新模拟执行卡；创建和预览需要方向",
    "manage_dispatch_tasks": "列出角色或派发任务、查询进度、提交只读研判或取消任务",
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
    numeric = {"type": "number"}
    record = {"type": "object", "properties": {}, "additionalProperties": True}

    def choice(*values):
        return {"type": "string", "enum": values}

    def array(items, maximum):
        return {"type": "array", "items": items, "maxItems": maximum}

    bars = array({**record, "required": ["high", "low", "close", "volume"], "properties": {
        **dict.fromkeys(("time", "date"), text),
        **dict.fromkeys(("high", "low", "close", "volume"), {"anyOf": [numeric, text]}),
    }}, 240)
    screening_rules = {"type": "object", "additionalProperties": False, "properties": {
        "exclude_st": boolean, "ma_alignment": choice("BULLISH", "BEARISH", "MIXED"),
        "sector_in": array(text, 20), "required_signals": array(text, 10),
        "top_n": {**integer, "maximum": 50},
        **dict.fromkeys(("min_volume_ratio", "max_volume_ratio", "rsi_min", "rsi_max", "pe_max",
                         "min_main_net_inflow", "min_market_cap", "max_market_cap"), numeric),
    }}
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
        "manage_strategy_presets": ({"action": choice("list", "use", "save"), "name": text, "prompt": text}, ()),
        "manage_model_routing": ({"action": choice("get", "set"), "mode": choice("single", "per_role"),
                                  "primary_model": text, "role": choice(*ROLE_KEYS), "role_model": text,
                                  "fallback_models": array(text, 10)}, ()),
        "compute_quant_indicators": ({"symbol": symbol,
                                      "interval": choice("1d", "1w", "1mo", "1m", "5m", "15m", "30m", "60m"),
                                      "limit": {**integer, "maximum": 240}, "bars": bars}, ("symbol",)),
        "screen_quant_candidates": ({"rules": screening_rules, "universe_rows": array({**record, "properties": {
            "symbol": symbol, "bars": bars, "source": text, "as_of": text, "sector": text, "is_st": boolean,
        }}, 200)}, ("rules",)),
        "run_readonly_factor": ({"factor_name": {**text, "maxLength": 64}, "code": {**text, "maxLength": 8000},
                                 "data_context": record, "timeout_seconds": {**number, "maximum": 10},
                                 "expected_version": {**text, "pattern": "^[0-9a-f]{64}$"}},
                                ("factor_name", "code")),
        "build_execution_card": ({"action": choice(*_RESEARCH_ACTIONS["build_execution_card"]), "symbol": symbol,
                                  "direction": choice("BUY", "SELL", "HOLD", "WATCH"),
                                  "trigger_zone": {"anyOf": [text, array(number, 2)]},
                                  **dict.fromkeys(("trigger_price", "stop_loss_price", "trailing_take_profit_pct",
                                                   "account_equity", "available_cash", "risk_budget_pct"), numeric),
                                  "suggested_shares": {**integer, "minimum": 0},
                                  **dict.fromkeys(("name", "rationale", "source", "observed_at"), text),
                                  **dict.fromkeys(("counter_evidence", "invalidation_conditions", "data_sources"),
                                                  array(text, 20)),
                                  "role_views": {"anyOf": [record, array(text, 20)]},
                                  "technical_snapshot": record, "freshness": record}, ("symbol",)),
        "manage_dispatch_tasks": ({"action": choice(*_RESEARCH_ACTIONS["manage_dispatch_tasks"]),
                                    "task_id": {**text, "pattern": r"^DISP-[A-Za-z0-9]+$"},
                                    "goal": text, "symbols": array(symbol, 20), "kind": text,
                                    "role_key": choice(*ROLE_KEYS)}, ()),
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
        "max_single_order_amount": {"type": "number", "minimum": 500, "maximum": 50000000},
        "max_position_pct": {**percent(), "minimum": 5},
        "stop_loss_pct": {"type": "number", "minimum": 1, "maximum": 50},
        "take_profit_pct": {"type": "number", "minimum": 1, "maximum": 200},
        "max_daily_auto_trades": {"type": "integer", "minimum": 1, "maximum": 50},
        "min_confidence": {"type": "number", "minimum": 0.1, "maximum": 0.99},
        "drawdown_circuit_pct": {**percent(), "maximum": 50},
        "trading_hours_only": {"type": "boolean"},
        "direct_stop_take_exit": {"type": "boolean"},
        "eod_review_enabled": {"type": "boolean"},
    }


def number_or_none():
    return {"type": "number", "exclusiveMinimum": 0}


def percent():
    return {"type": "number", "minimum": 0, "maximum": 100}
