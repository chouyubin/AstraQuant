"""Reversible chat mutations across the sandbox team and chart watchlist."""
from __future__ import annotations

import secrets

from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.sandbox_multi_agent import _now_iso


def action_reply(receipt, *, followups=None, targets=None, action=None):
    from aq_next.sandbox_dispatch_actions import order_status_text

    receipt = receipt or {}
    order = receipt.get("order") or {}
    fills = receipt.get("fills") or ()
    fill = fills[-1] if fills else {}
    evidence = fill.get("execution_quote") or {}
    business_ref = order.get("order_id") or receipt.get("receipt_id")
    source = evidence.get("source") or order.get("quote_source")
    observed_at = evidence.get("as_of") or receipt.get("quote_time")
    batch = receipt.get("per_symbol_results") or ()
    items = ([{"symbol": row["symbol"], "name": row.get("name") or row["symbol"]} for row in batch]
             if batch else targets if targets is not None else receipt.get("targets"))
    if items is None:
        items = [{"symbol": symbol, "name": order.get("name") or symbol}
                 for symbol in receipt.get("symbols") or ([order["symbol"]] if order else ())]
    status = receipt.get("status")
    next_steps = receipt.get("next_steps", followups or [])
    summary = receipt.get("summary", "当前设置已符合要求。")
    if order.get("order_id") and receipt.get("summary") is None:
        target = next(item for item in items if item["symbol"] == order["symbol"])
        side = "买入" if order["side"] == "BUY" else "卖出"
        when = f"（{observed_at[:16].replace('T', ' ')}）" if observed_at else ""
        source_name = {"USER_LIMIT_PRICE": "你填写的限价", "LOCAL_RETAINED_DAILY": "本地日线记录"}.get(source, source)
        reference = f"价格来源 {source_name}{when}" if source_name else "价格来源待核对"
        terms = [f"沙盒委托 {business_ref}", f"{target['name']}（{target['symbol']}）",
                 f"{side} {order['quantity']} 股", f"限价 ¥{order['limit_price']}"]
        if order.get("fill_price"):
            terms.append(f"成交价 ¥{order['fill_price']}")
        terms.extend([reference, order_status_text(order, status)])
        if fills:
            terms.append("成交编号 " + "、".join(row["fill_id"] for row in fills))
        next_steps = ["刚才那笔成交了吗"]
        summary = " · ".join(terms) + "\n可回复「刚才那笔成交了吗」查看最新结果。"
    changed_symbols = receipt.get("symbols")
    item_status = ([{**item, "status": row.get("status"), "reason_code": row.get("reason"),
                     "business_receipt_ref": row.get("order_id")} for item, row in zip(items, batch)]
                   if batch else [{**item, "status": status or (
                       "COMPLETED" if business_ref and (changed_symbols is None or item["symbol"] in changed_symbols)
                       else "UNCHANGED")} for item in items])
    return {
        "receipt_id": None, "undoable": False, **receipt, "summary": summary,
        "followups": followups or [], "kind": "ACTION_RECEIPT", "action_kind": receipt.get("kind"),
        "action": action or receipt.get("action") or receipt.get("kind"),
        "targets": items,
        "per_item_status": receipt.get("per_item_status", item_status),
        "quote_source": receipt.get("quote_source") or source, "quote_time": observed_at,
        "business_receipt_ref": receipt.get("business_receipt_ref") or business_ref,
        "reason_code": receipt.get("reason_code") or receipt.get("code") or order.get("pending_reason"),
        "next_steps": next_steps,
    }


def _new_receipt(state, kind, summary, symbols=()):
    receipt = {
        "receipt_id": f"ACTR-{secrets.token_hex(6)}", "created_at": _now_iso(),
        "kind": kind, "title": summary, "summary": summary, "symbols": list(symbols),
        "undoable": True, "undone_at": None, "undo_snapshot": {},
    }
    state["action_receipts"].append(receipt)
    del state["action_receipts"][:-20]
    return receipt


def change_config(team_store, patch, *, confirmed=False):
    from aq_next.sandbox_action_policy import requires_config_confirmation

    top_keys = {k: patch[k] for k in ("strategy_style", "custom_guidance") if k in patch}
    ap_patch = {k: v for k, v in patch.items() if k not in top_keys}
    with team_store._lock:
        state = team_store._load_unlocked()
        before_status = state.copy()
        before_ap = state["autopilot"].copy()
        update_body = {**top_keys, **({"autopilot": ap_patch} if ap_patch else {})}
        team_store._apply_config_unlocked(state, update_body)
        applied = {key: state["autopilot"][key] for key in ap_patch}
        if not confirmed and requires_config_confirmation(applied, before_ap):
            return {"kind": "ACTION_CONFIRM", "action": "update_config", "autopilot": applied,
                    "requires_explicit_confirmation": True,
                    "summary": "请在桌面模拟设置中核对并确认：" + "，".join(f"{key}={value}" for key, value in applied.items())}
        tracked = set(ap_patch)
        if tracked.intersection({"poll_interval_minutes", "poll_interval_seconds"}):
            tracked.update({"poll_interval_minutes", "poll_interval_seconds"})
        changes = {key: {"before": before_ap[key], "after": state["autopilot"][key]}
                   for key in sorted(tracked) if before_ap[key] != state["autopilot"][key]}
        top_changes = {key: {"before": before_status.get(key), "after": state.get(key)}
                       for key in top_keys if before_status.get(key) != state.get(key)}
        if not changes and not top_changes:
            return action_reply(None)
        labels = {"enabled": "自动盯盘", "poll_interval_minutes": "巡检间隔（分钟）", "poll_interval_seconds": "巡检间隔（秒）",
                  "max_position_pct": "单票仓位上限（%）", "stop_loss_pct": "止损（%）",
                  "take_profit_pct": "止盈（%）", "drawdown_circuit_pct": "回撤熔断（%）",
                  "max_single_order_amount": "单笔限额", "price_alert_pct": "异动阈值（%）",
                  "execution_mode": "执行模式", "trading_hours_only": "A股交易时段门禁",
                  "direct_stop_take_exit": "硬止损/止盈直出", "eod_review_enabled": "盘后自动复盘",
                  "strategy_style": "策略风格", "custom_guidance": "自定义交易纪律"}
        from aq_next.sandbox_dispatch_actions import sandbox_label
        parts = [f"{labels.get(key, key)} → {sandbox_label(change['after'])}" for key, change in {**changes, **top_changes}.items()]
        summary = "，".join(parts)
        receipt = _new_receipt(state, "CONFIG_UPDATED", summary)
        if changes:
            receipt["undo_snapshot"]["config"] = changes
        if top_changes:
            receipt["undo_snapshot"]["top_config"] = top_changes
        team_store._save_unlocked(state)
        return action_reply(team_store._public_receipt(receipt))


def change_watchlist(team_store, action, items, *, sync_display_watchlist=None, **flags):
    symbols = [item["symbol"] for item in items]
    with team_store._lock:
        before = team_store._load_unlocked()
        if action == "add":
            enriched = [{**item, **flags} for item in items] if flags else items
            result = team_store.add_watchlist_items(enriched)
        elif action == "remove":
            result = team_store.remove_watchlist_items(symbols)
        elif action == "toggle" and len(items) >= 1 and flags:
            if len(items) == 1:
                symbol = symbols[0]
                if symbol in before["watchlist_items"]:
                    result = team_store.update_watchlist_item(symbol, record_receipt=True, **flags)
                else:
                    result = team_store.add_watchlist_items([{**items[0], **flags}])
            else:
                # Multi-stock atomic toggle with a single undoable receipt
                state = team_store._load_unlocked()
                prior_items = {}
                changed_syms = []
                for item in items:
                    sym = item["symbol"]
                    if sym in state["watchlist_items"]:
                        prior_items[sym] = dict(state["watchlist_items"][sym])
                        cur = state["watchlist_items"][sym]
                        row_changed = False
                        for fk, fv in flags.items():
                            if fk in {"monitor_enabled", "auto_trade_enabled"} and cur.get(fk) != bool(fv):
                                cur[fk] = bool(fv)
                                row_changed = True
                        if row_changed:
                            changed_syms.append(sym)
                    else:
                        prior_items[sym] = None
                        state["watchlist_items"][sym] = {
                            "symbol": sym,
                            "name": item.get("name") or sym,
                            "added_at": _now_iso(),
                            "monitor_enabled": bool(flags.get("monitor_enabled", True)),
                            "auto_trade_enabled": bool(flags.get("auto_trade_enabled", True)),
                            "note": "",
                        }
                        changed_syms.append(sym)
                if changed_syms:
                    state["autopilot"]["watchlist"] = [
                        s for s, row in state["watchlist_items"].items() if row.get("monitor_enabled", True)
                    ]
                    flag_desc = "、".join(
                        ("自动盯盘" if k == "monitor_enabled" else "自动交易") + ("开启" if v else "关闭")
                        for k, v in flags.items()
                    )
                    summary = f"已批量调整 {len(changed_syms)} 只标的（{'、'.join(changed_syms[:5])}{'等' if len(changed_syms) > 5 else ''}）：{flag_desc}"
                    rec = _new_receipt(state, "WATCHLIST_UPDATED", summary, changed_syms)
                    rec["undo_snapshot"] = {
                        "watchlist_items": {s: {"before": prior_items[s], "after": state["watchlist_items"][s]} for s in changed_syms},
                        "autopilot": {"watchlist": list(before["autopilot"]["watchlist"])},
                    }
                    state["version"] = int(state.get("version", 1)) + 1
                    team_store._append_activity_unlocked(state, "WATCHLIST_UPDATED", summary)
                    team_store._save_unlocked(state)
                    result = {"receipt": team_store._public_receipt(rec), "added": []}
                else:
                    result = {"receipt": None, "added": []}
        else:
            raise LocalSandboxError("SANDBOX_WATCHLIST_ACTION_INVALID", "请指定添加、移除或单票开关。")

        receipt = result["receipt"]
        if sync_display_watchlist:
            desired = {s: action != "remove" for s in symbols if s.endswith((".SH", ".SZ"))}
            try:
                display_changes = sync_display_watchlist(desired)
            except Exception:
                if receipt:
                    team_store._save_unlocked(before)
                raise
            if display_changes:
                state = team_store._load_unlocked()
                stored = (state["action_receipts"][-1] if receipt else
                          _new_receipt(state, "DISPLAY_UPDATED", "更新图表自选：" + "、".join(display_changes), display_changes))
                stored["undo_snapshot"]["display"] = display_changes
                team_store._save_unlocked(state)
                receipt = team_store._public_receipt(stored)
        added = [row["symbol"] for row in result.get("added", [])]
        followups = [{"action": "draft_strategies", "symbols": added,
                      "label": f"一键召集团队为这 {len(added)} 只股票制定策略"}] if action == "add" and added else []
        reply = action_reply(receipt, followups=followups, action=action, targets=[
            {"symbol": item["symbol"], "name": item.get("name") or item["symbol"]} for item in items
        ])
        if action == "add":
            reply["watchlist_focus_symbols"] = added or symbols
        return reply


def undo_sandbox_action(team_store, receipt_id, *, sync_display_watchlist=None, confirmed=False):
    with team_store._lock:
        prior = team_store._load_unlocked()
        receipt = next((r for r in prior["action_receipts"] if r["receipt_id"] == receipt_id), {})
        snapshot = receipt.get("undo_snapshot", {})
        result = team_store.undo_action_receipt(receipt_id, confirmed=confirmed)
        if sync_display_watchlist and snapshot.get("display"):
            try:
                sync_display_watchlist({s: v["before"] for s, v in snapshot["display"].items()})
            except Exception:
                team_store._save_unlocked(prior)
                raise
        return result
