"""Reversible chat mutations across the sandbox team and chart watchlist."""
from __future__ import annotations

import secrets

from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.sandbox_multi_agent import _now_iso


def action_reply(receipt, *, followups=None):
    return {
        "receipt_id": None, "undoable": False,
        "summary": "当前设置已符合要求。", **(receipt or {}),
        "followups": followups or [], "kind": "ACTION_RECEIPT", "action_kind": (receipt or {}).get("kind"),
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


def change_config(team_store, patch):
    top_keys = {k: patch[k] for k in ("strategy_style", "custom_guidance") if k in patch}
    ap_patch = {k: v for k, v in patch.items() if k not in top_keys}
    with team_store._lock:
        before_status = team_store.status()
        before_ap = before_status["autopilot"]
        update_body = {**top_keys, **({"autopilot": ap_patch} if ap_patch else {})}
        state = team_store.update_config(update_body)
        changes = {key: {"before": before_ap[key], "after": state["autopilot"][key]}
                   for key in ap_patch if before_ap[key] != state["autopilot"][key]}
        if "poll_interval_minutes" in ap_patch and before_ap["poll_interval_seconds"] != state["autopilot"]["poll_interval_seconds"]:
            changes["poll_interval_seconds"] = {"before": before_ap["poll_interval_seconds"],
                                               "after": state["autopilot"]["poll_interval_seconds"]}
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
        reply = action_reply(receipt, followups=followups)
        if action == "add":
            reply["watchlist_focus_symbols"] = added or symbols
        return reply


def undo_sandbox_action(team_store, receipt_id, *, sync_display_watchlist=None, confirmed=False):
    with team_store._lock:
        prior = team_store._load_unlocked()
        receipt = next((r for r in prior["action_receipts"] if r["receipt_id"] == receipt_id), {})
        snapshot = receipt.get("undo_snapshot", {})
        config = snapshot.get("config", {})
        top_config = snapshot.get("top_config", {})
        conflict = any(prior["autopilot"][k] != v["after"] for k, v in config.items())
        conflict = conflict or any(prior.get(k) != v["after"] for k, v in top_config.items())
        if receipt.get("undoable") and conflict:
            raise LocalSandboxError("SANDBOX_ACTION_UNDO_CONFLICT", "配置已变化，请核对当前值。")
        if receipt.get("undoable") and config.get("execution_mode", {}).get("before") == "FULL_AUTO" and not confirmed:
            return {"kind": "ACTION_CONFIRM", "action": "undo_full_auto", "receipt_id": receipt_id,
                    "summary": "撤销这次切换会重新开启沙盒全自动交易，请确认。"}
        result = team_store.undo_action_receipt(receipt_id)
        if config or top_config:
            restore_body = {
                **{k: v["before"] for k, v in top_config.items()},
                **({"autopilot": {k: v["before"] for k, v in config.items()}} if config else {}),
            }
            team_store.update_config(restore_body)
        if sync_display_watchlist and snapshot.get("display"):
            try:
                sync_display_watchlist({s: v["before"] for s, v in snapshot["display"].items()})
            except Exception:
                team_store._save_unlocked(prior)
                raise
        return result
