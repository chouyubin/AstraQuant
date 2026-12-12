"""Single-recipient, profile-local bridge to the personal simulation sandbox."""
from __future__ import annotations

import csv
from datetime import datetime
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import secrets
import subprocess
import threading
import time

from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.providers.secret_store import atomic_write
from aq_next.sandbox_action_policy import advisor_research_request
from aq_next.sandbox_dispatch_actions import order_status_text as _order_status_text
from aq_next.sandbox_intraday_alerts import DEFAULT_COOLDOWN_SECONDS as ALERT_COOLDOWN_SECONDS
from aq_next.sandbox_scheduled_tasks import (
    _BARE_RUN, acknowledge_scheduled_delivery, manage_scheduled_tasks, message_parts as _message_parts,
    parse_compound_research_and_schedule, parse_scheduled_task_command, record_scheduled_fallback_delivery,
    register_scheduled_reply, resume_scheduled_delivery_fallbacks, scheduled_delivery_parts,
)

_LOG = logging.getLogger(__name__)

QR_MANAGEMENT = {"qr-start", "qr-status", "qr-verify", "qr-cancel"}
MANAGEMENT = {"status", "enable", "disable", "test-notification"} | QR_MANAGEMENT
BRIDGE = {"message", "poll", "ack"}
PAIRING_SECONDS = 600
CONFIRM_SECONDS = 600
DELIVERY_RETRY_SECONDS = 900
MAX_PENDING_ORDERS = 100
MAX_RETAINED_EXPIRED_ORDERS = 100
MAX_RETAINED_RECEIPTS = 100
_CODE_COMMAND = re.compile(r"(确认|批准|忽略|撤单确认|取消|拦截)\s+([0-9]{4,6}|WX-[A-Fa-f0-9]{16})")
# Confirmation cards this channel can carry all the way to execution.
_WEIXIN_CONFIRMABLE = frozenset({"clear_watchlist", "adjust_cash", "corporate_action",
                                 "sandbox_reset", "scheduled_task_confirm"})
# Bare words are a user requirement: one open item must confirm without a code.
# Only unambiguous imperatives auto-bind; conversational "好 / 可以" must not
# execute an order by itself.
_BARE_CONFIRM = re.compile(r"(?:确认|确定|同意|批准|执行|确认执行|照此执行)[。！!，,\s]*")
_BARE_CANCEL = re.compile(r"取消|忽略|不确认|放弃|算了|不用了|撤回|不要了")
_BARE_INTERCEPT = re.compile(r"拦截|拦住|别执行|取消执行|停止执行|撤回执行|不下单了|不执行")
_ORDER_SHORTCUTS = {
    **dict.fromkeys(("买吧", "就按这个买", "下单吧", "买它"), ("确认", "BUY")),
    **dict.fromkeys(("卖吧", "就按这个卖"), ("确认", "SELL")),
    **dict.fromkeys(("不买了", "别买了"), ("取消", "BUY")),
    **dict.fromkeys(("不卖了", "别卖了"), ("取消", "SELL")),
}
_POLITE_ANSWER = frozenset({"好的", "好", "行", "可以", "收到", "嗯", "ok"})
_DISMISS_CANCEL_ORDER = re.compile(r"先不撤了|不撤了|取消撤单|算了[，,\s]*不撤了")
_APPROVE_CANCEL = re.compile(r"(?:继续撤单|同意撤单|确认撤单)[。！!，,\s]*")
# "确认 1" / "取消 1" picks from the enumeration we just printed.
_ORDINAL_COMMAND = re.compile(r"(确认|批准|忽略|撤单确认|取消|拦截)\s*(?:[Mm](\d+)-)?(\d{1,2})[。！!]?")


_MOBILE_NOISE = re.compile(r"^\s*(?:#{1,6}\s*$|\|?\s*:?-{3,}:?\s*\|?(?:\s*\|?\s*:?-{3,}:?\s*\|?)*\s*$|---{3,}\s*$)")
_TABLE_PIPE = re.compile(r"^\s*\|(.+?)\|\s*$")


def _mobile_text(text):
    """Strip Markdown furniture for a phone screen but keep every number.

    Tables become 「a · b · c」 lines, ``###``/``---`` decoration disappears and
    every other character — codes, prices, ¥, receipts — is left untouched.
    """
    lines = []
    for raw in str(text or "").splitlines():
        line = raw.rstrip()
        if not line.strip() or _MOBILE_NOISE.match(line):
            continue
        stripped = line.strip()
        if stripped.startswith("#"):
            line = stripped.lstrip("#").strip()
        elif _TABLE_PIPE.match(stripped):
            cells = [cell.strip() for cell in _TABLE_PIPE.match(stripped)[1].split("|")]
            cells = [cell for cell in cells if not re.fullmatch(r":?-{3,}:?", cell)]
            line = " · ".join(cell for cell in cells if cell)
            if not line:
                continue
        lines.append(line)
    return "\n".join(lines) if lines else str(text or "").strip()


def _update_focus(state, focus, round_seq):
    for field, value in focus.items():
        rounds = state.setdefault("focus_rounds", {})
        if round_seq >= rounds.get(field, 0):
            state[field] = value
            rounds[field] = round_seq


def _queue_text(state, delivery_id, text, *, fallback_key=None, report_refs=None, start=1):
    for number, part in enumerate(_message_parts(text), start):
        part_id = delivery_id if number == 1 else f"{delivery_id}-{number}"
        state["deliveries"].setdefault(part_id, {
            "id": part_id, **state["binding"], "text": part,
            "message_group": delivery_id, "part_number": number,
            **({"fallback_key": fallback_key} if fallback_key else {}),
            **({"report_delivery_id": delivery_id, "report_refs": report_refs} if report_refs else {}),
        })


def _ready_deliveries(deliveries, inactive=(), *, async_only=False):
    first = {}
    for row in deliveries.values():
        if "message_group" in row:
            group = row["message_group"]
            first[group] = min(first.get(group, row["part_number"]), row["part_number"])
    now = time.time()
    return [{key: row[key] for key in ("id", "account_id", "sender_id", "text") if key in row}
            for row in deliveries.values() if row["id"] not in inactive and row.get("retry_at", 0) <= now
            and (not async_only or row["id"].startswith("ASYNC-"))
            and ("message_group" not in row or row["part_number"] == first[row["message_group"]])][:20]


def _research_reply_text(result):
    summary = result["summary"]
    run = result.get("run") or {}
    if result.get("kind") == "TEAM":
        decision = run.get("decision") or {}
        narrative = decision.get("narrative")
        if decision.get("structured_parsed") is False:
            from aq_next.sandbox_multi_agent import _SYNTH_UNSTRUCTURED_NOTICE

            return _SYNTH_UNSTRUCTURED_NOTICE
        if narrative and narrative not in summary:
            return narrative + "\n\n" + summary
    elif result.get("kind") == "PORTFOLIO":
        if run.get("synth_failed"):
            from aq_next.sandbox_multi_agent import _SYNTH_UNSTRUCTURED_NOTICE

            return _SYNTH_UNSTRUCTURED_NOTICE
        reports = [
            f"{stock['symbol']}\n{narrative}" for stock in run.get("stocks") or ()
            if (stock.get("decision") or {}).get("structured_parsed") is not False
            and (narrative := (stock.get("decision") or {}).get("narrative")) and narrative not in summary
        ]
        return "\n\n".join([summary, *reports])
    return summary


def _alert_key(row):
    summary = row["summary"]
    if row["kind"] == "intraday_pct":
        direction = re.search(r"盘中([涨跌])\s+\d", summary)
    elif row["kind"] == "price_range":
        direction = re.search(r"已(跌破|突破)\s+¥", summary)
    elif row["kind"] == "stop_take_hit":
        direction = re.search(r"已触及(止损|止盈)价", summary)
    else:
        direction = None
    value = direction[1] if direction else row["kind"]
    return row["symbol"] + ":" + {"跌破": "跌", "突破": "涨"}.get(value, value)


def _bare_candidates(orders, now):
    """Open items a bare 确认/取消 may act on, newest first.

    Expired, invalidated and already-executed entries are excluded so a bare
    word can never re-fire a completed order.
    """
    rows = []
    for code, order in reversed(list(orders.items())):
        if order.get("invalidated"):
            continue
        if order.get("receipt"):
            continue
        if order["expires_at"] <= now and not order.get("order_id"):
            continue
        action = order.get("action", "order")
        label = {
            "proposal": "待审提案",
            "cancel_orders": "待撤委托",
            "cooldown_cancel": "冷静期待执行任务",
            "scheduled_task_confirm": "待确认定时任务",
            "clear_watchlist": "待确认清空自选",
            "adjust_cash": "待确认调整模拟资金",
            "corporate_action": "待确认登记分红送转",
            "sandbox_reset": "待确认重置模拟账户",
        }.get(action, "待确认模拟委托")
        payload = order.get("payload") or {}
        detail = (f"{order.get('name') or payload['symbol']} "
                  f"{'买入' if payload['side'] == 'BUY' else '卖出'} {payload['quantity']} 股，限价 ¥{payload['limit_price']}"
                  if action == "order" else "、".join(order.get("order_ids") or ()))
        rows.append({"code": code, "action": action, "label": label, "detail": detail,
                     "summary": order.get("summary") or ""})
    return rows


def _new_code(orders):
    while True:
        code = f"{secrets.randbelow(1_000_000):06d}"
        if code not in orders:
            return code


def _proposal_notice(state, event):
    now = time.time()
    orders = state["orders"]
    proposal_id = event["proposal_id"]
    existing = next((code for code, row in orders.items() if row.get("proposal_id") == proposal_id
                     and row["expires_at"] > now and "receipt" not in row), None)
    code = existing or _new_code(orders)
    if not existing:
        _prune_order_cache(orders, now)
        orders[code] = {"action": "proposal", "proposal_id": proposal_id, "expires_at": now + CONFIRM_SECONDS,
                        "summary": event["text"]}
    return f"{event['text']}\n10 分钟内可直接回复「确认」批准（或回复：批准 {code} 或 忽略 {code}）"


def _cooldown_notice(state, event):
    now = time.time()
    deadline = event["expires_at"]
    expires = datetime.fromisoformat(deadline).timestamp()
    summary = event["text"].replace("回复「拦截」或「别买了」", "回复「拦截」")
    if expires <= now:
        return f"{summary}\n拦截时限已过，请查看本次模拟执行结果。"
    orders = state["orders"]
    cooldown_id = event["cooldown_id"]
    code = next((key for key, row in orders.items() if row.get("cooldown_id") == cooldown_id), None)
    side = event.get("side") or (event.get("order") or {}).get("side")
    if code is None:
        _prune_order_cache(orders, now)
        code = _new_code(orders)
        orders[code] = {
            "action": "cooldown_cancel", "cooldown_id": cooldown_id, "task_id": event["task_id"],
            "expires_at": expires, "business_expires_at": deadline, "summary": summary,
            "side": side,
        }
    elif side:
        orders[code]["side"] = side
    if deadline[11:19] not in summary:
        summary += f"\n截止 {deadline[11:19]}（北京时间）。"
    if "回复「拦截」" not in summary:
        summary += "\n回复「拦截」，本次即不提交。"
    return f"{summary}也可回复「拦截 {code}」。"


class PersonalWeixinError(ValueError):
    def __init__(self, code, status=400):
        super().__init__(code)
        self.code = code
        self.status = status


class _WeixinReplyAborted(Exception):
    """The message claim could not be verified after releasing the bridge lock."""


def _digest(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=True).encode()).hexdigest()


def _reply(text):
    return {"text": text}


def _identifier(value):
    return isinstance(value, str) and 0 < len(value) <= 256 and all(c.isprintable() for c in value)


def _prune_order_cache(orders, now):
    expired = sorted(
        ((code, order) for code, order in orders.items()
         if "receipt" not in order and order["expires_at"] <= now),
        key=lambda row: row[1]["expires_at"], reverse=True,
    )
    receipts = sorted(
        ((code, order) for code, order in orders.items() if "receipt" in order),
        key=lambda row: row[1]["expires_at"], reverse=True,
    )
    for code, _ in expired[MAX_RETAINED_EXPIRED_ORDERS:]:
        orders.pop(code, None)
    for code, _ in receipts[MAX_RETAINED_RECEIPTS:]:
        orders.pop(code, None)


def _confirmation_projection(orders, now):
    pending = []
    for code, order in orders.items():
        if order.get("action") or order.get("invalidated") or (order["expires_at"] <= now and not order.get("order_id")):
            continue
        payload = order["payload"]
        pending.append({
            "id": code, "card_key": order["command"],
            "status": str(order.get("order_status") or "draft").lower(),
            **{key: payload[key] for key in ("symbol", "side", "quantity", "limit_price") if key in payload},
            **({"order_id": order["order_id"]} if order.get("order_id") else {}),
        })
    return pending


def _actual_net_proceeds(receipt):
    notional, fees = receipt.get("filled_notional"), receipt.get("filled_fees")
    net = (
        Decimal(str(notional)) - Decimal(str(fees)) if notional is not None and fees is not None
        else sum((Decimal(str(fill["notional"])) - Decimal(str(fill["fees"]["total"]))
                  for fill in receipt.get("fills") or ()), Decimal("0"))
    )
    if not net.is_finite() or net <= 0:
        raise InvalidOperation
    return format(net.quantize(Decimal("0.01")), "f")


def _apply_confirmation_correction(orders, previous, result, now):
    updates = result.get("pending_confirmations")
    if not isinstance(updates, list):
        return "", False
    updated = {item["id"]: item for item in updates}
    replacements = []
    stale = set()
    for item in previous:
        if item["status"] != "draft":
            continue
        code = item["id"]
        terms = updated.get(code)
        edits = {key: terms[key] for key in ("quantity", "limit_price")
                 if terms is not None and key in terms and str(terms[key]) != str(item.get(key))}
        if terms is not None and not edits:
            continue
        order = orders.get(code)
        if order is None or order.get("receipt") or order.get("invalidated") or order["expires_at"] <= now:
            stale.add(item["card_key"])
            continue
        if edits:
            replacement = _new_code(orders)
            orders[replacement] = {**order, "payload": {**order["payload"], **edits},
                                   "expires_at": now + CONFIRM_SECONDS}
            replacements.append(replacement)
        order.update(invalidated=True, expires_at=now)
    lines = []
    if stale:
        lines.append("原委托草稿已过期或已变更，这次更正未应用。请核对最新委托。")
        current = [row["id"] for row in _confirmation_projection(orders, now)
                   if row["card_key"] in stale and row["status"] == "draft"]
        if not current:
            lines.append("原请求没有有效确认卡，需要下单时请重新说明股票、股数和限价。")
        replacements.extend(current)
    for code in dict.fromkeys(replacements):
        order = orders[code]
        payload = order["payload"]
        lines.append(
            f"模拟委托 · {order.get('name', '')} {payload['symbol']} · {'买入' if payload['side'] == 'BUY' else '卖出'} · "
            f"{payload['quantity']} 股 · 限价 ¥{payload['limit_price']}/股\n回复：确认 {code}",
        )
    return ("\n" + "\n".join(lines) if lines else ""), bool(stale)


def _protect_directory(directory):
    directory.mkdir(mode=0o700, exist_ok=True)
    if os.name != "nt":
        directory.chmod(0o700)
        return
    # The connector runs as the same Windows user. Restrict inherited access
    # before atomic_write creates any plaintext temporary credential file.
    import ctypes
    from ctypes import wintypes

    system32 = Path(os.environ["SystemRoot"]) / "System32"
    try:
        whoami = subprocess.run(
            [str(system32 / "whoami.exe"), "/user", "/fo", "csv", "/nh"],
            capture_output=True, text=True, errors="replace", check=False,
            creationflags=subprocess.CREATE_NO_WINDOW, timeout=5,
        )
    except subprocess.SubprocessError as exc:
        raise PersonalWeixinError("PERSONAL_WEIXIN_FILE_PROTECTION_FAILED", 503) from exc
    row = next(csv.reader(whoami.stdout.splitlines()), [])
    sid = row[1] if len(row) == 2 else ""
    if whoami.returncode or not re.fullmatch(r"S-1-(?:\d+-)*\d+", sid):
        raise PersonalWeixinError("PERSONAL_WEIXIN_FILE_PROTECTION_FAILED", 503)
    advapi = ctypes.WinDLL("advapi32", use_last_error=True)
    convert = advapi.ConvertStringSecurityDescriptorToSecurityDescriptorW
    convert.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p), ctypes.c_void_p]
    set_security = advapi.SetFileSecurityW
    set_security.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, ctypes.c_void_p]
    free = ctypes.WinDLL("kernel32").LocalFree
    free.argtypes = [ctypes.c_void_p]
    free.restype = ctypes.c_void_p
    descriptor = ctypes.c_void_p()
    if not convert(f"D:P(A;OICI;FA;;;{sid})(A;OICI;FA;;;SY)", 1, ctypes.byref(descriptor), None):
        raise PersonalWeixinError("PERSONAL_WEIXIN_FILE_PROTECTION_FAILED", 503)
    try:
        if not set_security(str(directory), 0x80000004, descriptor):
            raise PersonalWeixinError("PERSONAL_WEIXIN_FILE_PROTECTION_FAILED", 503)
    finally:
        free(descriptor)


class PersonalWeixin:
    def __init__(self, profile_root, lease, *, async_timeout: float | None = 1.0):
        self._profile_root = Path(profile_root)
        self._lease = lease
        self._lock = threading.RLock()
        self._reply_ready = threading.Condition(self._lock)
        self._qr_lock = threading.Lock()
        self._qr_login = None
        self._qr_account = None
        self._runtime = None
        self._gateway = None
        self._qr_pairing_code = None
        self._retiring_workers = []
        self._state_path = profile_root / "personal-weixin" / "state.json"
        self.connection_file = self._state_path.with_name("connection.json")
        self._base_url = None
        self._delivery_account = None
        self._protected = False
        self._async_timeout = async_timeout

    def _read(self):
        with self._lease.store_path_scope(self._state_path):
            try:
                state = json.loads(self._state_path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                return {"enabled": False}
        if not isinstance(state, dict) or state.get("schema") != "AQN-PERSONAL-WEIXIN/1":
            raise PersonalWeixinError("PERSONAL_WEIXIN_STORE_UNAVAILABLE", 503)
        return state

    def _read_claimed_state(self, command, binding, claim_id):
        try:
            state = self._read()
        except (OSError, ValueError) as exc:
            _LOG.warning("Weixin message state reload failed (%s)", type(exc).__name__)
            raise _WeixinReplyAborted("暂时无法核对微信会话，请稍后查看处理结果。") from exc
        if (not state.get("enabled") or not binding or state.get("binding") != binding
                or state.get("messages", {}).get(command, {}).get("claim_id") != claim_id):
            raise _WeixinReplyAborted("微信绑定已变更，请在当前绑定会话中查看结果。")
        return state

    def _write(self, path, value):
        atomic_write(path, json.dumps(value, ensure_ascii=True).encode(), profile_lease=self._lease)

    def _save(self, state):
        self._write(self._state_path, {**state, "schema": "AQN-PERSONAL-WEIXIN/1"})

    def _publish(self, state, base_url):
        if not re.fullmatch(r"http://127\.0\.0\.1:[1-9]\d{0,4}", base_url):
            raise PersonalWeixinError("PERSONAL_WEIXIN_ADDRESS_INVALID", 503)
        if not self._protected:
            self._lease.assert_store_path(self._state_path)
            _protect_directory(self._state_path.parent)
            self._protected = True
        token = secrets.token_urlsafe(32)
        state["token_digest"] = _digest(token)
        self._save(state)
        self._write(self.connection_file, {"baseUrl": base_url, "token": token})
        self._base_url = base_url

    def refresh(self, base_url, current_account=None):
        with self._qr_lock:
            with self._lease.operation(), self._lock:
                state = self._read()
                if state["enabled"] and self._base_url != base_url:
                    self._publish(state, base_url)
            if current_account is None or not (state["enabled"] or state.get("managed_gateway")):
                return
            account = current_account()
            if state["enabled"] and state.get("sandbox_account") == account and self._delivery_account != account:
                with self._lease.operation():
                    resume_scheduled_delivery_fallbacks(self._team_store(state))
                self._delivery_account = account
            if not state.get("managed_gateway"):
                return
            if not state["enabled"] or state.get("sandbox_account") != account:
                self._close_qr()
                return
            if not self._drain_retiring_workers():
                return
            runtime, gateway = self._managed_runtime(account)
            receipt = runtime.account_receipt()
            if receipt is not None and receipt[0] == state["managed_gateway"]:
                gateway.ensure_running()

    def _status(self, state, sandbox_account):
        enabled = state["enabled"]
        matches_account = state.get("sandbox_account") == sandbox_account
        bound = bool(state.get("binding")) and enabled and matches_account
        expires = state.get("pairing_expires_at")
        result = {
            "enabled": enabled,
            "bound": bound,
            "connection_file": str(self.connection_file) if enabled else None,
            "notifications_enabled": state.get("notifications_enabled", False) and enabled,
            "last_delivery": state.get("last_delivery"),
            "account_changed": enabled and not matches_account,
            "pairing_expires_at": expires if expires and expires > time.time() and not bound else None,
        }
        if enabled and matches_account and self._gateway is not None:
            health = self._gateway.status()
            result["gateway_state"] = health["state"]
            if health.get("error"):
                result["gateway_error"] = health["error"]
        return result

    def close(self, timeout=25):
        with self._qr_lock:
            return self._close_qr(timeout)

    def _close_qr(self, timeout=0):
        with self._lock:
            self._retiring_workers.extend(
                worker for worker in (self._gateway, self._qr_login) if worker is not None
            )
            self._qr_login = self._gateway = self._runtime = None
            self._qr_account = self._qr_pairing_code = None
        return self._drain_retiring_workers(timeout)

    def _drain_retiring_workers(self, timeout=0):
        deadline = time.monotonic() + timeout
        pending = [worker for worker in self._retiring_workers if not worker.close(timeout=0)]
        self._retiring_workers = [
            worker for worker in pending
            if not worker.close(timeout=max(0, deadline - time.monotonic()))
        ]
        return not self._retiring_workers

    def observe_account(self, current_account):
        with self._qr_lock:
            if self._runtime is not None and self._qr_account != current_account():
                self._close_qr()

    def _managed_runtime(self, sandbox_account):
        if self._runtime is None:
            from aq_next.personal_weixin_gateway import WeixinGateway
            from aq_next.personal_weixin_runtime import WeixinManagedRuntime

            self._runtime = WeixinManagedRuntime(self.connection_file, sandbox_account, self._lease)
            self._gateway = WeixinGateway(prepare=self._runtime.prepare)
            self._qr_account = sandbox_account
        return self._runtime, self._gateway

    def _login_connected(self, runtime, gateway, sandbox_account, events):
        from aq_next.personal_weixin_gateway import GATEWAY_STARTUP_TIMEOUT

        with self._lease.operation(), self._lock:
            state = self._read()
            if not self._owns_scanned_login(runtime, state, sandbox_account):
                return False
            receipt = runtime.account_receipt()
            if receipt is None or not self._receipt_matches_binding(receipt, state):
                return False
            gateway.ensure_running()

        ready = gateway.wait_ready(timeout=GATEWAY_STARTUP_TIMEOUT + 5)
        with self._lease.operation(), self._lock:
            state = self._read()
            if (not self._owns_scanned_login(runtime, state, sandbox_account)
                    or not self._receipt_matches_binding(receipt, state)):
                return False
            if not state.get("binding"):
                identity = runtime.fresh_identity(receipt)
                if identity is not None:
                    state["binding"] = identity
                    if state["notifications_enabled"]:
                        state["seen_events"] = [key for key, event in events().items() if isinstance(event, str)]
                    state.pop("pairing_digest", None)
                    state.pop("pairing_expires_at", None)
                    self._qr_pairing_code = None
                else:
                    code = secrets.token_hex(4).upper()
                    state["pairing_digest"] = _digest(code)
                    state["pairing_expires_at"] = int(time.time()) + PAIRING_SECONDS
                    self._qr_pairing_code = code
            state["managed_gateway"] = receipt[0]
            self._save(state)
        if ready:
            return True
        return gateway.status().get("error", "PERSONAL_WEIXIN_GATEWAY_NOT_READY")

    def _owns_scanned_login(self, runtime, state, sandbox_account):
        return (
            runtime is self._runtime and state["enabled"]
            and state.get("sandbox_account") == sandbox_account
            and self._qr_login.status()["state"] == "SCANNED"
        )

    @staticmethod
    def _receipt_matches_binding(receipt, state):
        return state.get("binding") in (None, {"account_id": receipt[0], "sender_id": receipt[1]})

    def _qr_snapshot(self, result, sandbox_account):
        if result["state"] == "SCANNED" and self._gateway.status()["state"] == "STARTING":
            return {**result, "gateway_state": "STARTING"}
        if result["state"] != "CONNECTED":
            return result
        with self._lease.operation(), self._lock:
            state = self._read()
            result = {**result, **self._status(state, sandbox_account)}
            if result.get("gateway_state") != "READY":
                result["state"] = "FAILED"
                result["error"] = result.get("gateway_error", "PERSONAL_WEIXIN_GATEWAY_NOT_READY")
                return result
            if self._qr_pairing_code and not result["bound"] and result["pairing_expires_at"]:
                result["pairing_code"] = self._qr_pairing_code
            return result

    def _manage_qr(self, action, payload, base_url, sandbox_account, events):
        expected = {
            "qr-start": set(), "qr-status": set(),
            "qr-verify": {"session_id", "code"}, "qr-cancel": {"session_id"},
        }
        if (set(payload) != expected[action]
                or ("session_id" in payload and not _identifier(payload["session_id"]))
                or ("code" in payload and (
                    not isinstance(payload["code"], str)
                    or not re.fullmatch(r"[0-9]{1,16}", payload["code"])
                ))):
            raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")

        with self._lease.operation(), self._lock:
            state = self._read()
        if not state["enabled"]:
            if action != "qr-start":
                self._close_qr()
                raise PersonalWeixinError("PERSONAL_WEIXIN_DISABLED", 409)
            self._manage("enable", {"notifications_enabled": False}, base_url, sandbox_account, events)
        elif state.get("sandbox_account") != sandbox_account:
            self._close_qr()
            raise PersonalWeixinError("PERSONAL_WEIXIN_SANDBOX_ACCOUNT_CHANGED", 409)
        if self._qr_login is None:
            if action == "qr-status":
                return {"state": "IDLE", "session_id": None}
            if action != "qr-start":
                raise PersonalWeixinError("PERSONAL_WEIXIN_QR_SESSION_NOT_FOUND", 409)
            if not self._drain_retiring_workers():
                raise PersonalWeixinError("PERSONAL_WEIXIN_SHUTDOWN_BUSY", 409)
            from aq_next.personal_weixin_login import WeixinQrLogin

            runtime, gateway = self._managed_runtime(sandbox_account)
            self._qr_login = WeixinQrLogin(
                prepare=runtime.prepare_login,
                on_connected=lambda: self._login_connected(runtime, gateway, sandbox_account, events),
            )
        if action == "qr-start":
            return self._qr_snapshot(self._qr_login.start(), sandbox_account)
        if action == "qr-status":
            return self._qr_snapshot(self._qr_login.status(), sandbox_account)
        if action == "qr-verify":
            return self._qr_login.verify(payload["session_id"], payload["code"])
        with self._lease.operation(), self._lock:
            result = self._qr_login.cancel(payload["session_id"])
            stop_gateway = result["state"] == "CANCELLED" and not self._read().get("managed_gateway")
        if stop_gateway:
            self._close_qr()
        return result

    def manage(self, action, payload, base_url, sandbox_account, events):
        with self._qr_lock:
            if self._runtime is not None and self._qr_account != sandbox_account:
                self._close_qr()
            if action in QR_MANAGEMENT:
                return self._manage_qr(action, payload, base_url, sandbox_account, events)
            try:
                return self._manage(action, payload, base_url, sandbox_account, events)
            finally:
                if action == "disable" and not payload:
                    self._close_qr()

    def _manage(self, action, payload, base_url, sandbox_account, events):
        with self._lease.operation(), self._lock:
            if action not in MANAGEMENT - QR_MANAGEMENT:
                raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
            state = self._read()
            if action == "enable":
                if set(payload) != {"notifications_enabled"} or type(payload["notifications_enabled"]) is not bool:
                    raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
                if (state.get("enabled") and state.get("binding")
                        and state.get("sandbox_account") == sandbox_account):
                    if payload["notifications_enabled"] and not state["notifications_enabled"]:
                        state["seen_events"] = [key for key, event in events().items() if isinstance(event, str)]
                    if not payload["notifications_enabled"]:
                        state["deliveries"] = {key: row for key, row in state["deliveries"].items()
                                               if key.startswith("ASYNC-")}
                    state["notifications_enabled"] = payload["notifications_enabled"]
                    self._save(state)
                    if self._base_url != base_url:
                        self._publish(state, base_url)
                    return self._status(state, sandbox_account)
                code = secrets.token_hex(4).upper()
                current_gateway = state.get("managed_gateway") if state.get("sandbox_account") == sandbox_account else None
                self._qr_pairing_code = None
                state = {
                    "enabled": True,
                    "sandbox_account": sandbox_account,
                    "notifications_enabled": payload["notifications_enabled"],
                    "pairing_digest": _digest(code),
                    "pairing_expires_at": int(time.time()) + PAIRING_SECONDS,
                    "messages": {},
                    "orders": {},
                    "deliveries": {},
                    "seen_events": [],
                }
                if current_gateway:
                    state["managed_gateway"] = current_gateway
                self._publish(state, base_url)
                return {**self._status(state, sandbox_account), "pairing_code": code}
            if payload:
                raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
            if action == "test-notification":
                status = self._status(state, sandbox_account)
                if not status["bound"]:
                    raise PersonalWeixinError("PERSONAL_WEIXIN_BIND_REQUIRED", 409)
                if not status["notifications_enabled"]:
                    raise PersonalWeixinError("PERSONAL_WEIXIN_NOTIFICATIONS_DISABLED", 409)
                # An unacknowledged test can be polled again after reconnect.
                if not any(key.startswith("WXTEST-") for key in state["deliveries"]):
                    event_id = "WXTEST-" + secrets.token_hex(8).upper()
                    state["deliveries"][event_id] = {"id": event_id, **state["binding"],
                                                     "text": "QuantVista 测试通知：个人微信已收到沙盒推送。"}
                    self._save(state)
                return {**status, "test_notification": "QUEUED"}
            if action == "disable" and state["enabled"]:
                state = {"enabled": False}
                self._save(state)
                self._write(self.connection_file, {})
                self._base_url = None
            elif action == "status" and state["enabled"] and self._base_url != base_url:
                self._publish(state, base_url)
            return self._status(state, sandbox_account)

    def conversation_thread(self, sandbox_account):
        with self._lease.operation(), self._lock:
            state = self._read()
            if state.get("enabled") and state.get("binding") and state.get("sandbox_account") == sandbox_account:
                return state.get("thread")
            return None

    def notifications_ready(self, sandbox_account):
        return self.scheduled_channel(sandbox_account)["ready"]

    @staticmethod
    def _scheduled_channel(state):
        binding = state.get("binding")
        key = _digest(binding["account_id"], binding["sender_id"]) if binding else None
        return {"binding_key": key, "ready": bool(key and state.get("enabled") and state.get("notifications_enabled"))}

    def scheduled_channel(self, sandbox_account):
        # Atomic snapshot; desktop chat can already hold its conversation lock here.
        with self._lease.operation():
            try:
                state = self._read()
            except (OSError, UnicodeError, json.JSONDecodeError, PersonalWeixinError):
                return {"binding_key": None, "ready": False, "error": "PERSONAL_WEIXIN_STORE_UNAVAILABLE"}
            if state.get("sandbox_account") != sandbox_account:
                return {"binding_key": None, "ready": False}
            return self._scheduled_channel(state)

    def pending_for_thread(self, thread, sandbox_account):
        with self._lease.operation(), self._lock:
            state = self._read()
            if (state.get("enabled") and state.get("thread") == thread and state.get("binding")
                    and state.get("sandbox_account") == sandbox_account):
                return _confirmation_projection(state["orders"], time.time())
            return None

    def bridge(self, action, payload, authorization, *, sandbox_account, events, chat, submit, open_thread, record_reply,
               events_since=None, decide=None, schedule_created=None, research=None):
        with self._lease.operation(), self._lock:
            state = self._read()
            token = authorization.removeprefix("Bearer ")
            if (not state["enabled"] or token == authorization or len(token) != 43
                    or not hmac.compare_digest(state.get("token_digest", ""), _digest(token))):
                raise PersonalWeixinError("PERSONAL_WEIXIN_TOKEN_REJECTED", 401)
            if state.get("sandbox_account") != sandbox_account:
                raise PersonalWeixinError("PERSONAL_WEIXIN_SANDBOX_ACCOUNT_CHANGED", 409)
            if action == "message":
                if isinstance(payload.get("text"), str) and token in payload["text"]:
                    raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
                return self._message(state, payload, events, chat, submit, open_thread, record_reply, decide,
                                     schedule_created=schedule_created, research=research)
            if action == "poll" and not payload:
                return self._poll(state, events, events_since)
            if action == "ack":
                return self._ack(state, payload)
            raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")

    def _team_store(self, state):
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

        return SandboxMultiAgentStore(self._profile_root, state["sandbox_account"])

    def _message(self, state, payload, events, chat, submit, open_thread, record_reply, decide, *,
                 schedule_created=None, research=None):
        if (set(payload) != {"account_id", "sender_id", "message_id", "text"}
                or not all(_identifier(payload[k]) for k in ("account_id", "sender_id", "message_id"))
                or not isinstance(payload["text"], str) or not 0 < len(payload["text"].strip()) <= 2000):
            raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
        identity = {k: payload[k] for k in ("account_id", "sender_id")}
        original_text = payload["text"].strip()
        text = re.sub(r"^/qv(?:\s+|$)", "", original_text).strip()
        binding = state.get("binding")
        if binding and binding != identity:
            raise PersonalWeixinError("PERSONAL_WEIXIN_SENDER_REJECTED", 403)
        command = "WX-" + _digest(identity["account_id"], identity["sender_id"], payload["message_id"])
        fingerprint = _digest(text)
        if command in state["messages"]:
            previous = state["messages"][command]
            if previous["fingerprint"] != fingerprint:
                raise PersonalWeixinError("PERSONAL_WEIXIN_MESSAGE_CONFLICT", 409)
            self._flush_reply_history(state, record_reply)
            return _reply(previous.get(
                "reply",
                "这条消息已接收，结果待核对。请在桌面沙盒的「个人微信会话」和「账本」核对回执或委托，核对前请勿重发。",
            ))

        if binding:
            self._flush_reply_history(state, record_reply)
        if not binding:
            match = re.fullmatch(r"绑定\s+([A-Fa-f0-9]{8})", text)
            if (not match or time.time() >= state["pairing_expires_at"]
                    or not hmac.compare_digest(state["pairing_digest"], _digest(match[1].upper()))):
                raise PersonalWeixinError("PERSONAL_WEIXIN_PAIRING_REJECTED", 403)
            state["binding"] = identity
            state.pop("pairing_digest")
            state.pop("pairing_expires_at")
            if state["notifications_enabled"]:
                state["seen_events"] = [key for key, event in events().items() if isinstance(event, str)]
            result = "已绑定个人微信。可以直接发送「看看我的自选和持仓」。"
        else:
            # Persist the claim before executing commands against a separate store.
            # In-flight claims remain fenced after a restart.
            state["round_seq"] = int(state.get("round_seq", 0)) + 1
            state["messages"][command] = {"fingerprint": fingerprint, "claim_id": secrets.token_hex(8),
                                          "round_seq": state["round_seq"]}
            for delivery in state["deliveries"].values():
                delivery.pop("retry_at", None)
            if state.get("last_delivery"):
                state["last_delivery"]["retry_at"] = None
            self._save(state)
            history_command, is_receipt = command, False
            try:
                report = re.fullmatch(r"(?:详报|看详报|展开看看|执行卡详报|详细说说|详细看看|看完整报告)\s*(\d{1,3})?[。！？!?]*", text)
                named = re.fullmatch(r"(?:详细说说|详细看看|看完整报告)\s*([\w.]{2,16})[。！？!?]*", text)
                index = named and next((number for number, ref in enumerate(state.get("last_research_report") or [], 1)
                                        if named[1].upper() in (ref.get("name"), ref["symbol"], ref["symbol"][:6])), None)
                if report or index:
                    result = self._read_research_report(state, report[1] if report else index)
                    history_command = None
                else:
                    if text and not text.startswith("绑定") and not state.get("thread"):
                        state["thread"] = open_thread()
                        self._save(state)
                    if text in {"待审提案", "查看待审提案"}:
                        result = "\n".join(_proposal_notice(state, event) for event in events().values()
                                           if isinstance(event, dict) and "proposal_id" in event) or "当前没有待审提案。"
                    else:
                        result, history_command, is_receipt = self._execute(
                            state, text, command, chat, submit, record_reply, decide,
                            schedule_created=schedule_created, research=research,
                        )
            except _WeixinReplyAborted as exc:
                return _reply(str(exc))
            except Exception as exc:
                result = self._chat_error_text(exc)
            self._clear_empty_menu(state)
            if (state.get("thread") and text and not text.startswith("绑定") and history_command
                    and not contains_sensitive_home_text(original_text)):
                state["messages"][command]["reply_history"] = {
                    "thread": state["thread"], "command": history_command, "message": original_text,
                    "reply": result, "receipt": is_receipt,
                }
        if binding and len(result) > 1600:
            first, *remaining = _message_parts(result)
            for index, part in enumerate(remaining, 2):
                _queue_text(state, f"ASYNC-{command}-part", part, start=index)
            result = first
        state["messages"].setdefault(command, {}).update(fingerprint=fingerprint, reply=result)
        self._save(state)
        self._flush_reply_history(state, record_reply)
        return _reply(result)

    def _flush_reply_history(self, state, record_reply):
        for row in state["messages"].values():
            history = row.get("reply_history")
            if history is None:
                continue
            try:
                record_reply(history["thread"], history["command"], message=history["message"],
                             reply=history["reply"], receipt=history["receipt"])
            except Exception as exc:
                _LOG.warning("Weixin conversation receipt write failed for %s (%s)",
                             history["command"], type(exc).__name__)
            else:
                del row["reply_history"]
                self._save(state)

    @staticmethod
    def _chat_error_text(exc):
        if isinstance(exc, LocalSandboxError):
            if exc.code == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED":
                return "请在桌面「设置 → 模型与连接」完成云端模型授权，保存后重新发送。"
            if exc.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED":
                _LOG.error("Weixin ledger recovery required: %s", exc)
                return "本地模拟账本需要恢复，请在桌面核对备份。"
            return str(exc)
        _LOG.error("Weixin command failed (%s)", type(exc).__name__)
        return "处理遇到问题，请先回复「刚才那笔成交了吗」核对委托状态。"

    def _resolve_bare_answer(self, state, text, orders, now, *, pending_cooldowns=None):
        """Resolve numbered answers against the menu actually sent to this user."""
        text = text.strip().rstrip("。！!，, ")
        ordinal = _ORDINAL_COMMAND.fullmatch(text)
        rows = _bare_candidates(orders, now)
        snapshot = [[row["code"], row["action"]] for row in rows]
        if not rows:
            self._clear_empty_menu(state, rows)
        if state.get("confirmation_menu") and re.fullmatch(r"[Mm]\d+-\d{1,2}", text):
            return self._confirmation_menu(state, rows)
        if ordinal:
            verb, version, number = ordinal.groups()
            index = int(number) - 1
            menu = state.get("confirmation_menu")
            shown = menu["rows"] if isinstance(menu, dict) else menu
            shown_version = menu["version"] if isinstance(menu, dict) else None
            if (state.get("confirmation_menu_code_only") or shown != snapshot
                    or version != shown_version or not 0 <= index < len(rows)):
                return self._confirmation_menu(state, rows, changed=True)
            return f"{verb} {rows[index]['code']}"
        cooldowns = [row for row in rows if row["action"] == "cooldown_cancel" and (
            pending_cooldowns is None or orders[row["code"]]["cooldown_id"] in pending_cooldowns
        )]
        if pending_cooldowns is not None:
            rows = [row for row in rows if row["action"] != "cooldown_cancel" or row in cooldowns]
        confirmations = [row for row in rows if row["action"] != "cooldown_cancel"]
        shortcut = _ORDER_SHORTCUTS.get(text)
        if (_BARE_INTERCEPT.fullmatch(text) or text == "算了" and cooldowns
                or text == "取消" and cooldowns and not confirmations):
            verb, eligible = "拦截", cooldowns
        elif shortcut:
            verb, side = shortcut
            running = [row for row in cooldowns if (orders[row["code"]].get("side") or (
                "SELL" if "卖出" in row["summary"] else "BUY" if "买入" in row["summary"] else None
            )) == side]
            if verb == "取消" and running:
                verb, eligible = "拦截", running
            else:
                eligible = [row for row in confirmations if row["action"] == "order"
                            and orders[row["code"]]["payload"]["side"] == side]
        elif text.lower() in _POLITE_ANSWER and rows:
            if len(rows) == 1 and confirmations:
                row = confirmations[0]
                buy = row["action"] == "order" and orders[row["code"]]["payload"]["side"] == "BUY"
                confirm = "『确认』（或『买吧』）" if buy else "『确认』"
                return (f"{row['label']} {row['detail'] or row['summary'][:180]}（{row['code']}）。"
                        f"请回复{confirm}执行，或回复『取消』（或『不要了』）放弃。")
            return self._confirmation_menu(state, rows)
        elif _APPROVE_CANCEL.fullmatch(text):
            verb, eligible = "确认", [row for row in confirmations if row["action"] == "cancel_orders"]
        elif _DISMISS_CANCEL_ORDER.fullmatch(text):
            verb, eligible = "取消", [row for row in confirmations if row["action"] == "cancel_orders"]
        elif _BARE_CONFIRM.fullmatch(text):
            verb, eligible = "确认", confirmations
        elif _BARE_CANCEL.fullmatch(text):
            verb, eligible = "取消", confirmations
            if text == "算了":
                cancellations = [row for row in confirmations if row["action"] == "cancel_orders"]
                if len(cancellations) == 1:
                    eligible = cancellations
        else:
            return None
        if len(eligible) > 1:
            return self._confirmation_menu(state, rows)
        if eligible:
            return f"{verb} {eligible[0]['code']}"
        if verb == "拦截":
            return "当前没有待拦截的冷静期执行。"
        if cooldowns and not confirmations:
            return "当前只有冷静期执行。要阻止本次提交，请回复「拦截」。"
        if "撤单" in text or "不撤了" in text:
            return "当前没有待确认的撤单请求。"
        if verb == "确认":
            return "当前没有待确认请求。"
        if text == "取消" and not rows:
            return None
        return "当前没有待确认的模拟单或待执行的冷静期任务。"

    @staticmethod
    def _clear_empty_menu(state, rows=None):
        if "confirmation_menu" in state and not (
            rows if rows is not None else _bare_candidates(state["orders"], time.time())
        ):
            state.pop("confirmation_menu")
            state.pop("confirmation_menu_code_only", None)

    @staticmethod
    def _confirmation_menu(state, rows, *, changed=False):
        snapshot = [[row["code"], row["action"]] for row in rows]
        menu = state.get("confirmation_menu")
        prior = menu["rows"] if isinstance(menu, dict) else menu
        version = menu["version"] if isinstance(menu, dict) else None
        reordered = state.pop("confirmation_menu_code_only", False) or (prior is not None and prior != snapshot)
        prefix = "上次菜单已失效。\n" if changed or reordered else ""
        if not rows:
            return prefix + "当前没有待处理项。"
        if reordered:
            sequence = state.get("confirmation_menu_sequence", 0) + 1
            state["confirmation_menu_sequence"] = sequence
            version = str(sequence)
        state["confirmation_menu"] = {"rows": snapshot, "version": version}
        if version:
            prefix += "请回复带版本的序号或六位码。\n"
        choices = []
        for index, row in enumerate(rows, 1):
            key = f"M{version}-{index}" if version else index
            commands = (f"「拦截 {key}」" if row["action"] == "cooldown_cancel"
                        else f"「确认 {key}」或「取消 {key}」")
            detail = row["detail"] or row["summary"][:90]
            choices.append(f"{index}. {row['label']} {detail}（{row['code']}，可回复{commands}）")
        return prefix + "当前待处理项（最新在前）\n" + "\n".join(choices)

    def _execute(self, state, text, command, chat, submit, record_reply, decide=None, *,
                 schedule_created=None, research=None):
        if not text:
            return "请输入沙盒消息，例如「看看我的自选和持仓」。", None, False
        if text.startswith("绑定"):
            return "当前微信已绑定。", None, False
        from aq_next.sandbox_chat_router import compound_segment_notice, invalid_share_quantity, normalize_chat_message
        text = normalize_chat_message(text)
        if invalid_share_quantity(text):
            return "请用完整的正整数注明股数或手数，未提交委托。", command, False
        if notice := compound_segment_notice(text):
            return notice, command, False
        if re.fullmatch(r"把刚才那个(?:定时)?任务停掉[。！!]*", text):
            text = "暂停刚才那个定时任务"
            if state.get("sandbox_account") and state.get("last_scheduled_task_id"):
                from aq_next.sandbox_scheduled_tasks import resolve_task_target
                target = resolve_task_target(self._team_store(state), text, prefer_recent=True,
                                             task_ref=state["last_scheduled_task_id"], conversation_scoped=True)
                if not target:
                    return "无法确认刚才的定时任务，请发「看看我设了哪些自动化任务」后按编号暂停。", command, False
                text = "暂停 " + target["task_id"]
        orders = state["orders"]
        now = time.time()
        bare = text.rstrip("。！!，, ")
        pending_cooldowns = None
        if state.get("sandbox_account") and (_BARE_INTERCEPT.fullmatch(bare)
                or bare in {"拦", "不买了", "别买了", "不卖了", "别卖了", "算了"}):
            pending_cooldowns = set()
            for cooldown in self._team_store(state).status().get("scheduled_cooldowns") or ():
                if cooldown["status"] == "PENDING" and datetime.fromisoformat(cooldown["expires_at"]).timestamp() > now:
                    pending_cooldowns.add(cooldown["cooldown_id"])
                    _cooldown_notice(state, {**cooldown, "text": cooldown["summary"]})
            if bare == "拦" and pending_cooldowns:
                return "尚未拦截，请回复「拦截」（或菜单中的拦截编号）立即撤销冷静期。", command, False
        match = _CODE_COMMAND.fullmatch(text)
        if match is None:
            resolved = self._resolve_bare_answer(state, text, orders, now, pending_cooldowns=pending_cooldowns)
            if resolved is not None:
                match = _CODE_COMMAND.fullmatch(resolved)
                if match is None:
                    return resolved, None, False
        if match and not (match[1] == "撤单确认" and match[2].startswith("WX-")):
            verb, code = match[1], match[2].upper()
            order = orders.get(code)
            if order is None:
                return f"未找到确认码 {code} 对应的委托。请核对完整编号；未知确认码不会执行。", command, False
            action = order.get("action", "order")
            expired = order["expires_at"] <= now
            if action == "order" and verb == "取消" and decide is not None:
                current = decide(order, verb)
                if current:
                    order.update(receipt=current["summary"], order_id=current["order"]["order_id"],
                                 order_status=current["status"])
                    return order["receipt"], None, True
            if order.get("invalidated"):
                return order.get("receipt") or f"确认码 {code} 已因更正失效。请核对最新委托确认信息。", command, False
            verbs = {
                "proposal": ("确认", "取消", "批准", "忽略"),
                "cancel_orders": ("确认", "撤单确认", "取消"),
                "order": ("确认", "取消"),
                "cooldown_cancel": ("拦截",),
                **{key: ("确认", "取消") for key in _WEIXIN_CONFIRMABLE},
            }
            allowed = verbs.get(action, ("确认", "取消"))
            if verb not in allowed:
                return f"此码用于{'或'.join(allowed)}。请核对原提示。", command, False
            if action == "order" and verb == "取消":
                if "receipt" in order:
                    return order["receipt"], None, True
                order["invalidated"] = True
                order["receipt"] = "已取消该笔待确认模拟委托，未下单。"
                return order["receipt"], command, False
            if action != "order":
                if "receipt" in order:
                    return order["receipt"], None, False
                if expired and action != "cooldown_cancel":
                    instruction = "发送「查看待审提案」获取新码" if action == "proposal" else "重新发起操作"
                    return f"确认码 {code} 已过期，请{instruction}。", command, False
                mapped_verb = ("批准" if action == "proposal" and verb == "确认"
                               else "忽略" if action == "proposal" and verb == "取消"
                               else verb)
                receipt = decide(order, mapped_verb)
                if action == "cooldown_cancel":
                    summary = receipt["summary"]
                    if receipt["status"] != "PENDING":
                        order["receipt"] = summary
                    if receipt["status"] == "CANCELLED" and match[0] != text and not _ORDINAL_COMMAND.fullmatch(bare) and any(
                        row["action"] != "cooldown_cancel" for row in _bare_candidates(orders, now)
                    ):
                        summary += "\n其余待确认项仍待确认，本次未执行。"
                    return summary, command, False
                order["receipt"] = receipt
                return receipt, command, False
            resume = order.get("resume")
            if "receipt" in order and (
                (not resume and order.get("order_status") != "PENDING") or (expired and not order.get("order_id"))
            ):
                return order["receipt"], None, False
            if expired and "receipt" not in order:
                return f"确认码 {code} 已过期，委托尚未执行。请重新发送交易指令以生成新的确认码。", command, False
            result = submit(state["thread"], order["command"], command, order["payload"])
            ticket = result.get("order") or {}
            order_id = ticket.get("order_id")
            status = result.get("status")
            summary = self._format_order_submission(result, order["payload"], name=order.get("name"))
            receipt_text = self._chat_reply(state, command, {**result, "summary": summary})
            previous = order.get("receipt")
            order.update(receipt=receipt_text, order_id=order_id, order_status=status)
            if resume:
                independent = order.get("independent_tickets", False)
                ready = status == "FILLED" or (independent and status == "PENDING")
                if not ready:
                    if status == "PENDING":
                        order["receipt"] += f"\n委托尚未全部成交，成交后可回复「确认 {code}」继续剩余指令。"
                    else:
                        order["receipt"] += "\n剩余指令未提交。"
                        del order["resume"]
                    return order["receipt"], order["command"] if previous != order["receipt"] else None, True
                self._save(state)
                if ticket.get("side") == "SELL" and not independent:
                    try:
                        net = _actual_net_proceeds(result)
                    except (InvalidOperation, KeyError, TypeError, ValueError):
                        order["receipt"] += "\n实际净到账金额待核对，剩余指令未提交。"
                        return order["receipt"], order["command"] if previous != order["receipt"] else None, True
                    resume = {**resume, "actual_net_proceeds": net}
                followup = "WX-" + _digest("continue", order["command"])
                del order["resume"]
                try:
                    thread, result = self._chat_continuation(state, command, followup, resume, chat)
                    state["thread"] = thread
                    remaining = self._chat_reply(state, followup, result, origin=command)
                    record_reply(thread, followup)
                except (OSError, ValueError) as exc:
                    _LOG.warning("Weixin order continuation failed (%s)", type(exc).__name__)
                    remaining = "剩余指令未继续。请单独发送剩余委托。"
                order = state["orders"].get(code, order)
                order["continuation_reply"] = remaining
            if order.get("continuation_reply"):
                order["receipt"] += "\n" + order["continuation_reply"]
            return order["receipt"], order["command"] if previous != order["receipt"] else None, True
        if bare == "取消":
            text = "刚才那笔成交了吗"
        if state.get("sandbox_account"):
            scheduled = parse_scheduled_task_command(text, profile_root=self._profile_root)
            if scheduled and scheduled.get("all_tasks") and scheduled["action"] == "pause":
                team_store = self._team_store(state)
                paused = manage_scheduled_tasks(team_store, scheduled, origin_channel="weixin")
                if schedule_created is not None:
                    schedule_created(team_store)
                return paused["summary"], command, False
        _prune_order_cache(orders, now)
        pending = _confirmation_projection(orders, now)
        defer_research = state.get("sandbox_account") and advisor_research_request(text)
        compound_shape = defer_research and parse_compound_research_and_schedule(text)
        if compound_shape:
            from aq_next.ashare_symbol_resolver import AshareSymbolResolver

            compound = parse_compound_research_and_schedule(
                text, AshareSymbolResolver(self._profile_root, allow_network=False), profile_root=self._profile_root,
            )
            if compound:
                team_store = self._team_store(state)
                created = manage_scheduled_tasks(
                    team_store, compound["command"], origin_channel="weixin",
                    weixin_channel=self._scheduled_channel(state),
                )
                if schedule_created is not None:
                    schedule_created(team_store)
                task = created["task"]
                _update_focus(state, {"last_scheduled_task_id": task["task_id"]}, state["messages"][command].get("round_seq", 0))
                timing = ("默认每个交易日 09:25 运行，回复『改成 XX:XX』可随时调整。"
                          if compound["default_time"] else f"运行时间 {task['run_time']}（北京时间）。")
                try:
                    response = self._accept_advisor_research(
                        state, compound["research"], command, chat, pending, record_reply,
                        history_text=text, compound=compound, research=research,
                    )
                except (LocalSandboxError, OSError, RuntimeError, ValueError) as exc:
                    _LOG.warning("Weixin research could not start (%s)", getattr(exc, "code", type(exc).__name__))
                    response = "这次没有启动研判，可单独发送近期走势研判请求。"
                return f"{created['summary']}\n{timing}\n{response}", None, False
            return "请明确要创建研究任务的证券简称或代码。", command, False
        if defer_research and parse_scheduled_task_command(text) is None:
            return self._accept_advisor_research(
                state, text, command, chat, pending, record_reply, research=research,
            ), None, False
        async_timeout = getattr(self, "_async_timeout", None)
        if async_timeout is not None and async_timeout > 0:
            box = {}
            initial_thread = state.get("thread")
            binding = state["binding"]
            claim_id = state["messages"][command]["claim_id"]

            def _run_chat():
                try:
                    outcome = {"value": chat(initial_thread, text, command, pending_confirmations=pending)}
                except Exception as exc:
                    outcome = {"error": exc}
                with self._reply_ready:
                    timed_out = box.get("timed_out")
                    box.update(outcome)
                    self._reply_ready.notify_all()
                if timed_out:
                    self._deliver_async_result(command, binding, claim_id, text, box, pending,
                                               chat, submit, record_reply)

            threading.Thread(target=_run_chat, name=f"aqn-wx-async-{command[:12]}", daemon=True).start()
            ready = self._reply_ready.wait_for(lambda: bool(box), timeout=async_timeout)
            # A different message may have changed tickets or queued deliveries while we waited.
            current = self._read_claimed_state(command, binding, claim_id)
            state.clear()
            state.update(current)
            if not ready:
                box["timed_out"] = True
                return "已收到，处理完马上发给你。", None, False
            if "error" in box:
                raise box["error"]
            thread, result = box["value"]
        else:
            thread, result = chat(state.get("thread"), text, command, pending_confirmations=pending)
        reply, history_command, receipt = self._apply_chat_result(
            state, text, command, thread, result, pending, chat, submit, record_reply,
        )
        if _BARE_RUN.fullmatch(text) and result.get("cooldown"):
            return reply + "\n仅有这项待办时，也可回复「取消」拦截。", history_command, receipt
        if self._queue_scheduled_reply(state, result, reply):
            outcome = "已运行" if result["run"]["status"] == "COMPLETED" else "运行未完成"
            status = f"定时任务{outcome}，回执将通过微信发送。"
            if cooldown := result.get("cooldown"):
                status += "\n" + _cooldown_notice(state, {**cooldown, "text": "冷静期预告。"})
            return status, history_command, receipt
        return reply, history_command, receipt

    def _queue_scheduled_reply(self, state, result, reply):
        run = result.get("run") or {}
        if run.get("delivery_mode") not in {"SYNC_REPLY", "WEIXIN_REPLY"}:
            return False
        delivery_id = f"ASYNC-TASKRUN-{run['run_id']}"
        _queue_text(state, delivery_id, reply)
        register_scheduled_reply(self._team_store(state), run["run_id"], [
            key for key in state["deliveries"] if key == delivery_id or key.startswith(delivery_id + "-")
        ])
        return True

    def _apply_chat_result(self, state, text, command, thread, result, pending, chat, submit, record_reply):
        state["thread"] = thread
        correction, stale = _apply_confirmation_correction(state["orders"], pending, result, time.time())
        if stale:
            return correction.lstrip(), command, False
        if result.get("kind") == "ACTION_CONFIRM" and result.get("action") == "order":
            order = result.get("order") or {}
            if order.get("quantity") and order.get("limit_price") and not result.get("requires_explicit_confirmation"):
                receipt = self._submit_direct_orders(state, command, result, chat, submit, record_reply)
                return receipt + correction, command, True
        return self._chat_reply(state, command, result, message=text) + correction, command, False

    def _chat_continuation(self, state, command, followup, resume, chat):
        thread = state["thread"]
        pending = _confirmation_projection(state["orders"], time.time())
        if getattr(self, "_async_timeout", None) is None:
            return chat(thread, resume["message"], followup, resume=resume, pending_confirmations=pending)
        binding = state["binding"]
        claim_id = state["messages"][command]["claim_id"]
        self._save(state)
        self._lock.release()
        try:
            result = chat(thread, resume["message"], followup, resume=resume, pending_confirmations=pending)
        finally:
            self._lock.acquire()
            current = self._read_claimed_state(command, binding, claim_id)
            state.clear()
            state.update(current)
        return result

    def _format_order_submission(self, result, payload, *, summary_prefix="", name=None):
        from aq_next.sandbox_chat_actions import action_reply

        ticket = result.get("order") or {}
        if ticket.get("order_id"):
            order = {**payload, **ticket}
            targets = result.get("targets") or [
                {"symbol": order["symbol"], "name": name or order.get("name") or order["symbol"]}
            ]
            summary = (result.get("summary") if result.get("targets") else
                       action_reply({**result, "order": order, "summary": None}, targets=targets)["summary"])
        else:
            summary = result.get("summary") or "没有收到委托回执，请核对订单状态。"
        if summary_prefix and summary_prefix not in summary:
            return f"{summary_prefix}\n{summary}"
        return summary

    def _submit_direct_orders(self, state, command, first_result, chat, submit, record_reply):
        receipts = []
        current_cmd = command
        current_result = first_result
        for _ in range(10):
            order = current_result.get("order") or {}
            if (not order.get("quantity") or not order.get("limit_price")
                    or current_result.get("requires_explicit_confirmation")):
                receipts.append(self._chat_reply(state, current_cmd, current_result, origin=command))
                break
            prefix = current_result.get("sizing_note", "")
            try:
                submit_result = submit(state["thread"], current_cmd, current_cmd, order)
            except LocalSandboxError as exc:
                receipts.append("\n".join(filter(None, (prefix, self._chat_error_text(exc)))))
                break
            ticket = submit_result.get("order") or {}
            status = submit_result.get("status")
            formatted = self._format_order_submission(
                submit_result, order, summary_prefix=prefix, name=current_result.get("symbol_name"),
            )
            receipts.append(self._chat_reply(state, current_cmd, {**submit_result, "summary": formatted}, origin=command))
            resume = current_result.get("resume")
            if not resume:
                break
            independent = bool(current_result.get("per_symbol_results"))
            ready = status == "FILLED" or (independent and status == "PENDING")
            if not ready:
                if status == "PENDING":
                    receipts.append("本笔委托尚未全部成交，后续依赖指令未继续提交。")
                else:
                    receipts.append("剩余指令未提交。")
                break
            if ticket.get("side") == "SELL" and not independent:
                try:
                    net = _actual_net_proceeds(submit_result)
                except (InvalidOperation, KeyError, TypeError, ValueError):
                    receipts.append("实际净到账金额待核对，剩余指令未提交。")
                    break
                resume = {**resume, "actual_net_proceeds": net}
            followup = "WX-" + _digest("continue", current_cmd)
            try:
                thread, next_result = self._chat_continuation(state, command, followup, resume, chat)
                state["thread"] = thread
                record_reply(thread, followup)
            except (OSError, ValueError) as exc:
                _LOG.warning("Weixin order continuation failed (%s)", type(exc).__name__)
                receipts.append("剩余指令未继续。请单独发送剩余委托。")
                break
            if (next_result.get("kind") == "ACTION_CONFIRM" and next_result.get("action") == "order"
                    and not next_result.get("requires_explicit_confirmation")):
                current_cmd = followup
                current_result = next_result
                continue
            receipts.append(self._chat_reply(state, followup, next_result, origin=command))
            break
        return "\n".join(filter(None, receipts))

    def _chat_reply(self, state, command, result, *, message="", origin=None):
        from aq_next.unified_memory import entity_focus
        focus = entity_focus(result)
        if result.get("card") and state.get("binding"):
            focus.pop("last_research_symbol", None)
        round_seq = state.get("messages", {}).get(origin or command, {}).get("round_seq", 0)
        _update_focus(state, focus, round_seq)
        return _mobile_text(self._build_chat_reply(state, command, result, message=message, round_seq=round_seq))

    def _build_chat_reply(self, state, command, result, *, message="", round_seq=0):
        summary = _research_reply_text(result)
        batch_rows = result.get("per_symbol_results")
        if isinstance(batch_rows, list) and batch_rows and "逐票状态：" not in summary:
            labels = {"NOT_STARTED": "待处理", "AWAITING_CONFIRMATION": "待确认",
                      "REJECTED": "被拒绝", "RETRY_PENDING": "等待重试"}
            details = "；".join(
                f"{row.get('name') or row['symbol']}（{row['symbol']}）{row['quantity']}股："
                f"{labels.get(row.get('status')) or _order_status_text(row, row.get('status'))}"
                for row in batch_rows
            )
            summary += "\n逐票状态：" + details + "。"
        retry_symbols = result.get("retry_symbols") or []
        if retry_symbols and "可发送「重试失败项」" not in summary:
            summary += "\n可发送「重试失败项」仅重新确认被拒绝的标的：" + "、".join(retry_symbols) + "。"
        if result.get("kind") == "CANDIDATE_CONFIRM":
            candidates = result.get("candidates") or []
            symbols = "、".join(dict.fromkeys(
                f"{row.get('name') or row['symbol']}（{row['symbol']}）"
                for row in candidates[:12] if row.get("symbol")
            ))
            if symbols:
                return summary + f"\n候选 {symbols}\n请带上选定的证券代码重新发送指令。"
            return summary
        confirmation_text = (result.get("confirmation") or {}).get("confirmation_text")
        if confirmation_text and confirmation_text not in summary:
            summary += f"\n回复：{confirmation_text}"
        sync_cooldown = result.get("cooldown")
        if sync_cooldown:
            return _cooldown_notice(state, {**sync_cooldown, "text": summary})
        sync_proposal = result.get("proposal")
        if isinstance(sync_proposal, dict) and sync_proposal.get("proposal_id") and result.get("kind") != "ACTION_CONFIRM":
            orders = state["orders"]
            now = time.time()
            _prune_order_cache(orders, now)
            existing = next(
                (k for k, v in orders.items()
                 if v.get("action") == "proposal"
                 and v.get("proposal_id") == sync_proposal["proposal_id"]
                 and "receipt" not in v and v["expires_at"] > now),
                None,
            )
            code = existing or _new_code(orders)
            if existing is None:
                orders[code] = {
                    "action": "proposal",
                    "proposal_id": sync_proposal["proposal_id"],
                    "expires_at": now + CONFIRM_SECONDS,
                    "summary": summary[:200],
                }
            if f"批准 {code}" not in summary:
                summary += f"\n可直接回复「确认」批准或「取消」忽略，也可回复：批准 {code}"
            return summary
        if result.get("kind") != "ACTION_CONFIRM":
            brief = result.get("weixin_brief")
            if isinstance(brief, str) and brief.strip() and not (batch_rows or retry_symbols or confirmation_text):
                if re.search(r"详报|详情|详细|完整|全文|Markdown", message, re.I):
                    return result.get("markdown") or summary
                if state.get("binding") and (refs := self._archived_report_refs([result.get("card")])):
                    for ref in refs:
                        ref["round_seq"] = round_seq
                    _queue_text(state, "ASYNC-" + command + "-report", brief, report_refs=refs)
                    return "研报已生成，稍后发到本对话。"
                return brief
            return summary
        action = result.get("action")
        if action == "full_auto":
            return summary + "\n请在桌面本地沙盒首页使用「启动全自动模拟」。"
        if action == "undo_full_auto":
            return summary + "\n请在桌面本地沙盒对话中发送「撤销刚才的操作」，核对后点击「撤销并恢复全自动」。"
        if action == "cancel_orders":
            orders = state["orders"]
            _prune_order_cache(orders, time.time())
            code = _new_code(orders)
            order_ids = [row["order_id"] for row in result["orders"]]
            orders[code] = {"action": action, "order_ids": order_ids, "expires_at": time.time() + CONFIRM_SECONDS}
            return summary + f"\n待撤委托：{'、'.join(order_ids)}。10 分钟内可回复「继续撤单」或「确认 {code}」。放弃请回复「取消」。"
        if action in _WEIXIN_CONFIRMABLE:
            orders = state["orders"]
            _prune_order_cache(orders, time.time())
            code = _new_code(orders)
            ticket = {"action": action, "expires_at": time.time() + CONFIRM_SECONDS,
                      "summary": result.get("summary") or summary}
            if action == "clear_watchlist":
                ticket["symbols"] = list(result.get("clear_watchlist_symbols") or result.get("watched_symbols") or ())
                if not ticket["symbols"]:
                    return summary + "\n当前没有可清空的自选，无需确认。"
            elif action == "adjust_cash":
                ticket["payload"] = dict(result.get("payload") or {})
            elif action == "corporate_action":
                ticket["payload"] = dict(result.get("payload") or {})
            elif action == "scheduled_task_confirm":
                ticket["command"] = dict(result.get("command") or {})
            orders[code] = ticket
            hint = ("只有 1 项待确认时无需输入编号，可直接回复「确认」或「取消」。\n"
                    f"也可精确回复：确认 {code}")
            return summary + "\n" + hint
        if action == "cooldown_cancel":
            return _cooldown_notice(state, {**result, "text": summary})
        if action != "order":
            if result.get("confirmation_text") or "确认清空自选" in summary:
                return summary
            return summary + "\n请在桌面本地沙盒对话中核对后完成确认。"
        order = result["order"]
        if not order.get("quantity") or not order.get("limit_price"):
            side = "买入" if order["side"] == "BUY" else "卖出"
            quantity = order.get("quantity") or "[股数]"
            price = order.get("limit_price") or "[每股限价]"
            missing = [label for key, label in (("quantity", "股数"), ("limit_price", "每股限价"))
                       if not order.get(key)]
            return (summary + f"\n还需填写{'和'.join(missing)}。"
                    f"请替换方括号里的内容后发送：{side} {order['symbol']} {quantity} 股，限价 {price} 元。")
        orders = state["orders"]
        now = time.time()
        _prune_order_cache(orders, now)
        if sum("receipt" not in row and row["expires_at"] > now for row in orders.values()) >= MAX_PENDING_ORDERS:
            return summary + "\n当前待确认委托较多，未新增委托。请先处理现有确认码或等待其过期。"
        code = _new_code(orders)
        name = result.get("symbol_name", "")
        orders[code] = {"command": command, "payload": order, "name": name, "expires_at": now + CONFIRM_SECONDS}
        estimated_fee = ((result.get("preflight") or {}).get("fees") or {}).get("total")
        fee_note = f" · 预估费用 ¥{estimated_fee}" if estimated_fee is not None else ""
        rest = ""
        if result.get("resume"):
            orders[code]["resume"] = result["resume"]
            orders[code]["independent_tickets"] = bool(batch_rows)
            rest = ("\n本笔委托受理后，将继续确认下一只股票。"
                    if batch_rows else "\n本笔委托全部成交后，才会继续处理剩余指令。")
        return (
            f"{summary}\n沙盒委托 · {name} {order['symbol']} · {'买入' if order['side'] == 'BUY' else '卖出'} · "
            f"{order['quantity']} 股 · 限价 ¥{order['limit_price']}/股{fee_note}{rest}\n"
            f"10 分钟内可直接回复「确认」，或回复：确认 {code}"
        )

    def _deliver_async_result(self, command, binding, claim_id, original_text, box, pending, chat, submit, record_reply):
        with self._lease.operation(), self._lock:
            try:
                state = self._read_claimed_state(command, binding, claim_id)
            except _WeixinReplyAborted:
                return
            history_command, is_receipt = command, False
            queued = False
            try:
                if "error" in box:
                    raise box["error"]
                thread, result = box["value"]
                reply_text, history_command, is_receipt = self._apply_chat_result(
                    state, original_text, command, thread, result, pending, chat, submit, record_reply,
                )
                queued = self._queue_scheduled_reply(state, result, reply_text)
            except _WeixinReplyAborted:
                return
            except Exception as exc:
                reply_text = self._chat_error_text(exc)
            self._clear_empty_menu(state)
            row = state["messages"][command]
            if not queued:
                _queue_text(state, f"ASYNC-{command[:24]}", reply_text)
            if is_receipt or "reply" not in row:
                row["reply"] = reply_text
            if state.get("thread") and history_command and not contains_sensitive_home_text(original_text):
                row["reply_history"] = {"thread": state["thread"], "command": history_command,
                                        "message": original_text, "reply": reply_text, "receipt": is_receipt}
            self._save(state)
            self._flush_reply_history(state, record_reply)

    def _archived_report_refs(self, cards):
        from aq_next.execution_card import read_execution_card

        refs = []
        for card in cards:
            if not card or not card.get("card_id") or not card.get("symbol"):
                continue
            try:
                archived = read_execution_card(self._profile_root, symbol=card["symbol"], card_id=card["card_id"])
            except (FileNotFoundError, ValueError):
                continue
            refs.append({"card_id": archived["card_id"], "symbol": archived["symbol"], "name": archived.get("name"),
                         "created_at": archived.get("created_at")})
        return refs

    def _read_research_report(self, state, number):
        from aq_next.execution_card import read_execution_card, render_execution_card_markdown

        refs = state.get("last_research_report") or []
        if not refs:
            return "当前会话还没有成功送达的研报。研报送达后可回复「详报」。"
        index = int(number) - 1 if number else 0 if len(refs) == 1 else -1
        if not 0 <= index < len(refs):
            choices = "\n".join(f"{i}．{ref['name'] or ref['symbol']}（{ref['symbol']}）"
                                for i, ref in enumerate(refs, 1))
            return f"上次送达的研报\n{choices}\n回复「详报 1」或对应编号。"
        ref = refs[index]
        try:
            card = read_execution_card(self._profile_root, symbol=ref["symbol"], card_id=ref["card_id"])
        except (OSError, ValueError):
            return f"研报 {ref['card_id']} 的本地归档暂不可读，请核对原报告文件。"
        return _mobile_text(render_execution_card_markdown(card))

    def _accept_advisor_research(self, state, text, command, chat, pending, record_reply, *,
                                 history_text=None, compound=None, research=None):
        from aq_next.sandbox_agent_runtime import agent_stream
        from aq_next.agent_task_dispatch import research_status_for_result, shared_dispatch_center

        thread = state["thread"]
        center = shared_dispatch_center(self._profile_root, profile_lease=self._lease)
        symbols = compound["command"]["symbols"] if compound else []
        if research is not None and not symbols:
            from aq_next.ashare_symbol_resolver import AshareSymbolResolver

            mentions = AshareSymbolResolver(self._profile_root, allow_network=False).extract_mentions_from_text(text)
            symbols = [item["symbol"] for item in mentions["resolved"]]

        def run(task, cancelled, progress):
            projection = {}
            with self._lease.operation(), agent_stream(None, cancelled):
                if research is not None and (task["symbols"] or re.search(r"持仓|自选|(?:这|那)几只|(?:刚才|上次).{0,8}推荐", text)):
                    result_thread = thread
                    result = research({**task, "thread_id": thread}, cancelled, progress)
                    projection = result
                    reply = result["weixin_brief"]
                    refs = self._archived_report_refs(item["card"] for item in result["execution_cards"])
                    if result.get("research_detail"):
                        reply = "\n\n".join(filter(None, (reply, result["research_detail"])))
                else:
                    progress("research", 20)
                    result_thread, result = chat(thread, text, command, pending_confirmations=pending)
                    refs = self._archived_report_refs([result.get("card")])
                    reply = result.get("weixin_brief") if refs else _mobile_text(_research_reply_text(result))
                research_status = research_status_for_result(result)
                if contains_sensitive_home_text(reply):
                    raise LocalSandboxError("AGENT_INVALID_RESPONSE", "研判结果包含敏感内容，请去掉凭据后重新发起。")
                if not cancelled.is_set() and result_thread:
                    record_reply(result_thread, command, message=history_text or text, reply=reply, receipt=False)
            return {**projection, "reply": reply, "research_status": research_status, "report_refs": refs}

        task = center.submit_task(
            goal=text, role_key="researcher", origin_channel="weixin", runner=run,
            symbols=symbols,
        )
        task_id = task["task_id"]
        state["messages"][command]["dispatch_id"] = task_id
        _update_focus(state, {"last_dispatch_id": task_id}, state["messages"][command].get("round_seq", 0))
        self._save(state)
        running = center.get_task(task_id)["status"] == "RUNNING"
        progress = "，正在查资料" if running else ""
        if compound:
            return f"已受理后台研判 {task_id}{progress}。完成后会把结果发回本对话。"
        return f"已受理 {task_id}{progress}。完成后会把结果发到微信。"

    def _queue_advisor_results(self, state):
        from aq_next.agent_task_dispatch import shared_dispatch_center

        waiting = [row for row in state["messages"].values()
                   if row.get("dispatch_id") and not row.get("dispatch_enqueued")]
        if not waiting:
            return False
        center = shared_dispatch_center(self._profile_root, profile_lease=self._lease)
        center.recover_interrupted()
        changed = False
        for row in waiting:
            task_id = row["dispatch_id"]
            task = center.get_task(task_id)
            if task and task["status"] in {"QUEUED", "RUNNING"}:
                continue
            reply = (task.get("result") or {}).get("reply") if task else None
            if not reply:
                if task and task["status"] == "CANCELLED":
                    reply = "研判已取消。如仍需研究，可重新发送原请求。"
                elif task:
                    error = task.get("error")
                    reason = task.get("error_detail") or {
                        "OSError": "本地派发记录或研报写入失败，请检查工作区写入权限",
                        "ValueError": "研判请求或本地配置未通过校验，请核对标的与模型设置",
                        "SUBAGENT_WRITE_FORBIDDEN": "研判结果触及委托写入，已拦截",
                    }.get(error, error or "未取得研究结果")
                    reply = f"研判未完成。原因：{reason}。可按提示处理后重新发送原请求。"
                else:
                    reply = "派发中心已无该任务记录。如仍需研究，可重新发送原请求。"
            delivery_id = "ASYNC-" + task_id
            refs = ((task or {}).get("result") or {}).get("report_refs")
            for ref in refs or ():
                ref["round_seq"] = row.get("round_seq", 0)
                if "round_ns" in row:
                    ref["round_ns"] = row["round_ns"]
            _queue_text(state, delivery_id, f"{reply}\n\n研判编号 {task_id}", report_refs=refs)
            row["dispatch_enqueued"] = True
            changed = True
        return changed

    def _poll(self, state, events, events_since=None):
        binding = state.get("binding")
        if not binding:
            return {"deliveries": []}
        deliveries = state["deliveries"]
        changed = self._queue_advisor_results(state)
        if state.get("sandbox_account"):
            team_store = self._team_store(state)
            channel = self._scheduled_channel(state)
            with team_store._lock:
                team = team_store._load_unlocked()
        else:
            team = {"scheduled_task_runs": []}
            channel = {"binding_key": None, "ready": False}
        enabled = state["notifications_enabled"]
        seen_events = state["seen_events"] if enabled else ()
        seen = set(seen_events)
        current = {}
        cursor = None
        if enabled:
            cursor = next((key for key in reversed(seen_events) if key.startswith("SBX-F-")), None)
            current = events_since(cursor) if events_since is not None else events()
        for run in team["scheduled_task_runs"]:
            key = run.get("fallback_key")
            if not key:
                continue
            pending = [row for row in deliveries.values() if row.get("fallback_key") == key]
            if (run.get("fallback_delivery_status") != "PENDING"
                    or run.get("fallback_binding_key") != channel["binding_key"] or not channel["ready"]):
                if run.get("fallback_delivery_status") == "PENDING" and not run.get("fallback_error"):
                    record_scheduled_fallback_delivery(team_store, key, error="WEIXIN_FALLBACK_CHANNEL_UNAVAILABLE")
                if (run.get("fallback_delivery_status") != "PENDING"
                        or run.get("fallback_binding_key") != channel["binding_key"]):
                    for row in pending:
                        del deliveries[row["id"]]
                        changed = True
                continue
            if not run.get("delivery_ready"):
                continue
            acknowledged = set(run.get("delivery_acknowledged") or ())
            parts = scheduled_delivery_parts(run)
            for row in pending:
                if row["id"] not in parts or row["id"] in acknowledged:
                    del deliveries[row["id"]]
                    changed = True
            for event_id, text in parts.items():
                if event_id in acknowledged:
                    continue
                if event_id.startswith(("COOLDOWN-", "PROP-")):
                    if event_id in current and (event_id in deliveries or event_id not in seen):
                        continue
                row = deliveries.get(event_id)
                if row is None:
                    deliveries[event_id] = {"id": event_id, **binding, "text": _mobile_text(text),
                                            "fallback_key": key, "fallback_only": True}
                    changed = True
                elif row.get("fallback_key") != key:
                    # Reuse the exact envelope, including text, if the main send may be in flight.
                    row["fallback_key"] = key
                    if row.pop("retry_at", None) is not None:
                        row["fallback_only"] = True
                    changed = True
        if not state["notifications_enabled"]:
            if changed:
                self._save(state)
            return {"deliveries": _ready_deliveries(deliveries, async_only=True)}
        inactive_actions = set()
        scheduled_segments = {}
        for run in team["scheduled_task_runs"]:
            status = run.get("delivery_status")
            if not status or run.get("delivery_mode") in {"SYNC_REPLY", "WEIXIN_REPLY"}:
                continue
            parts = scheduled_delivery_parts(run)
            first = next(iter(parts))
            if len(parts) > (2 if run.get("advisor_brief") else 1):
                scheduled_segments.update({key: (first, number) for number, key in enumerate(parts, 1)})
            wrong_binding = bool(run.get("weixin_binding_key") and run["weixin_binding_key"] != channel["binding_key"])
            if status not in {"PENDING", "FAILED"} or not run.get("delivery_ready") or wrong_binding:
                for event_id in parts:
                    if status == "FALLBACK_SENT" and not wrong_binding:
                        if (run.get("fallback_delivery_status") == "PENDING" and
                                deliveries.get(event_id, {}).get("fallback_key") == run.get("fallback_key")):
                            current.pop(event_id, None)
                            continue
                        if (event_id.startswith(("COOLDOWN-", "PROP-")) and run.get("delivery_ready")
                                and event_id in current):
                            continue
                        inactive_actions.add(event_id)
                    current.pop(event_id, None)
                    # The desktop fallback can win while these deliveries are in flight.
                    if (status != "FALLBACK_SENT" or wrong_binding
                            or run.get("fallback_delivery_status") in {"DELIVERED", "SUPERSEDED"}) and event_id in deliveries:
                        del deliveries[event_id]
                        changed = True
            elif (run.get("advisor_brief") or len(parts) > 1) and first in current:
                current.update(parts)
            for acknowledged in run.get("delivery_acknowledged") or ():
                current.pop(acknowledged, None)
                if acknowledged in deliveries:
                    del deliveries[acknowledged]
                    changed = True

        alert_times = dict(state.get("alert_delivery_until") or {})
        window = ALERT_COOLDOWN_SECONDS
        rule_windows = {row["rule_id"]: row.get("cooldown_seconds") or window
                        for row in team.get("intraday_alerts") or ()}
        oldest_observed = None
        for row in team.get("intraday_alert_events") or ():
            event_id = row["event_id"]
            observed = datetime.fromisoformat(row["observed_at"]).timestamp()
            oldest_observed = observed if oldest_observed is None else min(oldest_observed, observed)
            if event_id in seen or event_id not in current:
                continue
            key = _alert_key(row)
            if observed < alert_times.get(key, float("-inf")):
                seen.add(event_id)
            else:
                alert_times[key] = observed + rule_windows.get(row.get("rule_id"), window)
        if oldest_observed is not None:
            # Keep cooldowns that can still overlap the retained observation history.
            alert_times = {key: stamp for key, stamp in alert_times.items() if stamp > oldest_observed}
        if alert_times != state.get("alert_delivery_until", {}):
            state["alert_delivery_until"] = alert_times
            changed = True
        fresh = {event_id: text for event_id, text in current.items() if event_id not in seen}
        for event_id, event in fresh.items():
            if isinstance(event, dict) and "cooldown_id" in event:
                text = _cooldown_notice(state, event)
            elif isinstance(event, dict) and "proposal_id" in event:
                text = _proposal_notice(state, event)
            else:
                text = _mobile_text(event)
            deliveries[event_id] = {"id": event_id, **binding, "text": text}
        for event_id, (group, number) in scheduled_segments.items():
            if event_id in deliveries:
                deliveries[event_id].update(message_group=group, part_number=number)
        if fresh or seen != set(state["seen_events"]) or changed:
            state["seen_events"] = list(current)
            if events_since is not None:
                latest_fill = next((key for key in reversed(current) if key.startswith("SBX-F-")), cursor)
                state["seen_events"] = [key for key in current if not key.startswith("SBX-F-")]
                if latest_fill:
                    state["seen_events"].append(latest_fill)
            self._save(state)
        return {"deliveries": _ready_deliveries(deliveries, inactive_actions)}

    def _ack(self, state, payload):
        if (set(payload) not in ({"id", "ok"}, {"id", "ok", "error"})
                or not _identifier(payload["id"]) or type(payload["ok"]) is not bool
                or ("error" in payload and not isinstance(payload["error"], str))):
            raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
        delivery_id = payload["id"]
        if delivery_id not in state["deliveries"]:
            return {"ok": True}
        now = int(time.time())
        retry_at = None
        delivery = state["deliveries"][delivery_id]
        fallback_key = delivery.get("fallback_key")
        fallback_only = delivery.get("fallback_only", False)
        error = None if payload["ok"] else "WEIXIN_DELIVERY_FAILED"
        if error and re.fullmatch(r"WEIXIN_[A-Z0-9_]{1,64}", payload.get("error") or ""):
            error = payload["error"]
        if delivery_id.startswith(("TASKRUN-", "COOLDOWN-", "PROP-", "ASYNC-TASKRUN-")):
            acknowledge_scheduled_delivery(self._team_store(state), delivery_id, error=error,
                                          fallback_only=fallback_only)
        if payload["ok"]:
            del state["deliveries"][delivery_id]
            if (report_id := delivery.get("report_delivery_id")) and not any(
                    row.get("report_delivery_id") == report_id for row in state["deliveries"].values()):
                refs = delivery["report_refs"]
                previous = state.get("last_research_report") or []
                def report_order(items):
                    return max(((ref.get("round_seq", 0), ref.get("round_ns", 0),
                                 datetime.fromisoformat(ref["created_at"]).timestamp() if ref.get("created_at") else 0)
                                for ref in items), default=(-1, 0, 0))
                if report_order(refs) > report_order(previous):
                    state["last_research_report"] = refs
                    _update_focus(state, {"last_research_symbol": refs[0]["symbol"]}, refs[0].get("round_seq", 0))
        elif fallback_key and not fallback_only:
            # A late main NACK leaves this part ready for its first fallback attempt.
            delivery["fallback_only"] = True
            delivery.pop("retry_at", None)
        else:
            retry_at = now + DELIVERY_RETRY_SECONDS
            delivery["retry_at"] = retry_at
            if fallback_key:
                record_scheduled_fallback_delivery(self._team_store(state), fallback_key, error=error)
        state["last_delivery"] = {
            "id": delivery_id, "ok": payload["ok"], "at": now, "retry_at": retry_at,
            "error": error,
        }
        self._save(state)
        return {"ok": True}
