"""Single-recipient, profile-local bridge to the personal simulation sandbox."""
from __future__ import annotations

import csv
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import threading
import time

from aq_next.weixin_formatter import mobile_text as _mobile_text, report_page
from aq_next.weixin_durable_queue import (
    can_send, expire_claims, fail_delivery, prune_transport_state, requires_claim,
)
from aq_next.weixin_watchdog import bridge_heartbeat, due_daily_canary, record_bridge_poll
from aq_next.weixin_confirmation_gate import (
    HARD_ACTIONS, begin_hard_confirmation, bind_hard_ticket, hard_ticket,
    hard_ticket_is_scoped, new_code as _new_code,
)
from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.providers.secret_store import atomic_write, write_private_weixin_rendezvous
from aq_next.sandbox_dispatch_actions import order_status_text as _order_status_text

QR_MANAGEMENT = {"qr-start", "qr-status", "qr-verify", "qr-cancel"}
MANAGEMENT = {"status", "enable", "disable", "test-notification"} | QR_MANAGEMENT
BRIDGE = {"message", "poll", "claim", "ack"}
PAIRING_SECONDS = 600
CONFIRM_SECONDS = 600
DELIVERY_RETRY_SECONDS = 900
MAX_PENDING_ORDERS = 100
MAX_RETAINED_EXPIRED_ORDERS = 100
MAX_RETAINED_RECEIPTS = 100
_CODE_COMMAND = re.compile(r"(确认|批准|忽略|撤单确认|取消)\s+([0-9]{4,6}|WX-[A-Fa-f0-9]{16})")
# Confirmation cards this channel can carry all the way to execution.
_WEIXIN_CONFIRMABLE = frozenset({"clear_watchlist", "adjust_cash", "corporate_action",
                                 "sandbox_reset", "scheduled_task_confirm"})
# Bare words are a user requirement: one open item must confirm without a code.
# Only unambiguous imperatives auto-bind; conversational "好 / 可以" must not
# execute an order by itself.
_BARE_CONFIRM = re.compile(r"(?:确认|确定|同意|批准|执行|确认执行|照此执行)[。！!，,\s]*")
_BARE_CANCEL = re.compile(r"(?:取消|拦截|忽略|不确认|放弃|算了|不用了|撤回)[。！!，,\s]*")
# "确认 1" / "取消 1" picks from the enumeration we just printed.
_ORDINAL_COMMAND = re.compile(r"(确认|批准|忽略|撤单确认|取消)\s*(\d{1,2})[。！!]?")


def _bare_candidates(orders, now):
    """Open items a bare 确认/取消 may act on, newest first.

    Expired, invalidated and already-executed entries are excluded so a bare
    word can never re-fire a completed order.
    """
    rows = []
    for code, order in orders.items():
        if order.get("invalidated"):
            continue
        if order.get("receipt") and not order.get("resume") and order.get("order_status") != "PENDING":
            continue
        if order["expires_at"] <= now and not order.get("order_id"):
            continue
        action = order.get("action", "order")
        label = {
            "proposal": "待审提案",
            "cancel_orders": "待撤委托",
            "cooldown_cancel": "冷静期待执行任务",
            "scheduled_task_confirm": "待确认定时任务",
        }.get(action, "待确认模拟委托")
        payload = order.get("payload") or {}
        detail = " ".join(str(payload[key]) for key in ("symbol", "side", "quantity", "limit_price")
                          if payload.get(key) not in (None, ""))
        rows.append({"code": code, "action": action, "label": label, "detail": detail,
                     "summary": order.get("summary") or ""})
    return rows


def _confirmation_scope(state):
    binding = state.get("binding") or {}
    scope = (state.get("sandbox_account"), binding.get("account_id"), binding.get("sender_id"),
             state.get("binding_generation"))
    return scope if all(isinstance(value, str) and value for value in scope) else ()


def _seal_ticket(state, row, command=None):
    return bind_hard_ticket(row, scope=_confirmation_scope(state), origin_command=command)


def _proposal_notice(state, event):
    now = time.time()
    orders = state["orders"]
    proposal_id = event["proposal_id"]
    existing = next((code for code, row in orders.items() if row.get("proposal_id") == proposal_id
                     and row.get("exact_code") and row["expires_at"] > now and "receipt" not in row
                     and hard_ticket_is_scoped(row, _confirmation_scope(state))), None)
    code = existing or _new_code(orders, hard=True)
    if not existing:
        _prune_order_cache(orders, now)
        orders[code] = _seal_ticket(state, {"action": "proposal", "proposal_id": proposal_id, **hard_ticket(now)})
    return f"{event['text']}\n90 秒内回复：确认 {code} 或 忽略 {code}"


def _cooldown_notice(state, event):
    now = time.time()
    orders = state["orders"]
    cooldown_id = event["cooldown_id"]
    existing = next((code for code, row in orders.items() if row.get("cooldown_id") == cooldown_id
                     and row["expires_at"] > now and "receipt" not in row), None)
    code = existing or _new_code(orders)
    if not existing:
        _prune_order_cache(orders, now)
        orders[code] = {
            "action": "cooldown_cancel",
            "cooldown_id": cooldown_id,
            "task_id": event.get("task_id"),
            "expires_at": now + CONFIRM_SECONDS,
            "summary": event.get("text") or "",
        }
    return f"{event['text']}\n可直接回复「取消」拦截（也可回复：取消 {code}）。"


class PersonalWeixinError(ValueError):
    def __init__(self, code, status=400):
        super().__init__(code)
        self.code = code
        self.status = status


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


def _apply_confirmation_correction(state, previous, result, now):
    orders = state["orders"]
    updates = result.get("pending_confirmations")
    if not isinstance(updates, list):
        return ""
    updated = {item["id"]: item for item in updates}
    replacements = []
    for item in previous:
        code = item["id"]
        order = orders[code]
        if item["status"] != "draft":
            continue
        terms = updated.get(code)
        if terms is None:
            order.update(invalidated=True, expires_at=now)
            continue
        edits = {key: terms[key] for key in ("quantity", "limit_price")
                 if key in terms and str(terms[key]) != str(item.get(key))}
        if edits:
            replacement = _new_code(orders, hard=True)
            if order.get("confirmation_claimed"):
                continue
            orders[replacement] = _seal_ticket(
                state, {**order, "payload": {**order["payload"], **edits}, **hard_ticket(now)},
            )
            order.update(invalidated=True, expires_at=now)
            payload = orders[replacement]["payload"]
            replacements.append(
                f"沙盒委托 · {order.get('name', '')} {payload['symbol']} · {'买入' if payload['side'] == 'BUY' else '卖出'} · "
                f"{payload['quantity']} 股 · 限价 ¥{payload['limit_price']}/股\n回复：确认 {replacement}",
            )
    return "\n" + "\n".join(replacements) if replacements else ""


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
    def __init__(self, profile_root, lease, *, async_timeout: float | None = None):
        self._lease = lease
        self._lock = threading.RLock()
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

    def _write(self, path, value):
        atomic_write(path, json.dumps(value, ensure_ascii=True).encode(), profile_lease=self._lease)

    def _save(self, state):
        self._write(self._state_path, {**state, "schema": "AQN-PERSONAL-WEIXIN/1"})

    def _publish(self, state, base_url):
        if (not re.fullmatch(r"http://127\.0\.0\.1:[1-9]\d{0,4}", base_url)
                or int(base_url.rsplit(":", 1)[1]) > 65535):
            raise PersonalWeixinError("PERSONAL_WEIXIN_ADDRESS_INVALID", 503)
        if not self._protected:
            self._lease.assert_store_path(self._state_path)
            _protect_directory(self._state_path.parent)
            self._protected = True
        token = secrets.token_urlsafe(32)
        state["token_digest"] = _digest(token)
        self._save(state)
        write_private_weixin_rendezvous(self.connection_file, base_url, token, profile_lease=self._lease)
        self._base_url = base_url

    def refresh(self, base_url, current_account=None):
        with self._qr_lock:
            with self._lease.operation(), self._lock:
                state = self._read()
                if state["enabled"] and self._base_url != base_url:
                    self._publish(state, base_url)
            if current_account is None or not state.get("managed_gateway"):
                return
            account = current_account()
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
            "daily_canary": state.get("last_daily_canary") if matches_account else None,
            "bridge_heartbeat": bridge_heartbeat(state, time.time()) if matches_account else "UNOBSERVED",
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
                    state["binding_generation"] = secrets.token_hex(16)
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
                        state["deliveries"] = {}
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
                write_private_weixin_rendezvous(self.connection_file, None, None, profile_lease=self._lease)
                self._base_url = None
            elif action == "status" and state["enabled"] and self._base_url != base_url:
                self._publish(state, base_url)
            return self._status(state, sandbox_account)

    def conversation_thread(self, sandbox_account):
        # Read the atomically published binding without waiting for a chat turn.
        with self._lease.operation():
            state = self._read()
            if state.get("enabled") and state.get("binding") and state.get("sandbox_account") == sandbox_account:
                return state.get("thread")
            return None

    def notifications_ready(self, sandbox_account):
        # Atomic snapshot; desktop chat can already hold its conversation lock here.
        with self._lease.operation():
            state = self._read()
            return bool(state.get("enabled") and state.get("binding") and state.get("notifications_enabled")
                        and state.get("sandbox_account") == sandbox_account)

    def notification_thread(self, sandbox_account):
        with self._lease.operation():
            state = self._read()
            if (state.get("enabled") and state.get("binding") and state.get("notifications_enabled")
                    and state.get("sandbox_account") == sandbox_account):
                return state.get("thread")
            return None

    def latest_research_delivery(self, thread, sandbox_account):
        with self._lease.operation():
            state = self._read()
            if (state.get("enabled") and state.get("binding") and state.get("thread") == thread
                    and state.get("sandbox_account") == sandbox_account):
                return state.get("latest_research_delivery")
        return None

    def pending_for_thread(self, thread, sandbox_account):
        with self._lease.operation(), self._lock:
            state = self._read()
            if state.get("thread") == thread and state.get("binding") and state.get("sandbox_account") == sandbox_account:
                return _confirmation_projection(state["orders"], time.time())
            return None

    def bridge(self, action, payload, authorization, *, sandbox_account, events, chat, submit, open_thread, record_reply,
               events_since=None, decide=None, report_lookup=None, enqueue=None, finish_thread=None, canary=None,
               model_directory_canary=None):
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
                return self._message(state, payload, events, chat, submit, open_thread, record_reply, decide, report_lookup, enqueue, finish_thread)
            if action == "claim":
                return self._claim_delivery(state, payload)
            if action == "ack":
                return self._ack(state, payload)
            if action != "poll" or payload:
                raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
            previous = state.get("last_daily_canary")
            result = self._poll(state, events, events_since, canary)
            started = state.get("last_daily_canary")
            scope = (state.get("token_digest"), state.get("binding"), sandbox_account)
        if model_directory_canary is not None and started is not previous:
            threading.Thread(target=self._check_daily_model_directories, daemon=True, name="weixin-model-canary",
                             args=(scope, started["day"], model_directory_canary)).start()
        return result

    def _check_daily_model_directories(self, scope, day, check):
        # The provider call runs without the bridge/lease locks. Its metadata
        # belongs to the exact day and sandbox binding that queued the probe.
        def current(state):
            return state.get("enabled") and state.get("notifications_enabled") and (
                state.get("token_digest"), state.get("binding"), state.get("sandbox_account")) == scope and (
                state.get("last_daily_canary") or {}).get("day") == day
        try:
            with self._lease.operation(), self._lock:
                if not current(self._read()):
                    return
            evidence = check()
            with self._lease.operation(), self._lock:
                state = self._read()
                if current(state):
                    state["last_daily_canary"]["model_directory"] = {"observed_at": int(time.time()), **evidence}
                    self._save(state)
        except (OSError, ValueError, RuntimeError):
            # Shutdown or rebinding may invalidate the receipt. Leave it absent.
            return

    def _message(self, state, payload, events, chat, submit, open_thread, record_reply, decide, report_lookup=None, enqueue=None, finish_thread=None):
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
            reply = previous.get("reply")
            if not reply and enqueue is not None and state.get("thread"):
                reply = enqueue(state["thread"], command, text, existing_only=True)
            return _reply(reply or (
                "这条消息已接收，结果待核对。请在桌面沙盒的「个人微信会话」和「账本」核对回执或委托，核对前请勿重发。"
            ))

        if not binding:
            match = re.fullmatch(r"绑定\s+([A-Fa-f0-9]{8})", text)
            if (not match or time.time() >= state["pairing_expires_at"]
                    or not hmac.compare_digest(state["pairing_digest"], _digest(match[1].upper()))):
                raise PersonalWeixinError("PERSONAL_WEIXIN_PAIRING_REJECTED", 403)
            state["binding"] = identity
            state["binding_generation"] = secrets.token_hex(16)
            state.pop("pairing_digest")
            state.pop("pairing_expires_at")
            if state["notifications_enabled"]:
                state["seen_events"] = [key for key, event in events().items() if isinstance(event, str)]
            result = "已绑定个人微信。可以直接发送「看看我的自选和持仓」。"
        else:
            # Upgraded installations may keep the pairing, but old unscoped
            # confirmation cards are never promoted to current authority.
            if not state.get("binding_generation"):
                state["binding_generation"] = secrets.token_hex(16)
            # Persist the claim before executing commands against a separate store.
            # In-flight claims remain fenced after a restart.
            now = time.time()
            prune_transport_state(state, now)
            state["messages"][command] = {"fingerprint": fingerprint, "at": now}
            # Keep the established prompt retry for fill/alert notices only.
            # New messages never reset task-report backoff or ambiguous send claims.
            for delivery_id, delivery in state["deliveries"].items():
                if not requires_claim(delivery_id):
                    delivery.pop("retry_at", None)
            last_delivery = state.get("last_delivery")
            if last_delivery and not requires_claim(last_delivery["id"]):
                last_delivery["retry_at"] = None
            self._save(state)
            history_command, is_receipt = command, False
            try:
                if text and not text.startswith("绑定") and not state.get("thread"):
                    state["thread"] = open_thread()
                    self._save(state)
                if text == "/new" and finish_thread is not None:
                    old = state["thread"]
                    finish_thread(old)
                    state["thread"] = open_thread()
                    state.pop("report_cursor", None)
                    state.pop("latest_research_delivery", None)
                    for ticket in state["orders"].values():
                        if ticket.get("action", "order") in HARD_ACTIONS and "receipt" not in ticket:
                            ticket["invalidated"] = True
                    result = "已开始新对话。保留模拟账本、计划任务和长期偏好；旧草稿未执行。"
                elif report_lookup is not None and (text == "下一页" and state.get("report_cursor")
                                                     or re.match(r"详情(?:\s|#|$)", text)):
                    result = self._report_reply(state, text, report_lookup)
                elif text in {"待审提案", "查看待审提案"}:
                    result = "\n".join(_proposal_notice(state, event) for event in events().values()
                                       if isinstance(event, dict) and "proposal_id" in event) or "当前没有待审提案。"
                elif enqueue is not None and (accepted := enqueue(state["thread"], command, text)):
                    result = accepted
                else:
                    result, history_command, is_receipt = self._execute(state, text, command, chat, submit, record_reply, decide)
            except LocalSandboxError as exc:
                result = str(exc)
                if exc.code == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED":
                    result = "请在桌面「设置 → 模型与连接」完成云端模型授权，勾选允许读取沙盒脱敏上下文，保存后重新发送。"
                if exc.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED" and result != exc.code:
                    result = f"{result}（{exc.code}）"
            if state.get("thread") and text and not text.startswith("绑定") and history_command:
                record_reply(state["thread"], history_command, message=original_text, reply=result, receipt=is_receipt)
        state["messages"][command] = {"fingerprint": fingerprint, "reply": result, "at": time.time()}
        self._save(state)
        return _reply(result)

    @staticmethod
    def _report_reply(state, text, report_lookup):
        if text == "下一页":
            cursor = state.get("report_cursor")
            if not cursor or cursor["thread"] != state.get("thread"):
                return "没有正在阅读的报告。请回复「详情 #任务号」。"
            if not cursor["more"]:
                return "已到报告末页。"
            run_id, page = cursor["run_id"], cursor["page"] + 1
        else:
            match = re.fullmatch(r"详情\s*#?([A-Fa-f0-9]{16})", text)
            if match is None:
                return "用法：详情 #任务号。"
            run_id, page = match[1].upper(), 0
        report = report_lookup(run_id, state.get("thread"))
        body, more = report_page(run_id, report, page) if report else (None, False)
        if body is None:
            state.pop("report_cursor", None)
            return "当前会话没有可回看的对应报告。"
        state["report_cursor"] = {"thread": state["thread"], "run_id": run_id, "page": page, "more": more}
        return body

    def _resolve_bare_answer(self, state, text, orders, now):
        """Bind a bare 确认/取消 (or "确认 1") to the code it obviously means."""
        bare_confirm = _BARE_CONFIRM.fullmatch(text.strip())
        bare_cancel = _BARE_CANCEL.fullmatch(text.strip())
        ordinal = _ORDINAL_COMMAND.fullmatch(text.strip())
        if not (bare_confirm or bare_cancel or ordinal):
            return None
        rows = _bare_candidates(orders, now)
        if bare_confirm or ordinal and ordinal[1] in {"确认", "批准", "撤单确认"}:
            rows = [row for row in rows if row["action"] not in HARD_ACTIONS]
            if not rows and any(row["action"] in HARD_ACTIONS for row in _bare_candidates(orders, now)):
                return "NEED_EXACT_CODE"
        if ordinal:
            index = int(ordinal[2]) - 1
            if 0 <= index < len(rows):
                return f"{ordinal[1]} {rows[index]['code']}"
            return None
        if not rows:
            return None
        if bare_confirm:
            target = [row for row in rows if row["action"] != "cooldown_cancel"] or rows
            if len(target) != 1:
                state["_bare_choice_hint"] = [
                    f"{index}. {row['label']} {row['detail']}".strip() for index, row in enumerate(target, 1)
                ]
                return None
            verb = "批准" if target[0]["action"] == "proposal" else "确认"
            return f"{verb} {target[0]['code']}"
        # Bare 取消 / 拦截: prioritize pending Tier-3 cooldown interception first!
        cooldowns = [row for row in rows if row["action"] == "cooldown_cancel"]
        target = cooldowns if cooldowns else rows
        if len(target) != 1:
            state["_bare_choice_hint"] = [f"{index}. {row['label']} {row['detail']}".strip()
                                          for index, row in enumerate(target, 1)]
            return None
        act = target[0]["action"]
        verb = "忽略" if act == "proposal" else "取消"
        return f"{verb} {target[0]['code']}"

    def _execute(self, state, text, command, chat, submit, record_reply, decide=None):
        if not text:
            return "请输入沙盒消息，例如「看看我的自选和持仓」。", None, False
        if text.startswith("绑定"):
            return "当前微信已绑定。", None, False
        orders = state["orders"]
        now = time.time()
        match = _CODE_COMMAND.fullmatch(text)
        if re.fullmatch(r"确认清空自选[。！!]?", text):
            return "请回复清空自选确认卡上的四位确认码。", command, False
        if match is None:
            resolved = self._resolve_bare_answer(state, text, orders, now)
            if resolved == "NEED_EXACT_CODE":
                return "此操作需要四位确认码，请按原卡回复「确认 1234」。", command, False
            if resolved is not None:
                # Re-enter through the normal path with the code we just bound.
                text = resolved
                match = _CODE_COMMAND.fullmatch(text)
            elif state.get("_bare_choice_hint"):
                choices = state.pop("_bare_choice_hint")
                return ("当前有多项待处理，请回复序号或编号（例如「确认 1」或「取消 1」）：\n"
                        + "\n".join(choices)), None, False
        if match:
            verb, code = match[1], match[2].upper()
            order = orders.get(code)
            if order is None:
                return f"未找到确认码 {code} 对应的委托。请核对完整编号；未知确认码不会执行。", command, False
            if order.get("invalidated"):
                return f"确认码 {code} 已因更正失效。请核对最新委托确认信息。", command, False
            expired = order["expires_at"] <= now
            action = order.get("action", "order")
            verbs = {
                "proposal": ("确认", "批准", "忽略"),
                "cancel_orders": ("确认", "撤单确认", "取消"),
                "order": ("确认", "取消"),
                "cooldown_cancel": ("取消", "确认"),
                **{key: ("确认", "取消") for key in _WEIXIN_CONFIRMABLE},
            }
            allowed = verbs.get(action, ("确认", "取消"))
            if verb not in allowed:
                return f"此码用于{'或'.join(allowed)}。请核对原提示。", command, False
            if action in HARD_ACTIONS:
                scope = _confirmation_scope(state)
                blocked = begin_hard_confirmation(
                    order, code, now, lambda: self._save(state), scope=scope, request_id=command,
                )
                if blocked is not None:
                    if (action == "order" and order.get("confirmation_claimed") and "receipt" not in order
                            and hard_ticket_is_scoped(order, scope)):
                        blocked = self._recover_order_receipt(state, order) or blocked
                    return blocked, None, False
            if action == "order" and verb == "取消":
                order["invalidated"] = True
                order["receipt"] = "已取消该笔待确认模拟委托，未下单。"
                return order["receipt"], command, False
            if action != "order":
                if "receipt" in order:
                    return order["receipt"], None, False
                if expired:
                    instruction = "发送「查看待审提案」获取新码" if action == "proposal" else "重新发起操作"
                    return f"确认码 {code} 已过期，请{instruction}。", command, False
                mapped_verb = ("批准" if action == "proposal" and verb == "确认"
                               else "忽略" if action == "proposal" and verb == "取消"
                               else verb)
                receipt = decide(order, mapped_verb)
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
            fills = result.get("fills") or []
            if order_id:
                symbol = ticket.get("symbol") or order["payload"].get("symbol")
                receipt_parts = [f"沙盒委托 {order_id}", symbol, _order_status_text(ticket, status)]
                if status == "FILLED" and ticket.get("fill_price"):
                    receipt_parts.append(f"成交价 ¥{ticket['fill_price']}")
                fill_ids = [fill["fill_id"] for fill in fills if fill.get("fill_id")]
                if fill_ids:
                    receipt_parts.append("成交编号 " + "、".join(fill_ids))
                summary = " · ".join(filter(None, receipt_parts))
            else:
                summary = result["summary"]
            receipt_text = self._chat_reply(state, command, {**result, "summary": summary})
            previous = order.get("receipt")
            order.update(receipt=receipt_text, order_id=order_id, order_status=status)
            if resume:
                independent = order.get("independent_tickets", False)
                ready = status == "FILLED" or (independent and status == "PENDING")
                if not ready:
                    if status == "PENDING":
                        order["receipt"] += "\n委托尚未全部成交，已用确认码不会再次执行。成交后请根据账本重新发送剩余指令。"
                    else:
                        order["receipt"] += "\n剩余指令未提交。"
                        del order["resume"]
                    return order["receipt"], order["command"] if previous != order["receipt"] else None, True
                self._save(state)
                if ticket.get("side") == "SELL" and not independent:
                    try:
                        notional, fees = result.get("filled_notional"), result.get("filled_fees")
                        net = (
                            Decimal(str(notional)) - Decimal(str(fees)) if notional is not None and fees is not None
                            else sum((Decimal(str(fill["notional"])) - Decimal(str(fill["fees"]["total"]))
                                      for fill in fills), Decimal("0"))
                        )
                        if not net.is_finite() or net <= 0:
                            raise InvalidOperation
                    except (InvalidOperation, KeyError, TypeError, ValueError):
                        order["receipt"] += "\n实际净到账金额待核对，剩余指令未提交。"
                        return order["receipt"], order["command"] if previous != order["receipt"] else None, True
                    resume = {**resume, "actual_net_proceeds": format(net.quantize(Decimal("0.01")), "f")}
                followup = "WX-" + _digest("continue", order["command"])
                try:
                    thread, result = chat(
                        state["thread"], resume["message"], followup, resume=resume,
                        pending_confirmations=_confirmation_projection(orders, time.time()),
                    )
                    state["thread"] = thread
                    remaining = self._chat_reply(state, followup, result)
                    record_reply(thread, followup)
                except ValueError as exc:
                    remaining = f"剩余指令未继续。{exc} 请单独发送剩余委托。"
                order["continuation_reply"] = remaining
                del order["resume"]
            if order.get("continuation_reply"):
                order["receipt"] += "\n" + order["continuation_reply"]
            return order["receipt"], order["command"] if previous != order["receipt"] else None, True
        _prune_order_cache(orders, now)
        pending = _confirmation_projection(orders, now)
        async_timeout = getattr(self, "_async_timeout", None)
        if async_timeout is not None and async_timeout > 0:
            done = threading.Event()
            box = {"scope": _confirmation_scope(state), "thread": state.get("thread")}

            def _run_chat():
                try:
                    box["value"] = chat(state.get("thread"), text, command, pending_confirmations=pending)
                except Exception as exc:
                    box["error"] = exc
                finally:
                    done.set()
                    if box.get("timed_out"):
                        self._deliver_async_result(command, text, box, submit, record_reply)

            threading.Thread(target=_run_chat, name=f"aqn-wx-async-{command[:12]}", daemon=True).start()
            if not done.wait(async_timeout):
                box["timed_out"] = True
                return "正在多源查证中，完成后直接推送结果到微信，请稍候。", None, False
            if "error" in box:
                raise box["error"]
            thread, result = box["value"]
        else:
            thread, result = chat(state.get("thread"), text, command, pending_confirmations=pending)
        state["thread"] = thread
        correction = _apply_confirmation_correction(state, pending, result, now)
        hint = state.pop("_bare_choice_hint", None)
        reply = self._chat_reply(state, command, result) + correction
        if hint:
            reply += "\n当前有 %d 项待确认，回复「确认 序号」或「确认 码」：\n%s" % (len(hint), "\n".join(hint))
        return reply, command, False

    def _recover_order_receipt(self, state, ticket):
        from aq_next.home_conversation import internal_command_key
        from aq_next.local_sandbox_paper import LocalSandboxStore

        command = ticket.get("command")
        if not isinstance(command, str):
            return None
        key = "SANDBOX-ORDER-" + internal_command_key(command)
        ledger = LocalSandboxStore(self._lease.profile_root, state["sandbox_account"])
        try:
            with ledger._lock:
                stored = ledger._load_unlocked()
                if not stored:
                    return None
                index = stored["order_command_index"].get(key)
                order = next((row for row in stored["orders"] if index and row["order_id"] == index["order_id"]), None)
                if order is None:
                    return None
                return f"已从模拟账本核对：沙盒委托 {order['order_id']} · {_order_status_text(order, order['state'])}。未重发。"
        except (OSError, ValueError, LocalSandboxError):
            return None

    def _chat_reply(self, state, command, result):
        return _mobile_text(self._build_chat_reply(state, command, result))

    def _build_chat_reply(self, state, command, result):
        summary = result["summary"]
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
        if confirmation_text and confirmation_text not in summary and result.get("action") not in HARD_ACTIONS:
            summary += f"\n回复：{confirmation_text}"
        # Synchronous Weixin run_now / tier execution: register bare 取消 / 确认 ticket
        # directly on the originating turn so the outbox never needs a second bubble.
        sync_cooldown = result.get("cooldown")
        if isinstance(sync_cooldown, dict) and sync_cooldown.get("cooldown_id"):
            orders = state["orders"]
            now = time.time()
            _prune_order_cache(orders, now)
            existing = next(
                (k for k, v in orders.items()
                 if v.get("action") == "cooldown_cancel"
                 and v.get("cooldown_id") == sync_cooldown["cooldown_id"]
                 and "receipt" not in v and v["expires_at"] > now),
                None,
            )
            code = existing or _new_code(orders)
            if existing is None:
                orders[code] = {
                    "action": "cooldown_cancel",
                    "cooldown_id": sync_cooldown["cooldown_id"],
                    "task_id": sync_cooldown.get("task_id") or (result.get("task") or {}).get("task_id"),
                    "expires_at": now + CONFIRM_SECONDS,
                    "summary": summary[:200],
                }
            if f"取消 {code}" not in summary:
                summary += f"\n可直接回复「取消」拦截，或回复：取消 {code}"
            return summary
        sync_proposal = result.get("proposal")
        if isinstance(sync_proposal, dict) and sync_proposal.get("proposal_id") and result.get("kind") != "ACTION_CONFIRM":
            orders = state["orders"]
            now = time.time()
            _prune_order_cache(orders, now)
            existing = next(
                (k for k, v in orders.items()
                 if v.get("action") == "proposal" and v.get("exact_code")
                 and v.get("proposal_id") == sync_proposal["proposal_id"]
                 and "receipt" not in v and v["expires_at"] > now
                 and hard_ticket_is_scoped(v, _confirmation_scope(state))),
                None,
            )
            code = existing or _new_code(orders, hard=True)
            if existing is None:
                orders[code] = _seal_ticket(state, {"action": "proposal", "proposal_id": sync_proposal["proposal_id"],
                                **hard_ticket(now), "summary": summary[:200]}, command)
            if f"确认 {code}" not in summary:
                summary += f"\n90 秒内回复：确认 {code} 或 忽略 {code}"
            return summary
        if result.get("kind") != "ACTION_CONFIRM":
            return summary
        action = result.get("action")
        if action == "full_auto":
            return summary + "\n请在桌面本地沙盒首页使用「启动全自动模拟」。"
        if action == "undo_full_auto":
            return summary + "\n请在桌面本地沙盒对话中发送「撤销刚才的操作」，核对后点击「撤销并恢复全自动」。"
        if action == "cancel_orders":
            orders = state["orders"]
            _prune_order_cache(orders, time.time())
            code = _new_code(orders, hard=True)
            order_ids = [row["order_id"] for row in result["orders"]]
            orders[code] = _seal_ticket(state, {"action": action, "order_ids": order_ids, **hard_ticket(time.time())}, command)
            return summary + f"\n待撤委托：{'、'.join(order_ids)}。90 秒内回复：确认 {code}"
        if action in _WEIXIN_CONFIRMABLE:
            orders = state["orders"]
            _prune_order_cache(orders, time.time())
            code = _new_code(orders, hard=True)
            ticket = {"action": action, **hard_ticket(time.time()), "summary": result.get("summary") or summary}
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
            orders[code] = _seal_ticket(state, ticket, command)
            return summary + f"\n90 秒内回复：确认 {code}"
        if action in {"cooldown_cancel"}:
            orders = state["orders"]
            _prune_order_cache(orders, time.time())
            code = _new_code(orders)
            orders[code] = {"action": action, "cooldown_id": result.get("cooldown_id"),
                            "task_id": result.get("task_id"),
                            "expires_at": time.time() + CONFIRM_SECONDS, "summary": summary}
            return summary + f"\n可直接回复「取消」拦截该次执行，或回复：取消 {code}"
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
        code = _new_code(orders, hard=True)
        name = result.get("symbol_name", "")
        orders[code] = _seal_ticket(state, {"command": command, "payload": order, "name": name, **hard_ticket(now)}, command)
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
            f"90 秒内回复：确认 {code}"
        )

    def _deliver_async_result(self, command, original_text, box, submit, record_reply):
        """Enqueue the finished reply of a slow multi-step Weixin turn into deliveries."""
        with self._lease.operation(), self._lock:
            state = self._read()
            binding = state.get("binding")
            if (not binding or _confirmation_scope(state) != box["scope"]
                    or state.get("thread") != box["thread"] or command not in state["messages"]):
                return
            if "error" in box:
                exc = box["error"]
                reply_text = (
                    "请在桌面「设置 → 模型与连接」完成云端模型授权，勾选允许读取沙盒脱敏上下文，保存后重新发送。"
                    if getattr(exc, "code", None) == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED"
                    else str(exc)
                )
            else:
                thread, result = box["value"]
                state["thread"] = thread
                reply_text = self._chat_reply(state, command, result)
                if thread:
                    try:
                        record_reply(thread, command, message=original_text, reply=reply_text, receipt=False)
                    except Exception:
                        pass
            delivery_id = f"ASYNC-{command[:24]}"
            state.setdefault("deliveries", {})[delivery_id] = {"id": delivery_id, **binding, "text": reply_text}
            if command in state.get("messages", {}):
                state["messages"][command]["reply"] = reply_text
            self._save(state)

    def _poll(self, state, events, events_since=None, canary=None):
        binding = state.get("binding")
        if not binding or not state["notifications_enabled"]:
            return {"deliveries": []}
        deliveries = state["deliveries"]
        seen = set(state["seen_events"])
        cursor = next((key for key in reversed(state["seen_events"]) if key.startswith("SBX-F-")), None)
        current = events_since(cursor) if events_since is not None else events()
        fresh = {event_id: text for event_id, text in current.items() if event_id not in seen}
        for event_id, event in fresh.items():
            if isinstance(event, dict) and "cooldown_id" in event:
                text = _cooldown_notice(state, event)
            elif isinstance(event, dict) and "proposal_id" in event:
                text = _proposal_notice(state, event)
            else:
                text = _mobile_text(event)
            deliveries[event_id] = {"id": event_id, **binding, "text": text, "at": time.time()}
        now = time.time()
        housekeeping = prune_transport_state(state, now)
        housekeeping |= record_bridge_poll(state, now)
        housekeeping |= expire_claims(state, now)
        if fresh:
            state["seen_events"] = list(current)
            if events_since is not None:
                latest_fill = next((key for key in reversed(current) if key.startswith("SBX-F-")), cursor)
                state["seen_events"] = [key for key in current if not key.startswith("SBX-F-")]
                if latest_fill:
                    state["seen_events"].append(latest_fill)
        if canary is not None and (day := due_daily_canary(state, now)):
            state["last_daily_canary"] = {"day": day, "observed_at": int(now),
                                          "bridge": bridge_heartbeat(state, now), **canary()}
            housekeeping = True
        if fresh or housekeeping:
            self._save(state)
        ready = [
            {key: row[key] for key in ("id", "account_id", "sender_id", "text")}
            for row in deliveries.values() if can_send(row, now)
        ]
        return {"deliveries": ready[:20]}

    def _claim_delivery(self, state, payload):
        if set(payload) != {"id"} or not _identifier(payload["id"]) or not requires_claim(payload["id"]):
            raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
        now = time.time()
        row = state["deliveries"].get(payload["id"])
        if not row or not state.get("binding") or not state["notifications_enabled"] or not can_send(row, now):
            return {"claimed": False}
        row["send_claimed_at"] = now
        self._save(state)
        return {"claimed": True}

    def _ack(self, state, payload):
        if (set(payload) not in ({"id", "ok"}, {"id", "ok", "error"})
                or not _identifier(payload["id"]) or type(payload["ok"]) is not bool
                or ("error" in payload and not isinstance(payload["error"], str))):
            raise PersonalWeixinError("PERSONAL_WEIXIN_REQUEST_INVALID")
        delivery_id = payload["id"]
        if delivery_id not in state["deliveries"]:
            return {"ok": True}
        now = int(time.time())
        retry_at, error = None, None
        if payload["ok"]:
            if match := re.fullmatch(r"TASKRUN-([A-F0-9]{16})", delivery_id):
                state["latest_research_delivery"] = {"run_id": match[1], "at": time.time()}
            del state["deliveries"][delivery_id]
        else:
            row = state["deliveries"][delivery_id]
            if requires_claim(delivery_id):
                retry_at, error = fail_delivery(row, now, ambiguous=payload.get("error") == "WEIXIN_DELIVERY_UNKNOWN")
            else:
                retry_at, error = now + DELIVERY_RETRY_SECONDS, "WEIXIN_DELIVERY_FAILED"
                row["retry_at"] = retry_at
        state["last_delivery"] = {
            "id": delivery_id, "ok": payload["ok"], "at": now, "retry_at": retry_at,
            "error": error,
        }
        self._save(state)
        return {"ok": True}
