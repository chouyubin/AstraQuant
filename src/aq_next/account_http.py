"""Application-level account navigation; financial writes stay with account owners."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait
import hashlib
from pathlib import Path
import re
import threading
import time


_COMPARISON_MAX_WORKERS = 8
_COMPARISON_MAX_IN_FLIGHT = 16
_COMPARISON_EXECUTOR = ThreadPoolExecutor(
    max_workers=_COMPARISON_MAX_WORKERS,
    thread_name_prefix="aqn-account-comparison",
)
_COMPARISON_SLOTS = threading.BoundedSemaphore(_COMPARISON_MAX_IN_FLIGHT)


class AccountHttpService:
    def __init__(self, root: Path, *, current_profile: Path | None = None):
        self.root = Path(root)
        self._current_profile = Path(current_profile) if current_profile is not None else None
        self._lock = threading.Lock()
        self._catalog = None
        self._launcher = None

    def _owners(self):
        with self._lock:
            if self._catalog is None:
                from aq_next.account_catalog import AccountCatalog
                from aq_next.account_launch import AccountLauncher
                catalog = AccountCatalog(self.root)
                launcher = AccountLauncher(catalog)
                self._catalog, self._launcher = catalog, launcher
            return self._catalog, self._launcher

    def dispatch(self, method: str, path: str, payload=None):
        try:
            if method == "GET" and path == "/api/accounts/current":
                if self._current_profile is None:
                    return 200, {"status": "UNBOUND", "account": None}
                catalog, _ = self._owners()
                current = self._current_profile.resolve(strict=True)
                for account in catalog.list_accounts():
                    expected = self.root / "profiles" / account["profile_name"]
                    if expected.resolve(strict=True) == current:
                        if catalog.profile_path(account["account_id"]).resolve(strict=True) != current:
                            raise RuntimeError("ACCOUNT_PROFILE_BINDING_CHANGED")
                        return 200, {"status": "MANAGED", "account": account}
                return 200, {"status": "LEGACY", "account": None}
            if method == "GET" and path == "/api/accounts":
                catalog, launcher = self._owners()
                accounts = catalog.list_accounts()
                body = {"accounts": accounts}
                if callable(getattr(launcher, "account_comparison", None)):
                    body["comparison"] = {
                        "schema": "AQN-ACCOUNT-COMPARISON/1",
                        "rows": self._comparison_rows(accounts, launcher),
                    }
                return 200, body
            # This existing status route already passes the common web.py
            # Host/Origin/CSRF gates, so lifecycle actions stay behind them.
            if (
                method == "POST"
                and path == "/api/accounts/status"
                and type(payload) is dict
                and set(payload) == {"account_id", "action", "command_key"}
            ):
                if (
                    type(payload["account_id"]) is not str
                    or not payload["account_id"]
                    or len(payload["account_id"]) > 256
                    or type(payload["command_key"]) is not str
                    or not payload["command_key"]
                    or len(payload["command_key"]) > 256
                    or payload["action"] not in ("ARCHIVE", "UNARCHIVE")
                ):
                    return 400, {"error": "ACCOUNT_REQUEST_INVALID"}
                _, launcher = self._owners()
                method_name = (
                    "archive_account" if payload["action"] == "ARCHIVE"
                    else "unarchive_account"
                )
                lifecycle = getattr(launcher, method_name, None)
                if not callable(lifecycle):
                    return 503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"}
                result = lifecycle(
                    payload["account_id"], command_key=payload["command_key"],
                )
                if not isinstance(result, dict):
                    return 503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"}
                if "lifecycle_receipt" in result:
                    receipt = result["lifecycle_receipt"]
                    try:
                        command_digest = hashlib.sha256(
                            payload["command_key"].encode("utf-8"),
                        ).hexdigest()
                    except UnicodeEncodeError:
                        return 503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"}
                    expected_receipt = {
                        "schema": "AQN-ACCOUNT-LIFECYCLE-RECEIPT/1",
                        "account_id": payload["account_id"],
                        "action": payload["action"],
                        "command_sha256": command_digest,
                        "state": "COMMITTED",
                    }
                    if (
                        type(receipt) is not dict
                        or any(type(value) is not str for value in receipt.values())
                        or receipt != expected_receipt
                        or type(result.get("account_id")) is not str
                        or result.get("account_id") != payload["account_id"]
                        or type(result.get("status")) is not str
                        or result.get("status") not in {"ACTIVE", "ARCHIVED"}
                    ):
                        return 503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"}
                if result.get("status") == "FAILED":
                    code = result.get("reason_code", "ACCOUNT_LIFECYCLE_UNAVAILABLE")
                    if not isinstance(code, str) or not re.fullmatch(
                        r"[A-Z][A-Z0-9_]{2,100}", code,
                    ):
                        code = "ACCOUNT_LIFECYCLE_UNAVAILABLE"
                    conflict_codes = {
                        "ACCOUNT_PROFILE_IN_USE",
                        "ACCOUNT_HOST_OCCUPIED",
                        "ACCOUNT_HOST_IDENTITY_UNVERIFIED",
                        "ACCOUNT_HOST_STATUS_UNAVAILABLE",
                        "HOST_IDENTITY_UNVERIFIED",
                        "ACCOUNT_CATALOG_IDEMPOTENCY_CONFLICT",
                    }
                    return (409 if code in conflict_codes else 503), {
                        **result, "error": code,
                    }
                if result.get("account_id") != payload["account_id"] or result.get(
                    "status"
                ) not in {"ACTIVE", "ARCHIVED"}:
                    return 503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"}
                return 200, result
            required = {
                "/api/accounts/create": {"name", "initial_cash", "command_key"},
                "/api/accounts/open": {"account_id"},
                "/api/accounts/status": {"account_id"},
            }.get(path)
            if method != "POST" or required is None:
                return 404, {"error": "ACCOUNT_ROUTE_NOT_FOUND"}
            if type(payload) is not dict or set(payload) != required:
                return 400, {"error": "ACCOUNT_REQUEST_INVALID"}
            catalog, launcher = self._owners()
            if path == "/api/accounts/create":
                return 200, {"account": catalog.create_account(**payload)}
            if not isinstance(payload["account_id"], str):
                return 400, {"error": "ACCOUNT_REQUEST_INVALID"}
            if path == "/api/accounts/status":
                return 200, launcher.account_status(payload["account_id"])
            result = launcher.open_account(payload["account_id"], foreground=True)
            if result.get("status") == "FAILED":
                code = result.get("reason_code", "ACCOUNT_OPEN_UNAVAILABLE")
                if not isinstance(code, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{2,100}", code):
                    code = "ACCOUNT_OPEN_UNAVAILABLE"
                return 503, {**result, "error": code}
            return 200, result
        except Exception as exc:
            # Never expose exception text, filesystem paths, or configuration.
            code = getattr(exc, "code", "ACCOUNT_SERVICE_UNAVAILABLE")
            if not isinstance(code, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{2,100}", code):
                code = "ACCOUNT_SERVICE_UNAVAILABLE"
            return (400 if isinstance(exc, (ValueError, TypeError)) else 503), {"error": code}

    @staticmethod
    def _comparison_rows(accounts, launcher):
        from aq_next.account_launch import (
            AccountLauncher, COMPARISON_DEADLINE_SECONDS,
            project_account_comparison,
        )

        if type(accounts) is not list or not accounts:
            return []
        reader = getattr(launcher, "account_comparison", None)
        if not callable(reader):
            return [
                project_account_comparison(
                    account, None, host_status="FAILED",
                    host_identity_verified=False,
                    host_reason_code="COMPARISON_DATA_NOT_PROVIDED",
                )
                for account in accounts
            ]

        deadline = time.monotonic() + COMPARISON_DEADLINE_SECONDS
        futures = {}
        submission_errors = {}
        completion_times = {}
        completion_lock = threading.Lock()
        results = [None] * len(accounts)

        for index, account in enumerate(accounts):
            account_id = account.get("account_id") if type(account) is dict else None
            if type(account_id) is not str or not account_id:
                continue
            if not _COMPARISON_SLOTS.acquire(blocking=False):
                submission_errors[index] = "ACCOUNT_COMPARISON_BUSY"
                continue

            def read_account(account_id=account_id, index=index):
                try:
                    if isinstance(launcher, AccountLauncher):
                        return reader(account_id, deadline=deadline)
                    return reader(account_id)
                finally:
                    with completion_lock:
                        completion_times[index] = time.monotonic()

            try:
                future = _COMPARISON_EXECUTOR.submit(read_account)
            except Exception:
                _COMPARISON_SLOTS.release()
                submission_errors[index] = "ACCOUNT_COMPARISON_WORKER_UNAVAILABLE"
                continue
            future.add_done_callback(lambda _completed: _COMPARISON_SLOTS.release())
            futures[index] = future

        remaining = max(0.0, deadline - time.monotonic())
        done, pending = wait(tuple(futures.values()), timeout=remaining)
        pending = set(pending)
        for index, account in enumerate(accounts):
            account_id = account.get("account_id") if type(account) is dict else None
            result = None
            future = futures.get(index)
            if index in submission_errors:
                result = {
                    "account_id": account_id,
                    "host_status": "FAILED",
                    "host_identity_verified": False,
                    "reason_code": submission_errors[index],
                    "snapshot": None,
                }
            elif future is not None:
                with completion_lock:
                    completed_at = completion_times.get(index)
                if (future in pending or completed_at is None
                        or completed_at > deadline):
                    future.cancel()
                    result = {
                        "account_id": account_id,
                        "host_status": "FAILED",
                        "host_identity_verified": False,
                        "reason_code": "COMPARISON_DEADLINE_EXCEEDED",
                        "snapshot": None,
                    }
                elif future in done:
                    try:
                        result = future.result()
                    except Exception:
                        result = {
                            "account_id": account_id,
                            "host_status": "FAILED",
                            "host_identity_verified": False,
                            "reason_code": "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE",
                            "snapshot": None,
                        }

            if (type(result) is not dict
                    or result.get("account_id") != account_id):
                results[index] = project_account_comparison(
                    account, None, host_status="FAILED",
                    host_identity_verified=False,
                    host_reason_code="COMPARISON_ROW_IDENTITY_MISMATCH",
                )
                continue
            host_status = result.get("host_status")
            if type(host_status) is not str:
                host_status = "FAILED"
            results[index] = project_account_comparison(
                account,
                result.get("snapshot"),
                host_status=host_status,
                host_identity_verified=(
                    result.get("host_identity_verified") is True
                    and host_status == "RUNNING"
                ),
                host_reason_code=result.get("reason_code"),
                account_binding=result.get("account_binding"),
            )
        return results
