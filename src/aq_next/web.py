from __future__ import annotations

from dataclasses import replace
from contextlib import nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import ipaddress
import json
import re
import secrets
from select import select
import socket
import sqlite3
from queue import Empty, Queue
import sys
import threading
import traceback
import zipfile
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from aq_next.contracts import Mode
from aq_next.data.snapshots import SnapshotImportError
from aq_next.execution.risk_event_stream import RiskEventStreamError
from aq_next.execution.risk_lock_store import RiskLockStoreError
from aq_next.execution.round_quota_ledger import RoundQuotaLedgerError
from aq_next.execution.risk_policy_store import (
    FORBIDDEN_RISK_WRITE,
    RISK_POLICY_FIELD_INVALID,
    RISK_POLICY_VERSION_CONFLICT,
    RiskPolicyStoreError,
)
from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.personal_weixin import BRIDGE as _WEIXIN_BRIDGE_ACTIONS
from aq_next.personal_weixin import MANAGEMENT as _WEIXIN_MANAGEMENT_ACTIONS
from aq_next.personal_weixin import QR_MANAGEMENT as _WEIXIN_QR_ACTIONS
from aq_next.personal_weixin import PersonalWeixin, PersonalWeixinError
from aq_next.personal_weixin_runtime import CONNECTOR_FILES as _WEIXIN_CONNECTOR_FILES
from aq_next.persistence.document_library import DocumentLibraryError, MAX_DOCUMENT_BYTES
from aq_next.persistence.repository import encode
from aq_next.persistence.ledger import LedgerError
from aq_next.persistence.path_guard import PathGuardError
from aq_next.persistence.display_preferences import DisplayPreferences, DisplayPreferencesError
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.openai_compatible import OpenAICompatibleProvider
from aq_next.providers.openai_compatible import ConnectionStatus, ProviderConnectionResult
from aq_next.providers.openai_compatible import ProviderRequestError
from aq_next.runtime_paths import profile_dir
from aq_next.service import AstraQuantNextService
from aq_next.workbench import Workbench


ROOT = Path(__file__).parent / "static"
SERVICE = None
_SERVICE_LOCK = threading.Lock()
_CSRF_TOKEN = secrets.token_urlsafe(32)
WORKBENCH = None
_DEFAULT_REQUEST_BODY_MAX_BYTES = 512_000
_RESEARCH_DOCUMENT_IMPORT_PATH = "/api/workbench/research_documents_import"
_CONFIG_REQUEST_ENVELOPE_MAX_BYTES = 4_096
_MAX_REJECT_DRAIN_BYTES = 4 * 1024 * 1024
_REJECT_DRAIN_CHUNK_BYTES = 64 * 1024
_CONFIG6_CONFIGURE_SCHEMA_PREFIX = "AQN-PAPER-CONFIG6-CONFIGURE-"
_HISTORY_EXPORT_STATUS_PATH = re.compile(r"/api/history/export/([A-Za-z0-9_-]{43})\Z")
_HISTORY_EXPORT_ACTION_PATH = re.compile(
    r"/api/history/export/([A-Za-z0-9_-]{43})/(download|cancel)\Z"
)
_NOTIFICATION_ROUTES = {
    "/api/notifications/list": "list",
    "/api/notifications/ack": "ack",
    "/api/notifications/config": "config",
}
_WEIXIN_ROUTES = {
    **{f"/api/personal-weixin/{action}": action for action in _WEIXIN_MANAGEMENT_ACTIONS},
    **{f"/api/personal-weixin/bridge/{action}": action for action in _WEIXIN_BRIDGE_ACTIONS},
}
_TERMINAL_ENTRY_PATHS = frozenset({"/", "/index.html", "/app", "/app/", "/ui/terminal.html"})
_OFFLINE_TERMINAL_ASSETS = {
    "/design-system/offline-workbench.css": "text/css",
    "/js/offline-workbench.js": "text/javascript",
}


class _JsonObjectPairs:
    """Retain JSON object pairs for the configure endpoint's narrow discriminator."""

    __slots__ = ("pairs",)

    def __init__(self, pairs):
        self.pairs = tuple(pairs)


def _json_pairs_to_builtin(value):
    if isinstance(value, _JsonObjectPairs):
        # Dict construction keeps json.loads' last-value-wins behavior for the
        # legacy configure envelope and nested objects.
        return {key: _json_pairs_to_builtin(item) for key, item in value.pairs}
    if isinstance(value, list):
        return [_json_pairs_to_builtin(item) for item in value]
    return value


def _parse_configure_account_request(request_body):
    """Return the ordinary payload and raw command-key values for duplicate CONFIG/6."""
    root = json.loads(request_body, object_pairs_hook=_JsonObjectPairs)
    if not isinstance(root, _JsonObjectPairs):
        raise ValueError("object required")

    pairs = root.pairs
    payload = _json_pairs_to_builtin(root)
    config6 = any(
        key == "derivation_ref"
        or (
            key == "schema"
            and type(value) is str
            and value.startswith(_CONFIG6_CONFIGURE_SCHEMA_PREFIX)
        )
        for key, value in pairs
    )
    if not config6 or len({key for key, _value in pairs}) == len(pairs):
        return payload, None

    command_keys = tuple(value for key, value in pairs if key == "command_key")
    return payload, command_keys


def _config6_duplicate_rejection(command_keys):
    command_key = None
    if len(command_keys) == 1:
        try:
            from aq_next.paper_account import validate_command_key

            command_key = validate_command_key(command_keys[0])
        except Exception:
            command_key = None
    return {
        "schema": "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1",
        "status": "REJECTED",
        "command_key": command_key,
        "code": "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID",
    }


def _paper_http_status(exc):
    code = getattr(exc, "code", None)
    if not isinstance(code, str):
        return None, None
    if code in {
        "MANUAL_ORDER_PREVIEW_REQUEST_INVALID",
        "MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID",
    }:
        return 400, code
    if code in {
        "MANUAL_ORDER_PREVIEW_REQUIRED",
        "MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT",
        "MANUAL_ORDER_PREVIEW_STALE",
        "MANUAL_ORDER_PREVIEW_EXPIRED",
        "MANUAL_ORDER_PREVIEW_INVALIDATED",
    }:
        return 409, code
    if code in {
        "MANUAL_PREVIEW_OWNER_NOT_READY",
        "MANUAL_ORDER_PREVIEW_NOT_READY",
        "MANUAL_ORDER_PREVIEW_OWNER_FAILED",
        "MANUAL_ORDER_PREVIEW_RESULT_UNKNOWN",
        "MANUAL_ORDER_PREVIEW_OWNER_RESPONSE_INVALID",
        "MANUAL_ORDER_PREVIEW_CONFIRM_FAILED",
    }:
        return 503, code
    if code.startswith("QUOTA_EXCEEDED_") or code in {
        "RISK_LOCK_ACTIVE", "STRICT_RESEARCH_ONLY_ACTIVE", "REDUCE_ONLY_LIMIT_EXCEEDED",
        "POSITION_LIMIT_EXCEEDED", "CASH_FLOOR_LIMIT", "RISK_CHECK_REQUIRED", "UNAUTHORIZED_ACCOUNT",
    }:
        return 403, code
    if code == "ROUND_COOLDOWN_ACTIVE":
        return 409, code
    if code in {"TRADING_WINDOW_CLOSED", "ORDER_COOLDOWN_ACTIVE", "REMOTE_RATE_LIMITED"}:
        return 429, code
    if code in {"RECOVERY_TIMING_UNVERIFIED", "COMMIT_TIME_UNCERTAIN"}:
        return 425, code
    if code in {"IDEMPOTENCY_CONFLICT", "VERSION_CONFLICT", "RISK_POLICY_VERSION_CONFLICT",
                "RESEARCH_NOW_NOT_RUNNING",
                "RISK_ROUND_NOT_READY", "QUOTA_HISTORY_UNATTRIBUTED", "QUOTA_MIGRATION_REQUIRED",
                "QUOTA_POLICY_SHRUNK", "RISK_UNLOCK_CONDITIONS_UNMET", "LOCK_ALREADY_RELEASED", "STALE_QUOTE", "STALE_SNAPSHOT", "STALE_CONCLUSION"}:
        return 409, code
    if code in {"RISK_GATE_NOT_READY", "DATA_STALE"}:
        return 503, code
    if isinstance(exc, LedgerError):
        return 422, code
    return None, None


def _manual_preview_http_status(dto):
    if not isinstance(dto, dict):
        return 503
    status = dto.get("status")
    if status in {"NOT_READY", "UNKNOWN"}:
        return 503
    if status in {"STALE", "EXPIRED", "INVALIDATED"}:
        return 409
    if status == "REJECTED":
        return 422
    if status in {"PREVIEW_READY", "ACCEPTED", "CANCELLED", "REPLACED"}:
        return 200
    if (dto.get("schema") == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
            and dto.get("operation") == "CLOSE_AVAILABLE"):
        # A submitted sell batch is not a fill or a completed liquidation.
        # Preserve the owner's per-security result, including partial progress.
        if status in {"SUBMITTED", "PARTIAL", "NO_AVAILABLE"}:
            return 200
        if status == "RECOVERY_REQUIRED":
            return 409
    return 503

# B9: PLAN「拒绝码词表」①的 HTTP 列（PLAN.md 词表逐字登记）。500 类
# BACKTEST_RUN_INTERNAL 不在此表——workbench 层把它折成 RuntimeError，
# 走既有 ValueError/RuntimeError -> 422 通道，500 类面不变。
_BACKTEST_HTTP_STATUS = {
    "BACKTEST_REQUEST_INVALID": 400,
    "BACKTEST_LEDGER_PATH_FORBIDDEN": 400,
    "BACKTEST_PROFILE_ISOLATION_VIOLATION": 400,
    "BACKTEST_DATA_GAP": 400,
    "REPLAY_CLOCK_SPEED_INVALID": 400,
    "PAPER_DATA_FUTURE_LEAK": 400,
    "BACKTEST_RESULT_WRITEBACK_FORBIDDEN": 403,
    "BACKTEST_RUN_NOT_FOUND": 404,
    "BACKTEST_RUN_TERMINAL": 409,
    "BACKTEST_ALREADY_RUNNING": 409,
    "BACKTEST_RUN_NOT_REPORTABLE": 409,
    "BACKTEST_PAPER_PREPARATION_REQUIRED": 409,
    "BACKTEST_STOP_OWNER_UNAVAILABLE": 409,
    "BACKTEST_ARCHIVE_CURSOR_INVALID": 422,
    "BACKTEST_ARCHIVE_CURSOR_STALE": 409,
    "BACKTEST_ARCHIVE_PAGINATION_REQUIRED": 409,
}

# B6 的形状守卫以裸 ValueError(code) 抛出（无 .code 属性）；按词表精确串
# 识别，使同一拒绝码在 HTTP 层不出现两种状态。其他任何消息不命中。
_BACKTEST_PLAIN_REFUSALS = (
    "BACKTEST_REQUEST_INVALID", "REPLAY_CLOCK_SPEED_INVALID",
    "BACKTEST_STOP_OWNER_UNAVAILABLE",
)


def _backtest_http_status(exc):
    """PLAN 词表① code -> HTTP 状态；非回测错误返回 (None, None)（既有 422）。

    识别方式 = 任务书 B9 的「按 .code 属性存在性判定」：BacktestRequestError
    与 workbench._backtest_error 展平后的 ValueError 都携带 .code/.subcode
    （web.py 既有 duck-typing 风格，见 _risk_events_get / provider-test 的
    getattr(exc, "code", ...)），无需在 web.py 顶层 import backtest_runner。
    """
    code = getattr(exc, "code", None)
    if isinstance(code, str) and code in _BACKTEST_HTTP_STATUS:
        return _BACKTEST_HTTP_STATUS[code], code
    text = str(exc)
    if text in _BACKTEST_PLAIN_REFUSALS:
        return _BACKTEST_HTTP_STATUS[text], text
    return None, None


class Handler(BaseHTTPRequestHandler):
    legacy_enabled = True
    display_preferences = None
    _aqn_host_exit_owner = None
    _aqn_bootstrap = None
    _aqn_comparison_application = None

    def setup(self):
        # Bound slow request headers as well as POST bodies, including shutdown.
        self.request.settimeout(5)
        super().setup()
        owner = self._aqn_host_exit_owner
        if owner is not None:
            owner.register_handler(threading.current_thread())

    def finish(self):
        owner = self._aqn_host_exit_owner
        try:
            super().finish()
        finally:
            if owner is not None:
                owner.handler_finished(threading.current_thread())

    def _host_exit_authorize(self, method: str, path: str) -> bool:
        owner = self._aqn_host_exit_owner
        if owner is None:
            return True
        origin = self.headers.get("Origin")
        host = self.headers.get("Host", "")
        if (not self._host_allowed()
                or (origin is not None and origin != "http://" + host)):
            return False
        allowed, _role_or_code = owner._register_route(
            threading.current_thread(), method, path, self.server
        )
        if not allowed:
            self._send(503, {"error": "PAPER_HOST_EXIT_FENCED", "code": "PAPER_HOST_EXIT_FENCED"})
            return False
        return True

    def _host_exit_send_flushed(self, status: int, body):
        owner = self._aqn_host_exit_owner
        response = self._send(status, body)
        try:
            self.wfile.flush()
        except (OSError, ValueError):
            return response
        if owner is not None:
            owner.confirm_response_flushed(threading.current_thread())
        return response

    @staticmethod
    def _host_exit_payload(payload, expected_keys):
        return (type(payload) is dict and set(payload) == set(expected_keys))

    @property
    def csrf_token(self):
        return _CSRF_TOKEN

    def log_message(self, format, *args):
        # PyInstaller --noconsole sets stderr to None. Request logging must not
        # prevent health checks or other responses from reaching the client.
        if sys.stderr is not None:
            # A security-name search can contain user-entered text. Do not
            # copy it into the access log, even when the provider rejects it.
            if (getattr(self, "command", None) == "GET" and args
                    and args[0] == getattr(self, "requestline", None)):
                parsed = urlparse(self.path)
                if (parsed.path == "/api/market-data"
                        and "security_query" in parse_qs(parsed.query, keep_blank_values=True)):
                    args = (f"GET {parsed.path}?[redacted] {self.request_version}", *args[1:])
            super().log_message(format, *args)

    @property
    def workbench(self):
        global WORKBENCH
        with _SERVICE_LOCK:
            if WORKBENCH is None:
                # Profile-backed writers must be created by one of the
                # explicit handler factories below, which bind the exact
                # original ProfileLease.  The legacy bare Handler has no
                # lease owner and must not silently open the default profile.
                raise RuntimeError("PROFILE_LEASE_REQUIRED")
            return WORKBENCH

    @property
    def service(self):
        global SERVICE
        with _SERVICE_LOCK:
            if SERVICE is None:
                # A bare Handler is not an owner of the default profile.  The
                # profile/bootstrap handler factories pass their existing
                # lease explicitly when they construct the legacy service.
                raise RuntimeError("PROFILE_LEASE_REQUIRED")
            return SERVICE

    def _host_allowed(self):
        port = self.server.server_address[1]
        return self.headers.get("Host") in {f"127.0.0.1:{port}", f"localhost:{port}"}

    def _personal_weixin_backup_schedule_status(self):
        owner = getattr(self, "_aqn_host_exit_owner", None)
        host_service = getattr(owner, "host_preferences_service", None)
        reader = getattr(host_service, "backup_schedule_status", None)
        return reader() if callable(reader) else None

    def _personal_weixin_post(self, action, authorization):
        if (not getattr(self, "_aqn_weixin_available", False)
                or action in _WEIXIN_QR_ACTIONS and not getattr(self.server, "_aqn_desktop", False)):
            return self._send(503, {"error": "PERSONAL_WEIXIN_UNAVAILABLE"})
        try:
            result = self._personal_weixin_workbench().personal_weixin_request(
                action, self._payload, f"http://127.0.0.1:{self.server.server_address[1]}",
                authorization=authorization, bridge_service=getattr(self, "_aqn_personal_weixin", None),
                backup_schedule_status=self._personal_weixin_backup_schedule_status if action == "poll" else None,
            )
        except PersonalWeixinError as exc:
            return self._send(exc.status, {"error": exc.code, "code": exc.code})
        except LocalSandboxError as exc:
            return self._send(422, {"error": exc.code, "code": exc.code})
        except (RuntimeError, ValueError, OSError, sqlite3.Error):
            return self._send(503, {"error": "PERSONAL_WEIXIN_UNAVAILABLE"})
        return self._send(200, result)

    def _personal_weixin_workbench(self):
        return self.workbench

    def _personal_weixin_connector_zip(self):
        archive = io.BytesIO()
        package = ROOT / "integrations" / "quantvista-weixin"
        try:
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
                for name in _WEIXIN_CONNECTOR_FILES:
                    output.writestr(name, (package / name).read_bytes())
        except OSError:
            return self._send(503, {"error": "PERSONAL_WEIXIN_CONNECTOR_UNAVAILABLE"})
        return self._send(200, archive.getvalue(), "application/zip")

    def _restore_marker_status(self):
        application = getattr(self, "_aqn_bootstrap", None)
        if application is not None:
            try:
                status = application.restore_marker_status()
            except Exception:
                return "INVALID"
            return status if status in {"ABSENT", "PENDING", "COMPLETED", "INVALID"} else "INVALID"

        # A direct-profile handler has no Bootstrap object to supply this
        # barrier.  Recheck the exact bound profile under its active lease;
        # the path alone is not evidence that the restore marker is absent.
        if getattr(self, "_aqn_restore_marker_required", False) is not True:
            # The legacy bare Handler has no bound profile/Application owner.
            # It cannot perform Paper work, and has no profile authority to
            # infer from a path supplied by the request.
            return "ABSENT"
        profile_root = getattr(self, "_aqn_profile_root", None)
        profile_lease = getattr(self, "_aqn_profile_lease", None)
        try:
            from aq_next.persistence.profile_lease import ProfileLease
            from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker

            if type(profile_lease) is not ProfileLease or profile_root is None:
                return "INVALID"
            profile_lease.assert_owner()
            root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            if profile_lease.profile_root.resolve(strict=True) != root:
                return "INVALID"
            status = verify_restore_pending_marker(root)
        except Exception:
            return "INVALID"
        return status if status in {"ABSENT", "PENDING", "COMPLETED", "INVALID"} else "INVALID"

    def _restore_pending_response(self, marker_status):
        code = {
            "PENDING": "PROFILE_RESTORE_PENDING",
            "COMPLETED": "PROFILE_RESTORE_COMPLETED_READ_ONLY",
        }.get(marker_status, "PROFILE_RESTORE_MARKER_INVALID")
        return self._send(409, {"error": code, "code": code})

    def _hithink_market_profile_binding(self):
        """Return this handler's exact profile and already-held lease.

        HiThink display requests must never resolve the default runtime profile
        or acquire another lease from an active host. The normal Bootstrap and
        direct-profile handler factories are the only profile owners here.
        """
        from aq_next.market_terminal import MarketTerminalError

        application = getattr(self, "_aqn_bootstrap", None)
        if application is not None:
            profile_root = getattr(application, "profile_dir", None)
            profile_lease = getattr(application, "_profile_lease", None)
        else:
            profile_root = getattr(self, "_aqn_profile_root", None)
            profile_lease = getattr(self, "_aqn_profile_lease", None)

        if profile_root is None or profile_lease is None:
            raise MarketTerminalError("HITHINK_PROFILE_BINDING_REQUIRED")
        if type(profile_lease) is not ProfileLease:
            raise MarketTerminalError("HITHINK_PROFILE_LEASE_UNAVAILABLE")
        try:
            profile_lease.assert_owner()
            resolved_root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            leased_root = profile_lease.profile_root.resolve(strict=True)
        except Exception:
            raise MarketTerminalError("HITHINK_PROFILE_LEASE_UNAVAILABLE") from None
        if leased_root != resolved_root:
            raise MarketTerminalError("HITHINK_PROFILE_BINDING_MISMATCH")
        return resolved_root, profile_lease

    def _ifind_market_profile_binding(self):
        return self._chart_history_profile_binding("IFIND")

    def _pingan_chart_client(self, *, require_verified: bool = True):
        """Build a short-lived Ping An display client without holding the profile lease during I/O."""
        from aq_next.data.pingan_skill_client import PingAnSkillClient
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.market_terminal import MarketTerminalError
        from aq_next.providers.secret_store import SecretStorageError

        try:
            profile_root, profile_lease = self._chart_history_profile_binding("PINGAN")
            settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
            key = (
                settings.pingan_skill_verified_api_key()
                if require_verified else settings.pingan_skill_api_key()
            )
        except (MarketTerminalError, ProfileLeaseError, SecretStorageError, OSError):
            return None
        if not key:
            return None
        return PingAnSkillClient(source_settings=settings, api_key=key, timeout=8.0)

    def _minute_source_order(self):
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.market_terminal import MarketTerminalError
        from aq_next.providers.secret_store import SecretStorageError

        try:
            profile_root, profile_lease = self._chart_history_profile_binding("MINUTE_PRIORITY")
            return DataSourceSettings(profile_root, profile_lease=profile_lease).minute_source_order()
        except (MarketTerminalError, ProfileLeaseError, SecretStorageError, OSError):
            return None

    def _chart_history_profile_binding(self, source):
        """Bind a chart history request to the handler's existing profile owner."""
        from aq_next.market_terminal import MarketTerminalError

        application = getattr(self, "_aqn_bootstrap", None)
        if application is not None:
            profile_root = getattr(application, "profile_dir", None)
            profile_lease = getattr(application, "_profile_lease", None)
        else:
            profile_root = getattr(self, "_aqn_profile_root", None)
            profile_lease = getattr(self, "_aqn_profile_lease", None)
            if profile_root is None and profile_lease is None:
                # handler_for_workbench owns its exact issued Workbench rather
                # than publishing separate profile attributes on the handler.
                bound_workbench = getattr(self, "workbench", None)
                if type(bound_workbench) is Workbench:
                    profile_root = bound_workbench.root
                    profile_lease = getattr(bound_workbench, "_profile_lease", None)
        if profile_root is None or profile_lease is None:
            raise MarketTerminalError(f"{source}_PROFILE_BINDING_REQUIRED")
        if type(profile_lease) is not ProfileLease:
            raise MarketTerminalError(f"{source}_PROFILE_LEASE_UNAVAILABLE")
        try:
            profile_lease.assert_owner()
            resolved_root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            leased_root = profile_lease.profile_root.resolve(strict=True)
        except Exception:
            raise MarketTerminalError(f"{source}_PROFILE_LEASE_UNAVAILABLE") from None
        if leased_root != resolved_root:
            raise MarketTerminalError(f"{source}_PROFILE_BINDING_MISMATCH")
        return resolved_root, profile_lease

    @staticmethod
    def _ifind_chart_history_reader(profile_root, profile_lease, expected_source_revision=None):
        """Create a one-request reader; never retain protected configuration."""
        def read(symbol, *, interval, start, end, source_mode="REMOTE", security_query=None):
            from aq_next.data.configured_history import read_ifind_chart_history
            if source_mode not in {"REMOTE", "LOCAL_HISTORY"}:
                from aq_next.market_terminal import MarketTerminalError
                raise MarketTerminalError("MARKET_IFIND_HISTORY_MODE_INVALID")
            arguments = {"interval": interval, "start": start, "end": end,
                         "profile_root": profile_root, "profile_lease": profile_lease}
            if source_mode == "LOCAL_HISTORY":
                arguments["source_mode"] = source_mode
            else:
                arguments["expected_source_revision"] = expected_source_revision
            if security_query is not None:
                if source_mode != "REMOTE" or interval != "1m":
                    from aq_next.market_terminal import MarketTerminalError
                    raise MarketTerminalError("MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED")
                arguments["security_query"] = security_query
            return read_ifind_chart_history(symbol, **arguments)
        return read

    @staticmethod
    def _check_ifind_chart_revision(payload, profile_root, profile_lease, expected_source_revision):
        """Reject a result whose tracked source changed while the network waited."""
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.market_terminal import MarketTerminalError

        data = payload.get("data") if type(payload) is dict else None
        if type(data) is not dict:
            raise MarketTerminalError("IFIND_SOURCE_REVISION_UNAVAILABLE")
        revision = data.get("source_revision")
        status = data.get("source_revision_status")
        untracked = {"LEGACY_UNTRACKED", "EXTERNAL_ENV_UNTRACKED", "UNSAVED", "STORAGE_INVALID"}
        if status == "TRACKED":
            if type(revision) is not str or re.fullmatch(r"dsr_[0-9a-f]{32}", revision) is None:
                raise MarketTerminalError("IFIND_SOURCE_REVISION_UNAVAILABLE")
        elif status not in untracked or revision is not None:
            raise MarketTerminalError("IFIND_SOURCE_REVISION_UNAVAILABLE")
        if expected_source_revision is not None and (status != "TRACKED" or revision != expected_source_revision):
            raise MarketTerminalError("IFIND_SOURCE_REVISION_CHANGED")
        current = DataSourceSettings(profile_root, profile_lease=profile_lease).revision("IFIND")
        if current != {"source_revision": revision, "source_revision_status": status}:
            raise MarketTerminalError("IFIND_SOURCE_REVISION_CHANGED")

    @staticmethod
    def _hithink_market_provider_factory(profile_root, profile_lease):
        """Create a one-request factory bound to the handler's current profile."""
        def create_provider():
            from aq_next.data.free_market_data import FreeMarketDataError
            from aq_next.data.hithink_contract import PROVIDER_ID
            from aq_next.data.hithink_provider_factory import create_hithink_daily_provider
            from aq_next.data.source_settings import DataSourceSettings
            from aq_next.market_terminal import MarketTerminalError

            try:
                settings = DataSourceSettings(
                    profile_root,
                    profile_lease=profile_lease,
                )
                return create_hithink_daily_provider(
                    settings,
                    selected_provider_id=PROVIDER_ID,
                )
            except FreeMarketDataError as exc:
                raise MarketTerminalError(exc.code) from None
            except MarketTerminalError:
                raise
            except Exception:
                raise MarketTerminalError("HITHINK_SETTINGS_UNAVAILABLE") from None

        return create_provider

    @staticmethod
    def _restore_pending_get_allowed(path, restore_status="PENDING"):
        if path.startswith("/api/history/export/"):
            return (
                restore_status == "COMPLETED"
                and (_HISTORY_EXPORT_STATUS_PATH.fullmatch(path)
                     or _HISTORY_EXPORT_ACTION_PATH.fullmatch(path))
            )
        if path in {
            "/", "/index.html", "/favicon.ico", "/health", "/api/workbench", "/api/runtime-activity",
            "/api/data-sources/priority",
            "/api/profile-backup/bundles", "/api/profile-backup/target-status",
            "/api/profile-backup/transfer/status",
            "/api/profile-backup/schedule", "/api/strategy-summary/schedule",
            "/api/events",
            "/api/display-preferences", "/workbench", "/workbench.html", "/workbench.js",
            "/api/notifications/config",
            "/workbench.css", "/ui", "/ui/", "/ui/index.html", "/ui/data.html",
            "/ui/research.html", "/ui/simulation.html", "/ui/history.html",
            "/ui/settings.html", "/ui/terminal.html", "/app", "/app/",
            "/settings.html", "/data.html", "/research.html", "/simulation.html", "/history.html",
        }:
            return True
        return path.startswith(("/design-system/", "/js/", "/assets/"))

    def _completed_restore_route_allowed(self, method, path):
        # The original host must finish its exit handshake even after its
        # Lease is released. Do not use a disk/Lease helper for these routes.
        if (method, path) in {
            ("GET", "/api/host-exit/status"),
            ("POST", "/api/host-exit/request"),
            ("POST", "/api/host-exit/retry"),
            ("POST", "/api/host-exit/confirm"),
        }:
            from aq_next.paper_host_lifecycle import is_issued_host_exit_owner
            return is_issued_host_exit_owner(self._aqn_host_exit_owner)
        if method == "POST" and path == "/api/workbench/research_documents_search":
            return getattr(self, "_aqn_bootstrap", None) is not None
        if method == "POST" and path in {
            "/api/profile-backup/transfer/prepare",
            "/api/profile-backup/transfer/export",
        }:
            service = getattr(self, "_aqn_profile_backup_service", None)
            try:
                service.require_completed_transfer_source()
            except Exception:
                return False
            return True
        return False

    def _display_preferences_read(self):
        if self.display_preferences is None:
            raise DisplayPreferencesError('DISPLAY_PREFERENCES_UNAVAILABLE')
        return self.display_preferences.read()

    def _display_preferences_get(self):
        try:
            return self._send(200, self._display_preferences_read())
        except (DisplayPreferencesError, ProfileLeaseError, PathGuardError, OSError) as error:
            code = error.code if isinstance(error, DisplayPreferencesError) else 'DISPLAY_PREFERENCES_UNAVAILABLE'
            return self._send(503, {'error': code, 'code': code})

    def _display_preferences_post(self):
        try:
            if self.display_preferences is None:
                raise DisplayPreferencesError('DISPLAY_PREFERENCES_UNAVAILABLE')
            return self._send(200, self.display_preferences.save(self._payload))
        except (DisplayPreferencesError, ProfileLeaseError, PathGuardError, OSError) as error:
            code = error.code if isinstance(error, DisplayPreferencesError) else 'DISPLAY_PREFERENCES_UNAVAILABLE'
            status = {
                'DISPLAY_PREFERENCES_REQUEST_INVALID': 400,
                'DISPLAY_WATCHLIST_CHANGED': 409,
                'DISPLAY_INITIAL_SETUP_ACCOUNT_MISMATCH': 409,
            }.get(code, 503)
            return self._send(status, {'error': code, 'code': code})

    def _display_preferences_prefix(self):
        try:
            value = self._display_preferences_read()
        except (DisplayPreferencesError, ProfileLeaseError, PathGuardError, OSError) as error:
            code = error.code if isinstance(error, DisplayPreferencesError) else 'DISPLAY_PREFERENCES_UNAVAILABLE'
            value = {'theme': 'light', 'persisted': False, 'code': code}
        return ('window.__AQN_DISPLAY_PREFERENCES=' + json.dumps(value) + ';\n').encode()

    def _host_preferences_get(self):
        owner = self._aqn_host_exit_owner
        if owner is None:
            return self._send(503, {
                "error": "PAPER_HOST_PREFERENCES_UNAVAILABLE",
                "code": "PAPER_HOST_PREFERENCES_UNAVAILABLE",
            })
        try:
            return self._send(200, owner.host_preferences_status())
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str) or not code.startswith((
                "HOST_PREFERENCES_", "PAPER_HOST_PREFERENCES_", "PROFILE_",
            )):
                code = "PAPER_HOST_PREFERENCES_UNAVAILABLE"
            return self._send(503, {"error": code, "code": code})

    def _host_preferences_post(self):
        owner = self._aqn_host_exit_owner
        if owner is None:
            return self._send(503, {
                "error": "PAPER_HOST_PREFERENCES_UNAVAILABLE",
                "code": "PAPER_HOST_PREFERENCES_UNAVAILABLE",
            })
        try:
            return self._send(200, owner.update_host_preferences(self._payload))
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str) or not code.startswith((
                "HOST_PREFERENCES_", "PAPER_HOST_PREFERENCES_", "PROFILE_",
            )):
                if isinstance(exc, ValueError):
                    code = "HOST_PREFERENCES_REQUEST_INVALID"
                else:
                    code = "PAPER_HOST_PREFERENCES_UNAVAILABLE"
            status = 400 if code == "HOST_PREFERENCES_REQUEST_INVALID" else 503
            return self._send(status, {"error": code, "code": code})

    def _notification_config_get(self):
        owner = self._aqn_host_exit_owner
        if owner is None:
            return self._send(503, {
                "error": "NOTIFICATION_CENTER_UNAVAILABLE",
                "code": "NOTIFICATION_CENTER_UNAVAILABLE",
            })
        try:
            service = owner.host_preferences_service
            if service is None:
                raise RuntimeError("NOTIFICATION_CENTER_UNAVAILABLE")
            account_page = service.list({"limit": 1})
            status = owner.host_preferences_status()
            config = status.get("notification_config")
            account_id = account_page.get("account_id") if isinstance(account_page, dict) else None
            interval = config.get("digest_interval_minutes") if isinstance(config, dict) else None
            if type(account_id) is not str or not account_id or type(interval) is not int:
                raise RuntimeError("NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE")
            return self._send(200, {
                "account_id": account_id,
                "digest_interval_minutes": interval,
            })
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str):
                code = str(exc)
            if (not re.fullmatch(r"[A-Z0-9_]{1,100}", code)
                    or not code.startswith(("NOTIFICATION_", "PAPER_BACKGROUND_HOST_PREFERENCES_", "HOST_PREFERENCES_", "ACCOUNT_"))):
                code = "NOTIFICATION_CENTER_UNAVAILABLE"
            return self._send(
                409 if code == "ACCOUNT_NOT_INITIALIZED" else 503,
                {"error": code, "code": code},
            )

    def _notification_post(self, action):
        owner = self._aqn_host_exit_owner
        if owner is None:
            return self._send(503, {
                "error": "NOTIFICATION_CENTER_UNAVAILABLE",
                "code": "NOTIFICATION_CENTER_UNAVAILABLE",
            })
        try:
            service = owner.host_preferences_service
            if service is None:
                raise RuntimeError("NOTIFICATION_CENTER_UNAVAILABLE")
            method = {"list": service.list, "ack": service.ack, "config": service.config}.get(action)
            if method is None:
                raise ValueError("NOTIFICATION_ACTION_INVALID")
            return self._send(200, method(self._payload))
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str):
                code = str(exc)
            if (not re.fullmatch(r"[A-Z0-9_]{1,100}", code)
                    or not code.startswith(("NOTIFICATION_", "PAPER_BACKGROUND_HOST_PREFERENCES_", "HOST_PREFERENCES_", "ACCOUNT_"))):
                code = "NOTIFICATION_CENTER_UNAVAILABLE"
            if code.endswith(("_REQUEST_INVALID", "_CURSOR_INVALID")) or code == "NOTIFICATION_ACTION_INVALID":
                http_status = 400
            elif code.endswith("_NOT_FOUND") or code == "NOTIFICATION_ID_NOT_FOUND":
                http_status = 404
            elif code in {"ACCOUNT_NOT_INITIALIZED", "NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE"}:
                http_status = 409
            else:
                http_status = 503
            return self._send(http_status, {"error": code, "code": code})

    def _profile_backup_schedule_call(self, action):
        if action == "prepare_upgrade" and (
            type(getattr(self, "_payload", None)) is not dict or self._payload
        ):
            code = "PROFILE_BACKUP_SCHEDULE_REQUEST_INVALID"
            return self._send(400, {"error": code, "code": code})

        owner = getattr(self, "_aqn_host_exit_owner", None)
        if owner is None:
            code = "PROFILE_BACKUP_SCHEDULE_UNAVAILABLE"
            return self._send(503, {"error": code, "code": code})
        try:
            host_service = getattr(owner, "host_preferences_service", None)
            if host_service is None:
                raise RuntimeError("PROFILE_BACKUP_SCHEDULE_UNAVAILABLE")
            method_name = {
                "status": "backup_schedule_status",
                "prepare_upgrade": "prepare_upgrade_backup",
            }.get(action)
            method = getattr(host_service, method_name, None) if method_name else None
            if not callable(method):
                raise RuntimeError("PROFILE_BACKUP_SCHEDULE_UNAVAILABLE")
            result = method(self._payload) if action == "prepare_upgrade" else method()
            if type(result) is not dict:
                raise RuntimeError("PROFILE_BACKUP_SCHEDULE_UNAVAILABLE")
            return self._send(200, result)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str):
                code = str(exc)
            if (
                not re.fullmatch(r"[A-Z0-9_]{1,100}", code)
                or not code.startswith((
                    "PROFILE_BACKUP_SCHEDULE_", "PROFILE_BACKUP_", "PROFILE_LEASE_",
                    "PAPER_BACKGROUND_HOST_PREFERENCES_", "HOST_PREFERENCES_",
                ))
            ):
                code = "PROFILE_BACKUP_SCHEDULE_UNAVAILABLE"
            status = getattr(exc, "status", None)
            if type(status) is not int or not 400 <= status <= 599:
                if code.endswith(("_REQUEST_INVALID", "_INVALID")):
                    status = 400
                elif code.endswith(("_BINDING_INVALID", "_LEASE_MISMATCH", "_LEASE_REQUIRED")):
                    status = 409
                else:
                    status = 503
            body = {"error": code, "code": code}
            details = getattr(exc, "details", None)
            if type(details) is dict:
                body["details"] = details
            return self._send(status, body)

    def _strategy_summary_schedule_call(self, action):
        if action == "configure" and (
            type(getattr(self, "_payload", None)) is not dict
            or set(self._payload) != {"enabled"}
            or type(self._payload.get("enabled")) is not bool
        ):
            code = "STRATEGY_SUMMARY_SCHEDULE_REQUEST_INVALID"
            return self._send(400, {"error": code, "code": code})

        owner = getattr(self, "_aqn_host_exit_owner", None)
        if owner is None:
            code = "STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE"
            return self._send(503, {"error": code, "code": code})
        try:
            host_service = getattr(owner, "host_preferences_service", None)
            if host_service is None:
                raise RuntimeError("STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE")
            method_name = {
                "status": "strategy_summary_schedule_status",
                "configure": "configure_strategy_summary_schedule",
            }.get(action)
            method = getattr(host_service, method_name, None) if method_name else None
            if not callable(method):
                raise RuntimeError("STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE")
            result = method(self._payload) if action == "configure" else method()
            if type(result) is not dict:
                raise RuntimeError("STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE")
            return self._send(200, result)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str):
                code = str(exc)
            if (
                not re.fullmatch(r"[A-Z0-9_]{1,100}", code)
                or not code.startswith((
                    "STRATEGY_SUMMARY_", "PAPER_BACKGROUND_HOST_PREFERENCES_",
                    "HOST_PREFERENCES_", "ACCOUNT_",
                ))
            ):
                code = "STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE"
            status = getattr(exc, "status", None)
            if type(status) is not int or not 400 <= status <= 599:
                if code.endswith(("_REQUEST_INVALID", "_INVALID")):
                    status = 400
                elif code.endswith(("_BINDING_INVALID", "_OWNER_MISMATCH", "_CONFLICT")):
                    status = 409
                else:
                    status = 503
            body = {"error": code, "code": code}
            details = getattr(exc, "details", None)
            if type(details) is dict:
                body["details"] = details
            return self._send(status, body)

    def _send(self, status: int, body, content_type: str = "application/json", *, close=False, offline_page=False):
        raw = body if isinstance(body, bytes) else (json.dumps(body, ensure_ascii=False).encode() if content_type == "application/json" else str(body).encode())
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        if offline_page:
            # Host was checked by do_GET. Only these exact bundled assets may
            # load; the offline documents have no connection or form authority.
            origin = "http://" + self.headers["Host"]
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; "
                f"script-src {origin}/js/offline-workbench.js; "
                f"style-src {origin}/design-system/offline-workbench.css; "
                "img-src data:; connect-src 'none'; form-action 'none'; "
                "object-src 'none'; frame-src 'none'; frame-ancestors 'none'; base-uri 'none'",
            )
            self.send_header("Referrer-Policy", "no-referrer")
        else:
            self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(raw)

    @staticmethod
    def _sandbox_chat_error(exc):
        code = getattr(exc, "code", None)
        if code is None and isinstance(exc, ValueError):
            code = str(exc)
        if not (isinstance(code, str) and re.fullmatch(
            r"(?:SANDBOX|HOME|MODEL|DISPATCH|PROFILE|PAPER|ACCOUNT|STRATEGY_MESSAGES)_[A-Z0-9_]{1,80}", code,
        )):
            code = "SANDBOX_CHAT_REQUEST_INVALID" if isinstance(exc, ValueError) else "SANDBOX_CHAT_STREAM_FAILED"
        status = (404 if code in {"SANDBOX_ORDER_NOT_FOUND", "SANDBOX_POSITION_NOT_FOUND", "HOME_THREAD_NOT_FOUND"}
                  else 409 if code in {"SANDBOX_NOT_ACTIVE", "SANDBOX_NOT_ENABLED", "SANDBOX_T1_LOCKED",
                                      "SANDBOX_INSUFFICIENT_CASH", "SANDBOX_INSUFFICIENT_POSITION",
                                      "SANDBOX_ORDER_NOT_CANCELLABLE"} or code.endswith("_CONFLICT")
                  else 400 if code.endswith(("_INVALID", "_REQUIRED"))
                  else 503 if code == "SANDBOX_CHAT_STREAM_FAILED" else 422)
        return status, {"error_code": code, "error": code, "code": code}

    def _sandbox_chat_post(self):
        try:
            return self._send(200, encode(self.workbench.execute("local_sandbox_dispatch", self._payload)))
        except Exception as exc:
            return self._send(*self._sandbox_chat_error(exc))

    def _sandbox_chat_stream(self):
        from aq_next.providers.budgeted import RequestCancellation
        from aq_next.sandbox_agent_runtime import AgentCancelled, agent_stream

        signal = RequestCancellation()
        events = Queue()
        payload = self._payload
        workbench = self.workbench

        def run():
            routed = False

            def publish(event):
                nonlocal routed
                routed = routed or event["type"] == "dispatch_routed"
                events.put(event)

            try:
                with agent_stream(publish, signal):
                    result = encode(workbench.execute("local_sandbox_dispatch", payload))
                if signal.is_set():
                    events.put({"type": "cancelled"})
                    return
                if not routed:
                    events.put({"type": "dispatch_routed", "route": str(result.get("kind") or "sandbox").lower()})
                events.put({"type": "final", "result": result})
            except AgentCancelled:
                events.put({"type": "cancelled"})
            except Exception as exc:
                _, envelope = self._sandbox_chat_error(exc)
                events.put({"type": "final", "result": envelope})

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        worker = threading.Thread(target=run, name="sandbox-chat-stream")
        worker.start()
        try:
            while True:
                try:
                    event = events.get(timeout=.25)
                except Empty:
                    if select([self.connection], [], [], 0)[0] and not self.connection.recv(1, socket.MSG_PEEK):
                        signal.cancel()
                        break
                    self.wfile.write(b": heartbeat\n\n")
                    self.wfile.flush()
                    continue
                data = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
                self.wfile.write(f"event: {event['type']}\ndata: {data}\n\n".encode("utf-8"))
                self.wfile.flush()
                if event["type"] in {"final", "cancelled"}:
                    break
        except (ConnectionError, OSError):
            signal.cancel()
        finally:
            worker.join()

    def _backtest_archived_list_page_post(self):
        """Serve only the bounded archived-report page at the HTTP boundary."""
        payload = self._payload
        if type(payload) is not dict or set(payload) - {"limit", "cursor"}:
            return self._send(
                400,
                {"error": "BACKTEST_REQUEST_INVALID", "code": "BACKTEST_REQUEST_INVALID"},
            )
        try:
            workbench = self.workbench
            # BootstrapHandler exposes a BootstrapWorkbench, while the
            # legacy handler exposes Workbench directly. Resolve the
            # Bootstrap-owned, lease-bound Workbench view before asking for
            # its runtime status and archive reader. This remains a read-only
            # archive path and does not open or initialize Paper.
            current_state_workbench = getattr(
                workbench, "_workbench_for_current_state", None
            )
            if callable(current_state_workbench):
                workbench = current_state_workbench()
            if getattr(workbench, "validation_session", None) is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            workbench._runtime_status()
            runner = workbench._backtest_archive_reader()
            page_args = {}
            if "limit" in payload:
                page_args["limit"] = payload["limit"]
            if "cursor" in payload:
                page_args["cursor"] = payload["cursor"]
            page_args["account_id"] = self._risk_account_id()
            return self._send(
                200,
                encode(runner.archived_reports_page(**page_args)),
            )
        except PathGuardError:
            return self._send(503, {"error": "LOCAL_STORAGE_INTEGRITY_ERROR"})
        except (ValueError, KeyError, TypeError, RuntimeError) as exc:
            status, code = _backtest_http_status(exc)
            if status is not None:
                body = {"error": str(exc), "code": code}
                subcode = getattr(exc, "subcode", None)
                if subcode:
                    body["subcode"] = subcode
                return self._send(status, body)
            return self._send(422, {"error": str(exc)})
        except (OSError, sqlite3.Error):
            return self._send(503, {"error": "LOCAL_STORAGE_UNAVAILABLE"})

    def _discard_oversize_request_body(self, length):
        """Discard only a small, fixed maximum so a 413 response is readable."""
        remaining = length
        try:
            while remaining:
                chunk = self.rfile.read(min(_REJECT_DRAIN_CHUNK_BYTES, remaining))
                if not chunk:
                    return False
                remaining -= len(chunk)
        except (OSError, TimeoutError):
            return False
        return True

    # -- T07c：风控路由共享件（组件实例来自 T07b 装配，防御式读取） -----------

    def _risk_hub(self):
        """读取实际产品装配；兼容既有受控组件，不创建替代风控存储。"""
        application = getattr(self.workbench, "application", None)
        if application is None:
            return None
        hub = getattr(application, "risk_hub", None)
        if hub is None:
            hub = getattr(application, "_risk_components", None)
        return hub if isinstance(hub, dict) else None

    def _risk_account_id(self):
        """装配会话的 account_id（application.spec.account_id）；无则 None。"""
        spec = getattr(getattr(self.workbench, "application", None), "spec", None)
        account_id = getattr(spec, "account_id", None)
        return account_id if isinstance(account_id, str) and account_id else None

    def _risk_not_ready(self):
        return self._send(503, {"error": "no account", "code": "ACCOUNT_NOT_READY"})

    @staticmethod
    def _history_read_only_scheduler_runner(*_args, **_kwargs):
        raise RuntimeError("HISTORY_READ_ONLY_SCHEDULER_MUST_NOT_DISPATCH")

    def _stopped_profile_history_owner(
        self, application, *, profile_lease=None, profile_root=None,
    ):
        """Bind History reads to an existing, configured, STOPPED account.

        A normal Bootstrap profile can have a valid read-enabled account and
        persisted RiskEventStream while its PaperApplication is not open.
        History is a read-only projection in that state: verify the original
        Bootstrap account/config/assembly and the original Scheduler's
        durable STOPPED state, then use the profile-leased event owner without
        opening or starting any runtime component.
        """
        from aq_next.execution.risk_event_stream import RiskEventStream
        from aq_next.history_export import HistoryExportError
        from aq_next.paper_scheduler import PaperScheduler

        if application is None:
            raise HistoryExportError("ACCOUNT_NOT_READY", 503)
        owner_lease = getattr(application, "_profile_lease", None)
        if profile_lease is None:
            profile_lease = owner_lease
        if profile_lease is None or profile_lease is not owner_lease:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)
        if profile_root is None:
            profile_root = getattr(application, "profile_dir", None)
        if profile_root is None:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)
        try:
            root = Path(profile_root).resolve()
            application_root = Path(application.profile_dir).resolve()
            lease_root = Path(profile_lease.profile_root).resolve()
        except Exception:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None
        if root != application_root or root != lease_root:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)

        def read_owner_snapshot():
            try:
                profile_lease.assert_owner()
                if application.restore_marker_status() != "ABSENT":
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                if (self._risk_hub() is not None
                        or getattr(application, "paper_application", None) is not None):
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)

                setup = application.account_setup()
                account = setup.get("account") if type(setup) is dict else None
                account_id = account.get("account_id") if type(account) is dict else None
                if (
                    type(setup) is not dict
                    or setup.get("status") != "INITIALIZED"
                    or type(account) is not dict
                    or type(account_id) is not str
                    or not account_id
                    or account.get("read_enabled") is not True
                ):
                    raise HistoryExportError("ACCOUNT_NOT_READY", 503)

                configuration_state = application.account_configuration()
                configuration = (
                    configuration_state.get("configuration")
                    if type(configuration_state) is dict else None
                )
                configuration_digest = (
                    configuration.get("digest") if type(configuration) is dict else None
                )
                if (
                    type(configuration_state) is not dict
                    or configuration_state.get("status") != "CONFIGURED"
                    or type(configuration) is not dict
                    or configuration.get("account_id") != account_id
                    or type(configuration_digest) is not str
                    or not configuration_digest
                ):
                    raise HistoryExportError("ACCOUNT_NOT_READY", 503)

                assembly = application.account_assembly()
                assembly_receipt = (
                    assembly.get("assembly") if type(assembly) is dict else None
                )
                if (
                    type(assembly) is not dict
                    or assembly.get("status") != "ASSEMBLED"
                    or type(assembly_receipt) is not dict
                    or assembly_receipt.get("account_id") != account_id
                    or assembly_receipt.get("configuration_digest") != configuration_digest
                ):
                    raise HistoryExportError("ACCOUNT_NOT_READY", 503)

                scheduler = PaperScheduler(
                    root,
                    profile_lease=profile_lease,
                    runner=self._history_read_only_scheduler_runner,
                )
                scheduler_state = scheduler.status()
                if (
                    type(scheduler_state) is not dict
                    or scheduler_state.get("plan_state") != "STOPPED"
                    or scheduler_state.get("next_task_key") is not None
                    or scheduler_state.get("next_run_at") is not None
                ):
                    raise HistoryExportError("ACCOUNT_NOT_READY", 503)

                return (
                    account_id,
                    configuration_digest,
                    assembly.get("status"),
                    assembly_receipt.get("account_id"),
                    assembly_receipt.get("configuration_digest"),
                    scheduler_state.get("schedule_id"),
                    scheduler_state.get("manifest_version"),
                    scheduler_state.get("plan_state"),
                )
            except HistoryExportError:
                raise
            except Exception:
                raise HistoryExportError("ACCOUNT_NOT_READY", 503) from None

        snapshot = read_owner_snapshot()
        account_id = snapshot[0]
        stream = RiskEventStream(
            root / "paper-risk.sqlite3",
            profile_lease=profile_lease,
        )

        def assert_current_owner():
            try:
                current = read_owner_snapshot()
            except HistoryExportError as exc:
                if exc.code == "HISTORY_EXPORT_SCOPE_CHANGED":
                    raise
                raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409) from None
            if current != snapshot:
                raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)

        return account_id, stream, assert_current_owner

    @staticmethod
    def _risk_write_guard(hub):
        guard = hub.get("commit_guard")
        # Standalone controlled HTTP fixtures have no Paper session. Product
        # assembly always provides the existing coordinator/profile guard.
        return guard() if callable(guard) else nullcontext()

    def _risk_policy_get(self):
        hub = self._risk_hub()
        if hub is None:
            return self._risk_not_ready()
        store = hub.get("risk_store")
        locks = hub.get("lock_store")
        ledger = hub.get("quota_ledger")
        account_id = self._risk_account_id()
        if store is None or locks is None or ledger is None or account_id is None:
            return self._risk_not_ready()
        try:
            view = store.read(account_id)
            activation = store.activation_status(account_id)
            # quota：RoundQuotaLedger 本身没有「当前轮」概念；T07b 装配若提供
            # current_round_key() callable 则取其当前轮，否则 quota 为 null。
            current_round_key = getattr(ledger, "current_round_key", None)
            round_key = current_round_key() if callable(current_round_key) else None
            rules = view["policy"]["rules"]
            caps = {key: rules[key] for key in (*ledger._CAP_INT_KEYS, "round_max_amount") if key in rules}
            quota = ledger.quota_view(round_key, caps) if isinstance(round_key, str) and round_key else None
            if quota is not None and "max_order_amount" in rules:
                quota["caps"]["max_order_amount"] = rules["max_order_amount"]
            active_locks = locks.active()
            recent_audit = [
                {key: row.get(key) for key in ("audit_id", "version", "actor", "created_at", "confirmation")}
                for row in store.recent_audit(account_id)
            ]
            application = getattr(self.workbench, "application", None)
            scheduler = getattr(application, "_scheduler", None)
            round_state = {"status": "UNAVAILABLE"}
            if scheduler is not None:
                try:
                    schedule = scheduler.status()
                    emergency = scheduler.emergency_stop_status()
                    if type(schedule) is dict and type(emergency) is dict:
                        task = schedule.get("last_task")
                        round_state = {
                            "status": "AVAILABLE",
                            "plan_state": schedule.get("plan_state"),
                            "task_key": task.get("task_key") if type(task) is dict else None,
                            "task_status": task.get("status") if type(task) is dict else None,
                            "emergency_stop_active": emergency.get("active") is True,
                        }
                except Exception:
                    pass
        except RiskPolicyStoreError as exc:
            # 装配态错误（如 account_id 不合存储契约）：503 + 受控错误码，无路径。
            return self._send(503, {"error": exc.code, "code": exc.code, "details": dict(exc.details)})
        except (RoundQuotaLedgerError, LedgerError, RiskLockStoreError, RuntimeError) as exc:
            status, code = _paper_http_status(exc)
            code = code or getattr(exc, "code", "RISK_GATE_NOT_READY")
            return self._send(status or 503, {"error": code, "code": code})
        except (OSError, sqlite3.Error):
            return self._send(503, {"error": "LOCAL_STORAGE_UNAVAILABLE"})
        return self._send(200, {
            "policy": view.get("policy"),
            "risk_policy_version": view.get("risk_policy_version"),
            "active_locks": active_locks,
            "quota": quota,
            "recent_audit": recent_audit,
            "activation": activation,
            "research_round": round_state,
        })

    def _risk_events_get(self):
        # 只读端点：do_GET 序言的 Host 白名单足够，无 CSRF 要求（T07c 任务书）。
        from aq_next.history_export import HistoryExportError

        hub = self._risk_hub()
        restored_completion = None
        restored_read_only = False
        stopped_account_id = None
        stopped_owner_guard = None
        stopped_read_only = False
        mounted_lease = None
        if hub is None:
            application = getattr(self, "_aqn_bootstrap", None)
            marker_status = (
                application.restore_marker_status() if application is not None else None
            )
            if application is not None and marker_status == "COMPLETED":
                from aq_next.paper_bootstrap import _restore_completion_projection

                restored_completion = _restore_completion_projection(
                    getattr(application, "_restore_completion_result", None),
                )
                if restored_completion is None:
                    return self._send(503, {
                        "error": "PROFILE_RESTORE_COMPLETION_UNVERIFIED",
                        "code": "PROFILE_RESTORE_COMPLETION_UNVERIFIED",
                    })
                from aq_next.execution.risk_event_stream import RiskEventStream

                stream = RiskEventStream(
                    application.profile_dir / "paper-risk.sqlite3",
                    profile_lease=application._profile_lease,
                )
                restored_read_only = True
            elif application is not None and marker_status == "ABSENT":
                paper_application = getattr(application, "paper_application", None)
                if paper_application is not None:
                    reason_code = getattr(
                        paper_application, "_risk_hub_error", "RISK_GATE_NOT_READY",
                    )
                    pending_reader = getattr(
                        paper_application, "_host_recovery_pending", None,
                    )
                    if callable(pending_reader):
                        try:
                            if pending_reader():
                                reason_code = "PAPER_HOST_RECOVERY_NOT_VALIDATED"
                        except Exception as exc:
                            candidate = getattr(exc, "code", None)
                            if (type(candidate) is str
                                    and re.fullmatch(r"[A-Z][A-Z0-9_]{0,159}", candidate)):
                                reason_code = candidate
                    if (type(reason_code) is not str
                            or re.fullmatch(r"[A-Z][A-Z0-9_]{0,159}", reason_code) is None):
                        reason_code = "RISK_GATE_NOT_READY"
                    message = (
                        "Paper 宿主恢复状态尚未核验，事件暂不可用。"
                        if reason_code == "PAPER_HOST_RECOVERY_NOT_VALIDATED"
                        else "Paper 风控事件读取暂不可用。"
                    )
                    return self._send(503, {
                        "status": "NOT_READY",
                        "error": message,
                        "code": reason_code,
                        "reason_code": reason_code,
                    })
                try:
                    stopped_account_id, stream, stopped_owner_guard = (
                        self._stopped_profile_history_owner(
                            application,
                            profile_lease=getattr(self, "_aqn_profile_lease", None),
                            profile_root=getattr(self, "_aqn_profile_root", None),
                        )
                    )
                except HistoryExportError as exc:
                    return self._send(exc.status, {"error": exc.code, "code": exc.code})
                stopped_read_only = True
            else:
                return self._risk_not_ready()
        else:
            stream = hub.get("event_stream")
            projection = hub.get("event_projection")
            mounted_account_id = self._risk_account_id()
            workbench_owner = getattr(self.workbench, "application", None)
            mounted_lease = getattr(workbench_owner, "_profile_lease", None)
            if (stream is None or mounted_account_id is None
                    or type(mounted_lease) is not ProfileLease
                    or getattr(stream, "_profile_lease", None) is not mounted_lease):
                return self._risk_not_ready()

            def assert_mounted_owner():
                mounted_lease.assert_owner()
                current_hub = self._risk_hub()
                if (self._restore_marker_status() != "ABSENT"
                        or getattr(self.workbench, "application", None) is not workbench_owner
                        or getattr(workbench_owner, "_profile_lease", None) is not mounted_lease
                        or current_hub is not hub or current_hub.get("event_stream") is not stream
                        or current_hub.get("event_projection") is not projection
                        or getattr(stream, "_profile_lease", None) is not mounted_lease
                        or self._risk_account_id() != mounted_account_id
                        or projection is not None and (
                            projection.stream is not stream or projection.account_id != mounted_account_id
                        )):
                    raise RiskEventStreamError("EVENT_OWNER_SCOPE_CHANGED")
        query = parse_qs(urlparse(self.path).query)
        try:
            since_event_id = int(query.get("since", ["0"])[0])
            limit = int(query.get("limit", ["50"])[0])
            through = int(query["through"][0]) if "through" in query else None
        except ValueError:
            return self._send(400, {"error": "EVENT_FILTER_INVALID", "code": "EVENT_FILTER_INVALID"})
        filters = {key: values[-1] for key, values in query.items()
                   if key not in ("since", "limit", "through", "generation")}
        cursor = dict(through_event_id=through, generation=query.get("generation", [None])[0])
        try:
            options = dict(since_event_id=since_event_id, filters=filters or None, limit=min(limit, 200), **cursor)
            if mounted_lease is not None:
                with mounted_lease.operation():
                    assert_mounted_owner()
                    result = (projection.query_cached if projection is not None else stream.query)(**options)
                    assert_mounted_owner()
                # Old missing-account rows remain explicitly LEGACY_UNVERIFIED,
                # never promoted to current-account evidence by the envelope.
                if any(type(event) is not dict or (
                    event.get("account_id") != mounted_account_id
                    and not (event.get("account_id") == "" and event.get("cache_integrity") == "LEGACY_UNVERIFIED")
                ) for event in result.get("events", ())):
                    raise RiskEventStreamError("EVENT_CACHE_ACCOUNT_MISMATCH")
            else:
                if stopped_read_only:
                    stopped_owner_guard()
                result = stream.query(**options)
            state = result.get("projection")
            if state and state["code"]:
                return self._send(503, {"error": state["code"], "code": state["code"], "projection": state})
            if stopped_read_only:
                stopped_owner_guard()
                if any(
                    type(event) is not dict
                    or event.get("account_id") != stopped_account_id
                    for event in result.get("events", ())
                ):
                    return self._send(503, {
                        "error": "HISTORY_EXPORT_ACCOUNT_MISMATCH",
                        "code": "HISTORY_EXPORT_ACCOUNT_MISMATCH",
                    })
                result["projection"] = {
                    "code": None,
                    "has_more": False,
                    "status": "STOPPED_PROFILE_OWNER_VERIFIED",
                }
                result["account_id"] = stopped_account_id
            elif restored_read_only:
                if any(
                    type(event) is not dict
                    or event.get("account_id") != restored_completion["account_id"]
                    for event in result.get("events", ())
                ):
                    return self._send(503, {
                        "error": "PROFILE_RESTORE_ACCOUNT_MISMATCH",
                        "code": "PROFILE_RESTORE_ACCOUNT_MISMATCH",
                    })
                # Completion already validated every restored owner projection
                # under the target lease. This DTO reports that fixed,
                # read-only owner set; the event stream retains its own cursor.
                result["projection"] = {
                    "code": None,
                    "has_more": False,
                    "status": "RESTORE_COMPLETED_OWNER_SET_VERIFIED",
                }
                result["account_id"] = restored_completion["account_id"]
            else:
                result["account_id"] = mounted_account_id
            return self._send(200, encode(result))
        except HistoryExportError as exc:
            return self._send(exc.status, {"error": exc.code, "code": exc.code})
        except RiskEventStreamError as exc:
            status = (400 if exc.code in ("EVENT_FILTER_INVALID", "EVENT_CURSOR_INVALID")
                      else 409 if exc.code == "EVENT_OWNER_SCOPE_CHANGED" else 503)
            return self._send(status, {"error": exc.code, "code": exc.code})
        except ProfileLeaseError as exc:
            return self._send(503, {"error": exc.code, "code": exc.code})
        except (OSError, sqlite3.Error):
            return self._send(503, {"error": "LOCAL_STORAGE_UNAVAILABLE", "code": "LOCAL_STORAGE_UNAVAILABLE"})

    def _history_export_context(self):
        from aq_next.history_export import HistoryExportError

        application = getattr(self, "_aqn_bootstrap", None)
        profile_lease = getattr(self, "_aqn_profile_lease", None)
        if profile_lease is None and application is not None:
            profile_lease = getattr(application, "_profile_lease", None)
        if profile_lease is None:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)
        try:
            profile_lease.assert_owner()
        except Exception:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None

        profile_root = getattr(self, "_aqn_profile_root", None)
        if profile_root is None and application is not None:
            profile_root = getattr(application, "profile_dir", None)
        if profile_root is None:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)

        hub = self._risk_hub()
        restored_completion = None
        stopped_owner_guard = None
        stopped_read_only = False
        if hub is None:
            projection = None
            marker_status = (
                application.restore_marker_status() if application is not None else None
            )
            if marker_status == "COMPLETED":
                from aq_next.paper_bootstrap import _restore_completion_projection

                restored_completion = _restore_completion_projection(
                    getattr(application, "_restore_completion_result", None),
                )
                if restored_completion is None:
                    raise HistoryExportError("PROFILE_RESTORE_COMPLETION_UNVERIFIED", 503)
                from aq_next.execution.risk_event_stream import RiskEventStream

                stream = RiskEventStream(
                    Path(profile_root) / "paper-risk.sqlite3",
                    profile_lease=profile_lease,
                )
                account_id = restored_completion.get("account_id")
                restored_read_only = True
            elif marker_status == "ABSENT":
                account_id, stream, stopped_owner_guard = (
                    self._stopped_profile_history_owner(
                        application,
                        profile_lease=profile_lease,
                        profile_root=profile_root,
                    )
                )
                restored_read_only = False
                stopped_read_only = True
            else:
                raise HistoryExportError("ACCOUNT_NOT_READY", 503)
        else:
            stream = hub.get("event_stream")
            projection = hub.get("event_projection")
            account_id = self._risk_account_id()
            restored_read_only = False
            if stream is None or account_id is None:
                raise HistoryExportError("ACCOUNT_NOT_READY", 503)

        if not isinstance(account_id, str) or not account_id:
            raise HistoryExportError("ACCOUNT_NOT_READY", 503)

        def assert_current_owner():
            try:
                profile_lease.assert_owner()
            except Exception:
                raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None
            if stopped_read_only:
                stopped_owner_guard()
            elif restored_read_only:
                if application.restore_marker_status() != "COMPLETED":
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                current_completion = _restore_completion_projection(
                    getattr(application, "_restore_completion_result", None),
                )
                if (current_completion is None
                        or current_completion.get("account_id") != account_id):
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
            else:
                if self._restore_marker_status() != "ABSENT":
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                current_hub = self._risk_hub()
                if (current_hub is not hub
                        or current_hub.get("event_stream") is not stream
                        or current_hub.get("event_projection") is not projection
                        or self._risk_account_id() != account_id):
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)

        def page_reader(*, since_event_id, limit, through_event_id, generation, filters):
            assert_current_owner()
            query_owner = projection if projection is not None else stream
            try:
                result = query_owner.query(
                    since_event_id=since_event_id,
                    filters=dict(filters) if filters else None,
                    limit=min(limit, 200),
                    through_event_id=through_event_id,
                    generation=generation,
                )
            except RiskEventStreamError as exc:
                if exc.code == "EVENT_CURSOR_INVALID":
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409) from None
                if exc.code == "EVENT_FILTER_INVALID":
                    raise HistoryExportError("EVENT_FILTER_INVALID", 400) from None
                raise HistoryExportError(exc.code, 503) from None
            assert_current_owner()

            if restored_read_only or stopped_read_only:
                events = result.get("events", ())
                if any(
                    type(event) is not dict or event.get("account_id") != account_id
                    for event in events
                ):
                    raise HistoryExportError(
                        "PROFILE_RESTORE_ACCOUNT_MISMATCH"
                        if restored_read_only else "HISTORY_EXPORT_ACCOUNT_MISMATCH",
                        503,
                    )
            if restored_read_only:
                result["projection"] = {
                    "code": None,
                    "has_more": False,
                    "status": "RESTORE_COMPLETED_OWNER_SET_VERIFIED",
                }
            elif projection is None:
                result["projection"] = {
                    "code": None,
                    "has_more": False,
                    "status": (
                        "STOPPED_PROFILE_OWNER_VERIFIED"
                        if stopped_read_only else "DIRECT_RISK_EVENT_STREAM"
                    ),
                }
            result["account_id"] = account_id
            return result

        return account_id, Path(profile_root), page_reader

    def _history_export_account_context(self):
        from aq_next.history_export import HistoryExportError

        bootstrap = getattr(self, "_aqn_bootstrap", None)
        profile_lease = getattr(self, "_aqn_profile_lease", None)
        if profile_lease is None and bootstrap is not None:
            profile_lease = getattr(bootstrap, "_profile_lease", None)
        profile_root = getattr(self, "_aqn_profile_root", None)
        if profile_root is None and bootstrap is not None:
            profile_root = getattr(bootstrap, "profile_dir", None)
        if profile_root is None:
            bound_workbench = getattr(self, "workbench", None)
            profile_root = getattr(bound_workbench, "root", None)
            if profile_lease is None:
                profile_lease = getattr(bound_workbench, "_profile_lease", None)
        if profile_lease is None or profile_root is None:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)

        marker_status = self._restore_marker_status()
        if marker_status not in {"ABSENT", "COMPLETED"}:
            raise HistoryExportError("ACCOUNT_NOT_READY", 503)
        restore_account_id = None
        if marker_status == "COMPLETED":
            if bootstrap is None:
                raise HistoryExportError("PROFILE_RESTORE_COMPLETION_UNVERIFIED", 503)
            from aq_next.paper_bootstrap import _restore_completion_projection

            completion = _restore_completion_projection(
                getattr(bootstrap, "_restore_completion_result", None),
            )
            if completion is None:
                raise HistoryExportError("PROFILE_RESTORE_COMPLETION_UNVERIFIED", 503)
            restore_account_id = completion.get("account_id")

        from aq_next.paper_account import PaperAccountError, inspect_account_identity
        bound_workbench = None

        def current_account_id():
            nonlocal bound_workbench
            paper_application = (
                getattr(bootstrap, "paper_application", None)
                if bootstrap is not None else None
            )
            if bootstrap is None:
                if bound_workbench is None:
                    bound_workbench = getattr(self, "workbench", None)
                paper_application = getattr(bound_workbench, "application", None)
            if paper_application is not None:
                from aq_next.paper_application import (
                    PaperApplicationError,
                    require_issued_paper_application,
                )

                try:
                    issued = require_issued_paper_application(paper_application)
                    active_account_id = issued.spec.account_id
                except PaperApplicationError:
                    raise HistoryExportError("ACCOUNT_NOT_READY", 503) from None
                if type(active_account_id) is not str or not active_account_id:
                    raise HistoryExportError("ACCOUNT_NOT_READY", 503)
                return active_account_id
            try:
                identity = inspect_account_identity(Path(profile_root))
            except PaperAccountError:
                raise HistoryExportError("ACCOUNT_NOT_READY", 503) from None
            account = identity.get("account") if type(identity) is dict else None
            account_id = account.get("account_id") if type(account) is dict else None
            if (type(identity) is not dict or identity.get("status") != "COMPLETE"
                    or type(account_id) is not str or not account_id):
                raise HistoryExportError("ACCOUNT_NOT_READY", 503)
            return account_id

        try:
            with profile_lease.operation():
                profile_lease.assert_owner()
                account_id = current_account_id()
        except HistoryExportError:
            raise
        except Exception:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None
        if restore_account_id is not None and restore_account_id != account_id:
            raise HistoryExportError("PROFILE_RESTORE_ACCOUNT_MISMATCH", 503)

        def assert_current_owner():
            try:
                with profile_lease.operation():
                    profile_lease.assert_owner()
                    if self._restore_marker_status() != marker_status:
                        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                    current_id = current_account_id()
                    if current_id != account_id:
                        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                    if marker_status == "COMPLETED":
                        from aq_next.paper_bootstrap import _restore_completion_projection

                        current_completion = _restore_completion_projection(
                            getattr(bootstrap, "_restore_completion_result", None),
                        )
                        if (current_completion is None
                                or current_completion.get("account_id") != account_id):
                            raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
            except HistoryExportError:
                raise
            except Exception:
                raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None

        return account_id, Path(profile_root), profile_lease, assert_current_owner

    def _strategy_messages_export_context(self):
        from aq_next.history_export import HistoryExportError
        from aq_next.strategy_workspace import StrategyWorkspaceError, StrategyWorkspaceStore

        account_id, profile_root, profile_lease, assert_current_owner = (
            self._history_export_account_context()
        )
        store = StrategyWorkspaceStore(profile_root, profile_lease=profile_lease)

        def page_reader(*, limit, cursor, session_id, channel):
            assert_current_owner()
            request = {
                "limit": limit,
                "cursor": cursor,
                "session_id": session_id,
                "channel": channel,
            }
            try:
                page = store.messages_page(request, account_id=account_id)
            except StrategyWorkspaceError as exc:
                if exc.code == "STRATEGY_MESSAGES_CURSOR_SCOPE_CHANGED":
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409) from None
                if exc.code in {
                    "STRATEGY_MESSAGES_PAGE_REQUEST_INVALID",
                    "STRATEGY_MESSAGES_CURSOR_INVALID",
                }:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503) from None
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503) from None
            assert_current_owner()
            return {"account_id": account_id, **page}

        return account_id, Path(profile_root), page_reader

    def _close_available_plans_export_context(self):
        from collections.abc import Mapping
        from aq_next.history_export import HistoryExportError

        account_id, profile_root, _lease, assert_current_owner = (
            self._history_export_account_context()
        )
        workbench = self.workbench

        def page_reader(*, archive_ref, cursor=None, limit=50):
            assert_current_owner()
            try:
                page = workbench.execute("archived_close_available_results_page", {
                    "archive_ref": archive_ref, "cursor": cursor, "limit": limit,
                })
            except Exception as exc:
                code = getattr(exc, "code", None)
                if (isinstance(code, str) and len(code) <= 128
                        and code.startswith(("CLOSE_AVAILABLE_", "PAPER_SESSION_ARCHIVE_"))
                        and all(char in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for char in code)):
                    raise HistoryExportError(code, 409) from None
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503) from None
            assert_current_owner()
            if (not isinstance(page, Mapping) or page.get("account_id") != account_id
                    or page.get("read_only") is not True):
                raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
            return page

        return account_id, profile_root, page_reader

    def _research_archives_export_context(self):
        from aq_next.history_export import HistoryExportError

        bootstrap = getattr(self, "_aqn_bootstrap", None)
        profile_lease = getattr(self, "_aqn_profile_lease", None)
        if profile_lease is None and bootstrap is not None:
            profile_lease = getattr(bootstrap, "_profile_lease", None)
        profile_root = getattr(self, "_aqn_profile_root", None)
        if profile_root is None and bootstrap is not None:
            profile_root = getattr(bootstrap, "profile_dir", None)
        if profile_root is None:
            workbench = getattr(self, "workbench", None)
            profile_root = getattr(workbench, "root", None)
            if profile_lease is None:
                profile_lease = getattr(workbench, "_profile_lease", None)
        if profile_lease is None or profile_root is None:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503)

        # Reuse the established account, restore, and lease checks. The actual
        # archive snapshot is deliberately not prepared on the HTTP thread.
        try:
            account_id, profile_root, _message_page_reader = (
                self._strategy_messages_export_context()
            )
        except HistoryExportError:
            raise
        except Exception:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None
        marker_status = self._restore_marker_status()
        if marker_status not in {"ABSENT", "COMPLETED"}:
            raise HistoryExportError("ACCOUNT_NOT_READY", 503)

        from aq_next.research.archives import ResearchArchives
        from aq_next.strategy_workspace import StrategyWorkspaceError

        try:
            archives = ResearchArchives(profile_root, profile_lease)
        except StrategyWorkspaceError:
            raise HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503) from None
        except Exception:
            raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None

        def assert_current_owner():
            try:
                if self._restore_marker_status() != marker_status:
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                current_account_id, current_profile_root, _reader = (
                    self._strategy_messages_export_context()
                )
                if (current_account_id != account_id
                        or current_profile_root != profile_root
                        or self._restore_marker_status() != marker_status):
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                profile_lease.assert_owner()
            except HistoryExportError:
                raise
            except Exception:
                raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None

        def snapshot_preparer(*, archive_query, cancelled):
            assert_current_owner()
            try:
                snapshot = archives.prepare_export_snapshot(
                    archive_query=archive_query,
                    cancelled=cancelled,
                )
            except HistoryExportError:
                raise
            except StrategyWorkspaceError:
                raise
            assert_current_owner()
            return snapshot

        def page_reader(*, cursor, limit):
            assert_current_owner()
            try:
                page = archives.read_export_page(cursor=cursor, limit=min(limit, 200))
            except HistoryExportError:
                raise
            except StrategyWorkspaceError:
                raise
            assert_current_owner()
            return page

        return account_id, Path(profile_root), snapshot_preparer, page_reader

    def _history_export_job_context(self, export_id):
        from aq_next.history_export import HistoryExportError

        manager = getattr(self, "_aqn_history_export_manager", None)
        if manager is None:
            raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503)
        account_id, profile_root, _lease, assert_current_owner = self._history_export_account_context()
        export_kind = manager.export_kind(
            export_id, profile_root=profile_root, account_id=account_id,
        )
        assert_current_owner()
        if export_kind in {"strategy_messages", "research_archives", "close_available_plans"}:
            return account_id, profile_root
        event_account_id, event_profile_root, _event_page_reader = self._history_export_context()
        if event_account_id != account_id or event_profile_root != profile_root:
            raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
        return event_account_id, event_profile_root

    def _history_export_prepare(self):
        from aq_next.history_export import HistoryExportError

        manager = getattr(self, "_aqn_history_export_manager", None)
        if manager is None:
            return self._send(503, {"error": "HISTORY_EXPORT_UNAVAILABLE", "code": "HISTORY_EXPORT_UNAVAILABLE"})
        try:
            if (type(self._payload) is dict
                    and self._payload.get("export_kind") == "close_available_plans"):
                account_id, profile_root, page_reader = self._close_available_plans_export_context()
                result = manager.prepare_close_available_plans(
                    self._payload, account_id=account_id,
                    profile_root=profile_root, page_reader=page_reader,
                )
            elif (type(self._payload) is dict
                    and self._payload.get("export_kind") == "research_archives"):
                account_id, profile_root, snapshot_preparer, page_reader = (
                    self._research_archives_export_context()
                )
                result = manager.prepare_research_archives(
                    self._payload,
                    account_id=account_id,
                    profile_root=profile_root,
                    snapshot_preparer=snapshot_preparer,
                    page_reader=page_reader,
                )
            elif (type(self._payload) is dict
                    and self._payload.get("export_kind") == "strategy_messages"):
                account_id, profile_root, page_reader = self._strategy_messages_export_context()
                result = manager.prepare_strategy_messages(
                    self._payload,
                    account_id=account_id,
                    profile_root=profile_root,
                    page_reader=page_reader,
                )
            else:
                account_id, profile_root, page_reader = self._history_export_context()
                result = manager.prepare(
                    self._payload,
                    account_id=account_id,
                    profile_root=profile_root,
                    page_reader=page_reader,
                )
            return self._send(202, result)
        except HistoryExportError as exc:
            return self._send(exc.status, {"error": exc.code, "code": exc.code})

    def _history_export_cancel(self, export_id):
        from aq_next.history_export import HistoryExportError

        manager = getattr(self, "_aqn_history_export_manager", None)
        if manager is None:
            return self._send(503, {"error": "HISTORY_EXPORT_UNAVAILABLE", "code": "HISTORY_EXPORT_UNAVAILABLE"})
        if type(self._payload) is not dict or self._payload:
            return self._send(400, {"error": "HISTORY_EXPORT_REQUEST_INVALID", "code": "HISTORY_EXPORT_REQUEST_INVALID"})
        try:
            account_id, profile_root = self._history_export_job_context(export_id)
            return self._send(200, manager.cancel(
                export_id, profile_root=profile_root, account_id=account_id,
            ))
        except HistoryExportError as exc:
            return self._send(exc.status, {"error": exc.code, "code": exc.code})

    def _history_export_get(self, path):
        from aq_next.history_export import HistoryExportError

        manager = getattr(self, "_aqn_history_export_manager", None)
        if manager is None:
            return self._send(503, {"error": "HISTORY_EXPORT_UNAVAILABLE", "code": "HISTORY_EXPORT_UNAVAILABLE"})
        status_match = _HISTORY_EXPORT_STATUS_PATH.fullmatch(path)
        action_match = _HISTORY_EXPORT_ACTION_PATH.fullmatch(path)
        if status_match is None and (action_match is None or action_match.group(2) != "download"):
            return self._send(404, {"error": "NOT_FOUND", "code": "NOT_FOUND"})
        export_id = status_match.group(1) if status_match is not None else action_match.group(1)
        try:
            account_id, profile_root = self._history_export_job_context(export_id)
            if status_match is not None:
                return self._send(200, manager.status(
                    export_id, profile_root=profile_root, account_id=account_id,
                ))
            file, metadata = manager.open_download(
                export_id, profile_root=profile_root, account_id=account_id,
            )
        except HistoryExportError as exc:
            return self._send(exc.status, {"error": exc.code, "code": exc.code})

        try:
            self.send_response(200)
            self.send_header("Content-Type", metadata["content_type"])
            self.send_header("Content-Length", str(metadata["byte_count"]))
            self.send_header(
                "Content-Disposition",
                f'attachment; filename="{metadata["filename"]}"',
            )
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            remaining = metadata["byte_count"]
            while remaining:
                chunk = file.read(min(64 * 1024, remaining))
                if not chunk:
                    # The advertised body is incomplete. Never reuse this
                    # connection or append an error body to the attachment.
                    self.close_connection = True
                    return None
                self.wfile.write(chunk)
                remaining -= len(chunk)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            self.close_connection = True
        finally:
            try:
                file.close()
            except OSError:
                self.close_connection = True
            finally:
                manager.close_download(export_id)
        return None

    def _risk_policy_put(self):
        # The former direct-write route is retired. A policy can only be
        # previewed and then explicitly confirmed for a later round.
        return self._send(409, {
            "error": "RISK_POLICY_NEXT_ROUND_CONFIRMATION_REQUIRED",
            "code": "RISK_POLICY_NEXT_ROUND_CONFIRMATION_REQUIRED",
        })

    def _risk_policy_preview(self):
        payload = self._payload
        if set(payload) != {"base_risk_policy_version", "patch"}:
            return self._send(422, {"error": RISK_POLICY_FIELD_INVALID,
                                    "code": RISK_POLICY_FIELD_INVALID,
                                    "details": {"field": "request"}})
        hub = self._risk_hub()
        if hub is None:
            return self._risk_not_ready()
        store = hub.get("risk_store")
        account_id = self._risk_account_id()
        if store is None or account_id is None:
            return self._risk_not_ready()
        try:
            with self._risk_write_guard(hub):
                result = store.preview_next_round(
                    account_id, payload.get("base_risk_policy_version"), payload.get("patch"),
                )
        except RiskPolicyStoreError as exc:
            status = 409 if exc.code == RISK_POLICY_VERSION_CONFLICT else 422
            return self._send(status, {"error": exc.code, "code": exc.code, "details": dict(exc.details)})
        return self._send(200, result)

    def _risk_policy_confirm(self):
        payload = self._payload
        if payload.get("confirmation") != "USER_INTENT":
            return self._send(403, {"error": FORBIDDEN_RISK_WRITE, "code": FORBIDDEN_RISK_WRITE})
        if set(payload) != {
            "base_risk_policy_version", "patch", "approval_id", "candidate_digest", "confirmation",
        }:
            return self._send(422, {"error": RISK_POLICY_FIELD_INVALID,
                                    "code": RISK_POLICY_FIELD_INVALID,
                                    "details": {"field": "request"}})
        hub = self._risk_hub()
        if hub is None:
            return self._risk_not_ready()
        store = hub.get("risk_store")
        account_id = self._risk_account_id()
        if store is None or account_id is None:
            return self._risk_not_ready()
        try:
            with self._risk_write_guard(hub):
                result = store.confirm_next_round(
                    account_id,
                    payload.get("base_risk_policy_version"),
                    payload.get("patch"),
                    approval_id=payload.get("approval_id"),
                    candidate_digest=payload.get("candidate_digest"),
                    confirmation="USER_INTENT",
                )
        except RiskPolicyStoreError as exc:
            if exc.code == FORBIDDEN_RISK_WRITE:
                return self._send(403, {"error": exc.code, "code": exc.code})
            status = 409 if exc.code in {
                RISK_POLICY_VERSION_CONFLICT, "IDEMPOTENCY_CONFLICT",
                "RISK_POLICY_SAFETY_THRESHOLD_RELAXED",
                "RISK_POLICY_APPROVAL_STATE_INVALID", "RISK_POLICY_PREVIEW_MISMATCH",
            } else 422
            return self._send(status, {"error": exc.code, "code": exc.code,
                                      "details": dict(exc.details)})
        return self._send(200, result)

    def _risk_lock_post(self, path):
        payload = self._payload
        hub = self._risk_hub()
        if hub is None:
            return self._risk_not_ready()
        locks = hub.get("lock_store")
        if locks is None:
            return self._risk_not_ready()
        lock_id = payload.get("lock_id")
        if not isinstance(lock_id, str) or not lock_id:
            return self._send(422, {"error": "LOCK_FIELD_INVALID", "code": "LOCK_FIELD_INVALID", "details": {"field": "lock_id"}})
        try:
            if path.endswith("/acknowledge"):
                with self._risk_write_guard(hub):
                    result = locks.acknowledge(lock_id=lock_id, note=payload.get("note"))
                return self._send(200, result)
            release = hub.get("release_lock")
            if not callable(release):
                raise LedgerError("RISK_GATE_NOT_READY")
            # The product callback observes qualified prices outside its mutex,
            # then rechecks account/policy/metrics under the shared commit guard.
            # Client text is only a note, never proof that a threshold recovered.
            result = release(lock_id=lock_id, base_risk_policy_version=payload.get("base_risk_policy_version"),
                             evidence=payload.get("evidence"))
            return self._send(200, result)
        except RiskLockStoreError as exc:
            status = 404 if exc.code == "LOCK_NOT_FOUND" else 422
            return self._send(status, {"error": exc.code, "code": exc.code})
        except LedgerError as exc:
            status, code = _paper_http_status(exc)
            body = {"error": code, "code": code}
            if exc.code == "RISK_UNLOCK_CONDITIONS_UNMET":
                body["details"] = getattr(exc, "details", {"recheck": []})
            return self._send(404 if exc.code == "LOCK_NOT_FOUND" else status, body)

    def do_GET(self):
        if not self._host_allowed(): return self._send(403, {"error": "HOST_REJECTED"})
        parsed = urlparse(self.path)
        path = parsed.path
        if not self._host_exit_authorize("GET", path):
            return None
        if path in _TERMINAL_ENTRY_PATHS and parsed.query != "mode=paper":
            if parsed.query and parsed.query != "mode=offline":
                return self._send(400, {"error": "INVALID_ENTRY_QUERY"})
            self.send_response(303)
            self.send_header("Location", "/app/?mode=paper")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path in _OFFLINE_TERMINAL_ASSETS:
            return self._send(
                200, (ROOT / path.lstrip("/")).read_bytes(), _OFFLINE_TERMINAL_ASSETS[path],
            )
        restore_status = self._restore_marker_status()
        if (restore_status != "ABSENT"
                and not self._restore_pending_get_allowed(path, restore_status)
                and not (restore_status == "COMPLETED"
                         and self._completed_restore_route_allowed("GET", path))):
            return self._restore_pending_response(restore_status)
        if path == "/api/local-sandbox/scheduled-tasks/runs":
            fields = parse_qs(parsed.query, keep_blank_values=True)
            if fields.keys() - {"task_id"} or any(len(values) != 1 for values in fields.values()):
                return self._send(400, {"error": "SANDBOX_SCHEDULE_QUERY_INVALID"})
            try:
                body = {key: values[0] for key, values in fields.items()}
                return self._send(200, encode(self.workbench.execute("local_sandbox_scheduled_tasks_runs", body)))
            except (LocalSandboxError, ValueError) as exc:
                return self._send(422, {"error": getattr(exc, "code", "SANDBOX_SCHEDULE_QUERY_INVALID")})
        if path == "/api/personal-weixin/connector.zip":
            return self._personal_weixin_connector_zip()
        if path == "/api/accounts/comparison-snapshot":
            try:
                bootstrap = getattr(self, "_aqn_bootstrap", None)
                application = (
                    bootstrap.paper_application if bootstrap is not None else None
                )
                if application is None:
                    application = getattr(self, "_aqn_comparison_application", None)
                if application is None:
                    return self._send(503, {
                        "error": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                        "code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                    })
                from aq_next.workbench import read_only_account_comparison_snapshot

                terminal = getattr(self.server, "market_terminal", None)
                cached_reader = getattr(terminal, "cached_marks", None)
                # Never construct a provider or call MarketTerminal.read() on
                # this cross-account display route. Missing cache means no
                # valuation marks are available for this comparison cut.
                try:
                    marks = cached_reader() if callable(cached_reader) else {}
                except Exception:
                    marks = {}
                return self._send(
                    200, read_only_account_comparison_snapshot(application, marks=marks),
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                if (code is None and isinstance(exc, ValueError)
                        and str(exc) == "ACCOUNT_COMPARISON_SNAPSHOT_INVALID"):
                    code = "ACCOUNT_COMPARISON_SNAPSHOT_INVALID"
                allowed_codes = {
                    "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                    "ACCOUNT_COMPARISON_LEDGER_UNAVAILABLE",
                    "ACCOUNT_COMPARISON_SNAPSHOT_INVALID",
                    "ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH",
                    "ACCOUNT_COMPARISON_LEDGER_UNAVAILABLE",
                }
                if code not in allowed_codes:
                    code = "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"
                return self._send(503, {"error": code, "code": code})
        if path in {"/api/accounts", "/api/accounts/current"}:
            service = getattr(self, "_aqn_account_directory", None)
            if service is None:
                return self._send(503, {"error": "ACCOUNT_DIRECTORY_NOT_BOUND"})
            status, body = service.dispatch("GET", path)
            if (
                path == "/api/accounts/current"
                and status == 503
                and type(body) is dict
                and body.get("error") == "ACCOUNT_CATALOG_PROFILE_UNREGISTERED"
            ):
                bootstrap = getattr(self, "_aqn_bootstrap", None)
                reader = getattr(bootstrap, "read_current_account_identity", None)
                if callable(reader):
                    try:
                        identity = reader()
                    except Exception:
                        identity = None
                    if (
                        type(identity) is dict
                        and set(identity) == {
                            "schema", "account_id", "profile_binding_sha256",
                            "configuration_digest", "assembly_digest",
                        }
                        and identity.get("schema") == "AQN-PAPER-CURRENT-PROFILE-IDENTITY/1"
                        and type(identity.get("account_id")) is str
                        and re.fullmatch(
                            r"paper-account-[0-9a-f]{32}", identity["account_id"],
                        ) is not None
                        and all(
                            type(identity.get(field)) is str
                            and re.fullmatch(r"[0-9a-f]{64}", identity[field]) is not None
                            for field in (
                                "profile_binding_sha256", "configuration_digest",
                                "assembly_digest",
                            )
                        )
                    ):
                        return self._send(200, {
                            "schema": "AQN-CURRENT-ACCOUNT/1",
                            "status": "PROFILE_ONLY",
                            "catalog_status": "NOT_VERIFIED",
                            "account": {
                                "account_id": identity["account_id"],
                                "name": "原有账户",
                            },
                            "identity_validation": {
                                "profile_lease": "VERIFIED",
                                "account_setup": "VERIFIED",
                                "configuration": "VERIFIED",
                                "assembly": "VERIFIED",
                            },
                        })
            return self._send(status, body)
        if path == "/favicon.ico":
            return self._send(200, (ROOT / "brand" / "quantvista.ico").read_bytes(), "image/x-icon")
        if path in {"/accounts", "/accounts.html"}:
            return self._send(200, (ROOT / "accounts.html").read_bytes(), "text/html")
        if path == "/assets/account-context.js":
            return self._send(200, (ROOT / "js" / "pages" / "account-context.js").read_bytes(), "application/javascript")
        if path == "/assets/accounts.js":
            prefix = ("window.__AQN_TOKEN=" + json.dumps(self.csrf_token) + ";\n").encode()
            return self._send(200, prefix + (ROOT / "js" / "pages" / "accounts.js").read_bytes(), "text/javascript")
        if path == "/api/host-exit/status":
            owner = self._aqn_host_exit_owner
            try:
                return self._send(200, owner.host_exit_status())
            except Exception:
                return self._send(503, {"error": "PAPER_HOST_EXIT_STATUS_UNAVAILABLE", "code": "PAPER_HOST_EXIT_STATUS_UNAVAILABLE"})
        if path == "/api/profile-backup/bundles":
            service = getattr(self, "_aqn_profile_backup_service", None)
            if service is None:
                return self._send(503, {"error": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED", "code": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED"})
            try:
                return self._send(200, service.list_bundles())
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_BACKUP_STORAGE_UNAVAILABLE")
                if not isinstance(code, str) or not code.startswith("PROFILE_BACKUP_"):
                    code = "PROFILE_BACKUP_STORAGE_UNAVAILABLE"
                return self._send(503, {"error": code, "code": code})
        if path == "/api/profile-backup/transfer/status":
            service = getattr(self, "_aqn_profile_backup_service", None)
            if service is None:
                return self._send(503, {"error": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED", "code": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED"})
            try:
                return self._send(200, service.transfer_status())
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"PROFILE_(?:TRANSFER|CUT|BACKUP)_[A-Z0-9_]{1,80}", code) is None:
                    code = "PROFILE_TRANSFER_STATE_INVALID"
                status = getattr(exc, "status", 503)
                if type(status) is not int or not 400 <= status <= 599:
                    status = 503
                return self._send(status, {"error": code, "code": code})
        if path == "/api/profile-backup/target-status":
            service = getattr(self, "_aqn_profile_backup_service", None)
            if service is None:
                return self._send(503, {"error": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED", "code": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED"})
            try:
                query = parse_qs(
                    urlparse(self.path).query,
                    keep_blank_values=True,
                    strict_parsing=True,
                    max_num_fields=1,
                )
                if set(query) != {"target_name"} or len(query["target_name"]) != 1:
                    raise ValueError("PROFILE_RESTORE_TARGET_STATUS_REQUEST_INVALID")
                status, result = service.target_status({"target_name": query["target_name"][0]})
                return self._send(status, result)
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_RESTORE_TARGET_STATUS_REQUEST_INVALID")
                if not isinstance(code, str) or not code.startswith(("PROFILE_RESTORE_", "PROFILE_BACKUP_")):
                    code = "PROFILE_RESTORE_TARGET_STATUS_REQUEST_INVALID"
                status = getattr(exc, "status", 400)
                return self._send(status, {"error": code, "code": code})
        if path == "/api/profile-backup/schedule":
            return self._profile_backup_schedule_call("status")
        if path == "/api/strategy-summary/schedule":
            return self._strategy_summary_schedule_call("status")
        if path == "/health": return self._send(200, {"status": "ready", "service": "astraquant-next"})
        if path == '/api/display-preferences':
            return self._display_preferences_get()
        if path == '/api/host-preferences':
            return self._host_preferences_get()
        if path == "/api/notifications/config":
            return self._notification_config_get()
        if path == '/api/round-attribution':
            from aq_next.execution.round_attribution import RoundAttributionError
            from aq_next.paper_application import require_issued_paper_application, PaperApplicationError
            application = getattr(self.workbench, 'application', None)
            application = getattr(application, 'paper_application', application)
            try:
                application = require_issued_paper_application(application)
                return self._send(200, application.round_attribution_status())
            except RoundAttributionError as error:
                return self._send(503, {'error': error.code, 'code': error.code})
            except (PaperApplicationError, ValueError, RuntimeError, OSError, sqlite3.Error):
                return self._send(503, {'error': 'ROUND_SOURCE_UNAVAILABLE', 'code': 'ROUND_SOURCE_UNAVAILABLE'})
        page_names = {
            "index.html", "data.html", "research.html",
            "simulation.html", "history.html", "settings.html",
        }
        if path in _TERMINAL_ENTRY_PATHS:
            return self._send(200, (ROOT / "ui" / "terminal.html").read_bytes(), "text/html")
        if path == "/legacy":
            if not self.legacy_enabled:
                return self._send(410, {"error": "LEGACY_API_UNAVAILABLE_IN_ISOLATED_SESSION"})
            return self._send(200, (ROOT / "workbench.html").read_bytes(), "text/html")
        if path in {"/workbench", "/workbench.html"}:
            return self._send(200, (ROOT / "workbench.html").read_bytes(), "text/html")
        if path == "/workbench.js":
            prefix = ("window.__AQN_TOKEN=" + json.dumps(self.csrf_token) + ";\n").encode()
            return self._send(200, prefix + (ROOT / "workbench.js").read_bytes(), "text/javascript")
        if path == "/workbench.css": return self._send(200, (ROOT / "workbench.css").read_bytes(), "text/css")
        if path in {"/ui", "/ui/"}:
            return self._send(200, (ROOT / "ui" / "index.html").read_bytes(), "text/html")
        if path.startswith("/ui/") and path.endswith(".html"):
            name = path.rsplit("/", 1)[1]
            if name in {"index.html", "data.html", "research.html", "simulation.html", "history.html", "settings.html"}:
                return self._send(200, (ROOT / "ui" / name).read_bytes(), "text/html")
        if path == "/ui/app.js":
            prefix = ("window.__AQN_TOKEN=" + json.dumps(self.csrf_token) + ";\n").encode()
            return self._send(200, prefix + (ROOT / "ui" / "app.js").read_bytes(), "text/javascript")
        if path.startswith("/design-system/") or path.startswith("/js/") or path.startswith("/assets/"):
            rel = path.lstrip("/")
            candidate = (ROOT / rel).resolve()
            try:
                candidate.relative_to(ROOT.resolve())
            except ValueError:
                return self._send(404, {"error": "not found"})
            if not candidate.is_file():
                return self._send(404, {"error": "not found"})
            if candidate.suffix == ".css":
                content_type = "text/css"
            elif candidate.suffix == ".js":
                content_type = "text/javascript"
            elif candidate.suffix == ".json":
                content_type = "application/json"
            else:
                content_type = "application/octet-stream"
            body = candidate.read_bytes()
            if rel == 'js/state.js':
                body = self._display_preferences_prefix() + body
            # The write-bearing entry points need the CSRF token, and the CSP
            # forbids an inline <script>, so it is prepended to the module the
            # page loads.  js/app.js is the six-page shell under ui/;
            # js/terminal.js is the option-E single-page terminal.  A page whose
            # entry point is not listed here can read but never write.
            if rel in {"js/app.js", "js/terminal.js", "js/pages/profile-backup.js"}:
                prefix = ("window.__AQN_TOKEN=" + json.dumps(self.csrf_token) + ";\n").encode()
                if rel == "js/terminal.js":
                    prefix += b'window.__AQN_PAPER_HOME="chart-team";\n'
                body = prefix + body
            return self._send(200, body, content_type)
        if path.lstrip("/") in page_names:
            return self._send(200, (ROOT / path.lstrip("/")).read_bytes(), "text/html")
        if path == "/api/runtime-activity":
            try:
                return self._send(200, encode(self.workbench.runtime_activity()))
            except (ValueError, RuntimeError, OSError, AttributeError):
                return self._send(503, {"error": "RUNTIME_ACTIVITY_UNAVAILABLE"})
        if path == "/api/workbench":
            try:
                state = self.workbench.status()
                state = _complete_usage_status_dto(state)
                state.setdefault("first_model_setup", {"status": "UNVERIFIED", "required": False})
                ledger = (state.get("runtime") or {}).get("ledger")
                if not isinstance(ledger, dict):
                    account_setup = state.get("account_setup")
                    account = account_setup.get("account") if isinstance(account_setup, dict) else None
                    if (isinstance(account, dict)
                            and account.get("account_type") == "PAPER_CREDIT"):
                        # The credit short kernel has no runtime/UI execution
                        # authority yet, but its replay-checked ledger projection
                        # can be shown as read-only account state.
                        ledger = account
                if isinstance(ledger, dict):
                    from aq_next.portfolio_view import indicative_portfolio

                    terminal = getattr(self.server, "market_terminal", None)
                    marks = terminal.cached_marks() if terminal is not None else {}
                    phase_context = None
                    clock_status = (state.get("application") or {}).get("clock")
                    if ledger.get("account_type") != "PAPER_CREDIT":
                        # This is a local projection of an already-issued
                        # Runtime capability. It never asks the market owner
                        # for fresh marks from a GET request.
                        try:
                            from aq_next.paper_application import require_issued_paper_application

                            application = getattr(self.workbench, "application", None)
                            application = getattr(application, "paper_application", application)
                            application = require_issued_paper_application(application)
                            runtime = getattr(application, "_runtime", None)
                            projector = getattr(runtime, "phase_valuation_display_context", None)
                            if callable(projector):
                                reading = None
                                if (isinstance(clock_status, dict)
                                        and clock_status.get("trusted") is True
                                        and isinstance(clock_status.get("reading"), dict)):
                                    from datetime import datetime
                                    from aq_next.persistence.ledger import ClockReading

                                    clock_row = clock_status["reading"]
                                    lower = datetime.fromisoformat(clock_row["lower"])
                                    upper = datetime.fromisoformat(clock_row["upper"])
                                    origin = clock_row["origin"]
                                    if (lower.tzinfo is not None and upper.tzinfo is not None
                                            and type(origin) is str
                                            and origin == clock_status.get("provider")):
                                        reading = ClockReading(lower, upper, origin)
                                phase_context = projector(reading)
                        except (ValueError, RuntimeError, OSError, TypeError, KeyError):
                            failed_application = getattr(self.workbench, "application", None)
                            failed_application = getattr(failed_application, "paper_application", failed_application)
                            runtime = getattr(failed_application, "_runtime", None)
                            if getattr(runtime, "_phase_valuation_binding", None) is not None:
                                phase_context = {"phase_uncertain": True, "reading": None}
                    state["portfolio"] = indicative_portfolio(
                        ledger, marks, clock_status=clock_status,
                        phase_context=phase_context,
                    )
                    portfolio = state["portfolio"]
                    if (portfolio.get("status") == "INDICATIVE"
                            and ledger.get("account_type") != "PAPER_CREDIT"
                            and isinstance(clock_status, dict) and clock_status.get("trusted") is True):
                        try:
                            from datetime import datetime
                            from zoneinfo import ZoneInfo
                            from aq_next.paper_application import require_issued_paper_application

                            app = getattr(self.workbench, "application", None)
                            app = require_issued_paper_application(getattr(app, "paper_application", app))
                            reading = clock_status["reading"]
                            lower, upper = (datetime.fromisoformat(reading[k]) for k in ("lower", "upper"))
                            sh = ZoneInfo("Asia/Shanghai")
                            if (lower.tzinfo and upper.tzinfo and lower <= upper
                                    and lower.astimezone(sh).date() == upper.astimezone(sh).date()
                                    and reading["origin"] == clock_status["provider"]):
                                day = lower.astimezone(sh).date().isoformat()
                                series = app.read_only_strategy_summary_daily_nav(start_date=day, end_date=day)
                                baseline = series["baseline"]
                                if (series["account_id"] == ledger.get("account_id")
                                        and baseline["qualification"] == "QUALIFIED"):
                                    portfolio["previous_session_nav"] = baseline["nav"]
                                    portfolio["previous_session_day"] = baseline["trading_day"]
                        except (KeyError, TypeError, ValueError, RuntimeError, OSError, sqlite3.Error):
                            pass  # The prior close is optional for display.

            except (ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
                # A state read failure must stay explicit: the UI must not treat
                # an unreadable authoritative store as a healthy account.  The
                # stable code and the traceback are surfaced so the operator can
                # tell WHY the read failed instead of guessing from a 503.
                print(
                    "WORKBENCH_STATUS_FAULT",
                    type(exc).__name__,
                    getattr(exc, "code", None) or "",
                    str(exc),
                    file=sys.stderr,
                    flush=True,
                )
                traceback.print_exc()
                return self._send(503, {"error": "WORKBENCH_STATE_UNAVAILABLE"})
            return self._send(200, encode(state))
        if path == "/api/data-sources/priority":
            try:
                return self._send(200, encode(self.workbench.data_source_priority()))
            except (ValueError, RuntimeError, OSError, AttributeError):
                from aq_next.data.source_settings import DEFAULT_MINUTE_SOURCE_ORDER
                return self._send(200, {
                    "daily_priority": ["AKSHARE", "EFINANCE"],
                    "minute_source_order": list(DEFAULT_MINUTE_SOURCE_ORDER),
                    "realtime_overlay": None,
                    "pingan_verified": False,
                    "pingan_minute_supported": False,
                    "supported_minute_sources": list(DEFAULT_MINUTE_SOURCE_ORDER),
                })
        if path == "/api/market-data":
            # This is a read-only display route and is available to the
            # bootstrap/product host.  It is intentionally separate from the
            # retired legacy replay endpoint at /api/market.
            query = parse_qs(urlparse(self.path).query)
            symbol = query.get("symbol", ["600519.SH"])[0]
            interval = query.get("interval", ["1d"])[0]
            provider_values = query.get("provider_id", [])
            if len(provider_values) > 1:
                return self._send(422, {"error": "MARKET_PROVIDER_INVALID"})
            provider_id = provider_values[0] if provider_values else None
            explicit_query = parse_qs(
                urlparse(self.path).query, keep_blank_values=True,
            )
            source_status = explicit_query.get("status", [])
            if source_status and source_status != ["1"]:
                return self._send(422, {"error": "MARKET_SOURCE_STATUS_INVALID"})
            source_revision_values = explicit_query.get("expected_source_revision", [])
            if len(source_revision_values) > 1:
                return self._send(422, {"error": "IFIND_SOURCE_REVISION_INVALID"})
            expected_source_revision = source_revision_values[0] if source_revision_values else None
            if expected_source_revision is not None and (
                type(provider_id) is not str or provider_id.strip().upper() != "IFIND"
                or re.fullmatch(r"dsr_[0-9a-f]{32}", expected_source_revision) is None
            ):
                return self._send(422, {"error": "IFIND_SOURCE_REVISION_INVALID"})
            history_modes = explicit_query.get("history_mode", [])
            if len(history_modes) > 1:
                return self._send(422, {"error": "MARKET_IFIND_HISTORY_MODE_INVALID"})
            history_mode = history_modes[0] if history_modes else "REMOTE"
            history_provider = provider_id.strip().upper() if provider_id else None
            retained_tencent = history_mode == "LOCAL_HISTORY" and history_provider == "AKSHARE"
            if retained_tencent and (interval != "1d" or source_status):
                return self._send(422, {"error": "MARKET_TENCENT_HISTORY_MODE_INVALID"})
            if (history_mode not in {"REMOTE", "LOCAL_HISTORY"}
                    or history_modes and history_provider != "IFIND" and not retained_tencent
                    or history_mode == "LOCAL_HISTORY" and (interval != "1d" or expected_source_revision is not None)):
                return self._send(422, {"error": "MARKET_IFIND_HISTORY_MODE_INVALID"})
            security_queries = explicit_query.get("security_query", [])
            if len(security_queries) > 1:
                return self._send(422, {"error": "IFIND_SECURITY_QUERY_INVALID"})
            security_query = security_queries[0] if security_queries else None
            if security_query is not None:
                from aq_next.data.ifind_history import IfindHistoryError, validate_security_query
                try:
                    validate_security_query(security_query)
                except IfindHistoryError:
                    return self._send(422, {"error": "IFIND_SECURITY_QUERY_INVALID"})
                if (type(provider_id) is not str or provider_id.strip().upper() != "IFIND"
                        or interval != "1m" or history_mode != "REMOTE"):
                    return self._send(422, {"error": "MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED"})
            try:
                limit = int(query.get("limit", ["120"])[0])
            except (TypeError, ValueError):
                return self._send(422, {"error": "MARKET_LIMIT_INVALID"})
            try:
                from aq_next.market_terminal import MarketTerminal, MarketTerminalError

                if retained_tencent:
                    from aq_next.market_terminal import read_retained_tencent_daily

                    profile_root, profile_lease = self._chart_history_profile_binding("TENCENT")
                    payload = read_retained_tencent_daily(
                        symbol, limit=limit, profile_root=profile_root, profile_lease=profile_lease,
                    )
                    return self._send(200, encode(payload))

                terminal = getattr(self.server, "market_terminal", None)
                if terminal is None:
                    terminal = MarketTerminal()
                    self.server.market_terminal = terminal
                if source_status:
                    from aq_next.data.market_source_selection import source_selection

                    application = getattr(self.workbench, "application", None)
                    application = getattr(application, "paper_application", application)
                    read_status = getattr(application, "market_source_status", None)
                    paper_sources = read_status() if callable(read_status) else {
                        "DAILY_RESEARCH": source_selection(
                            "DAILY_RESEARCH", "UNAVAILABLE", reason="PAPER_DATA_NOT_READY",
                        ),
                        "MINUTE_FILL": source_selection(
                            "MINUTE_FILL", "UNAVAILABLE", reason="PAPER_PARTIAL_SOURCE_NOT_READY",
                        ),
                    }
                    return self._send(200, encode({"source_selection": {
                        "QUOTE": terminal.cached_source_selection(symbol, interval, limit, provider_id),
                        "HISTORICAL_REPLAY": source_selection("HISTORICAL_REPLAY", "RUN_SCOPED"),
                        **paper_sources,
                    }}))
                request = {"interval": interval, "limit": limit}
                if provider_id is not None:
                    request["provider_id"] = provider_id
                hithink_requested = (
                    type(provider_id) is str
                    and provider_id.strip().upper() == "HITHINK_FINANCE_API"
                )
                if type(provider_id) is str and provider_id.strip().upper() == "IFIND":
                    profile_root, profile_lease = self._ifind_market_profile_binding()
                    # The reader holds a short Lease only for protected config;
                    # provider I/O does not occupy the profile operation domain.
                    if history_mode == "LOCAL_HISTORY":
                        request["ifind_history_mode"] = history_mode
                    if security_query is not None:
                        request["ifind_security_query"] = security_query
                    payload = terminal.read(symbol, **request, ifind_history_reader=self._ifind_chart_history_reader(
                        profile_root, profile_lease, expected_source_revision,
                    ))
                    if history_mode == "LOCAL_HISTORY":
                        data = payload.get("data") if type(payload) is dict else None
                        if (type(data) is not dict or payload.get("source_mode") != "LOCAL_HISTORY"
                                or data.get("transport") != "LOCAL_RECEIPT"
                                or data.get("origin") != "LOCAL_IFIND_HISTORY_UNVERIFIED"
                                or data.get("fresh_at") is not None or data.get("rights_status") != "UNKNOWN"
                                or any(data.get(key) is not False for key in (
                                    "model_input_authorized", "paper_data_eligible", "execution_authority"))):
                            raise MarketTerminalError("IFIND_LOCAL_HISTORY_IDENTITY_INVALID")
                    else:
                        self._check_ifind_chart_revision(
                            payload, profile_root, profile_lease, expected_source_revision,
                        )
                        if security_query is not None:
                            security = payload.get("security") if type(payload) is dict else None
                            if (type(security) is not dict or security.get("query") != security_query
                                    or security.get("symbol") != payload.get("symbol")
                                    or security.get("verification") != "IFIND_GET_ENTITIES_RECHECKED"):
                                raise MarketTerminalError("IFIND_SECURITY_SELECTION_MISMATCH")
                    return self._send(200, encode(payload))
                if hithink_requested:
                    profile_root, profile_lease = self._hithink_market_profile_binding()
                    provider_factory = self._hithink_market_provider_factory(
                        profile_root,
                        profile_lease,
                    )
                    # Hold the same lease across settings read and the
                    # controlled adapter call. No settings/provider object is
                    # saved on the handler or server between requests.
                    with profile_lease.operation():
                        payload = terminal.read(
                            symbol,
                            **request,
                            hithink_provider_factory=provider_factory,
                        )
                    return self._send(200, encode(payload))
                if type(provider_id) is str and provider_id.strip().upper() == "PINGAN_SKILL":
                    from aq_next.market_terminal import read_pingan_display

                    if interval not in {"1d", "1w", "1mo"}:
                        raise MarketTerminalError("MARKET_PINGAN_INTERVAL_UNSUPPORTED")
                    client = self._pingan_chart_client(require_verified=False)
                    if client is None:
                        raise MarketTerminalError("PINGAN_SKILL_CREDENTIALS_MISSING")
                    payload = read_pingan_display(
                        symbol, interval=interval, limit=limit, client=client, locked="PINGAN_SKILL",
                    )
                    return self._send(200, encode(payload))

                verified_pingan = (
                    self._pingan_chart_client(require_verified=True)
                    if provider_id is None and getattr(terminal, "_configured_provider", None) is None
                    else None
                )
                pingan_fallback_reason = None
                if verified_pingan is not None and interval in {"1d", "1w", "1mo"}:
                    from aq_next.market_terminal import read_pingan_display

                    try:
                        payload = read_pingan_display(
                            symbol, interval=interval, limit=limit, client=verified_pingan, locked=None,
                        )
                        return self._send(200, encode(payload))
                    except MarketTerminalError as exc:
                        pingan_fallback_reason = exc.code

                if type(terminal) is MarketTerminal and provider_id is None and interval not in {"1d", "1w", "1mo"}:
                    minute_order = self._minute_source_order()
                    if minute_order:
                        request["minute_source_order"] = minute_order
                payload = terminal.read(symbol, **request)
                if verified_pingan is not None and isinstance(payload, dict):
                    from aq_next.market_terminal import read_pingan_realtime_overlay

                    minute_tag = interval if interval.endswith("m") and interval != "1mo" else None
                    overlay = read_pingan_realtime_overlay(
                        symbol, client=verified_pingan, minute_interval=minute_tag,
                    )
                    if overlay is not None:
                        payload = {**payload, "pingan_realtime": overlay}
                    if pingan_fallback_reason:
                        payload = {**payload, "pingan_fallback_reason": pingan_fallback_reason}
                return self._send(200, encode(payload))
            except ProfileLeaseError:
                code = ("TENCENT_PROFILE_LEASE_UNAVAILABLE" if retained_tencent
                        else "IFIND_PROFILE_LEASE_UNAVAILABLE" if history_provider == "IFIND"
                        else "HITHINK_PROFILE_LEASE_UNAVAILABLE")
                return self._send(503, {"error": code})
            except MarketTerminalError as exc:
                from aq_next.data.market_source_selection import source_selection

                status = 422 if exc.code.endswith("INVALID") else 503
                result = {"error": exc.code}
                if status == 503:
                    result["source_selection"] = exc.selection or source_selection(
                        "QUOTE", "UNAVAILABLE", reason=exc.code,
                        locked=provider_id.strip().upper() if provider_id else None,
                    )
                return self._send(status, result)
        if path == "/app.js":
            prefix = ("window.__AQN_TOKEN=" + json.dumps(self.csrf_token) + ";\n").encode()
            return self._send(200, prefix + (ROOT / "app.js").read_bytes(), "text/javascript")
        if path == "/styles.css": return self._send(200, (ROOT / "styles.css").read_bytes(), "text/css")

        if path == "/api/risk-policy":
            return self._risk_policy_get()
        if path == "/api/events":
            return self._risk_events_get()
        if path.startswith("/api/history/export/"):
            return self._history_export_get(path)
        if not self.legacy_enabled: return self._send(410, {"error": "LEGACY_API_UNAVAILABLE_IN_ISOLATED_SESSION"})
        if path == "/api/history": return self._send(200, self.service.repo.history())
        if path == "/api/latest": return self._send(200, self.service.repo.latest() or {})
        if path == "/api/session": return self._send(200, encode(self.service.current_session) if self.service.current_session else {})
        if path == "/api/providers": return self._send(200, [encode(provider) for provider in self.service.providers.list()])
        if path == "/api/llm/config": return self._send(200, self.service.llm_settings.public_config())
        if path == "/api/market":
            symbol = parse_qs(urlparse(self.path).query).get("symbol", ["600519.SH"])[0]
            envelope = self.service.provider.envelope(symbol)
            return self._send(200, encode({"symbol": symbol, "dataset_revision_id": envelope.dataset_revision_id, "as_of_time": envelope.as_of_time, "bars": envelope.bars}))
        return self._send(404, {"error": "not found"})

    def _account_comparison_chat(self):
        """Use selected rows from the existing account directory owner only."""
        import hashlib
        from aq_next.account_http import AccountHttpService

        service = getattr(self, "_aqn_account_directory", None)
        workbench = getattr(self, "workbench", None)
        call = getattr(workbench, "account_comparison_chat", None)
        if type(service) is not AccountHttpService or not callable(call):
            return self._send(503, {"error": "ACCOUNT_COMPARISON_CHAT_OWNER_UNAVAILABLE"})
        payload = self._payload
        selected = payload.get("account_ids") if type(payload) is dict else None
        if (type(selected) is not list or not 2 <= len(selected) <= 8
                or any(type(item) is not str or not 1 <= len(item) <= 256
                       or not item.strip() for item in selected)
                or len(set(selected)) != len(selected)):
            return self._send(400, {"error": "ACCOUNT_COMPARISON_CHAT_REQUEST_INVALID"})
        selected = tuple(selected)

        def selected_catalog():
            current_profile = service._current_profile
            if (current_profile is None or getattr(workbench, "root", None) is None
                    or Path(current_profile).resolve(strict=True)
                    != Path(workbench.root).resolve(strict=True)):
                raise ValueError("ACCOUNT_COMPARISON_CHAT_OWNER_UNAVAILABLE")
            catalog, launcher = service._owners()
            accounts = catalog.list_accounts()
            if type(accounts) is not list:
                raise ValueError("ACCOUNT_COMPARISON_CATALOG_UNAVAILABLE")
            by_id = {}
            for account in accounts:
                if type(account) is not dict or type(account.get("account_id")) is not str:
                    raise ValueError("ACCOUNT_COMPARISON_CATALOG_UNAVAILABLE")
                account_id = account["account_id"]
                if account_id in by_id:
                    raise ValueError("ACCOUNT_COMPARISON_CATALOG_UNAVAILABLE")
                by_id[account_id] = account
            if any(account_id not in by_id for account_id in selected):
                raise ValueError("ACCOUNT_COMPARISON_ACCOUNT_UNAVAILABLE")
            return [by_id[account_id] for account_id in selected], launcher

        def catalog_binding(accounts):
            keys = ("account_id", "profile_name", "initial_cash", "status")
            if any(any(type(account.get(key)) is not str for key in keys) for account in accounts):
                raise ValueError("ACCOUNT_COMPARISON_CATALOG_UNAVAILABLE")
            frozen = [{key: account[key] for key in keys} for account in accounts]
            encoded = json.dumps(frozen, ensure_ascii=False, sort_keys=True,
                                 separators=(",", ":"), allow_nan=False).encode("utf-8")
            return hashlib.sha256(encoded).hexdigest()

        try:
            initial_accounts, _ = selected_catalog()
            selection_binding_digest = catalog_binding(initial_accounts)

            def comparison_guard():
                accounts, _ = selected_catalog()
                if catalog_binding(accounts) != selection_binding_digest:
                    raise ValueError("ACCOUNT_COMPARISON_CATALOG_CHANGED")

            def comparison_loader():
                # No host is opened or mutated. Only selected registered accounts
                # are sampled through the same bounded reader as the overview.
                accounts, launcher = selected_catalog()
                if catalog_binding(accounts) != selection_binding_digest:
                    raise ValueError("ACCOUNT_COMPARISON_CATALOG_CHANGED")
                rows = service._comparison_rows(accounts, launcher)
                comparison_guard()
                if (type(rows) is not list or len(rows) != len(selected)
                        or any(type(row) is not dict or row.get("account_id") != account_id
                               for account_id, row in zip(selected, rows))):
                    raise ValueError("ACCOUNT_COMPARISON_SOURCE_UNAVAILABLE")
                return rows

            result = call(payload, comparison_loader=comparison_loader,
                          selection_binding_digest=selection_binding_digest,
                          comparison_guard=comparison_guard)
            if (type(result) is not dict
                    or result.get("schema") != "AQN-ACCOUNT-COMPARISON-CHAT/1"
                    or result.get("command_key") != payload.get("command_key")
                    or result.get("account_ids") != list(selected)
                    or result.get("outcome_status") not in {"completed", "pending", "failed", "blocked"}
                    or type(result.get("reply")) is not str
                    or len(result["reply"]) > 12000
                    or type(result.get("limitations")) is not list
                    or len(result["limitations"]) > 32
                    or any(type(item) is not str or len(item) > 1000 for item in result["limitations"])
                    or result.get("execution_authority") is not False):
                raise ValueError("ACCOUNT_COMPARISON_CHAT_RESULT_INVALID")
            return self._send(200, result)
        except (ValueError, TypeError, RuntimeError, OSError, sqlite3.Error) as exc:
            code = getattr(exc, "code", None)
            if not isinstance(code, str) and isinstance(exc, ValueError):
                code = str(exc)
            if not isinstance(code, str) or re.fullmatch(r"[A-Z][A-Z0-9_]{2,119}", code) is None:
                code = "ACCOUNT_COMPARISON_CHAT_UNAVAILABLE"
            status = (400 if code.endswith("REQUEST_INVALID") else
                      409 if "CONFLICT" in code or code.endswith("CATALOG_CHANGED") else 503)
            return self._send(status, {"error": code, "code": code})

    def do_POST(self):
        # Consume a bounded body before replying. Closing a Windows socket with
        # unread request bytes can reset it and discard the rejection response.
        self.connection.settimeout(5)
        path = urlparse(self.path).path
        weixin_action = _WEIXIN_ROUTES.get(path)
        weixin_bridge = weixin_action in _WEIXIN_BRIDGE_ACTIONS
        max_body_bytes = _DEFAULT_REQUEST_BODY_MAX_BYTES
        if weixin_action:
            max_body_bytes = 32_768
        elif path == "/api/workbench/configure_account":
            # This envelope contains the versioned account-configuration body,
            # whose own codec limit is 2 MiB. Keep the extra allowance fixed
            # and small for the outer command_key/configuration JSON object;
            # every other endpoint retains the historical 500 KiB cap.
            from aq_next.paper_account_config import MAX_BYTES as account_config_max_bytes

            max_body_bytes = account_config_max_bytes + _CONFIG_REQUEST_ENVELOPE_MAX_BYTES
        elif path == _RESEARCH_DOCUMENT_IMPORT_PATH:
            max_body_bytes = MAX_DOCUMENT_BYTES
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self._send(400, {"error": "INVALID_LENGTH"}, close=True)
        if not 0 < length <= max_body_bytes or self.headers.get("Transfer-Encoding"):
            # Keep HTTP's 413 response readable on Windows by draining only
            # small, explicitly bounded bodies. Oversize data is never parsed
            # or retained, and large bodies are rejected without being read.
            if (not self.headers.get("Transfer-Encoding") and 0 < length <= _MAX_REJECT_DRAIN_BYTES
                    and not self._discard_oversize_request_body(length)):
                return self._send(408, {"error": "REQUEST_TIMEOUT"}, close=True)
            return self._send(413, {"error": "REQUEST_SIZE_INVALID"}, close=True)
        try:
            request_body = self.rfile.read(length)
        except TimeoutError:
            return self._send(408, {"error": "REQUEST_TIMEOUT"})
        if len(request_body) != length:
            return self._send(400, {"error": "INCOMPLETE_BODY"})
        if not self._host_allowed(): return self._send(403, {"error": "HOST_REJECTED"})
        origin = self.headers.get("Origin")
        if weixin_action and not ipaddress.ip_address(self.client_address[0]).is_loopback:
            return self._send(403, {"error": "PERSONAL_WEIXIN_LOOPBACK_REQUIRED"})
        if weixin_bridge and origin is not None:
            return self._send(403, {"error": "ORIGIN_REJECTED"})
        if origin and origin != "http://" + self.headers.get("Host", ""):
            return self._send(403, {"error": "ORIGIN_REJECTED"})
        if not weixin_bridge and self.headers.get("X-AQN-CSRF") != self.csrf_token:
            return self._send(403, {"error": "CSRF_REJECTED"})
        plugin_archive_action = path.rsplit("/", 1)[-1]
        if path == _RESEARCH_DOCUMENT_IMPORT_PATH:
            if self.headers.get_content_type() != "application/octet-stream":
                return self._send(415, {"error": "DOCUMENT_FILE_REQUIRED", "code": "DOCUMENT_FILE_REQUIRED"})
            names = self.headers.get_all("X-AQN-Document-Filename", [])
            try:
                if len(names) != 1:
                    raise ValueError("filename required")
                name = unquote(names[0], errors="strict")
            except ValueError:
                return self._send(400, {"error": "DOCUMENT_FILENAME_INVALID", "code": "DOCUMENT_FILENAME_INVALID"})
            self._payload = {"filename": name, "body": request_body}
            self._config6_duplicate_command_keys = None
        elif path.startswith("/api/workbench/") and plugin_archive_action in {
            "data_plugin_preview", "data_plugin_install", "data_plugin_upgrade",
        }:
            if self.headers.get_content_type() != "application/octet-stream":
                return self._send(415, {"error": "PLUGIN_ARCHIVE_REQUIRED"})
            self._payload = {"archive_bytes": request_body}
            if plugin_archive_action != "data_plugin_preview":
                self._payload["approval_token"] = self.headers.get(
                    "X-AQN-PLUGIN-APPROVAL", ""
                )
            self._config6_duplicate_command_keys = None
        else:
            if self.headers.get_content_type() != "application/json":
                return self._send(415, {"error": "JSON_REQUIRED"})
            try:
                self._config6_duplicate_command_keys = None
                if path == "/api/workbench/configure_account":
                    self._payload, self._config6_duplicate_command_keys = (
                        _parse_configure_account_request(request_body)
                    )
                else:
                    self._payload = json.loads(request_body)
                    if not isinstance(self._payload, dict):
                        raise ValueError("object required")
            except (ValueError, UnicodeDecodeError):
                return self._send(400, {"error": "INVALID_JSON"})
        restore_status = self._restore_marker_status()
        restore_history_query = path == "/api/workbench/restore_attempt_history_page"
        completed_restore_read = (
            restore_status == "COMPLETED"
            and path in {
                "/api/workbench/finance_archive_page",
                "/api/workbench/backtest_archived_list",
                "/api/workbench/backtest_archived_report",
                "/api/workbench/backtest_submission_status",
                "/api/workbench/manual_order_confirmation_read",
                "/api/workbench/manual_order_confirmation_list",
                "/api/workbench/strategy_messages_page",
                "/api/workbench/home_thread_list",
                "/api/workbench/home_thread_open",
                "/api/workbench/account_comparison_chat_history",
                "/api/workbench/minute_observation_discovery_page",
                "/api/workbench/minute_observation_discovery_close",
                "/api/workbench/minute_observation_read_only",
            }
        )
        if (restore_status == "COMPLETED"
                and (path == "/api/history/export"
                     or (match := _HISTORY_EXPORT_ACTION_PATH.fullmatch(path)) is not None
                     and match.group(2) == "cancel")):
            completed_restore_read = True
        # Keep the new-work fence at the HTTP boundary while dispatching only
        # the existing owner routes that validate safety actions and receipt
        # replay themselves. This is deliberately path-based; a request body
        # claiming action=CANCEL is not an admission capability. Preview token,
        # command key, action, and current marker semantics remain owner-checked.
        restore_owner_dispatch = path in {
            "/api/workbench/pause",
            "/api/workbench/stop",
            "/api/workbench/cancel_order",
            "/api/workbench/manual_order/confirm",
            "/api/workbench/manual_order_preview_confirm",
            "/api/profile-backup/adopt",
            "/api/profile-backup/complete",
        }
        if (
            restore_status != "ABSENT"
            and not restore_history_query
            and not completed_restore_read
            and not restore_owner_dispatch
            and not (restore_status == "COMPLETED"
                     and self._completed_restore_route_allowed("POST", path))
        ):
            return self._restore_pending_response(restore_status)
        if not self._host_exit_authorize("POST", path):
            return None
        if weixin_action:
            headers = self.headers.get_all("Authorization", []) if weixin_bridge else []
            authorization = (headers[0] if len(headers) == 1 else "") if weixin_bridge else None
            return self._personal_weixin_post(weixin_action, authorization)
        if path == "/api/accounts/comparison-chat":
            return self._account_comparison_chat()
        if path in {"/api/accounts/create", "/api/accounts/open", "/api/accounts/status"}:
            service = getattr(self, "_aqn_account_directory", None)
            if service is None:
                return self._send(503, {"error": "ACCOUNT_DIRECTORY_NOT_BOUND"})
            status, body = service.dispatch("POST", path, self._payload)
            if status == 200 and path == "/api/accounts/open":
                weixin = getattr(self, "_aqn_personal_weixin", None)
                if weixin is not None:
                    weixin.observe_account(lambda: self._payload["account_id"])
            return self._send(status, body)
        # CONFIG/6 duplicate-key rejection is a business result. Keep it behind
        # both existing HTTP fences so a pending restore or host-exit close
        # retains its original precedence over configure dispatch/rejection.
        if self._config6_duplicate_command_keys is not None:
            return self._send(
                200,
                _config6_duplicate_rejection(self._config6_duplicate_command_keys),
            )
        if path == "/api/strategy-summary/schedule":
            return self._strategy_summary_schedule_call("configure")
        owner = self._aqn_host_exit_owner
        if owner is not None and path.startswith("/api/host-exit/"):
            try:
                if path == "/api/host-exit/request":
                    if not self._host_exit_payload(self._payload, {"timeout_seconds"}):
                        raise ValueError("PAPER_HOST_EXIT_REQUEST_INVALID")
                    result = owner.request_host_exit(timeout_seconds=self._payload["timeout_seconds"])
                    return self._send(200, result)
                if path == "/api/host-exit/retry":
                    if not self._host_exit_payload(self._payload, {"close_id", "timeout_seconds"}):
                        raise ValueError("PAPER_HOST_EXIT_REQUEST_INVALID")
                    result = owner.retry_host_exit(close_id=self._payload["close_id"], timeout_seconds=self._payload["timeout_seconds"])
                    return self._send(200, result)
                if path == "/api/host-exit/cancel":
                    if not self._host_exit_payload(self._payload, {"close_id"}):
                        raise ValueError("PAPER_HOST_EXIT_REQUEST_INVALID")
                    return self._send(200, owner.cancel_before_generation(close_id=self._payload["close_id"]))
                if path == "/api/host-exit/confirm":
                    if not self._host_exit_payload(self._payload, {"close_id", "timeout_seconds"}):
                        raise ValueError("PAPER_HOST_EXIT_REQUEST_INVALID")
                    result = owner.confirm_http_exit(
                        close_id=self._payload["close_id"],
                        timeout_seconds=self._payload["timeout_seconds"],
                        request_thread=threading.current_thread(),
                    )
                    return self._host_exit_send_flushed(202, result)
                return self._send(404, {"error": "NOT_FOUND", "code": "NOT_FOUND"})
            except Exception as exc:
                code = getattr(exc, "code", None)
                if not isinstance(code, str) or not code.startswith("PAPER_HOST_EXIT_"):
                    code = "PAPER_HOST_EXIT_REQUEST_INVALID"
                status = 400 if code.endswith(("INVALID", "NOT_FOUND")) else 409
                return self._send(status, {"error": code, "code": code})
        if path == "/api/history/export":
            return self._history_export_prepare()
        history_export_action = _HISTORY_EXPORT_ACTION_PATH.fullmatch(path)
        if history_export_action is not None and history_export_action.group(2) == "cancel":
            return self._history_export_cancel(history_export_action.group(1))
        if path == "/api/profile-backup/prepare-upgrade":
            return self._profile_backup_schedule_call("prepare_upgrade")
        profile_backup_routes = {
            "/api/profile-backup/authority/initialize": "initialize_authority",
            "/api/profile-backup/capture": "capture",
            "/api/profile-backup/inspect": "inspect",
            "/api/profile-backup/restore": "restore",
            "/api/profile-backup/open-target": "open_target",
            "/api/profile-backup/adopt": "adopt",
            "/api/profile-backup/complete": "complete",
            "/api/profile-backup/transfer/prepare": "transfer_prepare",
            "/api/profile-backup/transfer/target-request": "transfer_target_request",
            "/api/profile-backup/transfer/export": "transfer_export",
            "/api/profile-backup/transfer/import": "transfer_import",
        }
        if path in profile_backup_routes:
            service = getattr(self, "_aqn_profile_backup_service", None)
            if service is None:
                return self._send(503, {"error": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED", "code": "PROFILE_BACKUP_BOOTSTRAP_REQUIRED"})
            try:
                status, result = getattr(service, profile_backup_routes[path])(self._payload)
                return self._send(status, result)
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_BACKUP_REQUEST_FAILED")
                if not isinstance(code, str) or not code.startswith(("PROFILE_BACKUP_", "PROFILE_CUT_", "PROFILE_RESTORE_", "PROFILE_TRANSFER_", "PAPER_")):
                    code = "PROFILE_BACKUP_REQUEST_FAILED"
                status = getattr(exc, "status", 422)
                body = {"error": code, "code": code}
                details = getattr(exc, "details", None)
                if type(details) is dict:
                    body.update(details)
                return self._send(status, body)
        if path == "/api/risk-policy/preview":
            return self._risk_policy_preview()
        if path == "/api/risk-policy/confirm":
            return self._risk_policy_confirm()
        if path == "/api/local-sandbox/chat/stream":
            return self._sandbox_chat_stream()
        if path in {"/api/local-sandbox/chat/dispatch", "/api/workbench/local_sandbox_dispatch"}:
            return self._sandbox_chat_post()
        workbench_routes = {
            "/api/workbench/manual_order/preview": "manual_order_preview",
            "/api/workbench/manual_order/confirm": "manual_order_preview_confirm",
            "/api/local-sandbox/cloud-grant": "local_sandbox_cloud_grant",
            "/api/local-sandbox/symbols/resolve": "local_sandbox_symbols_resolve",
            "/api/local-sandbox/watchlist": "local_sandbox_watchlist",
            "/api/local-sandbox/strategies": "local_sandbox_strategies",
            "/api/local-sandbox/actions/undo": "local_sandbox_undo",
            "/api/local-sandbox/eod-review": "local_sandbox_eod_review",
            "/api/local-sandbox/analytics": "local_sandbox_analytics",
            "/api/local-sandbox/export": "local_sandbox_export",
            "/api/local-sandbox/corporate-action": "local_sandbox_corporate_action",
            "/api/local-sandbox/scheduled-tasks": "local_sandbox_scheduled_tasks",
            "/api/local-sandbox/scheduled-tasks/cooldowns/cancel": "local_sandbox_cancel_cooldown",
            "/api/local-sandbox/intraday-alerts": "local_sandbox_intraday_alerts",
            "/api/local-sandbox/cash/adjust": "local_sandbox_adjust_cash",
            "/api/data-sources/priority": "save_data_source_priority",
        }
        if path in workbench_routes:
            path = "/api/workbench/" + workbench_routes[path]
        if path == '/api/display-preferences':
            return self._display_preferences_post()
        if path == '/api/host-preferences':
            return self._host_preferences_post()
        if path in _NOTIFICATION_ROUTES:
            return self._notification_post(_NOTIFICATION_ROUTES[path])
        if path == '/api/round-attribution':
            from aq_next.execution.round_attribution import RoundAttributionError
            from aq_next.paper_application import require_issued_paper_application, PaperApplicationError
            from aq_next.persistence.ledger import LedgerError
            application = getattr(self.workbench, 'application', None)
            application = getattr(application, 'paper_application', application)
            try:
                application = require_issued_paper_application(application)
                return self._send(200, application.record_round_attribution(self._payload))
            except (RoundAttributionError, LedgerError) as error:
                status = 409 if error.code in {'VERSION_CONFLICT', 'ROUND_ATTRIBUTION_IDEMPOTENCY_CONFLICT',
                    'ROUND_ATTRIBUTION_CONFLICT', 'IDEMPOTENCY_CONFLICT', 'INTENT_IDEMPOTENCY_CONFLICT'} else 422
                return self._send(status, {'error': error.code, 'code': error.code})
            except (PaperApplicationError, ValueError, RuntimeError, OSError, sqlite3.Error):
                return self._send(503, {'error': 'ROUND_SOURCE_UNAVAILABLE', 'code': 'ROUND_SOURCE_UNAVAILABLE'})
        if path == "/api/workbench/backtest_archived_list":
            return self._backtest_archived_list_page_post()
        if path == "/api/workbench/inspect_historical_replay_qualification":
            if type(self._payload) is not dict or self._payload:
                return self._send(400, {
                    "error": "PAPER_REPLAY_INSPECTION_REQUEST_INVALID",
                    "code": "PAPER_REPLAY_INSPECTION_REQUEST_INVALID",
                })
        if path == "/api/workbench/public_stock_news":
            from aq_next.data.public_stock_news import public_stock_news_http_response

            status, body = public_stock_news_http_response(self.workbench, self._payload)
            return self._send(status, body)
        if path.startswith("/api/workbench/"):
            try:
                action = path.rsplit("/", 1)[1]
                result = encode(self.workbench.execute(action, self._payload))
                if action in {
                    "initialize_account", "configure_account", "repair_account_configuration",
                    "assemble_account", "reassemble_account", "open_paper_application",
                }:
                    weixin = getattr(self, "_aqn_personal_weixin", None)
                    if weixin is not None:
                        weixin.observe_account(
                            lambda: self._personal_weixin_workbench()._local_sandbox_store().account_id,
                        )
                if action in {"manual_order_preview", "manual_order_preview_confirm"}:
                    return self._send(_manual_preview_http_status(result), result)
                return self._send(200, result)
            except DocumentLibraryError as exc:
                status = {
                    "DOCUMENT_LIBRARY_OWNER_UNAVAILABLE": 503,
                    "DOCUMENT_REQUEST_INVALID": 400,
                    "DOCUMENT_FILENAME_INVALID": 400,
                    "DOCUMENT_SIZE_LIMIT": 413,
                }.get(exc.code, 422)
                return self._send(status, {"error": exc.code, "code": exc.code})
            except LocalSandboxError as exc:
                status = (
                    404 if exc.code in {"SANDBOX_ORDER_NOT_FOUND", "SANDBOX_POSITION_NOT_FOUND"}
                    else 409 if exc.code in {
                        "SANDBOX_NOT_ACTIVE", "SANDBOX_NOT_ENABLED", "SANDBOX_T1_LOCKED",
                        "SANDBOX_INSUFFICIENT_CASH", "SANDBOX_INSUFFICIENT_POSITION",
                        "SANDBOX_ORDER_NOT_CANCELLABLE",
                        "SANDBOX_CASH_COMMAND_CONFLICT", "SANDBOX_ORDER_COMMAND_CONFLICT",
                    }
                    else 400 if exc.code.endswith(("_INVALID", "_REQUIRED"))
                    else 422
                )
                return self._send(status, {"error": exc.code, "code": exc.code, "message": str(exc)})
            except SnapshotImportError as exc:
                status = 503 if exc.code.startswith(("STORE_", "IMMUTABLE_STORE_")) else 422
                return self._send(status, {"error": str(exc), "code": exc.code})
            except PathGuardError:
                return self._send(503, {"error": "LOCAL_STORAGE_INTEGRITY_ERROR"})
            except (ValueError, KeyError, TypeError, RuntimeError) as exc:
                if action == "test_and_save_first_model_setup":
                    code = getattr(exc, "code", None) or str(exc)
                    if not re.fullmatch(r"(?:FIRST_MODEL_SETUP|PROFILE_RESTORE|PAPER_CLOSE)_[A-Z0-9_]{1,90}", code):
                        code = "FIRST_MODEL_SETUP_UNAVAILABLE"
                    if code == "FIRST_MODEL_SETUP_REQUEST_INVALID":
                        status = 400
                    elif code in {"FIRST_MODEL_SETUP_NOT_REQUIRED", "FIRST_MODEL_SETUP_IN_PROGRESS",
                                  "FIRST_MODEL_SETUP_COMMAND_CONFLICT"}:
                        status = 409
                    elif code in {"FIRST_MODEL_SETUP_STORAGE_UNAVAILABLE", "FIRST_MODEL_SETUP_UNAVAILABLE"}:
                        status = 503
                    else:
                        status = 422
                    return self._send(status, {"error": code, "code": code})
                if action in {"home_thread_memory_read", "home_thread_summary_save", "home_thread_summary_delete",
                              "home_account_preferences_read", "home_account_preference_save",
                              "home_account_preference_delete", "home_research_chat"}:
                    code = str(exc)
                    if re.fullmatch(r"[A-Z][A-Z0-9_]{2,100}", code) is not None:
                        status = (404 if code == "HOME_THREAD_NOT_FOUND" else 409 if code.endswith("CONFLICT")
                                  else 400 if code.endswith(("INVALID", "UNSUPPORTED", "UNKNOWN")) else 422)
                        return self._send(status, {"error": code, "code": code})
                restore_code = getattr(exc, "code", None)
                if not isinstance(restore_code, str) and isinstance(exc, ValueError):
                    restore_code = str(exc)
                if (
                    isinstance(restore_code, str)
                    and restore_code.startswith("PROFILE_RESTORE_ATTEMPT_")
                    and restore_code
                    and all(char in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for char in restore_code)
                ):
                    unavailable = any(tag in restore_code for tag in (
                        "STORE_UNAVAILABLE", "HISTORY_INCOMPLETE", "CHAIN_INVALID", "IDENTITY_UNAVAILABLE",
                    ))
                    status = (
                        400 if restore_code == "PROFILE_RESTORE_ATTEMPT_REQUEST_INVALID"
                        else 503 if unavailable else 422
                    )
                    return self._send(status, {"error": restore_code, "code": restore_code})
                archive_code = getattr(exc, "code", "")
                if isinstance(archive_code, str) and archive_code.startswith("RESEARCH_ARCHIVE_"):
                    status = (409 if archive_code.endswith(("CONFLICT", "SOURCE_CHANGED")) else
                        503 if archive_code.endswith(("INTEGRITY_ERROR", "SOURCE_INVALID", "SOURCE_UNAVAILABLE")) else 422)
                    return self._send(status, {"error": archive_code, "code": archive_code})
                minute_replay_code = getattr(exc, "code", None)
                if (
                    isinstance(minute_replay_code, str)
                    and minute_replay_code.startswith("MINUTE_REPLAY_")
                ):
                    if minute_replay_code == "MINUTE_REPLAY_DATASET_NOT_FOUND":
                        status = 404
                    elif minute_replay_code in {
                        "MINUTE_REPLAY_DATASET_CONTENT_CHANGED",
                        "MINUTE_REPLAY_DATASET_IDEMPOTENCY_CONFLICT",
                    }:
                        status = 409
                    elif any(tag in minute_replay_code for tag in (
                        "STORE_UNAVAILABLE", "PROFILE_LEASE", "INTEGRITY_INVALID",
                    )):
                        status = 503
                    else:
                        status = 422
                    return self._send(
                        status,
                        {"error": minute_replay_code, "code": minute_replay_code},
                    )
                integration_code = getattr(exc, "code", None)
                if not isinstance(integration_code, str) and isinstance(exc, ValueError):
                    integration_code = str(exc)
                if isinstance(integration_code, str) and integration_code.startswith(
                    "STRATEGY_MESSAGES_",
                ):
                    if integration_code in {
                        "STRATEGY_MESSAGES_CURSOR_SCOPE_CHANGED",
                    }:
                        status = 409
                    elif integration_code in {
                        "STRATEGY_MESSAGES_ACCOUNT_UNAVAILABLE",
                    }:
                        status = 409
                    elif any(tag in integration_code for tag in (
                        "STORE_UNAVAILABLE", "PROFILE_", "OWNER_",
                    )):
                        status = 503
                    elif integration_code.endswith("INVALID") or "REQUEST" in integration_code:
                        status = 400
                    else:
                        status = 422
                    return self._send(status, {"error": integration_code, "code": integration_code})
                if isinstance(integration_code, str) and integration_code.startswith(
                    ("CUSTOM_HTTP_", "STRATEGY_SUMMARY_"),
                ):
                    replay_http_status = getattr(exc, "http_status", None)
                    if (
                        integration_code.startswith("CUSTOM_HTTP_REPLAY_")
                        and type(replay_http_status) is int
                        and 400 <= replay_http_status <= 599
                    ):
                        status = replay_http_status
                    elif integration_code == "CUSTOM_HTTP_TIMEOUT":
                        status = 504
                    elif integration_code == "CUSTOM_HTTP_TRANSPORT_FAILED":
                        status = 502
                    elif integration_code in {
                        "CUSTOM_HTTP_NOT_CONFIGURED", "CUSTOM_HTTP_CREDENTIAL_REQUIRED",
                    }:
                        status = 409
                    elif integration_code == "STRATEGY_SUMMARY_ACCOUNT_UNAVAILABLE":
                        status = 409
                    elif integration_code.endswith("NOT_FOUND"):
                        status = 404
                    elif any(tag in integration_code for tag in (
                        "STORE_", "SERVICE_UNAVAILABLE", "PROFILE_", "OWNER_",
                    )):
                        status = 503
                    elif "REQUEST" in integration_code or "CONFIGURATION" in integration_code:
                        status = 400
                    else:
                        status = 422
                    body = {"error": integration_code, "code": integration_code}
                    upstream_status = getattr(exc, "http_status", None)
                    if integration_code == "CUSTOM_HTTP_HTTP_STATUS" and type(upstream_status) is int:
                        status = 502
                        body["upstream_status"] = upstream_status
                    return self._send(status, body)
                if integration_code == "HOME_CHAT_REQUEST_INVALID":
                    return self._send(
                        400,
                        {"error": integration_code, "code": integration_code},
                    )
                if isinstance(integration_code, str) and integration_code.startswith(
                    ("HOME_CHAT_MCP_", "HOME_CHAT_PLUGIN_"),
                ):
                    if integration_code in {
                        "HOME_CHAT_MCP_COMMAND_CONFLICT",
                        "HOME_CHAT_PLUGIN_COMMAND_CONFLICT",
                    }:
                        status = 409
                    elif integration_code in {
                        "HOME_CHAT_MCP_SOURCE_NOT_FOUND",
                        "HOME_CHAT_PLUGIN_SOURCE_NOT_FOUND",
                    }:
                        status = 404
                    elif integration_code in {
                        "HOME_CHAT_MCP_SOURCES_INVALID",
                        "HOME_CHAT_MCP_SOURCE_PROFILE_MISMATCH",
                        "HOME_CHAT_MCP_SOURCE_PROFILE_UNAVAILABLE",
                        "HOME_CHAT_PLUGIN_SOURCES_INVALID",
                        "HOME_CHAT_PLUGIN_SOURCE_PROFILE_MISMATCH",
                        "HOME_CHAT_PLUGIN_SOURCE_PROFILE_UNAVAILABLE",
                    }:
                        status = 400 if integration_code.endswith("SOURCES_INVALID") else 503
                    elif integration_code in {
                        "HOME_CHAT_MCP_SOURCE_STORE_UNAVAILABLE",
                        "HOME_CHAT_PLUGIN_SOURCE_STORE_UNAVAILABLE",
                    }:
                        status = 503
                    else:
                        status = 422
                    return self._send(
                        status,
                        {"error": integration_code, "code": integration_code},
                    )
                paper_status, paper_code = _paper_http_status(exc)
                if paper_status is not None:
                    body = {"error": paper_code, "code": paper_code}
                    if paper_code == "MANUAL_ORDER_PREVIEW_REQUIRED":
                        body["preview_path"] = "/api/workbench/manual_order/preview"
                        body["confirm_path"] = "/api/workbench/manual_order/confirm"
                    if paper_code == "ROUND_COOLDOWN_ACTIVE":
                        body["next_run_at"] = getattr(exc, "next_run_at", None)
                    return self._send(paper_status, body)
                # B9: backtest 拒绝码（词表①）按 PLAN HTTP 列精确映射，响应体
                # 沿既有 {"error": ...} 形状并补 code/subcode；非回测错误
                # （含无 .code 属性的一切既有 ValueError/RuntimeError）在此
                # 分支逐字节保持 422 行为不变。500 类不进 HTTP 层。
                status, code = _backtest_http_status(exc)
                if status is not None:
                    body = {"error": str(exc), "code": code}
                    subcode = getattr(exc, "subcode", None)
                    if subcode:
                        body["subcode"] = subcode
                    return self._send(status, body)
                return self._send(422, {"error": str(exc)})
            except (OSError, sqlite3.Error):
                return self._send(503, {"error": "LOCAL_STORAGE_UNAVAILABLE"})
        if path in ("/api/risk-policy/lock/acknowledge", "/api/risk-policy/lock/release"):
            return self._risk_lock_post(path)
        if not self.legacy_enabled: return self._send(410, {"error": "LEGACY_API_UNAVAILABLE_IN_ISOLATED_SESSION"})
        if path == "/api/session/action":
            return self._send(410, {"error": "LEGACY_SESSION_RETIRED_USE_WORKBENCH"})
        if path == "/api/providers":
            payload = self._payload
            try:
                provider = self.service.providers.add_custom(display_name=str(payload.get("display_name", "")), kind=str(payload.get("kind", "rest-api")), base_url=str(payload.get("base_url", "")), auth_env=str(payload.get("auth_env", "")) or None, capabilities=list(payload.get("capabilities", [])))
                return self._send(201, encode(provider))
            except ValueError as exc: return self._send(400, {"error": str(exc)})
        if path == "/api/providers/config":
            payload = self._payload
            try:
                provider = self.service.providers.update(str(payload.get("provider_id", "")), base_url=payload.get("base_url"), auth_env=payload.get("auth_env"), enabled=payload.get("enabled"), notes=payload.get("notes"))
                return self._send(200, encode(provider))
            except ValueError as exc: return self._send(400, {"error": str(exc)})
        if path == "/api/llm/config":
            payload = self._payload
            try: return self._send(200, self.service.llm_settings.save(payload))
            except (TypeError, ValueError) as exc: return self._send(400, {"error": str(exc)})
        if path == "/api/provider/test":
            payload = self._payload
            config = self.service.llm_settings.config()
            if not payload:
                return self._send(422, {"error": "MODEL_TEST_REQUEST_REQUIRED"})
            # A request body cannot temporarily override the persisted model
            # profile; save/reload is the configuration boundary.
            if payload.get("provider_type") not in {None, config.provider_type}:
                return self._send(422, {"error": "MODEL_CONFIGURATION_SAVE_REQUIRED"})
            selected_model = str(payload.get("model") or config.quick_model)
            if selected_model not in {config.quick_model, config.deep_model}:
                return self._send(422, {"error": "MODEL_CONFIGURATION_SAVE_REQUIRED"})
            if config.provider_type == "offline-demo":
                result = ProviderConnectionResult(ConnectionStatus.OFFLINE_DEMO_PROVIDER, selected_model, "当前使用离线演示 Provider，不是真实模型")
            else:
                try:
                    from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint

                    validate_user_endpoint(config)
                    connection, key = self.service.llm_settings.connection_settings()
                    result = OpenAICompatibleProvider(connection, key).test_connection(model=selected_model)
                except (ValueError, ProviderRequestError, ConfiguredModelError) as exc:
                    return self._send(422, {"error": getattr(exc, "code", str(exc))})
            return self._send(200, encode(result))
        if path == "/api/provider/inference-test":
            try:
                command_key = Workbench._command_key(self._payload, "MODEL_TEST_REQUEST_INVALID")
            except ValueError as exc:
                return self._send(422, {"error": str(exc)})
            settings = self.service.llm_settings
            config, key = settings.connection_settings()
            if config.provider_type == "offline-demo":
                return self._send(422, {"error": "OFFLINE_DEMO_PROVIDER"})
            if not config.enabled:
                return self._send(422, {"error": "MODEL_NOT_ENABLED"})
            try:
                from aq_next.providers.configured_model import ConfiguredModelError, run_configured_inference_test
                from aq_next.providers.budgeted import BudgetedProviderError

                content = run_configured_inference_test(
                    settings.root, profile_lease=settings._profile_lease,
                    config=config, api_key=key,
                    request_id=f"settings-inference:{command_key}",
                    model=config.quick_model,
                )
            except (ProviderRequestError, ConfiguredModelError, BudgetedProviderError) as exc:
                status = getattr(getattr(exc, "status", None), "value", None) or getattr(exc, "code", str(exc))
                return self._send(422, {"error": status, "protocol": config.protocol, "model": config.quick_model})
            return self._send(200, {"status": "INFERENCE_COMPLETED", "protocol": config.protocol, "model": config.quick_model, "content": content[:2000]})
        if path != "/api/run": return self._send(404, {"error": "not found"})
        return self._send(410, {"error": "LEGACY_RUN_RETIRED_USE_WORKBENCH"})

    def do_PUT(self):
        # T07c：防护序列逐行复刻 do_POST——先有界读体再答复（Windows 上带着
        # 未读请求字节关套接字会 RST 并丢弃拒绝响应），然后 Host 白名单 ->
        # Origin -> X-AQN-CSRF -> Content-Type -> 尺寸 -> JSON 校验。
        self.connection.settimeout(5)
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self._send(400, {"error": "INVALID_LENGTH"})
        if not 0 < length <= 512000 or self.headers.get("Transfer-Encoding"):
            return self._send(413, {"error": "REQUEST_SIZE_INVALID"})
        try:
            request_body = self.rfile.read(length)
        except TimeoutError:
            return self._send(408, {"error": "REQUEST_TIMEOUT"})
        if len(request_body) != length:
            return self._send(400, {"error": "INCOMPLETE_BODY"})
        if not self._host_allowed(): return self._send(403, {"error": "HOST_REJECTED"})
        origin = self.headers.get("Origin")
        if origin and origin != "http://" + self.headers.get("Host", ""):
            return self._send(403, {"error": "ORIGIN_REJECTED"})
        if self.headers.get("X-AQN-CSRF") != self.csrf_token:
            return self._send(403, {"error": "CSRF_REJECTED"})
        if self.headers.get_content_type() != "application/json":
            return self._send(415, {"error": "JSON_REQUIRED"})
        try:
            self._payload = json.loads(request_body)
            if not isinstance(self._payload, dict): raise ValueError("object required")
        except (ValueError, UnicodeDecodeError):
            return self._send(400, {"error": "INVALID_JSON"})
        path = urlparse(self.path).path
        restore_status = self._restore_marker_status()
        if restore_status != "ABSENT":
            return self._restore_pending_response(restore_status)
        if not self._host_exit_authorize("PUT", path):
            return None
        if path == "/api/risk-policy":
            return self._risk_policy_put()
        return self._send(404, {"error": "not found"})


def handler_for_workbench(workbench: Workbench | None = None, *, application=None, profile_lease=None):
    """Bind one server to one workbench and one CSRF token, without globals."""
    if workbench is not None and application is not None:
        raise ValueError("WORKBENCH_APPLICATION_CONFLICT")
    if application is not None:
        from aq_next.paper_application import (
            PaperApplicationError,
            require_issued_paper_application,
        )
        try:
            application = require_issued_paper_application(application)
        except PaperApplicationError as exc:
            raise ValueError("TRUSTED_PAPER_APPLICATION_REQUIRED") from exc
        workbench = Workbench(application.profile_dir, application=application)
    if type(workbench) is not Workbench:
        raise ValueError("TRUSTED_WORKBENCH_REQUIRED")
    if workbench.application is not None:
        from aq_next.paper_application import (
            PaperApplicationError,
            require_issued_paper_application,
        )
        try:
            bound_application = require_issued_paper_application(workbench.application)
        except PaperApplicationError as exc:
            raise ValueError("TRUSTED_PAPER_APPLICATION_REQUIRED") from exc
        if Path(workbench.root).expanduser().absolute() != Path(
            bound_application.profile_dir
        ).expanduser().absolute():
            raise ValueError("PAPER_APPLICATION_PROFILE_MISMATCH")
    workbench_lease = getattr(workbench, "_profile_lease", None)
    if profile_lease is not None and profile_lease is not workbench_lease:
        raise ValueError("UNTRUSTED_PROFILE_LEASE")
    profile_lease = workbench_lease
    if profile_lease is not None:
        profile_lease.assert_owner()
    token = secrets.token_urlsafe(32)
    preferences = _bound_display_preferences(workbench.root, profile_lease)
    comparison_application = workbench.application
    personal_weixin = workbench.personal_weixin

    class BoundHandler(Handler):
        legacy_enabled = False
        display_preferences = preferences
        _aqn_comparison_application = comparison_application
        _aqn_weixin_available = True
        _aqn_personal_weixin = personal_weixin

        @staticmethod
        def refresh_personal_weixin_connection(port):
            if workbench.validation_session is None:
                _refresh_personal_weixin_connection(
                    personal_weixin, port, lambda: workbench._local_sandbox_store().account_id,
                )

        @property
        def workbench(self):
            return workbench

        @property
        def csrf_token(self):
            return token

        @property
        def service(self):
            raise RuntimeError("LEGACY_SERVICE_UNAVAILABLE_IN_ISOLATED_SESSION")

    return BoundHandler


def handler_for_bootstrap(
    application, *, host_owner=None, target_launcher=None, history_export_temp_dir=None,
):
    """Bind the normal status UI to one factory-issued read-only bootstrap."""
    from aq_next.paper_bootstrap import (
        BootstrapApplicationError,
        bootstrap_workbench_for,
        require_issued_bootstrap_application,
    )

    try:
        application = require_issued_bootstrap_application(application)
        workbench = bootstrap_workbench_for(application)
    except BootstrapApplicationError as exc:
        raise ValueError("TRUSTED_BOOTSTRAP_APPLICATION_REQUIRED") from exc
    if host_owner is not None:
        from aq_next.paper_host_lifecycle import is_issued_host_exit_owner
        if (not is_issued_host_exit_owner(host_owner)
                or not host_owner.matches_bootstrap(application, application._profile_lease)):
            raise ValueError("TRUSTED_HOST_EXIT_OWNER_REQUIRED")
    from aq_next.profile_backup_http import ProfileBackupHttpService
    from aq_next.history_export import HistoryExportManager
    host_preferences_service = None
    host_preferences_lookup_failed = False
    if host_owner is not None:
        try:
            host_preferences_service = host_owner.host_preferences_service
        except Exception:
            host_preferences_lookup_failed = True
    if host_preferences_service is None and not host_preferences_lookup_failed:
        # Browser and standalone bootstrap handlers retain their original
        # manual-backup service. A live host with a preferences owner must use
        # that owner's service instance instead of creating a second one.
        profile_backup_service = ProfileBackupHttpService(
            application, target_launcher=target_launcher,
        )
    else:
        profile_backup_service = None
        try:
            candidate = getattr(host_preferences_service, "profile_backup_service", None)
            if (
                type(candidate) is ProfileBackupHttpService
                and candidate.application is application
                and getattr(candidate.application, "_profile_lease", None)
                is application._profile_lease
            ):
                candidate.bind_target_launcher(target_launcher)
                profile_backup_service = candidate
        except Exception:
            # A malformed/foreign service is unavailable. Do not construct a
            # replacement beside the host owner's service.
            profile_backup_service = None
    if profile_backup_service is not None and host_owner is not None:
        profile_backup_service.bind_host_owner(host_owner)
    token = secrets.token_urlsafe(32)
    preferences = _bound_display_preferences(application.profile_dir, application._profile_lease)
    history_export_manager = HistoryExportManager(history_export_temp_dir)

    from aq_next.account_http import AccountHttpService
    from aq_next.runtime_paths import user_data_dir
    account_directory = AccountHttpService(user_data_dir(), current_profile=application.profile_dir)
    personal_weixin = PersonalWeixin(Path(application.profile_dir), application._profile_lease)

    class BootstrapHandler(Handler):
        _aqn_account_directory = account_directory
        legacy_enabled = False
        display_preferences = preferences
        _aqn_host_exit_owner = host_owner
        _aqn_bootstrap = application
        _aqn_profile_backup_service = profile_backup_service
        _aqn_history_export_manager = history_export_manager
        _aqn_csrf_token = token
        _aqn_weixin_available = True
        _aqn_personal_weixin = personal_weixin

        @staticmethod
        def refresh_personal_weixin_connection(port):
            if application.restore_marker_status() == "ABSENT":
                _refresh_personal_weixin_connection(
                    personal_weixin, port,
                    lambda: workbench._workbench_for_current_state()._local_sandbox_store().account_id,
                )

        def _personal_weixin_workbench(self):
            application._require_open()
            application._assert_profile()
            application._require_restore_clear()
            return workbench._workbench_for_current_state()

        @property
        def csrf_token(self):
            return token

        @property
        def workbench(self):
            return workbench

        @property
        def service(self):
            raise RuntimeError("LEGACY_SERVICE_UNAVAILABLE_IN_BOOTSTRAP")

    return BootstrapHandler


def _refresh_personal_weixin_connection(bridge_service, port, current_account=None):
    try:
        bridge_service.refresh(f"http://127.0.0.1:{port}", current_account)
    except (ValueError, RuntimeError, OSError):
        # The status endpoint returns a scoped error if the store remains unavailable.
        pass


def _bound_display_preferences(profile_root, profile_lease):
    if profile_lease is None:
        return None
    preferences = DisplayPreferences(profile_lease)
    if preferences.root.resolve() != Path(profile_root).expanduser().absolute().resolve():
        raise ValueError('DISPLAY_PREFERENCES_PROFILE_MISMATCH')
    return preferences


def _complete_usage_status_dto(state):
    """Make absent usage owners explicit without inferring readiness or grants."""
    if type(state) is not dict:
        raise TypeError("WORKBENCH_STATUS_INVALID")
    if "model_data_status" not in state:
        from aq_next.providers.model_data_status import build_model_data_status

        state["model_data_status"] = build_model_data_status(
            state.get("model_settings"), state.get("data_sources")
        )
    if "model_budget" not in state:
        state["model_budget"] = {
            "status": "UNAVAILABLE",
            "reason": "MODEL_BUDGET_OWNER_NOT_BOUND",
            "execution_authority": False,
        }
    if "data_budget" not in state:
        state["data_budget"] = {
            "status": "UNAVAILABLE",
            "reason": "DATA_BUDGET_OWNER_NOT_BOUND",
            "execution_authority": False,
        }
    if "test_call_budget" not in state:
        validation = state.get("validation")
        validation_budget = (
            validation.get("budget")
            if type(validation) is dict and type(validation.get("budget")) is dict
            else None
        )
        state["test_call_budget"] = (
            validation_budget
            if validation_budget is not None
            else {
                "status": "UNAVAILABLE",
                "limit_origin": "TEST_CALL",
                "reason": "VALIDATION_SESSION_NOT_BOUND",
                "execution_authority": False,
            }
        )
    return state


def handler_for_profile(
    profile_root: str | Path, *, application=None, workbench=None, profile_lease=None,
    history_export_temp_dir=None,
):
    """Bind legacy and workbench routes to one explicit profile root."""
    if application is not None and workbench is not None:
        raise ValueError("WORKBENCH_APPLICATION_CONFLICT")
    if application is not None:
        from aq_next.paper_application import (
            PaperApplicationError,
            require_issued_paper_application,
        )
        try:
            application = require_issued_paper_application(application)
        except PaperApplicationError as exc:
            raise ValueError("TRUSTED_PAPER_APPLICATION_REQUIRED") from exc
        workbench = Workbench(application.profile_dir, application=application)
        application_lease = getattr(application, "_profile_lease", None)
        if profile_lease is not None and profile_lease is not application_lease:
            raise ValueError("PROFILE_LEASE_MISMATCH")
        profile_lease = application_lease
    if workbench is not None and type(workbench) is not Workbench:
        raise ValueError("TRUSTED_WORKBENCH_REQUIRED")
    root = Path(profile_root).expanduser().absolute()
    if profile_lease is not None:
        from aq_next.persistence.profile_lease import ProfileLease
        if type(profile_lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")
        profile_lease.assert_owner()
        if profile_lease.profile_root.resolve() != root.resolve():
            raise ValueError("PROFILE_LEASE_MISMATCH")
    if workbench is not None:
        workbench_lease = getattr(workbench, "_profile_lease", None)
        if profile_lease is not None and workbench_lease is not profile_lease:
            raise ValueError("PROFILE_LEASE_MISMATCH")
        if profile_lease is None:
            profile_lease = workbench_lease
        if profile_lease is None:
            raise ValueError("PROFILE_LEASE_REQUIRED")
    if workbench is not None and Path(workbench.root).expanduser().absolute() != root:
        raise ValueError("PAPER_APPLICATION_PROFILE_MISMATCH")
    if workbench is not None and workbench.application is not None:
        from aq_next.paper_application import (
            PaperApplicationError,
            require_issued_paper_application,
        )
        try:
            bound_application = require_issued_paper_application(workbench.application)
        except PaperApplicationError as exc:
            raise ValueError("TRUSTED_PAPER_APPLICATION_REQUIRED") from exc
        if Path(bound_application.profile_dir).expanduser().absolute() != root:
            raise ValueError("PAPER_APPLICATION_PROFILE_MISMATCH")
    if application is not None and Path(application.profile_dir).expanduser().absolute() != root:
        raise ValueError("PAPER_APPLICATION_PROFILE_MISMATCH")
    token = secrets.token_urlsafe(32)
    preferences = _bound_display_preferences(root, profile_lease)
    from aq_next.history_export import HistoryExportManager

    history_export_manager = HistoryExportManager(history_export_temp_dir)
    resource_lock = threading.Lock()
    bound_workbench = workbench
    bound_service = None
    personal_weixin = (
        bound_workbench.personal_weixin if bound_workbench is not None else
        PersonalWeixin(root, profile_lease) if profile_lease is not None else None
    )

    def profile_workbench():
        nonlocal bound_workbench
        with resource_lock:
            if bound_workbench is None:
                if profile_lease is None:
                    raise RuntimeError("PROFILE_LEASE_REQUIRED")
                bound_workbench = Workbench(root, profile_lease=profile_lease)
            return bound_workbench

    class ProfileHandler(Handler):
        legacy_enabled = bound_workbench is None
        display_preferences = preferences
        _aqn_profile_root = root
        _aqn_profile_lease = profile_lease
        _aqn_restore_marker_required = profile_lease is not None or bound_workbench is not None
        _aqn_history_export_manager = history_export_manager
        _aqn_weixin_available = profile_lease is not None
        _aqn_personal_weixin = personal_weixin

        @staticmethod
        def refresh_personal_weixin_connection(port):
            if personal_weixin is not None:
                _refresh_personal_weixin_connection(
                    personal_weixin, port, lambda: profile_workbench()._local_sandbox_store().account_id,
                )

        @property
        def csrf_token(self):
            return token

        @property
        def workbench(self):
            return profile_workbench()

        @property
        def service(self):
            nonlocal bound_service
            with resource_lock:
                if bound_service is None:
                    if profile_lease is None:
                        raise RuntimeError("PROFILE_LEASE_REQUIRED")
                    bound_service = AstraQuantNextService(root, profile_lease=profile_lease)
                return bound_service

    return ProfileHandler


def main(argv=None):
    import argparse

    from aq_next.desktop import DrainingHTTPServer, _launch_restored_profile_target
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    parser = argparse.ArgumentParser(description="QuantVista local Paper terminal")
    parser.add_argument("--profile", type=Path, help="Isolated account directory (default: user profile)")
    parser.add_argument("--port", type=int, default=8765, help="Loopback port; 0 selects a free port")
    parser.add_argument(
        "--history-export-temp-dir", type=Path,
        help="Directory for short-lived bounded history export files",
    )
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535:
        parser.error("--port must be between 0 and 65535")
    root = args.profile if args.profile is not None else profile_dir()
    lease = ProfileLease.acquire(root)
    root = lease.profile_root
    server = None
    bootstrap = None
    handler_type = None
    try:
        bootstrap = create_bootstrap_application(root, lease)
        handler_type = handler_for_bootstrap(
            bootstrap,
            target_launcher=_launch_restored_profile_target,
            history_export_temp_dir=args.history_export_temp_dir,
        )
        server = DrainingHTTPServer(
            ("127.0.0.1", args.port),
            handler_type,
        )
        server.daemon_threads = False
        server.block_on_close = True
        print(f"QuantVista UI: http://127.0.0.1:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    finally:
        if server is not None:
            server.server_close()
        if handler_type is not None:
            handler_type._aqn_history_export_manager.close()
        if bootstrap is not None:
            bootstrap.close()
        lease.close()


if __name__ == "__main__": main()
