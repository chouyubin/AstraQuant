"""Web-facing handles for the runtime; clients cannot supply trusted objects."""
from __future__ import annotations

from dataclasses import asdict
from contextlib import contextmanager, nullcontext
from collections.abc import Mapping
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
import hashlib
import logging
import math
import re
from pathlib import Path
import stat
import threading
from weakref import WeakValueDictionary
import sqlite3

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.free_market_data import (
    EfinanceAshareProvider,
    FreeMarketDataError,
    latest_available_trade_date,
)
from aq_next.data.provider_registry import BUILTIN_PROVIDERS, ProviderRegistry
from aq_next.contracts import digest
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.runtime import ApplicationRuntime, ShadowResearchRuntime, research_result_payload
from aq_next.persistence.import_views import ImportViewIndex, view_id
from aq_next.persistence.knowledge import KnowledgeStore
from aq_next.persistence.path_guard import PathGuardError
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.research.graph_records import GraphResearchRecord, GraphResearchRecordStore
from aq_next.research.team import V2_ROLE_SPECS, ResearchTeamRunner
from aq_next.research.team_records import TeamRecordStore
from aq_next.strategy_workspace import (
    StrategyWorkspaceError,
    StrategyWorkspaceStore,
    validate_paper_role_chat_request,
)
from aq_next.unified_memory import (
    assemble_unified_memory,
    maybe_compact_thread_summary,
    resolve_task_role_key,
    write_workspace_note,
)
from aq_next.paper_resource_close import (
    BootstrapCloseGeneration,
    CloseDeadline,
    PaperCloseAdmission,
    PaperCloseError,
    WorkbenchDrainStatus,
)


# A hand-supplied snapshot document is untrusted input.  Bound it before parsing
# so a large or hostile document cannot be read into memory.  The bound is
# generous for a real snapshot: the sample in static/assets is under 1 KB, and a
# few instruments over a year of daily bars stays far below it.
MAX_IMPORT_DOCUMENT_BYTES = 512 * 1024
BACKTEST_WORKER_HANDSHAKE_SECONDS = 5.0
_LOG = logging.getLogger(__name__)


class RoundCooldownError(RuntimeError):
    """A research-now request arrived inside the scheduler round cooldown.

    The stable error code lives on [code] (the web layer maps RuntimeError to
    4xx and echoes that code); [next_run_at] carries the scheduler cooldown
    anchor (ISO string).
    """

    def __init__(self, code: str, *, next_run_at: str | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.next_run_at = next_run_at


class ManualOrderPreviewRequiredError(ValueError):
    """Direct order submission cannot bypass the external preview flow."""

    code = "MANUAL_ORDER_PREVIEW_REQUIRED"

    def __init__(self) -> None:
        super().__init__(self.code)


def read_only_account_comparison_snapshot(application, *, marks=None) -> dict[str, object]:
    """Read the comparison DTO from an already-issued Paper owner.

    This gateway never constructs a Workbench or calls its status projection.
    The optional marks are only the host's already-cached display marks.
    """
    from aq_next.paper_application import (
        PaperApplicationError,
        require_issued_paper_application,
    )

    try:
        issued = require_issued_paper_application(application)
        snapshot = issued.read_only_account_comparison_snapshot(marks=marks)
    except PaperApplicationError:
        raise
    except Exception as exc:
        raise ValueError("ACCOUNT_COMPARISON_OWNER_UNAVAILABLE") from exc
    money = re.compile(r"^-?[0-9]{1,18}\.[0-9]{2}$")
    text = lambda value, limit=128: (
        type(value) is str and 0 < len(value) <= limit
        and not any(ord(char) < 0x20 for char in value)
    )
    if (type(snapshot) is not dict
            or set(snapshot) != {
                "schema", "account_id", "runtime", "portfolio", "history",
                "application", "scheduler",
            }
            or snapshot.get("schema") != "AQN-ACCOUNT-COMPARISON-SNAPSHOT/2"
            or not text(snapshot.get("account_id"), 256)):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    runtime = snapshot.get("runtime")
    if (type(runtime) is not dict or set(runtime) != {"strategy_version", "ledger"}
            or not text(runtime.get("strategy_version"))):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    ledger = runtime.get("ledger")
    if (type(ledger) is not dict
            or set(ledger) != {"account_id", "initial_cash", "cash", "version"}
            or ledger.get("account_id") != snapshot["account_id"]
            or type(ledger.get("initial_cash")) is not str
            or money.fullmatch(ledger["initial_cash"]) is None
            or type(ledger.get("version")) is not int
            or ledger["version"] < 0
            or (ledger.get("cash") is not None
                and (type(ledger["cash"]) is not str
                     or money.fullmatch(ledger["cash"]) is None))):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")

    portfolio = snapshot.get("portfolio")
    portfolio_keys = {
        "schema", "status", "display_only", "execution_authority", "ledger_version",
        "net_asset_estimate", "market_value_estimate", "unrealized_pnl_estimate",
        "total_pnl_estimate", "position_count", "missing_instrument_count",
        "missing_instruments", "mark_observations", "mark_observations_truncated",
        "valuation_reference",
    }
    if (type(portfolio) is not dict or set(portfolio) != portfolio_keys
            or portfolio.get("schema") != "AQN-INDICATIVE-PORTFOLIO/1"
            or portfolio.get("status") not in {"INDICATIVE", "INCOMPLETE", "UNAVAILABLE"}
            or portfolio.get("display_only") is not True
            or portfolio.get("execution_authority") is not False
            or portfolio.get("ledger_version") != ledger["version"]
            or any(value is not None and (type(value) is not str or money.fullmatch(value) is None)
                   for value in (portfolio.get("net_asset_estimate"),
                                 portfolio.get("market_value_estimate"),
                                 portfolio.get("unrealized_pnl_estimate"),
                                 portfolio.get("total_pnl_estimate")))
            or type(portfolio.get("position_count")) is not int
            or portfolio["position_count"] < 0
            or type(portfolio.get("missing_instrument_count")) is not int
            or portfolio["missing_instrument_count"] < 0
            or type(portfolio.get("missing_instruments")) is not list
            or len(portfolio["missing_instruments"]) > 16
            or any(not text(item, 64) for item in portfolio["missing_instruments"])
            or type(portfolio.get("mark_observations")) is not list
            or len(portfolio["mark_observations"]) > 16
            or type(portfolio.get("mark_observations_truncated")) is not bool):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    observation_keys = {"instrument_id", "provider", "as_of", "observed_at", "cache_age_seconds"}
    for observation in portfolio["mark_observations"]:
        if (type(observation) is not dict or set(observation) != observation_keys
                or not text(observation.get("instrument_id"), 64)
                or not text(observation.get("provider"), 96)
                or not text(observation.get("as_of"), 64)
                or (observation.get("observed_at") is not None
                    and not text(observation.get("observed_at"), 64))
                or (observation.get("cache_age_seconds") is not None
                    and (type(observation["cache_age_seconds"]) not in (int, float)
                         or not math.isfinite(observation["cache_age_seconds"])
                         or observation["cache_age_seconds"] < 0))):
            raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    reference = portfolio.get("valuation_reference")
    reference_keys = {"status", "phase_id", "price_kind", "verified_at", "valid_until", "provider"}
    if reference is not None and (
        type(reference) is not dict or set(reference) != reference_keys
        or any(value is not None and not text(value, 128) for value in reference.values())
    ):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")

    history = snapshot.get("history")
    if (type(history) is not dict
            or set(history) != {"status", "latest", "high_water_mark", "reason_code"}
            or history.get("status") not in {"AVAILABLE", "ABSENT", "UNAVAILABLE"}
            or (history.get("high_water_mark") is not None
                and (type(history["high_water_mark"]) is not str
                     or money.fullmatch(history["high_water_mark"]) is None))
            or (history.get("reason_code") is not None
                and not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", str(history["reason_code"])) )):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    latest = history.get("latest")
    if latest is not None and (
        type(latest) is not dict
        or set(latest) != {"trading_day", "nav", "cash", "market_value", "status", "source", "created_at"}
        or not text(latest.get("trading_day"), 16)
        or latest.get("status") not in {"INDICATIVE", "INCOMPLETE", "UNAVAILABLE"}
        or any(value is not None and type(value) is not str for value in (
            latest.get("nav"), latest.get("cash"), latest.get("market_value"),
            latest.get("source"), latest.get("created_at"),
        ))
        or any(type(latest.get(key)) is str and len(latest[key]) > 128
               for key in ("nav", "cash", "market_value", "source", "created_at"))
    ):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    if (type(snapshot.get("application")) is not dict
            or snapshot["application"] != {"status": "OPEN"}):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    scheduler = snapshot.get("scheduler")
    scheduler_keys = {
        "status", "plan_state", "process_state", "next_run_at", "last_run_at",
        "last_task_key", "last_outcome_status", "reason_code",
    }
    if (type(scheduler) is not dict or set(scheduler) != scheduler_keys
            or scheduler.get("status") not in {"AVAILABLE", "UNAVAILABLE"}
            or any(value is not None and not text(value, 128) for key, value in scheduler.items()
                   if key not in {"status", "reason_code"})
            or (scheduler.get("reason_code") is not None
                and not re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", str(scheduler["reason_code"])) )):
        raise ValueError("ACCOUNT_COMPARISON_SNAPSHOT_INVALID")
    return snapshot


def _strategy_summary_explainer_for_application(paper_application):
    if paper_application is None:
        return None
    try:
        from aq_next.research.strategy_summary_explainer import bind_strategy_summary_explainer

        binding = bind_strategy_summary_explainer(paper_application)
    except (ImportError, ValueError, RuntimeError):
        return None
    callback = getattr(binding, "model_explainer", None)
    return callback if callable(callback) else None


def _execute_strategy_summary_for_host(
    *, root, profile_lease, account_id, paper_application, action, payload,
):
    action_map = {
        "strategy_summary_generate": "generate",
        "strategy_summary_list": "list",
        "strategy_summary_get": "get",
    }
    internal_action = action_map.get(action)
    if internal_action is None:
        raise ValueError("STRATEGY_SUMMARY_ACTION_INVALID")
    try:
        from aq_next.research.strategy_summary import (
            StrategySummaryError,
            create_for_bound_host,
        )
    except ImportError:
        raise ValueError("STRATEGY_SUMMARY_SERVICE_UNAVAILABLE") from None
    try:
        service = create_for_bound_host(
            root,
            profile_lease,
            account_id,
            paper_application=paper_application,
            model_explainer=_strategy_summary_explainer_for_application(paper_application),
        )
        return service.execute(internal_action, payload)
    except StrategySummaryError as exc:
        code = exc.code if isinstance(exc.code, str) else "SERVICE_UNAVAILABLE"
        raise ValueError("STRATEGY_SUMMARY_" + code) from None


def _close_available_archive_request(action: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    archived = action == "archived_close_available_results_page"
    if action not in {"close_available_archives_page", "archived_close_available_results_page"}:
        raise ValueError("CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID")
    allowed = {"cursor", "limit", "archive_ref"} if archived else {"cursor", "limit"}
    if type(payload) is not dict or set(payload) - allowed:
        raise ValueError("CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID")
    cursor, limit = payload.get("cursor"), payload.get("limit", 20)
    if (type(limit) is not int or not 1 <= limit <= 50
            or (cursor is not None and (type(cursor) is not str or not cursor or len(cursor) > 4096))):
        raise ValueError("CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID")
    arguments = {"cursor": cursor, "limit": limit}
    if archived:
        reference = payload.get("archive_ref")
        if type(reference) is not str or not reference or len(reference) > 4096:
            raise ValueError("CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID")
        arguments["archive_ref"] = reference
    return arguments


def _minute_observation_read_for_profile(*, root, profile_lease, action, payload):
    """Read saved observations without constructing or recovering Paper."""
    if (action == "minute_observation_read_only" and type(payload) is dict
            and payload.get("provider_id") == "ZZSHARE"):
        from aq_next.data.zzshare_minute_observations import read_zzshare_minute_observation

        if (type(profile_lease) is not ProfileLease
                or Path(profile_lease.profile_root).resolve() != Path(root).resolve()):
            raise ValueError("MINUTE_OBSERVATION_OWNER_UNAVAILABLE")
        with profile_lease.operation():
            profile_lease.assert_owner()
            return read_zzshare_minute_observation(payload)

    from aq_next.data.minute_replay_imports import (
        MinuteReplayImportStore, close_ifind_minute_observation_pages,
    )
    from aq_next.paper_account import PaperAccountError, inspect_account_identity

    page_action = "minute_observation_discovery_page"
    read_action = "minute_observation_read_only"
    close_action = "minute_observation_discovery_close"
    if (action not in {page_action, read_action, close_action} or type(payload) is not dict
            or (action == page_action and not ({"symbol", "start", "end"} <= set(payload)
                <= {"symbol", "start", "end", "cursor"}))
            or (action == read_action and set(payload) != {"observation_id"})
            or (action == close_action and (set(payload) != {"cursor"}
                or type(payload.get("cursor")) is not str
                or re.fullmatch(r"isq_[0-9a-f]{32}_[0-9a-f]{32}", payload["cursor"]) is None))):
        raise ValueError("MINUTE_OBSERVATION_READ_REQUEST_INVALID")
    if (type(profile_lease) is not ProfileLease
            or Path(profile_lease.profile_root).resolve() != Path(root).resolve()):
        raise ValueError("MINUTE_OBSERVATION_OWNER_UNAVAILABLE")
    with profile_lease.operation():
        profile_lease.assert_owner()
        try:
            identity = inspect_account_identity(Path(root))
        except PaperAccountError:
            raise ValueError("MINUTE_OBSERVATION_OWNER_UNAVAILABLE") from None
        account = identity.get("account") if type(identity) is dict else None
        account_id = account.get("account_id") if type(account) is dict else None
        if (type(identity) is not dict or identity.get("status") != "COMPLETE"
                or type(account_id) is not str or not account_id):
            raise ValueError("MINUTE_OBSERVATION_OWNER_UNAVAILABLE")
        if action == close_action:
            result = close_ifind_minute_observation_pages(
                profile_lease=profile_lease, cursor=payload["cursor"],
            )
            if (type(result) is not dict or type(result.get("closed")) is not int
                    or type(result.get("pending")) is not int
                    or not 0 <= result["closed"] <= 2 or not 0 <= result["pending"] <= 2):
                raise ValueError("MINUTE_OBSERVATION_RESULT_INVALID")
            return {**result, "account_id": account_id, "read_only": True}
        store = MinuteReplayImportStore(root, profile_lease=profile_lease)
        if action == page_action:
            result = store.discover_ifind_minute_observation_page(
                symbol=payload["symbol"], start=payload["start"], end=payload["end"],
                cursor=payload.get("cursor"),
            )
            if (type(result) is not dict or result.get("read_only") is not True
                    or result.get("schema_id") != "AQN-IFIND-MINUTE-DISCOVERY-PAGE/1"
                    or result.get("provider_id") != "IFIND"
                    or result.get("paper_data_eligible") is not False
                    or result.get("model_input_authorized") is not False
                    or result.get("execution_authority") is not False):
                raise ValueError("MINUTE_OBSERVATION_RESULT_INVALID")
            return {**result, "account_id": account_id}
        result = store.read_ifind_minute_observation(payload["observation_id"])
        if (type(result) is not dict or result.get("paper_data_eligible") is not False
                or result.get("model_input_authorized") is not False
                or result.get("execution_authority") is not False):
            raise ValueError("MINUTE_OBSERVATION_RESULT_INVALID")
        return {**result, "account_id": account_id, "read_only": True}


def _search_research_documents(root, account_id, payload, *, read_only=False):
    from aq_next.persistence.document_library import DocumentLibrary, DocumentLibraryError
    from aq_next.persistence.path_guard import assert_owned_directory, assert_sqlite_owned_paths

    if (not {"query"} <= set(payload) <= {"query", "limit"}
            or type(payload["query"]) is not str or not 1 <= len(payload["query"].strip()) <= 160
            or type(payload.get("limit", 5)) is not int or not 1 <= payload.get("limit", 5) <= 20):
        raise DocumentLibraryError("DOCUMENT_REQUEST_INVALID")

    database = root / "research-documents.sqlite3"
    assert_owned_directory(root)
    exists = assert_sqlite_owned_paths(database, allow_missing=True) is not None
    if read_only and any(
        database.with_name(database.name + suffix).exists()
        for suffix in ("-journal", "-wal", "-shm")
    ):
        raise PathGuardError("restored document index has unexpected SQLite sidecars")
    if not exists:
        return {"references": []}
    library = DocumentLibrary(database, account_id=account_id, read_only=read_only)
    return {"references": library.search(payload["query"], limit=payload.get("limit", 5))}


def _account_comparison_history_for_profile(*, root, profile_lease, payload,
                                            paper_application=None):
    """Read the original account's comparison turns without opening a runtime."""
    from aq_next.paper_account import PaperAccountError, inspect_account_identity

    if (type(profile_lease) is not ProfileLease
            or Path(profile_lease.profile_root).resolve() != Path(root).resolve()):
        raise StrategyWorkspaceError("ACCOUNT_COMPARISON_HISTORY_OWNER_UNAVAILABLE")
    with profile_lease.operation():
        profile_lease.assert_owner()
        try:
            identity = inspect_account_identity(Path(root))
        except PaperAccountError:
            raise StrategyWorkspaceError("ACCOUNT_COMPARISON_HISTORY_OWNER_UNAVAILABLE") from None
        account = identity.get("account") if type(identity) is dict else None
        account_id = account.get("account_id") if type(account) is dict else None
        if (type(identity) is not dict or identity.get("status") != "COMPLETE"
                or type(account_id) is not str or not account_id):
            raise StrategyWorkspaceError("ACCOUNT_COMPARISON_HISTORY_OWNER_UNAVAILABLE")
        if paper_application is not None:
            from aq_next.paper_application import PaperApplicationError, require_issued_paper_application
            try:
                owner = require_issued_paper_application(paper_application)
            except PaperApplicationError:
                raise StrategyWorkspaceError("ACCOUNT_COMPARISON_HISTORY_OWNER_UNAVAILABLE") from None
            if (getattr(owner, "_profile_lease", None) is not profile_lease
                    or getattr(getattr(owner, "spec", None), "account_id", None) != account_id):
                raise StrategyWorkspaceError("ACCOUNT_COMPARISON_HISTORY_OWNER_UNAVAILABLE")
        store = StrategyWorkspaceStore(root, profile_lease=profile_lease)
        page = store.comparison_chat_history(payload, account_id=account_id)
        if (type(page) is not dict or page.get("account_id") != account_id
                or page.get("schema") != "AQN-ACCOUNT-COMPARISON-HISTORY/1"
                or page.get("read_only") is not True
                or page.get("execution_authority") is not False):
            raise StrategyWorkspaceError("ACCOUNT_COMPARISON_HISTORY_RESULT_INVALID")
        return page


_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "[::1]"})


def _loopback_endpoint(value: object) -> bool:
    """True only for a credential-free loopback http endpoint."""
    from urllib.parse import urlparse

    if not isinstance(value, str) or not value.strip():
        return False
    parsed = urlparse(value.strip())
    if parsed.scheme not in {"http", "https"} or parsed.hostname is None:
        return False
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        return False
    return parsed.hostname.lower() in _LOOPBACK_HOSTS


def _account_route_model(configuration: object) -> tuple[object, object]:
    """Return (model id, endpoint) the account configuration was assembled with."""
    if type(configuration) is not dict:
        return None, None
    model = configuration.get("model_name")
    endpoint = None
    routes = configuration.get("team_role_routes")
    if isinstance(routes, (list, tuple)):
        for route in routes:
            primary = route.get("primary") if isinstance(route, dict) else None
            if type(primary) is not dict:
                continue
            endpoint = (
                primary.get("endpoint_identity")
                or primary.get("endpoint")
                or primary.get("base_url")
            )
            if endpoint:
                break
    return model, endpoint


def _normalize_endpoint(value: object) -> object:
    if not isinstance(value, str):
        return value
    return value.strip().rstrip("/").lower()


def model_account_binding_verdict(
    model_settings: object, configuration: object, *, status: object = None,
) -> dict[str, object]:
    """Compare the saved model connection with the account's assembled route.

    Pure and read-only.  ``matches`` is about the account's own model route;
    ``auto_run_eligible`` additionally requires what the personal research
    policy demands of an automatic run: a user-configured destination, local
    or cloud.  ``local_deployment`` is reported for display only — a cloud
    connection is not less eligible than a loopback one.
    """
    connection = model_settings.get("config") if type(model_settings) is dict else None
    if type(connection) is not dict:
        # model_settings() itself is the flat public view; save_model_settings
        # hands back the same document under "config".
        connection = model_settings if type(model_settings) is dict else {}
    account_model, account_endpoint = _account_route_model(configuration)
    connection_model = connection.get("quick_model") or connection.get("deep_model")
    connection_endpoint = connection.get("base_url")
    configured = type(configuration) is dict
    model_matches = (
        connection_model == account_model and connection_model is not None
        if configured else None
    )
    endpoint_matches = (
        _normalize_endpoint(connection_endpoint) == _normalize_endpoint(account_endpoint)
        if configured and account_endpoint else None
    )
    deployment = connection.get("deployment")
    local_deployment = (
        deployment == "USER_CONFIGURED_LOCAL"
        and _loopback_endpoint(connection_endpoint)
    )
    deployment_supported = deployment in {"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE"}
    reason_codes: list[str] = []
    if configured and (model_matches is False or endpoint_matches is False):
        reason_codes.append("PAPER_MODEL_ROUTE_NOT_READY")
    if not deployment_supported:
        reason_codes.append("PAPER_MODEL_DEPLOYMENT_UNSUPPORTED")
    return {
        "schema": "AQN-MODEL-ACCOUNT-BINDING/1",
        "status": status if isinstance(status, str) else (
            "CONFIGURED" if configured else "UNCONFIGURED"
        ),
        "account_model": account_model,
        "account_endpoint": account_endpoint,
        "connection_model": connection_model,
        "connection_endpoint": connection_endpoint,
        "model_matches": model_matches,
        "endpoint_matches": endpoint_matches,
        "local_deployment": local_deployment,
        "matches": (
            bool(model_matches) and bool(endpoint_matches) if configured else None
        ),
        "auto_run_eligible": (
            bool(model_matches) and bool(endpoint_matches) and deployment_supported
            if configured else False
        ),
        "reason_codes": reason_codes,
        "execution_authority": False,
    }


class Workbench:
    def runtime_activity(self):
        # Telemetry must not call status(), whose trading lock spans inference.
        application = self.application
        if application is None:
            return {"schema": "AQN-RUNTIME-ACTIVITY/1", "application_open": False, "worker_running": False, "execution_authority": False}
        return {**application.activity_status(), "application_open": True}

    def __init__(self, root: Path, *, runtime=None, validation_session=None, application=None, profile_lease=None,
                 model_settings_store=None, sandbox_commercial_quote_fetcher=None,
                 _close_admission: PaperCloseAdmission | None = None):
        requested_root = Path(root).expanduser().absolute()
        self.root = requested_root
        self._sandbox_commercial_quote_fetcher = sandbox_commercial_quote_fetcher
        self.validation_session = validation_session
        self.application = application
        if application is not None:
            from aq_next.paper_application import (
                PaperApplicationError,
                require_issued_paper_application,
            )
            try:
                issued_application = require_issued_paper_application(application)
            except PaperApplicationError as exc:
                raise ValueError("UNTRUSTED_PAPER_APPLICATION") from exc
            if (
                runtime is not None
                or validation_session is not None
                or requested_root
                != Path(issued_application.profile_dir).expanduser().absolute()
            ):
                raise ValueError("UNTRUSTED_PAPER_APPLICATION")
            from aq_next.paper_session import PaperSessionStore

            issued_lease = issued_application._profile_lease
            session_store = getattr(issued_application._runtime, "_session_store", None)
            if (
                type(issued_lease) is not ProfileLease
                or type(session_store) is not PaperSessionStore
                or session_store._profile_lease is not issued_lease
            ):
                raise ValueError("UNTRUSTED_PAPER_APPLICATION")
            if profile_lease is not None and profile_lease is not issued_lease:
                raise ValueError("UNTRUSTED_PROFILE_LEASE")
            profile_lease = issued_lease
            runtime = None
        if validation_session is not None:
            from aq_next.validation_session import ValidationSession
            if type(validation_session) is not ValidationSession or runtime is not None:
                raise ValueError("UNTRUSTED_VALIDATION_SESSION")
            runtime = validation_session.runtime
            validation_lease = getattr(validation_session, "_profile_lease", None)
            if type(validation_lease) is not ProfileLease:
                raise ValueError("PROFILE_LEASE_REQUIRED")
            if profile_lease is not None and profile_lease is not validation_lease:
                raise ValueError("UNTRUSTED_PROFILE_LEASE")
            profile_lease = validation_lease
        if profile_lease is not None:
            if type(profile_lease) is not ProfileLease:
                raise ValueError("UNTRUSTED_PROFILE_LEASE")
            profile_lease.assert_owner()
            if profile_lease.profile_root.resolve() != requested_root.resolve():
                raise ValueError("PROFILE_LEASE_PROFILE_MISMATCH")
        if type(profile_lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")
        self._profile_lease = profile_lease
        from aq_next.personal_weixin import PersonalWeixin

        self.personal_weixin = PersonalWeixin(self.root, profile_lease)
        if model_settings_store is not None:
            from aq_next.providers.settings import LLMSettingsStore

            if (
                type(model_settings_store) is not LLMSettingsStore
                or model_settings_store._profile_lease is not profile_lease
                or Path(model_settings_store.root).resolve() != requested_root.resolve()
                or Path(model_settings_store.settings_path).resolve()
                != (requested_root / "settings.json").resolve()
            ):
                raise ValueError("UNTRUSTED_MODEL_SETTINGS_STORE")
        self._model_settings_store = model_settings_store
        # Keep the historical archive name as an alias for the exact issued
        # lease. Workbench never acquires or closes that lease.
        self._archive_lease = profile_lease
        if _close_admission is not None and type(_close_admission) is not PaperCloseAdmission:
            raise ValueError("PAPER_CLOSE_CAPABILITY_INVALID")
        application_gate = getattr(application, "_close_admission", None) if application is not None else None
        if application_gate is not None and _close_admission not in {None, application_gate}:
            raise ValueError("PAPER_CLOSE_CAPABILITY_INVALID")
        self._close_admission = _close_admission or application_gate
        self._data_plugin_workbench = None
        self._mcp_data_workbench = None
        self._custom_http_service = None
        operation = profile_lease.operation() if profile_lease is not None else nullcontext()
        with operation:
            self._initialize_profile_stores(runtime)
            if profile_lease is not None:
                self._sandbox_dispatch_center().recover_interrupted()
            from aq_next.sandbox_scheduled_tasks import enable_delivery_fallbacks

            enable_delivery_fallbacks(self.root)

    def _initialize_profile_stores(self, runtime):
        self.runtime = runtime
        self.snapshots = {}
        self.results = {}
        self.graph_record_store = GraphResearchRecordStore(
            self.root, profile_lease=self._profile_lease,
        )
        self.graph_records = list(self.graph_record_store.list())
        self.team_record_store = TeamRecordStore(
            self.root, profile_lease=self._profile_lease,
        )
        self.strategy_store = StrategyWorkspaceStore(
            self.root, profile_lease=self._profile_lease,
        )
        self._paper_preset_service_instance = None
        self._strategy_optimization_service_instance = None
        self._lock = threading.RLock()
        self._sandbox_thread_locks = WeakValueDictionary()
        self._sandbox_thread_locks_guard = threading.Lock()
        self._view_index = ImportViewIndex(
            self.root / "import_views.sqlite3", profile_lease=self._profile_lease,
        )
        self._recovery_errors = []
        self._backtest_runner_instance = None
        self._minute_replay_import_store_instance = None
        # Process-owned lookup only. The durable Runner registry remains the
        # sole authority for any committed run; this map only keeps a prepared
        # ticket available to the read-only submission-status action.
        self._backtest_submissions = {}
        # A1CLOSE: product model wiring for backtest runs; None means the
        # user has no real configured model and backtest_run must refuse.
        # Controlled tests inject a stub factory on the runner itself.
        self.budget_client_factory = None
        self._backtest_stops = {}
        self._close_workers = {}
        self._close_drain_latched = False
        self._runtime_status()
        if self.application is not None:
            for result in self.application.recovered_results():
                self.results[result.result_id] = result
        elif type(self.runtime) is ApplicationRuntime:
            for result in self.runtime.recovered_results():
                self.results[result.result_id] = result
        if self.validation_session is None:
            self._restore_views()

    def _restore_views(self):
        try:
            views = self._view_index.read()
        except (OSError, ValueError, sqlite3.Error) as exc:
            self._recovery_errors.append("IMPORT_VIEW_INDEX_UNAVAILABLE: " + str(exc))
            return
        store = SnapshotStore(self.root / "imports", profile_lease=self._profile_lease)
        for key, content_hash, cutoff in views:
            try:
                snapshot = store.load_imported_snapshot(content_hash, knowledge_cutoff=datetime.fromisoformat(cutoff))
                if view_id(snapshot.content_hash, snapshot.knowledge_cutoff.isoformat()) != key:
                    raise ValueError("IMPORT_VIEW_CONTEXT_MISMATCH")
                if self.runtime is not None:
                    snapshot = self.runtime.import_snapshot(snapshot.stored_path.read_bytes(),
                        cutoff=snapshot.knowledge_cutoff, synthetic=False)
                self.snapshots[key] = snapshot
            except (OSError, ValueError, RuntimeError) as exc:
                self._recovery_errors.append("IMPORT_VIEW_UNAVAILABLE " + key + ": " + str(exc))

    def _application_status(self):
        from aq_next.paper_application import (
            PaperApplicationError,
            require_issued_paper_application,
        )
        try:
            application = require_issued_paper_application(self.application)
        except PaperApplicationError as exc:
            raise ValueError("UNTRUSTED_PAPER_APPLICATION") from exc
        state = application.status()
        runtime = state["runtime"]
        if runtime.get("broker_capability") is not False or runtime.get("live_capability") is not False:
            raise ValueError("REAL_TRADING_CAPABILITY_REJECTED")
        return state

    def _runtime_status(self):
        if self.application is not None:
            return self._application_status()["runtime"]
        if self.runtime is None:
            return None
        if type(self.runtime) not in {ApplicationRuntime, ShadowResearchRuntime}:
            raise ValueError("UNTRUSTED_RUNTIME_TYPE")
        state = self.runtime.status()
        if state.get("broker_capability") is not False or state.get("live_capability") is not False:
            raise ValueError("REAL_TRADING_CAPABILITY_REJECTED")
        return state

    @staticmethod
    def _role_spec_summary(spec) -> dict:
        return {
            "role_id": spec.role_id,
            "label": spec.label,
            "role_kind": spec.role_kind,
            "responsibility": spec.responsibility,
            "depends_on": list(spec.depends_on),
        }

    @staticmethod
    def _role_record_summary(record: dict) -> dict:
        usage = record.get("usage") if isinstance(record.get("usage"), dict) else {}
        return {
            "role_id": record.get("role_id"),
            "role_kind": record.get("role_kind"),
            "status": record.get("status"),
            "conclusion": record.get("conclusion"),
            "evidence_refs": list(record.get("evidence_refs") or ()),
            "counter_evidence": list(record.get("counter_evidence") or ()),
            "invalidation_conditions": list(record.get("invalidation_conditions") or ()),
            "limitations": list(record.get("limitations") or ()),
            "model_version": record.get("model_version"),
            "provider_id": usage.get("provider_id"),
            "usage": usage,
            "error": record.get("error"),
            "depends_on": list(record.get("depends_on") or ()),
            "upstream_refs": list(record.get("upstream_refs") or ()),
        }

    def _research_team_status(self) -> dict:
        """Expose persisted team records; never invent placeholder data.

        With no run yet this returns an honest empty state whose ``status`` is
        ``NO_TEAM_RUN_YET``.  Role specs always come from the canonical
        ``V2_ROLE_SPECS`` so the UI can render the roster before any run.
        """
        default_version = ResearchTeamRunner().role_spec_version
        roles = [self._role_spec_summary(spec) for spec in V2_ROLE_SPECS]
        try:
            runs = self.team_record_store.list_runs()
        except (OSError, sqlite3.Error, ValueError) as exc:
            self._recovery_errors.append("RESEARCH_TEAM_RECORDS_UNAVAILABLE: " + str(exc))
            runs = ()
        if not runs:
            return {
                "status": "NO_TEAM_RUN_YET",
                "role_spec_version": default_version,
                "roles": roles,
                "latest_run": None,
                "roles_latest": [],
            }
        latest = runs[-1]
        run_id = latest.get("run_id")
        try:
            records = self.team_record_store.list_roles(run_id) if run_id else ()
        except (OSError, sqlite3.Error, ValueError) as exc:
            self._recovery_errors.append("RESEARCH_TEAM_RECORDS_UNAVAILABLE: " + str(exc))
            records = ()
        order = latest.get("role_order")
        if not isinstance(order, (list, tuple)):
            order = [spec.role_id for spec in V2_ROLE_SPECS]
        rank = {role_id: index for index, role_id in enumerate(order)}
        roles_latest = sorted(
            (self._role_record_summary(record) for record in records),
            key=lambda item: (rank.get(item["role_id"], len(rank)), str(item["role_id"])),
        )
        return {
            "status": latest.get("status") or "UNKNOWN",
            "role_spec_version": latest.get("role_spec_version") or default_version,
            "roles": roles,
            "latest_run": {
                "run_id": latest.get("run_id"),
                "mode": latest.get("mode"),
                "status": latest.get("status"),
                "task_id": latest.get("task_id"),
                "snapshot_hash": latest.get("snapshot_hash"),
                "intent_actions": list(latest.get("intent_actions") or ()),
                "total_usage": latest.get("total_usage") or {},
                "limitations": list(latest.get("limitations") or ()),
                "created_at": latest.get("created_at"),
                "completed_at": latest.get("completed_at"),
                "error": latest.get("error"),
            },
            "roles_latest": roles_latest,
        }

    def _knowledge_status(self) -> dict:
        """Expose the long-term research knowledge store.

        Counts are read from the store, never inferred.  A read failure is
        reported as an explicit gap rather than a fabricated zero.
        """
        try:
            summary = KnowledgeStore(
                self.root, profile_lease=self._profile_lease,
            ).summary()
        except (OSError, sqlite3.Error, ValueError) as exc:
            self._recovery_errors.append("RESEARCH_KNOWLEDGE_UNAVAILABLE: " + str(exc))
            return {"status": "UNAVAILABLE", "lessons": None, "outcomes": None,
                    "latest_lesson_at": None}
        return {
            "status": "EMPTY" if not summary["lessons"] else "RECORDED",
            "lessons": summary["lessons"],
            "outcomes": summary["outcomes"],
            "latest_lesson_at": summary["latest_lesson_at"],
        }

    def status(self):
        if self._close_admission is not None:
            generation, _deadline = self._close_admission.current_capabilities()
            if generation is not None:
                progress = getattr(self.application, "_close_progress", None)
                return progress.as_dict() if progress is not None else {
                    "schema": "AQN-PAPER-APPLICATION-CLOSE/1",
                    "close_id": generation.close_id,
                    "generation": generation.generation,
                    "state": "BUSY",
                    "phase": "DRAINING_WORKBENCH",
                }
        if self._profile_lease is None:
            return self._status_admitted()
        with self._profile_lease.operation():
            return self._status_admitted()

    @staticmethod
    def _project_daily_source_recovery(state):
        """Lead with a live source refusal for the first planned personal round."""
        scheduler = state["scheduler"]
        personal = state.get("personal_research_admission") or {}
        worker = state.get("scheduler_worker") or {}
        if (
            state["status"] != "NOT_READY" or personal.get("status") != "ADMISSIBLE"
            or personal.get("execution_authority") is not False
            or scheduler.get("plan_state") != "ACTIVE" or scheduler.get("process_state") != "RUNNING"
            or scheduler.get("emergency_stop") is not None or scheduler.get("last_task") is not None
            or not scheduler.get("next_task_key")
            or worker.get("running") is not True or worker.get("last_error") is not None
        ):
            return state

        team = state["research_team"]
        source = team.get("source_refresh") or {}
        code = "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
        reasons = state["reasons"]
        if (
            source.get("status") not in {"BACKOFF", "NOT_READY"}
            or source.get("reason_code") != code or code not in reasons
            or source.get("restored_from_checkpoint") is True
            or not source.get("request_id") or not source.get("checked_at")
            or "PAPER_HOST_RECOVERY_CLOCK_NOT_READY" in reasons
        ):
            return state

        clock = state["clock"]
        age, lifetime = clock.get("sample_age_seconds"), clock.get("max_sample_age_seconds")
        if (
            clock.get("code") != "TRUSTED_CLOCK_NOT_READY"
            or type(age) not in (float, int) or type(lifetime) not in (float, int)
            or not 0 <= age < lifetime
        ):
            return state

        from aq_next.data.paper_daily_source_rights import DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE

        # Keep the aggregate gate and NTP report intact. These are the uses
        # checked by daily acquisition; this code alone cannot identify
        # which prerequisite was missing or confirm any use is granted.
        return {
            **state,
            "reasons": [code, *(reason for reason in reasons if reason != code)],
            "research_team": {
                **team,
                "source_refresh": {
                    **source, "required_purposes": [DAILY_FACTS_PURPOSE, DAILY_MODEL_PURPOSE],
                },
            },
        }

    def _project_research_recovery(self, state):
        projected = self._project_daily_source_recovery(state)
        personal = state.get("personal_research_admission") or {}
        if (
            state["status"] != "NOT_READY"
            or personal.get("schema") != "AQN-PERSONAL-RESEARCH-CONTROL/1"
            or personal.get("execution_mode") != "PER_TASK_VALIDATION"
            or personal.get("execution_authority") is not False
        ):
            return projected

        reasons = projected["reasons"]
        primary_reason = reasons[0] if projected is not state else None
        if (
            personal.get("status") == "UNAVAILABLE"
            and reasons[:1] == ["MODEL_CAPABILITY_NOT_READY"]
            and "PAPER_HOST_RECOVERY_CLOCK_NOT_READY" not in reasons
            and state["scheduler"].get("emergency_stop") is None
        ):
            primary_reason = next(iter(personal.get("reason_codes", ())), None)
            if primary_reason:
                # The existing Home copy recognizes the clock category. Keep
                # the exact refusal alongside it for the details and summary.
                display_reason = (
                    "TRUSTED_CLOCK_NOT_READY"
                    if primary_reason == "PAPER_TRUSTED_CLOCK_STALE" else primary_reason
                )
                reasons = list(dict.fromkeys((display_reason, primary_reason, *reasons)))

        return {
            **projected,
            "reasons": reasons,
            "recovery_summary": {
                "execution_mode": personal["execution_mode"],
                "global_model_qualification_required_for_personal_admission": False,
                "primary_reason_code": primary_reason,
            },
        }

    def _status_admitted(self):
        # Project each application field from one read. A second status call
        # can observe a pause or a new ledger version midway through this DTO.
        application_state = self._application_status() if self.application is not None else None
        public_application = (
            self._project_research_recovery(application_state)
            if application_state is not None else None
        )
        runtime_state = application_state["runtime"] if application_state is not None else self._runtime_status()
        scheduler_state = application_state["scheduler"] if application_state is not None else None
        with self._lock:
            snapshots = tuple(self.snapshots.values())
            results = tuple(self.results.values())
        if application_state is not None:
            resource_gaps = list(public_application.get("reasons", ()))
            clock_status = application_state.get("clock")
            clock_ready = (
                clock_status["trusted"]
                if type(clock_status) is dict and type(clock_status.get("trusted")) is bool
                else "TRUSTED_CLOCK_NOT_READY" not in application_state["reasons"]
            )
        else:
            resource_gaps = (
                ["REAL_AI_UNVERIFIED", "VERIFIED_MARKET_SOURCE", "TRUSTED_TIME_AND_POLICY"]
                if runtime_state
                else ["MODEL_SERVICE_AND_BUDGET", "VERIFIED_MARKET_SOURCE", "TRUSTED_TIME_AND_POLICY"]
            )
            clock_ready = False
        model_settings = self.model_settings()
        data_sources = self.data_sources()
        from aq_next.providers.model_data_status import build_model_data_status
        model_data_status = build_model_data_status(model_settings, data_sources)
        validation_state = self.validation_session.status() if self.validation_session else None
        validation_budget = (
            validation_state.get("budget")
            if type(validation_state) is dict and type(validation_state.get("budget")) is dict
            else None
        )
        strategy_workspace = self.strategy_workspace(
            _application_state=application_state,
        )
        strategy_optimization = self._strategy_optimization_capabilities(
            strategy_workspace,
        )

        return {
            "stage": "ENGINEERING_VALIDATION", "user_paper_uat": "NOT_READY",
            "runtime": runtime_state,
            "application": public_application,
            "scheduler": scheduler_state,
            "readiness": (
                {
                    "model": "MODEL_CAPABILITY_NOT_READY" not in application_state["reasons"],
                    "data": "REAL_DATA_NOT_READY" not in application_state["reasons"],
                    "clock": clock_ready,
                    "fill": "PAPER_FILL_NOT_READY" not in application_state["reasons"],
                    "policy": "PAPER_POLICY_NOT_READY" not in application_state["reasons"],
                }
                if self.application is not None else None
            ),
            "resource_gaps": resource_gaps,
            "broker_enabled": False, "live_enabled": False,
            "snapshots": [self.summary(s) for s in snapshots],
            "results": [research_result_payload(result) for result in results],
            "graph_records": list(self.graph_records),
            "graph_research": {
                "enabled": bool(self.application is not None and self.application.graph_runner is not None),
                "execution": "TRADINGAGENTS_GRAPH" if self.application is not None and self.application.graph_runner is not None else "UNAVAILABLE",
            },
            "research_team": self._research_team_status(),
            "research_knowledge": self._knowledge_status(),
            "model_settings": model_settings,
            "model_data_status": model_data_status,
            "model_budget": self._model_budget_status(),
            "data_budget": self._data_budget_status(),
            "data_sources": data_sources,
            "data_source_priority": self.data_source_priority(),
            "hithink_transport": self._hithink_status(),
            "strategy_workspace": strategy_workspace,
            "strategy_optimization": strategy_optimization,
            "validation": validation_state,
            "test_call_budget": (
                validation_budget
                if validation_budget is not None
                else {
                    "status": "UNAVAILABLE",
                    "limit_origin": "TEST_CALL",
                    "reason": "VALIDATION_SESSION_NOT_BOUND",
                    "execution_authority": False,
                }
            ),
            "recovery_errors": list(self._recovery_errors),
            "local_sandbox": self._local_sandbox_status(),
        }

    def personal_weixin_request(self, action, payload, base_url, *, authorization=None, bridge_service=None):
        from aq_next.personal_weixin import PersonalWeixinError

        if self.validation_session is not None:
            raise PersonalWeixinError("PERSONAL_WEIXIN_UNAVAILABLE", 503)
        service = bridge_service if bridge_service is not None else self.personal_weixin
        store = self._local_sandbox_store()

        def events():
            return self._personal_weixin_events(store)

        if authorization is None:
            return service.manage(action, payload, base_url, store.account_id, events)
        return service.bridge(
            action, payload, authorization, sandbox_account=store.account_id, events=events,
            events_since=lambda cursor: self._personal_weixin_events(store, fills=store.fills_since(cursor)),
            chat=lambda *args, **kwargs: self._personal_weixin_chat(store, *args, **kwargs),
            submit=lambda *args: self._personal_weixin_submit(store, *args),
            decide=lambda ticket, verb: self._personal_weixin_decide(store, ticket, verb),
            open_thread=lambda: self._personal_weixin_thread(store),
            record_reply=lambda *args, **kwargs: self._record_personal_weixin_reply(store, *args, **kwargs),
            schedule_created=lambda team: self._sync_local_sandbox_autopilot(store, team),
            research=self._run_sandbox_dispatch_task,
        )

    def _personal_weixin_events(self, store, *, fills=None):
        from aq_next.ashare_symbol_resolver import AshareSymbolResolver
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

        events = {}
        if fills is None:
            snapshot = store.status()
            fills = snapshot["fills"]
        elif fills:
            snapshot = store.status()
        resolver = AshareSymbolResolver(self.root, allow_network=False)
        for fill in fills:
            side = "买入" if fill["side"] == "BUY" else "卖出"
            symbol = fill["symbol"]
            realized = f" · 本次已实现盈亏 ¥{fill['realized_pnl']}" if fill["side"] == "SELL" else ""
            events[fill["fill_id"]] = (
                f"沙盒模拟成交 {fill['order_id']} · {side} {resolver.lookup_name(symbol)} {symbol} "
                f"{fill['quantity']} 股 @ ¥{fill['fill_price']} · 模拟成交费用 ¥{fill['fees']['total']}"
                f"{realized} · 通知时可用资金 ¥{snapshot['available_cash']}"
            )
        team = SandboxMultiAgentStore(self.root, store.account_id).status()
        # Collect runs that spawned a PENDING cooldown or proposal so background/desktop runs
        # emit ONE merged bubble (carrying the cancel/confirm ticket) instead of two.
        merged_cooldown_texts: dict[str, str] = {}
        merged_proposal_texts: dict[str, str] = {}
        all_cd_ids = {
            cd.get("cooldown_id") for cd in (team.get("scheduled_cooldowns") or ())
            if cd.get("cooldown_id")
        }
        pending_cd_ids = {
            cd.get("cooldown_id") for cd in (team.get("scheduled_cooldowns") or ())
            if cd.get("status") == "PENDING" and cd.get("cooldown_id")
        }
        pending_prop_ids = {
            prop.get("proposal_id") for prop in (team.get("pending_proposals") or ())
            if prop.get("proposal_id")
        }
        for run in team["scheduled_task_runs"]:
            if run.get("origin_channel") == "weixin" and run.get("origin_mode") in {"run_now", "catch_up"}:
                continue  # Already returned synchronously in the originating Weixin reply.
            if not (run["notify_weixin"] and run["summary"]):
                continue
            outcome = run.get("tier_outcome") or {}
            cd_id = (outcome.get("cooldown") or {}).get("cooldown_id")
            prop_id = (outcome.get("proposal") or {}).get("proposal_id")
            if cd_id and cd_id in all_cd_ids:
                if cd_id in pending_cd_ids:
                    merged_cooldown_texts[cd_id] = f"定时任务 · {run['task_name']}\n{run['summary']}"
                continue
            if prop_id and outcome.get("status") == "PROPOSAL_STAGED":
                if prop_id in pending_prop_ids:
                    merged_proposal_texts[prop_id] = f"定时任务 · {run['task_name']}\n{run['summary']}"
                continue
            events["TASKRUN-" + run["run_id"]] = f"定时任务 · {run['task_name']}\n{run['summary']}"
        for proposal in team["pending_proposals"]:
            if proposal.get("origin_channel") == "weixin" and proposal.get("origin_mode") in {"run_now", "catch_up"}:
                continue  # Already delivered & ticket bound synchronously in Weixin.
            symbol = proposal["symbol"]
            proposal_id = proposal["proposal_id"]
            side = "买入" if proposal["side"] == "BUY" else "卖出"
            default_text = (
                f"待审沙盒提案 {proposal_id} · {side} {resolver.lookup_name(symbol)} {symbol} "
                f"{proposal['quantity']} 股 · 限价 ¥{proposal['limit_price']}"
            )
            events[proposal_id] = {
                "proposal_id": proposal_id,
                "text": merged_proposal_texts.get(proposal_id, default_text),
            }
        for row in team["price_rules"]["execution_log"]:
            if row["outcome"] in {"ALERTED", "SKIPPED_RISK", "REJECTED_RISK"}:
                events[row["id"]] = (
                    f"沙盒价格规则 {row['rule_id']} · {row['symbol']} · "
                    f"触发价 ¥{row['trigger_price']} · {row['summary']}"
                )
        for review in team["eod_reviews"]:
            if review.get("origin_channel") == "weixin":
                continue
            events[f"EOD-{review['day']}"] = review["summary"]
        for cd in team.get("scheduled_cooldowns") or ():
            cid = cd.get("cooldown_id")
            if not cid:
                continue
            if cd.get("status") == "PENDING":
                if cd.get("origin_channel") == "weixin" and cd.get("origin_mode") in {"run_now", "catch_up"}:
                    continue  # Weixin already issued the interception ticket in the originating turn.
                default_cd_text = cd["summary"]
                events["COOLDOWN-" + cid] = {
                    "cooldown_id": cid,
                    "task_id": cd["task_id"],
                    "expires_at": cd["expires_at"],
                    "text": merged_cooldown_texts.get(cid, default_cd_text),
                }
            elif cd.get("status") in {"EXECUTED", "DEGRADED", "FAILED"}:
                status = {"EXECUTED": "已提交模拟委托", "DEGRADED": "本次未下单",
                          "FAILED": "本次提交未完成"}[cd["status"]]
                events["COOLDOWNDONE-" + cid] = f"冷静期执行结果 · {cd.get('summary') or cid} · {status}。"
        for alert_evt in team.get("intraday_alert_events") or ():
            if alert_evt.get("notify_weixin", True) and alert_evt.get("event_id") and alert_evt.get("summary"):
                events[alert_evt["event_id"]] = f"盘中异动提醒 · {alert_evt['summary']}"
        wake = team.get("wake_brief") or {}
        if wake.get("brief_id") and wake.get("summary"):
            events[wake["brief_id"]] = wake["summary"]
        for event in team["activity_log"]:
            if event["kind"] == "CIRCUIT_BREAKER":
                events[event["id"]] = event["summary"]
        return events

    def _personal_weixin_decide(self, store, ticket, verb):
        from aq_next.local_sandbox_paper import LocalSandboxError
        from aq_next.sandbox_chat_actions import action_reply

        action = ticket.get("action", "order")
        if action == "order":
            from aq_next.home_conversation import internal_command_key

            key = "SANDBOX-ORDER-" + internal_command_key(ticket["command"])
            order_id = ticket.get("order_id")
            if order_id is None:
                with store._lock:
                    ledger = store._load_unlocked()
                    if ledger is None:
                        raise LocalSandboxError("SANDBOX_NOT_ACTIVE", "暂时无法核对模拟账本，请在桌面查看。")
                    indexed = ledger.get("order_command_index", {}).get(key)
                    legacy = ledger.get("command_receipts", {}).get(key)
                    order_id = indexed["order_id"] if indexed else legacy["order"]["order_id"] if legacy else None
            if order_id:
                receipt = store.order_receipt(order_id)
                if receipt:
                    symbol = receipt["order"]["symbol"]
                    targets = [{"symbol": symbol, "name": ticket.get("name") or symbol}]
                    return action_reply(receipt, action="order_status", targets=targets)
            return None
        if action == "cancel_orders":
            if verb not in {"确认", "撤单确认"}:
                return "已放弃本次撤单请求，原委托继续按当前状态处理。"
            results = []
            for order_id in ticket["order_ids"]:
                try:
                    result = self._execute_local_sandbox("local_sandbox_cancel_order", {"order_id": order_id},
                                                         sandbox_store=store)
                except LocalSandboxError as exc:
                    results.append(f"{order_id} 撤单未完成：{exc}")
                else:
                    order = result["order"]
                    symbol = order["symbol"]
                    targets = [{"symbol": symbol, "name": order.get("name") or store._symbol_resolver.lookup_name(symbol) or symbol}]
                    results.append(action_reply(result, action="cancel_orders", targets=targets)["summary"])
            return "\n".join(results)
        if action == "clear_watchlist":
            # The ticket pins the exact symbol set, so a confirmation created
            # against an older list cannot wipe a newer one.
            from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

            team = SandboxMultiAgentStore(self.root, store.account_id)
            items = team.status()["watchlist_items"]
            pinned = ticket.get("symbols") or ticket.get("clear_watchlist_symbols") or ()
            if {item["symbol"] for item in items} != set(pinned):
                return "自选已变化，本次清空未执行。请重新发送清空指令以生成新的确认。"
            if verb != "确认":
                return "已取消清空自选，自选未变化。"
            removed = []
            symbols = [item["symbol"] for item in items]
            for start in range(0, len(symbols), 32):
                result = self._execute_local_sandbox(
                    "local_sandbox_watchlist", {"action": "remove", "symbols": symbols[start:start + 32]},
                    sandbox_store=store,
                )
                text = str((result.get("summary") or "")).strip()
                if text:
                    removed.append(text)
            return removed[-1] if removed else "已清空自选。"
        if action in {"adjust_cash", "corporate_action", "sandbox_reset", "scheduled_task_confirm"}:
            return self._personal_weixin_pending_action(store, ticket, verb)
        if action == "cooldown_cancel":
            return self._personal_weixin_cancel_cooldown(store, ticket)
        proposal_id = ticket["proposal_id"]
        result = self._execute_local_sandbox("local_sandbox_proposal_decide", {
            "proposal_id": proposal_id, "decision": "APPROVE" if verb == "批准" else "DISMISS",
        }, sandbox_store=store)
        if verb == "忽略":
            return f"已忽略提案 {proposal_id}。"
        order = result["order"]
        symbol = order["symbol"]
        targets = [{"symbol": symbol, "name": order.get("name") or store._symbol_resolver.lookup_name(symbol) or symbol}]
        return f"已批准提案 {proposal_id}\n" + action_reply(result, action="approve_proposal", targets=targets)["summary"]

    def _personal_weixin_pending_action(self, store, ticket, verb):
        """Land a Weixin confirmation for the non-order pending actions."""
        from aq_next.local_sandbox_paper import LocalSandboxError

        action = ticket["action"]
        if verb != "确认":
            label = {"adjust_cash": "模拟资金调整", "corporate_action": "分红送转登记",
                     "sandbox_reset": "重置沙盒", "scheduled_task_confirm": "定时任务"}.get(action, "该操作")
            return f"已取消{label}，账户未变化。"
        if action == "sandbox_reset":
            result = self._execute_local_sandbox("local_sandbox_reset", {}, sandbox_store=store)
            return str(result.get("summary") or "沙盒已重置为初始资金。")
        if action == "adjust_cash":
            result = self._execute_local_sandbox(
                "local_sandbox_adjust_cash", dict(ticket["payload"]), sandbox_store=store,
            )
            return str(result.get("summary") or "模拟资金已调整。")
        if action == "corporate_action":
            result = store.apply_corporate_action(dict(ticket["payload"]))
            return str(result.get("summary") or "分红送转已登记。")
        if action == "scheduled_task_confirm":
            from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks
            from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

            team = SandboxMultiAgentStore(self.root, store.account_id)
            cmd = {**dict(ticket["command"]), "ask_tier": False}
            result = manage_scheduled_tasks(
                team, cmd, sandbox_store=store, origin_channel="weixin",
                weixin_channel=self.personal_weixin.scheduled_channel(store.account_id),
            )
            self._sync_local_sandbox_autopilot(store, team)
            return str(result.get("summary") or "定时任务已登记。")
        raise LocalSandboxError("SANDBOX_WEIXIN_ACTION_UNSUPPORTED", "该确认项需要在桌面端处理。")

    def _personal_weixin_cancel_cooldown(self, store, ticket):
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
        from aq_next.sandbox_scheduled_tasks import cancel_cooldown

        team = SandboxMultiAgentStore(self.root, store.account_id)
        return cancel_cooldown(team, ticket["cooldown_id"], task_id=ticket["task_id"])

    def _personal_weixin_thread(self, store):
        from aq_next.local_sandbox_paper import LocalSandboxError, chat_projection

        with chat_projection():
            enabled = store.status()["enabled"]
        if not enabled:
            raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先在桌面端开启本地沙盒。")
        return self.strategy_store.create_home_thread(
            account_id=self._sandbox_thread_account(store), title="个人微信",
        )["thread_id"]

    def _roll_sandbox_thread_memory(self, account_id, thread_id):
        try:
            summary = maybe_compact_thread_summary(self.strategy_store, account_id=account_id, thread_id=thread_id)
            if summary is not None:
                name = f"thread-{digest(thread_id)[:24]}"
                write_workspace_note(self.root, name=name, text=f"# 会话摘要 · 修订 {summary['revision']}\n\n{summary['summary']}")
        except Exception as exc:
            _LOG.warning("Sandbox summary projection skipped (%s)", type(exc).__name__)

    def _record_personal_weixin_reply(self, store, thread, command, *, message=None, reply=None, receipt=False):
        from aq_next.home_conversation import contains_sensitive_home_text, internal_command_key
        from aq_next.personal_weixin import _CODE_COMMAND

        if message is not None and contains_sensitive_home_text(message):
            return
        prefix = "SANDBOX-ORDER-" if receipt else "SANDBOX-"
        account = "sandbox:" + store.account_id
        self.strategy_store.record_weixin_sandbox_reply(
            account_id=account, thread_id=thread,
            command=prefix + internal_command_key(command), message=message, reply=reply,
            implicit_confirmation=bool(message and _CODE_COMMAND.fullmatch(message.removeprefix("/qv").strip())),
        )
        self._roll_sandbox_thread_memory(account, thread)

    def _personal_weixin_chat(self, store, thread, message, command, *, resume=None, pending_confirmations=None):
        from aq_next.local_sandbox_paper import LocalSandboxError, chat_projection

        with chat_projection():
            enabled = store.status()["enabled"]
        if not enabled:
            raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先在桌面端开启本地沙盒。")
        result = self._execute_local_sandbox("local_sandbox_dispatch", {
            **(resume or {}), "thread_id": thread, "message": message, "command_key": command,
        }, sandbox_store=store, weixin_pending=pending_confirmations or [])
        if "preflight" not in result:
            with chat_projection():
                result = self._cap_proceeds_order(store, result, (resume or {}).get("actual_net_proceeds"), message)
        if result.get("kind") == "STATUS" and "自选" in message:
            watchlist = result.get("watchlist_reference") or []
            if watchlist and not all(row["symbol"] in result["summary"] for row in watchlist):
                labels = "、".join(f"{row.get('name') or row['symbol']}（{row['symbol']}）" for row in watchlist)
                result = {**result, "summary": result["summary"] + f"\n自选代码 {labels}。"}
        return thread, result

    @staticmethod
    def _cap_proceeds_order(store, result, proceeds, message):
        from aq_next.local_sandbox_paper import LocalSandboxError

        if (proceeds and result.get("kind") == "ACTION_CONFIRM" and result.get("action") == "order"
                and (result.get("order") or {}).get("side") == "BUY"
                and re.search(r"(?:全部|全额|尽可能).{0,10}(?:实际到账|到账资金|净到账|卖出所得)|"
                             r"(?:实际到账|到账资金|净到账|卖出所得).{0,10}(?:全部|全额|尽可能)", message)):
            from aq_next.local_sandbox_paper import estimate_ashare_fees
            price = Decimal(str((result["order"].get("limit_price") or result["order"].get("reference_price") or "0")))
            available = Decimal(str(proceeds))
            quantity = (int(available / (price * 100)) * 100) if price > 0 else 0
            while quantity > 0:
                notional = price * quantity
                if notional + estimate_ashare_fees("BUY", notional)["total"] <= available:
                    break
                quantity -= 100
            if not quantity:
                result = {"kind": "STATUS", "summary": f"A 股一手为 100 股，实际净到账 ¥{available:.2f} 不足以按当前价格和费用买入一手；未创建下一笔委托。"}
            else:
                order = {**result["order"], "quantity": quantity, "allocation_budget": f"{available:.2f}"}
                try:
                    terms = store.preview_order(order)
                except LocalSandboxError as exc:
                    result = {"kind": "STATUS", "summary": f"按实际净到账 ¥{available:.2f} 计算的买入预检未通过：{exc}；未创建下一笔委托。"}
                else:
                    result = {**result, "order": order,
                              "summary": result["summary"] + f" 按前笔卖出实际净到账 ¥{available:.2f} 预检，最多买入 {quantity} 股；本笔仍需单独确认。",
                              "preflight": terms}
        return result

    def _personal_weixin_submit(self, store, thread, card_command, message_command, order):
        from aq_next.home_conversation import internal_command_key

        return self._execute_local_sandbox("local_sandbox_submit_order", {
            **order, "execution_mode": "IMMEDIATE_OR_PENDING", "thread_id": thread,
            # Desktop and Weixin confirmations of the same persisted card must
            # share the ledger idempotency key, even when their message IDs differ.
            "chat_command_key": card_command,
            "command_key": "SANDBOX-ORDER-" + internal_command_key(card_command),
        }, sandbox_store=store, direct_weixin=(card_command == message_command))

    def _local_sandbox_store(self):
        from aq_next.local_sandbox_paper import LocalSandboxStore
        from aq_next.paper_account import PaperAccountError, inspect_account_identity

        account_id = None
        initial_cash = None
        if self.application is not None:
            spec = getattr(self.application, "spec", None)
            account_id = getattr(spec, "account_id", None)
            initial_cash = getattr(spec, "initial_cash", None)
        if not account_id:
            try:
                identity = inspect_account_identity(self.root)
                account = identity.get("account") if isinstance(identity, dict) and identity.get("status") == "COMPLETE" else None
                if isinstance(account, dict):
                    account_id = account.get("account_id")
                    initial_cash = initial_cash or account.get("initial_cash")
            except (PaperAccountError, OSError, ValueError):
                pass
        return LocalSandboxStore(self.root, account_id, default_initial_cash=initial_cash)

    @staticmethod
    def _project_sandbox_quote_channels(snap, team, *, rows_key="orders"):
        channels = team["last_execution_channels"]
        latest = max(channels.values(), key=lambda row: row["as_of"], default={})
        snap["execution_quote_mode"] = team["execution_quote_mode"]
        snap["last_execution_channel"] = latest.get("channel", "NONE")
        for row in snap.get(rows_key, []):
            if row.get("state") == "PENDING":
                row["execution_quote_mode"] = snap["execution_quote_mode"]
                row["last_execution_channel"] = channels.get(row["symbol"], {}).get("channel", "NONE")
        return snap

    def _sandbox_ui_stores(self):
        from aq_next.providers.settings import LLMSettingsStore
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

        sandbox = self._local_sandbox_store()
        return (sandbox, SandboxMultiAgentStore(self.root, sandbox.account_id),
                self._model_settings_store or LLMSettingsStore(self.root, profile_lease=self._profile_lease))

    def _sandbox_model_routing(self, body, *, save=False):
        from aq_next.providers.personal_home_chat import _connection_id

        _, team, settings = self._sandbox_ui_stores()
        fields = {"model_routing_mode", "primary_model", "role_model_bindings", "fallback_models"}
        if set(body) - fields or (save and (not body or None in body.values())) or (not save and body):
            raise ValueError("PERSONAL_CHAT_REQUEST_INVALID")
        routing = (
            team.configure_model_routing(
                mode=body.get("model_routing_mode"), primary_model=body.get("primary_model"),
                role_bindings=body.get("role_model_bindings"), fallback_models=body.get("fallback_models"),
            ) if save else team.status()
        )
        services = [{"service_id": "default", **settings.public_config()}, *settings.named_chat_services()]
        models = []
        for service in services:
            connection = _connection_id(*(service[key] for key in (
                "provider_type", "protocol", "deployment", "base_url")))
            for model in dict.fromkeys((service["quick_model"], service["deep_model"])):
                if model:
                    models.append({"service_id": service["service_id"], "connection_id": connection,
                                   "model": model, "enabled": service["enabled"]})
        return {"models": models, **{key: routing[key] for key in fields}}

    @staticmethod
    def _sandbox_pool_order(team):
        from aq_next.data.silent_quote_pool import DEFAULT_SILENT_SOURCE_ORDER

        return list(team.get_shared_context().get("silent_source_order", DEFAULT_SILENT_SOURCE_ORDER))

    def _sandbox_pool_quote(self, symbol, *, source_order, allow_network=True, pingan_client=None):
        from aq_next.data.silent_quote_pool import fetch_quote_silent_failover

        return fetch_quote_silent_failover(
            symbol, source_order=source_order, allow_network=allow_network,
            pingan_client=pingan_client,
        )

    def _sandbox_data_pool(self, body, *, save=False):
        from aq_next.data.silent_quote_pool import DEFAULT_SILENT_SOURCE_ORDER
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.local_sandbox_paper import normalize_ashare_symbol
        from aq_next.sandbox_multi_agent import _pingan_research_client

        if set(body) - {"source_order", "symbol", "allow_network"} or (not save and body):
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        if save and not (body.keys() & {"source_order", "symbol"}):
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        if "allow_network" in body and ("symbol" not in body or type(body["allow_network"]) is not bool):
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        symbol = normalize_ashare_symbol(body["symbol"]) if "symbol" in body else None
        _, team, _ = self._sandbox_ui_stores()
        if "source_order" in body:
            order = body["source_order"]
            if (type(order) is not list or not order or any(type(key) is not str for key in order)
                    or len(set(order)) != len(order) or set(order) - set(DEFAULT_SILENT_SOURCE_ORDER)):
                raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
            # The existing team JSON owns the five-source order; minute priority
            # in DataSourceSettings remains a separate, three-source contract.
            with team._lock:
                state = team._load_unlocked()
                state["shared_context"]["silent_source_order"] = list(order)
                state["version"] += 1
                team._save_unlocked(state)
                effective_order = self._sandbox_pool_order(team)
                if effective_order != order:
                    raise OSError("静默行情池配置写入后读回不一致")
        else:
            effective_order = self._sandbox_pool_order(team)
        settings = DataSourceSettings(self.root, profile_lease=self._profile_lease)
        status_fields = ("provider_id", "adapter_status", "credential_configured", "configuration_error", "verified", "verified_at")
        sources = {row["provider_id"]: {key: row[key] for key in status_fields if key in row} for row in settings.list()}
        aliases = {"PINGAN_AI_SKILL": "PINGAN_SKILL", "EASTMONEY": "EFINANCE"}
        probe = None
        if symbol:
            pingan = _pingan_research_client(self.root, self._profile_lease, body.get("allow_network") is True,
                                             verified_only=True)
            probe = self._sandbox_pool_quote(symbol, source_order=effective_order,
                                             allow_network=body.get("allow_network", True), pingan_client=pingan)
        statuses = {row["source"]: row["status"] for row in probe["failover_trace"]} if probe else {}
        result = {"source_order": effective_order,
                  "default_source_order": list(DEFAULT_SILENT_SOURCE_ORDER),
                  "sources": [{"source": key, "settings": sources.get(aliases.get(key, key)),
                               "probe_status": statuses.get(key, "UNTESTED")} for key in DEFAULT_SILENT_SOURCE_ORDER],
                  "data_source_status": settings.public_status()}
        if probe is not None:
            result["test"] = probe
        return result

    def _sandbox_strategy_presets(self, body, *, save=False):
        from aq_next.strategy_presets import StrategyPresetStore

        if set(body) - {"action", "preset", "preset_id", "active_preset_ids", "universe_rows", "symbols"} or (not save and body):
            raise ValueError("STRATEGY_REQUEST_INVALID")
        store = StrategyPresetStore(self.root)
        result = {}
        if save:
            action = body.get("action", "activate" if "active_preset_ids" in body else None)
            if action == "save":
                if type(body.get("preset")) is not dict:
                    raise ValueError("STRATEGY_REQUEST_INVALID")
                result["preset"] = store.save_custom_preset(body.get("preset"))
            elif action == "delete":
                preset_id = body.get("preset_id")
                if type(preset_id) is not str or not preset_id:
                    raise ValueError("STRATEGY_REQUEST_INVALID")
                result["deleted"] = store.delete_custom_preset(preset_id)
            elif action == "activate":
                active = body.get("active_preset_ids")
                if type(active) is not list or any(type(key) is not str for key in active):
                    raise ValueError("STRATEGY_REQUEST_INVALID")
                result["active_preset_ids"] = store.set_active_presets(active)
            elif action == "run":
                rows, symbols = body.get("universe_rows", []), body.get("symbols", [])
                if ("universe_rows" not in body and "symbols" not in body) or (
                    type(rows) is not list or any(
                        type(row) is not dict or "holding_radar" in row
                        or any(key in row and not isinstance(row[key], Mapping)
                               for key in ("ma", "daily_freshness", "freshness")) for row in rows
                    )
                    or type(symbols) is not list or any(type(symbol) is not str for symbol in symbols)
                ):
                    raise ValueError("STRATEGY_REQUEST_INVALID")
                if symbols or any("bars" in row or row.keys() <= {"symbol", "code", "name"} for row in rows):
                    rows = self._sandbox_strategy_research_rows(rows, symbols)
                result["results"] = (store.run_preset_screen(body["preset_id"], rows)
                                     if "preset_id" in body else store.run_active_presets(rows))
            else:
                raise ValueError("STRATEGY_REQUEST_INVALID")
        return {**store.list_presets(), **result}

    def _sandbox_strategy_research_rows(self, rows, symbols):
        from aq_next.agent_task_dispatch import _pipeline_market_row
        from aq_next.ashare_symbol_resolver import normalize_ashare_code_or_symbol
        from aq_next.market_terminal import MarketTerminal
        from aq_next.quant_toolkit import _FUNDAMENTAL_NUMBERS, _number

        requested = dict.fromkeys(normalize_ashare_code_or_symbol(symbol) for symbol in symbols)
        if None in requested:
            raise ValueError("SANDBOX_SYMBOL_INVALID")
        listed = {normalize_ashare_code_or_symbol(row.get("symbol") or row.get("code")) for row in rows}
        rows = [*rows, *({"symbol": symbol} for symbol in requested if symbol not in listed)]
        terminal = MarketTerminal()
        _, team, _ = self._sandbox_ui_stores()
        quote = partial(self._sandbox_pool_quote, source_order=self._sandbox_pool_order(team))
        enriched = []
        for row in rows:
            symbol = normalize_ashare_code_or_symbol(row.get("symbol") or row.get("code"))
            if "bars" not in row and symbol not in requested and row.keys() - {"symbol", "code", "name"}:
                enriched.append(row)
                continue
            if symbol is None or ("bars" in row and (
                not isinstance(row["bars"], list) or any(not isinstance(bar, dict) for bar in row["bars"])
            )):
                raise ValueError("STRATEGY_REQUEST_INVALID")
            observations = {}

            def observe(payload, *, quote=False):
                if (isinstance(payload, Mapping) and payload.get("ok") is not False
                        and payload.get("symbol", symbol) == symbol
                        and (quote or (payload.get("interval") or payload.get("bar_interval") or "1d") == "1d")):
                    snapshot = payload.get("snapshot")
                    snapshot = snapshot if isinstance(snapshot, Mapping) else {}
                    source = payload.get("source") if quote and payload.get("bar_interval") != "1d" else None
                    observations[quote] = [(snapshot, snapshot.get("source") or source), (payload, source)]
                return payload

            def bars_fetcher(ticker):
                daily = row if "bars" in row else terminal.read(ticker, interval="1d", limit=120, provider_id="AKSHARE")
                return observe({**daily, "symbol": ticker} if daily is row else daily)

            market = _pipeline_market_row(symbol, lambda ticker: observe(quote(ticker), quote=True),
                                          bars_fetcher, context=row)
            field_sources = {field: {"source": None, "report_period": None, "observed_at": None}
                             for field in _FUNDAMENTAL_NUMBERS}
            market.update(dict.fromkeys(_FUNDAMENTAL_NUMBERS))
            # An envelope's daily source is evidence for its bars only.
            for values, source in [*observations.get(False, []), *observations.get(True, []), (row, None)]:
                for field in _FUNDAMENTAL_NUMBERS:
                    if (value := _number(values.get(field))) is None:
                        continue
                    origins = values.get("field_sources")
                    origin = origins.get(field) if isinstance(origins, Mapping) else None
                    origin = origin if isinstance(origin, Mapping) else {}
                    source_id = origin.get("source") or source
                    if not source_id:
                        continue
                    market[field] = value
                    field_sources[field] = {
                        "source": source_id,
                        "report_period": (origin.get("report_period") or origin.get("period_end")
                                          or ((values.get("report_period") or values.get("period_end")) if source else None)),
                        "observed_at": (origin.get("observed_at") or origin.get("as_of")
                                        or origin.get("time")
                                        or ((values.get("observed_at") or values.get("as_of")) if source else None)),
                    }
            enriched.append({**market, **{key: value for key, value in row.items()
                                         if key not in {"bars", "name", "is_st", "risk_flags", "daily_freshness",
                                                        "source", "as_of"}
                                         and key not in _FUNDAMENTAL_NUMBERS and value is not None},
                             "symbol": symbol, "field_sources": field_sources})
        return enriched

    def _sandbox_dispatch_center(self):
        from aq_next.agent_task_dispatch import shared_dispatch_center

        return shared_dispatch_center(self.root, profile_lease=self._profile_lease)

    def _run_sandbox_dispatch_task(self, task, cancel, report):
        from aq_next.agent_task_dispatch import run_configured_quant_dispatch
        from aq_next.local_sandbox_paper import LocalSandboxError, chat_projection
        from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

        gate = self._close_admission
        admission = gate.enter("WORKBENCH", "WORKBENCH_EXECUTE") if gate is not None else nullcontext()
        with admission, self._profile_lease.operation():
            if gate is not None:
                gate.recheck_current_scope()
            assert_profile_transfer_execution_allowed(profile_lease=self._profile_lease)
            sandbox, team, settings = self._sandbox_ui_stores()
            account = self._sandbox_thread_account(sandbox)
            thread = (self.strategy_store.ensure_role_thread(account, task["role_key"])
                      if task["origin_channel"] == "desktop" else {"thread_id": task["thread_id"]})
            memory = assemble_unified_memory(
                self.strategy_store, profile_root=self.root, account_id=account,
                thread_id=thread["thread_id"], message=task["goal"], symbols=task["symbols"], team_store=team,
            )
            if not task["symbols"]:
                from aq_next.ashare_symbol_resolver import AshareSymbolResolver
                from aq_next.sandbox_chat_router import _advisor_reference_items

                resolver = AshareSymbolResolver(self.root, allow_network=False)
                with chat_projection():
                    items = _advisor_reference_items(task["goal"], sandbox, team, {"unified_memory": memory}, resolver)
                    if items is None and "持仓" in task["goal"]:
                        items = sandbox.status()["positions"]
                    if items is None and "自选" in task["goal"]:
                        items = team.status()["watchlist_items"]
                if not items:
                    raise LocalSandboxError("SANDBOX_SYMBOL_INVALID", "没有找到对应的标的，请带证券代码重新发起研究。")
                task = {**task, "symbols": [item["symbol"] for item in items][:32]}

            quote = partial(self._sandbox_pool_quote, source_order=self._sandbox_pool_order(team))
            result = run_configured_quant_dispatch(
                task, cancel, report, sandbox=sandbox, team=team, memory=memory,
                runtime={"profile_root": self.root, "profile_lease": self._profile_lease,
                         "settings_store": settings, "silent_quote_fetcher": quote},
            )
            if task["origin_channel"] == "desktop" and not cancel.is_set() and result["weixin_brief"]:
                thread_id = thread["thread_id"]
                with self._sandbox_conversation_lock(thread_id):
                    self.strategy_store.append_message(
                        session_id=thread_id, channel="room", sender_type="AGENT", sender_id=task["role_key"],
                        sender_name=thread["title"], content=result["weixin_brief"][:12000],
                        home_account_id=account, evidence={"dispatch_task_id": task["task_id"]},
                        request_id=task["task_id"],
                    )
                    self._roll_sandbox_thread_memory(account, thread_id)
            return result

    def _sandbox_dispatch_tasks(self, body, *, submit=False, cancel=False):
        from aq_next.agent_task_dispatch import v2_research_roles
        from aq_next.local_sandbox_paper import normalize_ashare_symbol
        from aq_next.unified_memory import ROLE_KEYS

        allowed = ({"task_id"} if cancel else {"goal", "symbols", "role_key", "risk_budget_pct"}
                   if submit else {"task_id", "status", "limit"})
        if set(body) - allowed:
            raise ValueError("STRATEGY_REQUEST_INVALID")
        if submit:
            role = body.get("role_key", "researcher")
            risk = body.get("risk_budget_pct")
            if (type(body.get("goal")) is not str or not 0 < len(body["goal"].strip()) <= 2000
                    or type(body.get("symbols")) is not list or not 1 <= len(body["symbols"]) <= 32
                    or (risk is not None and (type(risk) not in {int, float} or not 0 < risk <= 100))
                    or role not in ROLE_KEYS):
                raise ValueError("STRATEGY_REQUEST_INVALID")
            self._sandbox_thread_account(self._local_sandbox_store())
            symbols = list(dict.fromkeys(normalize_ashare_symbol(value) for value in body["symbols"]))
            return {"task": self._sandbox_dispatch_center().submit_task(
                goal=body["goal"].strip(), symbols=symbols, role_key=role,
                runner=self._run_sandbox_dispatch_task, risk_budget_pct=risk,
            )}
        if "limit" in body and (type(body["limit"]) is not int or not 1 <= body["limit"] <= 100):
            raise ValueError("STRATEGY_REQUEST_INVALID")
        if "status" in body and body["status"] not in ("QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED"):
            raise ValueError("STRATEGY_REQUEST_INVALID")
        if (cancel or "task_id" in body) and (not isinstance(body.get("task_id"), str)
                or re.fullmatch(r"DISP-[A-F0-9]{8}", body["task_id"]) is None):
            raise ValueError("STRATEGY_REQUEST_INVALID")
        center = self._sandbox_dispatch_center()
        if "task_id" in body:
            task = center.cancel_task(body["task_id"]) if cancel else center.get_task(body["task_id"])
            if task is None:
                raise FileNotFoundError("NOT_FOUND")
            return {"task": task}
        return {"items": center.list_tasks(**body), "roles": list(v2_research_roles())}

    def _sandbox_workspace_files(self, section):
        from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file

        root = self.root / "workspace" / section
        if assert_owned_directory(root, allow_missing=True) is None:
            return []
        rows = []
        directories = [root]
        while directories:
            for path in directories.pop().iterdir():
                if stat.S_ISDIR(path.lstat().st_mode):
                    assert_owned_directory(path)
                    directories.append(path)
                else:
                    info = assert_regular_owned_file(path)
                    rows.append({"path": path.relative_to(self.root).as_posix(), "size": info.st_size,
                                 "modified_at": datetime.fromtimestamp(info.st_mtime, timezone.utc).isoformat()})
        return sorted(rows, key=lambda row: row["path"])

    def _sandbox_execution_cards(self, body, *, html=False):
        import json
        from aq_next.execution_card import read_execution_card, render_execution_card_html
        from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file

        if set(body) - ({"symbol", "card_id"} if html else {"symbol", "history", "cursor", "limit"}) or (html and "symbol" not in body):
            raise ValueError("SANDBOX_SYMBOL_INVALID")
        symbol = body.get("symbol")
        if "symbol" in body and (type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", symbol) is None):
            raise ValueError("SANDBOX_SYMBOL_INVALID")
        directory = self.root / "workspace" / "symbols"
        exists = assert_owned_directory(directory, allow_missing=True) is not None
        archive_name = r"([0-9]{6}\.(?:SH|SZ|BJ))_card_(CARD-[A-F0-9]{8})"
        if "card_id" in body:
            stem = f"{symbol}_card_{body['card_id']}"
            match = re.fullmatch(archive_name, stem)
            if not match or not exists or assert_regular_owned_file(directory / f"{stem}.json", allow_missing=True) is None:
                raise FileNotFoundError("NOT_FOUND")
            try:
                read_execution_card(self.root, symbol=symbol, card_id=match[2])
            except PathGuardError:
                raise
            except ValueError as exc:
                raise FileNotFoundError("NOT_FOUND") from exc
            path = directory / f"{stem}.html"
            if assert_regular_owned_file(path, allow_missing=True) is None:
                raise FileNotFoundError("NOT_FOUND")
            return path.read_text(encoding="utf-8")
        if body.get("history") in ("true", "1", True):
            limit = body.get("limit", 30)
            cursor = body.get("cursor")
            if type(limit) is not int or not 1 <= limit <= 100:
                raise ValueError("INVALID_QUERY")
            if cursor is not None:
                stamp, _, stem = cursor.partition("|")
                match = re.fullmatch(archive_name, stem)
                if not match or (symbol and match[1] != symbol):
                    raise ValueError("INVALID_QUERY")
                before = (datetime.fromisoformat(stamp).astimezone(timezone.utc), stem)
            entries = []
            for path in directory.glob(f"{symbol or '*'}_card_CARD-*.json") if exists else ():
                match = re.fullmatch(archive_name, path.stem)
                if match is None:
                    continue
                try:
                    card = read_execution_card(self.root, symbol=match[1], card_id=match[2])
                    created = datetime.fromisoformat(card["created_at"]).astimezone(timezone.utc)
                except PathGuardError:
                    raise
                except (ValueError, KeyError, TypeError):
                    continue
                key = (created, path.stem)
                if cursor is None or key < before:
                    entries.append((key, card))
            entries.sort(key=lambda entry: entry[0], reverse=True)
            next_cursor = None
            if len(entries) > limit:
                created, stem = entries[limit - 1][0]
                next_cursor = created.isoformat().replace("+00:00", "Z") + "|" + stem
            return {"items": [card for _, card in entries[:limit]], "next_cursor": next_cursor}
        if body.get("history") not in (None, "false", "0", False) or {"cursor", "limit"} & body.keys():
            raise ValueError("INVALID_QUERY")
        paths = ([directory / f"{symbol}_latest_card.json"] if symbol else
                 list(directory.glob("*_latest_card.json")) if exists else [])
        cards = []
        for path in paths:
            if assert_regular_owned_file(path, allow_missing=True) is None:
                raise FileNotFoundError("NOT_FOUND")
            try:
                card = json.loads(path.read_text(encoding="utf-8"))
                if path.name != f"{card['symbol']}_latest_card.json" or type(card["card_id"]) is not str:
                    raise ValueError("archive symbol mismatch")
            except (ValueError, KeyError, TypeError) as exc:
                raise PathGuardError("invalid execution card archive") from exc
            cards.append(card)
        if html:
            return render_execution_card_html(cards[0])
        return {"items": sorted(cards, key=lambda card: (card.get("created_at", ""), card["symbol"]), reverse=True)}

    def _sandbox_factor(self, body, *, operation):
        from aq_next.quant_toolkit import (
            list_readonly_factor_scripts, preview_readonly_factor_script, read_readonly_factor_script,
            save_readonly_factor_script,
        )

        if operation == "list":
            return {"items": list_readonly_factor_scripts(self.root)}
        name = body["factor_name"]
        fields = body.keys() - {"factor_name"}
        if operation == "read" and not fields:
            return read_readonly_factor_script(self.root, factor_name=name)
        if operation == "preview" and "code" in fields and fields <= {"code", "data_context", "timeout_seconds"}:
            data_context = body.get("data_context", {})
            timeout = body.get("timeout_seconds", 10.0)
            if type(data_context) is not dict or type(timeout) not in (int, float) or not 0 < timeout <= 10:
                raise ValueError("FACTOR_REQUEST_INVALID")
            return preview_readonly_factor_script(factor_name=name, code=body["code"], data_context=data_context,
                                                  timeout_seconds=timeout)
        if operation == "save" and fields == {"code", "expected_version"}:
            return save_readonly_factor_script(self.root, factor_name=name, code=body["code"],
                                               expected_version=body["expected_version"])
        raise ValueError("FACTOR_REQUEST_INVALID")

    @staticmethod
    def _sandbox_mcp_presets(_body):
        presets = (
            ("eastmoney", "东方财富资金与板块", "27dream/mcp-eastmoney",
             "查看主力资金流向、行业或概念板块表现，数据可能有延迟。", True,
             ("main_fund_rank", "sector_fund_flow", "get_stock_quote", "get_kline")),
            ("cninfo", "巨潮公告与年报", "youhaozhao/cninfo-mcp",
             "从巨潮资讯网查询上市公司公开披露的公告和年报。连接器由社区维护。", True,
             ("list_reports", "search_announcements", "read_document", "get_financials")),
            ("aktools", "AKTools A 股数据", "akfamily/aktools",
             "查找 AKShare 行情、交易日历和其他公开数据接口。", True,
             ("search_interfaces", "describe_interface", "get_data")),
            ("causal-memory", "因果记忆实验源", "JingxuanC/causal-memory",
             "搜索已记录的研究决策和结果，供复盘参考。仅选择查询工具。", False,
             ("search_causal", "search_facts", "trace_cause")),
        )
        return {"items": [
            {"preset_id": key, "repository": repository, "repository_url": f"https://github.com/{repository}",
             "description": description, "read_only": True, "execution_authority": False,
             "requires_upstream_network": network,
             "suggested_read_tools": list(tools),
             "config": {"server_id": key, "display_name": name, "transport": "stdio", "enabled": False,
                        "command": "", "args": [], "cwd": "", "scope_root": "", "env_keys": [], "network": "NONE",
                        "classification": "READ_ONLY", "allowed_tools": []}}
            for key, name, repository, description, network, tools in presets
        ]}

    def _sandbox_memory_workspace(self, _payload):
        from aq_next.persistence.document_library import DocumentLibrary
        from aq_next.persistence.knowledge import KnowledgeStore
        from aq_next.persistence.path_guard import assert_regular_owned_file, assert_sqlite_owned_paths
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
        from aq_next.unified_memory import ROLE_KEYS, project_working_memory

        sandbox = self._local_sandbox_store()
        if sandbox.analytics_state().get("status") not in {"ACTIVE", "PAUSED"}:
            raise ValueError("SANDBOX_NOT_ENABLED")
        account = "sandbox:" + sandbox.account_id
        team = SandboxMultiAgentStore(self.root, sandbox.account_id)
        with team._lock:
            team_state = team._load_unlocked()
        causal_index_status = "PENDING" if team_state["pending_attribution"] else "CURRENT"
        discipline = [{"value": team_state[key]} for key in ("strategy_style", "custom_guidance") if team_state.get(key)]
        discipline.extend({"value": row["text"]} for row in team_state["trading_disciplines"])
        existing = {row["thread_id"]: row for row in self.strategy_store.list_home_threads(account_id=account)}
        thread_id = next((key for key, row in existing.items() if not row.get("read_only")), None)
        working = project_working_memory(self.strategy_store, account_id=account, thread_id=thread_id)
        symbols = list(dict.fromkeys(filter(None, (working["focused_symbol"],
                                                   *(row["symbol"] for row in working["active_symbols"])))))
        scope = {"account_id": account, "symbols": symbols, "mode": "SYMBOLS" if symbols else "ACCOUNT"}
        graph, recall_status = {"nodes": [], "edges": []}, "EMPTY"
        knowledge_path = self.root / "research-knowledge.sqlite3"
        gate = self._profile_lease._store_scope_order_lock
        if not gate.acquire(blocking=False):
            recall_status = "BUSY"
        else:
            try:
                if assert_sqlite_owned_paths(knowledge_path, allow_missing=True) is not None:
                    wal = assert_regular_owned_file(knowledge_path.with_suffix(".sqlite3-wal"), allow_missing=True)
                    if wal is not None and wal.st_size > 32:
                        recall_status = "BUSY"
                    else:
                        class SnapshotKnowledgeStore(KnowledgeStore):
                            def _connect(self, *, read_only=False):
                                return sqlite3.connect(self.path.as_uri() + "?mode=ro&immutable=1", uri=True)

                        instruments = [key for symbol in symbols for key in
                                       (f"CN.{symbol[-2:]}.{symbol[:6]}", symbol)]
                        graph = SnapshotKnowledgeStore(self.root, profile_lease=self._profile_lease).causal_graph(
                            account_id=account, instrument_ids=instruments,
                        )
                        recall_status = "READY" if graph["edges"] else "EMPTY"
            finally:
                gate.release()
        notes_path = self.root / "research-documents.sqlite3"
        notes = []
        if assert_sqlite_owned_paths(notes_path, allow_missing=True) is not None:
            class ActiveDocumentLibrary(DocumentLibrary):
                def _connect(self):
                    return sqlite3.connect(notes_path.as_uri() + "?mode=ro", uri=True)

            notes = ActiveDocumentLibrary(notes_path, account_id=account, read_only=True).notes("", 8)
        roles = []
        for role in ROLE_KEYS:
            thread = existing.get(f"role:{account}:{role}")
            saved = (self.strategy_store.read_home_thread_memory(account_id=account, thread_id=thread["thread_id"])
                     if thread else {"summary": None, "items": []})
            roles.append({"role_key": role, "thread": thread, "status": "READY" if thread else "NOT_CREATED", **saved})
        return {"working_memory": working, "working_memory_thread_id": thread_id,
                "causal_graph": graph, "recall_status": recall_status,
                "causal_index_status": causal_index_status,
                "symbol_scope": scope, "preferences": self.strategy_store.list_account_preferences(account_id=account),
                "discipline": discipline, "roles": roles, "knowledge_notes": notes,
                "workspace_files": {key: self._sandbox_workspace_files(key)
                                    for key in ("memory", "symbols", "strategies", "factors")}}

    def _local_sandbox_status(self):
        from aq_next.local_sandbox_paper import LocalSandboxError
        try:
            from aq_next.sandbox_multi_agent import (
                SandboxMultiAgentStore,
                is_autopilot_worker_running,
            )

            store = self._local_sandbox_store()
            store.auto_roll_day()
            snap = store.status()
            team_store = SandboxMultiAgentStore(self.root, store.account_id)
            worker_running = is_autopilot_worker_running(self.root, store.account_id)
            team = team_store.status(worker_running=worker_running)
            if snap["active"] and not worker_running and (
                snap["pending_order_count"] or any(task["status"] == "ACTIVE" for task in team["scheduled_tasks"])
            ):
                worker_running = self._sync_local_sandbox_autopilot(store, team_store)
                team = team_store.status(worker_running=worker_running)
            snap["multi_agent"] = team
            if snap["enabled"] and self._profile_lease is not None:
                from aq_next.persistence.display_preferences import DisplayPreferences

                snap["chart_watchlist_names"] = team_store.chart_watchlist_names(
                    DisplayPreferences(self._profile_lease), snap["multi_agent"]["watchlist_items"],
                )
            return self._project_sandbox_quote_channels(snap, snap["multi_agent"])
        except LocalSandboxError as exc:
            if exc.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED":
                return {"status": "RECOVERY_REQUIRED", "enabled": False, "active": False,
                        "error": exc.code, "message": str(exc), "broker_enabled": False, "live_enabled": False}
            raise
        except Exception:
            return None

    def _local_sandbox_extra_watchlist(self) -> list[str]:
        try:
            items = self.watchlist()
            if isinstance(items, dict):
                raw = items.get("symbols") or items.get("items") or []
            elif isinstance(items, list):
                raw = items
            else:
                raw = []
            out: list[str] = []
            for row in raw:
                sym = row.get("symbol") or row.get("instrument_id") if isinstance(row, dict) else row
                if isinstance(sym, str) and sym.strip():
                    out.append(sym.strip())
            return out
        except Exception:
            return []

    def _sync_local_sandbox_autopilot(self, store, team_store) -> bool:
        from aq_next.providers.settings import LLMSettingsStore
        from aq_next.sandbox_execution_quote import read_profile_execution_quote
        from aq_next.sandbox_multi_agent import sandbox_autopilot_required, sync_autopilot_worker

        should_run = sandbox_autopilot_required(store.status(), team_store.status())

        def _ctx_factory():
            settings_store = self._model_settings_store or LLMSettingsStore(self.root, profile_lease=self._profile_lease)
            return (
                self._profile_lease,
                settings_store,
                self._local_sandbox_store(),
                team_store,
                self._local_sandbox_extra_watchlist(),
            )

        return sync_autopilot_worker(
            profile_root=self.root,
            account_id=store.account_id,
            enabled=should_run,
            context_factory=_ctx_factory,
            execution_quote_fetcher=partial(read_profile_execution_quote, self.root),
            commercial_quote_fetcher=getattr(self, "_sandbox_commercial_quote_fetcher", None),
            scheduled_task_runner=lambda ctx, task: self._run_scheduled_research(ctx[2], ctx[3], ctx[1], task),
        )

    def _run_scheduled_research(self, store, team_store, settings, task):
        from aq_next.ashare_symbol_resolver import AshareSymbolResolver
        from aq_next.home_conversation import contains_sensitive_home_text
        from aq_next.market_terminal import MarketTerminal
        from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn
        from aq_next.sandbox_execution_quote import read_profile_execution_quote
        from aq_next.sandbox_scheduled_tasks import _advisor_brief, format_research_market, research_market_snapshot

        route = team_store.bind_cloud_context(settings, {}, weixin=True)
        terminal = getattr(self, "_scheduled_market_terminal", None)
        if terminal is None:
            terminal = MarketTerminal()
            self._scheduled_market_terminal = terminal
        quote_fetcher = partial(read_profile_execution_quote, self.root)
        radar = [
            research_market_snapshot(item, terminal=terminal, quote_fetcher=quote_fetcher)
            for item in task.get("bound_symbols") or ()
        ] if _advisor_brief(task) else []
        goal = task["goal"]
        if radar:
            goal += "\n\n【已核验的本地量化事实】\n" + "\n".join(format_research_market(row) for row in radar)
        account = self._sandbox_thread_account(store) if store.status()["enabled"] else store.account_id
        role = resolve_task_role_key(task)
        thread = self.strategy_store.ensure_role_thread(account, role)
        thread_id = thread["thread_id"]
        memory = assemble_unified_memory(
            self.strategy_store, profile_root=self.root, account_id=account, thread_id=thread_id,
            message=task["goal"], symbols=task.get("symbols") or (), team_store=team_store,
        )
        result = run_configured_sandbox_agent_turn(
            goal, sandbox_store=store, team_store=team_store, payload=route, read_only=True,
            task_mode="scheduled", unified_memory=memory,
            runtime={
                "profile_root": self.root, "profile_lease": self._profile_lease,
                "settings_store": settings, "thread_context": route,
                "silent_source_order": self._sandbox_pool_order(team_store),
                "resolver": AshareSymbolResolver(self.root, allow_network=True),
                "market_terminal": terminal,
                "quote_fetcher": quote_fetcher,
            },
        )
        if radar:
            result["holding_radar"] = radar
        if task.get("notify_weixin") and self._profile_lease is not None:
            result["weixin_channel"] = self.personal_weixin.scheduled_channel(store.account_id)
        reply = str(result.get("reply") or result.get("summary") or "").strip()
        if result.get("status") == "SUCCESS" and reply and not contains_sensitive_home_text(reply):
            try:
                with self._sandbox_conversation_lock(thread_id):
                    self.strategy_store.append_message(
                        session_id=thread_id, channel="room", sender_type="AGENT", sender_id=role,
                        sender_name=thread["title"], content=reply[:12000], home_account_id=account,
                        evidence={"scheduled_task_id": task["task_id"], "run_id": task["run_id"]},
                        request_id=f"SCHEDULED-{task['run_id']}",
                    )
                    self._roll_sandbox_thread_memory(account, thread_id)
            except (OSError, sqlite3.Error, ValueError, ProfileLeaseError) as exc:
                _LOG.warning("Scheduled conversation write skipped (%s)", type(exc).__name__)
        return result

    def _manage_sandbox_task(self, store, team_store, settings, body, *, origin_channel: str = "desktop"):
        from aq_next.sandbox_execution_quote import read_profile_execution_quote
        from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks

        result = manage_scheduled_tasks(
            team_store, body,
            run_agent=lambda task: self._run_scheduled_research(store, team_store, settings, task),
            sandbox_store=store,
            quote_fetcher=partial(read_profile_execution_quote, self.root),
            origin_channel=origin_channel,
            weixin_channel=(self.personal_weixin.scheduled_channel(store.account_id)
                            if self._profile_lease is not None else None),
        )
        if result["action"] in {"create", "update", "pause", "resume", "delete", "run_now", "catch_up", "dismiss_missed"}:
            self._sync_local_sandbox_autopilot(store, team_store)
        notify_wx = (
            bool(result["task"].get("notify_weixin"))
            if isinstance(result.get("task"), dict)
            else bool((result.get("command") or {}).get("notify_weixin"))
        )
        if result["action"] == "update" and notify_wx:
            if not self.personal_weixin.notifications_ready(store.account_id):
                result["summary"] += " 请在「设置 → 微信联动」绑定个人微信并勾选接收通知。"
        return result

    def _execute_sandbox_console(self, action, body, store, team_store, settings_store, *, thread_context=None):
        from aq_next.ashare_symbol_resolver import AshareSymbolResolver, normalize_ashare_code_or_symbol
        from aq_next.local_sandbox_paper import LocalSandboxError
        from aq_next.paper_account import profile_initialization_lock
        from aq_next.persistence.display_preferences import DisplayPreferences, _chart_symbol
        from aq_next.sandbox_chat_actions import action_reply, change_watchlist, undo_sandbox_action
        from aq_next.sandbox_chat_router import dispatch_sandbox_chat
        from aq_next.sandbox_multi_agent import run_eod_review

        network = body.get("allow_network_quotes", True) is not False
        resolver = AshareSymbolResolver(self.root, allow_network=network)
        if action == "local_sandbox_symbols_resolve":
            query = body.get("query", body.get("keyword"))
            if not isinstance(query, str) or not 0 < len(query.strip()) <= 128:
                raise LocalSandboxError("SANDBOX_SYMBOL_QUERY_INVALID", "请输入股票名称或代码。")
            if "keyword" in body or body.get("mode") == "search":
                limit = body.get("limit", 8)
                if type(limit) is not int or not 1 <= limit <= 20:
                    raise LocalSandboxError("SANDBOX_SEARCH_LIMIT_INVALID")
                return {"candidates": resolver.search_by_keyword(query, limit=limit)}
            return resolver.resolve_query(query, allow_unverified_code=True)
        if not store.status()["enabled"]:
            raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先开启本地沙盒。")

        origin_channel = str(
            ((thread_context or {}).get("dispatch_context") or {}).get("channel")
            or body.get("channel")
            or "desktop"
        )

        def manage_task(command):
            return self._manage_sandbox_task(
                store, team_store, settings_store, command, origin_channel=origin_channel,
            )

        if action == "local_sandbox_scheduled_tasks_runs":
            return manage_task({**body, "action": "runs"})
        if action == "local_sandbox_scheduled_tasks":
            return manage_task(body)
        if action == "local_sandbox_cancel_cooldown":
            result = team_store.cancel_cooldown(body.get("cooldown_id"), task_id=body.get("task_id"))
            self._sync_local_sandbox_autopilot(store, team_store)
            return result
        if action == "local_sandbox_intraday_alerts":
            from aq_next.sandbox_intraday_alerts import manage_intraday_alerts
            result = manage_intraday_alerts(team_store, body, sandbox_store=store)
            self._sync_local_sandbox_autopilot(store, team_store)
            return result

        prefs = DisplayPreferences(self._profile_lease)

        def sync_display_watchlist(desired):
            with profile_initialization_lock(self.root):
                prior = prefs.read()
                rows = prior.get("chart_watchlist", [])
                changes = {s: {"before": s in rows, "after": present} for s, present in desired.items()
                           if _chart_symbol(s) and (s in rows) != present}
                # Gracefully fit within the 16-symbol DisplayPreferences chart cap without
                # rolling back sandbox unified watchlist additions (which hold more symbols).
                removals = {s: c for s, c in changes.items() if not c["after"]}
                additions = [s for s, c in changes.items() if c["after"]]
                slots_available = max(0, 16 - (len(rows) - len(removals)))
                fitting_adds = {s: changes[s] for s in additions[:slots_available]}
                effective_changes = {**removals, **fitting_adds}
                if not effective_changes:
                    return {}
                applied = []
                try:
                    for symbol in sorted(effective_changes, key=lambda s: effective_changes[s]["after"]):
                        prefs.save({"watchlist_symbol": symbol, "watchlist_present": effective_changes[symbol]["after"]})
                        applied.append(symbol)
                except Exception:
                    for symbol in reversed(applied):
                        prefs.save({"watchlist_symbol": symbol, "watchlist_present": effective_changes[symbol]["before"]})
                    if applied and prior.get("chart_selected_symbol"):
                        prefs.save({"chart_selected_symbol": prior["chart_selected_symbol"]})
                    raise
                return effective_changes

        worker_action = action in {"local_sandbox_dispatch", "local_sandbox_undo"}
        was_enabled = team_store.status()["autopilot"]["enabled"] if worker_action else None
        if action == "local_sandbox_dispatch":
            result = dispatch_sandbox_chat(
                sandbox_store=store, team_store=team_store, profile_root=self.root, profile_lease=self._profile_lease,
                settings_store=settings_store, resolver=resolver, sync_display_watchlist=sync_display_watchlist,
                payload={**body, "channel": origin_channel}, allow_network_quotes=network,
                thread_context=thread_context, manage_task=manage_task,
            )
        elif action == "local_sandbox_watchlist":
            raw = body.get("symbols", [body.get("symbol")])
            if not isinstance(raw, list) or not 1 <= len(raw) <= 32:
                raise LocalSandboxError("SANDBOX_SYMBOL_LIST_INVALID")
            symbols = [normalize_ashare_code_or_symbol(value) for value in raw]
            if not all(symbols):
                raise LocalSandboxError("SANDBOX_SYMBOL_INVALID")
            op = body.get("action")
            flags = {k: body[k] for k in ("monitor_enabled", "auto_trade_enabled") if k in body}
            if (op not in ("add", "remove", "toggle") or any(type(v) is not bool for v in flags.values())
                    or (op == "toggle" and not flags)):
                raise LocalSandboxError("SANDBOX_WATCHLIST_ACTION_INVALID")
            items = [{"symbol": s, "name": resolver.lookup_name(s) or s} for s in dict.fromkeys(symbols)]
            result = change_watchlist(team_store, op, items, sync_display_watchlist=sync_display_watchlist, **flags)
        elif action == "local_sandbox_strategies":
            symbol = normalize_ashare_code_or_symbol(body.get("symbol"))
            if not symbol:
                raise LocalSandboxError("SANDBOX_SYMBOL_INVALID")
            op = body.get("action")
            if op == "delete":
                result = team_store.delete_symbol_strategy(symbol)
            elif op == "upsert" and isinstance(body.get("patch"), dict) and body["patch"]:
                result = team_store.upsert_symbol_strategy(symbol, body["patch"], record_receipt=True)
            elif op == "toggle" and type(body.get("enabled")) is bool:
                if symbol not in team_store.status()["symbol_strategies"]:
                    raise LocalSandboxError("SANDBOX_STRATEGY_NOT_FOUND")
                result = team_store.upsert_symbol_strategy(
                    symbol, {"status": "ACTIVE" if body["enabled"] else "PAUSED"}, record_receipt=True,
                )
            else:
                raise LocalSandboxError("SANDBOX_STRATEGY_ACTION_INVALID")
            return {**result, **action_reply(result["receipt"], targets=[
                {"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol},
            ])}
        elif action == "local_sandbox_undo":
            if not isinstance(body.get("receipt_id"), str) or not body["receipt_id"]:
                raise LocalSandboxError("SANDBOX_ACTION_RECEIPT_REQUIRED")
            result = undo_sandbox_action(team_store, body["receipt_id"], sync_display_watchlist=sync_display_watchlist,
                                         confirmed=body.get("confirmed") is True)
        else:
            return run_eod_review(sandbox_store=store, team_store=team_store, force=True,
                                  profile_lease=self._profile_lease, origin_channel=origin_channel)

        alert_changed = result.get("kind") == "INTRADAY_ALERT" and result.get("action") != "list"
        if alert_changed or worker_action and was_enabled != team_store.status()["autopilot"]["enabled"]:
            self._sync_local_sandbox_autopilot(store, team_store)
        return {**result, "display_preferences": prefs.read()}

    def _track_pending_receipt(self, store, team_store, receipt):
        if receipt["sandbox"]["pending_order_count"]:
            try:
                self._sync_local_sandbox_autopilot(store, team_store)
            except (OSError, RuntimeError, ValueError) as exc:
                # The ledger already accepted this order. Preserve its ID for reconciliation.
                receipt["tracking_error"] = str(exc)
                receipt["summary"] = (receipt.get("summary", "") +
                    " 委托已登记，后台巡检启动失败。请在账本核对原委托，恢复巡检后继续跟踪。").strip()
        return receipt

    def _sandbox_conversation_lock(self, thread_id):
        if not isinstance(thread_id, str) or not thread_id:
            raise ValueError("SANDBOX_CHAT_THREAD_REQUIRED")
        # Store commits use short SQLite transactions. Serialize only turns sharing conversational state.
        with self._sandbox_thread_locks_guard:
            lock = self._sandbox_thread_locks.get(thread_id)
            if lock is None:
                self._sandbox_thread_locks[thread_id] = lock = threading.RLock()
            return lock

    def _execute_local_sandbox(self, action: str, payload, *, sandbox_store=None, weixin_pending=None, direct_weixin=False):
        from aq_next.local_sandbox_paper import LocalSandboxError, chat_projection, run_sandbox_research
        from aq_next.providers.settings import LLMSettingsStore
        from aq_next.sandbox_multi_agent import (
            SandboxMultiAgentStore,
            is_autopilot_worker_running,
            run_multi_agent_meeting,
            run_observation_cycle,
            run_sandbox_single_chat,
        )

        if self.validation_session is not None:
            raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
        body = payload if isinstance(payload, dict) else {}
        store = sandbox_store if sandbox_store is not None else self._local_sandbox_store()
        team_store = SandboxMultiAgentStore(self.root, store.account_id)
        settings_store = self._model_settings_store
        if settings_store is None:
            settings_store = LLMSettingsStore(self.root, profile_lease=self._profile_lease)

        if action == "local_sandbox_cloud_grant":
            if set(body) - {"enabled", "weixin", "model", "service_id", "connection_id"} or (
                    body and type(body.get("enabled")) is not bool):
                raise LocalSandboxError("SANDBOX_REMOTE_GRANT_INVALID")
            return team_store.sandbox_cloud_permissions(settings_store, body)
        if action in {"local_sandbox_dispatch", "local_sandbox_research", "local_sandbox_team_run", "local_sandbox_chat"}:
            body = team_store.bind_cloud_context(settings_store, body, weixin=weixin_pending is not None)

        if action == "local_sandbox_dispatch" and "thread_id" in body:
            with self._sandbox_conversation_lock(body["thread_id"]), chat_projection():
                return self._sandbox_thread_dispatch(
                    body, store, team_store, settings_store, weixin_pending=weixin_pending,
                )
        if action == "local_sandbox_dispatch":
            with chat_projection():
                return self._execute_sandbox_console(action, body, store, team_store, settings_store)
        if action in {"local_sandbox_symbols_resolve", "local_sandbox_watchlist",
                      "local_sandbox_strategies", "local_sandbox_undo", "local_sandbox_eod_review",
                      "local_sandbox_scheduled_tasks", "local_sandbox_scheduled_tasks_runs",
                      "local_sandbox_intraday_alerts", "local_sandbox_cancel_cooldown"}:
            return self._execute_sandbox_console(action, body, store, team_store, settings_store)
        if action == "local_sandbox_corporate_action":
            return store.apply_corporate_action(body)
        if action in {"local_sandbox_analytics", "local_sandbox_export"}:
            from aq_next.sandbox_analytics import analytics_with_benchmark, export_report
            state = store.analytics_state()
            result = analytics_with_benchmark(state, body.get("benchmark", "000300.SH"),
                                              body.get("include_benchmark", True))
            if action == "local_sandbox_export":
                return export_report(result, body.get("format"))
            start, trough = (result["metrics"][key] for key in ("drawdown_start", "drawdown_trough"))
            segments = []
            if trough:
                with team_store._lock:
                    reviews = team_store._load_unlocked()["eod_reviews"]
                segments = [
                    {"day": review["sandbox_day"], "segment_id": segment["segment_id"], **segment["drawdown"]}
                    for review in reviews
                    if review.get("ledger_generation", 1) == state.get("ledger_generation", 1)
                    and start <= review.get("sandbox_day", "") <= trough
                    for segment in review.get("attribution", ()) if "drawdown" in segment
                ]
            result["drawdown_attribution"] = {"start": start, "trough": trough, "eod_segments": segments,
                                              "status": "EOD_SEGMENTS_AVAILABLE" if segments else "UNAVAILABLE"}
            return result
        if action == "local_sandbox_status":
            snap = store.status()
            snap["multi_agent"] = team_store.status(
                worker_running=is_autopilot_worker_running(self.root, store.account_id)
            )
            return self._project_sandbox_quote_channels(snap, snap["multi_agent"])
        if action == "local_sandbox_history":
            page = store.history_page(
                kind=body.get("kind", "orders"), limit=body.get("limit", 30),
                cursor=body.get("cursor"), symbol=body.get("symbol"), side=body.get("side"),
            )
            return self._project_sandbox_quote_channels(page, team_store.status(), rows_key="items")
        if action == "local_sandbox_enable":
            start_automatic = body.get("start_automatic", False)
            if type(start_automatic) is not bool:
                raise LocalSandboxError("SANDBOX_AUTOPILOT_CONFIG_INVALID", "start_automatic 须为布尔值。")
            with self._lock:
                team_status = team_store.status()
                if start_automatic and team_status["autopilot"]["circuit_tripped_at"]:
                    raise LocalSandboxError("SANDBOX_AUTOPILOT_CIRCUIT_TRIPPED", "请先解除回撤熔断，再启动全自动模拟。")
                res = store.enable(initial_cash=body.get("initial_cash"), t_plus_one=body.get("t_plus_one"))
                if start_automatic:
                    team_store.update_config(
                        {"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}},
                        preserve_circuit=True,
                    )
                elif "start_automatic" in body:
                    team_store.update_config({"autopilot": {"enabled": False, "execution_mode": "SEMI_AUTO"}})
                worker_running = self._sync_local_sandbox_autopilot(store, team_store)
                if "start_automatic" in body:
                    res["multi_agent"] = team_store.status(worker_running=worker_running)
                return res
        if action == "local_sandbox_pause":
            with self._lock:
                res = store.pause()
                self._sync_local_sandbox_autopilot(store, team_store)
                return res
        if action == "local_sandbox_resume":
            if (self.application is not None
                    and self.application._scheduler.emergency_stop_status()["record"] is not None):
                raise LocalSandboxError(
                    "PAPER_EMERGENCY_STOP_ACTIVE", "账户级急停已锁定，请先解除急停后再恢复沙盒。"
                )
            res = store.resume()
            self._sync_local_sandbox_autopilot(store, team_store)
            return res
        if action == "local_sandbox_disable":
            res = store.disable()
            self._sync_local_sandbox_autopilot(store, team_store)
            return res
        if action == "local_sandbox_reset":
            return store.reset(initial_cash=body.get("initial_cash"), t_plus_one=body.get("t_plus_one"))
        if action == "local_sandbox_adjust_cash":
            result = store.adjust_cash(body)
            result["sandbox"]["multi_agent"] = team_store.status(
                worker_running=is_autopilot_worker_running(self.root, store.account_id)
            )
            return result
        if action == "local_sandbox_advance_day":
            return store.advance_day()
        if action == "local_sandbox_preview_order":
            return store.preview_order(body)
        if action == "local_sandbox_submit_order":
            team_store.status()
            if "thread_id" in body or "chat_command_key" in body:
                wx = None if direct_weixin else self.personal_weixin.pending_for_thread(body.get("thread_id"), store.account_id)
                with self._sandbox_conversation_lock(body.get("thread_id")):
                    result = self._sandbox_thread_submit(body, store, weixin_pending=wx)
            else:
                result = store.submit_order(body)
            return self._track_pending_receipt(store, team_store, result)
        if action == "local_sandbox_cancel_order":
            return store.cancel_order(str(body.get("order_id") or ""))
        if action == "local_sandbox_close_position":
            result = team_store.close_position_with_stop_option(store, body)
            return self._track_pending_receipt(store, team_store, result)
        if action == "local_sandbox_update_price":
            return store.update_price_and_match(
                symbol=str(body.get("symbol") or body.get("instrument_id") or ""),
                price=body.get("price"),
                quote_source=str(body.get("quote_source") or "LOCAL_RETAINED_DAILY"),
            )
        if action == "local_sandbox_research":
            return run_sandbox_research(
                profile_root=self.root,
                profile_lease=self._profile_lease,
                settings_store=settings_store,
                sandbox_store=store,
                payload=body,
            )
        if action == "local_sandbox_team_status":
            return team_store.status(
                worker_running=is_autopilot_worker_running(self.root, store.account_id)
            )
        if action == "local_sandbox_team_config":
            from aq_next.sandbox_agent_tools import _AUTOPILOT_FIELDS

            notice = None
            selection = body.get("default_chat_model")
            if isinstance(selection, dict) and selection.get("model") and selection.get("service_id"):
                from aq_next.sandbox_multi_agent import _resolve_model_route

                _, _, option = _resolve_model_route(settings_store, requested_service=selection["service_id"],
                                                    requested_model=selection["model"])
                if option.get("remote"):
                    route = team_store.bind_cloud_context(settings_store, {
                        k: option[k] for k in ("service_id", "model", "connection_id")})
                    if not route.get("allow_remote"):
                        notice = "已记住所选模型。请在「设置 → 模型与连接」授权此模型读取沙盒脱敏上下文，桌面与微信联动均可使用。"
                else:
                    notice = "已记住本机模型。桌面、微信与定时任务将优先使用它。"
            if body == {"autopilot": {"reset_circuit": True}} and body["autopilot"]["reset_circuit"] is True:
                snapshot = store.status()
                team_store.reset_circuit(
                    snapshot["sandbox_day"], snapshot["total_equity"], net_cash_flows=snapshot["net_cash_flows"],
                )
            elif (set(body) == {"autopilot"} and isinstance(body["autopilot"], dict)
                  and set(body["autopilot"]) <= _AUTOPILOT_FIELDS.keys() | {"price_alert_pct"}):
                from aq_next.sandbox_chat_actions import change_config

                change_config(team_store, body["autopilot"], confirmed=True)
            else:
                team_store.update_config(body, preserve_circuit=True)
            worker_running = (
                is_autopilot_worker_running(self.root, store.account_id)
                if set(body) <= {"role_models", "default_chat_model"} else self._sync_local_sandbox_autopilot(store, team_store)
            )
            return {
                "status": "SAVED",
                **({"model_notice": notice} if notice else {}),
                "multi_agent": team_store.status(worker_running=worker_running),
            }
        if action == "local_sandbox_team_run":
            return run_multi_agent_meeting(
                profile_root=self.root,
                profile_lease=self._profile_lease,
                settings_store=settings_store,
                sandbox_store=store,
                team_store=team_store,
                payload=body,
                allow_network_quotes=body.get("allow_network_quotes", True) is not False,
            )
        if action == "local_sandbox_observe_now":
            return run_observation_cycle(
                commercial_quote_fetcher=getattr(self, "_sandbox_commercial_quote_fetcher", None),
                profile_root=self.root,
                profile_lease=self._profile_lease,
                settings_store=settings_store,
                sandbox_store=store,
                team_store=team_store,
                extra_watchlist=self._local_sandbox_extra_watchlist(),
                force_research=bool(body.get("force_research", True)),
                trigger=str(body.get("trigger") or "MANUAL_OBSERVATION"),
                allow_network_quotes=body.get("allow_network_quotes", True) is not False,
            )
        if action == "local_sandbox_proposal_decide":
            result = self._decide_local_sandbox_proposal(body, store, team_store)
            return self._track_pending_receipt(store, team_store, result)
        if action == "local_sandbox_chat":
            return run_sandbox_single_chat(
                profile_root=self.root,
                profile_lease=self._profile_lease,
                settings_store=settings_store,
                sandbox_store=store,
                team_store=team_store,
                payload=body,
                allow_network_quotes=body.get("allow_network_quotes", True) is not False,
            )
        raise LocalSandboxError("SANDBOX_ACTION_UNSUPPORTED")

    def _decide_local_sandbox_proposal(self, body, store, team_store):
        from aq_next.local_sandbox_paper import LocalSandboxError
        from aq_next.sandbox_multi_agent import is_autopilot_worker_running

        proposal_id = str(body.get("proposal_id") or "").strip()
        decision_act = str(body.get("decision") or "APPROVE").strip().upper()
        worker_running = is_autopilot_worker_running(self.root, store.account_id)
        # The team worker uses the same lock order when staging or executing a proposal.
        with team_store._lock, store._lock:
            proposal = team_store.get_proposal(proposal_id)
            if proposal is None:
                raise LocalSandboxError("SANDBOX_PROPOSAL_NOT_FOUND", "未找到指定的待确认提案。")
            if proposal.get("status") != "PENDING":
                raise LocalSandboxError("SANDBOX_PROPOSAL_ALREADY_RESOLVED", "该提案已被处理。")
            if decision_act == "DISMISS":
                resolved = team_store.resolve_proposal(proposal_id, status="DISMISSED", note="用户已忽略该提案。")
                return {
                    "status": "DISMISSED", "proposal": resolved, "sandbox": store.status(),
                    "multi_agent": team_store.status(worker_running=worker_running),
                }
            if decision_act != "APPROVE":
                raise LocalSandboxError("SANDBOX_PROPOSAL_DECISION_INVALID", "决策动作须为 APPROVE 或 DISMISS。")
            sandbox = store.status()
            if not sandbox["active"]:
                raise LocalSandboxError("SANDBOX_NOT_ACTIVE", "请先开启或恢复本地沙盒，再核对并确认团队提案。")
            team_state = team_store.status()
            autopilot = team_state["autopilot"]
            if autopilot.get("circuit_tripped_at"):
                raise LocalSandboxError("SANDBOX_AUTOPILOT_CIRCUIT_TRIPPED", "请先核对回撤并解除熔断，再确认团队提案。")
            qty = body.get("quantity", proposal.get("quantity"))
            price = body.get("limit_price", proposal.get("limit_price"))
            command_key = f"prop-{proposal_id}"
            request = {
                "command_key": command_key,
                "symbol": proposal["symbol"],
                "side": proposal["side"],
                "quantity": qty,
                "limit_price": price,
                "reference_price": proposal.get("reference_price") or price,
                "quote_source": proposal.get("quote_source") or "TEAM_PROPOSAL",
                "execution_mode": "IMMEDIATE_OR_PENDING",
            }
            # Recover a ledger write if the previous attempt ended before saving the proposal.
            ledger = store._load_unlocked()
            if command_key not in ledger.get("order_command_index", {}) and command_key not in ledger.get("command_receipts", {}):
                if not isinstance(qty, (int, str)) or isinstance(qty, bool):
                    raise LocalSandboxError("SANDBOX_QUANTITY_INVALID")
                terms = store.preview_order(request)
                if terms["side"] == "BUY":
                    self._check_local_sandbox_proposal_buy_limits(
                        sandbox, ledger["orders"], team_state, proposal, terms,
                    )
            order_res = store.submit_order(request, trusted_decision_ref=proposal.get("run_id"))
            ord_obj = order_res.get("order") or {}
            resolved = team_store.resolve_proposal(
                proposal_id,
                status="EXECUTED" if order_res["status"] == "FILLED" else "SUBMITTED",
                execution_receipt={
                    "status": order_res.get("status"),
                    "order_id": ord_obj.get("order_id"),
                    "fill_price": ord_obj.get("fill_price"),
                    "pending_reason": ord_obj.get("pending_reason"),
                    "target_trade_date": ord_obj.get("target_trade_date"),
                    "filled_quantity": ord_obj.get("filled_quantity"),
                    "remaining_quantity": ord_obj.get("remaining_quantity"),
                    "quantity": ord_obj.get("quantity"),
                    "fees_total": (ord_obj.get("fees") or {}).get("total"),
                },
                note=f"已确认委托 {proposal['symbol']} {qty}股，限价 ¥{price}，已成交 {ord_obj.get('filled_quantity', 0)} 股。",
            )
            return {
                "status": order_res.get("status", "EXECUTED"),
                "proposal": resolved,
                "order": ord_obj,
                "sandbox": order_res.get("sandbox") or store.status(),
                "multi_agent": team_store.status(worker_running=worker_running),
            }

    @staticmethod
    def _check_local_sandbox_proposal_buy_limits(sandbox, orders, team_state, proposal, terms):
        from aq_next.local_sandbox_paper import LocalSandboxError

        autopilot = team_state["autopilot"]
        amount = Decimal(terms["limit_price"]) * terms["quantity"]
        single_order_limit = Decimal(str(autopilot["max_single_order_amount"]))
        if amount > single_order_limit:
            raise LocalSandboxError(
                "SANDBOX_PROPOSAL_SINGLE_ORDER_LIMIT",
                f"委托金额 ¥{amount:.2f} 超过当前团队单笔上限 ¥{single_order_limit:.2f}，请调整数量或限价。",
            )
        symbol = terms["symbol"]
        position_pct = Decimal(str(autopilot["max_position_pct"]))
        strategy = team_state["symbol_strategies"].get(symbol, {})
        if proposal.get("trigger") == "ENTRY_ZONE_HIT" and strategy.get("status") == "ACTIVE":
            target = strategy.get("target_position_pct")
            if target is not None:
                position_pct = min(position_pct, Decimal(str(target)))
        position_limit = Decimal(sandbox["total_equity"]) * position_pct / 100
        position = next((p for p in sandbox["positions"] if p["symbol"] == symbol), None)
        committed = Decimal(position["market_value"]) if position else Decimal(0)
        committed += sum(
            Decimal(order["limit_price"]) * (order["quantity"] - order.get("filled_quantity", 0))
            for order in orders
            if order["symbol"] == symbol and order["side"] == "BUY" and order["state"] == "PENDING"
        )
        if committed + amount > position_limit:
            raise LocalSandboxError(
                "SANDBOX_PROPOSAL_POSITION_LIMIT",
                f"计入持仓和待成交买单后将超过当前单票仓位上限 {position_pct:g}%，请调整数量或限价。",
            )

    @staticmethod
    def _sandbox_thread_account(store):
        from aq_next.local_sandbox_paper import chat_projection

        with chat_projection():
            if not store.status()["enabled"]:
                raise ValueError("SANDBOX_NOT_ENABLED")
        return "sandbox:" + store.account_id

    @staticmethod
    def _sandbox_pending_record(identifier, order, *, status="draft"):
        return {"id": identifier, "status": status, **{
            key: order[key] for key in ("symbol", "side", "quantity", "limit_price", "order_id")
            if key in order and order[key] is not None
        }}

    def _sandbox_dispatch_projection(self, rows, store, *, weixin_pending=None):
        context = {}
        pending = {}
        receipt_items = None
        for row in rows:
            evidence = row["evidence"]
            saved = evidence.get("sandbox_chat_result") or evidence.get("ACTION_RECEIPT")
            if not isinstance(saved, dict):
                continue
            persisted = saved.get("_dispatch_context")
            if isinstance(persisted, dict):
                context = dict(persisted)
                pending = {item["id"]: dict(item) for item in context.get("pending_confirmations", ())}
            order = saved.get("order") or {}
            if ((saved.get("kind") == "ACTION_RECEIPT" or "ACTION_RECEIPT" in evidence)
                    and order.get("order_id") and order.get("symbol")):
                receipt_items = saved.get("last_listed_items") or [
                    {"symbol": order["symbol"], "name": order.get("name") or saved.get("symbol_name") or order["symbol"]},
                ]
            if isinstance(persisted, dict):
                continue
            if saved.get("kind") == "ACTION_CONFIRM" and saved.get("action") == "order" and saved.get("command_key"):
                key = saved["command_key"]
                pending[key] = self._sandbox_pending_record(key, saved.get("order") or {})
            if saved.get("kind") == "ACTION_RECEIPT" and saved.get("chat_command_key"):
                key, order = saved["chat_command_key"], saved.get("order") or {}
                for identifier, item in tuple(pending.items()):
                    if identifier == key or item.get("card_key") == key:
                        pending[identifier] = {**item, **self._sandbox_pending_record(
                            identifier, order, status=str(saved.get("status", "submitted")).lower(),
                        )}
                        break
        if receipt_items and not context.get("last_listed_items"):
            context["last_listed_items"] = receipt_items
            context["_listed_from_working_memory"] = True
        if weixin_pending is not None:
            by_card = {item["card_key"]: item for item in weixin_pending}
            combined = {}
            for key, item in pending.items():
                current = by_card.pop(item.get("card_key", key), None)
                if current is not None:
                    combined[current["id"]] = {**current, **item, "id": current["id"], "card_key": current["card_key"]}
                    for field in ("status", "order_id"):
                        if field in current:
                            combined[current["id"]][field] = current[field]
                elif not item.get("weixin_card") and key not in context.get("_wx_ids", ()):
                    combined[key] = item
            combined.update((item["id"], dict(item)) for item in by_card.values())
            pending = {key: item for key, item in combined.items()
                       if item.get("card_key", key) not in context.get("_invalid_cards", ())}
            context["_wx_ids"] = [item["id"] for item in weixin_pending]
            context["channel"] = "weixin"
        else:
            context["channel"] = "desktop"
        for item in pending.values():
            if item.get("order_id"):
                receipt = store.order_receipt(item["order_id"])
                if receipt:
                    item["status"] = str(receipt["status"]).lower()
            if item.get("status") == "pending":
                item["status"] = "submitted"
        context["pending_confirmations"] = list(pending.values())
        return context

    @staticmethod
    def _sandbox_preference_intent(message):
        text = message.strip(" 。！!？?")
        styles = {"简洁": "concise", "均衡": "balanced", "详细": "detailed"}
        style = re.fullmatch(
            r"(?:请)?记住[：:,， ]*(?:我偏好|以后|今后)?(?:请|都)?(?:用)?(简洁|均衡|详细)(?:的?方式)?(?:回答|回复)",
            text,
        )
        if style:
            return {"action": "remember", "key": "answer_style", "value": styles[style[1]]}
        if re.fullmatch(r"(?:请)?(?:查看|读取|告诉我)(?:已保存的|我的)?(?:沙盒)?长期偏好", text):
            return {"action": "read", "key": "answer_style"}
        if re.fullmatch(r"(?:请)?忘记(?:我偏好(?:简洁|均衡|详细)(?:回答|回复)|(?:我的|沙盒)?长期回答偏好)", text):
            return {"action": "forget", "key": "answer_style"}
        return None

    @staticmethod
    def _sandbox_execute_preference(conversation, account, params, message):
        explicit = Workbench._sandbox_preference_intent(message)
        if explicit is None:
            clauses = re.split(r"[，,；;]\s*(?:然后|再)\s*", message)
            matching = [intent for clause in clauses
                        if (intent := Workbench._sandbox_preference_intent(clause)) is not None]
            explicit = matching[0] if len(matching) == 1 else None
        if explicit is None or params != explicit:
            return None
        names = {"concise": "简洁", "balanced": "均衡", "detailed": "详细"}
        key = explicit["key"]
        if explicit["action"] == "remember":
            value = conversation.save_account_preference(account_id=account, key=key, value=explicit["value"])
            return {"kind": "STATUS", "summary": f"已保存沙盒答复偏好：{names[value['value']]}。", "preference": value}
        if explicit["action"] == "forget":
            removed = conversation.delete_account_preference(account_id=account, key=key)
            return {"kind": "STATUS", "summary": "已清除沙盒长期答复偏好。" if removed else "当前未保存沙盒长期答复偏好。"}
        items = conversation.list_account_preferences(account_id=account)
        selected = next((names.get(row["value"]) for row in items if row["key"] == key), None)
        return {
            "kind": "STATUS", "summary": f"沙盒长期答复偏好为{selected}。" if selected else "当前未保存沙盒长期答复偏好。",
            "preferences": items,
        }

    def _sandbox_thread_dispatch(self, body, store, team_store, settings_store, *, weixin_pending=None):
        from aq_next.home_conversation import contains_sensitive_home_text, internal_command_key, stable_blocker
        from aq_next.sandbox_chat_knowledge import knowledge_command
        from aq_next.sandbox_chat_router import _chat_continuation, _read_continuation, bind_sandbox_thread_followup
        from aq_next.sandbox_agent_runtime import _check_cancelled, agent_stream_hooks

        _, cancel_event = agent_stream_hooks()
        _check_cancelled(cancel_event)
        account = self._sandbox_thread_account(store)
        thread = body["thread_id"]
        conversation = self.strategy_store
        owned_thread = conversation.require_home_thread(account_id=account, thread_id=thread)
        client_command = body.get("command_key")
        command = "SANDBOX-" + internal_command_key(client_command)
        message = str(body.get("message") or "").strip()
        if not 1 <= len(message) <= 2_000 or contains_sensitive_home_text(message):
            raise ValueError("SANDBOX_CHAT_MESSAGE_INVALID")
        binding = {"thread_id": thread, "account_id": account, "command": command}
        request = {key: value for key, value in body.items() if key not in {"command_key", "thread_id", "_cloud_grant_check"}}
        prior = conversation.claim_sandbox_home_thread(**binding, message=message, request_options=request)
        if prior is not None:
            return {**{k: v for k, v in prior.items() if k != "_dispatch_context"},
                    "sandbox": store.status(), "multi_agent": team_store.status()}

        def public_reply(value):
            if isinstance(value, list):
                return [public_reply(item) for item in value]
            if isinstance(value, dict):
                return {key: public_reply(item) for key, item in value.items()
                        if key not in {"sandbox", "multi_agent", "display_preferences"}}
            return value

        try:
            history = conversation.open_home_thread(account_id=account, thread_id=thread, limit=100)
            rows = history["items"]
            dispatch_context = self._sandbox_dispatch_projection(rows, store, weixin_pending=weixin_pending)
            if self._profile_lease is not None and weixin_pending is None:
                from aq_next.ashare_symbol_resolver import normalize_ashare_code_or_symbol
                from aq_next.persistence.display_preferences import DisplayPreferences

                selected = DisplayPreferences(self._profile_lease).read().get("chart_selected_symbol")
                selected = normalize_ashare_code_or_symbol(selected or history["thread"].get("instrument_id"))
                if selected:
                    dispatch_context["active_chart_symbol"] = selected
            def execute_knowledge(params, source_message):
                if source_message != message:
                    return None
                return self._sandbox_execute_preference(conversation, account, params, message)

            _check_cancelled(cancel_event)
            preference_intent = self._sandbox_preference_intent(message)
            result = (
                execute_knowledge(preference_intent, message) if preference_intent is not None
                else knowledge_command(self.root, account, message)
            )
            if body.get("card_decision") in {"cancel_orders", "dismiss_order"}:
                from aq_next.local_sandbox_paper import LocalSandboxError
                source_key = body.get("source_card_key")
                source_rows = conversation.request_messages("SANDBOX-" + internal_command_key(source_key),
                                                            account_id=account, thread_id=thread)
                source = source_rows[-1]["evidence"].get("sandbox_chat_result", {}) if source_rows else {}
                decision = body["card_decision"]
                expected = "order" if decision == "dismiss_order" else "cancel_orders"
                if source.get("kind") != "ACTION_CONFIRM" or source.get("action") != expected:
                    raise LocalSandboxError("SANDBOX_CHAT_ORDER_CARD_INVALID", "请从当前会话的原确认卡操作。")
                if decision == "dismiss_order":
                    pending = dispatch_context["pending_confirmations"]
                    remove = {row["id"] for row in pending if row["status"] == "draft"
                              and (row.get("card_key", row["id"]) == source_key or row.get("continuation_card") == source_key)}
                    result = {"kind": "STATUS", "summary": "已取消待确认委托。" if remove else "该草稿已处理。",
                              "pending_confirmations": [row for row in pending if row["id"] not in remove]}
                else:
                    results = []
                    for order in source["orders"]:
                        order_id = order["order_id"]
                        try:
                            store.cancel_order(order_id)
                            results.append(f"{order_id} 已撤单")
                        except LocalSandboxError as exc:
                            results.append(f"{order_id}：{exc}")
                    result = {"kind": "ACTION_RECEIPT", "summary": "；".join(results)}
            if result is None:
                request_index = next((index for index, row in enumerate(rows) if row["request_id"] == command), 0)
                previous = next((row["evidence"].get("sandbox_chat_result")
                                 for row in reversed(rows[:request_index]) if row["sender_type"] == "AGENT"), None)
                continuation = body.get("continuation")
                staged = None
                bound_rows = rows
                proceeds = None
                if isinstance(continuation, Mapping):
                    staged = next((saved for row in reversed(rows)
                                   if isinstance((saved := row["evidence"].get("sandbox_chat_result")), dict)
                                   and saved.get("kind") == "ACTION_CONFIRM"
                                   and isinstance(saved.get("resume"), dict)
                                   and saved["resume"].get("continuation") == continuation), None)
                    if staged is not None and staged.get("action") == "order":
                        if staged["command_key"] in dispatch_context.get("_consumed_continuations", ()):
                            result = {"kind": "STATUS", "summary": "这张委托卡的后续指令已处理。"}
                            conversation.complete_sandbox_home_thread(**binding, result=public_reply(result))
                            self._roll_sandbox_thread_memory(account, thread)
                            return result
                        receipt = next((saved for row in reversed(rows)
                                        if isinstance((saved := row["evidence"].get("sandbox_chat_result")), dict)
                                        and saved.get("kind") == "ACTION_RECEIPT"
                                        and saved.get("action") == "order_submitted"
                                        and saved.get("chat_command_key") == staged.get("command_key")), None)
                        if receipt and (receipt.get("order") or {}).get("order_id"):
                            current = store.order_receipt(receipt["order"]["order_id"])
                            receipt = {**receipt, **current} if current else None
                        independent = bool(staged.get("per_symbol_results"))
                        if not receipt or (not independent and receipt.get("status") != "FILLED"):
                            result = {"kind": "STATUS", "summary": (
                                "请先处理前一张委托确认卡，再继续逐票确认。" if independent else
                                "上一笔委托尚未有成交回执，剩余指令未继续；请先在账本核对成交状态。"
                            )}
                            conversation.complete_sandbox_home_thread(**binding, result=public_reply(result))
                            self._roll_sandbox_thread_memory(account, thread)
                            return result
                        bound_rows = [row for row in rows if (
                            (saved := row["evidence"].get("sandbox_chat_result")) is staged
                            or isinstance(saved, dict) and saved.get("chat_command_key") == staged["command_key"]
                            and saved.get("action") == "order_submitted"
                        )]
                        if (not independent and receipt.get("status") == "FILLED"
                                and receipt["order"]["side"] == "SELL"):
                            proceeds = Decimal(receipt["filled_notional"]) - Decimal(receipt["filled_fees"])
                bound_body = bind_sandbox_thread_followup({**body, "message": message}, bound_rows, store.account_id)
                if staged:
                    card_id = staged["command_key"]
                    dispatch_context.setdefault("_consumed_continuations", []).append(card_id)
                    dispatch_context["pending_confirmations"] = [
                        item for item in dispatch_context["pending_confirmations"]
                        if item.get("continuation_card") != card_id
                    ]
                    edits = dispatch_context.get("_continuation_edits", {}).pop(card_id, {})
                    if edits:
                        pending_steps = _read_continuation(bound_body, store.account_id)
                        if not pending_steps:
                            raise ValueError("SANDBOX_CHAT_SELECTION_INVALID")

                        def edited_rows(rows, symbol_for):
                            updated = []
                            for row in rows:
                                edit = edits.get(symbol_for(row), {})
                                if edit is not None:
                                    updated.append({**row, **edit} if isinstance(row, dict) else row)
                            return updated

                        pending_steps["steps"] = edited_rows(
                            pending_steps["steps"], lambda step: (step.get("watchlist_item") or {}).get("symbol")
                            if isinstance(step, dict) else None,
                        )
                        if "per_symbol_results" in pending_steps:
                            pending_steps["per_symbol_results"] = edited_rows(
                                pending_steps["per_symbol_results"], lambda row: row.get("symbol"),
                            )
                        if not pending_steps["steps"]:
                            result = {"kind": "STATUS", "summary": "后续委托草稿已撤销。"}
                        else:
                            bound_body["continuation"] = _chat_continuation(pending_steps)
                hint = body.get("market_hint")
                symbols = body.get("symbols")
                memory = assemble_unified_memory(
                    conversation, profile_root=self.root, account_id=account, thread_id=thread,
                    message=message, team_store=team_store, exclude_request_id=command,
                    chart_symbol=dispatch_context.get("active_chart_symbol"), history=history,
                    symbols=(*(symbols[:32] if isinstance(symbols, list) else ()), body.get("symbol"),
                             hint.get("symbol") if isinstance(hint, Mapping) else None,
                             owned_thread.get("instrument_id"), dispatch_context.get("active_chart_symbol")),
                )
                working_memory = memory["working_memory"]
                if ((not dispatch_context.get("last_listed_items") or dispatch_context.get("_listed_from_working_memory"))
                        and working_memory["active_symbols"]):
                    dispatch_context["last_listed_items"] = [
                        {"symbol": item["symbol"], "name": item["name"] or item["symbol"]}
                        for item in working_memory["active_symbols"]
                    ]
                    dispatch_context["_listed_from_working_memory"] = True
                context = {
                    "preferences": memory["preferences"],
                    "knowledge": memory["knowledge_notes"],
                    "messages": memory["recent_messages"],
                    "summary": memory["thread_summary"],
                    "unified_memory": memory,
                    "working_memory": working_memory,
                    "allow_remote": body.get("allow_remote") is True,
                    "_cloud_grant_check": body.get("_cloud_grant_check"),
                    "connection_id": body.get("connection_id"),
                    "service_id": body.get("service_id"),
                    "model": body.get("model"),
                    "previous_sandbox_result": previous,
                    "dispatch_context": dispatch_context,
                    "execute_knowledge": execute_knowledge,
                    "sync_intraday_worker": lambda: self._sync_local_sandbox_autopilot(store, team_store),
                }
                if result is None:
                    result = self._execute_sandbox_console(
                        "local_sandbox_dispatch", {**bound_body, "command_key": command}, store, team_store,
                        settings_store, thread_context=context,
                    )
                result = self._cap_proceeds_order(store, result, proceeds, message)
            result = {**result, "thread_id": thread, "command_key": client_command}
            if body.get("implicit_confirmation") is True and body.get("source_card_key"):
                result["source_card_key"] = body["source_card_key"]
            updated = result.get("pending_confirmations")
            if isinstance(updated, list):
                before = {item["id"]: item for item in dispatch_context["pending_confirmations"]}
                after = {item["id"]: {**before.get(item["id"], {}), **item} for item in updated}
                blocked = set(dispatch_context.get("_invalid_cards", ()))
                revised = set(dispatch_context.get("_revised_cards", ()))
                for key, item in before.items():
                    terms = {field: after[key][field] for field in ("quantity", "limit_price")
                             if key in after and field in after[key] and item.get(field) != after[key][field]}
                    if item.get("continuation_card") and (key not in after or terms):
                        continuation_edits = dispatch_context.setdefault("_continuation_edits", {})
                        edits = continuation_edits.setdefault(item["continuation_card"], {})
                        edits[item["symbol"]] = ({**(edits.get(item["symbol"]) or {}), **terms}
                                                 if key in after else None)
                        continue
                    if key not in after and not item.get("order_id"):
                        blocked.add(item.get("card_key", key))
                    elif terms:
                        revised.add(item.get("card_key", key))
                dispatch_context["_invalid_cards"] = sorted(blocked)
                dispatch_context["_revised_cards"] = sorted(revised)
                dispatch_context["pending_confirmations"] = list(after.values())
            if result.get("kind") == "ACTION_CONFIRM" and result.get("action") == "order":
                ticket = self._sandbox_pending_record(client_command, result.get("order") or {})
                if weixin_pending is not None:
                    ticket["weixin_card"] = True
                dispatch_context["pending_confirmations"].append(ticket)
                if result.get("resume"):
                    for item in result.get("per_symbol_results") or ():
                        if item.get("status") == "NOT_STARTED":
                            key = internal_command_key(command[-64:] + ":" + item["symbol"])
                            dispatch_context["pending_confirmations"].append({
                                **self._sandbox_pending_record(key, item),
                                "continuation_card": client_command,
                            })
            listed = result.get("last_listed_items", result.get("watchlist_reference", result.get("candidates")))
            if isinstance(listed, list):
                dispatch_context.pop("_listed_from_working_memory", None)
                dispatch_context["last_listed_items"] = [
                    {"symbol": row["symbol"], "name": row.get("name") or row["symbol"]}
                    for row in listed if isinstance(row, dict) and row.get("symbol")
                ]
            if "last_clarify" in result:
                dispatch_context["last_clarify"] = result["last_clarify"]
            conversation.complete_sandbox_home_thread(
                **binding, result=public_reply({**result, "_dispatch_context": dispatch_context}),
            )
            self._roll_sandbox_thread_memory(account, thread)
            return result
        except Exception as exc:
            conversation.fail_personal_home_thread(command, stable_blocker(getattr(exc, "code", str(exc))))
            raise

    def _sandbox_thread_submit(self, body, store, *, weixin_pending=None):
        from aq_next.sandbox_chat_router import _refresh_batch_orders
        from aq_next.home_conversation import internal_command_key, stable_blocker
        from aq_next.local_sandbox_paper import LocalSandboxError, chat_projection, normalize_ashare_symbol

        account = self._sandbox_thread_account(store)
        thread = body.get("thread_id")
        card_key = body.get("chat_command_key")
        card_command = internal_command_key(card_key)
        client_command = body.get("command_key")
        internal_command_key(client_command)
        conversation = self.strategy_store
        rows = conversation.request_messages("SANDBOX-" + card_command, account_id=account, thread_id=thread)
        card = rows[-1]["evidence"].get("sandbox_chat_result", {}) if len(rows) == 2 else {}
        order = card.get("order") or {}
        if (not thread or card.get("kind") != "ACTION_CONFIRM" or card.get("action") != "order"
                or normalize_ashare_symbol(body.get("symbol")) != order.get("symbol")
                or str(body.get("side") or "").upper() != order.get("side")):
            raise LocalSandboxError("SANDBOX_CHAT_ORDER_CARD_INVALID", "请在当前会话确认对应的委托卡片。")
        command = "SANDBOX-ORDER-" + card_command
        saved = conversation.request_messages(command, account_id=account, thread_id=thread)
        if not saved:
            history = conversation.open_home_thread(account_id=account, thread_id=thread, limit=100)["items"]
            with chat_projection():
                projection = self._sandbox_dispatch_projection(history, store, weixin_pending=weixin_pending)
            if (weixin_pending is not None and any(item.get("weixin_card") for item in
                    (card.get("_dispatch_context") or {}).get("pending_confirmations", ()) if item["id"] == card_key)
                    and all(item.get("card_key") != card_key for item in weixin_pending)):
                raise LocalSandboxError("SANDBOX_CHAT_ORDER_CARD_INVALID", "微信委托已过期或已更正，请核对最新确认单。")
            if card_key in projection.get("_invalid_cards", ()):
                raise LocalSandboxError("SANDBOX_CHAT_ORDER_CARD_INVALID", "这张委托确认卡已撤销。请核对当前会话。")
            if card_key in projection.get("_revised_cards", ()):
                terms = next((item for item in projection["pending_confirmations"]
                              if item.get("card_key", item["id"]) == card_key), {})
                try:
                    matches = all(Decimal(str(body[field])) == Decimal(str(terms[field]))
                                  for field in ("quantity", "limit_price"))
                except (KeyError, ArithmeticError):
                    matches = False
                if not matches:
                    raise LocalSandboxError("SANDBOX_CHAT_ORDER_CARD_INVALID", "这张委托确认卡已修改。请核对最新价量。")
                order = {**order, **{field: terms[field] for field in ("quantity", "limit_price") if field in terms}}
        request = {**order, **{key: body[key] for key in ("quantity", "limit_price", "execution_mode") if key in body}}
        message = f"确认{('买入' if order['side'] == 'BUY' else '卖出')} {order['symbol']} {body.get('quantity')} 股。"
        binding = {"thread_id": thread, "account_id": account, "command": command}
        submitted = {key: value for key, value in body.items() if key not in {"thread_id", "command_key", "chat_command_key"}}
        prior = conversation.claim_sandbox_home_thread(**binding, message=message, request_options={**submitted, "implicit_confirmation": True})
        if prior is not None:
            batch_rows = _refresh_batch_orders(prior.get("per_symbol_results"), store)
            if batch_rows:
                prior = {**prior, "per_symbol_results": batch_rows}
            if (prior.get("order") or {}).get("order_id"):
                current = store.order_receipt(prior["order"]["order_id"])
                if current:
                    from aq_next.sandbox_chat_actions import action_reply

                    current = {**current, "per_symbol_results": batch_rows} if batch_rows else current
                    prior = {**prior, **action_reply(current, action="order_submitted", targets=prior.get("targets"))}
            return {**prior, "command_key": client_command, "sandbox": store.status()}
        try:
            if not saved:
                store.preview_order(request)
            receipt = store.submit_order({**request, "command_key": command})
            symbol = receipt["order"]["symbol"]
            name = order.get("name") or card.get("symbol_name") or symbol
            from aq_next.sandbox_chat_actions import action_reply

            targets = [{"symbol": symbol, "name": name}]
            batch_rows = _refresh_batch_orders(card.get("per_symbol_results"), store)
            if isinstance(batch_rows, list):
                from aq_next.sandbox_chat_router import _batch_summary, _update_batch_receipt

                batch_rows = _update_batch_receipt(batch_rows, receipt)
                receipt = {**receipt, "per_symbol_results": batch_rows}
            result = {**action_reply(receipt, action="order_submitted", targets=targets),
                      "thread_id": thread, "command_key": client_command, "chat_command_key": card_key,
                      "last_listed_items": targets}
            if isinstance(batch_rows, list):
                result["retry_symbols"] = [row["symbol"] for row in batch_rows if row.get("status") == "REJECTED"]
                result["summary"] += " " + _batch_summary(batch_rows)
            conversation.complete_sandbox_home_thread(**binding, result={k: v for k, v in result.items() if k != "sandbox"})
            self._roll_sandbox_thread_memory(account, thread)
            return result
        except LocalSandboxError as exc:
            if exc.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED":
                conversation.fail_personal_home_thread(command, stable_blocker(exc.code))
                raise
            batch_rows = _refresh_batch_orders(card.get("per_symbol_results"), store)
            if isinstance(batch_rows, list):
                from aq_next.sandbox_chat_router import _batch_summary, _update_batch_receipt

                rejected = {
                    "status": "REJECTED",
                    "code": exc.code,
                    "error": str(exc),
                    "order": {
                        "order_id": None,
                        "symbol": request.get("symbol") or order.get("symbol"),
                        "side": request.get("side") or order.get("side"),
                        "quantity": request.get("quantity"),
                        "limit_price": request.get("limit_price"),
                    },
                }
                batch_rows = _update_batch_receipt(batch_rows, rejected)
                from aq_next.sandbox_chat_actions import action_reply

                result = {
                    **action_reply({**rejected, "summary": f"沙盒委托未受理：{exc}",
                                    "per_symbol_results": batch_rows}, action="order_submitted"),
                    "thread_id": thread, "command_key": client_command, "chat_command_key": card_key,
                    "sandbox_order_recorded": False, "sandbox": store.status(),
                    "retry_symbols": [row["symbol"] for row in batch_rows if row.get("status") == "REJECTED"],
                }
                result["summary"] += " " + _batch_summary(batch_rows)
                conversation.complete_sandbox_home_thread(
                    **binding, result={k: v for k, v in result.items() if k != "sandbox"},
                )
                self._roll_sandbox_thread_memory(account, thread)
                return result
            conversation.fail_personal_home_thread(command, stable_blocker(exc.code))
            raise
        except Exception as exc:
            conversation.fail_personal_home_thread(command, stable_blocker(getattr(exc, "code", str(exc))))
            raise

    def _model_budget_status(self):
        application = self.application
        if application is None:
            return {"status": "UNAVAILABLE", "execution_authority": False}
        try:
            client = application.strategy_model_client
            if client is None:
                return {"status": "UNAVAILABLE", "execution_authority": False}
            return client.budget_status()
        except Exception:
            # Provider payloads and credentials never belong in this display.
            return {"status": "UNKNOWN", "error": "MODEL_BUDGET_READ_FAILED", "execution_authority": False}

    def _data_budget_status(self):
        """Read only through the exact Resources owner already bound to App."""
        unavailable = {
            "status": "UNAVAILABLE",
            "reason": "DATA_BUDGET_OWNER_NOT_BOUND",
            "execution_authority": False,
        }
        application = self.application
        if application is None:
            return unavailable
        try:
            from aq_next.paper_runtime_resources import PaperRuntimeResources

            resources = getattr(application, "_runtime_qualification_resources", None)
            if type(resources) is not PaperRuntimeResources:
                return unavailable
            reader = resources.data_usage_status_reader
            if not callable(reader):
                return unavailable
            status = reader()
            if (
                type(status) is not dict
                or status.get("schema") != "AQN-BUDGET-DATA-USAGE-STATUS/1"
                or status.get("kind") != "DATA"
                or status.get("currency") != "DATA_SOURCE_CALL_UNITS"
                or status.get("status") not in {"TRACKING", "REVOKED"}
                or type(status.get("active")) is not bool
            ):
                return {
                    "status": "UNKNOWN",
                    "reason": "DATA_BUDGET_STATUS_INVALID",
                    "execution_authority": False,
                }
            return {**status, "execution_authority": False}
        except Exception as exc:
            known_codes = {
                "PAPER_DATA_USAGE_CONFIG6_REQUIRED",
                "PAPER_DATA_USAGE_STATUS_UNAVAILABLE",
                "DATA_USAGE_GRANT_NOT_FOUND",
            }
            reason = None
            current = exc
            for _ in range(3):
                code = getattr(current, "code", None)
                if type(code) is str and code in known_codes:
                    reason = code
                    break
                current = getattr(current, "__cause__", None)
                if current is None:
                    break
            if reason is None:
                return {
                    "status": "UNKNOWN",
                    "reason": "DATA_BUDGET_READ_FAILED",
                    "execution_authority": False,
                }
            return {
                "status": "UNAVAILABLE",
                "reason": reason,
                "execution_authority": False,
            }

    def _strategy_model_capability(
        self, *, user_advisory: bool = False, _application_state=None,
    ):
        """Return the strict model capability or the separate CONFIG/7 user-chat capability."""
        if self.application is None:
            return None, False, None, "MODEL_CAPABILITY_NOT_READY"
        try:
            state = (
                _application_state
                if _application_state is not None else self._application_status()
            )
            spec = self.application.spec
            client = self.application.strategy_model_client
            if (user_advisory
                    and spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
                    and spec.model_ready is False):
                ready = client is not None
                return client if ready else None, ready, spec.model_name, (
                    None if ready else "MODEL_CAPABILITY_NOT_READY"
                )
            ready = bool(spec.model_ready) and client is not None and "MODEL_CAPABILITY_NOT_READY" not in state.get("reasons", ())
            return client if ready else None, ready, spec.model_name, None if ready else "MODEL_CAPABILITY_NOT_READY"
        except Exception:
            return None, False, None, "MODEL_CAPABILITY_NOT_READY"

    @contextmanager
    def _strategy_chat_model_dispatch(self, client):
        application = self.application
        spec = getattr(application, "spec", None)
        if (client is not None and application is not None
                and getattr(spec, "account_configuration_schema", None)
                    == "AQN-PAPER-ACCOUNT-CONFIG/7"
                and getattr(spec, "model_ready", None) is False):
            with application._strategy_advisory_model_dispatch(client):
                yield
            return
        yield

    def _strategy_context(self) -> dict:
        """Build a bounded, read-only explanation context for the chat room."""
        with self._lock:
            graph = self.graph_records[-1] if self.graph_records else None
            result = next(reversed(tuple(self.results.values())), None) if self.results else None
        context = {}
        if graph is not None:
            decision = graph.get("decision") or {}
            manifest = decision.get("model_manifest") or {}
            context["graph_record"] = {
                "record_id": graph.get("record_id"),
                "status": graph.get("status"),
                "instrument_id": graph.get("instrument_id"),
                "as_of_time": graph.get("created_at"),
                "action_bias": decision.get("action_bias"),
                "confidence": decision.get("confidence"),
                # The number alone cannot tell a deterministic fixed score from
                # a model's own claim from this adapter's constant, and none of
                # the three is a calibrated probability.  Publish the source next
                # to the value; when a producer did not declare one, say so
                # instead of leaving the reader to assume.
                "confidence_source": manifest.get("confidence_source") or "UNSPECIFIED",
                "analyst_reports": decision.get("analyst_reports", {}),
                "bull_thesis": decision.get("bull_thesis"),
                "bear_thesis": decision.get("bear_thesis"),
                "invalidators": decision.get("invalidators", []),
                "evidence_refs": decision.get("evidence_refs", []),
                "graph_evidence": graph.get("graph_evidence", {}),
            }
        if result is not None:
            context["latest_runtime_result"] = research_result_payload(result)
        return context

    def _strategy_messages_page(self, payload):
        if self.application is not None:
            account_id = getattr(getattr(self.application, "spec", None), "account_id", None)
            if type(account_id) is not str or not account_id:
                raise StrategyWorkspaceError("STRATEGY_MESSAGES_ACCOUNT_UNAVAILABLE")
        else:
            from aq_next.paper_account import PaperAccountError, inspect_account_identity

            try:
                identity = inspect_account_identity(self.root)
            except PaperAccountError:
                raise StrategyWorkspaceError("STRATEGY_MESSAGES_STORE_UNAVAILABLE") from None
            account = identity.get("account") if type(identity) is dict else None
            account_id = account.get("account_id") if type(account) is dict else None
            if (type(identity) is not dict or identity.get("status") != "COMPLETE"
                    or type(account_id) is not str or not account_id):
                raise StrategyWorkspaceError("STRATEGY_MESSAGES_ACCOUNT_UNAVAILABLE")
        try:
            page = self.strategy_store.messages_page(payload, account_id=account_id)
        except StrategyWorkspaceError as exc:
            if exc.code.startswith("STRATEGY_MESSAGES_"):
                raise
            if exc.code in {"STRATEGY_STORE_CORRUPT", "STRATEGY_STORE_UNAVAILABLE"}:
                raise StrategyWorkspaceError("STRATEGY_MESSAGES_STORE_UNAVAILABLE") from None
            raise
        return {"account_id": account_id, **page}

    def strategy_workspace(self, *, _application_state=None) -> dict:
        if _application_state is None:
            client, ready, model_name, reason = self._strategy_model_capability(
                user_advisory=True,
            )
        else:
            client, ready, model_name, reason = self._strategy_model_capability(
                user_advisory=True, _application_state=_application_state,
            )
        bound = None
        if self.application is not None:
            try:
                bound = self.application.spec.strategy_version
            except Exception:
                bound = None
        workspace = self.strategy_store.snapshot(
            model_ready=ready,
            model_name=model_name,
            model_reason=reason,
            bound_strategy_version=bound,
            context=self._strategy_context(),
        )
        if self.application is not None and type(workspace.get("strategy")) is dict:
            workspace["strategy"]["account_id"] = self.application.spec.account_id
        workspace["executable_presets"] = self._paper_preset_snapshot()
        return workspace

    def _paper_preset_service(self):
        if self._paper_preset_service_instance is None:
            from aq_next.paper_presets import PaperPresetService

            if self.application is None:
                raise ValueError("PAPER_APPLICATION_NOT_OPEN")
            service = PaperPresetService(
                workspace=self.strategy_store,
                application=self.application,
                optimization_candidate_guard=lambda batch_id, preset_digest: (
                    self._strategy_optimization_service().assert_candidate_activation(
                        batch_id, preset_digest,
                    )
                ),
            )
            binder = getattr(self.application, "bind_preset_service", None)
            if not callable(binder):
                raise ValueError("PAPER_PRESET_APPLICATION_BINDING_UNAVAILABLE")
            binder(service)
            self._paper_preset_service_instance = service
        return self._paper_preset_service_instance

    def _strategy_optimization_service(self):
        """Bind research optimization to this Workbench's issued Paper owners."""
        if self._strategy_optimization_service_instance is not None:
            return self._strategy_optimization_service_instance
        if self.application is None:
            raise ValueError("PAPER_APPLICATION_NOT_OPEN")
        from aq_next.paper_application import require_issued_paper_application
        from aq_next.strategy_optimization import StrategyOptimizationService

        try:
            application = require_issued_paper_application(self.application)
            account_id = application.spec.account_id
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ValueError(code if type(code) is str else "PAPER_APPLICATION_NOT_OPEN") from None
        if type(account_id) is not str or not account_id:
            raise ValueError("PAPER_ACCOUNT_ID_UNAVAILABLE")
        lease = self._profile_lease
        if type(lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")

        @contextmanager
        def worker_scope():
            admission = self._close_admission
            if admission is None:
                yield
                return
            with admission.enter("WORKBENCH", "WORKBENCH_DRAIN"):
                yield

        def submit_backtest(request):
            # Optimization reuses the existing product model-budget factory.
            # Installing the lazy factory performs no model call or secret read;
            # BacktestRunner invokes it only inside its admitted run worker.
            with lease.operation():
                runner = self._backtest_runner()
                if (runner.budget_client_factory is None
                        and runner.research_team_configuration_factory is None):
                    runner.budget_client_factory = self._backtest_model_client_factory()
            return self.execute("backtest_run", request)

        def submission_status(submission_id):
            return self.execute(
                "backtest_submission_status", {"submission_id": submission_id},
            )

        def backtest_status(backtest_id):
            with lease.operation():
                return self._optimization_backtest_status(backtest_id)

        def backtest_report(backtest_id):
            with lease.operation():
                try:
                    return self._backtest_report({"backtest_id": backtest_id})
                except Exception as exc:
                    if getattr(exc, "code", None) != "BACKTEST_RUN_NOT_FOUND":
                        raise
                    return self._backtest_archived_report({"backtest_id": backtest_id})

        def propose_changes(request_id, messages):
            # A model call occurs only after an explicit batch command, and the
            # existing PaperApplication-issued strategy client remains the only
            # model capability. The proposal service validates its JSON output.
            try:
                client = application.strategy_model_client
                spec = application.spec
            except Exception:
                raise ValueError("MODEL_CAPABILITY_NOT_READY") from None
            if not bool(spec.model_ready) or client is None:
                raise ValueError("MODEL_CAPABILITY_NOT_READY")
            with lease.operation():
                if self._close_admission is not None:
                    self._close_admission.recheck_current_scope()
                completion = client.complete(request_id, messages)
            return completion if type(completion) is str else getattr(completion, "content", None)

        def propose_paper_feedback(request_id, messages):
            # CONFIG/7 local discussion proposals use the existing App advisory
            # fence and budgeted client. Other configurations retain the strict
            # global-readiness callback above.
            try:
                spec = application.spec
            except Exception:
                raise ValueError("MODEL_CAPABILITY_NOT_READY") from None
            if not (
                spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
                and spec.model_ready is False
            ):
                return propose_changes(request_id, messages)
            client = application.strategy_model_client
            if client is None:
                raise ValueError("MODEL_CAPABILITY_NOT_READY")
            with application._strategy_advisory_model_dispatch(client):
                if self._close_admission is not None:
                    self._close_admission.recheck_current_scope()
                completion = client.complete(request_id, messages)
            return completion if type(completion) is str else getattr(completion, "content", None)

        service = StrategyOptimizationService(
            workspace=self.strategy_store,
            account_id=account_id,
            preset_service=self._paper_preset_service(),
            submit_backtest=submit_backtest,
            submission_status=submission_status,
            backtest_status=backtest_status,
            backtest_report=backtest_report,
            propose_changes=propose_changes,
            propose_paper_feedback=propose_paper_feedback,
            worker_scope=worker_scope,
        )
        self._strategy_optimization_service_instance = service
        return service

    def _strategy_optimization_capabilities(self, strategy_workspace: object) -> dict:
        """Report strategy-version binding only for this usable profile owner."""
        capability = {
            "schema": "AQN-STRATEGY-OPTIMIZATION-CAPABILITIES/1",
            "capabilities": {"strategy_version_binding": False},
            "reason_code": "PAPER_APPLICATION_NOT_OPEN",
        }
        if self.application is None:
            return capability
        try:
            from aq_next.paper_application import require_issued_paper_application
            from aq_next.paper_presets import PaperPresetService
            from aq_next.strategy_optimization import StrategyOptimizationService

            application = require_issued_paper_application(self.application)
            lease = self._profile_lease
            account_id = application.spec.account_id
            profile = Path(application._profile_dir).resolve(strict=True)
            if (
                type(lease) is not ProfileLease
                or application._profile_lease is not lease
                or self.strategy_store._profile_lease is not lease
                or Path(self.strategy_store.profile).resolve(strict=True) != profile
                or Path(lease.profile_root).resolve(strict=True) != profile
                or type(account_id) is not str or not account_id
            ):
                capability["reason_code"] = "STRATEGY_OPTIMIZATION_OWNER_BINDING_INVALID"
                return capability

            strategy = (
                strategy_workspace.get("strategy")
                if type(strategy_workspace) is dict else None
            )
            strategy_id = strategy.get("strategy_id") if type(strategy) is dict else None
            versions = strategy.get("versions") if type(strategy) is dict else None
            if (
                type(strategy_id) is not str or not strategy_id
                or strategy.get("account_id") != account_id
                or type(versions) is not list
            ):
                capability["reason_code"] = "STRATEGY_WORKSPACE_VERSION_LIST_UNAVAILABLE"
                return capability
            saved_version = None
            reader = getattr(self.strategy_store, "read_saved_strategy_version", None)
            if callable(reader):
                for item in versions:
                    if (
                        type(item) is not dict
                        or item.get("strategy_id") != strategy_id
                        or type(item.get("version_id")) is not str
                        or not item["version_id"]
                    ):
                        continue
                    identity = reader(item["version_id"])
                    if (
                        type(identity) is dict
                        and identity.get("schema_id") == "AQN-STRATEGY-WORKSPACE-SAVED-VERSION/1"
                        and identity.get("strategy_version") == item["version_id"]
                        and identity.get("strategy_id") == strategy_id
                        and type(identity.get("strategy_digest")) is str
                        and re.fullmatch(r"[0-9a-f]{64}", identity["strategy_digest"])
                    ):
                        saved_version = item["version_id"]
                        break
            if saved_version is None:
                capability["reason_code"] = "SAVED_STRATEGY_VERSION_UNAVAILABLE"
                return capability

            preset_snapshot = strategy_workspace.get("executable_presets")
            if (
                type(preset_snapshot) is not dict
                or preset_snapshot.get("account_id") != account_id
                or type(preset_snapshot.get("configuration_digest")) is not str
                or re.fullmatch(
                    r"(?:sha256:)?[0-9a-f]{64}",
                    preset_snapshot.get("configuration_digest", ""),
                ) is None
            ):
                capability["reason_code"] = "PAPER_PRESET_ACCOUNT_BINDING_UNAVAILABLE"
                return capability
            blockers = preset_snapshot.get("blockers")
            if type(blockers) is not list or blockers:
                blocker = blockers[0] if type(blockers) is list and blockers else None
                capability["reason_code"] = (
                    blocker if type(blocker) is str
                    else "PAPER_PRESET_RUNTIME_NOT_READY"
                )
                return capability
            preset_service = self._paper_preset_service()
            if (
                type(preset_service) is not PaperPresetService
                or preset_service._application is not application
                or preset_service._workspace is not self.strategy_store
                or preset_service._profile_lease is not lease
                or preset_service._account_id != account_id
                or not callable(getattr(preset_service, "create_optimization_candidate", None))
            ):
                capability["reason_code"] = "PAPER_PRESET_ACCOUNT_BINDING_UNAVAILABLE"
                return capability

            service = self._strategy_optimization_service()
            if (
                type(service) is not StrategyOptimizationService
                or service._workspace is not self.strategy_store
                or service._presets is not preset_service
                or service._account_id != account_id
                or not callable(getattr(service, "_bind_strategy_version", None))
                or not callable(getattr(service, "_assert_batch_strategy_binding", None))
            ):
                capability["reason_code"] = "STRATEGY_OPTIMIZATION_CONSUMER_UNAVAILABLE"
                return capability

            capability["capabilities"]["strategy_version_binding"] = True
            capability["reason_code"] = None
            capability["account_id"] = account_id
            capability["saved_strategy_version"] = saved_version
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or not code.isascii() or not code.replace("_", "").isalnum():
                code = "STRATEGY_OPTIMIZATION_CONSUMER_UNAVAILABLE"
            capability["reason_code"] = code[:96]
        return capability

    def _execute_strategy_optimization_action(self, action, payload):
        from aq_next.strategy_optimization import (
            StrategyOptimizationDirectory,
            StrategyOptimizationError,
        )

        try:
            if (
                getattr(self, "application", None) is None
                and getattr(self, "_strategy_optimization_service_instance", None) is None
                and action in {
                    "strategy_optimization_batches_page",
                    "strategy_optimization_status",
                }
            ):
                from aq_next.paper_account import inspect_account_identity

                try:
                    identity = inspect_account_identity(self.root)
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    raise ValueError(
                        code if type(code) is str else "PAPER_ACCOUNT_IDENTITY_UNAVAILABLE"
                    ) from None
                account = identity.get("account") if type(identity) is dict else None
                account_id = account.get("account_id") if type(account) is dict else None
                if type(account_id) is not str or not account_id:
                    raise ValueError("PAPER_ACCOUNT_IDENTITY_UNAVAILABLE")
                directory = StrategyOptimizationDirectory(
                    workspace=self.strategy_store,
                    account_id=account_id,
                )
                if action == "strategy_optimization_batches_page":
                    return directory.list_batches_page(payload)
                if type(payload) is not dict or set(payload) != {"batch_id"}:
                    raise ValueError("OPTIMIZATION_STATUS_REQUEST_INVALID")
                return directory.status(payload["batch_id"])

            service = self._strategy_optimization_service()
            if action == "create_strategy_optimization_batch":
                return service.create_batch(payload)
            if action == "strategy_optimization_status":
                if type(payload) is not dict or set(payload) != {"batch_id"}:
                    raise ValueError("OPTIMIZATION_STATUS_REQUEST_INVALID")
                return service.status(payload["batch_id"])
            if action == "strategy_optimization_batches_page":
                return service.list_batches_page(payload)
            if action == "resume_strategy_optimization_batch":
                if type(payload) is not dict or set(payload) != {"batch_id"}:
                    raise ValueError("OPTIMIZATION_RESUME_REQUEST_INVALID")
                return service.resume_batch(payload["batch_id"])
            if action == "approve_strategy_optimization_candidate":
                return service.approve_candidate(payload)
            raise ValueError("OPTIMIZATION_ACTION_UNAVAILABLE")
        except StrategyOptimizationError as exc:
            error = ValueError(exc.code)
            error.code = exc.code
            raise error from None

    def _paper_preset_snapshot(self) -> dict:
        if self.application is None:
            return {
                "schema": "AQN-PAPER-EXECUTABLE-PRESETS/1",
                "status": "UNAVAILABLE",
                "configuration_digest": None,
                "minimum_listing_calendar_months": None,
                "versions": [],
                "active_reference": None,
                "pending_reference": None,
                "blockers": ["PAPER_APPLICATION_NOT_OPEN"],
            }
        try:
            from aq_next.paper_application import PaperApplicationError
            from aq_next.paper_presets import PaperPresetError

            snapshot = self._paper_preset_service().snapshot()
        except ModuleNotFoundError as exc:
            if exc.name != "aq_next.paper_presets":
                raise
            return {
                "schema": "AQN-PAPER-EXECUTABLE-PRESETS/1",
                "status": "UNAVAILABLE",
                "configuration_digest": None,
                "minimum_listing_calendar_months": None,
                "versions": [],
                "active_reference": None,
                "pending_reference": None,
                "blockers": ["PAPER_PRESET_SERVICE_NOT_BOUND"],
            }
        except (PaperApplicationError, PaperPresetError) as exc:
            reason = getattr(exc, "code", None)
            if (
                type(reason) is not str
                or not reason.isascii()
                or not reason
                or len(reason) > 96
                or not reason.replace("_", "").isalnum()
                or not reason[0].isalpha()
                or not reason.isupper()
            ):
                reason = "PAPER_PRESET_OWNER_UNAVAILABLE"
            return {
                "schema": "AQN-PAPER-EXECUTABLE-PRESETS/1",
                "status": "UNAVAILABLE",
                "configuration_digest": None,
                "minimum_listing_calendar_months": None,
                "versions": [],
                "active_reference": None,
                "pending_reference": None,
                "blockers": [reason],
                "free_text_is_draft_only": True,
                "broker_capability": False,
                "live_capability": False,
            }
        if type(snapshot) is not dict:
            raise ValueError("PAPER_PRESET_WORKSPACE_PROJECTION_INVALID")
        versions = snapshot.get("executable_presets")
        if type(versions) is not list:
            raise ValueError("PAPER_PRESET_WORKSPACE_PROJECTION_INVALID")
        activation = snapshot.get("activation")
        if activation is not None and type(activation) is not dict:
            raise ValueError("PAPER_PRESET_WORKSPACE_PROJECTION_INVALID")
        if activation is None:
            activation = {}
        blockers = snapshot.get("blockers")
        if type(blockers) is not list or any(type(code) is not str for code in blockers):
            raise ValueError("PAPER_PRESET_WORKSPACE_PROJECTION_INVALID")
        archive_unavailable = any(
            code in {"PAPER_PRESET_ARCHIVE_API_UNAVAILABLE", "PAPER_PRESET_ARCHIVE_UNAVAILABLE"}
            for code in blockers
        )
        return {
            "schema": snapshot.get("schema", "AQN-PAPER-EXECUTABLE-PRESETS/1"),
            "account_id": snapshot.get("account_id"),
            "configuration_digest": snapshot.get("configuration_digest"),
            "minimum_listing_calendar_months": snapshot.get(
                "minimum_listing_calendar_months",
            ),
            **({"status": "UNAVAILABLE"} if archive_unavailable else {}),
            "versions": versions,
            "active_reference": activation.get("active_reference"),
            "pending_reference": activation.get("pending_reference"),
            "activation": activation or None,
            "qualification": snapshot.get("qualification"),
            "blockers": list(blockers),
            "free_text_is_draft_only": snapshot.get("free_text_is_draft_only") is True,
            "broker_capability": False,
            "live_capability": False,
        }

    def _execute_paper_preset_action(self, action, payload):
        operation = {
            "create_paper_preset": "create",
            "preview_paper_preset_activation": "preview_activation",
            "activate_paper_preset": "activate",
        }[action]
        try:
            return getattr(self._paper_preset_service(), operation)(payload)
        except ModuleNotFoundError as exc:
            if exc.name != "aq_next.paper_presets":
                raise
            raise ValueError("PAPER_PRESET_SERVICE_NOT_BOUND") from exc

    def model_settings(self) -> dict:
        """Return the non-secret model configuration for the product UI."""
        from aq_next.providers.settings import DEFAULT_LLM_SETTINGS

        # Status reads must remain side-effect free for an uninitialized
        # profile.  The settings store creates its profile directory because
        # it is also a write boundary, so use the immutable default here until
        # the profile actually exists.
        if not self.root.exists():
            from aq_next.providers.team_model_config import (
                default_team_model_config,
                team_model_status,
            )

            default_config = asdict(DEFAULT_LLM_SETTINGS)
            team_config = default_team_model_config()
            from aq_next.research.team_capacity import build_team_capacity_diagnostics

            return {
                **default_config,
                "service_preset": None,
                "api_key_set": False,
                "secret_status": "NOT_SET",
                "team_model_config": team_config,
                "team_model_config_saved": False,
                "team_model_status": team_model_status(default_config, team_config),
                "capacity_diagnostics": build_team_capacity_diagnostics(default_config, team_config),
            }
        store = self._model_settings_store
        if store is None:
            from aq_next.providers.settings import LLMSettingsStore

            store = LLMSettingsStore(self.root, profile_lease=self._profile_lease)
        return store.public_config()

    def _hithink_status(self) -> dict:
        """Report the built-in HiThink transport's key state -- never the key.

        ``KEY_NOT_CONFIGURED`` is an honest empty state, not a failure: the
        provider is built in but stays dormant until ``HITHINK_FINANCE_API_KEY``
        is present.
        """
        from aq_next.data.hithink_transport import HithinkTransport

        try:
            report = HithinkTransport.from_environment(
                clock=lambda: datetime.now(timezone.utc)
            ).status()
        except Exception as exc:  # noqa: BLE001 - surfaced as an explicit gap
            self._recovery_errors.append("HITHINK_TRANSPORT_UNAVAILABLE: " + type(exc).__name__)
            return {"status": "UNAVAILABLE", "key_configured": None}
        return {
            "status": "KEY_CONFIGURED" if report["key_configured"] else "KEY_NOT_CONFIGURED",
            "auth_env": report["auth_env"],
            "base_url": report["base_url"],
            "key_configured": report["key_configured"],
            "key_ref": report["key_ref"],
            # Built in, but a parsed response still grants no execution authority.
            "paper_data_eligible": report["paper_data_eligible"],
        }

    def data_sources(self) -> list[dict]:
        """Return configured data sources without credentials."""
        from aq_next.data.source_settings import DataSourceSettings
        from aq_next.data.pingan_skill_client import PingAnSkillClient
        settings = DataSourceSettings(self.root, profile_lease=self._profile_lease)
        rows = settings.list()
        for row in rows:
            if row["provider_id"] == "PINGAN_SKILL":
                row.pop("pingan_daily_quota", None)
                row["quota_summary"] = PingAnSkillClient(source_settings=settings).quota_summary()
        return rows

    def data_source_priority(self) -> dict:
        from aq_next.data.source_settings import DataSourceSettings
        return DataSourceSettings(self.root, profile_lease=self._profile_lease).public_status()

    def _save_data_source_priority(self, payload) -> dict:
        from aq_next.data.source_settings import DataSourceSettings
        if type(payload) is not dict or "minute_source_order" not in payload:
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        extra = set(payload) - {"minute_source_order", "command_key"}
        if extra:
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        settings = DataSourceSettings(self.root, profile_lease=self._profile_lease)
        settings.save_minute_source_order(payload["minute_source_order"])
        return {"status": "SAVED", **settings.public_status()}

    @staticmethod
    def _command_key(payload, code: str) -> str:
        if type(payload) is not dict or not isinstance(payload.get("command_key"), str):
            raise ValueError(code)
        key = payload["command_key"].strip()
        if not key or len(key) > 256:
            raise ValueError(code)
        return key

    def _model_account_binding(self, payload):
        """Report whether the saved model connection can drive this account.

        Saving a connection is not the same as rebinding the account: the
        Paper configuration records the model id and endpoint it was
        assembled with, and start() refuses the pair when they disagree
        (``PAPER_MODEL_ROUTE_NOT_READY``).  Nothing used to check that at save
        time, so the product let a user store a connection it would later
        reject -- including a cloud endpoint that can never auto-run under the
        personal research policy.  This read-only verdict lets the UI say so
        immediately instead of at the next start.
        """
        if type(payload) is not dict or set(payload) - {"command_key"}:
            raise ValueError("MODEL_ACCOUNT_BINDING_REQUEST_INVALID")
        if payload:
            self._command_key(payload, "MODEL_ACCOUNT_BINDING_REQUEST_INVALID")
        if not self.root.exists():
            # Nothing is assembled yet; the verdict is about what a save would
            # fix in place, so report the connection alone.
            return model_account_binding_verdict(self.model_settings(), None)
        from aq_next.paper_account_config import (
            PaperAccountConfigError, inspect_account_configuration,
        )

        try:
            inspected = inspect_account_configuration(self.root)
        except (PaperAccountConfigError, OSError) as exc:
            return {
                **model_account_binding_verdict(self.model_settings(), None),
                "status": "UNVERIFIED", "code": getattr(exc, "code", None),
            }
        return model_account_binding_verdict(
            self.model_settings(), inspected.get("configuration"),
            status=inspected.get("status"),
        )

    def _save_model_settings(self, payload):
        self._command_key(payload, "MODEL_SETTINGS_REQUEST_INVALID")
        config = payload.get("config")
        if type(config) is not dict:
            raise ValueError("MODEL_SETTINGS_REQUEST_INVALID")
        if set(config) & {"budget_max_calls", "budget_total_units", "budget_max_request_units"}:
            raise ValueError("MODEL_BUDGET_SETTINGS_REMOVED")
        allowed = {
            "provider_type", "display_name", "deep_model", "quick_model", "base_url",
            "protocol", "deployment", "api_key_ref", "reasoning_effort", "timeout",
            "max_retries", "max_output_tokens", "max_input_bytes", "enabled", "api_key",
            "compatibility_profile", "clear_api_key", "team_model_config",
            "capacity_context_tokens", "capacity_context_source",
            "capacity_context_source_ref", "capacity_context_observed_at",
            "capacity_context_model_id", "service_preset",
        }
        if set(config) - allowed:
            raise ValueError("MODEL_SETTINGS_REQUEST_INVALID")
        if "team_model_config" in config:
            from aq_next.providers.team_model_config import (
                TeamModelConfigError,
                normalize_team_model_config,
            )

            config = dict(config)
            try:
                # The team payload is public configuration only. Normalize it
                # before it reaches the settings store so unknown or secret
                # fields fail at this command boundary with the usual request
                # error, while the store remains the persistence owner.
                config["team_model_config"] = normalize_team_model_config(
                    config["team_model_config"]
                )
            except TeamModelConfigError as exc:
                raise ValueError("MODEL_SETTINGS_REQUEST_INVALID") from exc
        from aq_next.providers.settings import LLMSettingsStore

        store = self._model_settings_store
        if store is None:
            store = LLMSettingsStore(self.root, profile_lease=self._profile_lease)
        # Validate the effective endpoint before persisting it, so an endpoint
        # the model loader would refuse is rejected here with its own code
        # instead of surfacing later as an unexplained failure to open Paper.
        from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint

        model_config = {
            name: value for name, value in config.items()
            if name not in {"team_model_config", "service_preset"}
        }
        if model_config:
            effective = store.merged_config(model_config)
            if effective.provider_type == "offline-demo":
                # Offline demo settings are editable (for example, to verify token
                # limits) but do not name a model endpoint.  The settings UI sends
                # the explicit OFFLINE deployment; validating it as a user endpoint
                # made every save from the default profile fail before persistence.
                # Keep this data-only path non-executable and credential-free.
                if (
                    effective.deployment != "OFFLINE"
                    or effective.enabled
                    or config.get("api_key") not in (None, "")
                ):
                    raise ConfiguredModelError("OFFLINE_DEMO_CONFIGURATION_NOT_ALLOWED")
                # LLMSettingsStore intentionally retains a blank key when the
                # connection identity is unchanged.  Refuse an OFFLINE save that
                # would therefore keep a credential bound to the demo provider;
                # changing from another provider already clears it in save().
                current, current_key = store.connection_settings()
                from aq_next.providers.openai_compatible import provider_connection_identity

                if (
                    current_key
                    and provider_connection_identity(current) == provider_connection_identity(effective)
                    and config.get("clear_api_key") is not True
                ):
                    raise ConfiguredModelError("OFFLINE_DEMO_CREDENTIAL_MUST_BE_CLEARED")
            else:
                validate_user_endpoint(effective)
        return {"status": "SAVED", "config": store.save(config)}

    def _save_data_source(self, payload):
        self._command_key(payload, "DATA_SOURCE_REQUEST_INVALID")
        from aq_next.data.source_settings import DataSourceSettings
        record = DataSourceSettings(
            self.root, profile_lease=self._profile_lease,
        ).save(payload)
        return {"status": "SAVED", "provider": record, "data_sources": self.data_sources()}

    def _test_data_source(self, payload):
        self._command_key(payload, "DATA_SOURCE_REQUEST_INVALID")
        if set(payload) != {"provider_id", "command_key"}:
            raise ValueError("DATA_SOURCE_REQUEST_INVALID")
        from aq_next.data.source_settings import DataSourceSettings
        provider_id = payload["provider_id"]
        account_id = None
        if provider_id == "TICKFLOW":
            account_id = self._verified_data_source_account_id()
            if account_id is None:
                return {
                    "status": "ACCOUNT_NOT_INITIALIZED",
                    "message": "当前 Paper 账户身份未确认；没有发送行情请求。",
                    "quotes": [], "paper_data_eligible": False,
                    "execution_authority": False,
                }
        store = DataSourceSettings(
            self.root, profile_lease=self._profile_lease,
        )
        if provider_id == "TICKFLOW":
            return store.test(provider_id, account_id=account_id)
        return store.test(provider_id)

    def _tickflow_free_daily_quotes(self, payload):
        if type(payload) is not dict or payload:
            raise ValueError("TICKFLOW_DAILY_REQUEST_INVALID")
        if getattr(self, "validation_session", None) is not None:
            return {
                "status": "VALIDATION_EXTERNAL_REQUEST_DISABLED",
                "source": "TICKFLOW_FREE_DAILY",
                "quotes": [], "row_count": 0,
                "model_input_authorized": False,
                "paper_data_eligible": False, "execution_authority": False,
                "matching_authority": False,
            }
        from aq_next.data.tickflow_daily import query_tickflow_free_daily

        return query_tickflow_free_daily()

    def _verified_data_source_account_id(self):
        """Bind a one-shot quote check to this owned, initialized Paper profile."""
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.paper_account import inspect_account_identity

        lease = self._profile_lease
        if self.validation_session is not None or type(lease) is not ProfileLease:
            return None
        try:
            with lease.operation():
                lease.assert_owner()
                identity = inspect_account_identity(self.root)
                account = identity.get("account") if type(identity) is dict else None
                account_id = account.get("account_id") if type(account) is dict else None
                if (type(identity) is not dict or identity.get("status") != "COMPLETE"
                        or not isinstance(account_id, str) or not account_id.strip()):
                    return None
                application = self.application
                if application is not None:
                    from aq_next.paper_application import require_issued_paper_application
                    issued = require_issued_paper_application(application)
                    if (getattr(issued, "_profile_lease", None) is not lease
                            or getattr(getattr(issued, "spec", None), "account_id", None) != account_id):
                        return None
                return account_id
        except Exception:
            return None

    def _open_tickflow_registration(self, payload):
        self._command_key(payload, "DATA_SOURCE_REQUEST_INVALID")
        if type(payload) is not dict or set(payload) != {"command_key"}:
            raise ValueError("DATA_SOURCE_REQUEST_INVALID")
        if self.validation_session is not None:
            return {"status": "OPEN_FAILED", "registration_url": "https://tickflow.org/auth/register/"}
        from aq_next.data.tickflow_quotes import TICKFLOW_REGISTRATION_URL
        import webbrowser

        try:
            opened = webbrowser.open(TICKFLOW_REGISTRATION_URL, new=2, autoraise=True)
        except Exception:
            opened = False
        return {
            "status": "OPENED" if opened else "OPEN_FAILED",
            "registration_url": TICKFLOW_REGISTRATION_URL,
        }

    def _test_model_settings(self, payload, *, inference: bool = False):
        command_key = self._command_key(payload, "MODEL_TEST_REQUEST_INVALID")
        expected = {"command_key", "model"}
        if not inference and isinstance(payload, dict) and "service_id" in payload:
            expected.add("service_id")
        if type(payload) is not dict or set(payload) != expected:
            raise ValueError("MODEL_TEST_REQUEST_INVALID")
        service_id = payload.get("service_id", "default")
        if type(service_id) is not str or not service_id or len(service_id) > 128:
            raise ValueError("MODEL_TEST_REQUEST_INVALID")
        from aq_next.providers.settings import LLMSettingsStore

        store = self._model_settings_store
        if store is None:
            store = LLMSettingsStore(self.root, profile_lease=self._profile_lease)
        config, api_key = store.connection_settings() if service_id == "default" else store.named_chat_service(service_id)
        selected_model = str(payload["model"] or config.quick_model).strip()
        if selected_model not in {config.quick_model, config.deep_model}:
            raise ValueError("MODEL_CONFIGURATION_SAVE_REQUIRED")
        if config.provider_type == "offline-demo":
            if inference:
                raise ValueError("OFFLINE_DEMO_PROVIDER")
            return {"status": "OFFLINE_DEMO_PROVIDER", "model": selected_model, "message": "当前使用离线演示 Provider，不是真实模型"}
        from aq_next.providers.configured_model import (
            ConfiguredModelError, run_configured_inference_test, validate_user_endpoint,
        )
        from aq_next.providers.budgeted import BudgetedProviderError
        from aq_next.providers.openai_compatible import OpenAICompatibleProvider, ProviderRequestError

        try:
            validate_user_endpoint(config)
            provider = OpenAICompatibleProvider(config, api_key)
            if inference:
                if not config.enabled:
                    raise ValueError("MODEL_NOT_ENABLED")
                content = run_configured_inference_test(
                    self.root, profile_lease=self._profile_lease,
                    config=config, api_key=api_key,
                    request_id=f"settings-inference:{command_key}", model=selected_model,
                )
                return {"status": "INFERENCE_COMPLETED", "protocol": config.protocol, "model": selected_model, "content": content[:2000]}
            from datetime import datetime, timezone
            from aq_next.providers.chat_connection_snapshot import check_key, record_check

            started_at = datetime.now(timezone.utc).isoformat()
            detail = {}
            result = provider.test_connection(model=selected_model, observe_model=detail.update)
            record_check(store, check_key(service_id, config, api_key, selected_model), result.status, detail, started_at)
            from aq_next.providers.openai_compatible import reasoning_effort_status

            return {"status": result.status.value, "model": result.model, "message": result.message,
                    "latency_ms": result.latency_ms, "reasoning_effort_status": reasoning_effort_status(detail),
                    **{key: detail[key] for key in ("supported_reasoning_efforts", "reasoning_control",
                       "reasoning_effort_source", "context_window", "context_source", "input_token_limit",
                       "loaded_context_tokens") if detail.get(key) is not None}}
        except (ValueError, ProviderRequestError, ConfiguredModelError, BudgetedProviderError) as exc:
            code = getattr(exc, "code", None) or getattr(getattr(exc, "status", None), "value", None) or str(exc)
            raise ValueError(code) from exc

    def account_comparison_chat(self, payload, *, comparison_loader, selection_binding_digest,
                                comparison_guard, context_guard=None):
        """Discuss only current, owner-projected account snapshots.

        The loader is supplied by the local account HTTP owner, never by the
        browser. Model work runs outside profile operations and application
        locks; the original identity and optional bootstrap fence are checked
        again before any response is committed or shown.
        """
        if (type(payload) is not dict
                or set(payload) != {"command_key", "message", "account_ids"}
                or type(payload.get("command_key")) is not str
                or not payload["command_key"].strip()
                or len(payload["command_key"]) > 128
                or type(payload.get("message")) is not str
                or not payload["message"].strip()
                or len(payload["message"]) > 2000
                or type(payload.get("account_ids")) is not list
                or not 2 <= len(payload["account_ids"]) <= 8
                or any(type(value) is not str or not 1 <= len(value) <= 256
                       or not value.strip() for value in payload["account_ids"])
                or len(set(payload["account_ids"])) != len(payload["account_ids"])
                or not callable(comparison_loader) or not callable(comparison_guard)
                or type(selection_binding_digest) is not str
                or re.fullmatch(r"[0-9a-f]{64}", selection_binding_digest) is None
                or (context_guard is not None and not callable(context_guard))):
            raise ValueError("ACCOUNT_COMPARISON_CHAT_REQUEST_INVALID")

        def unavailable(reason):
            return {
                "schema": "AQN-ACCOUNT-COMPARISON-CHAT/1",
                "command_key": payload["command_key"],
                "account_ids": list(payload["account_ids"]),
                "outcome_status": "blocked", "reply": "",
                "limitations": [reason], "execution_authority": False,
            }

        from aq_next.paper_application import PaperApplicationError, require_issued_paper_application
        from aq_next.paper_account_config import inspect_account_configuration
        from aq_next.research.account_comparison_chat import run_account_comparison_chat

        lease = self._profile_lease
        with lease.operation():
            try:
                application = require_issued_paper_application(self.application)
            except PaperApplicationError:
                return unavailable("PAPER_ACCOUNT_NOT_BOUND")
            if (getattr(application, "_profile_lease", None) is not lease
                    or getattr(application, "_closed", True)
                    or getattr(application, "_closing", True)):
                return unavailable("ACCOUNT_COMPARISON_OWNER_UNAVAILABLE")
            spec = application.spec
            account_id = getattr(spec, "account_id", None)
            configuration_digest = getattr(spec, "account_configuration_digest", None)
            if (type(account_id) is not str or not account_id
                    or type(configuration_digest) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", configuration_digest) is None
                    or getattr(application, "_account_configuration_digest", None) != configuration_digest):
                return unavailable("ACCOUNT_COMPARISON_OWNER_UNAVAILABLE")
            lifecycle = lease.observe_lifecycle()
            runtime = application._runtime
        model_binding = {}

        def current():
            # Reacquire only long enough to revalidate. Never retain this
            # operation while collecting another host or waiting for a model.
            comparison_guard()
            if context_guard is not None:
                context_guard()
            with lease.operation():
                lease.revalidate_lifecycle(lifecycle)
                current_spec = application.spec
                if (self.application is not application
                        or require_issued_paper_application(application) is not application
                        or getattr(application, "_profile_lease", None) is not lease
                        or getattr(application, "_runtime", None) is not runtime
                        or getattr(application, "_closed", True)
                        or getattr(application, "_closing", True)
                        or getattr(current_spec, "account_id", None) != account_id
                        or getattr(current_spec, "account_configuration_digest", None) != configuration_digest
                        or getattr(application, "_account_configuration_digest", None) != configuration_digest):
                    raise ValueError("ACCOUNT_COMPARISON_OWNER_CHANGED")
                if (model_binding.get("ready") is True
                        and (getattr(current_spec, "model_ready", False) is not True
                             or getattr(current_spec, "model_name", None) != model_binding["model_name"]
                             or application.strategy_model_client is not model_binding["client"])):
                    raise ValueError("ACCOUNT_COMPARISON_MODEL_BINDING_CHANGED")
                configuration = inspect_account_configuration(self.root)
                body = configuration.get("configuration") if type(configuration) is dict else None
                if (type(configuration) is not dict or configuration.get("status") != "CONFIGURED"
                        or type(body) is not dict
                        or body.get("account_id") != account_id
                        or body.get("digest") != configuration_digest):
                    raise ValueError("ACCOUNT_COMPARISON_CONFIGURATION_CHANGED")

        current()
        client, ready, model_name, reason = self._strategy_model_capability()
        model_binding.update(ready=ready, client=client, model_name=model_name)
        current()
        return run_account_comparison_chat(
            store=self.strategy_store, command_key=payload["command_key"],
            message=payload["message"], account_ids=payload["account_ids"],
            comparison_loader=comparison_loader, owner_account_id=account_id,
            configuration_digest=configuration_digest,
            selection_binding_digest=selection_binding_digest, model_client=client,
            model_ready=ready, model_name=model_name, model_reason=reason,
            context_guard=current,
        )

    def _strategy_chat(self, payload):
        required = {"command_key", "channel", "message"}
        if type(payload) is not dict or set(payload) != required:
            raise ValueError("STRATEGY_CHAT_REQUEST_INVALID")
        client, ready, model_name, reason = self._strategy_model_capability(user_advisory=True)
        with self._strategy_chat_model_dispatch(client):
            return self.strategy_store.chat(
                command_key=payload["command_key"],
                channel=payload["channel"],
                message=payload["message"],
                model_client=client,
                model_ready=ready,
                model_name=model_name,
                model_reason=reason,
                context=self._strategy_context(),
            )

    def _paper_role_ask_with_client(
        self, payload, *, client, ready: bool, model_name, reason, guard, request_scope,
    ):
        from aq_next.strategy_workspace import (
            PAPER_ROLE_CHAT_RESPONSE_CONTRACT,
            validate_paper_role_chat_request,
        )

        request = validate_paper_role_chat_request(payload)
        if not callable(guard):
            raise ValueError("PAPER_ROLE_CHAT_BINDING_UNAVAILABLE")
        return self.strategy_store.chat(
            command_key=request["command_key"],
            channel="paper-role:" + request["role_id"],
            message=request["message"],
            model_client=client,
            model_ready=ready,
            model_name=model_name,
            model_reason=reason,
            context={},
            response_contract=PAPER_ROLE_CHAT_RESPONSE_CONTRACT,
            request_scope={"role_id": request["role_id"], **dict(request_scope)},
            paper_role_guard=guard,
        )

    def _paper_role_ask(self, payload):
        validate_paper_role_chat_request(payload)
        return {
            "status": "NOT_READY",
            "user_message": None,
            "assistant_message": None,
            "reason": "PAPER_ROLE_CHAT_PINNED_LOCAL_BINDING_REQUIRED",
        }

    def _home_thread_account(self):
        # The lease selected by the host, never the browser, determines the owner.
        if self.application is not None:
            account_id = getattr(self.application.spec, "account_id", None)
        else:
            from aq_next.paper_account import inspect_account_identity

            identity = inspect_account_identity(self.root)
            account = identity.get("account") if identity.get("status") == "COMPLETE" else None
            account_id = account.get("account_id") if isinstance(account, dict) else None
        if not isinstance(account_id, str) or not account_id.strip():
            raise ValueError("HOME_CHAT_ACCOUNT_UNAVAILABLE")
        return account_id

    def _home_threads(self, action, payload):
        allowed = {
            "home_thread_create": {"title", "instrument_id"},
            "home_thread_list": {"include_roles"},
            "home_thread_open": {"thread_id", "limit", "cursor"},
        }[action]
        if type(payload) is not dict or set(payload) - (allowed | {"scope"}) or (
            action == "home_thread_open" and "thread_id" not in payload
        ):
            raise ValueError("HOME_THREAD_REQUEST_INVALID")
        payload = payload.copy()
        scope = payload.pop("scope", None)
        account_id = self._home_history_account(scope)
        if action == "home_thread_create":
            return {"status": "CREATED",
                    "thread": self.strategy_store.create_home_thread(account_id=account_id, **payload)}
        if action == "home_thread_list":
            include_roles = payload.get("include_roles", False)
            if type(include_roles) is not bool:
                raise ValueError("HOME_THREAD_REQUEST_INVALID")
            threads = self.strategy_store.list_home_threads(account_id=account_id)
            result = {"status": "READY", "items": threads if include_roles else [
                row for row in threads if not row["thread_id"].startswith("role:")
            ]}
            if scope == "sandbox":
                result["wechat_thread_id"] = self.personal_weixin.conversation_thread(account_id.removeprefix("sandbox:"))
            return result
        result = self.strategy_store.open_home_thread(account_id=account_id, **payload)
        if scope == "sandbox":
            from aq_next.local_sandbox_paper import chat_projection

            thread = payload["thread_id"]
            wx = self.personal_weixin.pending_for_thread(thread, account_id.removeprefix("sandbox:"))
            if wx is not None:
                result["thread"]["source"] = "personal_weixin"
            if not payload.get("cursor"):
                with chat_projection():
                    projection = self._sandbox_dispatch_projection(result["items"], self._local_sandbox_store(), weixin_pending=wx)
                result["thread"]["pending_confirmations"] = projection["pending_confirmations"]
            for row in result["items"]:
                evidence_key = "weixin_message" if row["sender_type"] == "USER" else "weixin_reply"
                if evidence_key in row["evidence"]:
                    row["content"] = row["evidence"][evidence_key]
        return {"status": "READY", **result}

    def _home_memory(self, action, payload):
        fields = {
            "home_thread_memory_read": ({"thread_id"}, {"limit"}),
            "home_thread_summary_save": ({"thread_id", "through_message_id", "summary"}, {"expected_revision"}),
            "home_thread_summary_delete": ({"thread_id", "expected_revision"}, set()),
            "home_account_preferences_read": (set(), set()),
            "home_account_preference_save": ({"key", "value"}, set()),
            "home_account_preference_delete": ({"key"}, set()),
        }
        required, optional = fields[action]
        if type(payload) is not dict or not required <= payload.keys() <= required | optional | {"scope"}:
            raise ValueError("HOME_MEMORY_REQUEST_INVALID")
        store = self.strategy_store
        payload = payload.copy()
        bound = {"account_id": self._home_history_account(payload.pop("scope", None)), **payload}
        if action == "home_thread_memory_read":
            result = store.read_home_thread_memory(**bound)
            return {**result, "items": [{key: row[key] for key in (
                "message_id", "sender_type", "content", "created_at",
            )} for row in result["items"]]}
        if action == "home_thread_summary_save":
            return {"summary": store.save_home_thread_summary(**bound)}
        if action == "home_thread_summary_delete":
            return {"deleted": store.delete_home_thread_summary(**bound)}
        if action == "home_account_preferences_read":
            return {"items": store.list_account_preferences(**bound)}
        if action == "home_account_preference_save":
            return {"preference": store.save_account_preference(**bound)}
        return {"deleted": store.delete_account_preference(**bound)}

    def _home_history_account(self, scope):
        if scope is None:
            return self._home_thread_account()
        if scope == "sandbox":
            return self._sandbox_thread_account(self._local_sandbox_store())
        raise ValueError("HOME_THREAD_SCOPE_INVALID")

    def _home_research_chat(self, payload):
        from aq_next.home_conversation import internal_command_key, stable_blocker
        from aq_next.persistence.document_library import DocumentLibrary
        from aq_next.persistence.path_guard import assert_sqlite_owned_paths
        from aq_next.providers.personal_home_chat import chat
        from aq_next.providers.settings import LLMSettingsStore
        from aq_next.research.context_bundle import (
            AccountReferences, RecentTurn, RuntimeFacts, SavedPreference, ThreadInput,
            ThreadSummary, VerifiedObservation, build_chat_context,
        )

        required = {"thread_id", "research_role", "command_key", "message", "model", "reasoning_effort", "context_scope"}
        optional = {"service_id", "connection_id", "context_tokens", "document_ids", "document_query"}
        if type(payload) is not dict or not required <= payload.keys() <= required | optional:
            raise ValueError("HOME_RESEARCH_REQUEST_INVALID")
        ids, query = payload.get("document_ids", []), payload.get("document_query")
        role = payload["research_role"]
        if (type(role) is not str or type(ids) is not list or len(ids) > 5
                or any(type(item) is not str or re.fullmatch(r"[a-f0-9]{32}", item) is None for item in ids)
                or len(set(ids)) != len(ids)
                or (bool(ids) != (type(query) is str and 1 <= len(query.strip()) <= 160))
                or (not ids and query is not None)):
            raise ValueError("HOME_RESEARCH_REQUEST_INVALID")

        account = self._home_thread_account()
        thread_id = payload["thread_id"]
        conversation = self.strategy_store
        conversation.require_home_thread(account_id=account, thread_id=thread_id)
        command = internal_command_key(payload["command_key"])
        route_used = None
        reference_locations = []

        def exchange(route, question, recent, options):
            nonlocal route_used, reference_locations
            memory = conversation.read_home_thread_memory(account_id=account, thread_id=thread_id) if recent else {}
            summary = memory.get("summary")
            turns = tuple(
                RecentTurn(row["message_id"], "user" if row["sender_type"] == "USER" else "assistant", row["content"])
                for row in memory.get("items", []) if row["channel"] == "room" and row["sender_type"] in {"USER", "AGENT"}
            )
            thread = ThreadInput(account, thread_id, turns, (
                ThreadSummary(summary["through_message_id"], summary["summary"]) if summary is not None else None
            ))
            preferences = []
            for preference in conversation.list_account_preferences(account_id=account):
                if preference["key"] == "answer_style":
                    preferences.append(SavedPreference(account, "response_length", preference["value"]))
                elif preference["key"] == "focus_dimensions":
                    preferences.append(SavedPreference(account, "research_focus", ", ".join(preference["value"])))

            ledger = self._home_account_context()["ledger"] if self.application is not None else None
            facts = RuntimeFacts(account, ledger=VerifiedObservation(
                "paper-ledger-read", datetime.now(timezone.utc).isoformat(timespec="seconds"), ledger,
            ) if ledger and ledger["status"] == "RECORDED" else None)
            hits = ()
            if ids:
                database = self.root / "research-documents.sqlite3"
                if assert_sqlite_owned_paths(database, allow_missing=True) is not None:
                    hits = tuple(DocumentLibrary(database, account_id=account).search(query, document_ids=tuple(ids)))
            context = build_chat_context(
                account_id=account, thread=thread, question=question, role=role, model_scope="local",
                preferences=tuple(preferences), runtime=facts, references=AccountReferences(account, hits),
            )
            references = context.payload["untrusted_context"]["references"]
            reference_locations = [{key: value for key, value in item.items() if key != "snippet"} for item in references]
            role_route = f"research:{role}:{route}"
            prior = conversation.claim_personal_home_thread(
                thread_id=thread_id, account_id=account, command=command, message=question, route=role_route,
                request_options={**options, "document_ids": ids, "document_query": query},
            )
            if prior is None:
                route_used = role_route
            return prior, context.messages()

        store = self._model_settings_store or LLMSettingsStore(self.root, profile_lease=self._profile_lease)
        try:
            result = chat(
                self.root, profile_lease=self._profile_lease, store=store, local_research_exchange=exchange,
                payload={name: value for name, value in payload.items()
                         if name not in {"thread_id", "research_role", "document_ids", "document_query"}},
            )
            if route_used is not None:
                result = {**result, "research_role": role, "references": reference_locations}
                conversation.complete_personal_home_thread(
                    thread_id=thread_id, account_id=account, command=command, route=route_used, result=result,
                )
            return {**result, "thread_id": thread_id}
        except (ValueError, OSError, sqlite3.Error) as exc:
            if route_used is not None:
                conversation.fail_personal_home_thread(command, stable_blocker(str(exc)))
            raise

    def _record_home_paper_action(self, parsed, command_key, message, account_id, *, thread=None):
        from aq_next.execution.paper_default_policy import instrument_key
        from aq_next.home_conversation import (
            build_preview_proposal,
            internal_command_key,
            proposal_command_key,
        )

        command = internal_command_key(command_key)
        blockers = list(parsed.blockers)
        proposal = None
        reply = parsed.reply or "请补充完整的委托信息。"
        spec = getattr(self.application, "spec", None)
        if parsed.operation is not None and parsed.fields is not None:
            ledger = getattr(getattr(self.application, "_runtime", None), "_ledger", None)
            snapshot = ledger.snapshot() if callable(getattr(ledger, "snapshot", None)) else {}
            snapshot = snapshot if type(snapshot) is dict else {}
            version = snapshot.get("version")
            instrument = parsed.fields.get("instrument_id")
            in_scope = not instrument or any(
                instrument_key(symbol) == instrument_key(instrument)
                for symbol in getattr(spec, "symbols", ())
            )
            thread_instrument = thread["instrument_id"] if thread is not None else None
            if thread_instrument and instrument and instrument_key(thread_instrument) != instrument_key(instrument):
                blockers = ["HOME_THREAD_INSTRUMENT_MISMATCH"]
                reply = "委托标的和该对话绑定的标的不一致。请到对应标的的对话明确重发。"
            elif not account_id or getattr(spec, "account_id", None) != account_id:
                blockers = ["PAPER_ACCOUNT_NOT_BOUND"]
                reply = "当前模拟账户尚未就绪。请先完成账户设置，再发送委托。"
            elif snapshot.get("account_id") != account_id or type(version) is not int or version < 0:
                blockers = ["PAPER_LEDGER_STATE_UNAVAILABLE"]
                reply = "当前模拟账户与账本版本无法核对。请刷新账户状态后重试。"
            elif parsed.operation != "CANCEL" and snapshot.get("hard_lock"):
                blockers = ["MANUAL_ORDER_PREVIEW_NOT_READY"]
                reply = "模拟账户处于紧急停止锁定，无法预览此委托。请查看工作台运行状态。"
            elif parsed.operation != "CANCEL" and snapshot.get("new_enabled") is False:
                blockers = ["PAPER_APPLICATION_PAUSED"]
                reply = "当前模拟账户已暂停新增委托。请查看工作台运行状态。"
            elif not in_scope:
                blockers = ["ORDER_INSTRUMENT_NOT_IN_PAPER_POOL"]
                reply = "该证券不在当前模拟账户的股票池中。请先维护账户股票池，再发送委托。"
            else:
                proposal = build_preview_proposal(
                    parsed=parsed, command_key=proposal_command_key(command_key),
                    account_id=account_id, ledger_version=version,
                )
        response = {"reply": reply, "action_proposal": proposal, "blockers": blockers}
        if account_id is None or (thread is None and getattr(spec, "account_id", None) != account_id):
            return response
        saved = self.strategy_store.record_home_turn(
            command_key=command, message=message, response=response, account_id=account_id,
            thread_id=thread["thread_id"] if thread is not None else None,
        )
        # An idempotent retry may read a previously saved draft after the account pauses.
        return response if proposal is None and saved["action_proposal"] is not None else saved

    def home_paper_action(self, *, parsed, message, command_key, account_id, configuration_digest=None):
        """Wrap a deterministic home receipt for alternate composer recipients."""

        if account_id is not None and (
            type(account_id) is not str or not account_id.strip() or len(account_id) > 256
        ):
            raise ValueError("HOME_CHAT_ACCOUNT_INVALID")
        if not parsed.action_intent:
            raise ValueError("HOME_ORDER_PARSE_REQUIRED")
        spec = getattr(self.application, "spec", None)
        if configuration_digest is not None and spec is not None and (
            getattr(spec, "account_configuration_digest", None) != configuration_digest
        ):
            raise ValueError("PAPER_TEAM_NOTE_SCOPE_INVALID")
        return {"command_key": command_key, "paper_action": self._record_home_paper_action(
            parsed, command_key, message, account_id,
        )}

    def _home_personal_thread_chat(self, payload, store, *, control_reply, sandbox_enabled: bool = False):
        from aq_next.home_conversation import internal_command_key, parse_home_chat_action, stable_blocker
        from aq_next.providers.personal_home_chat import chat

        payload = payload.copy()
        thread_id = payload.pop("thread_id")
        account = self._home_thread_account()
        hinted_account = payload.pop("paper_account_id", None)
        if hinted_account is not None and hinted_account != account:
            raise ValueError("HOME_CHAT_RESULT_ACCOUNT_MISMATCH")
        thread = self.strategy_store.require_home_thread(account_id=account, thread_id=thread_id)
        message = payload.get("message")
        if not isinstance(message, str) or not 1 <= len(message) <= 2_000:
            raise ValueError("PERSONAL_CHAT_REQUEST_INVALID")
        parsed = parse_home_chat_action(message)
        command = internal_command_key(payload.get("command_key"))
        if control_reply is not None:
            response = self.strategy_store.record_home_turn(
                command_key=command, message=message, response=control_reply,
                account_id=account, thread_id=thread_id,
            )
            return {"command_key": payload["command_key"], "paper_action": response}
        if parsed.action_intent and not sandbox_enabled:
            response = self._record_home_paper_action(
                parsed, payload["command_key"], message, account, thread=thread,
            )
            return {"command_key": payload["command_key"], "paper_action": response}

        route_used = None
        def begin(route, prompt, recent, request_options):
            nonlocal route_used
            prior = self.strategy_store.claim_personal_home_thread(
                thread_id=thread_id, account_id=account, command=command, message=prompt,
                route=route, request_options=request_options,
            )
            if prior is not None:
                return prior, []
            route_used = route
            context = self.strategy_store.home_thread_context(
                account_id=account, thread_id=thread_id, channel="room", history_route=route,
            ) if recent else []
            return None, context

        try:
            result = chat(self.root, profile_lease=self._profile_lease, store=store, payload=payload, thread_exchange=begin)
            if route_used is not None:
                self.strategy_store.complete_personal_home_thread(
                    thread_id=thread_id, account_id=account, command=command, route=route_used, result=result,
                )
            return {**result, "thread_id": thread_id}
        except (ValueError, OSError, sqlite3.Error) as exc:
            if route_used is not None:
                self.strategy_store.fail_personal_home_thread(command, stable_blocker(str(exc)))
            raise

    def _home_chat(self, payload):
        from aq_next.home_conversation import (
            OPTIMIZATION_RESPONSE_CONTRACT,
            RISK_RESPONSE_CONTRACT,
            backtest_symbols_from_account_symbols,
            is_optimization_recommendation_followup,
            is_risk_recommendation_followup,
            parse_home_optimization_model_response,
            parse_home_risk_model_response,
            stable_blocker,
            validate_home_chat_request,
            wants_strategy_feedback,
            wants_optimization_recommendation,
            wants_risk_recommendation,
        )

        request = validate_home_chat_request(payload)
        command = request.command
        message = request.message
        parsed = request.parsed
        has_mcp_source_ids = request.has_mcp_source_ids
        has_plugin_source_ids = request.has_plugin_source_ids
        source_ids = request.source_ids
        plugin_source_ids = request.plugin_source_ids
        application_account_id = getattr(getattr(self.application, "spec", None), "account_id", None)
        home_account_id = (
            application_account_id
            if isinstance(application_account_id, str) and application_account_id.strip()
            else None
        )
        thread_id = request.thread_id
        thread = None
        if thread_id is not None:
            home_account_id = self._home_thread_account()
            thread = self.strategy_store.require_home_thread(account_id=home_account_id, thread_id=thread_id)
        if parsed.action_intent:
            return self._record_home_paper_action(
                parsed, payload["command_key"], message, home_account_id, thread=thread,
            )

        home_source_references = None
        home_source_context = None
        home_plugin_source_references = None
        home_plugin_source_context = None
        if has_mcp_source_ids:
            from aq_next.research.home_sources import load_home_mcp_sources

            loaded_sources = load_home_mcp_sources(
                self.root, self._profile_lease, source_ids,
            )
            if loaded_sources is None:
                raise ValueError("HOME_CHAT_MCP_SOURCES_INVALID")
            home_source_references, home_source_context = loaded_sources
        if has_plugin_source_ids:
            from aq_next.research.home_sources import load_home_plugin_sources

            loaded_plugin_sources = load_home_plugin_sources(
                self.root, self._profile_lease, plugin_source_ids,
            )
            if loaded_plugin_sources is None:
                raise ValueError("HOME_CHAT_PLUGIN_SOURCES_INVALID")
            home_plugin_source_references, home_plugin_source_context = loaded_plugin_sources
        if home_source_context is not None and home_plugin_source_context is not None:
            from aq_next.research.home_sources import fit_home_source_context_budget

            (
                (home_source_references, home_source_context),
                (home_plugin_source_references, home_plugin_source_context),
            ) = fit_home_source_context_budget(
                (home_source_references, home_source_context),
                (home_plugin_source_references, home_plugin_source_context),
            )

        include_account = request.context_mode != "message_only"
        history_limit = request.history_limit if request.history_limit is not None else 8
        client, ready, model_name, reason = self._strategy_model_capability(user_advisory=True)
        history_route = None
        if thread_id is not None and client is not None and model_name:
            parts = [getattr(client, field, None) for field in ("provider_id", "endpoint_identity", "protocol")]
            if all(isinstance(part, str) and part for part in parts):
                history_route = "account:" + digest([*parts, model_name])
        strategy_feedback_requested = include_account and wants_strategy_feedback(message)
        config7_personal_research = (
            getattr(getattr(self.application, "spec", None), "account_configuration_schema", None)
            == "AQN-PAPER-ACCOUNT-CONFIG/7"
        )
        recent = None
        if thread is not None:
            recent = []
            if include_account and history_limit and history_route is not None:
                recent = [row for row in self.strategy_store.open_home_thread(
                    account_id=home_account_id, thread_id=thread_id, limit=1,
                )["items"] if row["evidence"].get("home_history_route") == history_route]
        optimization_intent = (
            include_account and not strategy_feedback_requested
            and not config7_personal_research
            and wants_optimization_recommendation(message)
        )
        source_context = self._home_optimization_source_context() if optimization_intent else None
        pending_recommendation = None
        if (include_account and not optimization_intent and not strategy_feedback_requested
                and not config7_personal_research
                and is_optimization_recommendation_followup(message)):
            candidate_source_context = self._home_optimization_source_context()
            if candidate_source_context is not None:
                pending_recommendation = self._home_pending_optimization_recommendation(candidate_source_context, recent=recent)
                if pending_recommendation is not None:
                    source_context = candidate_source_context
        optimization_intent = optimization_intent or pending_recommendation is not None
        risk_intent = False
        risk_source = None
        pending_risk_recommendation = None
        if include_account and not optimization_intent and not strategy_feedback_requested:
            risk_intent = wants_risk_recommendation(message)
            if risk_intent:
                risk_source = self._home_risk_source_context()
                if risk_source is not None:
                    pending_risk_recommendation = self._home_pending_risk_recommendation(
                        risk_source["binding"], recent=recent,
                    )
            elif is_risk_recommendation_followup(message):
                candidate_risk_source = self._home_risk_source_context()
                if candidate_risk_source is not None:
                    pending_risk_recommendation = self._home_pending_risk_recommendation(
                        candidate_risk_source["binding"], recent=recent,
                    )
                    if pending_risk_recommendation is not None:
                        risk_intent = True
                        risk_source = candidate_risk_source
        risk_binding = risk_source.get("binding") if type(risk_source) is dict else None
        response_contract = (
            OPTIMIZATION_RESPONSE_CONTRACT
            if optimization_intent and source_context is not None
            else RISK_RESPONSE_CONTRACT
            if risk_intent and type(risk_binding) is dict
            else None
        )
        instrument_id = thread["instrument_id"] if thread is not None else None
        team_research_references = (
            self._home_team_research_references() if thread is None or (instrument_id is None and include_account) else None
        )
        model_context = self._home_model_context(
            history_limit=0 if thread_id is not None else history_limit,
            history_account_id=home_account_id if request.context_mode is not None else None,
            source_context=source_context,
            pending_recommendation=pending_recommendation,
            risk_source_context=risk_binding,
            risk_active_policy=risk_source.get("policy") if type(risk_source) is dict else None,
            pending_risk_recommendation=pending_risk_recommendation,
            team_research_references=team_research_references,
            instrument_id=instrument_id,
        ) if include_account else {}
        try:
            with self._strategy_chat_model_dispatch(client):
                result = self.strategy_store.chat(
                    command_key=command,
                    channel="room",
                    message=message,
                    model_client=client,
                    model_ready=ready,
                    model_name=model_name,
                    model_reason=reason,
                    context=model_context,
                    response_contract=response_contract,
                    request_scope=(
                        source_context if response_contract == OPTIMIZATION_RESPONSE_CONTRACT
                        else risk_binding if response_contract == RISK_RESPONSE_CONTRACT
                        else None
                    ),
                    home_source_references=home_source_references,
                    home_source_context=home_source_context,
                    home_plugin_source_references=home_plugin_source_references,
                    home_plugin_source_context=home_plugin_source_context,
                    home_account_id=home_account_id,
                    thread_id=thread_id,
                    home_history_route=history_route,
                    home_history_limit=history_limit if include_account else 0,
                    home_context_options={"mode": request.context_mode, "history_limit": request.history_limit}
                    if request.context_mode is not None else None,
                )
        except Exception as exc:
            if getattr(exc, "code", None) == "STRATEGY_CHAT_COMMAND_CONFLICT":
                if home_plugin_source_references is not None:
                    raise ValueError("HOME_CHAT_PLUGIN_COMMAND_CONFLICT") from exc
                if home_source_references is not None:
                    raise ValueError("HOME_CHAT_MCP_COMMAND_CONFLICT") from exc
            raise
        user_message = result.get("user_message") if type(result) is dict else None
        assistant_message = result.get("assistant_message") if type(result) is dict else None
        if type(user_message) is dict:
            prior = user_message.get("evidence", {}).get("home_conversation")
            if type(prior) is dict and type(prior.get("response")) is dict:
                prior_account_id = prior.get("account_id")
                if (prior_account_id is not None or home_account_id is not None) and prior_account_id != home_account_id:
                    raise ValueError("HOME_CHAT_RESULT_ACCOUNT_MISMATCH")
                assistant_prior = (
                    assistant_message.get("evidence", {}).get("home_conversation")
                    if type(assistant_message) is dict else None
                )
                if (
                    type(assistant_prior) is dict
                    and (assistant_prior.get("account_id") is not None or home_account_id is not None)
                    and assistant_prior.get("account_id") != home_account_id
                ):
                    raise ValueError("HOME_CHAT_RESULT_ACCOUNT_MISMATCH")
                return prior["response"]
        if type(assistant_message) is dict and isinstance(assistant_message.get("content"), str):
            if response_contract == OPTIMIZATION_RESPONSE_CONTRACT:
                prior_scope = (
                    user_message.get("evidence", {}).get("home_request_scope")
                    if type(user_message) is dict and type(user_message.get("evidence")) is dict
                    else None
                )
                bound_context = prior_scope if type(prior_scope) is dict else source_context
                model_evidence = assistant_message.get("evidence")
                try:
                    response = parse_home_optimization_model_response(
                        assistant_message["content"],
                        source_context=bound_context,
                        model_source=model_evidence if type(model_evidence) is dict else None,
                    )
                except ValueError:
                    response = {
                        "reply": "模型回复的回测建议结构无效；没有载入任何字段。请重述目标和区间后再试。",
                        "action_proposal": None,
                        "blockers": ["HOME_OPTIMIZATION_RECOMMENDATION_INVALID"],
                        "optimization_recommendation": None,
                    }
            elif response_contract == RISK_RESPONSE_CONTRACT:
                prior_scope = (
                    user_message.get("evidence", {}).get("home_request_scope")
                    if type(user_message) is dict and type(user_message.get("evidence")) is dict
                    else None
                )
                bound_context = prior_scope if type(prior_scope) is dict else risk_binding
                model_evidence = assistant_message.get("evidence")
                try:
                    response = parse_home_risk_model_response(
                        assistant_message["content"],
                        source_context=bound_context,
                        model_source=model_evidence if type(model_evidence) is dict else None,
                        command_key=command,
                    )
                except ValueError:
                    response = {
                        "reply": "模型回复的风控建议结构或单位无效；没有载入任何字段。请明确说明规则、百分比、金额单位或证券种数。",
                        "action_proposal": None,
                        "blockers": ["HOME_RISK_RECOMMENDATION_INVALID"],
                        "risk_recommendation": None,
                    }
            elif optimization_intent:
                response = {
                    "reply": assistant_message["content"],
                    "action_proposal": None,
                    "blockers": ["HOME_OPTIMIZATION_SOURCE_CONTEXT_NOT_READY"],
                    "optimization_recommendation": None,
                }
            elif risk_intent:
                response = {
                    "reply": assistant_message["content"],
                    "action_proposal": None,
                    "blockers": ["HOME_RISK_SOURCE_CONTEXT_NOT_READY"],
                    "risk_recommendation": None,
                }
            else:
                response = {"reply": assistant_message["content"], "action_proposal": None, "blockers": []}
            origin = "MODEL"
        else:
            actual_reason = result.get("reason") if type(result) is dict else None
            if not isinstance(actual_reason, str) or not actual_reason.strip():
                actual_reason = "STRATEGY_CHAT_OUTCOME_UNKNOWN"
            response = {
                "reply": actual_reason,
                "action_proposal": None,
                "blockers": [stable_blocker(actual_reason)],
            }
            origin = "OWNER_REASON"
        if home_source_references is not None:
            response["attached_sources"] = home_source_references
        if home_plugin_source_references is not None:
            response["attached_plugin_sources"] = home_plugin_source_references
        if team_research_references is not None:
            response["team_research_references"] = team_research_references
        if strategy_feedback_requested:
            response["strategy_feedback_requested"] = True
            account_id = getattr(getattr(self.application, "spec", None), "account_id", None)
            if type(account_id) is str and account_id:
                response["strategy_feedback_reference"] = {
                    "schema": "AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1",
                    "account_id": account_id,
                    "request_id": command,
                }
        if (
            type(result) is dict
            and result.get("status") == "REPLAYED"
            and result.get("outcome_status") == "RUNNING"
        ):
            return response
        saved_response = self.strategy_store.record_home_response(
            command_key=command,
            response=response,
            origin=origin,
            account_id=home_account_id,
            thread_id=thread_id,
        )
        account_id = home_account_id
        turn_request_id = user_message.get("request_id") if type(user_message) is dict else None
        assistant_request_id = assistant_message.get("request_id") if type(assistant_message) is dict else None
        assistant_message_id = assistant_message.get("message_id") if type(assistant_message) is dict else None
        if (
            origin == "MODEL"
            and type(result) is dict and result.get("status") == "COMPLETED"
            and type(saved_response) is dict
            and isinstance(account_id, str) and account_id
            and isinstance(turn_request_id, str) and turn_request_id == command
            and isinstance(assistant_request_id, str)
            and assistant_request_id == f"{turn_request_id}:assistant"
            and isinstance(assistant_message_id, str) and assistant_message_id
        ):
            # This marker is deliberately added after persistence. Result reads
            # and later history renders therefore describe saved MODEL output.
            return {
                **saved_response,
                "_home_turn": {
                    "schema": "AQN-HOME-DISPATCH-IDENTITY/1",
                    "status": "DISPATCHED",
                    "origin": "MODEL",
                    "account_id": account_id,
                    "turn_request_id": turn_request_id,
                    "assistant_request_id": assistant_request_id,
                    "assistant_message_id": assistant_message_id,
                },
            }
        return saved_response

    def _home_chat_result_read(self, payload):
        from aq_next.home_conversation import internal_command_key

        if type(payload) is not dict or not {"command_key", "message"} <= set(payload) or (
            set(payload) - {"command_key", "message", "thread_id"}
        ):
            raise ValueError("HOME_CHAT_RESULT_READ_REQUEST_INVALID")
        command = internal_command_key(payload["command_key"])
        message = payload["message"]
        if type(message) is not str:
            raise ValueError("HOME_CHAT_RESULT_READ_REQUEST_INVALID")

        account_id = self._home_thread_account()
        if "thread_id" in payload:
            thread = self.strategy_store.require_home_thread(account_id=account_id, thread_id=payload["thread_id"])
            rows = self.strategy_store.request_messages(command, account_id=account_id, thread_id=thread["thread_id"])
        else:
            rows = self.strategy_store.request_messages(command)
            if rows and rows[0]["session_id"] != "default":
                rows = []
        if not rows:
            return {"status": "PENDING"}
        user = rows[0]
        if (
            user.get("request_id") != command
            or user.get("sender_type") != "USER"
            or user.get("channel") != "room"
        ):
            raise ValueError("HOME_CHAT_RESULT_BINDING_MISMATCH")
        if user.get("content") != message:
            raise ValueError("HOME_CHAT_RESULT_MESSAGE_MISMATCH")
        user_home = user.get("evidence", {}).get("home_conversation")
        if type(user_home) is not dict or user_home.get("account_id") != account_id:
            raise ValueError("HOME_CHAT_RESULT_ACCOUNT_MISMATCH")
        if len(rows) < 2:
            return {"status": "PENDING"}
        assistant = rows[1]
        if len(rows) != 2 or (
            assistant.get("request_id") != command + ":assistant"
            or assistant.get("sender_type") != "AGENT"
            or assistant.get("channel") != "room"
        ):
            raise ValueError("HOME_CHAT_RESULT_BINDING_MISMATCH")

        home = assistant.get("evidence", {}).get("home_conversation")
        response = home.get("response") if type(home) is dict else None
        if type(response) is not dict:
            return {"status": "PENDING"}
        if home.get("account_id") != account_id:
            raise ValueError("HOME_CHAT_RESULT_ACCOUNT_MISMATCH")
        bound_account_ids = [home["account_id"]]
        for key in (
            "team_research_references", "action_proposal",
            "optimization_recommendation", "risk_recommendation",
            "strategy_feedback_reference",
        ):
            value = response.get(key)
            if type(value) is dict and type(value.get("account_id")) is str:
                bound_account_ids.append(value["account_id"])
        if not bound_account_ids:
            raise ValueError("HOME_CHAT_RESULT_ACCOUNT_UNVERIFIED")
        if any(value != account_id for value in bound_account_ids):
            raise ValueError("HOME_CHAT_RESULT_ACCOUNT_MISMATCH")
        return {"status": "COMPLETED", "response": response}

    def _home_team_research_references(self):
        """Project only verified team records linked to the current account result."""
        schema = "AQN-HOME-TEAM-RESEARCH-REFERENCES/1"
        application = getattr(self, "application", None)
        spec = getattr(application, "spec", None)
        account_id = getattr(spec, "account_id", None)

        def unavailable(status, reason):
            return {
                "schema": schema, "status": status, "reason_code": reason,
                "account_id": account_id if type(account_id) is str else None,
                "run_id": None, "research_time": None, "data_origin": None,
                "current_strategy_match": None, "roles": [], "limitations": [],
            }

        if type(account_id) is not str or not account_id:
            return unavailable("NOT_AVAILABLE", "PAPER_ACCOUNT_NOT_BOUND")
        try:
            with self._lock:
                results = tuple(self.results.values())
            result = next((item for item in reversed(results)
                           if getattr(item, "team_run_id", None)
                           and getattr(item, "team_binding_hash", None)), None)
            if result is None:
                return unavailable("NOT_AVAILABLE", "NO_SAVED_TEAM_RESEARCH")

            from aq_next.research.team_binding import MODEL_ROLE_IDS, validate_team_binding

            result_payload = research_result_payload(result)
            run_id = result_payload.get("team_run_id")
            run = self.team_record_store.get_run(run_id)
            binding = self.team_record_store.get_binding(run_id)
            role_records = self.team_record_store.list_roles(run_id)
            if type(run) is not dict or type(binding) is not dict:
                return unavailable("NOT_AVAILABLE", "TEAM_RESEARCH_RECORD_MISSING")
            binding = validate_team_binding(binding)
            task = getattr(result, "task", None)
            task_id = getattr(task, "task_id", None)
            if (
                run.get("run_id") != run_id
                or run.get("status") != "COMPLETED"
                or run.get("result_id") != result_payload.get("result_id")
                or run.get("task_id") != task_id
                or run.get("team_binding_hash") != result_payload.get("team_binding_hash")
                or binding.get("binding_hash") != result_payload.get("team_binding_hash")
                or binding.get("run_id") != run_id
                or binding.get("task_id") != task_id
                or binding.get("account_id") != account_id
                or type(role_records) not in {list, tuple}
                or len(role_records) > len(MODEL_ROLE_IDS)
            ):
                return unavailable("UNAVAILABLE", "TEAM_RESEARCH_BINDING_UNVERIFIED")
            roles = []
            seen = set()
            for row in role_records:
                if (type(row) is not dict or row.get("run_id") != run_id
                        or row.get("task_id") != task_id
                        or row.get("team_binding_hash") != binding["binding_hash"]
                        or row.get("role_id") not in MODEL_ROLE_IDS
                        or row["role_id"] in seen):
                    return unavailable("UNAVAILABLE", "TEAM_ROLE_BINDING_UNVERIFIED")
                seen.add(row["role_id"])
                references = row.get("evidence_refs") or ()
                limits = row.get("limitations") or ()
                if (type(references) not in {list, tuple} or len(references) > 32
                        or any(type(value) is not str or not value or len(value) > 512
                               or any(ord(char) < 0x20 for char in value) for value in references)
                        or type(limits) not in {list, tuple} or len(limits) > 32
                        or any(type(value) is not str or len(value) > 512
                               or any(ord(char) < 0x20 for char in value) for value in limits)):
                    return unavailable("UNAVAILABLE", "TEAM_ROLE_EVIDENCE_INVALID")
                roles.append({
                    "role_id": row["role_id"], "status": row.get("status") or "UNKNOWN",
                    "completed_at": row.get("completed_at") or row.get("created_at"),
                    "evidence_refs": list(references[:8]),
                    "limitations": list(limits[:8]),
                })
            roles.sort(key=lambda row: MODEL_ROLE_IDS.index(row["role_id"]))
            run_limits = run.get("limitations") or ()
            if (type(run_limits) not in {list, tuple} or len(run_limits) > 32
                    or any(type(value) is not str or len(value) > 512
                           or any(ord(char) < 0x20 for char in value) for value in run_limits)):
                return unavailable("UNAVAILABLE", "TEAM_RESEARCH_LIMITATIONS_INVALID")
            strategy_version = getattr(spec, "strategy_version", None)
            return {
                "schema": schema, "status": "SAVED_RESEARCH", "reason_code": None,
                "account_id": account_id, "run_id": run_id,
                "research_time": run.get("completed_at") or run.get("created_at"),
                "data_origin": run.get("data_origin"),
                "current_strategy_match": (
                    binding.get("strategy_version") == strategy_version
                    if type(strategy_version) is str else None
                ),
                "roles": roles, "limitations": list(run_limits[:12]),
            }
        except Exception:
            return unavailable("UNAVAILABLE", "TEAM_RESEARCH_REFERENCE_UNVERIFIED")

    def _home_optimization_source_context(self):
        """Project only immutable account/config facts needed for a draft suggestion."""
        if self.application is None:
            return None
        try:
            from aq_next.home_conversation import backtest_symbols_from_account_symbols
            from aq_next.paper_application import require_issued_paper_application

            application = require_issued_paper_application(self.application)
            spec = application.spec
            account_id = spec.account_id
            if type(account_id) is not str or not account_id.strip():
                return None
            account_symbols = []
            for raw in getattr(spec, "symbols", ()):
                if type(raw) is not str or not raw.strip():
                    continue
                symbol = raw.strip().upper()
                account_symbols.append(symbol)
            account_symbols = list(dict.fromkeys(account_symbols))[:256]
            backtest_symbols = backtest_symbols_from_account_symbols(account_symbols)
            return {
                "account_id": account_id,
                "configuration_schema": getattr(spec, "account_configuration_schema", None),
                "configuration_digest": getattr(spec, "account_configuration_digest", None),
                "strategy_version": getattr(spec, "strategy_version", None),
                "data_binding_id": getattr(spec, "data_binding_id", None),
                "account_symbols": account_symbols,
                "backtest_symbols": backtest_symbols,
                "initial_cash": getattr(spec, "initial_cash", None),
            }
        except Exception:
            return None

    def _home_pending_optimization_recommendation(self, source_context, *, recent=None):
        """Return only the latest persisted, incomplete suggestion for this exact binding."""
        if type(source_context) is not dict:
            return None
        try:
            from aq_next.home_conversation import validate_home_optimization_recommendation

            rows = self.strategy_store.messages(channel="room") if recent is None else recent
            if not rows or rows[-1].get("sender_type") != "AGENT" or rows[-1].get("sender_id") != "room":
                return None
            evidence = rows[-1].get("evidence")
            home = evidence.get("home_conversation") if type(evidence) is dict else None
            response = home.get("response") if type(home) is dict else None
            value = response.get("optimization_recommendation") if type(response) is dict else None
            recommendation = validate_home_optimization_recommendation(value)
            if (
                recommendation["status"] != "NEEDS_INPUT"
                or recommendation["source_context"] != source_context
            ):
                return None
            return recommendation
        except Exception:
            return None

    def _home_risk_source_context(self):
        """Read the active risk identity from the application's existing owner."""
        if self.application is None:
            return None
        try:
            from aq_next.paper_application import require_issued_paper_application

            application = require_issued_paper_application(self.application)
            spec = application.spec
            account_id = spec.account_id
            if type(account_id) is not str or not account_id.strip():
                return None
            components = application._ensure_risk_hub()
            store = components.get("risk_store") if type(components) is dict else None
            if store is None:
                return None
            view = store.read(account_id)
            policy = view.get("policy") if type(view) is dict else None
            version = view.get("risk_policy_version") if type(view) is dict else None
            if type(policy) is not dict or type(version) is not int or version < 1:
                return None
            activation = store.activation_status(account_id)
            pending = activation.get("pending") if type(activation) is dict else None
            pending_digest = pending.get("candidate_digest") if type(pending) is dict else None
            profit_target = policy.get("rules", {}).get("profit_target")
            daily_loss_basis = (
                profit_target.get("basis", "CUMULATIVE_NET") if type(profit_target) is dict
                else "CUMULATIVE_NET"
            )
            binding = {
                "account_id": account_id,
                "risk_policy_version": version,
                "policy_digest": digest(policy),
                "pending_candidate_digest": pending_digest,
                "daily_loss_basis": daily_loss_basis,
            }
            from aq_next.home_conversation import _risk_source_context

            binding = _risk_source_context(binding)
            return {"binding": binding, "policy": policy}
        except Exception:
            return None

    def _home_pending_risk_recommendation(self, source_context, *, recent=None):
        """Return only the last clarification-bound suggestion for this risk version."""
        if type(source_context) is not dict:
            return None
        try:
            from aq_next.home_conversation import validate_home_risk_recommendation

            rows = self.strategy_store.messages(channel="room") if recent is None else recent
            if not rows or rows[-1].get("sender_type") != "AGENT" or rows[-1].get("sender_id") != "room":
                return None
            evidence = rows[-1].get("evidence")
            home = evidence.get("home_conversation") if type(evidence) is dict else None
            response = home.get("response") if type(home) is dict else None
            value = response.get("risk_recommendation") if type(response) is dict else None
            recommendation = validate_home_risk_recommendation(value)
            if (recommendation["status"] != "NEEDS_CLARIFICATION"
                    or recommendation["source_context"] != source_context):
                return None
            return recommendation
        except Exception:
            return None

    def _home_account_context(self, *, instrument_id=None):
        """Project current account facts and optionally only the thread's saved stock inventory."""
        from aq_next.home_conversation import build_home_account_context
        from aq_next.execution.paper_default_policy import instrument_key
        application = self.application
        spec = getattr(application, "spec", None)
        ledger = getattr(getattr(application, "_runtime", None), "_ledger", None)
        ledger_snapshot = None
        reader = getattr(ledger, "snapshot", None)
        if callable(reader):
            try:
                ledger_snapshot = reader()
            except Exception:
                pass  # Projection reports unavailable; no exception text enters prompts.
        with self._lock:
            # A ninth entry lets the bounded projector report truncation honestly.
            snapshots = tuple(self.snapshots.values())
            research_context = {} if instrument_id is not None else self._strategy_context()
            graph = self.graph_records[-1] if self.graph_records else None
            projected_graph = research_context.get("graph_record")
            if type(graph) is dict and type(projected_graph) is dict:
                projected_graph["snapshot_hash"] = graph.get("snapshot_hash")
        summaries = []
        for snapshot in reversed(snapshots):
            try:
                if instrument_id is not None:
                    scope = instrument_key(instrument_id)
                    prices = [item.trade_date for item in snapshot.raw_prices
                              if instrument_key(item.instrument_id) == scope]
                    if not prices:
                        continue
                summary = self.summary(snapshot)
                if instrument_id is not None:
                    summary["raw_price_coverage"] = {
                        "start_date": min(prices).isoformat(), "end_date": max(prices).isoformat(),
                    }
                summaries.append(summary)
                if len(summaries) == 9:
                    break
            except Exception:
                continue
        summaries.reverse()
        return build_home_account_context(
            account_id=getattr(spec, "account_id", None),
            strategy_version=getattr(spec, "strategy_version", None),
            configuration_digest=getattr(spec, "account_configuration_digest", None),
            ledger_snapshot=ledger_snapshot,
            snapshot_summaries=summaries,
            research_context=research_context,
            synthetic_session=getattr(self, "validation_session", None) is not None,
        )

    def _home_account_configuration_context(self):
        """Read the current account's validated configuration through its issued owner."""
        from aq_next.home_conversation import build_home_configuration_context
        from aq_next.paper_account_config import inspect_account_configuration
        from aq_next.paper_application import require_issued_paper_application

        def unavailable(reason):
            value = build_home_configuration_context(
                configuration=None, account_id=None, configuration_digest=None,
                strategy_version=None,
            )
            value["status"] = "UNAVAILABLE"
            value["missing_fields"] = list(dict.fromkeys([
                *value.get("missing_fields", []), reason,
            ]))
            return value

        lease = getattr(self, "_profile_lease", None)
        try:
            application = require_issued_paper_application(self.application)
        except Exception:
            return unavailable("PAPER_APPLICATION_UNAVAILABLE")
        if type(lease) is not ProfileLease or getattr(application, "_profile_lease", None) is not lease:
            return unavailable("PAPER_APPLICATION_PROFILE_BINDING_UNAVAILABLE")
        try:
            root = Path(self.root).resolve(strict=True)
            lease_root = Path(lease.profile_root).resolve(strict=True)
            application_root = Path(application.profile_dir).resolve(strict=True)
        except Exception:
            return unavailable("PAPER_APPLICATION_PROFILE_BINDING_UNAVAILABLE")
        if root != lease_root or root != application_root:
            return unavailable("PAPER_APPLICATION_PROFILE_BINDING_UNAVAILABLE")

        spec = application.spec
        account_id = getattr(spec, "account_id", None)
        configuration_digest = getattr(spec, "account_configuration_digest", None)
        strategy_version = getattr(spec, "strategy_version", None)
        if (type(account_id) is not str or not account_id.strip() or len(account_id) > 256
                or any(ord(char) < 0x20 for char in account_id)):
            return unavailable("PAPER_APPLICATION_ACCOUNT_BINDING_UNAVAILABLE")
        if (configuration_digest is not None
                and (type(configuration_digest) is not str
                     or re.fullmatch(r"[0-9a-f]{64}", configuration_digest) is None)):
            return unavailable("PAPER_APPLICATION_CONFIGURATION_BINDING_UNAVAILABLE")
        if (getattr(application, "_account_configuration_digest", None)
                != configuration_digest):
            return unavailable("PAPER_APPLICATION_CONFIGURATION_BINDING_UNAVAILABLE")

        try:
            with lease.operation():
                lease.assert_owner()
                if (self.application is not application
                        or require_issued_paper_application(application) is not application
                        or getattr(application, "_closed", True)
                        or getattr(application, "_closing", False)):
                    return unavailable("PAPER_APPLICATION_BINDING_CHANGED")
                inspection = inspect_account_configuration(root)
                current_spec = application.spec
                if (getattr(current_spec, "account_id", None) != account_id
                        or getattr(current_spec, "account_configuration_digest", None)
                        != configuration_digest
                        or getattr(current_spec, "strategy_version", None) != strategy_version
                        or getattr(application, "_profile_lease", None) is not lease
                        or getattr(application, "_account_configuration_digest", None)
                        != configuration_digest):
                    return unavailable("PAPER_APPLICATION_BINDING_CHANGED")
        except Exception:
            return unavailable("CONFIGURATION_INSPECTION_UNAVAILABLE")

        if (type(inspection) is not dict
                or inspection.get("status") not in {"CONFIGURED", "UNCONFIGURED"}):
            return unavailable("CONFIGURATION_INSPECTION_UNAVAILABLE")
        if ((inspection["status"] == "CONFIGURED" and configuration_digest is None)
                or (inspection["status"] == "UNCONFIGURED" and configuration_digest is not None)):
            return unavailable("PAPER_APPLICATION_CONFIGURATION_BINDING_UNAVAILABLE")
        try:
            return build_home_configuration_context(
                configuration=inspection,
                account_id=account_id,
                configuration_digest=configuration_digest,
                strategy_version=strategy_version,
            )
        except Exception:
            return unavailable("CONFIGURATION_CONTEXT_UNAVAILABLE")

    def _home_model_context(
        self, *, source_context=None, pending_recommendation=None,
        risk_source_context=None, risk_active_policy=None, pending_risk_recommendation=None,
        team_research_references=None, history_limit=8, history_account_id=None, instrument_id=None,
    ):
        """Keep chat context in the same profile store and scope the current binding."""
        from aq_next.home_conversation import contains_sensitive_home_text

        account_context = (
            self._home_account_context() if instrument_id is None else self._home_account_context(instrument_id=instrument_id)
        )
        context = dict(account_context.get("research_context", {}))
        context["home_account_context"] = account_context
        context["home_account_configuration"] = self._home_account_configuration_context()
        if instrument_id is not None:
            context["home_selected_instrument"] = instrument_id
        if type(team_research_references) is dict:
            context["home_team_research_references"] = team_research_references
        try:
            rows = self.strategy_store.messages(channel="room") if history_limit else []
            if history_account_id is not None:
                rows = [row for row in rows if type(row) is dict
                        and row.get("evidence", {}).get("home_conversation", {}).get("account_id")
                        == history_account_id]
            rows = rows[-history_limit:] if history_limit else []
        except Exception:
            rows = []
        history = []
        for row in rows:
            if type(row) is not dict or row.get("sender_type") not in {"USER", "AGENT"}:
                continue
            content = row.get("content")
            if type(content) is not str or not content.strip() or contains_sensitive_home_text(content):
                continue
            history.append({
                "role": "user" if row["sender_type"] == "USER" else "assistant",
                "content": content[-1_200:],
            })
        context["same_account_home_conversation"] = history
        if type(source_context) is dict:
            context["home_optimization_source_context"] = source_context
        if type(pending_recommendation) is dict:
            context["home_optimization_pending_recommendation"] = pending_recommendation
        if type(risk_source_context) is dict:
            context["home_risk_source_context"] = risk_source_context
        if type(risk_active_policy) is dict:
            context["home_risk_active_policy"] = risk_active_policy
        if type(pending_risk_recommendation) is dict:
            context["home_risk_pending_recommendation"] = pending_risk_recommendation
        return context

    def _strategy_save(self, payload):
        required = {"command_key", "content", "title", "base_version"}
        if type(payload) is not dict or set(payload) != required:
            raise ValueError("STRATEGY_SAVE_REQUEST_INVALID")
        return {
            "status": "SAVED",
            "strategy": self.strategy_store.save_strategy(
                command_key=payload["command_key"], content=payload["content"],
                title=payload["title"], base_version=payload["base_version"],
            ),
        }

    def _capture_free_snapshot(self, payload):
        """Fetch one explicitly requested daily snapshot through the pinned provider.

        This is a research/display operation.  It does not synthesize event
        evidence and therefore cannot make a Paper application executable.
        """
        if type(payload) is not dict or set(payload) != {"command_key", "begin", "end"}:
            raise ValueError("FREE_DATA_REQUEST_INVALID")
        command_key = payload["command_key"]
        if not isinstance(command_key, str) or not command_key.strip() or len(command_key) > 256:
            raise ValueError("FREE_DATA_COMMAND_KEY_INVALID")
        try:
            begin = datetime.fromisoformat(str(payload["begin"]) + "T00:00:00+08:00")
            end = datetime.fromisoformat(str(payload["end"]) + "T00:00:00+08:00")
        except ValueError as exc:
            raise ValueError("FREE_DATA_DATE_INVALID") from exc
        if begin.date().isoformat() != str(payload["begin"]) or end.date().isoformat() != str(payload["end"]):
            raise ValueError("FREE_DATA_DATE_INVALID")
        if end < begin or end - begin > timedelta(days=31):
            raise ValueError("FREE_DATA_DATE_RANGE_INVALID")
        # A completed daily bar for a session that has not closed yet is not
        # knowable, so the request is clamped to the last published session and
        # the clamp is reported back.  Requesting nothing but unpublished days
        # is refused outright rather than answered with an empty snapshot.
        requested_end = str(payload["end"])
        effective_end = min(end.date(), latest_available_trade_date(datetime.now(timezone(timedelta(hours=8)))))
        if effective_end < begin.date():
            raise ValueError("FREE_DATA_END_NOT_PUBLISHED")
        try:
            from aq_next.paper_account_config import inspect_account_configuration

            configured = inspect_account_configuration(self.root)
            if configured.get("status") != "CONFIGURED":
                raise ValueError("ACCOUNT_CONFIG_REQUIRED")
            configuration = configured["configuration"]
            symbols = tuple(configuration["symbols"])
            provider = EfinanceAshareProvider()
            try:
                raw = provider.fetch_daily(
                    symbols, begin=str(payload["begin"]), end=effective_end.isoformat(), adjusted=False
                )
            except FreeMarketDataError as first_error:
                if first_error.code != "FREE_DATA_UPSTREAM_UNAVAILABLE":
                    raise
                # A single bounded failover to a different upstream. This is
                # not presented as a double-source confirmation: both price
                # bases below must come from the same selected provider.
                provider = AkshareAshareProvider()
                raw = provider.fetch_daily(
                    symbols, begin=str(payload["begin"]), end=effective_end.isoformat(), adjusted=False
                )
            adjusted = provider.fetch_daily(
                symbols, begin=str(payload["begin"]), end=effective_end.isoformat(), adjusted=True
            )
            observed_at = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)
            document = provider.snapshot_document(
                raw,
                adjusted,
                snapshot_id="FREE-" + hashlib.sha256(
                    (command_key + observed_at.isoformat()).encode("utf-8")
                ).hexdigest()[:24],
                revision_id="REV-" + hashlib.sha256(
                    (command_key + observed_at.isoformat() + "revision").encode("utf-8")
                ).hexdigest()[:24],
                snapshot_at=observed_at,
                observed_at=observed_at,
            )
            store = SnapshotStore(self.root / "imports", profile_lease=self._profile_lease)
            snapshot = store.import_json(
                document,
                knowledge_cutoff=observed_at,
                synthetic=False,
                source_origin=SourceOrigin.OBSERVED_FREE,
            )
            if self.runtime is not None:
                snapshot = self.runtime.import_snapshot(
                    snapshot.stored_path.read_bytes(),
                    cutoff=observed_at,
                    synthetic=False,
                    source_origin=SourceOrigin.OBSERVED_FREE,
                )
            key = self._view_index.record(snapshot.content_hash, snapshot.knowledge_cutoff.isoformat())
            with self._lock:
                self.snapshots[key] = snapshot
            result = dict(self.summary(snapshot))
            # Report the range actually covered.  A completed daily bar for a
            # session that has not closed yet is not knowable, so the request is
            # clamped rather than served with the day's own closing price.
            result["requested_end"] = requested_end
            result["covered_through"] = effective_end.isoformat()
            if effective_end.isoformat() != requested_end:
                result["end_clamped"] = "DAILY_BAR_NOT_PUBLISHED"
            return result

        except FreeMarketDataError as exc:
            raise ValueError(exc.code) from exc

    @staticmethod
    def summary(snapshot):
        raw_trade_dates = [
            item.trade_date
            for item in snapshot.raw_prices
            if type(getattr(item, "trade_date", None)) is date
        ]
        raw_price_coverage = None
        if raw_trade_dates:
            raw_price_coverage = {
                "start_date": min(raw_trade_dates).isoformat(),
                "end_date": max(raw_trade_dates).isoformat(),
            }
        return {
            "id": view_id(snapshot.content_hash, snapshot.knowledge_cutoff.isoformat()),
            "content_hash": snapshot.content_hash, "snapshot_id": snapshot.snapshot_id,
            "revision_id": snapshot.revision_id, "status": snapshot.status.value,
            "origin": snapshot.source.origin.value,
            "source_provider_id": snapshot.source.provider_id,
            "raw_price_coverage": raw_price_coverage,
            "real_data_eligible": snapshot.real_data_eligible,
            "research_eligible": snapshot.research_eligible,
            "cutoff": snapshot.knowledge_cutoff.isoformat(),
            "instruments": [asdict(i) for i in snapshot.instruments],
            "issues": [asdict(i) for i in snapshot.issues],
            "raw_price_count": len(snapshot.raw_prices), "financial_count": len(snapshot.financials),
        }

    def execute(self, action, payload):
        if action in {"manual_order", "close_available"}:
            raise ManualOrderPreviewRequiredError()
        if action == "configured_history_fetch":
            # Provider I/O is intentionally outside the broad profile
            # admission scope. The settings read and cache commits acquire
            # their own short lease operations in configured_history.py.
            return self._configured_history_fetch(payload)
        if action == "public_stock_news":
            return self._public_stock_news(payload)
        if action in {"cninfo_public_query", "cninfo_public_read"}:
            # The public observer owns short lease/transfer checks around I/O
            # and its original archive commit, never a financial NEWS grant.
            return self._cninfo_public_notices(action, payload)
        intervention_actions = {
            "pause", "stop", "resume", "manual_order_preview",
            "manual_order_preview_confirm", "close_available",
            "cancel_order", "replace_order",
            # B6/PLAN C1: backtest_stop rides the existing intervention
            # channel; PAUSED is deliberately unreachable from the API (S10
            # -- no backtest_pause) and the paper control surface is untouched.
            "backtest_stop",
        }
        scope = getattr(self.application, "intervention_scope", None)
        if self.application is not None and action in intervention_actions and callable(scope):
            try:
                admission = getattr(self, "_close_admission", None)
                generation = None
                if type(admission) is PaperCloseAdmission:
                    generation, _deadline = admission.current_capabilities()
                remediation_generation = (
                    generation if generation is not None and action in {"pause", "stop"} else None
                )
                if remediation_generation is None:
                    with scope(action, payload):
                        return self._execute_with_profile_admission(action, payload)
                with scope(action, payload, _close_generation=remediation_generation):
                    return self._execute_with_profile_admission(action, payload)
            except Exception as exc:
                if type(exc).__name__ == "PaperApplicationError":
                    code = getattr(exc, "code", "PAPER_INTERVENTION_REQUEST_INVALID")
                    if code == "PAPER_APPLICATION_NOT_FACTORY_ISSUED":
                        code = "UNTRUSTED_PAPER_APPLICATION"
                    raise ValueError(code) from exc
                raise
        return self._execute_with_profile_admission(action, payload)

    def _execute_with_profile_admission(self, action, payload):
        profile_lease = getattr(self, "_profile_lease", None)
        close_admission = getattr(self, "_close_admission", None)
        if profile_lease is None:
            if close_admission is not None:
                close_admission.recheck_current_scope()
            return self._execute_admitted(action, payload)
        if action == "backtest_run":
            # Prepare while the request thread is admitted, then release that
            # admission before waiting for the worker to acquire its own.  A
            # snapshot drain can then either admit the worker or reject it;
            # the request thread never holds the gate while waiting.
            try:
                with profile_lease.operation():
                    if close_admission is not None:
                        close_admission.recheck_current_scope()
                    runner, ticket = self._prepare_backtest_submission(payload)
            except Exception as exc:
                if isinstance(exc, ProfileLeaseError):
                    raise ValueError(exc.code) from exc
                raise
            return self._launch_admitted_backtest(runner, ticket)
        with profile_lease.operation():
            if close_admission is not None:
                close_admission.recheck_current_scope()
            return self._execute_admitted(action, payload)

    def _execute_account_review(self, action, payload):
        from aq_next.research.account_review import (
            AccountReviewError,
            observe_bound_research_status,
            service_for_bound_host,
            start_bound_research,
        )

        action_map = {
            "account_review_generate": "generate",
            "account_review_list": "list",
            "account_review_get": "get",
            "account_research_status": "research_status",
            "account_research_start": "research_start",
        }
        internal_action = action_map.get(action)
        if internal_action is None:
            raise ValueError("ACCOUNT_REVIEW_ACTION_INVALID")
        application = self.application
        if application is None:
            raise ValueError("ACCOUNT_REVIEW_PAPER_APPLICATION_NOT_BOUND")
        try:
            account_id = getattr(getattr(application, "spec", None), "account_id", None)
            if type(account_id) is not str or not account_id:
                raise ValueError("ACCOUNT_REVIEW_ACCOUNT_IDENTITY_UNAVAILABLE")

            def read_control_profile(requested_account_id):
                if requested_account_id != account_id:
                    raise ValueError("ACCOUNT_REVIEW_ACCOUNT_MISMATCH")
                from aq_next.paper_account_config import inspect_account_configuration

                configuration = inspect_account_configuration(self.root)
                return {
                    "account_id": account_id,
                    "record_id": "ACCOUNT_CONFIGURATION",
                    "version": configuration.get("schema"),
                    "configuration_digest": configuration.get("digest"),
                    "updated_at": configuration.get("updated_at"),
                    "profile": configuration.get("configuration"),
                }

            if internal_action == "research_status":
                from aq_next.providers.settings import LLMSettingsStore

                return observe_bound_research_status(
                    account_id, read_control_profile(account_id)["profile"], application, payload,
                    settings_store=LLMSettingsStore(self.root, profile_lease=self._profile_lease),
                )
            retained = internal_action == "research_start"
            service = service_for_bound_host(
                self.root,
                self._profile_lease,
                account_id,
                paper_application=application,
                control_profile_reader=read_control_profile,
                for_generation=retained or internal_action == "generate",
                retained_only=retained,
            )
            return start_bound_research(service, payload) if retained else service.execute(internal_action, payload)
        except AccountReviewError as exc:
            raise ValueError(exc.code) from None

    def _execute_custom_http(self, action, payload):
        from aq_next.data.custom_http import CustomHttpDataService

        if self._custom_http_service is None:
            self._custom_http_service = CustomHttpDataService(
                self.root, self._profile_lease,
            )
        if action == "custom_http_import_replay":
            return self._custom_http_service.import_replay(
                payload, self._minute_replay_import_store(),
            )
        return self._custom_http_service.execute(
            action.removeprefix("custom_http_"), payload,
        )

    def _public_stock_news(self, payload):
        from aq_next.data.public_stock_news import observe_profile_stock_news

        admission = getattr(self, "_close_admission", None)
        return observe_profile_stock_news(
            payload, profile_root=self.root, profile_lease=self._profile_lease,
            close_admission=admission,
        )

    def _cninfo_public_notices(self, action, payload):
        from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicNoticeService

        lease = self._profile_lease
        with lease.operation():
            admission = getattr(self, "_close_admission", None)
            if admission is not None:
                admission.recheck_current_scope()
            service = CNInfoPublicNoticeService(
                profile_lease=lease,
                snapshot_store=SnapshotStore(self.root / "imports", profile_lease=lease),
                recheck_admission=(admission.recheck_current_scope if admission is not None else None),
            )
        return (
            service.query_notices(payload) if action == "cninfo_public_query"
            else service.read_notices(payload)
        )

    def _configured_history_fetch(self, payload):
        lease = self._profile_lease
        if lease is None:
            raise ValueError("CONFIGURED_HISTORY_PROFILE_LEASE_REQUIRED")
        with lease.operation():
            admission = getattr(self, "_close_admission", None)
            if admission is not None:
                admission.recheck_current_scope()
            root = self.root
        from aq_next.data.configured_history import configured_history_fetch

        return configured_history_fetch(
            payload,
            profile_root=root,
            profile_lease=lease,
        )

    def _execute_document_library(self, action, payload):
        from aq_next.paper_application import PaperApplicationError, require_issued_paper_application
        from aq_next.persistence.document_library import DocumentLibrary, DocumentLibraryError, document_suffix
        from aq_next.persistence.path_guard import assert_owned_directory, assert_sqlite_owned_paths

        try:
            application = require_issued_paper_application(self.application)
        except PaperApplicationError as exc:
            raise DocumentLibraryError("DOCUMENT_LIBRARY_OWNER_UNAVAILABLE") from exc
        lease = self._profile_lease
        account = application.spec.account_id
        if (lease is None or application._profile_lease is not lease or not account
                or self.root != Path(lease.profile_root) or application._closing):
            raise DocumentLibraryError("DOCUMENT_LIBRARY_OWNER_UNAVAILABLE")
        lease.assert_owner()

        if action == "research_documents_search":
            return _search_research_documents(self.root, account, payload)
        if action == "research_documents_import":
            if set(payload) != {"filename", "body"} or type(payload["body"]) is not bytes:
                raise DocumentLibraryError("DOCUMENT_REQUEST_INVALID")
            document_suffix(payload["filename"])
        elif (set(payload) != {"document_id"} or type(payload["document_id"]) is not str
                or re.fullmatch(r"[a-f0-9]{32}", payload["document_id"]) is None):
            raise DocumentLibraryError("DOCUMENT_REQUEST_INVALID")

        database = self.root / "research-documents.sqlite3"
        assert_owned_directory(self.root)
        exists = assert_sqlite_owned_paths(database, allow_missing=True) is not None
        if action == "research_documents_delete":
            if not exists:
                return {"deleted": False}
            return {"deleted": DocumentLibrary(database, account_id=account).delete(payload["document_id"])}
        return {"document": DocumentLibrary(database, account_id=account).import_bytes(
            payload["filename"], payload["body"],
        )}

    def _execute_admitted(self, action, payload):
        if action in {"research_documents_import", "research_documents_search", "research_documents_delete"}:
            return self._execute_document_library(action, payload)
        from aq_next.paper_scheduled_limit_buy import ACTIONS as scheduled_limit_buy_actions

        if action in scheduled_limit_buy_actions:
            from aq_next.paper_application import require_issued_paper_application

            owner = require_issued_paper_application(self.application)
            return owner.scheduled_limit_buy_request(action, payload)
        if action in {
            "custom_http_status", "custom_http_save", "custom_http_read",
            "custom_http_import_replay",
        }:
            return self._execute_custom_http(action, payload)
        if action in {
            "strategy_summary_generate", "strategy_summary_list", "strategy_summary_get",
        }:
            application = self.application
            account_id = getattr(getattr(application, "spec", None), "account_id", None)
            if type(account_id) is not str or not account_id:
                raise ValueError("STRATEGY_SUMMARY_ACCOUNT_UNAVAILABLE")
            return _execute_strategy_summary_for_host(
                root=self.root,
                profile_lease=self._profile_lease,
                account_id=account_id,
                paper_application=application,
                action=action,
                payload=payload,
            )
        if isinstance(action, str) and action.startswith("mcp_"):
            from aq_next.providers.mcp_workbench import MCP_ACTIONS, McpDataWorkbench

            if action not in MCP_ACTIONS:
                raise ValueError("MCP_ACTION_INVALID")
            if self._mcp_data_workbench is None:
                self._mcp_data_workbench = McpDataWorkbench(
                    self.root, self._profile_lease,
                )
            return self._mcp_data_workbench.execute(action, payload)
        if isinstance(action, str) and action.startswith("data_plugin_"):
            from aq_next.data.plugin_workbench import PLUGIN_ACTIONS, DataPluginWorkbench

            if action not in PLUGIN_ACTIONS:
                raise ValueError("DATA_PLUGIN_ACTION_INVALID")
            if self._data_plugin_workbench is None:
                self._data_plugin_workbench = DataPluginWorkbench(
                    self.root, self._profile_lease,
                )
            return self._data_plugin_workbench.execute(action, payload)
        if action in {
            "account_review_generate", "account_review_list", "account_review_get",
            "account_research_status", "account_research_start",
        }:
            return self._execute_account_review(action, payload)
        if action == "restore_attempt_history_page":
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            return self._restore_attempt_history_page(payload)
        if action in {
            "create_paper_preset",
            "preview_paper_preset_activation",
            "activate_paper_preset",
        }:
            return self._execute_paper_preset_action(action, payload)
        if action in {
            "create_strategy_optimization_batch",
            "strategy_optimization_status",
            "strategy_optimization_batches_page",
            "resume_strategy_optimization_batch",
            "approve_strategy_optimization_candidate",
        }:
            return self._execute_strategy_optimization_action(action, payload)
        from aq_next.research.archives import ACTIONS as archive_actions, dispatch as archive_dispatch
        if action in archive_actions:
            runtime = self.application._runtime if self.application is not None else self.runtime
            session = getattr(runtime, "_session_store", None)
            lease = self._archive_lease or getattr(session, "_profile_lease", None)
            return archive_dispatch(action, payload, profile=self.root, lease=lease)
        if action == "research_now" and self.application is not None:
            # Reuse is a read of the durable running task. Do not wait for the
            # application status lock, which spans the current model inference.
            return self._request_scheduled_research(self.application, payload)
        if action == "manual_order_confirmation_read":
            # This is a lookup of the original account-bound durable receipt,
            # never a replay of confirm or an order submission. Avoid taking a
            # fresh runtime status while a model/market request is waiting.
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            return self.application.read_manual_order_confirmation(request=payload)
        if action in {"named_model_services", "save_named_model_service"}:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            from hashlib import sha256
            from aq_next.providers.settings import LLMSettingsStore
            from aq_next.providers.secret_store import SecretStorageError

            store = self._model_settings_store or LLMSettingsStore(self.root, profile_lease=self._profile_lease)
            try:
                if action == "named_model_services":
                    if type(payload) is not dict or payload:
                        raise ValueError("NAMED_MODEL_SETTINGS_REQUEST_INVALID")
                    return {"services": store.named_chat_services()}
                if type(payload) is not dict or set(payload) != {"command_key", "service_id", "config"}:
                    raise ValueError("NAMED_MODEL_SETTINGS_REQUEST_INVALID")
                key = self._command_key(payload, "NAMED_MODEL_SETTINGS_REQUEST_INVALID")
                create = payload["service_id"] is None
                service_id = "svc-" + sha256(key.encode()).hexdigest()[:24] if create else payload["service_id"]
                service = store.save_named_chat_service(service_id, payload["config"], create=create)
                return {"status": "SAVED", "service": service}
            except SecretStorageError as exc:
                raise ValueError(str(exc)) from None

        if action in {"home_personal_chat_options", "home_personal_chat"}:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            from aq_next.home_conversation import internal_command_key, personal_home_control_reply
            from aq_next.providers.personal_home_chat import chat, chat_options
            from aq_next.providers.settings import LLMSettingsStore

            if action == "home_personal_chat" and type(payload) is dict:
                sandbox_enabled = False
                try:
                    sandbox_enabled = bool((self._local_sandbox_status() or {}).get("enabled"))
                except Exception:
                    sandbox_enabled = False
                control_reply = None if sandbox_enabled else personal_home_control_reply(payload.get("message"))
                if "thread_id" in payload:
                    store = self._model_settings_store or LLMSettingsStore(self.root, profile_lease=self._profile_lease)
                    return self._home_personal_thread_chat(
                        payload, store, control_reply=control_reply, sandbox_enabled=sandbox_enabled,
                    )
                if control_reply is not None:
                    internal_command_key(payload.get("command_key"))
                    return {"command_key": payload["command_key"], "paper_action": control_reply}
            if action == "home_personal_chat" and type(payload) is dict and "paper_account_id" in payload:
                from aq_next.home_conversation import parse_home_chat_action

                payload = payload.copy()
                account_id = payload.pop("paper_account_id")
                message = payload.get("message")
                if type(message) is not str or not 1 <= len(message) <= 2000 or "command_key" not in payload:
                    raise ValueError("PERSONAL_CHAT_REQUEST_INVALID")
                parsed = parse_home_chat_action(message)
                if parsed.action_intent and not sandbox_enabled:
                    return self.home_paper_action(
                        parsed=parsed, message=message, command_key=payload["command_key"], account_id=account_id,
                    )
            store = self._model_settings_store
            if store is None:
                store = LLMSettingsStore(self.root, profile_lease=self._profile_lease)
            if action == "home_personal_chat_options":
                return chat_options(store, payload)
            return chat(self.root, profile_lease=self._profile_lease, store=store, payload=payload)

        from aq_next.local_sandbox_paper import SANDBOX_ACTIONS
        if action in SANDBOX_ACTIONS or action == "local_sandbox_scheduled_tasks_runs":
            return self._execute_local_sandbox(action, payload)

        workspace_actions = {
            "sandbox_model_routing": self._sandbox_model_routing,
            "sandbox_model_routing_save": partial(self._sandbox_model_routing, save=True),
            "sandbox_data_pool": self._sandbox_data_pool,
            "sandbox_data_pool_save": partial(self._sandbox_data_pool, save=True),
            "sandbox_strategy_presets": self._sandbox_strategy_presets,
            "sandbox_strategy_presets_save": partial(self._sandbox_strategy_presets, save=True),
            "sandbox_dispatch_tasks": self._sandbox_dispatch_tasks,
            "sandbox_dispatch_task_submit": partial(self._sandbox_dispatch_tasks, submit=True),
            "sandbox_dispatch_task_cancel": partial(self._sandbox_dispatch_tasks, cancel=True),
            "sandbox_execution_cards": self._sandbox_execution_cards,
            "sandbox_execution_card_html": partial(self._sandbox_execution_cards, html=True),
            "sandbox_factor_read": partial(self._sandbox_factor, operation="read"),
            "sandbox_factor_list": partial(self._sandbox_factor, operation="list"),
            "sandbox_factor_preview": partial(self._sandbox_factor, operation="preview"),
            "sandbox_factor_save": partial(self._sandbox_factor, operation="save"),
            "sandbox_mcp_presets": self._sandbox_mcp_presets,
            "sandbox_memory_workspace": self._sandbox_memory_workspace,
        }
        if action in workspace_actions:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            if action.endswith(("_save", "_submit")):
                from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

                assert_profile_transfer_execution_allowed(profile_lease=self._profile_lease)
            return workspace_actions[action](payload)

        if action in {"home_thread_memory_read", "home_thread_summary_save", "home_thread_summary_delete",
                      "home_account_preferences_read", "home_account_preference_save", "home_account_preference_delete"}:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            return self._home_memory(action, payload)
        if action == "home_research_chat":
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            return self._home_research_chat(payload)
        if action in {"home_thread_create", "home_thread_list", "home_thread_open"}:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            return self._home_threads(action, payload)
        if action == "home_chat_result_read":
            # This is a read of the original account-bound chat turn. It must
            # stay ahead of _runtime_status because the original model call may
            # still be holding runtime state while it persists its response.
            return self._home_chat_result_read(payload)
        if action == "tickflow_free_daily_quotes":
            # Public display data only. Do not initialize or inspect Paper state
            # for a home-card read, and never use this result for matching.
            return self._tickflow_free_daily_quotes(payload)
        if action == "manual_order_confirmation_list":
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            return self.application.list_manual_order_confirmations(request=payload)
        if action == "backtest_submission_status":
            # This is a process-local ticket lookup only. In particular, do
            # not ask the runtime to initialize or refresh any status store.
            return self._backtest_submission_status(payload)
        if action in {"finance_archive_page", "backtest_archived_list", "backtest_archived_report"}:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            self._runtime_status()
            if action == "finance_archive_page":
                return self._finance_archive_page(payload)
            if action == "backtest_archived_list":
                return self._backtest_archived_list(payload)
            return self._backtest_archived_report(payload)
        self._runtime_status()
        if action == "save_model_settings":
            return self._save_model_settings(payload)
        if action == "save_data_source":
            return self._save_data_source(payload)
        if action == "save_data_source_priority":
            return self._save_data_source_priority(payload)
        if action == "test_data_source":
            return self._test_data_source(payload)
        if action == "open_tickflow_registration":
            return self._open_tickflow_registration(payload)
        if action == "test_model_settings":
            return self._test_model_settings(payload)
        if action == "inference_test_model":
            return self._test_model_settings(payload, inference=True)
        if action == "model_settings":
            if payload:
                raise ValueError("MODEL_SETTINGS_REQUEST_INVALID")
            return {"config": self.model_settings()}
        if action == "data_sources":
            if payload:
                raise ValueError("DATA_SOURCES_REQUEST_INVALID")
            return {"data_sources": self.data_sources()}
        if action == "model_account_binding":
            return self._model_account_binding(payload)
        if action == "model_role_diagnostics":
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise ValueError("LOCAL_ROLE_DIAGNOSTICS_REQUEST_INVALID")
            command_key = self._command_key(payload, "LOCAL_ROLE_DIAGNOSTICS_REQUEST_INVALID")
            from aq_next.research.local_role_diagnostics import run_local_role_diagnostics

            return run_local_role_diagnostics(self.root, profile_lease=self._profile_lease, command_key=command_key)
        if action == "strategy_chat":
            return self._strategy_chat(payload)
        if action == "paper_role_ask":
            return self._paper_role_ask(payload)
        if action == "home_chat":
            return self._home_chat(payload)
        if action == "save_strategy":
            return self._strategy_save(payload)
        if action == "strategy_workspace":
            if payload:
                raise ValueError("STRATEGY_WORKSPACE_REQUEST_INVALID")
            return self.strategy_workspace()
        if action == "strategy_messages_page":
            return self._strategy_messages_page(payload)
        if action == "account_comparison_chat_history":
            return _account_comparison_history_for_profile(
                root=self.root, profile_lease=self._profile_lease, payload=payload,
                paper_application=self.application,
            )
        if action in {"minute_observation_discovery_page", "minute_observation_discovery_close",
                      "minute_observation_read_only"}:
            return _minute_observation_read_for_profile(
                root=self.root, profile_lease=self._profile_lease, action=action, payload=payload,
            )
        if self.validation_session is not None:
            # A controlled fixture has its own issued evidence and command path.
            # Generic imports/research must never alter the fixture's authority.
            if action.startswith("validation_"):
                return self.validation_session.execute(action, payload)
            if action in {"pause", "stop", "resume"}:
                return self.validation_session.control(action, payload["command_key"])
            raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
        elif action.startswith("validation_"):
            raise ValueError("VALIDATION_SESSION_NOT_STARTED")
        if action in {"minute_replay_import", "minute_replay_list"}:
            if self.validation_session is not None:
                raise ValueError("VALIDATION_SESSION_COMMAND_REQUIRED")
            if action == "minute_replay_import":
                return self._minute_replay_import(payload)
            return self._minute_replay_list(payload)
        if action == "capture_free_snapshot":
            return self._capture_free_snapshot(payload)
        # B6/PLAN C1: the four registered backtest actions.  They sit after
        # capture_free_snapshot and before the research triggers, and they are
        # explicitly listed in the admitted set below, so the
        # PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED default rejection keeps
        # guarding every unregistered action with byte-identical behavior.
        if action == "backtest_run":
            return self._backtest_run(payload)
        if action == "backtest_status":
            return self._backtest_status(payload)
        if action == "backtest_report":
            return self._backtest_report(payload)
        if action == "backtest_stop":
            return self._backtest_stop(payload)
        if action in {"close_available_archives_page", "archived_close_available_results_page"}:
            arguments = _close_available_archive_request(action, payload)
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            name = ("list_close_available_archives" if action == "close_available_archives_page"
                    else "list_archived_close_available_results")
            reader = getattr(self.application, name, None)
            if not callable(reader):
                raise ValueError("CLOSE_AVAILABLE_ARCHIVE_READER_UNAVAILABLE")
            return reader(**arguments)
        if action == "close_available_results_page":
            if type(payload) is not dict or set(payload) - {"cursor", "limit"}:
                raise ValueError("CLOSE_AVAILABLE_RESULTS_REQUEST_INVALID")
            cursor, limit = payload.get("cursor"), payload.get("limit", 20)
            if ((cursor is not None and (type(cursor) is not str or not cursor
                                        or len(cursor) > 4096))
                    or type(limit) is not int or not 1 <= limit <= 50):
                raise ValueError("CLOSE_AVAILABLE_RESULTS_REQUEST_INVALID")
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            reader = getattr(self.application, "list_close_available_results", None)
            if not callable(reader):
                raise ValueError("CLOSE_AVAILABLE_RESULTS_READER_UNAVAILABLE")
            return reader(cursor=cursor, limit=limit)
        if action == "close_available_result":
            key = self._command_key(payload, "CLOSE_AVAILABLE_RESULT_REQUEST_INVALID")
            if set(payload) != {"command_key"}:
                raise ValueError("CLOSE_AVAILABLE_RESULT_REQUEST_INVALID")
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            reader = getattr(self.application, "read_close_available_result", None)
            if not callable(reader):
                raise ValueError("CLOSE_AVAILABLE_RESULT_READER_UNAVAILABLE")
            # Read the existing batch only. No preview generation, replay,
            # model-readiness check or intervention may issue a new child.
            return reader(command_key=key)
        if action == "research" and self.application is not None:
            if self.application.graph_runner is None:
                raise ValueError("PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED")
            return self._research_with_graph(payload)
        if self.application is not None and action not in {
            "pause",
            "stop",
            "resume",
            "bind_execution_policy",
            "manual_order_preview",
            "manual_order_preview_confirm",
            "close_available",
            "cancel_order",
            "replace_order",
            # B6/PLAN C1 whitelist: backtest actions are admitted explicitly
            # through their dedicated dispatch branches above.
            "backtest_run",
            "backtest_submission_status",
            "backtest_status",
            "backtest_report",
            "backtest_archived_list",
            "backtest_archived_report",
            "finance_archive_page",
            "backtest_stop",
            "create_strategy_optimization_batch",
            "strategy_optimization_status",
            "resume_strategy_optimization_batch",
            "approve_strategy_optimization_candidate",
        }:
            # Paper research is issued only by PaperApplication.tick(), which
            # owns the scheduler task, bounded clock, and readiness checks.
            raise ValueError("PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED")
        if action == "bind_execution_policy":
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            if type(payload) is not dict or set(payload) != {"command_key"}:
                raise ValueError("BIND_EXECUTION_POLICY_REQUEST_INVALID")
            return self.application.bind_execution_policy(command_key=payload["command_key"])
        if action == "close_available":
            raise ManualOrderPreviewRequiredError()
        if action == "manual_order_preview":
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            if type(payload) is not dict:
                raise ValueError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
            request = dict(payload)
            if request.get("operation") in {"SUBMIT", "REPLACE"}:
                raw_price = request.get("limit_price")
                request["limit_price"] = (
                    None
                    if raw_price is None
                    or (isinstance(raw_price, str) and not raw_price.strip())
                    else raw_price
                )
            outcome = self.application.preview_manual_order(request=request)
            self.strategy_store.record_home_lifecycle(
                proposal=request,
                phase="PREVIEW",
                outcome=outcome,
            )
            return outcome
        if action == "manual_order_preview_confirm":
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            if type(payload) is not dict:
                raise ValueError("MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID")
            outcome = self.application.confirm_manual_order_preview(request=payload)
            proposal = self.strategy_store.home_proposal_for_preview_command(
                payload.get("command_key"),
            )
            if proposal is not None:
                self.strategy_store.record_home_lifecycle(
                    proposal=proposal,
                    phase="CONFIRM",
                    outcome=outcome,
                )
            return outcome
        if action == "cancel_order":
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            required = {"command_key", "order_id"}
            if type(payload) is not dict or set(payload) != required:
                raise ValueError("CANCEL_ORDER_REQUEST_INVALID")
            return self.application.cancel_order(
                command_key=payload["command_key"],
                order_id=payload["order_id"],
            )
        if action == "replace_order":
            if self.application is None:
                raise ValueError("PAPER_APPLICATION_REQUIRED")
            required = {"command_key", "order_id", "quantity"}
            if (
                type(payload) is not dict
                or not required.issubset(payload)
                or set(payload) - required - {"limit_price"}
            ):
                raise ValueError("REPLACE_ORDER_REQUEST_INVALID")
            raw_price = payload.get("limit_price")
            normalized_price = (
                None
                if raw_price is None
                or (isinstance(raw_price, str) and not raw_price.strip())
                else raw_price
            )
            return self.application.replace_order(
                command_key=payload["command_key"],
                order_id=payload["order_id"],
                quantity=payload["quantity"],
                limit_price=normalized_price,
            )
        if action == "import":
            if self._recovery_errors:
                raise PathGuardError("IMPORT_VIEW_RECOVERY_REQUIRED")
            if type(payload) is not dict or set(payload) != {"document", "cutoff"}:
                raise ValueError("IMPORT_REQUEST_INVALID")
            document = payload["document"]
            if not isinstance(document, str) or not document.strip():
                raise ValueError("IMPORT_REQUEST_INVALID")
            if len(document.encode("utf-8")) > MAX_IMPORT_DOCUMENT_BYTES:
                raise ValueError("IMPORT_DOCUMENT_TOO_LARGE")
            try:
                cutoff = datetime.fromisoformat(payload["cutoff"])
            except (TypeError, ValueError) as exc:
                raise ValueError("IMPORT_CUTOFF_INVALID") from exc
            # The cutoff is a claim the validator enforces against each row's own
            # available_at; it is never treated as a credential, and the origin
            # below is fixed rather than taken from the caller.
            if cutoff.tzinfo is None or cutoff.utcoffset() is None:
                raise ValueError("IMPORT_CUTOFF_INVALID")
            # No caller-controlled synthetic or observed trust elevation.
            store = SnapshotStore(self.root / "imports", profile_lease=self._profile_lease)
            snapshot = store.import_json(document, knowledge_cutoff=cutoff, synthetic=False)
            if self.runtime:
                snapshot = self.runtime.import_snapshot(snapshot.stored_path.read_bytes(), cutoff=cutoff, synthetic=False)
            key = self._view_index.record(snapshot.content_hash, snapshot.knowledge_cutoff.isoformat())
            with self._lock:
                self.snapshots[key] = snapshot
            # The summary carries the purpose verdict: origin is
            # IMPORTED_UNVERIFIED, so real_data_eligible and research_eligible
            # stay false and nothing here touches the ledger.
            return self.summary(snapshot)
        runtime = self.runtime
        if action in {"pause", "stop", "resume"} and self.application is not None:
            command_key = payload["command_key"]
            try:
                return self.application.control(command_key, action.upper())
            except Exception as exc:
                if getattr(exc, "code", None) == "PAPER_APPLICATION_NOT_READY":
                    raise ValueError("PAPER_APPLICATION_NOT_READY") from exc
                raise
        if runtime is None:
            raise ValueError("RUNTIME_RESOURCES_REQUIRED")
        if action == "research":
            with self._lock:
                snapshot = self.snapshots[payload["snapshot_id"]]
            result = runtime.research_snapshot(snapshot, task_id=payload["task_id"],
                expires_at=datetime.fromisoformat(payload["expires_at"]),
                symbols=payload["symbols"], mode=runtime.status()["mode"])
            with self._lock:
                self.results[result.result_id] = result
            return research_result_payload(result)
        if action in {"pause", "stop", "resume"}:
            command_key = payload["command_key"]
            return getattr(runtime, action)(command_key)
        if action == "accept":
            with self._lock:
                result = self.results[payload["result_id"]]
            return runtime.accept_intent(result, instrument_id=payload["instrument_id"],
                target_date=payload["target_date"], policy_id=payload["policy_id"], calendar_id=payload["calendar_id"])
        # Event confirmation is deliberately a trusted data-coordinator method,
        # never arbitrary JSON supplied by the webpage.
        raise ValueError("ACTION_UNAVAILABLE")

    # ------------------------------------------------------------------
    # B6: backtest workbench actions (PLAN contract C1).
    # The runner is the sole backtest-domain authority (B5); this layer only
    # normalizes the wire payload, drives the runner and maps the runner's
    # refusal codes onto the web error surface.  It never touches data/profile
    # and never fabricates a backtest field.
    # ------------------------------------------------------------------

    BACKTEST_RUN_PAYLOAD_KEYS = {
        "request_key", "symbols", "universe", "start_date", "end_date",
        "initial_cash", "clock_speed", "data_binding_id", "notes",
        "strategy_config", "minute_dataset_id",
    }

    def _minute_replay_import_store(self):
        from aq_next.data.minute_replay_imports import (
            MinuteReplayImportError,
            MinuteReplayImportStore,
        )

        lease = self._profile_lease
        if lease is None:
            raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_REQUIRED")
        with self._lock:
            if self._minute_replay_import_store_instance is None:
                self._minute_replay_import_store_instance = MinuteReplayImportStore(
                    self.root, profile_lease=lease,
                )
            return self._minute_replay_import_store_instance

    def _minute_replay_import(self, payload):
        if self._profile_lease is None:
            from aq_next.data.minute_replay_imports import MinuteReplayImportError

            raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_REQUIRED")
        summary = self._minute_replay_import_store().import_dataset(payload)
        return {"dataset": summary}

    def _minute_replay_list(self, payload):
        if type(payload) is not dict or payload:
            from aq_next.data.minute_replay_imports import MinuteReplayImportError

            raise MinuteReplayImportError("MINUTE_REPLAY_LIST_REQUEST_INVALID")
        if self._profile_lease is None:
            from aq_next.data.minute_replay_imports import MinuteReplayImportError

            raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_REQUIRED")
        return {"datasets": self._minute_replay_import_store().list_datasets()}

    def _backtest_runner(self):
        from aq_next.backtest_runner import BacktestRunner

        # Construction performs registry recovery and retention checks. Keep
        # the lazy initialization under the Workbench lock so concurrent
        # status/submit requests cannot create multiple runners for one root.
        with self._lock:
            if self._backtest_runner_instance is None:
                team_options = {}
                if self._profile_lease is not None and self.budget_client_factory is None:
                    configuration_factory, resources_factory = self._backtest_team_factories()
                    team_options = {
                        "research_team_configuration_factory": configuration_factory,
                        "research_team_resources_factory": resources_factory,
                        "model_source_profile": self.root,
                        "model_source_lease": self._profile_lease,
                    }
                runner = BacktestRunner(
                    data_root=self.root,
                    profile_lease=self._profile_lease,
                    # A1CLOSE: product model wiring (see the factory method);
                    # controlled tests inject their own stub factory instead.
                    budget_client_factory=self.budget_client_factory,
                    market_paper_source=self.application,
                    **team_options,
                )
                self._backtest_runner_instance = runner
                for backtest_id in runner.recover_orphans():
                    self._recovery_errors.append(
                        "BACKTEST_RUN_RECOVERED_ORPHANED_LEASE " + backtest_id
                    )
                    runner.enforce_retention()
            return self._backtest_runner_instance

    def _backtest_team_factories(self):
        """Late-bound host factories; no model/credential read at submission."""
        def require_context(context):
            from aq_next.backtest_runner import BacktestRunner

            backtest_id = context["backtest_id"]
            BacktestRunner._require_run_dir_name(backtest_id)
            source_lease = self._profile_lease
            child_lease = context["profile_lease"]
            expected = (self.root / "backtest" / backtest_id).resolve(strict=True)
            if (type(source_lease) is not ProfileLease or type(child_lease) is not ProfileLease
                    or Path(context["profile_dir"]).resolve(strict=True) != expected
                    or child_lease.profile_root.resolve(strict=True) != expected
                    or source_lease.profile_root.resolve(strict=True) != self.root.resolve(strict=True)
                    or child_lease is source_lease):
                raise ValueError("BACKTEST_TEAM_PROFILE_BINDING_INVALID")
            source_lease.assert_owner()
            child_lease.assert_owner()

        def configuration_factory(*, base_configuration, **context):
            from aq_next.backtest_runner import replay_team_source_contract_ids
            from aq_next.paper_bootstrap import _build_current_config4_team_role_routes
            from aq_next.providers.configured_model import configured_provider_id
            from aq_next.providers.settings import LLMSettingsStore
            from aq_next.research.replay_team import replay_team_configuration_fields

            require_context(context)
            with self._profile_lease.operation():
                public = LLMSettingsStore(
                    self.root, profile_lease=self._profile_lease,
                )._legacy_config()
                if public.get("enabled") is not True:
                    raise ValueError("BACKTEST_MODEL_UNCONFIGURED")
                provider = configured_provider_id(public.get("provider_type"), public.get("protocol"))
                if provider is None:
                    raise ValueError("BACKTEST_MODEL_UNCONFIGURED")
                # Model capability metadata is observed now, never at the
                # historical task timestamp. No protected credential is read.
                from datetime import datetime, timezone
                routes = _build_current_config4_team_role_routes(
                    self.root, self._profile_lease,
                    observed_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                )
            sources = replay_team_source_contract_ids(
                context["market_data"], profile_dir=context["profile_dir"],
                profile_lease=context["profile_lease"],
            )
            return replay_team_configuration_fields(
                account_id=context["account_id"],
                source_configuration={
                    "research_team_role_spec_version": "research-team-roles@2",
                    "team_role_routes": routes, "model_name": public.get("quick_model"),
                    "model_provider_id": provider,
                },
                minute_bar_source_provider_contract_ids=sources,
            )

        def resources_factory(*, configuration, **context):
            from aq_next.paper_runtime_resources import build_replay_team_model_resources

            require_context(context)
            return build_replay_team_model_resources(
                context["profile_dir"], configuration,
                profile_lease=context["profile_lease"],
                model_source_profile=self.root, model_source_lease=self._profile_lease,
                replay_clock=context["replay_clock"], backtest_id=context["backtest_id"],
            )

        return configuration_factory, resources_factory

    def _backtest_model_client_factory(self):
        # A1CLOSE: product model wiring for backtest research.  The
        # controlled/replay contract (D2) is fulfilled by the
        # BACKTEST_REPLAY_STUB wiring in tests/fixtures; the product UI must
        # hand the assembled run a real budgeted client built from the
        # user's configured model, or refuse up front. Reuse the original
        # configured protocol/endpoint authority, including native providers
        # and explicitly configured local services without authentication.
        from aq_next.providers.budgeted import (
            BudgetedProviderError,
            BudgetStore,
        )
        from aq_next.providers.configured_model import (
            ConfiguredModelCapability, ConfiguredModelError, configured_provider_id,
        )
        from aq_next.providers.settings import LLMSettingsStore

        def factory(profile, spec):
            del spec  # the runner declares the grant id; identity derives below
            grant_id = "backtest-model@1"
            config = None
            api_key = ""
            try:
                config, api_key = LLMSettingsStore(
                    self.root, profile_lease=self._profile_lease,
                ).connection_settings()
            except Exception as exc:
                raise ValueError("BACKTEST_MODEL_UNCONFIGURED") from exc
            if configured_provider_id(
                getattr(config, "provider_type", None), getattr(config, "protocol", None),
            ) is None:
                raise ValueError("BACKTEST_MODEL_UNCONFIGURED")
            if (not bool(getattr(config, "enabled", False))) or (
                getattr(config, "deployment", None) != "USER_CONFIGURED_LOCAL"
                and not api_key
            ):
                raise ValueError("BACKTEST_MODEL_UNCONFIGURED")
            store = BudgetStore(
                Path(profile) / "model-budget.sqlite3",
                profile_lease=self._profile_lease,
            )
            try:
                return ConfiguredModelCapability(config, api_key).create_usage_client(
                    store=store, grant_id=grant_id, grant_version=1,
                    account_id="backtest-model-account",
                )
            except BudgetedProviderError as exc:
                if exc.code == "GRANT_REVOKED":
                    raise
                raise ValueError("BACKTEST_MODEL_BUDGET_INVALID") from exc
            except ConfiguredModelError as exc:
                raise ValueError("BACKTEST_MODEL_BUDGET_INVALID") from exc

        return factory

    @staticmethod
    def _backtest_error(exc: Exception) -> ValueError:
        from aq_next.backtest_runner import (
            BACKTEST_RUN_INTERNAL,
            BacktestRequestError,
            BacktestRunInternalError,
        )

        if isinstance(exc, BacktestRequestError):
            if exc.code == BACKTEST_RUN_INTERNAL:
                raise RuntimeError(str(exc)) from exc
            # Flatten the subcode into the text (the web layer answers with
            # str(exc)) and keep code/subcode readable on the error object for
            # programmatic consumers.
            detail = str(exc)
            if exc.subcode:
                detail = f"{detail} [{exc.subcode}]"
            error = ValueError(detail)
            error.code = exc.code
            error.subcode = exc.subcode
            return error
        if isinstance(exc, BacktestRunInternalError):
            return ValueError(BACKTEST_RUN_INTERNAL)
        return ValueError(BACKTEST_RUN_INTERNAL)

    def _backtest_run(self, payload):
        # The direct standalone/validation workbench keeps the historical
        # synchronous submit-then-start behavior.  A product workbench with a
        # ProfileLease uses the split prepare/worker path in
        # _execute_with_profile_admission above.
        if self._profile_lease is not None:
            raise ValueError("BACKTEST_SUBMISSION_ADMISSION_REQUIRED")
        from aq_next.backtest_runner import (
            DEFAULT_CLOCK_SPEED,
            REPLAY_CLOCK_SPEED_INVALID,
        )

        if type(payload) is not dict or not payload:
            raise ValueError("BACKTEST_REQUEST_INVALID")
        unknown = set(payload) - self.BACKTEST_RUN_PAYLOAD_KEYS
        if unknown or not {"symbols", "start_date", "end_date", "initial_cash"}.issubset(payload):
            raise ValueError("BACKTEST_REQUEST_INVALID")
        if "universe" in payload and payload["universe"] != "EXPLICIT":
            raise ValueError("BACKTEST_REQUEST_INVALID")
        if "clock_speed" in payload and (
            isinstance(payload["clock_speed"], bool)
            or not isinstance(payload["clock_speed"], (int, float))
        ):
            # Shape-first refusal: the runner validates the range [1, 7200]
            # and raises its own REPLAY_CLOCK_SPEED_INVALID for values inside
            # the JSON-number space but outside the band.
            raise ValueError(REPLAY_CLOCK_SPEED_INVALID)
        if "notes" in payload and (
            not isinstance(payload["notes"], str) or len(payload["notes"]) > 200
        ):
            raise ValueError("BACKTEST_REQUEST_INVALID")
        self._runtime_status()
        runner = self._backtest_runner()
        try:
            submitted = runner.submit(
                symbols=payload["symbols"],
                start_date=payload["start_date"],
                end_date=payload["end_date"],
                initial_cash=payload["initial_cash"],
                # C1-A default: absent clock_speed means the contract default
                # (600), not a None that would fail the runner's number check.
                clock_speed=payload.get("clock_speed", DEFAULT_CLOCK_SPEED),
                data_binding_id=payload.get("data_binding_id", "EFINANCE"),
                request_key=payload.get("request_key"),
                notes=payload.get("notes", ""),
                strategy_config=payload.get("strategy_config"),
            )
        except Exception as exc:
            raise self._backtest_error(exc) from exc
        # A1CLOSE: fail-closed model gate, after the parameter contract
        # (parameter refusals stay byte-identical) and before any drive
        # thread starts.  A product submission without a real, enabled,
        # secret-backed model configuration is refused synchronously
        # instead of failing inside the drive thread; a runner with an
        # injected factory (controlled test wiring) passes untouched.
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

        if (submitted.get("requested_strategy_version") != MARKET_PAPER_STRATEGY
                and runner.budget_client_factory is None
                and runner.research_team_configuration_factory is None):
            raise ValueError("BACKTEST_MODEL_UNCONFIGURED")
        stop_event = threading.Event()
        record = {
            "runner": runner,
            "ticket": None,
            "backtest_id": submitted["backtest_id"],
            "stop_event": stop_event,
            "thread": None,
            "lease_scope_status": "NOT_APPLICABLE",
            "submission_state": "COMMITTED",
            "stop_sent": False,
        }
        with self._lock:
            self._backtest_stops[submitted["backtest_id"]] = stop_event
            runner_ref = runner
            self._close_workers[submitted["backtest_id"]] = record
        thread = threading.Thread(
            target=self._tracked_standalone_backtest,
            args=(record, runner_ref, submitted["backtest_id"], stop_event),
            name="backtest-run-" + submitted["backtest_id"],
            daemon=True,
        )
        record["thread"] = thread
        try:
            thread.start()
        except BaseException:
            record["submission_state"] = "START_FAILED"
            raise ValueError("BACKTEST_WORKER_START_FAILED")
        return submitted

    def _tracked_standalone_backtest(self, record, runner, backtest_id, stop_event):
        try:
            if self._close_admission is None:
                self._backtest_drive(runner, backtest_id, stop_event)
                return
            generation, _deadline = self._close_admission.current_capabilities()
            with self._close_admission.enter(
                "WORKBENCH", "WORKBENCH_DRAIN", close_generation=generation
            ):
                self._backtest_drive(runner, backtest_id, stop_event)
        finally:
            record["driver_done"] = True

    def _prepare_backtest_submission(self, payload):
        from aq_next.backtest_runner import (
            DEFAULT_CLOCK_SPEED,
            REPLAY_CLOCK_SPEED_INVALID,
        )

        if type(payload) is not dict or not payload:
            raise ValueError("BACKTEST_REQUEST_INVALID")
        unknown = set(payload) - self.BACKTEST_RUN_PAYLOAD_KEYS
        if unknown or not {"symbols", "start_date", "end_date", "initial_cash"}.issubset(payload):
            raise ValueError("BACKTEST_REQUEST_INVALID")
        if "universe" in payload and payload["universe"] != "EXPLICIT":
            raise ValueError("BACKTEST_REQUEST_INVALID")
        if "clock_speed" in payload and (
            isinstance(payload["clock_speed"], bool)
            or not isinstance(payload["clock_speed"], (int, float))
        ):
            raise ValueError(REPLAY_CLOCK_SPEED_INVALID)
        if "notes" in payload and (
            not isinstance(payload["notes"], str) or len(payload["notes"]) > 200
        ):
            raise ValueError("BACKTEST_REQUEST_INVALID")
        resolved_dataset = None
        if "minute_dataset_id" in payload:
            if (
                type(payload["minute_dataset_id"]) is not str
                or not payload["minute_dataset_id"]
                or len(payload["minute_dataset_id"]) > 160
                or not all(
                    char.isascii() and (char.isalnum() or char in "_-")
                    for char in payload["minute_dataset_id"]
                )
            ):
                from aq_next.data.minute_replay_imports import MinuteReplayImportError

                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_ID_INVALID")
            resolved_dataset = self._minute_replay_import_store().resolve(
                payload["minute_dataset_id"]
            )
        runner = self._backtest_runner()
        try:
            ticket = runner.prepare_submission(
                symbols=payload["symbols"],
                start_date=payload["start_date"],
                end_date=payload["end_date"],
                initial_cash=payload["initial_cash"],
                clock_speed=payload.get("clock_speed", DEFAULT_CLOCK_SPEED),
                data_binding_id=payload.get("data_binding_id", "EFINANCE"),
                request_key=payload.get("request_key"),
                notes=payload.get("notes", ""),
                strategy_config=payload.get("strategy_config"),
                minute_dataset_id=(
                    resolved_dataset.dataset_id if resolved_dataset is not None else None
                ),
                minute_dataset_digest=(
                    resolved_dataset.content_digest if resolved_dataset is not None else None
                ),
                minute_replay_input=(
                    resolved_dataset.dataset if resolved_dataset is not None else None
                ),
            )
        except Exception as exc:
            raise self._backtest_error(exc) from exc
        # Validate the request before reporting an unavailable model.  The
        # prepared ticket is memory-only; abandon it on the readiness refusal
        # so no submission identity remains reserved and no run is published.
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

        if (getattr(ticket, "requested_strategy_version", None) != MARKET_PAPER_STRATEGY
                and runner.budget_client_factory is None
                and runner.research_team_configuration_factory is None):
            try:
                runner.abandon_submission(ticket)
            except Exception as exc:
                raise self._backtest_error(exc) from exc
            raise ValueError("BACKTEST_MODEL_UNCONFIGURED")
        with self._lock:
            self._backtest_submissions[ticket.backtest_id] = (runner, ticket)
        return runner, ticket

    @staticmethod
    def _unknown_backtest_submission_status(submission_id, *, request_key=None):
        from aq_next.backtest_runner import EVIDENCE_LABEL

        if not isinstance(submission_id, str) or not submission_id.strip() or len(submission_id) > 96:
            raise ValueError("BACKTEST_SUBMISSION_STATUS_REQUEST_INVALID")
        return {
            "submission_id": submission_id,
            "submission_status": "UNKNOWN",
            "status": "SUBMISSION_UNKNOWN",
            "backtest_id": None,
            "candidate_backtest_id": submission_id,
            "request_key": request_key,
            "receipt": None,
            "evidence_label": EVIDENCE_LABEL,
        }

    def _backtest_submission_status(self, payload):
        from aq_next.backtest_runner import EVIDENCE_LABEL

        if type(payload) is not dict or set(payload) != {"submission_id"}:
            raise ValueError("BACKTEST_SUBMISSION_STATUS_REQUEST_INVALID")
        submission_id = payload["submission_id"]
        if not isinstance(submission_id, str) or not submission_id.strip() or len(submission_id) > 96:
            raise ValueError("BACKTEST_SUBMISSION_STATUS_REQUEST_INVALID")
        if self._profile_lease is None:
            raise ValueError("BACKTEST_SUBMISSION_ADMISSION_REQUIRED")
        with self._lock:
            prepared = self._backtest_submissions.get(submission_id)
        if prepared is None:
            return self._unknown_backtest_submission_status(submission_id)
        runner, ticket = prepared
        try:
            state = runner.submission_status(ticket)
        except Exception:
            return self._unknown_backtest_submission_status(
                submission_id, request_key=ticket.request_key
            )
        submission_status = state.get("submission_status")
        receipt = state.get("receipt")
        actual_id = receipt.get("backtest_id") if type(receipt) is dict else None
        if (
            submission_status == "COMMITTED"
            and isinstance(actual_id, str)
            and actual_id.strip()
        ):
            public_status = "SUBMISSION_COMMITTED"
            backtest_id = actual_id
        elif submission_status in {"PREPARED", "COMMITTING"}:
            public_status = "SUBMISSION_PENDING"
            backtest_id = None
            receipt = None
        else:
            submission_status = "UNKNOWN"
            public_status = "SUBMISSION_UNKNOWN"
            backtest_id = None
            receipt = None
        return {
            "submission_id": submission_id,
            "submission_status": submission_status,
            "status": public_status,
            "backtest_id": backtest_id,
            "candidate_backtest_id": ticket.backtest_id,
            "request_key": ticket.request_key,
            "receipt": receipt,
            "evidence_label": EVIDENCE_LABEL,
        }

    def _backtest_pending_response(self, runner, ticket):
        from aq_next.backtest_runner import EVIDENCE_LABEL

        try:
            state = runner.submission_status(ticket)
        except Exception:
            return self._unknown_backtest_submission_status(
                ticket.backtest_id, request_key=ticket.request_key
            )
        submission_status = state.get("submission_status")
        if submission_status == "COMMITTED" and type(state.get("receipt")) is dict:
            actual_id = state["receipt"].get("backtest_id")
            if isinstance(actual_id, str) and actual_id.strip():
                return state["receipt"]
        if submission_status in {"PREPARED", "COMMITTING"}:
            public_status = "SUBMISSION_PENDING"
        else:
            submission_status = "UNKNOWN"
            public_status = "SUBMISSION_UNKNOWN"
        return {
            "submission_id": ticket.backtest_id,
            "submission_status": submission_status,
            "status": public_status,
            "backtest_id": None,
            "candidate_backtest_id": ticket.backtest_id,
            "request_key": ticket.request_key,
            "receipt": None,
            "evidence_label": EVIDENCE_LABEL,
            "poll_hint": "backtest_submission_status",
        }

    def _forget_prepared_backtest_submission(self, ticket):
        with self._lock:
            current = self._backtest_submissions.get(ticket.backtest_id)
            if current is not None and current[1] is ticket:
                self._backtest_submissions.pop(ticket.backtest_id, None)

    def _launch_admitted_backtest(self, runner, ticket):
        """Commit and drive a prepared run only after worker admission.

        The parent waits without holding a ProfileLease admission or the
        Workbench lock.  Its proceed signal is an in-memory handshake; no
        RUNNING entry exists until the admitted worker calls commit_submission.
        """
        from aq_next.persistence.profile_lease import ProfileLeaseError

        lease = self._profile_lease
        if lease is None:
            raise ValueError("BACKTEST_SUBMISSION_ADMISSION_REQUIRED")
        record = {
            "runner": runner,
            "ticket": ticket,
            "backtest_id": None,
            "stop_event": threading.Event(),
            "thread": None,
            "lease_scope_status": "NOT_ENTERED",
            "submission_state": "PREPARED",
            "stop_sent": False,
            "deduplicated": False,
        }
        with self._lock:
            self._close_workers[ticket.backtest_id] = record
        stop_event = threading.Event()
        admitted = threading.Event()
        proceed = threading.Event()
        receipt_ready = threading.Event()
        state_lock = threading.Lock()
        state = {"proceed": False, "receipt": None, "error": None}
        record["stop_event"] = stop_event

        @contextmanager
        def tracked_lease_operation():
            with lease.operation():
                record["lease_scope_status"] = "ACTIVE"
                yield
            record["lease_scope_status"] = "EXITED"

        def worker():
            try:
                with tracked_lease_operation():
                    if self._close_admission is not None:
                        self._close_admission.recheck_current_scope()
                    admitted.set()
                    if not proceed.wait(BACKTEST_WORKER_HANDSHAKE_SECONDS):
                        try:
                            runner.abandon_submission(ticket)
                            record["submission_state"] = "ABANDONED"
                        except Exception:
                            record["submission_state"] = "SUBMISSION_OUTCOME_UNKNOWN"
                        self._forget_prepared_backtest_submission(ticket)
                        with state_lock:
                            state["error"] = ValueError("BACKTEST_WORKER_PARENT_TIMEOUT")
                        receipt_ready.set()
                        return
                    with state_lock:
                        should_commit = state["proceed"]
                    if not should_commit:
                        try:
                            runner.abandon_submission(ticket)
                            record["submission_state"] = "ABANDONED"
                        except Exception:
                            record["submission_state"] = "SUBMISSION_OUTCOME_UNKNOWN"
                        self._forget_prepared_backtest_submission(ticket)
                        return

                    if self._close_admission is not None:
                        self._close_admission.recheck_current_scope()

                    selected_minute_input = getattr(ticket, "minute_replay_input", None)
                    if getattr(ticket, "minute_dataset_id", None) is not None:
                        from aq_next.data.minute_replay_imports import MinuteReplayImportError

                        try:
                            worker_dataset = self._minute_replay_import_store().resolve(
                                ticket.minute_dataset_id
                            )
                            if worker_dataset.content_digest != ticket.minute_dataset_digest:
                                raise MinuteReplayImportError(
                                    "MINUTE_REPLAY_DATASET_CONTENT_CHANGED"
                                )
                            selected_minute_input = worker_dataset.dataset
                        except Exception as exc:
                            try:
                                runner.abandon_submission(ticket)
                                record["submission_state"] = "ABANDONED"
                            except Exception:
                                record["submission_state"] = "SUBMISSION_OUTCOME_UNKNOWN"
                            self._forget_prepared_backtest_submission(ticket)
                            with state_lock:
                                state["error"] = exc
                            receipt_ready.set()
                            return

                    submitted = runner.commit_submission(ticket)
                    backtest_id = submitted["backtest_id"]
                    deduplicated = submitted.get("deduplicated") is True
                    record["backtest_id"] = backtest_id
                    record["deduplicated"] = deduplicated
                    record["submission_state"] = "DEDUPLICATED" if deduplicated else "COMMITTED"
                    if not deduplicated:
                        with self._lock:
                            self._backtest_stops[backtest_id] = stop_event
                    with state_lock:
                        state["receipt"] = submitted
                    receipt_ready.set()
                    # Keep run, terminalization, retention and stop-map cleanup
                    # inside this same operation admission. An idempotency hit
                    # refers to a run already owned by another worker; never
                    # start a second driver for that same durable identity.
                    if not deduplicated:
                        if hasattr(ticket, "minute_replay_input"):
                            self._backtest_drive(
                                runner, backtest_id, stop_event,
                                minute_replay_input=selected_minute_input,
                                minute_replay_input_bound=True,
                            )
                        else:
                            self._backtest_drive(runner, backtest_id, stop_event)
            except BaseException as exc:
                with state_lock:
                    state["error"] = exc
                admitted.set()
                receipt_ready.set()

        original_worker = worker

        def tracked_worker():
            gate = self._close_admission
            if gate is None:
                original_worker()
                return
            generation, _deadline = gate.current_capabilities()
            if generation is not None:
                try:
                    runner.abandon_submission(ticket)
                    record["submission_state"] = "ABANDONED"
                except Exception:
                    record["submission_state"] = "SUBMISSION_OUTCOME_UNKNOWN"
                with state_lock:
                    state["error"] = ValueError("PAPER_CLOSE_ADMISSION_LATCHED")
                admitted.set()
                receipt_ready.set()
                return
            try:
                with gate.enter("WORKBENCH", "WORKBENCH_DRAIN"):
                    original_worker()
            except BaseException as exc:
                with state_lock:
                    state["error"] = exc
                admitted.set()
                receipt_ready.set()
            finally:
                if record["lease_scope_status"] == "ACTIVE":
                    record["lease_scope_status"] = "UNVERIFIED"

        thread = threading.Thread(
            target=tracked_worker,
            name="backtest-submit-" + str(getattr(ticket, "backtest_id", "prepared")),
            daemon=True,
        )
        record["thread"] = thread
        try:
            thread.start()
        except BaseException as exc:
            try:
                runner.abandon_submission(ticket)
            except Exception:
                pass
            self._forget_prepared_backtest_submission(ticket)
            raise ValueError("BACKTEST_WORKER_START_FAILED") from exc

        if not admitted.wait(BACKTEST_WORKER_HANDSHAKE_SECONDS):
            # No worker admission was observed.  Releasing this event makes a
            # late-scheduled worker abandon its ticket before commit.
            proceed.set()
            try:
                runner.abandon_submission(ticket)
            except Exception:
                pass
            self._forget_prepared_backtest_submission(ticket)
            raise ValueError("BACKTEST_WORKER_ADMISSION_TIMEOUT")

        with state_lock:
            admission_error = state["error"]
        if admission_error is not None:
            try:
                runner.abandon_submission(ticket)
            except Exception:
                pass
            self._forget_prepared_backtest_submission(ticket)
            if isinstance(admission_error, ProfileLeaseError):
                raise ValueError(admission_error.code) from admission_error
            raise ValueError(str(admission_error)) from admission_error

        with state_lock:
            state["proceed"] = True
        proceed.set()
        # Keep the HTTP/request path bounded after authorization.  The ticket
        # remains owned by this Workbench and the client polls its read-only
        # submission id; never abandon or re-submit once proceed was sent.
        if not receipt_ready.wait(BACKTEST_WORKER_HANDSHAKE_SECONDS):
            return self._backtest_pending_response(runner, ticket)
        with state_lock:
            error = state["error"]
            receipt = state["receipt"]
        if error is not None:
            return self._backtest_pending_response(runner, ticket)
        if receipt is None:
            return self._backtest_pending_response(runner, ticket)
        return receipt

    def _backtest_drive(
        self, runner, backtest_id, stop_event, *,
        minute_replay_input=None, minute_replay_input_bound=False,
    ):
        try:
            run_kwargs = {"stop_requested": stop_event}
            if minute_replay_input_bound:
                run_kwargs["minute_replay_input"] = minute_replay_input
            runner.run(backtest_id, **run_kwargs)
        except Exception as exc:
            # The registry/report path is the authority for the run outcome;
            # the thread itself must never crash the process and the failure
            # must stay visible through backtest_status.
            print("BACKTEST_RUN_THREAD_FAILED", backtest_id, type(exc).__name__)
        finally:
            try:
                runner.enforce_retention()
            except Exception:
                print("BACKTEST_RETENTION_ENFORCE_FAILED", backtest_id)
            with self._lock:
                self._backtest_stops.pop(backtest_id, None)
                for record in self._close_workers.values():
                    if record.get("backtest_id") == backtest_id:
                        record["driver_done"] = True

    def _restore_attempt_history_page(self, payload):
        """Read one profile-bound, immutable restore-attempt history page."""
        if type(payload) is not dict or not set(payload).issubset({"cursor", "limit"}):
            raise ValueError("PROFILE_RESTORE_ATTEMPT_REQUEST_INVALID")
        if self.application is None:
            raise ValueError("PROFILE_RESTORE_ATTEMPT_IDENTITY_UNAVAILABLE")
        from aq_next.paper_application import require_issued_paper_application
        from aq_next.persistence.profile_restore_attempt_history import (
            ProfileRestoreAttemptHistoryError,
            query_attempts,
        )
        try:
            application = require_issued_paper_application(self.application)
            identity = application._safe15_identity()
        except Exception:
            raise ValueError("PROFILE_RESTORE_ATTEMPT_IDENTITY_UNAVAILABLE") from None
        profile_id = identity.get("profile_id") if type(identity) is dict else None
        if type(profile_id) is not str or not profile_id:
            raise ValueError("PROFILE_RESTORE_ATTEMPT_IDENTITY_UNAVAILABLE")
        try:
            page = query_attempts(
                target_profile_id=profile_id,
                cursor=payload.get("cursor"),
                limit=payload.get("limit", 100),
            )
        except ProfileRestoreAttemptHistoryError as exc:
            raise ValueError(exc.code) from None
        expected = {
            "schema_id", "profile_id", "through_seq", "through_digest", "events", "next_cursor",
        }
        if (
            type(page) is not dict or set(page) != expected
            or page.get("schema_id") != "AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1"
            or page.get("profile_id") != profile_id
            or type(page.get("through_seq")) is not int or page["through_seq"] < 0
            or (page.get("through_digest") is not None and type(page.get("through_digest")) is not str)
            or type(page.get("events")) is not list
            or type(page.get("next_cursor")) not in {str, type(None)}
        ):
            raise ValueError("PROFILE_RESTORE_ATTEMPT_PAGE_INVALID")
        return {**page, "execution_authority": False}

    def _finance_archive_page(self, payload):
        from aq_next.persistence.finance_archive_refs import (
            FinanceArchiveReferenceError,
            finance_archive_page,
        )
        from aq_next.persistence.ledger import PaperLedgerStore

        allowed = {"cursor", "through_seq", "through_digest", "account_id", "limit"}
        if type(payload) is not dict or not set(payload).issubset(allowed):
            raise ValueError("FINANCE_ARCHIVE_INPUT_INVALID")
        runtime = self.application._runtime if self.application is not None else self.runtime
        ledger = getattr(runtime, "_ledger", None)
        if type(ledger) is not PaperLedgerStore:
            raise ValueError("FINANCE_ARCHIVE_OWNER_INVALID")
        try:
            return finance_archive_page(ledger, **payload)
        except FinanceArchiveReferenceError as exc:
            raise ValueError(exc.code) from exc

    def _backtest_archive_reader(self):
        from aq_next.backtest_runner import BacktestRunner

        runner = self._backtest_runner_instance
        if runner is not None:
            if type(runner) is not BacktestRunner:
                raise ValueError("BACKTEST_RUNNER_OWNER_INVALID")
            return runner
        # The regular factory recovers orphaned runs and enforces retention.
        # Archived Replay must remain read-only, including on the first visit.
        return BacktestRunner(
            data_root=self.root,
            profile_lease=self._profile_lease,
            budget_client_factory=self.budget_client_factory,
        )

    def _backtest_archived_list(self, payload):
        if type(payload) is not dict or payload:
            raise ValueError("BACKTEST_REQUEST_INVALID")
        runner = self._backtest_archive_reader()
        try:
            reports = runner.archived_reports()
        except Exception as exc:
            raise self._backtest_error(exc) from exc
        return {"evidence_label": "CONTROLLED/REPLAY", "reports": reports}

    def _backtest_archived_report(self, payload):
        if type(payload) is not dict or set(payload) != {"backtest_id"}:
            raise ValueError("BACKTEST_REQUEST_INVALID")
        runner = self._backtest_archive_reader()
        try:
            return runner.archived_report(payload["backtest_id"])
        except Exception as exc:
            raise self._backtest_error(exc) from exc

    def _optimization_backtest_status(self, backtest_id):
        """Keep original optimization runs readable after terminal retention."""
        try:
            return self._backtest_status({"backtest_id": backtest_id})
        except Exception as exc:
            if getattr(exc, "code", None) != "BACKTEST_RUN_NOT_FOUND":
                raise
        # Retention moves terminal runs to the original archive. The existing
        # reader validates its entry and report; absence is never permission to
        # submit a replacement run or infer successful completion.
        report = self._backtest_archived_report({"backtest_id": backtest_id})
        if (
            type(report) is not dict
            or report.get("backtest_id") != backtest_id
            or report.get("status") not in {"COMPLETED", "FAILED", "STOPPED"}
        ):
            raise ValueError("BACKTEST_ARCHIVED_STATUS_INVALID")
        return {
            "backtest_id": backtest_id,
            "status": report["status"],
            "failure_code": report.get("failure_code"),
        }

    def _backtest_status(self, payload):
        if type(payload) is not dict or set(payload) != {"backtest_id"}:
            raise ValueError("BACKTEST_REQUEST_INVALID")
        # Polling is a read, including after restart and through optimization.
        # Only an execution owner may recover orphaned runs or apply retention;
        # a cold status request must preserve the original recorded state.
        runner = self._backtest_archive_reader()
        try:
            return runner.status(payload["backtest_id"])
        except Exception as exc:
            raise self._backtest_error(exc) from exc

    def _backtest_report(self, payload):
        if type(payload) is not dict or set(payload) != {"backtest_id"}:
            raise ValueError("BACKTEST_REQUEST_INVALID")
        # Viewing an existing report must not initialize the mutating runner
        # factory, recover orphaned runs, or move terminal runs into retention.
        # Reuse a live owner when present, otherwise construct the same bound
        # read-only reader used by archived reports.
        runner = self._backtest_archive_reader()
        try:
            return runner.report(payload["backtest_id"])
        except Exception as exc:
            raise self._backtest_error(exc) from exc

    def _backtest_stop(self, payload):
        if type(payload) is not dict or not isinstance(payload.get("command_key"), str) or not payload["command_key"].strip():
            raise ValueError("BACKTEST_REQUEST_INVALID")
        backtest_id = payload.get("backtest_id")
        runner = self._backtest_runner()
        with self._lock:
            stop_event = self._backtest_stops.get(backtest_id)
        if stop_event is not None:
            stop_event.set()
        try:
            status = runner.status(backtest_id)
        except Exception as exc:
            raise self._backtest_error(exc) from exc
        if stop_event is None:
            if status["status"] == "RUNNING":
                # A durable RUNNING row is not a process-local cancellation
                # receiver. Do not acknowledge a stop that nobody received.
                raise ValueError("BACKTEST_STOP_OWNER_UNAVAILABLE")
            raise ValueError("BACKTEST_RUN_NOT_FOUND")
        return {
            "backtest_id": backtest_id,
            "status": status["status"],
            "stop_accepted": True,
            "stop_requested": True,
            "evidence_label": "CONTROLLED/REPLAY",
            "command_key": payload["command_key"],
        }

    @staticmethod
    def _request_scheduled_research(application, payload):
        """Shared thin request adapter; safe before constructing a Workbench."""
        from aq_next.paper_application import require_issued_paper_application
        application = require_issued_paper_application(application)
        key = Workbench._command_key(payload, "RESEARCH_NOW_REQUEST_INVALID")
        if set(payload) != {"command_key"}:
            raise ValueError("RESEARCH_NOW_REQUEST_INVALID")
        try:
            return application.request_research_now(command_key=key)
        except Exception as exc:
            if getattr(exc, "code", None) == "ROUND_COOLDOWN_ACTIVE":
                raise RoundCooldownError(exc.code, next_run_at=getattr(exc, "next_run_at", None)) from exc
            raise

    def _research_with_graph(self, payload):
        if type(payload) is not dict:
            raise ValueError("GRAPH_RESEARCH_REQUEST_INVALID")
        required = {"command_key", "snapshot_id", "task_id", "expires_at", "symbols"}
        if set(payload) != required:
            raise ValueError("GRAPH_RESEARCH_REQUEST_INVALID")
        command_key = self._command_key(payload, "GRAPH_RESEARCH_REQUEST_INVALID")
        if not isinstance(payload["task_id"], str) or not payload["task_id"].strip():
            raise ValueError("GRAPH_RESEARCH_TASK_INVALID")
        if not isinstance(payload["symbols"], list) or not payload["symbols"]:
            raise ValueError("GRAPH_RESEARCH_SYMBOLS_INVALID")
        if any(not isinstance(symbol, str) or not symbol.strip() for symbol in payload["symbols"]):
            raise ValueError("GRAPH_RESEARCH_SYMBOL_INVALID")
        with self._lock:
            snapshot = self.snapshots.get(str(payload["snapshot_id"]))
        if snapshot is None:
            raise ValueError("GRAPH_RESEARCH_SNAPSHOT_NOT_FOUND")
        if not snapshot.research_eligible:
            raise ValueError("GRAPH_SNAPSHOT_NOT_RESEARCH_ELIGIBLE")
        runner = self.application.graph_runner
        self.graph_record_store.bind_execution(command_key, digest({
            "payload": payload, "snapshot_hash": snapshot.content_hash,
        }))
        records = []
        for symbol in payload["symbols"]:
            symbol = symbol.strip().upper()
            instrument_id = next((item.instrument_id for item in snapshot.instruments if item.symbol == symbol), symbol)
            record_id = GraphResearchRecord.execution_record_id(command_key, instrument_id)
            previous = self.graph_record_store.get(record_id)
            if previous is not None:
                if previous["status"] == "FAILED":
                    raise ValueError(previous["error"].split(":", 1)[0])
                records.append(previous)
                continue
            if runner is None:
                raise ValueError("GRAPH_LOCAL_CAPABILITY_NOT_READY")
            try:
                decision, evidence = runner.run(
                    snapshot=snapshot, symbol=symbol, execution_id=command_key,
                )
                record = GraphResearchRecord.from_decision(
                    snapshot=snapshot, decision=decision,
                    graph_evidence={**evidence, "task_id": payload["task_id"], "execution_id": command_key},
                )
            except Exception as exc:
                code = getattr(exc, "code", type(exc).__name__)
                if code in {"GRAPH_MODEL_REQUEST_ALREADY_RECORDED", "GRAPH_MODEL_DISPATCH_NOT_AUTHORIZED",
                            "GRAPH_RECOVERY_REQUIRED", "GRAPH_RECOVERY_BINDING_CONFLICT", "GRAPH_HTTP_RECEIPT_INVALID"}:
                    # A duplicate may arrive before the first graph has saved
                    # its final result. Never replace that result with failure.
                    previous = self.graph_record_store.get(record_id)
                    if previous is not None and previous["status"] == "COMPLETED":
                        records.append(previous)
                        continue
                    raise ValueError(str(code)) from exc
                # Persist only a stable code and exception type.  Exception
                # text can contain endpoint details or provider material and
                # must not enter the profile record or browser response.
                failed = GraphResearchRecord.from_failure(
                    snapshot=snapshot,
                    instrument_id=instrument_id,
                    graph_evidence={
                        "execution": "TRADINGAGENTS_GRAPH",
                        "controlled_tools": True,
                        "model_location": getattr(runner, "model_location", "UNKNOWN"),
                        "stage": "GRAPH_EXECUTION_ATTEMPTED",
                        "task_id": payload["task_id"],
                        "execution_id": command_key,
                    },
                    error=f"{code}:{type(exc).__name__}",
                )
                self.graph_record_store.put(failed)
                with self._lock:
                    self.graph_records = list(self.graph_record_store.list())
                raise ValueError(str(code)) from exc
            try:
                self.graph_record_store.put(record)
            except ValueError as exc:
                if str(exc) != "GRAPH_RECORD_IMMUTABILITY_VIOLATION":
                    raise
                # Another caller can commit this bound execution while this
                # caller resumes its completed checkpoint. Its timestamps and
                # replay counters differ; the first durable result stays final.
                previous = self.graph_record_store.get(record_id)
                if (previous is None or previous["status"] != "COMPLETED"
                        or previous["snapshot_hash"] != snapshot.content_hash
                        or previous["instrument_id"] != instrument_id
                        or previous["graph_evidence"].get("execution_id") != command_key
                        or previous["graph_evidence"].get("task_id") != payload["task_id"]):
                    raise
                records.append(previous)
                continue
            # Return the exact durable JSON representation on first use too;
            # dataclass tuples otherwise differ from lists loaded on replay.
            records.append(self.graph_record_store.get(record.record_id))
        with self._lock:
            self.graph_records = list(self.graph_record_store.list())
        return {"status": "COMPLETED", "graph_records": records}

    def _drain_agent_dispatch(self, timeout: float) -> bool:
        root = getattr(self, "root", None)
        lease = getattr(self, "_profile_lease", None)
        if root is None:
            return True

        from time import monotonic
        from aq_next.agent_task_dispatch import drain_owned_dispatch_center
        from aq_next.sandbox_scheduled_tasks import cancel_all_delivery_fallbacks

        deadline = monotonic() + timeout
        dispatch_drained = drain_owned_dispatch_center(root, timeout=timeout, profile_lease=lease)
        fallbacks_drained = cancel_all_delivery_fallbacks(
            profile_root=root, timeout=max(0.0, deadline - monotonic()),
        )
        return dispatch_drained and fallbacks_drained

    def close(self):
        if not self.personal_weixin.close():
            raise RuntimeError("PERSONAL_WEIXIN_SHUTDOWN_BUSY")
        if not self._drain_agent_dispatch(15.0):
            raise RuntimeError("AGENT_TASK_DISPATCH_SHUTDOWN_BUSY")
        from aq_next.sandbox_analytics import close_profile_risk_scans

        if not close_profile_risk_scans(self.root, 15.0):
            raise RuntimeError("RISK_SCAN_SHUTDOWN_BUSY")
        if self.application is not None:
            self.application.close()
        if self.validation_session is not None:
            self.validation_session.close()

    def drain_workers_bounded(
        self, *, close_generation: BootstrapCloseGeneration, deadline: CloseDeadline,
    ) -> WorkbenchDrainStatus:
        gate = self._close_admission
        if type(gate) is not PaperCloseAdmission:
            raise ValueError("PAPER_CLOSE_CAPABILITY_INVALID")
        try:
            gate.validate_bounded_capabilities(close_generation, deadline)
        except PaperCloseError as exc:
            raise ValueError(exc.code) from exc
        with self._lock:
            self._close_drain_latched = True
            records = tuple(self._close_workers.values())
            for record in records:
                stop_event = record.get("stop_event")
                if isinstance(stop_event, threading.Event) and not record.get("stop_sent"):
                    record["stop_sent"] = True
                    stop_event.set()

        dispatch_drained = self._drain_agent_dispatch(min(15.0, deadline.remaining_seconds()))
        threads = []
        for record in records:
            thread = record.get("thread")
            if isinstance(thread, threading.Thread) and thread not in threads:
                threads.append(thread)
        for thread in threads:
            if thread is threading.current_thread() or thread.ident is None or not thread.is_alive():
                continue
            remaining = deadline.remaining_seconds()
            if remaining <= 0:
                break
            thread.join(timeout=remaining)

        running_threads = sum(
            1 for thread in threads if thread.ident is not None and thread.is_alive()
        )
        nonterminal_runs = 0
        unknown_submissions = 0
        unverified_scopes = 0
        terminal_states = {"COMPLETED", "STOPPED", "FAILED"}
        driver_by_run = {}
        for record in records:
            run_id = record.get("backtest_id")
            if isinstance(run_id, str) and not record.get("deduplicated"):
                driver_by_run.setdefault(run_id, record)
        seen_runs = set()
        for record in records:
            state = record.get("submission_state")
            run_id = record.get("backtest_id")
            if state == "ABANDONED" and not run_id:
                pass
            elif not isinstance(run_id, str) or not run_id:
                if state in {"PREPARED", "START_FAILED", "SUBMISSION_OUTCOME_UNKNOWN", "COMMITTING"}:
                    unknown_submissions += 1
            else:
                if record.get("deduplicated"):
                    original = driver_by_run.get(run_id)
                    if original is None:
                        unknown_submissions += 1
                        continue
                    record = original
                if run_id not in seen_runs:
                    seen_runs.add(run_id)
                    runner = record.get("runner")
                    try:
                        status = runner.status(run_id)
                    except Exception:
                        status = None
                    run_state = status.get("status") if isinstance(status, dict) else None
                    if run_state not in terminal_states:
                        if run_state is None:
                            unknown_submissions += 1
                        else:
                            nonterminal_runs += 1
            thread = record.get("thread")
            if isinstance(thread, threading.Thread) and thread.is_alive():
                continue
            if self._profile_lease is not None and record.get("lease_scope_status") != "EXITED":
                unverified_scopes += 1

        reason = None
        if running_threads or not dispatch_drained:
            reason = "PAPER_CLOSE_DEADLINE"
        elif unverified_scopes:
            reason = "BACKTEST_SCOPE_UNVERIFIED"
        elif unknown_submissions:
            reason = "SUBMISSION_OUTCOME_UNKNOWN"
        elif nonterminal_runs:
            reason = "RUNNER_NONTERMINAL"
        elif getattr(self, "root", None) is not None:
            from aq_next.sandbox_analytics import close_profile_risk_scans

            if not close_profile_risk_scans(self.root, deadline.remaining_seconds()):
                reason = "PAPER_CLOSE_DEADLINE"
        state = "DRAINED" if reason is None else "BUSY"
        return WorkbenchDrainStatus(
            schema="AQN-PAPER-WORKBENCH-DRAIN/1",
            state=state,
            worker_count=len(records),
            running_threads=running_threads,
            nonterminal_runs=nonterminal_runs,
            unknown_submissions=unknown_submissions,
            unverified_scopes=unverified_scopes,
            reason_code=reason,
        )


_WORKBENCH_EXECUTE_UNGATED = Workbench.execute


def _workbench_execute_with_admission(self, action, payload):
    if action == "manual_order":
        raise ManualOrderPreviewRequiredError()
    gate = getattr(self, "_close_admission", None)
    if type(gate) is not PaperCloseAdmission:
        return _WORKBENCH_EXECUTE_UNGATED(self, action, payload)
    try:
        with gate.enter("WORKBENCH", "WORKBENCH_EXECUTE") as scope:
            scope.recheck()
            return _WORKBENCH_EXECUTE_UNGATED(self, action, payload)
    except PaperCloseError as exc:
        raise ValueError(exc.code) from exc


Workbench.execute = _workbench_execute_with_admission
