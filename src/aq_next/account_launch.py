"""Launch and reconnect one catalogued Paper account host at a time."""

from __future__ import annotations

from collections.abc import Callable, Mapping
import json
import math
import os
from pathlib import Path
import re
import subprocess
import threading
import time
from urllib.parse import urlsplit


class _AccountLaunchFailure(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


_ACCOUNT_LAUNCH_LOCK_GUARD = threading.Lock()
_ACCOUNT_LAUNCH_LOCKS: dict[tuple[str, str], threading.Lock] = {}
_ACCOUNT_LAUNCH_CHILDREN: dict[tuple[str, str], tuple[Path, object, bool]] = {}
_ACCOUNT_ATTACH_CHILDREN: dict[tuple[str, str], tuple[Path, object]] = {}
_COMPARISON_MONEY = re.compile(r"^[0-9]{1,18}\.[0-9]{2}$")
_COMPARISON_PNL = re.compile(r"^-?[0-9]{1,18}\.[0-9]{2}$")
_COMPARISON_LABEL = re.compile(r"^[A-Z][A-Z0-9_]{0,47}$")
_COMPARISON_SNAPSHOT_PATH = "/api/accounts/comparison-snapshot"
_COMPARISON_CURRENT_PATH = "/api/accounts/current"
_COMPARISON_SNAPSHOT_MAX_BYTES = 32 * 1024
_COMPARISON_CURRENT_MAX_BYTES = 8 * 1024
_COMPARISON_REQUEST_TIMEOUT_SECONDS = 1.0
COMPARISON_DEADLINE_SECONDS = 3.0


def _unique_comparison_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate comparison key")
        result[key] = value
    return result


def _valid_comparison_snapshot(value: object) -> bool:
    def bounded_text(item, limit=128):
        return (
            type(item) is str and 0 < len(item) <= limit
            and not any(ord(char) < 0x20 for char in item)
        )

    if (type(value) is not dict
            or set(value) != {
                "schema", "account_id", "runtime", "portfolio", "history",
                "application", "scheduler",
            }
            or value.get("schema") != "AQN-ACCOUNT-COMPARISON-SNAPSHOT/2"
            or not bounded_text(value.get("account_id"), 256)):
        return False
    runtime = value.get("runtime")
    if (type(runtime) is not dict
            or set(runtime) != {"strategy_version", "ledger"}
            or not bounded_text(runtime.get("strategy_version"))
            or not re.fullmatch(r"[A-Za-z0-9_.@-]+", runtime["strategy_version"])):
        return False
    ledger = runtime.get("ledger")
    if (type(ledger) is not dict
            or set(ledger) != {"account_id", "initial_cash", "cash", "version"}
            or ledger.get("account_id") != value["account_id"]
            or type(ledger.get("initial_cash")) is not str
            or _COMPARISON_MONEY.fullmatch(ledger["initial_cash"]) is None
            or type(ledger.get("version")) is not int or ledger["version"] < 0
            or (ledger.get("cash") is not None
                and (type(ledger["cash"]) is not str
                     or _COMPARISON_MONEY.fullmatch(ledger["cash"]) is None))):
        return False

    portfolio = value.get("portfolio")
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
            or any(item is not None and (type(item) is not str
                   or _COMPARISON_PNL.fullmatch(item) is None)
                   for item in (portfolio.get("net_asset_estimate"),
                                portfolio.get("market_value_estimate"),
                                portfolio.get("unrealized_pnl_estimate"),
                                portfolio.get("total_pnl_estimate")))
            or type(portfolio.get("position_count")) is not int
            or portfolio["position_count"] < 0
            or type(portfolio.get("missing_instrument_count")) is not int
            or portfolio["missing_instrument_count"] < 0
            or type(portfolio.get("missing_instruments")) is not list
            or len(portfolio["missing_instruments"]) > 16
            or any(not bounded_text(item, 64) for item in portfolio["missing_instruments"])
            or type(portfolio.get("mark_observations")) is not list
            or len(portfolio["mark_observations"]) > 16
            or type(portfolio.get("mark_observations_truncated")) is not bool):
        return False
    observation_keys = {
        "instrument_id", "provider", "as_of", "observed_at", "cache_age_seconds",
    }
    for observation in portfolio["mark_observations"]:
        if (type(observation) is not dict or set(observation) != observation_keys
                or not bounded_text(observation.get("instrument_id"), 64)
                or not bounded_text(observation.get("provider"), 96)
                or not bounded_text(observation.get("as_of"), 64)
                or (observation.get("observed_at") is not None
                    and not bounded_text(observation.get("observed_at"), 64))
                or (observation.get("cache_age_seconds") is not None
                    and (type(observation["cache_age_seconds"]) not in (int, float)
                         or not math.isfinite(observation["cache_age_seconds"])
                         or observation["cache_age_seconds"] < 0))):
            return False
    reference = portfolio.get("valuation_reference")
    reference_keys = {
        "status", "phase_id", "price_kind", "verified_at", "valid_until", "provider",
    }
    if reference is not None and (
        type(reference) is not dict or set(reference) != reference_keys
        or any(item is not None and not bounded_text(item) for item in reference.values())
    ):
        return False

    history = value.get("history")
    if (type(history) is not dict
            or set(history) != {"status", "latest", "high_water_mark", "reason_code"}
            or history.get("status") not in {"AVAILABLE", "ABSENT", "UNAVAILABLE"}
            or (history.get("high_water_mark") is not None
                and (type(history["high_water_mark"]) is not str
                     or _COMPARISON_MONEY.fullmatch(history["high_water_mark"]) is None))
            or (history.get("reason_code") is not None
                and (type(history["reason_code"]) is not str
                     or not _COMPARISON_LABEL.fullmatch(history["reason_code"])) )):
        return False
    latest = history.get("latest")
    if latest is not None and (
        type(latest) is not dict
        or set(latest) != {"trading_day", "nav", "cash", "market_value", "status", "source", "created_at"}
        or not bounded_text(latest.get("trading_day"), 16)
        or latest.get("status") not in {"INDICATIVE", "INCOMPLETE", "UNAVAILABLE"}
        or any(item is not None and (type(item) is not str or len(item) > 128)
               for item in (latest.get("nav"), latest.get("cash"), latest.get("market_value"),
                            latest.get("source"), latest.get("created_at")))
    ):
        return False
    if value.get("application") != {"status": "OPEN"}:
        return False
    scheduler = value.get("scheduler")
    scheduler_keys = {
        "status", "plan_state", "process_state", "next_run_at", "last_run_at",
        "last_task_key", "last_outcome_status", "reason_code",
    }
    if (type(scheduler) is not dict or set(scheduler) != scheduler_keys
            or scheduler.get("status") not in {"AVAILABLE", "UNAVAILABLE"}
            or any(item is not None and not bounded_text(item)
                   for key, item in scheduler.items()
                   if key not in {"status", "reason_code"})
            or (scheduler.get("reason_code") is not None
                and (type(scheduler["reason_code"]) is not str
                     or not _COMPARISON_LABEL.fullmatch(scheduler["reason_code"])) )):
        return False
    return True


def project_account_comparison(
    account: object,
    snapshot: object,
    *,
    host_status: str,
    host_identity_verified: bool,
    host_reason_code: str | None = None,
    account_binding: object = None,
) -> dict[str, object]:
    """Project account binding separately from owner-supplied financial data."""
    account_id = account.get("account_id") if type(account) is dict else None
    principal = account.get("initial_cash") if type(account) is dict else None
    catalog_bound = (
        type(account_id) is str and bool(account_id)
        and type(principal) is str and _COMPARISON_MONEY.fullmatch(principal) is not None
    )
    values: dict[str, object] = {
        "initial_cash": principal if catalog_bound else None,
        "cash": None,
        "net_asset_estimate": None,
        "total_pnl_estimate": None,
        "unrealized_pnl_estimate": None,
        "drawdown": None,
        "latest_nav_estimate": None,
        "high_water_mark": None,
        "history_reference": None,
        "valuation_time": None,
        "valuation_provenance": None,
        "strategy_version": None,
        "runtime_status": None,
        "scheduler_status": None,
        "scheduler_plan_state": None,
        "scheduler_process_state": None,
        "scheduler_next_run_at": None,
        "scheduler_last_run_at": None,
        "scheduler_last_outcome_status": None,
    }
    field_reasons: dict[str, str] = {}
    if not catalog_bound:
        field_reasons["initial_cash"] = "CATALOG_FIELD_UNAVAILABLE"

    identity_verified = False
    reason_code = None
    runtime = snapshot.get("runtime") if type(snapshot) is dict else None
    ledger = runtime.get("ledger") if type(runtime) is dict else None
    if type(ledger) is not dict:
        account_setup = snapshot.get("account_setup") if type(snapshot) is dict else None
        setup_account = account_setup.get("account") if type(account_setup) is dict else None
        if (type(setup_account) is dict
                and setup_account.get("account_type") == "PAPER_CREDIT"):
            ledger = setup_account

    snapshot_account_id = snapshot.get("account_id") if type(snapshot) is dict else None
    snapshot_identity_matches = (
        type(snapshot) is dict
        and snapshot_account_id in (None, account_id)
    )
    identity_verified = bool(
        host_identity_verified and catalog_bound and type(ledger) is dict
        and snapshot_identity_matches
        and ledger.get("account_id") == account_id
        and ledger.get("initial_cash") == principal
    )
    binding_keys = {"account_id", "initial_cash", "profile_name", "status"}
    account_binding_verified = bool(
        host_identity_verified and catalog_bound and snapshot is None
        and type(account_binding) is dict
        and set(account_binding) == binding_keys
        and account_binding.get("account_id") == account_id
        and account_binding.get("initial_cash") == principal
        and account_binding.get("profile_name") == (
            account.get("profile_name") if type(account) is dict else None
        )
        and account_binding.get("status") == "ACTIVE"
        and type(account_binding.get("profile_name")) is str
        and bool(account_binding.get("profile_name"))
        and type(account_binding.get("initial_cash")) is str
        and _COMPARISON_MONEY.fullmatch(account_binding["initial_cash"]) is not None
    )
    if account_binding_verified:
        reason_code = (
            host_reason_code if type(host_reason_code) is str
            and _COMPARISON_LABEL.fullmatch(host_reason_code)
            else "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"
        )
        for field in values:
            if field != "initial_cash" or not catalog_bound:
                field_reasons[field] = reason_code
        return {
            "account_id": account_id,
            "status": "UNAVAILABLE",
            "host_status": host_status,
            "identity_verified": True,
            "reason_code": reason_code,
            "values": values,
            "field_reasons": field_reasons,
        }
    if not identity_verified:
        if (host_identity_verified and type(ledger) is dict
                and (not snapshot_identity_matches
                     or ledger.get("account_id") != account_id
                     or ledger.get("initial_cash") != principal)):
            reason_code = "ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH"
        elif (type(host_reason_code) is str
                and _COMPARISON_LABEL.fullmatch(host_reason_code)):
            reason_code = host_reason_code
        else:
            reason_code = (
                "HOST_IDENTITY_UNVERIFIED"
                if host_status == "RUNNING" else "ACCOUNT_HOST_UNAVAILABLE"
            )
        for field in values:
            if field != "initial_cash" or not catalog_bound:
                field_reasons[field] = reason_code
        return {
            "account_id": account_id,
            "status": "UNAVAILABLE",
            "host_status": host_status,
            "identity_verified": False,
            "reason_code": reason_code,
            "values": values,
            "field_reasons": field_reasons,
        }

    cash = ledger.get("cash")
    if type(cash) is str and _COMPARISON_MONEY.fullmatch(cash):
        values["cash"] = cash
    else:
        field_reasons["cash"] = "LEDGER_CASH_NOT_PROVIDED"

    portfolio = snapshot.get("portfolio") if type(snapshot) is dict else None
    portfolio_valid = (
        type(portfolio) is dict
        and portfolio.get("schema") == "AQN-INDICATIVE-PORTFOLIO/1"
        and portfolio.get("display_only") is True
        and portfolio.get("execution_authority") is False
    )
    if portfolio_valid and portfolio.get("status") == "INDICATIVE":
        net_asset = portfolio.get("net_asset_estimate")
        if type(net_asset) is str and _COMPARISON_MONEY.fullmatch(net_asset):
            values["net_asset_estimate"] = net_asset
        else:
            field_reasons["net_asset_estimate"] = "PORTFOLIO_VALUE_NOT_PROVIDED"

        total_pnl = portfolio.get("total_pnl_estimate")
        credit = portfolio.get("credit")
        if total_pnl is None and type(credit) is dict:
            total_pnl = credit.get("total_pnl_estimate")
        if type(total_pnl) is str and _COMPARISON_PNL.fullmatch(total_pnl):
            values["total_pnl_estimate"] = total_pnl
        else:
            field_reasons["total_pnl_estimate"] = "TOTAL_PNL_NOT_PROVIDED"
        unrealized = portfolio.get("unrealized_pnl_estimate")
        if type(unrealized) is str and _COMPARISON_PNL.fullmatch(unrealized):
            values["unrealized_pnl_estimate"] = unrealized
        else:
            field_reasons["unrealized_pnl_estimate"] = "UNREALIZED_PNL_NOT_PROVIDED"
        field_reasons["drawdown"] = "DRAWDOWN_NOT_PROVIDED"

        valuation_reference = portfolio.get("valuation_reference")
        valuation_time = (
            valuation_reference.get("verified_at")
            if type(valuation_reference) is dict else None
        )
        if (type(valuation_time) is str and len(valuation_time) <= 64
                and re.fullmatch(r"[0-9T:+.Z-]{10,64}", valuation_time)):
            values["valuation_time"] = valuation_time
        else:
            field_reasons["valuation_time"] = "COMMON_VALUATION_TIME_NOT_PROVIDED"
    else:
        portfolio_reason = (
            "PORTFOLIO_VALUE_UNAVAILABLE" if portfolio is None
            else "PORTFOLIO_SCHEMA_UNSUPPORTED" if not portfolio_valid
            else "PORTFOLIO_INCOMPLETE" if portfolio.get("status") == "INCOMPLETE"
            else "PORTFOLIO_VALUE_UNAVAILABLE"
        )
        field_reasons["net_asset_estimate"] = portfolio_reason
        field_reasons["total_pnl_estimate"] = (
            "TOTAL_PNL_NOT_PROVIDED" if portfolio is None else portfolio_reason
        )
        field_reasons["drawdown"] = "DRAWDOWN_NOT_PROVIDED"
        field_reasons["unrealized_pnl_estimate"] = portfolio_reason
        field_reasons["valuation_time"] = (
            "COMMON_VALUATION_TIME_NOT_PROVIDED"
            if portfolio is None else portfolio_reason
        )

    if portfolio_valid:
        reference = portfolio.get("valuation_reference")
        reference = reference if type(reference) is dict else {}
        observations = portfolio.get("mark_observations")
        observations = observations if type(observations) is list else []
        provenance = []
        for item in observations[:16]:
            if type(item) is not dict:
                continue
            instrument = item.get("instrument_id")
            provider = item.get("provider")
            as_of = item.get("as_of")
            observed_at = item.get("observed_at")
            age = item.get("cache_age_seconds")
            if not all(type(value) is str and 0 < len(value) <= 128
                       and not any(ord(char) < 0x20 for char in value)
                       for value in (instrument, provider, as_of)):
                continue
            detail = f"{instrument}: {provider} @ {as_of}"
            mark_details = []
            if type(observed_at) is str and 0 < len(observed_at) <= 64:
                mark_details.append(f"cached {observed_at}")
            if type(age) in (int, float) and math.isfinite(age) and age >= 0:
                mark_details.append(f"cache age {age:g}s")
            if mark_details:
                detail += " (" + ", ".join(mark_details) + ")"
            provenance.append(detail)
        if portfolio.get("mark_observations_truncated") is True:
            provenance.append("additional mark observations omitted")
        if not provenance:
            provider = reference.get("provider")
            verified_at = reference.get("verified_at")
            if type(provider) is str and type(verified_at) is str:
                provenance.append(f"{provider} @ {verified_at}")
        if provenance:
            values["valuation_provenance"] = "; ".join(provenance)[:2048]
        else:
            field_reasons["valuation_provenance"] = "MARK_PROVENANCE_NOT_PROVIDED"

    history = snapshot.get("history") if type(snapshot) is dict else None
    history = history if type(history) is dict else {}
    latest = history.get("latest")
    if type(latest) is dict:
        nav = latest.get("nav")
        if (history.get("status") == "AVAILABLE"
                and latest.get("status") == "INDICATIVE"
                and type(nav) is str and _COMPARISON_MONEY.fullmatch(nav)):
            values["latest_nav_estimate"] = nav
        else:
            field_reasons["latest_nav_estimate"] = (
                "NAV_HISTORY_INCOMPLETE" if latest.get("status") != "INDICATIVE"
                else "NAV_VALUE_NOT_PROVIDED"
            )
        parts = [latest.get("trading_day"), latest.get("status"),
                 latest.get("source"), latest.get("created_at")]
        safe_parts = [part for part in parts if type(part) is str and 0 < len(part) <= 128
                      and not any(ord(char) < 0x20 for char in part)]
        if safe_parts:
            values["history_reference"] = " | ".join(safe_parts)
        else:
            field_reasons["history_reference"] = "NAV_HISTORY_METADATA_NOT_PROVIDED"
    else:
        reason = history.get("reason_code")
        field_reasons["latest_nav_estimate"] = (
            reason if type(reason) is str and _COMPARISON_LABEL.fullmatch(reason)
            else "NAV_HISTORY_NOT_PROVIDED"
        )
        field_reasons["history_reference"] = field_reasons["latest_nav_estimate"]
    high_water = history.get("high_water_mark")
    if type(high_water) is str and _COMPARISON_MONEY.fullmatch(high_water):
        values["high_water_mark"] = high_water
    else:
        field_reasons["high_water_mark"] = "HIGH_WATER_MARK_NOT_PROVIDED"

    if type(runtime) is dict:
        strategy_version = runtime.get("strategy_version")
        if (type(strategy_version) is str and 0 < len(strategy_version) <= 128
                and re.fullmatch(r"[A-Za-z0-9_.@-]+", strategy_version)):
            values["strategy_version"] = strategy_version
        else:
            field_reasons["strategy_version"] = "STRATEGY_VERSION_NOT_PROVIDED"
    else:
        field_reasons["strategy_version"] = "STRATEGY_VERSION_NOT_PROVIDED"

    application = snapshot.get("application") if type(snapshot) is dict else None
    runtime_status = application.get("status") if type(application) is dict else None
    if type(runtime_status) is str and _COMPARISON_LABEL.fullmatch(runtime_status):
        values["runtime_status"] = runtime_status
    else:
        field_reasons["runtime_status"] = "RUNTIME_STATUS_NOT_PROVIDED"

    scheduler = snapshot.get("scheduler") if type(snapshot) is dict else None
    if type(scheduler) is dict:
        scheduler_status = scheduler.get("status")
        if scheduler_status in {"AVAILABLE", "UNAVAILABLE"}:
            values["scheduler_status"] = scheduler_status
        else:
            field_reasons["scheduler_status"] = "SCHEDULER_STATUS_UNAVAILABLE"
        for key in ("plan_state", "process_state"):
            value = scheduler.get(key)
            field = "scheduler_" + key
            if type(value) is str and _COMPARISON_LABEL.fullmatch(value):
                values[field] = value
            else:
                field_reasons[field] = "SCHEDULER_STATE_NOT_PROVIDED"
        for key in ("next_run_at", "last_run_at", "last_outcome_status"):
            value = scheduler.get(key)
            field = "scheduler_" + key
            if type(value) is str and 0 < len(value) <= 128 and not any(
                ord(char) < 0x20 for char in value
            ):
                values[field] = value
            elif value is None and scheduler_status == "AVAILABLE":
                # The owner explicitly reports that no task/result exists;
                # the UI renders that as an empty schedule/history state.
                continue
            else:
                field_reasons[field] = "SCHEDULER_DETAIL_NOT_PROVIDED"
    else:
        field_reasons["scheduler_status"] = "SCHEDULER_STATUS_UNAVAILABLE"
        field_reasons["scheduler_plan_state"] = "SCHEDULER_STATE_NOT_PROVIDED"
        field_reasons["scheduler_process_state"] = "SCHEDULER_STATE_NOT_PROVIDED"
        field_reasons["scheduler_next_run_at"] = "SCHEDULER_DETAIL_NOT_PROVIDED"
        field_reasons["scheduler_last_run_at"] = "SCHEDULER_DETAIL_NOT_PROVIDED"
        field_reasons["scheduler_last_outcome_status"] = "SCHEDULER_DETAIL_NOT_PROVIDED"

    return {
        "account_id": account_id,
        "status": "PARTIAL" if field_reasons else "AVAILABLE",
        "host_status": host_status,
        "identity_verified": True,
        "reason_code": None,
        "values": values,
        "field_reasons": field_reasons,
    }


class AccountLauncher:
    """Open accounts and coordinate safe lifecycle transitions.

    The catalog owns account creation and metadata. This class only resolves
    catalog-issued profile paths, reconnects to identity-checked hosts, starts
    the regular desktop entry when needed, and serializes archival against
    account startup and the original profile owner.
    """

    _REQUIRED_ACCOUNT_FIELDS = frozenset({
        "account_id", "name", "initial_cash", "profile_name", "status",
    })

    def __init__(
        self,
        catalog: object,
        *,
        registry_factory: Callable[[Path], object] | None = None,
        process_launcher: Callable[..., object] | None = None,
        opener: Callable[..., object] | None = None,
        startup_timeout_seconds: float = 8.0,
        registry_timeout_seconds: float = 0.5,
        poll_interval_seconds: float = 0.05,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if (
            isinstance(startup_timeout_seconds, bool)
            or not isinstance(startup_timeout_seconds, (int, float))
            or not 0 <= float(startup_timeout_seconds) <= 60
            or isinstance(registry_timeout_seconds, bool)
            or not isinstance(registry_timeout_seconds, (int, float))
            or not 0 < float(registry_timeout_seconds) <= 5
            or isinstance(poll_interval_seconds, bool)
            or not isinstance(poll_interval_seconds, (int, float))
            or not 0 < float(poll_interval_seconds) <= 1
            or not callable(sleeper)
        ):
            raise ValueError("ACCOUNT_LAUNCH_TIMEOUT_INVALID")
        self._catalog = catalog
        self._registry_factory = registry_factory
        self._process_launcher = (
            subprocess.Popen if process_launcher is None else process_launcher
        )
        self._opener = opener
        self._startup_timeout = float(startup_timeout_seconds)
        self._registry_timeout = float(registry_timeout_seconds)
        self._poll_interval = float(poll_interval_seconds)
        self._sleep = sleeper

    def open_account(
        self, account_id: str, *, foreground: bool = False,
    ) -> dict[str, object]:
        if type(foreground) is not bool:
            return self._result(
                account_id if type(account_id) is str else None,
                "FAILED", reason_code="FOREGROUND_REQUEST_INVALID",
            )
        if type(account_id) is not str or not account_id or len(account_id) > 256:
            return self._result(account_id if type(account_id) is str else None,
                                "FAILED", reason_code="ACCOUNT_ID_INVALID")
        try:
            root, profile = self._resolve_active_profile(account_id)
        except _AccountLaunchFailure as exc:
            return self._result(account_id, "FAILED", reason_code=exc.code)
        except Exception:
            return self._result(account_id, "FAILED", reason_code="ACCOUNT_CATALOG_UNAVAILABLE")

        lock_key = (os.path.normcase(str(root)), account_id)
        with _ACCOUNT_LAUNCH_LOCK_GUARD:
            account_lock = _ACCOUNT_LAUNCH_LOCKS.setdefault(lock_key, threading.Lock())
        with account_lock:
            try:
                catalog_guard = getattr(self._catalog, "locked_active_profile", None)
                if callable(catalog_guard):
                    # The same cross-process Catalog ProfileLease serializes host
                    # admission against archive/unarchive through startup.
                    with catalog_guard(account_id) as (current_root, current_profile):
                        if current_root != root or current_profile != profile:
                            raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")
                        return self._open_resolved(
                            account_id, root, profile, lock_key, foreground=foreground,
                        )
                current_root, current_profile = self._resolve_active_profile(account_id)
                if current_root != root or current_profile != profile:
                    raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")
                return self._open_resolved(
                    account_id, root, profile, lock_key, foreground=foreground,
                )
            except _AccountLaunchFailure as exc:
                return self._result(account_id, "FAILED", reason_code=exc.code)
            except Exception as exc:
                code = getattr(exc, "code", None)
                if code == "ACCOUNT_ARCHIVED":
                    return self._result(account_id, "FAILED", reason_code=code)
                if isinstance(code, str) and code.startswith("ACCOUNT_CATALOG_"):
                    return self._result(account_id, "FAILED", reason_code=code)
                return self._result(account_id, "FAILED", reason_code="ACCOUNT_LAUNCH_FAILED")

    def account_status(self, account_id: str) -> dict[str, object]:
        """Read one account's host status without starting or attaching a process."""
        if type(account_id) is not str or not account_id or len(account_id) > 256:
            return self._status_result(
                account_id if type(account_id) is str else None,
                "FAILED", "ACCOUNT_ID_INVALID",
            )
        try:
            root, profile = self._resolve_active_profile(account_id)
        except _AccountLaunchFailure as exc:
            return self._status_failure(account_id, exc.code)
        except Exception:
            return self._status_result(
                account_id, "FAILED", "ACCOUNT_CATALOG_UNAVAILABLE",
            )

        lock_key = (os.path.normcase(str(root)), account_id)
        with _ACCOUNT_LAUNCH_LOCK_GUARD:
            account_lock = _ACCOUNT_LAUNCH_LOCKS.setdefault(
                lock_key, threading.Lock(),
            )
        with account_lock:
            try:
                current_root, current_profile = self._resolve_active_profile(account_id)
                if current_root != root or current_profile != profile:
                    raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")

                registry = self._registry(profile)
                registry_path = self._validated_registry_path(registry, root, profile)
                try:
                    if registry_path.is_symlink():
                        raise _AccountLaunchFailure("HOST_REGISTRY_PATH_UNSAFE")
                except _AccountLaunchFailure:
                    raise
                except OSError:
                    raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE") from None
                record = self._lookup_record(registry, profile)
                if record is not None:
                    return self._status_result(
                        account_id, "RUNNING", "HOST_IDENTITY_VERIFIED", url=record.url,
                    )

                try:
                    if registry_path.exists():
                        if not registry_path.is_file():
                            raise _AccountLaunchFailure("HOST_REGISTRY_RECORD_INVALID")
                        return self._status_result(
                            account_id, "FAILED", "HOST_IDENTITY_UNVERIFIED",
                        )
                except _AccountLaunchFailure:
                    raise
                except OSError:
                    raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE") from None

                previous = _ACCOUNT_LAUNCH_CHILDREN.get(lock_key)
                if previous is not None:
                    previous_profile, previous_process, _previous_foreground = previous
                    if previous_profile != profile:
                        raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")
                    try:
                        if previous_process.poll() is None:
                            return self._status_result(
                                account_id, "STARTING", "HOST_START_IN_PROGRESS",
                            )
                    except Exception:
                        raise _AccountLaunchFailure(
                            "HOST_PROCESS_STATUS_UNAVAILABLE",
                        ) from None
                    _ACCOUNT_LAUNCH_CHILDREN.pop(lock_key, None)

                return self._status_result(account_id, "OFFLINE", "HOST_NOT_RUNNING")
            except _AccountLaunchFailure as exc:
                return self._status_failure(account_id, exc.code)
            except Exception:
                return self._status_result(
                    account_id, "FAILED", "HOST_REGISTRY_UNAVAILABLE",
                )

    def account_comparison(
        self, account_id: str, *, deadline: float | None = None,
    ) -> dict[str, object]:
        """Read one verified existing host's small comparison snapshot.

        The route never opens an account, waits for its launch lock, or falls
        back to the mutating workbench status projection. The optional absolute
        monotonic deadline is shared with the manager's comparison collector.
        """
        if type(account_id) is not str or not account_id or len(account_id) > 256:
            return self._comparison_unavailable(
                account_id if type(account_id) is str else None,
                "FAILED", "ACCOUNT_ID_INVALID",
            )
        now = time.monotonic()
        if deadline is None:
            deadline = now + COMPARISON_DEADLINE_SECONDS
        elif (isinstance(deadline, bool) or not isinstance(deadline, (int, float))
                or not deadline > now):
            return self._comparison_unavailable(
                account_id, "FAILED", "COMPARISON_DEADLINE_EXCEEDED",
            )
        else:
            deadline = min(float(deadline), now + COMPARISON_DEADLINE_SECONDS)

        def deadline_failure(reason_code: str):
            return self._comparison_unavailable(
                account_id, "FAILED", reason_code,
            )

        def remaining_timeout(cap: float) -> float:
            return min(cap, max(0.0, deadline - time.monotonic()))

        try:
            root, profile = self._resolve_active_profile(account_id)
        except _AccountLaunchFailure as exc:
            host_status = "ARCHIVED" if exc.code == "ACCOUNT_ARCHIVED" else "FAILED"
            return self._comparison_unavailable(account_id, host_status, exc.code)
        except Exception:
            return self._comparison_unavailable(
                account_id, "FAILED", "ACCOUNT_CATALOG_UNAVAILABLE",
            )
        if time.monotonic() >= deadline:
            return deadline_failure("COMPARISON_PROFILE_DEADLINE_EXCEEDED")

        lock_key = (os.path.normcase(str(root)), account_id)
        with _ACCOUNT_LAUNCH_LOCK_GUARD:
            account_lock = _ACCOUNT_LAUNCH_LOCKS.setdefault(
                lock_key, threading.Lock(),
            )
        if not account_lock.acquire(blocking=False):
            return self._comparison_unavailable(
                account_id, "FAILED", "ACCOUNT_COMPARISON_BUSY",
            )
        try:
            current_root, current_profile = self._resolve_active_profile(account_id)
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_PROFILE_DEADLINE_EXCEEDED")
            if current_root != root or current_profile != profile:
                raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")

            registry = self._registry(profile)
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_REGISTRY_DEADLINE_EXCEEDED")
            registry_path = self._validated_registry_path(registry, root, profile)
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_REGISTRY_DEADLINE_EXCEEDED")
            if registry_path.is_symlink():
                raise _AccountLaunchFailure("HOST_REGISTRY_PATH_UNSAFE")
            lookup_timeout = remaining_timeout(self._registry_timeout)
            if lookup_timeout <= 0:
                return deadline_failure("COMPARISON_REGISTRY_DEADLINE_EXCEEDED")
            record = self._lookup_record(
                registry, profile, timeout_seconds=lookup_timeout,
            )
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_REGISTRY_DEADLINE_EXCEEDED")
            if record is None:
                if registry_path.exists():
                    return self._comparison_unavailable(
                        account_id, "FAILED", "HOST_IDENTITY_UNVERIFIED",
                    )
                return self._comparison_unavailable(
                    account_id, "OFFLINE", "ACCOUNT_HOST_UNAVAILABLE",
                )

            from aq_next.paper_background_host import loopback_open

            opener = loopback_open if self._opener is None else self._opener
            # Keep each owner read capped at one second and the complete chain
            # inside the same absolute deadline used by the manager collector.
            raw = b""
            owner_error_raw = b""
            owner_snapshot_unavailable = False
            snapshot_timeout = remaining_timeout(_COMPARISON_REQUEST_TIMEOUT_SECONDS)
            if snapshot_timeout <= 0:
                return deadline_failure("COMPARISON_SNAPSHOT_REQUEST_DEADLINE_EXCEEDED")
            try:
                with opener(
                    record.url.rstrip("/") + _COMPARISON_SNAPSHOT_PATH,
                    timeout=snapshot_timeout,
                ) as response:
                    if response.status == 200:
                        raw = response.read(_COMPARISON_SNAPSHOT_MAX_BYTES + 1)
                    elif response.status == 503:
                        owner_snapshot_unavailable = True
                        owner_error_raw = response.read(2048 + 1)
                    else:
                        return self._comparison_unavailable(
                            account_id, "FAILED",
                            "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE",
                        )
            except TimeoutError:
                return deadline_failure(
                    "COMPARISON_SNAPSHOT_REQUEST_DEADLINE_EXCEEDED",
                )
            except OSError:
                return self._comparison_unavailable(
                    account_id, "FAILED",
                    "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE",
                )
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_SNAPSHOT_DEADLINE_EXCEEDED")

            account_binding = None
            if owner_snapshot_unavailable:
                try:
                    owner_error = json.loads(
                        owner_error_raw.decode("utf-8"),
                        object_pairs_hook=_unique_comparison_keys,
                    ) if len(owner_error_raw) <= 2048 else None
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    owner_error = None
                if (type(owner_error) is not dict
                        or set(owner_error) != {"code", "error"}
                        or owner_error.get("code") != "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"
                        or owner_error.get("error") != "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"):
                    return self._comparison_unavailable(
                        account_id, "FAILED",
                        "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE",
                    )
                current_timeout = remaining_timeout(_COMPARISON_REQUEST_TIMEOUT_SECONDS)
                if current_timeout <= 0:
                    return deadline_failure(
                        "COMPARISON_CURRENT_REQUEST_DEADLINE_EXCEEDED",
                    )
                try:
                    with opener(
                        record.url.rstrip("/") + _COMPARISON_CURRENT_PATH,
                        timeout=current_timeout,
                    ) as response:
                        if response.status != 200:
                            return self._comparison_unavailable(
                                account_id, "FAILED",
                                "HOST_IDENTITY_UNVERIFIED",
                            )
                        current_raw = response.read(
                            _COMPARISON_CURRENT_MAX_BYTES + 1,
                        )
                except TimeoutError:
                    return deadline_failure(
                        "COMPARISON_CURRENT_REQUEST_DEADLINE_EXCEEDED",
                    )
                except OSError:
                    return self._comparison_unavailable(
                        account_id, "FAILED",
                        "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE",
                    )
                if time.monotonic() >= deadline:
                    return deadline_failure("COMPARISON_CURRENT_DEADLINE_EXCEEDED")
                if len(current_raw) > _COMPARISON_CURRENT_MAX_BYTES:
                    return self._comparison_unavailable(
                        account_id, "FAILED", "HOST_IDENTITY_UNVERIFIED",
                    )
                try:
                    current_binding = json.loads(
                        current_raw.decode("utf-8"),
                        object_pairs_hook=_unique_comparison_keys,
                    )
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    return self._comparison_unavailable(
                        account_id, "FAILED", "HOST_IDENTITY_UNVERIFIED",
                    )
                current_account = (
                    current_binding.get("account")
                    if type(current_binding) is dict else None
                )
                if (type(current_binding) is not dict
                        or set(current_binding) != {"account", "status"}
                        or current_binding.get("status") != "MANAGED"
                        or type(current_account) is not dict):
                    return self._comparison_unavailable(
                        account_id, "FAILED", "HOST_IDENTITY_UNVERIFIED",
                    )
                try:
                    rows = self._catalog.list_accounts()
                except Exception:
                    return self._comparison_unavailable(
                        account_id, "FAILED", "ACCOUNT_CATALOG_UNAVAILABLE",
                    )
                if time.monotonic() >= deadline:
                    return deadline_failure("COMPARISON_CATALOG_DEADLINE_EXCEEDED")
                if type(rows) is not list:
                    return self._comparison_unavailable(
                        account_id, "FAILED", "ACCOUNT_CATALOG_INVALID",
                    )
                catalog_matches = [
                    row for row in rows
                    if type(row) is dict and row.get("account_id") == account_id
                ]
                if len(catalog_matches) != 1:
                    return self._comparison_unavailable(
                        account_id, "FAILED", "ACCOUNT_CATALOG_INVALID",
                    )
                catalog_account = catalog_matches[0]
                if (
                    not self._REQUIRED_ACCOUNT_FIELDS.issubset(catalog_account)
                    or catalog_account.get("status") != "ACTIVE"
                    or catalog_account.get("profile_name") != profile.name
                    or type(catalog_account.get("name")) is not str
                    or not catalog_account["name"]
                    or type(catalog_account.get("initial_cash")) is not str
                    or _COMPARISON_MONEY.fullmatch(catalog_account["initial_cash"]) is None
                ):
                    return self._comparison_unavailable(
                        account_id, "FAILED", "ACCOUNT_CATALOG_INVALID",
                    )
                if any(
                    current_account.get(key) != catalog_account.get(key)
                    for key in self._REQUIRED_ACCOUNT_FIELDS
                ):
                    return self._comparison_unavailable(
                        account_id, "FAILED",
                        "ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH",
                    )
                account_binding = {
                    "account_id": account_id,
                    "initial_cash": catalog_account["initial_cash"],
                    "profile_name": catalog_account["profile_name"],
                    "status": "ACTIVE",
                }
                snapshot = None
            elif len(raw) > _COMPARISON_SNAPSHOT_MAX_BYTES:
                return self._comparison_unavailable(
                    account_id, "FAILED", "ACCOUNT_COMPARISON_SNAPSHOT_INVALID",
                )
            else:
                try:
                    snapshot = json.loads(
                        raw.decode("utf-8"),
                        object_pairs_hook=_unique_comparison_keys,
                    )
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    return self._comparison_unavailable(
                        account_id, "FAILED", "ACCOUNT_COMPARISON_SNAPSHOT_INVALID",
                    )
                if not _valid_comparison_snapshot(snapshot):
                    return self._comparison_unavailable(
                        account_id, "FAILED", "ACCOUNT_COMPARISON_SNAPSHOT_INVALID",
                    )

            # Revalidate both Catalog binding and the exact host record after
            # transport so a changed owner cannot supply another account's DTO.
            lookup_timeout = remaining_timeout(self._registry_timeout)
            if lookup_timeout <= 0:
                return deadline_failure("COMPARISON_REGISTRY_DEADLINE_EXCEEDED")
            confirm = self._lookup_record(
                registry, profile, timeout_seconds=lookup_timeout,
            )
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_REGISTRY_DEADLINE_EXCEEDED")
            final_root, final_profile = self._resolve_active_profile(account_id)
            if time.monotonic() >= deadline:
                return deadline_failure("COMPARISON_PROFILE_DEADLINE_EXCEEDED")
            if (confirm != record or final_root != root or final_profile != profile):
                return self._comparison_unavailable(
                    account_id, "FAILED", "HOST_IDENTITY_UNVERIFIED",
                )
            if account_binding is not None:
                return {
                    "account_id": account_id,
                    "host_status": "RUNNING",
                    "host_identity_verified": True,
                    "account_binding": account_binding,
                    "reason_code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                    "snapshot": None,
                }
            return {
                "account_id": account_id,
                "host_status": "RUNNING",
                "host_identity_verified": True,
                "reason_code": None,
                "snapshot": snapshot,
            }
        except _AccountLaunchFailure as exc:
            status = "ARCHIVED" if exc.code == "ACCOUNT_ARCHIVED" else "FAILED"
            return self._comparison_unavailable(account_id, status, exc.code)
        except TimeoutError:
            return deadline_failure("COMPARISON_DEADLINE_EXCEEDED")
        except Exception:
            return self._comparison_unavailable(
                account_id, "FAILED", "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE",
            )
        finally:
            account_lock.release()
    @staticmethod
    def _comparison_unavailable(
        account_id: object, host_status: str, reason_code: str,
    ) -> dict[str, object]:
        return {
            "account_id": account_id,
            "host_status": host_status,
            "host_identity_verified": False,
            "reason_code": reason_code,
            "snapshot": None,
        }

    def archive_account(self, account_id: str, *, command_key: str) -> dict[str, object]:
        return self._set_archived(account_id, command_key=command_key, action="ARCHIVE")

    def unarchive_account(self, account_id: str, *, command_key: str) -> dict[str, object]:
        return self._set_archived(account_id, command_key=command_key, action="UNARCHIVE")

    def _set_archived(
        self, account_id: str, *, command_key: str, action: str,
    ) -> dict[str, object]:
        if type(account_id) is not str or not account_id or len(account_id) > 256:
            return self._result(account_id if type(account_id) is str else None,
                                "FAILED", reason_code="ACCOUNT_ID_INVALID")
        if type(command_key) is not str or not command_key or len(command_key) > 256:
            return self._result(account_id, "FAILED", reason_code="ACCOUNT_COMMAND_KEY_INVALID")
        try:
            root, profile, _status = self._resolve_catalogued_profile(account_id)
        except _AccountLaunchFailure as exc:
            return self._result(account_id, "FAILED", reason_code=exc.code)
        except Exception:
            return self._result(account_id, "FAILED", reason_code="ACCOUNT_CATALOG_UNAVAILABLE")

        lock_key = (os.path.normcase(str(root)), account_id)
        with _ACCOUNT_LAUNCH_LOCK_GUARD:
            account_lock = _ACCOUNT_LAUNCH_LOCKS.setdefault(lock_key, threading.Lock())
        with account_lock:
            try:
                current_root, current_profile, _current_status = (
                    self._resolve_catalogued_profile(account_id)
                )
                if current_root != root or current_profile != profile:
                    raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")

                method_name = "archive_account" if action == "ARCHIVE" else "unarchive_account"
                catalog_method = getattr(self._catalog, method_name, None)
                if not callable(catalog_method):
                    raise _AccountLaunchFailure("ACCOUNT_CATALOG_LIFECYCLE_UNAVAILABLE")

                def precommit_guard(
                    guarded_profile: Path, catalog_lease: object, profile_lease: object,
                ) -> None:
                    if guarded_profile.resolve(strict=True) != profile:
                        raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")
                    for lease in (catalog_lease, profile_lease):
                        assert_owner = getattr(lease, "assert_owner", None)
                        if not callable(assert_owner):
                            raise _AccountLaunchFailure("ACCOUNT_PROFILE_LEASE_UNAVAILABLE")
                        assert_owner()
                    self._assert_no_host_occupancy(account_id, root, profile, lock_key)
                    for lease in (catalog_lease, profile_lease):
                        lease.assert_owner()

                account = catalog_method(
                    account_id=account_id,
                    command_key=command_key,
                    precommit_guard=precommit_guard,
                )
                if (
                    type(account) is not dict
                    or account.get("account_id") != account_id
                    or account.get("status") not in {"ACTIVE", "ARCHIVED"}
                ):
                    raise _AccountLaunchFailure("ACCOUNT_CATALOG_INVALID")
                result = self._result(account_id, account["status"])
                if "lifecycle_receipt" in account:
                    result["lifecycle_receipt"] = account["lifecycle_receipt"]
                return result
            except _AccountLaunchFailure as exc:
                return self._result(account_id, "FAILED", reason_code=exc.code)
            except Exception as exc:
                code = getattr(exc, "code", None)
                if isinstance(code, str) and code.startswith("ACCOUNT_"):
                    return self._result(account_id, "FAILED", reason_code=code)
                return self._result(account_id, "FAILED", reason_code="ACCOUNT_LIFECYCLE_UNAVAILABLE")

    def _assert_no_host_occupancy(
        self, account_id: str, root: Path, profile: Path,
        lock_key: tuple[str, str],
    ) -> None:
        for child_registry in (_ACCOUNT_LAUNCH_CHILDREN, _ACCOUNT_ATTACH_CHILDREN):
            child = child_registry.get(lock_key)
            if child is None:
                continue
            child_profile, process = child[0], child[1]
            if child_profile != profile:
                raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")
            try:
                if process.poll() is None:
                    raise _AccountLaunchFailure("ACCOUNT_HOST_OCCUPIED")
            except _AccountLaunchFailure:
                raise
            except Exception:
                raise _AccountLaunchFailure("ACCOUNT_HOST_STATUS_UNAVAILABLE") from None
            child_registry.pop(lock_key, None)

        # ProfileLease is already held for the whole check and metadata commit.
        # Probe the uncached identity twice; a single transient OFFLINE result
        # can never authorize a state change.
        for attempt in range(2):
            registry = self._registry(profile)
            registry_path = self._validated_registry_path(registry, root, profile)
            try:
                if registry_path.is_symlink():
                    raise _AccountLaunchFailure("HOST_REGISTRY_PATH_UNSAFE")
                record = self._lookup_record(registry, profile)
                if record is not None:
                    raise _AccountLaunchFailure("ACCOUNT_HOST_OCCUPIED")
                if registry_path.exists():
                    if not registry_path.is_file():
                        raise _AccountLaunchFailure("HOST_REGISTRY_RECORD_INVALID")
                    raise _AccountLaunchFailure("ACCOUNT_HOST_IDENTITY_UNVERIFIED")
            except _AccountLaunchFailure:
                raise
            except OSError:
                raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE") from None
            if attempt == 0:
                self._sleep(min(self._poll_interval, 0.05))

    @staticmethod
    def _status_failure(account_id: object, reason_code: str) -> dict[str, object]:
        if reason_code == "ACCOUNT_ARCHIVED":
            return AccountLauncher._status_result(
                account_id, "ARCHIVED", reason_code,
            )
        return AccountLauncher._status_result(account_id, "FAILED", reason_code)

    @staticmethod
    def _status_result(
        account_id: object,
        status: str,
        reason_code: str,
        *,
        url: str | None = None,
    ) -> dict[str, object]:
        result: dict[str, object] = {
            "account_id": account_id,
            "status": status,
            "reason_code": reason_code,
        }
        if url is not None:
            result["url"] = url
        return result

    @staticmethod
    def _validated_registry_path(registry: object, root: Path, profile: Path) -> Path:
        from aq_next.paper_background_host import profile_digest

        expected_digest = profile_digest(profile)
        registry_digest = getattr(registry, "profile_digest", expected_digest)
        registry_path = getattr(registry, "path", None)
        if (
            registry_digest != expected_digest
            or not isinstance(registry_path, (str, Path))
        ):
            raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE")
        path = Path(registry_path).expanduser()
        if not path.is_absolute():
            path = root / path
        expected_path = profile.parent / ".aqn-background-hosts" / f"{expected_digest}.json"
        if os.path.normcase(os.path.abspath(path)) != os.path.normcase(
            os.path.abspath(expected_path)
        ):
            raise _AccountLaunchFailure("HOST_REGISTRY_PATH_UNSAFE")
        registry_directory = expected_path.parent
        try:
            if registry_directory.is_symlink():
                raise _AccountLaunchFailure("HOST_REGISTRY_PATH_UNSAFE")
            if registry_directory.exists() and not registry_directory.is_dir():
                raise _AccountLaunchFailure("HOST_REGISTRY_PATH_UNSAFE")
        except _AccountLaunchFailure:
            raise
        except OSError:
            raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE") from None
        return expected_path

    def _resolve_active_profile(self, account_id: str) -> tuple[Path, Path]:
        root, profile, status = self._resolve_catalogued_profile(account_id)
        if status != "ACTIVE":
            raise _AccountLaunchFailure("ACCOUNT_ARCHIVED")
        return root, profile

    def _resolve_catalogued_profile(
        self, account_id: str,
    ) -> tuple[Path, Path, str]:
        root_value = getattr(self._catalog, "root", None)
        if not isinstance(root_value, (str, Path)):
            raise _AccountLaunchFailure("ACCOUNT_DATA_ROOT_INVALID")
        try:
            root = Path(root_value).expanduser().resolve(strict=True)
            profiles_entry = root / "profiles"
            if profiles_entry.is_symlink():
                raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE")
            profiles = profiles_entry.resolve(strict=True)
        except _AccountLaunchFailure:
            raise
        except (OSError, RuntimeError, ValueError):
            raise _AccountLaunchFailure("ACCOUNT_DATA_ROOT_INVALID") from None
        if (
            not root.is_dir() or not profiles.is_dir()
            or profiles.parent != root or profiles != profiles_entry
        ):
            raise _AccountLaunchFailure("ACCOUNT_DATA_ROOT_INVALID")

        list_accounts = getattr(self._catalog, "list_accounts", None)
        profile_path = getattr(self._catalog, "profile_path", None)
        if not callable(list_accounts) or not callable(profile_path):
            raise _AccountLaunchFailure("ACCOUNT_CATALOG_API_UNAVAILABLE")
        try:
            rows = list_accounts()
        except Exception:
            raise _AccountLaunchFailure("ACCOUNT_CATALOG_UNAVAILABLE") from None
        if type(rows) is not list:
            raise _AccountLaunchFailure("ACCOUNT_CATALOG_INVALID")

        selected: Mapping[str, object] | None = None
        seen_ids: set[str] = set()
        seen_profiles: set[str] = set()
        for row in rows:
            if not isinstance(row, Mapping) or not self._REQUIRED_ACCOUNT_FIELDS <= set(row):
                raise _AccountLaunchFailure("ACCOUNT_CATALOG_INVALID")
            row_id = row.get("account_id")
            name = row.get("profile_name")
            status = row.get("status")
            normalized_profile_name = (
                os.path.normcase(name) if type(name) is str else None
            )
            if (
                type(row_id) is not str or not row_id or len(row_id) > 256
                or type(name) is not str or not name or len(name) > 128
                or name in {".", ".."}
                or "/" in name or "\\" in name or ":" in name or "\x00" in name
                or name.endswith((".", " "))
                or any(ord(character) < 32 for character in name)
                or type(status) is not str or status not in {"ACTIVE", "ARCHIVED"}
                or row_id in seen_ids or normalized_profile_name in seen_profiles
            ):
                raise _AccountLaunchFailure("ACCOUNT_CATALOG_INVALID")
            seen_ids.add(row_id)
            seen_profiles.add(normalized_profile_name)
            if row_id == account_id:
                selected = row

        if selected is None:
            raise _AccountLaunchFailure("ACCOUNT_NOT_FOUND")
        name = selected["profile_name"]
        expected_entry = profiles / name
        try:
            if expected_entry.is_symlink():
                raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE")
            expected = expected_entry.resolve(strict=True)
        except _AccountLaunchFailure:
            raise
        except RuntimeError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE") from None
        except FileNotFoundError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_UNAVAILABLE") from None
        except OSError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_UNAVAILABLE") from None

        try:
            catalog_value = profile_path(account_id)
        except _AccountLaunchFailure:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code == "ACCOUNT_ARCHIVED":
                raise _AccountLaunchFailure("ACCOUNT_ARCHIVED") from None
            if code == "ACCOUNT_CATALOG_ACCOUNT_NOT_FOUND":
                raise _AccountLaunchFailure("ACCOUNT_NOT_FOUND") from None
            if code in {
                "ACCOUNT_CATALOG_PATH_UNTRUSTED",
                "PROFILE_PATH_UNTRUSTED",
            }:
                raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE") from None
            # Catalog lock contention and metadata I/O are catalog-read failures.
            # They do not establish that the resolved profile path is unsafe.
            raise _AccountLaunchFailure("ACCOUNT_CATALOG_UNAVAILABLE") from None
        if not isinstance(catalog_value, (str, Path)):
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE")
        try:
            catalog_entry = Path(catalog_value).expanduser()
            if not catalog_entry.is_absolute():
                catalog_entry = root / catalog_entry
            resolved_catalog_path = catalog_entry.resolve(strict=True)
        except RuntimeError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE") from None
        except ValueError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE") from None
        except FileNotFoundError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_UNAVAILABLE") from None
        except OSError:
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_UNAVAILABLE") from None
        if (
            not expected.is_dir()
            or expected.parent != profiles
            or expected != expected_entry
            or resolved_catalog_path != expected
        ):
            raise _AccountLaunchFailure("ACCOUNT_PROFILE_PATH_UNSAFE")
        return root, expected, selected["status"]

    def _registry(self, profile: Path):
        if self._registry_factory is not None:
            registry = self._registry_factory(profile)
        else:
            from aq_next.paper_background_host import BackgroundHostRegistry

            registry = BackgroundHostRegistry(profile)
        if not callable(getattr(registry, "lookup", None)):
            raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE")
        return registry

    def _lookup_record(
        self, registry: object, profile: Path, *, timeout_seconds: float | None = None,
    ):
        from aq_next.paper_background_host import BackgroundHostRecord, profile_digest

        timeout = self._registry_timeout if timeout_seconds is None else timeout_seconds
        record = registry.lookup(
            opener=self._opener, timeout=timeout,
        )
        if record is None:
            return None
        if (
            type(record) is not BackgroundHostRecord
            or record.profile_digest != profile_digest(profile)
            or type(record.instance_id) is not str or not record.instance_id
            or type(record.process_id) is not int or record.process_id < 1
            or not self._valid_loopback_url(record.url)
        ):
            raise _AccountLaunchFailure("HOST_REGISTRY_RECORD_INVALID")
        return record

    def _open_resolved(
        self, account_id: str, root: Path, profile: Path,
        lock_key: tuple[str, str], *, foreground: bool,
    ) -> dict[str, object]:
        try:
            registry = self._registry(profile)
            record = self._lookup_record(registry, profile)
        except _AccountLaunchFailure:
            raise
        except Exception:
            raise _AccountLaunchFailure("HOST_REGISTRY_UNAVAILABLE") from None
        if record is not None:
            requested = False
            reason = None
            if foreground:
                requested, reason = self._request_foreground_attach(
                    root, profile, lock_key,
                )
            return self._result(
                account_id, "RUNNING", url=record.url,
                foreground_requested=requested, reason_code=reason,
            )

        previous = _ACCOUNT_LAUNCH_CHILDREN.get(lock_key)
        if previous is not None:
            previous_profile, previous_process, previous_foreground = previous
            if previous_profile != profile:
                raise _AccountLaunchFailure("ACCOUNT_PROFILE_BINDING_CHANGED")
            try:
                if previous_process.poll() is None:
                    return self._result(
                        account_id, "STARTING", reason_code="HOST_IDENTITY_NOT_READY",
                        foreground_requested=foreground and previous_foreground,
                    )
            except Exception:
                raise _AccountLaunchFailure("HOST_PROCESS_STATUS_UNAVAILABLE") from None
            _ACCOUNT_LAUNCH_CHILDREN.pop(lock_key, None)

        command = self._desktop_command(profile)
        options = self._process_options(root)
        try:
            process = self._process_launcher(command, **options)
        except Exception:
            raise _AccountLaunchFailure("HOST_START_FAILED") from None
        if not callable(getattr(process, "poll", None)):
            raise _AccountLaunchFailure("HOST_PROCESS_HANDLE_INVALID")
        _ACCOUNT_LAUNCH_CHILDREN[lock_key] = (profile, process, foreground)

        deadline = time.monotonic() + self._startup_timeout
        registry_error = False
        while True:
            try:
                record = self._lookup_record(registry, profile)
            except _AccountLaunchFailure as exc:
                if exc.code == "HOST_REGISTRY_RECORD_INVALID":
                    registry_error = True
                    record = None
                else:
                    raise
            except Exception:
                registry_error = True
                record = None
            if record is not None:
                return self._result(
                    account_id, "RUNNING", url=record.url,
                    foreground_requested=foreground,
                )
            try:
                exit_code = process.poll()
            except Exception:
                raise _AccountLaunchFailure("HOST_PROCESS_STATUS_UNAVAILABLE") from None
            if exit_code is not None:
                _ACCOUNT_LAUNCH_CHILDREN.pop(lock_key, None)
                return self._result(
                    account_id, "FAILED", reason_code="HOST_EXITED_BEFORE_READY",
                    foreground_requested=foreground,
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                reason = "HOST_REGISTRY_UNAVAILABLE" if registry_error else "HOST_IDENTITY_NOT_READY"
                return self._result(
                    account_id, "STARTING", reason_code=reason,
                    foreground_requested=foreground,
                )
            self._sleep(min(self._poll_interval, remaining))

    def _request_foreground_attach(
        self, root: Path, profile: Path, lock_key: tuple[str, str],
    ) -> tuple[bool, str | None]:
        previous = _ACCOUNT_ATTACH_CHILDREN.get(lock_key)
        if previous is not None:
            previous_profile, previous_process = previous
            if previous_profile != profile:
                return False, "FOREGROUND_PROFILE_BINDING_CHANGED"
            try:
                if previous_process.poll() is None:
                    return True, None
            except Exception:
                return False, "FOREGROUND_PROCESS_STATUS_UNAVAILABLE"
            _ACCOUNT_ATTACH_CHILDREN.pop(lock_key, None)

        try:
            command = self._desktop_command(profile)
            process = self._process_launcher(command, **self._process_options(root))
        except Exception:
            return False, "FOREGROUND_START_FAILED"
        if not callable(getattr(process, "poll", None)):
            return False, "FOREGROUND_PROCESS_HANDLE_INVALID"
        _ACCOUNT_ATTACH_CHILDREN[lock_key] = (profile, process)
        return True, None

    @staticmethod
    def _process_options(root: Path) -> dict[str, object]:
        environment = os.environ.copy()
        environment["AQ_NEXT_DATA_DIR"] = str(root)
        options: dict[str, object] = {
            "cwd": root,
            "env": environment,
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
            "close_fds": True,
        }
        if os.name == "nt":
            options["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        return options

    @staticmethod
    def _desktop_command(profile: Path) -> list[str]:
        from aq_next.desktop import _host_launch_command

        command = _host_launch_command(profile)
        if (
            type(command) is not list or not command
            or any(type(argument) is not str or not argument for argument in command)
            or len(command) < 3
            or command[-2:] != ["--profile-root", str(profile)]
        ):
            raise _AccountLaunchFailure("DESKTOP_LAUNCH_COMMAND_INVALID")
        return command

    @staticmethod
    def _valid_loopback_url(value: object) -> bool:
        if type(value) is not str:
            return False
        try:
            parsed = urlsplit(value)
            port = parsed.port
        except ValueError:
            return False
        return bool(
            parsed.scheme == "http"
            and parsed.hostname == "127.0.0.1"
            and type(port) is int and 1 <= port <= 65535
            and parsed.username is None and parsed.password is None
            and parsed.path in {"", "/"}
            and not parsed.query and not parsed.fragment
        )

    @staticmethod
    def _result(
        account_id: object,
        status: str,
        *,
        url: str | None = None,
        foreground_requested: bool = False,
        reason_code: str | None = None,
    ) -> dict[str, object]:
        result: dict[str, object] = {
            "account_id": account_id,
            "status": status,
            "url": url,
            "foreground_requested": foreground_requested,
        }
        if reason_code is not None:
            result["reason_code"] = reason_code
        return result


__all__ = ["AccountLauncher"]
