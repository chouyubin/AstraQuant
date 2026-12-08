"""Backtest runner: orchestration of the controlled replay backtest (B5).

PLAN contracts C1/C3/C4/C5.  The runner owns exactly the backtest-domain
concerns -- identity (backtest_id / request_key), registry idempotency,
profile lease, the terminal state machine, reports, retention and crash
recovery -- and drives the *existing* Paper chain through the B3/B4 seams.
It never rebuilds a ledger, matcher, scheduler or research pipeline:

- ReplayBacktestClock (B3) supplies every ClockReading (origin
  REPLAY_BACKTEST_CLOCK verbatim) and enters the chain as the ledger clock
  binding (B4 assembly outcome: ledger_clock = replay clock, so the
  scheduler loop, ledger write gate and data anchors all follow it).
- The history provider enters through the ObservedPaperMarketData
  provider_factories injection seam (B4 provider seam): the runner wraps
  the B1 cache in ReplayCacheMarketProvider and hands the factory to the
  real ObservedPaperMarketData, whose probe() genuinely consumes it.
- BacktestHistoryProvider (B2) replenishes the per-profile cache before
  replay; the replay provider reads only that cache (never the network).

Window parameter ruling (ENGINEERING_DECISION, B5): the runner supplies its
frozen history range to the replay adapter. Each product replay view is
receipt-backed and exposes only the latest same-source version acquired by
the replay instant and published under the daily-bar policy. The adapter
also reruns B2's is_future_leak defence-in-depth check on every served view.

Refusal codes come verbatim from the PLAN refusal vocabulary.  The runner
never touches data/profile: every artifact lands under
<data_root>/backtest/<backtest_id>/.
"""

from __future__ import annotations

import base64
import binascii
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import wraps
import hashlib
import heapq
import json
import os
from pathlib import Path
import re
import threading
import time as monotonic_time
from typing import Any, Callable, Iterable, Mapping
from uuid import uuid4
from weakref import WeakKeyDictionary

from aq_next.backtest_replay import (
    CLOCK_SPEED_MAX,
    CLOCK_SPEED_MIN,
    DEFAULT_CLOCK_SPEED,
    REPLAY_BACKTEST_CLOCK,
    TERMINAL_STATES,
    ReplayBacktestClock,
    project_backtest_research_round,
)
from aq_next.data import free_market_data as _fmd
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BacktestHistoryDataGapError,
    BacktestHistoryProvider,
    BacktestHistoryProviderError,
)
from aq_next.data.configured_minute_replay import (
    ConfiguredMinuteReplayDataset,
    ConfiguredMinuteReplayError,
    ConfiguredMinuteReplayInput,
)
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    TradingCalendar,
    TradingCalendarError,
    build_calendar,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

RUNNING = "RUNNING"
PAUSED = "PAUSED"
STOPPED = "STOPPED"
COMPLETED = "COMPLETED"
FAILED = "FAILED"

BACKTEST_REQUEST_INVALID = "BACKTEST_REQUEST_INVALID"
BACKTEST_DATA_GAP = "BACKTEST_DATA_GAP"
BACKTEST_REPLAY_STRATEGY_BINDING_INVALID = "BACKTEST_REPLAY_STRATEGY_BINDING_INVALID"
BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING = "BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING"
BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE = "BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE"
BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED = "BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED"
PAPER_DATA_FUTURE_LEAK = "PAPER_DATA_FUTURE_LEAK"
REPLAY_CLOCK_SPEED_INVALID = "REPLAY_CLOCK_SPEED_INVALID"
BACKTEST_RUN_TERMINAL = "BACKTEST_RUN_TERMINAL"
BACKTEST_RUN_NOT_FOUND = "BACKTEST_RUN_NOT_FOUND"
BACKTEST_REGISTRY_BUSY = "BACKTEST_REGISTRY_BUSY"
BACKTEST_RUN_NOT_REPORTABLE = "BACKTEST_RUN_NOT_REPORTABLE"
BACKTEST_ALREADY_RUNNING = "BACKTEST_ALREADY_RUNNING"
BACKTEST_LEDGER_PATH_FORBIDDEN = "BACKTEST_LEDGER_PATH_FORBIDDEN"
BACKTEST_PROFILE_ISOLATION_VIOLATION = "BACKTEST_PROFILE_ISOLATION_VIOLATION"
BACKTEST_RUN_INTERNAL = "BACKTEST_RUN_INTERNAL"
ORPHANED_LEASE = "orphaned_lease"
REPLAY_CLOCK_PAIR_REQUIRED = "REPLAY_CLOCK_PAIR_REQUIRED"
BACKTEST_SUBMISSION_TICKET_INVALID = "BACKTEST_SUBMISSION_TICKET_INVALID"
BACKTEST_SUBMISSION_TICKET_CONSUMED = "BACKTEST_SUBMISSION_TICKET_CONSUMED"
BACKTEST_SUBMISSION_TICKET_BUSY = "BACKTEST_SUBMISSION_TICKET_BUSY"
BACKTEST_ARCHIVE_CURSOR_INVALID = "BACKTEST_ARCHIVE_CURSOR_INVALID"
BACKTEST_ARCHIVE_CURSOR_STALE = "BACKTEST_ARCHIVE_CURSOR_STALE"
BACKTEST_ARCHIVE_PAGINATION_REQUIRED = "BACKTEST_ARCHIVE_PAGINATION_REQUIRED"

EVIDENCE_LABEL = "CONTROLLED/REPLAY"
# Paper fill-path pending states (paper_application): the backtest day driver
# pumps the product's own fill-poll unit for exactly these states.
_PENDING_FILL_STATES = (
    "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
)
PROVIDER_IDS = ("EFINANCE", "AKSHARE", "TUSHARE", "IFIND")
SYMBOL_PATTERN = re.compile(r"^[0-9]{6}(\.(SH|SZ|BJ))?$")
DATE_PATTERN = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
BACKTEST_ID_PATTERN = re.compile(r"^bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$")
REQUEST_KEY_PATTERN = re.compile(r"^btreq-[0-9a-f]{64}$")
DEFAULT_REPLAY_STRATEGY = "BACKTEST-REPLAY-STRATEGY@1"
STRATEGY_CONFIG_SCHEMA = "AQN-STRATEGY-OPTIMIZATION-RUN-CONFIG/1"
STRATEGY_CONFIG_REPORT_SCHEMA = "AQN-BACKTEST-STRATEGY-CONFIGURATION-REPORT/1"
STRATEGY_PARAMETER_FIELDS = frozenset({
    "max_position_lots", "max_cash_fraction",
    "minimum_listing_calendar_months", "exclude_symbols",
    "research_universe_max", "research_interval_minutes",
    "market_observation_interval_seconds",
})
SCOPED_PRESET_DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
CONFIGURATION_DIGEST_PATTERN = re.compile(r"^(?:sha256:)?[0-9a-f]{64}$")
_BACKTEST_SYMBOL_PATTERN = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_MINUTE_DATASET_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,160}$")
_MINUTE_DATASET_DIGEST_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_USE_RUNNER_MINUTE_REPLAY_INPUT = object()
ARCHIVE_DIR_NAME = "_archive"
LOCK_FILE_NAME = ".aq-next-profile.lock"
MAX_SYMBOLS = 10
MIN_RANGE_TRADING_DAYS = 5
MAX_RANGE_TRADING_DAYS = 750
MAX_RETAINED_RUNS = 20
ARCHIVED_REPORTS_DEFAULT_LIMIT = 50
ARCHIVED_REPORTS_MAX_LIMIT = 100
_ARCHIVE_CURSOR_MAX_CHARS = 2048
REPORT_SCHEMA_VERSION = 1
REGISTRY_FILE = "backtest-runs.json"
REPORTS_DIR = "reports"
_REGISTRY_READ_MAX_ATTEMPTS = 4
_REGISTRY_READ_RETRY_DEADLINE_SECONDS = 0.2
_REGISTRY_READ_BACKOFF_SECONDS = (0.01, 0.03, 0.05)
#: Local-time morning open of the default replay session window (C3).
SESSION_WINDOW_START = time(9, 30)
#: Local-time morning close of the default replay session window (C3).  The
#: replay clock's virtual-time hold sits at the FIRST session close, matching
#: the Paper policy manifest's AM session (paper_default_policy execution
#: timing).  A1FIX5 (ENGINEERING_DECISION, USER_CONFIRMED 2026-10-02): the
#: afternoon session still runs through the manifest's 15:00 window/freeze,
#: reached by the day driver's post-tick afternoon re-anchor.
SESSION_WINDOW_AM_CLOSE = time(11, 30)


class BacktestRequestError(ValueError):
    """A client-facing refusal carrying a PLAN refusal code + subcode."""

    def __init__(
        self, code: str, message: str = "", *, subcode: str | None = None
    ) -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.subcode = subcode


class BacktestRunInternalError(RuntimeError):
    """An unclassified runner/assembly failure (BACKTEST_RUN_INTERNAL)."""


def _read_registry_text(path: Path) -> str:
    """Read an existing registry file through bounded Windows sharing retries."""
    deadline = monotonic_time.monotonic() + _REGISTRY_READ_RETRY_DEADLINE_SECONDS
    for attempt in range(_REGISTRY_READ_MAX_ATTEMPTS):
        if attempt and monotonic_time.monotonic() >= deadline:
            break
        try:
            return path.read_text(encoding="utf-8")
        except PermissionError:
            if attempt + 1 >= _REGISTRY_READ_MAX_ATTEMPTS:
                break
            remaining = deadline - monotonic_time.monotonic()
            if remaining <= 0:
                break
            delay = min(_REGISTRY_READ_BACKOFF_SECONDS[attempt], remaining)
            if delay <= 0:
                break
            monotonic_time.sleep(delay)
            if monotonic_time.monotonic() >= deadline:
                break
    # Keep the public failure stable and avoid leaking the local OS/path text.
    raise BacktestRequestError(BACKTEST_REGISTRY_BUSY) from None


@dataclass(frozen=True, slots=True)
class _PreparedBacktestSubmission:
    """Process-owned immutable request identity, before any durable submit."""

    _owner_nonce: object = field(repr=False, compare=False)
    ticket_nonce: object = field(repr=False, compare=False)
    backtest_id: str
    symbols: tuple[str, ...]
    start_date: str
    end_date: str
    initial_cash: str
    clock_speed: int | float
    data_binding_id: str
    request_key: str
    notes: str
    strategy_config_json: str
    minute_dataset_id: str | None = None
    minute_dataset_digest: str | None = None
    minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = field(
        default=None, repr=False, compare=False,
    )

    @property
    def requested_strategy_version(self) -> str:
        return _requested_replay_strategy(json.loads(self.strategy_config_json))


# ---------------------------------------------------------------------------
# identity: backtest_id + request_key formula (C1)
# ---------------------------------------------------------------------------


def generate_backtest_id(now: datetime | None = None) -> str:
    """bt-<UTC yyyyMMddTHHMMSSZ>-<8 lowercase hex>, server-side only (SEC-3)."""
    moment = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    stamp = moment.strftime("%Y%m%dT%H%M%SZ")
    backtest_id = "bt-" + stamp + "-" + uuid4().hex[:8]
    if BACKTEST_ID_PATTERN.fullmatch(backtest_id) is None:  # pragma: no cover
        raise BacktestRunInternalError("generated backtest_id failed its own pattern")
    return backtest_id


def normalize_symbols(symbols: Iterable[str]) -> tuple[str, ...]:
    """Deduplicate, complete bare codes with their exchange suffix, sort."""
    if symbols is None or isinstance(symbols, (str, bytes)):
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, "symbols must be a list",
            subcode="INVALID_SYMBOLS",
        )
    try:
        raw = tuple(symbols)
    except TypeError as exc:
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, "symbols must be iterable",
            subcode="INVALID_SYMBOLS",
        ) from exc
    completed: set[str] = set()
    for symbol in raw:
        if (
            not isinstance(symbol, str)
            or SYMBOL_PATTERN.fullmatch(symbol.strip()) is None
        ):
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID, f"invalid symbol {symbol!r}",
                subcode="INVALID_SYMBOLS",
            )
        text = symbol.strip().upper()
        if "." not in text:
            if text.startswith(("5", "6")):
                text += ".SH"
            elif text.startswith(("4", "8", "920")):
                text += ".BJ"
            else:
                text += ".SZ"
        completed.add(text)
    if not completed:
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, "symbols must not be empty",
            subcode="INVALID_SYMBOLS",
        )
    if len(completed) > MAX_SYMBOLS:
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID,
            f"at most {MAX_SYMBOLS} symbols per backtest",
            subcode="INVALID_SYMBOLS",
        )
    return tuple(sorted(completed))


def derive_request_key(
    *,
    symbols: Iterable[str],
    start_date: str,
    end_date: str,
    initial_cash: Any,
    data_binding_id: str,
    strategy_config: Mapping[str, Any] | None = None,
    minute_dataset_id: str | None = None,
    minute_dataset_digest: str | None = None,
) -> str:
    """The request_key formula, verbatim from PLAN contract C1."""
    normalized = normalize_symbols(symbols)
    strategy_hash = hashlib.sha256(
        json.dumps(
            {"strategy_config": dict(strategy_config or {})},
            ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str,
        ).encode("utf-8")
    ).hexdigest()[:16]
    cash_text = f"{Decimal(str(initial_cash)):.2f}"
    raw = (
        "v1"
        "backtest"
        + "|" + ",".join(normalized)
        + "|" + start_date + "|" + end_date
        + "|" + cash_text
        + "|" + data_binding_id
        + "|" + strategy_hash
    )
    if minute_dataset_id is not None or minute_dataset_digest is not None:
        if (
            type(minute_dataset_id) is not str
            or _MINUTE_DATASET_ID_PATTERN.fullmatch(minute_dataset_id) is None
            or type(minute_dataset_digest) is not str
            or _MINUTE_DATASET_DIGEST_PATTERN.fullmatch(minute_dataset_digest) is None
        ):
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID,
                "minute dataset identity is invalid",
                subcode="INVALID_SYMBOLS",
            )
        raw += "|minute_dataset=" + minute_dataset_id + "|sha256=" + minute_dataset_digest
    return "btreq-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _normalize_strategy_config(value: object) -> dict[str, Any]:
    """Validate the bounded, non-secret preset snapshot used by optimization.

    Ordinary backtest callers omit this field and keep the v1 request key
    formula unchanged. Optimization callers carry the exact owner-issued
    preset identity plus its typed editable projection.
    """
    if value is None or type(value) is dict and not value:
        return {}
    required = {
        "schema", "source", "preset_id", "preset_version", "preset_digest",
        "configuration_digest", "parent_preset_digest", "changes",
        "field_diff", "parameters",
    }
    if (
        type(value) is not dict or not required <= set(value)
        or set(value) - required - {"strategy_version", "strategy_version_digest"}
    ):
        raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid")
    if (
        value.get("schema") != STRATEGY_CONFIG_SCHEMA
        or value.get("source") != "PaperPresetService.typed_configuration"
        or type(value.get("preset_id")) is not str
        or not value["preset_id"] or len(value["preset_id"]) > 128
        or isinstance(value.get("preset_version"), bool)
        or type(value.get("preset_version")) is not int
        or value["preset_version"] < 1
        or type(value.get("preset_digest")) is not str
        or SCOPED_PRESET_DIGEST_PATTERN.fullmatch(value["preset_digest"]) is None
        or type(value.get("configuration_digest")) is not str
        or CONFIGURATION_DIGEST_PATTERN.fullmatch(value["configuration_digest"]) is None
        or (
            value.get("parent_preset_digest") is not None
            and (
                type(value.get("parent_preset_digest")) is not str
                or SCOPED_PRESET_DIGEST_PATTERN.fullmatch(value["parent_preset_digest"]) is None
            )
        )
    ):
        raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid")
    if "strategy_version" in value and (
        type(value["strategy_version"]) is not str
        or not value["strategy_version"]
        or len(value["strategy_version"]) > 128
        or value["strategy_version"] != value["strategy_version"].strip()
        or any(ord(char) < 0x20 for char in value["strategy_version"])
    ):
        raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid")
    if "strategy_version_digest" in value and (
        type(value.get("strategy_version")) is not str
        or not value["strategy_version"]
        or type(value["strategy_version_digest"]) is not str
        or _MINUTE_DATASET_DIGEST_PATTERN.fullmatch(
            value["strategy_version_digest"]
        ) is None
    ):
        raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid")
    changes = value.get("changes")
    field_diff = value.get("field_diff")
    parameters = value.get("parameters")
    if (
        type(changes) is not dict or set(changes) - STRATEGY_PARAMETER_FIELDS
        or type(field_diff) is not dict or set(field_diff) - (STRATEGY_PARAMETER_FIELDS | {"schedule"})
        or type(parameters) is not dict or set(parameters) - STRATEGY_PARAMETER_FIELDS
    ):
        raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid")
    for field_name, parameter in parameters.items():
        if field_name == "max_position_lots":
            valid = (
                not isinstance(parameter, bool)
                and type(parameter) is int
                and 1 <= parameter <= 1_000_000
            )
        elif field_name == "max_cash_fraction":
            try:
                fraction = Decimal(parameter) if type(parameter) is str else Decimal("NaN")
                valid = fraction.is_finite() and Decimal("0") < fraction <= Decimal("1")
            except (InvalidOperation, ValueError):
                valid = False
        elif field_name == "minimum_listing_calendar_months":
            valid = (
                not isinstance(parameter, bool)
                and type(parameter) is int
                and 1 <= parameter <= 120
            )
        elif field_name == "exclude_symbols":
            valid = (
                type(parameter) is list and len(parameter) <= 128
                and all(type(symbol) is str and _BACKTEST_SYMBOL_PATTERN.fullmatch(symbol) for symbol in parameter)
                and len(parameter) == len(set(parameter))
            )
        elif field_name == "research_universe_max":
            valid = (
                not isinstance(parameter, bool) and type(parameter) is int
                and 1 <= parameter <= 16
            )
        elif field_name == "research_interval_minutes":
            valid = (
                not isinstance(parameter, bool) and type(parameter) is int
                and 5 <= parameter <= 120
            )
        else:
            valid = (
                not isinstance(parameter, bool) and type(parameter) is int
                and 30 <= parameter <= 300
            )
        if not valid:
            raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid")
    try:
        encoded = json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        )
        if len(encoded.encode("utf-8")) > 32_768:
            raise ValueError
        normalized = json.loads(encoded)
    except (TypeError, ValueError, OverflowError):
        raise BacktestRequestError(BACKTEST_REQUEST_INVALID, "strategy_config is invalid") from None
    if _requested_replay_strategy(normalized) == MARKET_PAPER_STRATEGY:
        from aq_next.paper_presets import _saved_strategy_identity

        expected = _saved_strategy_identity(None, MARKET_PAPER_STRATEGY)["strategy_digest"]
        if normalized.get("strategy_version_digest") != expected:
            raise BacktestRequestError(BACKTEST_REPLAY_STRATEGY_BINDING_INVALID)
    return normalized


def _requested_replay_strategy(strategy_config: object) -> str:
    if isinstance(strategy_config, Mapping) and strategy_config.get("strategy_version") == MARKET_PAPER_STRATEGY:
        return MARKET_PAPER_STRATEGY
    return DEFAULT_REPLAY_STRATEGY


def _strategy_config_digest(value: Mapping[str, Any]) -> str:
    if not value:
        return ""
    encoded = json.dumps(
        dict(value), ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def _validate_date_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or DATE_PATTERN.fullmatch(value) is None:
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, f"{field} must be YYYY-MM-DD",
            subcode="INVALID_RANGE",
        )
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError as exc:
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, f"{field} is not a real date",
            subcode="INVALID_RANGE",
        ) from exc
    return value


def _initial_cash_text(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, "initial_cash must be a positive number",
            subcode="INVALID_CASH",
        )
    try:
        cash = Decimal(str(value))
    except Exception as exc:
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID, "initial_cash must be a positive number",
            subcode="INVALID_CASH",
        ) from exc
    if not cash.is_finite() or cash <= 0 or cash != cash.quantize(Decimal("0.01")):
        raise BacktestRequestError(
            BACKTEST_REQUEST_INVALID,
            "initial_cash must be a positive 2-decimal amount",
            subcode="INVALID_CASH",
        )
    return f"{cash:.2f}"


def _validate_clock_speed(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BacktestRequestError(
            REPLAY_CLOCK_SPEED_INVALID, "clock_speed must be a number"
        )
    speed = float(value)
    if speed != speed or speed not in (speed,) or not (1e-308 < abs(speed) < 1e308):
        raise BacktestRequestError(REPLAY_CLOCK_SPEED_INVALID, "clock_speed must be finite")
    import math

    if not math.isfinite(speed):
        raise BacktestRequestError(REPLAY_CLOCK_SPEED_INVALID, "clock_speed must be finite")
    if not CLOCK_SPEED_MIN <= speed <= CLOCK_SPEED_MAX:
        raise BacktestRequestError(
            REPLAY_CLOCK_SPEED_INVALID,
            f"clock_speed must be within [{CLOCK_SPEED_MIN}, {CLOCK_SPEED_MAX}]",
        )
    return speed


def _main_profile_operation(method):
    """Hold the original Workbench Lease across one runner operation."""
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        lease = getattr(self, "profile_lease", None)
        if type(lease) is not ProfileLease:
            raise BacktestRequestError("PROFILE_LEASE_REQUIRED")
        with lease.operation():
            return method(self, *args, **kwargs)
    return wrapped


@contextmanager
def _capture_realized_sell_pnl(runtime: Any, run_state: dict[str, Any]):
    """Capture the original Ledger's realized-P&L delta for each sell fill.

    The Runner does not recalculate lot allocation, fees, or cash movement.
    It observes the Ledger snapshot immediately before and after the existing
    confirmation call and associates that owner-computed delta with the fill
    that the same call committed.
    """
    ledger = getattr(runtime, "_ledger", None)
    if not callable(getattr(ledger, "snapshot", None)):
        yield
        return
    records = run_state.setdefault("realized_sell_pnl_by_fill", {})
    originals: dict[str, Any] = {}

    def wrap(name: str, original: Callable[..., Any]):
        def captured(*args, **kwargs):
            order_id = kwargs.get("order_id")
            if type(order_id) is not str and len(args) > 1 and type(args[1]) is str:
                order_id = args[1]
            before = None
            try:
                before = ledger.snapshot()
            except Exception:
                pass
            receipt = original(*args, **kwargs)
            if type(order_id) is not str or type(before) is not dict:
                return receipt
            try:
                after = ledger.snapshot()
                before_order = (before.get("orders") or {}).get(order_id)
                after_order = (after.get("orders") or {}).get(order_id)
                if not isinstance(after_order, Mapping):
                    return receipt
                terms = after_order.get("terms") or {}
                if (after_order.get("side") or terms.get("side")) != "SELL":
                    return receipt
                before_progress = (
                    before_order.get("fill_progress")
                    if isinstance(before_order, Mapping) else None
                )
                after_progress = after_order.get("fill_progress")
                before_fills = before_progress.get("fills", []) if isinstance(before_progress, Mapping) else None
                after_fills = after_progress.get("fills", []) if isinstance(after_progress, Mapping) else None
                if type(before_fills) is list and type(after_fills) is list:
                    first_index = len(before_fills)
                    new_count = len(after_fills) - first_index
                    if new_count <= 0:
                        return receipt
                    indices = range(first_index, len(after_fills))
                elif (
                    after_order.get("state") == "FILLED"
                    and (not isinstance(before_order, Mapping) or before_order.get("state") != "FILLED")
                ):
                    indices = (0,)
                else:
                    return receipt
                try:
                    realized_delta = (
                        Decimal(str(after.get("realized_pnl")))
                        - Decimal(str(before.get("realized_pnl")))
                    )
                    if not realized_delta.is_finite():
                        raise ArithmeticError
                    realized_text = format(realized_delta.quantize(Decimal("0.01")), ".2f")
                except (ArithmeticError, InvalidOperation, TypeError, ValueError):
                    realized_text = None
                target = records.setdefault(order_id, {})
                if len(indices) == 1:
                    target[str(next(iter(indices)))] = realized_text
                else:
                    # A single Ledger command is not expected to append more
                    # than one fill. Keep the evidence unavailable if that
                    # owner contract changes; never distribute one aggregate
                    # delta across multiple fills.
                    for index in indices:
                        target[str(index)] = None
            except Exception:
                # Report instrumentation must never alter the settlement path.
                return receipt
            return receipt
        return captured

    for name in ("confirm", "confirm_phase", "confirm_phase_order_v2"):
        original = getattr(runtime, name, None)
        if callable(original):
            originals[name] = original
            setattr(runtime, name, wrap(name, original))
    try:
        yield
    finally:
        for name, original in originals.items():
            setattr(runtime, name, original)


def replay_trading_days(
    calendar: TradingCalendar, start_date: str, end_date: str
) -> tuple[date, ...]:
    """Closed-range trading days from the calendar (fail closed outside)."""
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    if start > end:
        return ()
    days: list[date] = []
    for raw in calendar.days:
        if raw < start_date:
            continue
        if raw > end_date:
            break
        days.append(date.fromisoformat(raw))
    return tuple(days)


def _schedule_run_time(day: date) -> datetime:
    """The day's schedule run time (09:31 Asia/Shanghai)."""
    return datetime.combine(day, time(9, 31, 0), SHANGHAI)


def _import_market_paper_replay_snapshot(
    runtime, replay_clock: ReplayBacktestClock, receipt_reader: BacktestHistoryProvider,
    snapshot, lineage, selection, *, source_application,
):
    """Import qualified, receipt-linked prices into the issued replay child."""
    from aq_next.data.paper_market_data import HistoricalSnapshotLineage, ObservedPaperMarketData
    from aq_next.data.snapshots import SourceOrigin
    from aq_next.paper_replay_qualification import HistoricalReplaySelection
    from aq_next.persistence.profile_lease import _validate_child_admission
    from aq_next.runtime import ApplicationRuntime

    if type(runtime) is not ApplicationRuntime:
        raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED)
    child_lease = runtime.profile_lease
    profile = child_lease.profile_root
    source_lease = source_application._profile_lease
    if type(selection) is not HistoricalReplaySelection:
        raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED)
    cutoff = selection.knowledge_cutoff
    if (
        profile.parent != source_lease.profile_root / "backtest"
        or not BACKTEST_ID_PATTERN.fullmatch(profile.name)
        or not _validate_child_admission(
            child_lease._family_admission, child_root=profile, family_root=source_lease.profile_root,
        )
        or child_lease._family_admission._parent_ref() is not source_lease
        or type(replay_clock) is not ReplayBacktestClock or runtime._ledger.clock is not replay_clock
        or runtime._strategy_version != MARKET_PAPER_STRATEGY
        or runtime._decision_schema_version != 2
        or replay_clock.replay_now() < cutoff or replay_clock.current_day != cutoff.date()
        or type(receipt_reader) is not BacktestHistoryProvider or not receipt_reader._cache.read_only
        or receipt_reader._cache.profile_lease is not source_lease
        or type(lineage) is not HistoricalSnapshotLineage or lineage.qualification != "SOURCE"
        or runtime is source_application._runtime
    ):
        raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED)
    runtime.profile_lease.assert_owner()
    source_resources = source_application._runtime_qualification_resources
    source_owner = source_resources.snapshot_resolver.__self__
    ObservedPaperMarketData.revalidate_historical_snapshot_lineage(
        source_owner, lineage, snapshot, selection, resources=source_resources,
        application=source_application, profile_lease=source_application._profile_lease,
        execution_policy=source_application.spec.policy,
    )
    version_ids = {key: revision for key, revision, _ in snapshot.lineage_record.availability_manifest}
    symbols = {instrument.instrument_id: instrument.symbol for instrument in snapshot.instruments}
    for bars, adjustment in ((snapshot.raw_prices, "raw"), (snapshot.research_prices, "qfq")):
        if {bar.instrument_id for bar in bars} != set(symbols):
            raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE)
        for instrument_id, symbol in symbols.items():
            selected = {bar.trade_date.isoformat(): bar for bar in bars if bar.instrument_id == instrument_id}
            days = sorted(selected)
            view = receipt_reader.replay_view_as_known_at(
                symbol, cutoff.isoformat(), window=(days[0], days[-1]),
                adjust=adjustment, expected_dates=days,
            )
            versions = {row["date"]: row["version_id"] for row in view["source_lineage"]["rows"]}
            rows = {row["date"]: row for row in view["rows"]}
            for day, bar in selected.items():
                key = f"price|{bar.basis.value}|{instrument_id}|{day}"
                row = rows.get(day)
                if (row is None or versions[day] != version_ids[key]
                        or any(Decimal(str(row[field])) != getattr(bar, field)
                               for field in ("open", "high", "low", "close", "volume"))
                        or (bar.amount_cny is not None and (
                            row.get("amount") is None or Decimal(str(row["amount"])) != bar.amount_cny
                        ))):
                    raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE)

    # Read the checked bytes after lineage validation. Import into the child's
    # own store, preserving the actual retrieval interval recorded by the issuer.
    payload = snapshot.stored_path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != snapshot.content_hash:
        raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED)
    return runtime.import_snapshot(payload, cutoff=cutoff, source_origin=SourceOrigin.OBSERVED_FREE)


def run_market_paper_replay_decision(
    runtime, replay_clock, receipt_reader, snapshot, lineage, selection, *, source_application, expires_at,
):
    """Run one official decision over a qualified replay snapshot."""
    imported = _import_market_paper_replay_snapshot(
        runtime, replay_clock, receipt_reader, snapshot, lineage, selection,
        source_application=source_application,
    )
    cutoff = selection.knowledge_cutoff
    return runtime.research_snapshot(
        imported, task_id=lineage.task_id, expires_at=expires_at,
        symbols=selection.symbols, mode="PAPER", bounded_not_before=cutoff, bounded_not_after=cutoff,
    )


def day_window_start(day: date) -> datetime:
    return datetime.combine(day, SESSION_WINDOW_START, SHANGHAI)


# ---------------------------------------------------------------------------
# run registry (backtest-runs.json; S9: mutual exclusion via the profile lease)
# ---------------------------------------------------------------------------


class RunRegistry:
    """JSON run registry inside one backtest profile (C4 profile_layout)."""

    def __init__(self, path: Path, *, profile_lease: ProfileLease) -> None:
        if type(profile_lease) is not ProfileLease:
            raise BacktestRunInternalError("PROFILE_LEASE_REQUIRED")
        try:
            profile_lease.assert_owner()
            profile_lease.assert_store_path(path)
            # Keep the caller's component spelling after validation. A run
            # registry is also read through the parent lease while a child
            # run is active, so canonicalizing a timestamped child component
            # here can make later parent-relative binding checks disagree on
            # Windows (the filesystem is case-insensitive, the Lease binding
            # records the original relative components).
            self.path = Path(path).expanduser().absolute()
        except Exception as exc:
            raise BacktestRunInternalError("PROFILE_LEASE_NOT_OWNER") from exc
        self.profile_lease = profile_lease
        self._lock = threading.Lock()

    def read(self) -> dict[str, dict[str, Any]]:
        with self.profile_lease.operation(), self._lock:
            path = self.profile_lease.assert_store_path(self.path)
            if not path.is_file():
                return {}
            try:
                body = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                raise BacktestRunInternalError(
                    f"backtest run registry unreadable: {type(exc).__name__}"
                ) from exc
            runs = body.get("runs") if isinstance(body, dict) else None
            if not isinstance(runs, dict):
                raise BacktestRunInternalError("backtest run registry shape invalid")
            return runs

    def write(self, runs: Mapping[str, Mapping[str, Any]]) -> None:
        with self.profile_lease.commit_operation(), self._lock:
            self.profile_lease.assert_store_path(self.path)
            # Keep the validated input spelling for subsequent checks. The
            # Windows Lease binding is keyed to exact relative components,
            # including the uppercase ``T`` in generated run IDs.
            path = self.path
            # The registry file itself is a strict descendant and its path
            # check validates every parent. The run directory can also be the
            # exact child-Lease root, which is not a valid store target for a
            # second assert_store_path call.
            lease_root = os.path.normcase(os.path.normpath(
                str(Path(self.profile_lease.profile_root).absolute())
            ))
            parent_key = os.path.normcase(os.path.normpath(str(path.parent)))
            if parent_key != lease_root:
                self.profile_lease.assert_store_path(path.parent)
            path.parent.mkdir(parents=True, exist_ok=True)
            if parent_key != lease_root:
                self.profile_lease.assert_store_path(path.parent)
            body = {
                "schema_version": 1,
                "request_key_formula": "v1",
                "runs": {key: dict(value) for key, value in runs.items()},
            }
            # Atomic replace (REP-1): readers only observe old or complete data.
            tmp_path = path.with_name(f"{path.name}.{uuid4().hex}.tmp")
            try:
                self.profile_lease.assert_store_path(tmp_path)
                tmp_path.write_text(
                    json.dumps(body, ensure_ascii=False, indent=2, sort_keys=True),
                    encoding="utf-8",
                )
                self.profile_lease.assert_store_path(tmp_path)
                # Windows may transiently deny replacement while a reader
                # holds the target open without FILE_SHARE_DELETE.
                for _attempt in range(200):
                    try:
                        self.profile_lease.assert_store_path(path)
                        if os.name == "nt":
                            with self.profile_lease.store_path_scope(
                                path, allow_leaf_replacement=True
                            ):
                                self.profile_lease.replace_store_leaf(path, tmp_path)
                        else:
                            os.replace(tmp_path, path)
                        break
                    except PermissionError:
                        if _attempt == 199:
                            raise
                        threading.Event().wait(0.002 if _attempt < 100 else 0.01)
            except BaseException:
                # Handle-relative Windows replacement can leave a recovery
                # journal when the owner cannot prove which leaf was installed.
                # Preserve its staged object for recovery; ordinary failures
                # and non-Windows writes still clean up their temporary leaf.
                if os.name != "nt":
                    try:
                        self.profile_lease.assert_store_path(tmp_path)
                        tmp_path.unlink(missing_ok=True)
                    except OSError:
                        pass
                raise

    def update(self, backtest_id: str, **changes: Any) -> dict[str, Any]:
        with self.profile_lease.operation():
            runs = self.read()
            entry = runs.get(backtest_id)
            if entry is None:
                raise BacktestRunInternalError(f"registry entry missing for {backtest_id}")
            entry.update(changes)
            self.write(runs)
            return entry


# ---------------------------------------------------------------------------
# replay data adapter (the provider factory ObservedPaperMarketData consumes)
# ---------------------------------------------------------------------------


def _history_adapter(
    cache: BacktestHistoryCache,
    symbols: tuple[str, ...],
    clock: Callable[[], Any],
    minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = None,
    profile_lease: ProfileLease | None = None,
    adjustment_factor_cache: BacktestHistoryCache | None = None,
    history_date_range: tuple[str, str] | None = None,
    history_expected_dates: tuple[str, ...] | None = None,
    source_receipt_cache_paths: Mapping[
        str, tuple[tuple[Path, ProfileLease], ...]
    ] | None = None,
    exchange_qualified_history: bool = False,
):
    """Build the provider factory bound to one cache + replay clock.

    Each factory call returns a fresh ReplayCacheMarketProvider view over the
    same underlying cache file (SQLite readers are independent connections).
    """
    return ReplayCacheMarketProvider(
        cache, symbols, clock, minute_replay_input=minute_replay_input,
        profile_lease=profile_lease,
        adjustment_factor_cache=adjustment_factor_cache,
        history_date_range=history_date_range,
        history_expected_dates=history_expected_dates,
        source_receipt_cache_paths=source_receipt_cache_paths,
        exchange_qualified_history=exchange_qualified_history,
    )


def make_replay_adapter_factory(
    cache: BacktestHistoryCache,
    *,
    symbols: tuple[str, ...],
    clock: Callable[[], Any],
    lease: ProfileLease | None = None,
    minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = None,
    adjustment_factor_cache: BacktestHistoryCache | None = None,
    history_date_range: tuple[str, str] | None = None,
    history_expected_dates: tuple[str, ...] | None = None,
    source_receipt_cache_paths: Mapping[
        str, tuple[tuple[Path, ProfileLease], ...]
    ] | None = None,
    exchange_qualified_history: bool = False,
) -> Callable[[], Any]:
    """Build the original REPLAY provider with an optional local minute input.

    Daily history remains in the owned cache. Configured minute CSV inputs are
    exact-scope, read-only replay data; they do not qualify a natural Paper
    source or claim executable capacity.
    """
    if adjustment_factor_cache is not None and (
        type(adjustment_factor_cache) is not BacktestHistoryCache
        or adjustment_factor_cache._provider_id != "TUSHARE"
        or adjustment_factor_cache.profile_lease is not cache.profile_lease
    ):
        raise BacktestRequestError("BACKTEST_HISTORY_ADJUSTMENT_FACTOR_PROVIDER_INVALID")
    if minute_replay_input is not None:
        if type(minute_replay_input) not in {
            ConfiguredMinuteReplayInput, ConfiguredMinuteReplayDataset,
        }:
            raise BacktestRequestError("MINUTE_REPLAY_INPUT_INVALID")
        try:
            minute_replay_input.validate_symbols(symbols)
        except ConfiguredMinuteReplayError as exc:
            raise BacktestRequestError(exc.code) from exc
    normalized_expected_dates = None
    if history_expected_dates is not None:
        if not isinstance(history_expected_dates, (tuple, list)):
            raise BacktestRequestError(
                "BACKTEST_HISTORY_REPLAY_EXPECTED_DATES_INVALID"
            )
        try:
            values = []
            for value in history_expected_dates:
                if (type(value) is not str
                        or date.fromisoformat(value).isoformat() != value):
                    raise ValueError
                values.append(value)
            normalized_expected_dates = tuple(sorted(set(values)))
        except (TypeError, ValueError):
            raise BacktestRequestError(
                "BACKTEST_HISTORY_REPLAY_EXPECTED_DATES_INVALID"
            ) from None
    normalized_receipt_paths: dict[
        str, tuple[tuple[Path, ProfileLease], ...]
    ] = {}
    if source_receipt_cache_paths is not None:
        if not isinstance(source_receipt_cache_paths, Mapping):
            raise BacktestRequestError(
                "BACKTEST_HISTORY_SOURCE_CACHE_BINDING_INVALID"
            )
        for source_id, entries in source_receipt_cache_paths.items():
            if source_id not in PROVIDER_IDS or not isinstance(entries, (tuple, list)):
                raise BacktestRequestError(
                    "BACKTEST_HISTORY_SOURCE_CACHE_BINDING_INVALID"
                )
            normalized_entries = []
            for entry in entries:
                if (
                    not isinstance(entry, (tuple, list))
                    or len(entry) != 2
                    or not isinstance(entry[0], Path)
                    or type(entry[1]) is not ProfileLease
                ):
                    raise BacktestRequestError(
                        "BACKTEST_HISTORY_SOURCE_CACHE_BINDING_INVALID"
                    )
                normalized_entries.append((entry[0], entry[1]))
            normalized_receipt_paths[source_id] = tuple(normalized_entries)

    def factory():
        if lease is not None:
            lease.assert_owner()
        return _history_adapter(
            cache, symbols, clock,
            minute_replay_input=minute_replay_input,
            profile_lease=lease,
            adjustment_factor_cache=adjustment_factor_cache,
            history_date_range=history_date_range,
            history_expected_dates=normalized_expected_dates,
            source_receipt_cache_paths=normalized_receipt_paths,
            exchange_qualified_history=exchange_qualified_history,
        )

    return factory


def _freeze_tushare_adjustment_factors(
    source_cache: BacktestHistoryCache,
    run_cache: BacktestHistoryCache,
    symbol: str,
    begin_date: str,
    end_date: str,
    required_bar_dates: Iterable[str],
    *,
    settings: Any,
    adapter_factory: Callable[..., Any] | None = None,
) -> tuple[dict[str, Any], ...]:
    """Freeze immutable provider factors into this run's isolated cache."""
    required = set(required_bar_dates)
    factors = source_cache.read_adjustment_factors(symbol, begin_date, end_date)
    known = {row["date"] for row in factors}
    if required - known:
        from aq_next.data.configured_history import (
            ConfiguredHistoryError,
            fetch_configured_history_adjustment_factor_range,
        )

        try:
            fetched = fetch_configured_history_adjustment_factor_range(
                provider_id="TUSHARE",
                symbol=symbol,
                start=begin_date,
                end=end_date,
                settings=settings,
                adapter_factory=adapter_factory,
            )
            fetched_rows = fetched["rows"]
            fetched_dates = {row["date"] for row in fetched_rows}
            if required - known - fetched_dates:
                raise BacktestHistoryProviderError(
                    "TUSHARE_ADJUSTMENT_FACTOR_MISSING"
                )
            source_cache.write_adjustment_factors(symbol, fetched_rows)
        except BacktestHistoryProviderError:
            raise
        except ConfiguredHistoryError as exc:
            raise BacktestHistoryProviderError(exc.code) from None
        except Exception as exc:
            code = getattr(exc, "code", "")
            if type(code) is str and code.startswith("BACKTEST_HISTORY_ADJUSTMENT_FACTOR_"):
                raise BacktestHistoryProviderError(code) from None
            raise BacktestHistoryProviderError(
                "TUSHARE_ADJUSTMENT_FACTOR_STORAGE_FAILED"
            ) from None
        factors = source_cache.read_adjustment_factors(symbol, begin_date, end_date)
        known = {row["date"] for row in factors}
    if required - known:
        raise BacktestHistoryProviderError("TUSHARE_ADJUSTMENT_FACTOR_MISSING")
    try:
        run_cache.write_adjustment_factors(symbol, factors)
    except Exception as exc:
        code = getattr(exc, "code", "")
        if type(code) is str and code.startswith("BACKTEST_HISTORY_ADJUSTMENT_FACTOR_"):
            raise BacktestHistoryProviderError(code) from None
        raise BacktestHistoryProviderError(
            "TUSHARE_ADJUSTMENT_FACTOR_FREEZE_FAILED"
        ) from None
    return factors


class ReplayCacheMarketProvider:
    """Adapter exposing the ObservedPaperMarketData provider protocol.

    fetch_daily serves the per-symbol cached history as DailyQuote rows.
    fetch_intraday refuses unless an explicit local minute input was bound to
    the public replay factory; then it exposes only completed, in-scope bars.
    snapshot_document mirrors the real provider's document shape with the
    replay provider identity.
    """

    provider_id = "BACKTEST-HISTORY-REPLAY"

    def __init__(
        self,
        cache: BacktestHistoryCache,
        symbols: tuple[str, ...],
        clock: Callable[[], Any],
        *,
        minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = None,
        profile_lease: ProfileLease | None = None,
        adjustment_factor_cache: BacktestHistoryCache | None = None,
        history_date_range: tuple[str, str] | None = None,
        history_expected_dates: tuple[str, ...] | None = None,
        source_receipt_cache_paths: Mapping[
            str, tuple[tuple[Path, ProfileLease], ...]
        ] | None = None,
        exchange_qualified_history: bool = False,
    ) -> None:
        self._cache = cache
        self._symbols = tuple(symbols)
        self._exchange_qualified_history = exchange_qualified_history
        self._clock = clock
        self._minute_replay_input = minute_replay_input
        self._profile_lease = profile_lease
        self._adjustment_factor_cache = adjustment_factor_cache
        self._source_receipt_cache_paths = dict(source_receipt_cache_paths or {})
        self._history_expected_dates = history_expected_dates
        if history_date_range is not None:
            if type(history_date_range) is not tuple or len(history_date_range) != 2:
                raise BacktestRequestError("BACKTEST_HISTORY_REPLAY_RANGE_INVALID")
            try:
                first, last = history_date_range
                if (type(first) is not str or type(last) is not str
                        or date.fromisoformat(first).isoformat() != first
                        or date.fromisoformat(last).isoformat() != last or first > last):
                    raise ValueError
            except (TypeError, ValueError):
                raise BacktestRequestError("BACKTEST_HISTORY_REPLAY_RANGE_INVALID") from None
        self._history_date_range = history_date_range

    def _instrument_symbol(self, instrument_id: str) -> str | None:
        for symbol in self._symbols:
            try:
                if _fmd._instrument_id(_fmd._plain_symbol(symbol)) == instrument_id:
                    return symbol
            except _fmd.FreeMarketDataError:
                continue
        return None

    def _read_first_received_rows(
        self,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        knowledge_cutoff: datetime,
        expected_dates: tuple[str, ...] | None = None,
        *,
        source_only: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read price versions visible at the original decision cutoff."""
        source_paths = self._source_receipt_cache_paths or {
            self._cache._provider_id or "EFINANCE": ((None, None),),
        }
        selected: dict[str, dict[str, Any]] = {}
        projection_fields = (
            "open", "high", "low", "close", "volume", "amount",
        )
        # Only the already-bound, saved source order is eligible. The run
        # cache's date winners are acquisition coverage, not point-in-time data.
        for source_id, paths in source_paths.items():
            if source_only is not None and source_id != source_only:
                continue
            if source_id == "IFIND" or (source_id == "AKSHARE" and _fmd._symbol_identity(symbol)[1] == "BJ"):
                continue
            versions: dict[
                str, tuple[datetime, int, tuple[Any, ...], dict[str, Any], str]
            ] = {}
            for source_path, source_lease in paths:
                source_cache = self._cache
                if source_path is not None:
                    if not source_path.is_file():
                        continue
                    source_cache = BacktestHistoryCache(
                        source_path, profile_lease=source_lease, provider_id=source_id, read_only=True,
                    )
                try:
                    history_reader = BacktestHistoryProvider(
                        source_cache, source=source_id,
                    )
                    try:
                        view = history_reader.replay_view_as_known_at(
                            symbol, knowledge_cutoff.isoformat(),
                            window=(begin, end), adjust=adjust,
                        )
                    except BacktestHistoryProviderError as exc:
                        raise _fmd.FreeMarketDataError(
                            exc.code, exc.code,
                        ) from None
                finally:
                    if source_path is not None:
                        source_cache.close()
                lineage_by_date = {
                    item["date"]: item["receipt"]
                    for item in view["source_lineage"]["rows"]
                }
                for row in view["rows"]:
                    day = row["date"]
                    receipt = lineage_by_date[day]
                    try:
                        received_at = datetime.fromisoformat(
                            receipt["acquired_at_end"].replace("Z", "+00:00")
                        ).astimezone(timezone.utc)
                        sequence = int(receipt["receipt_sequence"])
                        version_id = receipt["version_id"]
                    except (AttributeError, KeyError, TypeError, ValueError):
                        raise _fmd.FreeMarketDataError(
                            "FREE_DATA_SNAPSHOT_TIME_INVALID",
                            "invalid first-received receipt metadata",
                        ) from None
                    projection = tuple(row[field] for field in projection_fields)
                    previous = versions.get(day)
                    if previous is not None and received_at == previous[0]:
                        if projection != previous[2]:
                            raise _fmd.FreeMarketDataError(
                                "FREE_DATA_SNAPSHOT_TIME_INVALID",
                                "conflicting source-cache versions share a receipt time",
                            )
                        if sequence <= previous[1]:
                            continue
                    elif previous is not None and received_at < previous[0]:
                        continue
                    versions[day] = (received_at, sequence, projection, row, version_id)
            if adjust == "qfq" and versions:
                # A provider's QFQ response is one adjustment vintage. We
                # have no proof that distinct responses share an anchor.
                anchor = max(versions.values(), key=lambda item: item[:2])[4]
                selected = {day: version[3] for day, version in versions.items() if version[4] == anchor}
                break
            for day, version in versions.items():
                selected.setdefault(day, version[3])
        if expected_dates is not None:
            cutoff = knowledge_cutoff.astimezone(SHANGHAI)
            required = {
                day for day in expected_dates
                if begin <= day <= end
                and _fmd.daily_bar_available_at(date.fromisoformat(day)) <= cutoff
            }
            missing = sorted(required - selected.keys())
            if missing:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_EMPTY",
                    "receipt-backed daily history has uncovered dates: "
                    + ",".join(missing),
                )
        return [selected[day] for day in sorted(selected)]

    def _quote_rows(
        self,
        symbols: tuple[str, ...] | list[str],
        adjusted: bool,
        *,
        expected_range: tuple[str, str] | None = None,
    ) -> tuple[tuple[Any, ...], str]:
        reading = self._clock()
        moment = getattr(reading, "lower", reading)
        now = moment.astimezone(SHANGHAI)
        as_of = now.date().isoformat()
        history_begin, history_end = self._history_date_range or ("1970-01-01", as_of)
        history_end = min(history_end, as_of)
        expected_dates = None
        if self._history_expected_dates is not None:
            expected_dates = tuple(
                day for day in self._history_expected_dates
                if history_begin <= day <= history_end
                and (
                    expected_range is None
                    or expected_range[0] <= day <= expected_range[1]
                )
            )
        rows: list[Any] = []
        if history_begin > history_end:
            return (), as_of
        for symbol in symbols:
            plain = _fmd._plain_symbol(symbol)
            instrument_id = _fmd._instrument_id(plain)
            # Whole receipts can retain supporting rows outside the frozen
            # run range. The strict history reader clips those rows, applies
            # the replay instant to local receipt acquisition, and enforces
            # the daily-bar publication policy before building quotes.
            selected_provider = getattr(self._cache, "_provider_id", None)
            if selected_provider == "IFIND" and not adjusted:
                raise _fmd.FreeMarketDataError(
                    "IFIND_VOLUME_AMOUNT_UNVERIFIED",
                    "cached iFinD rows have no verified volume/amount contract",
                )
            if adjusted and selected_provider == "IFIND":
                raise _fmd.FreeMarketDataError(
                    selected_provider + "_ADJUST_UNSUPPORTED",
                    "the configured source does not provide research adjustment factors",
                )
            use_tushare_factors = adjusted and selected_provider == "TUSHARE"
            history_adjust = (
                "raw" if (not adjusted or use_tushare_factors) else "qfq"
            )
            reader_expected_dates = expected_dates
            if (
                adjusted and selected_provider is None
                and self._adjustment_factor_cache is not None
            ):
                # If no native QFQ is visible, TuShare can provide the
                # entire series from its RAW rows and one visible factor anchor.
                reader_expected_dates = None
            view = {
                "rows": self._read_first_received_rows(
                    symbol if self._exchange_qualified_history else plain,
                    history_begin, history_end, history_adjust, moment,
                    expected_dates=reader_expected_dates,
                ),
            }
            if any(row.get("provider_id") == "IFIND" for row in view["rows"]):
                raise _fmd.FreeMarketDataError(
                    "IFIND_VOLUME_AMOUNT_UNVERIFIED",
                    "mixed cached iFinD rows have no verified volume/amount contract",
                )
            if (adjusted and selected_provider is None and self._adjustment_factor_cache is not None
                    and not view["rows"]):
                factor_rows = self._read_first_received_rows(
                    plain, history_begin, history_end, "raw", moment, source_only="TUSHARE",
                )
                if factor_rows:
                    view["rows"] = factor_rows
                    use_tushare_factors = True
            from aq_next.data.backtest_history_providers import (
                BacktestHistoryProviderError,
                is_future_leak,
            )

            replay_view = {
                "future_leak": None,
                "as_of_date": as_of,
                "cutoff": _fmd.daily_bar_available_at(date.fromisoformat(as_of)).isoformat(),
                "knowledge_cutoff": moment.isoformat(),
                # A daily bar is not observable until its publication policy
                # boundary.  Keep earlier rows, but withhold a same-day row
                # from the strategy until that instant has passed.
                "rows": [
                    row
                    for row in view["rows"]
                    if _fmd.daily_bar_available_at(
                        date.fromisoformat(str(row["date"]))
                    ) <= now
                ],
            }
            try:
                future_leak = is_future_leak(replay_view)
            except BacktestHistoryProviderError as exc:
                code = (
                    "FREE_DATA_PIT_LINEAGE_UNKNOWN"
                    if exc.code == "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_UNKNOWN"
                    else "FREE_DATA_SNAPSHOT_TIME_INVALID"
                )
                raise _fmd.FreeMarketDataError(
                    code, exc.code,
                ) from exc
            if future_leak:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_SNAPSHOT_TIME_INVALID", "future leak in cached history"
                )
            replay_rows = replay_view["rows"]
            if use_tushare_factors:
                from aq_next.data.backtest_history_cache import BacktestHistoryCacheError

                try:
                    factors = (self._adjustment_factor_cache or self._cache).read_adjustment_factors(
                        plain, history_begin, history_end,
                    )
                except BacktestHistoryCacheError as exc:
                    raise _fmd.FreeMarketDataError(exc.code, exc.code) from None
                visible_factors: list[tuple[str, Decimal]] = []
                seen_factor_dates: set[str] = set()
                for factor_row in factors:
                    factor_date = str(factor_row.get("date", ""))
                    try:
                        factor_day = date.fromisoformat(factor_date)
                        factor_value = Decimal(str(factor_row.get("adj_factor", "")))
                        factor_fetched_at = datetime.fromisoformat(
                            str(factor_row.get("fetched_at", "")).replace(
                                "Z", "+00:00",
                            )
                        )
                        factor_retrieved_at = datetime.fromisoformat(
                            str(factor_row.get("retrieved_at", "")).replace(
                                "Z", "+00:00",
                            )
                        )
                        if (
                            factor_fetched_at.tzinfo is None
                            or factor_fetched_at.utcoffset() is None
                            or factor_retrieved_at.tzinfo is None
                            or factor_retrieved_at.utcoffset() is None
                        ):
                            raise ValueError
                        factor_received_at = max(
                            factor_fetched_at, factor_retrieved_at,
                        ).astimezone(SHANGHAI)
                    except (ValueError, ArithmeticError):
                        raise _fmd.FreeMarketDataError(
                            "TUSHARE_ADJUSTMENT_FACTOR_INVALID",
                            "stored factor is invalid",
                        ) from None
                    if (
                        factor_day.isoformat() != factor_date
                        or factor_date > as_of
                        or factor_date in seen_factor_dates
                        or not factor_value.is_finite()
                        or factor_value <= 0
                        or factor_row.get("provider_id") != "TUSHARE"
                    ):
                        raise _fmd.FreeMarketDataError(
                            "TUSHARE_ADJUSTMENT_FACTOR_INVALID",
                            "stored factor is invalid",
                        )
                    if factor_received_at > now:
                        continue
                    # TuShare documents adj_factor as refreshed before the
                    # market opens (around 09:15-09:20). A same-day factor is
                    # visible only after that publication window.
                    factor_visible_at = datetime.combine(
                        factor_day, time(9, 20), tzinfo=SHANGHAI,
                    )
                    if factor_visible_at <= now:
                        visible_factors.append((factor_date, factor_value))
                        seen_factor_dates.add(factor_date)
                if not visible_factors:
                    raise _fmd.FreeMarketDataError(
                        "TUSHARE_ADJUSTMENT_FACTOR_MISSING",
                        "no visible adjustment factor is available at this replay cutoff",
                    )
                factor_by_date = dict(visible_factors)
                anchor_date, anchor_factor = visible_factors[-1]
                if anchor_factor <= 0:
                    raise _fmd.FreeMarketDataError(
                        "TUSHARE_ADJUSTMENT_FACTOR_INVALID",
                        "replay anchor factor is invalid",
                    )
                adjusted_rows: list[dict[str, Any]] = []
                for row in replay_rows:
                    if row["provider_id"] != "TUSHARE":
                        raise _fmd.FreeMarketDataError(
                            "BACKTEST_HISTORY_ADJUSTMENT_SOURCE_MIXED",
                            "TuShare adjustment requires its own RAW rows",
                        )
                    factor = factor_by_date.get(str(row["date"]))
                    if factor is None:
                        raise _fmd.FreeMarketDataError(
                            "TUSHARE_ADJUSTMENT_FACTOR_MISSING",
                            "a visible raw price row has no same-date factor",
                        )
                    scaled = dict(row)
                    for field in ("open", "high", "low", "close"):
                        try:
                            price = Decimal(str(row[field])) * factor / anchor_factor
                        except (ArithmeticError, InvalidOperation):
                            raise _fmd.FreeMarketDataError(
                                "TUSHARE_ADJUSTMENT_FACTOR_INVALID",
                                "adjusted research price is invalid",
                            ) from None
                        if not price.is_finite() or price <= 0:
                            raise _fmd.FreeMarketDataError(
                                "TUSHARE_ADJUSTMENT_FACTOR_INVALID",
                                "adjusted research price is invalid",
                            )
                        scaled[field] = str(price)
                    adjusted_rows.append(scaled)
                replay_rows = adjusted_rows
            if expected_dates is not None:
                required_dates = {
                    day for day in expected_dates
                    if _fmd.daily_bar_available_at(
                        date.fromisoformat(day)
                    ) <= now
                }
                available_dates = {row["date"] for row in replay_rows}
                missing_dates = sorted(required_dates - available_dates)
                if missing_dates:
                    raise _fmd.FreeMarketDataError(
                        "FREE_DATA_EMPTY",
                        "receipt-backed daily history has uncovered dates: "
                        + ",".join(missing_dates),
                    )
            for row in replay_rows:
                rows.append(self._quote(instrument_id, symbol, row, adjusted))
        return tuple(rows), as_of

    def _quote(self, instrument_id: str, symbol: str, row: Mapping[str, Any], adjusted: bool) -> Any:
        return _fmd.DailyQuote(
            instrument_id, symbol, symbol,
            date.fromisoformat(str(row["date"])),
            Decimal(str(row["open"])), Decimal(str(row["high"])),
            Decimal(str(row["low"])), Decimal(str(row["close"])),
            int(float(row["volume"])),
            "BACKTEST_QFQ" if adjusted else "BACKTEST_RAW",
            "BACKTEST_CACHE",
            provider_id=row["provider_id"],
        )

    def _aligned_pair(
        self, symbols: tuple[str, ...] | list[str]
    ) -> tuple[tuple[Any, ...], tuple[Any, ...]]:
        if not symbols:
            raise _fmd.FreeMarketDataError("SECURITY_SCOPE_INVALID", "no symbols requested")
        raw_rows, _as_of = self._quote_rows(symbols, adjusted=False)
        adj_rows, _as_of2 = self._quote_rows(symbols, adjusted=True)
        raw_keys = {(r.instrument_id, r.trade_date) for r in raw_rows}
        adj_keys = {(r.instrument_id, r.trade_date) for r in adj_rows}
        common = raw_keys & adj_keys
        if not common:
            if not raw_rows or not adj_rows:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_EMPTY",
                    "receipt-backed daily history is unavailable at the replay cutoff",
                )
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_PRICE_COVERAGE_MISMATCH", "raw/adjusted caches do not overlap"
            )
        requested = {_fmd._instrument_id(_fmd._plain_symbol(s)) for s in symbols}
        covered = {key[0] for key in common}
        if not requested.issubset(covered):
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_EMPTY",
                "cached daily history lacks coverage for the requested symbols",
            )
        return (
            tuple(r for r in raw_rows if (r.instrument_id, r.trade_date) in common),
            tuple(r for r in adj_rows if (r.instrument_id, r.trade_date) in common),
        )

    def fetch_daily(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        begin: str,
        end: str,
        adjusted: bool = False,
    ) -> tuple[Any, ...]:
        if not symbols:
            raise _fmd.FreeMarketDataError("SECURITY_SCOPE_INVALID", "no symbols requested")
        first_day = date.fromisoformat(begin)
        last_day = date.fromisoformat(end)
        rows, _as_of = self._quote_rows(
            tuple(symbols), adjusted, expected_range=(begin, end),
        )
        window = [r for r in rows if first_day <= r.trade_date <= last_day]
        if not window:
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_EMPTY", "no cached daily rows in the requested window"
            )
        return tuple(sorted(window, key=lambda item: (item.instrument_id, item.trade_date)))

    def fetch_intraday(self, symbols, *, minutes=1, **_kwargs):
        minute_input = self._minute_replay_input
        if minute_input is None:
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_INTRADAY_EMPTY", "backtest replay exposes no minute history"
            )
        reading = self._clock()
        replay_reader = getattr(reading, "replay_now", None)
        moment = replay_reader() if callable(replay_reader) else getattr(reading, "lower", reading)
        try:
            return minute_input.visible_rows(
                tuple(symbols), moment, minutes=minutes,
            )
        except ConfiguredMinuteReplayError as exc:
            raise _fmd.FreeMarketDataError(exc.code, exc.code) from exc

    def snapshot_document(
        self,
        raw_quotes,
        adjusted_quotes,
        *,
        snapshot_id: str,
        revision_id: str,
        snapshot_at: datetime,
        observed_at: datetime,
    ) -> bytes:
        return _fmd.EfinanceAshareProvider.snapshot_document(
            raw_quotes,
            adjusted_quotes,
            snapshot_id=snapshot_id,
            revision_id=revision_id,
            snapshot_at=snapshot_at,
            observed_at=observed_at,
            provider_id=self.provider_id,
            locator="backtest://history-cache",
            adjusted_version="BACKTEST_QFQ@1",
        )


# ---------------------------------------------------------------------------
# runner
# ---------------------------------------------------------------------------


@dataclass
class BacktestRunner:
    """Orchestrates backtest runs under one data root (default data/)."""

    data_root: Path
    profile_lease: ProfileLease
    today_provider: Callable[[], date] = field(
        default_factory=lambda: datetime.now(SHANGHAI).date
    )
    calendar_factory: Callable[[], TradingCalendar] | None = None
    backtest_id_factory: Callable[[], str] | None = None
    request_key_deriver: Callable[..., str] | None = None
    assembly_builder: Callable[..., Any] | None = None
    budget_client_factory: Callable[[Path, Mapping[str, Any]], Any] | None = None
    research_team_configuration_factory: Callable[..., Mapping[str, Any]] | None = field(
        default=None, repr=False,
    )
    research_team_resources_factory: Callable[..., Any] | None = field(default=None, repr=False)
    model_source_profile: Path | None = field(default=None, repr=False)
    model_source_lease: ProfileLease | None = field(default=None, repr=False)
    market_paper_source: Any = field(default=None, repr=False)
    minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = field(
        default=None, repr=False,
    )

    def __post_init__(self) -> None:
        self.data_root = Path(self.data_root)
        if type(self.profile_lease) is not ProfileLease:
            raise BacktestRequestError("PROFILE_LEASE_REQUIRED")
        if (
            self.minute_replay_input is not None
            and type(self.minute_replay_input) not in {
                ConfiguredMinuteReplayInput, ConfiguredMinuteReplayDataset,
            }
        ):
            raise BacktestRequestError("MINUTE_REPLAY_INPUT_INVALID")
        try:
            self.profile_lease.assert_owner()
            if self.data_root.resolve() != self.profile_lease.profile_root.resolve():
                raise BacktestRequestError("PROFILE_LEASE_PROFILE_MISMATCH")
        except BacktestRequestError:
            raise
        except Exception as exc:
            raise BacktestRequestError("PROFILE_LEASE_NOT_OWNER") from exc
        if self.calendar_factory is None:
            self.calendar_factory = self._load_calendar
        if self.backtest_id_factory is None:
            self.backtest_id_factory = generate_backtest_id
        if self.request_key_deriver is None:
            self.request_key_deriver = derive_request_key
        if self.assembly_builder is None:
            self.assembly_builder = _assemble_backtest_application
        _validate_backtest_team_factories(
            self.research_team_configuration_factory, self.research_team_resources_factory,
        )
        _validate_backtest_model_source(
            self.model_source_profile, self.model_source_lease,
            team_enabled=self.research_team_configuration_factory is not None,
        )
        self._prepared_submission_nonce = object()
        self._prepared_submission_lock = threading.RLock()
        self._prepared_submissions: dict[int, dict[str, Any]] = {}
        self._prepared_backtest_ids: set[str] = set()
        self._submission_identity = threading.local()

    # -- paths ---------------------------------------------------------------

    @property
    def backtest_root(self) -> Path:
        return self.data_root / "backtest"

    def profile_path(self, backtest_id: str) -> Path:
        self._require_run_dir_name(backtest_id)
        return self.backtest_root / backtest_id

    @staticmethod
    def _require_run_dir_name(backtest_id: Any) -> str:
        if (
            not isinstance(backtest_id, str)
            or BACKTEST_ID_PATTERN.fullmatch(backtest_id) is None
        ):
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_FOUND, "backtest_id does not match the server format"
            )
        return backtest_id

    @staticmethod
    def _resolve_profile_isolation(profile: Path, backtest_root: Path) -> None:
        """SEC-1: normalized (resolve + normcase) prefix comparison."""
        resolved = Path(os.path.normcase(str(profile.resolve(strict=False))))
        authority = Path(
            os.path.normcase(str((backtest_root.parent / "profile").resolve(strict=False)))
        )
        if resolved == authority or authority in resolved.parents:
            raise BacktestRequestError(
                BACKTEST_PROFILE_ISOLATION_VIOLATION,
                "backtest profile resolves onto the authoritative data/profile",
            )
        root = Path(os.path.normcase(str(backtest_root.resolve(strict=False))))
        if resolved != root and root not in resolved.parents:
            raise BacktestRequestError(
                BACKTEST_LEDGER_PATH_FORBIDDEN,
                "backtest profile must live under data/backtest/",
            )

    def _load_calendar(self) -> TradingCalendar:
        """Runner-default synthetic calendar (tests inject their own)."""
        today = self.today_provider().isoformat()
        days = []
        cursor = date.fromisoformat(today) - timedelta(days=800)
        while cursor <= date.fromisoformat(today):
            if cursor.weekday() < 5:
                days.append(cursor.isoformat())
            cursor += timedelta(days=1)
        return build_calendar(
            days=tuple(days),
            market="CN-SH-SZ",
            calendar_id="backtest-replay-calendar@1",
            source="backtest-runner-mon-fri-calendar",
            source_grade=GRADE_SYNTHETIC_TEST,
            acquired_at=datetime.now(SHANGHAI).isoformat(),
        )

    # -- validation ----------------------------------------------------------

    def _fetch_history_source_chain(
        self, *, profile: Path, lease: ProfileLease,
        cache: BacktestHistoryCache, settings: Any, provider_id: str,
        symbols: tuple[str, ...], begin: str, end: str,
        expected_dates: tuple[str, ...], note: Callable[..., None],
    ) -> list[dict[str, Any]]:
        """Freeze saved fallback results in the existing isolated replay cache."""
        from aq_next.data.backtest_history_source_chain import BacktestHistorySourceChain

        plan = settings.history_fallback_binding(provider_id)
        providers = (provider_id, *plan["ready_sources"])
        run_sources: dict[str, BacktestHistoryCache] = {}
        saved_sources: dict[str, BacktestHistoryCache] = {}
        gaps: list[dict[str, Any]] = []
        resolutions: list[dict[str, Any]] = []
        any_raw = False
        try:
            for source_id in providers:
                # Both partitions are independently bound to their original
                # owner. Normalized rows and supported immutable response
                # evidence cross into the child run; no live profile, ledger
                # or acquisition capability is rebound.
                saved = BacktestHistoryCache(
                    self.data_root / "data" / "backtest" / "source-cache"
                    / source_id / "history-cache.sqlite3",
                    profile_lease=self.profile_lease, provider_id=source_id,
                )
                saved_sources[source_id] = saved
                saved.initialize_storage()
                local = BacktestHistoryCache(
                    profile / "source-cache" / source_id / "history-cache.sqlite3",
                    profile_lease=lease, provider_id=source_id,
                )
                run_sources[source_id] = local
                local.initialize_storage()
                for symbol in symbols:
                    plain = _fmd._plain_symbol(symbol)
                    if source_id == "IFIND":
                        local.copy_ifind_source_evidence(saved, plain, begin, end)
                        continue
                    for adjustment in ("raw", "qfq"):
                        rows = saved.read_daily_bars(plain, begin, end, adjustment)
                        if rows:
                            local.write_daily_bars(plain, adjustment, rows)
                            if source_id == "TUSHARE" and adjustment == "raw":
                                local.copy_tushare_source_evidence(saved, plain, begin, end)

            chain = BacktestHistorySourceChain(
                cache, primary_source=provider_id, source_caches=run_sources,
                settings=settings,
            )
            for symbol in symbols:
                plain = _fmd._plain_symbol(symbol)
                for adjustment in ("raw", "qfq"):
                    try:
                        result = chain.fetch_daily(
                            plain, begin, end, adjustment, expected_dates=expected_dates,
                        )
                        current_gaps = result.get("gaps", ())
                        provenance = result["source_chain"]
                        any_raw = any_raw or (
                            adjustment == "raw" and bool(result.get("rows"))
                        )
                    except BacktestHistoryDataGapError as exc:
                        provenance = exc.source_chain
                        current_gaps = [
                            {"symbol": plain, "date": day, "adjust": adjustment,
                             "reason": BACKTEST_DATA_GAP}
                            for day in expected_dates
                        ]
                    gaps.extend({"adjust": adjustment, **dict(row)} for row in current_gaps)
                    resolutions.append({
                        "symbol": symbol, "adjustment": adjustment,
                        "source_chain": provenance,
                    })
                    # Persist the failed symbol as well; a later failure must
                    # not erase the usable sources or earlier gap diagnosis.
                    note(data_gap=gaps, history_source_chain=resolutions)
                    for source_id, local in run_sources.items():
                        if source_id == "IFIND":
                            if adjustment == "raw":
                                saved_sources[source_id].copy_ifind_source_evidence(local, plain, begin, end)
                            continue
                        rows = local.read_daily_bars(plain, begin, end, adjustment)
                        if rows:
                            written = saved_sources[source_id].write_daily_bars(
                                plain, adjustment, rows,
                            )
                            if written["rejected"]:
                                raise BacktestHistoryProviderError(
                                    "CONFIGURED_HISTORY_SOURCE_CACHE_WRITE_INVALID"
                                )
                            if source_id == "TUSHARE" and adjustment == "raw":
                                saved_sources[source_id].copy_tushare_source_evidence(
                                    local, plain, begin, end,
                                )
                if "TUSHARE" in run_sources:
                    native_qfq = cache.read_daily_bars(plain, begin, end, "qfq")
                    factor_dates = {
                        row["date"] for row in run_sources["TUSHARE"].read_daily_bars(
                            plain, begin, end, "raw",
                        )
                    }
                    if factor_dates:
                        try:
                            _freeze_tushare_adjustment_factors(
                                saved_sources["TUSHARE"], run_sources["TUSHARE"],
                                plain, begin, end, factor_dates, settings=settings,
                            )
                            if not native_qfq:
                                gaps = [gap for gap in gaps if not (
                                    gap.get("symbol") == plain and gap.get("adjust") == "qfq"
                                    and gap.get("date") in factor_dates
                                )]
                                resolutions[-1]["research_adjustment"] = {
                                    "method": "TUSHARE_POINT_IN_TIME_RAW_FACTORS",
                                    "provider_id": "TUSHARE", "dates": sorted(factor_dates),
                                }
                        except BacktestHistoryProviderError as exc:
                            resolutions[-1]["adjustment_error"] = exc.code
                        note(data_gap=gaps, history_source_chain=resolutions)
                cache.update_coverage(plain, expected_dates=expected_dates)
            if not any_raw:
                raise BacktestHistoryDataGapError("no source covered the requested symbols")
            return gaps
        finally:
            for source_cache in (*run_sources.values(), *saved_sources.values()):
                source_cache.close()

    def validate_request(
        self,
        *,
        symbols: Iterable[str],
        start_date: Any,
        end_date: Any,
        initial_cash: Any,
        clock_speed: Any,
        data_binding_id: Any = "EFINANCE",
    ) -> dict[str, Any]:
        normalized = normalize_symbols(symbols)
        start = _validate_date_text(start_date, "start_date")
        end = _validate_date_text(end_date, "end_date")
        if start > end:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID, "start_date must not exceed end_date",
                subcode="INVALID_RANGE",
            )
        today = self.today_provider()
        if end > today.isoformat():
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID, "end_date lies in the future",
                subcode="RANGE_IN_FUTURE",
            )
        cash = _initial_cash_text(initial_cash)
        speed = _validate_clock_speed(clock_speed)
        if data_binding_id not in PROVIDER_IDS:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID, "data_binding_id is not supported for historical replay",
                subcode="UNSUPPORTED_HISTORY_SOURCE",
            )
        return {
            "symbols": normalized,
            "start_date": start,
            "end_date": end,
            "initial_cash": cash,
            "clock_speed": speed,
            "data_binding_id": data_binding_id,
        }

    def _minute_replay_binding(
        self,
        *,
        minute_dataset_id: str | None,
        minute_dataset_digest: str | None,
        minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None,
    ) -> ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None:
        if minute_dataset_id is not None:
            if (
                type(minute_dataset_id) is not str
                or _MINUTE_DATASET_ID_PATTERN.fullmatch(minute_dataset_id) is None
                or type(minute_dataset_digest) is not str
                or _MINUTE_DATASET_DIGEST_PATTERN.fullmatch(minute_dataset_digest) is None
                or type(minute_replay_input) is not ConfiguredMinuteReplayDataset
            ):
                raise BacktestRequestError(
                    BACKTEST_REQUEST_INVALID, "minute dataset binding is invalid",
                    subcode="INVALID_SYMBOLS",
                )
            return minute_replay_input
        if minute_dataset_digest is not None:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID, "minute dataset digest has no dataset id",
                subcode="INVALID_SYMBOLS",
            )
        selected = (
            minute_replay_input
            if minute_replay_input is not None
            else self.minute_replay_input
        )
        if selected is not None and type(selected) not in {
            ConfiguredMinuteReplayInput, ConfiguredMinuteReplayDataset,
        }:
            raise BacktestRequestError("MINUTE_REPLAY_INPUT_INVALID")
        return selected

    def _validate_calendar_coverage(
        self,
        spec: Mapping[str, Any],
        selected_minute_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None,
    ) -> list[date]:
        """Validate calendar bounds before admission and again before commit."""
        calendar = self.calendar_factory()
        days = replay_trading_days(calendar, spec["start_date"], spec["end_date"])
        minimum_days = (
            2 if type(selected_minute_input) is ConfiguredMinuteReplayDataset
            else MIN_RANGE_TRADING_DAYS
        )
        if len(days) < minimum_days:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID,
                f"backtest range covers {len(days)} trading days, minimum "
                f"{minimum_days}",
                subcode="INVALID_RANGE_LEN",
            )
        if selected_minute_input is not None:
            try:
                if type(selected_minute_input) is ConfiguredMinuteReplayDataset:
                    selected_minute_input.validate_run_scope(
                        spec["symbols"], tuple(days),
                    )
                else:
                    selected_minute_input.validate_run_scope(
                        symbols=spec["symbols"], trading_days=tuple(days),
                    )
            except ConfiguredMinuteReplayError as exc:
                raise BacktestRequestError(exc.code) from None
        if len(days) > MAX_RANGE_TRADING_DAYS:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID,
                f"backtest range covers {len(days)} trading days, maximum "
                f"{MAX_RANGE_TRADING_DAYS}",
                subcode="INVALID_RANGE_LEN",
            )
        return days

    @_main_profile_operation
    def prepare_submission(
        self,
        *,
        symbols: Iterable[str],
        start_date: Any,
        end_date: Any,
        initial_cash: Any,
        clock_speed: Any = DEFAULT_CLOCK_SPEED,
        data_binding_id: str = "EFINANCE",
        request_key: str | None = None,
        notes: str = "",
        strategy_config: Mapping[str, Any] | None = None,
        minute_dataset_id: str | None = None,
        minute_dataset_digest: str | None = None,
        minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = None,
    ) -> _PreparedBacktestSubmission:
        """Issue a fully validated, non-durable ticket for a gated worker.

        Calendar coverage is checked here before model readiness is reported,
        then revalidated by submit() after worker admission. Registry
        idempotency, path creation and durable writes remain in submit().
        """
        spec = self.validate_request(
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            initial_cash=initial_cash,
            clock_speed=clock_speed,
            data_binding_id=data_binding_id,
        )
        selected_minute_input = self._minute_replay_binding(
            minute_dataset_id=minute_dataset_id,
            minute_dataset_digest=minute_dataset_digest,
            minute_replay_input=minute_replay_input,
        )
        normalized_strategy_config = _normalize_strategy_config(strategy_config)
        if _requested_replay_strategy(normalized_strategy_config) != MARKET_PAPER_STRATEGY:
            self._validate_calendar_coverage(spec, selected_minute_input)
        request_identity = dict(
            symbols=spec["symbols"],
            start_date=spec["start_date"],
            end_date=spec["end_date"],
            initial_cash=spec["initial_cash"],
            data_binding_id=spec["data_binding_id"],
            strategy_config=normalized_strategy_config,
        )
        if minute_dataset_id is not None:
            request_identity.update(
                minute_dataset_id=minute_dataset_id,
                minute_dataset_digest=minute_dataset_digest,
            )
        derived = self.request_key_deriver(**request_identity)
        if request_key is not None and (
            not isinstance(request_key, str)
            or REQUEST_KEY_PATTERN.fullmatch(request_key) is None
        ):
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID,
                "request_key must be btreq-<64 hex>",
                subcode="INVALID_SYMBOLS",
            )
        if request_key is not None and request_key != derived:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID,
                "request_key does not match the server formula",
                subcode="INVALID_SYMBOLS",
            )
        if not isinstance(notes, str) or len(notes) > 200:
            raise BacktestRequestError(
                BACKTEST_REQUEST_INVALID,
                "notes must be a string of at most 200 characters",
            )
        backtest_id = self._require_run_dir_name(self.backtest_id_factory())
        ticket = _PreparedBacktestSubmission(
            self._prepared_submission_nonce,
            object(),
            backtest_id,
            tuple(spec["symbols"]),
            spec["start_date"],
            spec["end_date"],
            spec["initial_cash"],
            spec["clock_speed"],
            spec["data_binding_id"],
            derived,
            notes,
            json.dumps(
                normalized_strategy_config, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ),
            minute_dataset_id,
            minute_dataset_digest,
            selected_minute_input,
        )
        with self._prepared_submission_lock:
            if backtest_id in self._prepared_backtest_ids:
                raise BacktestRequestError(
                    BACKTEST_SUBMISSION_TICKET_BUSY,
                    "backtest identity is already reserved by a prepared ticket",
                )
            self._prepared_backtest_ids.add(backtest_id)
            self._prepared_submissions[id(ticket)] = {
                "ticket": ticket,
                "signature": self._prepared_submission_signature(ticket),
                "state": "PREPARED",
                "result": None,
            }
        return ticket

    @staticmethod
    def _prepared_submission_signature(ticket: _PreparedBacktestSubmission) -> tuple[Any, ...]:
        return (
            ticket._owner_nonce,
            ticket.ticket_nonce,
            ticket.backtest_id,
            ticket.symbols,
            ticket.start_date,
            ticket.end_date,
            ticket.initial_cash,
            ticket.clock_speed,
            ticket.data_binding_id,
            ticket.request_key,
            ticket.notes,
            ticket.minute_dataset_id,
            ticket.minute_dataset_digest,
            id(ticket.minute_replay_input),
        )

    def _require_prepared_submission(
        self, ticket: object
    ) -> tuple[int, dict[str, Any]]:
        if type(ticket) is not _PreparedBacktestSubmission:
            raise BacktestRequestError(BACKTEST_SUBMISSION_TICKET_INVALID)
        key = id(ticket)
        with self._prepared_submission_lock:
            record = self._prepared_submissions.get(key)
            if (
                record is None
                or record.get("ticket") is not ticket
                or ticket._owner_nonce is not self._prepared_submission_nonce
                or record.get("signature") != self._prepared_submission_signature(ticket)
            ):
                raise BacktestRequestError(BACKTEST_SUBMISSION_TICKET_INVALID)
            return key, record

    def abandon_submission(self, ticket: object) -> None:
        """Discard an uncommitted ticket without creating a run directory."""
        key, record = self._require_prepared_submission(ticket)
        with self._prepared_submission_lock:
            if record["state"] == "ABANDONED":
                return
            if record["state"] != "PREPARED":
                code = (
                    BACKTEST_SUBMISSION_TICKET_BUSY
                    if record["state"] == "COMMITTING"
                    else BACKTEST_SUBMISSION_TICKET_CONSUMED
                )
                raise BacktestRequestError(code)
            record["state"] = "ABANDONED"
            self._prepared_backtest_ids.discard(ticket.backtest_id)

    def submission_status(self, ticket: object) -> dict[str, Any]:
        """Read the in-memory commit state for this exact issued ticket.

        This lookup never calls submit(), reads the registry, creates a path,
        or starts a run.  A missing/abandoned/ambiguous commit is UNKNOWN; it
        must not be retried as if the original submission were absent.
        """
        _key, record = self._require_prepared_submission(ticket)
        with self._prepared_submission_lock:
            state = record.get("state")
            if state in {"PREPARED", "COMMITTING"}:
                return {"submission_status": state, "receipt": None}
            if state == "COMMITTED":
                return {
                    "submission_status": "COMMITTED",
                    "receipt": json.loads(json.dumps(record["result"])),
                }
            return {"submission_status": "UNKNOWN", "receipt": None}

    @_main_profile_operation
    def commit_submission(self, ticket: object) -> dict[str, Any]:
        """Run the original submit path under the exact prepared identity."""
        key, record = self._require_prepared_submission(ticket)
        with self._prepared_submission_lock:
            if record["state"] == "COMMITTED":
                return json.loads(json.dumps(record["result"]))
            if record["state"] != "PREPARED":
                code = (
                    BACKTEST_SUBMISSION_TICKET_BUSY
                    if record["state"] == "COMMITTING"
                    else BACKTEST_SUBMISSION_TICKET_CONSUMED
                )
                raise BacktestRequestError(code)
            record["state"] = "COMMITTING"
        self._submission_identity.backtest_id = ticket.backtest_id
        try:
            result = self.submit(
                symbols=ticket.symbols,
                start_date=ticket.start_date,
                end_date=ticket.end_date,
                initial_cash=ticket.initial_cash,
                clock_speed=ticket.clock_speed,
                data_binding_id=ticket.data_binding_id,
                request_key=ticket.request_key,
                notes=ticket.notes,
                strategy_config=json.loads(ticket.strategy_config_json),
                minute_dataset_id=ticket.minute_dataset_id,
                minute_dataset_digest=ticket.minute_dataset_digest,
                minute_replay_input=ticket.minute_replay_input,
            )
        except BaseException:
            with self._prepared_submission_lock:
                # submit() may have crossed a durable write boundary before
                # raising.  A caller must query this ticket, never replay it.
                record["state"] = "UNKNOWN"
            raise
        finally:
            try:
                del self._submission_identity.backtest_id
            except AttributeError:
                pass
        cached = json.loads(json.dumps(result))
        with self._prepared_submission_lock:
            record["state"] = "COMMITTED"
            record["result"] = cached
            self._prepared_backtest_ids.discard(ticket.backtest_id)
        return json.loads(json.dumps(cached))

    # -- submission ----------------------------------------------------------

    @_main_profile_operation
    def submit(
        self,
        *,
        symbols: Iterable[str],
        start_date: Any,
        end_date: Any,
        initial_cash: Any,
        clock_speed: Any = DEFAULT_CLOCK_SPEED,
        data_binding_id: str = "EFINANCE",
        request_key: str | None = None,
        notes: str = "",
        strategy_config: Mapping[str, Any] | None = None,
        minute_dataset_id: str | None = None,
        minute_dataset_digest: str | None = None,
        minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = None,
    ) -> dict[str, Any]:
        spec = self.validate_request(
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            initial_cash=initial_cash,
            clock_speed=clock_speed,
            data_binding_id=data_binding_id,
        )
        selected_minute_input = self._minute_replay_binding(
            minute_dataset_id=minute_dataset_id,
            minute_dataset_digest=minute_dataset_digest,
            minute_replay_input=minute_replay_input,
        )
        normalized_strategy_config = _normalize_strategy_config(strategy_config)
        request_identity = dict(
            symbols=spec["symbols"],
            start_date=spec["start_date"],
            end_date=spec["end_date"],
            initial_cash=spec["initial_cash"],
            data_binding_id=spec["data_binding_id"],
            strategy_config=normalized_strategy_config,
        )
        if minute_dataset_id is not None:
            request_identity.update(
                minute_dataset_id=minute_dataset_id,
                minute_dataset_digest=minute_dataset_digest,
            )
        derived = self.request_key_deriver(**request_identity)
        if request_key is not None:
            if (
                not isinstance(request_key, str)
                or REQUEST_KEY_PATTERN.fullmatch(request_key) is None
            ):
                raise BacktestRequestError(
                    BACKTEST_REQUEST_INVALID, "request_key must be btreq-<64 hex>",
                    subcode="INVALID_SYMBOLS",
                )
            if request_key != derived:
                raise BacktestRequestError(
                    BACKTEST_REQUEST_INVALID,
                    "request_key does not match the server formula",
                    subcode="INVALID_SYMBOLS",
                )
        days = (
            [] if _requested_replay_strategy(normalized_strategy_config) == MARKET_PAPER_STRATEGY
            else self._validate_calendar_coverage(spec, selected_minute_input)
        )
        # Idempotency first (S6/A9-2): a RUNNING run with the same
        # request_key is answered with the existing identity, never a second
        # run and never 409.
        hit = self._find_global_running(derived)
        if hit is not None:
            backtest_id, entry = hit
            receipt = {
                "backtest_id": backtest_id,
                "status": entry.get("status", RUNNING),
                "request_key": derived,
                "deduplicated": True,
                "profile_path": str(
                    entry.get("profile_path") or self.profile_path(backtest_id)
                ),
                "report_path": entry.get("report_path"),
                "clock_speed": entry.get("clock_speed", spec["clock_speed"]),
                "evidence_label": EVIDENCE_LABEL,
                "data_gap": list(entry.get("data_gap") or ()),
                "requested_strategy_version": _requested_replay_strategy(entry.get("strategy_config")),
            }
            if entry.get("minute_dataset_id") is not None:
                receipt["minute_dataset_id"] = entry.get("minute_dataset_id")
                receipt["minute_dataset_digest"] = entry.get("minute_dataset_digest")
            return receipt
        # commit_submission() injects the exact identity reserved by its
        # process-owned prepare ticket.  Direct legacy callers still take the
        # original ID factory path and public submit signature is unchanged.
        prepared_backtest_id = getattr(self._submission_identity, "backtest_id", None)
        backtest_id = (
            prepared_backtest_id
            if prepared_backtest_id is not None
            else self.backtest_id_factory()
        )
        backtest_id = self._require_run_dir_name(backtest_id)
        profile = self.profile_path(backtest_id)
        self._resolve_profile_isolation(profile, self.backtest_root)
        entry = {
            "backtest_id": backtest_id,
            "status": RUNNING,
            "request_key": derived,
            "created_at": datetime.now(SHANGHAI).isoformat(),
            "symbols": list(spec["symbols"]),
            "start_date": spec["start_date"],
            "end_date": spec["end_date"],
            "initial_cash": spec["initial_cash"],
            "clock_speed": spec["clock_speed"],
            "data_binding_id": spec["data_binding_id"],
            "notes": notes,
            "days_total": len(days),
            "days_done": 0,
            "research_calls": 0,
            "orders_filled": 0,
            "discarded_after_stop": 0,
            "data_gap": [],
            "failure_code": None,
            "report_path": None,
            "profile_path": str(profile),
        }
        if minute_dataset_id is not None:
            entry["minute_dataset_id"] = minute_dataset_id
            entry["minute_dataset_digest"] = minute_dataset_digest
        if selected_minute_input is not None:
            entry["minute_replay_input"] = selected_minute_input.receipt()
        if normalized_strategy_config:
            entry["strategy_config"] = normalized_strategy_config
            entry["strategy_config_digest"] = _strategy_config_digest(
                normalized_strategy_config
            )
        # The parent-issued child Lease creates and owns the child root.  Do
        # not publish the directory under only the main-profile gate: a cut
        # must see the child registration before any child-profile bytes exist.
        with self.profile_lease.child_profile_operation(profile) as child_lease:
            self._write_entry(
                profile, backtest_id, entry, profile_lease=child_lease
            )
        receipt = {
            "backtest_id": backtest_id,
            "status": RUNNING,
            "request_key": derived,
            "deduplicated": False,
            "profile_path": str(profile),
            "report_path": None,
            "clock_speed": spec["clock_speed"],
            "evidence_label": EVIDENCE_LABEL,
            "data_gap": [],
            "requested_strategy_version": _requested_replay_strategy(normalized_strategy_config),
        }
        if minute_dataset_id is not None:
            receipt["minute_dataset_id"] = minute_dataset_id
            receipt["minute_dataset_digest"] = minute_dataset_digest
        return receipt

    # -- registry helpers ----------------------------------------------------

    def _write_entry(
        self,
        profile: Path,
        backtest_id: str,
        entry: Mapping[str, Any],
        *,
        profile_lease: ProfileLease,
    ) -> None:
        profile_lease.assert_owner()
        # The runner-owned registry/index are the shared status projection
        # read by parent APIs while the child Lease drives Paper state. Keep
        # their replacement identity under this parent Lease so status reads
        # never follow a child-owned leaf that the parent cannot revalidate.
        RunRegistry(
            profile / REGISTRY_FILE, profile_lease=self.profile_lease
        ).write({backtest_id: dict(entry)})
        self._register_profile_index(
            profile, backtest_id, entry, profile_lease=self.profile_lease
        )

    def _register_profile_index(
        self,
        profile: Path,
        backtest_id: str,
        entry: Mapping[str, Any],
        *,
        profile_lease: ProfileLease,
    ) -> None:
        """Backward-compatible flat index file (single-run profile)."""
        target = profile / "backtest-run.json"
        with profile_lease.commit_operation():
            profile_lease.assert_store_path(target)
            target.write_text(
                json.dumps(dict(entry), ensure_ascii=False, indent=2, sort_keys=True),
                encoding="utf-8",
            )

    @_main_profile_operation
    def _scan_profiles(self) -> list[tuple[str, Path]]:
        root = self.backtest_root
        self.profile_lease.assert_store_path(root)
        if not root.is_dir():
            return []
        return [
            (child.name, child)
            for child in sorted(root.iterdir())
            if child.is_dir() and BACKTEST_ID_PATTERN.fullmatch(child.name)
        ]

    @_main_profile_operation
    def _read_entry(self, profile: Path) -> dict[str, Any] | None:
        self.profile_lease.assert_store_path(profile)
        registry_path = profile / REGISTRY_FILE
        if not registry_path.is_file():
            flat = profile / "backtest-run.json"
            if not flat.is_file():
                return None
            try:
                self.profile_lease.assert_store_path(flat)
                raw = _read_registry_text(flat)
            except BacktestRequestError:
                raise
            except ValueError:
                return None
            try:
                return json.loads(raw)
            except ValueError:
                return None
        try:
            self.profile_lease.assert_store_path(registry_path)
            raw = _read_registry_text(registry_path)
        except BacktestRequestError:
            raise
        except ValueError:
            return None
        try:
            body = json.loads(raw)
        except ValueError:
            return None
        runs = body.get("runs") if isinstance(body, dict) else None
        if not isinstance(runs, dict) or not runs:
            return None
        return dict(next(iter(runs.values())))

    @_main_profile_operation
    def _find_global_running(
        self, request_key: str
    ) -> tuple[str, dict[str, Any]] | None:
        for backtest_id, profile in self._scan_profiles():
            entry = self._read_entry(profile)
            if (
                entry is not None
                and entry.get("request_key") == request_key
                and entry.get("status") == RUNNING
                and self._lease_alive(profile)
            ):
                if not self._stored_request_configuration_matches(entry):
                    raise BacktestRequestError(BACKTEST_REGISTRY_BUSY)
                return backtest_id, entry
        return None

    def _stored_request_configuration_matches(self, entry: Mapping[str, Any]) -> bool:
        """Fail closed if a cold registry snapshot lost its candidate binding."""
        try:
            strategy_config = _normalize_strategy_config(entry.get("strategy_config"))
            stored_digest = entry.get("strategy_config_digest")
            if strategy_config:
                if stored_digest != _strategy_config_digest(strategy_config):
                    return False
            elif stored_digest not in (None, ""):
                return False
            minute_dataset_id = entry.get("minute_dataset_id")
            minute_dataset_digest = entry.get("minute_dataset_digest")
            if (minute_dataset_id is None) != (minute_dataset_digest is None):
                return False
            request_identity = dict(
                symbols=entry["symbols"],
                start_date=entry["start_date"],
                end_date=entry["end_date"],
                initial_cash=entry["initial_cash"],
                data_binding_id=entry["data_binding_id"],
                strategy_config=strategy_config,
            )
            if minute_dataset_id is not None:
                request_identity.update(
                    minute_dataset_id=minute_dataset_id,
                    minute_dataset_digest=minute_dataset_digest,
                )
            expected = self.request_key_deriver(**request_identity)
            return expected == entry.get("request_key")
        except (BacktestRequestError, KeyError, TypeError, ValueError):
            return False

    def _lease_alive(self, profile: Path) -> bool:
        """A lease exists iff the OS file lock cannot be acquired (probe)."""
        lock = profile / LOCK_FILE_NAME
        self.profile_lease.assert_store_path(lock)
        if not lock.is_file():
            return False
        import msvcrt

        fd = os.open(lock, os.O_RDWR | getattr(os, "O_BINARY", 0))
        try:
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            except OSError:
                return True
            else:
                try:
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
                return False
        finally:
            os.close(fd)

    # -- crash recovery (A9-1) -----------------------------------------------

    @_main_profile_operation
    def recover_orphans(self) -> list[str]:
        """Recover orphaned runs and retry complete terminal report projections."""
        recovered: list[str] = []
        for backtest_id, profile in self._scan_profiles():
            entry = self._read_entry(profile)
            if entry is None or entry.get("backtest_id") != backtest_id:
                continue
            if (
                entry.get("strategy_config") is not None
                or entry.get("strategy_config_digest") is not None
                or entry.get("minute_dataset_id") is not None
                or entry.get("minute_dataset_digest") is not None
            ) and not self._stored_request_configuration_matches(entry):
                raise BacktestRequestError(BACKTEST_REGISTRY_BUSY)
            status = entry.get("status")
            if status == RUNNING:
                if self._lease_alive(profile):
                    continue
                updated = dict(entry)
                updated.update({
                    "status": FAILED,
                    "failure_code": ORPHANED_LEASE,
                    "finished_at": datetime.now(SHANGHAI).isoformat(),
                    "report_path": str(
                        profile / REPORTS_DIR / f"report-{backtest_id}.json"
                    ),
                })
                try:
                    with self.profile_lease.child_profile_operation(profile) as child_lease:
                        self._write_reports(
                            profile, backtest_id, updated, profile_lease=child_lease
                        )
                        # Report publication precedes terminal visibility.
                        self._write_entry(
                            profile, backtest_id, updated,
                            profile_lease=child_lease,
                        )
                except ProfileLeaseError as exc:
                    if exc.code == "PROFILE_CHILD_LEASE_BUSY":
                        continue
                    raise
                recovered.append(backtest_id)
                continue

            if status not in TERMINAL_STATES:
                continue
            if self._report_artifacts_are_complete(profile, backtest_id, entry):
                continue
            if self._lease_alive(profile) or not self._terminal_report_source_complete(entry):
                continue
            # Older runner versions could persist terminal status before the
            # JSON/Markdown writes. Repair those projections only under the
            # existing child owner, and only from complete persisted facts.
            try:
                with self.profile_lease.child_profile_operation(profile) as child_lease:
                    latest = self._read_entry(profile)
                    if (
                        latest is None
                        or latest.get("backtest_id") != backtest_id
                        or latest.get("status") not in TERMINAL_STATES
                        or self._report_artifacts_are_complete(
                            profile, backtest_id, latest
                        )
                        or not self._terminal_report_source_complete(latest)
                    ):
                        continue
                    self._write_reports(
                        profile, backtest_id, latest, profile_lease=child_lease
                    )
                    if not self._report_artifacts_are_complete(
                        profile, backtest_id, self._read_entry(profile) or latest
                    ):
                        continue
            except ProfileLeaseError as exc:
                if exc.code == "PROFILE_CHILD_LEASE_BUSY":
                    continue
                raise
            recovered.append(backtest_id)
        return recovered

    # -- driving -------------------------------------------------------------

    @_main_profile_operation
    def run(
        self,
        backtest_id: str,
        *,
        stop_requested: threading.Event | None = None,
        minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None | object = _USE_RUNNER_MINUTE_REPLAY_INPUT,
    ) -> dict[str, Any]:
        backtest_id = self._require_run_dir_name(backtest_id)
        profile = self.profile_path(backtest_id)
        entry = self._read_entry(profile)
        if entry is None:
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_FOUND, f"unknown backtest_id {backtest_id}"
            )
        if entry.get("status") in TERMINAL_STATES:
            raise BacktestRequestError(
                BACKTEST_RUN_TERMINAL,
                f"backtest run {backtest_id} is already terminal "
                f"({entry.get('status')})",
            )
        if self._lease_alive(profile):
            # Another process (or thread) already drives this profile: the
            # lease is the mutual-exclusion point (B6/A5).  The idempotent
            # deduplicated answer was already handled at submit() time.
            raise BacktestRequestError(
                BACKTEST_ALREADY_RUNNING,
                f"backtest profile for {backtest_id} is already leased",
            )
        selected_minute_input = (
            self.minute_replay_input
            if minute_replay_input is _USE_RUNNER_MINUTE_REPLAY_INPUT
            else minute_replay_input
        )
        if selected_minute_input is not None and type(selected_minute_input) not in {
            ConfiguredMinuteReplayInput, ConfiguredMinuteReplayDataset,
        }:
            raise BacktestRequestError("MINUTE_REPLAY_INPUT_INVALID")
        # A child profile is part of the parent profile's snapshot/close
        # family.  The parent-issued scope prevents an independently acquired
        # nested lease from escaping a Main-profile cut, and keeps child
        # ownership registered until the child lease is definitely released.
        with self.profile_lease.child_profile_operation(profile) as lease:
            return self._execute(
                profile, backtest_id, entry, lease, stop_requested,
                selected_minute_input,
            )

    def _execute(
        self,
        profile: Path,
        backtest_id: str,
        entry: Mapping[str, Any],
        lease: ProfileLease,
        stop_event: threading.Event | None,
        minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None,
    ) -> dict[str, Any]:
        registry = RunRegistry(
            profile / REGISTRY_FILE, profile_lease=self.profile_lease
        )
        terminal_publication_started = False
        symbols = tuple(entry["symbols"])
        start_date = entry["start_date"]
        end_date = entry["end_date"]
        clock_speed = float(entry["clock_speed"])
        provider_id = entry["data_binding_id"]

        def note(**changes: Any) -> None:
            registry.update(backtest_id, **changes)
            self._register_profile_index(
                profile,
                backtest_id,
                registry.read()[backtest_id],
                profile_lease=lease,
            )

        def finish(status: str, failure_code: str | None = None) -> dict[str, Any]:
            nonlocal terminal_publication_started
            terminal_publication_started = True
            current = registry.read()[backtest_id]
            return self._publish_terminal(
                profile,
                backtest_id,
                current,
                status,
                failure_code,
                profile_lease=lease,
            )

        try:
            if (
                (entry.get("strategy_config") is not None or entry.get("strategy_config_digest") is not None)
                and not self._stored_request_configuration_matches(entry)
            ):
                return self._status_view(finish(FAILED, BACKTEST_REPLAY_STRATEGY_BINDING_INVALID))
            market_paper = _requested_replay_strategy(entry.get("strategy_config")) == MARKET_PAPER_STRATEGY
            market_source = self.market_paper_source if market_paper else None
            if market_paper:
                from aq_next.paper_application import PaperApplication

                if (type(market_source) is not PaperApplication
                        or market_source._profile_lease is not self.profile_lease
                        or market_source._runtime_qualification_resources is None
                        or self.research_team_configuration_factory is None):
                    failure, gaps = self._inspect_market_paper_history(entry)
                    if gaps:
                        note(data_gap=gaps)
                    return self._status_view(finish(FAILED, failure))
                if minute_replay_input is None:
                    return self._status_view(finish(FAILED, "PAPER_REPLAY_FILL_NOT_READY"))
            calendar = self.calendar_factory()
            days = replay_trading_days(calendar, start_date, end_date)
            if market_paper:
                if len(days) < 2 or len(days) > MAX_RANGE_TRADING_DAYS:
                    return self._status_view(finish(FAILED, BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING))
                note(days_total=len(days))
            if minute_replay_input is not None:
                try:
                    if type(minute_replay_input) is ConfiguredMinuteReplayDataset:
                        minute_replay_input.validate_run_scope(symbols, tuple(days))
                    else:
                        minute_replay_input.validate_run_scope(
                            symbols=symbols, trading_days=tuple(days),
                        )
                except ConfiguredMinuteReplayError as exc:
                    current = finish(FAILED, exc.code)
                    return self._status_view(current)
                note(minute_replay_input=minute_replay_input.receipt())
            # -- startup replenishment (C2 fetch phase) ----------------------
            from aq_next.data.source_settings import DataSourceSettings

            configured_settings = None if market_paper else DataSourceSettings(
                self.data_root, profile_lease=self.profile_lease,
            )
            fallback_plan = (
                {"configured_sources": ()} if market_paper
                else configured_settings.history_fallback_binding(provider_id)
            )
            use_source_chain = bool(fallback_plan["configured_sources"])
            cache = BacktestHistoryCache(
                profile / "history-cache.sqlite3",
                profile_lease=lease,
                provider_id=None if use_source_chain else provider_id,
            )
            source_cache = None
            try:
                if market_paper:
                    retained = BacktestHistoryCache(
                        self.data_root / "data" / "backtest" / "source-cache"
                        / provider_id / "history-cache.sqlite3",
                        profile_lease=self.profile_lease, provider_id=provider_id, read_only=True,
                    )
                    try:
                        if not retained.path.is_file():
                            return self._status_view(finish(FAILED, BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING))
                        cache.initialize_storage()
                        with retained._connection() as (original, _), cache._connection(write=True) as (child, _):
                            original.backup(child)
                    finally:
                        retained.close()
                else:
                    cache.initialize_storage()
                if not market_paper and provider_id in {"TUSHARE", "IFIND"} and not use_source_chain:
                    from aq_next.data.configured_history import configured_history_cache_path
                    from aq_next.data.source_settings import DataSourceSettings

                    source_cache = BacktestHistoryCache(
                        configured_history_cache_path(self.data_root, provider_id),
                        profile_lease=self.profile_lease,
                        provider_id=provider_id,
                    )
                    source_cache.initialize_storage()
                    configured_settings = DataSourceSettings(
                        self.data_root, profile_lease=self.profile_lease,
                    )
                source = BacktestHistoryProvider(
                    cache,
                    source=provider_id,
                    configured_settings=configured_settings,
                )
                expected_text = tuple(day.isoformat() for day in days)
                # The replenishment window extends a pre-range lookback: the
                # product snapshot path asks for [now-180d .. latest published
                # bar], so the first replay morning (before the range's first
                # bar is "published") must see legitimately published
                # pre-range history.  The replay slices by as_of, so these
                # rows can never leak past a replay instant.
                lookback_begin = (
                    date.fromisoformat(start_date) - timedelta(days=45)
                ).isoformat()
                history_expected_text = tuple(
                    day.isoformat() for day in replay_trading_days(
                        calendar, lookback_begin, end_date,
                    )
                )
                gap_rows: list[dict[str, str]] = []
                ifind_resolutions: list[dict[str, Any]] = []
                covered_any = market_paper
                if use_source_chain:
                    gap_rows = self._fetch_history_source_chain(
                        profile=profile, lease=lease, cache=cache,
                        settings=configured_settings, provider_id=provider_id,
                        symbols=symbols, begin=lookback_begin, end=end_date,
                        expected_dates=history_expected_text, note=note,
                    )
                    covered_any = True
                for symbol in (() if market_paper or use_source_chain else symbols):
                    plain = _fmd._plain_symbol(symbol)
                    if source_cache is not None and provider_id == "IFIND":
                        cache.copy_ifind_source_evidence(source_cache, plain, lookback_begin, end_date)
                    elif source_cache is not None:
                        # Explicit Settings fetches are provider-partitioned in
                        # the original profile. Copy only the selected source
                        # and requested raw range into this run's owned cache.
                        # A matching TuShare receipt retains its complete
                        # bounded support segment; replay still slices dates.
                        cached_rows = source_cache.read_daily_bars(
                            plain, lookback_begin, end_date, "raw",
                        )
                        if cached_rows:
                            cache.write_daily_bars(plain, "raw", cached_rows)
                            if provider_id == "TUSHARE":
                                cache.copy_tushare_source_evidence(
                                    source_cache, plain, lookback_begin, end_date,
                                )
                    adjustments = ("raw",) if source_cache is not None else ("raw", "qfq")
                    for adjust in adjustments:
                        result = source.fetch_daily(
                            plain, lookback_begin, end_date, adjust,
                            expected_dates=expected_text,
                        )
                        gap_rows.extend(result.get("gaps", ()))
                        if provider_id == "IFIND":
                            ifind_resolutions.append({
                                "symbol": symbol, "adjustment": adjust,
                                "source_chain": {"primary_source": "IFIND", "attempts": [{
                                    "provider_id": "IFIND", "outcome": "ERROR",
                                    "error_code": result.get("provider_error"), "row_count": 0,
                                    "source_receipt": result.get("source_receipt"),
                                }]},
                            })
                            note(data_gap=gap_rows, history_source_chain=ifind_resolutions)
                        if source_cache is not None and provider_id != "IFIND":
                            source_write = source_cache.write_daily_bars(
                                plain, "raw", result.get("rows", ()),
                            )
                            if source_write["rejected"]:
                                raise BacktestHistoryProviderError(
                                    "CONFIGURED_HISTORY_SOURCE_CACHE_WRITE_INVALID",
                                )
                            if provider_id == "TUSHARE":
                                source_cache.copy_tushare_source_evidence(
                                    cache, plain, lookback_begin, end_date,
                                )
                            source_cache.update_coverage(
                                plain, expected_dates=expected_text,
                                provider_id=provider_id,
                            )
                    if provider_id == "TUSHARE":
                        raw_bars = cache.read_daily_bars(
                            plain, lookback_begin, end_date, "raw",
                        )
                        if raw_bars:
                            _freeze_tushare_adjustment_factors(
                                source_cache,
                                cache,
                                plain,
                                lookback_begin,
                                end_date,
                                (row["date"] for row in raw_bars),
                                settings=configured_settings,
                            )
                    if provider_id == "IFIND":
                        # Neither fresh nor legacy rows establish its missing
                        # unit contract; diagnostics do not count as coverage.
                        continue
                    cache.update_coverage(
                        plain, expected_dates=expected_text, provider_id=provider_id
                    )
                    coverage = cache.get_coverage(plain)
                    if coverage and coverage.get("first_date"):
                        covered_any = True
                if not covered_any:
                    raise BacktestHistoryDataGapError(
                        "no cached history for the requested range"
                    )
                if source_cache is not None:
                    if provider_id != "TUSHARE":
                        # iFinD has no source factors available for the
                        # research-adjusted path. Preserve its explicit
                        # refusal after the raw source/cache path has run.
                        current = finish(FAILED, provider_id + "_ADJUST_UNSUPPORTED")
                        return self._status_view(current)
            except BacktestHistoryDataGapError:
                current = finish(FAILED, BACKTEST_DATA_GAP)
                return self._status_view(current)
            finally:
                if source_cache is not None:
                    source_cache.close()
                cache.close()

            note(data_gap=gap_rows)
            entry = registry.read()[backtest_id]
            # -- B3 clock + B4 provider seam ---------------------------------
            replay_clock = ReplayBacktestClock(
                start=day_window_start(days[0]),
                calendar=calendar,
                clock_speed=clock_speed,
            )
            # A1 fix: freeze at the day window start so assembly/ warm-up real
            # seconds cannot push the virtual clock past the schedule run time.
            replay_clock.pause()
            cache = BacktestHistoryCache(
                profile / "history-cache.sqlite3",
                profile_lease=lease,
                provider_id=None if use_source_chain else provider_id,
                read_only=True,
            )
            factor_cache = None
            try:
                factor_path = profile / "source-cache" / "TUSHARE" / "history-cache.sqlite3"
                if use_source_chain and factor_path.is_file():
                    factor_cache = BacktestHistoryCache(
                        factor_path, profile_lease=lease, provider_id="TUSHARE", read_only=True,
                    )
                replay_factory_kwargs = {
                    "symbols": symbols,
                    "clock": replay_clock,
                    "lease": lease,
                    "history_date_range": (lookback_begin, end_date),
                    "history_expected_dates": history_expected_text,
                }
                if market_paper:
                    replay_factory_kwargs["exchange_qualified_history"] = True
                if use_source_chain:
                    source_ids = (provider_id, *fallback_plan["ready_sources"])
                    replay_factory_kwargs["source_receipt_cache_paths"] = {
                        source_id: (
                            (
                                profile / "source-cache" / source_id
                                / "history-cache.sqlite3",
                                lease,
                            ),
                            (
                                self.data_root / "data" / "backtest"
                                / "source-cache" / source_id
                                / "history-cache.sqlite3",
                                self.profile_lease,
                            ),
                        )
                        for source_id in source_ids
                    }
                if minute_replay_input is not None:
                    replay_factory_kwargs["minute_replay_input"] = minute_replay_input
                if factor_cache is not None:
                    replay_factory_kwargs["adjustment_factor_cache"] = factor_cache
                provider_factory = make_replay_adapter_factory(
                    cache, **replay_factory_kwargs,
                )
                try:
                    team_options = {}
                    if (self.research_team_configuration_factory is not None
                            or self.research_team_resources_factory is not None):
                        _validate_backtest_team_factories(
                            self.research_team_configuration_factory,
                            self.research_team_resources_factory,
                        )
                        team_options = {
                            "research_team_configuration_factory": self.research_team_configuration_factory,
                            "research_team_resources_factory": self.research_team_resources_factory,
                            "model_source_profile": self.model_source_profile,
                            "model_source_lease": self.model_source_lease,
                        }
                    note(research_execution_mode=(
                        "MARKET_PAPER_TEAM" if market_paper
                        else "FIVE_ROLE_TEAM" if team_options else "LEGACY_SINGLE_CLIENT"
                    ))
                    app, run_state = self.assembly_builder(
                        profile=profile,
                        lease=lease,
                        entry=entry,
                        symbols=symbols,
                        days=days,
                        replay_clock=replay_clock,
                        provider_factory=provider_factory,
                        minute_replay_input=minute_replay_input,
                        budget_client_factory=self.budget_client_factory,
                        **({"market_paper_source": market_source} if market_paper else {}),
                        **team_options,
                    )
                    if isinstance(run_state, dict):
                        run_state["requested_start_date"] = start_date
                        run_state["requested_end_date"] = end_date
                        run_state["history_source_chain"] = entry.get("history_source_chain", [])
                except BacktestRunInternalError:
                    raise
                except Exception as exc:
                    import traceback as _tb
                    _tb.print_exc()
                    code = getattr(exc, "code", BACKTEST_RUN_INTERNAL)
                    if not isinstance(code, str) or not code:
                        code = BACKTEST_RUN_INTERNAL
                    if team_options:
                        # No App was returned and no replay day ran. Keep this
                        # rejected team configuration readable through the
                        # original terminal-report completeness checks.
                        note(daily_equity=[], orders=[], fills=[], decisions=[], fees={},
                             final_equity=None, return_pct=None)
                    current = finish(FAILED, code)
                    return self._status_view(current)

                terminal_status: str | None = None
                terminal_failure_code: str | None = None
                try:
                    # A1 fix: re-anchor to the day's run time, resume the app,
                    # then drive (clock stays frozen while RESUME executes).
                    replay_clock.resume()
                    replay_clock.advance_to(_schedule_run_time(days[0]))
                    app.control("paper-application:backtest-activate", "RESUME")
                    with _capture_realized_sell_pnl(app._runtime, run_state):
                        self._drive_replay_days(
                            app, run_state, replay_clock, days, note, stop_event,
                            initial_cash=entry["initial_cash"],
                        )
                    # Terminal state machine (C3): finalize exactly once.
                    if replay_clock.state == RUNNING:
                        if replay_clock.stop_requested:
                            replay_clock.stop()
                            terminal_status = STOPPED
                        else:
                            replay_clock.complete()
                            terminal_status = COMPLETED
                except Exception as exc:
                    code = getattr(exc, "code", BACKTEST_RUN_INTERNAL)
                    if not isinstance(code, str) or not code:
                        code = BACKTEST_RUN_INTERNAL
                    if replay_clock.state == RUNNING:
                        replay_clock.fail()
                    terminal_status = FAILED
                    terminal_failure_code = code
                finally:
                    try:
                        app.close()
                    except Exception:
                        pass
            finally:
                if factor_cache is not None:
                    factor_cache.close()
                cache.close()
            if terminal_status is None:
                # The replay driver leaves the clock RUNNING until this owner
                # applies the STOPPED/COMPLETED transition.
                terminal_status = FAILED
                terminal_failure_code = BACKTEST_RUN_INTERNAL
            current = finish(terminal_status, terminal_failure_code)
            return self._status_view(current)
        except BacktestRequestError:
            raise
        except TradingCalendarError as exc:
            if terminal_publication_started:
                raise
            code = getattr(exc, "code", BACKTEST_RUN_INTERNAL)
            if not isinstance(code, str) or not code:
                code = BACKTEST_RUN_INTERNAL
            current = finish(FAILED, code)
            return self._status_view(current)
        except BacktestHistoryProviderError as exc:
            if terminal_publication_started:
                raise
            current = finish(FAILED, exc.code)
            return self._status_view(current)
        except Exception as exc:
            if terminal_publication_started:
                # A failed report write leaves the registry nonterminal. The
                # child lease is released by run(); orphan recovery can retry
                # publication without advertising a report that is absent.
                raise
            import traceback as _tb3
            _tb3.print_exc()
            current = finish(FAILED, BACKTEST_RUN_INTERNAL)
            return self._status_view(current)

    _DAY_SKIP_CODES = frozenset({
        "PAPER_MARKET_DATA_EMPTY",
        "PAPER_MARKET_DATA_COVERAGE_MISMATCH",
        "PAPER_DATA_NOT_READY",
        "PAPER_QUOTE_NOT_READY",
        "FREE_DATA_EMPTY",
    })

    def _inspect_market_paper_history(
        self, entry: Mapping[str, Any],
    ) -> tuple[str, list[dict[str, str]]]:
        """Read the first replay decision's retained input before any dispatch."""
        provider_id = entry["data_binding_id"]
        cache_path = self.profile_lease.assert_store_path(
            self.data_root / "data" / "backtest" / "source-cache"
            / provider_id / "history-cache.sqlite3"
        )
        if not cache_path.is_file():
            return BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING, []

        calendar = self.calendar_factory()
        decision_days = replay_trading_days(calendar, entry["start_date"], entry["end_date"])
        if not decision_days:
            return BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING, []
        cutoff = _schedule_run_time(decision_days[0])
        # Use the same lookback as the configured replay, with the last
        # expected bar taken from the replay calendar, never wall-clock time.
        begin = (decision_days[0] - timedelta(days=45)).isoformat()
        expected = tuple(
            day for day in calendar.days
            if begin <= day and _fmd.daily_bar_available_at(date.fromisoformat(day)) <= cutoff
        )
        if not expected:
            return BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING, []

        cache = BacktestHistoryCache(
            cache_path, profile_lease=self.profile_lease, provider_id=provider_id, read_only=True,
        )
        try:
            reader = BacktestHistoryProvider(cache, source=provider_id)
            for symbol in entry["symbols"]:
                for adjust in ("raw", "qfq"):
                    try:
                        view = reader.replay_view_as_known_at(
                            symbol, cutoff.isoformat(), window=(expected[0], expected[-1]),
                            adjust=adjust, expected_dates=expected,
                        )
                    except BacktestHistoryProviderError as exc:
                        return BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED, [{
                            "symbol": symbol, "date": cutoff.date().isoformat(), "reason": exc.code,
                            "provider_id": provider_id, "adjustment": adjust,
                            "knowledge_cutoff": cutoff.isoformat(),
                        }]
                    if view["gaps"]:
                        return BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE, [
                            {**gap, "provider_id": provider_id, "adjustment": adjust,
                             "knowledge_cutoff": cutoff.isoformat()}
                            for gap in view["gaps"]
                        ]
        finally:
            cache.close()

        # Receipt-backed RAW/QFQ proves which versions were visible. This
        # reader explicitly leaves purpose qualification unestablished.
        # The audited snapshot owner must admit the input before the official
        # strategy can consume it. Never fall through to the legacy driver.
        return BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED, []

    def _drive_replay_days(
        self,
        app: Any,
        run_state: Mapping[str, Any],
        clock: ReplayBacktestClock,
        days: tuple[date, ...],
        note: Callable[..., None],
        stop_event: threading.Event | None,
        *,
        initial_cash: str,
    ) -> None:
        """Day-by-day driver following the scheduling-loop consumption shape.

        Each replay day: the ledger clock (bound to the replay clock) is
        sampled, app.tick receives the equivalent BoundedClock, and the real
        scheduler/runner chain does the rest.  Gap days (S3) are skipped
        without a research call and without counting into days_done; the
        stop request (A9-3) completes the current replay day and stops.
        """
        from aq_next.paper_scheduler import BoundedClock

        spec = run_state["spec"]
        ledger = app._runtime._ledger
        daily_equity: list[dict[str, Any]] = []
        decisions: list[dict[str, Any]] = []
        research_rounds: list[dict[str, Any]] = []
        execution_mode = run_state.get("research_execution_mode", "LEGACY_SINGLE_CLIENT")
        gap_days: list[str] = []
        days_done = 0
        end_text = days[-1].isoformat()
        current = clock.current_day
        while current is not None and current.isoformat() <= end_text:
            # A1 fix (controlled day jump): land the reading on the schedule run
            # time so the day's task is due.  Skipped when the clock already sits
            # at/after it (advance_to forbids backward moves).
            for rt in spec.schedule.run_times:
                parts = [int(p) for p in rt.split(":")]
                target = datetime.combine(
                    current,
                    time(parts[0], parts[1], parts[2] if len(parts) > 2 else 0),
                    SHANGHAI,
                )
                if clock.replay_now() < target:
                    clock.advance_to(target)
            if stop_event is not None and stop_event.is_set():
                clock.request_stop()
            if clock.stop_requested:
                break
            day_text = current.isoformat()

            def _replay_reading():
                # A1FIX4: sample the replay clock *inside* the day's session
                # window.  At the 09:31 run time the session-close clamp
                # makes lower==upper (a degenerate window); nudging forward
                # restores a live envelope so the intraday paper fill path
                # can observe minute events inside the session.  Sampled at
                # most once per loop pass: the loop itself only advances the
                # virtual clock, never research or orders.
                reading = ledger.clock()
                if reading.upper <= reading.lower:
                    # A1FIX5: the nudge cap is the last whole minute inside
                    # the same AM window the order freezes in (11:29:00).
                    clock.advance_to(min(
                        clock.replay_now() + timedelta(minutes=1),
                        datetime.combine(current, time(11, 29), SHANGHAI),
                    ))
                    reading = ledger.clock()
                return reading

            def _fill_retry_delay():
                backoff = getattr(app, "_evidence_backoff", None)
                if backoff is None:
                    return 0
                return min(
                    (row["next_retry_seconds"] for row in backoff.snapshot()
                     if row["next_retry_seconds"] is not None),
                    default=0,
                )

            def _pump_pending_fills():
                # The product's own fill unit is the only fill authority (the
                # auto_tick product worker runs exactly _process_pending_fills
                # once per second); the backtest has no worker thread, so the
                # day driver pumps the same unit over the replay clock.  No
                # fill is ever invented here: resolution and settlement stay
                # inside the product unit against the minute-event source.
                pending_days: set[date] = set()
                for _attempt in range(300):
                    pending_before = {
                        order_id for order_id, order in ledger.snapshot().get("orders", {}).items()
                        if order.get("state") in _PENDING_FILL_STATES
                    }
                    if not pending_before:
                        return
                    app._process_pending_fills()
                    pending_after = {
                        order_id for order_id, order in ledger.snapshot().get("orders", {}).items()
                        if order.get("state") in _PENDING_FILL_STATES
                    }
                    if not pending_after:
                        return
                    next_replay = clock.replay_now() + timedelta(minutes=1)
                    # A1FIX5: the pump window closes at the last whole minute
                    # inside the order's frozen AM window (11:29:00); minutes
                    # after that cannot produce a fill before the freeze.
                    close = datetime.combine(clock.current_day, time(11, 29), SHANGHAI)
                    if next_replay > close:
                        # Whole replay window exhausted without settlement:
                        # the order carries over honestly (next day's pump,
                        # or the product expiry rules).
                        return
                    # EvidenceBackoff claims are spaced in *real* seconds of
                    # its own monotonic clock; replay minutes elapse without
                    # real time, so hold the virtual clock still (PAUSE) for
                    # the unit's next real claim instant before the following
                    # pump pass.  Sleeping while the clock flows at clock_speed
                    # would overshoot replay_now past the planned next minute
                    # and regress advance_to (CLOCK_ROLLBACK).
                    wait = _fill_retry_delay()
                    if wait > 0:
                        clock.pause()
                        try:
                            monotonic_time.sleep(min(wait, 5.0) + 0.05)
                        finally:
                            clock.resume()
                    clock.advance_to(min(next_replay, close))

            try:
                source_check = run_state.get("research_source_preflight")
                if execution_mode in {"FIVE_ROLE_TEAM", "MARKET_PAPER_TEAM"} and callable(source_check):
                    source_check()
                reading = _replay_reading()
                tick_clock = BoundedClock(
                    reading.lower, reading.upper, reading.origin,
                    trusted=spec.trusted_clock_ready,
                )

                def record_research_outcome(value):
                    research_rounds.append(project_backtest_research_round(
                        outcome=value, record_store=run_state.get("team_record_store"),
                        execution_mode=execution_mode, replay_at=clock.replay_now(),
                    ))
                    # Persist the original research facts before subsequent
                    # order/fill work can fail. A failed fill cannot erase a
                    # role call that already completed in the original store.
                    note(coverage={"research_execution": self._research_execution_report(
                        run_state, research_rounds,
                    )})

                outcome = self._tick_replay_application(
                    app, tick_clock, clock, execution_mode=execution_mode,
                    stop_event=stop_event, on_complete=record_research_outcome,
                )
                # A1FIX5: let the accepted order's remaining morning window
                # elapse before the pump closes.  The tick+acceptance ran at
                # the 09:31 slot; advancing to the last whole minute inside
                # the frozen window gives resolve_order minute events up to
                # (not at) the 11:30 freeze.  The afternoon re-anchor (12:00)
                # then restores the live envelope for the NEXT day's anchor
                # jump without changing the ledger watermark.
                market_paper = execution_mode == "MARKET_PAPER_TEAM"
                if market_paper:
                    # The team pump can attempt a read before a full post-acceptance
                    # bar exists. Honor its real-time retry delay before jumping
                    # to the final historical minute, while the order can still fill.
                    wait = _fill_retry_delay()
                    if wait > 0:
                        clock.pause()
                        try:
                            monotonic_time.sleep(wait + 0.05)
                        finally:
                            if clock.state == PAUSED:
                                clock.resume()
                if clock.replay_now() < datetime.combine(
                    current, time(11, 29), SHANGHAI
                ):
                    clock.advance_to(datetime.combine(current, time(11, 29), SHANGHAI))
                # Give accepted orders their (accept, freeze) event window
                # inside the same replay day before moving on.
                if market_paper:
                    clock.pause()
                try:
                    _pump_pending_fills()
                finally:
                    if market_paper and clock.state == PAUSED:
                        clock.resume()
                replay_binding = getattr(
                    run_state.get("market"),
                    "_configured_minute_replay_partial_binding",
                    None,
                )
                if replay_binding is not None:
                    from aq_next.persistence.ledger import PAPER_PARTIAL_FILL

                    # Local CSV replay has a finite declared bar set. Once
                    # the configured session window is exhausted, cancel each
                    # same-day residual through the original Application API.
                    # The Ledger keeps the filled quantity and records the
                    # canceled remainder on the accepted order.
                    day_state = ledger.snapshot()
                    for order_id, order in sorted(day_state.get("orders", {}).items()):
                        terms = order.get("terms") if isinstance(order, Mapping) else None
                        if (
                            not isinstance(terms, Mapping)
                            or terms.get("fill_policy_id") != PAPER_PARTIAL_FILL
                            or terms.get("target_date") != day_text
                            or order.get("state") not in _PENDING_FILL_STATES
                        ):
                            continue
                        app.cancel_order(
                            command_key="backtest:minute-replay-closeout:" + order_id,
                            order_id=order_id,
                        )
            except Exception as exc:
                code = getattr(exc, "code", "")
                if isinstance(code, str) and code in self._DAY_SKIP_CODES:
                    # S3: a gap day skips research (no call, no fabricated
                    # price) and does not count into days_done.
                    gap_days.append(day_text)
                    self._advance_or_break(clock, end_text)
                    current = clock.current_day
                    continue
                raise
            if str(outcome.get("status") or "") == "SUCCEEDED":
                run_state["research_calls"] = run_state.get("research_calls", 0) + 1
            decisions.extend(self._decision_rows(
                outcome, run_state, day_text,
                snapshot_bindings=app._runtime._result_snapshot_bindings,
            ))
            days_done += 1
            state = ledger.snapshot()
            daily_equity.append(self._equity_row(state, run_state, day_text))
            note(
                days_done=days_done,
                research_calls=run_state.get("research_calls", 0),
                orders_filled=self._filled_count(state),
                replay_clock=clock.replay_now().isoformat(),
                coverage={"research_execution": self._research_execution_report(
                    run_state, research_rounds,
                )},
            )
            if not self._advance_or_break(clock, end_text):
                break
            current = clock.current_day
        filled_state = ledger.snapshot()
        fills = self._fill_rows(
            filled_state, run_state.get("realized_sell_pnl_by_fill")
        )
        # Persist the run-shape facts (daily equity curve, decisions,
        # stop-discard projection) into the registry for the report builder.
        registry_extra = {
            "daily_equity": daily_equity,
            "decisions": decisions,
            "orders": self._order_rows(filled_state),
            "fills": fills,
            "fees": self._fee_summary(fills),
            "coverage": {
                "market_benchmark": self._market_benchmark(run_state, days),
                "research_execution": self._research_execution_report(run_state, research_rounds),
            },
            "final_equity": (
                daily_equity[-1]["equity"] if daily_equity
                else None
            ),
        }
        strategy_configuration = run_state.get("strategy_configuration_report")
        if type(strategy_configuration) is dict:
            registry_extra["coverage"]["strategy_configuration"] = strategy_configuration
        final_equity = registry_extra["final_equity"]
        if final_equity is not None:
            principal = Decimal(initial_cash)
            interval_return = (Decimal(final_equity) - principal) / principal * Decimal(100)
            registry_extra["return_pct"] = format(interval_return.quantize(Decimal("0.01")), "f")
        note(**registry_extra)

    @staticmethod
    def _tick_replay_application(
        app, tick_clock, clock, *, execution_mode, stop_event, on_complete=None,
    ):
        if execution_mode not in {"FIVE_ROLE_TEAM", "MARKET_PAPER_TEAM"}:
            result = app.tick(tick_clock)
            if on_complete is not None:
                on_complete(result)
            return result
        # The original synchronous App call owns task/model execution. While
        # it waits, the driver pumps the original fill/risk unit independently.
        # Real model latency must not advance the historical clock at 600x.
        finished = threading.Event()
        result: list[Any] = []
        failures: list[BaseException] = []

        def dispatch():
            try:
                result.append(app.tick(tick_clock))
            except BaseException as exc:
                failures.append(exc)
            finally:
                finished.set()

        clock.pause()
        worker = threading.Thread(target=dispatch, name="backtest-original-team-tick")
        pump_failure = None
        try:
            worker.start()
            while not finished.wait(0.05):
                if stop_event is not None and stop_event.is_set():
                    clock.request_stop()
                if pump_failure is None:
                    try:
                        app._process_pending_fills()
                    except Exception as exc:
                        pump_failure = exc
            worker.join()
        finally:
            # Never release the child lease beneath a still-running original
            # model dispatch, including cancellation or a pump failure.
            if worker.ident is not None and worker.is_alive():
                worker.join()
            if clock.state == PAUSED:
                clock.resume()
        if failures:
            raise failures[0]
        if on_complete is not None:
            on_complete(result[0])
        if pump_failure is not None:
            raise pump_failure
        return result[0]

    @staticmethod
    def _research_execution_report(run_state, rounds):
        return {
            "mode": run_state.get("research_execution_mode", "LEGACY_SINGLE_CLIENT"),
            "readiness": run_state.get("research_team_readiness", "NOT_CONFIGURED"),
            "rounds": list(rounds),
            "completed_team_rounds": sum(
                row.get("five_role_execution_completed") is True or row.get("market_paper_execution_completed") is True
                for row in rounds
            ),
            "model_roles_completed": sum(row.get("model_roles_completed", 0) for row in rounds),
            "limitations": list(dict.fromkeys(
                code for row in rounds for code in row.get("limitations", ())
            )),
        }

    @staticmethod
    def _advance_or_break(clock: ReplayBacktestClock, end_text: str) -> bool:
        """Advance to the next in-range trading day; False when done.

        A1 fix: anchor the next day at the schedule run time (09:31) so the
        virtual clock stays monotone across day boundaries and the day's
        task is immediately due on the next tick.

        A1FIX5: before the day jump, re-anchor onto the SAME day's afternoon
        (12:00).  The afternoon sits between the pump's last AM minute
        (11:29) and the next day's 09:31 anchor, so it is strictly later
        than every watermark written inside the frozen morning window
        (pending-commit deadline, PRECOMMIT_CLOCK_OBSERVATION, accepted_at,
        settle deadline): the next day's pending-commit observation cannot
        read a clock behind the prior commit's PRECOMMIT observation and
        the durability check stays timely.  Without it the last AM reading
        (11:29) would collide with day+1's 09:31 anchor state window."""
        if clock.state != RUNNING or clock.stop_requested:
            return False
        from aq_next.backtest_replay import SHANGHAI as _SH
        if clock.replay_now() < datetime.combine(
            clock.current_day, time(12, 0), _SH
        ):
            clock.advance_to(datetime.combine(clock.current_day, time(12, 0), _SH))
        nxt = clock.advance_next_day()
        if nxt is None or nxt.isoformat() > end_text:
            return False
        return True

    @staticmethod
    def _decision_rows(
        outcome: Mapping[str, Any],
        run_state: Mapping[str, Any],
        day_text: str,
        *,
        snapshot_bindings: Mapping[str, Any],
    ) -> list[dict[str, Any]]:
        detail = outcome.get("outcome", outcome)
        if not isinstance(detail, Mapping):
            detail = outcome
        snapshot_id = detail.get("snapshot_id")
        binding = snapshot_bindings.get(detail.get("result_id"))
        cutoff = None
        if snapshot_id is not None and binding is not None and binding["snapshot_ref"] == snapshot_id:
            cutoff = binding["snapshot_cutoff"]
        provider_id = getattr(
            getattr(run_state.get("market"), "provider", None), "provider_id", None
        )
        rows: list[dict[str, Any]] = []
        for row in detail.get("automatic_acceptances") or ():
            receipt = row.get("receipt") or {}
            error = row.get("error") or {}
            fill = row.get("fill") or {}
            rows.append({
                "date": day_text,
                "symbol": row.get("instrument_id"),
                "action": row.get("action"),
                "snapshot_id": snapshot_id,
                "knowledge_cutoff": cutoff,
                "provider_id": provider_id,
                "status": row.get("status"),
                "reason_code": error.get("code") or receipt.get("reason_code"),
                "order_id": receipt.get("order_id"),
                "fill_status": fill.get("status"),
                "fill_reason_code": (fill.get("error") or {}).get("code"),
            })
        return rows

    def _equity_row(
        self,
        state: Mapping[str, Any],
        run_state: Mapping[str, Any],
        day_text: str,
    ) -> dict[str, Any]:
        cash = Decimal(str(state.get("cash") or "0"))
        total = cash
        quantities: dict[str, int] = {}
        for lot in state.get("lots") or ():
            if not isinstance(lot, Mapping):
                continue
            quantity = lot.get("quantity")
            instrument = lot.get("instrument_id")
            if isinstance(instrument, str) and isinstance(quantity, int) and quantity:
                quantities[instrument] = quantities.get(instrument, 0) + quantity
        valuation = run_state.get("market_paper_valuation")
        if valuation is not None:
            snapshot = valuation.get("snapshot")
            cutoff = snapshot.knowledge_cutoff if snapshot is not None else None
            marks = {}
            if snapshot is not None:
                # Reuse the snapshot that passed the source and exact receipt
                # checks at the decision cutoff. The cache may contain later revisions.
                for bar in sorted(snapshot.raw_prices, key=lambda row: row.trade_date):
                    if bar.trade_date <= cutoff.date() and bar.available_at <= cutoff:
                        marks[bar.instrument_id] = bar.close
            missing = sorted(quantities.keys() - marks.keys())
            position_value = None if missing else sum(
                (marks[instrument] * quantity for instrument, quantity in quantities.items()),
                Decimal("0"),
            )
            return {
                "date": day_text,
                "cash": format(cash.quantize(Decimal("0.01")), "f"),
                "position_market_value": (
                    format(position_value.quantize(Decimal("0.01")), "f")
                    if position_value is not None else None
                ),
                "equity": (
                    format((cash + position_value).quantize(Decimal("0.01")), "f")
                    if position_value is not None else None
                ),
                "valuation": {
                    "status": "UNAVAILABLE" if missing else "AVAILABLE",
                    "reason_code": "PIT_RAW_MARK_MISSING" if missing else None,
                    "knowledge_cutoff": cutoff.isoformat() if cutoff is not None else None,
                    "missing_instruments": missing,
                },
            }
        if quantities:
            marks = self._close_marks(run_state, day_text)
            for instrument, quantity in quantities.items():
                price = marks.get(instrument)
                if price is not None:
                    total += price * quantity
        return {
            "date": day_text,
            "equity": format(total.quantize(Decimal("0.01")), "f"),
            "cash": format(cash.quantize(Decimal("0.01")), "f"),
        }

    def _close_marks(
        self, run_state: Mapping[str, Any], day_text: str
    ) -> dict[str, Decimal]:
        provider = getattr(run_state.get("market"), "provider", None)
        marks: dict[str, Decimal] = {}
        if provider is None:
            return marks
        for symbol in getattr(provider, "_symbols", ()):
            try:
                plain = _fmd._plain_symbol(symbol)
            except _fmd.FreeMarketDataError:
                continue
            instrument_id = _fmd._instrument_id(plain)
            try:
                bars = provider._cache.read_daily_bars(
                    plain, day_text, day_text, "raw"
                )
            except Exception:
                continue
            if bars and bars[0].get("close") is not None:
                try:
                    marks[instrument_id] = Decimal(str(bars[0]["close"]))
                except Exception:
                    continue
        return marks

    @staticmethod
    def _market_benchmark(
        run_state: Mapping[str, Any], days: tuple[date, ...]
    ) -> dict[str, Any]:
        """Build a source-backed, equal-weight buy-and-hold interval baseline.

        Prices come from the same BacktestHistoryCache and raw bars used by
        the Runner. The interval is anchored to its first and last trading
        dates; missing endpoint observations make the benchmark unavailable
        with exact symbol/date gaps instead of carrying or inventing prices.
        """
        spec = run_state.get("spec")
        market = run_state.get("market")
        provider = getattr(market, "provider", None)
        cache = getattr(provider, "_cache", None)
        raw_symbols = getattr(provider, "_symbols", ())
        symbols = tuple(raw_symbols) if isinstance(raw_symbols, (tuple, list)) else ()
        start_date = days[0].isoformat() if days else None
        end_date = days[-1].isoformat() if days else None
        data_binding_id = getattr(spec, "data_binding_id", None)
        base = {
            "method": "EQUAL_WEIGHT_BUY_AND_HOLD_PRICE_RETURN",
            "price_adjustment": "RAW",
            "fee_model": "NO_FEES",
            "requested_start_date": run_state.get("requested_start_date", start_date),
            "requested_end_date": run_state.get("requested_end_date", end_date),
            "start_date": start_date,
            "end_date": end_date,
            "symbols": list(symbols),
            "data_binding_id": data_binding_id,
        }
        if not callable(getattr(cache, "read_daily_bars", None)):
            return {
                **base, "status": "UNAVAILABLE",
                "reason_code": "BENCHMARK_HISTORY_CACHE_UNAVAILABLE",
            }
        if len(days) < 2 or not symbols:
            return {
                **base, "status": "UNAVAILABLE",
                "reason_code": "BENCHMARK_INTERVAL_REQUIRES_TWO_TRADING_DATES",
            }

        missing: list[dict[str, str]] = []
        returns: dict[str, str] = {}
        exact_returns: list[Decimal] = []
        source_ids: set[str] = set()
        for symbol in symbols:
            rows = ()
            try:
                plain = _fmd._plain_symbol(symbol)
                rows = cache.read_daily_bars(
                    plain, start_date, end_date, "raw"
                )
            except Exception:
                pass
            if not isinstance(rows, (tuple, list)):
                rows = ()
            by_date = {
                str(row.get("date")): row
                for row in rows if isinstance(row, Mapping)
            }
            endpoint_prices: list[Decimal] = []
            for day_text in (start_date, end_date):
                row = by_date.get(day_text)
                if row is None or row.get("close") is None:
                    missing.append({"symbol": symbol, "date": day_text})
                    continue
                try:
                    close = Decimal(str(row["close"]))
                except (InvalidOperation, TypeError, ValueError):
                    missing.append({"symbol": symbol, "date": day_text})
                    continue
                if not close.is_finite() or close <= 0:
                    missing.append({"symbol": symbol, "date": day_text})
                    continue
                source_id = row.get("provider_id")
                if type(source_id) is not str or not source_id:
                    missing.append({"symbol": symbol, "date": day_text})
                    continue
                source_ids.add(source_id)
                endpoint_prices.append(close)
            if len(endpoint_prices) == 2:
                exact_return = (endpoint_prices[1] / endpoint_prices[0] - 1) * 100
                exact_returns.append(exact_return)
                returns[symbol] = format(
                    exact_return.quantize(Decimal("0.01")), ".2f"
                )

        if missing:
            return {
                **base, "status": "UNAVAILABLE",
                "reason_code": "BENCHMARK_SOURCE_BAR_MISSING_OR_INVALID",
                "missing_bars": missing,
                "source_provider_ids": sorted(source_ids),
            }
        permitted_sources = {data_binding_id} if data_binding_id else set()
        chain_records = run_state.get("history_source_chain", ())
        for record in chain_records:
            chain = record.get("source_chain", {}) if isinstance(record, Mapping) else {}
            permitted_sources.update(
                attempt.get("provider_id") for attempt in chain.get("attempts", ())
                if isinstance(attempt, Mapping) and attempt.get("row_count", 0) > 0
            )
        if not source_ids or not source_ids.issubset(permitted_sources):
            return {
                **base, "status": "UNAVAILABLE",
                "reason_code": "BENCHMARK_SOURCE_BINDING_MISMATCH",
                "source_provider_ids": sorted(source_ids),
            }
        average = sum(
            exact_returns, Decimal(0)
        ) / Decimal(len(exact_returns))
        return {
            **base,
            "status": "AVAILABLE",
            "source_provider_id": next(iter(source_ids)) if len(source_ids) == 1 else None,
            "source_provider_ids": sorted(source_ids),
            "symbol_returns_pct": returns,
            "return_pct": format(average.quantize(Decimal("0.01")), ".2f"),
        }

    @staticmethod
    def _filled_count(state: Mapping[str, Any]) -> int:
        return sum(
            1
            for order in (state.get("orders") or {}).values()
            if isinstance(order, Mapping) and order.get("state") == "FILLED"
        )

    @staticmethod
    def _order_rows(state: Mapping[str, Any]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for order_id, order in (state.get("orders") or {}).items():
            if not isinstance(order, Mapping):
                continue
            terms = order.get("terms") or {}
            rows.append({
                "order_id": order_id,
                "instrument_id": terms.get("instrument_id"),
                "side": order.get("side") or terms.get("side"),
                "quantity": terms.get("quantity"),
                "state": order.get("state"),
                "accepted_at": order.get("accepted_at"),
                "target_date": terms.get("target_date"),
                "policy_id": terms.get("policy_id"),
            })
        return rows

    @staticmethod
    def _fill_rows(
        state: Mapping[str, Any],
        realized_sell_pnl_by_fill: Mapping[str, Mapping[str, str | None]] | None = None,
    ) -> list[dict[str, Any]]:
        """Project owner-recorded executions without rebuilding transactions."""
        rows: list[dict[str, Any]] = []
        for order_id, order in (state.get("orders") or {}).items():
            if not isinstance(order, Mapping):
                continue
            result = order.get("result")
            if not isinstance(result, Mapping):
                continue
            terms = order.get("terms") or {}
            evidence = result.get("evidence") or {}
            side = order.get("side") or terms.get("side")
            outcome = result.get("state") or order.get("state")
            progress = order.get("fill_progress")
            progress_fills = progress.get("fills") if isinstance(progress, Mapping) else None
            pnl_receipts = (
                realized_sell_pnl_by_fill.get(order_id, {})
                if isinstance(realized_sell_pnl_by_fill, Mapping) else {}
            )
            if type(progress_fills) is list and progress_fills:
                for fill_index, fill in enumerate(progress_fills):
                    if not isinstance(fill, Mapping):
                        continue
                    fill_evidence = fill
                    rows.append({
                        "order_id": order_id,
                        "fill_index": fill_index,
                        "instrument_id": terms.get("instrument_id"),
                        "side": side,
                        "state": "FILLED",
                        "order_state": outcome,
                        "price": fill.get("price"),
                        "quantity": fill.get("quantity"),
                        "fill_quantity": fill.get("quantity"),
                        "gross": fill.get("gross"),
                        "cost_basis": fill.get("cost_basis"),
                        "realized_pnl": pnl_receipts.get(str(fill_index)),
                        "fees": fill.get("fees"),
                        "fee_lines": fill.get("fee_lines"),
                        "occurred_at": fill_evidence.get("occurred_at"),
                        "available_at": fill_evidence.get("available_at"),
                        "source_provider": evidence.get("source_provider"),
                        "source_grade": "SYNTHETIC_MINUTE_FIXTURE",
                    })
                continue
            if outcome not in {"FILLED", "NO_FILL"}:
                continue
            rows.append({
                "order_id": order_id,
                "fill_index": 0,
                "instrument_id": terms.get("instrument_id"),
                "side": side,
                "state": outcome,
                "order_state": outcome,
                "price": result.get("price"),
                "quantity": terms.get("quantity"),
                "fill_quantity": result.get("fill_quantity", terms.get("quantity") if outcome == "FILLED" else 0),
                "gross": result.get("gross"),
                "cost_basis": result.get("cost_basis"),
                "realized_pnl": pnl_receipts.get("0"),
                "fees": result.get("fees"),
                "fee_lines": result.get("fee_lines"),
                "occurred_at": evidence.get("occurred_at"),
                "available_at": evidence.get("available_at"),
                "source_provider": evidence.get("source_provider"),
                "source_grade": "SYNTHETIC_MINUTE_FIXTURE",
            })
        return rows

    @staticmethod
    def _fee_summary(fills: list[Mapping[str, Any]]) -> dict[str, Any]:
        executed = [
            item for item in fills
            if isinstance(item.get("fill_quantity"), int)
            and not isinstance(item.get("fill_quantity"), bool)
            and item["fill_quantity"] > 0
        ]
        missing = [item.get("order_id") for item in executed if item.get("fees") is None]
        if missing:
            return {
                "status": "INCOMPLETE",
                "total": None,
                "currency": "CNY",
                "source": "LEDGER_SETTLEMENT_FEE_RECEIPTS",
                "missing_order_ids": sorted(set(str(item) for item in missing)),
            }
        try:
            amounts = [Decimal(str(item["fees"])) for item in executed]
            if any(not item.is_finite() or item < 0 for item in amounts):
                raise InvalidOperation
        except (InvalidOperation, TypeError, ValueError):
            return {
                "status": "INCOMPLETE",
                "total": None,
                "currency": "CNY",
                "source": "LEDGER_SETTLEMENT_FEE_RECEIPTS",
                "reason_code": "BACKTEST_FEE_RECEIPT_INVALID",
            }
        total = sum(amounts, Decimal(0))
        return {
            "status": "REPORTED",
            "total": format(total.quantize(Decimal("0.01")), ".2f"),
            "currency": "CNY",
            "source": "LEDGER_SETTLEMENT_FEE_RECEIPTS",
            "fill_count": len(executed),
        }

    def _publish_terminal(
        self,
        profile: Path,
        backtest_id: str,
        entry: Mapping[str, Any],
        status: str,
        failure_code: str | None,
        *,
        profile_lease: ProfileLease,
    ) -> dict[str, Any]:
        if status not in TERMINAL_STATES:
            raise ValueError(f"invalid backtest terminal status: {status}")
        finished_at = datetime.now(SHANGHAI).isoformat()
        candidate = dict(entry)
        candidate.update({
            "status": status,
            "failure_code": failure_code,
            "finished_at": finished_at,
        })
        report_path = profile / REPORTS_DIR / f"report-{backtest_id}.json"
        candidate["report_path"] = str(report_path)
        self._write_reports(
            profile, backtest_id, candidate, profile_lease=profile_lease
        )
        published = RunRegistry(
            profile / REGISTRY_FILE, profile_lease=self.profile_lease
        ).update(
            backtest_id,
            status=status,
            failure_code=failure_code,
            finished_at=finished_at,
            report_path=str(report_path),
        )
        self._register_profile_index(
            profile, backtest_id, published, profile_lease=self.profile_lease
        )
        return dict(published)

    @staticmethod
    def _read_int(value: Any) -> int:
        return int(value) if isinstance(value, int) else 0

    # -- status / report -----------------------------------------------------

    @_main_profile_operation
    def status(self, backtest_id: str) -> dict[str, Any]:
        backtest_id = self._require_run_dir_name(backtest_id)
        profile = self.profile_path(backtest_id)
        entry = self._read_entry(profile)
        if entry is None:
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_FOUND, f"unknown backtest_id {backtest_id}"
            )
        return self._status_view(entry)

    @staticmethod
    def _status_view(entry: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "backtest_id": entry["backtest_id"],
            "status": entry["status"],
            "failure_code": entry.get("failure_code"),
            "replay_clock": entry.get("replay_clock") or "",
            "days_total": BacktestRunner._read_int(entry.get("days_total")),
            "days_done": BacktestRunner._read_int(entry.get("days_done")),
            "research_calls": BacktestRunner._read_int(entry.get("research_calls")),
            "orders_filled": BacktestRunner._read_int(entry.get("orders_filled")),
            "discarded_after_stop": BacktestRunner._read_int(
                entry.get("discarded_after_stop")
            ),
            "data_gap_count": len(entry.get("data_gap") or ()),
            "request_key": entry.get("request_key"),
            "profile_path": entry.get("profile_path"),
            "report_path": entry.get("report_path"),
            "evidence_label": EVIDENCE_LABEL,
            "data_gap": list(entry.get("data_gap") or ()),
            "history_source_chain": list(entry.get("history_source_chain") or ()),
            "requested_strategy_version": _requested_replay_strategy(entry.get("strategy_config")),
        }

    @_main_profile_operation
    def report(self, backtest_id: str) -> dict[str, Any]:
        backtest_id = self._require_run_dir_name(backtest_id)
        profile = self.profile_path(backtest_id)
        entry = self._read_entry(profile)
        if entry is None:
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_FOUND, f"unknown backtest_id {backtest_id}"
            )
        if entry.get("status") not in TERMINAL_STATES:
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_REPORTABLE,
                f"backtest run {backtest_id} is not terminal yet",
            )
        body = self._read_verified_report_body(profile, backtest_id, entry)
        if body is None:
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_REPORTABLE,
                "terminal backtest report is unavailable; run owner recovery to retry publication",
            )
        report_path = profile / REPORTS_DIR / f"report-{backtest_id}.json"
        self.profile_lease.assert_store_path(report_path)
        body["evidence_label"] = EVIDENCE_LABEL
        body["report_path"] = str(report_path)
        return body

    @_main_profile_operation
    def visible_reports(self) -> list[str]:
        """Only terminal runs are listable (B10; STOPPED included per A9)."""
        return [
            backtest_id
            for backtest_id, profile in self._scan_profiles()
            if (entry := self._read_entry(profile)) is not None
            and entry.get("status") in TERMINAL_STATES
        ]

    def _existing_archive_root(self) -> Path | None:
        """Return the existing archive root without creating or changing it."""
        archive_root = self.profile_lease.assert_store_path(
            self.backtest_root / ARCHIVE_DIR_NAME
        )
        if not archive_root.exists():
            return None
        if not archive_root.is_dir():
            raise BacktestRunInternalError("backtest archive root is not a directory")
        return archive_root

    def _archived_profile_paths(self) -> Iterable[tuple[str, Path]]:
        """Stream direct archive children for internal compatibility readers."""
        archive_root = self._existing_archive_root()
        if archive_root is None:
            return
        with os.scandir(archive_root) as entries:
            for entry in entries:
                backtest_id = entry.name
                # Only direct, server-shaped _archive/<id> directories are
                # candidates.  Do not follow links or retain a directory list.
                if (
                    BACKTEST_ID_PATTERN.fullmatch(backtest_id) is None
                    or not entry.is_dir(follow_symlinks=False)
                ):
                    continue
                safe_child = self.profile_lease.assert_store_path(Path(entry.path))
                yield backtest_id, safe_child

    def _read_archived_entry(
        self, profile: Path, backtest_id: str
    ) -> dict[str, Any] | None:
        """Read one archived run's existing registry record without repair."""
        registry_path = self.profile_lease.assert_store_path(profile / REGISTRY_FILE)
        if registry_path.is_file():
            try:
                registry = json.loads(_read_registry_text(registry_path))
            except BacktestRequestError:
                raise
            except (OSError, TypeError, ValueError):
                return None
            runs = registry.get("runs") if type(registry) is dict else None
            entry = runs.get(backtest_id) if type(runs) is dict else None
            return entry if type(entry) is dict else None

        # Keep compatibility with the runner's old flat registry format, but
        # never infer state from a current/recent profile or synthesize files.
        flat_path = self.profile_lease.assert_store_path(profile / "backtest-run.json")
        if not flat_path.is_file():
            return None
        try:
            entry = json.loads(_read_registry_text(flat_path))
        except BacktestRequestError:
            raise
        except (OSError, TypeError, ValueError):
            return None
        return entry if type(entry) is dict else None

    @staticmethod
    def _terminal_report_source_complete(entry: Mapping[str, Any]) -> bool:
        """Whether the registry can reproduce a full report without guessing."""
        status = entry.get("status")
        if status not in TERMINAL_STATES:
            return False
        required = {
            "backtest_id", "request_key", "status", "failure_code",
            "start_date", "end_date", "initial_cash", "finished_at",
            "final_equity", "return_pct", "daily_equity", "orders", "fills",
            "decisions", "data_binding_id", "data_gap", "discarded_after_stop",
        }
        if not required.issubset(entry):
            # The known pre-assembly data-gap terminal carries no execution
            # projection. It is recoverable only when the owner facts prove
            # that no day, research call, or order ran.
            data_gap_only = (
                status == FAILED
                and entry.get("failure_code") == BACKTEST_DATA_GAP
                and entry.get("days_done") == 0
                and entry.get("research_calls") == 0
                and entry.get("orders_filled") == 0
                and all(
                    key in entry
                    for key in (
                        "backtest_id", "request_key", "start_date", "end_date",
                        "initial_cash", "finished_at", "data_binding_id", "data_gap",
                    )
                )
            )
            # Orphan recovery and strategy preflight can terminate a run
            # before any replay day. Only the original request and verified
            # zero progress can support an empty execution projection.
            failed_before_execution = (
                status == FAILED
                and entry.get("failure_code") in {
                    ORPHANED_LEASE,
                    BACKTEST_REPLAY_STRATEGY_BINDING_INVALID,
                    BACKTEST_MARKET_PAPER_PIT_INPUT_MISSING,
                    BACKTEST_MARKET_PAPER_PIT_INPUT_NOT_VISIBLE,
                    BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED,
                    "PAPER_REPLAY_FILL_NOT_READY",
                }
                and all(
                    type(entry.get(key)) is int
                    for key in (
                        "days_total", "days_done", "research_calls",
                        "orders_filled", "discarded_after_stop",
                    )
                )
                and entry.get("days_done") == 0
                and entry.get("research_calls") == 0
                and entry.get("orders_filled") == 0
                and entry.get("days_total") >= 0
                and entry.get("discarded_after_stop") == 0
                and entry.get("final_equity") is None
                and entry.get("return_pct") is None
                and all(
                    not entry.get(key)
                    for key in ("daily_equity", "orders", "fills", "decisions")
                )
                and all(
                    key in entry
                    for key in (
                        "backtest_id", "request_key", "start_date", "end_date",
                        "initial_cash", "finished_at", "data_binding_id",
                        "data_gap", "days_total", "days_done", "research_calls",
                        "orders_filled", "discarded_after_stop",
                    )
                )
            )
            # A user may stop a run after its worker starts but before the
            # first replay day begins.  That terminal report is reproducible
            # from the original request facts and zero progress counters; the
            # absent return_pct is intentionally left unknown.
            stopped_before_execution = (
                status == STOPPED
                and all(
                    type(entry.get(key)) is int
                    for key in (
                        "days_total", "days_done", "research_calls",
                        "orders_filled", "discarded_after_stop",
                    )
                )
                and entry.get("days_total") >= 0
                and entry.get("days_done") == 0
                and entry.get("research_calls") == 0
                and entry.get("orders_filled") == 0
                and entry.get("discarded_after_stop") == 0
                and entry.get("final_equity") is None
                and entry.get("return_pct") is None
                and all(
                    not entry.get(key)
                    for key in ("daily_equity", "orders", "fills", "decisions")
                )
                and all(
                    key in entry
                    for key in (
                        "backtest_id", "request_key", "start_date", "end_date",
                        "initial_cash", "finished_at", "data_binding_id",
                        "data_gap", "days_total", "days_done", "research_calls",
                        "orders_filled", "discarded_after_stop",
                    )
                )
            )
            if not (
                data_gap_only
                or failed_before_execution
                or stopped_before_execution
            ):
                return False
        try:
            body = BacktestRunner.build_report_body(entry)
        except (KeyError, TypeError, ValueError):
            return False
        return BacktestRunner._archived_report_is_valid(
            body, str(entry.get("backtest_id")), status
        )

    def _report_artifacts_are_complete(
        self, profile: Path, backtest_id: str, entry: Mapping[str, Any]
    ) -> bool:
        return self._read_verified_report_body(profile, backtest_id, entry) is not None

    def _read_verified_report_body(
        self, profile: Path, backtest_id: str, entry: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        if not self._terminal_report_source_complete(entry):
            return None
        canonical_body = self.build_report_body(entry)
        report_path = self.profile_lease.assert_store_path(
            profile / REPORTS_DIR / f"report-{backtest_id}.json"
        )
        markdown_path = self.profile_lease.assert_store_path(
            profile / REPORTS_DIR / f"report-{backtest_id}.md"
        )
        if not report_path.is_file() or not markdown_path.is_file():
            return None
        try:
            body = json.loads(report_path.read_text(encoding="utf-8"))
            markdown = markdown_path.read_text(encoding="utf-8")
        except (OSError, TypeError, ValueError):
            return None
        stored_report_path = entry.get("report_path")
        report_path_matches = (
            isinstance(stored_report_path, str)
            and os.path.normcase(os.path.normpath(stored_report_path))
            == os.path.normcase(os.path.normpath(str(report_path)))
        )
        complete = (
            report_path_matches
            and body == canonical_body
            and self._archived_report_is_valid(
                body, backtest_id, entry.get("status")
            )
            and body.get("failure_code") == entry.get("failure_code")
            and body.get("finished_at") == entry.get("finished_at")
            and body.get("request_key") == entry.get("request_key")
            and markdown == render_markdown_report(body)
        )
        return body if complete else None

    @staticmethod
    def _archived_report_is_valid(
        report: Any, backtest_id: str, registry_status: Any
    ) -> bool:
        """Validate the existing v1 report's identity, terminal state and shape."""
        if type(report) is not dict:
            return False
        required = {
            "schema_version", "backtest_id", "request_key", "evidence_label",
            "status", "stopped", "failure_code", "period", "initial_cash",
            "final_equity", "return_pct", "daily_equity", "orders", "fills",
            "fees", "decisions", "provider_id", "data_gap", "coverage",
            "discarded_after_stop", "finished_at",
        }
        if not required.issubset(report):
            return False
        status = report.get("status")
        if (
            type(report.get("schema_version")) is not int
            or report["schema_version"] != REPORT_SCHEMA_VERSION
            or report.get("backtest_id") != backtest_id
            or report.get("evidence_label") != EVIDENCE_LABEL
            or status not in TERMINAL_STATES
            or status != registry_status
            or type(report.get("stopped")) is not bool
            or report["stopped"] != (status == STOPPED)
        ):
            return False
        period = report.get("period")
        if type(period) is not dict or any(
            type(period.get(field_name)) is not str
            for field_name in ("start_date", "end_date")
        ):
            return False
        try:
            start_date = date.fromisoformat(period["start_date"])
            end_date = date.fromisoformat(period["end_date"])
        except ValueError:
            return False
        if (
            start_date.isoformat() != period["start_date"]
            or end_date.isoformat() != period["end_date"]
            or start_date > end_date
        ):
            return False
        array_fields = ("daily_equity", "orders", "fills", "decisions", "data_gap")
        if any(
            type(report.get(field_name)) is not list
            or any(type(row) is not dict for row in report[field_name])
            for field_name in array_fields
        ):
            return False
        if any(type(report.get(field_name)) is not dict for field_name in ("fees", "coverage")):
            return False
        strategy_configuration = report["coverage"].get("strategy_configuration")
        if strategy_configuration is not None:
            if (
                type(strategy_configuration) is not dict
                or strategy_configuration.get("schema") != STRATEGY_CONFIG_REPORT_SCHEMA
                or type(strategy_configuration.get("candidate")) is not dict
                or type(strategy_configuration.get("effective_parameters")) is not dict
                or type(strategy_configuration.get("application")) is not dict
            ):
                return False
            try:
                normalized = _normalize_strategy_config(strategy_configuration["candidate"])
                expected_digest = _strategy_config_digest(normalized)
            except BacktestRequestError:
                return False
            if strategy_configuration.get("strategy_config_digest") != expected_digest:
                return False
        if any(
            report.get(field_name) is not None and type(report[field_name]) is not str
            for field_name in ("final_equity", "return_pct")
        ):
            return False
        if (
            type(report.get("discarded_after_stop")) is not int
            or report["discarded_after_stop"] < 0
            or type(report.get("initial_cash")) is not str
            or (report.get("request_key") is not None and type(report["request_key"]) is not str)
            or (report.get("failure_code") is not None and type(report["failure_code"]) is not str)
            or (report.get("provider_id") is not None and type(report["provider_id"]) is not str)
            or (report.get("finished_at") is not None and type(report["finished_at"]) is not str)
        ):
            return False
        return True

    def _read_archived_report_at(self, backtest_id: str, profile: Path) -> dict[str, Any]:
        """Read one existing archived terminal report; this never writes or reruns."""
        entry = self._read_archived_entry(profile, backtest_id)
        if entry is None or entry.get("backtest_id") != backtest_id:
            raise BacktestRequestError(BACKTEST_RUN_NOT_FOUND, "archived run is malformed")
        status = entry.get("status")
        if status not in TERMINAL_STATES:
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_REPORTABLE, "archived run is not terminal"
            )

        report_path = self.profile_lease.assert_store_path(
            profile / REPORTS_DIR / f"report-{backtest_id}.json"
        )
        if not report_path.is_file():
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_REPORTABLE, "archived report is missing"
            )
        try:
            report = json.loads(_read_registry_text(report_path))
        except BacktestRequestError:
            raise
        except (OSError, TypeError, ValueError):
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_REPORTABLE, "archived report is unreadable"
            ) from None
        if not self._archived_report_is_valid(report, backtest_id, status):
            raise BacktestRequestError(
                BACKTEST_RUN_NOT_REPORTABLE, "archived report is malformed"
            )
        return report

    def archived_reports(self) -> list[dict[str, Any]]:
        """Bounded internal list compatibility for small legacy callers.

        This preserves the historical list shape for callers with at most the
        page cap.  Larger archives fail closed and must use
        :meth:`archived_reports_page` with its continuation cursor.
        """
        page = self.archived_reports_page(limit=ARCHIVED_REPORTS_MAX_LIMIT)
        if page["has_more"]:
            raise BacktestRequestError(
                BACKTEST_ARCHIVE_PAGINATION_REQUIRED,
                "use archived_reports_page with its continuation cursor",
            )
        return page["reports"]

    def _archive_cursor_scope(self, account_id: str | None) -> str:
        profile_root = Path(self.profile_lease.profile_root).resolve(strict=False)
        profile_scope = os.path.normcase(str(profile_root))
        material = f"{profile_scope}\0{account_id or ''}".encode("utf-8")
        return hashlib.sha256(material).hexdigest()

    @staticmethod
    def _archive_root_generation(archive_root: Path) -> str:
        stat = archive_root.stat()
        material = ":".join(
            str(value)
            for value in (
                stat.st_dev,
                stat.st_ino,
                getattr(stat, "st_ctime_ns", int(stat.st_ctime * 1_000_000_000)),
                getattr(stat, "st_mtime_ns", int(stat.st_mtime * 1_000_000_000)),
            )
        )
        return hashlib.sha256(material.encode("ascii")).hexdigest()

    def _encode_archived_reports_cursor(
        self,
        *,
        generation: str,
        through_backtest_id: str,
        after_backtest_id: str,
        account_id: str | None,
    ) -> str:
        payload = {
            "after": after_backtest_id,
            "generation": generation,
            "scope": self._archive_cursor_scope(account_id),
            "through": through_backtest_id,
            "version": 1,
        }
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return base64.urlsafe_b64encode(encoded).decode("ascii").rstrip("=")

    def _decode_archived_reports_cursor(
        self, cursor: Any, *, account_id: str | None
    ) -> dict[str, str]:
        def unique_object(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate cursor field")
                result[key] = value
            return result

        try:
            if (
                type(cursor) is not str
                or not cursor
                or len(cursor) > _ARCHIVE_CURSOR_MAX_CHARS
                or re.fullmatch(r"[A-Za-z0-9_-]+", cursor) is None
            ):
                raise ValueError("cursor encoding is invalid")
            padded = cursor + ("=" * (-len(cursor) % 4))
            raw = base64.b64decode(padded, altchars=b"-_", validate=True)
            payload = json.loads(
                raw.decode("utf-8"), object_pairs_hook=unique_object
            )
            if (
                type(payload) is not dict
                or set(payload) != {"after", "generation", "scope", "through", "version"}
                or type(payload.get("version")) is not int
                or payload["version"] != 1
                or any(
                    type(payload.get(field_name)) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", payload[field_name]) is None
                    for field_name in ("generation", "scope")
                )
                or any(
                    type(payload.get(field_name)) is not str
                    or BACKTEST_ID_PATTERN.fullmatch(payload[field_name]) is None
                    for field_name in ("after", "through")
                )
                or payload["after"] > payload["through"]
            ):
                raise ValueError("cursor payload is invalid")
        except (ValueError, TypeError, UnicodeDecodeError, binascii.Error):
            raise BacktestRequestError(BACKTEST_ARCHIVE_CURSOR_INVALID) from None
        if payload["scope"] != self._archive_cursor_scope(account_id):
            raise BacktestRequestError(BACKTEST_ARCHIVE_CURSOR_INVALID)
        return payload

    def _top_archived_profile_names(
        self,
        archive_root: Path,
        *,
        count: int,
        through_backtest_id: str | None,
        after_backtest_id: str | None,
        below_backtest_id: str | None,
    ) -> tuple[list[str], str | None]:
        """Return the newest bounded name batch without retaining the directory."""
        top: list[str] = []
        maximum: str | None = None
        with os.scandir(archive_root) as entries:
            for entry in entries:
                backtest_id = entry.name
                if BACKTEST_ID_PATTERN.fullmatch(backtest_id) is None:
                    continue
                if not entry.is_dir(follow_symlinks=False):
                    continue
                if maximum is None or backtest_id > maximum:
                    maximum = backtest_id
                if (
                    through_backtest_id is not None
                    and backtest_id > through_backtest_id
                ):
                    continue
                if after_backtest_id is not None and backtest_id >= after_backtest_id:
                    continue
                if below_backtest_id is not None and backtest_id >= below_backtest_id:
                    continue
                if len(top) < count:
                    heapq.heappush(top, backtest_id)
                elif backtest_id > top[0]:
                    heapq.heapreplace(top, backtest_id)
        return sorted(top, reverse=True), maximum

    @_main_profile_operation
    def archived_reports_page(
        self,
        *,
        limit: Any = ARCHIVED_REPORTS_DEFAULT_LIMIT,
        cursor: Any = None,
        account_id: Any = None,
    ) -> dict[str, Any]:
        """Return one profile-bound, fixed-cut archive page.

        Directory enumeration is streamed and only a page-sized heap plus the
        response page is retained.  The archive root's identity and stat cut
        are pinned into the cursor; a concurrent archive move invalidates the
        continuation instead of silently changing the browse result.
        """
        if (
            type(limit) is not int
            or not 1 <= limit <= ARCHIVED_REPORTS_MAX_LIMIT
            or (cursor is not None and type(cursor) is not str)
            or (
                account_id is not None
                and (type(account_id) is not str or not account_id or len(account_id) > 256)
            )
        ):
            raise BacktestRequestError(BACKTEST_REQUEST_INVALID)

        cursor_payload = (
            self._decode_archived_reports_cursor(cursor, account_id=account_id)
            if cursor is not None
            else None
        )
        archive_root = self._existing_archive_root()
        if archive_root is None:
            if cursor_payload is not None:
                raise BacktestRequestError(BACKTEST_ARCHIVE_CURSOR_STALE)
            return {
                "evidence_label": EVIDENCE_LABEL,
                "reports": [],
                "limit": limit,
                "through_backtest_id": None,
                "has_more": False,
                "next_cursor": None,
            }

        generation = self._archive_root_generation(archive_root)
        if cursor_payload is not None and cursor_payload["generation"] != generation:
            raise BacktestRequestError(BACKTEST_ARCHIVE_CURSOR_STALE)
        through_backtest_id = (
            cursor_payload["through"] if cursor_payload is not None else None
        )
        after_backtest_id = (
            cursor_payload["after"] if cursor_payload is not None else None
        )

        valid_summaries: list[dict[str, Any]] = []
        lower_bound: str | None = None
        scan_limit = limit + 1
        discovered_maximum: str | None = None
        while len(valid_summaries) < scan_limit:
            needed = scan_limit - len(valid_summaries)
            candidates, observed_maximum = self._top_archived_profile_names(
                archive_root,
                count=needed,
                through_backtest_id=through_backtest_id,
                after_backtest_id=after_backtest_id,
                below_backtest_id=lower_bound,
            )
            if discovered_maximum is None:
                discovered_maximum = observed_maximum
            if through_backtest_id is None:
                through_backtest_id = observed_maximum
            if not candidates:
                break

            for backtest_id in candidates:
                profile = self.profile_lease.assert_store_path(
                    archive_root / backtest_id
                )
                try:
                    report = self._read_archived_report_at(backtest_id, profile)
                except BacktestRequestError as exc:
                    if exc.code in (BACKTEST_RUN_NOT_FOUND, BACKTEST_RUN_NOT_REPORTABLE):
                        continue
                    raise
                period = report["period"]
                valid_summaries.append({
                    "backtest_id": backtest_id,
                    "status": report["status"],
                    "period": {
                        "start_date": period["start_date"],
                        "end_date": period["end_date"],
                    },
                    "return_pct": report["return_pct"],
                    "finished_at": report["finished_at"],
                    "evidence_label": EVIDENCE_LABEL,
                })
                if len(valid_summaries) >= scan_limit:
                    break

            if len(valid_summaries) >= scan_limit or len(candidates) < needed:
                break
            lower_bound = candidates[-1]

        if self._archive_root_generation(archive_root) != generation:
            raise BacktestRequestError(BACKTEST_ARCHIVE_CURSOR_STALE)

        reports = valid_summaries[:limit]
        has_more = len(valid_summaries) > limit
        next_cursor = None
        if has_more and through_backtest_id is not None and reports:
            next_cursor = self._encode_archived_reports_cursor(
                generation=generation,
                through_backtest_id=through_backtest_id,
                after_backtest_id=reports[-1]["backtest_id"],
                account_id=account_id,
            )
        return {
            "evidence_label": EVIDENCE_LABEL,
            "reports": reports,
            "limit": limit,
            "through_backtest_id": through_backtest_id,
            "has_more": has_more,
            "next_cursor": next_cursor,
        }

    @_main_profile_operation
    def archived_report(self, backtest_id: str) -> dict[str, Any]:
        """Load only an existing terminal report from _archive/<backtest_id>."""
        backtest_id = self._require_run_dir_name(backtest_id)
        archive_root = self._existing_archive_root()
        if archive_root is None:
            raise BacktestRequestError(BACKTEST_RUN_NOT_FOUND)
        profile = self.profile_lease.assert_store_path(archive_root / backtest_id)
        if not profile.is_dir():
            raise BacktestRequestError(BACKTEST_RUN_NOT_FOUND)
        return self._read_archived_report_at(backtest_id, profile)

    # -- retention (C5: keep newest 20 terminal runs, archive older ones) -----

    @_main_profile_operation
    def enforce_retention(self) -> list[str]:
        terminal: list[tuple[str, Path, str]] = []
        for backtest_id, profile in self._scan_profiles():
            entry = self._read_entry(profile)
            if entry is None or entry.get("status") not in TERMINAL_STATES:
                continue
            terminal.append(
                (backtest_id, profile, str(entry.get("created_at") or backtest_id))
            )
        terminal.sort(key=lambda item: item[2])
        if len(terminal) <= MAX_RETAINED_RUNS:
            return []
        excess = terminal[:-MAX_RETAINED_RUNS]
        # Drain each child owner before changing its root name.  The parent
        # family marker prevents an independent child lease from being
        # acquired in the short gap between close and rename.
        for _backtest_id, profile, _created in excess:
            with self.profile_lease.child_profile_operation(profile):
                pass
        archive_root = self.backtest_root / ARCHIVE_DIR_NAME
        archived: list[str] = []
        with self.profile_lease.commit_operation():
            self.profile_lease.assert_store_path(archive_root)
            archive_root.mkdir(parents=True, exist_ok=True)
            self.profile_lease.assert_store_path(archive_root)
            for backtest_id, profile, _created in excess:
                target = archive_root / backtest_id
                self.profile_lease.assert_store_path(profile)
                self.profile_lease.assert_store_path(target)
                if target.exists():
                    raise BacktestRunInternalError(
                        f"archive target already exists for {backtest_id}"
                    )
                profile.rename(target)
                archived.append(backtest_id)
        return archived

    # -- reporting ------------------------------------------------------------

    def _write_reports(
        self,
        profile: Path,
        backtest_id: str,
        entry: Mapping[str, Any],
        *,
        profile_lease: ProfileLease,
    ) -> None:
        reports = profile / REPORTS_DIR
        body = self.build_report_body(entry)
        report_path = reports / f"report-{backtest_id}.json"
        markdown_path = reports / f"report-{backtest_id}.md"
        with profile_lease.commit_operation():
            profile_lease.assert_store_path(reports)
            reports.mkdir(parents=True, exist_ok=True)
            profile_lease.assert_store_path(report_path)
            profile_lease.assert_store_path(markdown_path)
            report_contents = (
                (report_path, json.dumps(body, ensure_ascii=False, indent=2, sort_keys=True)),
                (markdown_path, render_markdown_report(body)),
            )
            for target, content in report_contents:
                temp_path = target.with_name(f"{target.name}.{uuid4().hex}.tmp")
                try:
                    profile_lease.assert_store_path(temp_path)
                    temp_path.write_text(content, encoding="utf-8")
                    profile_lease.assert_store_path(temp_path)
                    for attempt in range(200):
                        try:
                            profile_lease.assert_store_path(target)
                            os.replace(temp_path, target)
                            break
                        except PermissionError:
                            if attempt == 199:
                                raise
                            threading.Event().wait(
                                0.002 if attempt < 100 else 0.01
                            )
                except BaseException:
                    try:
                        profile_lease.assert_store_path(temp_path)
                        temp_path.unlink(missing_ok=True)
                    except OSError:
                        pass
                    raise
        published = RunRegistry(
            profile / REGISTRY_FILE, profile_lease=self.profile_lease
        ).update(backtest_id, report_path=str(report_path))
        self._register_profile_index(
            profile,
            backtest_id,
            published,
            profile_lease=self.profile_lease,
        )

    @staticmethod
    def build_report_body(entry: Mapping[str, Any]) -> dict[str, Any]:
        status = entry.get("status")
        body = {
            "schema_version": REPORT_SCHEMA_VERSION,
            "backtest_id": entry["backtest_id"],
            "request_key": entry.get("request_key"),
            "evidence_label": EVIDENCE_LABEL,
            "status": status,
            "stopped": status == STOPPED,
            "failure_code": entry.get("failure_code"),
            "period": {
                "start_date": entry.get("start_date"),
                "end_date": entry.get("end_date"),
            },
            "initial_cash": entry.get("initial_cash"),
            "final_equity": entry.get("final_equity"),
            "return_pct": entry.get("return_pct"),
            "daily_equity": list(entry.get("daily_equity") or ()),
            "orders": list(entry.get("orders") or ()),
            "fills": list(entry.get("fills") or ()),
            "fees": dict(entry.get("fees") or {}),
            "decisions": list(entry.get("decisions") or ()),
            "provider_id": entry.get("data_binding_id"),
            "data_gap": list(entry.get("data_gap") or ()),
            "coverage": dict(entry.get("coverage") or {}),
            "discarded_after_stop": BacktestRunner._read_int(
                entry.get("discarded_after_stop")
            ),
            "finished_at": entry.get("finished_at"),
        }
        if entry.get("minute_dataset_id") is not None:
            body["minute_dataset_id"] = entry.get("minute_dataset_id")
            body["minute_dataset_digest"] = entry.get("minute_dataset_digest")
        if isinstance(entry.get("minute_replay_input"), Mapping):
            body["minute_replay_input"] = dict(entry["minute_replay_input"])
        if _requested_replay_strategy(entry.get("strategy_config")) == MARKET_PAPER_STRATEGY:
            body["requested_strategy_version"] = MARKET_PAPER_STRATEGY
            if body["daily_equity"] and "valuation" in body["daily_equity"][-1]:
                last = body["daily_equity"][-1]
                body["final_cash"] = last["cash"]
                body["final_position_market_value"] = last["position_market_value"]
                body["final_valuation"] = last["valuation"]
        if "history_source_chain" in entry:
            body["history_source_chain"] = list(entry["history_source_chain"])
        if "research_execution_mode" in entry and "research_execution" not in body["coverage"]:
            body["coverage"]["research_execution"] = {
                "mode": entry["research_execution_mode"],
                "readiness": "NOT_READY", "rounds": [],
                "completed_team_rounds": 0, "model_roles_completed": 0,
                "limitations": [entry["failure_code"]] if entry.get("failure_code") else [],
            }
        return body


def render_markdown_report(body: Mapping[str, Any]) -> str:
    lines = [
        "# 回测报告（受控/回放证据）",
        "",
        "> evidence_label = CONTROLLED/REPLAY —— 本报告全部内容来自受控回放运行，"
        "不得作为自然交易（NATURAL_PAPER）或原生窗口（NATIVE_WINDOW）证据引用。",
        "",
    ]
    if body.get("stopped") is True:
        lines.insert(1, "> **已停止**：本运行经 backtest_stop 正常停止（STOPPED 终态）。")
        lines.insert(2, "")
    period = body.get("period") or {}
    lines.append(f"- backtest_id: {body.get('backtest_id')}")
    if body.get("requested_strategy_version") == MARKET_PAPER_STRATEGY:
        lines.append(f"- requested_strategy_version: {MARKET_PAPER_STRATEGY}")
        lines.append(f"- failure_code: {body.get('failure_code')}")
    lines.append(f"- 区间: {period.get('start_date')} .. {period.get('end_date')}")
    lines.append(f"- 初始资金: {body.get('initial_cash')}  最终净值: {body.get('final_equity')}")
    lines.append(f"- 区间收益: {body.get('return_pct')}")
    valuation = body.get("final_valuation")
    if isinstance(valuation, Mapping):
        lines.append(f"- 期末现金: {body.get('final_cash')}")
        if valuation["status"] == "AVAILABLE":
            lines.append(f"- 期末持仓市值: {body.get('final_position_market_value')}")
        else:
            lines.append(f"- 期末权益与持仓市值: 不可计算 ({valuation['reason_code']})")
        if valuation["knowledge_cutoff"] is not None:
            lines.append(f"- 估值知识截止: {valuation['knowledge_cutoff']}")
    fees = body.get("fees") or {}
    if fees.get("status") == "REPORTED":
        lines.append(f"- 已结算成交费用合计: {fees.get('total')} {fees.get('currency', 'CNY')}")
    else:
        lines.append(f"- 已结算成交费用: 不完整 ({fees.get('reason_code', 'FEE_RECEIPT_UNAVAILABLE')})")
    benchmark = (body.get("coverage") or {}).get("market_benchmark")
    if isinstance(benchmark, Mapping) and benchmark.get("status") == "AVAILABLE":
        lines.append(
            "- 区间基准: 等权持有区间内策略股票的原始收盘价 "
            f"{benchmark.get('return_pct')}% "
            f"({benchmark.get('source_provider_id') or ', '.join(benchmark.get('source_provider_ids', ()))}, "
            f"{benchmark.get('start_date')} .. {benchmark.get('end_date')})"
        )
    else:
        reason = benchmark.get("reason_code") if isinstance(benchmark, Mapping) else None
        lines.append(f"- 区间基准: 不可用 ({reason or 'BENCHMARK_NOT_REPORTED'})")
    lines.append(f"- provider: {body.get('provider_id')}  status: {body.get('status')}")
    for resolution in body.get("history_source_chain", ()):
        chain = resolution.get("source_chain", {})
        attempts = ", ".join(
            f"{item.get('provider_id')}:{item.get('outcome')}"
            f"({item.get('row_count', 0)} rows, {item.get('error_code') or 'OK'})"
            for item in chain.get("attempts", ())
        )
        lines.append(
            f"- 历史来源 {resolution.get('symbol')} / {resolution.get('adjustment')}: {attempts}"
        )
        factor_adjustment = resolution.get("research_adjustment")
        if isinstance(factor_adjustment, Mapping):
            lines.append(
                f"  - 研究复权: {factor_adjustment.get('method')} / "
                f"{len(factor_adjustment.get('dates', ()))} dates；按回放时点可见因子计算"
            )
        if resolution.get("adjustment_error"):
            lines.append(f"  - 研究复权缺失: {resolution['adjustment_error']}")
        for blocked in chain.get("blocked_sources", ()):
            lines.append(f"  - 未就绪备用: {blocked.get('provider_id')} / {blocked.get('code')}")
    minute_dataset_id = body.get("minute_dataset_id")
    minute_receipt = body.get("minute_replay_input")
    if isinstance(minute_dataset_id, str) and isinstance(minute_receipt, Mapping):
        lines.append(
            f"- 本地分钟数据集: {minute_dataset_id} "
            f"(摘要 SHA-256: {body.get('minute_dataset_digest')})"
        )
        for source in minute_receipt.get("inputs") or ():
            if not isinstance(source, Mapping):
                continue
            lines.append(
                "  - 来源: "
                f"{source.get('source_id')} / {source.get('symbol')} / "
                f"{source.get('trade_date')} / SHA-256 {source.get('source_file_sha256')}"
            )
        lines.append(
            "  - 权限与可用时间: UNKNOWN；paper_data_eligible=false"
        )
    research = body.get("coverage", {}).get("research_execution")
    if isinstance(research, Mapping):
        mode = research.get("mode")
        lines.append(
            "- 研究执行路径: " + ("原五角色团队" if mode == "FIVE_ROLE_TEAM" else "兼容单客户端")
            + f"；就绪状态: {research.get('readiness')}"
        )
        lines.append(
            f"- 实际完成模型角色记录: {research.get('model_roles_completed', 0)}；"
            f"完整五角色轮次: {research.get('completed_team_rounds', 0)}"
        )
        for item in research.get("rounds", ()):
            lines.append(
                f"  - 回放时点 {item.get('replay_at')}：{item.get('status')}；"
                f"团队记录 {item.get('team_run_id') or '未产生'}；{item.get('reason_code') or item.get('run_status')}"
            )
            for role in item.get("roles", ()):
                lines.append(
                    f"    - {role.get('role_id')}：{role.get('status')}；模型 {role.get('model_version')}"
                )
        if research.get("limitations"):
            lines.append("- 研究缺失: " + "; ".join(research["limitations"]))
    lines.append(f"- 决策数: {len(body.get('decisions') or ())}  成交数: {len(body.get('fills') or ())}")
    lines.append(f"- data_gap 条目: {len(body.get('data_gap') or ())}")
    lines.append(f"- failure_code: {body.get('failure_code')}")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# assembly: the real Paper chain through create_paper_application (B4 outcome:
# ledger_clock = replay clock; history adapter via the provider_factories seam)
# ---------------------------------------------------------------------------


def _strategy_configuration_report(
    strategy_config: Mapping[str, Any], *, spec: Any,
) -> dict[str, Any] | None:
    if not strategy_config:
        return None
    parameters = strategy_config["parameters"]
    from aq_next.execution.lot_rules import board_lot_for

    max_position_shares = {
        rule.instrument_id: rule.max_position for rule in spec.policy.rules
    }
    max_position_lots_by_instrument = {
        rule.instrument_id: rule.max_position // board_lot_for(rule.instrument_id).min_quantity
        for rule in spec.policy.rules
    }
    distinct_lot_limits = set(max_position_lots_by_instrument.values())
    effective_max_position_lots = (
        parameters.get("max_position_lots")
        if "max_position_lots" in parameters
        else next(iter(distinct_lot_limits)) if len(distinct_lot_limits) == 1 else None
    )
    effective = {
        "max_position_lots": effective_max_position_lots,
        "max_position_lots_by_instrument": max_position_lots_by_instrument,
        "max_position_shares_by_instrument": max_position_shares,
        "max_cash_fraction": str(spec.policy.max_cash_fraction),
        "minimum_listing_calendar_months": (
            spec.policy.effective_minimum_listing_calendar_months
        ),
        "exclude_symbols": list(spec.exclude_symbols),
        "research_universe_max": spec.research_universe_max,
        "research_interval_minutes": spec.research_interval_minutes,
        "market_observation_interval_seconds": spec.market_observation_interval_seconds,
    }
    return {
        "schema": STRATEGY_CONFIG_REPORT_SCHEMA,
        "source": strategy_config["source"],
        "preset_id": strategy_config["preset_id"],
        "preset_version": strategy_config["preset_version"],
        "preset_digest": strategy_config["preset_digest"],
        "configuration_digest": strategy_config["configuration_digest"],
        "parent_preset_digest": strategy_config["parent_preset_digest"],
        "changes": dict(strategy_config["changes"]),
        "field_diff": dict(strategy_config["field_diff"]),
        "candidate": dict(strategy_config),
        "strategy_config_digest": _strategy_config_digest(strategy_config),
        "requested_parameters": dict(parameters),
        "effective_parameters": effective,
        "application": {
            "candidate_only": True,
            "activated": False,
            "execution_authority": False,
            "applied_fields": [
                field for field in (
                    "max_position_lots", "max_cash_fraction",
                    "minimum_listing_calendar_months", "exclude_symbols",
                    "research_universe_max",
                ) if field in parameters
            ],
            "preset_defaults_used": [
                field for field in (
                    "max_position_lots", "max_cash_fraction",
                    "minimum_listing_calendar_months", "exclude_symbols",
                    "research_universe_max",
                ) if field not in parameters
            ],
            "cadence_fields": {
                "research_interval_minutes": "BOUND_TO_PAPER_APPLICATION_SPEC_NOT_EXERCISED_BY_DAILY_REPLAY",
                "market_observation_interval_seconds": "BOUND_TO_PAPER_APPLICATION_SPEC_NOT_EXERCISED_BY_DAILY_REPLAY",
            },
        },
    }


@dataclass(frozen=True)
class _ReplayTeamMarketContext:
    market_type: type
    profile: Path
    lease: ProfileLease
    snapshot_store: Any
    provider: ReplayCacheMarketProvider
    clock: ReplayBacktestClock
    symbols: tuple[str, ...]
    trading_days: tuple[str, ...]
    minute_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None
    minute_input_json: str | None
    history_date_range: tuple[str, str] | None
    adjustment_cache: Any
    financial_provider: Any


_REPLAY_TEAM_MARKET_CONTEXTS: WeakKeyDictionary = WeakKeyDictionary()
_REPLAY_TEAM_MARKET_LOCK = threading.RLock()


def replay_team_source_contract_ids(
    market_data: Any, *, profile_dir: Path, profile_lease: ProfileLease,
) -> tuple[str, ...]:
    """Describe the original frozen source for this issued run context.

    This identity check enables the original configuration writer to record
    an empty daily-only minute selection or the actual local minute contract.
    It issues no source permission, model-input right or execution capability.
    Only this module's assembly can bind the exact local market instance;
    caller-supplied attributes, parent profiles and replacement providers fail.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.execution.paper_default_policy import CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID

    try:
        with _REPLAY_TEAM_MARKET_LOCK:
            context = _REPLAY_TEAM_MARKET_CONTEXTS.get(market_data)
        if type(context) is not _ReplayTeamMarketContext or type(profile_lease) is not ProfileLease:
            raise ValueError
        profile_lease.assert_owner()
        profile = Path(profile_dir).resolve(strict=True)
        provider = context.provider
        if (type(market_data) is not context.market_type
                or profile_lease is not context.lease
                or profile != context.profile or profile != profile_lease.profile_root.resolve()
                or type(context.snapshot_store) is not SnapshotStore
                or context.snapshot_store._profile_lease is not profile_lease
                or context.snapshot_store._import_dir.resolve() != profile / "imports"
                or type(provider) is not ReplayCacheMarketProvider
                or market_data.provider is not provider
                or type(context.clock) is not ReplayBacktestClock
                or context.clock.state in TERMINAL_STATES
                or market_data._clock is not context.clock or provider._clock is not context.clock
                or provider._profile_lease is not profile_lease
                or type(provider._cache) is not BacktestHistoryCache
                or provider._cache.profile_lease is not profile_lease
                or provider._cache.path.resolve() != profile / "history-cache.sqlite3"
                or provider._cache.read_only is not True
                or tuple(provider._symbols) != context.symbols
                or provider._minute_replay_input is not context.minute_input
                or provider._history_date_range != context.history_date_range
                or provider._adjustment_factor_cache is not context.adjustment_cache
                or market_data._financials_provider is not context.financial_provider):
            raise ValueError
        profile_lease.assert_store_path(provider._cache.path)
        if context.adjustment_cache is not None:
            factors = context.adjustment_cache
            if (type(factors) is not BacktestHistoryCache or factors.profile_lease is not profile_lease
                    or factors.read_only is not True
                    or factors.path.resolve() != profile / "source-cache" / "TUSHARE" / "history-cache.sqlite3"):
                raise ValueError
            profile_lease.assert_store_path(factors.path)
        runtime = getattr(market_data, "_runtime", None)
        if runtime is not None and runtime._snapshot_store is not context.snapshot_store:
            raise ValueError
        if context.minute_input is None:
            return ()
        minute = context.minute_input
        if type(minute) not in {ConfiguredMinuteReplayInput, ConfiguredMinuteReplayDataset}:
            raise ValueError
        minute.validate_run_scope(
            symbols=context.symbols,
            trading_days=tuple(date.fromisoformat(day) for day in context.trading_days),
        )
        if json.dumps(minute.receipt(), sort_keys=True, allow_nan=False) != context.minute_input_json:
            raise ValueError
        return (CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID,)
    except Exception:
        raise BacktestRequestError("BACKTEST_TEAM_REPLAY_SOURCE_BINDING_INVALID") from None


def _validate_backtest_team_factories(configuration_factory, resources_factory) -> None:
    if configuration_factory is None and resources_factory is None:
        return
    if not callable(configuration_factory) or not callable(resources_factory):
        raise BacktestRequestError("BACKTEST_TEAM_FACTORIES_REQUIRED")


def _validate_backtest_model_source(profile, lease, *, team_enabled: bool) -> None:
    if profile is None and lease is None:
        return
    if not team_enabled or profile is None or type(lease) is not ProfileLease:
        raise BacktestRequestError("BACKTEST_TEAM_MODEL_SOURCE_INVALID")
    try:
        lease.assert_owner()
        if Path(profile).resolve() != lease.profile_root.resolve():
            raise ValueError
    except Exception:
        raise BacktestRequestError("BACKTEST_TEAM_MODEL_SOURCE_INVALID") from None


def _backtest_resource_closer(closer):
    lock = threading.RLock()
    closed = False

    def close():
        nonlocal closed
        with lock:
            if not closed:
                closer()
                closed = True

    return close


def _assemble_backtest_application(
    *,
    profile: Path,
    lease: ProfileLease,
    entry: Mapping[str, Any],
    symbols: tuple[str, ...],
    days: tuple[str, ...],
    replay_clock: ReplayBacktestClock,
    provider_factory: Callable[[], Any],
    budget_client_factory: Callable[[Path, Mapping[str, Any]], Any] | None,
    minute_replay_input: ConfiguredMinuteReplayInput | ConfiguredMinuteReplayDataset | None = None,
    research_team_configuration_factory: Callable[..., Mapping[str, Any]] | None = None,
    research_team_resources_factory: Callable[..., Any] | None = None,
    model_source_profile: Path | None = None,
    model_source_lease: ProfileLease | None = None,
    market_paper_source=None,
) -> tuple[Any, dict[str, Any]]:
    """Assemble the production PaperApplication over the backtest profile.

    Everything durable (ledger, coordinator, scheduler, session, jobs,
    research runner) is the real production chain.  The replay clock enters
    as the ledger clock binding (the B4 outcome) and the history adapter
    factory enters through the ObservedPaperMarketData provider_factories
    seam, whose probe() genuinely consumes it.  This function is
    backtest-specific glue; it introduces no parallel execution machinery.
    """
    _validate_backtest_team_factories(
        research_team_configuration_factory, research_team_resources_factory,
    )
    _validate_backtest_model_source(
        model_source_profile, model_source_lease,
        team_enabled=research_team_configuration_factory is not None,
    )
    from aq_next.data.paper_market_data import (
        ObservedPaperMarketData,
        PaperMarketDataError,
    )
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.execution.fee_schedule import (
        CN_A_SHARE_PAPER_FEE_SCHEDULE,
        build_fee_profile,
    )
    from aq_next.execution.finite_policy import SimulationRule
    from aq_next.execution.paper_default_policy import (
        CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID,
        PAPER_SIMULATED_COMMIT_DEADLINE,
        PaperDefaultPolicy,
        paper_default_policy_from_config,
    )
    from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT, board_lot_for
    from aq_next.persistence.ledger import (
        LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
        ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        PAPER_MINUTE_PARTICIPATION,
        PAPER_PARTIAL_FILL,
        PAPER_SIMULATED_BAR_VOLUME_BUDGET,
        PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    )
    from aq_next.paper_application import (
        PaperApplicationSpec,
        create_paper_application,
    )
    from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
    from aq_next.paper_scheduler import ScheduleManifest

    class BacktestObservedMarketData(ObservedPaperMarketData):
        """Backtest-profile market capability over the replay adapter.

        ENGINEERING_DECISION (B5): the only difference from the product class
        is the probe path -- this milestone replays DAILY history, so the
        intraday non-emptiness requirement of the natural _fetch probe cannot
        be met by the plain replay adapter.  The snapshot/fill data path,
        cutoff validation and clock handling are inherited unchanged.

        A1FIX4: the replay adapter itself may carry an explicitly declared
        synthetic minute-event fixture (instance-level fetch_intraday bound
        through the make_replay_adapter_factory seam; every row it serves
        is labelled SYNTHETIC_MINUTE_FIXTURE and never claims to be an
        observed market minute).  When the adapter refuses intraday -- the
        default honest replay shape -- the probe proceeds with daily history
        only and the fill path keeps refusing (no minute rows are ever
        fabricated as observed).
        """

        def _fetch(self, provider, *, now, symbols=None):
            request_symbols = self._request_symbols(symbols)
            begin = (now.date() - timedelta(days=180)).isoformat()
            daily_end = _fmd.latest_available_trade_date(now).isoformat()
            raw = provider.fetch_daily(
                request_symbols, begin=begin, end=daily_end, adjusted=False
            )
            adjusted = provider.fetch_daily(
                request_symbols, begin=begin, end=daily_end, adjusted=True
            )
            if not raw or not adjusted:
                raise PaperMarketDataError("PAPER_MARKET_DATA_EMPTY")
            try:
                intraday = tuple(
                    provider.fetch_intraday(request_symbols, minutes=1)
                )
            except (_fmd.FreeMarketDataError, PaperMarketDataError):
                # The replay adapter refuses intraday honestly (no fixture
                # bound).  Only that refusal degrades to "no minute rows";
                # anything else propagates.
                intraday = ()
            return tuple(raw), tuple(adjusted), intraday
        def simulation_closeout_contract(self, policy_id=PAPER_SIMULATED_COMMIT_DEADLINE):
            """A1FIX5: the replay adapter IS this run's minute-event source.

            The product gate attests only the installed vendor minute
            adapters; the replay adapter cannot pass an isinstance check
            against them by construction.  The contract itself is identical
            and the rows the fixture serves are minute-aligned and
            volume-qualified by construction, graded SYNTHETIC_MINUTE_FIXTURE
            (controlled/replay evidence, never an observed-market claim).
            """
            if policy_id not in {
                LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
                PAPER_SIMULATED_COMMIT_DEADLINE,
            }:
                return None
            contract = {
                "policy_id": policy_id,
                "execution_mode": "PAPER_SIMULATION",
                "reference_interval_seconds": 60,
                "timestamp_alignment": "MINUTE",
            }
            if policy_id == PAPER_SIMULATED_COMMIT_DEADLINE:
                contract["capacity_policy_id"] = PAPER_SIMULATED_BAR_VOLUME_BUDGET
            return contract

    registry_calls: dict[str, Any] = {
        "clock": replay_clock,
        "provider_factory": provider_factory,
        "provider_factory_called": False,
    }

    def counting_factory():
        registry_calls["provider_factory_called"] = True
        return provider_factory()

    first_day = days[0] if isinstance(days[0], date) else date.fromisoformat(days[0])
    last_day = days[-1] if isinstance(days[-1], date) else date.fromisoformat(days[-1])
    day_texts = tuple(
        day.isoformat() if isinstance(day, date) else str(day) for day in days
    )
    known_at = datetime.combine(
        first_day - timedelta(days=3), time(17, 0), SHANGHAI
    ).isoformat()
    # PaperDefaultPolicy requires every certified fee-schedule version, both
    # sides (paper_default_policy.py ctor contract): a trade is charged from
    # the version in force on its own trade date, and binding only the newest
    # would make edits to a historical version invisible to the digest.  The
    # risk envelope matches the synthetic path it replaces: the replay's per
    # BUY cash cap is the account's initial cash (the fail-closed default of
    # "0.00" is refused by the product policy validator, so an explicit
    # fraction is required by the policy contract).
    fee_profiles = tuple(
        build_fee_profile(side, version, known_at)
        for version in CN_A_SHARE_PAPER_FEE_SCHEDULE
        for side in ("BUY", "SELL")
    )
    strategy_config = _normalize_strategy_config(entry.get("strategy_config"))
    strategy_parameters = strategy_config.get("parameters", {})
    max_position_lots = (
        strategy_parameters.get("max_position_lots", 1)
        if strategy_config else None
    )
    max_cash_fraction = (
        strategy_parameters.get("max_cash_fraction", "0.20")
        if strategy_config else "0.30"
    )
    minimum_listing_calendar_months = (
        strategy_parameters.get("minimum_listing_calendar_months", 12)
        if strategy_config else 12
    )
    instrument_ids = tuple(
        _fmd._instrument_id(_fmd._plain_symbol(symbol)) for symbol in symbols
    )
    rules = tuple(
        SimulationRule(
            instrument_id, "0.01", "10000000.00", 100, 1000000,
            (
                board_lot_for(instrument_id).min_quantity * max_position_lots
                if max_position_lots is not None else 1000000
            ),
        )
        for instrument_id in instrument_ids
    )
    if minute_replay_input is not None:
        if type(minute_replay_input) not in {
            ConfiguredMinuteReplayInput, ConfiguredMinuteReplayDataset,
        }:
            raise BacktestRunInternalError("MINUTE_REPLAY_INPUT_INVALID")
        # The explicit local fixture opts into the original Ledger's existing
        # partial-fill consumer. Its 10% participation is a simulation rule,
        # not authenticated source or queue-capacity evidence.
        policy = paper_default_policy_from_config(
            policy_id="backtest-policy@1",
            known_at=known_at,
            instruments=instrument_ids,
            lower="0.01",
            upper="10000000.00",
            max_position_lots=(max_position_lots if max_position_lots is not None else 2),
            max_cash_fraction=max_cash_fraction,
            minimum_listing_calendar_months=minimum_listing_calendar_months,
            simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
            max_order_quantity=1_000_000,
            partial_fill_policy_id=PAPER_PARTIAL_FILL,
            capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
            participation_rate="0.10",
            fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
            configured_minute_replay_provider_contract_id=(
                CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
            ),
        )
    else:
        policy = PaperDefaultPolicy(
            "backtest-policy@1",
            fee_profiles,
            rules,
            known_at,
            # Keep the existing replay closeout contract for runs without an
            # explicitly declared local minute input.
            max_cash_fraction=max_cash_fraction,
            minimum_listing_calendar_months=minimum_listing_calendar_months,
            simulation_closeout_policy_id=PAPER_SIMULATED_COMMIT_DEADLINE,
        )
    calendar_id = "backtest-replay-calendar@1"
    # A1FIX4: the single daily run sits at 09:31, inside the AM session
    # segment.  The coordinator's intraday window check refuses an intent
    # whose expiry (the schedule freeze time) lies beyond the session segment
    # the acceptance reading falls in, so the replay declares its freeze at
    # the AM close: the intent window (accept .. freeze) then matches the
    # product contract exactly, and same-day event resolution stays inside
    # the window the ledger validates.
    # A1FIX5 (ENGINEERING_DECISION, USER_CONFIRMED 2026-10-02): window_end
    # moves to the AM close as well.  The scheduler caps every task deadline
    # by the manifest window_end/freeze_time, so with the old 15:00 window a
    # task accepted at 09:31 could only freeze at 11:30 and never observe a
    # fill inside the SAME morning window that remains open (resolve_order
    # needs accepted_at < event_time < freeze_at).  With window 09:31..11:30
    # and freeze 11:30, an accepted order's event window spans the rest of
    # the morning; the day driver re-anchors the afternoon before pumping.
    manifest = ScheduleManifest(
        "backtest-schedule@1",
        1,
        calendar_id,
        day_texts,
        ("09:31:00",),
        "09:31:00",
        "11:30:00",
        "11:30:00",
        max_lateness_seconds=3600,
        max_clock_uncertainty_seconds=60,
    )
    snapshot_store = SnapshotStore(profile / "imports", profile_lease=lease)
    class _HonestMissingFinancials:
        """Replay milestone (D-q1, daily-only): financial research input is
        honestly missing.  Raises the allowed FINANCIALS_MISSING code without
        any network access and without fabricating any values."""

        def fetch(self, symbols, **_kwargs):
            from aq_next.data.observed_financials import FinancialDataError
            raise FinancialDataError("FINANCIALS_MISSING")

    # Inject the replay's explicit financial-data gap before probing.  Probe
    # must not even construct the current Eastmoney provider with a logical
    # replay clock; a later snapshot will retain the gap as FINANCIALS_MISSING.
    market = BacktestObservedMarketData(
        symbols,
        replay_clock,
        financials_provider=_HonestMissingFinancials(),
        provider_factories=(counting_factory,),
    )
    if not market.probe():
        raise BacktestRunInternalError(
            "PAPER_DATA_NOT_READY: backtest history adapter probe failed: "
            + str(market.last_error)
        )
    research_clock = lambda: replay_clock.replay_now()  # noqa: E731

    # -- A1FIX4: the real PAPER_DEFAULT product lifecycle -------------------
    # create_paper_application is the SYNTHETIC-genesis entry: its own
    # _validate_runtime_state refuses any non-SYNTHETIC origin, so a
    # PaperDefaultPolicy spec could never open through it (the two halves of
    # that entry point are mutually exclusive by product design).  The
    # product's real PAPER_DEFAULT path is the bootstrap onboarding chain --
    # initialize_account -> configure_account -> assemble_account ->
    # open_assembled_paper_application -> bind_execution_policy -- each step
    # reusing its existing guarded, idempotent product writer.  The backtest
    # profile is a fresh per-run directory (C4), so the whole chain runs
    # inside it; nothing in data/profile is touched.
    from aq_next.paper_account import initialize_account
    from aq_next.paper_account_assembly import (
        assemble_account_siblings,
        PaperAccountAssemblyError,
    )
    from aq_next.paper_account_config import (
        PaperAccountConfigError,
        expected_binding_digests,
        save_account_configuration,
    )
    from aq_next.paper_application import (
        PaperApplicationSpec,
        open_assembled_paper_application,
    )
    from aq_next.paper_profile import (
        calendar_binding_digest,
        policy_binding_digest,
        profile_binding,
    )

    try:
        genesis = initialize_account(
            profile,
            lease,
            command_key="backtest:init-account@1",
            initial_cash=entry["initial_cash"],
            precommit_guard=lambda: None,
        )
    except Exception as exc:
        raise BacktestRunInternalError(
            f"backtest account genesis failed: {getattr(exc, 'code', type(exc).__name__)}"
        ) from exc
    # The product genesis issues the account identity; the spec, the
    # configuration body and the assembly receipt must all carry exactly it.
    account_id = str(genesis["account_id"])
    with _REPLAY_TEAM_MARKET_LOCK:
        _REPLAY_TEAM_MARKET_CONTEXTS[market] = _ReplayTeamMarketContext(
            type(market), profile.resolve(), lease, snapshot_store, market.provider,
            replay_clock, tuple(symbols), day_texts, minute_replay_input,
            (json.dumps(minute_replay_input.receipt(), sort_keys=True, allow_nan=False)
             if minute_replay_input is not None else None),
            market.provider._history_date_range, market.provider._adjustment_factor_cache,
            market._financials_provider,
        )

    team_mode = research_team_configuration_factory is not None
    budget_client = None
    team_resources = None
    team_options: dict[str, Any] = {}
    team_closers: tuple[Callable[[], Any], ...] = ()
    # The configured team gets this run's generated account and original MODEL
    # grant identity. These names describe the binding; only the original
    # resource owner can issue the actual grant and role capabilities.
    if team_mode:
        model_grant_id = "paper-model-grant-" + hashlib.sha256(
            account_id.encode("utf-8")
        ).hexdigest()[:24]
        model_account_id = account_id
    else:
        if budget_client_factory is None:
            raise BacktestRunInternalError("BACKTEST_MODEL_CLIENT_FACTORY_REQUIRED")
        model_grant_id = "backtest-model@1"
        model_account_id = "backtest-model-account"
        budget_client = budget_client_factory(profile, {
            "grant_id": model_grant_id,
            "grant_version": 1,
            "account_id": model_account_id,
            "model_name": "backtest-model",
            "provider_id": "BACKTEST_REPLAY_STUB",
            "exhausted": False,
        })

    # The configuration payload binds exactly the policy/calendar this run
    # assembled; the digests are computed from those very objects through the
    # product's single digest definition, so the write-path validator sees a
    # self-consistent configuration.  model_* identities describe this run's
    # budget stub binding (a controlled replay, never a natural model claim).
    strategy_version = _requested_replay_strategy(strategy_config)
    if (strategy_version == MARKET_PAPER_STRATEGY) != (market_paper_source is not None):
        raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED)
    configuration = {
        "strategy_version": strategy_version,
        "policy_id": policy.policy_id,
        "calendar_id": calendar_id,
        "schedule_id": manifest.schedule_id,
        "schedule_version": manifest.version,
        "schedule": manifest.body(),
        "symbols": list(symbols),
        "model_grant_id": model_grant_id,
        "model_grant_version": 1,
        "model_account_id": model_account_id,
        "data_binding_id": entry["data_binding_id"],
        "clock_binding_id": "system-clock",
    }
    configuration["policy_digest"], configuration["calendar_digest"] = (
        expected_binding_digests(
            policy_id=policy.policy_id,
            symbols=list(symbols),
            calendar_id=calendar_id,
            trading_days=day_texts,
        )
    )
    team_context = {
        "profile_dir": profile, "profile_lease": lease,
        "backtest_id": entry.get("backtest_id"), "account_id": account_id,
        "replay_clock": replay_clock, "snapshot_store": snapshot_store,
        "market_data": market,
        "strategy_config": json.loads(json.dumps(strategy_config)),
    }
    if team_mode:
        BacktestRunner._require_run_dir_name(team_context["backtest_id"])
        supplied = research_team_configuration_factory(
            **team_context, base_configuration=json.loads(json.dumps(configuration)),
        )
        required = {
            "research_team_role_spec_version", "team_role_routes",
            "minute_bar_source_provider_contract_ids", "model_name", "model_provider_id",
        }
        if not isinstance(supplied, Mapping) or set(supplied) != required:
            raise BacktestRequestError("BACKTEST_TEAM_CONFIGURATION_INVALID")
        # The host contributes original public role routes only. It cannot
        # replace this run's strategy, risk, account, calendar or grant scope.
        try:
            configuration.update(json.loads(json.dumps(dict(supplied), allow_nan=False)))
        except (TypeError, ValueError):
            raise BacktestRequestError("BACKTEST_TEAM_CONFIGURATION_INVALID") from None
    else:
        try:
            configuration["model_name"] = str(budget_client._model)
            configuration["model_provider_id"] = str(budget_client._evidence.provider_id)
        except AttributeError as exc:
            raise BacktestRunInternalError("BACKTEST_MODEL_CLIENT_BINDING_INVALID") from exc
    model_name = configuration["model_name"]
    model_provider_id = configuration["model_provider_id"]
    model_source_options = {}
    if team_mode:
        model_source_options["replay_market_data"] = market
    if team_mode and model_source_profile is not None:
        model_source_options.update({
            "model_source_profile": model_source_profile,
            "model_source_lease": model_source_lease,
        })
    try:
        saved_configuration = save_account_configuration(
            profile, profile_lease=lease,
            command_key="backtest:configure-account@1",
            configuration=configuration,
            **model_source_options,
        )
    except Exception as exc:
        if team_mode:
            raise BacktestRequestError(
                getattr(exc, "code", "BACKTEST_TEAM_CONFIGURATION_NOT_READY"),
            ) from exc
        raise BacktestRunInternalError(
            f"backtest account configuration failed: {getattr(exc, 'code', type(exc).__name__)}"
        ) from exc
    try:
        assemble_account_siblings(
            profile, lease, command_key="backtest:assemble-account@1"
        )
    except PaperAccountAssemblyError as exc:
        raise BacktestRunInternalError(f"backtest sibling assembly failed: {exc.code}") from exc
    except Exception as exc:
        raise BacktestRunInternalError(
            f"backtest sibling assembly failed: {type(exc).__name__}"
        ) from exc

    spec_configuration = {
        "exclude_symbols": tuple(strategy_parameters.get("exclude_symbols", ())),
        "research_universe_max": strategy_parameters.get("research_universe_max", 8),
        "research_interval_minutes": strategy_parameters.get("research_interval_minutes"),
        "market_observation_interval_seconds": strategy_parameters.get(
            "market_observation_interval_seconds"
        ),
    }
    if team_mode:
        spec_configuration.update({
            "account_configuration_schema": saved_configuration["schema"],
            "account_configuration_digest": saved_configuration["digest"],
        })
    fill_ready = not team_mode or minute_replay_input is not None
    spec = PaperApplicationSpec(
        mode="PAPER",
        account_id=account_id,
        initial_cash=entry["initial_cash"],
        strategy_version=strategy_version,
        policy=policy,
        calendar_id=calendar_id,
        calendar_days=day_texts,
        schedule=manifest,
        symbols=symbols,
        model_grant_id=model_grant_id,
        model_grant_version=1,
        model_account_id=model_account_id,
        # A1CLOSE: derived from the produced client (see factory call site).
        model_name=model_name,
        model_provider_id=model_provider_id,
        data_binding_id=entry["data_binding_id"],
        clock_binding_id=REPLAY_BACKTEST_CLOCK,
        real_data_ready=True,
        trusted_clock_ready=True,
        model_ready=True,
        paper_fill_ready=fill_ready,
        **spec_configuration,
    )

    if team_mode:
        from aq_next.research.replay_team import ReplayTeamResources

        team_resources = research_team_resources_factory(
            **team_context, configuration=saved_configuration,
        )
        if type(team_resources) is not ReplayTeamResources:
            raise BacktestRequestError("BACKTEST_TEAM_RESOURCES_INVALID")
        budget_client = team_resources.budget_client
        team_closers = tuple(
            _backtest_resource_closer(closer) for closer in reversed(team_resources.resource_closers)
        )
        team_options = {
            "team_runner_factory": team_resources.team_runner_factory,
            "team_record_store": team_resources.team_record_store,
            "research_team_readiness": team_resources.research_team_readiness,
            "resource_closers": team_closers,
        }

    snapshot_resolver = market.snapshot
    market_paper_valuation = None
    if market_paper_source is not None:
        market_paper_valuation = {}
        from aq_next.paper_replay_qualification import HistoricalReplaySelection
        from aq_next.persistence.ledger import ClockReading

        source_application = market_paper_source
        source_lease = source_application._profile_lease
        resources = source_application._runtime_qualification_resources
        source_owner = getattr(resources.snapshot_resolver, "__self__", None)
        if type(source_owner) is not ObservedPaperMarketData:
            raise BacktestRequestError(BACKTEST_MARKET_PAPER_PIT_SOURCE_NOT_QUALIFIED)
        retained = BacktestHistoryCache(
            source_lease.profile_root / "data" / "backtest" / "source-cache"
            / entry["data_binding_id"] / "history-cache.sqlite3",
            profile_lease=source_lease, provider_id=entry["data_binding_id"], read_only=True,
        )
        receipt_reader = BacktestHistoryProvider(retained, source=entry["data_binding_id"])
        team_options["resource_closers"] = (*team_options["resource_closers"], retained.close)

        def snapshot_resolver(task):
            cutoff = datetime.fromisoformat(task.scheduled_for).astimezone(SHANGHAI)
            selection = HistoricalReplaySelection.build(
                target_date=cutoff.date().isoformat(), market_as_of=cutoff,
                knowledge_cutoff=cutoff, symbols=tuple(symbols),
            )

            def actual_reading(_stage):
                now = datetime.now(timezone.utc)
                return ClockReading(now, now, "REPLAY_LOCAL_RETRIEVAL_WALL")

            snapshot, lineage = source_owner.resolve_historical_snapshot(
                selection, task_id=task.task_key, attempt_id=entry["backtest_id"],
                resources=resources, application=source_application, profile_lease=source_lease,
                execution_policy=source_application.spec.policy, _wall_reading_sampler=actual_reading,
            )
            try:
                imported = _import_market_paper_replay_snapshot(
                    app._runtime, replay_clock, receipt_reader, snapshot, lineage, selection,
                    source_application=source_application,
                )
                market_paper_valuation["snapshot"] = imported
                return imported
            finally:
                source_owner.revoke_historical_snapshot_lineage(lineage)

    # open_assembled_paper_application never initializes a ledger: it reopens
    # the PAPER_DEFAULT account the chain above created (its own docstring
    # contract) and validates every binding against it.
    try:
        if team_mode:
            replay_team_source_contract_ids(market, profile_dir=profile, profile_lease=lease)
        app = open_assembled_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=spec,
            snapshot_store=snapshot_store,
            budget_client=budget_client,
            ledger_clock=replay_clock,
            research_clock=research_clock,
            snapshot_resolver=market.snapshot,
            price_resolver=market.price_for,
            event_resolver=market,
            # Reuse the original whole-account RAW mark resolver. Missing
            # minute data remains an explicit valuation refusal; daily closes
            # must never be substituted for fresh intraday portfolio marks.
            valuation_resolver=market.valuation_marks if team_mode else None,
            readiness_capability=PaperRuntimeReadinessCapability(
                model_ready=True,
                data_ready=True,
                trusted_clock_ready=True,
                model_evidence=REPLAY_BACKTEST_CLOCK,
                    data_evidence=(
                        "CONFIGURED_LOCAL_MINUTE_REPLAY:" + market.provider_id
                        if minute_replay_input is not None
                        else ("FROZEN_HISTORICAL_DAILY_CACHE:" if team_mode
                              else "OBSERVED_FREE_DAILY_AND_INTRADAY:") + market.provider_id
                    ),
                clock_evidence=REPLAY_BACKTEST_CLOCK,
                paper_fill_ready=fill_ready,
                    fill_evidence=(
                        "PAPER_SIMULATION_FROM_CONFIGURED_LOCAL_MINUTE_REPLAY"
                        if minute_replay_input is not None
                        else ("NO_MINUTE_SOURCE" if team_mode
                              else "PAPER_SIMULATION_FROM_OBSERVED_INTRADAY_QUOTE")
                    ),
            ),
            **team_options,
        )
    except Exception as exc:
        if team_resources is not None:
            for closer in team_closers:
                try:
                    closer()
                except Exception:
                    pass
        if team_mode:
            raise BacktestRequestError(
                getattr(exc, "code", "BACKTEST_TEAM_APPLICATION_NOT_READY"),
            ) from exc
        raise BacktestRunInternalError(
            f"backtest paper host open failed: {getattr(exc, 'code', type(exc).__name__)}"
        ) from exc

    if minute_replay_input is not None:
        try:
            market.bind_configured_minute_replay_partial_source(
                provider=market.provider,
                dataset=minute_replay_input,
                profile_lease=lease,
                replay_clock=replay_clock,
                account_id=account_id,
                symbols=tuple(symbols),
                trading_days=tuple(day_texts),
            )
        except Exception as exc:
            try:
                app.close()
            except Exception:
                pass
            raise BacktestRunInternalError(
                "configured minute replay partial binding failed: "
                + str(getattr(exc, "code", type(exc).__name__))
            ) from exc

    if market_paper_source is not None:
        app._scheduler._runner._snapshot_resolver = snapshot_resolver

    # A fresh open never binds the execution policy; bind the one this spec
    # carries so the coordinator can accept intents (product Start sequence:
    # open -> bind -> resume).
    try:
        app.bind_execution_policy(command_key="backtest:bind-execution-policy@1")
    except Exception as exc:
        try:
            app.close()
        except Exception:
            pass
        raise BacktestRunInternalError(
            f"backtest execution policy bind failed: {getattr(exc, 'code', type(exc).__name__)}"
        ) from exc

    manifest_body = {
        "schema": "AQN-PAPER-PROFILE/1",
        "profile_id": "backtest-profile@1",
        "profile_binding": profile_binding(profile),
        "account_id": account_id,
        "initial_cash": entry["initial_cash"],
        "strategy_version": spec.strategy_version,
        "policy_id": policy.policy_id,
        "policy_digest": policy_binding_digest(policy.manifest()),
        "calendar_digest": calendar_binding_digest(calendar_id, day_texts),
        "schedule": {
            "schema": manifest.schema,
            "schedule_id": manifest.schedule_id,
            "version": manifest.version,
            "calendar_id": manifest.calendar_id,
            "trading_days": list(manifest.trading_days),
            "run_times": list(manifest.run_times),
            "window_start": manifest.window_start,
            "window_end": manifest.window_end,
            "freeze_time": manifest.freeze_time,
            "max_lateness_seconds": manifest.max_lateness_seconds,
            "max_clock_uncertainty_seconds": manifest.max_clock_uncertainty_seconds,
            "timezone": manifest.timezone,
        },
        "symbols": list(symbols),
        "model_grant_id": spec.model_grant_id,
        "model_grant_version": spec.model_grant_version,
        "model_account_id": spec.model_account_id,
        "model_name": spec.model_name,
        "model_provider_id": spec.model_provider_id,
        "data_binding_id": spec.data_binding_id,
        "clock_binding_id": spec.clock_binding_id,
    }
    manifest_path = profile / "paper-profile.json"
    try:
        with lease.commit_operation():
            lease.assert_store_path(manifest_path)
            manifest_path.write_text(
                json.dumps(manifest_body, ensure_ascii=True, sort_keys=True,
                           separators=(",", ":")),
                encoding="utf-8",
            )
    except BaseException:
        try:
            app.close()
        finally:
            raise
    run_state = {
        "spec": spec,
        "strategy_configuration_report": _strategy_configuration_report(
            strategy_config, spec=spec,
        ),
        "market": market,
        "market_paper_valuation": market_paper_valuation,
        "assembly_calls": registry_calls,
        "days_done": 0,
        "decisions": [],
        "research_execution_mode": (
            "MARKET_PAPER_TEAM" if market_paper_source is not None
            else "FIVE_ROLE_TEAM" if team_mode else "LEGACY_SINGLE_CLIENT"
        ),
        "research_only": team_mode and not fill_ready,
        "research_team_readiness": (
            team_resources.research_team_readiness if team_resources is not None else "NOT_CONFIGURED"
        ),
        "team_record_store": team_resources.team_record_store if team_resources is not None else None,
        "research_source_preflight": (
            (lambda: replay_team_source_contract_ids(market, profile_dir=profile, profile_lease=lease))
            if team_mode else None
        ),
    }
    return app, run_state


def verify_profile_backup_history_cache(db: sqlite3.Connection) -> dict[str, Any]:
    """Read-only validation for one original REQ26/27 history-cache database."""
    from aq_next.data.backtest_history_cache import (
        FETCH_POLICY, PROVIDER_IDS, SCHEMA_VERSION, BacktestHistoryCache,
        BacktestHistoryCacheError, _validate_row,
    )

    try:
        cache_contract = BacktestHistoryCache.verify_readonly_connection(db)
    except BacktestHistoryCacheError as exc:
        if exc.code == "BACKTEST_HISTORY_CACHE_SCHEMA_INVALID":
            raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_SCHEMA_INVALID") from exc
        raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_RECEIPT_INVALID") from exc
    metadata = {str(key): str(value) for key, value in db.execute("SELECT k,v FROM meta")}
    if set(metadata) != {"schema_version", "provider_id", "fetch_policy", "created_at"}:
        raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_META_INVALID")
    if metadata["schema_version"] != SCHEMA_VERSION or metadata["fetch_policy"] != FETCH_POLICY:
        raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_META_INVALID")
    if metadata["provider_id"] and metadata["provider_id"] not in PROVIDER_IDS:
        raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_META_INVALID")
    bars: dict[tuple[str, str], list[str]] = {}
    for row in db.execute("SELECT symbol,date,adjust,open,high,low,close,volume,amount,provider_id,fetched_at FROM daily_bars"):
        record, reason = _validate_row(dict(zip(
            ("symbol", "date", "adjust", "open", "high", "low", "close", "volume", "amount", "provider_id", "fetched_at"), row
        )))
        if record is None or row[2] not in {"raw", "qfq"}:
            raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_BAR_INVALID")
        bars.setdefault((row[0], row[2]), []).append(row[1])
    coverage_count = 0
    for symbol, first_date, last_date, missing_json, provider_id in db.execute(
        "SELECT symbol,first_date,last_date,missing_dates,provider_id FROM coverage"
    ):
        if provider_id not in {None, "", *PROVIDER_IDS}:
            raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_COVERAGE_INVALID")
        try:
            missing = json.loads(missing_json) if missing_json else []
        except (TypeError, ValueError) as exc:
            raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_COVERAGE_INVALID") from exc
        if type(missing) is not list or any(type(day) is not str for day in missing) or missing != sorted(set(missing)):
            raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_COVERAGE_INVALID")
        dates = [day for (key_symbol, _adjust), span in bars.items() if key_symbol == symbol for day in span]
        if dates and (first_date != min(dates) or last_date != max(dates)):
            raise ValueError("PROFILE_BACKUP_BACKTEST_HISTORY_COVERAGE_INVALID")
        coverage_count += 1
    return {"validator_id": "BacktestHistoryCache.owner_rows/2", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_BACKTEST_HISTORY_CONTENT_QUALIFICATION_UNVERIFIED",
            "facts": {"bar_count": sum(map(len, bars.values())), "coverage_count": coverage_count,
                      "provider_id": metadata["provider_id"], "row_validation_result": "PASS",
                      "schema_variant": cache_contract["schema_variant"],
                      "receipt_chain": cache_contract["receipt_chain"]}}
