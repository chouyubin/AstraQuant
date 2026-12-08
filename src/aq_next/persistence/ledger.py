"""Single-writer paper ledger. No network, broker, model or default account access.

Policies and clock are installed by the trusted runtime, never deserialized from
research output. Test clocks/policies are explicitly labelled synthetic.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import threading
import unicodedata
from typing import Callable, Protocol

from aq_next.execution.round_quota_ledger import (
    RoundQuotaAdmission, RoundQuotaLedger, RoundQuotaLedgerError, ledger_quota_usage, order_round_binding,
)

from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.clock_identities import (
    TRUSTED_WINDOWS_NTP_PROVIDER_IDS,
    WINDOWS_NTP_TIME_ALIYUN_COM,
    WINDOWS_NTP_TIME_CLOUDFLARE_COM,
    WINDOWS_NTP_TIME_WINDOWS_COM,
    is_trusted_ntp_origin,
)


SHANGHAI = timezone(timedelta(hours=8))
_PENDING_DURABILITY_COMMIT_PROOF_TOKEN = object()


class _PendingDurabilityCommitProof:
    __slots__ = (
        "_token", "_ledger", "_profile_lease", "_thread_id", "_stage",
        "_key", "_action", "_expected_version", "_command_version",
        "_before_anchor", "_after_anchor", "_before_state_json",
        "_request_digest", "_receipt_digest",
        "_observer_nonce", "_active",
    )

    def __init__(self, *, _token, **values):
        if _token is not _PENDING_DURABILITY_COMMIT_PROOF_TOKEN:
            raise TypeError("LEDGER_PENDING_DURABILITY_PROOF_PRIVATE")
        required = set(self.__slots__) - {"_token", "_active"}
        if set(values) != required:
            raise TypeError("LEDGER_PENDING_DURABILITY_PROOF_FIELDS_INVALID")
        object.__setattr__(self, "_token", _token)
        for name, value in values.items():
            object.__setattr__(self, name, value)
        object.__setattr__(self, "_active", True)

    def __setattr__(self, _name, _value):
        raise TypeError("LEDGER_PENDING_DURABILITY_PROOF_IMMUTABLE")

    def _invalidate(self):
        object.__setattr__(self, "_active", False)


def _staged_sqlite_identity(path: Path) -> tuple[int, int, int, int, int, str]:
    """Return a content-bound identity for an immutable staged SQLite copy.

    Cold-copy readers must not use this helper for a live profile database.
    Refusing sidecars before and after hashing lets the caller safely use
    SQLite's ``immutable=1`` mode without hiding uncheckpointed WAL content.
    """
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    before = path.stat()
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    after = path.stat()
    before_identity = (
        before.st_dev, before.st_ino, before.st_size,
        before.st_mtime_ns, before.st_ctime_ns,
    )
    after_identity = (
        after.st_dev, after.st_ino, after.st_size,
        after.st_mtime_ns, after.st_ctime_ns,
    )
    if before_identity != after_identity:
        raise RuntimeError("SQLITE_COLD_COPY_CHANGED")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    return (*after_identity, digest.hexdigest())


TERMINAL = {
    "FILLED", "NO_FILL", "NO_EVENT", "EXPIRED_UNFILLED", "EXPIRED_PARTIAL",
    "CANCELLED", "REPLACED",
}
LEGACY_TARGET_DAY_TIMING = "TARGET_DAY_FIRST_EVENT_0915@1"
INTRADAY_MARKET_EVENT_TIMING = "INTRADAY_QUALIFIED_MARKET_EVENT@1"
SINGLE_ORDER_EVENT_ALLOCATION = "SINGLE_ORDER_EVENT_ALLOCATION@1"
DECLARED_CAPACITY_EVENT_ALLOCATION = "DECLARED_EVENT_CAPACITY_ALLOCATION@2"
LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE = "PAPER_SIMULATED_COMMIT_DEADLINE@1"
PAPER_SIMULATED_COMMIT_DEADLINE = "PAPER_SIMULATED_COMMIT_DEADLINE@2"
PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE = "PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE@1"
PAPER_SIMULATED_BAR_VOLUME_BUDGET = "PAPER_SIMULATED_BAR_VOLUME_BUDGET@1"
PAPER_MINUTE_PARTICIPATION = "PAPER_MINUTE_PARTICIPATION@1"
PAPER_PARTIAL_FILL = "PAPER_PARTIAL_FILL@1"
DAILY_NEXT_OPEN_TIMING = "NEXT_TRADING_DAY_DAILY_OPEN@1"
PAPER_DAILY_OPEN_SIMULATION_CONTRACT = "AQN-PAPER-DAILY-OPEN-SIMULATION/1"
PAPER_DAILY_OPEN_PARTIAL_FILL = "PAPER_DAILY_OPEN_PARTIAL_FILL@1"
PAPER_DAILY_VOLUME_PARTICIPATION = "PAPER_DAILY_VOLUME_PARTICIPATION@1"
PAPER_DAILY_OPEN_CLOSEOUT = "PAPER_DAILY_OPEN_ON_COMPLETE_BAR@1"
PAPER_DAILY_BAR_SOURCE_CONTRACT_ID = "AQN-PAPER-DAILY-BAR-SOURCE/1"
ORDER_CUMULATIVE_GROSS_FEE_DELTA = "ORDER_CUMULATIVE_GROSS_FEE_DELTA@1"
PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID = "AQN-PAPER-MINUTE-BAR-SHARE/1"
PAPER_PHASE_EVIDENCE_CONTRACT_ID = "AQN-PAPER-PHASE-EVIDENCE/1"
PAPER_PHASE_COMMIT_SCHEMA_ID = "AQN-PAPER-PHASE-COMMIT/1"
PAPER_PHASE_COMMIT_V2_SCHEMA_ID = "AQN-PAPER-PHASE-COMMIT/2"
PAPER_PHASE_COUNTER_CHAIN_COMMIT_SCHEMA_ID = "AQN-PAPER-PHASE-COUNTER-CHAIN-COMMIT/2"
PAPER_PHASE_TERMINAL_V2_SCHEMA_ID = "AQN-PAPER-PHASE-TERMINAL/2"
PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID = "AQN-PAPER-PHASE-ORDER-RESOLUTION/1"
PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID = "AQN-PAPER-PHASE-ORDER-RESOLUTION/2"
PAPER_PHASE_ORDER_CONTRACT_ID = "AQN-PAPER-PHASE-ORDER/9"
PAPER_PHASE_V2_IDS = frozenset({"OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"})
PAPER_PHASE_DIAGNOSTIC_SCHEMA_ID = "AQN-PAPER-PHASE-CONSUMER-DIAGNOSTIC/1"
PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID = "AQN-A-SHARE-CONTINUOUS-BAR/1"
PAPER_CONTINUOUS_BAR_RULE_VERSION = "CN-A-SHARE-2026-07-06"
PAPER_SIMULATION_REFERENCE_SECONDS = 60
PAPER_SIMULATION_SETTLE_SECONDS = 120
MAX_PARTIAL_BAR_NUMBER_DIGITS = 24
PARTIAL_BAR_PHASE = "CONTINUOUS"


class _AbsentSimulationCloseoutSelection:
    """Sentinel that survives dataclasses.asdict for old-order byte stability."""

    def __deepcopy__(self, memo):
        return self


_SIMULATION_CLOSEOUT_SELECTION_ABSENT = _AbsentSimulationCloseoutSelection()


class LedgerError(ValueError):
    """Ledger failure that always carries a stable machine-readable ``code``.

    Call sites keep the existing ``raise LedgerError("SOME_CODE")`` shape, so
    ``str(exc)`` is byte-for-byte what it was before.  The addition is that
    ``exc.code`` is now readable at the HTTP/UI boundary instead of the caller
    having to guess the reason from the message text.  Without this, a ledger
    refusal such as ``SETTLEMENT_CALENDAR_MISSING`` reached the product as an
    opaque ``LedgerError`` with no code at all.

    A call site that embeds detail in the first argument
    (``LedgerError("CODE: explanation")``) is split so ``code`` stays the bare
    code while ``str(exc)`` remains unchanged.
    """

    def __init__(self, code: str = "LEDGER_ERROR", message: str = "") -> None:
        text = str(code)
        if not message and ": " in text:
            head, _, tail = text.partition(": ")
            self.code = head
            message = tail
        else:
            self.code = text
        super().__init__(f"{self.code}: {message}" if message else self.code)


_DAILY_SCOPE_ORDER_MAX_EVENT_PAGES = 10000


class _DailyScopeOrderAdmissionRefusal(LedgerError):
    def __init__(self, code, detail=""):
        self.detail = detail
        super().__init__(code, detail)


@dataclass(frozen=True)
class _DailyScopeOrderLedgerCut:
    book: dict
    admission_key: str | None = None
    admission_terms_json: str | None = None
    refusal: tuple[str, str] | None = None


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


_PROFILE_BACKUP_LEDGER_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_LEDGER_SUCCESSOR_LOCK = threading.RLock()
_PROFILE_BACKUP_LEDGER_SUCCESSOR_ISSUED = threading.local()


def _ledger_successor_registry() -> dict[int, tuple[object, dict[str, object]]]:
    """Return and prune only this thread's issued Ledger successor rows."""
    registry = getattr(_PROFILE_BACKUP_LEDGER_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_LEDGER_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _profile_backup_ledger_successor_digest(value: object) -> str:
    from aq_next.persistence.profile_backup import _canonical, _sha256_bytes

    return _sha256_bytes(_canonical(value))


def _profile_backup_owner_evidence_payload(value: object, *, owner_id: str) -> dict:
    from aq_next.persistence.profile_backup import ProfileBackupOwnerEvidence

    if type(value) is not ProfileBackupOwnerEvidence or value.owner_id != owner_id:
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_SOURCE_ROW_INVALID")
    return {
        "owner_id": value.owner_id,
        "schema_id": value.schema_id,
        "schema_version": value.schema_version,
        "owned_paths": list(value.owned_paths),
        "disposition": value.disposition,
        "head_sha256": value.head_sha256,
        "validation_result": value.validation_result,
    }


def _register_profile_backup_ledger_successor_row(row: object, facts: dict[str, object]) -> None:
    with _PROFILE_BACKUP_LEDGER_SUCCESSOR_LOCK:
        _ledger_successor_registry()[id(row)] = (row, facts)


LEDGER_CUT_EVIDENCE_SCHEMA_ID = "AQN-LEDGER-CUT-EVIDENCE/1"
LEDGER_OWNER_SUCCESSOR_SCHEMA_ID = "AQN-LEDGER-OWNER-SUCCESSOR/1"
_LEDGER_OWNER_ID = "PaperLedgerStore"
_LEDGER_OWNER_SCHEMA = "PaperLedgerStore._load/1"
_LEDGER_OWNER_EVIDENCE_SEAL = object()


def _digest_text(value: object) -> bool:
    return (
        type(value) is str and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _profile_root_identity_record(profile_lease: ProfileLease) -> dict:
    """Derive the V8 source-root identity from the exact original Lease."""
    try:
        profile_lease.assert_owner()
        device_id, file_id = profile_lease._root_identity
        resolved_root = profile_lease._resolved_root
    except (ProfileLeaseError, AttributeError, TypeError, ValueError) as exc:
        code = exc.code if isinstance(exc, ProfileLeaseError) else "PROFILE_LEASE_NOT_OWNER"
        raise LedgerError(code) from exc
    if (type(device_id) is not int or type(file_id) is not int
            or type(resolved_root) is not str or not resolved_root):
        raise LedgerError("LEDGER_PROFILE_ROOT_IDENTITY_INVALID")
    try:
        from aq_next.paper_profile import profile_binding

        binding = profile_binding(profile_lease.profile_root)
    except Exception as exc:
        raise LedgerError("LEDGER_PROFILE_ROOT_IDENTITY_INVALID") from exc
    return {
        "profile_binding_sha256": binding,
        "volume_id": str(device_id),
        "file_id": str(file_id),
    }


def _financial_conservation_digest(state: dict) -> str:
    """Hash the checked money, order commitments, fills, and position lots."""
    fields = (
        "account_id", "account_type", "account_schema", "state_schema", "version",
        "initial_cash", "cash", "realized_pnl", "orders", "lots",
        "credit_resources", "debts", "credit_short_state", "credit_capability_status",
    )
    payload = {name: state[name] for name in fields if name in state}
    return hashlib.sha256(canonical(payload).encode("utf-8")).hexdigest()


def _ledger_owner_successor_lot_allocations(value) -> list[dict]:
    """Return the exact checked sell-lot reservation shape for an owner baseline."""
    if type(value) is not list:
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    result = []
    seen_lot_ids = set()
    for item in value:
        if (type(item) is not dict or set(item) != {"lot_id", "quantity"}
                or type(item.get("lot_id")) is not str or not item["lot_id"]
                or type(item.get("quantity")) is not int or item["quantity"] <= 0
                or item["lot_id"] in seen_lot_ids):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        seen_lot_ids.add(item["lot_id"])
        result.append({"lot_id": item["lot_id"], "quantity": item["quantity"]})
    return result


def _ledger_owner_successor_baseline(state: dict) -> dict:
    """Capture the private baseline needed to constrain a stopped successor.

    The public V8 Ledger owner row already binds ``state_digest``.  This
    additional, process-local baseline is re-derived from that same cold source
    state and lets the original Ledger distinguish monotone stop/cancel work
    from new financial activity without broadening the public owner-row shape.
    """
    if type(state) is not dict or type(state.get("orders")) is not dict:
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    try:
        economic = json.loads(canonical(state))
    except (TypeError, ValueError, OverflowError):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID") from None
    for name in (
        "version", "new_enabled", "tail_enabled", "last_clock_lower",
        "last_clock_upper", "clock_upper_history_unknown",
    ):
        economic.pop(name, None)
    if state.get("account_type") == "PAPER_CREDIT":
        short_state = economic.get("credit_short_state")
        if type(short_state) is dict:
            short_state.pop("new_risk_enabled", None)
            short_state.pop("paused", None)
    else:
        for order in economic["orders"].values():
            if type(order) is not dict:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
            order.pop("state", None)
            order.pop("reserved_cash", None)
            progress = order.get("fill_progress")
            if type(progress) is dict:
                # Cancellation releases only the unfilled remainder.  The
                # filled quantity, price, fees, and fill evidence stay hashed.
                progress.pop("remaining_quantity", None)
                progress.pop("cancelled_quantity", None)
            # Cash-account sell allocations are reservations. Keep their exact
            # cut-time rows in order_lifecycle below, where the transition
            # validator can allow only the canceled remainder to be released.
            order.pop("lot_allocations", None)
    lifecycle = {}
    for order_id, order in state["orders"].items():
        terms = order.get("terms") if type(order) is dict else None
        progress = order.get("fill_progress") if type(order) is dict else None
        if (type(order_id) is not str or not order_id or type(terms) is not dict
                or type(order.get("state")) is not str
                or type(order.get("reserved_cash")) is not str
                or type(terms.get("quantity")) is not int):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        if type(progress) is dict:
            progress_state = {
                name: progress.get(name)
                for name in ("filled_quantity", "remaining_quantity", "cancelled_quantity")
            }
            if any(type(value) is not int or value < 0 for value in progress_state.values()):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
            if sum(progress_state.values()) != terms["quantity"]:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        elif progress is None:
            progress_state = None
        else:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        side = terms.get("side")
        if side is not None and side not in {"BUY", "SELL"}:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        lot_allocations = (
            _ledger_owner_successor_lot_allocations(order["lot_allocations"])
            if "lot_allocations" in order else None
        )
        lifecycle[order_id] = {
            "state": order["state"],
            "reserved_cash": order["reserved_cash"],
            "quantity": terms["quantity"],
            "side": side,
            # Keep the cut-time cancellation bound available to the successor
            # validator.  It is part of the source order, not a claim supplied
            # by a post-cut CANCEL result.
            "freeze_at": order.get("freeze_at"),
            "partial_progress": progress_state,
            "lot_allocations": lot_allocations,
        }
    controls = {
        name: state.get(name)
        for name in ("new_enabled", "tail_enabled", "read_enabled", "hard_lock")
    }
    if any(type(value) is not bool for value in controls.values()):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    short_state = state.get("credit_short_state")
    if type(short_state) is dict:
        credit_controls = {
            "new_risk_enabled": short_state.get("new_risk_enabled"),
            "paused": short_state.get("paused"),
        }
        if any(type(value) is not bool for value in credit_controls.values()):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    else:
        credit_controls = None
    baseline = {
        "economic_sha256": hashlib.sha256(canonical(economic).encode("utf-8")).hexdigest(),
        "controls": {**controls, "credit_short_state": credit_controls},
        "order_lifecycle": lifecycle,
    }
    # Retain the source cut's lower-clock floor in the sealed, process-local
    # baseline.  It is derived from the same state whose digest is bound by the
    # public V8 owner row, while remaining outside that row's public shape.
    if "last_clock_lower" in state:
        if type(state["last_clock_lower"]) is not str:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        try:
            baseline["clock_lower_floor"] = instant(state["last_clock_lower"]).isoformat()
        except (TypeError, ValueError, LedgerError):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID") from None
    return baseline


def _validate_ledger_owner_successor_baseline(value: object) -> dict:
    required_keys = {"economic_sha256", "controls", "order_lifecycle"}
    if (type(value) is not dict
            or set(value) not in (required_keys, required_keys | {"clock_lower_floor"})
            or not _digest_text(value.get("economic_sha256"))
            or type(value.get("controls")) is not dict
            or set(value["controls"]) != {
                "new_enabled", "tail_enabled", "read_enabled", "hard_lock",
                "credit_short_state",
            }
            or type(value.get("order_lifecycle")) is not dict):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    if "clock_lower_floor" in value:
        if type(value["clock_lower_floor"]) is not str:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        try:
            instant(value["clock_lower_floor"])
        except (TypeError, ValueError, LedgerError):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID") from None
    controls = value["controls"]
    if any(type(controls[name]) is not bool for name in (
            "new_enabled", "tail_enabled", "read_enabled", "hard_lock")):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    credit = controls["credit_short_state"]
    if credit is not None and (
        type(credit) is not dict or set(credit) != {"new_risk_enabled", "paused"}
        or any(type(flag) is not bool for flag in credit.values())
    ):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    for order_id, item in value["order_lifecycle"].items():
        if (type(order_id) is not str or not order_id or type(item) is not dict
                or set(item) != {
                    "state", "reserved_cash", "quantity", "side",
                    "freeze_at", "partial_progress", "lot_allocations",
                }
                or type(item.get("state")) is not str
                or type(item.get("reserved_cash")) is not str
                or type(item.get("quantity")) is not int or item["quantity"] <= 0):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        if item["freeze_at"] is not None:
            if type(item["freeze_at"]) is not str:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
            try:
                instant(item["freeze_at"])
            except (TypeError, ValueError, LedgerError):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID") from None
        if item["side"] is not None and item["side"] not in {"BUY", "SELL"}:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        if item["lot_allocations"] is not None and (
            _ledger_owner_successor_lot_allocations(item["lot_allocations"])
            != item["lot_allocations"]
        ):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
        progress = item["partial_progress"]
        if progress is not None and (
            type(progress) is not dict
            or set(progress) != {"filled_quantity", "remaining_quantity", "cancelled_quantity"}
            or any(type(number) is not int or number < 0 for number in progress.values())
            or sum(progress.values()) != item["quantity"]
        ):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID")
    return json.loads(canonical(value))


def _ledger_successor_command(event: dict) -> tuple[dict, dict, dict]:
    details = event.get("details")
    command = details.get("command") if type(details) is dict else None
    if type(command) is not dict or set(command) != {"key", "body", "result"}:
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    try:
        request = json.loads(command["body"])
        result = json.loads(command["result"])
    except (TypeError, ValueError, KeyError):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID") from None
    if (type(command["key"]) is not str or not command["key"]
            or type(command["body"]) is not str or canonical(request) != command["body"]
            or type(request) is not dict
            or set(request) != {"payload", "expected_version"}
            or type(request.get("payload")) is not dict
            or type(request.get("expected_version")) is not int
            or type(result) is not dict):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    return details, request, result


def _validate_ledger_owner_successor_transition(
    source_baseline: dict, target_state: dict, suffix_rows: list[tuple[int, str]],
) -> None:
    """Allow only STOP/revoke and cancellations of orders present at the cut."""
    source = _validate_ledger_owner_successor_baseline(source_baseline)
    target = _ledger_owner_successor_baseline(target_state)
    if source["economic_sha256"] != target["economic_sha256"]:
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_FINANCIAL_HISTORY_CHANGED")
    if set(source["order_lifecycle"]) != set(target["order_lifecycle"]):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    expected_controls = json.loads(canonical(source["controls"]))
    account_type = target_state.get("account_type", "PAPER_CASH")
    cancellation_keys: dict[str, str] = {}
    cancellation_events: dict[str, dict] = {}
    cancellation_order_ids: set[str] = set()
    precommit_events: dict[str, dict] = {}
    associated_precommit_keys: set[str] = set()
    durability_keys: set[str] = set()
    for sequence, raw in suffix_rows:
        try:
            event = json.loads(raw)
        except (TypeError, ValueError):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID") from None
        if type(event) is not dict or type(event.get("action")) is not str:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        action = event["action"]
        if action in {"pause", "stop", "revoke_tail"}:
            if account_type == "PAPER_CREDIT":
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            details, request, result = _ledger_successor_command(event)
            payload = request["payload"]
            if (set(details) != {"payload", "command"}
                    or details["payload"] != payload
                    or payload != {"action": action}
                    or result.get("action") != action
                    or result.get("version") != event.get("version")
                    or event.get("version") != request["expected_version"] + 1):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            if action == "revoke_tail":
                expected_controls["tail_enabled"] = False
            else:
                expected_controls["new_enabled"] = False
            if (result.get("new_enabled") != expected_controls["new_enabled"]
                    or result.get("tail_enabled") != expected_controls["tail_enabled"]):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        elif action == "CREDIT_CONTROL":
            if account_type != "PAPER_CREDIT":
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            details, request, result = _ledger_successor_command(event)
            control_action = details.get("action")
            if (set(details) != {"action", "command"}
                    or control_action not in {"pause", "stop", "revoke_tail"}
                    or request["payload"] != {"action": control_action}
                    or event.get("version") != request["expected_version"] + 1
                    or result.get("action") != control_action
                    or result.get("version") != event.get("version")
                    or result.get("new_enabled") is not False):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            expected_controls["new_enabled"] = False
            if control_action == "revoke_tail":
                expected_controls["tail_enabled"] = False
            credit = expected_controls["credit_short_state"]
            if type(credit) is dict:
                credit["new_risk_enabled"] = False
                if control_action in {"pause", "stop"}:
                    credit["paused"] = True
            if result.get("tail_enabled") != expected_controls["tail_enabled"]:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        elif action == "CANCEL":
            if account_type == "PAPER_CREDIT":
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            if not expected_controls["tail_enabled"]:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            details, request, result = _ledger_successor_command(event)
            payload = request["payload"]
            if (set(details) != {"payload", "command"}
                    or details["payload"] != payload
                    or payload.get("action") != "CANCEL"
                    or set(payload) not in (
                        {"action", "order_id"},
                        {"action", "order_id", "paper_order_cancellation_v1"},
                    )
                    or result.get("version") != event.get("version")
                    or event.get("version") != request["expected_version"] + 1):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            order_id = payload.get("order_id")
            source_order = source["order_lifecycle"].get(order_id)
            command_key = details["command"].get("key")
            if (type(order_id) is not str or type(source_order) is not dict
                    or source_order["state"] in TERMINAL
                    or order_id in cancellation_order_ids
                    or type(command_key) is not str or command_key in cancellation_keys
                    or result.get("order_id") != order_id
                    or result.get("state") != "CANCELLED"):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            try:
                must_commit_before = instant(result["must_commit_before"])
                source_freeze_at = instant(source_order["freeze_at"])
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID") from None
            source_terms = source_order.get("terms") if type(source_order.get("terms")) is dict else {}
            dual_cancel = (
                source_terms.get("replay_clock_contract_id") == "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1"
                and source_terms.get("wall_valid_until") == result.get("must_commit_before")
            )
            if must_commit_before > source_freeze_at and not dual_cancel:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            if result.get("timing_status") != "PENDING_DURABILITY_CHECK":
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            projection = payload.get("paper_order_cancellation_v1")
            if projection is not None and (
                type(projection) is not dict
                or set(projection) != {"schema_id", "request_digest", "context_digest"}
                or projection.get("schema_id") != "AQN-PAPER-ORDER-CANCELLATION-RECEIPT/1"
                or any(not _digest_text(projection.get(name))
                       for name in ("request_digest", "context_digest"))
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            cancellation_order_ids.add(order_id)
            cancellation_keys[command_key] = order_id
            cancellation_events[command_key] = {
                "sequence": sequence,
                "must_commit_before": must_commit_before,
            }
        elif action == "PRECOMMIT_CLOCK_OBSERVATION":
            details = event.get("details")
            if (type(details) is not dict or set(details) != {"key", "lower", "upper"}
                    or type(details.get("key")) is not str or not details["key"]
                    or details["key"] in precommit_events
                    or details["key"] in durability_keys):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            try:
                lower, upper = instant(details["lower"]), instant(details["upper"])
            except (TypeError, ValueError, LedgerError):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID") from None
            if lower > upper:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            precommit_events[details["key"]] = {
                "sequence": sequence,
                "lower": lower,
                "upper": upper,
            }
        elif action == "DURABILITY_OBSERVATION":
            details, request, result = _ledger_successor_command(event)
            payload = request["payload"]
            command_key = details["command"].get("key")
            cancellation = cancellation_events.get(command_key)
            precommit = precommit_events.get(command_key)
            try:
                durable_at_upper = instant(result["durable_at_upper"])
                durability_deadline = instant(result["must_commit_before"])
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID") from None
            if (set(details) != {"command"}
                    or payload.get("action") != "CANCEL"
                    or type(command_key) is not str
                    or cancellation_keys.get(command_key) != payload.get("order_id")
                    or cancellation is None
                    or precommit is None
                    or cancellation["sequence"] >= sequence
                    or precommit["sequence"] >= sequence
                    or precommit["upper"] >= cancellation["must_commit_before"]
                    or durability_deadline != cancellation["must_commit_before"]
                    # The live clock reader rejects a later observation whose
                    # lower bound regresses below this precommit lower bound.
                    # Equality remains valid; only an earlier durable upper is
                    # impossible under the original Ledger contract.
                    or durable_at_upper < precommit["lower"]
                    # Match the live Ledger rule: a VERIFIED durability
                    # observation is proven only when its upper bound is
                    # strictly earlier than the cancellation deadline.
                    or durable_at_upper >= cancellation["must_commit_before"]
                    or result.get("state") != "CANCELLED"
                    or result.get("order_id") != payload.get("order_id")
                    or result.get("version") != event.get("version")
                    or result.get("timing_status") != "VERIFIED"
                    or command_key in durability_keys):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            associated_precommit_keys.add(command_key)
            durability_keys.add(command_key)
        elif action == "PENDING_DURABILITY_ABANDONED":
            # Rolling an unverified commit back to its pre-command economics is
            # neither a business nor an authority change, so it needs no
            # cancellation/precommit/durability bookkeeping.
            details = event.get("details")
            if (type(details) is not dict
                    or set(details) != {"command", "reason", "abandoned_at"}):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        else:
            # ACCEPT/REPLACE/CONFIRM/EXPIRE, configuration binds, attribution,
            # and credit reducer commands are business or authority changes.
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    if (set(precommit_events) != set(cancellation_keys)
            or associated_precommit_keys != set(cancellation_keys)
            or durability_keys != set(cancellation_keys)):
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    # The original clock reader persists a lower-bound floor and rejects any
    # later lower below it.  Compare lower-to-lower across ordered observation
    # groups and the final persisted target lower; interval overlap is valid,
    # so do not compare a new lower to the preceding upper bound.  Legacy
    # private baselines without a source floor still receive the cross-group
    # check below.
    source_floor = (
        instant(source["clock_lower_floor"])
        if "clock_lower_floor" in source else None
    )
    previous_lower = source_floor
    ordered_precommits = sorted(
        precommit_events.values(), key=lambda item: item["sequence"],
    )
    for observation in ordered_precommits:
        if previous_lower is not None and observation["lower"] < previous_lower:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        previous_lower = observation["lower"]

    # _load/_check validates every persisted bound it can see, including
    # timestamp parsing, upper-without-lower, and lower <= upper.  A lower
    # without an upper remains legal for legacy pre-upper ledgers, so a
    # successor that records new PRECOMMIT observations must additionally
    # retain both bounds written by _read_clock.  The lower-to-lower relation
    # is checked here against both the source floor and the final PRECOMMIT;
    # no cross-observation upper ordering is inferred.
    if source_floor is not None or ordered_precommits:
        if type(target_state.get("last_clock_lower")) is not str:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        if ordered_precommits and type(target_state.get("last_clock_upper")) is not str:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        try:
            target_lower = instant(target_state["last_clock_lower"])
        except (TypeError, ValueError, LedgerError):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID") from None
        if previous_lower is not None and target_lower < previous_lower:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    if expected_controls != target["controls"]:
        raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
    for order_id, source_order in source["order_lifecycle"].items():
        target_order = target["order_lifecycle"][order_id]
        if order_id not in cancellation_order_ids:
            if target_order != source_order:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
            continue
        expected_order = json.loads(canonical(source_order))
        expected_order["state"] = "CANCELLED"
        expected_order["reserved_cash"] = "0.00"
        progress = expected_order["partial_progress"]
        if progress is not None:
            remaining_quantity = progress["remaining_quantity"]
            progress["remaining_quantity"] = 0
            progress["cancelled_quantity"] = (
                expected_order["quantity"] - progress["filled_quantity"]
            )
            if source_order["side"] == "SELL":
                allocations = source_order["lot_allocations"]
                if (
                    type(allocations) is not list
                    or sum(item["quantity"] for item in allocations) != remaining_quantity
                ):
                    raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
                expected_order["lot_allocations"] = []
            elif source_order["side"] == "BUY":
                if source_order["lot_allocations"] not in (None, []):
                    raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
                if target_order["lot_allocations"] not in (None, []):
                    raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
                # Legacy BUY rows may omit this sell-only reservation field;
                # accept either empty representation while rejecting any
                # materialized allocation.
                expected_order["lot_allocations"] = target_order["lot_allocations"]
            else:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")
        if target_order != expected_order:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID")


_LEDGER_CUT_OWNER_ROW_KEYS = frozenset({
    "owner_id", "schema_id", "schema_version", "owned_paths", "disposition",
    "head_sha256", "validation_result",
})


def _validate_ledger_cut_owner_row(value: object) -> dict:
    """Validate the closed owner-row shape accepted by V8 cut manifests."""
    if type(value) is not dict or set(value) != _LEDGER_CUT_OWNER_ROW_KEYS:
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    try:
        record = json.loads(canonical(value))
    except (TypeError, ValueError, OverflowError):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID") from None
    if (record["owner_id"] != _LEDGER_OWNER_ID
            or record["schema_id"] != _LEDGER_OWNER_SCHEMA
            or type(record["schema_version"]) is not int or record["schema_version"] != 1
            or record["disposition"] != "INITIALIZED"
            or record["validation_result"] != "PASS"):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    if (type(record["owned_paths"]) is not list or len(record["owned_paths"]) != 1
            or type(record["owned_paths"][0]) is not str
            or not record["owned_paths"][0]
            or Path(record["owned_paths"][0]).is_absolute()
            or any(part in {"", ".", ".."} for part in Path(record["owned_paths"][0]).parts)):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID", "owned path invalid")
    if (type(record["schema_version"]) is bool
            or not _digest_text(record["head_sha256"])):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID", "owner head invalid")
    return record


def _market_event_facts_digest(evidence):
    """Hash the persisted /2-5 event facts with their original exclusions."""
    facts = dict(evidence)
    facts.pop("available_at", None)
    if facts.get("execution_mode") == "PAPER_SIMULATION":
        facts.pop("event_reference", None)
        facts.pop("simulation_quantity", None)
    return hashlib.sha256(canonical(facts).encode()).hexdigest()


def _market_event_identity(instrument_id, target_date, event_reference, evidence):
    """Return the original /2-5 event identity; /6 slots are separate."""
    if evidence.get("execution_mode") != "PAPER_SIMULATION":
        return instrument_id, target_date, event_reference
    try:
        occurred_at = instant(evidence["occurred_at"])
        quote_at = instant(evidence["source_quote_time"])
        interval = evidence.get(
            "reference_interval_seconds", PAPER_SIMULATION_REFERENCE_SECONDS
        )
    except (KeyError, TypeError, ValueError, LedgerError):
        raise LedgerError("SIMULATION_EVENT_IDENTITY_REQUIRED") from None
    if (
        occurred_at != quote_at
        or type(interval) is not int
        or interval != PAPER_SIMULATION_REFERENCE_SECONDS
    ):
        raise LedgerError("SIMULATION_EVENT_IDENTITY_INVALID")
    return (
        instrument_id,
        target_date,
        "PAPER_MINUTE_SLOT",
        interval,
        occurred_at.astimezone(SHANGHAI).isoformat(),
    )


def _partial_bar_facts(evidence):
    """Return the canonical, order-independent facts for a qualified minute bar.

    Order policy digests, rates, limits, quantities, event references and
    application availability timestamps are deliberately not physical bar
    facts.  They are persisted in a separate binding record.  This lets two
    orders reuse one bar while still detecting a changed raw quote/volume.
    """
    if type(evidence) is dict and "daily_bar" in evidence:
        from aq_next.persistence.daily_open_ledger import daily_bar_facts
        return daily_bar_facts(evidence)
    if type(evidence) is not dict or evidence.get("execution_mode") != "PAPER_SIMULATION":
        raise LedgerError("PARTIAL_BAR_EVIDENCE_INVALID")
    provider, quote_hash = evidence.get("source_provider"), evidence.get("source_quote_hash")
    volume, unit = evidence.get("source_volume"), evidence.get("source_volume_unit")
    if (
        type(provider) is not str or not provider.strip() or provider != provider.strip()
        or type(quote_hash) is not str or not quote_hash.strip()
        or type(volume) is not int or volume < 0
        or len(str(volume)) > MAX_PARTIAL_BAR_NUMBER_DIGITS
        or unit != "SHARE"
        or evidence.get("liquidity_basis") != "PAPER_SIMULATED_QUOTE"
    ):
        raise LedgerError("PARTIAL_BAR_EVIDENCE_INVALID")
    try:
        start = instant(evidence["bar_start"]).astimezone(SHANGHAI)
        end = instant(evidence["bar_end"]).astimezone(SHANGHAI)
        occurred = instant(evidence["occurred_at"]).astimezone(SHANGHAI)
        quote_at = instant(evidence["source_quote_time"]).astimezone(SHANGHAI)
        price = money(evidence["price"])
    except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
        raise LedgerError("PARTIAL_BAR_EVIDENCE_INVALID") from None
    if (
        evidence.get("bar_timestamp_basis") != "END"
        or type(evidence.get("reference_interval_seconds")) is not int
        or evidence.get("reference_interval_seconds") != PAPER_SIMULATION_REFERENCE_SECONDS
        or start.second != 0 or start.microsecond != 0
        or end.second != 0 or end.microsecond != 0
        or end - start != timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
        or occurred != end or quote_at != end
        or price <= 0
    ):
        raise LedgerError("PARTIAL_BAR_EVIDENCE_INVALID")
    return {
        "execution_mode": "PAPER_SIMULATION",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "source_provider": provider,
        "source_quote_hash": quote_hash,
        "source_quote_time": quote_at.isoformat(),
        "occurred_at": occurred.isoformat(),
        "reference_interval_seconds": PAPER_SIMULATION_REFERENCE_SECONDS,
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "bar_start": start.isoformat(),
        "bar_end": end.isoformat(),
        "bar_timestamp_basis": "END",
        "price": format(price, "f"),
    }


def _validate_v7_partial_source_evidence(manifest, order, terms, evidence):
    """Check /7 source IDs and its dated complete-bar qualification purely."""
    capability = minute_bar_source_capability(manifest)
    if capability is None:
        return None
    if (
        type(evidence) is not dict or evidence.get("kind") != "EVENT"
        or evidence.get("source_evidence_contract_id") != capability["contract_id"]
        or evidence.get("source_provider_contract_id")
            not in capability["provider_contract_ids"]
    ):
        raise LedgerError("MINUTE_BAR_SOURCE_EVIDENCE_INVALID")
    facts = _partial_bar_facts(evidence)
    try:
        from aq_next.execution.ashare_market_rules import validate_continuous_minute_bar

        validate_continuous_minute_bar(
            target_date=terms.target_date,
            bar_start=evidence["bar_start"],
            bar_end=evidence["bar_end"],
            occurred_at=evidence["occurred_at"],
            source_quote_time=evidence["source_quote_time"],
            available_at=evidence["available_at"],
            accepted_at=order["accepted_at"],
            freeze_at=order["freeze_at"],
            phase_contract_id=evidence.get("phase_contract_id"),
            rule_version=evidence.get("source_rule_version"),
            volume_unit=evidence.get("source_volume_unit"),
            price_basis=evidence.get("price_basis"),
            timestamp_basis=evidence.get("bar_timestamp_basis"),
            interval_seconds=evidence.get("reference_interval_seconds"),
        )
    except LedgerError:
        raise
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise LedgerError("MINUTE_BAR_SOURCE_EVIDENCE_INVALID") from exc
    return facts


def _phase_financial_projection(order_id, order, terms, manifest, resolution, *, historical=False):
    """Rebuild the original /7 partial-fill input from a typed /8 result.

    This function is static: it verifies the immutable policy/request/evidence
    binding and performs no current source, rights, clock, or registry reads.
    Those belong to the caller's pre-submit and transaction-final guards.
    """
    from aq_next.data.paper_phase_evidence import (
        CanonicalPhaseEvidence,
        PhaseEvidenceRequest,
        PhaseEvidenceResult,
        PhaseEvidenceError,
        PhaseEvidenceProviderRegistry,
        QualifiedPhaseEvidenceCapability,
        canonical_phase_physical_identity,
    )
    if historical:
        if type(resolution) is not tuple or len(resolution) != 2:
            raise LedgerError("PHASE_HISTORY_INVALID")
        request, evidence_dto = resolution
        if type(request) is not PhaseEvidenceRequest or type(evidence_dto) is not CanonicalPhaseEvidence:
            raise LedgerError("PHASE_HISTORY_INVALID")
        capability_provider_id = None
    else:
        from aq_next.data.paper_market_data import PhaseOrderResolution

        if type(resolution) is not PhaseOrderResolution:
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if type(resolution.result) is not PhaseEvidenceResult or resolution.result.status != "PRESENT":
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if type(resolution.request) is not PhaseEvidenceRequest:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        if type(resolution.result.evidence) is not CanonicalPhaseEvidence:
            raise LedgerError("PHASE_EVIDENCE_UNQUALIFIED")
        if type(resolution.result.capability) is not QualifiedPhaseEvidenceCapability:
            raise LedgerError("PHASE_CAPABILITY_REVOKED")
        if type(resolution.registry) is not PhaseEvidenceProviderRegistry:
            raise LedgerError("PHASE_CAPABILITY_REVOKED")
        request = resolution.request
        evidence_dto = resolution.result.evidence
        capability_provider_id = resolution.result.capability.provider_contract_id
    try:
        phase_source = phase_continuous_source_capability(manifest)
        if phase_source is None:
            raise LedgerError("PHASE_MANIFEST_INVALID")
        evidence = evidence_dto.as_dict()
        identity = canonical_phase_physical_identity(evidence_dto)
        progress = order.get("fill_progress")
        accepted_at = instant(order["accepted_at"])
        freeze_at = instant(order["freeze_at"])
        terms_digest = hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest()
        policy_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
        phase_end_expected = min(
            datetime.combine(date.fromisoformat(terms.target_date), time(14, 57), SHANGHAI),
            freeze_at,
        )
        requested_lower = request.requested_at.lower
        requested_upper = request.requested_at.upper
        expected_query_end = min(requested_lower, phase_end_expected)
        expected_exchange = (
            "SSE" if canonical_instrument_identity(terms.instrument_id).startswith("CN.SH.")
            else "SZSE"
        )
        if (
            (not historical and (
                resolution.schema_id != PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID
                or resolution.order_id != order_id
                or resolution.ledger_version < 0
                or resolution.terms_digest != terms_digest
                or resolution.execution_policy_digest != policy_digest
                or resolution.phase_manifest_digest != phase_source["phase_manifest_digest"]
            ))
            or terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
            or terms.phase_manifest_digest != phase_source["phase_manifest_digest"]
            or request.order_id != order_id
            or request.execution_policy_digest != policy_digest
            or request.phase_id != "CONTINUOUS"
            or request.order_kind != "LIMIT"
            or request.exchange != expected_exchange
            or request.instrument_id != canonical_instrument_identity(terms.instrument_id)
            or request.target_date != terms.target_date
            or instant(request.accepted_at) != accepted_at
            or instant(request.phase_opportunity_end_at) != phase_end_expected
            or request.event_model != "VERIFIED_60S_INTERVAL"
            or request.required_volume_scope != "NONOVERLAP_60S_SHARE"
            or request.close_status_time is not None
            or instant(request.query_window_start) != accepted_at
            or instant(request.query_window_end) != expected_query_end
            or instant(request.knowledge_cutoff) != requested_lower
            or requested_lower > requested_upper
            or requested_lower.astimezone(SHANGHAI).date().isoformat() != terms.target_date
            or requested_upper.astimezone(SHANGHAI).date().isoformat() != terms.target_date
            or request.request_digest != (
                request.request_digest if historical else resolution.result.request_digest
            )
            or evidence_dto.request_digest != request.request_digest
            or (not historical and (
                resolution.result.capability.request_digest != request.request_digest
                or resolution.result.capability.evidence_digest != evidence_dto.evidence_digest
                or capability_provider_id != evidence.get("provider_contract_id")
            ))
            or evidence.get("outcome") != "PRESENT"
            or evidence.get("phase_id") != "CONTINUOUS"
            or evidence.get("request_digest") != request.request_digest
            or evidence.get("execution_policy_digest", policy_digest) not in {None, policy_digest}
            or evidence.get("provider_contract_id") not in phase_source["provider_contract_ids"]
            or type(progress) is not dict
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        event = evidence["event"]
        price = event["price_evidence"]
        volume = event["volume_evidence"]
        interval_start = instant(event["interval_start"])
        interval_end = instant(event["interval_end"])
        request_start = instant(request.query_window_start)
        request_end = instant(request.query_window_end)
        available_at = max(
            instant(evidence["available_at"]),
            instant(price["available_at"]),
            instant(volume["available_at"]),
        )
        reading = request.requested_at
        phase_end = instant(request.phase_opportunity_end_at)
        deadline = min(
            instant(terms.settle_by),
            phase_end + timedelta(seconds=120),
        )
        if (
            price["kind"] != "RAW_BAR_CLOSE"
            or price["snapshot_semantics"] != "RAW_BAR_CLOSE"
            or price["price_basis"] != "RAW"
            or price["price"] != price["raw_value"]
            or price["source_quote_time"] != event["interval_end"]
            or volume["scope_kind"] != "NONOVERLAP_60S_SHARE"
            or volume["unit"] != "SHARE"
            or volume["scope_start"] != event["interval_start"]
            or volume["scope_end"] != event["interval_end"]
            or volume["quantity"] <= 0
            or requested_lower > requested_upper
            or instant(request.knowledge_cutoff) != requested_lower
            or interval_start < request_start
            or interval_end > request_end
            or available_at > reading.lower
            or interval_start <= accepted_at
            or interval_end >= freeze_at
            or interval_end > reading.lower
            or reading.upper >= deadline
            or interval_end.date().isoformat() != terms.target_date
        ):
            raise LedgerError("PHASE_COMMIT_WINDOW_CLOSED")
        try:
            from aq_next.execution.ashare_market_rules import validate_continuous_minute_bar

            validate_continuous_minute_bar(
                target_date=terms.target_date,
                bar_start=event["interval_start"], bar_end=event["interval_end"],
                occurred_at=event["event_at"], source_quote_time=price["source_quote_time"],
                available_at=available_at.isoformat(), accepted_at=order["accepted_at"],
                freeze_at=order["freeze_at"],
                phase_contract_id=phase_source["phase_contract_id"],
                rule_version=phase_source["rule_version"], volume_unit=volume["unit"],
                price_basis=price["price_basis"], timestamp_basis="END", interval_seconds=60,
            )
        except Exception as exc:
            raise LedgerError("PHASE_EVIDENCE_INVALID") from exc
        physical_slot = canonical({
            "instrument_id": canonical_instrument_identity(terms.instrument_id),
            "target_date": terms.target_date,
            "phase": PARTIAL_BAR_PHASE,
            "reference_interval_seconds": 60,
            "bar_start": interval_start.astimezone(SHANGHAI).isoformat(),
            "bar_end": interval_end.astimezone(SHANGHAI).isoformat(),
        })
        event_reference = "paper-quote-" + hashlib.sha256(physical_slot.encode("utf-8")).hexdigest()[:32]
        capacity = _floor_participation_capacity(
            volume["quantity"], _participation_rate(phase_source["participation_rate"]),
        )
        projected = {
            "origin": "OBSERVED_FREE",
            "execution_mode": "PAPER_SIMULATION",
            "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
            "instrument_id": terms.instrument_id,
            "target_date": terms.target_date,
            "policy_id": terms.policy_id,
            "kind": "EVENT",
            "price_basis": "RAW",
            "price": price["price"],
            "occurred_at": event["event_at"],
            "available_at": available_at.astimezone(SHANGHAI).isoformat(),
            "event_reference": event_reference,
            "fee_resolution": "DETERMINED",
            "liquidity_basis": "PAPER_SIMULATED_QUOTE",
            "simulation_quantity": capacity,
            "timing_policy_id": terms.timing_policy_id,
            "execution_policy_digest": policy_digest,
            "source_provider": evidence["provider_id"],
            "source_quote_time": price["source_quote_time"],
            "source_quote_hash": evidence["raw_payload_sha256"],
            "source_volume": volume["quantity"],
            "source_volume_unit": "SHARE",
            "participation_rate": phase_source["participation_rate"],
            "simulation_capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
            "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
            "source_evidence_contract_id": PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID,
            "source_provider_contract_id": evidence["provider_contract_id"],
            "bar_start": interval_start.astimezone(SHANGHAI).isoformat(),
            "bar_end": interval_end.astimezone(SHANGHAI).isoformat(),
            "bar_timestamp_basis": "END",
            "phase_contract_id": phase_source["phase_contract_id"],
            "source_rule_version": phase_source["rule_version"],
        }
        _validate_v7_partial_source_evidence(
            {**manifest, "implementation": "paper-default-policy/7"},
            order, terms, projected,
        )
        phase_commit = {
            "schema_id": PAPER_PHASE_COMMIT_SCHEMA_ID,
            "phase_manifest_digest": phase_source["phase_manifest_digest"],
            "request_digest": request.request_digest,
            "canonical_request": request.as_dict(),
            "evidence_digest": evidence_dto.evidence_digest,
            "canonical_phase_evidence": evidence,
            "physical_identity": list(identity),
        }
        return projected, phase_commit, deadline
    except LedgerError:
        raise
    except (KeyError, TypeError, ValueError, ArithmeticError, PhaseEvidenceError) as exc:
        raise LedgerError("PHASE_EVIDENCE_INVALID") from exc


def _phase_confirmation_history_projection(order_id, order, terms, manifest, request_body, payload, receipt):
    """Statically verify a saved /8 phase CONFIRM without current authority reads."""
    from aq_next.data.paper_phase_evidence import (
        PHASE_REQUEST_SCHEMA,
        CanonicalPhaseEvidence,
        PhaseEvidenceRequest,
    )

    try:
        if (
            type(request_body) is not dict
            or set(request_body) != {"payload", "expected_version"}
            or type(request_body["expected_version"]) is not int
            or request_body["expected_version"] < 0
            or type(payload) is not dict
            or set(payload) != {"action", "order_id", "evidence", "phase_commit"}
            or payload.get("action") != "CONFIRM"
            or payload.get("order_id") != order_id
            or type(receipt) is not dict
                or set(receipt) not in (
                    {
                        "order_id", "state", "result", "fill_progress",
                        "must_commit_before", "version", "timing_status",
                    },
                    {
                        "order_id", "state", "result", "fill_progress",
                        "must_commit_before", "version", "timing_status",
                        "durable_at_upper",
                    },
                )
                or receipt.get("order_id") != order_id
                or type(receipt.get("version")) is not int
                or receipt.get("version") != request_body["expected_version"] + 1
                or receipt.get("timing_status") not in {
                    "PENDING_DURABILITY_CHECK", "VERIFIED", "UNVERIFIED",
                }
                or (
                    receipt.get("timing_status") == "VERIFIED"
                    and type(receipt.get("durable_at_upper")) is not str
                )
                or type(receipt.get("result")) is not dict
                or type(receipt.get("fill_progress")) is not dict
        ):
            raise ValueError
        commit = payload["phase_commit"]
        if (
            type(commit) is not dict
            or set(commit) != {
                "schema_id", "phase_manifest_digest", "request_digest",
                "canonical_request", "evidence_digest", "canonical_phase_evidence",
                "physical_identity",
            }
            or commit.get("schema_id") != PAPER_PHASE_COMMIT_SCHEMA_ID
            or type(commit.get("canonical_request")) is not dict
            or type(commit.get("canonical_phase_evidence")) is not dict
            or type(commit.get("physical_identity")) is not list
        ):
            raise ValueError
        request_value = commit["canonical_request"]
        if set(request_value) != {
            "schema_id", "order_id", "execution_policy_digest", "phase_id",
            "exchange", "instrument_id", "target_date", "order_kind", "accepted_at",
            "phase_opportunity_end_at", "knowledge_cutoff", "query_window_start",
            "query_window_end", "event_model", "required_volume_scope", "close_status_time",
            "requested_at",
        }:
            raise ValueError
        reading_value = request_value["requested_at"]
        if type(reading_value) is not dict or set(reading_value) != {"lower", "upper", "origin"}:
            raise ValueError
        request_fields = dict(request_value)
        del request_fields["requested_at"]
        request = PhaseEvidenceRequest(
            **request_fields,
            requested_at=ClockReading(
                instant(reading_value["lower"]),
                instant(reading_value["upper"]),
                reading_value["origin"],
            ),
        )
        if request.as_dict() != request_value or request.request_digest != commit["request_digest"]:
            raise ValueError("phase request does not match its bound digest")
        evidence_value = commit["canonical_phase_evidence"]
        evidence_json = canonical(evidence_value)
        evidence = CanonicalPhaseEvidence(
            canonical_json=evidence_json,
            evidence_digest=commit["evidence_digest"],
            request_digest=commit["request_digest"],
        )
        if evidence.as_dict() != evidence_value:
            raise ValueError("phase evidence does not match its bound digest")
        projected, expected_commit, _deadline = _phase_financial_projection(
            order_id, order, terms, manifest, (request, evidence), historical=True,
        )
        if expected_commit != commit:
            raise ValueError("reconstructed phase commit differs")
        if projected != payload["evidence"]:
            raise ValueError("reconstructed financial projection differs")
        if receipt.get("state") != receipt.get("result", {}).get("state", receipt.get("state")):
            raise ValueError("receipt result state differs")
        if receipt.get("result", {}).get("evidence") != projected:
            raise ValueError("receipt financial projection differs")
        return projected
    except LedgerError:
        raise
    except Exception as exc:
        raise LedgerError("PHASE_HISTORY_INVALID") from exc


def _phase_v2_request_evidence(resolution, *, historical=False):
    from aq_next.data.paper_phase_evidence import (
        CanonicalPhaseEvidence,
        PhaseEvidenceRequest,
        PHASE_REQUEST_SCHEMA,
    )

    if historical:
        if type(resolution) is not tuple or len(resolution) != 2:
            raise LedgerError("PHASE_HISTORY_INVALID")
        request, evidence = resolution
    else:
        from aq_next.data.paper_market_data import PhaseOrderResolutionV2

        if type(resolution) is not PhaseOrderResolutionV2:
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        request, result = resolution.evidence_request, resolution.evidence_result
        if result.status != "PRESENT":
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        evidence = result.evidence
    if (
        type(request) is not PhaseEvidenceRequest
        or request.schema_id != PHASE_REQUEST_SCHEMA
        or type(evidence) is not CanonicalPhaseEvidence
        or evidence.qualification != "UNQUALIFIED"
        or evidence.request_digest != request.request_digest
    ):
        raise LedgerError("PHASE_EVIDENCE_UNQUALIFIED")
    return request, evidence


def _phase_v2_capacity_usage(state, identity, event_fingerprint, event_capacity):
    wanted = canonical(list(identity))
    consumed = 0
    for previous in state.get("orders", {}).values():
        progress = previous.get("fill_progress")
        if type(progress) is not dict:
            continue
        terms = previous.get("terms", {})
        if terms.get("phase_order_contract_id") != PAPER_PHASE_ORDER_CONTRACT_ID:
            continue
        observations = progress.get("phase_observations")
        if type(observations) is not list:
            raise LedgerError("PHASE_CAPACITY_HISTORY_INVALID")
        for observation in observations:
            if type(observation) is not dict or canonical(observation.get("physical_identity")) != wanted:
                continue
            commit = observation.get("phase_commit_v2")
            if (
                type(commit) is not dict
                or commit.get("event_fingerprint") != event_fingerprint
                or commit.get("event_capacity") != event_capacity
            ):
                raise LedgerError("PHASE_EVENT_FACT_CONFLICT")
            consumed += commit.get("fill_quantity", 0)
    if type(consumed) is not int or consumed < 0 or consumed > event_capacity:
        raise LedgerError("PHASE_CAPACITY_HISTORY_INVALID")
    return consumed


def _phase_v2_counter_chain_projection(
    resolution, request, evidence_dto, *, historical_chain=None,
):
    """Bind the owner observation to the exact phase evidence for live or replay paths."""
    from aq_next.data.paper_phase_evidence import (
        CanonicalPhaseEvidence,
        PhaseCounterChainObservation,
        PhaseEvidenceRequest,
        PhaseEvidenceProviderRegistry,
        PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA,
        PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
        QualifiedPhaseCounterChainCapability,
        canonical_phase_physical_identity,
    )

    if type(request) is not PhaseEvidenceRequest or type(evidence_dto) is not CanonicalPhaseEvidence:
        raise LedgerError("PAF_COUNTER_CHAIN_BINDING_INVALID")
    if historical_chain is None:
        from aq_next.data.paper_market_data import PhaseOrderResolutionV2

        if (
            type(resolution) is not PhaseOrderResolutionV2
            or type(resolution.registry) is not PhaseEvidenceProviderRegistry
            or type(resolution.counter_chain_capability) is not QualifiedPhaseCounterChainCapability
            or type(resolution.counter_chain_observation) is not PhaseCounterChainObservation
            or resolution.evidence_request is not request
            or resolution.evidence_result.capability._registry is not resolution.registry
            or resolution.counter_chain_capability._source_capability._registry is not resolution.registry
            or resolution.counter_chain_observation._registry is not resolution.registry
            or resolution.counter_chain_observation._capability is not resolution.counter_chain_capability
        ):
            raise LedgerError("PAF_COUNTER_CHAIN_CAPABILITY_REQUIRED")
        capability = resolution.counter_chain_capability
        observation = resolution.counter_chain_observation
        try:
            capability_projection = capability.as_dict()
            observation_projection = observation.as_dict()
        except Exception as exc:
            raise LedgerError("PAF_COUNTER_CHAIN_BINDING_INVALID") from exc
    else:
        if resolution is not None or type(historical_chain) is not dict:
            raise LedgerError("PAF_COUNTER_CHAIN_HISTORY_INVALID")
        if set(historical_chain) != {"schema_id", "capability", "observation"}:
            raise LedgerError("PAF_COUNTER_CHAIN_HISTORY_INVALID")
        capability_projection = historical_chain.get("capability")
        observation_projection = historical_chain.get("observation")

    capability_fields_v3 = {
        "provider_contract_id", "evidence_class", "request_digest", "evidence_digest",
        "previous_request_digest", "baseline_digest", "counter_chain_digest",
        "rights_receipt_digest", "coverage_digest", "generation_scope", "source_generation",
        "rights_generation", "revocation_generation", "qualification",
    }
    observation_fields_v3 = {
        "schema_id", "evidence_class", "provider_contract_id", "request_digest",
        "previous_request_digest", "evidence_digest", "baseline_digest",
        "counter_chain_digest", "rights_receipt_digest", "coverage_digest", "generation_scope",
        "source_generation", "rights_generation", "revocation_generation", "exchange",
        "instrument_id", "target_date", "phase_id", "session_id",
        "previous_source_record_id", "previous_source_revision_id",
        "previous_raw_payload_sha256", "previous_source_as_of",
        "previous_publisher_available_at", "previous_acquired_at", "previous_available_at",
        "current_source_record_id", "current_source_revision_id",
        "current_source_revision_parent_sha256", "current_raw_payload_sha256",
        "current_source_as_of", "current_publisher_available_at", "current_acquired_at",
        "current_available_at", "knowledge_cutoff", "event_at", "physical_identity",
        "physical_interval_start", "physical_interval_end", "previous_cumulative_shares",
        "current_cumulative_shares", "increment_shares",
    }
    snapshot_fields = {
        "atomic_snapshot_receipt_digest", "source_archive_schema_id",
        "source_archive_sequence", "source_archive_digest", "source_archive_pair_digest",
    }
    capability_fields_v6 = capability_fields_v3 | snapshot_fields
    observation_fields_v6 = observation_fields_v3 | snapshot_fields
    capability_keys = set(capability_projection) if type(capability_projection) is dict else set()
    observation_keys = set(observation_projection) if type(observation_projection) is dict else set()
    is_v3_historical_projection = (
        historical_chain is not None
        and capability_keys == capability_fields_v3
        and observation_keys == observation_fields_v3
    )
    requires_atomic_snapshot = (
        capability_keys == capability_fields_v6
        and observation_keys == observation_fields_v6
    )
    if (
        type(capability_projection) is not dict
        or type(observation_projection) is not dict
        or not (is_v3_historical_projection or requires_atomic_snapshot)
    ):
        raise LedgerError("PAF_COUNTER_CHAIN_BINDING_INVALID")

    evidence = evidence_dto.as_dict()
    event = evidence.get("event")
    volume = event.get("volume_evidence") if type(event) is dict else None
    if type(volume) is not dict:
        raise LedgerError("PAF_COUNTER_CHAIN_EVIDENCE_INVALID")
    identity = list(canonical_phase_physical_identity(evidence_dto))
    cap = capability_projection
    obs = observation_projection
    evidence_class = obs.get("evidence_class")
    archive_values = (
        cap.get("source_archive_schema_id"),
        cap.get("source_archive_sequence"),
        cap.get("source_archive_digest"),
        cap.get("source_archive_pair_digest"),
    )
    archive_pair = (
        obs.get("source_archive_schema_id"),
        obs.get("source_archive_sequence"),
        obs.get("source_archive_digest"),
        obs.get("source_archive_pair_digest"),
    )
    atomic_receipt_digest = cap.get("atomic_snapshot_receipt_digest")
    snapshot_binding_invalid = False
    if requires_atomic_snapshot:
        snapshot_binding_invalid = (
            type(atomic_receipt_digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", atomic_receipt_digest) is None
            or atomic_receipt_digest != obs.get("atomic_snapshot_receipt_digest")
            or archive_values != archive_pair
            or (not all(value is None for value in archive_values) and (
                archive_values[0] != "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1"
                or type(archive_values[1]) is not int
                or archive_values[1] < 1
                or type(archive_values[2]) is not str
                or re.fullmatch(r"[0-9a-f]{64}", archive_values[2]) is None
                or type(archive_values[3]) is not str
                or re.fullmatch(r"[0-9a-f]{64}", archive_values[3]) is None
            ))
        )
    elif not is_v3_historical_projection:
        snapshot_binding_invalid = True
    if (
        (historical_chain is not None
         and historical_chain.get("schema_id") != PAPER_PHASE_COUNTER_CHAIN_COMMIT_SCHEMA_ID)
        or (
            obs.get("schema_id") != PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA
            and not (
                is_v3_historical_projection
                and obs.get("schema_id") == "AQN-PAPER-PHASE-COUNTER-CHAIN-OBSERVATION/2"
            )
        )
        or evidence_class not in {"SOURCE", "CONTROLLED"}
        or cap.get("evidence_class") != evidence_class
        or cap.get("qualification") != ("CONTROLLED" if evidence_class == "CONTROLLED" else "QUALIFIED")
        or cap.get("generation_scope") != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
        or obs.get("generation_scope") != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
        or cap.get("generation_scope") != obs.get("generation_scope")
        or cap.get("provider_contract_id") != evidence.get("provider_contract_id")
        or cap.get("provider_contract_id") != obs.get("provider_contract_id")
        or cap.get("request_digest") != request.request_digest
        or cap.get("request_digest") != obs.get("request_digest")
        or cap.get("evidence_digest") != evidence_dto.evidence_digest
        or cap.get("evidence_digest") != obs.get("evidence_digest")
        or cap.get("previous_request_digest") != obs.get("previous_request_digest")
        or cap.get("baseline_digest") != obs.get("baseline_digest")
        or cap.get("counter_chain_digest") != obs.get("counter_chain_digest")
        or snapshot_binding_invalid
        or cap.get("rights_receipt_digest") != obs.get("rights_receipt_digest")
        or cap.get("coverage_digest") != obs.get("coverage_digest")
        or cap.get("source_generation") != obs.get("source_generation")
        or cap.get("rights_generation") != obs.get("rights_generation")
        or cap.get("revocation_generation") != obs.get("revocation_generation")
        or obs.get("exchange") != request.exchange
        or obs.get("instrument_id") != request.instrument_id
        or obs.get("target_date") != request.target_date
        or obs.get("phase_id") != request.phase_id
        or instant(obs.get("knowledge_cutoff")) != instant(request.knowledge_cutoff)
        or obs.get("current_source_record_id") != evidence.get("source_record_id")
        or obs.get("current_source_revision_id") != evidence.get("source_revision_id")
        or obs.get("current_source_revision_parent_sha256") != evidence.get("source_revision_parent_sha256")
        or obs.get("current_raw_payload_sha256") != evidence.get("raw_payload_sha256")
        or obs.get("current_source_as_of") != evidence.get("source_as_of")
        or obs.get("current_publisher_available_at") != evidence.get("publisher_available_at")
        or obs.get("current_acquired_at") != evidence.get("acquired_at")
        or obs.get("current_available_at") != evidence.get("available_at")
        or obs.get("physical_identity") != identity
        or obs.get("physical_interval_start") != event.get("interval_start")
        or obs.get("physical_interval_end") != event.get("interval_end")
        or obs.get("event_at") != event.get("event_at")
        or volume.get("scope_kind") != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        or volume.get("unit") != "SHARE"
        or volume.get("quantity") != obs.get("increment_shares")
        or volume.get("raw_value") != str(obs.get("current_cumulative_shares"))
        or type(obs.get("previous_cumulative_shares")) is not int
        or type(obs.get("current_cumulative_shares")) is not int
        or type(obs.get("increment_shares")) is not int
        or obs.get("previous_cumulative_shares") < 0
        or obs.get("current_cumulative_shares") <= obs.get("previous_cumulative_shares")
        or obs.get("current_cumulative_shares") - obs.get("previous_cumulative_shares")
            != obs.get("increment_shares")
        or obs.get("increment_shares") <= 0
        or type(obs.get("physical_identity")) is not list
        or not obs.get("physical_identity")
        or any(type(part) is not str or not part for part in obs.get("physical_identity", []))
    ):
        raise LedgerError("PAF_COUNTER_CHAIN_BINDING_MISMATCH")

    return {
        "schema_id": PAPER_PHASE_COUNTER_CHAIN_COMMIT_SCHEMA_ID,
        "capability": capability_projection,
        "observation": observation_projection,
    }



def _phase_v2_financial_projection(
    order_id, order, terms, manifest, resolution, *, historical=False,
    prior_consumed=None, ledger_state=None,
):
    """Rebuild one `/9` event and its exact receipt projection.

    No minute-bar projection or validator is used. The only capacity consumed
    is an earlier committed `/9` fill on the same physical identity.
    """
    from aq_next.data.paper_phase_evidence import (
        PHASE_REQUEST_SCHEMA,
        PhaseEvidenceError,
        PhaseEvidenceProviderRegistry,
        QualifiedPhaseEvidenceCapability,
        _physical_facts_digest,
        canonical_phase_physical_identity,
    )
    historical_chain = None
    request_evidence = resolution
    if historical and type(resolution) is tuple and len(resolution) == 3:
        request_evidence = resolution[:2]
        historical_chain = resolution[2]
    request, evidence_dto = _phase_v2_request_evidence(
        request_evidence, historical=historical,
    )
    evidence = evidence_dto.as_dict()
    try:
        phase_source = phase_continuous_source_capability(manifest)
        if phase_source is None:
            raise LedgerError("PHASE_MANIFEST_INVALID")
        phase_id = terms.phase_id
        if (
            terms.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
            or phase_id not in PAPER_PHASE_V2_IDS
            or terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
            or terms.phase_manifest_digest != phase_source["phase_manifest_digest"]
            or request.order_id != order_id
            or request.phase_id != phase_id
            or request.schema_id != PHASE_REQUEST_SCHEMA
            or evidence.get("phase_id") != phase_id
            or evidence.get("outcome") != "PRESENT"
            or evidence.get("request_digest") != request.request_digest
            or evidence.get("execution_policy_digest", request.execution_policy_digest)
                not in {None, request.execution_policy_digest}
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        policy_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
        terms_digest = hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest()
        if (
            request.execution_policy_digest != policy_digest
            or order.get("execution_policy_digest") != policy_digest
            or type(order.get("phase_accept_sequence")) is not int
            or order.get("phase_accept_sequence") < 1
            or type(order.get("accepted_at")) is not str
            or type(order.get("freeze_at")) is not str
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        if not historical:
            if (
                resolution.schema_id != PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID
                or resolution.order_id != order_id
                or resolution.ledger_version < 0
                or resolution.terms_digest != terms_digest
                or resolution.execution_policy_digest != policy_digest
                or resolution.phase_manifest_digest != phase_source["phase_manifest_digest"]
                or resolution.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
                or resolution.phase_id != phase_id
                or resolution.submission_phase_id != (
                    "FIXED_PRICE_ACCEPTANCE" if phase_id == "FIXED_PRICE_MATCH" else phase_id
                )
                or type(resolution.registry) is not PhaseEvidenceProviderRegistry
                or type(resolution.evidence_result.capability) is not QualifiedPhaseEvidenceCapability
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")

        partial = partial_fill_capability(manifest)
        closeout = simulation_closeout_capability(manifest)
        if (
            partial is None or closeout is None
            or terms.fill_policy_id != partial["policy_id"]
            or terms.simulation_closeout_policy_id != closeout["policy_id"]
            or terms.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION
            or manifest.get("implementation") != "paper-default-policy/8"
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        row = _phase_manifest_row(phase_source, phase_id)
        if row.get("order_kind") != request.order_kind:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        if phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
            expected_scope = "AUCTION_TOTAL_SHARE"
            expected_model = "DISCRETE_09:25" if phase_id == "OPEN_AUCTION" else "DISCRETE_15:00"
        else:
            expected_scope = row.get("volume_scope")
            expected_model = "FIXED_PRICE_SESSION"
            if expected_scope not in {
                "FIXED_NONOVERLAP_INCREMENT_SHARE",
                "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
            }:
                raise LedgerError("PHASE_MANIFEST_ROW_INVALID")
        is_cumulative_paf = (
            phase_id == "FIXED_PRICE_MATCH"
            and expected_scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        )
        if expected_scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE" and not is_cumulative_paf:
            raise LedgerError("PHASE_MANIFEST_ROW_INVALID")
        if historical_chain is not None and not is_cumulative_paf:
            raise LedgerError("PAF_COUNTER_CHAIN_SCOPE_INVALID")
        if (
            request.event_model != expected_model
            or request.required_volume_scope != expected_scope
            or row.get("volume_scope") != expected_scope
            or row.get("capacity_policy_id") != "PAPER_PHASE_POOL@1"
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")

        target = date.fromisoformat(terms.target_date)
        accepted_at = instant(order["accepted_at"])
        freeze_at = instant(order["freeze_at"])
        request_end = instant(request.phase_opportunity_end_at)
        request_start = instant(request.query_window_start)
        request_cutoff = instant(request.knowledge_cutoff)
        requested_lower, requested_upper = request.requested_at.lower, request.requested_at.upper
        exchange = "SSE" if canonical_instrument_identity(terms.instrument_id).startswith("CN.SH.") else "SZSE"
        phase_time = {
            "OPEN_AUCTION": (time(9, 15), time(9, 25)),
            "CLOSE_AUCTION": (time(14, 57), time(15, 0)),
            "FIXED_PRICE_MATCH": (time(15, 5), time(15, 30)),
        }[phase_id]
        phase_start = datetime.combine(target, phase_time[0], SHANGHAI)
        phase_end = datetime.combine(target, phase_time[1], SHANGHAI)
        expected_submission = "FIXED_PRICE_ACCEPTANCE" if phase_id == "FIXED_PRICE_MATCH" else phase_id
        if (
            request.exchange != exchange
            or request.instrument_id != canonical_instrument_identity(terms.instrument_id)
            or request.target_date != terms.target_date
            or instant(request.accepted_at) != accepted_at
            or request_end != phase_end
            or freeze_at != phase_end
            or request_cutoff != requested_lower.astimezone(timezone.utc)
            or requested_lower > requested_upper
            or requested_lower.astimezone(SHANGHAI).date() != target
            or requested_upper.astimezone(SHANGHAI).date() != target
            or instant(request.phase_opportunity_end_at).astimezone(SHANGHAI).date() != target
            or instant(request.accepted_at) != accepted_at
            or (phase_id != "FIXED_PRICE_MATCH" and request_start != accepted_at)
            or (phase_id == "FIXED_PRICE_MATCH" and request_start < phase_start)
            or request_start >= request_end
            or accepted_at >= phase_end
            or not terms.settle_by
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        # The order is admitted in the phase's submission window. PAF matching
        # is a separate later window and never borrows an official close at submit.
        if phase_id == "FIXED_PRICE_MATCH":
            if instant(terms.expires_at) != phase_end or accepted_at >= phase_end:
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
        elif instant(terms.expires_at) != phase_end:
            raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
        event = evidence.get("event")
        if type(event) is not dict:
            raise LedgerError("PHASE_EVIDENCE_INVALID")
        price = event.get("price_evidence")
        volume = event.get("volume_evidence")
        if type(price) is not dict or type(volume) is not dict:
            raise LedgerError("PHASE_EVIDENCE_INVALID")
        expected_price_kind = row.get("price_kind")
        if (
            price.get("kind") != expected_price_kind
            or price.get("price_basis") != "RAW"
            or price.get("price") != price.get("raw_value")
            or canonical_instrument_identity(price.get("instrument_id"))
                != canonical_instrument_identity(terms.instrument_id)
            or price.get("target_date") != terms.target_date
            or volume.get("scope_kind") != expected_scope
            or volume.get("unit") != "SHARE"
            or volume.get("quantity", 0) <= 0
            or (
                volume.get("scope_kind") == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
                and not is_cumulative_paf
            )
        ):
            raise LedgerError("PHASE_EVIDENCE_INVALID")
        counter_chain_projection = None
        if is_cumulative_paf:
            counter_chain_projection = _phase_v2_counter_chain_projection(
                None if historical else resolution,
                request,
                evidence_dto,
                historical_chain=historical_chain if historical else None,
            )
        event_at = instant(event.get("event_at"))
        if phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
            if (
                event_at != phase_end
                or event.get("interval_start") is not None
                or event.get("interval_end") is not None
                or price.get("source_quote_time") != event.get("event_at")
                or volume.get("scope_start") is not None
                or volume.get("scope_end") is not None
                or event_at < request_start or event_at > request_end
            ):
                raise LedgerError("PHASE_AUCTION_EVENT_INVALID")
        else:
            interval_start = instant(event.get("interval_start"))
            interval_end = instant(event.get("interval_end"))
            if (
                event_at != interval_end
                or interval_start < phase_start
                or interval_start >= interval_end
                or interval_end >= phase_end
                or interval_start < request_start or interval_end > request_end
                or interval_start <= accepted_at
                or instant(price.get("source_quote_time")) != instant(request.close_status_time)
                or volume.get("scope_start") != event.get("interval_start")
                or volume.get("scope_end") != event.get("interval_end")
            ):
                raise LedgerError("PHASE_FIXED_WINDOW_INVALID")
            status = event.get("status_at_15_00")
            if type(status) is not dict or status.get("status") != "NORMAL":
                raise LedgerError("PHASE_CLOSE_STATUS_NOT_QUALIFIED")
        if (
            evidence.get("provider_contract_id") not in row.get("source_provider_contract_ids", ())
            or evidence.get("issuer_id") is None
            or evidence.get("source_revision_id") is None
            or evidence.get("source_record_id") is None
        ):
            raise LedgerError("PHASE_PROVIDER_SCOPE_MISMATCH")
        available_at = max(
            instant(evidence["available_at"]),
            instant(price["available_at"]),
            instant(volume["available_at"]),
            instant(event["status_at_15_00"]["status_available_at"])
                if type(event.get("status_at_15_00")) is dict else instant(evidence["available_at"]),
        )
        if (
            available_at > requested_lower
            or available_at > request_cutoff
            or event_at > requested_lower
            or instant(request.query_window_end) > request_cutoff
        ):
            raise LedgerError("EVENT_NOT_YET_KNOWN")
        physical_identity = canonical_phase_physical_identity(evidence_dto)
        if counter_chain_projection is not None:
            counter_identity = tuple(counter_chain_projection["observation"]["physical_identity"])
            if counter_identity != physical_identity:
                raise LedgerError("PAF_COUNTER_CHAIN_PHYSICAL_IDENTITY_MISMATCH")
            physical_identity = counter_identity
        event_fingerprint = _physical_facts_digest(evidence)
        source_revision = {
            "provider_contract_id": evidence["provider_contract_id"],
            "issuer_id": evidence["issuer_id"],
            "source_record_id": evidence["source_record_id"],
            "source_revision_id": evidence["source_revision_id"],
            "source_revision_parent_sha256": evidence["source_revision_parent_sha256"],
            "raw_payload_sha256": evidence["raw_payload_sha256"],
        }
        progress = _partial_progress_for(order)
        if ledger_state is not None and phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
            current_sequence = order.get("phase_accept_sequence")
            for candidate_id, candidate in ledger_state.get("orders", {}).items():
                if candidate_id == order_id or type(candidate) is not dict:
                    continue
                candidate_terms = candidate.get("terms")
                if type(candidate_terms) is not dict or not _phase_v2_order(OrderTerms(**candidate_terms)):
                    continue
                if (
                    candidate_terms.get("phase_id") == phase_id
                    and candidate_terms.get("target_date") == terms.target_date
                    and canonical_instrument_identity(candidate_terms.get("instrument_id"))
                        == canonical_instrument_identity(terms.instrument_id)
                    and type(candidate.get("phase_accept_sequence")) is int
                    and type(current_sequence) is int
                    and candidate["phase_accept_sequence"] < current_sequence
                    and candidate.get("state") not in TERMINAL
                ):
                    raise LedgerError("PHASE_AUCTION_PRIOR_CANDIDATE_UNRESOLVED")
        identity_text = canonical(list(physical_identity))
        if any(item.get("physical_identity") == list(physical_identity)
               for item in progress["phase_observations"]):
            raise LedgerError("PHASE_EVENT_ALREADY_RECORDED")
        rate = _participation_rate(phase_source["participation_rate"])
        source_volume_quantity = (
            counter_chain_projection["observation"]["increment_shares"]
            if counter_chain_projection is not None else volume["quantity"]
        )
        event_capacity = _floor_participation_capacity(source_volume_quantity, rate)
        if prior_consumed is None and historical:
            prior_consumed = 0
        if prior_consumed is None and ledger_state is not None:
            prior_consumed = _phase_v2_capacity_usage(
                ledger_state, physical_identity, event_fingerprint, event_capacity,
            )
        if type(prior_consumed) is not int or prior_consumed < 0 or prior_consumed > event_capacity:
            raise LedgerError("PHASE_CAPACITY_HISTORY_INVALID")
        price_value = money(price["price"])
        limit_ok = (
            price_value <= money(terms.limit_price)
            if terms.side == "BUY" else price_value >= money(terms.limit_price)
        )
        remaining = progress["remaining_quantity"]
        available_capacity = event_capacity - prior_consumed
        allocated_capacity = min(remaining, available_capacity) if limit_ok else 0
        fill_quantity = allocated_capacity
        capability = None if historical else resolution.evidence_result.capability
        capability_binding = {
            "phase_order_contract_id": PAPER_PHASE_ORDER_CONTRACT_ID,
            "phase_manifest_digest": phase_source["phase_manifest_digest"],
            "execution_policy_digest": policy_digest,
            "terms_digest": terms_digest,
            "order_id": order_id,
            "ledger_version": order.get("phase_accept_sequence"),
            "phase_id": phase_id,
            "submission_phase_id": expected_submission,
            "request_digest": request.request_digest,
            "evidence_digest": evidence_dto.evidence_digest,
            "capability": (
                capability.as_dict() if capability is not None
                else {"provider_contract_id": evidence["provider_contract_id"],
                      "request_digest": request.request_digest,
                      "evidence_digest": evidence_dto.evidence_digest,
                      "qualification": "QUALIFIED"}
            ),
        }
        if counter_chain_projection is not None:
            capability_binding["counter_chain_capability"] = counter_chain_projection["capability"]
            capability_binding["counter_chain_observation_digest"] = hashlib.sha256(
                canonical(counter_chain_projection["observation"]).encode("utf-8")
            ).hexdigest()
        capability_binding_digest = hashlib.sha256(
            canonical(capability_binding).encode("utf-8")
        ).hexdigest()
        commit = {
            "schema_id": PAPER_PHASE_COMMIT_V2_SCHEMA_ID,
            "phase_id": phase_id,
            "submission_phase_id": expected_submission,
            "physical_identity": list(physical_identity),
            "source_revision": source_revision,
            "accepted_sequence": order["phase_accept_sequence"],
            "capacity_scope": expected_scope,
            "event_capacity": event_capacity,
            "allocated_capacity": allocated_capacity,
            "fill_quantity": fill_quantity,
            "price": format(price_value, "f"),
            "event_fingerprint": event_fingerprint,
            "evidence_digest": evidence_dto.evidence_digest,
            "request_digest": request.request_digest,
            "capability_binding_digest": capability_binding_digest,
        }
        if counter_chain_projection is not None:
            commit["counter_chain"] = counter_chain_projection
        expected_commit_fields = {
            "schema_id", "phase_id", "submission_phase_id", "physical_identity",
            "source_revision", "accepted_sequence", "capacity_scope", "event_capacity",
            "allocated_capacity", "fill_quantity", "price", "event_fingerprint",
            "evidence_digest", "request_digest", "capability_binding_digest",
        }
        if counter_chain_projection is not None:
            expected_commit_fields.add("counter_chain")
        if set(commit) != expected_commit_fields:
            raise LedgerError("PHASE_COMMIT_V2_INVALID")
        source_available = available_at.astimezone(SHANGHAI).isoformat()
        projected = {
            "origin": "OBSERVED_FREE",
            "execution_mode": "PAPER_SIMULATION",
            "definition": "PAPER_SIMULATED_PHASE_EVENT",
            "instrument_id": terms.instrument_id,
            "target_date": terms.target_date,
            "policy_id": terms.policy_id,
            "kind": "PHASE_EVENT",
            "phase_id": phase_id,
            "phase_order_contract_id": PAPER_PHASE_ORDER_CONTRACT_ID,
            "price_basis": "RAW",
            "price": format(price_value, "f"),
            "occurred_at": instant(event["event_at"]).astimezone(SHANGHAI).isoformat(),
            "available_at": source_available,
            "event_identity": identity_text,
            "raw_facts_digest": event_fingerprint,
            "fee_resolution": "DETERMINED",
            "liquidity_basis": "PAPER_PHASE_CAPACITY",
            "simulation_quantity": allocated_capacity,
            "simulation_capacity_policy_id": row["capacity_policy_id"],
            "source_provider": evidence["provider_id"],
            "source_provider_contract_id": evidence["provider_contract_id"],
            "source_quote_hash": evidence["raw_payload_sha256"],
            "source_quote_time": price["source_quote_time"],
            "source_volume": source_volume_quantity,
            "source_volume_unit": "SHARE",
            "participation_rate": phase_source["participation_rate"],
            "phase_manifest_digest": phase_source["phase_manifest_digest"],
            "execution_policy_digest": policy_digest,
            "event_capacity": event_capacity,
            "canonical_request": request.as_dict(),
            "canonical_phase_evidence": evidence,
            "source_revision": source_revision,
        }
        deadline = min(
            instant(terms.settle_by), request_end + timedelta(seconds=120),
        )
        if phase_id == "FIXED_PRICE_MATCH":
            # The contract leaves exact 15:30 event semantics unknown.
            deadline = request_end
        return projected, commit, deadline
    except LedgerError:
        raise
    except (KeyError, TypeError, ValueError, ArithmeticError, PhaseEvidenceError) as exc:
        raise LedgerError("PHASE_EVIDENCE_INVALID") from exc


def _phase_v2_terminal_projection(
    order_id, order, terms, manifest, request, evidence_dto, *, phase_commit=None,
):
    """Bind source-qualified OPEN/CLOSE finality to one exact order snapshot.

    This is a digest-only projection. It grants no authority: live callers
    still revalidate the original `/1` capability inside the final Ledger
    transaction. PAF is intentionally excluded because its local opportunity
    end and exact 15:30 semantics do not prove session finality.
    """
    from aq_next.data.paper_phase_evidence import (
        CanonicalPhaseEvidence,
        PhaseEvidenceRequest,
        _physical_facts_digest,
        canonical_phase_physical_identity,
    )

    if (
        type(order_id) is not str or not order_id
        or type(order) is not dict
        or type(terms) is not OrderTerms
        or type(request) is not PhaseEvidenceRequest
        or type(evidence_dto) is not CanonicalPhaseEvidence
        or terms.phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION"}
        or not _phase_v2_order(terms)
    ):
        raise LedgerError("PHASE_TERMINAL_SCOPE_INVALID")
    try:
        source = phase_continuous_source_capability(manifest)
        if source is None:
            raise LedgerError("PHASE_MANIFEST_INVALID")
        policy_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
        terms_digest = hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest()
        evidence = evidence_dto.as_dict()
        phase_end_local = time(9, 25) if terms.phase_id == "OPEN_AUCTION" else time(15, 0)
        endpoint = datetime.combine(date.fromisoformat(terms.target_date), phase_end_local, SHANGHAI)
        endpoint_text = endpoint.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        if (
            request.order_id != order_id
            or request.phase_id != terms.phase_id
            or request.instrument_id != canonical_instrument_identity(terms.instrument_id)
            or request.target_date != terms.target_date
            or request.execution_policy_digest != policy_digest
            or instant(request.phase_opportunity_end_at) != endpoint
            or instant(request.query_window_end) != endpoint
            or instant(order.get("freeze_at")) != endpoint
            or instant(terms.expires_at) != endpoint
            or terms.phase_manifest_digest != source["phase_manifest_digest"]
            or evidence.get("request_digest") != request.request_digest
            or evidence.get("phase_id") != terms.phase_id
            or evidence.get("instrument_id") != request.instrument_id
            or evidence.get("target_date") != request.target_date
        ):
            raise LedgerError("PHASE_TERMINAL_BINDING_MISMATCH")
        outcome = evidence.get("outcome")
        if outcome == "PRESENT":
            if type(phase_commit) is not dict:
                raise LedgerError("PHASE_TERMINAL_EVENT_PROOF_REQUIRED")
            event = evidence.get("event")
            physical = canonical_phase_physical_identity(evidence_dto)
            if (
                type(event) is not dict
                or instant(event.get("event_at")) != endpoint
                or event.get("interval_start") is not None
                or event.get("interval_end") is not None
                or event.get("volume_evidence", {}).get("scope_kind") != "AUCTION_TOTAL_SHARE"
                or phase_commit.get("physical_identity") != list(physical)
                or phase_commit.get("phase_id") != terms.phase_id
                or phase_commit.get("request_digest") != request.request_digest
                or phase_commit.get("evidence_digest") != evidence_dto.evidence_digest
            ):
                raise LedgerError("PHASE_TERMINAL_EVENT_PROOF_INVALID")
            physical_value = list(physical)
            event_fingerprint = _physical_facts_digest(evidence)
            commit_digest = hashlib.sha256(canonical(phase_commit).encode("utf-8")).hexdigest()
            fill_quantity = phase_commit.get("fill_quantity")
            if type(fill_quantity) is not int or fill_quantity < 0:
                raise LedgerError("PHASE_TERMINAL_EVENT_PROOF_INVALID")
            terminal_kind = "AUCTION_EVENT_REMAINDER_CLOSED"
        elif outcome == "NO_EVENT":
            if phase_commit is not None:
                raise LedgerError("PHASE_TERMINAL_EVENT_PROOF_INVALID")
            coverage = evidence.get("coverage")
            if (
                type(coverage) is not dict
                or coverage.get("coverage_start") != request.query_window_start
                or coverage.get("coverage_end") != request.query_window_end
                or coverage.get("complete") is not True
                or type(coverage.get("page_count")) is not int
                or coverage["page_count"] < 1
                or type(coverage.get("cursor_chain_sha256")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", coverage["cursor_chain_sha256"]) is None
                or instant(coverage.get("revision_ledger_through")) < instant(request.query_window_end)
                or instant(coverage["revision_ledger_through"]) > instant(request.knowledge_cutoff)
                or instant(coverage.get("publisher_available_at")) > instant(request.knowledge_cutoff)
            ):
                raise LedgerError("PHASE_TERMINAL_COVERAGE_INCOMPLETE")
            physical_value = None
            event_fingerprint = None
            commit_digest = None
            fill_quantity = 0
            terminal_kind = "AUCTION_NO_EVENT_FINAL"
        else:
            raise LedgerError("PHASE_TERMINAL_OUTCOME_INVALID")

        progress = _partial_progress_for(order)
        prior_filled = progress.get("filled_quantity")
        prior_remaining = progress.get("remaining_quantity")
        if (
            type(prior_filled) is not int or prior_filled < 0
            or type(prior_remaining) is not int or prior_remaining <= 0
            or prior_filled + prior_remaining + progress.get("cancelled_quantity", -1) != terms.quantity
        ):
            raise LedgerError("PHASE_TERMINAL_PROGRESS_INVALID")
        if fill_quantity > prior_remaining:
            raise LedgerError("PHASE_TERMINAL_PROGRESS_INVALID")
        remaining_after_fill = prior_remaining - fill_quantity
        if remaining_after_fill <= 0:
            raise LedgerError("PHASE_TERMINAL_NOT_REQUIRED")
        terminal_state = (
            "EXPIRED_PARTIAL"
            if prior_filled + fill_quantity > 0
            else "NO_EVENT" if outcome == "NO_EVENT"
            else "EXPIRED_UNFILLED"
        )
        revision = {
            "provider_contract_id": evidence.get("provider_contract_id"),
            "issuer_id": evidence.get("issuer_id"),
            "source_record_id": evidence.get("source_record_id"),
            "source_revision_id": evidence.get("source_revision_id"),
            "source_revision_parent_sha256": evidence.get("source_revision_parent_sha256"),
            "raw_payload_sha256": evidence.get("raw_payload_sha256"),
            "rights_evidence_id": evidence.get("rights_evidence_id"),
            "source_evidence_refs": evidence.get("source_evidence_refs"),
        }
        capability_projection = {
            "provider_contract_id": evidence.get("provider_contract_id"),
            "request_digest": request.request_digest,
            "evidence_digest": evidence_dto.evidence_digest,
            "qualification": "QUALIFIED",
        }
        return {
            "schema_id": PAPER_PHASE_TERMINAL_V2_SCHEMA_ID,
            "terminal_kind": terminal_kind,
            "terminal_state": terminal_state,
            "phase_id": terms.phase_id,
            "phase_endpoint": endpoint_text,
            "order_id": order_id,
            "accepted_sequence": order.get("phase_accept_sequence"),
            "phase_manifest_digest": source["phase_manifest_digest"],
            "execution_policy_digest": policy_digest,
            "terms_digest": terms_digest,
            "request_digest": request.request_digest,
            "evidence_digest": evidence_dto.evidence_digest,
            "source_revision_digest": hashlib.sha256(canonical(revision).encode("utf-8")).hexdigest(),
            "capability_binding_digest": hashlib.sha256(canonical(capability_projection).encode("utf-8")).hexdigest(),
            "physical_identity": physical_value,
            "event_fingerprint": event_fingerprint,
            "phase_commit_digest": commit_digest,
            "prior_progress_digest": hashlib.sha256(canonical(progress).encode("utf-8")).hexdigest(),
            "prior_filled_quantity": prior_filled,
            "prior_remaining_quantity": prior_remaining,
            "fill_quantity": fill_quantity,
            "cancelled_quantity": remaining_after_fill,
        }
    except LedgerError:
        raise
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise LedgerError("PHASE_TERMINAL_PROOF_INVALID") from exc


def _phase_terminal_projection_v2(request, evidence):
    """Persist only the immutable digest projection of a `/13` proof.

    The capability remains process-local.  The canonical source proof lives
    in the command's evidence field so the original Session/backup decoder can
    verify it after restart without recreating authority.
    """
    from aq_next.data.paper_phase_evidence import (
        CanonicalPhaseOrderTerminalEvidenceV2,
        PhaseOrderTerminalEvidenceRequestV2,
    )

    if (
        type(request) is not PhaseOrderTerminalEvidenceRequestV2
        or type(evidence) is not CanonicalPhaseOrderTerminalEvidenceV2
        or evidence.as_dict().get("request_digest") != request.request_digest
    ):
        raise LedgerError("PHASE_TERMINAL_PROOF_INVALID")
    return {
        "schema_id": "AQN-PAPER-PHASE-TERMINAL-PROJECTION/2",
        "terminal_kind": request.terminal_kind,
        "request_digest": request.request_digest,
        "evidence_digest": evidence.evidence_digest,
    }


def _verify_paf_terminal_event_set(request, evidence, *, order_id, command_rows):
    """Require every closed-interval PAF event to have an original Ledger claim.

    A terminal source receipt can release only this order's remaining amount;
    it cannot silently skip an event that the existing phase matcher has not
    processed for this order.  We intentionally fail closed when source event
    identities cannot be reconciled to immutable `/9` commit receipts.
    """
    value = evidence.as_dict()
    finality = value.get("session_finality")
    if request.terminal_kind != "PAF_SESSION_FINALITY":
        return
    if type(finality) is not dict:
        raise LedgerError("PHASE_TERMINAL_EVENT_SET_INVALID")
    fields = {
        "schema_id", "session_id", "finality_state", "coverage_start", "coverage_end",
        "coverage_end_inclusive", "endpoint_event_semantics", "complete", "no_more_events",
        "revision_ledger_through", "revision_ledger_through_inclusive", "publisher_available_at",
        "finalized_at", "event_set_digest", "event_set_ref", "event_identities",
    }
    target = date.fromisoformat(request.target_date)
    expected_start = max(
        instant(request.accepted_at),
        datetime.combine(target, time(15, 5), SHANGHAI),
    )
    endpoint = datetime.combine(target, time(15, 30), SHANGHAI)
    refs = value.get("source_evidence_refs")
    identities = finality.get("event_identities")
    if (
        set(finality) != fields
        or finality.get("schema_id") != "AQN-PAPER-PAF-SESSION-FINALITY/2"
        or finality.get("finality_state") != "SOURCE_SESSION_FINAL"
        or finality.get("coverage_end_inclusive") is not True
        or finality.get("endpoint_event_semantics") != "INCLUDES_EXACT_15_30"
        or finality.get("revision_ledger_through_inclusive") is not True
        or finality.get("complete") is not True
        or finality.get("no_more_events") is not True
        or instant(finality.get("coverage_start")) != expected_start
        or instant(finality.get("coverage_end")) != endpoint
        or instant(finality.get("revision_ledger_through")) < endpoint
        or instant(finality.get("finalized_at")) <= endpoint
        or type(refs) is not dict
        or type(refs.get("query_page_refs")) is not list
        or finality.get("event_set_ref") not in refs["query_page_refs"]
        or type(identities) is not list
    ):
        raise LedgerError("PHASE_TERMINAL_EVENT_SET_INVALID")
    normalized = []
    seen = set()
    for item in identities:
        if type(item) is not dict or set(item) != {"event_fingerprint", "event_at"}:
            raise LedgerError("PHASE_TERMINAL_EVENT_SET_INVALID")
        fingerprint, event_at = item["event_fingerprint"], instant(item["event_at"])
        if (
            type(fingerprint) is not str or re.fullmatch(r"[0-9a-f]{64}", fingerprint) is None
            or event_at < expected_start or event_at > endpoint
        ):
            raise LedgerError("PHASE_TERMINAL_EVENT_SET_INVALID")
        pair = (event_at, fingerprint)
        if pair in seen:
            raise LedgerError("PHASE_TERMINAL_EVENT_SET_INVALID")
        seen.add(pair)
        normalized.append({
            "event_fingerprint": fingerprint,
            "event_at": instant(item["event_at"]).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        })
    expected_order = sorted(normalized, key=lambda item: (instant(item["event_at"]), item["event_fingerprint"]))
    if normalized != expected_order or hashlib.sha256(canonical(normalized).encode("utf-8")).hexdigest() != finality.get("event_set_digest"):
        raise LedgerError("PHASE_TERMINAL_EVENT_SET_INVALID")

    processed = set()
    for row_key, body, result_body in command_rows:
        try:
            command = json.loads(body)
            receipt = json.loads(result_body)
            payload = command.get("payload") if type(command) is dict else None
            commit = payload.get("phase_commit_v2") if type(payload) is dict else None
            if (
                type(payload) is not dict or payload.get("action") != "CONFIRM_PHASE_V2"
                or payload.get("order_id") != order_id or type(commit) is not dict
            ):
                continue
            evidence_projection = payload.get("evidence")
            source_event = (
                evidence_projection.get("canonical_phase_evidence", {}).get("event")
                if type(evidence_projection) is dict else None
            )
            if type(source_event) is dict:
                processed.add((instant(source_event.get("event_at")), commit.get("event_fingerprint")))
        except Exception as exc:
            raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID") from exc
    if seen.difference(processed):
        raise LedgerError("PHASE_TERMINAL_UNPROCESSED_EVENT_IDENTITIES")


def _phase_v2_no_event_projection(request, evidence_dto):
    from aq_next.data.paper_phase_evidence import CanonicalPhaseEvidence, PhaseEvidenceRequest

    if type(request) is not PhaseEvidenceRequest or type(evidence_dto) is not CanonicalPhaseEvidence:
        raise LedgerError("PHASE_RESOLUTION_REQUIRED")
    evidence = evidence_dto.as_dict()
    if evidence.get("outcome") != "NO_EVENT" or evidence.get("request_digest") != request.request_digest:
        raise LedgerError("PHASE_TERMINAL_OUTCOME_INVALID")
    return {
        "kind": "PHASE_TERMINAL_NO_EVENT",
        "canonical_request": request.as_dict(),
        "canonical_phase_evidence": evidence,
    }


def _phase_v2_confirmation_history_projection(
    order_id, order, terms, manifest, request_body, payload, receipt, *,
    prior_consumed,
):
    try:
        expected_payload_shapes = {
            frozenset({
                "action", "order_id", "evidence", "phase_commit_v2",
                "phase_manifest_digest", "execution_policy_digest",
            }),
            frozenset({
                "action", "order_id", "evidence", "phase_commit_v2",
                "phase_terminal_v2", "phase_manifest_digest", "execution_policy_digest",
            }),
        }
        if (
            type(request_body) is not dict
            or set(request_body) != {"payload", "expected_version"}
            or type(payload) is not dict
            or frozenset(payload) not in expected_payload_shapes
            or payload.get("action") != "CONFIRM_PHASE_V2"
            or payload.get("order_id") != order_id
            or type(payload.get("evidence")) is not dict
            or type(payload.get("phase_commit_v2")) is not dict
            or type(receipt) is not dict
            or receipt.get("order_id") != order_id
            or receipt.get("version") != request_body["expected_version"] + 1
            or type(receipt.get("result")) is not dict
            or type(receipt.get("fill_progress")) is not dict
        ):
            raise ValueError
        evidence_projection = payload["evidence"]
        request_value = evidence_projection.get("canonical_request")
        evidence_value = evidence_projection.get("canonical_phase_evidence")
        commit = payload["phase_commit_v2"]
        exact_commit_fields = {
            "schema_id", "phase_id", "submission_phase_id", "physical_identity",
            "source_revision", "accepted_sequence", "capacity_scope", "event_capacity",
            "allocated_capacity", "fill_quantity", "price", "event_fingerprint",
            "evidence_digest", "request_digest", "capability_binding_digest",
        }
        if (
            type(request_value) is not dict or type(evidence_value) is not dict
            or frozenset(commit) not in {
                frozenset(exact_commit_fields),
                frozenset(exact_commit_fields | {"counter_chain"}),
            }
            or payload.get("phase_manifest_digest") != terms.phase_manifest_digest
            or payload.get("execution_policy_digest") != order.get("execution_policy_digest")
        ):
            raise ValueError
        from aq_next.data.paper_phase_evidence import (
            CanonicalPhaseEvidence, PhaseEvidenceRequest,
        )
        request_fields = dict(request_value)
        reading = request_fields.pop("requested_at")
        if type(reading) is not dict or set(reading) != {"lower", "upper", "origin"}:
            raise ValueError
        request = PhaseEvidenceRequest(
            **request_fields,
            requested_at=ClockReading(
                instant(reading["lower"]), instant(reading["upper"]), reading["origin"],
            ),
        )
        if request.as_dict() != request_value or request.request_digest != commit["request_digest"]:
            raise ValueError
        evidence_json = canonical(evidence_value)
        evidence = CanonicalPhaseEvidence(
            evidence_json, commit["evidence_digest"], commit["request_digest"],
        )
        if evidence.as_dict() != evidence_value:
            raise ValueError
        historical_resolution = (request, evidence)
        if "counter_chain" in commit:
            historical_resolution = (request, evidence, commit["counter_chain"])
        projected, expected_commit, _deadline = _phase_v2_financial_projection(
            order_id, order, terms, manifest, historical_resolution,
            historical=True, prior_consumed=prior_consumed,
        )
        if (
            expected_commit != commit
            or projected != evidence_projection
            or receipt.get("result", {}).get("evidence") != projected
            or receipt.get("result", {}).get("fill_quantity") != commit["fill_quantity"]
            or receipt.get("result", {}).get("event_identity")
                != canonical(commit["physical_identity"])
        ):
            raise ValueError
        terminal = payload.get("phase_terminal_v2")
        expected_terminal = None
        if terminal is not None:
            expected_terminal = _phase_v2_terminal_projection(
                order_id, order, terms, manifest, request, evidence,
                phase_commit=expected_commit,
            )
            if terminal != expected_terminal:
                raise ValueError
            if receipt.get("state") != expected_terminal["terminal_state"]:
                raise ValueError
        elif receipt.get("state") not in {"ACCEPTED", "PARTIALLY_FILLED", "FILLED"}:
            raise ValueError
        return projected, commit, request, evidence, expected_terminal
    except LedgerError:
        raise
    except Exception as exc:
        raise LedgerError("PHASE_HISTORY_INVALID") from exc


def _current_minute_bar_provider_contract_ids():
    """Read the current curated adapter registry only on live write paths."""
    try:
        from aq_next.data.paper_market_data import (
            registered_minute_bar_source_provider_contract_ids,
        )

        return set(registered_minute_bar_source_provider_contract_ids())
    except Exception:
        return set()


def _current_daily_fact_adapter_contract_ids():
    """Implemented normalizers only; this never grants source or Paper rights."""
    try:
        from aq_next.data.paper_daily_market_data import supported_daily_fact_provider_contract_ids
        ids = supported_daily_fact_provider_contract_ids()
        if type(ids) is not tuple or any(type(value) is not str or not value for value in ids):
            return set()
        return set(ids)
    except Exception:
        return set()


def _bar_identity_key(instrument_id, target_date, facts):
    if "daily_bar" in facts:
        from aq_next.persistence.daily_open_ledger import daily_identity
        return daily_identity(instrument_id, target_date, facts)
    # /6 physical capacity follows the verified security/day/phase/full-minute
    # interval.  Provider wrappers and their hashes remain provenance; they
    # must not create another copy of the same exchange bar.
    identity = (
        canonical_instrument_identity(instrument_id),
        target_date,
        PARTIAL_BAR_PHASE,
        facts["reference_interval_seconds"],
        facts["bar_start"],
        facts["bar_end"],
    )
    return canonical(list(identity))


def _partial_slot_parts(instrument_id, target_date, evidence):
    """Return a fully evidenced physical bar slot, excluding source identity."""
    try:
        facts = _partial_bar_facts(evidence)
        return tuple(json.loads(_bar_identity_key(instrument_id, target_date, facts)))
    except (KeyError, TypeError, ValueError, LedgerError):
        return None


def _legacy_minute_candidate(instrument_id, target_date, evidence):
    """Find a legacy simulated minute that could be the current /6 bar."""
    if type(evidence) is not dict or evidence.get("execution_mode") != "PAPER_SIMULATION":
        return None
    try:
        identity = _market_event_identity(
            instrument_id, target_date, evidence.get("event_reference"), evidence
        )
    except LedgerError:
        return None
    return (
        canonical_instrument_identity(instrument_id),
        target_date,
        *identity[2:],
    )


def _partial_slot_minute_candidate(slot):
    """Project one reliable /6 slot onto the legacy minute identity for matching."""
    if len(slot) != 6:
        return None
    return (slot[0], slot[1], "PAPER_MINUTE_SLOT", slot[3], slot[5])


def _prior_partial_consumption_for_full_event(state, terms, evidence):
    """Apply existing /6 capacity claims to an older full-order consumer."""
    slot = _partial_slot_parts(terms.instrument_id, terms.target_date, evidence)
    if slot is None:
        candidate = _legacy_minute_candidate(
            terms.instrument_id, terms.target_date, evidence
        )
        if candidate is None:
            return 0, []
        for previous_order in state["orders"].values():
            progress = previous_order.get("fill_progress")
            if type(progress) is not dict:
                continue
            previous_terms = previous_order.get("terms", {})
            if (
                canonical_instrument_identity(previous_terms.get("instrument_id"))
                != candidate[0]
                or previous_terms.get("target_date") != terms.target_date
            ):
                continue
            for observation in progress.get("event_observations", []):
                try:
                    observed_facts = _partial_bar_facts(observation["raw_facts"])
                    observed_slot = tuple(json.loads(_bar_identity_key(
                        previous_terms["instrument_id"],
                        previous_terms["target_date"],
                        observed_facts,
                    )))
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
                if _partial_slot_minute_candidate(observed_slot) == candidate:
                    raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE")
        return 0, []
    try:
        facts = _partial_bar_facts(evidence)
        digest = _bar_facts_digest(facts)
    except LedgerError:
        facts = digest = None
    consumed = 0
    claims = []
    for previous_order in state["orders"].values():
        progress = previous_order.get("fill_progress")
        if type(progress) is not dict:
            continue
        previous_terms = previous_order.get("terms", {})
        if (
            canonical_instrument_identity(previous_terms.get("instrument_id")) != slot[0]
            or previous_terms.get("target_date") != slot[1]
        ):
            continue
        for observation in progress.get("event_observations", []):
            try:
                observed_facts = _partial_bar_facts(observation["raw_facts"])
                observed_slot = _bar_identity_key(
                    previous_terms["instrument_id"], previous_terms["target_date"], observed_facts
                )
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
            if observed_slot != canonical(list(slot)):
                continue
            if facts is None:
                raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE")
            if observation.get("raw_facts_digest") != digest:
                raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
            claims.extend(binding["simulation_quantity"] for binding in observation["bindings"])
            consumed += sum(
                fill["quantity"] for fill in progress["fills"]
                if fill["event_identity"] == observation["event_identity"]
            )
    return consumed, claims


def canonical_instrument_identity(instrument_id: object) -> str:
    """Normalize explicitly supported account and market-data symbol forms.

    This is an identity helper only: it does not certify that the instrument
    belongs to a supported exchange, is listed, or is eligible to trade.
    """
    if type(instrument_id) is not str:
        return ""
    value = instrument_id.strip().upper()
    pieces = value.split(".")
    if (
        len(pieces) == 3 and pieces[0] == "CN"
        and pieces[1] in {"SH", "SZ", "BJ"}
        and len(pieces[2]) == 6 and pieces[2].isdigit()
    ):
        return f"CN.{pieces[1]}.{pieces[2]}"
    if (
        len(pieces) == 2 and len(pieces[0]) == 6
        and pieces[0].isdigit() and pieces[1] in {"SH", "SZ", "BJ"}
    ):
        return f"CN.{pieces[1]}.{pieces[0]}"
    return instrument_id


def _canonical_instrument_id(instrument_id):
    """Compatibility wrapper for internal partial-bar identity comparisons."""
    return canonical_instrument_identity(instrument_id)


def _partial_resource_commitment(terms, resource, execution_policy_digest):
    body = {
        "schema": "PAPER_PARTIAL_RESOURCE_COMMITMENT@1",
        "initial_cash": _money_text(resource.cash),
        "initial_shares": resource.shares,
        "resources_origin": resource.provenance,
        "terms_digest": hashlib.sha256(canonical(terms.persisted()).encode()).hexdigest(),
        "execution_policy_digest": execution_policy_digest,
    }
    return {**body, "digest": hashlib.sha256(canonical(body).encode()).hexdigest()}


def _validate_partial_resource_commitment(order):
    commitment = order.get("partial_resource_commitment")
    expected_keys = {
        "schema", "initial_cash", "initial_shares", "resources_origin",
        "terms_digest", "execution_policy_digest", "digest",
    }
    terms = order.get("terms")
    if (
        type(commitment) is not dict or set(commitment) != expected_keys
        or type(terms) is not dict
        or commitment.get("schema") != "PAPER_PARTIAL_RESOURCE_COMMITMENT@1"
    ):
        raise LedgerError("PARTIAL_RESOURCE_COMMITMENT_INVALID")
    try:
        initial_cash = money(commitment["initial_cash"])
    except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
        raise LedgerError("PARTIAL_RESOURCE_COMMITMENT_INVALID") from None
    body = {key: value for key, value in commitment.items() if key != "digest"}
    expected_shares = terms.get("quantity") if terms.get("side") == "SELL" else 0
    if (
        commitment["initial_cash"] != _money_text(initial_cash)
        or type(commitment["initial_shares"]) is not int
        or terms.get("side") not in {"BUY", "SELL"}
        or commitment["initial_shares"] != expected_shares
        or type(commitment["resources_origin"]) is not str
        or not commitment["resources_origin"]
        or commitment["resources_origin"] != order.get("resources_origin")
        or commitment["terms_digest"] != hashlib.sha256(canonical(terms).encode()).hexdigest()
        or commitment["execution_policy_digest"] != order.get("execution_policy_digest")
        or type(commitment["digest"]) is not str
        or commitment["digest"] != hashlib.sha256(canonical(body).encode()).hexdigest()
    ):
        raise LedgerError("PARTIAL_RESOURCE_COMMITMENT_INVALID")
    return commitment


def _stable_market_source(evidence):
    source = evidence.get("source_provider")
    if type(source) is str and source.strip() == source and source:
        return source
    return "LEGACY_SOURCE_UNSPECIFIED"


def _bar_facts_digest(facts):
    if "daily_bar" in facts:
        from aq_next.persistence.daily_open_ledger import daily_facts_digest
        return daily_facts_digest(facts)
    # Provider IDs and provider-specific payload hashes are source lineage,
    # not facts about the physical exchange bar.  Keep them in the durable
    # observation's source_observations while comparing only common bar facts.
    physical_facts = {
        key: value for key, value in facts.items()
        if key not in {"source_provider", "source_quote_hash"}
    }
    return hashlib.sha256(canonical(physical_facts).encode()).hexdigest()


def _partial_progress_for(order):
    """Return and validate one partial fill progress object for internal use."""
    progress = order.get("fill_progress")
    if type(progress) is not dict:
        raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
    return progress


def _participation_rate(raw):
    if type(raw) is not str or not raw or raw != raw.strip() or "e" in raw.lower():
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
    try:
        value = Decimal(raw)
    except (ArithmeticError, ValueError):
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID") from None
    if (
        not value.is_finite() or value <= 0 or value > 1
        or format(value, "f") != raw
        or len(value.as_tuple().digits) > MAX_PARTIAL_BAR_NUMBER_DIGITS
        or value.as_tuple().exponent < -MAX_PARTIAL_BAR_NUMBER_DIGITS
    ):
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
    return value


def _floor_participation_capacity(source_volume: int, rate: Decimal) -> int:
    """Compute floor(volume * rate) exactly without Decimal context rounding."""
    if type(source_volume) is not int or source_volume < 0 or not isinstance(rate, Decimal):
        raise LedgerError("PARTIAL_FILL_CAPACITY_INVALID")
    if len(str(source_volume)) > MAX_PARTIAL_BAR_NUMBER_DIGITS:
        raise LedgerError("PARTIAL_FILL_CAPACITY_INVALID")
    parts = rate.as_tuple()
    coefficient = int("".join(str(digit) for digit in parts.digits) or "0")
    if parts.exponent >= 0:
        numerator, denominator = coefficient * (10 ** parts.exponent), 1
    else:
        numerator, denominator = coefficient, 10 ** (-parts.exponent)
    return source_volume * numerator // denominator


def _validate_partial_progress_order(order):
    """Validate the append-only partial-fill projection before save and restore."""
    terms = order.get("terms")
    if type(terms) is not dict:
        raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
    fill_policy_id = terms.get("fill_policy_id")
    daily = fill_policy_id == PAPER_DAILY_OPEN_PARTIAL_FILL
    progress = order.get("fill_progress")
    if fill_policy_id is None:
        if progress is not None:
            raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
        return None
    phase_v2 = (
        terms.get("phase_order_contract_id") == PAPER_PHASE_ORDER_CONTRACT_ID
        and terms.get("phase_id") in PAPER_PHASE_V2_IDS
    )
    observations_name = "phase_observations" if phase_v2 else "event_observations"
    progress_keys = {
        "filled_quantity", "remaining_quantity", "cancelled_quantity",
        "cumulative_gross", "cumulative_fees", "cumulative_fee_lines",
        "fills", observations_name,
    }
    if (fill_policy_id not in {PAPER_PARTIAL_FILL, PAPER_DAILY_OPEN_PARTIAL_FILL}
            or type(progress) is not dict or set(progress) != progress_keys
            or daily and (
                phase_v2 or terms.get("timing_policy_id") != DAILY_NEXT_OPEN_TIMING
                or terms.get("simulation_closeout_policy_id") != PAPER_DAILY_OPEN_CLOSEOUT
            )):
        raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
    original_quantity = terms.get("quantity")
    for field in ("filled_quantity", "remaining_quantity", "cancelled_quantity"):
        if type(progress.get(field)) is not int or progress[field] < 0:
            raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
    filled = progress["filled_quantity"]
    remaining = progress["remaining_quantity"]
    cancelled = progress["cancelled_quantity"]
    if (
        type(original_quantity) is not int or original_quantity <= 0
        or filled + remaining + cancelled != original_quantity
    ):
        raise LedgerError("PARTIAL_FILL_QUANTITY_CONSERVATION")
    state = order.get("state")
    if (
        state in TERMINAL and remaining != 0
        or state == "FILLED" and filled != original_quantity
        or state == "PARTIALLY_FILLED" and (filled <= 0 or remaining <= 0)
        or state == "EXPIRED_PARTIAL" and filled <= 0
        or state == "EXPIRED_UNFILLED" and filled != 0
        or state == "NO_EVENT" and filled != 0
    ):
        raise LedgerError("PARTIAL_FILL_STATE_INVALID")
    try:
        cumulative_gross = money(progress["cumulative_gross"])
        cumulative_fees = money(progress["cumulative_fees"])
    except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
        raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID") from None
    cumulative_lines = progress.get("cumulative_fee_lines")
    if type(cumulative_lines) is not dict:
        raise LedgerError("PARTIAL_FILL_FEE_LINES_INVALID")
    try:
        normalized_cumulative_lines = {
            line_id: money(amount)
            for line_id, amount in cumulative_lines.items()
            if type(line_id) is str and line_id
        }
    except (TypeError, ValueError, ArithmeticError, LedgerError):
        raise LedgerError("PARTIAL_FILL_FEE_LINES_INVALID") from None
    if (
        len(normalized_cumulative_lines) != len(cumulative_lines)
        or sum(normalized_cumulative_lines.values(), Decimal(0)) != cumulative_fees
        or (filled == 0 and (cumulative_gross != 0 or cumulative_fees != 0 or cumulative_lines))
        or (filled > 0 and not cumulative_lines)
    ):
        raise LedgerError("PARTIAL_FILL_FEE_LINES_INVALID")

    observations = progress.get(observations_name)
    if type(observations) is not list:
        raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
    if daily and (len(observations) > 1 or observations and order.get("state") not in TERMINAL):
        raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
    observations_by_identity = {}
    if phase_v2:
        from aq_next.data.paper_phase_evidence import (
            CanonicalPhaseEvidence,
            PhaseEvidenceRequest,
            _physical_facts_digest,
            canonical_phase_physical_identity,
        )

        observation_keys = {
            "event_identity", "physical_identity", "event_fingerprint",
            "phase_commit_v2", "canonical_request", "canonical_phase_evidence",
            "occurred_at", "available_at", "confirmed_at", "price",
        }
        commit_keys = {
            "schema_id", "phase_id", "submission_phase_id", "physical_identity",
            "source_revision", "accepted_sequence", "capacity_scope", "event_capacity",
            "allocated_capacity", "fill_quantity", "price", "event_fingerprint",
            "evidence_digest", "request_digest", "capability_binding_digest",
        }
        commit_keys_with_counter_chain = commit_keys | {"counter_chain"}
        expected_submission = (
            "FIXED_PRICE_ACCEPTANCE"
            if terms.get("phase_id") == "FIXED_PRICE_MATCH"
            else terms.get("phase_id")
        )
        for observation in observations:
            if type(observation) is not dict or set(observation) != observation_keys:
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            request_value = observation.get("canonical_request")
            evidence_value = observation.get("canonical_phase_evidence")
            commit = observation.get("phase_commit_v2")
            if (
                type(request_value) is not dict
                or type(evidence_value) is not dict
                or type(commit) is not dict
                or frozenset(commit) not in {
                    frozenset(commit_keys), frozenset(commit_keys_with_counter_chain),
                }
            ):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            try:
                request_fields = dict(request_value)
                reading = request_fields.pop("requested_at")
                if type(reading) is not dict or set(reading) != {"lower", "upper", "origin"}:
                    raise ValueError
                request = PhaseEvidenceRequest(
                    **request_fields,
                    requested_at=ClockReading(
                        instant(reading["lower"]), instant(reading["upper"]), reading["origin"],
                    ),
                )
                evidence_json = canonical(evidence_value)
                evidence = CanonicalPhaseEvidence(
                    evidence_json, commit["evidence_digest"], commit["request_digest"],
                )
                identity = tuple(canonical_phase_physical_identity(evidence))
                fingerprint = _physical_facts_digest(evidence.as_dict())
                event = evidence_value["event"]
                event_at = instant(event["event_at"])
                available_at = instant(observation["available_at"])
                confirmed_at = instant(observation["confirmed_at"])
                price = money(observation["price"])
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID") from None
            identity_text = canonical(list(identity))
            expected_phase = terms.get("phase_id")
            scope = event.get("volume_evidence", {}).get("scope_kind")
            counter_scope = scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
            if counter_scope:
                try:
                    _phase_v2_counter_chain_projection(
                        None, request, evidence,
                        historical_chain=commit.get("counter_chain"),
                    )
                except LedgerError:
                    raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID") from None
            elif "counter_chain" in commit:
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            if (
                request.as_dict() != request_value
                or evidence.as_dict() != evidence_value
                or observation["event_identity"] != identity_text
                or observation["physical_identity"] != list(identity)
                or observation["event_fingerprint"] != fingerprint
                or commit.get("schema_id") != PAPER_PHASE_COMMIT_V2_SCHEMA_ID
                or commit.get("phase_id") != expected_phase
                or commit.get("submission_phase_id") != expected_submission
                or commit.get("physical_identity") != list(identity)
                or commit.get("accepted_sequence") != order.get("phase_accept_sequence")
                or commit.get("capacity_scope") != scope
                or scope not in {
                    "AUCTION_TOTAL_SHARE", "FIXED_NONOVERLAP_INCREMENT_SHARE",
                    "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
                }
                or (counter_scope and expected_phase != "FIXED_PRICE_MATCH")
                or type(commit.get("event_capacity")) is not int
                or commit["event_capacity"] < 0
                or type(commit.get("allocated_capacity")) is not int
                or not 0 <= commit["allocated_capacity"] <= commit["event_capacity"]
                or commit.get("fill_quantity") != commit.get("allocated_capacity")
                or commit.get("event_fingerprint") != fingerprint
                or commit.get("request_digest") != request.request_digest
                or request.request_digest != commit.get("request_digest")
                or request.phase_id != expected_phase
                or request.order_id != order.get("order_id")
                or request.execution_policy_digest != order.get("execution_policy_digest")
                or commit.get("price") != format(price, "f")
                or price != money(event["price_evidence"]["price"])
                or observation["occurred_at"] != instant(event["event_at"]).astimezone(SHANGHAI).isoformat()
                or available_at < event_at
                or available_at > confirmed_at
                or confirmed_at < event_at
            ):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            for digest_field in ("evidence_digest", "request_digest", "event_fingerprint", "capability_binding_digest"):
                digest_value = commit.get(digest_field)
                if type(digest_value) is not str or re.fullmatch(r"[0-9a-f]{64}", digest_value) is None:
                    raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            if identity_text in observations_by_identity:
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            observations_by_identity[identity_text] = observation

    observation_keys = {
        "event_identity", "raw_facts", "raw_facts_digest", "bindings", "source_observations",
    }
    source_observation_keys = {"source_provider", "source_quote_hash", "available_at"}
    binding_keys = {
        "order_id", "policy_id", "capacity_policy_id", "closeout_policy_id",
        "policy_digest", "limit_price", "order_quantity", "participation_rate",
        "simulation_quantity", "available_at",
    }
    for observation in (() if phase_v2 else observations):
        if type(observation) is not dict or set(observation) != observation_keys:
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
        identity = observation["event_identity"]
        facts = observation["raw_facts"]
        if type(identity) is not str or not identity or type(facts) is not dict:
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
        try:
            canonical_facts = _partial_bar_facts(facts)
            if ("daily_bar" in canonical_facts) != daily:
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            expected_identity = _bar_identity_key(terms["instrument_id"], terms["target_date"], canonical_facts)
            expected_digest = _bar_facts_digest(canonical_facts)
        except (KeyError, TypeError, ValueError, LedgerError):
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID") from None
        if (
            canonical(facts) != canonical(canonical_facts)
            or identity != expected_identity
            or observation["raw_facts_digest"] != expected_digest
            or identity in observations_by_identity
        ):
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
        bindings = observation["bindings"]
        if type(bindings) is not list or not bindings:
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
        sources = observation["source_observations"]
        if type(sources) is not list or not sources:
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
        seen_sources = set()
        raw_source = (facts["source_provider"], facts["source_quote_hash"])
        source_pairs = set()
        for source in sources:
            if type(source) is not dict or set(source) != source_observation_keys:
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            provider, quote_hash = source["source_provider"], source["source_quote_hash"]
            try:
                source_available_at = instant(source["available_at"])
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID") from None
            source_key = canonical(source)
            if (
                source_key in seen_sources
                or type(provider) is not str or not provider or provider != provider.strip()
                or type(quote_hash) is not str or not quote_hash.strip()
                or source_available_at < instant(canonical_facts["bar_end"])
            ):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            seen_sources.add(source_key)
            source_pairs.add((provider, quote_hash))
        if raw_source not in source_pairs:
            raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
        seen_bindings = set()
        for binding in bindings:
            if type(binding) is not dict or set(binding) != binding_keys:
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            try:
                rate = _participation_rate(binding["participation_rate"])
                limit_price = money(binding["limit_price"])
                available_at = instant(binding["available_at"])
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID") from None
            digest = binding["policy_digest"]
            capacity = binding["simulation_quantity"]
            binding_key = canonical(binding)
            if (
                binding_key in seen_bindings
                or binding["order_id"] != order.get("order_id")
                or binding["policy_id"] != fill_policy_id
                or binding["capacity_policy_id"] != (
                    PAPER_DAILY_VOLUME_PARTICIPATION if daily else PAPER_MINUTE_PARTICIPATION
                )
                or binding["closeout_policy_id"] != (
                    PAPER_DAILY_OPEN_CLOSEOUT if daily else PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                )
                or binding["policy_digest"] != order.get("execution_policy_digest")
                or type(digest) is not str or len(digest) != 64
                or any(char not in "0123456789abcdef" for char in digest)
                or type(binding["order_quantity"]) is not int
                or binding["order_quantity"] != original_quantity
                or limit_price <= 0
                or limit_price != money(terms["limit_price"])
                or type(capacity) is not int or capacity < 0
                or capacity != _floor_participation_capacity(facts["source_volume"], rate)
                or available_at < instant(facts["bar_end"])
            ):
                raise LedgerError("PARTIAL_FILL_OBSERVATIONS_INVALID")
            seen_bindings.add(binding_key)
        observations_by_identity[identity] = observation

    fills = progress.get("fills")
    if type(fills) is not list:
        raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")
    if daily and len(fills) > 1:
        raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")
    fill_keys = {
        "event_identity", "raw_facts_digest", "quantity", "price", "gross", "fees", "cost_basis",
        "fee_lines", "cumulative_quantity", "cumulative_gross", "cumulative_fees",
        "cumulative_fee_lines", "occurred_at", "available_at", "confirmed_at",
    }
    running_quantity = 0
    running_gross = Decimal(0)
    running_fees = Decimal(0)
    running_lines = {}
    previous_line_ids = None
    for fill in fills:
        if type(fill) is not dict or set(fill) != fill_keys:
            raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")
        try:
            price = money(fill["price"])
            gross = money(fill["gross"])
            fees = money(fill["fees"])
            cost_basis = money(fill["cost_basis"])
            delta_lines_raw = fill["fee_lines"]
            cumulative_lines_raw = fill["cumulative_fee_lines"]
            delta_lines = {
                line_id: money(amount)
                for line_id, amount in delta_lines_raw.items()
                if type(line_id) is str and line_id
            } if type(delta_lines_raw) is dict else None
            fill_cumulative_lines = {
                line_id: money(amount)
                for line_id, amount in cumulative_lines_raw.items()
                if type(line_id) is str and line_id
            } if type(cumulative_lines_raw) is dict else None
            occurred = instant(fill["occurred_at"])
            available = instant(fill["available_at"])
            confirmed = instant(fill["confirmed_at"])
        except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
            raise LedgerError("PARTIAL_FILL_RECORDS_INVALID") from None
        quantity = fill["quantity"]
        identity = fill["event_identity"]
        observation = observations_by_identity.get(identity)
        if (
            type(quantity) is not int or quantity <= 0
            or gross != price * quantity
            or cost_basis < 0
            or terms.get("side") == "BUY" and cost_basis != 0
            or type(delta_lines_raw) is not dict or delta_lines is None
            or len(delta_lines) != len(delta_lines_raw)
            or type(cumulative_lines_raw) is not dict or fill_cumulative_lines is None
            or len(fill_cumulative_lines) != len(cumulative_lines_raw)
            or sum(delta_lines.values(), Decimal(0)) != fees
            or previous_line_ids is not None and set(delta_lines) != previous_line_ids
            or observation is None
            or fill["raw_facts_digest"] != (
                observation["event_fingerprint"] if phase_v2
                else observation["raw_facts_digest"]
            )
            or price != money(
                observation["price"] if phase_v2 else observation["raw_facts"]["price"]
            )
            or occurred.isoformat() != (
                observation["occurred_at"] if phase_v2
                else observation["raw_facts"]["occurred_at"]
            )
            or available < (
                instant(observation["occurred_at"]) if phase_v2
                else instant(observation["raw_facts"]["bar_end"])
            )
            or available > confirmed
            or confirmed < occurred
            or phase_v2 and fill["quantity"] > observation["phase_commit_v2"]["fill_quantity"]
        ):
            raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")
        previous_line_ids = set(delta_lines)
        running_quantity += quantity
        running_gross += gross
        running_fees += fees
        for line_id, amount in delta_lines.items():
            running_lines[line_id] = running_lines.get(line_id, Decimal(0)) + amount
        if (
            type(fill["cumulative_quantity"]) is not int
            or fill["cumulative_quantity"] != running_quantity
            or money(fill["cumulative_gross"]) != running_gross
            or money(fill["cumulative_fees"]) != running_fees
            or fill_cumulative_lines != running_lines
        ):
            raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")
    if (
        running_quantity != filled
        or running_gross != cumulative_gross
        or running_fees != cumulative_fees
        or running_lines != normalized_cumulative_lines
    ):
        raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")
    if phase_v2:
        consumed_by_identity = {}
        for fill in fills:
            consumed_by_identity[fill["event_identity"]] = (
                consumed_by_identity.get(fill["event_identity"], 0) + fill["quantity"]
            )
        if any(
            consumed_by_identity.get(identity, 0) != observation["phase_commit_v2"]["fill_quantity"]
            for identity, observation in observations_by_identity.items()
        ):
            raise LedgerError("PARTIAL_FILL_RECORDS_INVALID")

    state = order.get("state")
    if state == "FILLED":
        valid_state = filled == original_quantity and remaining == 0 and cancelled == 0
    elif state in {"CANCELLED", "REPLACED", "EXPIRED_PARTIAL"}:
        valid_state = remaining == 0 and cancelled == original_quantity - filled
        if state == "EXPIRED_PARTIAL":
            valid_state = valid_state and filled > 0
    elif state == "EXPIRED_UNFILLED":
        valid_state = filled == 0 and remaining == 0 and cancelled == original_quantity
    elif state == "NO_EVENT":
        valid_state = filled == 0 and remaining == 0 and cancelled == original_quantity
    elif state in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}:
        valid_state = remaining > 0 and cancelled == 0
        if state == "PARTIALLY_FILLED":
            valid_state = valid_state and filled > 0
        if state == "ACCEPTED":
            valid_state = valid_state and filled == 0
    else:
        valid_state = False
    if not valid_state:
        raise LedgerError("PARTIAL_FILL_STATE_INVALID")
    if remaining == 0 and state not in TERMINAL:
        raise LedgerError("PARTIAL_FILL_STATE_INVALID")
    return progress


def _record_partial_bar_observation(order, terms, evidence, capability):
    if (
        canonical_instrument_identity(evidence.get("instrument_id"))
        != canonical_instrument_identity(terms.instrument_id)
    ):
        raise LedgerError("PARTIAL_BAR_INSTRUMENT_MISMATCH")
    facts = _partial_bar_facts(evidence)
    daily = terms.fill_policy_id == PAPER_DAILY_OPEN_PARTIAL_FILL
    if ("daily_bar" in facts) != daily:
        raise LedgerError("PARTIAL_BAR_EVIDENCE_INVALID")
    identity = _bar_identity_key(terms.instrument_id, terms.target_date, facts)
    digest = _bar_facts_digest(facts)
    try:
        rate = _participation_rate(capability["participation_rate"])
        observed_rate = _participation_rate(evidence["participation_rate"])
        available_at = instant(evidence["available_at"])
        start = instant(facts["bar_start"])
        end = instant(facts["bar_end"])
    except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
        raise LedgerError("PARTIAL_BAR_EVIDENCE_INVALID") from None
    source_volume = facts["source_volume"]
    capacity = _floor_participation_capacity(source_volume, rate)
    from aq_next.execution.daily_replay_time import acceptance_market_time
    market_accepted = acceptance_market_time(terms, order["accepted_at"]) if daily else instant(order["accepted_at"])
    if (
        observed_rate != rate
        or evidence.get("participation_rate") != capability["participation_rate"]
        or evidence.get("simulation_capacity_policy_id") != capability["capacity_policy_id"]
        or evidence.get("simulation_quantity") != capacity
        or start <= market_accepted
        or (start != instant(order["freeze_at"]) if daily else end >= instant(order["freeze_at"]))
        or available_at < end
        or daily and available_at != instant(facts["daily_bar"]["received_at"])
    ):
        raise LedgerError("PARTIAL_BAR_EVENT_QUALIFICATION_INVALID")
    binding = {
        "order_id": order["order_id"],
        "policy_id": capability["policy_id"],
        "capacity_policy_id": capability["capacity_policy_id"],
        "closeout_policy_id": PAPER_DAILY_OPEN_CLOSEOUT if daily else PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "policy_digest": order.get("execution_policy_digest"),
        "limit_price": format(money(terms.limit_price), "f"),
        "order_quantity": terms.quantity,
        "participation_rate": capability["participation_rate"],
        "simulation_quantity": capacity,
        "available_at": available_at.isoformat(),
    }
    progress = _partial_progress_for(order)
    observation = next(
        (item for item in progress["event_observations"] if item["event_identity"] == identity),
        None,
    )
    source_observation = {
        "source_provider": facts["source_provider"],
        "source_quote_hash": facts["source_quote_hash"],
        "available_at": available_at.isoformat(),
    }
    if observation is None:
        observation = {
            "event_identity": identity,
            "raw_facts": facts,
            "raw_facts_digest": digest,
            "bindings": [],
            "source_observations": [source_observation],
        }
        progress["event_observations"].append(observation)
    elif observation["raw_facts_digest"] != digest:
        raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
    elif canonical(source_observation) not in {
        canonical(item) for item in observation["source_observations"]
    }:
        observation["source_observations"].append(source_observation)
    if canonical(binding) not in {canonical(item) for item in observation["bindings"]}:
        observation["bindings"].append(binding)
    return identity, facts, digest, capacity


def _shared_bar_consumption(state, terms, evidence, identity, *, current_raw_facts=None):
    """Aggregate legacy full fills and /6 fills against one physical minute bar."""
    if terms.fill_policy_id == PAPER_DAILY_OPEN_PARTIAL_FILL:
        from aq_next.persistence.daily_open_ledger import daily_shared_consumption
        return daily_shared_consumption(state, terms, identity, current_raw_facts=current_raw_facts)
    current_raw_digest = _bar_facts_digest(current_raw_facts) if current_raw_facts is not None else None
    # If any /6 observation already names this slot, legacy records that share
    # it must be comparable by verified raw-bar fields, not their old order-bound
    # simulation_quantity or event reference.
    has_partial_observation = False
    for previous_order in state["orders"].values():
        previous_progress = previous_order.get("fill_progress")
        if type(previous_progress) is not dict:
            continue
        previous_terms = OrderTerms(**previous_order["terms"])
        if (
            _canonical_instrument_id(previous_terms.instrument_id)
            != _canonical_instrument_id(terms.instrument_id)
            or previous_terms.target_date != terms.target_date
        ):
            continue
        for item in previous_progress.get("event_observations", []):
            try:
                observed_facts = _partial_bar_facts(item["raw_facts"])
                observed_identity = _bar_identity_key(
                    previous_terms.instrument_id, previous_terms.target_date, observed_facts
                )
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
            if observed_identity == identity:
                has_partial_observation = True
                break
        if has_partial_observation:
            break
    if has_partial_observation and current_raw_digest is None:
        try:
            current_raw_digest = _bar_facts_digest(_partial_bar_facts(evidence))
        except LedgerError:
            raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None

    current_slot = tuple(json.loads(identity))
    current_legacy_minute = _legacy_minute_candidate(
        terms.instrument_id, terms.target_date, evidence
    )
    if current_legacy_minute is None:
        raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE")

    consumed = 0
    partial_capacity_claims = []
    for previous_order in state["orders"].values():
        previous_terms = OrderTerms(**previous_order["terms"])
        if (
            _canonical_instrument_id(previous_terms.instrument_id)
            != _canonical_instrument_id(terms.instrument_id)
            or previous_terms.target_date != terms.target_date
        ):
            continue
        previous_progress = previous_order.get("fill_progress")
        if type(previous_progress) is dict:
            observation = None
            for item in previous_progress.get("event_observations", []):
                try:
                    observed_facts = _partial_bar_facts(item["raw_facts"])
                    observed_identity = _bar_identity_key(
                        previous_terms.instrument_id, previous_terms.target_date, observed_facts
                    )
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
                if observed_identity == identity:
                    observation = item
                    break
            if observation is None:
                continue
            if (
                current_raw_digest is None
                or observation.get("raw_facts_digest") != current_raw_digest
            ):
                raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
            for binding in observation["bindings"]:
                partial_capacity_claims.append(binding["simulation_quantity"])
            consumed += sum(
                fill["quantity"] for fill in previous_progress["fills"]
                if fill["event_identity"] == observation["event_identity"]
            )
            continue
        if previous_order["state"] != "FILLED":
            continue
        previous_evidence = (previous_order.get("result") or {}).get("evidence")
        if type(previous_evidence) is not dict or previous_evidence.get("kind") != "EVENT":
            raise LedgerError("TERMINAL_EVENT_EVIDENCE_INVALID")
        previous_legacy_minute = _legacy_minute_candidate(
            previous_terms.instrument_id,
            previous_terms.target_date,
            previous_evidence,
        )
        if previous_legacy_minute != current_legacy_minute:
            continue
        previous_slot = _partial_slot_parts(
            previous_terms.instrument_id, previous_terms.target_date, previous_evidence
        )
        if previous_slot is None:
            raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE")
        if canonical(list(previous_slot)) != canonical(list(current_slot)):
            raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
        try:
            previous_raw_digest = _bar_facts_digest(_partial_bar_facts(previous_evidence))
        except LedgerError:
            raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
        if current_raw_digest is None or previous_raw_digest != current_raw_digest:
            raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
        if previous_order["state"] == "FILLED":
            consumed += previous_terms.quantity
    return consumed, partial_capacity_claims


def _cancel_partial_remainder(order):
    progress = order.get("fill_progress")
    if type(progress) is not dict:
        return
    remainder = progress["remaining_quantity"]
    progress["cancelled_quantity"] += remainder
    progress["remaining_quantity"] = 0
    order["lot_allocations"] = []


def _money_text(value):
    normalized = money(value).quantize(Decimal("0.01"))
    return format(normalized, "f")


def _signed_money_text(value):
    try:
        normalized = Decimal(value)
    except (TypeError, ValueError, ArithmeticError):
        raise LedgerError("INVALID_MONEY") from None
    if not normalized.is_finite() or normalized != normalized.quantize(Decimal("0.01")):
        raise LedgerError("INVALID_MONEY")
    return format(normalized, ".2f")


def _cumulative_fee_delta(policy, terms, progress, new_gross, new_quantity, evidence):
    calculate = getattr(
        policy,
        "fee_breakdown_for_phase_gross"
        if type(evidence) is dict and evidence.get("kind") == "PHASE_EVENT"
        else "fee_breakdown_for_gross",
        None,
    )
    if not callable(calculate):
        raise LedgerError("PARTIAL_FILL_FEE_POLICY_REQUIRED")
    try:
        total_raw, lines_raw = calculate(
            terms, new_gross, new_quantity, json.loads(canonical(evidence))
        )
    except LedgerError:
        raise
    except Exception as exc:
        raise LedgerError("PARTIAL_FILL_FEE_CALCULATION_FAILED") from exc
    if type(total_raw) is not Decimal or type(lines_raw) is not tuple:
        raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID")
    try:
        total = money(total_raw)
    except (TypeError, ValueError, ArithmeticError, LedgerError):
        raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID") from None
    normalized_lines = {}
    for row in lines_raw:
        if type(row) is not tuple or len(row) != 2:
            raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID")
        line_id, amount_raw = row
        if type(line_id) is not str or not line_id or line_id in normalized_lines or type(amount_raw) is not str:
            raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID")
        try:
            amount = money(amount_raw)
        except (TypeError, ValueError, ArithmeticError, LedgerError):
            raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID") from None
        if format(amount, "f") != amount_raw:
            raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID")
        normalized_lines[line_id] = amount
    if sum(normalized_lines.values(), Decimal(0)) != total or not normalized_lines:
        raise LedgerError("PARTIAL_FILL_FEE_BREAKDOWN_INVALID")

    previous_total = money(progress["cumulative_fees"])
    previous_lines_raw = progress["cumulative_fee_lines"]
    previous_lines = {line_id: money(amount) for line_id, amount in previous_lines_raw.items()}
    if previous_lines and set(previous_lines) != set(normalized_lines):
        raise LedgerError("PARTIAL_FILL_FEE_LINE_SET_CHANGED")
    if total < previous_total:
        raise LedgerError("PARTIAL_FILL_FEE_DECREASED")
    delta_total = total - previous_total
    delta_lines = {}
    for line_id, amount in normalized_lines.items():
        delta = amount - previous_lines.get(line_id, Decimal(0))
        if delta < 0:
            raise LedgerError("PARTIAL_FILL_FEE_DECREASED")
        delta_lines[line_id] = _money_text(delta)
    if sum((money(amount) for amount in delta_lines.values()), Decimal(0)) != delta_total:
        raise LedgerError("PARTIAL_FILL_FEE_DELTA_INVALID")
    return (
        _money_text(total),
        {line_id: _money_text(amount) for line_id, amount in normalized_lines.items()},
        _money_text(delta_total),
        delta_lines,
    )


def _apply_partial_sell_lots(state, order, terms, quantity):
    remaining = quantity
    cost_basis = Decimal(0)
    remaining_allocations = []
    for allocation in order.get("lot_allocations", []):
        lot = next(
            (item for item in state["lots"] if item["order_id"] == allocation["lot_id"]),
            None,
        )
        if lot is None:
            raise LedgerError("RESERVED_LOT_MISSING")
        allocated_quantity = allocation["quantity"]
        take = min(allocated_quantity, remaining)
        if take:
            if lot["quantity"] < take or lot["sellable_date"] > terms.target_date:
                raise LedgerError("INSUFFICIENT_ALLOCATED_LOT")
            lot_quantity_before = lot["quantity"]
            lot_cost_before = money(lot["cost"])
            allocated_cost = (
                lot_cost_before
                if take == lot_quantity_before
                else (lot_cost_before * take / lot_quantity_before).quantize(Decimal("0.01"))
            )
            lot["quantity"] -= take
            lot["cost"] = _money_text(lot_cost_before - allocated_cost)
            cost_basis += allocated_cost
            remaining -= take
            allocated_quantity -= take
        if allocated_quantity:
            remaining_allocations.append(
                dict(lot_id=allocation["lot_id"], quantity=allocated_quantity)
            )
    if remaining:
        raise LedgerError("INSUFFICIENT_SELLABLE")
    order["lot_allocations"] = remaining_allocations
    return money(cost_basis)


def _sell_lot_allocations(state, terms):
    """Allocate one SELL against the currently available lots using Ledger FIFO rules."""
    claimed = {}
    for order in state["orders"].values():
        if order["state"] not in TERMINAL:
            for allocation in order.get("lot_allocations", []):
                claimed[allocation["lot_id"]] = (
                    claimed.get(allocation["lot_id"], 0) + allocation["quantity"]
                )
    partial_mode = terms.fill_policy_id is not None
    target_symbol = (
        canonical_instrument_identity(terms.instrument_id)
        if partial_mode else terms.instrument_id
    )
    remaining = terms.quantity
    allocations = []
    for lot in state["lots"]:
        lot_symbol = (
            canonical_instrument_identity(lot["instrument_id"])
            if partial_mode else lot["instrument_id"]
        )
        if lot_symbol != target_symbol or lot["sellable_date"] > terms.target_date:
            continue
        take = min(remaining, lot["quantity"] - claimed.get(lot["order_id"], 0))
        if take > 0:
            allocations.append(dict(lot_id=lot["order_id"], quantity=take))
            remaining -= take
        if remaining == 0:
            break
    if remaining:
        raise LedgerError("INSUFFICIENT_SELLABLE")
    return allocations


def _remaining_sellable_for_phase_selection(state, terms, *, exclude_order_id=None):
    """Rebuild the same dated, unreserved sellable quantity used by Risk."""
    if terms.side != "SELL":
        return 0
    target = canonical_instrument_identity(terms.instrument_id)
    available = sum(
        lot["quantity"] for lot in state.get("lots", ())
        if canonical_instrument_identity(lot.get("instrument_id")) == target
        and lot.get("sellable_date") <= terms.target_date
    )
    reserved = 0
    for order_id, order in state.get("orders", {}).items():
        if order_id == exclude_order_id or order.get("state") in TERMINAL:
            continue
        other_terms = order.get("terms", {})
        if (
            other_terms.get("side") == "SELL"
            and canonical_instrument_identity(other_terms.get("instrument_id")) == target
        ):
            reserved += sum(
                allocation.get("quantity", 0)
                for allocation in order.get("lot_allocations", ())
            )
    if type(available) is not int or type(reserved) is not int or available < reserved:
        raise LedgerError("PAPER_SELLABLE_POSITION_INVALID")
    return available - reserved


def _apply_full_sell_lots(state, order, terms):
    """Apply the original all-at-once SELL FIFO mutation and return its cost basis."""
    remaining, cost = terms.quantity, Decimal(0)
    for allocation in order["lot_allocations"]:
        lot = next(l for l in state["lots"] if l["order_id"] == allocation["lot_id"])
        take = allocation["quantity"]
        if lot["quantity"] < take or lot["sellable_date"] > terms.target_date:
            raise LedgerError("INSUFFICIENT_ALLOCATED_LOT")
        if take:
            allocated = (
                money(lot["cost"])
                if take == lot["quantity"]
                else (money(lot["cost"]) * take / lot["quantity"]).quantize(Decimal("0.01"))
            )
            lot["cost"] = str(money(lot["cost"]) - allocated)
            lot["quantity"] -= take
            cost += allocated
            remaining -= take
    if remaining:
        raise LedgerError("INSUFFICIENT_SELLABLE")
    return cost


# ``PaperLedgerStore.snapshot()`` returns a *derived* view: on top of the
# persisted state it adds ``available_cash``/``timing_pending`` (and, while a
# command is still awaiting its durability proof, ``execution_status`` and a
# rewritten per-order ``state`` with the original kept in ``recorded_state``).
# Those keys disappear again once the durability observation completes, so the
# same ledger version can hash two different ways.  The session ledger anchor
# must be comparable across time, so it is always computed over the persisted
# subset only.
_DERIVED_STATE_KEYS = frozenset(
    {"available_cash", "timing_pending", "execution_status", "pending_changes", "pending_commit"}
)


def anchor_state(state):
    """Return the persisted, time-stable subset of a ledger snapshot.

    Used by the session ledger anchor.  Without this, a confirmation recorded
    while its durability proof was still pending anchors the transient view,
    and every later status read raises ``PAPER_SESSION_LEDGER_DIVERGED`` even
    though the ledger never diverged.
    """
    view = {key: value for key, value in state.items() if key not in _DERIVED_STATE_KEYS}
    orders = view.get("orders")
    if isinstance(orders, dict):
        normalized = {}
        for order_id, order in orders.items():
            if isinstance(order, dict) and "recorded_state" in order:
                restored = {k: v for k, v in order.items() if k != "recorded_state"}
                restored["state"] = order["recorded_state"]
                order = restored
            normalized[order_id] = order
        view["orders"] = normalized
    return view


def money(value: str | Decimal) -> Decimal:
    if not isinstance(value, (str, Decimal)):
        raise LedgerError("INVALID_MONEY")
    try:
        d = Decimal(value)
        if not d.is_finite() or d < 0 or d != d.quantize(Decimal("0.01")):
            raise LedgerError("INVALID_MONEY")
        return d
    except ArithmeticError as exc:
        raise LedgerError("INVALID_MONEY") from exc


def instant(value: str) -> datetime:
    d = datetime.fromisoformat(value)
    if d.tzinfo is None:
        raise LedgerError("NAIVE_TIME")
    return d


def _daily_open_fixed_contract_fields() -> dict:
    return {
        "schema_id": PAPER_DAILY_OPEN_SIMULATION_CONTRACT,
        "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
        "bar_interval": "1d",
        "price_basis": "RAW",
        "price_rule": "TARGET_DAY_OPEN_IF_LIMIT_ALLOWS",
        "decision_day_rule": "EARLIER_TRADING_DAY",
        "confirmation_rule": "FIRST_QUALIFIED_COMPLETE_TARGET_DAY_BAR",
        "capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
        "physical_identity_policy_id": "CN_INSTRUMENT_TRADING_DAY_RAW_1D_DAILY_OPEN@1",
        "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        "closeout_policy_id": PAPER_DAILY_OPEN_CLOSEOUT,
        "missing_bar_behavior": "AWAIT_EVIDENCE_KEEP_RESERVATIONS_NOTIFY",
        "remaining_behavior": "END_AFTER_FIRST_COMPLETE_BAR_RELEASE_RESERVATIONS",
        "cancellation_rule": "BEFORE_TARGET_DAY_OPEN_ONLY",
        "exchange_queue_priority_claim": "NONE",
    }


def daily_open_manifest_block(*, participation_rate: str, source_provider_contract_ids: tuple[str, ...]) -> dict:
    """Build a source selection and simulation rule, not a readiness claim."""
    if type(source_provider_contract_ids) is not tuple:
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
    return daily_open_capability({
        "implementation": "paper-default-policy/10",
        "daily_open_simulation": {
            **_daily_open_fixed_contract_fields(),
            "participation_rate": participation_rate,
            "source_provider_contract_ids": list(source_provider_contract_ids),
        },
    })


def daily_open_capability(manifest: dict) -> dict | None:
    """Read the D-007/D-012 mode contract, never grant source/execution rights.

    Daily contracts have a distinct implementation and physical volume pool.
    They cannot be attached to a legacy minute policy to reinterpret its
    accepted orders. Missing bars keep reservations; only the first qualified
    complete target-day bar can settle the opening opportunity and remainder.
    """
    if type(manifest) is not dict:
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
    if "daily_open_simulation" not in manifest:
        if ("daily_held_exit_only" in manifest
                or manifest.get("implementation") == "paper-default-policy/11"):
            raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
        return None
    block = manifest["daily_open_simulation"]
    fixed = _daily_open_fixed_contract_fields()
    implementation = manifest.get("implementation")
    if implementation == "paper-default-policy/11":
        try:
            from aq_next.execution.daily_held_exit import daily_held_exit_capability
            daily_held_exit_capability(manifest)
        except (LedgerError, ImportError):
            raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID") from None
    elif "daily_held_exit_only" in manifest:
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
    if (implementation not in {"paper-default-policy/10", "paper-default-policy/11"}
            or type(block) is not dict
            or set(block) != set(fixed) | {"participation_rate", "source_provider_contract_ids"}
            or any(block.get(key) != value for key, value in fixed.items())):
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
    rate = block["participation_rate"]
    if type(rate) is not str or not 1 <= len(rate) <= MAX_PARTIAL_BAR_NUMBER_DIGITS + 2:
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
    try:
        _participation_rate(rate)
    except LedgerError:
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID") from None
    providers = block["source_provider_contract_ids"]
    if (type(providers) is not list or not 1 <= len(providers) <= 16
            or any(type(item) is not str or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:@/+\-]{0,255}", item) is None
                   for item in providers)
            or len(providers) != len(set(providers))):
        raise LedgerError("DAILY_OPEN_CAPABILITY_INVALID")
    return json.loads(canonical(block))


def daily_open_timing_block() -> dict:
    fixed = _daily_open_fixed_contract_fields()
    return {
        "policy_id": DAILY_NEXT_OPEN_TIMING,
        "timezone": "Asia/Shanghai",
        "decision_day_rule": fixed["decision_day_rule"],
        "decision_not_before": DAILY_COMPLETION_TIME.isoformat(),
        "price_time": "09:30:00",
        "confirmation_rule": fixed["confirmation_rule"],
    }


def daily_open_closeout_block() -> dict:
    fixed = _daily_open_fixed_contract_fields()
    return {
        "policy_id": PAPER_DAILY_OPEN_CLOSEOUT,
        "execution_mode": "PAPER_SIMULATION",
        "confirmation_rule": fixed["confirmation_rule"],
        "missing_bar_behavior": fixed["missing_bar_behavior"],
        "remaining_behavior": fixed["remaining_behavior"],
        "cutoff_rule": "NO_FIXED_CONFIRMATION_DEADLINE",
    }


def execution_timing_capability(manifest: dict) -> dict:
    """Validate and return the versioned timing capability of one policy."""
    if type(manifest) is not dict:
        raise LedgerError("POLICY_MANIFEST_INVALID")
    capability = manifest.get("execution_timing")
    if daily_open_capability(manifest) is not None:
        if type(capability) is not dict or capability != daily_open_timing_block():
            raise LedgerError("TIMING_CAPABILITY_INVALID")
        return json.loads(canonical(capability))
    if capability is None:
        return {"policy_id": LEGACY_TARGET_DAY_TIMING}
    if (
        type(capability) is not dict
        or set(capability) != {"policy_id", "timezone", "sessions"}
        or capability.get("policy_id") != INTRADAY_MARKET_EVENT_TIMING
        or capability.get("timezone") != "Asia/Shanghai"
        or type(capability.get("sessions")) is not list
        or not capability["sessions"]
    ):
        raise LedgerError("TIMING_CAPABILITY_INVALID")
    previous_end = None
    for session in capability["sessions"]:
        if type(session) is not dict or set(session) != {"start", "end"}:
            raise LedgerError("TIMING_CAPABILITY_INVALID")
        try:
            start, end = time.fromisoformat(session["start"]), time.fromisoformat(session["end"])
        except (TypeError, ValueError):
            raise LedgerError("TIMING_CAPABILITY_INVALID") from None
        if start.tzinfo is not None or end.tzinfo is not None or start >= end:
            raise LedgerError("TIMING_CAPABILITY_INVALID")
        if previous_end is not None and start < previous_end:
            raise LedgerError("TIMING_CAPABILITY_INVALID")
        previous_end = end
    return json.loads(canonical(capability))


def execution_timing_policy_id(manifest: dict) -> str:
    return execution_timing_capability(manifest)["policy_id"]


def event_allocation_policy_id(manifest: dict) -> str:
    """Return the explicit allocation contract, preserving old manifests."""
    capability = manifest.get("event_allocation")
    if capability is None:
        return SINGLE_ORDER_EVENT_ALLOCATION
    if (
        type(capability) is not dict
        or set(capability) != {"policy_id"}
        or capability.get("policy_id") != DECLARED_CAPACITY_EVENT_ALLOCATION
    ):
        raise LedgerError("EVENT_ALLOCATION_CAPABILITY_INVALID")
    return capability["policy_id"]


def simulation_closeout_capability(manifest: dict) -> dict | None:
    """Return the explicit simulated closeout contract, preserving old manifests."""
    capability = manifest.get("simulation_closeout")
    if daily_open_capability(manifest) is not None:
        if type(capability) is not dict or capability != daily_open_closeout_block():
            raise LedgerError("SIMULATION_CLOSEOUT_CAPABILITY_INVALID")
        return json.loads(canonical(capability))
    if capability is None:
        return None
    policy_id = capability.get("policy_id") if type(capability) is dict else None
    expected = {
        "policy_id": policy_id,
        "execution_mode": "PAPER_SIMULATION",
        "reference_interval_seconds": PAPER_SIMULATION_REFERENCE_SECONDS,
        "timestamp_alignment": "MINUTE",
        "settle_after_seconds": PAPER_SIMULATION_SETTLE_SECONDS,
    }
    if policy_id == PAPER_SIMULATED_COMMIT_DEADLINE:
        expected["capacity_policy_id"] = PAPER_SIMULATED_BAR_VOLUME_BUDGET
    elif policy_id == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE:
        expected["capacity_policy_id"] = PAPER_MINUTE_PARTICIPATION
    elif policy_id != LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE:
        raise LedgerError("SIMULATION_CLOSEOUT_CAPABILITY_INVALID")
    if type(capability) is not dict or capability != expected:
        raise LedgerError("SIMULATION_CLOSEOUT_CAPABILITY_INVALID")
    return json.loads(canonical(capability))


def selected_closeout_policy_capability(manifest: dict) -> dict | None:
    """Read the optional CONFIG6 closeout choice without collapsing absent/null."""
    if type(manifest) is not dict:
        raise LedgerError("SIMULATION_CLOSEOUT_SELECTION_INVALID")
    if "selected_closeout_policy_id" not in manifest:
        return None
    selected = manifest["selected_closeout_policy_id"]
    if selected is not None and (
        type(selected) is not str or selected != PAPER_SIMULATED_COMMIT_DEADLINE
    ):
        raise LedgerError("SIMULATION_CLOSEOUT_SELECTION_INVALID")
    closeout = simulation_closeout_capability(manifest)
    partial = partial_fill_capability(manifest)
    if (
        manifest.get("implementation") not in {
            "paper-default-policy/6", "paper-default-policy/7", "paper-default-policy/8",
            "paper-default-policy/9",
        }
        or closeout is None
        or closeout["policy_id"] != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        or partial is None
    ):
        raise LedgerError("SIMULATION_CLOSEOUT_SELECTION_INVALID")
    return {"policy_id": selected}


def simulation_closeout_settle_after_seconds(manifest: dict) -> int | None:
    """Return the commit grace, retaining the old policy when selection is absent."""
    closeout = simulation_closeout_capability(manifest)
    if closeout is None:
        return None
    if closeout["policy_id"] == PAPER_DAILY_OPEN_CLOSEOUT:
        # D-012 explicitly waits for the first qualified complete daily bar.
        # None means no fixed clock cutoff for this named daily contract.
        return None
    selected = selected_closeout_policy_capability(manifest)
    if selected is None:
        return closeout["settle_after_seconds"]
    if selected["policy_id"] is None:
        return 0
    return PAPER_SIMULATION_SETTLE_SECONDS


def simulation_closeout_settle_by(manifest: dict, freeze_at) -> datetime | None:
    """Resolve the accepted-order commit cutoff from its bound policy manifest."""
    seconds = simulation_closeout_settle_after_seconds(manifest)
    if seconds is None:
        return None
    return instant(freeze_at) + timedelta(seconds=seconds)


def partial_fill_capability(manifest: dict) -> dict | None:
    """Validate the opt-in cumulative-fee/participation capability.

    The exact key set prevents an unreviewed manifest extension from silently
    changing quantity semantics.  Old policies without this field retain their
    original full-order behavior.
    """
    capability = manifest.get("partial_fill")
    daily = daily_open_capability(manifest)
    if daily is not None:
        expected = {
            "policy_id": PAPER_DAILY_OPEN_PARTIAL_FILL,
            "capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
            "participation_rate": daily["participation_rate"],
            "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        }
        if (type(capability) is not dict or capability != expected
                or simulation_closeout_capability(manifest) is None):
            raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
        return json.loads(canonical(capability))
    if capability is None:
        return None
    expected_keys = {
        "policy_id", "capacity_policy_id", "participation_rate", "fee_policy_id",
    }
    if type(capability) is not dict or set(capability) != expected_keys:
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
    rate_text = capability.get("participation_rate")
    if type(rate_text) is not str or not rate_text or rate_text != rate_text.strip():
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
    try:
        rate = _participation_rate(rate_text)
    except LedgerError:
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID") from None
    if (
        capability.get("policy_id") != PAPER_PARTIAL_FILL
        or capability.get("capacity_policy_id") != PAPER_MINUTE_PARTICIPATION
        or capability.get("fee_policy_id") != ORDER_CUMULATIVE_GROSS_FEE_DELTA
    ):
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
    closeout = manifest.get("simulation_closeout")
    if (
        type(closeout) is not dict
        or closeout.get("policy_id") != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        or closeout.get("capacity_policy_id") != PAPER_MINUTE_PARTICIPATION
    ):
        raise LedgerError("PARTIAL_FILL_CAPABILITY_INVALID")
    return json.loads(canonical(capability))


def minute_bar_source_capability(manifest: dict) -> dict | None:
    """Validate the static /7 source binding without consulting live adapters.

    The persisted provider list is historical policy identity. Current source
    readiness is checked by the issuing Application and resolver dispatch,
    never by this parser or ledger recovery.
    """
    if type(manifest) is not dict:
        raise LedgerError("POLICY_MANIFEST_INVALID")
    capability = manifest.get("minute_bar_source")
    if capability is None:
        if manifest.get("implementation") == "paper-default-policy/7":
            raise LedgerError("MINUTE_BAR_SOURCE_CAPABILITY_INVALID")
        return None
    keys = {
        "contract_id", "provider_contract_ids", "phase_contract_id",
        "volume_unit", "price_basis", "timestamp_basis",
        "interval_seconds", "rule_version",
    }
    ids = capability.get("provider_contract_ids") if type(capability) is dict else None
    if (
        manifest.get("implementation") != "paper-default-policy/7"
        or type(capability) is not dict or set(capability) != keys
        or capability.get("contract_id") != PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID
        or capability.get("phase_contract_id") != PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID
        or capability.get("volume_unit") != "SHARE"
        or capability.get("price_basis") != "RAW"
        or capability.get("timestamp_basis") != "END"
        or type(capability.get("interval_seconds")) is not int
        or capability.get("interval_seconds") != PAPER_SIMULATION_REFERENCE_SECONDS
        or capability.get("rule_version") != PAPER_CONTINUOUS_BAR_RULE_VERSION
        or type(ids) is not list or not ids
        or any(type(item) is not str or not item or item != item.strip() for item in ids)
        or len(ids) != len(set(ids))
    ):
        raise LedgerError("MINUTE_BAR_SOURCE_CAPABILITY_INVALID")
    return json.loads(canonical(capability))


def phase_continuous_source_capability(manifest: dict) -> dict | None:
    """Validate an immutable /8 wrapper while keeping the original /7 helper strict."""
    if type(manifest) is not dict:
        raise LedgerError("POLICY_MANIFEST_INVALID")
    if manifest.get("implementation") != "paper-default-policy/8":
        return None
    try:
        # Validate the unmodified static /7 source contract through its
        # historical helper.  Only the implementation discriminator changes
        # in this private projection; no live registry or source is consulted.
        projected = dict(manifest)
        projected["implementation"] = "paper-default-policy/7"
        source = minute_bar_source_capability(projected)
        partial = partial_fill_capability(manifest)
        from aq_next.data.paper_phase_evidence import validate_phase_manifest_block

        if source is None or partial is None:
            raise ValueError("missing /7 execution binding")
        block = validate_phase_manifest_block(
            manifest.get("phase_execution"),
            expected_minute_source_ids=tuple(source["provider_contract_ids"]),
            expected_minute_participation_rate=partial["participation_rate"],
        )
        if canonical(block.as_dict()) != canonical(manifest.get("phase_execution")):
            raise ValueError("phase block differs")
    except Exception as exc:
        raise LedgerError("PHASE_MANIFEST_INVALID") from exc
    return {
        **source,
        "phase_manifest_digest": block.manifest_digest,
        "phase_execution": block.as_dict(),
        "participation_rate": partial["participation_rate"],
    }


def _last_strict_reference_before(freeze: datetime) -> datetime:
    aligned = freeze.replace(second=0, microsecond=0)
    return aligned - timedelta(minutes=1) if aligned == freeze else aligned


def _last_strict_partial_bar_start_before(freeze: datetime) -> datetime:
    return _last_strict_reference_before(freeze) - timedelta(
        seconds=PAPER_SIMULATION_REFERENCE_SECONDS
    )


def _require_reference_opportunity(
    after: datetime, freeze: datetime, *, whole_bar: bool = False,
) -> datetime:
    """Return the latest acceptance bound that leaves the required event opportunity."""
    reference = _last_strict_reference_before(freeze)
    if whole_bar:
        deadline = reference - timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
        if after >= deadline:
            raise LedgerError("NO_REFERENCE_OPPORTUNITY")
        return deadline
    if after >= reference:
        raise LedgerError("NO_REFERENCE_OPPORTUNITY")
    return reference


def intraday_session_bounds(capability: dict, target_date: str, reading: ClockReading) -> tuple[datetime, datetime]:
    target = date.fromisoformat(target_date)
    lower, upper = reading.lower.astimezone(SHANGHAI), reading.upper.astimezone(SHANGHAI)
    if lower.date() != target or upper.date() != target:
        raise LedgerError("INTRADAY_SESSION_CLOSED")
    matches = []
    for session in capability["sessions"]:
        start = datetime.combine(target, time.fromisoformat(session["start"]), SHANGHAI)
        end = datetime.combine(target, time.fromisoformat(session["end"]), SHANGHAI)
        if start <= lower and upper < end:
            matches.append((start, end))
    if len(matches) != 1:
        raise LedgerError("INTRADAY_SESSION_CLOSED")
    return matches[0]


def fixed_price_acceptance_windows(instrument_id: str, target_date: str) -> tuple[tuple[datetime, datetime], ...]:
    """Return dated board-specific PAF submission windows as static rule bounds.

    These bounds validate when a `/9` PAF order was actually accepted. They do
    not establish calendar, security status, source rights, close price,
    cancellation, matching, or event capacity; those remain owner-qualified
    context and final phase-consumer checks.
    """
    from aq_next.execution.lot_rules import quantity_rule_for

    try:
        rule = quantity_rule_for(instrument_id, target_date, order_kind="CLOSING_PRICE")
    except LedgerError:
        raise
    except (TypeError, ValueError) as exc:
        raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID") from exc
    morning_start = time(9, 30) if rule.board in {"SH_MAIN", "STAR"} else time(9, 15)
    target = date.fromisoformat(target_date)
    return (
        (
            datetime.combine(target, morning_start, SHANGHAI),
            datetime.combine(target, time(11, 30), SHANGHAI),
        ),
        (
            datetime.combine(target, time(13, 0), SHANGHAI),
            datetime.combine(target, time(15, 30), SHANGHAI),
        ),
    )


def phase_selection_acceptance_binding_digest(
    *, command_key: str, action_kind: str, risk_source: str, account_id: str,
    order_id: str, expected_ledger_version: int, terms: OrderTerms,
    risk_admission: RoundQuotaAdmission,
) -> str:
    """Bind a `/11` candidate to the original Risk admission and command.

    This is a deterministic digest helper only.  The caller must obtain
    ``risk_source`` and the admission from the existing Risk owner; this
    function creates neither a Risk admission nor a phase/source capability.
    """
    if (
        type(command_key) is not str or not command_key
        or type(action_kind) is not str or action_kind not in {"MANUAL", "AUTOMATIC"}
        or type(risk_source) is not str
        or (action_kind, risk_source) not in {("MANUAL", "MANUAL"), ("AUTOMATIC", "AUTO")}
        or type(account_id) is not str or not account_id
        or type(order_id) is not str or not order_id
        or type(expected_ledger_version) is not int or expected_ledger_version < 0
        or type(terms) is not OrderTerms
        or type(risk_admission) is not RoundQuotaAdmission
    ):
        raise LedgerError("PHASE_SELECTION_ACCEPTANCE_BINDING_INVALID")
    try:
        admission = RoundQuotaAdmission.from_payload(risk_admission.persisted())
        expected_order_id = "O-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()[:24]
        if (
            admission != risk_admission
            or admission.account_id != account_id
            or admission.ledger_version != expected_ledger_version
            or admission.trading_day != terms.target_date
            or order_id != expected_order_id
        ):
            raise ValueError("Risk admission/command binding differs")
        terms_digest = hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest()
        admission_digest = hashlib.sha256(canonical(admission.persisted()).encode("utf-8")).hexdigest()
        body = {
            "schema_id": "AQN-PAPER-PHASE-ACCEPTANCE-BINDING/1",
            "action_kind": action_kind,
            "action": "ACCEPT",
            "risk_source": risk_source,
            "risk_admission_digest": admission_digest,
            "risk_input_digest": admission.input_digest,
            "risk_round_key": admission.round_key,
            "risk_policy_version": admission.risk_policy_version,
            "command_key_digest": hashlib.sha256(command_key.encode("utf-8")).hexdigest(),
            "account_id": account_id,
            "order_id": order_id,
            "expected_ledger_version": expected_ledger_version,
            "terms_digest": terms_digest,
        }
        return hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
    except LedgerError:
        raise
    except Exception as exc:
        raise LedgerError("PHASE_SELECTION_ACCEPTANCE_BINDING_INVALID") from exc


def _phase_selection_receipt_projection(resolution):
    """Return the non-secret phase-selection acceptance receipt projection."""
    from aq_next.data.paper_phase_evidence import (
        AUTO_PHASE_ROUTE_POLICY_ID,
        MANUAL_PHASE_ROUTE_POLICY_ID,
        PHASE_ORDER_SELECTION_RECEIPT_SCHEMA,
        PhaseOrderSelectionContext,
        PhaseOrderSelectionRequest,
        PhaseOrderSelectionResolution,
        QualifiedPhaseOrderSelectionCapability,
    )

    if (
        type(resolution) is not PhaseOrderSelectionResolution
        or resolution.status != "QUALIFIED"
        or type(resolution.context) is not PhaseOrderSelectionContext
        or type(resolution.capability) is not QualifiedPhaseOrderSelectionCapability
    ):
        raise LedgerError("PHASE_SELECTION_NOT_QUALIFIED")
    try:
        request = resolution.capability._registry.request_for_resolution(resolution)
        if (
            type(request) is not PhaseOrderSelectionRequest
            or request.request_digest != resolution.request_digest
            or resolution.context.request_digest != resolution.request_digest
        ):
            raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
        action_policy = {
            "AUTOMATIC": AUTO_PHASE_ROUTE_POLICY_ID,
            "MANUAL": MANUAL_PHASE_ROUTE_POLICY_ID,
        }.get(request.action_kind)
        context_value = resolution.context.as_dict()
        capability = resolution.capability
        projection = {
            "schema_id": PHASE_ORDER_SELECTION_RECEIPT_SCHEMA,
            "selection_policy_id": action_policy,
            "request_digest": request.request_digest,
            "context_digest": resolution.context.context_digest,
            "source_use_rights_digest": resolution.context.source_use_rights_digest,
            "trusted_clock_digest": capability.trusted_clock_digest,
            "official_close_digest": (
                hashlib.sha256(canonical(context_value["official_close"]).encode("utf-8")).hexdigest()
                if context_value["official_close"] is not None else None
            ),
            "close_status_digest": (
                hashlib.sha256(canonical(context_value["close_status_at_15_00"]).encode("utf-8")).hexdigest()
                if context_value["close_status_at_15_00"] is not None else None
            ),
            "acceptance_binding_digest": request.acceptance_binding_digest,
        }
        if action_policy is None or any(
            type(projection[key]) is not str or re.fullmatch(r"[0-9a-f]{64}", projection[key]) is None
            for key in (
                "request_digest", "context_digest", "source_use_rights_digest",
                "trusted_clock_digest", "acceptance_binding_digest",
            )
        ):
            raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
        return request, projection
    except LedgerError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
            raise LedgerError(code) from exc
        raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH") from exc


def _validate_phase_selection_receipt_projection(value):
    from aq_next.data.paper_phase_evidence import (
        AUTO_PHASE_ROUTE_POLICY_ID,
        MANUAL_PHASE_ROUTE_POLICY_ID,
        PHASE_ORDER_SELECTION_RECEIPT_SCHEMA,
    )

    keys = {
        "schema_id", "selection_policy_id", "request_digest", "context_digest",
        "source_use_rights_digest", "trusted_clock_digest", "official_close_digest",
        "close_status_digest", "acceptance_binding_digest",
    }
    if type(value) is not dict or set(value) != keys:
        raise LedgerError("PHASE_SELECTION_RECEIPT_INVALID")
    if (
        value.get("schema_id") != PHASE_ORDER_SELECTION_RECEIPT_SCHEMA
        or value.get("selection_policy_id") not in {
            AUTO_PHASE_ROUTE_POLICY_ID, MANUAL_PHASE_ROUTE_POLICY_ID,
        }
    ):
        raise LedgerError("PHASE_SELECTION_RECEIPT_INVALID")
    for name in (
        "request_digest", "context_digest", "source_use_rights_digest",
        "trusted_clock_digest", "acceptance_binding_digest",
    ):
        if type(value.get(name)) is not str or re.fullmatch(r"[0-9a-f]{64}", value[name]) is None:
            raise LedgerError("PHASE_SELECTION_RECEIPT_INVALID")
    for name in ("official_close_digest", "close_status_digest"):
        digest = value.get(name)
        if digest is not None and (
            type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            raise LedgerError("PHASE_SELECTION_RECEIPT_INVALID")
    return value


def _phase_manifest_row(source: dict, phase_id: str) -> dict:
    block = source.get("phase_execution") if type(source) is dict else None
    phases = block.get("phases") if type(block) is dict else None
    if type(phases) is not list:
        raise LedgerError("PHASE_MANIFEST_INVALID")
    matches = [row for row in phases if type(row) is dict and row.get("phase_id") == phase_id]
    if len(matches) != 1:
        raise LedgerError("PAPER_PHASE_NOT_REGISTERED")
    return matches[0]


def _phase_terms_enabled(terms: "OrderTerms") -> bool:
    return terms.phase_order_contract_id == PAPER_PHASE_ORDER_CONTRACT_ID


def _phase_v2_order(terms: "OrderTerms") -> bool:
    return _phase_terms_enabled(terms) and terms.phase_id in PAPER_PHASE_V2_IDS



@dataclass(frozen=True)
class ClockReading:
    lower: datetime
    upper: datetime
    origin: str = "SYSTEM_CLOCK_UNVERIFIED"

    def __post_init__(self):
        if self.lower.tzinfo is None or self.upper.tzinfo is None or self.lower > self.upper:
            raise LedgerError("CLOCK_UNTRUSTED")


def system_clock() -> ClockReading:
    # Local wall time alone cannot attest its error or rule out a rollback.
    raise LedgerError("CLOCK_UNTRUSTED: install a bounded trusted runtime clock")


@dataclass(frozen=True)
class OrderTerms:
    instrument_id: str
    side: str
    quantity: int
    target_date: str
    decision_at: str
    knowledge_cutoff: str
    policy_id: str
    calendar_id: str
    strategy_id: str
    limit_price: str
    expires_at: str | None = None
    timing_policy_id: str = LEGACY_TARGET_DAY_TIMING
    market_session_start: str | None = None
    market_session_end: str | None = None
    event_allocation_policy_id: str = SINGLE_ORDER_EVENT_ALLOCATION
    simulation_closeout_policy_id: str | None = None
    reference_interval_seconds: int | None = None
    settle_by: str | None = None
    fill_policy_id: str | None = None
    phase_evidence_contract_id: str | None = None
    phase_manifest_digest: str | None = None
    phase_order_contract_id: str | None = None
    phase_id: str | None = None
    # Appended to preserve the old positional constructor while distinguishing
    # a field-less order from an explicit CONFIG6 null selection.
    selected_closeout_policy_id: object = _SIMULATION_CLOSEOUT_SELECTION_ABSENT
    # D-034: absent on live orders. Present only for historical replay.
    replay_clock_contract_id: str | None = None
    wall_valid_until: str | None = None

    def persisted(self) -> dict:
        """Return the stable order schema while preserving legacy command bytes."""
        payload = asdict(self)
        if self.timing_policy_id == LEGACY_TARGET_DAY_TIMING:
            for field in ("timing_policy_id", "market_session_start", "market_session_end"):
                payload.pop(field)
        if self.event_allocation_policy_id == SINGLE_ORDER_EVENT_ALLOCATION:
            payload.pop("event_allocation_policy_id")
        if self.simulation_closeout_policy_id is None:
            for field in (
                "simulation_closeout_policy_id", "reference_interval_seconds", "settle_by"
            ):
                payload.pop(field)
        if self.selected_closeout_policy_id is _SIMULATION_CLOSEOUT_SELECTION_ABSENT:
            payload.pop("selected_closeout_policy_id")
        elif self.selected_closeout_policy_id is not None and (
            type(self.selected_closeout_policy_id) is not str
            or self.selected_closeout_policy_id != PAPER_SIMULATED_COMMIT_DEADLINE
        ):
            raise LedgerError("SIMULATION_CLOSEOUT_SELECTION_INVALID")
        if self.replay_clock_contract_id is None and self.wall_valid_until is None:
            payload.pop("replay_clock_contract_id", None)
            payload.pop("wall_valid_until", None)
        else:
            from aq_next.execution.daily_replay_time import is_daily_replay_dual_time
            if (not is_daily_replay_dual_time(self.replay_clock_contract_id)
                    or type(self.wall_valid_until) is not str or not self.wall_valid_until):
                raise LedgerError("REPLAY_CLOCK_CONTRACT_INVALID")
        if self.fill_policy_id is None:
            payload.pop("fill_policy_id")
        if self.phase_evidence_contract_id is None and self.phase_manifest_digest is None:
            payload.pop("phase_evidence_contract_id")
            payload.pop("phase_manifest_digest")
        elif (
            self.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
            or type(self.phase_manifest_digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.phase_manifest_digest) is None
        ):
            raise LedgerError("PHASE_ORDER_TERMS_INVALID")
        if self.phase_order_contract_id is None and self.phase_id is None:
            payload.pop("phase_order_contract_id")
            payload.pop("phase_id")
        elif (
            self.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
            or self.phase_id not in PAPER_PHASE_V2_IDS
            or self.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
            or type(self.phase_manifest_digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.phase_manifest_digest) is None
        ):
            raise LedgerError("PHASE_ORDER_TERMS_INVALID")
        return payload


@dataclass(frozen=True)
class Resources:
    cash: Decimal
    shares: int
    provenance: str


class ExecutionPolicy(Protocol):
    """Trusted deterministic Risk/PreTrade, finite-domain fee and evidence policy.

    ``fee_breakdown`` is an optional capability: a policy that can name the
    components behind its total should implement it, and the ledger then records
    the breakdown beside the total.  A policy that only reports a total stays
    valid -- the ledger simply has nothing finer to record.
    """
    def resources(self, terms: OrderTerms, account: dict) -> Resources: ...
    def fee(self, terms: OrderTerms, price: Decimal, evidence: dict) -> Decimal: ...
    def fee_breakdown_for_gross(
        self, terms: OrderTerms, cumulative_gross: Decimal,
        cumulative_quantity: int, evidence: dict,
    ) -> tuple[Decimal, tuple[tuple[str, str], ...]]: ...
    def validate_event(self, terms: OrderTerms, evidence: dict) -> None: ...
    def manifest(self) -> dict: ...


def _ledger_facts_from_connection(db, state: dict) -> dict:
    """Return only digests and counters needed by the owner proof contract."""
    audit_rows = db.execute(
        "SELECT seq,digest FROM audit ORDER BY seq"
    ).fetchall()
    command_count = db.execute("SELECT COUNT(*) FROM commands").fetchone()[0]
    if (not audit_rows or type(command_count) is not int or command_count < 1
            or any(type(row[0]) is not int or type(row[1]) is not str for row in audit_rows)):
        raise LedgerError("LEDGER_OWNER_HEAD_INVALID")
    for expected_sequence, row in enumerate(audit_rows, start=1):
        if row[0] != expected_sequence or not _digest_text(row[1]):
            raise LedgerError("LEDGER_AUDIT_SEQUENCE_INVALID")
    return {
        "account_id": state["account_id"],
        "account_type": state.get("account_type", "PAPER_CASH"),
        "ledger_version": state["version"],
        "state_digest": hashlib.sha256(canonical(state).encode("utf-8")).hexdigest(),
        "financial_conservation_digest": _financial_conservation_digest(state),
        "successor_baseline": _ledger_owner_successor_baseline(state),
        "audit_count": len(audit_rows),
        "command_count": command_count,
        "verified_head": {"sequence": audit_rows[-1][0], "digest": audit_rows[-1][1]},
    }


def _ledger_cut_record(
    facts: dict, *, source_root_identity: dict, profile_lease_generation: int,
    owned_paths: tuple[str, ...] | list[str],
) -> dict:
    if (type(facts) is not dict or type(source_root_identity) is not dict
            or type(profile_lease_generation) is not int or profile_lease_generation < 1
            or type(owned_paths) not in (tuple, list) or len(owned_paths) != 1):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    if (type(facts.get("account_id")) is not str or not facts["account_id"]
            or type(facts.get("account_type")) is not str or not facts["account_type"]
            or type(facts.get("ledger_version")) is not int
            or type(facts.get("audit_count")) is not int
            or facts["audit_count"] < 1
            or type(facts.get("command_count")) is not int
            or facts["command_count"] < 1
            or facts["ledger_version"] < 0
            or type(facts.get("verified_head")) is not dict
            or set(facts["verified_head"]) != {"sequence", "digest"}
            or facts["verified_head"].get("sequence") != facts.get("audit_count")
            or not _digest_text(facts.get("state_digest"))
            or not _digest_text(facts.get("financial_conservation_digest"))):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    successor_baseline = _validate_ledger_owner_successor_baseline(
        facts.get("successor_baseline"),
    )
    if not _digest_text(facts["verified_head"].get("digest")):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    if (set(source_root_identity) != {"profile_binding_sha256", "volume_id", "file_id"}
            or not _digest_text(source_root_identity.get("profile_binding_sha256"))
            or type(source_root_identity.get("volume_id")) is not str
            or not source_root_identity["volume_id"]
            or type(source_root_identity.get("file_id")) is not str
            or not source_root_identity["file_id"]):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    owner_row = {
        "owner_id": _LEDGER_OWNER_ID,
        "schema_id": _LEDGER_OWNER_SCHEMA,
        "schema_version": 1,
        "owned_paths": list(owned_paths),
        "disposition": "INITIALIZED",
        "head_sha256": "0" * 64,
        "validation_result": "PASS",
    }
    cut_facts = {
        "account_id": facts["account_id"],
        "account_type": facts["account_type"],
        "ledger_version": facts["ledger_version"],
        "state_digest": facts["state_digest"],
        "financial_conservation_digest": facts["financial_conservation_digest"],
        "audit_count": facts["audit_count"],
        "command_count": facts["command_count"],
        "verified_head": facts["verified_head"],
        "source_root_identity": source_root_identity,
        "profile_lease_generation": profile_lease_generation,
    }
    owner_row["head_sha256"] = hashlib.sha256(canonical(cut_facts).encode("utf-8")).hexdigest()
    record = {
        "schema_id": LEDGER_CUT_EVIDENCE_SCHEMA_ID,
        "owner_row": owner_row,
        **cut_facts,
        # This private baseline is derived from the same state_digest that the
        # signed V8 owner row already binds; it does not widen that row schema.
        "successor_baseline": successor_baseline,
    }
    _validate_ledger_cut_owner_row(owner_row)
    return record


def _validate_ledger_cut_record(record: object) -> dict:
    if (type(record) is not dict or set(record) != {
            "schema_id", "owner_row", "account_id", "account_type", "ledger_version",
            "state_digest", "financial_conservation_digest", "audit_count",
            "command_count", "verified_head", "source_root_identity",
            "profile_lease_generation", "successor_baseline"}):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    row = _validate_ledger_cut_owner_row(record["owner_row"])
    if record["schema_id"] != LEDGER_CUT_EVIDENCE_SCHEMA_ID:
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    facts = {key: record[key] for key in (
        "account_id", "account_type", "ledger_version", "state_digest",
        "financial_conservation_digest", "audit_count", "command_count", "verified_head",
    )}
    facts["successor_baseline"] = record["successor_baseline"]
    expected = _ledger_cut_record(
        facts,
        source_root_identity=record["source_root_identity"],
        profile_lease_generation=record["profile_lease_generation"],
        owned_paths=row["owned_paths"],
    )
    if canonical(expected) != canonical(record):
        raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
    return json.loads(canonical(record))


def _facts_from_cold_ledger_result(result: object, *, expected_account_id: str) -> dict:
    if (type(result) is not dict or result.get("validator_id") != _LEDGER_OWNER_SCHEMA
            or result.get("result") != "PASS" or type(result.get("facts")) is not dict):
        raise LedgerError("LEDGER_COLD_COPY_INVALID")
    cold = result["facts"]
    if cold.get("account_id") != expected_account_id:
        raise LedgerError("LEDGER_ACCOUNT_BINDING_MISMATCH")
    facts = {
        "account_id": expected_account_id,
        "account_type": cold.get("account_type"),
        "ledger_version": cold.get("ledger_version"),
        "state_digest": cold.get("state_digest"),
        "financial_conservation_digest": cold.get("financial_conservation_digest"),
        "successor_baseline": cold.get("successor_baseline"),
        "audit_count": cold.get("audit_count"),
        "command_count": cold.get("command_count"),
        "verified_head": cold.get("verified_head"),
    }
    if (type(facts["account_type"]) is not str or not facts["account_type"]
            or type(facts["ledger_version"]) is not int or facts["ledger_version"] < 0
            or type(facts["audit_count"]) is not int or facts["audit_count"] < 1
            or type(facts["command_count"]) is not int or facts["command_count"] < 1
            or type(facts["verified_head"]) is not dict
            or set(facts["verified_head"]) != {"sequence", "digest"}
            or facts["verified_head"].get("sequence") != facts["audit_count"]
            or not _digest_text(facts["state_digest"])
            or not _digest_text(facts["financial_conservation_digest"])
            or not _digest_text(facts["verified_head"].get("digest"))):
        raise LedgerError("LEDGER_COLD_COPY_INVALID")
    _validate_ledger_owner_successor_baseline(facts["successor_baseline"])
    return facts


class _SealedLedgerOwnerRecord:
    __slots__ = (
        "_record_json", "_seal", "_ledger_ref", "_lease_ref",
        "_cut_record_json", "_snapshot_cut_ref",
    )

    def __init__(
        self, key, record, *, ledger=None, lease=None, cut_record_json=None,
        target_snapshot_cut=None,
    ):
        if key is not _LEDGER_OWNER_EVIDENCE_SEAL:
            raise LedgerError("LEDGER_OWNER_EVIDENCE_CONSTRUCTOR_PRIVATE")
        object.__setattr__(self, "_record_json", canonical(record))
        object.__setattr__(self, "_seal", _LEDGER_OWNER_EVIDENCE_SEAL)
        object.__setattr__(self, "_ledger_ref", ledger)
        object.__setattr__(self, "_lease_ref", lease)
        object.__setattr__(self, "_cut_record_json", cut_record_json)
        object.__setattr__(self, "_snapshot_cut_ref", target_snapshot_cut)

    def __setattr__(self, name, value):
        raise AttributeError("sealed Ledger owner evidence is immutable")

    def _record(self) -> dict:
        if self._seal is not _LEDGER_OWNER_EVIDENCE_SEAL:
            raise LedgerError("LEDGER_OWNER_EVIDENCE_INVALID")
        try:
            return json.loads(self._record_json)
        except (TypeError, ValueError):
            raise LedgerError("LEDGER_OWNER_EVIDENCE_INVALID") from None

    @property
    def digest(self) -> str:
        return hashlib.sha256(self._record_json.encode("utf-8")).hexdigest()

    def to_owner_row(self) -> dict:
        row = self._record().get("owner_row")
        return _validate_ledger_cut_owner_row(row)


class LedgerCutEvidence(_SealedLedgerOwnerRecord):
    """Original-Ledger cut facts minted only while its exact snapshot token is active.

    The public owner row is the closed V8 row. Richer account, financial,
    chain, source-root, and lease-generation facts remain behind this sealed
    original-owner value and are re-derived during cold-process verification.
    """

    @property
    def account_id(self) -> str:
        return self._record()["account_id"]

    @property
    def source_root_identity(self) -> dict:
        return self._record()["source_root_identity"]

    @property
    def profile_lease_generation(self) -> int:
        return self._record()["profile_lease_generation"]

    @property
    def verified_head(self) -> dict:
        return self._record()["verified_head"]


class VerifiedOwnerSuccessor(_SealedLedgerOwnerRecord):
    """Sealed proof that this exact current Ledger is a legal cut descendant."""

    def assert_current(
        self, *, target_profile_lease: ProfileLease,
        target_snapshot_cut: object | None = None,
    ) -> None:
        if (self._seal is not _LEDGER_OWNER_EVIDENCE_SEAL
                or type(target_profile_lease) is not ProfileLease
                or target_profile_lease is not self._lease_ref
                or self._ledger_ref is None
                or self._ledger_ref.profile_lease is not target_profile_lease
                or self._cut_record_json is None
                or target_snapshot_cut is not self._snapshot_cut_ref):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
        try:
            if self._snapshot_cut_ref is None:
                target_profile_lease.assert_owner()
            else:
                target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            cut_record = json.loads(self._cut_record_json)
            refreshed = self._ledger_ref._build_owner_successor_record(
                cut_record, target_snapshot_cut=self._snapshot_cut_ref,
            )
            if self._snapshot_cut_ref is not None:
                target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE") from exc
        if canonical(refreshed) != self._record_json:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")


class PaperLedgerStore:
    def __init__(self, path: str | Path, *, policies: dict[str, ExecutionPolicy],
                 calendars: dict[str, tuple[str, ...]], profile_lease: ProfileLease,
                 clock: Callable[[], ClockReading] = system_clock,
                 fault: Callable[[str], None] | None = None):
        if type(profile_lease) is not ProfileLease:
            raise LedgerError("PROFILE_LEASE_REQUIRED")
        self.profile_lease = profile_lease
        try:
            self.path = profile_lease.assert_store_path(path)
        except ProfileLeaseError as exc:
            if exc.code == "PROFILE_STORE_PATH_INVALID":
                raise LedgerError("LEDGER_PATH_UNTRUSTED") from exc
            raise LedgerError(exc.code) from exc
        try:
            assert_owned_directory(self.path.parent, allow_missing=True)
            assert_sqlite_owned_paths(self.path, allow_missing=True)
        except PathGuardError as exc:
            raise LedgerError("LEDGER_PATH_UNTRUSTED") from exc
        self.policies = dict(policies)
        self.calendars = dict(calendars)
        self.clock, self.fault = clock, fault or (lambda _: None)
        self._before_commit_context_local = threading.local()
        self._transaction_identity_context_local = threading.local()
        self._pending_durability_observer_local = threading.local()
        for days in self.calendars.values():
            if not days or tuple(sorted(set(days))) != days:
                raise LedgerError("INVALID_CALENDAR")
            for day in days:
                date.fromisoformat(day)
        # Construction is a pure path/owner preflight. Schema creation is
        # delayed until the first explicitly authorized Ledger mutation.

    def _guard_paths(self, *, allow_missing):
        try:
            assert_owned_directory(self.path.parent)
            return assert_sqlite_owned_paths(self.path, allow_missing=allow_missing)
        except PathGuardError as exc:
            raise LedgerError("LEDGER_PATH_UNTRUSTED") from exc

    def _connect(self, *, write=False):
        try:
            self.profile_lease.assert_store_path(self.path)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        if write:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            try:
                self.profile_lease.assert_store_path(self.path)
            except ProfileLeaseError as exc:
                raise LedgerError(exc.code) from exc
            self._guard_paths(allow_missing=True)
            db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        else:
            if not self.path.is_file():
                try:
                    self._guard_paths(allow_missing=True)
                except LedgerError:
                    raise
                raise LedgerError("LEDGER_NOT_INITIALIZED")
            self._guard_paths(allow_missing=False)
            db = sqlite3.connect(
                f"{self.path.as_uri()}?mode=ro", uri=True,
                timeout=5, isolation_level=None,
            )
        try:
            if write:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA foreign_keys=ON")
                self._guard_paths(allow_missing=True)
            else:
                db.execute("PRAGMA query_only=ON")
                self._guard_paths(allow_missing=False)
            return db
        except BaseException:
            db.close()
            raise

    @staticmethod
    def _ensure_schema(db):
        db.execute(
            "CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL)"
        )
        db.execute("CREATE TABLE IF NOT EXISTS commands(key TEXT PRIMARY KEY, body TEXT NOT NULL, result TEXT NOT NULL)")
        db.execute(
            "CREATE TABLE IF NOT EXISTS audit(seq INTEGER PRIMARY KEY, body TEXT NOT NULL, previous TEXT NOT NULL, digest TEXT NOT NULL)"
        )

    @contextmanager
    def _read_connection(self):
        try:
            with self.profile_lease.operation(), self.profile_lease.sqlite_connection_scope():
                db = self._connect()
                try:
                    yield db
                finally:
                    db.close()
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    @classmethod
    def _profile_backup_v8_file_absent_owner_row(
        cls, *, expected_account_id, source_root_identity, profile_lease_generation,
    ):
        try:
            root = dict(source_root_identity) if isinstance(source_root_identity, Mapping) else None
        except Exception:
            root = None
        if (
            type(expected_account_id) is not str or not expected_account_id
            or type(profile_lease_generation) is not int or profile_lease_generation < 1
            or type(root) is not dict
            or set(root) != {"profile_binding_sha256", "volume_id", "file_id"}
            or not _digest_text(root.get("profile_binding_sha256"))
            or type(root.get("volume_id")) is not str or not root["volume_id"]
            or type(root.get("file_id")) is not str or not root["file_id"]
        ):
            raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
        record = {
            "schema_id": _LEDGER_OWNER_SCHEMA,
            "owner_id": _LEDGER_OWNER_ID,
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
            "owned_path": "paper.sqlite3",
            "account_id": expected_account_id,
            "source_root_identity": root,
            "profile_lease_generation": profile_lease_generation,
        }
        head_sha256 = hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        return {
            "owner_id": _LEDGER_OWNER_ID,
            "schema_id": _LEDGER_OWNER_SCHEMA,
            "schema_version": 1,
            "owned_paths": [],
            "disposition": "NOT_INITIALIZED",
            "head_sha256": head_sha256,
            "validation_result": "PASS",
        }

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut, expected_account_id,
    ) -> dict:
        """Capture the original Ledger row or prove its exact file is absent."""
        if type(self) is not PaperLedgerStore:
            raise LedgerError("LEDGER_CUT_ORIGINAL_OWNER_REQUIRED")
        lease = self.profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            relative = bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix()
            if relative != "paper.sqlite3":
                raise LedgerError("LEDGER_CUT_OWNER_PATH_MISMATCH")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
                row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=_profile_root_identity_record(lease),
                    profile_lease_generation=snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
                return row
            evidence = self.capture_cut_evidence(
                snapshot_cut, expected_account_id=expected_account_id,
            )
            return evidence.to_owner_row()
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        except PathGuardError as exc:
            raise LedgerError("LEDGER_PATH_UNTRUSTED") from exc

    def capture_cut_evidence(
        self, snapshot_cut: object, *, expected_account_id: str,
    ) -> LedgerCutEvidence:
        """Mint the Ledger cut row inside this exact Lease's active frozen cut.

        The barrier has already drained the Lease's admitted writers. This
        read-only connection therefore uses the cut token directly instead of
        entering ``operation()``, which correctly rejects new operations while
        the profile is FROZEN.
        """
        if type(self) is not PaperLedgerStore:
            raise LedgerError("LEDGER_CUT_ORIGINAL_OWNER_REQUIRED")
        if type(expected_account_id) is not str or not expected_account_id:
            raise LedgerError("LEDGER_ACCOUNT_BINDING_INVALID")
        lease = self.profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        try:
            relative_path = self.path.relative_to(Path(lease.profile_root).absolute()).as_posix()
        except (ValueError, OSError) as exc:
            raise LedgerError("LEDGER_PATH_UNTRUSTED") from exc
        if not relative_path or relative_path.startswith("../"):
            raise LedgerError("LEDGER_PATH_UNTRUSTED")
        source_root_identity = _profile_root_identity_record(lease)
        try:
            db = self._connect()
            try:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise LedgerError("LEDGER_UNTRUSTED")
                state = self._load(db)
                if state.get("account_id") != expected_account_id:
                    raise LedgerError("LEDGER_ACCOUNT_BINDING_MISMATCH")
                facts = _ledger_facts_from_connection(db, state)
            finally:
                db.close()
            lease.assert_snapshot_cut(snapshot_cut)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        except (sqlite3.Error, OSError, TypeError, ValueError, KeyError) as exc:
            if isinstance(exc, LedgerError):
                raise
            raise LedgerError("LEDGER_CUT_READ_FAILED") from exc
        record = _ledger_cut_record(
            facts,
            source_root_identity=source_root_identity,
            profile_lease_generation=snapshot_cut.generation,
            owned_paths=(relative_path,),
        )
        return LedgerCutEvidence(_LEDGER_OWNER_EVIDENCE_SEAL, record)

    @classmethod
    def recompute_cut_owner_row_from_cold_copy(
        cls,
        *,
        cut_ledger_path: str | Path,
        expected_account_id: str,
        source_root_identity: dict,
        profile_lease_generation: int,
    ) -> dict:
        """Recompute the exact manifest row from a cold Ledger copy.

        This supports V8's ordinary source-row recomputation before Authority
        returns a ``ProfileCutRevalidation``. It creates no sealed cut proof,
        performs no target-successor check, and grants no migration authority.
        Maintenance must still reverify the row after Authority authorization
        by calling ``reverify_cut_evidence`` in its complete owner composite.
        """
        record = cls._cold_ledger_cut_record(
            cut_ledger_path=cut_ledger_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        return _validate_ledger_cut_owner_row(record["owner_row"])

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ) -> dict:
        """Recompute the original Ledger row, including a proven absent file."""
        if cls is not PaperLedgerStore:
            raise LedgerError("LEDGER_CUT_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper.sqlite3":
            raise LedgerError("LEDGER_CUT_OWNER_PATH_MISMATCH")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
                row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
                return row
            if sidecars:
                raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
            root = dict(source_root_identity) if isinstance(source_root_identity, Mapping) else source_root_identity
            return cls.recompute_cut_owner_row_from_cold_copy(
                cut_ledger_path=path,
                expected_account_id=expected_account_id,
                source_root_identity=root,
                profile_lease_generation=profile_lease_generation,
            )
        except LedgerError:
            raise
        except PathGuardError as exc:
            raise LedgerError("LEDGER_PATH_UNTRUSTED") from exc
        except (OSError, TypeError, ValueError) as exc:
            raise LedgerError("LEDGER_CUT_RECOMPUTE_FAILED") from exc

    @classmethod
    def _cold_ledger_cut_record(
        cls,
        *,
        cut_ledger_path: str | Path,
        expected_account_id: str,
        source_root_identity: dict,
        profile_lease_generation: int,
    ) -> dict:
        if Path(cut_ledger_path).name != "paper.sqlite3":
            raise LedgerError("LEDGER_CUT_OWNER_PATH_MISMATCH")
        result = cls.inspect_cold_copy(
            cut_ledger_path, expected_account_id=expected_account_id,
        )
        facts = _facts_from_cold_ledger_result(
            result, expected_account_id=expected_account_id,
        )
        return _ledger_cut_record(
            facts,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            owned_paths=("paper.sqlite3",),
        )

    @classmethod
    def _profile_backup_v8_semantic_projection_from_connection(
        cls, db, *, expected_account_id, owner_row,
    ):
        """Materialize all persisted Ledger semantics after owner validation.

        The projection is plain checkpoint input, not a capability. Its
        account state, command records, audit rows, and optional account setup
        are re-read by the original Ledger owner.
        """
        state = cls._load(db)
        if state.get("account_id") != expected_account_id:
            raise LedgerError("LEDGER_ACCOUNT_BINDING_MISMATCH")
        commands = [
            {"key": key, "body": body, "result": result}
            for key, body, result in db.execute(
                "SELECT key,body,result FROM commands ORDER BY key"
            )
        ]
        audit = [
            {"seq": seq, "body": body, "previous": previous, "digest": digest}
            for seq, body, previous, digest in db.execute(
                "SELECT seq,body,previous,digest FROM audit ORDER BY seq"
            )
        ]
        setup_present = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_setup'"
        ).fetchone() is not None
        if setup_present:
            setup_columns = tuple(row[1] for row in db.execute("PRAGMA table_info(account_setup)"))
            old_row_factory = db.row_factory
            db.row_factory = sqlite3.Row
            try:
                setup_rows = [dict(row) for row in db.execute("SELECT * FROM account_setup ORDER BY id")]
            finally:
                db.row_factory = old_row_factory
        else:
            setup_columns = ()
            setup_rows = []
        return {
            "owner_id": _LEDGER_OWNER_ID,
            "owner_row": owner_row,
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {
                "account_id": expected_account_id,
                "account_type": state.get("account_type", "PAPER_CASH"),
                "ledger_state": state,
                "commands": commands,
                "audit": audit,
                "account_setup": {
                    "present": setup_present,
                    "columns": list(setup_columns),
                    "rows": setup_rows,
                },
            },
        }

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id, target_snapshot_cut,
    ):
        """Read complete Ledger semantics under the exact target snapshot cut."""
        if type(self) is not PaperLedgerStore:
            raise LedgerError("LEDGER_ORIGINAL_OWNER_REQUIRED")
        lease = self.profile_lease
        try:
            lease.assert_snapshot_cut(target_snapshot_cut)
            owner_row = self.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=target_snapshot_cut,
                expected_account_id=expected_account_id,
            )
            if owner_row.get("disposition") != "INITIALIZED":
                lease.assert_snapshot_cut(target_snapshot_cut)
                return {
                    "owner_id": _LEDGER_OWNER_ID,
                    "owner_row": owner_row,
                    "disposition": owner_row["disposition"],
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            lease.assert_snapshot_cut(target_snapshot_cut)
            # The snapshot barrier has already frozen new Lease operations.
            # As with capture_cut_evidence(), use a direct read-only connection
            # bound by the active token instead of re-entering operation().
            db = self._connect()
            try:
                lease.assert_snapshot_cut(target_snapshot_cut)
                db.execute("BEGIN")
                projection = self._profile_backup_v8_semantic_projection_from_connection(
                    db, expected_account_id=expected_account_id, owner_row=owner_row,
                )
                db.commit()
            finally:
                db.close()
            lease.assert_snapshot_cut(target_snapshot_cut)
            return projection
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute complete Ledger semantics from the immutable source copy."""
        if cls is not PaperLedgerStore:
            raise LedgerError("LEDGER_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper.sqlite3":
            raise LedgerError("LEDGER_CUT_COPY_INVALID")
        owner_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=path, expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        if owner_row.get("disposition") != "INITIALIZED":
            return {
                "owner_id": _LEDGER_OWNER_ID,
                "owner_row": owner_row,
                "disposition": owner_row["disposition"],
                "absence_kind": "FILE_ABSENT",
                "semantic_payload": {"account_id": expected_account_id},
            }
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            assert_sqlite_owned_paths(path, allow_missing=False)
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
            from aq_next.persistence.profile_backup import _Deadline, _readonly_database
            with closing(_readonly_database(path, _Deadline(30.0), immutable=True)) as db:
                db.execute("BEGIN")
                projection = cls._profile_backup_v8_semantic_projection_from_connection(
                    db, expected_account_id=expected_account_id, owner_row=owner_row,
                )
                db.commit()
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise LedgerError("LEDGER_CUT_SIDECAR_UNVERIFIED")
            return projection
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("LEDGER_CUT_RECOMPUTE_FAILED") from exc

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls,
        *,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir,
        target_profile_lease,
        target_snapshot_cut,
    ):
        """Issue Ledger's exact target-cut proof using the existing STOPPED rule."""
        if cls is not PaperLedgerStore:
            raise LedgerError("LEDGER_ORIGINAL_OWNER_REQUIRED")
        try:
            from aq_next.persistence.profile_backup import (
                ProfileBackupCutEvidence,
                ProfileBackupOwnerEvidence,
                ProfileBackupOwnerSuccessorCheckpointRow,
                ProfileBackupOwnerSuccessorRow,
                ProfileBackupRootIdentity,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
                _assert_profile_cut_revalidation_issued,
            )
        except Exception as exc:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_SHARED_TYPES_UNAVAILABLE") from exc
        if (
            type(authority_verified_cut_evidence) is not ProfileCutRevalidation
            or type(authority_verified_owner_row) is not ProfileBackupOwnerEvidence
            or type(restore_target_grant) is not ProfileRestoreTargetGrant
            or type(target_profile_lease) is not ProfileLease
        ):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_CONTEXT_INVALID")
        try:
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            receipt = revalidation.receipt
            if (
                type(evidence) is not ProfileBackupCutEvidence
                or evidence.manifest_schema != "AQN-PROFILE-BACKUP-MANIFEST/8"
                or authority_verified_owner_row.owner_id != _LEDGER_OWNER_ID
                or evidence.manifest_sha256 != receipt.manifest_sha256
                or evidence.profile_id != receipt.profile_id
                or evidence.account_id != receipt.account_id
                or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
                or evidence.lease_cut_generation != receipt.lease_cut_generation
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_CUT_INVALID")
            source_owner_row = _profile_backup_owner_evidence_payload(
                authority_verified_owner_row, owner_id=_LEDGER_OWNER_ID,
            )
            source_rows = [row for row in evidence.owners if row.owner_id == _LEDGER_OWNER_ID]
            if (
                len(source_rows) != 1
                or _profile_backup_owner_evidence_payload(
                    source_rows[0], owner_id=_LEDGER_OWNER_ID,
                ) != source_owner_row
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_SOURCE_ROW_MISMATCH")
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_root_record = _v8_source_root_identity(target_profile_lease)
            target_root_identity = ProfileBackupRootIdentity(**target_root_record)
            receipt_sha256 = _profile_backup_ledger_successor_digest(asdict(receipt))
            grant_sha256 = _profile_backup_ledger_successor_digest(asdict(restore_target_grant))
            if (
                restore_target_grant.scope != "PRODUCTION"
                or restore_target_grant.cut_id != receipt.cut_id
                or restore_target_grant.cut_receipt_sha256 != receipt_sha256
                or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
                or restore_target_grant.profile_id != evidence.profile_id
                or restore_target_grant.account_id != evidence.account_id
                or restore_target_grant.source_profile_binding != evidence.profile_binding_sha256
                or restore_target_grant.target_profile_binding != target_root_identity.profile_binding_sha256
                or restore_target_grant.staging_root_device != int(target_root_identity.volume_id)
                or restore_target_grant.staging_root_file_id != int(target_root_identity.file_id)
                or restore_target_grant.marker_sha256 == ""
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TARGET_BINDING_INVALID")
            bundle_root = Path(bundle_dir).expanduser().absolute()
            source_path = bundle_root / "paper.sqlite3"
            source_projection = cls.recompute_profile_backup_v8_owner_semantic_projection(
                cold_owned_path=source_path,
                expected_account_id=evidence.account_id,
                source_root_identity=asdict(evidence.source_root_identity),
                profile_lease_generation=evidence.lease_cut_generation,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            if (
                source_projection.get("owner_row") != source_owner_row
                or source_projection.get("disposition") != "INITIALIZED"
                or source_projection.get("absence_kind") is not None
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_SOURCE_PROJECTION_MISMATCH")

            reverified_cut = cls.reverify_cut_evidence(
                cut_ledger_path=source_path,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=authority_verified_owner_row,
            )
            target_path = target_profile_lease.assert_store_path(
                Path(target_profile_lease.profile_root).absolute() / "paper.sqlite3",
            )
            target_store = cls(
                target_path, policies={}, calendars={}, profile_lease=target_profile_lease,
            )
            target_projection = target_store.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id=evidence.account_id,
                target_snapshot_cut=target_snapshot_cut,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            if (
                target_projection.get("owner_id") != _LEDGER_OWNER_ID
                or target_projection.get("disposition") != "INITIALIZED"
                or target_projection.get("absence_kind") is not None
                or type(target_projection.get("semantic_payload")) is not dict
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TARGET_PROJECTION_INVALID")
            ledger_successor = target_store.verify_owner_successor(
                reverified_cut, target_snapshot_cut=target_snapshot_cut,
            )
            ledger_successor.assert_current(
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            successor_record = ledger_successor._record()
            comparison_kind = successor_record.get("successor_kind")
            if comparison_kind not in {"SAME_HEAD_IDENTICAL", "LEGAL_APPEND_DESCENDANT"}:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_KIND_INVALID")
            source_payload = source_projection["semantic_payload"]
            target_payload = target_projection["semantic_payload"]
            source_semantic_sha256 = _profile_backup_ledger_successor_digest(source_payload)
            target_semantic_sha256 = _profile_backup_ledger_successor_digest(target_payload)
            checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
                schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
                policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
                owner_id=_LEDGER_OWNER_ID,
                source_disposition="INITIALIZED",
                source_absence_kind=None,
                target_disposition="INITIALIZED",
                target_absence_kind=None,
                source_semantic_payload=source_payload,
                target_semantic_payload=target_payload,
                source_semantic_sha256=source_semantic_sha256,
                target_semantic_sha256=target_semantic_sha256,
                comparison_kind=comparison_kind,
                source_owner_head_sha256=source_owner_row["head_sha256"],
                target_owner_head_sha256=target_semantic_sha256,
                path_rebindings=(),
            )
            current_proof_head = target_projection["owner_row"].get("head_sha256")
            if not _digest_text(current_proof_head):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_TARGET_HEAD_INVALID")
            owner_successor_row = ProfileBackupOwnerSuccessorRow(
                checkpoint_row=checkpoint_row,
                stable_target_semantic_head=target_semantic_sha256,
                current_target_proof_head=current_proof_head,
                target_profile_id=restore_target_grant.profile_id,
                target_account_id=restore_target_grant.account_id,
                target_profile_binding=target_root_identity.profile_binding_sha256,
                target_root_identity=target_root_identity,
                source_cut_id=receipt.cut_id,
                source_cut_receipt_sha256=receipt_sha256,
                source_manifest_sha256=evidence.manifest_sha256,
                grant_id=restore_target_grant.grant_id,
                grant_sha256=grant_sha256,
                stopped_marker_sha256=restore_target_grant.marker_sha256,
                target_lease_generation=target_snapshot_cut.generation,
                owner_seal=_PROFILE_BACKUP_LEDGER_SUCCESSOR_SEAL,
                _target_profile_lease=target_profile_lease,
                _target_snapshot_cut=target_snapshot_cut,
            )
            facts: dict[str, object] = {
                "authority_verified_cut_evidence": revalidation,
                "source_owner_row": source_owner_row,
                "restore_target_grant": restore_target_grant,
                "bundle_dir": bundle_root,
                "target_profile_lease": target_profile_lease,
                "target_snapshot_cut": target_snapshot_cut,
                "target_store": target_store,
                "target_owner_row": target_projection["owner_row"],
                "target_semantic_payload": target_payload,
                "ledger_successor": ledger_successor,
                "target_root_identity": target_root_record,
            }
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            _register_profile_backup_ledger_successor_row(owner_successor_row, facts)
            return owner_successor_row
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_UNVERIFIED") from exc

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls,
        value,
        *,
        authority_verified_cut_evidence,
        restore_target_grant,
        target_profile_lease,
        target_snapshot_cut,
    ) -> None:
        if cls is not PaperLedgerStore:
            raise LedgerError("LEDGER_ORIGINAL_OWNER_REQUIRED")
        try:
            from aq_next.persistence.profile_backup import (
                ProfileBackupCutEvidence,
                ProfileBackupOwnerEvidence,
                ProfileBackupOwnerSuccessorRow,
                _thaw_owner_successor_json,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
                _assert_profile_cut_revalidation_issued,
            )
            if (
                type(value) is not ProfileBackupOwnerSuccessorRow
                or value.owner_id != _LEDGER_OWNER_ID
                or value.owner_seal is not _PROFILE_BACKUP_LEDGER_SUCCESSOR_SEAL
                or type(authority_verified_cut_evidence) is not ProfileCutRevalidation
                or type(restore_target_grant) is not ProfileRestoreTargetGrant
                or type(target_profile_lease) is not ProfileLease
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            if type(evidence) is not ProfileBackupCutEvidence:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_LEDGER_SUCCESSOR_LOCK:
                issued = _ledger_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if (
                facts.get("authority_verified_cut_evidence") is not revalidation
                or facts.get("restore_target_grant") is not restore_target_grant
                or facts.get("target_profile_lease") is not target_profile_lease
                or facts.get("target_snapshot_cut") is not target_snapshot_cut
                or value.checkpoint_row.source_owner_head_sha256
                != facts["source_owner_row"]["head_sha256"]
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            source_rows = [row for row in evidence.owners if row.owner_id == _LEDGER_OWNER_ID]
            if (
                len(source_rows) != 1
                or _profile_backup_owner_evidence_payload(
                    source_rows[0], owner_id=_LEDGER_OWNER_ID,
                ) != facts["source_owner_row"]
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_root_record = _v8_source_root_identity(target_profile_lease)
            grant_sha256 = _profile_backup_ledger_successor_digest(asdict(restore_target_grant))
            receipt_sha256 = _profile_backup_ledger_successor_digest(asdict(revalidation.receipt))
            if (
                value.target_profile_id != restore_target_grant.profile_id
                or value.target_account_id != restore_target_grant.account_id
                or value.target_profile_binding != target_root_record["profile_binding_sha256"]
                or value.target_root_identity.profile_binding_sha256
                != target_root_record["profile_binding_sha256"]
                or value.target_root_identity.volume_id != target_root_record["volume_id"]
                or value.target_root_identity.file_id != target_root_record["file_id"]
                or value.source_cut_id != revalidation.receipt.cut_id
                or value.source_cut_receipt_sha256 != receipt_sha256
                or value.source_manifest_sha256 != evidence.manifest_sha256
                or value.grant_id != restore_target_grant.grant_id
                or value.grant_sha256 != grant_sha256
                or value.stopped_marker_sha256 != restore_target_grant.marker_sha256
                or value.target_lease_generation != target_snapshot_cut.generation
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            target_store = facts["target_store"]
            target_projection = target_store.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id=evidence.account_id,
                target_snapshot_cut=target_snapshot_cut,
            )
            target_semantic_sha256 = _profile_backup_ledger_successor_digest(
                target_projection["semantic_payload"],
            )
            target_semantic_payload = _thaw_owner_successor_json(
                value.checkpoint_row.target_semantic_payload,
            )
            if (
                target_projection["owner_row"] != facts["target_owner_row"]
                or canonical(target_projection["semantic_payload"])
                != canonical(target_semantic_payload)
                or target_semantic_sha256 != value.stable_target_semantic_head
                or target_semantic_sha256 != value.checkpoint_row.target_semantic_sha256
            ):
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            ledger_successor = facts["ledger_successor"]
            ledger_successor.assert_current(
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            proof_head = target_projection["owner_row"].get("head_sha256")
            if proof_head != value.current_target_proof_head:
                raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE")
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_STALE") from exc

    @classmethod
    def reverify_cut_evidence(
        cls,
        *,
        cut_ledger_path: str | Path,
        authority_verified_cut_evidence: object,
        authority_verified_owner_row: object | None = None,
    ) -> LedgerCutEvidence:
        """Re-derive Ledger facts after the caller verified V8 cut authority.

        This owner recheck deliberately does not verify the authority signature
        and cannot grant migration. Maintenance must first cold-verify the
        signed cut and bind its owner row, then pass that exact
        ``ProfileCutRevalidation`` here. Stage8 still requires Maintenance's
        complete all-owner composite.
        """
        try:
            from aq_next.persistence.profile_backup import (
                ProfileBackupCutEvidence, ProfileBackupOwnerEvidence,
                ProfileBackupRootIdentity,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutReceipt, ProfileCutRevalidation,
                _assert_profile_cut_revalidation_issued,
            )
        except Exception as exc:
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID") from exc
        revalidation = authority_verified_cut_evidence
        try:
            # The wrapper's fields are public evidence, not proof that the
            # original Authority performed current signed-cut verification.
            # Only its issuer can establish that this exact object was minted
            # after a successful production revalidation; dataclass copies and
            # caller-constructed values must fail before any field is trusted.
            _assert_profile_cut_revalidation_issued(revalidation)
        except Exception as exc:
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID") from exc
        if type(revalidation) is not ProfileCutRevalidation:
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID")
        evidence = revalidation.source_evidence
        receipt = revalidation.receipt
        if (type(evidence) is not ProfileBackupCutEvidence
                or type(receipt) is not ProfileCutReceipt
                or receipt.schema_id != "AQN-PROFILE-CUT-RECEIPT/1"
                or receipt.scope != "PRODUCTION"
                or type(receipt.cut_generation) is not int
                or receipt.cut_generation < 1
                or revalidation.cut_generation != receipt.cut_generation
                or type(revalidation.authority_sequence) is not int
                or revalidation.authority_sequence < receipt.issued_sequence):
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID")
        if (evidence.schema_id != "AQN-PROFILE-BACKUP-CUT-EVIDENCE/1"
                or evidence.manifest_schema != "AQN-PROFILE-BACKUP-MANIFEST/8"
                or type(evidence.account_id) is not str or not evidence.account_id
                or type(evidence.profile_id) is not str or not evidence.profile_id
                or not _digest_text(evidence.manifest_sha256)
                or not _digest_text(evidence.inventory_sha256)
                or not _digest_text(evidence.profile_binding_sha256)
                or type(evidence.lease_cut_generation) is not int
                or evidence.lease_cut_generation < 1
                or type(evidence.owners) is not tuple):
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID")
        if (type(evidence.source_root_identity) is not ProfileBackupRootIdentity
                or evidence.source_root_identity.profile_binding_sha256
                != evidence.profile_binding_sha256):
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID")
        if (
            receipt.manifest_schema != evidence.manifest_schema
            or receipt.manifest_sha256 != evidence.manifest_sha256
            or receipt.inventory_sha256 != evidence.inventory_sha256
            or receipt.profile_id != evidence.profile_id
            or receipt.account_id != evidence.account_id
            or receipt.profile_binding_sha256 != evidence.profile_binding_sha256
            or receipt.source_volume_id != evidence.source_root_identity.volume_id
            or receipt.source_file_id != evidence.source_root_identity.file_id
            or receipt.lease_cut_generation != evidence.lease_cut_generation
            or receipt.owner_evidence_sha256 != evidence.owner_evidence_sha256
        ):
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID")
        try:
            from aq_next.persistence.profile_backup import _owner_evidence_sha256

            if evidence.owner_evidence_sha256 != _owner_evidence_sha256(evidence.owners):
                raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID")
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID") from exc
        rows = [row for row in evidence.owners
                if type(row) is ProfileBackupOwnerEvidence and row.owner_id == _LEDGER_OWNER_ID]
        if len(rows) != 1:
            raise LedgerError("LEDGER_CUT_OWNER_ROW_MISSING")
        owner = rows[0]
        row = {
            "owner_id": owner.owner_id,
            "schema_id": owner.schema_id,
            "schema_version": owner.schema_version,
            "owned_paths": list(owner.owned_paths),
            "disposition": owner.disposition,
            "head_sha256": owner.head_sha256,
            "validation_result": owner.validation_result,
        }
        row = _validate_ledger_cut_owner_row(row)
        if row["owned_paths"] != ["paper.sqlite3"]:
            raise LedgerError("LEDGER_CUT_OWNER_ROW_MISMATCH")
        if authority_verified_owner_row is not None:
            if type(authority_verified_owner_row) is ProfileBackupOwnerEvidence:
                authority_verified_owner_row = {
                    "owner_id": authority_verified_owner_row.owner_id,
                    "schema_id": authority_verified_owner_row.schema_id,
                    "schema_version": authority_verified_owner_row.schema_version,
                    "owned_paths": list(authority_verified_owner_row.owned_paths),
                    "disposition": authority_verified_owner_row.disposition,
                    "head_sha256": authority_verified_owner_row.head_sha256,
                    "validation_result": authority_verified_owner_row.validation_result,
                }
            supplied_row = _validate_ledger_cut_owner_row(authority_verified_owner_row)
            if canonical(supplied_row) != canonical(row):
                raise LedgerError("LEDGER_CUT_OWNER_ROW_MISMATCH")
        try:
            root = {
                "profile_binding_sha256": evidence.source_root_identity.profile_binding_sha256,
                "volume_id": evidence.source_root_identity.volume_id,
                "file_id": evidence.source_root_identity.file_id,
            }
        except AttributeError as exc:
            raise LedgerError("LEDGER_CUT_AUTHORITY_CONTEXT_INVALID") from exc
        expected_record = cls._cold_ledger_cut_record(
            cut_ledger_path=cut_ledger_path,
            expected_account_id=evidence.account_id,
            source_root_identity=root,
            profile_lease_generation=evidence.lease_cut_generation,
        )
        if canonical(expected_record["owner_row"]) != canonical(row):
            raise LedgerError("LEDGER_CUT_OWNER_ROW_MISMATCH")
        return LedgerCutEvidence(_LEDGER_OWNER_EVIDENCE_SEAL, expected_record)

    def verify_owner_successor(
        self, cut: LedgerCutEvidence, *, target_snapshot_cut: object | None = None,
    ) -> VerifiedOwnerSuccessor:
        """Prove this exact current Ledger is a STOPPED legal descendant of cut.

        Successor composition passes the one target snapshot token that is
        shared with every original owner. Legacy callers may omit it; such a
        proof is not accepted as a V3 snapshot-bound owner proof.
        """
        if type(cut) is not LedgerCutEvidence or cut._seal is not _LEDGER_OWNER_EVIDENCE_SEAL:
            raise LedgerError("LEDGER_CUT_EVIDENCE_INVALID")
        cut_record = _validate_ledger_cut_record(cut._record())
        if target_snapshot_cut is not None:
            try:
                self.profile_lease.assert_snapshot_cut(target_snapshot_cut)
            except ProfileLeaseError as exc:
                raise LedgerError(exc.code) from exc
        record = self._build_owner_successor_record(
            cut_record, target_snapshot_cut=target_snapshot_cut,
        )
        if target_snapshot_cut is not None:
            try:
                self.profile_lease.assert_snapshot_cut(target_snapshot_cut)
            except ProfileLeaseError as exc:
                raise LedgerError(exc.code) from exc
        return VerifiedOwnerSuccessor(
            _LEDGER_OWNER_EVIDENCE_SEAL, record, ledger=self,
            lease=self.profile_lease, cut_record_json=canonical(cut_record),
            target_snapshot_cut=target_snapshot_cut,
        )

    def _build_owner_successor_record(
        self, cut_record: dict, *, target_snapshot_cut: object | None = None,
    ) -> dict:
        cut_record = _validate_ledger_cut_record(cut_record)
        try:
            if target_snapshot_cut is None:
                self.profile_lease.assert_owner()
            else:
                self.profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        if target_snapshot_cut is None:
            with self._read_connection() as db:
                db.execute("BEGIN")
                state = self._load(db)
                facts = _ledger_facts_from_connection(db, state)
                prefix = db.execute(
                    "SELECT digest FROM audit WHERE seq=?", (cut_record["verified_head"]["sequence"],),
                ).fetchone()
                suffix_rows = db.execute(
                    "SELECT seq,body FROM audit WHERE seq>? ORDER BY seq",
                    (cut_record["verified_head"]["sequence"],),
                ).fetchall()
        else:
            # A caller holding the shared target cut must not acquire another
            # Lease operation while the profile is frozen. Read directly and
            # validate the exact token on both sides of the SQLite snapshot.
            db = self._connect()
            try:
                self.profile_lease.assert_snapshot_cut(target_snapshot_cut)
                db.execute("BEGIN")
                state = self._load(db)
                facts = _ledger_facts_from_connection(db, state)
                prefix = db.execute(
                    "SELECT digest FROM audit WHERE seq=?", (cut_record["verified_head"]["sequence"],),
                ).fetchone()
                suffix_rows = db.execute(
                    "SELECT seq,body FROM audit WHERE seq>? ORDER BY seq",
                    (cut_record["verified_head"]["sequence"],),
                ).fetchall()
                db.commit()
            finally:
                db.close()
        try:
            if target_snapshot_cut is None:
                self.profile_lease.assert_owner()
            else:
                self.profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        if facts["account_id"] != cut_record["account_id"]:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_ACCOUNT_MISMATCH")
        if facts["account_type"] != cut_record["account_type"]:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_ACCOUNT_TYPE_MISMATCH")
        if state.get("new_enabled") is not False:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_NOT_STOPPED")
        short_state = state.get("credit_short_state")
        if (type(short_state) is dict
                and (short_state.get("new_risk_enabled") is not False
                     or short_state.get("paused") is not True)):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_NOT_STOPPED")

        cut_head = cut_record["verified_head"]
        current_head = facts["verified_head"]
        if current_head["sequence"] < cut_head["sequence"]:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_CUT_HEAD_MISSING")
        if prefix is None or prefix[0] != cut_head["digest"]:
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_CUT_HEAD_MISMATCH")
        same_head = current_head == cut_head
        if same_head and (
            facts["state_digest"] != cut_record["state_digest"]
            or facts["financial_conservation_digest"]
            != cut_record["financial_conservation_digest"]
            or facts["ledger_version"] != cut_record["ledger_version"]
        ):
            raise LedgerError("LEDGER_OWNER_SUCCESSOR_EQUAL_HEAD_STATE_MISMATCH")
        _validate_ledger_owner_successor_transition(
            cut_record["successor_baseline"], state, suffix_rows,
        )

        target_root = _profile_root_identity_record(self.profile_lease)
        current_owner_facts = {
            **{key: value for key, value in facts.items() if key != "successor_baseline"},
            "source_root_identity": cut_record["source_root_identity"],
            "source_lease_cut_generation": cut_record["profile_lease_generation"],
            "source_owner_head_sha256": cut_record["owner_row"]["head_sha256"],
            "target_root_identity": target_root,
            "successor_kind": "SAME_HEAD_IDENTICAL" if same_head else "LEGAL_APPEND_DESCENDANT",
        }
        owner_row = {
            "owner_id": _LEDGER_OWNER_ID,
            "schema_id": _LEDGER_OWNER_SCHEMA,
            "schema_version": 1,
            "owned_paths": list(cut_record["owner_row"]["owned_paths"]),
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(
                canonical(current_owner_facts).encode("utf-8")
            ).hexdigest(),
            "validation_result": "PASS",
        }
        record = {
            "schema_id": LEDGER_OWNER_SUCCESSOR_SCHEMA_ID,
            "owner_row": owner_row,
            **current_owner_facts,
        }
        if target_snapshot_cut is not None:
            try:
                self.profile_lease.assert_snapshot_cut(target_snapshot_cut)
            except ProfileLeaseError as exc:
                raise LedgerError(exc.code) from exc
        return record

    @contextmanager
    def _transaction(self, guard=None, *, commit_context=None):
        try:
            with self.profile_lease.commit_operation(), self.profile_lease.sqlite_connection_scope():
                db = self._connect(write=True)
                transaction_context = None
                previous_transaction_context = None
                try:
                    db.execute("BEGIN IMMEDIATE")
                    self._ensure_schema(db)
                    if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                        raise LedgerError("LEDGER_UNTRUSTED")
                    previous_transaction_context = getattr(
                        self._transaction_identity_context_local, "current", None,
                    )
                    transaction_context = {
                        "token": object(), "store": self, "connection": db,
                        "profile_lease": self.profile_lease,
                        "thread_id": threading.get_ident(), "stage": "transaction",
                        "pending_durability_observation": None,
                        "active": True, "end_callbacks": [],
                    }
                    self._transaction_identity_context_local.current = transaction_context
                    yield db
                    self._fault_before_commit(db)
                    if commit_context is None:
                        if guard:
                            self._run_transaction_final_guard(db, guard)
                        db.commit()
                    else:
                        # Optional, purely in-memory commit capability. It is
                        # entered only after the existing fault hook and while
                        # the original profile commit fence remains held.
                        with commit_context(db.rollback) as commit_context_value:
                            try:
                                validator = getattr(
                                    commit_context_value, "validate_before_commit", None,
                                )
                                if callable(validator):
                                    # A commit fence is distinct from the optional
                                    # trusted commit clock used by time-sensitive guards.
                                    commit_clock = getattr(
                                        commit_context_value, "commit_clock", None,
                                    )
                                else:
                                    # Preserve existing callable commit-clock contexts.
                                    commit_clock = commit_context_value
                                if guard:
                                    self._run_transaction_final_guard(db, guard, commit_clock)
                                if callable(validator):
                                    validator()
                                db.commit()
                            except BaseException:
                                db.rollback()
                                raise
                except BaseException:
                    db.rollback()
                    raise
                finally:
                    try:
                        if transaction_context is not None:
                            transaction_context["active"] = False
                            callbacks = tuple(reversed(transaction_context["end_callbacks"]))
                            transaction_context["end_callbacks"].clear()
                            for callback in callbacks:
                                callback()
                    finally:
                        if (transaction_context is not None
                                and getattr(self._transaction_identity_context_local, "current", None)
                                is transaction_context):
                            if previous_transaction_context is None:
                                self._transaction_identity_context_local.__dict__.pop("current", None)
                            else:
                                self._transaction_identity_context_local.current = previous_transaction_context
                        db.close()
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    def _transaction_identity_context_state(self):
        if type(self) is not PaperLedgerStore:
            return None
        context = getattr(self._transaction_identity_context_local, "current", None)
        connection = context.get("connection") if type(context) is dict else None
        if (type(context) is not dict or context.get("store") is not self
                or context.get("active") is not True
                or context.get("thread_id") != threading.get_ident()
                or context.get("stage") not in {"transaction", "before_commit", "final_guard"}
                or type(connection) is not sqlite3.Connection
                or not connection.in_transaction):
            return None
        return context

    def _current_transaction_identity_context(self):
        context = self._transaction_identity_context_state()
        if context is None:
            return None
        return context["token"], context["connection"], context["stage"]

    def _register_transaction_end_callback(self, transaction_token, callback):
        context = self._transaction_identity_context_state()
        before_commit = self._current_before_commit_context()
        if (context is None or context["token"] is not transaction_token
                or context["stage"] != "before_commit"
                or before_commit is None or before_commit[1] is not context["connection"]
                or not callable(callback)):
            raise LedgerError("LEDGER_PRECOMMIT_CONTEXT_INVALID")
        context["end_callbacks"].append(callback)

    def _run_transaction_final_guard(self, db, guard, *args):
        context = self._transaction_identity_context_state()
        if (context is None or context["connection"] is not db
                or context["stage"] != "transaction"):
            return guard(*args)
        context["stage"] = "final_guard"
        try:
            return guard(*args)
        finally:
            if (context["active"] is True
                    and getattr(self._transaction_identity_context_local, "current", None) is context):
                context["stage"] = "transaction"

    def _fault_before_commit(self, db):
        if (type(self) is not PaperLedgerStore or type(db) is not sqlite3.Connection
                or not db.in_transaction):
            raise LedgerError("LEDGER_PRECOMMIT_CONTEXT_INVALID")
        previous = getattr(self._before_commit_context_local, "current", None)
        token = object()
        self._before_commit_context_local.current = (
            token, self, db, threading.get_ident(),
        )
        transaction_context = self._transaction_identity_context_state()
        previous_stage = transaction_context["stage"] if transaction_context is not None else None
        if transaction_context is not None and transaction_context["connection"] is db:
            transaction_context["stage"] = "before_commit"
        try:
            return self.fault("before_commit")
        finally:
            if (transaction_context is not None
                    and getattr(self._transaction_identity_context_local, "current", None) is transaction_context
                    and transaction_context["active"] is True):
                transaction_context["stage"] = previous_stage
            if previous is None:
                self._before_commit_context_local.__dict__.pop("current", None)
            else:
                self._before_commit_context_local.current = previous

    def _current_before_commit_context(self):
        if type(self) is not PaperLedgerStore:
            return None
        context = getattr(self._before_commit_context_local, "current", None)
        if (type(context) is not tuple or len(context) != 4
                or context[1] is not self
                or context[3] != threading.get_ident()
                or type(context[2]) is not sqlite3.Connection
                or not context[2].in_transaction):
            return None
        return context[0], context[2]

    @contextmanager
    def _pending_durability_commit_observer(self, callback):
        """Bind one in-memory owner to this thread's verified command commits."""
        if type(self) is not PaperLedgerStore or not callable(callback):
            raise LedgerError("LEDGER_PENDING_DURABILITY_OBSERVER_INVALID")
        thread_id = threading.get_ident()
        if self.profile_lease._commit_operations.get(thread_id, 0) < 1:
            raise LedgerError("LEDGER_PENDING_DURABILITY_OBSERVER_SCOPE_REQUIRED")
        previous = getattr(self._pending_durability_observer_local, "current", None)
        context = {
            "ledger": self, "thread_id": thread_id,
            "callback": callback, "active": True, "nonce": object(),
            "current_proof": None, "accepted_pending_proof": None,
            "publishing": False,
            "validated_proof": None, "accepted_pending_receipt": None,
        }
        self._pending_durability_observer_local.current = context
        try:
            yield
        finally:
            context["active"] = False
            proof = context.get("current_proof")
            if type(proof) is _PendingDurabilityCommitProof:
                proof._invalidate()
            context["current_proof"] = None
            context["accepted_pending_proof"] = None
            context["accepted_pending_receipt"] = None
            context["publishing"] = False
            if getattr(self._pending_durability_observer_local, "current", None) is context:
                if previous is None:
                    self._pending_durability_observer_local.__dict__.pop("current", None)
                else:
                    self._pending_durability_observer_local.current = previous

    def _validate_pending_durability_commit_proof(self, proof, *, stage):
        context = getattr(self._pending_durability_observer_local, "current", None)
        if (type(proof) is not _PendingDurabilityCommitProof
                or proof._token is not _PENDING_DURABILITY_COMMIT_PROOF_TOKEN
                or proof._ledger is not self
                or proof._profile_lease is not self.profile_lease
                or proof._thread_id != threading.get_ident()
                or proof._active is not True
                or proof._stage != stage
                or stage not in {"PENDING", "VERIFIED"}
                or type(context) is not dict
                or context.get("ledger") is not self
                or context.get("thread_id") != threading.get_ident()
                or context.get("active") is not True
                or context.get("publishing") is not True
                or context.get("current_proof") is not proof
                or proof._observer_nonce is not context.get("nonce")):
            raise LedgerError("LEDGER_PENDING_DURABILITY_PROOF_INVALID")
        context["validated_proof"] = proof
        return proof

    @staticmethod
    def _pending_durability_anchor(state):
        return hashlib.sha256(canonical(anchor_state(state)).encode("utf-8")).hexdigest()

    def _publish_pending_durability_commit(
        self, *, stage, key, payload, expected_version, before_state,
        expected_state, result,
    ):
        context = getattr(self._pending_durability_observer_local, "current", None)
        if (type(context) is not dict or context.get("ledger") is not self
                or context.get("thread_id") != threading.get_ident()
                or context.get("active") is not True
                or not callable(context.get("callback"))):
            return
        if (stage not in {"PENDING", "VERIFIED"}
                or type(key) is not str or not key
                or type(expected_version) is not int
                or type(before_state) is not dict or type(expected_state) is not dict
                or type(payload) is not dict or type(result) is not dict):
            raise LedgerError("LEDGER_PENDING_DURABILITY_PROOF_INVALID")
        try:
            with self._read_connection() as db:
                db.execute("BEGIN")
                persisted = self._load(db)
                row = db.execute(
                    "SELECT body,result FROM commands WHERE key=?", (key,),
                ).fetchone()
                if (canonical(persisted) != canonical(expected_state)
                        or row is None
                        or row[0] != canonical(dict(payload=payload, expected_version=expected_version))):
                    raise LedgerError("LEDGER_PENDING_DURABILITY_COMMIT_CHANGED")
                try:
                    stored_result = json.loads(row[1])
                    command_version = expected_version + 1
                    if (type(stored_result) is not dict
                            or stored_result != result
                            or persisted.get("version") != command_version
                            or before_state.get("version") != expected_version):
                        raise ValueError("command receipt mismatch")
                    pending = persisted.get("pending_commit")
                    if stage == "PENDING":
                        if (type(pending) is not dict
                                or pending.get("key") != key
                                or canonical(pending.get("before_state")) != canonical(before_state)
                                or stored_result.get("timing_status") != "PENDING_DURABILITY_CHECK"):
                            raise ValueError("pending receipt mismatch")
                    elif (pending is not None
                            or stored_result.get("timing_status") != "VERIFIED"):
                        raise ValueError("verified receipt mismatch")
                except (TypeError, ValueError, KeyError) as exc:
                    raise LedgerError("LEDGER_PENDING_DURABILITY_RECEIPT_INVALID") from exc
                # Session anchors use the Ledger's original public projection.
                # Keep raw persisted state/receipt equality above as authority,
                # then derive only the comparable anchor from this same snapshot.
                projected = self._snapshot_projection(db, persisted)
        except LedgerError:
            raise
        except (sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise LedgerError("LEDGER_PENDING_DURABILITY_RECEIPT_UNAVAILABLE") from exc
        proof = _PendingDurabilityCommitProof(
            _token=_PENDING_DURABILITY_COMMIT_PROOF_TOKEN,
            _ledger=self, _profile_lease=self.profile_lease,
            _thread_id=threading.get_ident(), _stage=stage, _key=key,
            _action=payload.get("action"), _expected_version=expected_version,
            _command_version=command_version,
            _before_anchor=(before_state["version"], self._pending_durability_anchor(before_state)),
            _after_anchor=(projected["version"], self._pending_durability_anchor(projected)),
            _before_state_json=canonical(before_state),
            _request_digest=hashlib.sha256(row[0].encode("utf-8")).hexdigest(),
            _receipt_digest=hashlib.sha256(row[1].encode("utf-8")).hexdigest(),
            _observer_nonce=context["nonce"],
        )
        context["current_proof"] = proof
        context["publishing"] = True
        try:
            context["validated_proof"] = None
            context["callback"](proof)
            if context.get("validated_proof") is not proof:
                raise LedgerError("LEDGER_PENDING_DURABILITY_PROOF_INVALID")
            if stage == "PENDING":
                context["accepted_pending_receipt"] = (
                    proof._key, proof._expected_version, proof._command_version,
                    proof._request_digest, proof._receipt_digest,
                    proof._before_anchor, proof._after_anchor,
                )
                context["accepted_pending_proof"] = proof
            else:
                context["accepted_pending_receipt"] = None
                context["accepted_pending_proof"] = None
        finally:
            context["publishing"] = False
            context["current_proof"] = None
            context["validated_proof"] = None
            proof._invalidate()

    def _current_pending_durability_observation_key(self):
        """Return the exact command key only inside its verified observer commit."""
        if type(self) is not PaperLedgerStore:
            return None
        transaction = self._transaction_identity_context_state()
        observer = getattr(self._pending_durability_observer_local, "current", None)
        if (transaction is None or transaction.get("store") is not self
                or transaction.get("profile_lease") is not self.profile_lease
                or transaction.get("stage") != "before_commit"):
            return None
        if (type(observer) is not dict or observer.get("ledger") is not self
                or observer.get("thread_id") != threading.get_ident()
                or observer.get("active") is not True):
            return None
        observation = transaction.get("pending_durability_observation")
        accepted = observer.get("accepted_pending_receipt")
        if (type(observation) is not dict or type(accepted) is not tuple or len(accepted) != 7
                or observation.get("observer_nonce") is not observer.get("nonce")
                or observation.get("key") != accepted[0]
                or observation.get("request_digest") != accepted[3]
                or observation.get("receipt_digest") != accepted[4]
                or type(observation.get("key")) is not str or not observation["key"]):
            return None
        return observation["key"]

    def _current_pending_durability_observation(self):
        """Expose the original command's exact prestate during its verified second commit."""
        key = self._current_pending_durability_observation_key()
        if key is None:
            return None
        transaction = self._transaction_identity_context_state()
        observer = getattr(self._pending_durability_observer_local, "current", None)
        if (transaction is None or transaction.get("store") is not self
                or transaction.get("profile_lease") is not self.profile_lease
                or transaction.get("stage") != "before_commit"
                or type(observer) is not dict):
            return None
        proof = observer.get("accepted_pending_proof")
        accepted = observer.get("accepted_pending_receipt")
        observation = transaction.get("pending_durability_observation")
        if (type(proof) is not _PendingDurabilityCommitProof
                or proof._token is not _PENDING_DURABILITY_COMMIT_PROOF_TOKEN
                or proof._ledger is not self
                or proof._profile_lease is not self.profile_lease
                or proof._thread_id != threading.get_ident()
                or proof._stage != "PENDING"
                or proof._active is not False
                or proof._observer_nonce is not observer.get("nonce")
                or proof._key != key
                or type(accepted) is not tuple or len(accepted) != 7
                or accepted != (
                    proof._key, proof._expected_version, proof._command_version,
                    proof._request_digest, proof._receipt_digest,
                    proof._before_anchor, proof._after_anchor,
                )
                or type(observation) is not dict
                or observation.get("key") != key
                or observation.get("observer_nonce") is not observer.get("nonce")
                or observation.get("request_digest") != proof._request_digest
                or observation.get("receipt_digest") != proof._receipt_digest):
            return None
        connection = transaction.get("connection")
        if type(connection) is not sqlite3.Connection or not connection.in_transaction:
            return None
        try:
            before_state = json.loads(proof._before_state_json)
            pending_projection = json.loads(observation["pending_projection_json"])
            current_state = self._load(connection)
            raw_command = connection.execute(
                "SELECT body,result FROM commands WHERE key=?", (key,),
            ).fetchone()
            if (type(before_state) is not dict
                    or type(pending_projection) is not dict
                    or type(current_state) is not dict
                    or raw_command is None
                    or type(raw_command[0]) is not str
                    or type(raw_command[1]) is not str):
                return None
            self._check(before_state)
            self._check(current_state)
            before_book = self._snapshot_projection(connection, before_state)
            request = json.loads(raw_command[0])
            result = json.loads(raw_command[1])
            if (type(request) is not dict or type(result) is not dict
                    or canonical(request) != raw_command[0]
                    or canonical(result) != raw_command[1]
                    or canonical(current_state) != observation.get("verified_state_json")
                    or hashlib.sha256(raw_command[0].encode("utf-8")).hexdigest()
                        != proof._request_digest
                    or hashlib.sha256(raw_command[1].encode("utf-8")).hexdigest()
                        != observation.get("verified_result_digest")
                    or (before_state.get("version"), self._pending_durability_anchor(before_state))
                        != proof._before_anchor
                    or (pending_projection.get("version"),
                        self._pending_durability_anchor(pending_projection)) != proof._after_anchor
                    or request.get("expected_version") != proof._expected_version
                    or result.get("version") != proof._command_version
                    or result.get("timing_status") != "VERIFIED"
                    or current_state.get("version") != proof._command_version
                    or "pending_commit" in current_state
                    or "pending_changes" in current_state):
                return None
            return {
                "key": key,
                "proof": proof,
                "request": request,
                "result": result,
                "before_state": before_state,
                "before_book": before_book,
                "current_state": current_state,
            }
        except (KeyError, TypeError, ValueError, sqlite3.Error, LedgerError):
            return None

    def initialize(
        self,
        account_id: str,
        cash: str,
        *,
        origin: str,
        command_key: str | None = None,
        guard=None,
        setup_marker: tuple[str, str, str] | None = None,
    ):
        if not account_id or origin not in {"SYNTHETIC", "PAPER_DEFAULT"}:
            raise LedgerError("INVALID_INITIAL_ACCOUNT")
        normalized_cash = str(money(cash))
        initial = dict(account_id=account_id, cash=normalized_cash, initial_cash=normalized_cash,
                       version=0, new_enabled=False, tail_enabled=True, read_enabled=True,
                       hard_lock=False, origin=origin, orders={}, lots=[], realized_pnl="0.00",
                       policy_bindings={k: canonical(v.manifest()) for k, v in self.policies.items()},
                       calendar_bindings={k: list(v) for k, v in self.calendars.items()})
        if command_key is not None and (type(command_key) is not str or not command_key):
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        receipt = None
        request = None
        if command_key is not None:
            request = canonical({"action": "INITIALIZE_ACCOUNT", "initial_cash": normalized_cash})
            receipt = {
                "status": "INITIALIZED",
                "account_id": account_id,
                "initial_cash": normalized_cash,
                "version": 0,
            }
        with self._transaction(guard) as db:
            if command_key is not None:
                prior = db.execute(
                    "SELECT body,result FROM commands WHERE key=?", (command_key,)
                ).fetchone()
                if prior:
                    if prior[0] != request:
                        raise LedgerError("IDEMPOTENCY_CONFLICT")
                    verified = self._load(db)
                    prior_result = json.loads(prior[1])
                    if prior_result != receipt or verified["account_id"] != account_id:
                        raise LedgerError("INITIALIZATION_RECEIPT_INVALID")
                    return prior_result
            if db.execute("SELECT 1 FROM state").fetchone():
                raise LedgerError("ACCOUNT_ALREADY_EXISTS")
            if setup_marker is not None:
                if command_key is None or len(setup_marker) != 3:
                    raise LedgerError("INITIALIZATION_SETUP_INVALID")
                schema, empty_digest, complete_digest = setup_marker
                marker = db.execute(
                    "SELECT schema,status,command_key,request,account_id,digest "
                    "FROM account_setup WHERE id=1"
                ).fetchone()
                if marker != (schema, "EMPTY", None, None, None, empty_digest):
                    raise LedgerError("INITIALIZATION_SETUP_INVALID")
            details = {"account_id": account_id, "origin": origin}
            if command_key is not None:
                command = {
                    "key": command_key,
                    "body": request,
                    "result": canonical(receipt),
                }
                details["command"] = command
            self._save(db, initial, "INITIALIZE", details)
            if command_key is not None:
                db.execute(
                    "INSERT INTO commands VALUES(?,?,?)",
                    (command_key, request, canonical(receipt)),
                )
                if setup_marker is not None:
                    db.execute(
                        "UPDATE account_setup SET status='COMPLETE',command_key=?,"
                        "request=?,account_id=?,digest=? WHERE id=1",
                        (command_key, request, account_id, complete_digest),
                    )
                self.fault("after_command")
        if command_key is not None:
            self.fault("after_commit")
            return receipt

    def initialize_credit(self, account_id, cash, *, policy, command_key, guard=None,
                          setup_marker=None):
        """Persist a disabled credit account through the ordinary ledger genesis.

        This method creates only an inert account.  No credit order action is
        accepted until a later, separately reviewed transaction contract exists.
        """
        from aq_next.execution.credit_contract import initial_credit_state

        if (type(command_key) is not str or not 1 <= len(command_key) <= 256
                or setup_marker is None):
            raise LedgerError("CREDIT_INITIALIZATION_INVALID")
        try:
            command_key.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise LedgerError("CREDIT_INITIALIZATION_INVALID") from exc
        pure = initial_credit_state(account_id=account_id, initial_cash=cash, policy=policy)
        initial = pure.persisted()
        initial.update(
            new_enabled=False, tail_enabled=True, read_enabled=True,
            hard_lock=False, policy_bindings={}, calendar_bindings={},
        )
        request = canonical({
            "action": "INITIALIZE_CREDIT_ACCOUNT", "account_type": "PAPER_CREDIT",
            "initial_cash": initial["initial_cash"],
            "policy_digest": initial["policy_binding"]["policy_digest"],
        })
        receipt = {
            "status": "INITIALIZED", "account_id": account_id,
            "account_type": "PAPER_CREDIT", "initial_cash": initial["initial_cash"],
            "policy_digest": initial["policy_binding"]["policy_digest"],
            "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED", "version": 0,
        }
        with self._transaction(guard) as db:
            prior = db.execute(
                "SELECT body,result FROM commands WHERE key=?", (command_key,)
            ).fetchone()
            if prior:
                if prior[0] != request:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                verified = self._load(db)
                if canonical(verified) != canonical(initial) or json.loads(prior[1]) != receipt:
                    raise LedgerError("INITIALIZATION_RECEIPT_INVALID")
                return json.loads(prior[1])
            if db.execute("SELECT 1 FROM state").fetchone():
                raise LedgerError("ACCOUNT_ALREADY_EXISTS")
            if type(setup_marker) is not tuple or len(setup_marker) != 3:
                raise LedgerError("INITIALIZATION_SETUP_INVALID")
            schema, empty_digest, complete_digest = setup_marker
            marker = db.execute(
                "SELECT schema,status,command_key,request,account_id,digest "
                "FROM account_setup WHERE id=1"
            ).fetchone()
            if marker != (schema, "EMPTY", None, None, None, empty_digest):
                raise LedgerError("INITIALIZATION_SETUP_INVALID")
            command = {"key": command_key, "body": request, "result": canonical(receipt)}
            self._save(db, initial, "INITIALIZE_CREDIT", {
                "account_id": account_id, "account_type": "PAPER_CREDIT",
                "policy_digest": receipt["policy_digest"], "origin": "PAPER_DEFAULT",
                "command": command,
            })
            db.execute("INSERT INTO commands VALUES(?,?,?)",
                       (command_key, request, canonical(receipt)))
            db.execute(
                "UPDATE account_setup SET status='COMPLETE',command_key=?,"
                "request=?,account_id=?,digest=? WHERE id=1",
                (command_key, request, account_id, complete_digest),
            )
            self.fault("after_command")
        self.fault("after_commit")
        return receipt

    @classmethod
    def _load(cls, db, *, include_snapshot_timing=False):
        """Load one state only after verifying its complete persisted history.

        The loader deliberately depends on the class-level state validator, not
        on writer configuration such as policies, calendars, clocks, or fault
        hooks.  Read-only recovery code can therefore reuse the exact audit,
        state-hash, and command-table checks without constructing a writer.
        Only snapshot() also requests a pending-timing iterator from this read.
        """
        row = db.execute("SELECT body FROM state WHERE id=1").fetchone()
        if row is None:
            raise LedgerError("ACCOUNT_NOT_INITIALIZED")
        state = json.loads(row[0])
        cls._check(state)
        previous = "0" * 64
        last_state_hash = None
        commands = {}
        command_history = []
        command_history_positions = {}
        genesis = None
        genesis_seq = None
        audit_count = 0
        audit_events = []
        audit_digests = {}
        for seq, body, prior, digest in db.execute("SELECT seq,body,previous,digest FROM audit ORDER BY seq"):
            audit_count += 1
            if prior != previous or hashlib.sha256((prior + body).encode()).hexdigest() != digest:
                raise LedgerError("AUDIT_CHAIN_INVALID")
            previous = digest
            event = json.loads(body)
            audit_events.append((seq, event))
            audit_digests[seq] = digest
            if genesis is None:
                genesis = event
                genesis_seq = seq
            last_state_hash = event["state_hash"]
            if "command" in event["details"]:
                cmd = event["details"]["command"]
                commands[cmd["key"]] = (cmd["body"], cmd["result"])
                prior_position = command_history_positions.get(cmd["key"])
                if prior_position is None:
                    command_history_positions[cmd["key"]] = len(command_history)
                    command_history.append((cmd["key"], cmd["body"], cmd["result"]))
                else:
                    prior = command_history[prior_position]
                    if prior[1] != cmd["body"]:
                        raise LedgerError("COMMAND_AUDIT_MISMATCH")
                    command_history[prior_position] = (
                        cmd["key"], cmd["body"], cmd["result"]
                    )
        if last_state_hash != hashlib.sha256(canonical(state).encode()).hexdigest():
            raise LedgerError("STATE_AUDIT_MISMATCH")
        stored = {key: (body, result) for key, body, result in db.execute("SELECT key,body,result FROM commands")}
        if stored != commands:
            raise LedgerError("COMMAND_AUDIT_MISMATCH")
        # The genesis action is part of the writable local audit row.  Account
        # identity must also agree with the independently persisted command and
        # (when present) account-setup record.  Old cash ledgers have no setup
        # table, so absence is valid only for cash.
        has_setup = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_setup'"
        ).fetchone() is not None
        setup = None
        if has_setup:
            rows = db.execute(
                "SELECT id,schema,status,command_key,request,account_id,digest "
                "FROM account_setup"
            ).fetchall()
            if len(rows) != 1:
                raise LedgerError("ACCOUNT_SETUP_INVALID")
            setup = rows[0]
            setup_id, schema, status, setup_key, setup_request, setup_account, setup_digest = setup
            if (setup_id != 1 or schema != "AQN-PAPER-ACCOUNT-SETUP@1"
                    or status != "COMPLETE" or type(setup_key) is not str
                    or not 1 <= len(setup_key) <= 256 or type(setup_request) is not str
                    or setup_account != state["account_id"]):
                raise LedgerError("ACCOUNT_SETUP_INVALID")
            try:
                setup_key.encode("utf-8")
                expected_setup_digest = hashlib.sha256(canonical({
                    "account_id": setup_account, "command_key": setup_key,
                    "request": setup_request, "schema": schema, "status": status,
                }).encode()).hexdigest()
            except UnicodeEncodeError as exc:
                raise LedgerError("ACCOUNT_SETUP_INVALID") from exc
            if setup_digest != expected_setup_digest or commands.get(setup_key, (None,))[0] != setup_request:
                raise LedgerError("ACCOUNT_SETUP_INVALID")

        snapshot_pending, snapshot_nonobjects = (set(), set()) if include_snapshot_timing else (None, None)
        is_credit = state.get("account_type") == "PAPER_CREDIT"
        if is_credit:
            if genesis is None or genesis_seq != 1 or setup is None:
                raise LedgerError("CREDIT_GENESIS_INVALID")
            if (type(genesis) is not dict or type(genesis.get("version")) is not int
                    or type(genesis.get("state_hash")) is not str):
                raise LedgerError("CREDIT_GENESIS_INVALID")
            projection = cls._credit_genesis_state(state)
            digest = projection["policy_binding"]["policy_digest"]
            key = setup[3]
            genesis_command = commands.get(key)
            if genesis_command is None:
                raise LedgerError("CREDIT_GENESIS_INVALID")
            request, result = genesis_command
            if type(key) is not str or not 1 <= len(key) <= 256:
                raise LedgerError("CREDIT_GENESIS_INVALID")
            try:
                key.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise LedgerError("CREDIT_GENESIS_INVALID") from exc
            expected_request = canonical({
                "action": "INITIALIZE_CREDIT_ACCOUNT", "account_type": "PAPER_CREDIT",
                "initial_cash": state["initial_cash"], "policy_digest": digest,
            })
            expected_result = canonical({
                "status": "INITIALIZED", "account_id": state["account_id"],
                "account_type": "PAPER_CREDIT", "initial_cash": state["initial_cash"],
                "policy_digest": digest,
                "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED", "version": 0,
            })
            expected_genesis = {
                "action": "INITIALIZE_CREDIT", "version": 0,
                "state_hash": hashlib.sha256(canonical(projection).encode()).hexdigest(),
                "details": {
                    "account_id": state["account_id"], "account_type": "PAPER_CREDIT",
                    "policy_digest": digest, "origin": "PAPER_DEFAULT",
                    "command": {"key": key, "body": request, "result": result},
                },
            }
            if (request != expected_request or result != expected_result
                    or genesis != expected_genesis
                    or setup[3] != key or setup[4] != request):
                raise LedgerError("CREDIT_GENESIS_INVALID")
            credit_control_seen = False
            credit_execution_binding = None
            for seq, event in audit_events[1:]:
                if (type(event) is not dict or type(event.get("version")) is not int
                        or type(event.get("state_hash")) is not str
                        or type(event.get("details")) is not dict):
                    raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID")
                action_name = event.get("action") if type(event) is dict else None
                details = event.get("details") if type(event) is dict else None
                if action_name == "CREDIT_CONTROL":
                    if type(details) is not dict or set(details) != {"action", "command"}:
                        raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID")
                    action = details["action"]
                    command = details["command"]
                    if (type(action) is not str
                            or action not in {"pause", "stop", "revoke_tail"}
                            or type(command) is not dict):
                        raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID")
                    command_key = command.get("key")
                    if (type(command_key) is not str or not 1 <= len(command_key) <= 256
                            or set(command) != {"key", "body", "result"}):
                        raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID")
                    try:
                        command_key.encode("utf-8")
                    except UnicodeEncodeError as exc:
                        raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID") from exc
                    expected_body = canonical({
                        "payload": {"action": action}, "expected_version": projection["version"],
                    })
                    projection["version"] += 1
                    if action == "revoke_tail":
                        projection["tail_enabled"] = False
                    credit_control_seen = True
                    if "credit_short_state" in projection:
                        projection["credit_short_state"]["new_risk_enabled"] = False
                        if action in {"pause", "stop"}:
                            projection["credit_short_state"]["paused"] = True
                    expected_receipt = {
                        "action": action, "new_enabled": False,
                        "tail_enabled": projection["tail_enabled"], "version": projection["version"],
                    }
                    expected_command = {
                        "key": command_key, "body": expected_body,
                        "result": canonical(expected_receipt),
                    }
                    expected_event = {
                        "action": "CREDIT_CONTROL", "version": projection["version"],
                        "state_hash": hashlib.sha256(canonical(projection).encode()).hexdigest(),
                        "details": {"action": action, "command": expected_command},
                    }
                    if (event != expected_event
                            or commands.get(command_key) != (expected_body, canonical(expected_receipt))):
                        raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID")
                elif action_name == "CREDIT_EXECUTION_BIND":
                    if (type(details) is not dict or set(details) != {
                            "policy_id", "policy_digest", "calendar_id", "calendar_digest",
                            "credit_policy_digest", "command",
                    }):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                    command = details["command"]
                    if (type(command) is not dict
                            or set(command) != {"key", "body", "result"}):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                    command_key = command.get("key")
                    if (type(command_key) is not str or not 1 <= len(command_key) <= 256):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                    try:
                        command_key.encode("utf-8")
                        request = json.loads(command["body"])
                    except (UnicodeEncodeError, KeyError, TypeError, ValueError) as exc:
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID") from exc
                    payload = request.get("payload") if type(request) is dict else None
                    expected_payload_fields = {
                        "action", "policy_id", "policy_manifest", "policy_digest",
                        "calendar_id", "calendar_days", "calendar_digest",
                        "credit_policy_digest",
                    }
                    if (type(request) is not dict
                            or set(request) != {"payload", "expected_version"}
                            or type(payload) is not dict or set(payload) != expected_payload_fields
                            or payload.get("action") != "CREDIT_EXECUTION_BIND"
                            or type(request.get("expected_version")) is not int
                            or request["expected_version"] != projection["version"]
                            or canonical(request) != command["body"]):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                    policy_id = payload["policy_id"]
                    policy_manifest = payload["policy_manifest"]
                    calendar_id = payload["calendar_id"]
                    calendar_days = payload["calendar_days"]
                    if (type(policy_id) is not str or not policy_id
                            or type(policy_manifest) is not dict
                            or type(calendar_id) is not str or not calendar_id
                            or type(calendar_days) is not list or not calendar_days
                            or any(type(day) is not str for day in calendar_days)
                            or tuple(sorted(set(calendar_days))) != tuple(calendar_days)):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                    try:
                        if any(date.fromisoformat(day).isoformat() != day for day in calendar_days):
                            raise ValueError("calendar day must be canonical ISO date")
                    except ValueError as exc:
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID") from exc
                    try:
                        from aq_next.execution.paper_default_policy import (
                            paper_default_policy_from_manifest,
                        )

                        restored_policy = paper_default_policy_from_manifest(policy_manifest)
                        if restored_policy.policy_id != policy_id:
                            raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                        policy_raw = canonical(restored_policy.manifest())
                        policy_digest = hashlib.sha256(policy_raw.encode("utf-8")).hexdigest()
                    except (TypeError, ValueError, UnicodeError, LedgerError) as exc:
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID") from exc
                    calendar_digest = hashlib.sha256(canonical(calendar_days).encode()).hexdigest()
                    credit_policy_digest = projection["policy_binding"]["policy_digest"]
                    if (payload["policy_digest"] != policy_digest
                            or payload["calendar_digest"] != calendar_digest
                            or payload["credit_policy_digest"] != credit_policy_digest
                            or details != {
                                "policy_id": policy_id,
                                "policy_digest": policy_digest,
                                "calendar_id": calendar_id,
                                "calendar_digest": calendar_digest,
                                "credit_policy_digest": credit_policy_digest,
                                "command": command,
                            }
                            or projection["policy_bindings"]
                            or projection["calendar_bindings"]):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                    projection["policy_bindings"] = {policy_id: policy_raw}
                    projection["calendar_bindings"] = {calendar_id: calendar_days}
                    credit_execution_binding = cls._credit_execution_binding_from_state(projection)
                    projection["version"] += 1
                    expected_receipt = {
                        "status": "BOUND", "policy_id": policy_id,
                        "policy_digest": policy_digest, "calendar_id": calendar_id,
                        "calendar_digest": calendar_digest,
                        "credit_policy_digest": credit_policy_digest,
                        "version": projection["version"],
                    }
                    expected_command = {
                        "key": command_key, "body": command["body"],
                        "result": canonical(expected_receipt),
                    }
                    expected_event = {
                        "action": "CREDIT_EXECUTION_BIND", "version": projection["version"],
                        "state_hash": hashlib.sha256(canonical(projection).encode()).hexdigest(),
                        "details": {
                            "policy_id": policy_id, "policy_digest": policy_digest,
                            "calendar_id": calendar_id, "calendar_digest": calendar_digest,
                            "credit_policy_digest": credit_policy_digest,
                            "command": expected_command,
                        },
                    }
                    if (event != expected_event or commands.get(command_key) != (
                            command["body"], canonical(expected_receipt))):
                        raise LedgerError("CREDIT_EXECUTION_BIND_REPLAY_INVALID")
                elif action_name == "CREDIT_SHORT_COMMAND":
                    if type(details) is not dict or set(details) != {"command"}:
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID")
                    command = details["command"]
                    if (type(command) is not dict
                            or set(command) != {"key", "body", "result"}):
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID")
                    command_key = command.get("key")
                    if type(command_key) is not str or not 1 <= len(command_key) <= 256:
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID")
                    try:
                        command_key.encode("utf-8")
                        request = json.loads(command["body"])
                    except (UnicodeEncodeError, KeyError, TypeError, ValueError) as exc:
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID") from exc
                    payload = request.get("payload") if type(request) is dict else None
                    if (type(request) is not dict
                            or set(request) != {"payload", "expected_version"}
                            or type(payload) is not dict
                            or set(payload) != {"action", "command"}
                            or payload.get("action") != "CREDIT_SHORT_COMMAND"
                            or type(payload.get("command")) is not dict
                            or payload["command"].get("command_key") != command_key
                            or type(request.get("expected_version")) is not int
                            or request["expected_version"] != projection["version"]
                            or canonical(request) != command["body"]
                            or credit_execution_binding is None):
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID")
                    try:
                        from aq_next.execution.credit_reducer import (
                            CreditReducerError, initial_credit_short_state,
                            reduce_credit_short,
                        )

                        reducer_state = projection.get("credit_short_state")
                        if reducer_state is None:
                            if credit_control_seen:
                                raise CreditReducerError("CREDIT_REDUCER_NEW_RISK_DISABLED")
                            reducer_state = initial_credit_short_state(
                                credit_execution_binding,
                                initial_cash=projection["initial_cash"],
                                new_risk_enabled=True,
                            )
                        try:
                            cls._check_credit_short_tail_permission(
                                projection, payload["command"],
                            )
                        except LedgerError as exc:
                            raise CreditReducerError("CREDIT_REDUCER_TAIL_REVOKED") from exc
                        reducer_state, credit_receipt = reduce_credit_short(
                            reducer_state, payload["command"], credit_execution_binding,
                        )
                    except CreditReducerError as exc:
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID") from exc
                    projection["credit_short_state"] = reducer_state
                    projection["version"] += 1
                    expected_receipt = {
                        "status": "APPLIED",
                        "ledger_version": projection["version"],
                        "credit_receipt": credit_receipt,
                        "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
                        "host_clock_status": "HOST_CLOCK_UNAUTHENTICATED",
                    }
                    expected_command = {
                        "key": command_key,
                        "body": command["body"],
                        "result": canonical(expected_receipt),
                    }
                    expected_event = {
                        "action": "CREDIT_SHORT_COMMAND",
                        "version": projection["version"],
                        "state_hash": hashlib.sha256(canonical(projection).encode()).hexdigest(),
                        "details": {"command": expected_command},
                    }
                    if (event != expected_event or commands.get(command_key) != (
                            command["body"], canonical(expected_receipt))):
                        raise LedgerError("CREDIT_SHORT_REPLAY_INVALID")
                else:
                    raise LedgerError("CREDIT_CONTROL_REPLAY_INVALID")
            if canonical(state) != canonical(projection):
                replay_error = (
                    "CREDIT_SHORT_REPLAY_INVALID"
                    if any(event.get("action") == "CREDIT_SHORT_COMMAND"
                           for _, event in audit_events[1:])
                    else "CREDIT_EXECUTION_BIND_REPLAY_INVALID"
                    if any(event.get("action") == "CREDIT_EXECUTION_BIND"
                           for _, event in audit_events[1:])
                    else "CREDIT_CONTROL_REPLAY_INVALID"
                )
                raise LedgerError(replay_error)
        else:
            details = genesis.get("details", {}) if type(genesis) is dict else {}
            if (genesis is not None and genesis.get("action") == "INITIALIZE_CREDIT"
                    or type(details) is not dict
                    or details.get("account_type") == "PAPER_CREDIT"
                    or "policy_digest" in details):
                raise LedgerError("CREDIT_GENESIS_INVALID")
            for key, (request, result) in commands.items():
                try:
                    command_request, command_result = json.loads(request), json.loads(result)
                except (TypeError, ValueError) as exc:
                    raise LedgerError("COMMAND_AUDIT_MISMATCH") from exc
                if (type(command_request) is dict and
                        (command_request.get("action") == "INITIALIZE_CREDIT_ACCOUNT"
                         or command_request.get("account_type") == "PAPER_CREDIT")
                        or type(command_result) is dict and
                        (command_result.get("account_type") == "PAPER_CREDIT"
                         or "credit_capability_status" in command_result)):
                    raise LedgerError("CREDIT_GENESIS_INVALID")
                if snapshot_pending is not None:
                    if type(command_result) is not dict:
                        snapshot_nonobjects.add(key)
                    elif command_result.get("timing_status") == "PENDING_DURABILITY_CHECK":
                        snapshot_pending.add(key)
            if setup is not None:
                key = setup[3]
                request, result = commands[key]
                expected_request = canonical({
                    "action": "INITIALIZE_ACCOUNT", "initial_cash": state["initial_cash"],
                })
                expected_result = canonical({
                    "status": "INITIALIZED", "account_id": state["account_id"],
                    "initial_cash": state["initial_cash"], "version": 0,
                })
                expected_genesis_details = {
                    "account_id": state["account_id"], "origin": "PAPER_DEFAULT",
                    "command": {"key": key, "body": request, "result": result},
                }
                if (request != expected_request or result != expected_result
                        or genesis_seq != 1 or genesis.get("action") != "INITIALIZE"
                        or genesis.get("version") != 0
                        or details != expected_genesis_details):
                    raise LedgerError("ACCOUNT_GENESIS_INVALID")
        cls._verify_historical_attributions(state, audit_events, audit_digests, commands)
        cls._verify_partial_resource_commitments(state, commands, command_history, audit_events=audit_events)
        if snapshot_pending is not None:
            if not is_credit and not snapshot_pending and not snapshot_nonobjects:
                return state, ()

            def timing_pending():
                # Preserve the command-table scan order, not audit order. The
                # exact stored bytes have already been compared with the audit.
                for key, (_body, raw_result) in stored.items():
                    if key in snapshot_pending:
                        yield key
                    elif is_credit or key in snapshot_nonobjects:
                        # Credit replay does not parse receipt objects. Keep
                        # the ordinary projection parse for it and retain
                        # the existing failure on non-object cash replies.
                        if json.loads(raw_result).get("timing_status") == "PENDING_DURABILITY_CHECK":
                            yield key

            return state, timing_pending()
        return state

    @classmethod
    def inspect_cold_copy(
        cls, path: str | Path, *, expected_account_id: str
    ) -> dict:
        """Verify one staged Ledger copy without constructing a writer.

        This is for profile-backup cold decoding only.  It never creates a
        schema, opens a Lease, or returns financial rows.  The ordinary
        `_load` implementation remains the sole authority for Ledger schema,
        audit-chain, command projection, account-setup, and financial
        commitment validation.
        """
        if type(expected_account_id) is not str or not expected_account_id:
            raise LedgerError("LEDGER_ACCOUNT_BINDING_INVALID")
        candidate = Path(path)
        if candidate.is_symlink() or not candidate.is_file():
            raise LedgerError("LEDGER_COLD_COPY_INVALID")
        try:
            resolved = candidate.resolve(strict=True)
            before = _staged_sqlite_identity(resolved)
            db = sqlite3.connect(
                resolved.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=5,
                isolation_level=None,
            )
        except FileNotFoundError as exc:
            raise LedgerError("LEDGER_COLD_COPY_INVALID") from exc
        except RuntimeError as exc:
            code = (
                "LEDGER_COLD_COPY_SIDECAR_PRESENT"
                if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
                else "LEDGER_COLD_COPY_CHANGED"
            )
            raise LedgerError(code) from exc
        except (OSError, sqlite3.Error, ValueError) as exc:
            raise LedgerError("LEDGER_COLD_COPY_UNREADABLE") from exc
        result = None
        try:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise LedgerError("LEDGER_UNTRUSTED")
            state = cls._load(db)
            if state.get("account_id") != expected_account_id:
                raise LedgerError("LEDGER_ACCOUNT_BINDING_MISMATCH")
            tables = {
                row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            }
            if not {"state", "commands", "audit"}.issubset(tables):
                raise LedgerError("LEDGER_SCHEMA_INVALID")
            audit_count = db.execute("SELECT COUNT(*) FROM audit").fetchone()[0]
            command_count = db.execute("SELECT COUNT(*) FROM commands").fetchone()[0]
            audit_sequences = db.execute("SELECT seq FROM audit ORDER BY seq").fetchall()
            if (type(audit_count) is not int or len(audit_sequences) != audit_count
                    or any(row[0] != expected for expected, row in enumerate(audit_sequences, 1))):
                raise LedgerError("LEDGER_AUDIT_SEQUENCE_INVALID")
            audit_head = db.execute(
                "SELECT seq,digest FROM audit ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            result = {
                "validator_id": "PaperLedgerStore._load/1",
                "result": "PASS",
                "facts": {
                    "account_id": expected_account_id,
                    "account_id_digest": hashlib.sha256(
                        expected_account_id.encode("utf-8")
                    ).hexdigest(),
                    "account_type": state.get("account_type", "PAPER_CASH"),
                    "ledger_version": state.get("version"),
                    "order_count": len(state.get("orders", {})),
                    "lot_count": len(state.get("lots", ())),
                    "audit_count": audit_count,
                    "command_count": command_count,
                    "state_digest": hashlib.sha256(
                        canonical(state).encode("utf-8")
                    ).hexdigest(),
                    "financial_conservation_digest": _financial_conservation_digest(state),
                    "successor_baseline": _ledger_owner_successor_baseline(state),
                    "audit_head": (
                        {"sequence": audit_head[0], "digest": audit_head[1]}
                        if audit_head is not None else None
                    ),
                    "verified_head": (
                        {"sequence": audit_head[0], "digest": audit_head[1]}
                        if audit_head is not None else None
                    ),
                },
            }
        except LedgerError:
            raise
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as exc:
            raise LedgerError("LEDGER_COLD_COPY_INVALID") from exc
        finally:
            db.close()
        try:
            after = _staged_sqlite_identity(resolved)
        except RuntimeError as exc:
            if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT":
                raise LedgerError("LEDGER_COLD_COPY_SIDECAR_PRESENT") from exc
            raise LedgerError("LEDGER_COLD_COPY_CHANGED") from exc
        except (OSError, ValueError) as exc:
            raise LedgerError("LEDGER_COLD_COPY_CHANGED") from exc
        if before != after:
            raise LedgerError("LEDGER_COLD_COPY_CHANGED")
        return result

    @staticmethod
    def _verify_partial_resource_commitments(state, commands, command_history, *, audit_events=()):
        """Bind each /6 initial resource proof back to its audited admission receipt."""
        for order_id, order in state.get("orders", {}).items():
            if type(order.get("fill_progress")) is not dict:
                continue
            matches = [
                (key, body, result)
                for key, (body, result) in commands.items()
                if order_id == "O-" + hashlib.sha256(key.encode()).hexdigest()[:24]
            ]
            if len(matches) != 1:
                raise LedgerError("PARTIAL_RESOURCE_COMMITMENT_AUDIT_INVALID")
            _key, body, result = matches[0]
            try:
                request = json.loads(body)
                receipt = json.loads(result)
            except (TypeError, ValueError):
                raise LedgerError("PARTIAL_RESOURCE_COMMITMENT_AUDIT_INVALID") from None
            payload = request.get("payload") if type(request) is dict else None
            if (
                type(request) is not dict
                or type(receipt) is not dict
                or type(payload) is not dict
                or payload.get("action") not in {"ACCEPT", "REPLACE"}
                or payload.get("terms") != order.get("terms")
                or receipt.get("order_id") != order_id
                or receipt.get("partial_resource_commitment")
                != order.get("partial_resource_commitment")
            ):
                raise LedgerError("PARTIAL_RESOURCE_COMMITMENT_AUDIT_INVALID")
        PaperLedgerStore._verify_partial_fill_history(state, commands, audit_events=audit_events)
        PaperLedgerStore._verify_partial_lot_projection(state, command_history)

    @staticmethod
    def _verify_phase_v2_fill_history(state, commands, *, audit_events=()):
        """Replay `/9` receipts from accepted terms and exact phase bytes."""
        from aq_next.data.paper_phase_evidence import (
            CanonicalPhaseEvidence, PhaseEvidenceRequest,
            _physical_facts_digest, canonical_phase_physical_identity,
        )
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        phase_orders = {
            order_id: order for order_id, order in state.get("orders", {}).items()
            if type(order.get("fill_progress")) is dict
            and _phase_v2_order(OrderTerms(**order.get("terms", {})))
        }
        if not phase_orders:
            return
        working = {}
        manifests = {}
        capacity_use = {}
        precommit_clocks = {}
        for _sequence, event in audit_events:
            if event.get("action") == "PRECOMMIT_CLOCK_OBSERVATION":
                details = event.get("details")
                if type(details) is dict and set(details) == {"key", "lower", "upper"}:
                    precommit_clocks[details["key"]] = details

        def invalid():
            raise LedgerError("PHASE_HISTORY_INVALID")

        logical_rows = [(key, body, result) for key, (body, result) in commands.items()]
        for command_index, (command_key, body, result_body) in enumerate(logical_rows):
            try:
                request = json.loads(body)
                receipt = json.loads(result_body)
                payload = request.get("payload") if type(request) is dict else None
                action = payload.get("action") if type(payload) is dict else None
            except (TypeError, ValueError):
                invalid()
            # The original command transaction persists a provisional state
            # before its separate durability observation. Validate that exact
            # anchored candidate; do not pretend it has a verified receipt or
            # accepted_at. Pending/uncertain candidates continue to block new
            # commands through the original recovery fences.
            pending = state.get("pending_commit")
            staged = type(pending) is dict and pending.get("key") == command_key
            if staged:
                before = pending.get("before_state")
                timing = receipt.get("timing_status")
                if (
                    type(before) is not dict or set(pending) != {"key", "before_state"}
                    or "pending_commit" in before
                    or type(before.get("version")) is not int
                    or request.get("expected_version") != before["version"]
                    or receipt.get("version") != before["version"] + 1
                    or state.get("version") != receipt.get("version")
                    or timing not in {"PENDING_DURABILITY_CHECK", "UNVERIFIED"}
                    or (timing == "UNVERIFIED"
                        and (receipt.get("state") != "TIMING_UNCERTAIN" or state.get("hard_lock") is not True))
                ):
                    invalid()
                if timing == "UNVERIFIED":
                    receipt = dict(receipt)
                    receipt["state"] = state.get("orders", {}).get(receipt.get("order_id"), {}).get("state")
            if action in {"CANCEL", "REPLACE"} and payload.get("order_id") in working:
                from aq_next.execution.paper_order_cancellation import PaperOrderCancellationOwner
                cancelled = working[payload["order_id"]]
                cancel_proof = payload.get("paper_order_cancellation_v1")
                try:
                    if (
                        cancelled["state"] in TERMINAL
                        or type(cancel_proof) is not dict
                        or set(cancel_proof) != {"schema_id", "request_digest", "context_digest"}
                        or cancel_proof.get("schema_id") != "AQN-PAPER-ORDER-CANCELLATION-RECEIPT/1"
                        or any(type(cancel_proof.get(name)) is not str
                               or re.fullmatch(r"[0-9a-f]{64}", cancel_proof[name]) is None
                               for name in ("request_digest", "context_digest"))
                        or receipt.get("paper_order_cancellation_v1") != cancel_proof
                        or receipt.get("cancellation_semantics") != "LOCAL_PAPER_ONLY"
                        or (not staged and receipt.get("timing_status") != "VERIFIED")
                    ):
                        invalid()
                    deadline = instant(receipt.get("must_commit_before"))
                    if staged:
                        # Use the actual audited precommit bounds, never a
                        # guessed timestamp derived from the legal endpoint.
                        observation = precommit_clocks.get(command_key)
                        if type(observation) is not dict:
                            invalid()
                        window_reading = ClockReading(
                            instant(observation["lower"]), instant(observation["upper"]),
                            "HISTORICAL_LOCAL_PAPER_PRECOMMIT",
                        )
                    else:
                        durable = instant(receipt.get("durable_at_upper"))
                        window_reading = ClockReading(durable, durable, "HISTORICAL_LOCAL_PAPER_CANCEL")
                    old_terms = OrderTerms(**cancelled["terms"])
                    _, cutoff = PaperOrderCancellationOwner._phase_cancel_window(
                        None, old_terms, window_reading,
                    )
                    if not window_reading.upper < deadline <= min(cutoff, instant(cancelled["freeze_at"])):
                        invalid()
                    _cancel_partial_remainder(cancelled)
                    cancelled["state"], cancelled["reserved_cash"] = (
                        "CANCELLED" if action == "CANCEL" else "REPLACED", "0.00",
                    )
                except Exception as exc:
                    raise LedgerError("PHASE_HISTORY_INVALID") from exc
            if action in {"ACCEPT", "REPLACE"}:
                order_id = receipt.get("order_id")
                final_order = phase_orders.get(order_id)
                if final_order is None:
                    continue
                terms_raw = payload.get("terms")
                try:
                    terms = OrderTerms(**terms_raw)
                    raw_manifest = state["policy_bindings"][terms.policy_id]
                    manifest = json.loads(raw_manifest)
                    manifest_digest = hashlib.sha256(raw_manifest.encode("utf-8")).hexdigest()
                    if (
                        not _phase_v2_order(terms)
                        or canonical(terms.persisted()) != canonical(final_order["terms"])
                        or canonical(manifest) != raw_manifest
                        or receipt.get("state") != "ACCEPTED"
                        or receipt.get("version") != request.get("expected_version", -1) + 1
                        or (not staged and receipt.get("timing_status") != "VERIFIED")
                        or (not staged and type(receipt.get("durable_at_upper")) is not str)
                        or (staged and final_order.get("accepted_at") is not None)
                        or order_id in working
                    ):
                        invalid()
                    selection_projection = _validate_phase_selection_receipt_projection(
                        receipt.get("phase_selection_v1")
                    )
                    if final_order.get("phase_selection_v1") != selection_projection:
                        invalid()
                except (KeyError, TypeError, ValueError, LedgerError):
                    invalid()
                accepted = json.loads(canonical(final_order))
                accepted.update(
                    terms=terms.persisted(),
                    accepted_at=None if staged else receipt["durable_at_upper"],
                    phase_accept_sequence=receipt["version"],
                    execution_policy_digest=manifest_digest,
                    state="ACCEPTED",
                    result=None,
                    fill_progress={
                        "filled_quantity": 0,
                        "remaining_quantity": terms.quantity,
                        "cancelled_quantity": 0,
                        "cumulative_gross": "0.00",
                        "cumulative_fees": "0.00",
                        "cumulative_fee_lines": {},
                        "fills": [],
                        "phase_observations": [],
                    },
                )
                working[order_id] = accepted
                manifests[order_id] = manifest
                continue
            if action != "CONFIRM_PHASE_V2":
                continue
            order_id = payload.get("order_id")
            order = working.get(order_id)
            if order is None or order_id not in phase_orders:
                invalid()
            terms = OrderTerms(**order["terms"])
            manifest = manifests[order_id]
            if "canonical_terminal_request" in payload.get("evidence", {}):
                # /13 closes an existing PAF remainder and has a different
                # proof from the /9 auction NO_EVENT branch below. Rebuild
                # its exact original request using only verified prior rows.
                from aq_next.data.paper_phase_evidence import (
                    CanonicalPhaseOrderTerminalEvidenceV2,
                    PhaseOrderTerminalEvidenceRequestV2,
                )
                try:
                    if (
                        set(payload) != {
                            "action", "order_id", "evidence", "phase_terminal_v2",
                            "phase_manifest_digest", "execution_policy_digest",
                        }
                        or terms.phase_id != "FIXED_PRICE_MATCH"
                        or order["state"] in TERMINAL
                        or set(payload["evidence"]) != {
                            "canonical_terminal_request", "canonical_terminal_evidence",
                        }
                        or receipt.get("version") != request.get("expected_version", -1) + 1
                    ):
                        invalid()
                    evidence_projection = payload["evidence"]
                    terminal_request = PhaseOrderTerminalEvidenceRequestV2(
                        **evidence_projection["canonical_terminal_request"],
                    )
                    prior_rows = logical_rows[:command_index]
                    rebuilt_request = PaperLedgerStore._phase_terminal_request_v2_from_owned_history(
                        state, order_id, command_key, terminal_request.terminal_kind,
                        accepted_order=order, expected_version=request["expected_version"],
                        prior_rows=prior_rows,
                    )
                    proof_value = dict(evidence_projection["canonical_terminal_evidence"])
                    proof_digest = proof_value.pop("evidence_digest")
                    if proof_value.pop("qualification") != "UNQUALIFIED":
                        invalid()
                    proof = CanonicalPhaseOrderTerminalEvidenceV2(canonical(proof_value), proof_digest)
                    projection = _phase_terminal_projection_v2(terminal_request, proof)
                    if (
                        terminal_request.as_dict() != rebuilt_request.as_dict()
                        or terminal_request.as_dict() != evidence_projection["canonical_terminal_request"]
                        or proof.as_dict() != evidence_projection["canonical_terminal_evidence"]
                        or projection != payload["phase_terminal_v2"]
                        or projection != receipt.get("phase_terminal_v2")
                        or payload["phase_manifest_digest"] != terms.phase_manifest_digest
                        or payload["execution_policy_digest"] != order["execution_policy_digest"]
                        or proof_value.get("request_digest") != terminal_request.request_digest
                        or any(proof_value.get(name) != getattr(terminal_request, name)
                               for name in ("terminal_kind", "exchange", "instrument_id", "target_date", "phase_id"))
                    ):
                        invalid()
                    _verify_paf_terminal_event_set(
                        terminal_request, proof, order_id=order_id, command_rows=prior_rows,
                    )
                    confirmed_at = receipt.get("result", {}).get("confirmed_at")
                    confirmed = instant(confirmed_at)
                    from aq_next.data.paper_phase_evidence import validate_phase_order_terminal_history_v2
                    validate_phase_order_terminal_history_v2(
                        proof, request=terminal_request, committed_at=confirmed,
                    )
                    endpoint_time = time(15, 0) if terminal_request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" else time(15, 30)
                    endpoint = datetime.combine(date.fromisoformat(terms.target_date), endpoint_time, SHANGHAI)
                    if confirmed <= endpoint or confirmed < instant(proof_value["available_at"]):
                        invalid()
                    progress = json.loads(canonical(_partial_progress_for(order)))
                    progress["cancelled_quantity"] += progress["remaining_quantity"]
                    progress["remaining_quantity"] = 0
                    expected_state = "EXPIRED_PARTIAL" if progress["filled_quantity"] else "NO_EVENT"
                    expected_result = {
                        "reason": "SSE_PAF_INVALIDATED_BY_15_00_SUSPENSION"
                        if terminal_request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION"
                        else "PAF_SOURCE_SESSION_FINAL",
                        "phase_terminal_v2": projection,
                        "confirmed_at": confirmed_at,
                    }
                    if (
                        receipt.get("state") != expected_state
                        or canonical(receipt.get("fill_progress")) != canonical(progress)
                        or canonical(receipt.get("result")) != canonical(expected_result)
                    ):
                        invalid()
                    order.update(state=expected_state, result=expected_result, fill_progress=progress)
                    continue
                except LedgerError:
                    raise
                except Exception as exc:
                    raise LedgerError("PHASE_HISTORY_INVALID") from exc
            if payload.get("phase_commit_v2") is None:
                try:
                    if (
                        set(payload) != {
                            "action", "order_id", "evidence", "phase_commit_v2",
                            "phase_terminal_v2", "phase_manifest_digest",
                            "execution_policy_digest",
                        }
                        or type(payload.get("evidence")) is not dict
                        or payload["evidence"].get("kind") != "PHASE_TERMINAL_NO_EVENT"
                        or type(payload.get("phase_terminal_v2")) is not dict
                        or terms.phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION"}
                        or payload.get("phase_manifest_digest") != terms.phase_manifest_digest
                        or payload.get("execution_policy_digest") != order.get("execution_policy_digest")
                    ):
                        invalid()
                    evidence_projection = payload["evidence"]
                    request_value = evidence_projection["canonical_request"]
                    evidence_value = evidence_projection["canonical_phase_evidence"]
                    terminal = payload["phase_terminal_v2"]
                    request_fields = dict(request_value)
                    requested_at = request_fields.pop("requested_at")
                    if type(requested_at) is not dict or set(requested_at) != {"lower", "upper", "origin"}:
                        invalid()
                    phase_request = PhaseEvidenceRequest(
                        **request_fields,
                        requested_at=ClockReading(
                            instant(requested_at["lower"]),
                            instant(requested_at["upper"]),
                            requested_at["origin"],
                        ),
                    )
                    phase_evidence = CanonicalPhaseEvidence(
                        canonical(evidence_value), terminal["evidence_digest"],
                        phase_request.request_digest,
                    )
                    expected_terminal = _phase_v2_terminal_projection(
                        order_id, order, terms, manifest, phase_request, phase_evidence,
                    )
                    if (
                        evidence_projection != _phase_v2_no_event_projection(phase_request, phase_evidence)
                        or phase_evidence.as_dict() != evidence_value
                        or phase_request.as_dict() != request_value
                        or terminal != expected_terminal
                    ):
                        invalid()
                    result = receipt["result"]
                    confirmed_at = result.get("confirmed_at")
                    confirmed = instant(confirmed_at)
                    endpoint = instant(expected_terminal["phase_endpoint"])
                    available = instant(phase_evidence.as_dict()["available_at"])
                    deadline = min(
                        instant(terms.settle_by), endpoint + timedelta(seconds=120),
                    )
                    if (
                        confirmed_at != confirmed.isoformat()
                        or confirmed < max(endpoint, available, phase_request.requested_at.upper)
                        or confirmed >= deadline
                    ):
                        invalid()
                    expected_progress = json.loads(canonical(order["fill_progress"]))
                    remainder = expected_progress["remaining_quantity"]
                    expected_progress["cancelled_quantity"] += remainder
                    expected_progress["remaining_quantity"] = 0
                    expected_state = expected_terminal["terminal_state"]
                    expected_result = {
                        "reason": "PHASE_AUCTION_NO_EVENT",
                        "evidence": evidence_projection,
                        "phase_terminal_v2": expected_terminal,
                        "confirmed_at": confirmed_at,
                    }
                    if (
                        receipt.get("state") != expected_state
                        or canonical(receipt.get("fill_progress")) != canonical(expected_progress)
                        or canonical(result) != canonical(expected_result)
                    ):
                        invalid()
                    order["fill_progress"] = expected_progress
                    order["state"] = expected_state
                    order["result"] = expected_result
                    continue
                except LedgerError:
                    raise
                except Exception as exc:
                    raise LedgerError("PHASE_HISTORY_INVALID") from exc
            try:
                evidence_projection = payload["evidence"]
                request_value = evidence_projection["canonical_request"]
                evidence_value = evidence_projection["canonical_phase_evidence"]
                commit = payload["phase_commit_v2"]
                request_fields = dict(request_value)
                requested_at = request_fields.pop("requested_at")
                if type(requested_at) is not dict or set(requested_at) != {"lower", "upper", "origin"}:
                    invalid()
                phase_request = PhaseEvidenceRequest(
                    **request_fields,
                    requested_at=ClockReading(
                        instant(requested_at["lower"]),
                        instant(requested_at["upper"]),
                        requested_at["origin"],
                    ),
                )
                phase_evidence = CanonicalPhaseEvidence(
                    canonical(evidence_value), commit["evidence_digest"], commit["request_digest"],
                )
                physical_identity = tuple(canonical_phase_physical_identity(phase_evidence))
                physical_key = canonical(list(physical_identity))
                fingerprint = _physical_facts_digest(phase_evidence.as_dict())
                usage = capacity_use.get(physical_key)
                if usage is None:
                    prior_consumed = 0
                else:
                    if (
                        usage["fingerprint"] != fingerprint
                        or usage["capacity"] != commit["event_capacity"]
                    ):
                        invalid()
                    prior_consumed = usage["consumed"]
                projected, expected_commit, _historical_request, _historical_evidence, expected_terminal = _phase_v2_confirmation_history_projection(
                    order_id,
                    order,
                    terms,
                    manifest,
                    request,
                    payload,
                    receipt,
                    prior_consumed=prior_consumed,
                )
                if (
                    phase_request.as_dict() != request_value
                    or phase_evidence.as_dict() != evidence_value
                    or phase_request.request_digest != expected_commit["request_digest"]
                    or expected_commit != commit
                    or projected != evidence_projection
                    or payload.get("phase_manifest_digest") != terms.phase_manifest_digest
                    or payload.get("execution_policy_digest") != order["execution_policy_digest"]
                ):
                    invalid()
                policy = paper_default_policy_from_manifest(manifest)
                policy.validate_phase_price(terms, projected)
                result = receipt["result"]
                progress_before = json.loads(canonical(order["fill_progress"]))
                progress_after = receipt["fill_progress"]
                if type(progress_after) is not dict:
                    invalid()
                confirmed_at = result.get("confirmed_at")
                confirmed = instant(confirmed_at)
                available = instant(projected["available_at"])
                occurred = instant(projected["occurred_at"])
                if (
                    confirmed_at != confirmed.isoformat()
                    or confirmed < max(available, occurred, phase_request.requested_at.upper)
                    or confirmed >= instant(terms.settle_by)
                ):
                    invalid()
                observation = {
                    "event_identity": physical_key,
                    "physical_identity": list(physical_identity),
                    "event_fingerprint": fingerprint,
                    "phase_commit_v2": expected_commit,
                    "canonical_request": request_value,
                    "canonical_phase_evidence": evidence_value,
                    "occurred_at": projected["occurred_at"],
                    "available_at": projected["available_at"],
                    "confirmed_at": confirmed_at,
                    "price": projected["price"],
                }
                expected_progress = json.loads(canonical(progress_before))
                expected_progress["phase_observations"].append(observation)
                quantity = expected_commit["fill_quantity"]
                price = money(projected["price"])
                if quantity == 0:
                    reason = (
                        "LIMIT_PRICE_NOT_MET"
                        if (price > money(terms.limit_price) if terms.side == "BUY"
                            else price < money(terms.limit_price))
                        else "SIMULATION_CAPACITY_ZERO"
                        if expected_commit["event_capacity"] == 0
                        else "PHASE_CAPACITY_EXHAUSTED"
                    )
                    expected_state = (
                        "PARTIALLY_FILLED" if progress_before["filled_quantity"] else "ACCEPTED"
                    )
                    expected_result = {
                        "price": format(price, "f"), "gross": "0.00", "fees": "0.00",
                        "fill_quantity": 0, "reason": reason,
                        "event_identity": physical_key,
                        "raw_facts_digest": fingerprint,
                        "evidence": projected,
                        "confirmed_at": confirmed_at,
                    }
                else:
                    old_quantity = progress_before["filled_quantity"]
                    old_remaining = progress_before["remaining_quantity"]
                    gross = money(price * quantity)
                    cumulative_gross = money(money(progress_before["cumulative_gross"]) + gross)
                    cumulative_quantity = old_quantity + quantity
                    total_fees, cumulative_fee_lines, fee_delta_text, fee_delta_lines = _cumulative_fee_delta(
                        policy, terms, progress_before, cumulative_gross,
                        cumulative_quantity, projected,
                    )
                    fee_delta = money(fee_delta_text)
                    fill_list = progress_after.get("fills")
                    if type(fill_list) is not list or len(fill_list) != len(progress_before["fills"]) + 1:
                        invalid()
                    actual_fill = fill_list[-1]
                    cost_basis = money(actual_fill.get("cost_basis"))
                    if terms.side == "BUY" and cost_basis != 0 or cost_basis < 0:
                        invalid()
                    remaining = old_remaining - quantity
                    expected_progress.update(
                        filled_quantity=cumulative_quantity,
                        remaining_quantity=remaining,
                        cumulative_gross=_money_text(cumulative_gross),
                        cumulative_fees=total_fees,
                        cumulative_fee_lines=cumulative_fee_lines,
                    )
                    fill = {
                        "event_identity": physical_key,
                        "raw_facts_digest": fingerprint,
                        "quantity": quantity,
                        "price": format(price, "f"),
                        "gross": _money_text(gross),
                        "fees": fee_delta_text,
                        "cost_basis": _money_text(cost_basis),
                        "fee_lines": fee_delta_lines,
                        "cumulative_quantity": cumulative_quantity,
                        "cumulative_gross": _money_text(cumulative_gross),
                        "cumulative_fees": total_fees,
                        "cumulative_fee_lines": cumulative_fee_lines,
                        "occurred_at": projected["occurred_at"],
                        "available_at": projected["available_at"],
                        "confirmed_at": confirmed_at,
                    }
                    expected_progress["fills"].append(fill)
                    expected_state = "FILLED" if remaining == 0 else "PARTIALLY_FILLED"
                    expected_result = {
                        "price": format(price, "f"),
                        "gross": _money_text(gross),
                        "fees": fee_delta_text,
                        "fee_lines": fee_delta_lines,
                        "fill_quantity": quantity,
                        "filled_quantity": cumulative_quantity,
                        "remaining_quantity": remaining,
                        "cumulative_gross": _money_text(cumulative_gross),
                        "cumulative_fees": total_fees,
                        "cumulative_fee_lines": cumulative_fee_lines,
                        "cost_basis": _money_text(cost_basis),
                        "event_identity": physical_key,
                        "raw_facts_digest": fingerprint,
                        "evidence": projected,
                        "confirmed_at": confirmed_at,
                    }
                if expected_terminal is not None:
                    remainder = expected_progress["remaining_quantity"]
                    if remainder != expected_terminal["cancelled_quantity"]:
                        invalid()
                    expected_progress["cancelled_quantity"] += remainder
                    expected_progress["remaining_quantity"] = 0
                    expected_state = expected_terminal["terminal_state"]
                    expected_result = {
                        **expected_result,
                        "reason": "PHASE_AUCTION_EVENT_REMAINDER_CLOSED",
                        "phase_terminal_v2": expected_terminal,
                    }
                if (
                    canonical(progress_after) != canonical(expected_progress)
                    or receipt.get("state") != expected_state
                    or canonical(result) != canonical(expected_result)
                ):
                    invalid()
                order["fill_progress"] = json.loads(canonical(progress_after))
                order["state"] = expected_state
                order["result"] = json.loads(canonical(result))
                capacity = expected_commit["event_capacity"]
                current = capacity_use.setdefault(physical_key, {
                    "fingerprint": fingerprint, "capacity": capacity, "consumed": 0,
                })
                if (
                    current["fingerprint"] != fingerprint
                    or current["capacity"] != capacity
                    or current["consumed"] + quantity > capacity
                ):
                    invalid()
                current["consumed"] += quantity
            except LedgerError:
                raise
            except Exception as exc:
                raise LedgerError("PHASE_HISTORY_INVALID") from exc

        for order_id, original in phase_orders.items():
            replay = working.get(order_id)
            if (
                replay is None
                or replay.get("state") != original.get("state")
                or canonical(replay.get("fill_progress")) != canonical(original.get("fill_progress"))
                or canonical(replay.get("result")) != canonical(original.get("result"))
            ):
                invalid()

    @staticmethod
    def _verify_partial_fill_history(state, commands, *, audit_events=()):
        """Bind /6 fills to their original observations, policy fee result and CONFIRM receipt."""
        orders = state.get("orders", {})
        PaperLedgerStore._verify_phase_v2_fill_history(state, commands, audit_events=audit_events)
        partial_orders = {
            order_id: order for order_id, order in orders.items()
            if type(order.get("fill_progress")) is dict
            and not _phase_v2_order(OrderTerms(**order.get("terms", {})))
        }
        if not partial_orders:
            return

        source_contracts = {}
        for order_id, order in partial_orders.items():
            terms = OrderTerms(**order["terms"])
            try:
                manifest = json.loads(state["policy_bindings"][terms.policy_id])
                if daily_open_capability(manifest) is not None:
                    source = daily_open_capability(manifest)
                    source_kind = "DAILY_10"
                elif type(manifest) is dict and manifest.get("implementation") == "paper-default-policy/8":
                    source = phase_continuous_source_capability(manifest)
                    source_kind = "PHASE_8"
                else:
                    source = minute_bar_source_capability(manifest)
                    source_kind = "MINUTE_7"
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("MINUTE_BAR_SOURCE_POLICY_HISTORY_INVALID") from None
            if source is not None:
                accepted_at = order.get("accepted_at")
                if accepted_at is None:
                    # ACCEPT/REPLACE is staged before its durable timestamp is
                    # observed. Permit this transient state only when the
                    # pending command proves it is creating this exact order.
                    pending = state.get("pending_commit")
                    pending_key = pending.get("key") if type(pending) is dict else None
                    pending_row = commands.get(pending_key) if type(pending_key) is str else None
                    try:
                        pending_request = json.loads(pending_row[0])
                        pending_payload = pending_request.get("payload")
                    except (AttributeError, TypeError, ValueError, IndexError, KeyError):
                        pending_payload = None
                    try:
                        expected_order_id = (
                            "O-" + hashlib.sha256(pending_key.encode("utf-8")).hexdigest()[:24]
                            if type(pending_key) is str else None
                        )
                    except UnicodeError:
                        expected_order_id = None
                    if (
                        type(pending_payload) is not dict
                        or pending_payload.get("action") not in {"ACCEPT", "REPLACE"}
                        or pending_payload.get("terms") != order.get("terms")
                        or expected_order_id != order_id
                    ):
                        raise LedgerError("MINUTE_BAR_SOURCE_OPPORTUNITY_HISTORY_INVALID")
                else:
                    try:
                        if source_kind == "DAILY_10":
                            from aq_next.execution.daily_open_policy import daily_order_window
                            from aq_next.execution.daily_replay_time import acceptance_market_time
                            start, opening = daily_order_window(
                                trading_days=tuple(state["calendar_bindings"][terms.calendar_id]),
                                knowledge_cutoff=terms.knowledge_cutoff, decision_at=terms.decision_at,
                                target_date=terms.target_date,
                            )
                            market_accepted = acceptance_market_time(terms, accepted_at)
                            if (market_accepted >= opening or market_accepted < instant(terms.decision_at)
                                    or terms.market_session_start != start.isoformat()
                                    or terms.market_session_end != opening.isoformat()
                                    or instant(order["freeze_at"]) != opening
                                    or terms.expires_at is None or instant(terms.expires_at) != opening
                                    or terms.settle_by is not None or terms.reference_interval_seconds is not None):
                                raise LedgerError("DAILY_ORDER_WINDOW_INVALID")
                        else:
                            from aq_next.execution.ashare_market_rules import continuous_minute_bar_opportunity
                            continuous_minute_bar_opportunity(
                                accepted_at, order["freeze_at"], terms.target_date,
                            )
                    except Exception as exc:
                        raise LedgerError("MINUTE_BAR_SOURCE_OPPORTUNITY_HISTORY_INVALID") from exc
                source_contracts[order_id] = (manifest, source, source_kind)

        successful_fill_indices = {order_id: set() for order_id in partial_orders}
        for _command_key, (body, result_body) in commands.items():
            try:
                request = json.loads(body)
                payload = request.get("payload") if type(request) is dict else None
                if type(payload) is not dict or payload.get("action") != "CONFIRM":
                    continue
                order_id = payload.get("order_id")
                order = partial_orders.get(order_id)
                if order is None:
                    continue
                receipt = json.loads(result_body)
            except (TypeError, ValueError):
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID") from None

            try:
                terms = OrderTerms(**order["terms"])
                receipt_progress = receipt["fill_progress"]
                receipt_fills = receipt_progress["fills"]
                final_fills = order["fill_progress"]["fills"]
            except (KeyError, TypeError):
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID") from None
            if (
                type(receipt_progress) is not dict
                or type(receipt_fills) is not list
                or len(receipt_fills) > len(final_fills)
                or final_fills[:len(receipt_fills)] != receipt_fills
            ):
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID")

            evidence = payload.get("evidence")
            result = receipt.get("result")
            if order_id in source_contracts and source_contracts[order_id][2] == "DAILY_10":
                from aq_next.persistence.daily_open_ledger import validate_daily_history
                validate_daily_history(order, terms, source_contracts[order_id][0], evidence, receipt)
            if order_id in source_contracts and source_contracts[order_id][2] == "PHASE_8":
                if type(evidence) is not dict or evidence.get("kind") != "EVENT":
                    raise LedgerError("PHASE_HISTORY_INVALID")
                manifest, _source, _kind = source_contracts[order_id]
                _phase_confirmation_history_projection(
                    order_id, order, terms, manifest, request, payload, receipt,
                )
            if type(evidence) is not dict or evidence.get("kind") != "EVENT":
                if order_id in source_contracts and type(evidence) is dict and evidence.get("kind") == "NO_EVENT":
                    raise LedgerError("MINUTE_BAR_SOURCE_EVIDENCE_INVALID")
                continue
            if order_id in source_contracts:
                manifest, _source, source_kind = source_contracts[order_id]
                if source_kind == "DAILY_10":
                    pass  # Checked against the distinct daily policy above.
                elif source_kind == "MINUTE_7":
                    _validate_v7_partial_source_evidence(manifest, order, terms, evidence)
                else:
                    _validate_v7_partial_source_evidence(
                        {**manifest, "implementation": "paper-default-policy/7"},
                        order, terms, evidence,
                    )
            if type(result) is not dict:
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID")
            fill_quantity = result.get("fill_quantity")
            if type(fill_quantity) is not int or fill_quantity < 0:
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID")
            if fill_quantity == 0:
                continue
            if not receipt_fills:
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID")

            fill_index = len(receipt_fills) - 1
            fill = receipt_fills[-1]
            try:
                facts = _partial_bar_facts(evidence)
                identity = _bar_identity_key(terms.instrument_id, terms.target_date, facts)
                digest = _bar_facts_digest(facts)
                price = money(facts["price"])
                gross = money(price * fill_quantity)
                available_at = instant(evidence["available_at"]).isoformat()
                fee = money(result["fees"])
                cumulative_gross = money(result["cumulative_gross"])
                cumulative_fees = money(result["cumulative_fees"])
                cost_basis = money(result["cost_basis"])
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID") from None

            observation = next(
                (item for item in order["fill_progress"]["event_observations"]
                 if item.get("event_identity") == identity),
                None,
            )
            source_observation = {
                "source_provider": facts["source_provider"],
                "source_quote_hash": facts["source_quote_hash"],
                "available_at": available_at,
            }
            receipt_matches_fill = (
                type(fill) is dict
                and fill.get("event_identity") == identity
                and fill.get("raw_facts_digest") == digest
                and fill.get("quantity") == fill_quantity
                and money(fill.get("price")) == price
                and money(fill.get("gross")) == gross
                and money(fill.get("fees")) == fee
                and money(fill.get("cost_basis")) == cost_basis
                and fill.get("fee_lines") == result.get("fee_lines")
                and fill.get("cumulative_quantity") == result.get("filled_quantity")
                and money(fill.get("cumulative_gross")) == cumulative_gross
                and money(fill.get("cumulative_fees")) == cumulative_fees
                and fill.get("cumulative_fee_lines") == result.get("cumulative_fee_lines")
                and fill.get("occurred_at") == facts["occurred_at"]
                and fill.get("available_at") == available_at
                and fill.get("confirmed_at") == result.get("confirmed_at")
                and result.get("price") == facts["price"]
                and money(result.get("gross")) == gross
                and result.get("event_identity") == identity
                and result.get("raw_facts_digest") == digest
                and result.get("evidence") == evidence
                and result.get("remaining_quantity") == receipt_progress.get("remaining_quantity")
                and result.get("filled_quantity") == receipt_progress.get("filled_quantity")
                and receipt_progress.get("filled_quantity") == fill.get("cumulative_quantity")
                and receipt_progress.get("remaining_quantity") + receipt_progress.get("filled_quantity")
                    + receipt_progress.get("cancelled_quantity") == terms.quantity
                and observation is not None
                and observation.get("raw_facts_digest") == digest
                and canonical(source_observation) in {
                    canonical(item) for item in observation.get("source_observations", [])
                }
            )
            if not receipt_matches_fill or fill_index in successful_fill_indices[order_id]:
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID")
            successful_fill_indices[order_id].add(fill_index)

            # Re-run the actual persisted /6 PaperDefaultPolicy calculator on
            # its immutable cumulative gross. Controlled test policies remain
            # receipt-anchored, but production /6 cannot substitute a receipt
            # for the fee contract that created it.
            try:
                bound_manifest = json.loads(
                    state["policy_bindings"][terms.policy_id]
                )
            except (KeyError, TypeError, ValueError):
                raise LedgerError("PARTIAL_FILL_POLICY_HISTORY_INVALID") from None
            if (type(bound_manifest) is dict
                    and bound_manifest.get("implementation") in {
                        "paper-default-policy/6", "paper-default-policy/7", "paper-default-policy/8",
                        "paper-default-policy/9", "paper-default-policy/10",
                        "paper-default-policy/11",
                    }):
                try:
                    from aq_next.execution.paper_default_policy import (
                        paper_default_policy_from_manifest,
                    )

                    policy = paper_default_policy_from_manifest(bound_manifest)
                    expected_total, expected_lines = policy.fee_breakdown_for_gross(
                        terms, cumulative_gross,
                        result["filled_quantity"], evidence,
                    )
                    expected_line_map = {
                        line_id: amount_text for line_id, amount_text in expected_lines
                    }
                except Exception as exc:
                    raise LedgerError("PARTIAL_FILL_POLICY_HISTORY_INVALID") from exc
                if (
                    _money_text(expected_total) != result.get("cumulative_fees")
                    or expected_line_map != result.get("cumulative_fee_lines")
                ):
                    raise LedgerError("PARTIAL_FILL_POLICY_HISTORY_INVALID")

        for order_id, order in partial_orders.items():
            fill_count = len(order["fill_progress"]["fills"])
            if successful_fill_indices[order_id] != set(range(fill_count)):
                raise LedgerError("PARTIAL_FILL_AUDIT_INVALID")

        # Reconcile the visible cash and share projections against committed
        # fill records. This catches a self-consistent edited fill projection
        # even when order/result fields have since been replaced by MISSING.
        expected_cash = money(state["initial_cash"])
        expected_shares = {}
        total_buy_cost = Decimal(0)
        total_sell_net = Decimal(0)
        for order in orders.values():
            terms = order.get("terms", {})
            side = terms.get("side")
            if type(order.get("fill_progress")) is dict:
                fills = order["fill_progress"]["fills"]
                for fill in fills:
                    quantity = fill["quantity"]
                    gross = money(fill["gross"])
                    fees = money(fill["fees"])
                    symbol = canonical_instrument_identity(terms.get("instrument_id"))
                    signed_quantity = quantity if side == "BUY" else -quantity
                    expected_shares[symbol] = expected_shares.get(symbol, 0) + signed_quantity
                    if side == "BUY":
                        cost = gross + fees
                        expected_cash -= cost
                        total_buy_cost += cost
                    elif side == "SELL":
                        net = gross - fees
                        expected_cash += net
                        total_sell_net += net
            elif order.get("state") == "FILLED":
                try:
                    quantity = terms["quantity"]
                    result = order["result"]
                    gross, fees = money(result["gross"]), money(result["fees"])
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PAPER_FINANCIAL_HISTORY_INVALID") from None
                symbol = canonical_instrument_identity(terms.get("instrument_id"))
                signed_quantity = quantity if side == "BUY" else -quantity
                expected_shares[symbol] = expected_shares.get(symbol, 0) + signed_quantity
                if side == "BUY":
                    cost = gross + fees
                    expected_cash -= cost
                    total_buy_cost += cost
                elif side == "SELL":
                    net = gross - fees
                    expected_cash += net
                    total_sell_net += net

        actual_shares = {}
        remaining_lot_cost = Decimal(0)
        for lot in state["lots"]:
            symbol = canonical_instrument_identity(lot["instrument_id"])
            actual_shares[symbol] = actual_shares.get(symbol, 0) + lot["quantity"]
            remaining_lot_cost += money(lot["cost"])
        expected_shares = {symbol: quantity for symbol, quantity in expected_shares.items() if quantity}
        actual_shares = {symbol: quantity for symbol, quantity in actual_shares.items() if quantity}
        if expected_cash != money(state["cash"]):
            raise LedgerError("PAPER_CASH_HISTORY_INVALID")
        if expected_shares != actual_shares:
            raise LedgerError("PAPER_POSITION_HISTORY_INVALID")
        try:
            realized_pnl = Decimal(state["realized_pnl"])
            expected_pnl = total_sell_net - total_buy_cost + remaining_lot_cost
        except (TypeError, ValueError, ArithmeticError):
            raise LedgerError("PAPER_PNL_HISTORY_INVALID") from None
        if (
            not realized_pnl.is_finite()
            or realized_pnl != realized_pnl.quantize(Decimal("0.01"))
            or realized_pnl != expected_pnl
        ):
            raise LedgerError("PAPER_PNL_HISTORY_INVALID")
        PaperLedgerStore._verify_partial_capacity_projection(state)

    @staticmethod
    def _verify_partial_lot_projection(state, command_history):
        """Replay admitted fills through the Ledger's own FIFO lot mutators.

        This expensive projection runs only for a ledger containing /6 orders.
        It uses commands already verified against the audit chain, in audit
        sequence order, so a final aggregate cost cannot hide redistribution
        between individual lots.
        """
        partial_orders = {
            order_id for order_id, order in state.get("orders", {}).items()
            if type(order.get("fill_progress")) is dict
        }
        if not partial_orders:
            return

        projected = {"lots": [], "orders": {}}
        projected_fill_counts = {}
        calendars = state.get("calendar_bindings", {})

        def invalid():
            raise LedgerError("PAPER_LOT_HISTORY_INVALID")

        def add_order(order_id, terms_raw):
            try:
                terms = OrderTerms(**terms_raw)
                original = state["orders"].get(order_id)
                if (
                    original is None
                    or canonical(original.get("terms")) != canonical(terms.persisted())
                    or order_id in projected["orders"]
                ):
                    invalid()
                order = {
                    "order_id": order_id,
                    "terms": terms.persisted(),
                    "state": "ACCEPTED",
                    "lot_allocations": [],
                }
                if terms.side == "SELL":
                    order["lot_allocations"] = _sell_lot_allocations(projected, terms)
                projected["orders"][order_id] = order
                projected_fill_counts[order_id] = 0
                return terms, order
            except (KeyError, TypeError, ValueError, LedgerError):
                invalid()

        def add_buy_lot(order_id, terms, quantity, gross, fees, *, fill_number=None):
            try:
                days = calendars.get(terms.calendar_id)
                future = [day for day in days if day > terms.target_date]
                if not future or type(quantity) is not int or quantity <= 0:
                    invalid()
                cost = money(gross) + money(fees)
                lot_id = order_id if fill_number is None else f"{order_id}:F{fill_number}"
                projected["lots"].append({
                    "instrument_id": terms.instrument_id,
                    "quantity": quantity,
                    "sellable_date": future[0],
                    "cost": _money_text(cost),
                    "order_id": lot_id,
                })
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                invalid()

        def get_order(order_id):
            order = projected["orders"].get(order_id)
            if order is None:
                invalid()
            return order, OrderTerms(**order["terms"])

        def close_order(order_id, status, *, partial_terminal=False):
            order, _terms = get_order(order_id)
            order["state"] = status
            if partial_terminal:
                order["lot_allocations"] = []

        for command_key, body, result_body in command_history:
            try:
                request = json.loads(body)
                receipt = json.loads(result_body)
            except (KeyError, TypeError, ValueError):
                invalid()
            if type(request) is not dict or type(receipt) is not dict:
                invalid()
            if "payload" not in request:
                if (
                    set(request) == {"action", "initial_cash"}
                    and request.get("action") == "INITIALIZE_ACCOUNT"
                ):
                    continue
                invalid()
            payload = request.get("payload")
            action = payload.get("action") if type(payload) is dict else None
            if action in {
                "pause", "stop", "resume", "revoke_tail", "restore_tail",
                "BIND_EXECUTION_POLICY", "RECORD_ROUND_ATTRIBUTION",
            }:
                continue
            if action not in {
                "ACCEPT", "REPLACE", "CANCEL", "EXPIRE_UNFILLED", "CONFIRM",
                "CONFIRM_PHASE_V2",
            }:
                invalid()
            if receipt.get("timing_status") == "ABANDONED":
                # An abandoned commit has no surviving order: its economics were
                # rolled back, so there is nothing left to project.
                continue

            if action in {"ACCEPT", "REPLACE"}:
                if action == "REPLACE":
                    old_id = payload.get("order_id")
                    if old_id not in projected["orders"]:
                        invalid()
                    old_order, _old_terms = get_order(old_id)
                    old_order["state"] = "REPLACED"
                    if type(state["orders"].get(old_id, {}).get("fill_progress")) is dict:
                        old_order["lot_allocations"] = []
                order_id = receipt.get("order_id")
                expected_id = "O-" + hashlib.sha256(command_key.encode()).hexdigest()[:24]
                if order_id != expected_id:
                    invalid()
                add_order(order_id, payload.get("terms"))
                continue

            if action in {"CANCEL", "EXPIRE_UNFILLED"}:
                order_id = payload.get("order_id")
                status = receipt.get("state")
                is_partial = type(state["orders"].get(order_id, {}).get("fill_progress")) is dict
                close_order(order_id, status, partial_terminal=is_partial)
                continue

            if action not in {"CONFIRM", "CONFIRM_PHASE_V2"}:
                continue

            order_id = payload.get("order_id")
            order, terms = get_order(order_id)
            result = receipt.get("result")
            if order_id in partial_orders:
                progress = receipt.get("fill_progress")
                fills = progress.get("fills") if type(progress) is dict else None
                if type(fills) is not list:
                    invalid()
                previous_count = projected_fill_counts[order_id]
                if len(fills) < previous_count or len(fills) > previous_count + 1:
                    invalid()
                fill_quantity = result.get("fill_quantity") if type(result) is dict else None
                if len(fills) == previous_count + 1:
                    fill = fills[-1]
                    if type(fill) is not dict or fill_quantity != fill.get("quantity"):
                        invalid()
                    if terms.side == "BUY":
                        add_buy_lot(
                            order_id, terms, fill["quantity"], fill["gross"], fill["fees"],
                            fill_number=len(fills),
                        )
                    else:
                        try:
                            cost_basis = _apply_partial_sell_lots(
                                projected, order, terms, fill["quantity"]
                            )
                            if money(fill["cost_basis"]) != cost_basis:
                                invalid()
                        except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                            invalid()
                    projected_fill_counts[order_id] = len(fills)
                elif result is not None and fill_quantity != 0:
                    # A verified /9 or /13 terminal proof closes a remainder
                    # without making another financial fill. Its typed result
                    # deliberately carries no quantity/gross/fee fields.
                    if not (
                        action == "CONFIRM_PHASE_V2" and _phase_v2_order(terms)
                        and type(result) is dict
                        and set(result) <= {"reason", "evidence", "phase_terminal_v2", "confirmed_at"}
                        and type(payload.get("phase_terminal_v2")) is dict
                        and result.get("phase_terminal_v2") == payload["phase_terminal_v2"]
                        and receipt.get("state") in {"NO_EVENT", "EXPIRED_PARTIAL", "EXPIRED_UNFILLED"}
                    ):
                        invalid()
                status = receipt.get("state")
                order["state"] = status
                if status in TERMINAL:
                    if status == "FILLED" and order["lot_allocations"]:
                        invalid()
                    if status != "FILLED":
                        order["lot_allocations"] = []
            elif receipt.get("state") == "FILLED":
                if type(result) is not dict:
                    invalid()
                if terms.side == "BUY":
                    add_buy_lot(
                        order_id, terms, terms.quantity,
                        result.get("gross"), result.get("fees"),
                    )
                else:
                    try:
                        _apply_full_sell_lots(projected, order, terms)
                    except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError, StopIteration):
                        invalid()
                order["state"] = "FILLED"
            else:
                order["state"] = receipt.get("state")

        if set(state.get("orders", {})) != set(projected["orders"]):
            invalid()
        for order_id, projected_order in projected["orders"].items():
            actual_order = state["orders"].get(order_id)
            if (
                actual_order is None
                or canonical(actual_order.get("lot_allocations"))
                    != canonical(projected_order["lot_allocations"])
            ):
                invalid()
        actual_lots = state.get("lots")
        expected_lots = projected["lots"]
        if type(actual_lots) is not list or len(actual_lots) != len(expected_lots):
            invalid()
        for actual, expected in zip(actual_lots, expected_lots):
            try:
                if (
                    type(actual) is not dict
                    or actual.get("order_id") != expected["order_id"]
                    or actual.get("instrument_id") != expected["instrument_id"]
                    or actual.get("quantity") != expected["quantity"]
                    or actual.get("sellable_date") != expected["sellable_date"]
                    or money(actual.get("cost")) != money(expected["cost"])
                ):
                    invalid()
            except (TypeError, ValueError, ArithmeticError, LedgerError):
                invalid()

    @staticmethod
    def _verify_partial_capacity_projection(state):
        """Check restored shared minute/phase capacity against persisted fills."""
        groups = {}
        orders = state.get("orders", {})
        paf_windows = []
        for order in orders.values():
            progress = order.get("fill_progress")
            if type(progress) is not dict:
                continue
            terms = order.get("terms", {})
            if (
                terms.get("phase_order_contract_id") != PAPER_PHASE_ORDER_CONTRACT_ID
                or terms.get("phase_id") not in PAPER_PHASE_V2_IDS
            ):
                continue
            for observation in progress.get("phase_observations", []):
                try:
                    identity = tuple(observation["physical_identity"])
                    key = canonical(list(identity))
                    commit = observation["phase_commit_v2"]
                    fingerprint = commit["event_fingerprint"]
                    capacity = commit["event_capacity"]
                    consumed = commit["fill_quantity"]
                    phase_id = commit["phase_id"]
                    group = groups.setdefault(key, {
                        "fingerprint": fingerprint,
                        "capacity": capacity,
                        "consumed": 0,
                        "phase_id": phase_id,
                    })
                    if (
                        group["fingerprint"] != fingerprint
                        or group["capacity"] != capacity
                        or group["phase_id"] != phase_id
                        or type(consumed) is not int
                        or consumed < 0
                    ):
                        raise LedgerError("PHASE_EVENT_FACT_CONFLICT")
                    group["consumed"] += consumed
                    if phase_id == "FIXED_PRICE_MATCH":
                        if len(identity) != 5:
                            raise LedgerError("PHASE_CAPACITY_HISTORY_INVALID")
                        paf_windows.append((identity[0], identity[1], instant(identity[3]), instant(identity[4])))
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PHASE_CAPACITY_HISTORY_INVALID") from None

        for group in groups.values():
            if group["consumed"] > group["capacity"]:
                raise LedgerError("PHASE_CAPACITY_HISTORY_INVALID")
        paf_windows.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
        for index, current in enumerate(paf_windows):
            for prior in paf_windows[:index]:
                if current[:2] == prior[:2] and current[2] < prior[3] and prior[2] < current[3]:
                    if current[2:4] != prior[2:4]:
                        raise LedgerError("PHASE_FIXED_WINDOW_OVERLAP")

        for order in orders.values():
            progress = order.get("fill_progress")
            if type(progress) is not dict:
                continue
            terms = order.get("terms", {})
            for observation in progress.get("event_observations", []):
                try:
                    facts = _partial_bar_facts(observation["raw_facts"])
                    identity = _bar_identity_key(
                        terms["instrument_id"], terms["target_date"], facts
                    )
                    digest = _bar_facts_digest(facts)
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
                group = groups.setdefault(identity, {
                    "digest": digest, "claims": [], "consumed": 0,
                })
                if group["digest"] != digest:
                    raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
                group["claims"].extend(
                    binding["simulation_quantity"] for binding in observation["bindings"]
                )
                group["consumed"] += sum(
                    fill["quantity"] for fill in progress["fills"]
                    if fill["event_identity"] == observation["event_identity"]
                )

        for order in orders.values():
            if type(order.get("fill_progress")) is dict or order.get("state") not in {"FILLED", "NO_FILL"}:
                continue
            terms = OrderTerms(**order.get("terms", {}))
            evidence = (order.get("result") or {}).get("evidence")
            if type(evidence) is not dict or evidence.get("kind") != "EVENT":
                continue
            slot = _partial_slot_parts(terms.instrument_id, terms.target_date, evidence)
            if slot is None:
                candidate = _legacy_minute_candidate(
                    terms.instrument_id, terms.target_date, evidence
                )
                if candidate is not None and any(
                    _partial_slot_minute_candidate(tuple(json.loads(identity))) == candidate
                    for identity in groups
                ):
                    raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE")
                continue
            identity = canonical(list(slot))
            group = groups.get(identity)
            if group is None:
                continue
            try:
                facts = _partial_bar_facts(evidence)
                digest = _bar_facts_digest(facts)
            except LedgerError:
                raise LedgerError("PARTIAL_CAPACITY_CROSS_CONTRACT_UNVERIFIABLE") from None
            if group["digest"] != digest:
                raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
            if order["state"] == "FILLED":
                group["consumed"] += terms.quantity

        for group in groups.values():
            if not group["claims"] or group["consumed"] > min(group["claims"]):
                raise LedgerError("PARTIAL_CAPACITY_HISTORY_INVALID")

    def _save(self, db, state, action, details):
        self._check(state)
        serialized = canonical(state)
        db.execute("INSERT OR REPLACE INTO state VALUES(1,?)", (serialized,))
        self.fault("after_state")
        prev = db.execute("SELECT digest FROM audit ORDER BY seq DESC LIMIT 1").fetchone()
        previous = prev[0] if prev else "0" * 64
        body = canonical(dict(action=action, details=details, version=state["version"],
                              state_hash=hashlib.sha256(serialized.encode()).hexdigest()))
        db.execute("INSERT INTO audit(body,previous,digest) VALUES(?,?,?)",
                   (body, previous, hashlib.sha256((previous + body).encode()).hexdigest()))

    @staticmethod
    def _check(s):
        if any(key in s for key in (
            "account_type", "state_schema", "credit_resources", "policy_binding",
            "debts", "credit_capability_status",
        )):
            PaperLedgerStore._check_credit_control_state(s)
            return
        cash = money(s["cash"])
        if "clock_upper_history_unknown" in s and s["clock_upper_history_unknown"] is not True:
            raise LedgerError("INVALID_CLOCK_HISTORY_MARKER")
        if "last_clock_upper" in s and "last_clock_lower" not in s:
            raise LedgerError("INVALID_CLOCK_HISTORY")
        if "last_clock_lower" in s:
            last_lower = instant(s["last_clock_lower"])
            if "last_clock_upper" in s and last_lower > instant(s["last_clock_upper"]):
                raise LedgerError("INVALID_CLOCK_HISTORY")
        reserved = Decimal(0)
        required = {}
        lot_claims = {}
        for order_id, order in s["orders"].items():
            PaperLedgerStore._validate_risk_admission(s, order)
            PaperLedgerStore._validate_historical_attribution(s, order_id, order)
            progress = _validate_partial_progress_order(order)
            if order["state"] == "EXPIRED_PARTIAL" and progress is None:
                raise LedgerError("PARTIAL_FILL_STATE_INVALID")
            if progress is not None:
                commitment = _validate_partial_resource_commitment(order)
                try:
                    bound_manifest = json.loads(s["policy_bindings"][order["terms"]["policy_id"]])
                    bound_partial = partial_fill_capability(bound_manifest)
                    bound_phase = phase_continuous_source_capability(bound_manifest)
                    bound_digest = hashlib.sha256(canonical(bound_manifest).encode()).hexdigest()
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH") from None
                phase_v2 = _phase_v2_order(OrderTerms(**order["terms"]))
                if phase_v2:
                    try:
                        phase_rate = _participation_rate(bound_phase["participation_rate"])
                        invalid_phase_capacity = (
                            bound_phase is None
                            or any(
                                observation["phase_commit_v2"]["event_capacity"]
                                != _floor_participation_capacity(
                                    observation["canonical_phase_evidence"]["event"]
                                        ["volume_evidence"]["quantity"],
                                    phase_rate,
                                )
                                for observation in progress["phase_observations"]
                            )
                        )
                    except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                        raise LedgerError("PARTIAL_FILL_CAPACITY_HISTORY_INVALID") from None
                    bad_rate = invalid_phase_capacity
                else:
                    bad_rate = any(
                        binding["participation_rate"] != bound_partial["participation_rate"]
                        for observation in progress["event_observations"]
                        for binding in observation["bindings"]
                    )
                if (
                    bound_partial is None
                    or bound_partial["policy_id"] != order["terms"].get("fill_policy_id")
                    or bound_digest != order.get("execution_policy_digest")
                    or phase_v2 and bound_phase is None
                    or bad_rate
                ):
                    raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
                if order["state"] not in TERMINAL:
                    expected_reserve = (
                        money(commitment["initial_cash"])
                        - money(progress["cumulative_gross"])
                        - money(progress["cumulative_fees"])
                        if order["terms"].get("side") == "BUY"
                        else money(commitment["initial_cash"])
                        + money(progress["cumulative_gross"])
                        - money(progress["cumulative_fees"])
                    )
                    if (
                        expected_reserve < 0
                        or money(order["reserved_cash"]) != expected_reserve
                    ):
                        code = (
                            "PARTIAL_BUY_RESERVATION_EQUATION_INVALID"
                            if order["terms"].get("side") == "BUY"
                            else "PARTIAL_SELL_RESERVATION_EQUATION_INVALID"
                        )
                        raise LedgerError(code)
            if order["state"] not in TERMINAL | {
                "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
            }:
                raise LedgerError("INVALID_ORDER_STATE")
            if order["state"] not in TERMINAL:
                reserved += money(order["reserved_cash"])
                if order["terms"]["side"] == "SELL":
                    symbol = order["terms"]["instrument_id"]
                    open_quantity = (
                        progress["remaining_quantity"] if progress is not None
                        else order["terms"]["quantity"]
                    )
                    key = (
                        ("canonical", canonical_instrument_identity(symbol))
                        if progress is not None else ("raw", symbol)
                    )
                    required[key] = required.get(key, 0) + open_quantity
                    allocations = order.get("lot_allocations", [])
                    if sum(a["quantity"] for a in allocations) != open_quantity:
                        raise LedgerError("LOT_ALLOCATION_MISMATCH")
                    for allocation in allocations:
                        lot_claims[allocation["lot_id"]] = lot_claims.get(allocation["lot_id"], 0) + allocation["quantity"]
            elif progress is not None and (
                money(order["reserved_cash"]) != 0
                or sum(a["quantity"] for a in order.get("lot_allocations", [])) != 0
            ):
                raise LedgerError("PARTIAL_FILL_TERMINAL_RESERVATION_INVALID")
        if reserved > cash:
            raise LedgerError("RESERVATIONS_EXCEED_CASH")
        holdings = {}
        canonical_holdings = {}
        lots_by_id = {}
        for lot in s["lots"]:
            if type(lot["quantity"]) is not int or lot["quantity"] < 0:
                raise LedgerError("INVALID_POSITION")
            money(lot["cost"])
            holdings[lot["instrument_id"]] = holdings.get(lot["instrument_id"], 0) + lot["quantity"]
            canonical_symbol = canonical_instrument_identity(lot["instrument_id"])
            canonical_holdings[canonical_symbol] = canonical_holdings.get(canonical_symbol, 0) + lot["quantity"]
            lots_by_id[lot["order_id"]] = lot
            if lot_claims.pop(lot["order_id"], 0) > lot["quantity"]:
                raise LedgerError("LOT_OVERRESERVED")
        if lot_claims:
            raise LedgerError("RESERVED_LOT_MISSING")
        if any(
            q > (canonical_holdings.get(symbol, 0) if kind == "canonical" else holdings.get(symbol, 0))
            for (kind, symbol), q in required.items()
        ):
            raise LedgerError("RESERVATIONS_EXCEED_SHARES")
        for order in s["orders"].values():
            progress = order.get("fill_progress")
            if (
                type(progress) is not dict
                or order["terms"].get("side") != "SELL"
                or order["state"] in TERMINAL
            ):
                continue
            target_symbol = canonical_instrument_identity(order["terms"]["instrument_id"])
            target_date = order["terms"]["target_date"]
            for allocation in order.get("lot_allocations", []):
                lot = lots_by_id.get(allocation["lot_id"])
                if (
                    lot is None
                    or canonical_instrument_identity(lot["instrument_id"]) != target_symbol
                    or lot["sellable_date"] > target_date
                ):
                    raise LedgerError("PARTIAL_FILL_LOT_BINDING_INVALID")

    @staticmethod
    def _check_credit_genesis(s):
        """Recognize only the exact inert POLICY/2 genesis, never a partial credit state."""
        expected = PaperLedgerStore._credit_genesis_state(s)
        if canonical(s) != canonical(expected):
            raise LedgerError("CREDIT_GENESIS_STATE_INVALID")

    @staticmethod
    def _credit_genesis_state(s):
        """Reconstruct the immutable STATE/1 genesis from one projection."""
        from dataclasses import fields
        from aq_next.execution.credit_contract import (
            CreditPolicy, credit_policy_from_config, initial_credit_state,
        )

        if type(s) is not dict or s.get("account_type") != "PAPER_CREDIT":
            raise LedgerError("CREDIT_STATE_SCHEMA_INVALID")
        binding = s.get("policy_binding")
        if type(binding) is not dict or type(binding.get("manifest")) is not dict:
            raise LedgerError("CREDIT_POLICY_BINDING_INVALID")
        try:
            manifest = binding["manifest"]
            config = {field.name: manifest[field.name] for field in fields(CreditPolicy)}
            policy = credit_policy_from_config(config)
            pure = initial_credit_state(
                account_id=s["account_id"], initial_cash=s["initial_cash"], policy=policy
            ).persisted()
        except (KeyError, TypeError, ValueError) as exc:
            raise LedgerError("CREDIT_POLICY_BINDING_INVALID") from exc
        expected = {
            **pure, "new_enabled": False, "tail_enabled": True,
            "read_enabled": True, "hard_lock": False,
            "policy_bindings": {}, "calendar_bindings": {},
        }
        if canonical(binding) != canonical(policy.binding()):
            raise LedgerError("CREDIT_GENESIS_STATE_INVALID")
        return expected

    @staticmethod
    def _credit_execution_binding_from_state(s):
        """Rebuild the immutable reducer binding from the persisted account only."""
        from dataclasses import fields
        from aq_next.execution.credit_contract import CreditPolicy, credit_policy_from_config
        from aq_next.execution.credit_execution import (
            CreditExecutionBinding, CreditExecutionError, digest,
        )
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        try:
            policy_manifest = s["policy_binding"]["manifest"]
            policy = credit_policy_from_config({
                field.name: policy_manifest[field.name] for field in fields(CreditPolicy)
            })
            if len(s["policy_bindings"]) != 1 or len(s["calendar_bindings"]) != 1:
                raise ValueError("credit execution is not bound")
            policy_id, execution_raw = next(iter(s["policy_bindings"].items()))
            calendar_id, calendar_days = next(iter(s["calendar_bindings"].items()))
            execution = paper_default_policy_from_manifest(json.loads(execution_raw))
            if execution.policy_id != policy_id:
                raise ValueError("execution policy identity mismatch")
            return CreditExecutionBinding(
                credit_policy=policy,
                execution_policy=execution,
                calendar_id=calendar_id,
                calendar_days=tuple(calendar_days),
                credit_policy_digest=policy.digest,
                execution_policy_digest=digest(execution.manifest()),
                calendar_digest=digest(calendar_days),
            )
        except (KeyError, TypeError, ValueError, UnicodeError, CreditExecutionError) as exc:
            raise LedgerError("CREDIT_EXECUTION_BINDING_INVALID") from exc

    @staticmethod
    def _check_credit_short_tail_permission(s, command):
        """Apply the one tail gate used by both the writer and history replay."""
        kind = command.get("kind") if type(command) is dict else None
        if (s.get("tail_enabled") is False and type(kind) is str
                and kind in {
                    "ACCEPT_RETURN", "EXECUTE_SHORT", "EXECUTE_RETURN",
                    "CANCEL", "NO_FILL",
                }):
            raise LedgerError("CREDIT_TAIL_REVOKED")

    @staticmethod
    def _check_credit_control_state(s):
        """Allow only genesis plus replayable credit control/binding/reducer projections."""
        expected = PaperLedgerStore._credit_genesis_state(s)
        if type(s.get("version")) is not int or s["version"] < 0:
            raise LedgerError("CREDIT_GENESIS_STATE_INVALID")
        if s.get("new_enabled") is not False or type(s.get("tail_enabled")) is not bool:
            raise LedgerError("CREDIT_GENESIS_STATE_INVALID")
        policy_bindings = s.get("policy_bindings")
        calendar_bindings = s.get("calendar_bindings")
        if (type(policy_bindings) is not dict or type(calendar_bindings) is not dict
                or len(policy_bindings) > 1 or len(calendar_bindings) > 1
                or bool(policy_bindings) != bool(calendar_bindings)):
            raise LedgerError("CREDIT_GENESIS_STATE_INVALID")
        if policy_bindings:
            policy_id, manifest = next(iter(policy_bindings.items()))
            calendar_id, days = next(iter(calendar_bindings.items()))
            if (type(policy_id) is not str or not policy_id or type(manifest) is not str
                    or type(calendar_id) is not str or not calendar_id
                    or type(days) is not list or not days
                    or any(type(day) is not str for day in days)):
                raise LedgerError("CREDIT_GENESIS_STATE_INVALID")
        expected["version"] = s["version"]
        expected["tail_enabled"] = s["tail_enabled"]
        expected["policy_bindings"] = policy_bindings
        expected["calendar_bindings"] = calendar_bindings
        credit_short_state = s.get("credit_short_state")
        if credit_short_state is not None:
            if not policy_bindings:
                raise LedgerError("CREDIT_SHORT_REPLAY_INVALID")
            try:
                from aq_next.execution.credit_reducer import (
                    CreditReducerError, replay_credit_short_commands,
                )

                binding = PaperLedgerStore._credit_execution_binding_from_state(s)
                validated = replay_credit_short_commands(credit_short_state, (), binding)
            except CreditReducerError as exc:
                raise LedgerError("CREDIT_SHORT_REPLAY_INVALID") from exc
            # STATE/1's original cash/debts/resources remain the immutable,
            # disconnected genesis/config envelope.  Until a later schema and
            # product integration explicitly replace that contract, the sole
            # mutable authority for this storage-kernel slice is this validated
            # reducer projection (cash_balance/debts/inventory).
            expected["credit_short_state"] = validated
        if canonical(s) != canonical(expected):
            raise LedgerError("CREDIT_GENESIS_STATE_INVALID")

    @staticmethod
    def _available(s):
        if s.get("account_type") == "PAPER_CREDIT":
            raise LedgerError("CREDIT_TRADING_NOT_CONNECTED")
        return money(s["cash"]) - sum((money(o["reserved_cash"]) for o in s["orders"].values()
                                      if o["state"] not in TERMINAL), Decimal(0))

    def command_receipt(self, key, *, payload=None, expected_version=None, expected_digest=None):
        """Integrity-checked, read-only result; absence is established inside a DB snapshot.

        Never replays a command or performs a durability observation. A caller that
        knows the request supplies its canonical payload/version or digest.
        """
        if not isinstance(key, str) or not key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        with self._read_connection() as db:
            db.execute("BEGIN")
            state = self._load(db)
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            return self._command_receipt_from_verified_snapshot(
                db, state, key, payload=payload, expected_version=expected_version,
                expected_digest=expected_digest,
            )

    @staticmethod
    def _command_receipt_from_verified_snapshot(
        db, state, key, *, payload=None, expected_version=None, expected_digest=None,
    ):
        row = db.execute("SELECT body,result FROM commands WHERE key=?", (key,)).fetchone()
        if row is None:
            return dict(status="ABSENT", key=key, ledger_version=state["version"])
        body, raw = row
        digest = hashlib.sha256(body.encode()).hexdigest()
        if expected_digest is not None and expected_digest != digest:
            raise LedgerError("IDEMPOTENCY_CONFLICT")
        request = json.loads(body)
        # Cash genesis predates the versioned command envelope. Its version
        # zero is in the stored result, not a request precondition.
        if (
            request.get("action") == "INITIALIZE_ACCOUNT"
            and body == canonical({"action": "INITIALIZE_ACCOUNT", "initial_cash": state["initial_cash"]})
        ):
            if expected_version is not None or (payload is not None and canonical(payload) != body):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            action = request["action"]
        else:
            if payload is not None and body != canonical(dict(payload=payload, expected_version=expected_version)):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            action = request["payload"]["action"]
        result = json.loads(raw)
        timing = result.get("timing_status")
        status = {
            "PENDING_DURABILITY_CHECK": "PENDING",
            "UNVERIFIED": "UNVERIFIED",
            "ABANDONED": "ABANDONED",
        }.get(timing, "COMMITTED")
        return dict(status=status, key=key, action=action,
                    request_digest=digest, request=request, result=result,
                    ledger_version=state["version"])

    def requires_phase_resolution(self, order_id):
        """Return whether an original pending/terminal order is a /8 order.

        This read-only predicate exists solely so the generic coordinator and
        runtime can reject the old raw-dict route before persisting a plan.
        The authoritative guard is repeated inside ``confirm``'s transaction.
        """
        if type(order_id) is not str or not order_id:
            return False
        snapshot = self.snapshot()
        order = snapshot.get("orders", {}).get(order_id)
        if type(order) is not dict or type(order.get("terms")) is not dict:
            return False
        try:
            terms = OrderTerms(**order["terms"])
        except (TypeError, ValueError, LedgerError):
            raise LedgerError("ORDER_TERMS_INVALID") from None
        return (
            terms.phase_evidence_contract_id == PAPER_PHASE_EVIDENCE_CONTRACT_ID
            or terms.phase_order_contract_id == PAPER_PHASE_ORDER_CONTRACT_ID
        )

    def phase_terminal_request_v2(
        self, order_id, command_key, terminal_kind, *, ledger_snapshot=None,
    ):
        """Build a `/13.1` terminal request from the exact current Ledger.

        This is a read-only request constructor. It does not issue source
        authority or inspect a provider. The command key is chosen by the
        original worker and its digest is included in the request, while the
        remaining quantity and fill-history digest come only from the verified
        Ledger snapshot/audit chain.
        """
        from aq_next.data.paper_phase_evidence import (
            PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
            PhaseOrderTerminalEvidenceRequestV2,
        )

        if type(order_id) is not str or not order_id:
            raise LedgerError("PHASE_TERMINAL_ORDER_BINDING_INVALID")
        if type(command_key) is not str or not command_key or len(command_key) > 256:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        if terminal_kind not in {"SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"}:
            raise LedgerError("PHASE_TERMINAL_KIND_INVALID")
        state = self.snapshot()
        if (
            type(ledger_snapshot) is not dict
            or canonical(ledger_snapshot) != canonical(state)
        ) if ledger_snapshot is not None else False:
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
        return self._phase_terminal_request_v2_from_state(
            order_id, command_key, terminal_kind, state,
        )

    def _phase_terminal_request_v2_from_state(self, order_id, command_key, terminal_kind, state):
        """Rebuild a request from the original verified state inside its CAS.

        Public callers still compare their complete public snapshot above.
        The command's transaction owns a raw persisted state without the
        derived public-snapshot fields, so it must use that exact state here.
        This request is a binding projection; it does not grant authority.
        """
        from aq_next.data.paper_phase_evidence import (
            PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
            PhaseOrderTerminalEvidenceRequestV2,
        )

        if state.get("timing_pending") or state.get("pending_changes"):
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        if state.get("origin") != "PAPER_DEFAULT" or state.get("account_type") == "PAPER_CREDIT":
            raise LedgerError("CREDIT_TRADING_NOT_CONNECTED" if state.get("account_type") == "PAPER_CREDIT" else "PAPER_DEFAULT_DATA_SCOPE")
        order = state.get("orders", {}).get(order_id)
        if type(order) is not dict or order.get("state") not in {
            "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
        }:
            raise LedgerError("ORDER_NOT_PENDING")
        try:
            terms = OrderTerms(**order["terms"])
            raw_manifest = state["policy_bindings"][terms.policy_id]
            if type(raw_manifest) is not str or canonical(json.loads(raw_manifest)) != raw_manifest:
                raise ValueError
            manifest = json.loads(raw_manifest)
            policy_digest = hashlib.sha256(raw_manifest.encode("utf-8")).hexdigest()
            progress = _partial_progress_for(order)
            filled = progress["filled_quantity"]
            remaining = progress["remaining_quantity"]
            if (
                not _phase_v2_order(terms)
                or terms.phase_id != "FIXED_PRICE_MATCH"
                or terms.phase_manifest_digest is None
                or order.get("execution_policy_digest") != policy_digest
                or terms.phase_manifest_digest != phase_continuous_source_capability(manifest)["phase_manifest_digest"]
                or type(order.get("accepted_at")) is not str
                or type(order.get("phase_accept_sequence")) is not int
                or type(filled) is not int or filled < 0
                or type(remaining) is not int or remaining <= 0
                or type(progress.get("cancelled_quantity")) is not int
                or progress["cancelled_quantity"] != 0
                or filled + remaining != terms.quantity
            ):
                raise ValueError
            accepted_at = instant(order["accepted_at"])
            target_date = terms.target_date
            instrument_id = canonical_instrument_identity(terms.instrument_id)
            exchange = "SSE" if instrument_id.startswith("CN.SH.") else "SZSE" if instrument_id.startswith("CN.SZ.") else None
            if exchange is None or accepted_at.astimezone(SHANGHAI).date().isoformat() != target_date:
                raise ValueError
            if terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" and exchange != "SSE":
                raise LedgerError("PHASE_TERMINAL_EXCHANGE_KIND_MISMATCH")
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PHASE_TERMINAL_ORDER_BINDING_INVALID") from exc

        # Include durable commit identities and fee/financial receipt digests,
        # not a caller-provided subset of the fill history.
        commits = []
        try:
            with self._read_connection() as db:
                db.execute("BEGIN")
                verified_state = self._load(db)
                if verified_state.get("version") != state.get("version"):
                    raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
                for row_key, command_body, command_result in self._audited_command_rows(db):
                    body = json.loads(command_body)
                    receipt = json.loads(command_result)
                    payload = body.get("payload") if type(body) is dict else None
                    commit = payload.get("phase_commit_v2") if type(payload) is dict else None
                    if (
                        type(payload) is not dict or payload.get("action") != "CONFIRM_PHASE_V2"
                        or payload.get("order_id") != order_id or type(commit) is not dict
                    ):
                        continue
                    evidence = payload.get("evidence")
                    phase_request = evidence.get("canonical_request") if type(evidence) is dict else None
                    phase_evidence = evidence.get("canonical_phase_evidence") if type(evidence) is dict else None
                    if (
                        type(phase_request) is not dict or phase_request.get("phase_id") != "FIXED_PRICE_MATCH"
                        or phase_request.get("instrument_id") != instrument_id
                        or phase_request.get("target_date") != target_date
                        or type(phase_evidence) is not dict
                    ):
                        raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID")
                    commits.append({
                        "command_key_digest": hashlib.sha256(row_key.encode("utf-8")).hexdigest(),
                        "action": "CONFIRM_PHASE_V2",
                        "expected_ledger_version": body.get("expected_version"),
                        "committed_ledger_version": receipt.get("version"),
                        "phase_request_digest": commit.get("request_digest"),
                        "phase_evidence_digest": commit.get("evidence_digest"),
                        "physical_identity": commit.get("physical_identity"),
                        "event_fingerprint": commit.get("event_fingerprint"),
                        "fill_quantity": commit.get("fill_quantity"),
                        "price": commit.get("price"),
                        "fee_receipt_digest": hashlib.sha256(canonical(receipt.get("result")).encode("utf-8")).hexdigest(),
                    })
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID") from exc
        if sum(item["fill_quantity"] for item in commits) != filled:
            raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID")
        fill_history = {
            "schema_id": "AQN-PAPER-PHASE-CONFIRMED-FILLS/1",
            "account_id": state["account_id"],
            "order_id": order_id,
            "terms_digest": hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest(),
            "phase_accept_sequence": order["phase_accept_sequence"],
            "accepted_quantity": terms.quantity,
            "confirmed_filled_quantity": filled,
            "remaining_quantity": remaining,
            "confirmed_commits": commits,
        }
        history_digest = hashlib.sha256(canonical(fill_history).encode("utf-8")).hexdigest()
        return PhaseOrderTerminalEvidenceRequestV2(
            schema_id=PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
            terminal_kind=terminal_kind,
            account_id=state["account_id"],
            order_id=order_id,
            expected_ledger_version=state["version"],
            command_key_digest=hashlib.sha256(command_key.encode("utf-8")).hexdigest(),
            terms_digest=hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest(),
            execution_policy_digest=policy_digest,
            phase_manifest_digest=terms.phase_manifest_digest,
            phase_id=terms.phase_id,
            exchange=exchange,
            instrument_id=instrument_id,
            target_date=target_date,
            accepted_at=order["accepted_at"],
            phase_accept_sequence=order["phase_accept_sequence"],
            accepted_quantity=terms.quantity,
            confirmed_filled_quantity=filled,
            remaining_quantity=remaining,
            confirmed_fill_history_digest=history_digest,
        )

    def _phase_terminal_request_v2_from_history(
        self, order_id, command_key, terminal_kind, *, accepted_order,
        expected_version, prior_rows,
    ):
        return self._phase_terminal_request_v2_from_owned_history(
            self.snapshot(), order_id, command_key, terminal_kind,
            accepted_order=accepted_order, expected_version=expected_version,
            prior_rows=prior_rows,
        )

    @staticmethod
    def _phase_terminal_request_v2_from_owned_history(
        state, order_id, command_key, terminal_kind, *, accepted_order,
        expected_version, prior_rows,
    ):
        """Rebuild the exact terminal request before an audited command.

        Cold receipt verification reconstructs the accepted order and its fill
        progress from commands preceding the target row. It must not build a
        request from the now-terminal current order, whose remainder is zero.
        """
        from aq_next.data.paper_phase_evidence import (
            PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
            PhaseOrderTerminalEvidenceRequestV2,
        )

        if (
            type(accepted_order) is not dict
            or type(expected_version) is not int or expected_version < 0
            or type(prior_rows) is not list
        ):
            raise LedgerError("PHASE_TERMINAL_ORDER_BINDING_INVALID")
        if state.get("timing_pending") or state.get("pending_changes"):
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        if state.get("origin") != "PAPER_DEFAULT" or state.get("account_type") == "PAPER_CREDIT":
            raise LedgerError("CREDIT_TRADING_NOT_CONNECTED" if state.get("account_type") == "PAPER_CREDIT" else "PAPER_DEFAULT_DATA_SCOPE")
        try:
            terms = OrderTerms(**accepted_order["terms"])
            raw_manifest = state["policy_bindings"][terms.policy_id]
            if type(raw_manifest) is not str or canonical(json.loads(raw_manifest)) != raw_manifest:
                raise ValueError
            manifest = json.loads(raw_manifest)
            policy_digest = hashlib.sha256(raw_manifest.encode("utf-8")).hexdigest()
            progress = _partial_progress_for(accepted_order)
            filled, remaining = progress["filled_quantity"], progress["remaining_quantity"]
            if (
                not _phase_v2_order(terms) or terms.phase_id != "FIXED_PRICE_MATCH"
                or terms.phase_manifest_digest is None
                or accepted_order.get("execution_policy_digest") != policy_digest
                or terms.phase_manifest_digest != phase_continuous_source_capability(manifest)["phase_manifest_digest"]
                or type(accepted_order.get("accepted_at")) is not str
                or type(accepted_order.get("phase_accept_sequence")) is not int
                or type(filled) is not int or filled < 0
                or type(remaining) is not int or remaining <= 0
                or progress.get("cancelled_quantity") != 0
                or filled + remaining != terms.quantity
                or terminal_kind not in {"SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"}
            ):
                raise ValueError
            accepted_at = instant(accepted_order["accepted_at"])
            instrument_id = canonical_instrument_identity(terms.instrument_id)
            exchange = "SSE" if instrument_id.startswith("CN.SH.") else "SZSE" if instrument_id.startswith("CN.SZ.") else None
            if (
                exchange is None
                or accepted_at.astimezone(SHANGHAI).date().isoformat() != terms.target_date
                or terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" and exchange != "SSE"
            ):
                raise LedgerError("PHASE_TERMINAL_EXCHANGE_KIND_MISMATCH")
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PHASE_TERMINAL_ORDER_BINDING_INVALID") from exc

        commits = []
        try:
            for row_key, body, result_body in prior_rows:
                request = json.loads(body)
                receipt = json.loads(result_body)
                payload = request.get("payload") if type(request) is dict else None
                commit = payload.get("phase_commit_v2") if type(payload) is dict else None
                if (
                    type(payload) is not dict or payload.get("action") != "CONFIRM_PHASE_V2"
                    or payload.get("order_id") != order_id or type(commit) is not dict
                ):
                    continue
                evidence = payload.get("evidence")
                phase_request = evidence.get("canonical_request") if type(evidence) is dict else None
                phase_evidence = evidence.get("canonical_phase_evidence") if type(evidence) is dict else None
                if (
                    type(phase_request) is not dict
                    or phase_request.get("phase_id") != "FIXED_PRICE_MATCH"
                    or phase_request.get("instrument_id") != instrument_id
                    or phase_request.get("target_date") != terms.target_date
                    or type(phase_evidence) is not dict
                ):
                    raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID")
                commits.append({
                    "command_key_digest": hashlib.sha256(row_key.encode("utf-8")).hexdigest(),
                    "action": "CONFIRM_PHASE_V2",
                    "expected_ledger_version": request.get("expected_version"),
                    "committed_ledger_version": receipt.get("version"),
                    "phase_request_digest": commit.get("request_digest"),
                    "phase_evidence_digest": commit.get("evidence_digest"),
                    "physical_identity": commit.get("physical_identity"),
                    "event_fingerprint": commit.get("event_fingerprint"),
                    "fill_quantity": commit.get("fill_quantity"),
                    "price": commit.get("price"),
                    "fee_receipt_digest": hashlib.sha256(canonical(receipt.get("result")).encode("utf-8")).hexdigest(),
                })
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID") from exc
        if sum(item["fill_quantity"] for item in commits) != filled:
            raise LedgerError("PHASE_TERMINAL_FILL_HISTORY_INVALID")
        fill_history = {
            "schema_id": "AQN-PAPER-PHASE-CONFIRMED-FILLS/1",
            "account_id": state["account_id"], "order_id": order_id,
            "terms_digest": hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest(),
            "phase_accept_sequence": accepted_order["phase_accept_sequence"],
            "accepted_quantity": terms.quantity,
            "confirmed_filled_quantity": filled,
            "remaining_quantity": remaining,
            "confirmed_commits": commits,
        }
        return PhaseOrderTerminalEvidenceRequestV2(
            schema_id=PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
            terminal_kind=terminal_kind,
            account_id=state["account_id"], order_id=order_id,
            expected_ledger_version=expected_version,
            command_key_digest=hashlib.sha256(command_key.encode("utf-8")).hexdigest(),
            terms_digest=hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest(),
            execution_policy_digest=policy_digest,
            phase_manifest_digest=terms.phase_manifest_digest,
            phase_id=terms.phase_id, exchange=exchange,
            instrument_id=instrument_id, target_date=terms.target_date,
            accepted_at=accepted_order["accepted_at"],
            phase_accept_sequence=accepted_order["phase_accept_sequence"],
            accepted_quantity=terms.quantity,
            confirmed_filled_quantity=filled, remaining_quantity=remaining,
            confirmed_fill_history_digest=hashlib.sha256(canonical(fill_history).encode("utf-8")).hexdigest(),
        )

    @staticmethod
    def _audited_command_rows(db):
        """Keep one logical command, with its latest durability observation.

        Callers load and verify the complete Ledger chain before using these
        rows. As in `_load`, a later audit row can finalize the same command
        receipt but cannot change its request or move its original position.
        """
        rows = []
        positions = {}
        try:
            for (audit_body,) in db.execute("SELECT body FROM audit ORDER BY seq"):
                audit = json.loads(audit_body)
                command = audit.get("details", {}).get("command")
                if type(command) is not dict:
                    continue
                row = command["key"], command["body"], command["result"]
                position = positions.get(row[0])
                if position is None:
                    positions[row[0]] = len(rows)
                    rows.append(row)
                else:
                    if rows[position][1] != row[1]:
                        raise LedgerError("COMMAND_AUDIT_MISMATCH")
                    rows[position] = row
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("COMMAND_AUDIT_MISMATCH") from exc
        return rows

    def _phase_terminal_audit_rows(self):
        with self._read_connection() as db:
            db.execute("BEGIN")
            self._load(db)
            return self._audited_command_rows(db)

    def phase_terminal_expected_payload_v2(
        self, order_id, resolution=None, *, command_key, expected_version=None,
        ledger_snapshot=None,
    ):
        """Build or cold-rebuild a `/13` PAF terminal confirmation payload."""
        from aq_next.data.paper_market_data import PhaseOrderTerminalOrderResolutionV2
        from aq_next.data.paper_phase_evidence import (
            CanonicalPhaseOrderTerminalEvidenceV2,
            PhaseOrderTerminalEvidenceRequestV2,
            PhaseEvidenceProviderRegistry,
        )

        if type(order_id) is not str or not order_id:
            raise LedgerError("PHASE_TERMINAL_ORDER_BINDING_INVALID")
        if type(command_key) is not str or not command_key or len(command_key) > 256:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")

        if resolution is not None:
            if (
                type(resolution) is not PhaseOrderTerminalOrderResolutionV2
                or resolution.order_id != order_id
                or resolution.result.status != "QUALIFIED"
                or type(resolution.request) is not PhaseOrderTerminalEvidenceRequestV2
                or type(resolution.result.evidence) is not CanonicalPhaseOrderTerminalEvidenceV2
                or type(resolution.registry) is not PhaseEvidenceProviderRegistry
                or resolution.result.capability is None
                or resolution.result.capability._registry is not resolution.registry
                or resolution.result.capability._request is not resolution.request
            ):
                raise LedgerError("PHASE_TERMINAL_RESOLUTION_REQUIRED")
            state = self.snapshot()
            if (
                type(ledger_snapshot) is not dict
                or canonical(ledger_snapshot) != canonical(state)
                or type(expected_version) is not int
                or state.get("version") != expected_version
                or resolution.ledger_version != expected_version
            ):
                raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
            expected_request = self.phase_terminal_request_v2(
                order_id, command_key, resolution.request.terminal_kind,
                ledger_snapshot=state,
            )
            if expected_request != resolution.request:
                raise LedgerError("PHASE_TERMINAL_REQUEST_BINDING_MISMATCH")
            evidence = resolution.result.evidence
            evidence_value = evidence.as_dict()
            if evidence_value.get("request_digest") != expected_request.request_digest:
                raise LedgerError("PHASE_TERMINAL_EVIDENCE_BINDING_MISMATCH")
            rows = self._phase_terminal_audit_rows()
            _verify_paf_terminal_event_set(
                expected_request, evidence, order_id=order_id, command_rows=rows,
            )
            projection = _phase_terminal_projection_v2(expected_request, evidence)
            return {
                "action": "CONFIRM_PHASE_V2",
                "order_id": order_id,
                "evidence": {
                    "canonical_terminal_request": expected_request.as_dict(),
                    "canonical_terminal_evidence": evidence_value,
                },
                "phase_terminal_v2": projection,
                "phase_manifest_digest": expected_request.phase_manifest_digest,
                "execution_policy_digest": expected_request.execution_policy_digest,
            }

        if expected_version is None or type(expected_version) is not int or expected_version < 0:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        state = self.snapshot()
        current_order = state.get("orders", {}).get(order_id)
        if type(current_order) is not dict:
            raise LedgerError("CONFIRM_RESULT_UNKNOWN")
        rows = self._phase_terminal_audit_rows()
        target_index = next((index for index, row in enumerate(rows) if row[0] == command_key), None)
        if target_index is None:
            raise LedgerError("CONFIRM_RESULT_UNKNOWN")
        target_key, target_body, target_result_body = rows[target_index]
        try:
            target_request = json.loads(target_body)
            target_result = json.loads(target_result_body)
            payload = target_request.get("payload")
            if (
                type(payload) is not dict
                or target_request.get("expected_version") != expected_version
                or payload.get("action") != "CONFIRM_PHASE_V2"
                or payload.get("order_id") != order_id
                or set(payload) != {
                    "action", "order_id", "evidence", "phase_terminal_v2",
                    "phase_manifest_digest", "execution_policy_digest",
                }
                or target_result.get("version") != expected_version + 1
            ):
                raise ValueError
            evidence_projection = payload.get("evidence")
            if (
                type(evidence_projection) is not dict
                or set(evidence_projection) != {
                    "canonical_terminal_request", "canonical_terminal_evidence",
                }
            ):
                raise ValueError
            request_value = evidence_projection["canonical_terminal_request"]
            proof_value = evidence_projection["canonical_terminal_evidence"]
            if type(request_value) is not dict or type(proof_value) is not dict:
                raise ValueError
            request = PhaseOrderTerminalEvidenceRequestV2(**request_value)
            proof_fields = dict(proof_value)
            proof_digest = proof_fields.pop("evidence_digest")
            qualification = proof_fields.pop("qualification")
            if qualification != "UNQUALIFIED":
                raise ValueError
            evidence = CanonicalPhaseOrderTerminalEvidenceV2(
                canonical(proof_fields), proof_digest,
            )
            terms = OrderTerms(**current_order["terms"])
            if (
                request.expected_ledger_version != expected_version
                or request.command_key_digest != hashlib.sha256(target_key.encode("utf-8")).hexdigest()
                or request.order_id != order_id
                or request.account_id != state.get("account_id")
                or request.terms_digest != hashlib.sha256(canonical(terms.persisted()).encode("utf-8")).hexdigest()
                or request.phase_manifest_digest != terms.phase_manifest_digest
                or payload.get("phase_manifest_digest") != request.phase_manifest_digest
                or payload.get("execution_policy_digest") != request.execution_policy_digest
                or _phase_terminal_projection_v2(request, evidence) != payload.get("phase_terminal_v2")
            ):
                raise ValueError

            # Rebuild the accepted order and all commits before this terminal
            # command. No current clock, provider, or capability is consulted.
            historical_order = json.loads(canonical(current_order))
            historical_order.update(
                state="ACCEPTED", result=None,
                fill_progress={
                    "filled_quantity": 0, "remaining_quantity": terms.quantity,
                    "cancelled_quantity": 0, "cumulative_gross": "0.00",
                    "cumulative_fees": "0.00", "cumulative_fee_lines": {},
                    "fills": [], "phase_observations": [],
                },
            )
            prior_rows = rows[:target_index]
            for previous_key, previous_body, previous_result_body in prior_rows:
                previous_request = json.loads(previous_body)
                previous_payload = previous_request.get("payload")
                if (
                    type(previous_payload) is not dict
                    or previous_payload.get("action") != "CONFIRM_PHASE_V2"
                    or previous_payload.get("order_id") != order_id
                ):
                    continue
                previous_version = previous_request.get("expected_version")
                self.phase_expected_payload_v2(
                    order_id, None, expected_version=previous_version,
                    command_key=previous_key,
                )
                previous_receipt = json.loads(previous_result_body)
                if (
                    type(previous_receipt) is not dict
                    or type(previous_receipt.get("fill_progress")) is not dict
                    or previous_receipt.get("version") != previous_version + 1
                ):
                    raise ValueError
                historical_order.update(
                    state=previous_receipt.get("state"),
                    result=previous_receipt.get("result"),
                    fill_progress=previous_receipt["fill_progress"],
                )
            rebuilt = self._phase_terminal_request_v2_from_history(
                order_id, command_key, request.terminal_kind,
                accepted_order=historical_order,
                expected_version=expected_version,
                prior_rows=prior_rows,
            )
            if rebuilt.as_dict() != request.as_dict():
                raise ValueError
            _verify_paf_terminal_event_set(
                request, evidence, order_id=order_id, command_rows=prior_rows,
            )
            before_progress = _partial_progress_for(historical_order)
            if (
                before_progress.get("remaining_quantity") != request.remaining_quantity
                or before_progress.get("filled_quantity") != request.confirmed_filled_quantity
            ):
                raise ValueError
            expected_progress = json.loads(canonical(before_progress))
            expected_progress["cancelled_quantity"] += expected_progress["remaining_quantity"]
            expected_progress["remaining_quantity"] = 0
            expected_state = (
                "EXPIRED_PARTIAL" if request.confirmed_filled_quantity > 0 else "NO_EVENT"
            )
            confirmed_at = target_result.get("result", {}).get("confirmed_at")
            confirmed = instant(confirmed_at)
            endpoint_time = time(15, 0) if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" else time(15, 30)
            endpoint = datetime.combine(date.fromisoformat(request.target_date), endpoint_time, SHANGHAI)
            proof_available = instant(evidence.as_dict()["available_at"])
            reason = (
                "SSE_PAF_INVALIDATED_BY_15_00_SUSPENSION"
                if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION"
                else "PAF_SOURCE_SESSION_FINAL"
            )
            expected_result = {
                "reason": reason,
                "phase_terminal_v2": _phase_terminal_projection_v2(request, evidence),
                "confirmed_at": confirmed_at,
            }
            if (
                type(confirmed_at) is not str
                or confirmed <= endpoint or confirmed < proof_available
                or target_result.get("state") != expected_state
                or canonical(target_result.get("fill_progress")) != canonical(expected_progress)
                or canonical(target_result.get("result")) != canonical(expected_result)
                or target_result.get("phase_terminal_v2") != expected_result["phase_terminal_v2"]
                or current_order.get("state") != expected_state
                or canonical(current_order.get("fill_progress")) != canonical(expected_progress)
                or canonical(current_order.get("result")) != canonical(expected_result)
            ):
                raise ValueError
            return payload
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("IDEMPOTENCY_CONFLICT") from exc

    def confirm_phase_terminal_order_v2(
        self, command_key, expected_version, order_id, resolution=None,
    ):
        """Close a pending PAF remainder using a current `/13` source proof.

        The durable command reuses the original `CONFIRM_PHASE_V2` action and
        `CONFIRMATION` Session handle. Receipt lookup/reconstruction is first;
        a cold retry never recreates a source capability or dispatches a reader.
        """
        from aq_next.data.paper_market_data import PhaseOrderTerminalOrderResolutionV2
        from aq_next.data.paper_phase_evidence import PhaseEvidenceError

        if type(command_key) is not str or not command_key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        if type(expected_version) is not int or expected_version < 0:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        located = self.command_receipt(command_key)
        if located.get("status") != "ABSENT":
            original = located.get("request")
            version = original.get("expected_version") if type(original) is dict else None
            if (
                located.get("action") != "CONFIRM_PHASE_V2"
                or type(version) is not int or version < 0
                or expected_version != version
                or type(order_id) is not str or not order_id
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            expected_payload = self.phase_terminal_expected_payload_v2(
                order_id, None, command_key=command_key, expected_version=version,
            )
            verified = self.command_receipt(
                command_key, payload=expected_payload, expected_version=version,
            )
            if verified.get("status") in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            if verified.get("status") != "COMMITTED":
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            return verified["result"]

        if (
            type(expected_version) is not int or expected_version < 0
            or type(resolution) is not PhaseOrderTerminalOrderResolutionV2
            or resolution.order_id != order_id
            or resolution.ledger_version != expected_version
            or resolution.result.status != "QUALIFIED"
        ):
            raise LedgerError("PHASE_TERMINAL_RESOLUTION_REQUIRED")
        state_snapshot = self.snapshot()
        if state_snapshot.get("version") != expected_version:
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
        if state_snapshot.get("timing_pending") or state_snapshot.get("pending_changes"):
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        expected_payload = self.phase_terminal_expected_payload_v2(
            order_id, resolution, command_key=command_key,
            expected_version=expected_version, ledger_snapshot=state_snapshot,
        )
        request = resolution.request
        evidence = resolution.result.evidence
        registry = resolution.registry
        capability = resolution.result.capability

        def revalidate():
            try:
                registry.revalidate_phase_order_terminal_evidence_v2(capability, request)
            except PhaseEvidenceError as exc:
                code = getattr(exc, "code", None)
                if type(code) is str and code == "PHASE_PROVIDER_NOT_READY":
                    raise LedgerError(code) from exc
                raise LedgerError("PHASE_TERMINAL_CAPABILITY_REVOKED") from exc
            except Exception as exc:
                raise LedgerError("PHASE_TERMINAL_CAPABILITY_REVOKED") from exc

        def validate_reading(state):
            reading = self._read_clock(state, require_upper_history=True)
            endpoint_local = time(15, 0) if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" else time(15, 30)
            endpoint = datetime.combine(date.fromisoformat(request.target_date), endpoint_local, SHANGHAI)
            available_at = instant(evidence.as_dict()["available_at"])
            if type(reading) is not ClockReading or reading.lower > reading.upper:
                raise LedgerError("PHASE_TERMINAL_CLOCK_OR_ENDPOINT_NOT_READY")
            lower_local = reading.lower.astimezone(SHANGHAI)
            upper_local = reading.upper.astimezone(SHANGHAI)
            if (
                # A terminal proof may be acquired during a later recovery
                # session.  It remains bound to the accepted target date and
                # source history; only the trusted *current* clock may advance
                # beyond that historical session endpoint.
                lower_local.date() < date.fromisoformat(request.target_date)
                or upper_local.date() < date.fromisoformat(request.target_date)
                or reading.lower <= endpoint
                or reading.lower < available_at
                or reading.upper < available_at
            ):
                raise LedgerError("PHASE_TERMINAL_CLOCK_OR_ENDPOINT_NOT_READY")
            return reading

        # Check once before the transaction and again in the original command
        # CAS. Neither check refreshes source bytes or the source owner's clock.
        revalidate()
        validate_reading(state_snapshot)

        order_snapshot = state_snapshot.get("orders", {}).get(order_id)
        if type(order_snapshot) is not dict:
            raise LedgerError("ORDER_NOT_PENDING")
        terms = OrderTerms(**order_snapshot["terms"])
        policy_digest = request.execution_policy_digest
        evidence_projection = expected_payload["evidence"]
        terminal_projection = expected_payload["phase_terminal_v2"]

        def mutate(state):
            if not state.get("tail_enabled"):
                raise LedgerError("TAIL_REVOKED")
            order = state.get("orders", {}).get(order_id)
            if order is None or order.get("state") in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            if (
                state.get("version") != expected_version
                or canonical(order.get("terms")) != canonical(terms.persisted())
                or order.get("execution_policy_digest") != policy_digest
                or state.get("account_id") != request.account_id
            ):
                raise LedgerError("PHASE_TERMINAL_LEDGER_BINDING_MISMATCH")
            current_request = self._phase_terminal_request_v2_from_state(
                order_id, command_key, request.terminal_kind, state,
            )
            if current_request != request:
                raise LedgerError("PHASE_TERMINAL_REQUEST_BINDING_MISMATCH")
            _verify_paf_terminal_event_set(
                request, evidence, order_id=order_id,
                command_rows=self._phase_terminal_audit_rows(),
            )
            revalidate()
            reading = validate_reading(state)
            progress = _partial_progress_for(order)
            if progress.get("remaining_quantity") != request.remaining_quantity:
                raise LedgerError("PHASE_TERMINAL_REMAINDER_CHANGED")
            _cancel_partial_remainder(order)
            order["reserved_cash"] = "0.00"
            terminal_state = "EXPIRED_PARTIAL" if progress.get("filled_quantity", 0) > 0 else "NO_EVENT"
            order["state"] = terminal_state
            reason = (
                "SSE_PAF_INVALIDATED_BY_15_00_SUSPENSION"
                if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION"
                else "PAF_SOURCE_SESSION_FINAL"
            )
            order["result"] = {
                "reason": reason,
                "phase_terminal_v2": json.loads(canonical(terminal_projection)),
                "confirmed_at": reading.upper.isoformat(),
            }
            receipt = {
                "order_id": order_id,
                "state": terminal_state,
                "result": order["result"],
                "fill_progress": json.loads(canonical(order["fill_progress"])),
                "phase_terminal_v2": json.loads(canonical(terminal_projection)),
            }
            return receipt

        def final_guard(state):
            order = state.get("orders", {}).get(order_id)
            if (
                state.get("version") != expected_version + 1
                or type(order) is not dict
                or canonical(order.get("terms")) != canonical(terms.persisted())
                or order.get("execution_policy_digest") != policy_digest
                or order.get("state") not in {"NO_EVENT", "EXPIRED_PARTIAL"}
                or order.get("result", {}).get("phase_terminal_v2") != terminal_projection
            ):
                raise LedgerError("PHASE_TERMINAL_LEDGER_BINDING_MISMATCH")
            revalidate()
            return validate_reading(state)

        return self._command(
            command_key, expected_payload, expected_version, mutate,
            commit_guard=final_guard,
        )

    def phase_expected_payload_v2(
        self, order_id, resolution, *, ledger_snapshot=None, expected_version=None,
        command_key=None,
    ):
        """Rebuild a `/9` command from its original order and phase receipt.

        When `command_key` already exists, historical terms/progress and prior
        capacity consumers are reconstructed in audit order. No current source,
        rights, clock, or order eligibility read is needed for receipt replay.
        """
        from aq_next.data.paper_market_data import PhaseOrderResolutionV2
        from aq_next.data.paper_phase_evidence import (
            CanonicalPhaseEvidence, PhaseEvidenceRequest,
            _physical_facts_digest, canonical_phase_physical_identity,
        )

        receipt_replay = command_key is not None
        live_resolution = None
        replay_counter_chain = None
        if type(order_id) is not str or not order_id:
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if receipt_replay:
            # Receipt retries are bound to the original command bytes.  Do not
            # require a live PRESENT resolution here: after restart or source
            # revocation, the caller may have no current resolver result at all.
            if type(command_key) is not str or not command_key:
                raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        elif (
            type(resolution) is not PhaseOrderResolutionV2
            or resolution.order_id != order_id
            or resolution.evidence_result.status not in {"PRESENT", "NO_EVENT"}
            or type(resolution.evidence_result.evidence) is not CanonicalPhaseEvidence
        ):
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if expected_version is None and not receipt_replay:
            expected_version = resolution.ledger_version
        if type(expected_version) is not int or expected_version < 0:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")

        with self._read_connection() as db:
            db.execute("BEGIN")
            state = self._load(db)
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            if state.get("account_type") == "PAPER_CREDIT":
                raise LedgerError("CREDIT_TRADING_NOT_CONNECTED")
            current_order = state.get("orders", {}).get(order_id)
            if type(current_order) is not dict:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            current_terms = OrderTerms(**current_order["terms"])
            raw_manifest = state.get("policy_bindings", {}).get(current_terms.policy_id)
            if type(raw_manifest) is not str:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            manifest = json.loads(raw_manifest)
            if type(manifest) is not dict or canonical(manifest) != raw_manifest:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            manifest_digest = hashlib.sha256(raw_manifest.encode("utf-8")).hexdigest()
            source = phase_continuous_source_capability(manifest)
            if (
                source is None
                or current_terms.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
                or current_terms.phase_manifest_digest != source["phase_manifest_digest"]
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")

            rows = self._audited_command_rows(db)

            target_index = None
            target_request = None
            target_result = None
            accepted = None
            for index, (row_key, body, result_body) in enumerate(rows):
                try:
                    request = json.loads(body)
                    result = json.loads(result_body)
                except (TypeError, ValueError):
                    raise LedgerError("COMMAND_AUDIT_MISMATCH") from None
                payload = request.get("payload") if type(request) is dict else None
                if row_key == command_key:
                    target_index, target_request, target_result = index, request, result
                if (
                    type(payload) is dict
                    and payload.get("action") in {"ACCEPT", "REPLACE"}
                    and result.get("order_id") == order_id
                ):
                    if accepted is not None:
                        raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                    accepted = (request, result)
            if command_key is not None and target_index is None:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            if receipt_replay:
                try:
                    target_payload = (
                        target_request.get("payload") if type(target_request) is dict else None
                    )
                    base_payload_keys = {
                        "action", "order_id", "evidence",
                        "phase_manifest_digest", "execution_policy_digest",
                    }
                    accepted_payload_shapes = {
                        frozenset(base_payload_keys | {"phase_commit_v2"}),
                        frozenset(base_payload_keys | {"phase_commit_v2", "phase_terminal_v2"}),
                    }
                    if (
                        type(target_request) is not dict
                        or target_request.get("expected_version") != expected_version
                        or type(target_payload) is not dict
                        or frozenset(target_payload) not in accepted_payload_shapes
                        or target_payload.get("action") != "CONFIRM_PHASE_V2"
                        or target_payload.get("order_id") != order_id
                        or target_payload.get("phase_manifest_digest")
                            != source["phase_manifest_digest"]
                        or target_payload.get("execution_policy_digest")
                            != manifest_digest
                    ):
                        raise ValueError
                    projection = target_payload["evidence"]
                    request_value = projection["canonical_request"]
                    evidence_value = projection["canonical_phase_evidence"]
                    commit_value = target_payload.get("phase_commit_v2")
                    replay_counter_chain = (
                        commit_value.get("counter_chain")
                        if type(commit_value) is dict else None
                    )
                    request_fields = dict(request_value)
                    reading = request_fields.pop("requested_at")
                    if type(reading) is not dict or set(reading) != {"lower", "upper", "origin"}:
                        raise ValueError
                    replay_request = PhaseEvidenceRequest(
                        **request_fields,
                        requested_at=ClockReading(
                            instant(reading["lower"]),
                            instant(reading["upper"]),
                            reading["origin"],
                        ),
                    )
                    terminal_value = target_payload.get("phase_terminal_v2")
                    evidence_digest = (
                        commit_value.get("evidence_digest")
                        if type(commit_value) is dict
                        else terminal_value.get("evidence_digest")
                        if type(terminal_value) is dict else None
                    )
                    if type(evidence_digest) is not str:
                        raise ValueError
                    replay_evidence = CanonicalPhaseEvidence(
                        canonical(evidence_value),
                        evidence_digest,
                        replay_request.request_digest,
                    )
                    if (
                        replay_request.as_dict() != request_value
                        or replay_evidence.as_dict() != evidence_value
                        or replay_request.order_id != order_id
                        or replay_request.phase_id != current_terms.phase_id
                    ):
                        raise ValueError
                except LedgerError:
                    raise
                except Exception as exc:
                    raise LedgerError("IDEMPOTENCY_CONFLICT") from exc
            else:
                if (
                    resolution.phase_manifest_digest != source["phase_manifest_digest"]
                    or resolution.execution_policy_digest != manifest_digest
                    or current_terms.phase_id != resolution.phase_id
                    or resolution.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
                ):
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                replay_request = resolution.evidence_request
                replay_evidence = resolution.evidence_result.evidence
                live_resolution = resolution
                target_payload = None
            if accepted is None:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")

            accept_request, accept_result = accepted
            accept_payload = accept_request.get("payload")
            accepted_terms_raw = accept_payload.get("terms") if type(accept_payload) is dict else None
            if (
                type(accepted_terms_raw) is not dict
                or accept_result.get("version") != accept_request.get("expected_version", -1) + 1
                or accept_result.get("state") != "ACCEPTED"
                or accept_result.get("timing_status") != "VERIFIED"
                or type(accept_result.get("durable_at_upper")) is not str
            ):
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            terms = OrderTerms(**accepted_terms_raw)
            if (
                canonical(terms.persisted()) != canonical(accepted_terms_raw)
                or not _phase_v2_order(terms)
                or canonical(current_terms.persisted()) != canonical(terms.persisted())
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")

            accepted_order = json.loads(canonical(current_order))
            accepted_order.update(
                terms=terms.persisted(),
                accepted_at=accept_result["durable_at_upper"],
                phase_accept_sequence=accept_result["version"],
                execution_policy_digest=manifest_digest,
                state="ACCEPTED",
                result=None,
                fill_progress={
                    "filled_quantity": 0,
                    "remaining_quantity": terms.quantity,
                    "cancelled_quantity": 0,
                    "cumulative_gross": "0.00",
                    "cumulative_fees": "0.00",
                    "cumulative_fee_lines": {},
                    "fills": [],
                    "phase_observations": [],
                },
            )

            evidence = replay_evidence
            evidence_value = evidence.as_dict()
            evidence_status = evidence_value.get("outcome")
            physical_identity = None
            event_fingerprint = None
            event_capacity = 0
            if evidence_status == "PRESENT":
                physical_identity = canonical(list(canonical_phase_physical_identity(evidence)))
                event_fingerprint = _physical_facts_digest(evidence_value)
                volume = evidence_value["event"]["volume_evidence"]
                event_capacity = _floor_participation_capacity(
                    volume["quantity"], _participation_rate(source["participation_rate"]),
                )
            elif evidence_status != "NO_EVENT":
                raise LedgerError("PHASE_EVIDENCE_INVALID")
            prior_capacity = 0
            limit = target_index if command_key is not None else len(rows)
            for index, (row_key, body, result_body) in enumerate(rows):
                if index >= limit:
                    break
                try:
                    request = json.loads(body)
                    receipt = json.loads(result_body)
                    payload = request.get("payload")
                except (TypeError, ValueError):
                    raise LedgerError("COMMAND_AUDIT_MISMATCH") from None
                if type(payload) is not dict:
                    continue
                action = payload.get("action")
                if action == "CONFIRM_PHASE_V2":
                    commit = payload.get("phase_commit_v2")
                    if (
                        evidence_status == "PRESENT"
                        and type(commit) is dict
                        and canonical(commit.get("physical_identity")) == physical_identity
                    ):
                        if (
                            commit.get("event_fingerprint") != event_fingerprint
                            or commit.get("event_capacity") != event_capacity
                        ):
                            raise LedgerError("PHASE_EVENT_FACT_CONFLICT")
                        prior_capacity += commit.get("fill_quantity", 0)
                    if payload.get("order_id") == order_id:
                        accepted_order["state"] = receipt.get("state")
                        accepted_order["result"] = receipt.get("result")
                        accepted_order["fill_progress"] = receipt.get("fill_progress")

            if command_key is None:
                if ledger_snapshot is None:
                    ledger_snapshot = self._snapshot_projection(db, state)
                if (
                    type(ledger_snapshot) is not dict
                    or canonical(ledger_snapshot) != canonical(self._snapshot_projection(db, state))
                    or ledger_snapshot.get("version") != resolution.ledger_version
                    or expected_version != resolution.ledger_version
                    or state.get("version") != resolution.ledger_version
                ):
                    raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
                accepted_order = json.loads(canonical(current_order))
                if evidence_status == "PRESENT":
                    prior_capacity = _phase_v2_capacity_usage(
                        ledger_snapshot,
                        canonical_phase_physical_identity(evidence),
                        event_fingerprint,
                        event_capacity,
                    )
                if canonical(accepted_order.get("terms")) != canonical(terms.persisted()):
                    raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            else:
                if (
                    type(target_request) is not dict
                    or target_request.get("expected_version") != expected_version
                    or type(target_request.get("payload")) is not dict
                    or target_request["payload"].get("action") != "CONFIRM_PHASE_V2"
                    or target_request["payload"].get("order_id") != order_id
                    or target_result is None
                ):
                    raise LedgerError("IDEMPOTENCY_CONFLICT")

            if evidence_status == "PRESENT":
                if live_resolution is not None:
                    projection_resolution = live_resolution
                    historical_projection = False
                else:
                    projection_resolution = (replay_request, evidence)
                    if replay_counter_chain is not None:
                        projection_resolution = (replay_request, evidence, replay_counter_chain)
                    historical_projection = True
                projected, commit, _deadline = _phase_v2_financial_projection(
                    order_id,
                    accepted_order,
                    terms,
                    manifest,
                    projection_resolution,
                    historical=historical_projection,
                    prior_consumed=prior_capacity,
                )
                terminal_projection = None
                if terms.phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
                    remaining = _partial_progress_for(accepted_order)["remaining_quantity"]
                    if commit["fill_quantity"] < remaining:
                        terminal_projection = _phase_v2_terminal_projection(
                            order_id, accepted_order, terms, manifest,
                            replay_request, evidence, phase_commit=commit,
                        )
                expected_payload = {
                    "action": "CONFIRM_PHASE_V2",
                    "order_id": order_id,
                    "evidence": projected,
                    "phase_commit_v2": commit,
                    "phase_manifest_digest": source["phase_manifest_digest"],
                    "execution_policy_digest": manifest_digest,
                }
                if terminal_projection is not None:
                    expected_payload["phase_terminal_v2"] = terminal_projection
            else:
                if terms.phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
                    raise LedgerError("PAF_NO_EVENT_NOT_TERMINAL")
                projected = _phase_v2_no_event_projection(replay_request, evidence)
                terminal_projection = _phase_v2_terminal_projection(
                    order_id, accepted_order, terms, manifest, replay_request, evidence,
                )
                expected_payload = {
                    "action": "CONFIRM_PHASE_V2",
                    "order_id": order_id,
                    "evidence": projected,
                    "phase_commit_v2": None,
                    "phase_terminal_v2": terminal_projection,
                    "phase_manifest_digest": source["phase_manifest_digest"],
                    "execution_policy_digest": manifest_digest,
                }
            if command_key is not None and target_request.get("payload") != expected_payload:
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            return expected_payload

    def phase_expected_payload(
        self, order_id, resolution, *, ledger_snapshot=None, expected_version=None,
    ):
        """Rebuild an exact /8 CONFIRM payload from immutable original facts.

        This deliberately reads the audited ACCEPT/REPLACE command, not the
        mutable current order or today's policy registry.  It performs no
        source, rights, clock, or eligibility check, so callers can use it
        after a key-only receipt lookup and before the payload-bound lookup.
        """
        from aq_next.data.paper_market_data import PhaseOrderResolution
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        if (
            type(order_id) is not str or not order_id
            or type(resolution) is not PhaseOrderResolution
            or resolution.order_id != order_id
            or resolution.result.status != "PRESENT"
        ):
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if expected_version is None:
            expected_version = resolution.ledger_version
        if type(expected_version) is not int or expected_version < 0:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        if ledger_snapshot is not None and (
            type(ledger_snapshot) is not dict
            or ledger_snapshot.get("version") != resolution.ledger_version
            or expected_version != resolution.ledger_version
        ):
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
        try:
            with self._read_connection() as db:
                db.execute("BEGIN")
                state = self._load(db)
                if not state["read_enabled"]:
                    raise LedgerError("READ_REVOKED")
                if state.get("account_type") == "PAPER_CREDIT":
                    raise LedgerError("CREDIT_TRADING_NOT_CONNECTED")
                matches = []
                command_history = []
                for body, raw_result in db.execute("SELECT body,result FROM commands"):
                    try:
                        request = json.loads(body)
                        result = json.loads(raw_result)
                    except (TypeError, ValueError, json.JSONDecodeError) as exc:
                        raise LedgerError("COMMAND_AUDIT_MISMATCH") from exc
                    if canonical(request) != body:
                        raise LedgerError("COMMAND_AUDIT_MISMATCH")
                    payload = request.get("payload") if type(request) is dict else None
                    if type(payload) is dict and type(result) is dict:
                        command_history.append((request, payload, result))
                    if (
                        type(payload) is dict
                        and payload.get("action") in {"ACCEPT", "REPLACE"}
                        and type(result) is dict
                        and result.get("order_id") == order_id
                    ):
                        matches.append((request, payload, result))
                if len(matches) != 1:
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                original_request, original_payload, original_result = matches[0]
                raw_terms = original_payload.get("terms")
                acceptance_expected_version = original_request.get("expected_version")
                if (
                    type(raw_terms) is not dict
                    or type(acceptance_expected_version) is not int or acceptance_expected_version < 0
                    or original_result.get("version") != acceptance_expected_version + 1
                    or original_result.get("state") != "ACCEPTED"
                    or original_result.get("timing_status") != "VERIFIED"
                    or type(original_result.get("durable_at_upper")) is not str
                ):
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                terms = OrderTerms(**raw_terms)
                terms_raw = terms.persisted()
                if canonical(terms_raw) != canonical(raw_terms) or _phase_v2_order(terms):
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                terms_digest = hashlib.sha256(canonical(terms_raw).encode("utf-8")).hexdigest()
                if terms_digest != resolution.terms_digest:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                manifest_raw = state.get("policy_bindings", {}).get(terms.policy_id)
                if type(manifest_raw) is not str:
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                manifest = json.loads(manifest_raw)
                if type(manifest) is not dict or canonical(manifest) != manifest_raw:
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                manifest_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
                policy = paper_default_policy_from_manifest(manifest)
                if (
                    manifest.get("implementation") != "paper-default-policy/8"
                    or policy.policy_id != terms.policy_id
                    or manifest_digest != resolution.execution_policy_digest
                ):
                    if manifest_digest != resolution.execution_policy_digest:
                        raise LedgerError("IDEMPOTENCY_CONFLICT")
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                phase_source = phase_continuous_source_capability(manifest)
                if (
                    phase_source is None
                    or phase_source["phase_manifest_digest"] != resolution.phase_manifest_digest
                    or terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
                    or terms.phase_manifest_digest != resolution.phase_manifest_digest
                ):
                    raise LedgerError("IDEMPOTENCY_CONFLICT")

                # Reconstruct whether this exact immutable order was still
                # eligible at the original CONFIRM expected version.  Current
                # order state is deliberately ignored here: a successful
                # CONFIRM may already have filled or advanced since then.
                if type(resolution.ledger_version) is not int or resolution.ledger_version < 0:
                    raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
                history_status = None
                seen_accept = False
                versioned = []
                for request, payload, result in command_history:
                    result_version = result.get("version")
                    if type(result_version) is not int or result_version < 0:
                        continue
                    versioned.append((result_version, request, payload, result))
                versioned.sort(key=lambda item: item[0])
                prior_versions = [item[0] for item in versioned]
                if len(prior_versions) != len(set(prior_versions)):
                    raise LedgerError("COMMAND_AUDIT_MISMATCH")
                for result_version, request, payload, result in versioned:
                    if result_version > expected_version:
                        continue
                    action = payload.get("action")
                    result_order_id = result.get("order_id")
                    if action in {"ACCEPT", "REPLACE"} and result_order_id == order_id:
                        if seen_accept:
                            raise LedgerError("COMMAND_AUDIT_MISMATCH")
                        seen_accept = True
                        history_status = result.get("state")
                    elif action in {"CANCEL", "EXPIRE_UNFILLED", "CONFIRM"} and payload.get("order_id") == order_id:
                        if not seen_accept:
                            raise LedgerError("COMMAND_AUDIT_MISMATCH")
                        history_status = result.get("state")
                    elif action == "REPLACE" and payload.get("order_id") == order_id:
                        if not seen_accept:
                            raise LedgerError("COMMAND_AUDIT_MISMATCH")
                        history_status = "REPLACED"
                if (
                    not seen_accept
                    or original_result.get("version") > expected_version
                    or history_status not in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}
                ):
                    raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")

                # The policy's partial resource commitment was written with
                # the original acceptance and binds its rate and full manifest
                # digest without consulting today's mutable policy registry.
                commitment = original_result.get("partial_resource_commitment")
                if (
                    type(commitment) is not dict
                    or commitment.get("terms_digest") != terms_digest
                    or commitment.get("execution_policy_digest") != manifest_digest
                ):
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")

                accepted_at = original_result["durable_at_upper"]
                freeze_at = terms.expires_at
                if type(freeze_at) is not str:
                    raise LedgerError("CONFIRM_RESULT_UNKNOWN")
                historical_order = {
                    "order_id": order_id,
                    "terms": terms_raw,
                    "accepted_at": accepted_at,
                    "freeze_at": freeze_at,
                    "fill_progress": {
                        "filled_quantity": 0,
                        "remaining_quantity": terms.quantity,
                        "cancelled_quantity": 0,
                        "event_observations": [],
                    },
                }
                if ledger_snapshot is not None:
                    snapshot_order = ledger_snapshot.get("orders", {}).get(order_id)
                    if (
                        type(snapshot_order) is not dict
                        or snapshot_order.get("state") not in {
                            "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
                        }
                        or canonical(snapshot_order.get("terms")) != canonical(terms_raw)
                        or snapshot_order.get("accepted_at") != accepted_at
                        or snapshot_order.get("freeze_at") != freeze_at
                        or snapshot_order.get("execution_policy_digest") != manifest_digest
                        or type(snapshot_order.get("fill_progress")) is not dict
                    ):
                        raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
                    historical_order = json.loads(canonical(snapshot_order))
                projected, phase_commit, _deadline = _phase_financial_projection(
                    order_id, historical_order, terms, manifest, resolution,
                )
                return {
                    "action": "CONFIRM",
                    "order_id": order_id,
                    "evidence": projected,
                    "phase_commit": phase_commit,
                }
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("CONFIRM_RESULT_UNKNOWN") from exc

    def quota_view(self, round_key, *, caps=None, exclude_order_id=None):
        RoundQuotaLedger._validate_key(round_key, "round_key")
        limits = RoundQuotaLedger._normalize_caps(caps or {})
        with self._read_connection() as db:
            db.execute("BEGIN")
            state = self._load(db)
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            used = ledger_quota_usage(state, round_key, exclude_order_id=exclude_order_id)
            admissions = [order_round_binding(o) for o in state["orders"].values()
                          if (order_round_binding(o) or {}).get("round_key") == round_key]
            anchor = min(admissions, key=lambda x: x.get("ledger_version", x.get("accept_version"))) if admissions else {}
            remaining_quantities = {side: max(0, limits[cap] - used[field]) for side, cap, field in (
                ("buy", "round_max_buy_qty", "bought_qty"), ("sell", "round_max_sell_qty", "sold_qty"),
                ("total", "round_max_total_qty", "total_qty")) if cap in limits}
            return dict(used, round_key=round_key, trading_day=anchor.get("trading_day"),
                        risk_policy_version=anchor.get("risk_policy_version"),
                        buy_amount_used=used["buy_amount"],
                        caps={k: str(v) if isinstance(v, Decimal) else v for k, v in limits.items()},
                        remaining=min(remaining_quantities.values()) if remaining_quantities else None,
                        remaining_quantities=remaining_quantities,
                        remaining_amount=str(max(Decimal(0), limits["round_max_amount"] - Decimal(used["buy_amount"])))
                        if "round_max_amount" in limits else None)

    @staticmethod
    def _validate_risk_admission(s, order):
        if "risk_admission" not in order:
            if "quota_amount" in order:
                raise LedgerError("RISK_ADMISSION_INVALID")
            return
        try:
            admission = RoundQuotaAdmission.from_payload(order["risk_admission"])
            if admission.persisted() != order["risk_admission"]:
                raise LedgerError("RISK_ADMISSION_INVALID")
            terms = order["terms"]
            amount = Decimal(terms["limit_price"]) * terms["quantity"] if terms["side"] == "BUY" else Decimal(0)
            if (admission.account_id != s["account_id"] or admission.ledger_version > s["version"]
                    or admission.trading_day != terms["target_date"]
                    or Decimal(order["quota_amount"]) != amount or not amount.is_finite() or amount < 0):
                raise LedgerError("RISK_ADMISSION_INVALID")
        except (ValueError, TypeError, KeyError, ArithmeticError) as exc:
            raise LedgerError("RISK_ADMISSION_INVALID") from exc

    @staticmethod
    def _validate_historical_attribution(state, order_id, order):
        if "historical_round_attribution" not in order:
            return
        from aq_next.execution.round_attribution import validate_round_proof, RoundAttributionError
        try:
            proof = validate_round_proof(order["historical_round_attribution"])
            terms = order["terms"]
            if ("risk_admission" in order or "quota_amount" in order
                    or proof["account_id"] != state["account_id"] or proof["order_id"] != order_id
                    or proof["accept_version"] > state["version"] or proof["trading_day"] != terms["target_date"]
                    or proof["terms_digest"] != hashlib.sha256(canonical(terms).encode()).hexdigest()
                    or proof["accept_command_key"] != "intent-" + hashlib.sha256((proof["round_key"] + ":" + terms["instrument_id"]).encode()).hexdigest()
                    or order_id != "O-" + hashlib.sha256(proof["accept_command_key"].encode()).hexdigest()[:24]
                    or type(terms["quantity"]) is not int or terms["quantity"] <= 0
                    or terms["side"] not in {"BUY", "SELL"}
                    or not Decimal(terms["limit_price"]).is_finite() or Decimal(terms["limit_price"]) <= 0):
                raise LedgerError("ROUND_ATTRIBUTION_INVALID")
        except (RoundAttributionError, KeyError, TypeError, ValueError, ArithmeticError) as error:
            raise LedgerError("ROUND_ATTRIBUTION_INVALID") from error

    @classmethod
    def _verify_historical_attributions(cls, state, events, digests, commands):
        """Rebuild the exact field map from original maintenance commands.

        This runs after complete chain/mirror validation, separately from the
        structural writer check which precedes insertion of the new audit row.
        """
        recorded = {}
        by_seq = dict(events)
        previous = None
        for seq, event in events:
            if event["action"] == "RECORD_ROUND_ATTRIBUTION":
                try:
                    details = event["details"]
                    command = details["command"]
                    request = json.loads(command["body"])
                    payload = request["payload"]
                    proof = payload["proof"]
                    order_id = proof["order_id"]
                    expected = request["expected_version"]
                    receipt = cls._attribution_receipt(proof, expected + 1)
                    original = commands[proof["accept_command_key"]]
                    original_request, original_receipt = json.loads(original[0]), json.loads(original[1])
                    original_event = by_seq[proof["ledger"]["seq"]]
                    cls._validate_historical_attribution(state, order_id, state["orders"][order_id])
                    if (set(details) != {"payload", "command"} or set(command) != {"key", "body", "result"}
                            or set(request) != {"payload", "expected_version"}
                            or set(payload) != {"action", "proof", "before_state_hash"}
                            or payload["action"] != "RECORD_ROUND_ATTRIBUTION" or details["payload"] != payload
                            or type(expected) is not int or expected < proof["accept_version"]
                            or event["version"] != expected + 1 or previous is None
                            or previous["version"] != expected or payload["before_state_hash"] != previous["state_hash"]
                            or order_id in recorded or state["orders"][order_id]["historical_round_attribution"] != proof
                            or command["result"] != canonical(receipt)
                            or original_request != {"payload": {"action": "ACCEPT", "terms": state["orders"][order_id]["terms"]},
                                                    "expected_version": proof["accept_version"] - 1}
                            or original_receipt.get("order_id") != order_id or original_receipt.get("state") != "ACCEPTED"
                            or original_receipt.get("version") != proof["accept_version"]
                            or hashlib.sha256(canonical(original_receipt).encode()).hexdigest() != proof["receipt_digest"]
                            or original_event["action"] != "ACCEPT"
                            or original_event["details"]["command"]["key"] != proof["accept_command_key"]
                            or digests[proof["ledger"]["seq"]] != proof["ledger"]["digest"]):
                        raise LedgerError("ROUND_ATTRIBUTION_AUDIT_INVALID")
                    recorded[order_id] = proof
                except (KeyError, TypeError, ValueError, ArithmeticError) as error:
                    raise LedgerError("ROUND_ATTRIBUTION_AUDIT_INVALID") from error
            previous = event
        fields = {key: order["historical_round_attribution"] for key, order in state["orders"].items()
                  if "historical_round_attribution" in order}
        if fields != recorded:
            raise LedgerError("ROUND_ATTRIBUTION_AUDIT_INVALID")

    @staticmethod
    def _attribution_receipt(proof, version):
        return {"action": "RECORD_ROUND_ATTRIBUTION", "status": "RECORDED_SOURCE_ONLY",
                "order_id": proof["order_id"], "round_key": proof["round_key"], "proof_digest": proof["proof_digest"],
                "historical_risk_approved": False, "new_orders_authorized": False, "version": version}

    def record_round_attribution(self, key, expected_version, proof, *, before_state_hash):
        """Internal source maintenance; Runtime must first verify all owners.

        This store verifies the original Ledger ACCEPT and its own exact atomic
        attribution mapping. It cannot attest independent Session/jobs/Scheduler
        databases or promote source evidence to a historical Risk approval.
        """
        from aq_next.execution.round_attribution import validate_round_proof
        proof = validate_round_proof(proof)
        payload = {"action": "RECORD_ROUND_ATTRIBUTION", "proof": proof, "before_state_hash": before_state_hash}

        def mutate(state):
            order = state["orders"].get(proof["order_id"])
            if order is None or "risk_admission" in order or "historical_round_attribution" in order:
                raise LedgerError("ROUND_ATTRIBUTION_CONFLICT")
            if hashlib.sha256(canonical(anchor_state(state)).encode()).hexdigest() != before_state_hash:
                raise LedgerError("ROUND_ATTRIBUTION_ANCHOR_MISMATCH")
            order["historical_round_attribution"] = proof
            self._validate_historical_attribution(state, proof["order_id"], order)
            return self._attribution_receipt(proof, expected_version + 1)

        # The original command transaction rolls back the field, receipt and
        # audit together. Validate its source ACCEPT before changing the state.
        original = self.command_receipt(proof["accept_command_key"])
        if (original["status"] != "COMMITTED" or original["result"].get("order_id") != proof["order_id"]
                or original["result"].get("version") != proof["accept_version"]
                or hashlib.sha256(canonical(original["result"]).encode()).hexdigest() != proof["receipt_digest"]):
            raise LedgerError("ROUND_ATTRIBUTION_ACCEPT_MISMATCH")
        result = self._command(key, payload, expected_version, mutate)
        self.fault("after_round_attribution_commit")
        return result

    def snapshot(self):
        with self._read_connection() as db:
            db.execute("BEGIN")
            s, timing_pending = self._load(db, include_snapshot_timing=True)
            if not s["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            return self._snapshot_projection(db, s, verified_timing_pending=timing_pending)

    def _snapshot_projection(self, db, state, *, verified_timing_pending=None):
        """Derive the same public view from one already-verified DB snapshot."""
        s = json.loads(canonical(state))
        if "pending_commit" in s:
            candidate = s
            s = json.loads(canonical(candidate["pending_commit"]["before_state"]))
            s["version"] = candidate["version"]
            s["hard_lock"] = candidate["hard_lock"]
            s["pending_changes"] = {"key": candidate["pending_commit"]["key"],
                                     "orders": candidate["orders"], "cash": candidate["cash"]}
        s["available_cash"] = (
            None if s.get("account_type") == "PAPER_CREDIT" else str(self._available(s))
        )
        if s.get("account_type") == "PAPER_CREDIT":
            s["execution_status"] = "CREDIT_NOT_CONNECTED"
        if verified_timing_pending is None:
            verified_timing_pending = (
                key for key, raw in db.execute("SELECT key,result FROM commands")
                if json.loads(raw).get("timing_status") == "PENDING_DURABILITY_CHECK"
            )
        s["timing_pending"] = list(verified_timing_pending)
        if s["timing_pending"] or s["hard_lock"]:
            s["available_cash"] = None
            s["execution_status"] = "RECOVERY_REQUIRED"
            # Do not advertise a pending durability proof as a completed action.
            for o in s["orders"].values():
                o["recorded_state"] = o["state"]
                o["state"] = "TIMING_UNVERIFIED"
        return s

    def _daily_scope_order_read_cut(self, order_id):
        """Read the local Book and its committed-order evidence on one native cut.

        This is not an execution proof. No connection or authority is returned;
        the selector still validates its own independent Book/Scheduler fences.
        """
        with self._read_connection() as db:
            db.execute("BEGIN")
            state, timing_pending = self._load(db, include_snapshot_timing=True)
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            book = self._snapshot_projection(db, state, verified_timing_pending=timing_pending)
            order = book.get("orders", {}).get(order_id) if type(order_id) is str else None
            if (type(order) is not dict or type(order.get("terms")) is not dict
                    or type(order.get("accepted_at")) is not str):
                return _DailyScopeOrderLedgerCut(book)
            try:
                key, terms_json = self._daily_scope_order_admission(
                    db, state, order=order, order_id=order_id,
                )
            except _DailyScopeOrderAdmissionRefusal as exc:
                # Report this only after the selector's ordinary owner, Book,
                # Scheduler and typed-order checks. Snapshot errors above keep
                # their own original handling.
                return _DailyScopeOrderLedgerCut(book, refusal=(exc.code, exc.detail))
            return _DailyScopeOrderLedgerCut(book, admission_key=key, admission_terms_json=terms_json)

    def _daily_scope_order_admission(self, db, state, *, order, order_id):
        """Find the one original ACCEPT/REPLACE command that created this order."""
        expected_terms = canonical(order["terms"])
        cursor = None
        head_seq = None
        pages = 0
        matches: list[dict] = []
        seen: set[str] = set()

        while True:
            try:
                page = self._event_facts_from_verified_snapshot(db, state, cursor=cursor, limit=200)
            except (LedgerError, ValueError, OSError) as exc:
                raise _DailyScopeOrderAdmissionRefusal(
                    "DAILY_SCOPE_ORDER_AUDIT_UNAVAILABLE", str(exc),
                ) from exc
            pages += 1
            if pages > _DAILY_SCOPE_ORDER_MAX_EVENT_PAGES:
                raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_AUDIT_LIMIT_EXCEEDED")
            if (
                type(page) is not dict
                or type(page.get("rows")) is not list
                or type(page.get("head_seq")) is not int
                or type(page.get("has_more")) is not bool
                or type(page.get("cursor")) is not dict
            ):
                raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_AUDIT_INVALID", "page")
            if head_seq is None:
                head_seq = page["head_seq"]
            elif page["head_seq"] != head_seq:
                raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_EVIDENCE_CHANGED", "audit head")

            for row in page["rows"]:
                body = row.get("body") if type(row) is dict else None
                if type(body) is not dict or body.get("action") not in {"ACCEPT", "REPLACE"}:
                    continue
                details = body.get("details")
                command = details.get("command") if type(details) is dict else None
                if type(command) is not dict:
                    raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_AUDIT_INVALID", "command")
                key = command.get("key")
                request_body = command.get("body")
                result_body = command.get("result")
                if (
                    type(key) is not str
                    or not key
                    or type(request_body) is not str
                    or type(result_body) is not str
                ):
                    raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_AUDIT_INVALID", "command fields")
                try:
                    request = json.loads(request_body)
                    receipt = json.loads(result_body)
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_AUDIT_INVALID", "json") from exc
                if type(receipt) is not dict or receipt.get("order_id") != order_id:
                    continue
                if key in seen:
                    raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_AMBIGUOUS", key)
                seen.add(key)
                payload = request.get("payload") if type(request) is dict else None
                expected_version = (
                    request.get("expected_version") if type(request) is dict else None
                )
                if (
                    type(request) is not dict
                    or set(request) != {"payload", "expected_version"}
                    or type(payload) is not dict
                    or payload.get("action") != body.get("action")
                    or canonical(request) != request_body
                    or canonical(receipt) != result_body
                    or type(expected_version) is not int
                    or expected_version < 0
                    or payload.get("terms") != order.get("terms")
                    or canonical(payload.get("terms")) != expected_terms
                    or receipt.get("state") != "ACCEPTED"
                    or receipt.get("version") != expected_version + 1
                ):
                    raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_MISMATCH", key)
                matches.append({
                    "key": key,
                    "payload": payload,
                    "expected_version": expected_version,
                    "request_body": request_body,
                    "result_body": result_body,
                    "audit_receipt": receipt,
                })

            if not page["has_more"]:
                break
            if not page["rows"]:
                raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_AUDIT_INVALID", "empty page")
            cursor = page["cursor"]

        if not matches:
            raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_MISSING")
        if len(matches) != 1:
            raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_AMBIGUOUS")

        match = matches[0]
        try:
            exact = self._command_receipt_from_verified_snapshot(
                db, state, match["key"],
                payload=match["payload"],
                expected_version=match["expected_version"],
            )
        except LedgerError as exc:
            raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_UNAVAILABLE", str(exc)) from exc
        if (
            type(exact) is not dict
            or exact.get("status") != "COMMITTED"
            or exact.get("action") != match["payload"].get("action")
            or canonical(exact.get("request")) != match["request_body"]
            or exact.get("result", {}).get("order_id") != order_id
        ):
            raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_MISMATCH", match["key"])

        current_receipt = exact.get("result")
        audit_receipt = match["audit_receipt"]
        if type(current_receipt) is not dict or type(audit_receipt) is not dict:
            raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_MISMATCH", match["key"])
        if canonical(current_receipt) != match["result_body"]:
            expected_verified = dict(
                audit_receipt,
                timing_status="VERIFIED",
                durable_at_upper=order["accepted_at"],
            )
            if (
                audit_receipt.get("timing_status") != "PENDING_DURABILITY_CHECK"
                or current_receipt.get("timing_status") != "VERIFIED"
                or current_receipt.get("durable_at_upper") != order["accepted_at"]
                or canonical(current_receipt) != canonical(expected_verified)
            ):
                raise _DailyScopeOrderAdmissionRefusal(
                    "DAILY_SCOPE_ORDER_RECEIPT_MISMATCH", match["key"],
                )

        if (
            "risk_admission" in match["payload"]
            and match["payload"]["risk_admission"] != order.get("risk_admission")
        ):
            raise _DailyScopeOrderAdmissionRefusal("DAILY_SCOPE_ORDER_RECEIPT_MISMATCH", "risk admission")
        return match["key"], canonical(match["payload"]["terms"])

    def event_facts(self, *, cursor=None, limit=100, references=None, command_key=None, anchors=None):
        """Read audit facts in one verified snapshot, without observing durability."""
        with self._read_connection() as db:
            db.execute("BEGIN")
            state = self._load(db)
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            return self._event_facts_from_verified_snapshot(
                db, state, cursor=cursor, limit=limit, references=references,
                command_key=command_key, anchors=anchors,
            )

    @staticmethod
    def _event_facts_from_verified_snapshot(
        db, state, *, cursor=None, limit=100, references=None, command_key=None, anchors=None,
    ):
        from aq_next.persistence.event_facts import source_page

        if command_key is not None:
            if (cursor is not None or references is not None or anchors is not None or type(command_key) is not str
                    or not 1 <= len(command_key) <= 256 or any(ord(c) < 32 for c in command_key)):
                raise LedgerError("COMMAND_EVENT_INVALID")
            found = db.execute("SELECT seq,digest FROM audit WHERE json_extract(body,'$.details.command.key')=? "
                               "AND json_type(body,'$.details.command.body')='text' "
                               "AND json_type(body,'$.details.payload')='object'",
                               (command_key,)).fetchall()
            if len(found) != 1:
                raise LedgerError("COMMAND_EVENT_NOT_FOUND")
            references = [dict(seq=found[0][0], digest=found[0][1])]
        if anchors is not None:
            if (cursor is not None or type(anchors) not in {list, tuple} or not 1 <= len(anchors) <= 2
                    or any(type(anchor) is not dict or set(anchor) != {"version", "state_hash"}
                           or type(anchor["version"]) is not int or anchor["version"] < 0
                           or type(anchor["state_hash"]) is not str or len(anchor["state_hash"]) != 64
                           or any(c not in "0123456789abcdef" for c in anchor["state_hash"]) for anchor in anchors)):
                raise LedgerError("COMMAND_EVENT_INVALID")
            selected = list(references) if references is not None else []
            for anchor in anchors:
                row = db.execute("SELECT seq,digest FROM audit WHERE json_extract(body,'$.version')=? "
                                 "AND json_extract(body,'$.state_hash')=? ORDER BY seq LIMIT 1",
                                 (anchor["version"], anchor["state_hash"])).fetchone()
                if row is None:
                    raise LedgerError("COMMAND_ANCHOR_NOT_FOUND")
                if not any(ref.get("seq") == row[0] for ref in selected):
                    selected.append(dict(seq=row[0], digest=row[1]))
            references = selected
        page = source_page(db, "SELECT seq,digest,body FROM audit", cursor=cursor, limit=limit, references=references)
        head_seq = page.get("head_seq")
        head_digest = None
        if type(head_seq) is not int or head_seq < 0:
            raise LedgerError("SOURCE_FACTS_INVALID")
        if head_seq > 0:
            head_row = db.execute("SELECT digest FROM audit WHERE seq=?", (head_seq,)).fetchone()
            if (head_row is None or type(head_row[0]) is not str or len(head_row[0]) != 64
                    or any(character not in "0123456789abcdef" for character in head_row[0])):
                raise LedgerError("SOURCE_FACTS_INVALID")
            head_digest = head_row[0]

        def verified_origin(key, request_body, before_seq):
            if (type(key) is not str or not key or type(request_body) is not str
                    or type(before_seq) is not int or before_seq < 1):
                return None
            try:
                request_value = json.loads(request_body)
                if type(request_value) is not dict or canonical(request_value) != request_body:
                    return None
                rows = db.execute(
                    "SELECT seq,digest,body FROM audit "
                    "WHERE seq < ? AND json_extract(body,'$.details.command.key')=? "
                    "AND json_type(body,'$.details.command.body')='text' ORDER BY seq",
                    (before_seq, key),
                ).fetchall()
                candidates = []
                for candidate_seq, candidate_digest, candidate_raw in rows:
                    candidate_audit = json.loads(candidate_raw)
                    # Both a durability observation and an explicit abandon
                    # repeat the immutable command key/body with a new
                    # receipt; neither one is the originating command.
                    if candidate_audit.get("action") in {
                        "DURABILITY_OBSERVATION", "PENDING_DURABILITY_ABANDONED",
                    }:
                        continue
                    candidate_command = candidate_audit.get("details", {}).get("command")
                    if (type(candidate_command) is not dict
                            or candidate_command.get("key") != key
                            or candidate_command.get("body") != request_body
                            or type(candidate_seq) is not int
                            or type(candidate_digest) is not str
                            or re.fullmatch(r"[0-9a-f]{64}", candidate_digest) is None):
                        continue
                    candidate_request = json.loads(candidate_command["body"])
                    if type(candidate_request) is dict and canonical(candidate_request) == request_body:
                        candidates.append(dict(seq=candidate_seq, digest=candidate_digest))
                return candidates[0] if len(candidates) == 1 else None
            except (TypeError, ValueError, KeyError, json.JSONDecodeError):
                return None

        # A durability observation repeats the immutable command key/body
        # with the post-observation receipt. Add an owner-verified pointer
        # to the one original command row without changing either audit
        # record. The read shares this Ledger snapshot/transaction, and a
        # missing or ambiguous origin is deliberately represented as None.
        for fact in page["rows"]:
            if fact.get("body", {}).get("action") != "DURABILITY_OBSERVATION":
                continue
            command = fact.get("body", {}).get("details", {}).get("command")
            origin = (verified_origin(command.get("key"), command.get("body"), fact.get("seq"))
                      if type(command) is dict else None)
            fact["command_origin"] = origin
        # An explicit abandon rolls the command's economic effect back.
        # Mark every fact that carries this command so a reader never
        # projects an order or a recovery block for a rolled-back commit.
        abandoned_keys = set()
        for (raw,) in db.execute(
                "SELECT body FROM audit WHERE json_extract(body,'$.action')='PENDING_DURABILITY_ABANDONED'"):
            try:
                abandoned_command = json.loads(raw).get("details", {}).get("command")
            except (TypeError, ValueError, AttributeError):
                continue
            if type(abandoned_command) is dict and type(abandoned_command.get("key")) is str:
                abandoned_keys.add(abandoned_command["key"])
        if abandoned_keys:
            for fact in page["rows"]:
                marked_command = fact.get("body", {}).get("details", {}).get("command")
                if type(marked_command) is dict and marked_command.get("key") in abandoned_keys:
                    fact["command_abandoned"] = True
        orders = {}
        for row in page["rows"]:
            command = row["body"]["details"].get("command")
            if command is None:
                continue
            receipt = json.loads(command["result"])
            order_id = receipt.get("order_id")
            if order_id in state["orders"]:
                orders[order_id] = state["orders"][order_id]
        terminal_order_facts = {}
        for fact in page["rows"]:
            audit = fact.get("body", {})
            source_action = audit.get("action")
            command = audit.get("details", {}).get("command")
            if type(command) is not dict:
                continue
            try:
                request_body = command.get("body")
                request = json.loads(request_body)
                receipt = json.loads(command.get("result"))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            payload = request.get("payload") if type(request) is dict else None
            if type(payload) is not dict:
                continue
            action = payload.get("action")
            if source_action == "DURABILITY_OBSERVATION":
                origin = fact.get("command_origin")
            elif source_action == action:
                origin = dict(seq=fact.get("seq"), digest=fact.get("digest"))
            else:
                continue
            if (action not in {"CANCEL", "REPLACE"}
                    or receipt.get("timing_status") != "VERIFIED"):
                continue
            order_id = payload.get("order_id")
            expected_state = "CANCELLED" if action == "CANCEL" else "REPLACED"
            if (type(order_id) is not str or not order_id
                    or action == "CANCEL" and (receipt.get("state") != "CANCELLED"
                                                or receipt.get("order_id") != order_id)
                    or action == "REPLACE" and (receipt.get("state") != "ACCEPTED"
                                                 or receipt.get("order_id") == order_id
                                                 or receipt.get("order_id") not in state["orders"])):
                continue
            terminal_order = state["orders"].get(order_id)
            progress = terminal_order.get("fill_progress") if type(terminal_order) is dict else None
            if (type(terminal_order) is not dict or terminal_order.get("state") != expected_state
                    or type(terminal_order.get("terms")) is not dict
                    or type(progress) is not dict
                    or type(progress.get("filled_quantity")) is not int
                    or type(progress.get("remaining_quantity")) is not int
                    or type(progress.get("cancelled_quantity")) is not int
                    or progress.get("remaining_quantity") != 0
                    or type(progress.get("cumulative_fees")) is not str
                    or type(progress.get("cumulative_fee_lines")) is not dict):
                continue
            if (type(origin) is not dict or set(origin) != {"seq", "digest"}
                    or type(origin.get("seq")) is not int or origin["seq"] < 1
                    or type(origin.get("digest")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", origin["digest"]) is None):
                continue
            key = command.get("key")
            if (type(key) is not str or not key or type(request_body) is not str
                    or canonical(request) != request_body):
                continue
            # Only attach a terminal snapshot when the original terminal
            # command is unique for this order/action and its command
            # bytes match the audited request being projected.
            matches = []
            terminal_rows = db.execute(
                "SELECT seq,digest,body FROM audit WHERE json_extract(body,'$.action')=? "
                "AND json_type(body,'$.details.command.key')='text' ORDER BY seq",
                (action,),
            ).fetchall()
            for terminal_seq, terminal_digest, terminal_raw in terminal_rows:
                terminal_audit = json.loads(terminal_raw)
                terminal_command = terminal_audit.get("details", {}).get("command")
                terminal_payload = terminal_audit.get("details", {}).get("payload")
                if (terminal_seq == origin["seq"] and terminal_digest == origin["digest"]
                        and terminal_audit.get("action") == action
                        and type(terminal_command) is dict
                        and terminal_command.get("key") == key
                        and terminal_command.get("body") == request_body
                        and type(terminal_payload) is dict
                        and terminal_payload.get("order_id") == order_id):
                    matches.append((terminal_seq, terminal_digest))
            if len(matches) != 1:
                continue
            terminal_order_facts[fact["seq"]] = {
                "schema": "AQN-LEDGER-TERMINAL-ORDER-FACTS/1",
                "account_id": state["account_id"],
                "as_of": {"head_seq": head_seq, "head_digest": head_digest},
                "terminal_command": {
                    "seq": origin["seq"], "digest": origin["digest"],
                    "key": key,
                    "body_digest": hashlib.sha256(request_body.encode("utf-8")).hexdigest(),
                    "action": action,
                },
                "new_order_id": receipt.get("order_id") if action == "REPLACE" else None,
                "order": {
                    "order_id": order_id, "state": expected_state,
                    "terms": json.loads(canonical(terminal_order["terms"])),
                    "fill_progress": json.loads(canonical(progress)),
                },
            }
        return dict(page, head_digest=head_digest, account_id=state["account_id"], order_facts=orders,
                    terminal_order_facts=terminal_order_facts,
                    timing_pending="pending_commit" in state, hard_lock=state["hard_lock"])

    def _binding(self, s, terms):
        policy = self.policies.get(terms.policy_id)
        if (policy is None or s["policy_bindings"].get(terms.policy_id) != canonical(policy.manifest())
                or s["calendar_bindings"].get(terms.calendar_id) != list(self.calendars.get(terms.calendar_id, ()))):
            raise LedgerError("HISTORICAL_BINDING_MISMATCH")
        selected = selected_closeout_policy_capability(policy.manifest())
        if selected is None:
            if terms.selected_closeout_policy_id is not _SIMULATION_CLOSEOUT_SELECTION_ABSENT:
                raise LedgerError("SIMULATION_CLOSEOUT_SELECTION_BINDING_MISMATCH")
        elif (
            terms.selected_closeout_policy_id is _SIMULATION_CLOSEOUT_SELECTION_ABSENT
            or terms.selected_closeout_policy_id != selected["policy_id"]
        ):
            raise LedgerError("SIMULATION_CLOSEOUT_SELECTION_BINDING_MISMATCH")
        return policy

    def _read_clock(self, s, *, require_upper_history=False, clock=None):
        if clock is None and getattr(self, "local_commit_clock_only", False):
            clock = getattr(self.clock, "commit_reading", self.clock)
        reading = (clock or self.clock)()
        if reading.origin == "SYNTHETIC" and s["origin"] != "SYNTHETIC":
            raise LedgerError("SYNTHETIC_CLOCK_SCOPE")
        if "last_clock_lower" in s and "last_clock_upper" not in s:
            # This is a pre-upper-bound schema. A later sample cannot prove the
            # maximum upper bound observed by the old writer, so the marker is
            # permanent until an explicit, separately verified migration epoch.
            s["clock_upper_history_unknown"] = True
        if require_upper_history and s.get("clock_upper_history_unknown") is True:
            raise LedgerError("CLOCK_UPPER_HISTORY_UNKNOWN")
        if "last_clock_lower" in s and reading.lower < instant(s["last_clock_lower"]):
            raise LedgerError("CLOCK_REGRESSION")
        if "last_clock_upper" in s and reading.upper < instant(s["last_clock_upper"]):
            raise LedgerError("CLOCK_REGRESSION")
        s["last_clock_lower"] = reading.lower.isoformat()
        s["last_clock_upper"] = reading.upper.isoformat()
        return reading

    @staticmethod
    def _pending_invalid():
        raise LedgerError("PENDING_COMMIT_INVALID")

    def _observe_pending_durability(self, expected_key=None):
        """Finish one persisted durability observation from trusted state only.

        ``expected_key`` is used only by the command that just committed.  The
        public recovery entry point deliberately supplies no key, deadline or
        result: all authority comes from the integrity-checked ledger.
        """
        observed = False
        with self._transaction() as db:
            s = self._load(db)
            try:
                command_rows = {
                    key: (json.loads(body), json.loads(result))
                    for key, body, result in db.execute("SELECT key,body,result FROM commands")
                }
            except (TypeError, ValueError, json.JSONDecodeError):
                self._pending_invalid()
            if any(type(request) is not dict or type(result) is not dict
                   for request, result in command_rows.values()):
                self._pending_invalid()
            pending_results = [
                key for key, (_, result) in command_rows.items()
                if result.get("timing_status") == "PENDING_DURABILITY_CHECK"
            ]
            pending = s.get("pending_commit")
            if pending is None:
                if pending_results:
                    self._pending_invalid()
                if expected_key is None:
                    return None
                row = command_rows.get(expected_key)
                if row is None or row[1].get("timing_status") not in {"VERIFIED", "ABANDONED"}:
                    self._pending_invalid()
                return row[1]
            if (
                type(pending) is not dict
                or set(pending) != {"key", "before_state"}
                or not isinstance(pending["key"], str)
                or not pending["key"]
                or type(pending["before_state"]) is not dict
                or (expected_key is not None and pending["key"] != expected_key)
            ):
                self._pending_invalid()
            key = pending["key"]
            row = command_rows.get(key)
            if row is None:
                self._pending_invalid()
            request, result = row
            before_state = pending["before_state"]
            try:
                self._check(before_state)
                deadline = instant(result["must_commit_before"])
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                self._pending_invalid()
            stable_fields = (
                "account_id", "initial_cash", "new_enabled", "tail_enabled", "read_enabled",
                "origin", "policy_bindings", "calendar_bindings",
            )
            financially_stable_fields = ("cash", "lots", "realized_pnl")
            request_payload = request.get("payload")
            action = request_payload.get("action") if type(request_payload) is dict else None
            if (
                set(request) != {"payload", "expected_version"}
                or type(request["payload"]) is not dict
                or action not in {"ACCEPT", "CANCEL", "REPLACE", "CONFIRM", "CONFIRM_PHASE_V2"}
                or type(request["expected_version"]) is not int
                or type(before_state.get("version")) is not int
                or type(s.get("version")) is not int
                or request["expected_version"] != before_state["version"]
                or s["version"] != before_state["version"] + 1
                or result.get("version") != s["version"]
                or "pending_commit" in before_state
                or "pending_changes" in before_state
                or any(field not in before_state or s.get(field) != before_state[field] for field in stable_fields)
                or (
                    action in {"ACCEPT", "CANCEL", "REPLACE"}
                    and any(
                        field not in before_state or s.get(field) != before_state[field]
                        for field in financially_stable_fields
                    )
                )
            ):
                self._pending_invalid()
            if action in {"ACCEPT", "REPLACE"}:
                expected_order_id = "O-" + hashlib.sha256(key.encode()).hexdigest()[:24]
                if result.get("order_id") != expected_order_id or expected_order_id not in s["orders"]:
                    self._pending_invalid()
            elif result.get("order_id") != request_payload.get("order_id"):
                self._pending_invalid()
            if action in {"CONFIRM", "CONFIRM_PHASE_V2"}:
                confirmed = s.get("orders", {}).get(request_payload.get("order_id"))
                allowed_confirm_states = {"FILLED", "NO_FILL", "NO_EVENT"}
                if type(confirmed) is dict and type(confirmed.get("fill_progress")) is dict:
                    allowed_confirm_states |= {
                        "ACCEPTED", "PARTIALLY_FILLED", "EXPIRED_PARTIAL", "EXPIRED_UNFILLED",
                    }
                if (
                    type(confirmed) is not dict
                    or confirmed.get("state") not in allowed_confirm_states
                    or (
                        result.get("timing_status") != "UNVERIFIED"
                        and confirmed.get("state") != result.get("state")
                    )
                    or (
                        result.get("timing_status") == "UNVERIFIED"
                        and result.get("state") != "TIMING_UNCERTAIN"
                    )
                ):
                    self._pending_invalid()
            timing_status = result.get("timing_status")
            if timing_status == "UNVERIFIED":
                if pending_results or result.get("state") != "TIMING_UNCERTAIN" or not s.get("hard_lock"):
                    self._pending_invalid()
                return result
            if timing_status != "PENDING_DURABILITY_CHECK" or pending_results != [key]:
                self._pending_invalid()
            observation_context = None
            observer_context = getattr(self._pending_durability_observer_local, "current", None)
            if (expected_key is not None and type(observer_context) is dict
                    and observer_context.get("ledger") is self
                    and observer_context.get("thread_id") == threading.get_ident()
                    and observer_context.get("active") is True):
                projected_pending = self._snapshot_projection(db, s)
                raw_command = db.execute(
                    "SELECT body,result FROM commands WHERE key=?", (key,),
                ).fetchone()
                if (raw_command is None
                        or type(raw_command[0]) is not str
                        or type(raw_command[1]) is not str
                        or raw_command[0] != canonical(request)
                        or raw_command[1] != canonical(result)):
                    self._pending_invalid()
                accepted_receipt = (
                    key, request["expected_version"], s["version"],
                    hashlib.sha256(raw_command[0].encode("utf-8")).hexdigest(),
                    hashlib.sha256(raw_command[1].encode("utf-8")).hexdigest(),
                    (before_state["version"], self._pending_durability_anchor(before_state)),
                    (projected_pending["version"], self._pending_durability_anchor(projected_pending)),
                )
                if observer_context.get("accepted_pending_receipt") != accepted_receipt:
                    raise LedgerError("LEDGER_PENDING_DURABILITY_OBSERVER_MISMATCH")
                observation_context = {
                    "key": key,
                    "observer_nonce": observer_context.get("nonce"),
                    "request_digest": accepted_receipt[3],
                    "receipt_digest": accepted_receipt[4],
                    "pending_projection_json": canonical(projected_pending),
                }
            pending_terms = request_payload.get("terms") if action in {"ACCEPT", "REPLACE"} else None
            if action == "CANCEL":
                pending_order = before_state.get("orders", {}).get(request_payload.get("order_id"))
                pending_terms = pending_order.get("terms") if type(pending_order) is dict else None
            elif action in {"CONFIRM", "CONFIRM_PHASE_V2"}:
                pending_order = before_state.get("orders", {}).get(request_payload.get("order_id"))
                pending_terms = pending_order.get("terms") if type(pending_order) is dict else None
            require_upper_history = (
                type(pending_terms) is dict
                and pending_terms.get("timing_policy_id") in {
                    INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING,
                }
            )
            durable = self._read_clock(s, require_upper_history=require_upper_history)
            timely = durable.upper < deadline
            result["timing_status"] = "VERIFIED" if timely else "UNVERIFIED"
            result["durable_at_upper"] = durable.upper.isoformat()
            if not timely:
                result["state"] = "TIMING_UNCERTAIN"
                s["hard_lock"] = True
            else:
                s.pop("pending_commit")
                if action in {"ACCEPT", "REPLACE"} and result.get("state") == "ACCEPTED":
                    order_id = result.get("order_id")
                    order = s["orders"].get(order_id)
                    if order is None or order.get("accepted_at") is not None:
                        self._pending_invalid()
                    order["accepted_at"] = durable.upper.isoformat()
            command = dict(key=key, body=canonical(request), result=canonical(result))
            self._save(db, s, "DURABILITY_OBSERVATION", {"command": command})
            db.execute("UPDATE commands SET result=? WHERE key=?", (canonical(result), key))
            transaction_context = self._transaction_identity_context_state()
            if (timely and observation_context is not None
                    and transaction_context is not None
                    and transaction_context.get("connection") is db
                    and transaction_context.get("stage") == "transaction"):
                observation_context["verified_state_json"] = canonical(s)
                observation_context["verified_result_digest"] = hashlib.sha256(
                    canonical(result).encode("utf-8")
                ).hexdigest()
                transaction_context["pending_durability_observation"] = observation_context
            observed = True
        if observed:
            if expected_key is not None:
                self._publish_pending_durability_commit(
                    stage="VERIFIED", key=expected_key,
                    payload=request["payload"],
                    expected_version=request["expected_version"],
                    before_state=before_state, expected_state=s, result=result,
                )
            # This hook models a lost receipt after the observation transaction.
            # A retry sees the finalized state and never appends another event.
            self.fault("after_durability_observation")
        return result

    def recover_pending_durability(self):
        """Explicitly observe a crash-surviving pending commit with the trusted clock."""
        result = self._observe_pending_durability()
        if result is not None and result.get("timing_status") == "UNVERIFIED":
            raise LedgerError("COMMIT_TIME_UNCERTAIN")
        return result

    def abandon_pending_durability(self, key, reason):
        """Explicitly give up an unverified pending commit and release the lock.

        Recovery can never take this decision on its own: once the commit
        deadline has passed the write may or may not have survived, so an
        operator has to decide.  This rolls the economics back to the
        pre-command state, marks the command receipt as permanently
        abandoned, and clears the hard lock so unrelated work can proceed.
        Clock bounds and the version are audit history rather than
        economics, so they are deliberately left untouched.
        """
        if not isinstance(key, str) or not key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        if not isinstance(reason, str) or not reason:
            raise LedgerError("PENDING_DURABILITY_ABANDON_REASON_INVALID")
        with self._transaction() as db:
            s = self._load(db)
            if not s["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            if s.get("account_type") == "PAPER_CREDIT":
                raise LedgerError("CREDIT_TRADING_NOT_CONNECTED")
            pending = s.get("pending_commit")
            if type(pending) is not dict or pending.get("key") != key:
                raise LedgerError("PENDING_DURABILITY_ABSENT")
            row = db.execute(
                "SELECT body,result FROM commands WHERE key=?", (key,)
            ).fetchone()
            if row is None:
                self._pending_invalid()
            request, receipt = json.loads(row[0]), json.loads(row[1])
            if receipt.get("timing_status") != "UNVERIFIED" or s.get("hard_lock") is not True:
                raise LedgerError("PENDING_DURABILITY_NOT_UNVERIFIED")
            payload = request.get("payload") if type(request) is dict else None
            if type(payload) is not dict or payload.get("action") != "ACCEPT":
                # CANCEL/REPLACE carry cancellation evidence that cannot be
                # unwound here, and CONFIRM receipts have a closed key set.
                raise LedgerError("PENDING_DURABILITY_ABANDON_UNSUPPORTED")
            before_state = pending["before_state"]
            self._check(before_state)
            abandoned_at = receipt.get("durable_at_upper")
            if not isinstance(abandoned_at, str) or not abandoned_at:
                raise LedgerError("PENDING_DURABILITY_NOT_UNVERIFIED")
            s["cash"] = before_state["cash"]
            s["orders"] = json.loads(canonical(before_state["orders"]))
            s["lots"] = json.loads(canonical(before_state["lots"]))
            s["realized_pnl"] = before_state["realized_pnl"]
            s["hard_lock"] = False
            s.pop("pending_commit", None)
            abandoned = json.loads(canonical(receipt))
            abandoned.pop("must_commit_before", None)
            abandoned["state"] = "ABANDONED"
            abandoned["timing_status"] = "ABANDONED"
            abandoned["abandoned_at"] = abandoned_at
            abandoned["abandon_reason"] = reason
            serialized = canonical(abandoned)
            command = dict(key=key, body=canonical(request), result=serialized)
            self._save(db, s, "PENDING_DURABILITY_ABANDONED", {
                "command": command, "reason": reason, "abandoned_at": abandoned_at,
            })
            db.execute(
                "UPDATE commands SET result=? WHERE key=?", (serialized, key)
            )
            return abandoned
    def _command(
        self, key, payload, version, mutate, *, commit_context=None,
        precommit_guard=None, commit_guard=None, resume_mutation_guard=None,
    ):
        if not isinstance(key, str) or not key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        request = canonical(dict(payload=payload, expected_version=version))
        deadline = None
        commit_active = False

        @contextmanager
        def selected_commit_context(rollback=None):
            if not commit_active or commit_context is None:
                yield None
            else:
                selected = (
                    commit_context(rollback)
                    if callable(commit_context) and not hasattr(commit_context, "__enter__")
                    else commit_context
                )
                with selected as commit_clock:
                    yield commit_clock

        def guard(commit_clock=None):
            final_reading = self._read_clock(s, clock=commit_clock) if deadline else None
            if commit_active and payload["action"] == "resume" and resume_mutation_guard is not None:
                # Receipt replay has commit_active=False. Recheck only a new
                # RESUME after the original fault hook and before its commit.
                # This local authority check has no phase-clock return value.
                resume_mutation_guard()
            if commit_active and payload["action"] == "RECORD_ROUND_ATTRIBUTION":
                # Rebuild the source ACCEPT/receipt map inside this same
                # transaction before the new attribution becomes durable.
                self._load(db)
            if commit_active and payload["action"] in {"ACCEPT", "REPLACE"}:
                validator = getattr(self, "risk_admission_validator", None)
                bound = payload.get("risk_admission")
                if getattr(self, "require_current_risk_policy", False) and (bound is None or not callable(validator)):
                    raise LedgerError("RISK_CHECK_REQUIRED")
                if bound is not None and callable(validator):
                    # Recheck after fault/callback stages, before committing.
                    # The product's shared mutex excludes policy/lock writers;
                    # this fence also rejects a reentrant or stale capability.
                    validator(RoundQuotaAdmission.from_payload(bound), payload["terms"], payload["action"], reading=final_reading)
            if commit_active and precommit_guard is not None:
                reading = precommit_guard(s)
                if type(reading) is not ClockReading:
                    raise LedgerError("PHASE_EXECUTION_CLOCK_UNTRUSTED")
                self._save(
                    db,
                    s,
                    "PRECOMMIT_CLOCK_OBSERVATION",
                    {
                        "key": key,
                        "lower": reading.lower.isoformat(),
                        "upper": reading.upper.isoformat(),
                    },
                )
            if deadline:
                reading = final_reading
                if reading.upper >= instant(deadline):
                    raise LedgerError("FREEZE_REACHED")
                # The last lower bound read before the first commit must survive
                # with that commit.  Otherwise restart recovery could accept a
                # clock value that regressed behind this already-seen bound.
                self._save(
                    db,
                    s,
                    "PRECOMMIT_CLOCK_OBSERVATION",
                    {
                        "key": key,
                        "lower": reading.lower.isoformat(),
                        "upper": reading.upper.isoformat(),
                    },
                )
            if commit_active and commit_guard is not None:
                commit_guard(s)
                # Source revalidation is the last external capability in the
                # phase admission guard. Reentrant callbacks may change Risk
                # or advance time, so use a new original local reading here.
                # The actual AUTO Risk owner also fences its immutable Jobs
                # plan against this same reading, including exact expiry.
                if payload["action"] in {"ACCEPT", "REPLACE"}:
                    final_reading = self._read_clock(
                        s, clock=getattr(self.clock, "commit_reading", self.clock),
                    )
                    validator = getattr(self, "risk_admission_validator", None)
                    bound = payload.get("risk_admission")
                    if bound is None or not callable(validator):
                        raise LedgerError("RISK_CHECK_REQUIRED")
                    validator(
                        RoundQuotaAdmission.from_payload(bound), payload["terms"],
                        payload["action"], reading=final_reading,
                    )
                    if deadline and final_reading.upper >= instant(deadline):
                        raise LedgerError("FREEZE_REACHED")
                    self._save(db, s, "PRECOMMIT_CLOCK_OBSERVATION", {
                        "key": key, "lower": final_reading.lower.isoformat(),
                        "upper": final_reading.upper.isoformat(),
                    })
        with self._transaction(
            guard,
            commit_context=selected_commit_context if commit_context is not None else None,
        ) as db:
            s = self._load(db)
            if s.get("account_type") == "PAPER_CREDIT":
                raise LedgerError("CREDIT_TRADING_NOT_CONNECTED")
            if not s["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            prior = db.execute("SELECT body,result FROM commands WHERE key=?", (key,)).fetchone()
            if prior:
                if prior[0] != request:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                prior_result = json.loads(prior[1])
                if prior_result.get("timing_status") == "PENDING_DURABILITY_CHECK":
                    raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
                return prior_result
            if any(json.loads(raw).get("timing_status") == "PENDING_DURABILITY_CHECK"
                   for (raw,) in db.execute("SELECT result FROM commands")):
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            if type(version) is not int or s["version"] != version:
                raise LedgerError("VERSION_CONFLICT")
            if s["hard_lock"]:
                raise LedgerError("LEDGER_LOCKED")
            before_state = json.loads(canonical(s))
            commit_active = True
            result = mutate(s)
            s["version"] += 1
            result["version"] = s["version"]
            deadline = result.get("must_commit_before")
            if deadline:
                result["timing_status"] = "PENDING_DURABILITY_CHECK"
                s["pending_commit"] = {"key": key, "before_state": before_state}
            command = dict(key=key, body=request, result=canonical(result))
            self._save(db, s, payload["action"], {"payload": payload, "command": command})
            db.execute("INSERT INTO commands VALUES(?,?,?)", (key, request, canonical(result)))
            self.fault("after_command")
        if deadline:
            # A crash before this receipt leaves a visible pending proof and blocks
            # execution. Never infer timely persistence from a pre-commit timestamp.
            self.fault("after_commit")
            self._publish_pending_durability_commit(
                stage="PENDING", key=key, payload=payload,
                expected_version=version, before_state=before_state,
                expected_state=s, result=result,
            )
            result = self._observe_pending_durability(expected_key=key)
            if result["timing_status"] != "VERIFIED":
                raise LedgerError("COMMIT_TIME_UNCERTAIN")
        return result

    def control(self, key, expected_version, action, *, resume_mutation_guard=None):
        with self._read_connection() as db:
            db.execute("BEGIN")
            current = self._load(db)
        if current.get("account_type") == "PAPER_CREDIT":
            return self._credit_control(key, expected_version, action)

        def mutate(s):
            if action in {"pause", "stop"}:
                s["new_enabled"] = False
            elif action == "resume":
                s["new_enabled"] = True
            elif action == "revoke_tail":
                s["tail_enabled"] = False
            elif action == "restore_tail":
                s["tail_enabled"] = True
            else:
                raise LedgerError("INVALID_CONTROL")
            return {"action": action, "new_enabled": s["new_enabled"], "tail_enabled": s["tail_enabled"]}
        return self._command(key, {"action": action}, expected_version, mutate,
                             resume_mutation_guard=resume_mutation_guard)

    def _credit_control(self, key, expected_version, action):
        """Persist only monotonic permission reductions on an inert credit account."""
        if type(action) is not str or action not in {"pause", "stop", "revoke_tail"}:
            raise LedgerError("CREDIT_TRADING_NOT_CONNECTED")
        if type(key) is not str or not 1 <= len(key) <= 256:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        try:
            key.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED") from exc
        request = canonical({"payload": {"action": action}, "expected_version": expected_version})
        with self._transaction() as db:
            state = self._load(db)
            if state.get("account_type") != "PAPER_CREDIT":
                raise LedgerError("CREDIT_ACCOUNT_REQUIRED")
            prior = db.execute("SELECT body,result FROM commands WHERE key=?", (key,)).fetchone()
            if prior:
                if prior[0] != request:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            if type(expected_version) is not int or state["version"] != expected_version:
                raise LedgerError("VERSION_CONFLICT")
            if action == "revoke_tail":
                state["tail_enabled"] = False
            if "credit_short_state" in state:
                state["credit_short_state"]["new_risk_enabled"] = False
                if action in {"pause", "stop"}:
                    state["credit_short_state"]["paused"] = True
            state["new_enabled"] = False
            state["version"] += 1
            receipt = {
                "action": action, "new_enabled": False,
                "tail_enabled": state["tail_enabled"], "version": state["version"],
            }
            command = {"key": key, "body": request, "result": canonical(receipt)}
            self._save(db, state, "CREDIT_CONTROL", {"action": action, "command": command})
            db.execute("INSERT INTO commands VALUES(?,?,?)", (key, request, canonical(receipt)))
            self.fault("after_command")
        self.fault("after_commit")
        return receipt

    def _terms(self, terms, s, manifest):
        if terms.side not in {"BUY", "SELL"} or type(terms.quantity) is not int or terms.quantity <= 0:
            raise LedgerError("INVALID_ORDER")
        if not all((terms.instrument_id, terms.strategy_id, terms.calendar_id, terms.policy_id)):
            raise LedgerError("MISSING_BINDING")
        if terms.policy_id not in self.policies or terms.target_date not in self.calendars.get(terms.calendar_id, ()):
            raise LedgerError("POLICY_OR_CALENDAR_UNAVAILABLE")
        cutoff, decision = instant(terms.knowledge_cutoff), instant(terms.decision_at)
        capability = execution_timing_capability(manifest)
        daily = daily_open_capability(manifest)
        held_exit = None
        if manifest.get("implementation") == "paper-default-policy/11":
            from aq_next.execution.daily_held_exit import daily_held_exit_capability
            held_exit = daily_held_exit_capability(manifest)
            if terms.side != "SELL":
                raise LedgerError("DAILY_HELD_EXIT_SELL_ONLY")
            if terms.calendar_id != held_exit["calendar_id"]:
                raise LedgerError("DAILY_HELD_EXIT_CALENDAR_BINDING_MISMATCH")
            if canonical_instrument_identity(terms.instrument_id) not in held_exit["sell_instrument_ids"]:
                raise LedgerError("DAILY_HELD_EXIT_INSTRUMENT_NOT_BOUND")
        allocation_policy_id = event_allocation_policy_id(manifest)
        closeout = simulation_closeout_capability(manifest)
        partial = partial_fill_capability(manifest)
        phase_source = phase_continuous_source_capability(manifest)
        has_phase_order = (
            terms.phase_order_contract_id is not None or terms.phase_id is not None
        )
        phase_v2 = has_phase_order and terms.phase_id in PAPER_PHASE_V2_IDS
        if has_phase_order:
            if (
                terms.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
                or terms.phase_id not in PAPER_PHASE_V2_IDS
                or phase_source is None
                or terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
                or terms.phase_manifest_digest != phase_source["phase_manifest_digest"]
            ):
                raise LedgerError("PHASE_ORDER_TERMS_INVALID")
            phase_row = _phase_manifest_row(phase_source, terms.phase_id)
            expected_kind = "CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT"
            if phase_row.get("order_kind") != expected_kind:
                raise LedgerError("PHASE_ORDER_TERMS_INVALID")
        # /8 embeds the original /7 minute binding and must not be parsed by
        # the deliberately strict /7-only helper under its /8 discriminator.
        minute_source = (
            None if phase_source is not None else minute_bar_source_capability(manifest)
        )
        if phase_source is None:
            if terms.phase_evidence_contract_id is not None or terms.phase_manifest_digest is not None:
                raise LedgerError("PHASE_ORDER_TERMS_INVALID")
        elif (
            terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
            or terms.phase_manifest_digest != phase_source["phase_manifest_digest"]
        ):
            raise LedgerError("PHASE_ORDER_TERMS_INVALID")
        reading = self._read_clock(
            s, require_upper_history=capability["policy_id"] in {
                INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING,
            }
        )
        if not cutoff <= decision <= reading.lower:
            raise LedgerError("KNOWLEDGE_OR_FREEZE_VIOLATION")
        if capability["policy_id"] != terms.timing_policy_id:
            raise LedgerError("TIMING_POLICY_BINDING_MISMATCH")
        if allocation_policy_id != terms.event_allocation_policy_id:
            raise LedgerError("EVENT_ALLOCATION_POLICY_BINDING_MISMATCH")
        if closeout is None:
            if (
                terms.simulation_closeout_policy_id is not None
                or terms.reference_interval_seconds is not None
                or terms.settle_by is not None
            ):
                raise LedgerError("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
        elif daily is not None:
            if (terms.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
                    or terms.reference_interval_seconds is not None or terms.settle_by is not None):
                raise LedgerError("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
        else:
            if (
                terms.simulation_closeout_policy_id != closeout["policy_id"]
                or terms.reference_interval_seconds != closeout["reference_interval_seconds"]
            ):
                raise LedgerError("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
        if partial is None:
            if terms.fill_policy_id is not None or (
                closeout is not None
                and closeout["policy_id"] == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            ):
                raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
        elif terms.fill_policy_id != partial["policy_id"]:
            raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
        elif allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION:
            raise LedgerError("EVENT_ALLOCATION_POLICY_BINDING_MISMATCH")
        static_minute_source = phase_source or minute_source
        if daily is not None and not (
            set(daily["source_provider_contract_ids"]) & _current_daily_fact_adapter_contract_ids()
        ):
            raise LedgerError("PAPER_DAILY_FACT_ADAPTER_UNAVAILABLE")
        if static_minute_source is not None and not (
            set(static_minute_source["provider_contract_ids"])
            & _current_minute_bar_provider_contract_ids()
        ) and not phase_v2:
            raise LedgerError("PAPER_PARTIAL_SOURCE_NOT_READY")
        if daily is not None:
            from aq_next.execution.daily_open_policy import daily_order_window
            session_start, freeze = daily_order_window(
                trading_days=self.calendars[terms.calendar_id],
                knowledge_cutoff=terms.knowledge_cutoff, decision_at=terms.decision_at,
                target_date=terms.target_date,
            )
            if (terms.market_session_start != session_start.isoformat()
                    or terms.market_session_end != freeze.isoformat()
                    or terms.expires_at is None or instant(terms.expires_at) != freeze):
                raise LedgerError("DAILY_ORDER_WINDOW_INVALID")
        elif phase_v2 and terms.phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
            target = date.fromisoformat(terms.target_date)
            if terms.phase_id == "OPEN_AUCTION":
                expected_start = datetime.combine(target, time(9, 15), SHANGHAI)
                expected_freeze = datetime.combine(target, time(9, 25), SHANGHAI)
            else:
                expected_start = datetime.combine(target, time(14, 57), SHANGHAI)
                expected_freeze = datetime.combine(target, time(15, 0), SHANGHAI)
            if (
                terms.timing_policy_id != INTRADAY_MARKET_EVENT_TIMING
                or terms.market_session_start is None or terms.market_session_end is None
                or instant(terms.market_session_start) != expected_start
                or instant(terms.market_session_end) != expected_freeze
                or terms.expires_at is None or instant(terms.expires_at) != expected_freeze
            ):
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
            freeze = expected_freeze
        elif terms.phase_order_contract_id == PAPER_PHASE_ORDER_CONTRACT_ID and terms.phase_id == "FIXED_PRICE_MATCH":
            if terms.timing_policy_id != INTRADAY_MARKET_EVENT_TIMING or terms.expires_at is None:
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
            target = date.fromisoformat(terms.target_date)
            expected_freeze = datetime.combine(target, time(15, 30), SHANGHAI)
            windows = fixed_price_acceptance_windows(terms.instrument_id, terms.target_date)
            active = [
                (start, end) for start, end in windows
                if start <= reading.lower and reading.upper < end
            ]
            if len(active) != 1:
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
            session_start, session_end = active[0]
            if (
                terms.market_session_start != session_start.isoformat()
                or terms.market_session_end != session_end.isoformat()
                or instant(terms.expires_at) != expected_freeze
            ):
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
            freeze = expected_freeze
        elif terms.timing_policy_id == LEGACY_TARGET_DAY_TIMING:
            if terms.market_session_start is not None or terms.market_session_end is not None:
                raise LedgerError("TIMING_POLICY_BINDING_MISMATCH")
            freeze = datetime.combine(date.fromisoformat(terms.target_date), time(9, 15), SHANGHAI)
        elif terms.timing_policy_id == INTRADAY_MARKET_EVENT_TIMING:
            if terms.expires_at is None:
                raise LedgerError("INTRADAY_EXPIRY_REQUIRED")
            freeze = instant(terms.expires_at)
            session_start, session_end = intraday_session_bounds(capability, terms.target_date, reading)
            if (
                terms.market_session_start != session_start.isoformat()
                or terms.market_session_end != session_end.isoformat()
                or freeze.astimezone(SHANGHAI).date() != date.fromisoformat(terms.target_date)
                or freeze > session_end
            ):
                raise LedgerError("INTRADAY_WINDOW_INVALID")
        else:
            raise LedgerError("TIMING_POLICY_UNAVAILABLE")
        from aq_next.execution.daily_replay_time import is_daily_replay_dual_time
        dual_time = is_daily_replay_dual_time(terms.replay_clock_contract_id)
        if terms.replay_clock_contract_id is not None and not dual_time:
            raise LedgerError("REPLAY_CLOCK_CONTRACT_INVALID")
        if dual_time and (daily is None or type(terms.wall_valid_until) is not str):
            raise LedgerError("REPLAY_CLOCK_CONTRACT_INVALID")
        if dual_time:
            if decision >= freeze or instant(terms.wall_valid_until) <= reading.upper:
                raise LedgerError("KNOWLEDGE_OR_FREEZE_VIOLATION")
        else:
            if reading.upper >= freeze:
                raise LedgerError("KNOWLEDGE_OR_FREEZE_VIOLATION")
            if terms.expires_at is not None and reading.upper >= instant(terms.expires_at):
                raise LedgerError("STALE_RESEARCH_INTENT")
        if closeout is not None and daily is None:
            expected_settle = simulation_closeout_settle_by(manifest, freeze.isoformat())
            if terms.settle_by is None or instant(terms.settle_by) != expected_settle:
                raise LedgerError("SIMULATION_SETTLE_DEADLINE_INVALID")
            if phase_v2:
                phase_expected_settle = simulation_closeout_settle_by(manifest, freeze.isoformat())
                if terms.settle_by is None or instant(terms.settle_by) != phase_expected_settle:
                    raise LedgerError("SIMULATION_SETTLE_DEADLINE_INVALID")
            elif minute_source is not None or phase_source is not None:
                from aq_next.execution.ashare_market_rules import continuous_minute_bar_opportunity

                continuous_minute_bar_opportunity(
                    reading.upper, freeze, terms.target_date,
                )
            else:
                _require_reference_opportunity(
                    reading.upper, freeze, whole_bar=partial is not None
                )
        if money(terms.limit_price) <= 0:
            raise LedgerError("INVALID_PRICE")
        return freeze, reading, closeout

    def _accept(self, s, terms, order_id, risk_admission=None, *, phase_selection_v1=None):
        if not s["new_enabled"]:
            raise LedgerError("NEW_COMMITMENTS_STOPPED")
        policy = self._binding(s, terms)
        manifest = policy.manifest()
        freeze, reading, closeout = self._terms(terms, s, manifest)
        account = json.loads(canonical(s))
        account["_read_at"] = reading.upper.isoformat()
        resource = policy.resources(terms, account)
        required = money(resource.cash)
        if resource.shares != (terms.quantity if terms.side == "SELL" else 0):
            raise LedgerError("RESOURCE_BINDING_INVALID")
        if required > self._available(s):
            raise LedgerError("INSUFFICIENT_CASH")
        allocations = []
        if terms.side == "SELL":
            allocations = _sell_lot_allocations(s, terms)
        order = dict(order_id=order_id, terms=terms.persisted(), state="ACCEPTED",
                     staged_at=reading.upper.isoformat(), accepted_at=None, freeze_at=freeze.isoformat(),
                     clock_origin=reading.origin, reserved_cash=str(required),
                     resources_origin=resource.provenance, lot_allocations=allocations, result=None)
        if _phase_terms_enabled(terms):
            order["phase_accept_sequence"] = s["version"] + 1
        if terms.fill_policy_id is not None:
            progress = {
                "filled_quantity": 0,
                "remaining_quantity": terms.quantity,
                "cancelled_quantity": 0,
                "cumulative_gross": "0.00",
                "cumulative_fees": "0.00",
                "cumulative_fee_lines": {},
                "fills": [],
            }
            progress["phase_observations" if _phase_v2_order(terms) else "event_observations"] = []
            order["fill_progress"] = progress
        if risk_admission is None and getattr(self, "require_risk_admission", False):
            raise LedgerError("RISK_GATE_NOT_READY")
        if risk_admission is not None:
            try:
                if type(risk_admission) is not RoundQuotaAdmission:
                    raise LedgerError("RISK_ADMISSION_INVALID")
                admission = RoundQuotaAdmission.from_payload(risk_admission.persisted())
                if (admission.account_id != s["account_id"] or admission.ledger_version != s["version"]
                        or admission.trading_day != terms.target_date):
                    raise LedgerError("RISK_ADMISSION_BINDING_INVALID")
                if any((order_round_binding(o) or {}).get("round_key") == admission.round_key
                       and order_round_binding(o)["trading_day"] != admission.trading_day for o in s["orders"].values()):
                    raise LedgerError("RISK_ROUND_BINDING_INVALID")
                amount = Decimal(terms.limit_price) * terms.quantity if terms.side == "BUY" else Decimal(0)
                if not amount.is_finite() or amount < 0:
                    raise LedgerError("RISK_ADMISSION_INVALID")
                limits = RoundQuotaLedger._normalize_caps(dict(admission.caps))
                used = ledger_quota_usage(s, admission.round_key)
                codes = RoundQuotaLedger._preflight(terms.side, terms.quantity, amount, used, limits)
                if codes:
                    raise LedgerError(codes[0])
                order.update(risk_admission=admission.persisted(), quota_amount=str(amount))
            except RoundQuotaLedgerError as exc:
                raise LedgerError(exc.code) from exc
            except LedgerError:
                raise
            except (TypeError, ValueError, ArithmeticError) as exc:
                raise LedgerError("RISK_ADMISSION_INVALID") from exc
        if terms.timing_policy_id in {INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING}:
            order["execution_policy_digest"] = hashlib.sha256(canonical(manifest).encode()).hexdigest()
        if terms.fill_policy_id is not None:
            commitment = _partial_resource_commitment(
                terms, resource, order["execution_policy_digest"]
            )
            order["partial_resource_commitment"] = commitment
        if _phase_v2_order(terms):
            if type(phase_selection_v1) is not dict:
                raise LedgerError("PHASE_SELECTION_NOT_QUALIFIED")
            order["phase_selection_v1"] = json.loads(canonical(phase_selection_v1))
        elif phase_selection_v1 is not None:
            raise LedgerError("PHASE_SELECTION_TERMS_MISMATCH")
        s["orders"][order_id] = order
        from aq_next.execution.daily_replay_time import is_daily_replay_dual_time
        if is_daily_replay_dual_time(getattr(terms, "replay_clock_contract_id", None)):
            deadline = instant(terms.wall_valid_until)
        else:
            deadline = min(freeze, instant(terms.expires_at)) if terms.expires_at else freeze
        if (closeout is not None and not _phase_v2_order(terms)
                and terms.timing_policy_id != DAILY_NEXT_OPEN_TIMING):
            # Durable acceptance must still leave a strictly later whole-minute
            # reference before freeze.  The durability observer uses this
            # tighter boundary and only then writes accepted_at.
            phase_source = phase_continuous_source_capability(manifest)
            minute_source = (
                phase_source if phase_source is not None
                else minute_bar_source_capability(manifest)
            )
            if minute_source is not None:
                from aq_next.execution.ashare_market_rules import continuous_minute_bar_opportunity

                closeout_deadline = continuous_minute_bar_opportunity(
                    reading.upper, freeze, terms.target_date,
                ).last_start
            else:
                closeout_deadline = (
                    _last_strict_partial_bar_start_before(freeze)
                    if terms.fill_policy_id is not None
                    else _last_strict_reference_before(freeze)
                )
            deadline = min(deadline, closeout_deadline)
        receipt = {"order_id": order_id, "state": "ACCEPTED", "must_commit_before": deadline.isoformat()}
        if terms.fill_policy_id is not None:
            receipt["partial_resource_commitment"] = json.loads(canonical(order["partial_resource_commitment"]))
        if _phase_v2_order(terms):
            receipt["phase_selection_v1"] = json.loads(canonical(order["phase_selection_v1"]))
        return receipt

    def _phase_selection_guard(
        self, key, expected_version, terms, risk_admission, phase_selection,
        *, action="ACCEPT", replaced_order_id=None, cancellation_resolution=None,
    ):
        """Use one original `/11` admission validator for ACCEPT and REPLACE.

        Source context is prepared before Risk. Only the resulting exact owner
        capability is read here and revalidated inside the original Ledger CAS.
        """
        if phase_selection is None or risk_admission is None:
            raise LedgerError("PHASE_SELECTION_NOT_QUALIFIED")
        request, projection = _phase_selection_receipt_projection(phase_selection)
        order_id = "O-" + hashlib.sha256(key.encode()).hexdigest()[:24]
        resolution = phase_selection
        payload = {"risk_admission": risk_admission.persisted()}

        def current_risk_binding(state):
            validator = getattr(self, "risk_admission_validator", None)
            owner = getattr(validator, "__self__", None)
            reader = getattr(owner, "phase_selection_binding", None)
            if not callable(reader):
                raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY")
            admission = RoundQuotaAdmission.from_payload(payload["risk_admission"])
            try:
                binding = reader(
                    admission,
                    terms=terms.persisted(),
                    action=action,
                    command_key=key,
                    account_id=state.get("account_id"),
                    order_id=order_id,
                    expected_ledger_version=expected_version,
                    **({"replaced_order_id": replaced_order_id,
                        "cancellation_resolution": cancellation_resolution}
                       if action == "REPLACE" else {}),
                )
            except LedgerError:
                raise
            except Exception as exc:
                raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY") from exc
            if (
                type(binding) is not dict
                or set(binding) != {"action_kind", "acceptance_binding_digest"}
                or binding.get("action_kind") not in {"MANUAL", "AUTOMATIC"}
                or type(binding.get("acceptance_binding_digest")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", binding["acceptance_binding_digest"]) is None
            ):
                raise LedgerError("PHASE_SELECTION_RISK_BINDING_INVALID")
            return binding

        def validate_selection(state, *, final):
            from aq_next.data.paper_phase_evidence import (
                PHASE_ORDER_SELECTION_CONTRACT_ID,
                PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
                PhaseEvidenceError,
                PhaseEvidenceProviderRegistry,
                PhaseOrderSelectionRequest,
                QualifiedPhaseOrderSelectionCapability,
            )

            capability = getattr(resolution, "capability", None)
            registry = getattr(capability, "_registry", None)
            if (
                type(registry) is not PhaseEvidenceProviderRegistry
                or type(capability) is not QualifiedPhaseOrderSelectionCapability
            ):
                raise LedgerError("PHASE_SELECTION_RESOLUTION_NOT_ISSUED")
            try:
                exact_request = registry.request_for_resolution(resolution)
            except PhaseEvidenceError as exc:
                code = getattr(exc, "code", None)
                raise LedgerError(code if type(code) is str else "PHASE_SELECTION_RESOLUTION_NOT_ISSUED") from exc
            if type(exact_request) is not PhaseOrderSelectionRequest or exact_request is not request:
                raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
            policy = self._binding(state, terms)
            manifest = policy.manifest()
            policy_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
            phase_source = phase_continuous_source_capability(manifest)
            if phase_source is None:
                raise LedgerError("PHASE_MANIFEST_INVALID")
            admission_binding = current_risk_binding(state)
            expected_fields = {
                "schema_id": PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
                "selection_contract_id": PHASE_ORDER_SELECTION_CONTRACT_ID,
                "action_kind": admission_binding["action_kind"],
                "account_id": state.get("account_id"),
                "order_id": order_id,
                "expected_ledger_version": expected_version,
                "instrument_id": canonical_instrument_identity(terms.instrument_id),
                "target_date": terms.target_date,
                "order_kind": "CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
                "side": terms.side,
                "position_effect": "INCREASE" if terms.side == "BUY" else "REDUCE",
                "quantity": terms.quantity,
                "remaining_sellable": _remaining_sellable_for_phase_selection(
                    state, terms, exclude_order_id=(
                        order_id if final else replaced_order_id
                    ),
                ),
                "limit_price": terms.limit_price,
                "candidate_phase_id": terms.phase_id,
                "policy_digest": policy_digest,
                "phase_manifest_digest": phase_source["phase_manifest_digest"],
                "acceptance_binding_digest": admission_binding["acceptance_binding_digest"],
            }
            if exact_request.as_dict() != expected_fields:
                raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
            if final:
                if (
                    state.get("origin") != "PAPER_DEFAULT"
                    or state.get("account_type") == "PAPER_CREDIT"
                    or state.get("version") != expected_version + 1
                ):
                    raise LedgerError("PHASE_SELECTION_ACCOUNT_SCOPE_INVALID")
                order = state.get("orders", {}).get(order_id)
                if (
                    type(order) is not dict
                    or canonical(order.get("terms")) != canonical(terms.persisted())
                    or order.get("phase_selection_v1") != projection
                    or order.get("accepted_at") is not None
                ):
                    raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
                try:
                    registry.revalidate_phase_order_selection(
                        capability, exact_request, resolution.context.context_digest,
                    )
                except PhaseEvidenceError as exc:
                    code = getattr(exc, "code", None)
                    raise LedgerError(code if type(code) is str else "PHASE_SELECTION_CAPABILITY_REVOKED") from exc
                if current_risk_binding(state) != admission_binding:
                    raise LedgerError("PHASE_SELECTION_RISK_BINDING_CHANGED")
                return admission_binding
            return admission_binding

        return projection, validate_selection

    def accept(
        self, key, expected_version, terms: OrderTerms, *, commit_context=None,
        risk_admission=None, phase_selection=None,
    ):
        payload = {"action": "ACCEPT", "terms": terms.persisted()}
        if risk_admission is not None:
            payload["risk_admission"] = risk_admission.persisted()
        if not _phase_v2_order(terms):
            if phase_selection is not None:
                raise LedgerError("PHASE_SELECTION_TERMS_MISMATCH")
            return self._command(
                key, payload, expected_version,
                lambda s: self._accept(
                    s, terms, "O-" + hashlib.sha256(key.encode()).hexdigest()[:24],
                    risk_admission,
                ),
                commit_context=commit_context,
            )

        if type(key) is not str or not key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        if type(expected_version) is not int or type(terms) is not OrderTerms:
            raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
        # The original command receipt is authoritative before inspecting a
        # present-day source capability, context or clock.
        prior = self.command_receipt(key)
        if prior["status"] != "ABSENT":
            prior_request = prior.get("request")
            prior_payload = prior_request.get("payload") if type(prior_request) is dict else None
            if (
                type(prior_payload) is not dict
                or prior_payload.get("action") != "ACCEPT"
                or canonical(prior_payload.get("terms")) != canonical(terms.persisted())
                or prior_request.get("expected_version") != expected_version
                or canonical(prior_payload.get("risk_admission")) != canonical(payload.get("risk_admission"))
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            if prior["status"] in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            if type(prior.get("result", {}).get("phase_selection_v1")) is not dict:
                raise LedgerError("PHASE_SELECTION_RECEIPT_INVALID")
            return prior["result"]

        projection, validate_selection = self._phase_selection_guard(
            key, expected_version, terms, risk_admission, phase_selection,
        )
        order_id = "O-" + hashlib.sha256(key.encode()).hexdigest()[:24]

        # A cheap preflight catches stale/mismatched Risk state before opening
        # the acceptance transaction. The same check and source revalidation
        # run again under the final Ledger CAS.
        validate_selection(self.snapshot(), final=False)

        def mutate(state):
            receipt = self._accept(
                state, terms, order_id, risk_admission,
                phase_selection_v1=projection,
            )
            return receipt

        def final_guard(state):
            validate_selection(state, final=True)

        return self._command(
            key, payload, expected_version, mutate,
            commit_context=commit_context,
            commit_guard=final_guard,
        )

    def bind_execution_policy(self, key, expected_version, *, policy, calendar_id, calendar_days):
        """Bind a versioned execution policy/calendar onto a PAPER_DEFAULT account.

        Never rewrites origin, cash, lots, or orders. Idempotent when the same
        policy manifest and calendar days are already bound.
        """
        policy_id = getattr(policy, "policy_id", None)
        if not policy_id or policy_id not in self.policies or self.policies[policy_id] is not policy:
            raise LedgerError("POLICY_NOT_REGISTERED")
        if type(calendar_id) is not str or not calendar_id:
            raise LedgerError("CALENDAR_NOT_REGISTERED")
        if calendar_id not in self.calendars or tuple(self.calendars[calendar_id]) != tuple(calendar_days):
            raise LedgerError("CALENDAR_NOT_REGISTERED")
        manifest = canonical(policy.manifest())
        days = list(calendar_days)
        current = self.snapshot()
        if (
            current["policy_bindings"].get(policy_id) == manifest
            and current["calendar_bindings"].get(calendar_id) == days
        ):
            return {
                "status": "BOUND",
                "policy_id": policy_id,
                "calendar_id": calendar_id,
                "version": current["version"],
            }

        def mutate(s):
            if s["origin"] != "PAPER_DEFAULT":
                raise LedgerError("PAPER_DEFAULT_BIND_SCOPE")
            if not s["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            existing_policy = s["policy_bindings"].get(policy_id)
            existing_calendar = s["calendar_bindings"].get(calendar_id)
            if existing_policy is not None and existing_policy != manifest:
                raise LedgerError("POLICY_ALREADY_BOUND_DIFFERENT")
            if existing_calendar is not None and existing_calendar != days:
                raise LedgerError("CALENDAR_ALREADY_BOUND_DIFFERENT")
            if existing_policy is None:
                s["policy_bindings"] = {**s["policy_bindings"], policy_id: manifest}
            if existing_calendar is None:
                s["calendar_bindings"] = {**s["calendar_bindings"], calendar_id: days}
            return {
                "status": "BOUND",
                "policy_id": policy_id,
                "calendar_id": calendar_id,
            }

        return self._command(
            key,
            {
                "action": "BIND_EXECUTION_POLICY",
                "policy_id": policy_id,
                "calendar_id": calendar_id,
                "policy_digest": hashlib.sha256(manifest.encode()).hexdigest(),
                "calendar_days": days,
            },
            expected_version,
            mutate,
        )

    def bind_credit_execution_policy(self, key, expected_version, *, policy, calendar_id, calendar_days):
        """Bind one registered Paper execution policy/calendar to an inert credit account.

        This is only an immutable configuration binding. It does not enable
        credit order submission, acceptance, confirmation, or debt accounting.
        The single binding is captured as a command and replayed from genesis.
        """
        if type(key) is not str or not 1 <= len(key) <= 256:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        try:
            key.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED") from exc

        from aq_next.execution.paper_default_policy import (
            PaperDefaultPolicy, paper_default_policy_from_manifest,
        )

        policy_id = getattr(policy, "policy_id", None)
        if (type(policy_id) is not str or not policy_id
                or type(policy) is not PaperDefaultPolicy
                or self.policies.get(policy_id) is not policy):
            raise LedgerError("POLICY_NOT_REGISTERED")
        try:
            manifest = policy.manifest()
            if type(manifest) is not dict:
                raise TypeError("manifest must be an object")
            manifest_raw = canonical(manifest)
            manifest_snapshot = json.loads(manifest_raw)
            parsed_policy = paper_default_policy_from_manifest(manifest_snapshot)
            if parsed_policy.policy_id != policy_id:
                raise ValueError("manifest identity mismatch")
            policy_digest = hashlib.sha256(manifest_raw.encode("utf-8")).hexdigest()
        except (AttributeError, TypeError, ValueError, RecursionError) as exc:
            raise LedgerError("CREDIT_EXECUTION_POLICY_INVALID") from exc
        except UnicodeError as exc:
            raise LedgerError("CREDIT_EXECUTION_POLICY_INVALID") from exc
        if (manifest_snapshot.get("policy_id") != policy_id
                or manifest_snapshot.get("origin") != "PAPER_DEFAULT"):
            raise LedgerError("CREDIT_EXECUTION_POLICY_INVALID")
        if (type(calendar_id) is not str or not calendar_id
                or calendar_id not in self.calendars
                or type(calendar_days) is not tuple
                or tuple(self.calendars[calendar_id]) != calendar_days
                or not calendar_days
                or tuple(sorted(set(calendar_days))) != calendar_days):
            raise LedgerError("CALENDAR_NOT_REGISTERED")
        try:
            if any(type(day) is not str or date.fromisoformat(day).isoformat() != day
                   for day in calendar_days):
                raise ValueError("calendar day must be canonical ISO date")
        except ValueError as exc:
            raise LedgerError("CALENDAR_NOT_REGISTERED") from exc
        days = list(calendar_days)
        calendar_digest = hashlib.sha256(canonical(days).encode()).hexdigest()

        with self._transaction() as db:
            state = self._load(db)
            if state.get("account_type") != "PAPER_CREDIT":
                raise LedgerError("CREDIT_ACCOUNT_REQUIRED")
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            credit_policy_digest = state["policy_binding"]["policy_digest"]
            payload = {
                "action": "CREDIT_EXECUTION_BIND",
                "policy_id": policy_id,
                "policy_manifest": manifest_snapshot,
                "policy_digest": policy_digest,
                "calendar_id": calendar_id,
                "calendar_days": days,
                "calendar_digest": calendar_digest,
                "credit_policy_digest": credit_policy_digest,
            }
            request = canonical({"payload": payload, "expected_version": expected_version})
            prior = db.execute(
                "SELECT body,result FROM commands WHERE key=?", (key,)
            ).fetchone()
            if prior:
                if prior[0] != request:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            if type(expected_version) is not int or state["version"] != expected_version:
                raise LedgerError("VERSION_CONFLICT")
            if any(json.loads(raw).get("timing_status") == "PENDING_DURABILITY_CHECK"
                   for (raw,) in db.execute("SELECT result FROM commands")):
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            if state["policy_bindings"] or state["calendar_bindings"]:
                existing_manifest = state["policy_bindings"].get(policy_id)
                existing_days = state["calendar_bindings"].get(calendar_id)
                if existing_manifest == manifest_raw and existing_days == days:
                    return {
                        "status": "BOUND", "policy_id": policy_id,
                        "policy_digest": policy_digest, "calendar_id": calendar_id,
                        "calendar_digest": calendar_digest,
                        "credit_policy_digest": credit_policy_digest,
                        "version": state["version"],
                    }
                raise LedgerError("CREDIT_EXECUTION_ALREADY_BOUND")

            state["policy_bindings"] = {policy_id: manifest_raw}
            state["calendar_bindings"] = {calendar_id: days}
            state["version"] += 1
            receipt = {
                "status": "BOUND", "policy_id": policy_id,
                "policy_digest": policy_digest, "calendar_id": calendar_id,
                "calendar_digest": calendar_digest,
                "credit_policy_digest": credit_policy_digest,
                "version": state["version"],
            }
            command = {"key": key, "body": request, "result": canonical(receipt)}
            self._save(db, state, "CREDIT_EXECUTION_BIND", {
                "policy_id": policy_id, "policy_digest": policy_digest,
                "calendar_id": calendar_id, "calendar_digest": calendar_digest,
                "credit_policy_digest": credit_policy_digest, "command": command,
            })
            db.execute(
                "INSERT INTO commands VALUES(?,?,?)", (key, request, canonical(receipt))
            )
            self.fault("after_command")
        self.fault("after_commit")
        return receipt

    def apply_credit_short_command(self, key, expected_version, command):
        """Atomically persist one reviewed credit reducer command.

        This is a storage-kernel entry point only.  The product runtime, HTTP
        API, UI, and generic order methods remain disconnected from credit
        trading and continue to report ``CREDIT_TRADING_NOT_CONNECTED``.
        Command observation times are replayable caller inputs; this method
        does not promote the default untrusted host wall clock into evidence.
        """
        if type(key) is not str or not 1 <= len(key) <= 256:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        try:
            key.encode("utf-8")
            if type(command) is not dict:
                raise TypeError("command must be an object")
            command_snapshot = json.loads(canonical(command))
        except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
            raise LedgerError("CREDIT_SHORT_COMMAND_INVALID") from exc
        if command_snapshot.get("command_key") != key:
            raise LedgerError("CREDIT_SHORT_COMMAND_KEY_MISMATCH")
        payload = {"action": "CREDIT_SHORT_COMMAND", "command": command_snapshot}
        request = canonical({"payload": payload, "expected_version": expected_version})

        with self._transaction() as db:
            state = self._load(db)
            if state.get("account_type") != "PAPER_CREDIT":
                raise LedgerError("CREDIT_ACCOUNT_REQUIRED")
            if not state["read_enabled"]:
                raise LedgerError("READ_REVOKED")
            prior = db.execute(
                "SELECT body,result FROM commands WHERE key=?", (key,)
            ).fetchone()
            if prior:
                if prior[0] != request:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            if type(expected_version) is not int or state["version"] != expected_version:
                raise LedgerError("VERSION_CONFLICT")
            if state["hard_lock"]:
                raise LedgerError("LEDGER_LOCKED")
            if any(json.loads(raw).get("timing_status") == "PENDING_DURABILITY_CHECK"
                   for (raw,) in db.execute("SELECT result FROM commands")):
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            binding = self._credit_execution_binding_from_state(state)

            try:
                from aq_next.execution.credit_reducer import (
                    CreditReducerError, initial_credit_short_state,
                    reduce_credit_short,
                )

                reducer_state = state.get("credit_short_state")
                if reducer_state is None:
                    controls = any(
                        json.loads(body).get("action") == "CREDIT_CONTROL"
                        for (body,) in db.execute("SELECT body FROM audit ORDER BY seq")
                    )
                    if controls:
                        raise CreditReducerError("CREDIT_REDUCER_NEW_RISK_DISABLED")
                    reducer_state = initial_credit_short_state(
                        binding, initial_cash=state["initial_cash"],
                        new_risk_enabled=True,
                    )
                self._check_credit_short_tail_permission(state, command_snapshot)
                reducer_state, credit_receipt = reduce_credit_short(
                    reducer_state, command_snapshot, binding,
                )
            except CreditReducerError as exc:
                raise LedgerError(exc.code) from exc

            state["credit_short_state"] = reducer_state
            state["version"] += 1
            receipt = {
                "status": "APPLIED",
                "ledger_version": state["version"],
                "credit_receipt": credit_receipt,
                "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
                "host_clock_status": "HOST_CLOCK_UNAUTHENTICATED",
            }
            stored_command = {
                "key": key, "body": request, "result": canonical(receipt),
            }
            self._save(
                db, state, "CREDIT_SHORT_COMMAND", {"command": stored_command},
            )
            db.execute(
                "INSERT INTO commands VALUES(?,?,?)",
                (key, request, canonical(receipt)),
            )
            self.fault("after_command")
        self.fault("after_commit")
        return receipt

    def cancel(
        self, key, expected_version, order_id, *,
        cancellation_owner=None, cancellation_resolution=None,
        market_cursor=None,
    ):
        # A committed cancellation is an original Ledger fact. Replaying it
        # must not require today's source/model grants or a new clock window.
        # Bind every caller-controlled part of the request before returning it.
        prior = self.command_receipt(key)
        if prior.get("status") != "ABSENT":
            request = prior.get("request")
            payload = request.get("payload") if type(request) is dict else None
            if (
                type(payload) is not dict
                or set(payload) not in (
                    {"action", "order_id"},
                    {"action", "order_id", "paper_order_cancellation_v1"},
                )
                or payload.get("action") != "CANCEL"
                or payload.get("order_id") != order_id
                or request.get("expected_version") != expected_version
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            if prior.get("status") != "COMMITTED":
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            result = prior.get("result")
            projection = payload.get("paper_order_cancellation_v1")
            if (
                type(result) is not dict
                or result.get("state") != "CANCELLED"
                or result.get("order_id") != order_id
                or result.get("paper_order_cancellation_v1") != projection
                or (projection is not None
                    and result.get("cancellation_semantics") != "LOCAL_PAPER_ONLY")
            ):
                raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
            if cancellation_resolution is not None:
                from aq_next.execution.paper_order_cancellation import PaperOrderCancellationOwner
                if PaperOrderCancellationOwner.receipt_projection(cancellation_resolution) != projection:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
            return result
        snapshot = self.snapshot()
        snapshot_order = snapshot.get("orders", {}).get(order_id)
        snapshot_terms = None
        if type(snapshot_order) is dict and type(snapshot_order.get("terms")) is dict:
            try:
                snapshot_terms = OrderTerms(**snapshot_order["terms"])
            except (TypeError, ValueError):
                raise LedgerError("ORDER_TERMS_INVALID") from None
        phase_cancel = snapshot_terms is not None and _phase_v2_order(snapshot_terms)
        projection = None
        if phase_cancel:
            from aq_next.execution.paper_order_cancellation import (
                PAPER_ORDER_CANCELLATION_RECEIPT_SCHEMA_ID,
                PaperOrderCancellationOwner,
                PaperOrderCancellationResolution,
                QualifiedPaperOrderCancellationCapability,
            )

            if (
                type(cancellation_owner) is not PaperOrderCancellationOwner
                or type(cancellation_resolution) is not PaperOrderCancellationResolution
                or cancellation_resolution.status != "QUALIFIED"
                or type(cancellation_resolution.capability) is not QualifiedPaperOrderCancellationCapability
                or cancellation_resolution.context_digest is None
            ):
                raise LedgerError("PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED")
            projection = PaperOrderCancellationOwner.receipt_projection(cancellation_resolution)
            if projection.get("schema_id") != PAPER_ORDER_CANCELLATION_RECEIPT_SCHEMA_ID:
                raise LedgerError("PAPER_ORDER_CANCELLATION_RECEIPT_INVALID")
        elif cancellation_owner is not None or cancellation_resolution is not None:
            raise LedgerError("PAPER_ORDER_CANCELLATION_TERMS_MISMATCH")

        cancellation_before_state = None

        def mutate(s):
            nonlocal cancellation_before_state
            if not s["tail_enabled"]:
                raise LedgerError("TAIL_REVOKED")
            o = s["orders"].get(order_id)
            if not o or o["state"] in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            old_terms = OrderTerms(**o["terms"])
            if _phase_v2_order(old_terms):
                if not phase_cancel or projection is None:
                    raise LedgerError("PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED")
                capability = cancellation_resolution.capability
                request = getattr(capability, "_request", None)
                if (
                    getattr(request, "order_id", None) != order_id
                    or getattr(request, "expected_ledger_version", None) != expected_version
                    or getattr(request, "action_kind", None) != "CANCEL"
                    or getattr(request, "terms_digest", None)
                        != hashlib.sha256(canonical(old_terms.persisted()).encode("utf-8")).hexdigest()
                    or projection != {
                        "schema_id": PAPER_ORDER_CANCELLATION_RECEIPT_SCHEMA_ID,
                        "request_digest": getattr(capability, "request_digest", None),
                        "context_digest": getattr(capability, "context_digest", None),
                    }
                ):
                    raise LedgerError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
                cancellation_before_state = json.loads(canonical(s))
            else:
                if phase_cancel:
                    raise LedgerError("PAPER_ORDER_CANCELLATION_TERMS_MISMATCH")
                from aq_next.execution.daily_replay_time import is_daily_replay_dual_time
                if is_daily_replay_dual_time(old_terms.replay_clock_contract_id):
                    if market_cursor is None:
                        raise LedgerError("DAILY_REPLAY_MARKET_CURSOR_REQUIRED")
                    try:
                        cursor = instant(market_cursor)
                    except (TypeError, ValueError, LedgerError) as exc:
                        raise LedgerError("DAILY_REPLAY_MARKET_CURSOR_INVALID") from exc
                    if cursor >= instant(o["freeze_at"]):
                        raise LedgerError("FREEZE_REACHED")
                    if type(old_terms.wall_valid_until) is not str:
                        raise LedgerError("REPLAY_CLOCK_CONTRACT_INVALID")
                    o["_replay_cancel_deadline"] = old_terms.wall_valid_until
                elif self._read_clock(
                    s, require_upper_history=old_terms.timing_policy_id in {
                        INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING,
                    }
                ).upper >= instant(o["freeze_at"]):
                    raise LedgerError("FREEZE_REACHED")
            _cancel_partial_remainder(o)
            o["state"], o["reserved_cash"] = "CANCELLED", "0.00"
            result = {
                "order_id": order_id,
                "state": "CANCELLED",
                "must_commit_before": o.pop("_replay_cancel_deadline", o["freeze_at"]),
            }
            if projection is not None:
                result["must_commit_before"] = min(
                    instant(o["freeze_at"]), cancellation_resolution.capability._cancel_before,
                ).isoformat()
                result["paper_order_cancellation_v1"] = json.loads(canonical(projection))
                result["cancellation_semantics"] = "LOCAL_PAPER_ONLY"
            return result

        def final_guard(s):
            if projection is None:
                return
            if type(cancellation_before_state) is not dict:
                raise LedgerError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
            before = cancellation_before_state.get("orders", {}).get(order_id)
            current = s.get("orders", {}).get(order_id)
            if (
                type(before) is not dict or type(current) is not dict
                or s.get("version") != expected_version + 1
                or current.get("state") != "CANCELLED"
                or current.get("terms") != before.get("terms")
                or current.get("execution_policy_digest") != before.get("execution_policy_digest")
                or current.get("phase_selection_v1") != before.get("phase_selection_v1")
                or _partial_progress_for(current).get("remaining_quantity") != 0
            ):
                raise LedgerError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
            capability = cancellation_resolution.capability
            request = getattr(capability, "_request", None)
            try:
                cancellation_owner.revalidate_paper_order_cancellation(
                    capability,
                    request,
                    cancellation_resolution.context_digest,
                    state=cancellation_before_state,
                    current_state=s,
                    command_key=key,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                raise LedgerError(
                    code if type(code) is str else "PAPER_ORDER_CANCELLATION_NOT_CURRENT"
                ) from exc
        payload = {"action": "CANCEL", "order_id": order_id}
        if projection is not None:
            payload["paper_order_cancellation_v1"] = projection
        return self._command(
            key, payload, expected_version, mutate,
            commit_guard=final_guard if projection is not None else None,
        )

    def replace(
        self, key, expected_version, order_id, terms, *, risk_admission=None,
        cancellation_owner=None, cancellation_resolution=None, phase_selection=None,
    ):
        if type(terms) is not OrderTerms:
            raise LedgerError("ORDER_TERMS_INVALID")
        payload = {"action": "REPLACE", "order_id": order_id, "terms": terms.persisted()}
        if risk_admission is not None:
            payload["risk_admission"] = risk_admission.persisted()
        prior = self.command_receipt(key)
        if prior.get("status") != "ABSENT":
            request = prior.get("request")
            original = request.get("payload") if type(request) is dict else None
            if type(original) is not dict:
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            compared = dict(original)
            prior_cancel = compared.pop("paper_order_cancellation_v1", None)
            if compared != payload or request.get("expected_version") != expected_version:
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            if prior.get("status") != "COMMITTED":
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            result = prior.get("result")
            if type(result) is not dict or result.get("paper_order_cancellation_v1") != prior_cancel:
                raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
            if cancellation_resolution is not None:
                from aq_next.execution.paper_order_cancellation import PaperOrderCancellationOwner
                if PaperOrderCancellationOwner.receipt_projection(cancellation_resolution) != prior_cancel:
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
            if phase_selection is not None:
                _, supplied = _phase_selection_receipt_projection(phase_selection)
                if supplied != result.get("phase_selection_v1"):
                    raise LedgerError("IDEMPOTENCY_CONFLICT")
            return result

        state_before = self.snapshot()
        old = state_before.get("orders", {}).get(order_id)
        old_terms = OrderTerms(**old["terms"]) if type(old) is dict else None
        old_phase = old_terms is not None and _phase_v2_order(old_terms)
        new_phase = _phase_v2_order(terms)
        cancel_projection = selection_projection = validate_selection = None
        if old_phase:
            from aq_next.execution.paper_order_cancellation import (
                PaperOrderCancellationOwner, PaperOrderCancellationResolution,
                QualifiedPaperOrderCancellationCapability,
            )
            if (
                type(cancellation_owner) is not PaperOrderCancellationOwner
                or type(cancellation_resolution) is not PaperOrderCancellationResolution
                or cancellation_resolution.status != "QUALIFIED"
                or type(cancellation_resolution.capability) is not QualifiedPaperOrderCancellationCapability
            ):
                raise LedgerError("PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED")
            cap = cancellation_resolution.capability
            request = cap._request
            if (
                request.action_kind != "REPLACE_OLD"
                or request.order_id != order_id
                or request.expected_ledger_version != expected_version
                or request.command_key_digest != hashlib.sha256(key.encode("utf-8")).hexdigest()
                or request.terms_digest != hashlib.sha256(canonical(old_terms.persisted()).encode("utf-8")).hexdigest()
            ):
                raise LedgerError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
            if not new_phase:
                raise LedgerError("PHASE_SELECTION_TERMS_MISMATCH")
            cancel_projection = PaperOrderCancellationOwner.receipt_projection(cancellation_resolution)
            payload["paper_order_cancellation_v1"] = cancel_projection
            selection_projection, validate_selection = self._phase_selection_guard(
                key, expected_version, terms, risk_admission, phase_selection,
                action="REPLACE", replaced_order_id=order_id,
                cancellation_resolution=cancellation_resolution,
            )
            validate_selection(state_before, final=False)
        elif new_phase:
            # Historical continuous receipts lack the private discrete origin
            # binding. Do not invent MANUAL/AUTOMATIC provenance on replacement.
            raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY")
        elif any(value is not None for value in (
            cancellation_owner, cancellation_resolution, phase_selection,
        )):
            raise LedgerError("PAPER_ORDER_CANCELLATION_TERMS_MISMATCH")

        cancellation_before_state = None
        def mutate(s):
            nonlocal cancellation_before_state
            if not s["tail_enabled"]:
                raise LedgerError("TAIL_REVOKED")
            current = s["orders"].get(order_id)
            if not current or current["state"] in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            current_terms = OrderTerms(**current["terms"])
            if _phase_v2_order(current_terms) != old_phase:
                raise LedgerError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
            prior_binding = order_round_binding(current)
            if prior_binding and (risk_admission is None or risk_admission.round_key != prior_binding["round_key"]):
                raise LedgerError("RISK_ROUND_BINDING_INVALID")
            if old_phase:
                cancellation_before_state = json.loads(canonical(s))
            elif self._read_clock(
                s, require_upper_history=current_terms.timing_policy_id in {
                    INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING,
                },
            ).upper >= instant(current["freeze_at"]):
                raise LedgerError("FREEZE_REACHED")
            if type(risk_admission) is RoundQuotaAdmission:
                before_usage = ledger_quota_usage(s, risk_admission.round_key)
                codes = RoundQuotaLedger._preflight(terms.side, 0, Decimal(0), before_usage,
                                                   RoundQuotaLedger._normalize_caps(dict(risk_admission.caps)))
                if "QUOTA_POLICY_SHRUNK" in codes:
                    raise LedgerError("QUOTA_POLICY_SHRUNK")
            _cancel_partial_remainder(current)
            current["state"], current["reserved_cash"] = "REPLACED", "0.00"
            kwargs = {"phase_selection_v1": selection_projection} if new_phase else {}
            result = self._accept(
                s, terms, "O-" + hashlib.sha256(key.encode()).hexdigest()[:24],
                risk_admission, **kwargs,
            )
            deadline = min(instant(current["freeze_at"]), instant(result["must_commit_before"]))
            if old_phase:
                deadline = min(deadline, cancellation_resolution.capability._cancel_before)
                result["paper_order_cancellation_v1"] = cancel_projection
                result["cancellation_semantics"] = "LOCAL_PAPER_ONLY"
            result["must_commit_before"] = deadline.isoformat()
            return result

        def final_guard(s):
            validate_selection(s, final=True)
            before = cancellation_before_state["orders"][order_id]
            current = s["orders"].get(order_id)
            if (
                type(current) is not dict or current.get("state") != "REPLACED"
                or any(current.get(name) != before.get(name) for name in (
                    "terms", "execution_policy_digest", "phase_selection_v1",
                ))
                or _partial_progress_for(current).get("remaining_quantity") != 0
                or _partial_progress_for(current).get("filled_quantity")
                   != _partial_progress_for(before).get("filled_quantity")
            ):
                raise LedgerError("PAPER_ORDER_CANCELLATION_BINDING_MISMATCH")
            try:
                cap = cancellation_resolution.capability
                cancellation_owner.revalidate_paper_order_cancellation(
                    cap, cap._request, cancellation_resolution.context_digest,
                    state=cancellation_before_state, current_state=s, command_key=key,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                raise LedgerError(code if type(code) is str else "PAPER_ORDER_CANCELLATION_NOT_CURRENT") from exc
        return self._command(
            key, payload, expected_version, mutate,
            commit_guard=final_guard if old_phase else None,
        )

    def _confirm_partial_event(
        self, state, order, terms, policy, manifest, evidence, reading, *, phase_commit=None,
    ):
        capability = partial_fill_capability(manifest)
        daily = daily_open_capability(manifest) is not None
        if (
            capability is None
            or terms.fill_policy_id != capability["policy_id"]
            or terms.simulation_closeout_policy_id != (
                PAPER_DAILY_OPEN_CLOSEOUT if daily else PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            )
        ):
            raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
        progress = _partial_progress_for(order)
        if phase_commit is None:
            if _phase_v2_order(terms):
                raise LedgerError("PHASE_RESOLUTION_REQUIRED")
            identity, facts, digest, current_capacity = _record_partial_bar_observation(
                order, terms, evidence, capability
            )
            consumed, prior_capacity_claims = _shared_bar_consumption(
                state, terms, evidence, identity, current_raw_facts=facts
            )
            effective_capacity = min([current_capacity, *prior_capacity_claims])
            if consumed > effective_capacity:
                raise LedgerError("EVENT_REFERENCE_ALREADY_CONSUMED")
            available_capacity = effective_capacity - consumed
            fill_quantity = min(progress["remaining_quantity"], available_capacity)
            occurred_at = facts["occurred_at"]
            digest = digest
        else:
            if (
                not _phase_v2_order(terms)
                or type(phase_commit) is not dict
                or phase_commit.get("schema_id") != PAPER_PHASE_COMMIT_V2_SCHEMA_ID
                or evidence.get("kind") != "PHASE_EVENT"
                or type(evidence.get("canonical_request")) is not dict
                or type(evidence.get("canonical_phase_evidence")) is not dict
            ):
                raise LedgerError("PHASE_COMMIT_V2_INVALID")
            identity = canonical(phase_commit["physical_identity"])
            digest = phase_commit["event_fingerprint"]
            current_capacity = phase_commit["event_capacity"]
            available_capacity = phase_commit["allocated_capacity"]
            fill_quantity = phase_commit["fill_quantity"]
            occurred_at = evidence["occurred_at"]
            if any(
                item.get("physical_identity") == phase_commit["physical_identity"]
                for item in progress["phase_observations"]
            ):
                raise LedgerError("PHASE_EVENT_ALREADY_RECORDED")
            progress["phase_observations"].append({
                "event_identity": identity,
                "physical_identity": phase_commit["physical_identity"],
                "event_fingerprint": digest,
                "phase_commit_v2": phase_commit,
                "canonical_request": evidence["canonical_request"],
                "canonical_phase_evidence": evidence["canonical_phase_evidence"],
                "occurred_at": occurred_at,
                "available_at": evidence["available_at"],
                "confirmed_at": reading.upper.isoformat(),
                "price": evidence["price"],
            })
        price = money(evidence["price"])
        price_ok = (
            price <= money(terms.limit_price)
            if terms.side == "BUY" else price >= money(terms.limit_price)
        )
        if phase_commit is not None and not price_ok and fill_quantity != 0:
            raise LedgerError("PHASE_COMMIT_V2_INVALID")
        if not price_ok or fill_quantity <= 0:
            reason = (
                "LIMIT_PRICE_NOT_MET" if not price_ok
                else "SIMULATION_CAPACITY_ZERO" if current_capacity == 0
                else "PHASE_CAPACITY_EXHAUSTED" if phase_commit is not None
                else "BAR_CAPACITY_EXHAUSTED"
            )
            order["state"] = "PARTIALLY_FILLED" if progress["filled_quantity"] else "ACCEPTED"
            result = {
                "price": format(price, "f"), "gross": "0.00", "fees": "0.00",
                "fill_quantity": 0, "reason": reason,
                "event_identity": identity, "raw_facts_digest": digest,
                "evidence": evidence, "confirmed_at": reading.upper.isoformat(),
            }
            if daily:
                from aq_next.persistence.daily_open_ledger import close_daily_remainder
                return close_daily_remainder(order, result)
            return order["state"], result

        gross = money(price * fill_quantity)
        cumulative_gross = money(money(progress["cumulative_gross"]) + gross)
        cumulative_quantity = progress["filled_quantity"] + fill_quantity
        total_fees, cumulative_fee_lines, fee_delta_text, fee_delta_lines = _cumulative_fee_delta(
            policy, terms, progress, cumulative_gross, cumulative_quantity, evidence
        )
        fee_delta = money(fee_delta_text)
        if terms.side == "BUY":
            cash_outflow = gross + fee_delta
            if cash_outflow > money(order["reserved_cash"]):
                raise LedgerError("PARTIAL_FILL_RESOURCE_BOUND_EXCEEDED")
            days = self.calendars[terms.calendar_id]
            future = [day for day in days if day > terms.target_date]
            if not future:
                raise LedgerError("SETTLEMENT_CALENDAR_MISSING")
            state["cash"] = _money_text(money(state["cash"]) - cash_outflow)
            order["reserved_cash"] = _money_text(money(order["reserved_cash"]) - cash_outflow)
            fill_number = len(progress["fills"]) + 1
            lot_id = f"{order['order_id']}:F{fill_number}"
            if any(lot["order_id"] == lot_id for lot in state["lots"]):
                raise LedgerError("PARTIAL_FILL_LOT_ID_CONFLICT")
            state["lots"].append(dict(
                instrument_id=terms.instrument_id,
                quantity=fill_quantity,
                sellable_date=future[0],
                cost=_money_text(gross + fee_delta),
                order_id=lot_id,
            ))
            cost_basis = Decimal(0)
        else:
            cost_basis = _apply_partial_sell_lots(state, order, terms, fill_quantity)
            cash_delta = gross - fee_delta
            next_reserve = money(order["reserved_cash"]) + cash_delta
            if next_reserve < 0:
                raise LedgerError("PARTIAL_FILL_RESOURCE_BOUND_EXCEEDED")
            # The sell shortfall certificate bounds cumulative fee-minus-gross
            # prefixes.  Keep each signed cash movement inside this order's
            # reservation: positive proceeds replenish and remain locked for
            # later fee prefixes; negative proceeds consume the same reserve.
            state["cash"] = _money_text(money(state["cash"]) + cash_delta)
            order["reserved_cash"] = _money_text(next_reserve)
            state["realized_pnl"] = _signed_money_text(
                Decimal(state["realized_pnl"]) + gross - fee_delta - cost_basis
            )

        remaining_quantity = progress["remaining_quantity"] - fill_quantity
        progress["filled_quantity"] = cumulative_quantity
        progress["remaining_quantity"] = remaining_quantity
        progress["cumulative_gross"] = _money_text(cumulative_gross)
        progress["cumulative_fees"] = total_fees
        progress["cumulative_fee_lines"] = cumulative_fee_lines
        fill = {
            "event_identity": identity,
            "raw_facts_digest": digest,
            "quantity": fill_quantity,
            "price": format(price, "f"),
            "gross": _money_text(gross),
            "fees": fee_delta_text,
            "cost_basis": _money_text(cost_basis),
            "fee_lines": fee_delta_lines,
            "cumulative_quantity": cumulative_quantity,
            "cumulative_gross": _money_text(cumulative_gross),
            "cumulative_fees": total_fees,
            "cumulative_fee_lines": cumulative_fee_lines,
            "occurred_at": occurred_at,
            "available_at": instant(evidence["available_at"]).isoformat(),
            "confirmed_at": reading.upper.isoformat(),
        }
        progress["fills"].append(fill)
        order_state = "FILLED" if remaining_quantity == 0 else "PARTIALLY_FILLED"
        order["state"] = order_state
        if order_state == "FILLED":
            order["reserved_cash"] = "0.00"
            if order.get("lot_allocations"):
                raise LedgerError("PARTIAL_FILL_LOT_RESERVATION_REMAINS")
        result = {
            "price": format(price, "f"),
            "gross": _money_text(gross),
            "fees": fee_delta_text,
            "fee_lines": fee_delta_lines,
            "fill_quantity": fill_quantity,
            "filled_quantity": cumulative_quantity,
            "remaining_quantity": remaining_quantity,
            "cumulative_gross": _money_text(cumulative_gross),
            "cumulative_fees": total_fees,
            "cumulative_fee_lines": cumulative_fee_lines,
            "cost_basis": _money_text(cost_basis),
            "event_identity": identity,
            "raw_facts_digest": digest,
            "evidence": evidence,
            "confirmed_at": reading.upper.isoformat(),
        }
        if daily:
            from aq_next.persistence.daily_open_ledger import close_daily_remainder
            return close_daily_remainder(order, result)
        return order_state, result

    def confirm_phase_order_v2(self, command_key, expected_version, order_id, resolution=None):
        """Commit one owner-qualified `/9` discrete phase event atomically.

        Existing receipts are rebuilt from their original command/audit bytes
        first. A new command binds one exact Ledger snapshot and revalidates the
        issuing Registry before use and after the before-commit hook. The Data
        owner/Registry fence then spans the final local guard through SQLite
        commit; its local validation runs after that guard and before commit.
        The command applies the same partial-fill cash/lot/fee mutation as `/6`.
        """
        from aq_next.data.paper_market_data import PhaseOrderResolutionV2
        from aq_next.data.paper_phase_evidence import (
            PhaseCounterChainCommitFence, PhaseCounterChainObservation,
            PhaseEvidenceError, PhaseEvidenceProviderRegistry,
            QualifiedPhaseCounterChainCapability,
            QualifiedPhaseEvidenceCapability,
        )

        if type(command_key) is not str or not command_key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        located = self.command_receipt(command_key)
        if located["status"] != "ABSENT":
            if (
                type(order_id) is not str or not order_id
                or type(expected_version) is not int or expected_version < 0
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            original_request = located.get("request")
            original_version = (
                original_request.get("expected_version")
                if type(original_request) is dict else None
            )
            if (
                located.get("action") != "CONFIRM_PHASE_V2"
                or type(original_version) is not int or original_version < 0
                or expected_version != original_version
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            expected_payload = self.phase_expected_payload_v2(
                order_id,
                None,
                expected_version=original_version,
                command_key=command_key,
            )
            verified = self.command_receipt(
                command_key, payload=expected_payload, expected_version=original_version,
            )
            if verified["status"] in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            if verified["status"] != "COMMITTED":
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            return verified["result"]

        if (
            type(order_id) is not str or not order_id
            or type(resolution) is not PhaseOrderResolutionV2
            or resolution.order_id != order_id
            or type(expected_version) is not int or expected_version < 0
            or resolution.ledger_version != expected_version
            or resolution.schema_id != PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID
            or resolution.evidence_result.status not in {"PRESENT", "NO_EVENT"}
            or type(resolution.registry) is not PhaseEvidenceProviderRegistry
            or type(resolution.evidence_result.capability) is not QualifiedPhaseEvidenceCapability
        ):
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if (
            resolution.evidence_result.status == "NO_EVENT"
            and resolution.phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION"}
        ):
            raise LedgerError("PAF_NO_EVENT_NOT_TERMINAL")

        snapshot = self.snapshot()
        if snapshot.get("version") != expected_version:
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
        if snapshot.get("timing_pending") or snapshot.get("pending_changes"):
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        expected_payload = self.phase_expected_payload_v2(
            order_id, resolution, ledger_snapshot=snapshot,
        )
        located = self.command_receipt(
            command_key, payload=expected_payload, expected_version=expected_version,
        )
        if located["status"] != "ABSENT":
            if located["status"] in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            if located["status"] != "COMMITTED":
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            return located["result"]

        order_snapshot = snapshot.get("orders", {}).get(order_id)
        if type(order_snapshot) is not dict:
            raise LedgerError("ORDER_NOT_PENDING")
        if not snapshot.get("tail_enabled"):
            raise LedgerError("TAIL_REVOKED")
        if order_snapshot.get("state") in TERMINAL:
            raise LedgerError("ORDER_NOT_PENDING")
        try:
            terms = OrderTerms(**order_snapshot["terms"])
            if not _phase_v2_order(terms):
                raise LedgerError("PHASE_ORDER_TERMS_INVALID")
            policy = self._binding(snapshot, terms)
            manifest = policy.manifest()
            policy_digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
            if (
                canonical(manifest) != snapshot["policy_bindings"][terms.policy_id]
                or policy_digest != resolution.execution_policy_digest
                or execution_timing_policy_id(manifest) != terms.timing_policy_id
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            if resolution.evidence_result.status == "NO_EVENT":
                if terms.phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
                    raise LedgerError("PAF_NO_EVENT_NOT_TERMINAL")
                evidence_dto = resolution.evidence_result.evidence
                projected = _phase_v2_no_event_projection(
                    resolution.evidence_request, evidence_dto,
                )
                phase_commit = None
                phase_terminal = _phase_v2_terminal_projection(
                    order_id, order_snapshot, terms, manifest,
                    resolution.evidence_request, evidence_dto,
                )
                deadline = min(
                    instant(terms.settle_by),
                    instant(resolution.evidence_request.phase_opportunity_end_at)
                    + timedelta(seconds=120),
                )
                event_available_at = instant(evidence_dto.as_dict()["available_at"])
            else:
                projected, phase_commit, deadline = _phase_v2_financial_projection(
                    order_id, order_snapshot, terms, manifest, resolution, ledger_state=snapshot,
                )
                phase_terminal = None
                if terms.phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
                    remaining = _partial_progress_for(order_snapshot)["remaining_quantity"]
                    if phase_commit["fill_quantity"] < remaining:
                        phase_terminal = _phase_v2_terminal_projection(
                            order_id, order_snapshot, terms, manifest,
                            resolution.evidence_request, resolution.evidence_result.evidence,
                            phase_commit=phase_commit,
                        )
                event_available_at = instant(projected["available_at"])
                validate_phase_price = getattr(policy, "validate_phase_price", None)
                if not callable(validate_phase_price):
                    raise LedgerError("PHASE_PRICE_POLICY_NOT_READY")
                validate_phase_price(terms, projected)
            if (
                projected != expected_payload.get("evidence")
                or phase_commit != expected_payload.get("phase_commit_v2")
                or phase_terminal != expected_payload.get("phase_terminal_v2")
                or expected_payload.get("phase_manifest_digest") != terms.phase_manifest_digest
                or expected_payload.get("execution_policy_digest") != policy_digest
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise LedgerError(code) from exc
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH") from exc

        counter_chain_required = (
            resolution.evidence_request.required_volume_scope
            == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        )

        def revoke_counter_chain_after_failure():
            if not counter_chain_required:
                return
            capability = getattr(resolution, "counter_chain_capability", None)
            registry = getattr(resolution, "registry", None)
            if (
                type(capability) is not QualifiedPhaseCounterChainCapability
                or type(registry) is not PhaseEvidenceProviderRegistry
            ):
                return
            try:
                registry.revoke_phase_counter_chain(capability)
            except Exception:
                # Preserve the original fail-closed error if the registry has
                # already revoked or no longer recognizes this capability.
                pass

        def revalidate_capability():
            try:
                resolution.registry.revalidate_capability(
                    resolution.evidence_result.capability,
                    resolution.evidence_request,
                )
                if (
                    resolution.evidence_request.required_volume_scope
                    == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
                ):
                    counter_capability = resolution.counter_chain_capability
                    if (
                        type(counter_capability) is not QualifiedPhaseCounterChainCapability
                        or type(resolution.counter_chain_observation) is not PhaseCounterChainObservation
                    ):
                        raise LedgerError("PAF_COUNTER_CHAIN_CAPABILITY_REQUIRED")
                    current_capability = resolution.registry.revalidate_phase_counter_chain(
                        counter_capability, resolution.evidence_request,
                    )
                    if current_capability is not counter_capability:
                        raise LedgerError("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT")
                    current_observation = resolution.registry.observe_phase_counter_chain(
                        counter_capability, resolution.evidence_request,
                    )
                    if (
                        type(current_observation) is not PhaseCounterChainObservation
                        or canonical(current_observation.as_dict())
                            != canonical(resolution.counter_chain_observation.as_dict())
                    ):
                        raise LedgerError("PHASE_COUNTER_CHAIN_OBSERVATION_CHANGED")
            except LedgerError:
                revoke_counter_chain_after_failure()
                raise
            except PhaseEvidenceError as exc:
                revoke_counter_chain_after_failure()
                if resolution.evidence_request.required_volume_scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE":
                    code = getattr(exc, "code", None)
                    if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                        raise LedgerError(code) from exc
                    raise LedgerError("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT") from exc
                code = getattr(exc, "code", None)
                if code == "PHASE_PROVIDER_NOT_READY":
                    raise LedgerError("PHASE_PROVIDER_NOT_READY") from exc
                raise LedgerError("PHASE_CAPABILITY_REVOKED") from exc
            except Exception as exc:
                revoke_counter_chain_after_failure()
                raise LedgerError("PHASE_CAPABILITY_REVOKED") from exc

        # The first revalidation avoids entering the write transaction for a
        # stale capability. The commit-context factory below runs the full
        # source/clock revalidation after the before-commit fault hook but
        # before Data acquires its owner and Registry fences. The fence then
        # protects the final local guard and SQLite commit.
        revalidate_capability()

        @contextmanager
        def counter_chain_commit_context(_rollback=None):
            if not counter_chain_required:
                raise LedgerError("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT")
            context_factory = getattr(
                resolution.registry, "phase_counter_chain_commit_context", None,
            )
            if not callable(context_factory):
                raise LedgerError("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT")
            try:
                # Owner/source/clock callbacks run before the shared fence.
                revalidate_capability()
                with context_factory(
                    resolution.counter_chain_capability,
                    resolution.evidence_request,
                ) as commit_fence:
                    if type(commit_fence) is not PhaseCounterChainCommitFence:
                        raise LedgerError(
                            "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT",
                        )
                    yield commit_fence
            except PhaseEvidenceError as exc:
                revoke_counter_chain_after_failure()
                code = getattr(exc, "code", None)
                if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                    raise LedgerError(code) from exc
                raise LedgerError(
                    "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT",
                ) from exc

        def current_reading(state):
            reading = self._read_clock(state, require_upper_history=True)
            request_reading = resolution.evidence_request.requested_at
            if (
                type(reading) is not ClockReading
                or reading.lower > reading.upper
                or reading.lower < request_reading.lower
                or reading.upper < request_reading.upper
                or reading.lower < event_available_at
                or reading.upper >= deadline
                or reading.upper >= instant(terms.settle_by)
            ):
                raise LedgerError("PHASE_COMMIT_WINDOW_CLOSED")
            if phase_terminal is not None and reading.lower < instant(phase_terminal["phase_endpoint"]):
                raise LedgerError("PHASE_TERMINAL_ENDPOINT_NOT_REACHED")
            return reading

        def mutate(state):
            if not state["tail_enabled"]:
                raise LedgerError("TAIL_REVOKED")
            order = state["orders"].get(order_id)
            if order is None or order.get("state") in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            if (
                state.get("version") != expected_version
                or canonical(order.get("terms")) != canonical(terms.persisted())
                or order.get("execution_policy_digest") != policy_digest
                or state.get("policy_bindings", {}).get(terms.policy_id) != canonical(manifest)
            ):
                raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
            current_policy = self._binding(state, terms)
            current_manifest = current_policy.manifest()
            if resolution.evidence_result.status == "NO_EVENT":
                current_projected = _phase_v2_no_event_projection(
                    resolution.evidence_request, resolution.evidence_result.evidence,
                )
                current_commit = None
                current_terminal = _phase_v2_terminal_projection(
                    order_id, order, terms, current_manifest,
                    resolution.evidence_request, resolution.evidence_result.evidence,
                )
                current_deadline = min(
                    instant(terms.settle_by),
                    instant(resolution.evidence_request.phase_opportunity_end_at)
                    + timedelta(seconds=120),
                )
                current_available_at = instant(resolution.evidence_result.evidence.as_dict()["available_at"])
            else:
                current_projected, current_commit, current_deadline = _phase_v2_financial_projection(
                    order_id, order, terms, current_manifest, resolution, ledger_state=state,
                )
                current_terminal = None
                if terms.phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
                    current_remaining = _partial_progress_for(order)["remaining_quantity"]
                    if current_commit["fill_quantity"] < current_remaining:
                        current_terminal = _phase_v2_terminal_projection(
                            order_id, order, terms, current_manifest,
                            resolution.evidence_request, resolution.evidence_result.evidence,
                            phase_commit=current_commit,
                        )
                current_available_at = instant(current_projected["available_at"])
                validate_current = getattr(current_policy, "validate_phase_price", None)
                if not callable(validate_current):
                    raise LedgerError("PHASE_PRICE_POLICY_NOT_READY")
                validate_current(terms, current_projected)
            if (
                current_projected != projected
                or current_commit != phase_commit
                or current_terminal != phase_terminal
                or current_deadline != deadline
                or hashlib.sha256(canonical(current_manifest).encode("utf-8")).hexdigest()
                    != policy_digest
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            revalidate_capability()
            reading = current_reading(state)
            if resolution.evidence_result.status == "NO_EVENT":
                _cancel_partial_remainder(order)
                order["reserved_cash"] = "0.00"
                state_value = current_terminal["terminal_state"]
                result_value = {
                    "reason": "PHASE_AUCTION_NO_EVENT",
                    "evidence": json.loads(canonical(current_projected)),
                    "phase_terminal_v2": json.loads(canonical(current_terminal)),
                    "confirmed_at": reading.upper.isoformat(),
                }
            else:
                state_value, result_value = self._confirm_partial_event(
                    state, order, terms, current_policy, current_manifest,
                    json.loads(canonical(current_projected)), reading,
                    phase_commit=current_commit,
                )
                if current_terminal is not None:
                    _cancel_partial_remainder(order)
                    order["reserved_cash"] = "0.00"
                    state_value = current_terminal["terminal_state"]
                    result_value = {
                        **result_value,
                        "reason": "PHASE_AUCTION_EVENT_REMAINDER_CLOSED",
                        "phase_terminal_v2": json.loads(canonical(current_terminal)),
                    }
            order["state"] = state_value
            order["result"] = result_value
            order.update(state=state_value, result=result_value)
            receipt = {
                "order_id": order_id,
                "state": state_value,
                "result": result_value,
                "fill_progress": json.loads(canonical(order["fill_progress"])),
                "must_commit_before": deadline.isoformat(),
            }
            if current_terminal is not None:
                receipt["phase_terminal_v2"] = json.loads(canonical(current_terminal))
            return receipt

        def final_guard(state):
            if (
                state.get("version") != expected_version + 1
                or state.get("policy_bindings", {}).get(terms.policy_id) != canonical(manifest)
            ):
                raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
            order = state.get("orders", {}).get(order_id)
            if (
                type(order) is not dict
                or canonical(order.get("terms")) != canonical(terms.persisted())
                or order.get("execution_policy_digest") != policy_digest
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            if not counter_chain_required:
                revalidate_capability()
            return current_reading(state)

        return self._command(
            command_key,
            expected_payload,
            expected_version,
            mutate,
            commit_context=(
                counter_chain_commit_context if counter_chain_required else None
            ),
            commit_guard=final_guard,
        )

    def confirm_phase(self, key, expected_version, order_id, resolution):
        """Submit one typed /8 event through the original Ledger financial path.

        Receipt lookup is deliberately first.  Existing commands are compared
        against a payload rebuilt from the original ACCEPT/REPLACE and
        immutable policy binding before any present-day order, rights, clock,
        or source qualification checks occur.
        """
        from aq_next.data.paper_market_data import PhaseOrderResolution
        from aq_next.data.paper_phase_evidence import PhaseEvidenceError

        if type(key) is not str or not key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")

        # The key-only read is an original integrity/read-enabled check and a
        # locator only.  In particular, it precedes current order eligibility
        # and current source/rights/clock checks.
        located = self.command_receipt(key)
        if located["status"] != "ABSENT":
            if (
                type(order_id) is not str or not order_id
                or type(resolution) is not PhaseOrderResolution
                or resolution.order_id != order_id
                or resolution.result.status != "PRESENT"
                or type(expected_version) is not int
                or expected_version < 0
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            original_request = located.get("request")
            original_expected_version = (
                original_request.get("expected_version")
                if type(original_request) is dict else None
            )
            if (
                located.get("action") != "CONFIRM"
                or type(original_expected_version) is not int
                or original_expected_version < 0
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            # The request version is the original CONFIRM version.  ACCEPT may
            # have committed at v1 from v0, and unrelated commands may advance
            # the ledger further before a later CONFIRM at vN.
            expected_payload = self.phase_expected_payload(
                order_id, resolution,
                expected_version=original_expected_version,
            )
            verified = self.command_receipt(
                key, payload=expected_payload, expected_version=original_expected_version,
            )
            if (
                resolution.ledger_version != original_expected_version
                or expected_version != original_expected_version
            ):
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            if verified["status"] in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            if verified["status"] != "COMMITTED":
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            return verified["result"]

        # For a new command, bind one exact snapshot and reconstruct the
        # original command payload before the second receipt read.  If another
        # writer advanced the version, the old typed resolution is stale.
        if (
            type(order_id) is not str or not order_id
            or type(resolution) is not PhaseOrderResolution
            or resolution.order_id != order_id
            or type(expected_version) is not int
            or expected_version < 0
        ):
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        if resolution.result.status != "PRESENT":
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        if expected_version != resolution.ledger_version:
            raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
        snapshot = self.snapshot()
        if snapshot.get("version") != expected_version:
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
        if snapshot.get("timing_pending") or snapshot.get("pending_changes"):
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        expected_payload = self.phase_expected_payload(
            order_id, resolution, ledger_snapshot=snapshot,
        )
        verified = self.command_receipt(
            key, payload=expected_payload, expected_version=expected_version,
        )
        if verified["status"] != "ABSENT":
            if verified["status"] in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            if verified["status"] != "COMMITTED":
                raise LedgerError("CONFIRM_RESULT_UNKNOWN")
            return verified["result"]

        order_snapshot = snapshot.get("orders", {}).get(order_id)
        if type(order_snapshot) is not dict:
            raise LedgerError("ORDER_NOT_PENDING")
        if not snapshot.get("tail_enabled"):
            raise LedgerError("TAIL_REVOKED")
        if order_snapshot.get("state") in TERMINAL:
            raise LedgerError("ORDER_NOT_PENDING")
        try:
            terms = OrderTerms(**order_snapshot["terms"])
            policy = self._binding(snapshot, terms)
            manifest = policy.manifest()
            projected, phase_commit, deadline = _phase_financial_projection(
                order_id, order_snapshot, terms, manifest, resolution,
            )
            if (
                phase_commit != expected_payload.get("phase_commit")
                or projected != expected_payload.get("evidence")
                or order_snapshot.get("execution_policy_digest") != resolution.execution_policy_digest
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            phase_source = phase_continuous_source_capability(manifest)
            partial = partial_fill_capability(manifest)
            closeout = simulation_closeout_capability(manifest)
            if (
                phase_source is None
                or partial is None
                or closeout is None
                or terms.fill_policy_id != partial["policy_id"]
                or terms.simulation_closeout_policy_id != closeout["policy_id"]
                or terms.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            resolution.registry.revalidate_capability(
                resolution.result.capability, resolution.request,
            )
        except LedgerError:
            raise
        except PhaseEvidenceError as exc:
            code = getattr(exc, "code", None)
            if code == "PHASE_PROVIDER_NOT_READY":
                raise LedgerError("PHASE_PROVIDER_NOT_READY") from exc
            raise LedgerError("PHASE_CAPABILITY_REVOKED") from exc
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise LedgerError(code) from exc
            raise LedgerError("PHASE_CONSUMER_INTERNAL_ERROR") from exc

        def _validate_current_clock(reading):
            request_reading = resolution.request.requested_at
            if (
                type(reading) is not ClockReading
                or reading.lower > reading.upper
                or reading.lower < request_reading.lower
                or reading.upper < request_reading.upper
            ):
                raise LedgerError("PHASE_EXECUTION_CLOCK_UNTRUSTED")
            if reading.lower < instant(projected["available_at"]):
                raise LedgerError("EVENT_NOT_YET_KNOWN")
            if reading.upper >= deadline or reading.upper >= instant(terms.settle_by):
                raise LedgerError("PHASE_COMMIT_WINDOW_CLOSED")
            return reading

        def mutate(state):
            if not state["tail_enabled"]:
                raise LedgerError("TAIL_REVOKED")
            order = state["orders"].get(order_id)
            if order is None or order.get("state") in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            if (
                canonical(order.get("terms")) != canonical(terms.persisted())
                or order.get("execution_policy_digest") != resolution.execution_policy_digest
                or state["version"] != expected_version
            ):
                raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
            original_order = json.loads(canonical(order))
            current_policy = self._binding(state, terms)
            current_manifest = current_policy.manifest()
            current_projected, current_commit, current_deadline = _phase_financial_projection(
                order_id, original_order, terms, current_manifest, resolution,
            )
            if (
                current_projected != projected
                or current_commit != phase_commit
                or current_deadline != deadline
                or hashlib.sha256(canonical(current_manifest).encode("utf-8")).hexdigest()
                    != resolution.execution_policy_digest
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            current_partial = partial_fill_capability(current_manifest)
            current_closeout = simulation_closeout_capability(current_manifest)
            if (
                current_partial is None or current_closeout is None
                or terms.fill_policy_id != current_partial["policy_id"]
                or terms.simulation_closeout_policy_id != current_closeout["policy_id"]
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            if execution_timing_policy_id(current_manifest) != terms.timing_policy_id:
                raise LedgerError("TIMING_POLICY_BINDING_MISMATCH")
            current_policy.validate_event(terms, json.loads(canonical(projected)))
            reading = _validate_current_clock(
                self._read_clock(state, require_upper_history=True),
            )
            available_at = instant(projected["available_at"])
            if available_at > reading.lower:
                raise LedgerError("EVENT_NOT_YET_KNOWN")
            state_value, result_value = self._confirm_partial_event(
                state, order, terms, current_policy, current_manifest,
                json.loads(canonical(projected)), reading,
            )
            order.update(state=state_value, result=result_value)
            return {
                "order_id": order_id,
                "state": state_value,
                "result": result_value,
                "fill_progress": json.loads(canonical(order["fill_progress"])),
                "must_commit_before": deadline.isoformat(),
            }

        def final_guard(state):
            # _command has applied the mutation and incremented the candidate
            # version before its transactional pre-commit guard runs.
            if state.get("version") != expected_version + 1:
                raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
            order = state.get("orders", {}).get(order_id)
            if (
                type(order) is not dict
                or canonical(order.get("terms")) != canonical(terms.persisted())
                or order.get("execution_policy_digest") != resolution.execution_policy_digest
                or state.get("policy_bindings", {}).get(terms.policy_id)
                    != canonical(manifest)
            ):
                raise LedgerError("PHASE_REQUEST_BINDING_MISMATCH")
            try:
                resolution.registry.revalidate_capability(
                    resolution.result.capability, resolution.request,
                )
            except PhaseEvidenceError as exc:
                code = getattr(exc, "code", None)
                if code == "PHASE_PROVIDER_NOT_READY":
                    raise LedgerError("PHASE_PROVIDER_NOT_READY") from exc
                raise LedgerError("PHASE_CAPABILITY_REVOKED") from exc
            except Exception as exc:
                raise LedgerError("PHASE_CAPABILITY_REVOKED") from exc
            reading = _validate_current_clock(
                self._read_clock(state, require_upper_history=True),
            )
            return reading

        return self._command(
            key,
            expected_payload,
            expected_version,
            mutate,
            precommit_guard=final_guard,
        )

    def confirm(self, key, expected_version, order_id, evidence, *, _require_local_daily_status=False):
        # The old API remains byte-compatible for every pre-/8 order, while a
        # /8 order must retain its typed capability through the consumer seam.
        if self.requires_phase_resolution(order_id):
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        # Own one canonical input snapshot before validating or calling user code.
        evidence = json.loads(canonical(evidence))
        if _require_local_daily_status is not False:
            from aq_next.execution.daily_open_evidence import _is_local_daily_status_evidence

            if _require_local_daily_status is not True or not _is_local_daily_status_evidence(evidence):
                raise LedgerError("PAPER_DAILY_STATUS_EVIDENCE_INVALID")
        def mutate(s):
            if not s["tail_enabled"]:
                raise LedgerError("TAIL_REVOKED")
            o = s["orders"].get(order_id)
            if not o or o["state"] in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            t = OrderTerms(**o["terms"])
            if t.phase_evidence_contract_id == PAPER_PHASE_EVIDENCE_CONTRACT_ID:
                raise LedgerError("PHASE_RESOLUTION_REQUIRED")
            policy = self._binding(s, t)
            manifest = policy.manifest()
            if execution_timing_policy_id(manifest) != t.timing_policy_id:
                raise LedgerError("TIMING_POLICY_BINDING_MISMATCH")
            closeout = simulation_closeout_capability(manifest)
            partial = partial_fill_capability(manifest)
            daily = daily_open_capability(manifest) is not None
            if _require_local_daily_status:
                from aq_next.execution.paper_default_policy import PaperDefaultPolicy

                # Bind the new unlabelled route in the same verified Ledger
                # transaction as the mutation, not from a caller's DTO or a
                # separate snapshot. The existing policy/clock checks follow.
                if (not daily or type(policy) is not PaperDefaultPolicy
                        or t.timing_policy_id != DAILY_NEXT_OPEN_TIMING
                        or t.fill_policy_id != PAPER_DAILY_OPEN_PARTIAL_FILL
                        or t.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
                        or t.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION
                        or any(value is not None for value in (
                            t.phase_evidence_contract_id, t.phase_manifest_digest,
                            t.phase_order_contract_id, t.phase_id,
                        ))):
                    raise LedgerError("PAPER_DAILY_STATUS_ORDER_BINDING_INVALID")
            partial_mode = t.fill_policy_id is not None
            if partial_mode:
                if partial is None or t.fill_policy_id != partial["policy_id"]:
                    raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
            elif partial is not None or (
                closeout is not None
                and closeout["policy_id"] == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            ):
                raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
            if closeout is None:
                if t.simulation_closeout_policy_id is not None:
                    raise LedgerError("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
            elif daily:
                if (t.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
                        or t.reference_interval_seconds is not None or t.settle_by is not None):
                    raise LedgerError("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
            elif (
                t.simulation_closeout_policy_id != closeout["policy_id"]
                or t.reference_interval_seconds != closeout["reference_interval_seconds"]
                or t.settle_by is None
                or instant(t.settle_by)
                    != simulation_closeout_settle_by(manifest, o["freeze_at"])
            ):
                raise LedgerError("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
            expected_policy_digest = hashlib.sha256(canonical(manifest).encode()).hexdigest()
            if (
                t.timing_policy_id in {INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING}
                and o.get("execution_policy_digest") != expected_policy_digest
            ):
                raise LedgerError("EXECUTION_POLICY_DIGEST_MISMATCH")
            policy.validate_event(t, json.loads(canonical(evidence)))
            reading = self._read_clock(
                s, require_upper_history=t.timing_policy_id in {
                    INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING,
                }
            )
            from aq_next.execution.daily_replay_time import acceptance_market_time, validate_confirmation_time
            accepted_market = (
                acceptance_market_time(t, o["accepted_at"])
                if daily and o["accepted_at"] is not None else
                instant(o["accepted_at"]) if o["accepted_at"] is not None else None
            )
            if accepted_market is None or accepted_market >= instant(o["freeze_at"]):
                raise LedgerError("ACCEPTANCE_TIME_UNVERIFIED")
            available_at = instant(evidence["available_at"])
            if available_at > reading.lower:
                raise LedgerError("EVENT_NOT_YET_KNOWN")
            kind = evidence["kind"]
            if daily and kind == "EVENT":
                validate_confirmation_time(
                    t, evidence.get("replay_confirmation_at"),
                    available_at=evidence["available_at"], wall_lower=reading.lower,
                )
            if closeout is not None and not daily and kind in {"EVENT", "NO_EVENT"}:
                if reading.upper >= instant(t.settle_by):
                    raise LedgerError("SIMULATION_SETTLE_DEADLINE_REACHED")
                if (
                    evidence.get("execution_mode") != closeout["execution_mode"]
                    or evidence.get("simulation_closeout_policy_id") != closeout["policy_id"]
                    or evidence.get("reference_interval_seconds")
                    != closeout["reference_interval_seconds"]
                    or evidence.get("timestamp_alignment") != closeout["timestamp_alignment"]
                    or evidence.get("simulation_capacity_policy_id")
                    != closeout.get("capacity_policy_id")
                ):
                    raise LedgerError("SIMULATION_CLOSEOUT_EVIDENCE_INVALID")
            if daily:
                if kind not in {"EVENT", "MISSING", "CONFLICT"}:
                    raise LedgerError("PAPER_DAILY_BAR_EVIDENCE_INVALID")
                if kind == "EVENT" and evidence.get("source_provider_contract_id") not in _current_daily_fact_adapter_contract_ids():
                    raise LedgerError("PAPER_DAILY_FACT_ADAPTER_UNAVAILABLE")
                if kind == "EVENT" and (
                    instant(evidence["occurred_at"]) != instant(o["freeze_at"])
                    or available_at < instant(o["freeze_at"])
                ):
                    raise LedgerError("EVENT_OUTSIDE_ORDER_WINDOW")
            elif t.timing_policy_id == LEGACY_TARGET_DAY_TIMING:
                if reading.lower < instant(o["freeze_at"]):
                    raise LedgerError("EVENT_NOT_YET_KNOWN")
            elif t.timing_policy_id == INTRADAY_MARKET_EVENT_TIMING:
                if kind == "EVENT":
                    if not isinstance(evidence.get("occurred_at"), str):
                        raise LedgerError("EVENT_OCCURRENCE_REQUIRED")
                    occurred_at = instant(evidence["occurred_at"])
                    if occurred_at <= instant(o["accepted_at"]):
                        raise LedgerError("EVENT_NOT_AFTER_ACCEPTANCE")
                    if occurred_at >= instant(o["freeze_at"]):
                        raise LedgerError("EVENT_OUTSIDE_ORDER_WINDOW")
                    if available_at < occurred_at:
                        raise LedgerError("EVENT_AVAILABILITY_INVALID")
                    if closeout is not None:
                        try:
                            source_quote_time = instant(evidence.get("source_quote_time"))
                        except (TypeError, ValueError, LedgerError):
                            raise LedgerError("SIMULATION_REFERENCE_ALIGNMENT_INVALID") from None
                        if (
                            occurred_at.second != 0
                            or occurred_at.microsecond != 0
                            or source_quote_time != occurred_at
                        ):
                            raise LedgerError("SIMULATION_REFERENCE_ALIGNMENT_INVALID")
                    event_reference = evidence.get("event_reference")
                    if not isinstance(event_reference, str) or not event_reference:
                        raise LedgerError("EVENT_REFERENCE_REQUIRED")
                    if (
                        event_reference != event_reference.strip()
                        or any(unicodedata.category(char) == "Cc" for char in event_reference)
                    ):
                        raise LedgerError("EVENT_REFERENCE_NONCANONICAL")
                    paper_simulation = evidence.get("execution_mode") == "PAPER_SIMULATION"
                    capacity = evidence.get(
                        "simulation_quantity" if paper_simulation else "executable_quantity"
                    )
                    allowed_liquidity = (
                        {"PAPER_SIMULATED_QUOTE"}
                        if paper_simulation else {"TRADE", "ORDER_BOOK"}
                    )
                    if (
                        type(capacity) is not int
                        or capacity < 0
                        or (not partial_mode and capacity < t.quantity)
                        or evidence.get("liquidity_basis") not in allowed_liquidity
                        or evidence.get("timing_policy_id") != t.timing_policy_id
                        or evidence.get("execution_policy_digest") != o.get("execution_policy_digest")
                    ):
                        raise LedgerError("EVENT_QUALIFICATION_REQUIRED")
                    if partial_mode:
                        phase_source = phase_continuous_source_capability(manifest)
                        minute_source = (
                            phase_source if phase_source is not None
                            else minute_bar_source_capability(manifest)
                        )
                        if minute_source is not None:
                            source_manifest = (
                                {**manifest, "implementation": "paper-default-policy/7"}
                                if phase_source is not None else manifest
                            )
                            _validate_v7_partial_source_evidence(
                                source_manifest, o, t, evidence,
                            )
                            if evidence.get("source_provider_contract_id") not in _current_minute_bar_provider_contract_ids():
                                raise LedgerError("PAPER_PARTIAL_SOURCE_NOT_READY")
                        event_identity, current_raw_facts, _bar_digest, _bar_capacity = _record_partial_bar_observation(
                            o, t, evidence, partial
                        )
                        consumed_quantity, prior_capacity_claims = _shared_bar_consumption(
                            s, t, evidence, event_identity, current_raw_facts=current_raw_facts
                        )
                        effective_capacity = min([capacity, *prior_capacity_claims])
                        if consumed_quantity > effective_capacity:
                            raise LedgerError("EVENT_REFERENCE_ALREADY_CONSUMED")
                    else:
                        # Keep the original /2-5 identity and stable-facts digest.
                        # /6 physical slots are checked independently below so
                        # restoring those semantics does not erase reliable
                        # partial-fill consumption.
                        event_identity = _market_event_identity(
                            t.instrument_id, t.target_date, event_reference, evidence
                        )
                        evidence_digest = _market_event_facts_digest(evidence)
                        consumed_quantity = 0
                        for previous_order in s["orders"].values():
                            if (previous_order["state"] not in {"FILLED", "NO_FILL"}
                                    or type(previous_order.get("fill_progress")) is dict):
                                continue
                            previous_terms = OrderTerms(**previous_order["terms"])
                            if (previous_terms.instrument_id != t.instrument_id
                                    or previous_terms.target_date != t.target_date):
                                continue
                            previous_evidence = (previous_order.get("result") or {}).get("evidence")
                            if (type(previous_evidence) is not dict
                                    or previous_evidence.get("kind") != "EVENT"):
                                raise LedgerError("TERMINAL_EVENT_EVIDENCE_INVALID")
                            previous_identity = _market_event_identity(
                                previous_terms.instrument_id,
                                previous_terms.target_date,
                                previous_evidence.get("event_reference"),
                                previous_evidence,
                            )
                            if previous_identity != event_identity:
                                continue
                            previous_digest = _market_event_facts_digest(previous_evidence)
                            if previous_digest != evidence_digest:
                                raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
                            if previous_order["state"] == "FILLED":
                                consumed_quantity += previous_terms.quantity
                        partial_consumed, prior_capacity_claims = _prior_partial_consumption_for_full_event(
                            s, t, evidence
                        )
                        consumed_quantity += partial_consumed
                        effective_capacity = min([capacity, *prior_capacity_claims])
                        if (
                            prior_capacity_claims
                            and consumed_quantity + t.quantity > effective_capacity
                        ):
                            raise LedgerError("EVENT_REFERENCE_ALREADY_CONSUMED")
                    if partial_mode and t.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION:
                        raise LedgerError("EVENT_ALLOCATION_POLICY_BINDING_MISMATCH")
                    if t.event_allocation_policy_id == SINGLE_ORDER_EVENT_ALLOCATION:
                        if consumed_quantity:
                            raise LedgerError("EVENT_REFERENCE_ALREADY_CONSUMED")
                    elif t.event_allocation_policy_id == DECLARED_CAPACITY_EVENT_ALLOCATION:
                        if not partial_mode and consumed_quantity + t.quantity > effective_capacity:
                            raise LedgerError("EVENT_REFERENCE_ALREADY_CONSUMED")
                    else:
                        raise LedgerError("EVENT_ALLOCATION_POLICY_BINDING_MISMATCH")
                elif kind == "NO_EVENT":
                    if partial_mode and _partial_progress_for(o)["event_observations"]:
                        raise LedgerError("NO_EVENT_COVERAGE_CONFLICT")
                    try:
                        coverage_start = instant(evidence["coverage_start"])
                        coverage_end = instant(evidence["coverage_end"])
                    except (KeyError, TypeError, ValueError, LedgerError):
                        raise LedgerError("NO_EVENT_COVERAGE_INVALID") from None
                    if (
                        evidence.get("order_id") != order_id
                        or evidence.get("timing_policy_id") != t.timing_policy_id
                        or evidence.get("execution_policy_digest") != o.get("execution_policy_digest")
                        or coverage_start != instant(o["accepted_at"])
                        or coverage_end != instant(o["freeze_at"])
                        or available_at < coverage_end
                    ):
                        raise LedgerError("NO_EVENT_COVERAGE_INVALID")
                    if reading.lower < instant(o["freeze_at"]):
                        raise LedgerError("EVENT_WINDOW_STILL_OPEN")
            else:
                raise LedgerError("TIMING_POLICY_UNAVAILABLE")
            if kind in {"MISSING", "CONFLICT"}:
                o["state"] = "AWAITING_EVIDENCE" if kind == "MISSING" else "UNRESOLVED"
                o["result"] = {"reason": kind, "evidence": evidence}
                if partial_mode:
                    return {
                        "order_id": order_id,
                        "state": o["state"],
                        "fill_progress": json.loads(canonical(_partial_progress_for(o))),
                    }
                return {"order_id": order_id, "state": o["state"]}
            if partial_mode and kind == "NO_EVENT":
                progress = _partial_progress_for(o)
                _cancel_partial_remainder(o)
                state = "EXPIRED_PARTIAL" if progress["filled_quantity"] else "NO_EVENT"
                result = {
                    "reason": "CLOSED_NO_EVENT",
                    "simulation_closeout_policy_id": t.simulation_closeout_policy_id,
                    "settle_by": t.settle_by,
                    "confirmed_at": reading.upper.isoformat(),
                }
                o.update(state=state, result=result, reserved_cash="0.00")
                receipt = {
                    "order_id": order_id, "state": state, "result": result,
                    "fill_progress": json.loads(canonical(progress)),
                    "must_commit_before": t.settle_by,
                }
                return receipt
            if partial_mode and kind == "EVENT":
                state, result = self._confirm_partial_event(
                    s, o, t, policy, manifest, evidence, reading
                )
                o.update(state=state, result=result)
                receipt = {
                    "order_id": order_id, "state": state, "result": result,
                    "fill_progress": json.loads(canonical(o["fill_progress"])),
                }
                if not daily:
                    receipt["must_commit_before"] = t.settle_by
                return receipt
            if kind == "NO_EVENT":
                state, result = "NO_EVENT", {"reason": "CLOSED_NO_EVENT"}
            elif kind == "EVENT":
                price = money(evidence["price"])
                if price <= 0:
                    raise LedgerError("INVALID_PRICE")
                fee = money(policy.fee(t, price, json.loads(canonical(evidence))))
                gross = price * t.quantity
                spend = gross + fee if t.side == "BUY" else max(Decimal(0), fee - gross)
                price_ok = price <= money(t.limit_price) if t.side == "BUY" else price >= money(t.limit_price)
                result = {"price": str(price), "fees": str(fee), "gross": str(gross)}
                # The total is what the cash movement uses; the named components
                # are what makes it explainable afterwards.  Recorded only when
                # the policy can supply them, so a total-only policy is unchanged.
                breakdown = getattr(policy, "fee_breakdown", None)
                if callable(breakdown):
                    _, lines = breakdown(t, price, json.loads(canonical(evidence)))
                    result["fee_lines"] = {name: str(amount) for name, amount in lines}
                if not price_ok or spend > money(o["reserved_cash"]):
                    state = "NO_FILL"
                    result["reason"] = "PRICE_OR_RESOURCE_BOUND_EXCEEDED"
                else:
                    state = "FILLED"
                    if t.side == "BUY":
                        days = self.calendars[t.calendar_id]
                        future = [d for d in days if d > t.target_date]
                        if not future:
                            raise LedgerError("SETTLEMENT_CALENDAR_MISSING")
                        s["cash"] = str(money(s["cash"]) - gross - fee)
                        s["lots"].append(dict(instrument_id=t.instrument_id, quantity=t.quantity,
                                              sellable_date=future[0], cost=str(gross + fee), order_id=order_id))
                    else:
                        cost = _apply_full_sell_lots(s, o, t)
                        s["cash"] = str(money(s["cash"]) + gross - fee)
                        s["realized_pnl"] = str(Decimal(s["realized_pnl"]) + gross - fee - cost)
            else:
                raise LedgerError("INVALID_EVENT_KIND")
            result.update(evidence=evidence, confirmed_at=reading.upper.isoformat())
            o.update(state=state, result=result, reserved_cash="0.00")
            receipt = {"order_id": order_id, "state": state, "result": result}
            if closeout is not None and state in {"FILLED", "NO_FILL", "NO_EVENT"}:
                receipt["must_commit_before"] = t.settle_by
            return receipt
        return self._command(key, {"action": "CONFIRM", "order_id": order_id, "evidence": evidence}, expected_version, mutate)

    def expire_unfilled(self, key, expected_version, order_id):
        """Atomically close one deadline-enabled order without market evidence."""
        def mutate(s):
            if not s["tail_enabled"]:
                raise LedgerError("TAIL_REVOKED")
            o = s["orders"].get(order_id)
            if not o or o["state"] in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            terms = OrderTerms(**o["terms"])
            if _phase_v2_order(terms):
                raise LedgerError("PHASE_TERMINAL_AUTHORITY_NOT_QUALIFIED")
            policy = self._binding(s, terms)
            manifest = policy.manifest()
            closeout = simulation_closeout_capability(manifest)
            partial = partial_fill_capability(manifest)
            if daily_open_capability(manifest) is not None:
                raise LedgerError("DAILY_AWAIT_COMPLETE_BAR")
            if (terms.fill_policy_id is None) != (partial is None):
                raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
            if partial is not None and terms.fill_policy_id != partial["policy_id"]:
                raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
            if (
                closeout is None
                or terms.simulation_closeout_policy_id != closeout["policy_id"]
                or terms.reference_interval_seconds != closeout["reference_interval_seconds"]
                or terms.settle_by is None
                or instant(terms.settle_by)
                    != simulation_closeout_settle_by(manifest, o["freeze_at"])
            ):
                raise LedgerError("SIMULATION_EXPIRY_NOT_AUTHORIZED")
            expected_digest = hashlib.sha256(canonical(manifest).encode()).hexdigest()
            if o.get("execution_policy_digest") != expected_digest:
                raise LedgerError("EXECUTION_POLICY_DIGEST_MISMATCH")
            reading = self._read_clock(s, require_upper_history=True)
            if reading.lower < instant(terms.settle_by):
                raise LedgerError("SIMULATION_SETTLE_WINDOW_OPEN")
            if o.get("accepted_at") is None:
                raise LedgerError("ACCEPTANCE_TIME_UNVERIFIED")
            progress = o.get("fill_progress")
            _cancel_partial_remainder(o)
            expired_state = (
                "EXPIRED_PARTIAL" if type(progress) is dict and progress["filled_quantity"]
                else "EXPIRED_UNFILLED"
            )
            o.update(
                state=expired_state,
                result={
                    "reason": "SIMULATED_COMMIT_DEADLINE_EXPIRED",
                    "expired_at": reading.upper.isoformat(),
                    "settle_by": terms.settle_by,
                    "simulation_closeout_policy_id": terms.simulation_closeout_policy_id,
                },
                reserved_cash="0.00",
            )
            return {
                "order_id": order_id,
                "state": expired_state,
                "result": json.loads(canonical(o["result"])),
            }
        return self._command(
            key,
            {"action": "EXPIRE_UNFILLED", "order_id": order_id},
            expected_version,
            mutate,
        )
