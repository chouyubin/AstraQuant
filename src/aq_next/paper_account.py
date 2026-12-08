"""One-time Paper account initialization and read-only recovery.

This module deliberately has no policy, model, scheduler, or broker inputs.  It
recognizes only the exact empty-account history written by the C15 initializer.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from decimal import Decimal, InvalidOperation
from functools import wraps
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from threading import RLock
from urllib.parse import quote
import uuid

from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease


class PaperAccountError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _profile_lease_commit(method):
    """Keep initialization, staging cleanup, publish, and ledger commit in one Lease gate."""

    @wraps(method)
    def guarded(profile: Path, profile_lease: ProfileLease | None = None, *args, **kwargs):
        if type(profile_lease) is not ProfileLease:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_REQUIRED")
        try:
            resolved_profile = Path(profile).expanduser().absolute().resolve(strict=True)
            leased_profile = Path(profile_lease.profile_root).resolve(strict=True)
        except (OSError, RuntimeError, ValueError) as exc:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_PROFILE_MISMATCH") from exc
        if resolved_profile != leased_profile:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_PROFILE_MISMATCH")
        with profile_lease.commit_operation():
            return method(resolved_profile, profile_lease, *args, **kwargs)

    return guarded


def _profile_lease_kw_commit(method):
    """Lease-gate a helper whose required Lease is an explicit keyword."""

    @wraps(method)
    def guarded(profile: Path, *args, **kwargs):
        profile_lease = kwargs.get("profile_lease")
        if type(profile_lease) is not ProfileLease:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_REQUIRED")
        try:
            resolved_profile = Path(profile).expanduser().absolute().resolve(strict=True)
            leased_profile = Path(profile_lease.profile_root).resolve(strict=True)
        except (OSError, RuntimeError, ValueError) as exc:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_PROFILE_MISMATCH") from exc
        if resolved_profile != leased_profile:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_PROFILE_MISMATCH")
        try:
            profile_lease.assert_store_path(resolved_profile / "paper.sqlite3")
        except Exception as exc:
            raise PaperAccountError("PAPER_ACCOUNT_PATH_UNTRUSTED") from exc
        with profile_lease.commit_operation():
            return method(resolved_profile, *args, **kwargs)

    return guarded


def _profile_paths_lease_commit(method):
    """Gate an atomic publication whose two exact targets belong to the Lease."""

    @wraps(method)
    def guarded(staging: Path, target: Path, *, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise PaperAccountError("PAPER_ACCOUNT_LEASE_REQUIRED")
        with profile_lease.commit_operation():
            profile_lease.assert_store_path(staging)
            profile_lease.assert_store_path(target)
            return method(staging, target, profile_lease=profile_lease)

    return guarded


_INITIAL_CASH = re.compile(r"^(?:0|[1-9][0-9]{0,17})\.[0-9]{2}$")
_ACCOUNT_ID = re.compile(r"^paper-account-[0-9a-f]{32}$")
_TABLE_COLUMNS = {
    "state": (("id", "INTEGER", 0, 1), ("body", "TEXT", 1, 0)),
    "commands": (
        ("key", "TEXT", 0, 1),
        ("body", "TEXT", 1, 0),
        ("result", "TEXT", 1, 0),
    ),
    "audit": (
        ("seq", "INTEGER", 0, 1),
        ("body", "TEXT", 1, 0),
        ("previous", "TEXT", 1, 0),
        ("digest", "TEXT", 1, 0),
    ),
    "account_setup": (
        ("id", "INTEGER", 0, 1),
        ("schema", "TEXT", 1, 0),
        ("status", "TEXT", 1, 0),
        ("command_key", "TEXT", 0, 0),
        ("request", "TEXT", 0, 0),
        ("account_id", "TEXT", 0, 0),
        ("digest", "TEXT", 1, 0),
    ),
}
_SETUP_SCHEMA = "AQN-PAPER-ACCOUNT-SETUP@1"
_SETUP_STAGING_NAME = ".paper-account-setup.pending.sqlite3"
_PROFILE_LOCKS_GUARD = RLock()
_PROFILE_LOCKS: dict[str, RLock] = {}
_STATE_FIELDS = {
    "account_id",
    "cash",
    "initial_cash",
    "version",
    "new_enabled",
    "tail_enabled",
    "read_enabled",
    "hard_lock",
    "origin",
    "orders",
    "lots",
    "realized_pnl",
    "policy_bindings",
    "calendar_bindings",
}
# The C15 initializer writes exactly ``_STATE_FIELDS``.  After an authorized
# action the trusted ledger persists additional bookkeeping on the same state
# row: the observed clock bounds and, for a pre-upper-bound schema, a permanent
# marker.  Identity inspection must recognise those ledger-owned fields while
# still rejecting anything the ledger itself would never write.  A transient
# ``pending_commit`` is deliberately excluded so a profile mid-durability-
# recovery is not advertised as a clean, complete identity.
_EVOLVED_STATE_FIELDS = _STATE_FIELDS | {
    "last_clock_lower",
    "last_clock_upper",
    "clock_upper_history_unknown",
}


def validate_initial_cash(value: object) -> str:
    if type(value) is not str or _INITIAL_CASH.fullmatch(value) is None:
        raise PaperAccountError("INITIAL_CASH_INVALID")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise PaperAccountError("INITIAL_CASH_INVALID") from exc
    if not parsed.is_finite() or parsed <= 0:
        raise PaperAccountError("INITIAL_CASH_INVALID")
    return value


def validate_command_key(value: object) -> str:
    if type(value) is not str or not value or len(value) > 256:
        raise PaperAccountError("ACCOUNT_INITIALIZATION_KEY_REQUIRED")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise PaperAccountError("ACCOUNT_INITIALIZATION_KEY_REQUIRED") from exc
    return value


def _request(initial_cash: str) -> dict[str, str]:
    return {"action": "INITIALIZE_ACCOUNT", "initial_cash": initial_cash}


def _credit_request(initial_cash: str, policy_digest: str) -> dict[str, str]:
    return {
        "action": "INITIALIZE_CREDIT_ACCOUNT", "account_type": "PAPER_CREDIT",
        "initial_cash": initial_cash, "policy_digest": policy_digest,
    }


def _receipt(account_id: str, initial_cash: str) -> dict[str, object]:
    return {
        "status": "INITIALIZED",
        "account_id": account_id,
        "initial_cash": initial_cash,
        "version": 0,
    }


def _credit_receipt(account_id: str, initial_cash: str, policy_digest: str) -> dict[str, object]:
    return {
        "status": "INITIALIZED", "account_id": account_id,
        "account_type": "PAPER_CREDIT", "initial_cash": initial_cash,
        "policy_digest": policy_digest,
        "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED", "version": 0,
    }


def _setup_digest(
    status: str,
    command_key: str | None,
    request: str | None,
    account_id: str | None,
) -> str:
    body = canonical(
        {
            "account_id": account_id,
            "command_key": command_key,
            "request": request,
            "schema": _SETUP_SCHEMA,
            "status": status,
        }
    )
    return hashlib.sha256(body.encode()).hexdigest()


@contextmanager
def profile_initialization_lock(profile: Path):
    key = os.path.normcase(str(Path(profile).resolve(strict=True)))
    with _PROFILE_LOCKS_GUARD:
        lock = _PROFILE_LOCKS.setdefault(key, RLock())
    with lock:
        yield


def _summary(state: dict[str, object], timing_pending=()) -> dict[str, object]:
    result = json.loads(canonical(state))
    # This reader also serves evolved accounts before the runtime is opened.
    # An accepted order still reserves cash after a restart.
    try:
        PaperLedgerStore._check(result)
        result["available_cash"] = (
            None if result.get("account_type") == "PAPER_CREDIT"
            else str(PaperLedgerStore._available(result))
        )
        if result.get("account_type") == "PAPER_CREDIT":
            result["execution_status"] = "CREDIT_NOT_CONNECTED"
    except (LedgerError, KeyError, TypeError, AttributeError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID") from exc
    result["timing_pending"] = list(timing_pending)
    if result.get("hard_lock") or result["timing_pending"] or not result.get("read_enabled"):
        result["available_cash"] = None
        result["execution_status"] = "RECOVERY_REQUIRED"
    return result


def _readonly_connection(path: Path) -> sqlite3.Connection:
    uri_path = quote(path.resolve(strict=True).as_posix(), safe="/:")
    # A normal read-only connection participates in SQLite locking.  immutable=1
    # would ignore a committed WAL and can therefore return a stale balance.
    db = sqlite3.connect(f"file:{uri_path}?mode=ro", uri=True, timeout=5)
    db.execute("PRAGMA query_only=ON")
    return db


def _sidecar_present(path: Path) -> bool:
    return any(os.path.lexists(Path(str(path) + suffix)) for suffix in ("-journal", "-wal", "-shm"))


def _database_marker(stat_result: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        stat_result.st_dev,
        stat_result.st_ino,
        stat_result.st_size,
        stat_result.st_mtime_ns,
        stat_result.st_ctime_ns,
    )


def _validate_schema(db: sqlite3.Connection) -> None:
    objects = {
        (kind, name, table)
        for kind, name, table in db.execute(
            "SELECT type,name,tbl_name FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_autoindex_%'"
        )
    }
    if objects != {("table", name, name) for name in _TABLE_COLUMNS}:
        raise PaperAccountError("PAPER_ACCOUNT_SCHEMA_INVALID")
    for table, expected in _TABLE_COLUMNS.items():
        actual = tuple(
            (name, column_type.upper(), not_null, primary_key)
            for _column_id, name, column_type, not_null, _default, primary_key
            in db.execute(f"PRAGMA table_info({table})")
        )
        if actual != expected:
            raise PaperAccountError("PAPER_ACCOUNT_SCHEMA_INVALID")


def _decode_canonical(raw: object, code: str) -> dict[str, object]:
    if type(raw) is not str:
        raise PaperAccountError(code)
    try:
        value = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise PaperAccountError(code) from exc
    if type(value) is not dict or canonical(value) != raw:
        raise PaperAccountError(code)
    return value


def _inspect_account_setup(profile: Path) -> dict[str, object]:
    profile = Path(profile).resolve(strict=True)
    path = profile / "paper.sqlite3"
    try:
        assert_owned_directory(profile)
        database_stat = assert_sqlite_owned_paths(path, allow_missing=True)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_PATH_UNTRUSTED") from exc
    if database_stat is None:
        return {"status": "ABSENT"}
    if _sidecar_present(path):
        raise PaperAccountError("PAPER_ACCOUNT_SIDECAR_PRESENT")
    before = _database_marker(database_stat)
    try:
        with closing(_readonly_connection(path)) as db:
            if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
                raise PaperAccountError("PAPER_ACCOUNT_INTEGRITY_INVALID")
            _validate_schema(db)
            state_rows = db.execute("SELECT id,body FROM state").fetchall()
            command_rows = db.execute("SELECT key,body,result FROM commands").fetchall()
            audit_rows = db.execute(
                "SELECT seq,body,previous,digest FROM audit ORDER BY seq"
            ).fetchall()
            setup_rows = db.execute(
                "SELECT id,schema,status,command_key,request,account_id,digest "
                "FROM account_setup"
            ).fetchall()
    except PaperAccountError:
        raise
    except (OSError, sqlite3.Error) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_STORAGE_UNAVAILABLE") from exc
    try:
        after_stat = assert_sqlite_owned_paths(path)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_PATH_UNTRUSTED") from exc
    after = _database_marker(after_stat)
    if _sidecar_present(path) or before != after:
        raise PaperAccountError("PAPER_ACCOUNT_CHANGED_DURING_READ")
    if len(setup_rows) != 1:
        raise PaperAccountError("PAPER_ACCOUNT_HISTORY_INVALID")

    setup_id, setup_schema, setup_status, setup_key, setup_request, setup_account, setup_digest = setup_rows[0]
    if setup_id != 1 or setup_schema != _SETUP_SCHEMA:
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    if setup_status == "EMPTY":
        if (
            setup_key is not None
            or setup_request is not None
            or setup_account is not None
            or setup_digest != _setup_digest("EMPTY", None, None, None)
            or state_rows
            or command_rows
            or audit_rows
        ):
            raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
        return {"status": "EMPTY"}
    if setup_status != "COMPLETE":
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    if len(state_rows) != 1 or state_rows[0][0] != 1 or len(command_rows) != 1 or len(audit_rows) != 1:
        raise PaperAccountError("PAPER_ACCOUNT_HISTORY_INVALID")

    state = _decode_canonical(state_rows[0][1], "PAPER_ACCOUNT_STATE_INVALID")
    command_key, request_raw, result_raw = command_rows[0]
    request = _decode_canonical(request_raw, "PAPER_ACCOUNT_COMMAND_INVALID")
    receipt = _decode_canonical(result_raw, "PAPER_ACCOUNT_COMMAND_INVALID")
    if type(command_key) is not str:
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    validate_command_key(command_key)
    credit = request.get("action") == "INITIALIZE_CREDIT_ACCOUNT"
    if credit:
        if set(request) != {"action", "account_type", "initial_cash", "policy_digest"}:
            raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
        if request["account_type"] != "PAPER_CREDIT":
            raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    elif set(request) != {"action", "initial_cash"} or request.get("action") != "INITIALIZE_ACCOUNT":
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    initial_cash = validate_initial_cash(request.get("initial_cash"))
    account_id = receipt.get("account_id")
    if type(account_id) is not str or _ACCOUNT_ID.fullmatch(account_id) is None:
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    expected_receipt = (
        _credit_receipt(account_id, initial_cash, request["policy_digest"])
        if credit else _receipt(account_id, initial_cash)
    )
    if receipt != expected_receipt:
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    if (
        setup_key != command_key
        or setup_request != request_raw
        or setup_account != account_id
        or setup_digest
        != _setup_digest("COMPLETE", command_key, request_raw, account_id)
    ):
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    if credit:
        try:
            PaperLedgerStore._check_credit_genesis(state)
        except (LedgerError, KeyError, TypeError, ValueError) as exc:
            raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID") from exc
        if (
            state["account_id"] != account_id
            or state["initial_cash"] != initial_cash
            or state["policy_binding"]["policy_digest"] != request["policy_digest"]
        ):
            raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
    elif set(state) != _STATE_FIELDS or state != {
        "account_id": account_id,
        "cash": initial_cash,
        "initial_cash": initial_cash,
        "version": 0,
        "new_enabled": False,
        "tail_enabled": True,
        "read_enabled": True,
        "hard_lock": False,
        "origin": "PAPER_DEFAULT",
        "orders": {},
        "lots": [],
        "realized_pnl": "0.00",
        "policy_bindings": {},
        "calendar_bindings": {},
    }:
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")

    seq, audit_raw, previous, digest = audit_rows[0]
    audit = _decode_canonical(audit_raw, "PAPER_ACCOUNT_AUDIT_INVALID")
    command = {"key": command_key, "body": request_raw, "result": result_raw}
    expected_audit = {
        "action": "INITIALIZE_CREDIT" if credit else "INITIALIZE",
        "details": ({
            "account_id": account_id, "account_type": "PAPER_CREDIT",
            "policy_digest": request["policy_digest"],
            "origin": "PAPER_DEFAULT", "command": command,
        } if credit else {"account_id": account_id, "origin": "PAPER_DEFAULT", "command": command}),
        "version": 0,
        "state_hash": hashlib.sha256(canonical(state).encode()).hexdigest(),
    }
    if (
        seq != 1
        or previous != "0" * 64
        or digest != hashlib.sha256((previous + audit_raw).encode()).hexdigest()
        or audit != expected_audit
    ):
        raise PaperAccountError("PAPER_ACCOUNT_AUDIT_INVALID")
    return {
        "status": "COMPLETE",
        "command_key": command_key,
        "request": request,
        "receipt": receipt,
        "account": _summary(state),
    }


def inspect_account_setup(profile: Path) -> dict[str, object]:
    """Return ABSENT, EMPTY, or a verified COMPLETE account.

    Uses read-only SQLite after releasing a known dual hard-link staging
    alias left by a POSIX publish that linked successfully but failed to
    unlink. That recovery does not alter account history bytes.
    """
    return _inspect_account_setup(profile)


def inspect_initialized_account(profile: Path) -> dict[str, object] | None:
    """Read a completed empty account without opening SQLite for writing."""
    setup = _inspect_account_setup(profile)
    return setup if setup["status"] == "COMPLETE" else None


def inspect_account_identity(profile: Path) -> dict[str, object] | None:
    """Read same-account identity after authorized evolution (bind/orders).

    Unlike inspect_initialized_account, this accepts version > 0 and non-empty
    policy_bindings. It still requires a COMPLETE C15 setup row, PAPER_DEFAULT
    origin, and stable account_id/initial_cash. Does not open SQLite for write.
    """
    profile = Path(profile).resolve(strict=True)
    path = profile / "paper.sqlite3"
    try:
        assert_owned_directory(profile)
        database_stat = assert_sqlite_owned_paths(path, allow_missing=True)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_PATH_UNTRUSTED") from exc
    if database_stat is None:
        return None
    if _sidecar_present(path):
        raise PaperAccountError("PAPER_ACCOUNT_SIDECAR_PRESENT")
    before = _database_marker(database_stat)
    empty = False
    try:
        with closing(_readonly_connection(path)) as db:
            db.execute("BEGIN")
            if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
                raise PaperAccountError("PAPER_ACCOUNT_INTEGRITY_INVALID")
            _validate_schema(db)
            setup_rows = db.execute(
                "SELECT id,schema,status,command_key,request,account_id,digest FROM account_setup"
            ).fetchall()
            if len(setup_rows) != 1:
                raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
            (
                setup_id,
                setup_schema,
                setup_status,
                setup_key,
                setup_request,
                setup_account,
                setup_digest,
            ) = setup_rows[0]
            if setup_id != 1 or setup_schema != _SETUP_SCHEMA:
                raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
            if setup_status == "EMPTY":
                history_counts = tuple(
                    db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                    for table in ("state", "audit", "commands")
                )
                if (
                    setup_key is not None
                    or setup_request is not None
                    or setup_account is not None
                    or setup_digest != _setup_digest("EMPTY", None, None, None)
                    or history_counts != (0, 0, 0)
                ):
                    raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
                empty = True
                state = None
                timing_pending = []
                setup_command = None
            elif setup_status == "COMPLETE":
                state = PaperLedgerStore._load(db)
                timing_pending = [
                    key
                    for key, raw in db.execute("SELECT key,result FROM commands")
                    if _decode_canonical(raw, "PAPER_ACCOUNT_COMMAND_INVALID").get("timing_status")
                    == "PENDING_DURABILITY_CHECK"
                ]
                setup_command = db.execute(
                    "SELECT body,result FROM commands WHERE key=?", (setup_key,)
                ).fetchone()
            else:
                raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    except PaperAccountError:
        raise
    except LedgerError as exc:
        raise PaperAccountError("PAPER_ACCOUNT_LEDGER_INVALID") from exc
    except (OSError, sqlite3.Error, PathGuardError, TypeError, ValueError, KeyError, AttributeError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_STORAGE_UNAVAILABLE") from exc

    try:
        after_stat = assert_sqlite_owned_paths(path)
    except (OSError, PathGuardError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_PATH_UNTRUSTED") from exc
    if _sidecar_present(path) or before != _database_marker(after_stat):
        raise PaperAccountError("PAPER_ACCOUNT_CHANGED_DURING_READ")
    if empty:
        return None

    if type(setup_key) is not str or type(setup_request) is not str or type(setup_digest) is not str:
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    validate_command_key(setup_key)
    if type(setup_account) is not str or _ACCOUNT_ID.fullmatch(setup_account) is None:
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    try:
        expected_setup_digest = _setup_digest("COMPLETE", setup_key, setup_request, setup_account)
    except UnicodeError as exc:
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID") from exc
    if setup_digest != expected_setup_digest:
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    if setup_command is None:
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")

    assert state is not None
    if state.get("account_type") == "PAPER_CREDIT":
        request = _decode_canonical(setup_request, "PAPER_ACCOUNT_COMMAND_INVALID")
        if (set(request) != {"action", "account_type", "initial_cash", "policy_digest"}
                or request.get("action") != "INITIALIZE_CREDIT_ACCOUNT"
                or request.get("account_type") != "PAPER_CREDIT"):
            raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
        initial_cash = validate_initial_cash(request.get("initial_cash"))
        policy_digest = request.get("policy_digest")
        command_request = _decode_canonical(
            setup_command[0], "PAPER_ACCOUNT_COMMAND_INVALID",
        )
        command_receipt = _decode_canonical(
            setup_command[1], "PAPER_ACCOUNT_COMMAND_INVALID",
        )
        if (command_request != request
                or command_receipt != _credit_receipt(
                    setup_account, initial_cash, policy_digest,
                )
                or state.get("account_id") != setup_account
                or state.get("initial_cash") != initial_cash
                or state.get("policy_binding", {}).get("policy_digest") != policy_digest):
            raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
        if not state.get("read_enabled"):
            raise PaperAccountError("PAPER_ACCOUNT_READ_REVOKED")
        return {
            "status": "COMPLETE",
            "command_key": setup_key,
            "request": request,
            "receipt": command_receipt,
            "account": _summary(state, timing_pending),
            "evolved": (
                state.get("version", 0) > 0
                or bool(state.get("policy_bindings"))
                or bool(state.get("calendar_bindings"))
                or "credit_short_state" in state
            ),
        }
    if set(state) - _EVOLVED_STATE_FIELDS or not {
        "account_id",
        "initial_cash",
        "cash",
        "version",
        "origin",
        "policy_bindings",
        "calendar_bindings",
    }.issubset(state):
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
    if state["origin"] != "PAPER_DEFAULT":
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
    if state["account_id"] != setup_account:
        raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")
    if type(state["version"]) is not int or state["version"] < 0:
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
    if type(state["policy_bindings"]) is not dict or type(state["calendar_bindings"]) is not dict:
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
    request = _decode_canonical(setup_request, "PAPER_ACCOUNT_COMMAND_INVALID")
    if set(request) != {"action", "initial_cash"} or request.get("action") != "INITIALIZE_ACCOUNT":
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    initial_cash = validate_initial_cash(request.get("initial_cash"))
    if str(state["initial_cash"]) != initial_cash:
        raise PaperAccountError("PAPER_ACCOUNT_STATE_INVALID")
    command_request = _decode_canonical(setup_command[0], "PAPER_ACCOUNT_COMMAND_INVALID")
    command_receipt = _decode_canonical(setup_command[1], "PAPER_ACCOUNT_COMMAND_INVALID")
    if command_request != request or command_receipt != _receipt(setup_account, initial_cash):
        raise PaperAccountError("PAPER_ACCOUNT_COMMAND_INVALID")
    if not state.get("read_enabled"):
        raise PaperAccountError("PAPER_ACCOUNT_READ_REVOKED")
    return {
        "status": "COMPLETE",
        "command_key": setup_key,
        "request": request,
        "account": _summary(state, timing_pending),
        "evolved": state["version"] > 0 or bool(state["policy_bindings"]) or bool(state["calendar_bindings"]),
    }


def _empty_database_bytes() -> bytes:
    db = sqlite3.connect(":memory:", isolation_level=None)
    try:
        db.execute("BEGIN IMMEDIATE")
        for statement in (
            "CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL)",
            "CREATE TABLE commands(key TEXT PRIMARY KEY, body TEXT NOT NULL, result TEXT NOT NULL)",
            "CREATE TABLE audit(seq INTEGER PRIMARY KEY, body TEXT NOT NULL, previous TEXT NOT NULL, digest TEXT NOT NULL)",
            """CREATE TABLE account_setup(
                id INTEGER PRIMARY KEY CHECK(id=1),
                schema TEXT NOT NULL,
                status TEXT NOT NULL,
                command_key TEXT,
                request TEXT,
                account_id TEXT,
                digest TEXT NOT NULL
            )""",
        ):
            db.execute(statement)
        db.execute(
            "INSERT INTO account_setup VALUES(1,?,'EMPTY',NULL,NULL,NULL,?)",
            (_SETUP_SCHEMA, _setup_digest("EMPTY", None, None, None)),
        )
        db.commit()
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise PaperAccountError("PAPER_ACCOUNT_PREPARE_INVALID")
        return db.serialize()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()


def _is_ordinary_regular(value: os.stat_result) -> bool:
    if stat.S_ISLNK(value.st_mode) or not stat.S_ISREG(value.st_mode):
        return False
    attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    if attribute and getattr(value, "st_file_attributes", 0) & attribute:
        return False
    return True


@_profile_lease_kw_commit
def _remove_owned_staging(
    profile: Path,
    path: Path,
    identity: tuple[int, int],
    *,
    profile_lease: ProfileLease,
) -> None:
    """Remove only the staging name for a known inode this attempt owns.

    Accepts st_nlink 1 or 2 so a POSIX publication that linked successfully
    but failed to unlink can still release its staging alias. Unknown inodes
    and non-ordinary shapes are left untouched.
    """
    try:
        profile_lease.assert_store_path(path)
        current = path.lstat()
    except (FileNotFoundError, OSError):
        return
    if (current.st_dev, current.st_ino) != identity:
        return
    if not _is_ordinary_regular(current):
        return
    if current.st_nlink not in (1, 2):
        return
    try:
        path.unlink()
    except OSError:
        pass


@_profile_lease_kw_commit
def _release_known_publish_alias(profile: Path, *, profile_lease: ProfileLease) -> bool:
    """Release a dual hard-link staging alias left by POSIX publish recovery.

    Acts only when paper.sqlite3 and the reserved staging name are the same
    ordinary inode with exactly two links and the staging bytes equal the
    known empty schema. Returns True when the staging alias was released.
    """
    path = profile / "paper.sqlite3"
    staging = profile / _SETUP_STAGING_NAME
    try:
        # Ask about the files before asking the Lease about them.  The staging
        # alias is normally already gone, and ``assert_store_path`` refuses a
        # path whose bound entry disappeared -- it raises ProfileLeaseError, not
        # FileNotFoundError -- so probing first would make the "nothing to
        # release" branch below unreachable.  The guard still runs on the paths
        # that do exist, which is the only case where this helper can unlink.
        target_stat = path.lstat()
        staging_stat = staging.lstat()
        profile_lease.assert_store_path(path)
        profile_lease.assert_store_path(staging)
    except (FileNotFoundError, OSError):
        return False
    if not _is_ordinary_regular(target_stat) or not _is_ordinary_regular(staging_stat):
        return False
    if (target_stat.st_dev, target_stat.st_ino) != (
        staging_stat.st_dev,
        staging_stat.st_ino,
    ):
        return False
    if target_stat.st_nlink != 2:
        return False
    try:
        if staging.read_bytes() != _empty_database_bytes():
            return False
        staging.unlink()
    except OSError:
        return False
    return True


@_profile_paths_lease_commit
def _publish_staging(
    staging: Path,
    target: Path,
    *,
    profile_lease: ProfileLease,
) -> None:
    """Publish without replacement on Windows and other supported hosts."""
    profile_lease.assert_store_path(staging)
    profile_lease.assert_store_path(target)
    if os.name == "nt":
        # Windows rename fails when the destination already exists.
        os.rename(staging, target)
        return
    # POSIX rename replaces an existing destination, so use an atomic
    # no-replace hard-link publication and immediately release the staging
    # name. The final target again has exactly one link.
    os.link(staging, target)
    staging.unlink()


@_profile_lease_commit
def _prepare_empty_database(
    profile: Path,
    profile_lease: ProfileLease,
    publish_guard,
) -> None:
    path = profile / "paper.sqlite3"
    staging = profile / _SETUP_STAGING_NAME
    staging_identity = None
    created_this_attempt = False
    descriptor = -1
    try:
        assert_owned_directory(profile)
        _release_known_publish_alias(profile, profile_lease=profile_lease)
        if assert_sqlite_owned_paths(path, allow_missing=True) is not None:
            raise PaperAccountError("PAPER_ACCOUNT_CREATE_RACE")
        serialized = _empty_database_bytes()
        existing_staging = assert_regular_owned_file(staging, allow_missing=True)
        if existing_staging is not None:
            # A complete crash-surviving staging database is reusable. Unknown
            # bytes are preserved and block setup rather than being overwritten.
            if staging.read_bytes() != serialized:
                raise PaperAccountError("PAPER_ACCOUNT_STAGING_UNTRUSTED")
            staging_identity = (existing_staging.st_dev, existing_staging.st_ino)
        else:
            descriptor = os.open(
                staging,
                os.O_WRONLY
                | os.O_CREAT
                | os.O_EXCL
                | getattr(os, "O_BINARY", 0),
                0o600,
            )
            # Arm ownership as soon as O_EXCL create succeeds so a later
            # fstat/write failure still cleans this attempt's inode.
            created_this_attempt = True
            try:
                opened = os.fstat(descriptor)
                staging_identity = (opened.st_dev, opened.st_ino)
            except OSError:
                try:
                    current = staging.lstat()
                    staging_identity = (current.st_dev, current.st_ino)
                except OSError:
                    staging_identity = None
                raise
            remaining = memoryview(serialized)
            while remaining:
                written = os.write(descriptor, remaining)
                if written <= 0:
                    raise OSError("staging write made no progress")
                remaining = remaining[written:]
            os.fsync(descriptor)
            os.close(descriptor)
            descriptor = -1
            current = assert_regular_owned_file(staging)
            if (current.st_dev, current.st_ino) != staging_identity:
                raise PaperAccountError("PAPER_ACCOUNT_STAGING_CHANGED")
            if staging.read_bytes() != serialized:
                raise PaperAccountError("PAPER_ACCOUNT_STAGING_INVALID")

        publish_guard()
        if assert_sqlite_owned_paths(path, allow_missing=True) is not None:
            raise PaperAccountError("PAPER_ACCOUNT_CREATE_RACE")
        try:
            _publish_staging(staging, path, profile_lease=profile_lease)
        except FileExistsError as exc:
            raise PaperAccountError("PAPER_ACCOUNT_CREATE_RACE") from exc
        staging_identity = None
        created_this_attempt = False
        assert_sqlite_owned_paths(path)
    except PaperAccountError:
        raise
    except (OSError, sqlite3.Error, PathGuardError) as exc:
        raise PaperAccountError("PAPER_ACCOUNT_STORAGE_UNAVAILABLE") from exc
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        # Only this attempt's newly created inode may be cleaned on failure.
        # A reused crash-surviving staging is left for the next attempt.
        if created_this_attempt:
            if staging_identity is not None:
                _remove_owned_staging(
                    profile,
                    staging,
                    staging_identity,
                    profile_lease=profile_lease,
                )
            else:
                # O_EXCL create whose inode identity could not be recovered:
                # the path still belongs to this attempt.
                try:
                    staging.unlink()
                except OSError:
                    pass


@_profile_lease_commit
def initialize_account(
    profile: Path,
    profile_lease: ProfileLease,
    *,
    command_key: object,
    initial_cash: object,
    precommit_guard,
    fault=None,
    account_type: str = "PAPER_CASH",
    credit_policy=None,
) -> dict[str, object]:
    """Create or replay the sole empty-account initialization receipt."""
    if type(profile_lease) is not ProfileLease:
        raise PaperAccountError("PAPER_ACCOUNT_LEASE_REQUIRED")
    profile_lease.assert_owner()
    profile = Path(profile).resolve(strict=True)
    if profile_lease.profile_root.resolve() != profile:
        raise PaperAccountError("PAPER_ACCOUNT_LEASE_PROFILE_MISMATCH")
    key = validate_command_key(command_key)
    cash = validate_initial_cash(initial_cash)
    if account_type == "PAPER_CREDIT":
        from dataclasses import fields
        from aq_next.execution.credit_contract import (
            CreditPolicy, credit_policy_from_config, initial_credit_state,
        )

        if credit_policy is None:
            raise PaperAccountError("CREDIT_POLICY_REQUIRED")
        # Validate the complete policy before creating even an empty profile DB.
        try:
            preview = initial_credit_state(
                account_id="paper-account-" + "0" * 32,
                initial_cash=cash, policy=credit_policy,
            ).persisted()
        except (TypeError, ValueError) as exc:
            raise PaperAccountError("CREDIT_POLICY_INVALID") from exc
        requested = _credit_request(cash, preview["policy_binding"]["policy_digest"])
        manifest = preview["policy_binding"]["manifest"]
        # The caller may still hold (and low-level mutate) its frozen object.
        # Hand the ledger an independently reconstructed, validated snapshot.
        credit_policy = credit_policy_from_config({
            field.name: manifest[field.name] for field in fields(CreditPolicy)
        })
    elif account_type == "PAPER_CASH" and credit_policy is None:
        requested = _request(cash)
    else:
        raise PaperAccountError("ACCOUNT_TYPE_INVALID")
    with profile_initialization_lock(profile):
        # Recovery of the one recognized hard-link staging alias is a mutation,
        # so it occurs only under this exact Lease commit gate. Account
        # inspection remains side-effect free.
        _release_known_publish_alias(profile, profile_lease=profile_lease)
        setup = _inspect_account_setup(profile)
        if setup["status"] == "COMPLETE":
            if setup["command_key"] != key:
                raise PaperAccountError("ACCOUNT_ALREADY_INITIALIZED")
            if setup["request"] != requested:
                raise PaperAccountError("ACCOUNT_INITIALIZATION_IDEMPOTENCY_CONFLICT")
            return json.loads(canonical(setup["receipt"]))
        if setup["status"] == "ABSENT":
            _prepare_empty_database(profile, profile_lease, precommit_guard)
            setup = _inspect_account_setup(profile)
        if setup["status"] != "EMPTY":
            raise PaperAccountError("PAPER_ACCOUNT_SETUP_INVALID")

        account_id = "paper-account-" + uuid.uuid4().hex
        request_raw = canonical(requested)
        marker = (
            _SETUP_SCHEMA,
            _setup_digest("EMPTY", None, None, None),
            _setup_digest("COMPLETE", key, request_raw, account_id),
        )
        store = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={},
            profile_lease=profile_lease, fault=fault
        )
        try:
            if account_type == "PAPER_CREDIT":
                return store.initialize_credit(
                    account_id, cash, policy=credit_policy, command_key=key,
                    guard=precommit_guard, setup_marker=marker,
                )
            return store.initialize(
                account_id,
                cash,
                origin="PAPER_DEFAULT",
                command_key=key,
                guard=precommit_guard,
                setup_marker=marker,
            )
        except LedgerError as exc:
            raise PaperAccountError(str(exc)) from exc


__all__ = [
    "PaperAccountError",
    "initialize_account",
    "inspect_account_identity",
    "inspect_account_setup",
    "inspect_initialized_account",
    "profile_initialization_lock",
    "validate_command_key",
    "validate_initial_cash",
]
