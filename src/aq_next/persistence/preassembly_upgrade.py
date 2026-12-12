"""Same-user, same-location recovery of an offline preassembly or default sandbox profile.

These bundles never grant V8 migration, transfer, or trading authority.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from enum import Enum
import hashlib
import io
import json
import os
from pathlib import Path, PureWindowsPath
import re
import sqlite3
import tempfile
import time
import uuid
import zipfile

from aq_next.native_installer import NativeInstallError, VERIFIED_PREASSEMBLY_RESEARCH, _open_owned_file
from aq_next.paper_account import PaperAccountError, inspect_initialized_account
from aq_next.paper_account_config import (
    FILE_NAME as ACCOUNT_CONFIG_FILE, MAX_BYTES as ACCOUNT_CONFIG_MAX_BYTES,
    PaperAccountConfigError, inspect_account_configuration,
)
from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.persistence.profile_lease import CHILD_FAMILY_FILE_NAME, LOCK_FILE_NAME, ProfileLease
from aq_next.providers.secret_store import _crypt
from aq_next.runtime_paths import user_data_dir

REFERENCE = re.compile(r"preassembly-backup-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z")
_STORE = "preassembly-upgrade-backups"
_SCHEMA = "AQN-PREASSEMBLY-INPLACE/1"
_SANDBOX_SCHEMA = "AQN-SANDBOX-INPLACE-UPGRADE/1"
_LIMIT = 192 * 1024 * 1024
_RETRY_DELAYS = (0.35, 0.7, 1.2)
_RESEARCH_SOURCE = "mcp-research-sources.sqlite3"
_FILES = frozenset({
    ACCOUNT_CONFIG_FILE, _RESEARCH_SOURCE,
    "paper.sqlite3", "account-review.sqlite3", "strategy-summaries.sqlite3",
    "model-budget.sqlite3", "strategy-workspace.sqlite3",
    "settings.json", "ui-preferences.json", "data-sources.dpapi", "secrets.dpapi",
    "chat-model-services.dpapi", "mcp-secrets.dpapi", "providers.json", "mcp-servers.json",
    "model-service-preset.json",
})
_BROWSER = "webview2-user-data"
_WEIXIN = "personal-weixin"
_WEIXIN_STATE = f"{_WEIXIN}/state.json"
_WEIXIN_CONNECTION = f"{_WEIXIN}/connection.json"
_WEIXIN_MANAGED = f"{_WEIXIN}/managed-runtime"
_WEIXIN_CHANNEL = "openclaw-weixin"
_WEIXIN_RUNTIME = re.compile(rf"{_WEIXIN_MANAGED}/[0-9a-f]{{32}}\Z")
_WEIXIN_GATEWAY = r"[a-z0-9][a-z0-9-]{0,239}-im-bot"
_WEIXIN_ACCOUNT_FILE = re.compile(rf"{_WEIXIN_GATEWAY}(?:\.context-tokens|\.sync)?\.json\Z")
_WEIXIN_RUNTIME_CACHE_DIRS = frozenset({
    "agents", "client", "connector", "control", "home", "media", "state", "tmp", "workspace",
})
_WEIXIN_RUNTIME_CACHE_FILES = frozenset({
    "config-journal-fingerprint.key", "openclaw.json", "openclaw.json.bak",
    "openclaw.json.bak.1", "openclaw.json.bak.2", "openclaw.json.bak.3", "openclaw.json.bak.4",
    f"{_WEIXIN_CHANNEL}/ref-messages.sqlite",
    f"{_WEIXIN_CHANNEL}/ref-messages.sqlite-shm",
    f"{_WEIXIN_CHANNEL}/ref-messages.sqlite-wal",
})
_SANDBOX_ACCOUNT = "sandbox-default"
_SANDBOX_THREAD_ACCOUNT = "sandbox:" + _SANDBOX_ACCOUNT
_SANDBOX_DIR = "local-sandbox-paper"
SANDBOX_LEDGER = f"{_SANDBOX_DIR}/{_SANDBOX_ACCOUNT}.json"
_QUOTE_DIR = f"{_SANDBOX_DIR}/execution-quotes"
_QUOTE_AUTHORIZATION = f"{_QUOTE_DIR}/authorization.json"
_QUOTE_SNAPSHOTS = f"{_QUOTE_DIR}/snapshots"
_QUOTE_SNAPSHOT_FILE = re.compile(
    r"(?:[0-9]{6}\.(?:SH|SZ|BJ)\.json|\.[0-9]{6}\.(?:SH|SZ|BJ)\.json\.[0-9a-f]{32}\.tmp)\Z"
)
_QUOTE_AUTHORIZATION_TEMP = re.compile(r"\.authorization\.json\.[0-9a-f]{32}\.tmp\Z")
_SANDBOX_TEAM = f"{_SANDBOX_DIR}/multi-agent-{_SANDBOX_ACCOUNT}.json"
_RISK_SCANS = f"{_SANDBOX_DIR}/multi-agent-{_SANDBOX_ACCOUNT}.risk-scans.sqlite3"
_SANDBOX_CACHE_DIR = "local-sandbox"
_SANDBOX_CACHE = f"{_SANDBOX_CACHE_DIR}/ashare-directory-cache.json"
_WORKSPACE = "strategy-workspace.sqlite3"
_V3_WORKSPACE = "workspace"
_V3_WORKSPACE_DIRS = frozenset({
    _V3_WORKSPACE, "workspace/memory", "workspace/symbols", "workspace/strategies", "workspace/factors",
})
_V3_DISPATCH_TASKS = "workspace/dispatch_tasks.json"
_DOCUMENTS = "research-documents.sqlite3"
_MODEL_BUDGET = "model-budget.sqlite3"
_MODEL_BUDGET_OWNER = re.compile(r"(?:sandbox-multi-agent|personal-home-chat-settings)(?::[0-9a-f]{24})?\Z")
_SANDBOX_DIRS = frozenset({_SANDBOX_DIR, _SANDBOX_CACHE_DIR, _QUOTE_DIR, _QUOTE_SNAPSHOTS})
_SANDBOX_FILES = frozenset({
    SANDBOX_LEDGER, _SANDBOX_TEAM, _SANDBOX_CACHE, _WORKSPACE, _DOCUMENTS, _MODEL_BUDGET, _RISK_SCANS,
    _QUOTE_AUTHORIZATION,
    f"{_SANDBOX_DIR}/multi-agent-{_SANDBOX_ACCOUNT}-price-rule-history.jsonl",
    "trading-calendar.json",
    "settings.json", "ui-preferences.json", "data-sources.dpapi", "secrets.dpapi",
    "chat-model-services.dpapi", "mcp-secrets.dpapi", "providers.json", "mcp-servers.json",
    "model-service-preset.json",
})


class PreassemblyUpgradeDetail(str, Enum):
    UNKNOWN_PATH = "UNKNOWN_PATH"
    PATH_TYPE_MISMATCH = "PATH_TYPE_MISMATCH"
    ACCOUNT_CONFIGURATION_INVALID = "ACCOUNT_CONFIGURATION_INVALID"
    SANDBOX_LEDGER_INVALID = "SANDBOX_LEDGER_INVALID"
    SANDBOX_TEAM_INVALID = "SANDBOX_TEAM_INVALID"
    WEIXIN_STATE_INVALID = "WEIXIN_STATE_INVALID"
    WEIXIN_CONNECTION_MISSING = "WEIXIN_CONNECTION_MISSING"
    WEIXIN_GATEWAY_INVALID = "WEIXIN_GATEWAY_INVALID"


class PreassemblyUpgradeError(RuntimeError):
    def __init__(self, code: str, detail: PreassemblyUpgradeDetail | None = None):
        super().__init__(code)
        self.code = code
        self.detail = detail


class _QuoteAuthorizationChanged(PreassemblyUpgradeError):
    """Require a new prepare request after the saved quote authorization changes."""


def _fail(code: str, detail: PreassemblyUpgradeDetail | None = None):
    raise PreassemblyUpgradeError("PREASSEMBLY_" + code, detail)


def _root() -> Path:
    if os.name != "nt":
        _fail("WINDOWS_REQUIRED")
    root = Path(user_data_dir()).absolute()
    assert_owned_directory(root)
    return root


def _binding(root: Path) -> list[str]:
    stat = root.stat()
    return [os.path.normcase(str(root.resolve(strict=True))), str(stat.st_dev), str(stat.st_ino)]


def _history(root: Path) -> None:
    # Without a V8 profile_id an existing history cannot be attributed safely.
    for name in ("restore_attempt_history", "profiles"):
        directory = root / name
        if os.path.lexists(directory):
            assert_owned_directory(directory)
            if any(directory.iterdir()):
                _fail("HISTORY_OR_CATALOG_PRESENT")
    if os.path.lexists(root / "accounts.json"):
        _fail("HISTORY_OR_CATALOG_PRESENT")
    backups = root / "profile-backups"
    if os.path.lexists(backups):
        assert_owned_directory(backups)
        if any(p.name != ".schedule-state" for p in backups.iterdir()):
            _fail("BACKUP_HISTORY_PRESENT")
        schedule_dir = backups / ".schedule-state"
        assert_owned_directory(schedule_dir, allow_missing=True)
        binding = hashlib.sha256(os.fsencode(os.path.normcase(str(root / "profile")))).hexdigest()
        schedule = schedule_dir / (binding + ".json")
        if os.path.lexists(schedule):
            state = json.loads(_read(schedule, 64 * 1024))
            if (state["schema"] != "AQN-PROFILE-BACKUP-SCHEDULE/1"
                    or state["profile_binding"] != binding or state["capture_succeeded"] is not False
                    or state["pending_command_key"] is not None or state["last_success_bundle_ref"] is not None
                    or state["bundle_ref"] is not None or state["last_success_at"] is not None):
                _fail("BACKUP_HISTORY_PRESENT")


@contextmanager
def _history_fence(root: Path, *, provision: bool):
    _history(root)
    authority = ProfileCutAuthority.open()
    if not os.path.lexists(authority.root):
        if not provision:
            _fail("AUTHORITY_MISSING")
        authority.initialize()
    with authority.preassembly_empty_history() as identity:
        _history(root)
        yield identity.authority_id


def _weixin_layout(name: str, *, legacy_cache_rules: bool = False) -> str | None:
    if name in {_WEIXIN, _WEIXIN_MANAGED}:
        return "directory"
    if name in {_WEIXIN_STATE, _WEIXIN_CONNECTION}:
        return "file"
    if name == f"{_WEIXIN}/runtime-tools":
        return "cache_directory"
    parts = name.split("/")
    runtime, tail = "/".join(parts[:3]), parts[3:]
    if not _WEIXIN_RUNTIME.fullmatch(runtime):
        return None
    relative = "/".join(tail)
    if relative in {"", _WEIXIN_CHANNEL, f"{_WEIXIN_CHANNEL}/accounts"}:
        return "directory"
    if relative in _WEIXIN_RUNTIME_CACHE_DIRS:
        return "cache_directory"
    if tail[0] == "channel-extension":
        return "directory" if len(tail) == 1 else "asset"
    if relative in _WEIXIN_RUNTIME_CACHE_FILES:
        return "cache_file"
    if not legacy_cache_rules and _qa_safe_rel(relative):
        leaf = tail[-1].casefold()
        if (re.fullmatch(r"openclaw\.json\.bak\.[0-9]+", relative)
                or leaf.endswith((".tmp", ".lock", ".pid", ".log"))
                or (tail[0] == _WEIXIN_CHANNEL and leaf.endswith((".sqlite-wal", ".sqlite-shm")))):
            return "cache_file"
    if relative == f"{_WEIXIN_CHANNEL}/accounts.json" or (
        len(tail) == 3 and tail[:2] == [_WEIXIN_CHANNEL, "accounts"] and _WEIXIN_ACCOUNT_FILE.fullmatch(tail[2])
    ):
        return "file"
    return None


def _safe_name(name: str, *, sandbox: bool) -> bool:
    parts = name.split("/")
    allowed = _SANDBOX_FILES | _SANDBOX_DIRS if sandbox else _FILES
    return _qa_safe_rel(name) and (
        parts[0] == _BROWSER or name in allowed or _weixin_layout(name) in {"directory", "file", "asset"}
        or name.endswith(".sqlite3-wal") and name.removesuffix("-wal") in allowed
        or (parts[0] == _V3_WORKSPACE and not re.search(r'[\x00-\x1f<>|?*"]', name))
    )


def _inventory(profile: Path, *, sandbox: bool = False) -> dict:
    assert_owned_directory(profile)
    result = {}
    stack = [profile]
    while stack:
        for p in stack.pop().iterdir():
            name = p.relative_to(profile).as_posix()
            if name in {LOCK_FILE_NAME, CHILD_FAMILY_FILE_NAME}:
                assert_regular_owned_file(p)
                continue
            weixin_layout = _weixin_layout(name) if name.startswith(_WEIXIN) else None
            if weixin_layout == "cache_directory":
                assert_owned_directory(p)
                continue
            if weixin_layout == "cache_file":
                assert_regular_owned_file(p, allow_missing=True)
                continue
            if name.endswith((".sqlite3-wal", ".sqlite3-shm")):
                base = name[:-4]
                if base in (_SANDBOX_FILES if sandbox else _FILES):
                    if assert_regular_owned_file(profile / base, allow_missing=True) is not None:
                        stat = assert_regular_owned_file(p, allow_missing=True)
                        if stat is None or name.endswith("-shm"):
                            continue
                    else:
                        _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.UNKNOWN_PATH)
            if (sandbox and name == f"{_QUOTE_SNAPSHOTS}/{p.name}"
                    and _QUOTE_SNAPSHOT_FILE.fullmatch(p.name)):
                # A packet or temporary file may disappear during enumeration.
                assert_regular_owned_file(p, allow_missing=True)
                continue
            if sandbox and name == f"{_QUOTE_DIR}/{p.name}" and _QUOTE_AUTHORIZATION_TEMP.fullmatch(p.name):
                _fail("SOURCE_CHANGED")
            if not _safe_name(name, sandbox=sandbox):
                _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.UNKNOWN_PATH)
            directory = (weixin_layout == "directory" or name in _V3_WORKSPACE_DIRS
                         or (sandbox and name in _SANDBOX_DIRS))
            if p.is_dir():
                workspace_directory = name.startswith(_V3_WORKSPACE + "/") and name != _V3_DISPATCH_TASKS
                if (name.split("/")[0] != _BROWSER and weixin_layout != "asset"
                        and not directory and not workspace_directory):
                    _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.PATH_TYPE_MISMATCH)
                stat = assert_owned_directory(p)
                stack.append(p)
                name += "/"
            else:
                if directory:
                    _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.PATH_TYPE_MISMATCH)
                stat = assert_regular_owned_file(p)
            # Directory identity and the recursive inventory detect durable changes.
            size, modified = (0, 0) if name.endswith("/") else (stat.st_size, stat.st_mtime_ns)
            result[name] = (stat.st_dev, stat.st_ino, size, modified)
            if len(result) > 20000:
                _fail("SIZE_LIMIT")
    return result


def _account(profile: Path) -> str:
    setup = inspect_initialized_account(profile)
    if not setup or setup["account"].get("account_type") not in {None, "PAPER_CASH"}:
        _fail("GENESIS_UNVERIFIED")
    # Saving configuration precedes assembly. Verify this file against the
    # genesis account on both the source and the restored copy.
    config = assert_regular_owned_file(profile / ACCOUNT_CONFIG_FILE, allow_missing=True)
    if config is not None:
        if config.st_size > ACCOUNT_CONFIG_MAX_BYTES:
            _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.ACCOUNT_CONFIGURATION_INVALID)
        try:
            inspect_account_configuration(profile)
        except PaperAccountConfigError as exc:
            raise PreassemblyUpgradeError(
                "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.ACCOUNT_CONFIGURATION_INVALID,
            ) from exc
    return setup["account"]["account_id"]


def _check_sqlite(profile: Path, account: str) -> None:
    for name in _FILES:
        path = profile / name
        if name.endswith(".sqlite3") and path.exists():
            if name == _RESEARCH_SOURCE:
                from aq_next.persistence.profile_auxiliary_backup import (
                    ProfileAuxiliaryBackupError, validate_optional_sqlite,
                )

                try:
                    validate_optional_sqlite(path, name)
                except ProfileAuxiliaryBackupError as exc:
                    raise PreassemblyUpgradeError("PREASSEMBLY_SQLITE_INVALID") from exc
                continue
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
                if name in {"account-review.sqlite3", "strategy-summaries.sqlite3"}:
                    from aq_next.persistence.profile_auxiliary_backup import validate_optional_sqlite

                    validate_optional_sqlite(path, name)
                    table = "account_review_reports" if name == "account-review.sqlite3" else "strategy_summaries"
                    if db.execute(f"SELECT 1 FROM {table} WHERE account_id IS NOT ? LIMIT 1", (account,)).fetchone():
                        _fail("ACCOUNT_OWNER_MISMATCH")
                elif name == "model-budget.sqlite3":
                    if db.execute("SELECT 1 FROM budget_grants WHERE account_id IS NOT ? LIMIT 1", (account,)).fetchone():
                        _fail("ACCOUNT_OWNER_MISMATCH")
                elif name == "strategy-workspace.sqlite3":
                    if db.execute("SELECT 1 FROM strategy_versions WHERE state IS NOT 'DRAFT' LIMIT 1").fetchone():
                        _fail("STRATEGY_STATE_UNVERIFIED")
                if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                    _fail("SQLITE_INVALID")


def _sandbox_account(profile: Path, entries: dict) -> str:
    from aq_next.local_sandbox_paper import LocalSandboxStore, SCHEMA as LEDGER_SCHEMA
    from aq_next.sandbox_multi_agent import SCHEMA as TEAM_SCHEMA

    if SANDBOX_LEDGER not in entries:
        # The bridge can be configured before the user first enables the ledger.
        if _WEIXIN_STATE in entries and _SANDBOX_TEAM not in entries:
            return _SANDBOX_ACCOUNT
        _fail("GENESIS_UNVERIFIED")
    detail = PreassemblyUpgradeDetail.SANDBOX_LEDGER_INVALID
    try:
        ledger = json.loads(_read(profile / SANDBOX_LEDGER, _LIMIT))
        if (type(ledger) is not dict or ledger.get("schema") != LEDGER_SCHEMA
                or ledger.get("status") not in {"ACTIVE", "PAUSED", "DISABLED"}
                or type(ledger.get("version")) is not int or ledger["version"] < 1
                or any(type(ledger.get(key)) is not str or re.fullmatch(r"-?\d+\.\d{2}", ledger[key]) is None
                       for key in ("cash", "initial_cash", "reserved_cash", "realized_pnl", "total_fees"))
                or any(type(ledger.get(key)) is not shape for key, shape in (
                    ("positions", dict), ("orders", list), ("fills", list),
                    ("events", list), ("command_receipts", dict),
                ))):
            _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
        if ledger.get("account_id") != _SANDBOX_ACCOUNT:
            _fail("ACCOUNT_OWNER_MISMATCH")
        # Validate the saved ledger without advancing its trading day during migration.
        LocalSandboxStore(profile)._validate_loaded_ledger(ledger)
        if _SANDBOX_TEAM in entries:
            detail = PreassemblyUpgradeDetail.SANDBOX_TEAM_INVALID
            team = json.loads(_read(profile / _SANDBOX_TEAM, _LIMIT))
            if (type(team) is not dict or team.get("schema") != TEAM_SCHEMA
                    or type(team.get("autopilot")) is not dict
                    or type(team.get("watchlist_items", {})) is not dict):
                _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
            if team.get("account_id") != _SANDBOX_ACCOUNT:
                _fail("ACCOUNT_OWNER_MISMATCH")
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError) as exc:
        raise PreassemblyUpgradeError("PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED", detail) from exc
    return _SANDBOX_ACCOUNT


def _check_sandbox_sqlite(profile: Path, entries: dict, original_profile: Path) -> None:
    from aq_next.persistence.profile_auxiliary_backup import ProfileAuxiliaryBackupError, validate_optional_sqlite
    from aq_next.providers.budgeted import BudgetStore, verify_profile_backup_connection as verify_budget
    from aq_next.strategy_workspace import verify_profile_backup_connection

    try:
        for name in (_WORKSPACE, _DOCUMENTS, _MODEL_BUDGET, _RISK_SCANS):
            if name not in entries:
                continue
            path = profile / name
            if entries[name][2] > _LIMIT:
                _fail("SIZE_LIMIT")
            if name == _DOCUMENTS:
                validate_optional_sqlite(path, name)
                owner_tables = ("documents",)
            elif name == _WORKSPACE:
                owner_tables = ("home_threads", "home_thread_summaries", "home_account_preferences")
            else:
                owner_tables = ()
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
                deadline = time.monotonic() + 30.0
                db.set_progress_handler(lambda: int(time.monotonic() > deadline), 100_000)
                db.execute("PRAGMA query_only=ON")
                if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                    _fail("SQLITE_INVALID")
                if name == _RISK_SCANS:
                    objects = db.execute("SELECT type,name FROM sqlite_schema").fetchall()
                    columns = [(row[1], row[2], row[5]) for row in db.execute("PRAGMA table_xinfo(scans)")]
                    if objects != [("table", "scans")] or columns != [
                        ("seq", "INTEGER", 1), ("generation", "INTEGER", 0), ("day", "TEXT", 0),
                        ("session", "TEXT", 0), ("gap", "INTEGER", 0), ("payload", "TEXT", 0),
                    ]:
                        _fail("SQLITE_INVALID")
                    for generation, day, payload in db.execute("SELECT generation,day,payload FROM scans"):
                        scan = json.loads(payload)
                        if (not isinstance(scan, dict) or scan.get("ledger_generation") != generation
                                or scan.get("trade_day") != day):
                            _fail("SQLITE_INVALID")
                        if "account_id" in scan and scan["account_id"] != _SANDBOX_ACCOUNT:
                            _fail("ACCOUNT_OWNER_MISMATCH")
                    continue
                if name == _MODEL_BUDGET:
                    proof = verify_budget(
                        db, expected_profile_binding_hash=BudgetStore.profile_binding_hash_for_path(
                            original_profile / _MODEL_BUDGET,
                        ),
                    )
                    if proof["facts"].get("schema_result") != "PASS":
                        _fail("SQLITE_INVALID")
                    if any(kind != "MODEL" or _MODEL_BUDGET_OWNER.fullmatch(account) is None
                           for account, kind in db.execute("SELECT account_id, kind FROM budget_grants")):
                        _fail("ACCOUNT_OWNER_MISMATCH")
                    continue
                if name == _WORKSPACE:
                    proof = verify_profile_backup_connection(db)
                    if (proof["facts"]["workspace_schema_result"] != "PASS"
                            or proof["facts"]["archive_count"] != 0
                            or (proof["result"] != "PASS"
                                and proof["detail_code"] != "PROFILE_BACKUP_ARCHIVE_LAZY_STORE_UNPROVEN")):
                        _fail("SQLITE_INVALID")
                    seed = db.execute(
                        "SELECT version_id,strategy_id,version_no,content,author,state,command_key "
                        "FROM strategy_versions LIMIT 2"
                    ).fetchall()
                    if seed != [("STRATV-000000", "STRAT-DEFAULT", 0, "", "SYSTEM", "DRAFT", "strategy-workspace-bootstrap")]:
                        _fail("STRATEGY_STATE_UNVERIFIED")
                tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
                if name == _WORKSPACE:
                    message_scope = (
                        "session_id NOT IN (SELECT thread_id FROM home_threads)"
                        if "home_threads" in tables else "1"
                    )
                    if (db.execute(f"SELECT 1 FROM strategy_messages WHERE {message_scope} LIMIT 1").fetchone()
                            or db.execute(
                                "SELECT 1 FROM strategy_chat_turns WHERE substr(command_key,1,8) != 'SANDBOX-' LIMIT 1"
                            ).fetchone()):
                        _fail("ACCOUNT_OWNER_MISMATCH")
                for table in owner_tables:
                    if table in tables and db.execute(
                        f"SELECT 1 FROM {table} WHERE account_id IS NOT ? LIMIT 1", (_SANDBOX_THREAD_ACCOUNT,)
                    ).fetchone():
                        _fail("ACCOUNT_OWNER_MISMATCH")
    except (ProfileAuxiliaryBackupError, sqlite3.Error, TypeError, ValueError) as exc:
        raise PreassemblyUpgradeError("PREASSEMBLY_SQLITE_INVALID") from exc


def _check_weixin(profile: Path, entries: dict, account: str) -> None:
    if f"{_WEIXIN}/" not in entries:
        return
    detail = PreassemblyUpgradeDetail.WEIXIN_STATE_INVALID
    if _WEIXIN_STATE not in entries:
        _fail("SOURCE_LAYOUT_UNVERIFIED", detail)

    try:
        state = json.loads(_read(profile / _WEIXIN_STATE, _LIMIT))
        if (type(state) is not dict or state.get("schema") != "AQN-PERSONAL-WEIXIN/1"
                or type(state.get("enabled")) is not bool):
            _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
        account_ids = {account, _SANDBOX_ACCOUNT}
        if state["enabled"]:
            owner = state.get("sandbox_account")
            if owner not in account_ids:
                _fail("ACCOUNT_OWNER_MISMATCH")
            if _WEIXIN_CONNECTION not in entries:
                _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.WEIXIN_CONNECTION_MISSING)
        runtimes = {
            owner: f"{_WEIXIN_MANAGED}/{hashlib.sha256(owner.encode()).hexdigest()[:32]}"
            for owner in account_ids
        }
        for name in entries:
            runtime = name.rstrip("/")
            if _WEIXIN_RUNTIME.fullmatch(runtime) and runtime not in runtimes.values():
                _fail("ACCOUNT_OWNER_MISMATCH")
        gateway = state.get("managed_gateway")
        if state["enabled"] and gateway is not None:
            detail = PreassemblyUpgradeDetail.WEIXIN_GATEWAY_INVALID
            if not isinstance(gateway, str) or not re.fullmatch(_WEIXIN_GATEWAY, gateway):
                _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
            channel = f"{runtimes[state['sandbox_account']]}/{_WEIXIN_CHANNEL}"
            index = f"{channel}/accounts.json"
            credential = f"{channel}/accounts/{gateway}.json"
            if index not in entries or credential not in entries:
                _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
            if json.loads(_read(profile / index, _LIMIT)) != [gateway]:
                _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
            record = json.loads(_read(profile / credential, _LIMIT))
            if type(record) is not dict or not isinstance(record.get("token"), str) or not record["token"].strip():
                _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
            saved_at = record.get("savedAt")
            if not isinstance(saved_at, str) or not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", saved_at,
            ):
                _fail("SOURCE_LAYOUT_UNVERIFIED", detail)
    except (TypeError, ValueError) as exc:
        raise PreassemblyUpgradeError("PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED", detail) from exc


def _validated_account(
    profile: Path, entries: dict, *, sandbox: bool, original_profile: Path, sqlite_profile: Path | None = None,
) -> str:
    sqlite_profile = profile if sqlite_profile is None else sqlite_profile
    if sandbox:
        account = _sandbox_account(profile, entries)
        _check_sandbox_sqlite(sqlite_profile, entries, original_profile)
    else:
        account = _account(sqlite_profile)
        _check_sqlite(sqlite_profile, account)
    _check_weixin(profile, entries, account)
    return account


def _read(path: Path, limit: int) -> bytes:
    with _open_owned_file(path, stage="PRE_UPGRADE_BACKUP") as stream:
        size = os.fstat(stream.fileno()).st_size
        if size > limit:
            _fail("SIZE_LIMIT")
        data = stream.read(size + 1)
        if len(data) != size:
            _fail("SOURCE_CHANGED")
        return data


def _sqlite_wal_bases(entries: dict, *, sandbox: bool) -> set[str]:
    allowed = _SANDBOX_FILES if sandbox else _FILES
    return {name for name in allowed if name.endswith(".sqlite3") and f"{name}-wal" in entries}


def _checkpoint_upgrade_copy(profile: Path, databases: set[str]) -> None:
    for name in sorted(databases):
        with closing(sqlite3.connect((profile / name).as_uri() + "?mode=rw", uri=True)) as db:
            db.execute("SELECT count(*) FROM sqlite_schema").fetchone()
            if (db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] != 0
                    or db.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",)):
                _fail("SQLITE_INVALID")


def _upgrade_copy_databases(profile: Path, entries: dict, *, sandbox: bool) -> set[str]:
    databases = _sqlite_wal_bases(entries, sandbox=sandbox)
    if "paper.sqlite3" in entries and "paper.sqlite3" not in databases:
        with _open_owned_file(profile / "paper.sqlite3", stage="PRE_UPGRADE_BACKUP") as stream:
            if stream.read(20)[18:20] == b"\x02\x02":
                databases.add("paper.sqlite3")
    return databases


def _validate_source(profile: Path, entries: dict, *, sandbox: bool, scratch: Path) -> str:
    wal_bases = _sqlite_wal_bases(entries, sandbox=sandbox)
    # The genesis inspector requires a standalone ledger. A private copy also
    # lets the auxiliary validators see committed WAL rows without opening the source for write.
    if not wal_bases and (sandbox or not any(
        os.path.lexists(profile / f"paper.sqlite3-{suffix}") for suffix in ("wal", "shm")
    )):
        return _validated_account(profile, entries, sandbox=sandbox, original_profile=profile)
    allowed = _SANDBOX_FILES if sandbox else _FILES
    with tempfile.TemporaryDirectory(dir=scratch, prefix=".sqlite-view-") as temp:
        view = Path(temp)
        remaining = _LIMIT
        for name in sorted(entries.keys() & (
            {name for name in allowed if name.endswith(".sqlite3")}
            | {f"{name}-wal" for name in wal_bases} | {ACCOUNT_CONFIG_FILE}
        )):
            raw = _read(profile / name, remaining)
            (view / name).parent.mkdir(exist_ok=True)
            (view / name).write_bytes(raw)
            remaining -= len(raw)
        _checkpoint_upgrade_copy(view, _upgrade_copy_databases(view, entries, sandbox=sandbox))
        return _validated_account(
            profile, entries, sandbox=sandbox, original_profile=profile, sqlite_profile=view,
        )


def _archive(profile, entries, header):
    buffer = io.BytesIO()
    hashes = {}
    total = 0
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
        for name in sorted(entries):
            raw = b"" if name.endswith("/") else _read(profile / name, _LIMIT - total)
            total += len(raw)
            hashes[name] = hashlib.sha256(raw).hexdigest()
            archive.writestr(name, raw)
        archive.writestr("manifest", json.dumps({**header, "sha256": hashes}, sort_keys=True))
    return _crypt(buffer.getvalue(), decrypt=False)


def _unpack(bundle: Path, stage: Path, root: Path, reference: str, authority_id: str) -> None:
    protected = _read(bundle, _LIMIT + 8 * 1024 * 1024)
    with zipfile.ZipFile(io.BytesIO(_crypt(protected, decrypt=True))) as archive:
        header = json.loads(archive.read("manifest"))
        if (header["schema"] not in {_SCHEMA, _SANDBOX_SCHEMA} or header["reference"] != reference
                or header["authority"] != authority_id or header["root"] != _binding(root)):
            _fail("BINDING_MISMATCH")
        sandbox = header["schema"] == _SANDBOX_SCHEMA
        hashes = header["sha256"]
        names = archive.namelist()
        if (len(names) != len(hashes) + 1 or set(names) != set(hashes) | {"manifest"}
                or sum(i.file_size for i in archive.infolist()) > _LIMIT + 4 * 1024 * 1024):
            _fail("ARCHIVE_INVALID")
        for name in sorted(hashes):
            if not _safe_name(name.removesuffix("/"), sandbox=sandbox):
                _fail("ARCHIVE_INVALID")
            path = stage / name
            assert_owned_directory(path.parent)
            raw = archive.read(name)
            if hashlib.sha256(raw).hexdigest() != hashes[name]:
                _fail("ARCHIVE_INVALID")
            if name == f"{_WEIXIN}/":
                from aq_next.personal_weixin import _protect_directory

                _protect_directory(path)
            elif name.endswith("/"):
                path.mkdir()
            else:
                with path.open("xb") as dest:
                    dest.write(raw)
                    dest.flush()
                    os.fsync(dest.fileno())
                # Verify bytes as read from the restored filesystem.
                if hashlib.sha256(_read(path, len(raw))).hexdigest() != hashes[name]:
                    _fail("RESTORE_VERIFY_FAILED")
        entries = _inventory(stage, sandbox=sandbox)
        if set(entries) != set(hashes):
            _fail("RESTORE_VERIFY_FAILED")
        _checkpoint_upgrade_copy(stage, _upgrade_copy_databases(stage, entries, sandbox=sandbox))
        account = _validated_account(stage, entries, sandbox=sandbox, original_profile=root / "profile")
        if account != header["account_id"]:
            _fail("RESTORE_VERIFY_FAILED")


def capture_preassembly_upgrade(
    lease: ProfileLease, *, sandbox: bool = False, _retry_delays: tuple[float, ...] = _RETRY_DELAYS,
) -> dict:
    for delay in (*_retry_delays, None):
        try:
            return _capture_once(lease, sandbox=sandbox)
        except _QuoteAuthorizationChanged:
            raise
        except (PreassemblyUpgradeError, NativeInstallError, PaperAccountError, sqlite3.Error) as exc:
            if delay is None or not _retryable_capture_error(exc):
                raise
        time.sleep(delay)


def _retryable_capture_error(error: BaseException) -> bool:
    if getattr(error, "code", None) in {"PREASSEMBLY_SOURCE_CHANGED", "INSTALL_IO_FAILED"}:
        return True
    cause: BaseException | None = error
    while cause is not None:
        if isinstance(cause, sqlite3.Error):
            code = getattr(cause, "sqlite_errorcode", 0) & 0xFF
            return code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_CANTOPEN}
        if isinstance(cause, OSError) and getattr(cause, "winerror", None) in {32, 33}:
            return True
        cause = cause.__cause__
    return False


def _capture_once(lease: ProfileLease, *, sandbox: bool) -> dict:
    root = _root()
    profile = root / "profile"
    if type(lease) is not ProfileLease or lease.profile_root != profile:
        _fail("BINDING_MISMATCH")
    lease.assert_owner()
    entries = _inventory(profile, sandbox=sandbox)
    account = _validate_source(profile, entries, sandbox=sandbox, scratch=root)
    reference = "preassembly-backup-" + str(uuid.uuid4())
    parent = root / _STORE
    assert_owned_directory(parent, allow_missing=True)
    parent.mkdir(exist_ok=True)
    assert_owned_directory(parent)
    with lease.snapshot_barrier() as cut, _history_fence(root, provision=True) as authority_id:
        lease.assert_snapshot_cut(cut)
        _assert_same_inventory(profile, entries, sandbox=sandbox)
        encrypted = _archive(profile, entries, {
            "schema": _SANDBOX_SCHEMA if sandbox else _SCHEMA, "reference": reference,
            "authority": authority_id, "root": _binding(root), "account_id": account,
        })
        with tempfile.TemporaryDirectory(dir=parent, prefix=".capture-") as temp:
            stage = Path(temp)
            bundle = stage / "protected.bin"
            with bundle.open("xb") as stream:
                stream.write(encrypted)
                stream.flush()
                os.fsync(stream.fileno())
            trial = stage / "roundtrip"
            trial.mkdir()
            _unpack(bundle, trial, root, reference, authority_id)
            _assert_same_inventory(profile, entries, sandbox=sandbox)
            _history(root)
            lease.assert_snapshot_cut(cut)
            bundle.rename(parent / reference)  # Windows rename refuses replacement.
    result = {"status": "succeeded", "can_continue": True, "capture_succeeded": True, "bundle_ref": reference}
    if _RESEARCH_SOURCE in entries:
        result["degraded_prepare_reason"] = VERIFIED_PREASSEMBLY_RESEARCH
    return result


def _assert_same_inventory(profile: Path, entries: dict, *, sandbox: bool) -> None:
    current = _inventory(profile, sandbox=sandbox)
    if current.get(_QUOTE_AUTHORIZATION) != entries.get(_QUOTE_AUTHORIZATION):
        raise _QuoteAuthorizationChanged("PREASSEMBLY_SOURCE_CHANGED")
    if current != entries:
        _fail("SOURCE_CHANGED")


def restore_preassembly_upgrade(bundle: Path) -> None:
    root = _root()
    target = root / "profile"
    bundle = Path(bundle).absolute()
    if bundle.parent != root / _STORE or not REFERENCE.fullmatch(bundle.name):
        _fail("BINDING_MISMATCH")
    if os.path.lexists(target):
        _fail("TARGET_OCCUPIED")
    with _history_fence(root, provision=False) as authority_id, tempfile.TemporaryDirectory(dir=root, prefix=".restore-preassembly-") as temp:
        stage = Path(temp) / "profile"
        stage.mkdir()
        _unpack(bundle, stage, root, bundle.name, authority_id)
        _history(root)
        stage.rename(target)  # One absent-target publish; failed restores publish no files.


_QA_UPGRADE_SCHEMA = "AQN-QA-INPLACE-UPGRADE/1"
_QA_UPGRADE_LIMIT = 512 * 1024 * 1024


def _qa_safe_rel(name: str) -> bool:
    parts = name.split("/")
    return all(
        part not in {"", ".", ".."}
        and not part.endswith((".", " "))
        and not PureWindowsPath(part).is_reserved()
        and "\\" not in part
        and ":" not in part
        for part in parts
    )


def _qa_inventory(profile: Path) -> dict[str, tuple[int, int, int, int]]:
    assert_owned_directory(profile)
    result: dict[str, tuple[int, int, int, int]] = {}
    stack = [profile]
    while stack:
        for p in stack.pop().iterdir():
            name = p.relative_to(profile).as_posix()
            if name in {LOCK_FILE_NAME, CHILD_FAMILY_FILE_NAME} or name == _BROWSER:
                continue
            if name.endswith(("-wal", "-shm", ".tmp")):
                continue
            if not _qa_safe_rel(name):
                _fail("SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.UNKNOWN_PATH)
            if p.is_dir():
                stat = assert_owned_directory(p)
                stack.append(p)
                result[name + "/"] = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
            else:
                stat = assert_regular_owned_file(p)
                result[name] = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
            if len(result) > 20000:
                _fail("SIZE_LIMIT")
    return result


def capture_qa_inplace_upgrade(lease: ProfileLease) -> dict:
    """Safely back up an existing QA profile (assembled or sandboxed) for seamless overwrite upgrade."""
    root = _root()
    profile = root / "profile"
    if type(lease) is not ProfileLease or lease.profile_root != profile:
        _fail("BINDING_MISMATCH")
    lease.assert_owner()
    entries = _qa_inventory(profile)
    reference = "preassembly-backup-" + str(uuid.uuid4())
    parent = root / _STORE
    assert_owned_directory(parent, allow_missing=True)
    parent.mkdir(exist_ok=True)
    assert_owned_directory(parent)
    with lease.snapshot_barrier() as cut:
        lease.assert_snapshot_cut(cut)
        buffer = io.BytesIO()
        hashes: dict[str, str] = {}
        total = 0
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
            for name in sorted(entries):
                raw = b"" if name.endswith("/") else _read(profile / name, _QA_UPGRADE_LIMIT - total)
                total += len(raw)
                hashes[name] = hashlib.sha256(raw).hexdigest()
                archive.writestr(name, raw)
            archive.writestr(
                "manifest",
                json.dumps(
                    {
                        "schema": _QA_UPGRADE_SCHEMA,
                        "reference": reference,
                        "root": _binding(root),
                        "sha256": hashes,
                    },
                    sort_keys=True,
                ),
            )
        encrypted = _crypt(buffer.getvalue(), decrypt=False)
        with tempfile.TemporaryDirectory(dir=parent, prefix=".capture-") as temp:
            bundle = Path(temp) / "protected.bin"
            with bundle.open("xb") as stream:
                stream.write(encrypted)
                stream.flush()
                os.fsync(stream.fileno())
            # Verify round-trip decrypt and every member SHA-256 before publishing.
            with zipfile.ZipFile(io.BytesIO(_crypt(_read(bundle, _QA_UPGRADE_LIMIT + 8 * 1024 * 1024), decrypt=True))) as verify_zip:
                manifest = json.loads(verify_zip.read("manifest"))
                if manifest.get("schema") != _QA_UPGRADE_SCHEMA or manifest.get("reference") != reference:
                    _fail("ARCHIVE_INVALID")
                for name, expected_hash in manifest["sha256"].items():
                    if hashlib.sha256(verify_zip.read(name)).hexdigest() != expected_hash:
                        _fail("RESTORE_VERIFY_FAILED")
            lease.assert_snapshot_cut(cut)
            bundle.rename(parent / reference)
    return {"status": "succeeded", "can_continue": True, "capture_succeeded": True, "bundle_ref": reference}
