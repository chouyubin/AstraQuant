"""Portable, sandbox-only handoff for a fresh profile on another machine.

The offline ZIP contains default sandbox history, its account-scoped workspace,
and notes. It never includes Paper data, model credentials, or personal Weixin
state. Conversation and note contents are not encrypted; hashes detect damage,
not a maliciously rewritten manifest.
"""
from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import uuid
import zipfile

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_lease import ProfileLease

SCHEMA = "AQN-SANDBOX-TRANSFER/1"
ACCOUNT = "sandbox-default"
THREAD_ACCOUNT = "sandbox:sandbox-default"
LEDGER = "local-sandbox-paper/sandbox-default.json"
TEAM = "local-sandbox-paper/multi-agent-sandbox-default.json"
WORKSPACE = "strategy-workspace.sqlite3"
DOCUMENTS = "research-documents.sqlite3"
RULE_HISTORY = "local-sandbox-paper/multi-agent-sandbox-default-price-rule-history.jsonl"
CALENDAR = "trading-calendar.json"
_ALLOWED = frozenset({LEDGER, TEAM, WORKSPACE, DOCUMENTS, RULE_HISTORY, CALENDAR})
_PAPER_ONLY = frozenset({
    "paper-profile.json", "paper.sqlite3", "paper-account-config.json",
    "paper-account-assembly.json", "paper-session.sqlite3", "paper-risk.sqlite3",
})
_MAX_FILE = 192 * 1024 * 1024
_MAX_BUNDLE = 512 * 1024 * 1024
_STORAGE_WARNING = "明文档案：仅保存在自己控制的安全本地介质。勿放进网盘、共享位置或发送给他人。"
_REF = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z")


class SandboxTransferError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _fail(code: str):
    raise SandboxTransferError("SANDBOX_TRANSFER_" + code)


def _json(raw: bytes, code="ARCHIVE_INVALID") -> dict:
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SandboxTransferError("SANDBOX_TRANSFER_" + code) from exc
    if type(value) is not dict:
        _fail(code)
    return value


def _path(root: Path, relative: str) -> Path:
    path = root / Path(*relative.split("/"))
    return path


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _stop_source(profile: Path, lease: ProfileLease, *, transfer_id: str, exported_at: str) -> None:
    if any(os.path.lexists(profile / name) for name in _PAPER_ONLY):
        _fail("PAPER_PROFILE_REFUSED")
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    sandbox = LocalSandboxStore(profile, ACCOUNT)
    state = sandbox._load_unlocked()
    if not isinstance(state, dict) or state.get("account_id") != ACCOUNT:
        _fail("DEFAULT_SANDBOX_REQUIRED")
    team = SandboxMultiAgentStore(profile, ACCOUNT)
    if team.status().get("account_id") != ACCOUNT:
        _fail("DEFAULT_SANDBOX_REQUIRED")
    prior_control = team.status().get("transfer_control")
    if isinstance(prior_control, dict) and prior_control.get("state") in {"RETIRED", "RECEIVED_MANUAL"}:
        _fail("REACQUIRE_REQUIRED")
    if state.get("status") != "DISABLED":
        sandbox.pause()
    team.update_config({"autopilot": {"enabled": False, "execution_mode": "SEMI_AUTO"}})
    team.mark_sandbox_transfer({
        "state": "RETIRED", "transfer_id": transfer_id, "account_id": ACCOUNT,
        "exported_at": exported_at, "old_device_may_still_run": True,
        "requires_explicit_reacquire": True,
    })

    if os.path.lexists(profile / "personal-weixin"):
        from aq_next.personal_weixin import PersonalWeixin

        service = PersonalWeixin(profile, lease)
        try:
            service.manage("disable", {}, "http://127.0.0.1:1", ACCOUNT, lambda: {})
            service._write(service.connection_file, {})
        finally:
            if not service.close():
                _fail("WEIXIN_SHUTDOWN_INCOMPLETE")


def _sqlite_snapshot(path: Path) -> bytes:
    if not os.path.lexists(path):
        return b""
    assert_regular_owned_file(path)
    if path.stat().st_size > _MAX_FILE:
        _fail("SIZE_LIMIT")
    try:
        uri = path.as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=10)) as source:
            with closing(sqlite3.connect(":memory:")) as snapshot:
                source.backup(snapshot)
                raw = snapshot.serialize()
    except sqlite3.Error as exc:
        raise SandboxTransferError("SANDBOX_TRANSFER_SQLITE_INVALID") from exc
    if len(raw) > _MAX_FILE:
        _fail("SIZE_LIMIT")
    return raw


def _workspace_checks(profile: Path, files: dict[str, bytes]) -> dict:
    from aq_next.persistence.preassembly_upgrade import (
        _check_sandbox_sqlite, _sandbox_account,
    )

    entries = {}
    for name, raw in files.items():
        if name.endswith(".sqlite3"):
            path = _path(profile, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
            stat = path.stat()
            entries[name] = (stat.st_dev, stat.st_ino, len(raw), stat.st_mtime_ns)
    try:
        _check_sandbox_sqlite(profile, entries, profile)
    except Exception as exc:
        _fail("ACCOUNT_SCOPE_INVALID")

    if DOCUMENTS in entries:
        with closing(sqlite3.connect(f"file:{_path(profile, DOCUMENTS).as_posix()}?mode=ro&immutable=1", uri=True)) as db:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
            if "documents" in tables and db.execute(
                "SELECT 1 FROM documents WHERE account_id IS NOT ? LIMIT 1", (THREAD_ACCOUNT,),
            ).fetchone():
                _fail("ACCOUNT_SCOPE_INVALID")
            if "document_chunks" in tables and db.execute(
                "SELECT 1 FROM document_chunks WHERE account_id IS NOT ? LIMIT 1", (THREAD_ACCOUNT,),
            ).fetchone():
                _fail("ACCOUNT_SCOPE_INVALID")

    facts = {"threads": 0, "messages": 0, "knowledge_notes": 0}
    if WORKSPACE in entries:
        with closing(sqlite3.connect(f"file:{_path(profile, WORKSPACE).as_posix()}?mode=ro&immutable=1", uri=True)) as db:
            facts["threads"] = db.execute(
                "SELECT COUNT(*) FROM home_threads WHERE account_id=?", (THREAD_ACCOUNT,),
            ).fetchone()[0]
            facts["messages"] = db.execute(
                "SELECT COUNT(*) FROM strategy_messages m JOIN home_threads t ON t.thread_id=m.session_id "
                "WHERE t.account_id=?", (THREAD_ACCOUNT,),
            ).fetchone()[0]
            span = db.execute(
                "SELECT MIN(m.created_at), MAX(m.created_at) FROM strategy_messages m "
                "JOIN home_threads t ON t.thread_id=m.session_id WHERE t.account_id=?", (THREAD_ACCOUNT,),
            ).fetchone()
            facts["conversation_span"] = list(span) if span else [None, None]
    if DOCUMENTS in entries:
        with closing(sqlite3.connect(f"file:{_path(profile, DOCUMENTS).as_posix()}?mode=ro&immutable=1", uri=True)) as db:
            if "documents" in {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}:
                facts["knowledge_notes"] = db.execute(
                    "SELECT COUNT(*) FROM documents WHERE account_id=?", (THREAD_ACCOUNT,),
                ).fetchone()[0]
    if RULE_HISTORY in files:
        try:
            rows = [json.loads(line) for line in files[RULE_HISTORY].splitlines() if line.strip()]
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SandboxTransferError("SANDBOX_TRANSFER_RULE_HISTORY_INVALID") from exc
        if any(type(row) is not dict or not row.get("id") or not row.get("rule_id") for row in rows):
            _fail("RULE_HISTORY_INVALID")
        facts["price_rule_history_rows"] = len(rows)
    else:
        facts["price_rule_history_rows"] = 0
    return facts


def _validate_files(profile: Path, files: dict[str, bytes]) -> dict:
    from aq_next.local_sandbox_paper import SCHEMA as LEDGER_SCHEMA, LocalSandboxStore
    from aq_next.sandbox_multi_agent import SCHEMA as TEAM_SCHEMA

    if LEDGER not in files or TEAM not in files:
        _fail("DEFAULT_SANDBOX_REQUIRED")
    ledger = _json(files[LEDGER], "LEDGER_INVALID")
    team = _json(files[TEAM], "TEAM_INVALID")
    if (ledger.get("schema") != LEDGER_SCHEMA or ledger.get("account_id") != ACCOUNT
            or ledger.get("status") not in {"ACTIVE", "PAUSED", "DISABLED"}
            or type(ledger.get("orders")) is not list or type(ledger.get("fills")) is not list
            or type(ledger.get("positions")) is not dict):
        _fail("LEDGER_INVALID")
    if (team.get("schema") != TEAM_SCHEMA or team.get("account_id") != ACCOUNT
            or type(team.get("watchlist_items")) is not dict or type(team.get("price_rules")) is not list
            or type(team.get("autopilot")) is not dict):
        _fail("TEAM_INVALID")
    control = team.get("transfer_control")
    if control is not None and (not isinstance(control, dict) or control.get("account_id") != ACCOUNT
                                or not _REF.fullmatch(str(control.get("transfer_id") or ""))):
        _fail("TRANSFER_CONTROL_INVALID")
    # Validate the same projection the desktop will read before trusting data.
    ledger_path = _path(profile, LEDGER)
    team_path = _path(profile, TEAM)
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ledger_path.write_bytes(files[LEDGER])
    team_path.write_bytes(files[TEAM])
    try:
        LocalSandboxStore(profile, ACCOUNT)._project(ledger)
        entries = {}
        for name, raw in files.items():
            path = _path(profile, name)
            if name.endswith(".sqlite3"):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
            elif name not in {LEDGER, TEAM}:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
            stat = path.stat()
            entries[name] = (stat.st_dev, stat.st_ino, len(raw), stat.st_mtime_ns)
        from aq_next.persistence.preassembly_upgrade import _sandbox_account
        if _sandbox_account(profile, entries) != ACCOUNT:
            _fail("DEFAULT_SANDBOX_REQUIRED")
    except Exception as exc:
        if isinstance(exc, SandboxTransferError):
            raise
        raise SandboxTransferError("SANDBOX_TRANSFER_LEDGER_INVALID") from exc
    facts = _workspace_checks(profile, files)
    facts.update({
        "orders": len(ledger["orders"]), "fills": len(ledger["fills"]),
        "positions": len(ledger["positions"]),
        "watchlist_items": len(team["watchlist_items"]),
        "price_rules": len(team.get("price_rules") or []),
    })
    fill_times = [row.get("filled_at") for row in ledger["fills"] if isinstance(row.get("filled_at"), (int, float))]
    if fill_times:
        facts["fill_span"] = [min(fill_times), max(fill_times)]
    return facts


def _portable_team(raw):
    team = _json(raw, "TEAM_INVALID")
    # Grants are local authorization, not research history. Older bundles
    # cannot carry authorization into the destination either.
    team.pop("cloud_grant", None)
    team["cloud_grants"] = []
    return team


def _read_source(profile: Path, lease: ProfileLease) -> dict[str, bytes]:
    files = {}
    for name in (LEDGER, TEAM):
        path = _path(profile, name)
        if name == TEAM and not os.path.lexists(path):
            from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
            raw = json.dumps(SandboxMultiAgentStore(profile, ACCOUNT)._load_unlocked()).encode("utf-8")
            files[name] = json.dumps(_portable_team(raw), ensure_ascii=False).encode("utf-8")
            continue
        assert_regular_owned_file(path)
        if path.stat().st_size > _MAX_FILE:
            _fail("SIZE_LIMIT")
        raw = path.read_bytes()
        files[name] = json.dumps(_portable_team(raw), ensure_ascii=False).encode("utf-8") if name == TEAM else raw
    for name in (WORKSPACE, DOCUMENTS):
        raw = _sqlite_snapshot(_path(profile, name))
        if raw:
            files[name] = raw
    for name in (RULE_HISTORY, CALENDAR):
        path = _path(profile, name)
        if os.path.lexists(path):
            assert_regular_owned_file(path)
            if path.stat().st_size > _MAX_FILE:
                _fail("SIZE_LIMIT")
            files[name] = path.read_bytes()
    return files


def export_sandbox_profile(profile_root: str | os.PathLike[str], bundle_path: str | os.PathLike[str]) -> dict:
    profile = Path(profile_root).expanduser().absolute()
    bundle = Path(bundle_path).expanduser().absolute()
    assert_owned_directory(profile)
    assert_owned_directory(bundle.parent)
    if os.path.lexists(bundle):
        _fail("BUNDLE_EXISTS")
    if any(os.path.lexists(profile / name) for name in _PAPER_ONLY):
        _fail("PAPER_PROFILE_REFUSED")
    try:
        lease = ProfileLease.acquire(profile)
    except Exception as exc:
        raise SandboxTransferError("SANDBOX_TRANSFER_PROFILE_BUSY") from exc
    try:
        transfer_id = str(uuid.uuid4())
        exported_at = datetime.now(timezone.utc).isoformat()
        with lease.snapshot_barrier() as cut:
            lease.assert_snapshot_cut(cut)
            files = _read_source(profile, lease)
        with tempfile.TemporaryDirectory(prefix="aqn-sandbox-transfer-validate-") as temporary_validation:
            facts = _validate_files(Path(temporary_validation), files)
        records = {name: {"size": len(raw), "sha256": _sha(raw)} for name, raw in files.items()}
        manifest = {
            "schema": SCHEMA, "account_id": ACCOUNT, "transfer_id": transfer_id, "captured_at": exported_at,
            "target_state": "PAUSED_MANUAL", "wechat": "REBIND_REQUIRED",
            "contains_unencrypted_conversations": True, "storage_use": "PRIVATE_LOCAL_MEDIA",
            "execution_exclusivity_established": False, "files": records, "facts": facts,
        }
        if sum(len(raw) for raw in files.values()) > _MAX_BUNDLE:
            _fail("SIZE_LIMIT")
        temporary = bundle.with_name(bundle.name + "." + secrets_token() + ".tmp")
        try:
            fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0), 0o600)
            with os.fdopen(fd, "wb") as stream:
                with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED, compresslevel=3) as archive:
                    for name, raw in sorted(files.items()):
                        archive.writestr(name, raw)
                    archive.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, sort_keys=True).encode("utf-8"))
            assert_regular_owned_file(temporary)
            if temporary.stat().st_size > _MAX_BUNDLE:
                _fail("SIZE_LIMIT")
            if os.path.lexists(bundle):
                _fail("BUNDLE_EXISTS")
            _stop_source(profile, lease, transfer_id=transfer_id, exported_at=exported_at)
            temporary.rename(bundle)
        finally:
            if os.path.lexists(temporary):
                temporary.unlink()
    finally:
        lease.close()
    return {"status": "EXPORTED", "bundle": str(bundle), "facts": manifest["facts"],
            "transfer_id": manifest["transfer_id"], "exported_at": manifest["captured_at"],
            "target_state": "PAUSED_MANUAL", "wechat": "REBIND_REQUIRED",
            "encrypted": False, "storage_warning": _STORAGE_WARNING,
            "execution_exclusivity_established": False, "old_source": "PAUSED_AUTOPILOT_OFF_WECHAT_DISABLED"}


def secrets_token() -> str:
    return uuid.uuid4().hex


def _read_bundle(bundle: Path) -> tuple[dict, dict[str, bytes]]:
    assert_regular_owned_file(bundle)
    if bundle.stat().st_size > _MAX_BUNDLE:
        _fail("SIZE_LIMIT")
    try:
        with zipfile.ZipFile(bundle) as archive:
            infos = archive.infolist()
            names = [item.filename for item in infos]
            if (len(names) != len(set(names)) or "manifest.json" not in names
                    or set(names) - (_ALLOWED | {"manifest.json"})
                    or sum(item.file_size for item in infos) > _MAX_BUNDLE
                    or any(item.file_size > _MAX_FILE for item in infos)):
                _fail("ARCHIVE_INVALID")
            manifest = _json(archive.read("manifest.json"))
            if (manifest.get("schema") != SCHEMA or manifest.get("account_id") != ACCOUNT
                    or not _REF.fullmatch(manifest.get("transfer_id", ""))):
                _fail("ARCHIVE_INVALID")
            records = manifest.get("files")
            if type(records) is not dict or set(records) != set(names) - {"manifest.json"}:
                _fail("ARCHIVE_INVALID")
            files = {name: archive.read(name) for name in records}
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        raise SandboxTransferError("SANDBOX_TRANSFER_ARCHIVE_INVALID") from exc
    if not files:
        _fail("ARCHIVE_INVALID")
    for name, raw in files.items():
        record = records.get(name)
        if (type(record) is not dict or record.get("size") != len(raw)
                or record.get("sha256") != _sha(raw)):
            _fail("ARCHIVE_INVALID")
    return manifest, files


def import_sandbox_profile(bundle_path: str | os.PathLike[str], target_root: str | os.PathLike[str]) -> dict:
    bundle = Path(bundle_path).expanduser().absolute()
    target = Path(target_root).expanduser().absolute()
    manifest, files = _read_bundle(bundle)
    parent = target.parent
    if assert_owned_directory(parent, allow_missing=True) is None:
        parent.mkdir(parents=True)
    assert_owned_directory(parent)
    if os.path.lexists(target):
        _fail("TARGET_OCCUPIED")
    if target == bundle or target == bundle.parent:
        _fail("TARGET_INVALID")
    stage = parent / (".sandbox-import-" + uuid.uuid4().hex)
    stage.mkdir(mode=0o700)
    lease = None
    published = False
    try:
        lease = ProfileLease.acquire(stage)
        for name, raw in files.items():
            path = _path(stage, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            if os.path.lexists(path):
                _fail("TARGET_OCCUPIED")
            path.write_bytes(raw)
        # Transfers never resume unattended automation on the destination.
        ledger = _json(files[LEDGER], "LEDGER_INVALID")
        was_paused = ledger.get("status") == "PAUSED"
        ledger["status"] = "PAUSED"
        ledger["version"] = int(ledger.get("version", 1)) + (not was_paused)
        path = _path(stage, LEDGER)
        path.write_text(json.dumps(ledger, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        team = _portable_team(files[TEAM])
        team["autopilot"]["enabled"] = False
        team["autopilot"]["execution_mode"] = "SEMI_AUTO"
        team["transfer_control"] = {
            "state": "RECEIVED_MANUAL", "transfer_id": manifest["transfer_id"],
            "account_id": ACCOUNT, "exported_at": manifest["captured_at"],
            "imported_at": datetime.now(timezone.utc).isoformat(),
            "old_device_may_still_run": True, "requires_explicit_reacquire": True,
        }
        if "personal-weixin" in (p.name for p in stage.iterdir()):
            _fail("WEIXIN_MUST_REBIND")
        _path(stage, TEAM).write_text(json.dumps(team, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        staged_files = {name: _path(stage, name).read_bytes() for name in files}
        with tempfile.TemporaryDirectory(prefix="aqn-sandbox-transfer-cold-") as temporary_validation:
            facts = _validate_files(Path(temporary_validation), staged_files)
        if facts != manifest.get("facts"):
            _fail("HISTORY_MISMATCH")
        lease.close()
        lease = None
        _cold_manual_target(stage, manifest["transfer_id"])
        if os.path.lexists(target):
            _fail("TARGET_OCCUPIED")
        from aq_next.persistence.profile_restore_stage import _publish_no_replace
        _publish_no_replace(stage, target)
        published = True
    finally:
        if lease is not None:
            lease.close()
        if not published and os.path.lexists(stage):
            import shutil
            shutil.rmtree(stage)
    return {"status": "IMPORTED", "target": str(target), "facts": facts,
            "transfer_id": manifest["transfer_id"],
            "target_state": "PAUSED_MANUAL", "wechat": "REBIND_REQUIRED",
            "encrypted": False, "storage_warning": _STORAGE_WARNING,
            "execution_exclusivity_established": False, "activation_decision": "COLD_VALIDATED_PAUSED",
            "old_source_may_still_run": True,
            "requires_explicit_reacquire": True}


def _cold_manual_target(stage, transfer_id):
    """Cold-open before making any target directory visible."""
    from aq_next.local_sandbox_paper import LocalSandboxStore, chat_projection
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    if (stage / "personal-weixin").exists():
        _fail("WEIXIN_MUST_REBIND")
    with ProfileLease.acquire(stage), chat_projection():
        cold_ledger = LocalSandboxStore(stage, ACCOUNT).status()
        cold_team = SandboxMultiAgentStore(stage, ACCOUNT).status()
        control = cold_team.get("transfer_control") or {}
        if (cold_ledger["status"] != "PAUSED" or cold_team["autopilot"]["enabled"]
                or cold_team["autopilot"]["execution_mode"] != "SEMI_AUTO"
                or control.get("state") != "RECEIVED_MANUAL" or control.get("transfer_id") != transfer_id
                or control.get("old_device_may_still_run") is not True
                or control.get("requires_explicit_reacquire") is not True):
            _fail("COLD_REOPEN_FAILED")


def reacquire_sandbox_execution(profile_root: str | os.PathLike[str], transfer_id: str) -> dict:
    profile = Path(profile_root).expanduser().absolute()
    if not _REF.fullmatch(transfer_id):
        _fail("REACQUIRE_INVALID")
    try:
        lease = ProfileLease.acquire(profile)
    except Exception as exc:
        raise SandboxTransferError("SANDBOX_TRANSFER_PROFILE_BUSY") from exc
    try:
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
        state = SandboxMultiAgentStore(profile, ACCOUNT).reacquire_transfer_execution(
            transfer_id, acknowledge_possible_dual_run=True,
        )
    except Exception as exc:
        raise SandboxTransferError("SANDBOX_TRANSFER_REACQUIRE_INVALID") from exc
    finally:
        lease.close()
    control = state.get("transfer_control") or {}
    if control.get("state") != "REACQUIRED" or state["autopilot"]["enabled"]:
        _fail("REACQUIRE_VERIFY_FAILED")
    return {"status": "REACQUIRED_MANUAL", "transfer_id": transfer_id,
            "account_id": ACCOUNT, "autopilot_enabled": False,
            "possible_dual_run_acknowledged": True, "execution_exclusivity_established": False,
            "activation_decision": "REACQUIRED_MANUAL_ONLY"}


def cli_main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) == 2 and args[0] == "--sandbox-transfer-export":
        from aq_next.runtime_paths import profile_dir
        result = export_sandbox_profile(profile_dir(), args[1])
    elif len(args) == 2 and args[0] == "--sandbox-transfer-import":
        from aq_next.runtime_paths import profile_dir
        result = import_sandbox_profile(args[1], profile_dir())
    elif len(args) == 2 and args[0] == "--sandbox-transfer-reacquire":
        from aq_next.runtime_paths import profile_dir
        result = reacquire_sandbox_execution(profile_dir(), args[1])
    else:
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0
