from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import shutil

import pytest

from aq_next.runtime import ApplicationRuntimeError
from test_paper_session import _accept, _event, _persistent, _recover, _research_one
from test_runtime_chain import VirtualClock, model_server


def _sqlite_file_identity(database: Path) -> dict[str, object]:
    identity: dict[str, object] = {}
    for suffix in ("", "-wal", "-shm", "-journal"):
        path = Path(f"{database}{suffix}")
        key = path.name
        if not path.exists():
            identity[key] = {"exists": False}
            continue
        stat = path.stat()
        identity[key] = {
            "exists": True,
            "size": stat.st_size,
            "mtime_ns": stat.st_mtime_ns,
            "sha256": sha256(path.read_bytes()).hexdigest(),
        }
    return identity


def _profile_database_identity(profile: Path) -> dict[str, dict[str, object]]:
    return {
        "ledger": _sqlite_file_identity(profile / "paper.sqlite3"),
        "session": _sqlite_file_identity(profile / "paper-session.sqlite3"),
    }


def test_ledger_only_rollback_recovery_rejects_without_mutating_ledger_or_session(
    model_server, tmp_path,
):
    server, url = model_server
    task_id = "rollback-immutability"
    server.actions[task_id] = "BUY"
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    backup = tmp_path / "ledger-after-accept.sqlite3"
    observation_path = tmp_path / "ledger-session-rollback-observation.json"
    error: ApplicationRuntimeError | None = None
    before: dict[str, dict[str, object]] | None = None
    after: dict[str, dict[str, object]] | None = None
    try:
        _snapshot, result = _research_one(runtime, task_id)
        accepted = _accept(runtime, result, "2026-09-15")
        shutil.copy2(profile / "paper.sqlite3", backup)

        clock.value = "2026-09-15T16:01:00+08:00"
        runtime.confirm(task_id, accepted["order_id"], _event("2026-09-15"))

        # Recreate the known Ledger-only rollback while retaining the real
        # persisted Session confirmation produced by runtime.confirm above.
        shutil.copy2(backup, profile / "paper.sqlite3")
        before = _profile_database_identity(profile)
        try:
            _recover(profile, snapshots, client, policy, clock, lease)
        except ApplicationRuntimeError as exc:
            error = exc
        after = _profile_database_identity(profile)
    finally:
        lease.close()

    observation = {
        "schema": "AQN-SESSION-ROLLBACK-IMMUTABILITY-OBSERVATION/1",
        "scenario": "confirmed Session retained while Ledger restored to post-accept state",
        "profile": str(profile),
        "database_files": ["paper.sqlite3", "paper-session.sqlite3"],
        "captured_companions": ["-wal", "-shm", "-journal"],
        "recovery_error_code": error.code if error is not None else None,
        "recovery_error": str(error) if error is not None else None,
        "before": before,
        "after": after,
    }
    observation_path.write_text(
        json.dumps(observation, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )

    assert before is not None and after is not None
    assert error is not None, "recovery accepted a Session confirmation whose Ledger command was rolled back"
    assert error.code == "PAPER_SESSION_RECOVERY_FAILED"
    assert str(error) == (
        "PAPER_SESSION_RECOVERY_FAILED: ledger state rolled back or diverged: "
        "persisted confirmation has no matching Ledger command"
    )
    assert before == after, f"recovery rejection changed Ledger or Session files; evidence: {observation_path}"
