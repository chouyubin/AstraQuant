from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import zipfile
from zoneinfo import ZoneInfo

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from sandbox_book_fixture import fill_at_book


def _seed_profile(profile: Path):
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence.document_library import DocumentLibrary
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    profile.mkdir(parents=True)
    sandbox = LocalSandboxStore(profile, "sandbox-default")
    sandbox.enable(initial_cash="250000.00")
    fills = []
    for index in range(4):
        result = fill_at_book(sandbox, {
            "symbol": "600519.SH", "side": "BUY", "quantity": 100,
            "limit_price": "10.00", "reference_price": "10.00",
            "command_key": f"transfer-seed-{index}",
        }, price="10.00")
        assert result["status"] == "FILLED"
        fills.append(result["fill"]["fill_id"])
    ledger = json.loads(sandbox.path.read_text(encoding="utf-8"))
    now = datetime.now(timezone.utc)
    for index, fill in enumerate(ledger["fills"]):
        moment = now - timedelta(days=120 * (3 - index))
        fill["filled_at"] = moment.timestamp()
        order = next(row for row in ledger["orders"] if row["order_id"] == fill["order_id"])
        order["created_at"] = moment.isoformat()
        order["filled_at"] = moment.timestamp()
    sandbox.path.write_text(json.dumps(ledger, ensure_ascii=False), encoding="utf-8")

    team = SandboxMultiAgentStore(profile, "sandbox-default")
    team.add_watchlist_items([{"symbol": "601899.SH", "name": "紫金矿业"}])
    team.create_price_rule({
        "symbol": "601899.SH", "condition": "BELOW", "threshold": "9.00",
        "action": "ALERT", "max_triggers": 2,
        "valid_until": datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat(),
        "session_id": "seed-session", "command_key": "seed-rule",
    })
    team.status()  # Flushes the durable rule-history journal before the transfer cut.
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})

    with ProfileLease.acquire(profile) as lease:
        workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
        thread = workspace.create_home_thread(account_id="sandbox:sandbox-default", title="季度复盘")
        command_dates = []
        now = datetime.now(timezone.utc)
        for index in range(4):
            command = f"SANDBOX-transfer-thread-{index}"
            message = f"第{index + 1}季度模拟记录"
            workspace.claim_sandbox_home_thread(
                thread_id=thread["thread_id"], account_id="sandbox:sandbox-default",
                command=command, message=message, request_options={},
            )
            workspace.complete_sandbox_home_thread(
                thread_id=thread["thread_id"], account_id="sandbox:sandbox-default",
                command=command, result={"summary": f"第{index + 1}季度已复盘"},
            )
            command_dates.append((command, (now - timedelta(days=120 * (3 - index))).isoformat()))
        with closing(sqlite3.connect(profile / "strategy-workspace.sqlite3")) as db:
            for command, created_at in command_dates:
                db.execute("UPDATE strategy_messages SET created_at=? WHERE request_id IN (?, ?)",
                           (created_at, command, command + ":assistant"))
            db.commit()

    DocumentLibrary(profile / "research-documents.sqlite3", account_id="sandbox:sandbox-default").save_note(
        "季度资产变化来自本地模拟账本。"
    )
    # Model a bound old-device bridge. Its credential files must be revoked locally
    # and excluded from the portable package.
    weixin = profile / "personal-weixin"
    weixin.mkdir()
    (weixin / "state.json").write_text(json.dumps({
        "schema": "AQN-PERSONAL-WEIXIN/1", "enabled": True,
        "sandbox_account": "sandbox-default", "binding": {"account_id": "fixture", "sender_id": "old"},
        "token_digest": "fixture-digest", "notifications_enabled": True,
    }), encoding="utf-8")
    (weixin / "connection.json").write_text(json.dumps({"baseUrl": "http://127.0.0.1:99", "token": "fixture-secret"}),
                                             encoding="utf-8")
    return fills, thread["thread_id"]


def test_invalid_export_leaves_original_controls_and_connection_in_place(tmp_path, monkeypatch):
    from aq_next.persistence import sandbox_profile_transfer as transfer
    source = tmp_path / "profile"
    _seed_profile(source)
    paths = [source / transfer.TEAM, source / transfer.LEDGER, source / "personal-weixin/connection.json"]
    original = [p.read_bytes() for p in paths]
    def reject(*_):
        raise transfer.SandboxTransferError("SANDBOX_TRANSFER_LEDGER_INVALID")
    monkeypatch.setattr(transfer, "_validate_files", reject)
    with pytest.raises(transfer.SandboxTransferError, match="LEDGER_INVALID"):
        transfer.export_sandbox_profile(source, tmp_path / "copy.zip")
    assert [p.read_bytes() for p in paths] == original
    assert not (tmp_path / "copy.zip").exists()


def test_frozen_cli_exports_sandbox_and_imports_to_cold_manual_target(tmp_path, monkeypatch, capsys):
    from aq_next import desktop
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence.sandbox_profile_transfer import SandboxTransferError, import_sandbox_profile
    from aq_next.local_sandbox_paper import LocalSandboxError
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.strategy_workspace import StrategyWorkspaceStore
    from aq_next.persistence.document_library import DocumentLibrary

    source_home = tmp_path / "source-machine" / "user-data"
    target_home = tmp_path / "target-machine" / "user-data"
    source_home.mkdir(parents=True)
    target_home.mkdir(parents=True)
    source = source_home / "profile"
    target = target_home / "profile"
    fills, thread_id = _seed_profile(source)
    calendar = source / "trading-calendar.json"
    calendar.write_bytes(b'{"fixture":"exchange-calendar"}')
    bundle = tmp_path / "usb" / "sandbox-transfer.zip"
    bundle.parent.mkdir()

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(source_home))
    with pytest.raises(SystemExit) as export_result:
        desktop.main(["--sandbox-transfer-export", str(bundle)])
    assert export_result.value.code == 0
    exported = json.loads(capsys.readouterr().out)
    assert exported["status"] == "EXPORTED"
    assert exported["facts"]["fills"] == 4
    assert exported["facts"]["price_rules"] == 1
    assert exported["facts"]["price_rule_history_rows"] >= 1
    assert exported["facts"]["watchlist_items"] == 1
    assert exported["facts"]["messages"] == 8
    assert exported["facts"]["knowledge_notes"] == 1
    assert exported["transfer_id"]
    assert (max(exported["facts"]["fill_span"]) - min(exported["facts"]["fill_span"])) > 250 * 86400
    assert "REBIND_REQUIRED" == exported["wechat"]
    with zipfile.ZipFile(bundle) as archive:
        names = set(archive.namelist())
        assert "personal-weixin/state.json" not in names
        assert "personal-weixin/connection.json" not in names
        assert set(names) == {
            "local-sandbox-paper/sandbox-default.json",
            "local-sandbox-paper/multi-agent-sandbox-default.json",
            "local-sandbox-paper/multi-agent-sandbox-default-price-rule-history.jsonl",
            "strategy-workspace.sqlite3", "research-documents.sqlite3", "trading-calendar.json", "manifest.json",
        }

    source_ledger = LocalSandboxStore(source, "sandbox-default").status()
    source_team = SandboxMultiAgentStore(source, "sandbox-default").status()
    assert source_ledger["status"] == "PAUSED"
    assert source_team["autopilot"]["enabled"] is False
    assert source_team["autopilot"]["execution_mode"] == "SEMI_AUTO"
    assert source_team["transfer_control"]["state"] == "RETIRED"
    assert source_team["transfer_control"]["transfer_id"] == exported["transfer_id"]
    with pytest.raises(LocalSandboxError) as source_reacquire_required:
        SandboxMultiAgentStore(source, "sandbox-default").update_config({"autopilot": {"enabled": True}})
    assert source_reacquire_required.value.code == "SANDBOX_TRANSFER_REACQUIRE_REQUIRED"
    source_weixin = json.loads((source / "personal-weixin" / "state.json").read_text(encoding="utf-8"))
    assert source_weixin == {"schema": "AQN-PERSONAL-WEIXIN/1", "enabled": False}
    assert json.loads((source / "personal-weixin" / "connection.json").read_text(encoding="utf-8")) == {}

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(target_home))
    with pytest.raises(SystemExit) as import_result:
        desktop.main(["--sandbox-transfer-import", str(bundle)])
    assert import_result.value.code == 0
    imported = json.loads(capsys.readouterr().out)
    assert imported["status"] == "IMPORTED"
    assert imported["target_state"] == "PAUSED_MANUAL"
    assert imported["facts"] == exported["facts"]
    assert not (target / "personal-weixin").exists()
    target_ledger = LocalSandboxStore(target, "sandbox-default").status()
    target_team = SandboxMultiAgentStore(target, "sandbox-default").status()
    assert target_ledger["status"] == "PAUSED"
    assert target_ledger["positions"][0]["symbol"] == "600519.SH"
    assert len(target_ledger["fills"]) == len(fills) == 4
    assert target_team["autopilot"]["enabled"] is False
    assert target_team["autopilot"]["execution_mode"] == "SEMI_AUTO"
    assert target_team["transfer_control"]["state"] == "RECEIVED_MANUAL"
    with pytest.raises(LocalSandboxError) as target_reacquire_required:
        SandboxMultiAgentStore(target, "sandbox-default").update_config({"autopilot": {"enabled": True}})
    assert target_reacquire_required.value.code == "SANDBOX_TRANSFER_REACQUIRE_REQUIRED"
    assert target_team["watchlist_items"][0]["symbol"] == "601899.SH"
    assert len(target_team["price_rules"]["rules"]) == 1
    with ProfileLease.acquire(target) as lease:
        opened = StrategyWorkspaceStore(target, profile_lease=lease).open_home_thread(
            account_id="sandbox:sandbox-default", thread_id=thread_id,
        )
        assert len(opened["items"]) == 8
        times = [datetime.fromisoformat(row["created_at"]) for row in opened["items"]]
        assert (max(times) - min(times)).days >= 250
    assert DocumentLibrary(target / "research-documents.sqlite3", account_id="sandbox:sandbox-default").notes("", 10)[0]["text"] == "季度资产变化来自本地模拟账本。"

    occupied = tmp_path / "occupied-profile"
    occupied.mkdir()
    sentinel = occupied / "keep.txt"
    sentinel.write_text("do not overwrite", encoding="utf-8")
    with pytest.raises(SandboxTransferError, match="SANDBOX_TRANSFER_TARGET_OCCUPIED"):
        import_sandbox_profile(bundle, occupied)
    assert sentinel.read_text(encoding="utf-8") == "do not overwrite"

    with pytest.raises(SystemExit) as reacquired:
        desktop.main(["--sandbox-transfer-reacquire", exported["transfer_id"]])
    assert reacquired.value.code == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["status"] == "REACQUIRED_MANUAL"
    assert receipt["possible_dual_run_acknowledged"] is True
    assert LocalSandboxStore(target, "sandbox-default").status()["status"] == "PAUSED"
    assert SandboxMultiAgentStore(target, "sandbox-default").status()["autopilot"]["enabled"] is False


def test_cold_restore_failure_does_not_publish_or_touch_original_archive(tmp_path, monkeypatch):
    from aq_next.persistence import sandbox_profile_transfer as transfer

    source, target, bundle = (tmp_path / name for name in ("source", "target", "local-copy.zip"))
    _seed_profile(source)
    exported = transfer.export_sandbox_profile(source, bundle)
    assert exported["encrypted"] is False and "安全本地介质" in exported["storage_warning"]
    assert exported["execution_exclusivity_established"] is False
    if os.name != "nt":
        assert bundle.stat().st_mode & 0o077 == 0
    original = bundle.read_bytes()
    source_ledger = (source / transfer.LEDGER).read_bytes()
    checker = transfer._cold_manual_target

    def refuse(stage, transfer_id):
        assert not target.exists()
        checker(stage, transfer_id)
        raise transfer.SandboxTransferError("SANDBOX_TRANSFER_COLD_REOPEN_FAILED")

    monkeypatch.setattr(transfer, "_cold_manual_target", refuse)
    with pytest.raises(transfer.SandboxTransferError, match="COLD_REOPEN_FAILED"):
        transfer.import_sandbox_profile(bundle, target)
    assert not target.exists() and not list(tmp_path.glob(".sandbox-import-*"))
    assert bundle.read_bytes() == original and (source / transfer.LEDGER).read_bytes() == source_ledger
