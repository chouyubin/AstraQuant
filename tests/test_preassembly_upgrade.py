"""Exercise a standard upgrade's closed-account cut and original-location recovery."""
import sys

import pytest

from aq_next import desktop
from aq_next.paper_account import initialize_account, inspect_initialized_account
from aq_next.persistence.preassembly_upgrade import restore_preassembly_upgrade, PreassemblyUpgradeError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import _crypt

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows current-user DPAPI")


@pytest.fixture
def source(tmp_path, monkeypatch):
    root = tmp_path / "data"
    profile = root / "profile"
    profile.mkdir(parents=True)
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(root))
    with ProfileLease.acquire(profile) as lease:
        initialize_account(profile, lease, command_key="first", initial_cash="100000.00",
                           precommit_guard=lambda: None)
    return profile


def test_standard_prepare_and_original_location_restore(source):
    prefs = b'{"watchlist":["002023.SZ"]}'
    settings = b'{"selected":"local-test"}'
    protected = _crypt(b"synthetic-only", decrypt=False)
    browser = source / "webview2-user-data" / "Default"
    browser.mkdir(parents=True)
    (browser / "Preferences").write_bytes(prefs)
    files = {"ui-preferences.json": prefs, "settings.json": settings,
             "chat-model-services.dpapi": protected, "data-sources.dpapi": protected, "secrets.dpapi": protected}
    for name, data in files.items():
        (source / name).write_bytes(data)
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.research.account_review import AccountReviewService
    from aq_next.research.strategy_summary import StrategySummaryService
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    with ProfileLease.acquire(source) as lease:
        account_id = inspect_initialized_account(source)["account"]["account_id"]
        ledger = PaperLedgerStore(source / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease)
        workspace = StrategyWorkspaceStore(source, profile_lease=lease)
        draft = workspace.save_strategy(command_key="draft", content="Retain this text.")
        BudgetStore(source / "model-budget.sqlite3", profile_lease=lease)
        review = AccountReviewService(source, lease, account_id=account_id, ledger=ledger)
        review.generate("2026-11-30")
        summary = StrategySummaryService(source, lease, account_id=account_id, ledger=ledger,
                                         strategy_store=workspace, report_owner=review)
        summary.generate("2026-11-30", "2026-11-30")
    account = inspect_initialized_account(source)
    prepared = desktop._prepare_existing_profiles([])
    assert prepared["status"] == "SUCCEEDED", prepared
    ref = prepared["profiles"][0]["bundle_ref"]
    assert ref.startswith("preassembly-backup-")
    bundle = source.parent / "preassembly-upgrade-backups" / ref
    raw = bundle.read_bytes()
    assert b"synthetic-only" not in raw and prefs not in raw and settings not in raw
    with pytest.raises(PreassemblyUpgradeError, match="TARGET_OCCUPIED"):
        restore_preassembly_upgrade(bundle)
    # Model the absent original target after an isolated disk recovery.
    source.rename(source.parent / "saved-test-original")
    with pytest.raises(SystemExit) as done:
        desktop.main(["--aqn-restore-preassembly-upgrade", ref])
    assert done.value.code == 0
    assert inspect_initialized_account(source) == account
    assert account["account"]["version"] == 0 and not account["account"]["orders"]
    assert not (source / "paper-profile.json").exists()
    assert (browser / "Preferences").read_bytes() == prefs
    with ProfileLease.acquire(source) as lease:
        saved = StrategyWorkspaceStore(source, profile_lease=lease).read_saved_strategy_version(draft["version_id"])
        assert saved["strategy_digest"] == draft["content_hash"]
    for name, data in files.items():
        assert (source / name).read_bytes() == data


def test_standard_prepare_and_restore_preserves_saved_unassembled_configuration(source):
    from aq_next.paper_account_assembly import inspect_account_assembly
    from aq_next.paper_account_config import FILE_NAME, inspect_account_configuration, save_account_configuration
    from test_paper_account_config import _payload

    account = inspect_initialized_account(source)
    ledger = (source / "paper.sqlite3").read_bytes()
    with ProfileLease.acquire(source) as lease:
        saved = save_account_configuration(
            source, profile_lease=lease, command_key="before-assembly", configuration=_payload(),
        )
    config_bytes = (source / FILE_NAME).read_bytes()
    assert inspect_account_assembly(source)["status"] == "NOT_ASSEMBLED"
    assert not (source / "paper-profile.json").exists()

    prepared = desktop._prepare_existing_profiles([])
    assert prepared["status"] == "SUCCEEDED", prepared
    ref = prepared["profiles"][0]["bundle_ref"]
    assert ref.startswith("preassembly-backup-")
    bundle = source.parent / "preassembly-upgrade-backups" / ref
    source.rename(source.parent / "saved-configured-test-original")
    restore_preassembly_upgrade(bundle)
    assert inspect_initialized_account(source) == account
    assert (source / "paper.sqlite3").read_bytes() == ledger
    assert inspect_account_configuration(source) == {"status": "CONFIGURED", "configuration": saved}
    assert (source / FILE_NAME).read_bytes() == config_bytes
    assert inspect_account_assembly(source)["status"] == "NOT_ASSEMBLED"
    assert not (source / "paper-profile.json").exists()

    (source / FILE_NAME).write_bytes(b"{}")
    refused = desktop._prepare_existing_profiles([])
    assert refused["can_continue"] is False
    assert refused["error_code"] == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"
    assert list(bundle.parent.glob("preassembly-backup-*")) == [bundle]


def test_standard_prepare_roundtrips_verified_legacy_research_source(source):
    from aq_next.providers.mcp_workbench import McpSourceStore

    account = inspect_initialized_account(source)
    ledger = (source / "paper.sqlite3").read_bytes()
    row = {
        "source_id": "mcp-src-" + "1" * 32,
        "created_at": "2026-11-29T18:00:00+00:00",
        "text": "Isolated research note",
    }
    with ProfileLease.acquire(source) as lease:
        McpSourceStore(source, profile_lease=lease).put(row)

    prepared = desktop._prepare_existing_profiles([])
    assert prepared["can_continue"] is True, prepared
    saved, = prepared["profiles"]
    assert saved["degraded_prepare_reason"] == "PREASSEMBLY_VERIFIED_MCP_RESEARCH_SOURCES"
    assert not (source / "paper-profile.json").exists()
    original = source.parent / "retained-legacy-source"
    source.rename(original)
    with pytest.raises(SystemExit) as done:
        desktop.main(["--aqn-restore-preassembly-upgrade", saved["bundle_ref"]])
    assert done.value.code == 0
    assert inspect_initialized_account(source) == account
    assert (source / "paper.sqlite3").read_bytes() == ledger
    assert not (source / "paper-profile.json").exists()
    assert (source / "mcp-research-sources.sqlite3").read_bytes() == (
        original / "mcp-research-sources.sqlite3"
    ).read_bytes()


@pytest.mark.parametrize(("condition","reason"), [
    ("unknown-history","PREASSEMBLY_HISTORY_OR_CATALOG_PRESENT"),
    ("assembled","PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("pending","PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("corrupt-research", "PREASSEMBLY_SQLITE_INVALID"),
    ("corrupt-identity","PAPER_PROFILE_JSON_INVALID"),
])
def test_preassembly_rejects_uncertain_ownership(source, condition, reason):
    if condition == "unknown-history":
        directory = source.parent / "restore_attempt_history"
        directory.mkdir()
        (directory / ("0" * 64 + ".sqlite3")).touch()
    elif condition == "assembled":
        (source / "paper-account-assembly.json").write_text("{}")
    elif condition == "pending":
        (source / "restore_pending.json").write_text("{}")
    elif condition == "corrupt-research":
        (source / "mcp-research-sources.sqlite3").write_bytes(b"not an owned research database")
    else:
        (source / "paper-profile.json").write_text("{")
    prepared = desktop._prepare_existing_profiles([])
    assert not prepared["can_continue"] and prepared["error_code"] == reason, prepared
    assert not list((source.parent / "preassembly-upgrade-backups").glob("preassembly-backup-*"))


def test_failed_restore_is_retryable_without_publishing_partial_profile(source, monkeypatch):
    import aq_next.persistence.preassembly_upgrade as upgrade

    ref = desktop._prepare_existing_profiles([])["profiles"][0]["bundle_ref"]
    bundle = source.parent / "preassembly-upgrade-backups" / ref
    (source / "paper.sqlite3").rename(source.parent / "fixture-ledger-before-recovery")
    source.rename(source.parent / "fixture-absent-target")
    original_bytes = bundle.read_bytes()
    with monkeypatch.context() as failure:
        def fail_after_extract(profile, account):
            assert (profile / "paper.sqlite3").is_file()
            raise OSError("isolated simulated storage failure")
        failure.setattr(upgrade, "_check_sqlite", fail_after_extract)
        with pytest.raises(SystemExit) as rejected:
            desktop.main(["--aqn-restore-preassembly-upgrade", ref])
        assert rejected.value.code == 1
        assert not source.exists() and bundle.read_bytes() == original_bytes
    with pytest.raises(SystemExit) as recovered:
        desktop.main(["--aqn-restore-preassembly-upgrade", ref])
    assert recovered.value.code == 0 and inspect_initialized_account(source)["status"] == "COMPLETE"

@pytest.fixture
def sandbox_profile(tmp_path, monkeypatch):
    root = tmp_path / "data"
    profile = root / "profile"
    profile.mkdir(parents=True)
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(root))
    monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    return profile


def test_sandbox_risk_scan_wal_restore_and_unknown_path(sandbox_profile, monkeypatch):
    from contextlib import closing
    import sqlite3
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence import preassembly_upgrade as upgrade
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    sandbox = LocalSandboxStore(sandbox_profile)
    sandbox.enable()
    team = SandboxMultiAgentStore(sandbox_profile, sandbox.account_id)
    journal = team.scan_journal
    with closing(sqlite3.connect(journal.path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        journal._ensure(db)
        team.evaluate_circuit("2026-12-11", "100000")
        assert journal.flush_and_close(timeout=2)
        expected = db.execute("SELECT * FROM scans").fetchall()
        snapshot = {path: path.read_bytes() for path in journal.path.parent.glob(journal.path.name + "*")}
        assert expected and snapshot[journal.path.with_name(journal.path.name + "-wal")]
    for path, data in snapshot.items():
        path.write_bytes(data)
    root = sandbox_profile.parent
    entries = upgrade._inventory(sandbox_profile, sandbox=True)
    assert not any(name.endswith("-shm") for name in entries)
    account = upgrade._validate_source(sandbox_profile, entries, sandbox=True, scratch=root)
    bundle = root / "protected.bin"
    monkeypatch.setattr(upgrade, "_crypt", lambda raw, *, decrypt: raw)
    bundle.write_bytes(upgrade._archive(sandbox_profile, entries, {
        "schema": upgrade._SANDBOX_SCHEMA, "reference": "test", "authority": "local",
        "root": upgrade._binding(root), "account_id": account,
    }))
    stage = root / "stage"
    stage.mkdir()
    upgrade._unpack(bundle, stage, root, "test", "local")
    with closing(sqlite3.connect(stage / journal.path.relative_to(sandbox_profile))) as db:
        assert db.execute("SELECT * FROM scans").fetchall() == expected
        db.execute("UPDATE scans SET payload=json_set(payload,'$.account_id','other')")
        db.commit()
        with pytest.raises(PreassemblyUpgradeError, match="ACCOUNT_OWNER_MISMATCH"):
            upgrade._check_sandbox_sqlite(stage, entries, sandbox_profile)
        db.execute("ALTER TABLE scans ADD COLUMN unexpected TEXT")
    with pytest.raises(PreassemblyUpgradeError, match="SQLITE_INVALID"):
        upgrade._check_sandbox_sqlite(stage, entries, sandbox_profile)
    journal.path.with_name("multi-agent-other.risk-scans.sqlite3").touch()
    with pytest.raises(PreassemblyUpgradeError) as caught:
        upgrade._inventory(sandbox_profile, sandbox=True)
    assert caught.value.detail is upgrade.PreassemblyUpgradeDetail.UNKNOWN_PATH


def test_default_sandbox_backup_restores_ledger_watchlist_chat_and_knowledge(sandbox_profile):
    from decimal import Decimal

    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.providers.budgeted import BudgetGrant, BudgetKind, BudgetStore, ConsumptionPolicy
    from aq_next.sandbox_chat_knowledge import knowledge_command, list_knowledge
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    profile = sandbox_profile
    account = "sandbox:sandbox-default"
    sandbox = LocalSandboxStore(profile)
    sandbox.enable(initial_cash="123456.78")
    team = SandboxMultiAgentStore(profile, sandbox.account_id)
    team.evaluate_circuit("2026-12-11", "123456.78")
    assert team.scan_journal.flush_and_close(timeout=2)
    team.add_watchlist_items([{"symbol": "601899.SH"}])
    archived = b'{"id":"PRL-1","rule_id":"PR-1","symbol":"601899.SH","outcome":"ALERTED"}\n'
    team.price_rule_history_path.write_bytes(archived)
    note = "Follow trial cash flow."
    budget_file = profile / "model-budget.sqlite3"
    with ProfileLease.acquire(profile) as lease:
        budget = BudgetStore(budget_file, profile_lease=lease)
        budget.register_grant(BudgetGrant(
            grant_id="sandbox-multi-agent@1", grant_version=1, account_id="sandbox-multi-agent",
            kind=BudgetKind.MODEL, currency="USD", total_limit=Decimal("10"), max_request_cost=Decimal("1"),
            max_calls=3, max_output_tokens=16, consumption_policy=ConsumptionPolicy.LIMITED,
        ))
        chat = StrategyWorkspaceStore(profile, profile_lease=lease)
        thread = chat.create_home_thread(account_id=account, title="Sandbox watch")
        thread_id = thread["thread_id"]
        chat.claim_sandbox_home_thread(
            thread_id=thread_id, account_id=account, command="SANDBOX-test", message="Review cash flow",
            request_options={},
        )
        chat.complete_sandbox_home_thread(
            thread_id=thread_id, account_id=account, command="SANDBOX-test", result={"summary": "Cash reviewed"},
        )
        chat.save_account_preference(account_id=account, key="answer_style", value="concise")
        knowledge_command(profile, account, "记住：" + note)

    prepared = desktop._prepare_existing_profiles([])
    assert prepared["can_continue"] is True, prepared
    reference = prepared["profiles"][0]["bundle_ref"]
    original = profile.parent / "saved-sandbox-test-original"
    profile.rename(original)
    with pytest.raises(SystemExit) as restored:
        desktop.main(["--aqn-restore-preassembly-upgrade", reference])
    assert restored.value.code == 0
    for name in ("local-sandbox-paper/sandbox-default.json", "local-sandbox-paper/multi-agent-sandbox-default.json",
                 "local-sandbox-paper/multi-agent-sandbox-default.risk-scans.sqlite3",
                 "strategy-workspace.sqlite3", "research-documents.sqlite3", "model-budget.sqlite3"):
        assert (original / name).read_bytes() == (profile / name).read_bytes()
    assert LocalSandboxStore(profile).status()["available_cash"] == "123456.78"
    assert team.price_rule_history_path.read_bytes() == archived
    assert SandboxMultiAgentStore(profile, sandbox.account_id).status()["watchlist_items"][0]["symbol"] == "601899.SH"
    with ProfileLease.acquire(profile) as lease:
        chat = StrategyWorkspaceStore(profile, profile_lease=lease)
        opened = chat.open_home_thread(account_id=account, thread_id=thread_id)
        assert {row["content"] for row in opened["items"]} == {"Review cash flow", "Cash reviewed"}
        assert chat.list_account_preferences(account_id=account)[0]["value"] == "concise"
        assert list_knowledge(profile, account)[0]["text"] == note
        restored_budget = BudgetStore(budget_file, profile_lease=lease).grant("sandbox-multi-agent@1")
        assert restored_budget.account_id == "sandbox-multi-agent"
    assert not (profile / "paper-profile.json").exists() and not (profile / "paper.sqlite3").exists()


@pytest.mark.parametrize(("damage", "reason"), [
    ("mixed-paper", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("unknown-file", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("foreign-ledger", "PREASSEMBLY_ACCOUNT_OWNER_MISMATCH"),
    ("foreign-thread", "PREASSEMBLY_ACCOUNT_OWNER_MISMATCH"),
    ("foreign-note", "PREASSEMBLY_ACCOUNT_OWNER_MISMATCH"),
])
def test_sandbox_backup_refuses_mixed_or_uncertain_ownership(sandbox_profile, damage, reason):
    import json

    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence.document_library import DocumentLibrary
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    profile = sandbox_profile
    store = LocalSandboxStore(profile)
    store.enable()
    if damage == "mixed-paper":
        (profile / "paper-account-assembly.json").write_text("{}")
    elif damage == "unknown-file":
        (store.storage_dir / "unknown.json").write_text("{}")
    elif damage == "foreign-ledger":
        ledger = json.loads(store.path.read_text(encoding="utf-8"))
        store.path.write_text(json.dumps({**ledger, "account_id": "different-account"}), encoding="utf-8")
    elif damage == "foreign-thread":
        with ProfileLease.acquire(profile) as lease:
            StrategyWorkspaceStore(profile, profile_lease=lease).create_home_thread(account_id="different-account")
    else:
        DocumentLibrary(profile / "research-documents.sqlite3", account_id="different-account").save_note("Unowned")
    prepared = desktop._prepare_existing_profiles([])
    assert prepared["can_continue"] is False and prepared["error_code"] == reason, prepared
    assert not list((profile.parent / "preassembly-upgrade-backups").glob("preassembly-backup-*"))

@pytest.mark.parametrize("paper", [True, False])
def test_standard_prepare_restores_manual_weixin_without_sandbox_ledger(sandbox_profile, paper):
    from aq_next.personal_weixin import PersonalWeixin

    profile = sandbox_profile
    account = "sandbox-default"
    if paper:
        with ProfileLease.acquire(profile) as lease:
            initialize_account(profile, lease, command_key="first", initial_cash="100000.00",
                               precommit_guard=lambda: None)
        account = inspect_initialized_account(profile)["account"]["account_id"]
    base_url = "http://127.0.0.1:8701"
    with ProfileLease.acquire(profile) as lease:
        bridge = PersonalWeixin(profile, lease)
        bridge.manage("enable", {"notifications_enabled": True}, base_url, account, lambda: ())
        saved = {path: path.read_bytes() for path in (bridge.connection_file, bridge.connection_file.with_name("state.json"))}
    assert not (profile / "local-sandbox-paper").exists()
    prepared = desktop._prepare_existing_profiles([])
    assert prepared["can_continue"] is True, prepared
    reference = prepared["profiles"][0]["bundle_ref"]
    bundle = profile.parent / "preassembly-upgrade-backups" / reference
    profile.rename(profile.parent / "original")
    restore_preassembly_upgrade(bundle)
    assert {path: path.read_bytes() for path in saved} == saved
    assert not (profile / "local-sandbox-paper").exists()
    with ProfileLease.acquire(profile) as lease:
        restored = PersonalWeixin(profile, lease)
        status = restored.manage("status", {}, "http://127.0.0.1:8702", account, lambda: ())
        assert status["enabled"] and status["notifications_enabled"] and not status["account_changed"]


def _managed_weixin(profile, lease):
    import json

    from aq_next.personal_weixin import PersonalWeixin
    from aq_next.personal_weixin_runtime import WeixinManagedRuntime

    account = "sandbox-default"
    bridge = PersonalWeixin(profile, lease)
    bridge.manage("enable", {"notifications_enabled": True}, "http://127.0.0.1:8701", account, lambda: ())
    runtime = WeixinManagedRuntime(bridge.connection_file, account, lease)
    account_id, sender, stamp = "fixture-im-bot", "test@im.wechat", "2026-12-05T10:00:00.000Z"
    channel = runtime.state_dir / "openclaw-weixin"
    credentials = channel / "accounts"
    credentials.mkdir(parents=True)
    (channel / "accounts.json").write_text(json.dumps([account_id]), encoding="utf-8")
    record = {"token": "synthetic-weixin-token", "userId": sender, "savedAt": stamp}
    (credentials / (account_id + ".json")).write_text(json.dumps(record), encoding="utf-8")
    (credentials / (account_id + ".sync.json")).write_text('{"get_updates_buf":"fixture"}', encoding="utf-8")
    (credentials / (account_id + ".context-tokens.json")).write_text('{"test@im.wechat":"fixture"}', encoding="utf-8")
    state = bridge._read()
    bridge._save({**state, "managed_gateway": account_id,
                  "binding": {"account_id": account_id, "sender_id": sender}})
    return bridge, runtime, channel, (account_id, sender, stamp)


@pytest.mark.parametrize("revoked", [False, True])
def test_standard_prepare_restores_managed_weixin_credentials_without_runtime_cache(
    sandbox_profile, revoked, monkeypatch,
):
    import io
    import subprocess
    import zipfile

    from aq_next.personal_weixin import PersonalWeixin
    from aq_next.personal_weixin_gateway import WeixinGateway
    from aq_next.personal_weixin_runtime import WeixinManagedRuntime

    profile = sandbox_profile
    with ProfileLease.acquire(profile) as lease:
        bridge, runtime, channel, receipt = _managed_weixin(profile, lease)
        if revoked:
            bridge.manage("disable", {}, "http://127.0.0.1:8701", "sandbox-default", lambda: ())
        assert runtime.account_receipt() == receipt
        saved = {path: path.read_bytes() for path in channel.rglob("*.json")}
        tools = runtime.cache_root / "24.23.0-0123456789ab" / "node"
        tools.mkdir(parents=True)
        with (tools / "node.exe").open("wb") as stream:
            stream.truncate(193 * 1024 * 1024)
        configs = ("openclaw.json", "openclaw.json.bak", *(f"openclaw.json.bak.{i}" for i in range(1, 5)))
        for name in configs:
            (runtime.state_dir / name).write_text("{}", encoding="utf-8")
        (runtime.state_dir / "tmp").mkdir()
        (runtime.state_dir / "tmp" / "openclaw.log").touch()

    prepared = desktop._prepare_existing_profiles([])
    assert prepared["can_continue"] is True, prepared
    bundle = profile.parent / "preassembly-upgrade-backups" / prepared["profiles"][0]["bundle_ref"]
    assert b"synthetic-weixin-token" not in bundle.read_bytes()
    with zipfile.ZipFile(io.BytesIO(_crypt(bundle.read_bytes(), decrypt=True))) as archive:
        assert {path.relative_to(profile).as_posix() for path in saved} <= set(archive.namelist())
        assert not any("runtime-tools" in name or name.endswith((*configs, "openclaw.log"))
                       for name in archive.namelist())
    profile.rename(profile.parent / "original")
    restore_preassembly_upgrade(bundle)
    assert {path: path.read_bytes() for path in saved} == saved
    assert not tools.exists() and not (runtime.state_dir / "tmp").exists()
    assert not (profile / "local-sandbox-paper").exists()
    # Check before status refresh, which would reapply the ACL on an enabled connection.
    acl = subprocess.run(
        ["powershell.exe", "-NoProfile", "-Command",
         "(Get-Acl -LiteralPath '" + str(bridge.connection_file.parent).replace("'", "''") +
         "').AreAccessRulesProtected"],
        check=True, capture_output=True, text=True,
    )
    assert acl.stdout.strip() == "True"
    starts = []
    monkeypatch.setattr(WeixinGateway, "ensure_running", lambda self: starts.append(True))
    with ProfileLease.acquire(profile) as lease:
        bridge = PersonalWeixin(profile, lease)
        runtime = WeixinManagedRuntime(bridge.connection_file, "sandbox-default", lease)
        assert runtime.account_receipt() == receipt
        bridge.refresh("http://127.0.0.1:8702", lambda: "sandbox-default")
        assert starts == ([] if revoked else [True])
        status = bridge.manage("status", {}, "http://127.0.0.1:8702", "sandbox-default", lambda: ())
        assert status["bound"] == status["enabled"] == (not revoked)


@pytest.mark.parametrize(("damage", "reason"), [
    ("external-file", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("unknown-account-leaf", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("unknown-rotation", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("foreign-runtime", "PREASSEMBLY_ACCOUNT_OWNER_MISMATCH"),
    ("missing-credential", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("invalid-credential", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("linked-credential", "PROFILE_UPGRADE_PREPARE_FAILED"),
    ("orphan-team", "PREASSEMBLY_GENESIS_UNVERIFIED"),
])
def test_standard_prepare_rejects_unverified_weixin_layout(sandbox_profile, damage, reason):
    import os

    profile = sandbox_profile
    with ProfileLease.acquire(profile) as lease:
        bridge, runtime, channel, receipt = _managed_weixin(profile, lease)
        credential = channel / "accounts" / (receipt[0] + ".json")
        if damage == "external-file":
            (bridge.connection_file.parent / "external.json").touch()
        elif damage == "unknown-account-leaf":
            (channel / "accounts" / "unknown.json").touch()
        elif damage == "unknown-rotation":
            (runtime.state_dir / "openclaw.json.bak.unknown").touch()
        elif damage == "foreign-runtime":
            (runtime.state_dir.parent / ("0" * 32)).mkdir()
        elif damage == "missing-credential":
            credential.unlink()
        elif damage == "invalid-credential":
            credential.write_text('{"token":"synthetic-weixin-token","savedAt":"broken"}', encoding="utf-8")
        elif damage == "linked-credential":
            os.link(credential, profile.parent / "external-credential.json")
        else:
            directory = profile / "local-sandbox-paper"
            directory.mkdir()
            (directory / "multi-agent-sandbox-default.json").write_text("{}", encoding="utf-8")
    prepared = desktop._prepare_existing_profiles([])
    assert not prepared["can_continue"] and prepared["error_code"] == reason, prepared
    assert not list((profile.parent / "preassembly-upgrade-backups").glob("preassembly-backup-*"))


@pytest.mark.parametrize("state", ["active", "revoked", "revoked-during-capture"])
def test_standard_prepare_preserves_miniqmt_authorization_without_snapshots(sandbox_profile, monkeypatch, state):
    from datetime import datetime
    from pathlib import Path
    from runpy import run_path
    from types import SimpleNamespace

    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence import preassembly_upgrade as upgrade
    from aq_next.sandbox_execution_quote import read_profile_execution_quote

    profile = sandbox_profile
    LocalSandboxStore(profile).enable()
    publisher = run_path(str(Path(__file__).resolve().parents[1] /
                            "src/aq_next/static/assets/miniqmt_execution_quotes.py.txt"))
    symbol = "002023.SZ"
    directory = profile / "local-sandbox-paper" / "execution-quotes"
    authorization = directory / "authorization.json"
    snapshot = directory / "snapshots" / f"{symbol}.json"
    assert publisher["main"]([
        "--profile", str(profile), "authorize", "--symbols", symbol, "--quantity-unit", "SHARE",
        "--confirm-market-data-license",
    ]) == 0
    now = datetime.fromisoformat("2026-12-04T10:00:02+08:00")
    tick = {"timetag": "20261204 10:00:01", "openInt": 13, "askPrice": [8.01], "askVol": [11]}
    xtdata = SimpleNamespace(get_full_tick=lambda _symbols: {symbol: tick})
    config = publisher["active_config"](authorization)
    assert publisher["publish_once"](directory, config, xtdata, clock=lambda: now)
    assert read_profile_execution_quote(profile, symbol) is not None
    if state == "revoked":
        assert publisher["main"](["--profile", str(profile), "revoke"]) == 0
    authorization_bytes = authorization.read_bytes()
    pending = snapshot.with_name(f".{snapshot.name}.{'a' * 32}.tmp")
    pending.write_bytes(b"partial quote packet")

    archive = upgrade._archive

    def archive_with_quote_replacement(path, entries, header):
        if state != "revoked":
            tick["askVol"][0] = 17
            assert publisher["publish_once"](directory, config, xtdata, clock=lambda: now)
        pending.unlink()
        result = archive(path, entries, header)
        if state == "revoked-during-capture":
            assert publisher["main"](["--profile", str(profile), "revoke"]) == 0
        return result

    monkeypatch.setattr(upgrade, "_archive", archive_with_quote_replacement)
    prepared = desktop._prepare_existing_profiles([])
    if state == "revoked-during-capture":
        assert prepared["can_continue"] is False, prepared
        assert prepared["error_code"] == "PREASSEMBLY_SOURCE_CHANGED"
        assert not list((profile.parent / "preassembly-upgrade-backups").glob("preassembly-backup-*"))
        assert read_profile_execution_quote(profile, symbol) is None
        return
    assert prepared["can_continue"] is True, prepared
    reference = prepared["profiles"][0]["bundle_ref"]
    profile.rename(profile.parent / "saved-miniqmt-original")
    restore_preassembly_upgrade(profile.parent / "preassembly-upgrade-backups" / reference)
    assert authorization.read_bytes() == authorization_bytes
    assert not snapshot.exists()
    assert not pending.exists()
    assert read_profile_execution_quote(profile, symbol) is None
    if state == "active":
        assert publisher["publish_once"](directory, config, xtdata, clock=lambda: now)
        assert read_profile_execution_quote(profile, symbol) is not None

@pytest.mark.parametrize("leaf", ["unknown.json", "authorization.json", ".002023.SZ.json.other.tmp"])
def test_miniqmt_snapshots_directory_rejects_unrecognized_children(sandbox_profile, leaf):
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence.preassembly_upgrade import PreassemblyUpgradeDetail, capture_preassembly_upgrade

    LocalSandboxStore(sandbox_profile).enable()
    snapshots = sandbox_profile / "local-sandbox-paper" / "execution-quotes" / "snapshots"
    snapshots.mkdir(parents=True)
    (snapshots / leaf).touch()
    with ProfileLease.acquire(sandbox_profile) as lease:
        with pytest.raises(PreassemblyUpgradeError) as caught:
            capture_preassembly_upgrade(lease, sandbox=True)
    assert caught.value.code == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"
    assert caught.value.detail is PreassemblyUpgradeDetail.UNKNOWN_PATH


def test_standard_prepare_restores_unassembled_paper_model_service_preset(source):
    from aq_next.providers.settings import LLMSettingsStore

    with ProfileLease.acquire(source) as lease:
        store = LLMSettingsStore(source, profile_lease=lease)
        store.save({
            "base_url": "http://127.0.0.1:19345/v1",
            "provider_type": "openai-compatible",
            "deployment": "USER_CONFIGURED_LOCAL",
            "protocol": "openai-chat-completions",
            "quick_model": "test-local",
            "deep_model": "test-local",
            "enabled": True,
            "service_preset": "lm-studio",
        })
    assert (source / "model-service-preset.json").is_file()
    prepared = desktop._prepare_existing_profiles([])
    assert prepared["can_continue"] is True, prepared
    bundle = source.parent / "preassembly-upgrade-backups" / prepared["profiles"][0]["bundle_ref"]
    source.rename(source.parent / "saved-preset-original")
    restore_preassembly_upgrade(bundle)
    with ProfileLease.acquire(source) as lease:
        assert LLMSettingsStore(source, profile_lease=lease).public_config()["service_preset"] == "lm-studio"
