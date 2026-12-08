from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

import aq_next.account_catalog as account_catalog_module
from aq_next.account_catalog import AccountCatalog, AccountCatalogError
from aq_next.paper_account import inspect_account_identity


_DTO_FIELDS = {"account_id", "name", "initial_cash", "profile_name", "status"}


def _account_identity(profile: Path) -> dict[str, object]:
    result = inspect_account_identity(profile)
    assert result is not None
    account = result["account"]
    assert isinstance(account, dict)
    return account


def test_two_accounts_use_original_ledger_with_isolated_principal(tmp_path: Path) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)

    first = catalog.create_account(
        name="Paper One", initial_cash="100000.00", command_key="create-one"
    )
    second = catalog.create_account(
        name="Paper Two", initial_cash="275000.00", command_key="create-two"
    )

    assert set(first) == _DTO_FIELDS
    assert set(second) == _DTO_FIELDS
    assert first["status"] == second["status"] == "ACTIVE"
    assert first["account_id"] != second["account_id"]
    assert first["profile_name"] != second["profile_name"]
    assert first["initial_cash"] == "100000.00"
    assert second["initial_cash"] == "275000.00"

    first_path = catalog.profile_path(first["account_id"])
    second_path = catalog.profile_path(second["account_id"])
    assert first_path.parent == second_path.parent == root.resolve() / "profiles"
    assert first_path != second_path
    first_identity = _account_identity(first_path)
    second_identity = _account_identity(second_path)
    assert first_identity["account_id"] == first["account_id"]
    assert second_identity["account_id"] == second["account_id"]
    assert first_identity["initial_cash"] == first["initial_cash"]
    assert second_identity["initial_cash"] == second["initial_cash"]

    listed = catalog.list_accounts()
    assert [item["account_id"] for item in listed] == [first["account_id"], second["account_id"]]
    assert all(set(item) == _DTO_FIELDS for item in listed)
    assert all("current_assets" not in item and "balance" not in item for item in listed)


def test_create_is_idempotent_and_rejects_command_key_reuse_for_other_request(
    tmp_path: Path,
) -> None:
    catalog = AccountCatalog(tmp_path / "application")
    request = {"name": "Paper", "initial_cash": "80000.00", "command_key": "same-request"}

    created = catalog.create_account(**request)
    retried = catalog.create_account(**request)
    assert retried == created

    with pytest.raises(AccountCatalogError) as error:
        catalog.create_account(
            name="Paper",
            initial_cash="80001.00",
            command_key="same-request",
        )
    assert error.value.code == "ACCOUNT_CATALOG_IDEMPOTENCY_CONFLICT"
    assert [item["account_id"] for item in catalog.list_accounts()] == [created["account_id"]]


def test_cold_instance_reads_published_accounts_from_disk(tmp_path: Path) -> None:
    root = tmp_path / "application"
    created = AccountCatalog(root).create_account(
        name="Cold read", initial_cash="120000.00", command_key="cold-read"
    )

    reopened = AccountCatalog(root)
    assert reopened.list_accounts() == [created]
    assert reopened.profile_path(created["account_id"]).name == created["profile_name"]
    assert _account_identity(reopened.profile_path(created["account_id"]))["account_id"] == created[
        "account_id"
    ]


def test_catalog_read_waits_for_a_concurrent_process_lease(tmp_path: Path) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    account = catalog.create_account(
        name="Concurrent read", initial_cash="81000.00",
        command_key="concurrent-read",
    )
    ready = tmp_path / "lease-ready"
    release = tmp_path / "lease-release"
    child_stdout = tmp_path / "lease-holder.stdout.log"
    child_stderr = tmp_path / "lease-holder.stderr.log"
    temporary = tmp_path / "python-temp"
    temporary.mkdir()
    repository = Path(__file__).resolve().parents[1]
    child_code = """from pathlib import Path
import sys
import time

from aq_next.persistence.profile_lease import ProfileLease

root, ready, release = map(Path, sys.argv[1:4])
lease = ProfileLease.acquire(root)
ready.write_text("ready", encoding="utf-8")
deadline = time.monotonic() + 5.0
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.005)
lease.close()
"""
    environment = {
        key: os.environ[key]
        for key in ("PATH", "SYSTEMROOT", "WINDIR")
        if key in os.environ
    }
    environment["PYTHONPATH"] = str(repository / "src")
    environment["TEMP"] = str(temporary)
    environment["TMP"] = str(temporary)
    with child_stdout.open("w", encoding="utf-8") as stdout, child_stderr.open(
        "w", encoding="utf-8",
    ) as stderr:
        process = subprocess.Popen(
            [sys.executable, "-c", child_code, str(root), str(ready), str(release)],
            cwd=str(repository),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
        )
        try:
            deadline = time.monotonic() + 5.0
            while not ready.exists():
                if process.poll() is not None:
                    raise AssertionError(
                        f"catalog lease holder exited before acquiring its lease: {process.returncode}"
                    )
                if time.monotonic() >= deadline:
                    raise AssertionError("catalog lease holder did not become ready")
                time.sleep(0.01)

            with ThreadPoolExecutor(max_workers=1) as executor:
                result = executor.submit(catalog.profile_path, account["account_id"])
                time.sleep(0.1)
                assert not result.done(), "the concurrent catalog lease must be awaited"
                release.write_text("release", encoding="utf-8")
                assert result.result(timeout=3.0) == (
                    root.resolve() / "profiles" / account["profile_name"]
                )
        finally:
            release.write_text("release", encoding="utf-8")
            process.wait(timeout=5.0)
    assert process.returncode == 0, child_stderr.read_text(encoding="utf-8")


def test_account_profile_cannot_be_reused_as_catalog_application_root(tmp_path: Path) -> None:
    catalog = AccountCatalog(tmp_path / "application")
    created = catalog.create_account(
        name="Profile root guard", initial_cash="45000.00", command_key="root-guard"
    )
    profile = catalog.profile_path(created["account_id"])

    with pytest.raises(AccountCatalogError) as error:
        AccountCatalog(profile)
    assert error.value.code == "ACCOUNT_CATALOG_ROOT_NOT_INDEPENDENT"


def test_catalog_allows_reserved_background_hosts_directory(tmp_path: Path) -> None:
    root = tmp_path / "application"
    profiles = root / "profiles"
    host_registry = profiles / ".aqn-background-hosts"
    host_registry.mkdir(parents=True)

    catalog = AccountCatalog(root)
    first = catalog.create_account(
        name="Background host coexistence",
        initial_cash="55000.00",
        command_key="background-host-one",
    )
    assert catalog.list_accounts() == [first]
    assert catalog.profile_path(first["account_id"]).name == first["profile_name"]

    second = catalog.create_account(
        name="Second with background host",
        initial_cash="65000.00",
        command_key="background-host-two",
    )
    assert [item["account_id"] for item in catalog.list_accounts()] == [
        first["account_id"],
        second["account_id"],
    ]
    assert host_registry.is_dir()


def test_unregistered_restored_profile_stays_unadopted_and_is_preserved(
    tmp_path: Path,
) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    first = catalog.create_account(
        name="Current account", initial_cash="50000.00", command_key="current-account"
    )
    restored = root / "profiles" / "restored-legacy-profile"
    restored.mkdir()

    marker = restored / "preserve.txt"
    marker.write_bytes(b"original restored material")
    assert catalog.list_accounts() == [first]
    assert catalog.profile_path(first["account_id"]).is_dir()
    second = catalog.create_account(
        name="Another account", initial_cash="60000.00", command_key="another-account"
    )
    assert catalog.list_accounts() == [first, second]
    assert marker.read_bytes() == b"original restored material"


def test_archive_and_unarchive_are_durable_idempotent_and_preserve_profile_data(
    tmp_path: Path,
) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    archived = catalog.create_account(
        name="Lifecycle A", initial_cash="88000.00", command_key="lifecycle-create-a"
    )
    unaffected = catalog.create_account(
        name="Lifecycle B", initial_cash="132000.00", command_key="lifecycle-create-b"
    )
    profile = catalog.profile_path(archived["account_id"])
    ledger = profile / "paper.sqlite3"
    ledger_before = ledger.read_bytes()
    strategy = profile / "strategy-preservation-test.json"
    history = profile / "history-preservation-test.json"
    strategy.write_bytes(b"strategy material preserved")
    history.write_bytes(b"history material preserved")
    metadata = root / "accounts.json"
    guard_calls: list[Path] = []

    def occupancy_guard(path, catalog_lease, profile_lease):
        catalog_lease.assert_owner()
        profile_lease.assert_owner()
        guard_calls.append(path)

    first_archive = catalog.archive_account(
        account_id=archived["account_id"],
        command_key="archive-lifecycle-a",
        precommit_guard=occupancy_guard,
    )
    assert first_archive["status"] == "ARCHIVED"
    archived_metadata = metadata.read_bytes()
    replay_archive = AccountCatalog(root).archive_account(
        account_id=archived["account_id"],
        command_key="archive-lifecycle-a",
        precommit_guard=occupancy_guard,
    )
    assert replay_archive == first_archive
    assert metadata.read_bytes() == archived_metadata

    reopened = AccountCatalog(root)
    rows = reopened.list_accounts()
    assert [row["status"] for row in rows] == ["ARCHIVED", "ACTIVE"]
    assert rows[0]["initial_cash"] == "88000.00"
    assert rows[1]["account_id"] == unaffected["account_id"]
    assert reopened.profile_path(archived["account_id"]) == profile
    assert ledger.read_bytes() == ledger_before
    assert strategy.read_bytes() == b"strategy material preserved"
    assert history.read_bytes() == b"history material preserved"

    restored = reopened.unarchive_account(
        account_id=archived["account_id"],
        command_key="unarchive-lifecycle-a",
        precommit_guard=occupancy_guard,
    )
    assert restored["status"] == "ACTIVE"
    active_metadata = metadata.read_bytes()
    replay_restore = AccountCatalog(root).unarchive_account(
        account_id=archived["account_id"],
        command_key="unarchive-lifecycle-a",
        precommit_guard=occupancy_guard,
    )
    assert replay_restore == restored
    assert metadata.read_bytes() == active_metadata
    assert len(guard_calls) == 4


def test_foreign_profile_before_catalog_is_preserved(tmp_path: Path) -> None:
    root = tmp_path / "application"
    foreign = root / "profiles" / "restored-legacy-profile"
    foreign.mkdir(parents=True)
    catalog = AccountCatalog(root)
    assert catalog.list_accounts() == []
    first = catalog.create_account(name="New", initial_cash="1000.00", command_key="new")
    assert catalog.list_accounts() == [first]
    assert foreign.is_dir()


def test_lost_managed_metadata_is_not_treated_as_empty(tmp_path: Path) -> None:
    root = tmp_path / "application"
    orphan = root / "profiles" / ("profile-" + "a" * 32)
    orphan.mkdir(parents=True)
    catalog = AccountCatalog(root)
    with pytest.raises(AccountCatalogError) as error:
        catalog.list_accounts()
    assert error.value.code == "ACCOUNT_CATALOG_METADATA_MISSING"
    assert orphan.is_dir()


def test_unregistered_managed_profile_still_blocks_catalog(tmp_path: Path) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    catalog.create_account(name="First", initial_cash="1000.00", command_key="first")
    orphan = root / "profiles" / ("profile-" + "a" * 32)
    orphan.mkdir()
    with pytest.raises(AccountCatalogError) as error:
        catalog.list_accounts()
    assert error.value.code == "ACCOUNT_CATALOG_PROFILE_UNREGISTERED"
    assert orphan.is_dir()


def test_interrupted_publish_recovers_the_same_initialized_account(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    real_initializer = account_catalog_module.initialize_account
    initialized_ids: list[str] = []

    def initialize_then_interrupt(*args, **kwargs):
        receipt = real_initializer(*args, **kwargs)
        initialized_ids.append(receipt["account_id"])
        raise RuntimeError("simulated interruption before catalog publish")

    monkeypatch.setattr(account_catalog_module, "initialize_account", initialize_then_interrupt)
    with pytest.raises(RuntimeError, match="simulated interruption"):
        catalog.create_account(
            name="Recoverable", initial_cash="90000.00", command_key="recover-me"
        )
    assert len(initialized_ids) == 1
    assert catalog.list_accounts() == []

    monkeypatch.setattr(account_catalog_module, "initialize_account", real_initializer)
    recovered = catalog.create_account(
        name="Recoverable", initial_cash="90000.00", command_key="recover-me"
    )
    assert recovered["account_id"] == initialized_ids[0]
    assert len(catalog.list_accounts()) == 1
    assert _account_identity(catalog.profile_path(recovered["account_id"]))["account_id"] == recovered[
        "account_id"
    ]


def test_committed_accounts_remain_available_while_another_create_is_pending(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    committed = catalog.create_account(
        name="Already committed", initial_cash="110000.00", command_key="already-committed"
    )
    real_initializer = account_catalog_module.initialize_account
    initialized_ids: list[str] = []

    def initialize_then_interrupt(*args, **kwargs):
        receipt = real_initializer(*args, **kwargs)
        initialized_ids.append(receipt["account_id"])
        raise RuntimeError("simulated interruption before catalog publish")

    monkeypatch.setattr(account_catalog_module, "initialize_account", initialize_then_interrupt)
    with pytest.raises(RuntimeError, match="simulated interruption"):
        catalog.create_account(
            name="Pending account", initial_cash="90000.00", command_key="pending-account"
        )

    assert catalog.list_accounts() == [committed]
    committed_path = catalog.profile_path(committed["account_id"])
    assert committed_path == root.resolve() / "profiles" / committed["profile_name"]
    assert committed_path.is_dir()
    assert len(initialized_ids) == 1

    monkeypatch.setattr(account_catalog_module, "initialize_account", real_initializer)
    recovered = catalog.create_account(
        name="Pending account", initial_cash="90000.00", command_key="pending-account"
    )
    assert recovered["account_id"] == initialized_ids[0]
    assert [item["account_id"] for item in catalog.list_accounts()] == [
        committed["account_id"],
        recovered["account_id"],
    ]


def test_corrupt_or_missing_metadata_is_never_replaced_as_empty(tmp_path: Path) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    created = catalog.create_account(
        name="Preserve", initial_cash="70000.00", command_key="preserve"
    )
    metadata = root / "accounts.json"
    metadata.write_text("{invalid json", encoding="utf-8")
    damaged_bytes = metadata.read_bytes()

    with pytest.raises(AccountCatalogError) as read_error:
        catalog.list_accounts()
    assert read_error.value.code == "ACCOUNT_CATALOG_METADATA_INVALID"
    with pytest.raises(AccountCatalogError) as create_error:
        catalog.create_account(
            name="Must not replace", initial_cash="1000.00", command_key="new-command"
        )
    assert create_error.value.code == "ACCOUNT_CATALOG_METADATA_INVALID"
    assert metadata.read_bytes() == damaged_bytes
    assert created["profile_name"] in {entry.name for entry in (root / "profiles").iterdir()}


def test_catalog_rejects_profile_path_traversal(tmp_path: Path) -> None:
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    created = catalog.create_account(
        name="Path guard", initial_cash="50000.00", command_key="path-guard"
    )
    metadata = root / "accounts.json"
    original = json.loads(metadata.read_text(encoding="utf-8"))
    original["accounts"][0]["profile_name"] = "..\\outside"
    metadata.write_text(json.dumps(original), encoding="utf-8")
    with pytest.raises(AccountCatalogError) as error:
        catalog.profile_path(created["account_id"])
    assert error.value.code == "ACCOUNT_CATALOG_METADATA_INVALID"


def test_catalog_rejects_external_profile_links(tmp_path: Path) -> None:
    # A valid catalog entry must not redirect a service-created profile path
    # through a symlink or Windows junction to a directory outside profiles/.
    clean_root = tmp_path / "linked-application"
    linked_catalog = AccountCatalog(clean_root)
    linked_account = linked_catalog.create_account(
        name="Link guard", initial_cash="60000.00", command_key="link-guard"
    )
    profile = linked_catalog.profile_path(linked_account["account_id"])
    external = tmp_path / "external-profile"
    os.replace(profile, external)
    try:
        profile.symlink_to(external, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"directory symlinks are unavailable on this Windows host: {exc}")
    with pytest.raises(AccountCatalogError) as linked_error:
        linked_catalog.profile_path(linked_account["account_id"])
    assert linked_error.value.code == "ACCOUNT_CATALOG_PATH_UNTRUSTED"
    assert (external / "paper.sqlite3").is_file()
