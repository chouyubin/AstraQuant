from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import threading

import pytest

import aq_next.desktop as desktop
import aq_next.account_launch as account_launch
from aq_next.account_launch import AccountLauncher
from aq_next.paper_background_host import (
    BackgroundHostRecord,
    new_instance_id,
    profile_digest,
)


class FakeCatalog:
    def __init__(self, root: Path, rows: list[dict[str, object]]):
        self.root = root
        self._rows = rows
        self._paths = {
            row["account_id"]: root / "profiles" / row["profile_name"]
            for row in rows
        }

    def list_accounts(self):
        return [dict(row) for row in self._rows]

    def profile_path(self, account_id: str) -> Path:
        return self._paths[account_id]


class MemoryRegistry:
    def __init__(self):
        self.record = None

    def lookup(self, *, opener=None, timeout=0.5):
        del opener, timeout
        return self.record


class StatusMemoryRegistry(MemoryRegistry):
    def __init__(self, profile: Path, record=None, error=None):
        super().__init__()
        self.record = record
        self.error = error
        self.lookups = 0
        self.profile_digest = profile_digest(profile)
        self.path = (
            profile.parent / ".aqn-background-hosts"
            / f"{self.profile_digest}.json"
        )

    def lookup(self, *, opener=None, timeout=0.5):
        del opener, timeout
        self.lookups += 1
        if self.error is not None:
            raise self.error
        return self.record


class FakeProcess:
    def __init__(self, exit_code=None):
        self.exit_code = exit_code

    def poll(self):
        return self.exit_code


def _row(account_id="acct-a", profile_name="paper-a", status="ACTIVE"):
    return {
        "account_id": account_id,
        "name": account_id,
        "initial_cash": "100000.00",
        "profile_name": profile_name,
        "status": status,
    }


def _catalog(tmp_path, rows=None):
    root = tmp_path / "app data"
    profiles = root / "profiles"
    profiles.mkdir(parents=True)
    rows = [_row()] if rows is None else rows
    for row in rows:
        (profiles / row["profile_name"]).mkdir()
    return FakeCatalog(root, rows)


def _record(profile: Path, *, url="http://127.0.0.1:8765/"):
    return BackgroundHostRecord(
        profile_digest(profile), new_instance_id(), os.getpid(), url,
    )


def _desktop_command(profile: Path):
    return [
        "python", "-m", "aq_next.desktop", "--profile-root", str(profile),
    ]


def _status_launcher(catalog, registries):
    return AccountLauncher(
        catalog,
        registry_factory=lambda profile: registries[str(Path(profile).resolve())],
        process_launcher=lambda *_args, **_kwargs: pytest.fail(
            "account_status must not launch a process"
        ),
    )


def test_launch_uses_desktop_entry_app_data_root_and_hidden_console(tmp_path, monkeypatch):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    calls = []
    process = FakeProcess()

    def launch(command, **options):
        calls.append((command, options))
        registry.record = _record(profile)
        return process

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", "C:/stale/app-data")
    monkeypatch.setenv("AQ_LAUNCH_TEST_INHERITED", "keep")
    original_command = desktop._host_launch_command
    command_paths = []

    def command_factory(path):
        command_paths.append(Path(path))
        return original_command(path)

    monkeypatch.setattr(desktop, "_host_launch_command", command_factory)
    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
        startup_timeout_seconds=0,
    )

    result = launcher.open_account("acct-a")

    assert result == {
        "account_id": "acct-a", "status": "RUNNING", "url": "http://127.0.0.1:8765/",
        "foreground_requested": False,
    }
    assert len(calls) == 1
    command, options = calls[0]
    assert command == original_command(profile)
    assert command_paths == [profile]
    assert command[-2:] == ["--profile-root", str(profile)]
    assert options["cwd"] == catalog.root.resolve()
    assert options["env"]["AQ_NEXT_DATA_DIR"] == str(catalog.root.resolve())
    assert options["env"]["AQ_LAUNCH_TEST_INHERITED"] == "keep"
    assert options["stdin"] is subprocess.DEVNULL
    assert options["stdout"] is subprocess.DEVNULL
    assert options["stderr"] is subprocess.DEVNULL
    assert options["close_fds"] is True
    if os.name == "nt":
        assert options["creationflags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0)
    else:
        assert "creationflags" not in options
    assert os.environ["AQ_NEXT_DATA_DIR"] == "C:/stale/app-data"


def test_verified_existing_host_is_reused_without_relaunch(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    registry.record = _record(profile, url="http://127.0.0.1:8766/")

    def unexpected_launch(*_args, **_kwargs):
        raise AssertionError("existing account host must be reused")

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=unexpected_launch,
    )
    assert launcher.open_account("acct-a") == {
        "account_id": "acct-a", "status": "RUNNING", "url": "http://127.0.0.1:8766/",
        "foreground_requested": False,
    }


@pytest.mark.parametrize(
    ("account_id", "status", "profile_override", "reason"),
    [
        ("missing", "ACTIVE", None, "ACCOUNT_NOT_FOUND"),
        ("acct-a", "ARCHIVED", None, "ACCOUNT_ARCHIVED"),
        ("acct-a", "ACTIVE", "outside", "ACCOUNT_PROFILE_PATH_UNSAFE"),
    ],
)
def test_unknown_archived_and_out_of_root_accounts_never_launch(
    tmp_path, account_id, status, profile_override, reason,
):
    catalog = _catalog(tmp_path, [_row(status=status)])
    if profile_override == "outside":
        outside = tmp_path / "outside-profile"
        outside.mkdir()
        catalog._paths["acct-a"] = outside
    launches = []
    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: MemoryRegistry(),
        process_launcher=lambda *args, **kwargs: launches.append((args, kwargs)),
    )

    result = launcher.open_account(account_id)

    assert result["status"] == "FAILED"
    assert result["reason_code"] == reason
    assert result["url"] is None
    assert launches == []


def test_catalog_lease_error_is_not_misreported_as_unsafe_profile(
    tmp_path,
):
    from aq_next.account_catalog import AccountCatalogError

    catalog = _catalog(tmp_path)

    def unavailable_profile_path(_account_id):
        raise AccountCatalogError(
            "ACCOUNT_CATALOG_LEASE_UNAVAILABLE",
            cause_code="PROFILE_IN_USE",
        )

    catalog.profile_path = unavailable_profile_path
    result = AccountLauncher(catalog).account_status("acct-a")

    assert result["status"] == "FAILED"
    assert result["reason_code"] == "ACCOUNT_CATALOG_UNAVAILABLE"


def test_starting_host_is_not_relaunched_while_child_is_alive(tmp_path):
    catalog = _catalog(tmp_path)
    registry = MemoryRegistry()
    process = FakeProcess()
    launches = []

    def launch(*args, **kwargs):
        launches.append((args, kwargs))
        return process

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
        startup_timeout_seconds=0,
    )
    first = launcher.open_account("acct-a")
    second = launcher.open_account("acct-a")

    assert first["status"] == "STARTING"
    assert first["url"] is None
    assert first["reason_code"] == "HOST_IDENTITY_NOT_READY"
    assert second["status"] == "STARTING"
    assert second["url"] is None
    assert len(launches) == 1


def test_failed_child_is_reported_without_claiming_running(tmp_path):
    catalog = _catalog(tmp_path)
    registry = MemoryRegistry()
    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=lambda *_args, **_kwargs: FakeProcess(exit_code=2),
        startup_timeout_seconds=0,
    )

    result = launcher.open_account("acct-a")

    assert result["status"] == "FAILED"
    assert result["reason_code"] == "HOST_EXITED_BEFORE_READY"
    assert result["url"] is None


def test_same_account_concurrent_requests_start_one_child(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    entered = threading.Event()
    release = threading.Event()
    launches = []

    def launch(command, **kwargs):
        launches.append((command, kwargs))
        entered.set()
        assert release.wait(3.0)
        registry.record = _record(profile)
        return FakeProcess()

    first_launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
        startup_timeout_seconds=0,
    )
    second_launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
        startup_timeout_seconds=0,
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(first_launcher.open_account, "acct-a")
        assert entered.wait(2.0)
        second = pool.submit(second_launcher.open_account, "acct-a")
        release.set()
        first_result = first.result(timeout=3.0)
        second_result = second.result(timeout=3.0)

    assert first_result["status"] == second_result["status"] == "RUNNING"
    assert len(launches) == 1


def test_different_accounts_can_start_in_parallel(tmp_path):
    rows = [_row("acct-a", "paper-a"), _row("acct-b", "paper-b")]
    catalog = _catalog(tmp_path, rows)
    registries = {
        str(catalog.profile_path(row["account_id"]).resolve()): MemoryRegistry()
        for row in rows
    }
    barrier = threading.Barrier(2)
    launches = []
    launch_guard = threading.Lock()

    def launch(command, **kwargs):
        profile = Path(command[-1])
        with launch_guard:
            launches.append(profile)
        barrier.wait(timeout=3.0)
        registries[str(profile)].record = _record(profile)
        return FakeProcess()

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda profile: registries[str(profile)],
        process_launcher=launch,
        startup_timeout_seconds=0,
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(launcher.open_account, "acct-a"),
            pool.submit(launcher.open_account, "acct-b"),
        ]
        results = [future.result(timeout=4.0) for future in futures]

    assert [result["status"] for result in results] == ["RUNNING", "RUNNING"]
    assert len(launches) == 2
    assert len(set(launches)) == 2


def test_existing_host_foreground_request_starts_original_desktop_attach(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    registry.record = _record(profile, url="http://127.0.0.1:8770/")
    calls = []

    def launch(command, **options):
        calls.append((command, options))
        return FakeProcess()

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
    )

    result = launcher.open_account("acct-a", foreground=True)

    assert result == {
        "account_id": "acct-a", "status": "RUNNING", "url": "http://127.0.0.1:8770/",
        "foreground_requested": True,
    }
    assert len(calls) == 1
    command, options = calls[0]
    assert command == desktop._host_launch_command(profile)
    assert command[-2:] == ["--profile-root", str(profile)]
    assert options["cwd"] == catalog.root.resolve()
    assert options["env"]["AQ_NEXT_DATA_DIR"] == str(catalog.root.resolve())
    assert options["close_fds"] is True
    if os.name == "nt":
        assert options["creationflags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0)


def test_existing_backend_reports_foreground_attach_failure_explicitly(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    registry.record = _record(profile, url="http://127.0.0.1:8771/")

    def failed_launch(*_args, **_kwargs):
        raise OSError("injected process start failure")

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=failed_launch,
    )

    result = launcher.open_account("acct-a", foreground=True)

    assert result == {
        "account_id": "acct-a", "status": "RUNNING", "url": "http://127.0.0.1:8771/",
        "foreground_requested": False,
        "reason_code": "FOREGROUND_START_FAILED",
    }


def test_foreground_request_after_hidden_owner_start_is_not_permanently_blocked(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    owner_process = FakeProcess()
    attach_process = FakeProcess()
    launches = []

    def launch(command, **options):
        launches.append((command, options))
        return owner_process if len(launches) == 1 else attach_process

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
        startup_timeout_seconds=0,
    )
    starting = launcher.open_account("acct-a")
    assert starting["status"] == "STARTING"
    assert starting["foreground_requested"] is False
    registry.record = _record(profile, url="http://127.0.0.1:8772/")

    foreground = launcher.open_account("acct-a", foreground=True)

    assert foreground["status"] == "RUNNING"
    assert foreground["url"] == "http://127.0.0.1:8772/"
    assert foreground["foreground_requested"] is True
    assert len(launches) == 2


def test_new_host_startup_itself_is_the_foreground_request(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    calls = []

    def launch(command, **options):
        calls.append((command, options))
        registry.record = _record(profile, url="http://127.0.0.1:8773/")
        return FakeProcess()

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
        startup_timeout_seconds=0,
    )

    result = launcher.open_account("acct-a", foreground=True)

    assert result["status"] == "RUNNING"
    assert result["url"] == "http://127.0.0.1:8773/"
    assert result["foreground_requested"] is True
    assert len(calls) == 1


def test_concurrent_foreground_requests_share_one_live_attach_process(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = MemoryRegistry()
    registry.record = _record(profile, url="http://127.0.0.1:8774/")
    entered = threading.Event()
    release = threading.Event()
    launches = []

    def launch(command, **options):
        launches.append((command, options))
        entered.set()
        assert release.wait(3.0)
        return FakeProcess()

    first_launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
    )
    second_launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=launch,
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(first_launcher.open_account, "acct-a", foreground=True)
        assert entered.wait(2.0)
        second = pool.submit(second_launcher.open_account, "acct-a", foreground=True)
        release.set()
        first_result = first.result(timeout=3.0)
        second_result = second.result(timeout=3.0)

    assert first_result["foreground_requested"] is True
    assert second_result["foreground_requested"] is True
    assert len(launches) == 1


def test_account_status_reports_only_an_identity_verified_existing_host(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = StatusMemoryRegistry(
        profile, record=_record(profile, url="http://127.0.0.1:8790/"),
    )
    launcher = _status_launcher(catalog, {str(profile): registry})

    result = launcher.account_status("acct-a")

    assert result == {
        "account_id": "acct-a",
        "status": "RUNNING",
        "reason_code": "HOST_IDENTITY_VERIFIED",
        "url": "http://127.0.0.1:8790/",
    }


def test_account_status_distinguishes_no_host_from_unverified_registry(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = StatusMemoryRegistry(profile)
    launcher = _status_launcher(catalog, {str(profile): registry})

    assert launcher.account_status("acct-a") == {
        "account_id": "acct-a",
        "status": "OFFLINE",
        "reason_code": "HOST_NOT_RUNNING",
    }

    registry.path.parent.mkdir()
    registry.path.write_text("stale identity record", encoding="utf-8")
    assert launcher.account_status("acct-a") == {
        "account_id": "acct-a",
        "status": "FAILED",
        "reason_code": "HOST_IDENTITY_UNVERIFIED",
    }


def test_account_status_reports_this_process_startup_child_without_launching(tmp_path):
    catalog = _catalog(tmp_path)
    profile = catalog.profile_path("acct-a").resolve()
    registry = StatusMemoryRegistry(profile)
    launcher = _status_launcher(catalog, {str(profile): registry})
    lock_key = (os.path.normcase(str(catalog.root.resolve())), "acct-a")
    account_launch._ACCOUNT_LAUNCH_CHILDREN[lock_key] = (
        profile, FakeProcess(), False,
    )

    try:
        assert launcher.account_status("acct-a") == {
            "account_id": "acct-a",
            "status": "STARTING",
            "reason_code": "HOST_START_IN_PROGRESS",
        }
    finally:
        account_launch._ACCOUNT_LAUNCH_CHILDREN.pop(lock_key, None)


def test_account_status_errors_are_isolated_per_account(tmp_path):
    rows = [_row("acct-a", "paper-a"), _row("acct-b", "paper-b")]
    catalog = _catalog(tmp_path, rows)
    profiles = {
        row["account_id"]: catalog.profile_path(row["account_id"]).resolve()
        for row in rows
    }
    registries = {
        str(profiles["acct-a"]): StatusMemoryRegistry(
            profiles["acct-a"], error=OSError("registry read failed"),
        ),
        str(profiles["acct-b"]): StatusMemoryRegistry(
            profiles["acct-b"], record=_record(profiles["acct-b"]),
        ),
    }
    launcher = _status_launcher(catalog, registries)

    assert launcher.account_status("acct-a") == {
        "account_id": "acct-a",
        "status": "FAILED",
        "reason_code": "HOST_REGISTRY_UNAVAILABLE",
    }
    assert launcher.account_status("acct-b") == {
        "account_id": "acct-b",
        "status": "RUNNING",
        "reason_code": "HOST_IDENTITY_VERIFIED",
        "url": "http://127.0.0.1:8765/",
    }


def test_account_status_reports_archived_without_registry_or_launch(tmp_path):
    catalog = _catalog(tmp_path, [_row(status="ARCHIVED")])
    calls = []
    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: calls.append("registry"),
        process_launcher=lambda *_args, **_kwargs: calls.append("launch"),
    )

    assert launcher.account_status("acct-a") == {
        "account_id": "acct-a",
        "status": "ARCHIVED",
        "reason_code": "ACCOUNT_ARCHIVED",
    }
    assert calls == []


def test_archive_rejects_identity_verified_running_host(tmp_path):
    from aq_next.account_catalog import AccountCatalog

    catalog = AccountCatalog(tmp_path / "managed")
    account = catalog.create_account(
        name="Occupied", initial_cash="70000.00", command_key="occupied-create"
    )
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(profile, record=_record(profile))
    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=lambda *_args, **_kwargs: pytest.fail(
            "archiving must not start or terminate a process"
        ),
    )

    result = launcher.archive_account(
        account["account_id"], command_key="archive-while-running"
    )

    assert result["status"] == "FAILED"
    assert result["reason_code"] == "ACCOUNT_HOST_OCCUPIED"
    assert catalog.list_accounts() == [account]
    assert registry.lookups == 1


def test_archive_rejects_profile_lease_owner_even_if_registry_looks_offline(
    tmp_path, monkeypatch,
):
    from aq_next.account_catalog import AccountCatalog
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    catalog = AccountCatalog(tmp_path / "managed")
    account = catalog.create_account(
        name="Leased host", initial_cash="70500.00", command_key="leased-create"
    )
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(profile)
    real_acquire = ProfileLease.acquire

    def acquire_with_live_owner(cls, profile_root):
        if Path(profile_root).resolve() == profile:
            raise ProfileLeaseError("PROFILE_IN_USE", "isolated test host owns this profile")
        return real_acquire(profile_root)

    monkeypatch.setattr(ProfileLease, "acquire", classmethod(acquire_with_live_owner))
    launcher = AccountLauncher(
        catalog, registry_factory=lambda _profile: registry,
    )

    result = launcher.archive_account(
        account["account_id"], command_key="archive-profile-lease-owner"
    )

    assert result["status"] == "FAILED"
    assert result["reason_code"] == "ACCOUNT_PROFILE_IN_USE"
    assert registry.lookups == 0
    assert catalog.list_accounts() == [account]


def test_archive_rechecks_host_after_first_offline_probe(tmp_path):
    from aq_next.account_catalog import AccountCatalog

    catalog = AccountCatalog(tmp_path / "managed")
    account = catalog.create_account(
        name="Appearing host", initial_cash="71000.00", command_key="appearing-create"
    )
    profile = catalog.profile_path(account["account_id"]).resolve()

    class AppearingHostRegistry(StatusMemoryRegistry):
        def lookup(self, *, opener=None, timeout=0.5):
            self.lookups += 1
            del opener, timeout
            return None if self.lookups == 1 else _record(profile)

    registry = AppearingHostRegistry(profile)
    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        process_launcher=lambda *_args, **_kwargs: pytest.fail(
            "archiving must not start or terminate a process"
        ),
        sleeper=lambda _seconds: None,
    )

    result = launcher.archive_account(
        account["account_id"], command_key="archive-second-probe"
    )

    assert result["status"] == "FAILED"
    assert result["reason_code"] == "ACCOUNT_HOST_OCCUPIED"
    assert registry.lookups == 2
    assert catalog.list_accounts() == [account]


def test_archive_refuses_unverified_registry_instead_of_treating_it_as_offline(tmp_path):
    from aq_next.account_catalog import AccountCatalog

    catalog = AccountCatalog(tmp_path / "managed")
    account = catalog.create_account(
        name="Stale host", initial_cash="72000.00", command_key="stale-create"
    )
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(profile)
    registry.path.parent.mkdir()
    registry.path.write_text("stale registry marker", encoding="utf-8")
    launcher = AccountLauncher(
        catalog, registry_factory=lambda _profile: registry,
    )

    result = launcher.archive_account(
        account["account_id"], command_key="archive-stale-host"
    )

    assert result["status"] == "FAILED"
    assert result["reason_code"] == "ACCOUNT_HOST_IDENTITY_UNVERIFIED"
    assert catalog.list_accounts() == [account]


def test_comparison_owner_unavailable_preserves_verified_host_binding_without_financial_values(tmp_path):
    from aq_next.account_http import AccountHttpService

    catalog = _catalog(tmp_path)
    account = catalog.list_accounts()[0]
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(
        profile,
        record=_record(profile, url="http://127.0.0.1:8791/"),
    )
    calls = []

    class Response:
        def __init__(self, status, body):
            self.status = status
            self._body = json.dumps(body).encode("utf-8")

        def read(self, amount=-1):
            return self._body if amount < 0 else self._body[:amount]

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def opener(url, *, timeout):
        calls.append((url, timeout))
        if url.endswith("/api/accounts/comparison-snapshot"):
            return Response(503, {
                "error": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                "code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
            })
        if url.endswith("/api/accounts/current"):
            return Response(200, {"status": "MANAGED", "account": account})
        pytest.fail(f"unexpected comparison route: {url}")

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        opener=opener,
    )

    result = launcher.account_comparison(account["account_id"])

    assert result == {
        "account_id": account["account_id"],
        "host_status": "RUNNING",
        "host_identity_verified": True,
        "account_binding": {
            "account_id": account["account_id"],
            "initial_cash": account["initial_cash"],
            "profile_name": account["profile_name"],
            "status": "ACTIVE",
        },
        "reason_code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
        "snapshot": None,
    }
    assert [url.rsplit("/", 1)[-1] for url, _timeout in calls] == [
        "comparison-snapshot", "current",
    ]

    row = AccountHttpService._comparison_rows([account], launcher)[0]
    assert row["status"] == "UNAVAILABLE"
    assert row["host_status"] == "RUNNING"
    assert row["identity_verified"] is True
    assert row["reason_code"] == "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"
    assert row["values"]["initial_cash"] == account["initial_cash"]
    assert row["values"]["cash"] is None
    assert set(row["field_reasons"].values()) == {
        "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
    }



def test_comparison_current_request_timeout_remains_unverified(tmp_path):
    catalog = _catalog(tmp_path)
    account = catalog.list_accounts()[0]
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(profile, record=_record(profile))
    timeouts = []

    class Response:
        status = 503

        def read(self, amount=-1):
            body = json.dumps({
                "error": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                "code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
            }).encode("utf-8")
            return body if amount < 0 else body[:amount]

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def opener(url, *, timeout):
        timeouts.append((url, timeout))
        if url.endswith("/api/accounts/comparison-snapshot"):
            return Response()
        if url.endswith("/api/accounts/current"):
            raise TimeoutError()
        pytest.fail(f"unexpected comparison route: {url}")

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        opener=opener,
    )

    result = launcher.account_comparison(account["account_id"])

    assert result["host_status"] == "FAILED"
    assert result["host_identity_verified"] is False
    assert result["reason_code"] == "COMPARISON_CURRENT_REQUEST_DEADLINE_EXCEEDED"
    assert result["snapshot"] is None
    assert [url.rsplit("/", 1)[-1] for url, _timeout in timeouts] == [
        "comparison-snapshot", "current",
    ]
    assert all(0 < timeout <= 1.0 for _url, timeout in timeouts)

def test_comparison_owner_binding_mismatch_stays_unverified(tmp_path):
    catalog = _catalog(tmp_path)
    account = catalog.list_accounts()[0]
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(profile, record=_record(profile))

    class Response:
        def __init__(self, status, body):
            self.status = status
            self._body = json.dumps(body).encode("utf-8")

        def read(self, amount=-1):
            return self._body if amount < 0 else self._body[:amount]

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def opener(url, *, timeout):
        del timeout
        if url.endswith("/api/accounts/comparison-snapshot"):
            return Response(503, {
                "error": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                "code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
            })
        return Response(200, {
            "status": "MANAGED",
            "account": {**account, "initial_cash": "90000.00"},
        })

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        opener=opener,
    )

    result = launcher.account_comparison(account["account_id"])

    assert result["host_status"] == "FAILED"
    assert result["host_identity_verified"] is False
    assert result["reason_code"] == "ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH"
    assert result["snapshot"] is None


def test_comparison_does_not_use_binding_fallback_for_other_owner_errors(tmp_path):
    catalog = _catalog(tmp_path)
    account = catalog.list_accounts()[0]
    profile = catalog.profile_path(account["account_id"]).resolve()
    registry = StatusMemoryRegistry(profile, record=_record(profile))
    calls = []

    class Response:
        status = 503

        def read(self, amount=-1):
            body = json.dumps({
                "error": "ACCOUNT_COMPARISON_SNAPSHOT_INVALID",
                "code": "ACCOUNT_COMPARISON_SNAPSHOT_INVALID",
            }).encode("utf-8")
            return body if amount < 0 else body[:amount]

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def opener(url, *, timeout):
        del timeout
        calls.append(url)
        return Response()

    launcher = AccountLauncher(
        catalog,
        registry_factory=lambda _profile: registry,
        opener=opener,
    )

    result = launcher.account_comparison(account["account_id"])

    assert result["host_status"] == "FAILED"
    assert result["host_identity_verified"] is False
    assert result["reason_code"] == "ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE"
    assert len(calls) == 1


def test_project_comparison_still_requires_and_uses_matching_owner_ledger_snapshot():
    account = _row()
    snapshot = {
        "schema": "AQN-ACCOUNT-COMPARISON-SNAPSHOT/2",
        "account_id": "acct-a",
        "runtime": {
            "strategy_version": "v1",
            "ledger": {
                "account_id": "acct-a",
                "initial_cash": "100000.00",
                "cash": "98765.43",
                "version": 3,
            },
        },
        "portfolio": {
            "schema": "AQN-INDICATIVE-PORTFOLIO/1",
            "status": "UNAVAILABLE",
            "display_only": True,
            "execution_authority": False,
            "ledger_version": 3,
            "net_asset_estimate": None,
            "market_value_estimate": None,
            "unrealized_pnl_estimate": None,
            "total_pnl_estimate": None,
            "position_count": 0,
            "missing_instrument_count": 0,
            "missing_instruments": [],
            "mark_observations": [],
            "mark_observations_truncated": False,
            "valuation_reference": None,
        },
        "history": {
            "status": "ABSENT",
            "latest": None,
            "high_water_mark": None,
            "reason_code": "DAILY_NAV_HISTORY_NOT_PRESENT",
        },
        "application": {"status": "OPEN"},
        "scheduler": {
            "status": "AVAILABLE",
            "plan_state": "STOPPED",
            "process_state": "IDLE",
            "next_run_at": None,
            "last_run_at": None,
            "last_task_key": None,
            "last_outcome_status": None,
            "reason_code": None,
        },
    }

    result = account_launch.project_account_comparison(
        account,
        snapshot,
        host_status="RUNNING",
        host_identity_verified=True,
    )

    assert result["host_status"] == "RUNNING"
    assert result["identity_verified"] is True
    assert result["values"]["initial_cash"] == "100000.00"
    assert result["values"]["cash"] == "98765.43"
