from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from threading import Event, Thread
import hashlib
import http.client
import json

import pytest

from aq_next.account_http import AccountHttpService
from aq_next.web import Handler


@contextmanager
def server_for(service, *, fenced=False):
    class AccountHandler(Handler):
        _aqn_account_directory = service

        def _host_exit_authorize(self, method, path):
            if fenced:
                self._send(503, {"error": "PAPER_HOST_EXIT_FENCED"})
                return False
            return super()._host_exit_authorize(method, path)

        def _restore_marker_status(self):
            return "ABSENT"

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), AccountHandler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        def request(method, path, payload=None, *, csrf=True, origin=None):
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            headers = {"Content-Type": "application/json"}
            if csrf:
                from aq_next.web import _CSRF_TOKEN
                headers["X-AQN-CSRF"] = _CSRF_TOKEN
            if origin:
                headers["Origin"] = origin
            body = json.dumps(payload) if payload is not None else None
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            result = response.status, json.loads(response.read())
            connection.close()
            return result
        yield request
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


class Catalog:
    def __init__(self):
        self.entries = []

    def list_accounts(self):
        return self.entries.copy()

    def create_account(self, **payload):
        entry = {"account_id": "paper-account-test", "name": payload["name"],
                 "initial_cash": payload["initial_cash"], "status": "ACTIVE", "profile_name": "test"}
        self.entries.append(entry)
        return entry


class Launcher:
    def __init__(self):
        self.lifecycle_calls = []

    def open_account(self, account_id, *, foreground=False):
        return {"account_id": account_id, "status": "STARTING"}

    def archive_account(self, account_id, *, command_key):
        self.lifecycle_calls.append(("ARCHIVE", account_id, command_key))
        return {"account_id": account_id, "status": "ARCHIVED"}

    def unarchive_account(self, account_id, *, command_key):
        self.lifecycle_calls.append(("UNARCHIVE", account_id, command_key))
        return {"account_id": account_id, "status": "ACTIVE"}


def service_with_owners(tmp_path):
    service = AccountHttpService(tmp_path)
    service._catalog, service._launcher = Catalog(), Launcher()
    return service


def test_account_routes_create_list_open_and_reject_path_injection(tmp_path):
    service = service_with_owners(tmp_path)
    with server_for(service) as request:
        assert request("GET", "/api/accounts") == (200, {"accounts": []})
        payload = {"name": "comparison", "initial_cash": "200000", "command_key": "create-one"}
        status, body = request("POST", "/api/accounts/create", payload)
        assert status == 200 and body["account"]["initial_cash"] == "200000"
        assert len(request("GET", "/api/accounts")[1]["accounts"]) == 1
        assert request("POST", "/api/accounts/open", {"account_id": "paper-account-test"})[1]["status"] == "STARTING"
        assert request("POST", "/api/accounts/create", dict(payload, profile_path="../foreign"))[0] == 400
        assert len(service._catalog.entries) == 1


def test_new_account_mutations_keep_csrf_origin_and_host_exit_fences(tmp_path):
    service = service_with_owners(tmp_path)
    payload = {"name": "a", "initial_cash": "100", "command_key": "a"}
    with server_for(service) as request:
        assert request("POST", "/api/accounts/create", payload, csrf=False)[0] == 403
        assert request("POST", "/api/accounts/create", payload, origin="https://foreign.example")[0] == 403
    with server_for(service, fenced=True) as request:
        assert request("POST", "/api/accounts/create", payload)[0] == 503
        assert request("GET", "/api/accounts")[0] == 503
    assert service._catalog.entries == []


def test_account_errors_do_not_expose_exception_details(tmp_path):
    service = service_with_owners(tmp_path)
    def fail():
        raise RuntimeError("private path or provider details")
    service._catalog.list_accounts = fail
    assert service.dispatch("GET", "/api/accounts") == (503, {"error": "ACCOUNT_SERVICE_UNAVAILABLE"})


@pytest.mark.parametrize("prepare_identity", [False, True])
def test_current_account_uses_only_verified_profile_identity_when_catalog_lookup_is_unregistered(
    tmp_path, monkeypatch, prepare_identity,
):
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for, create_bootstrap_application,
    )
    from aq_next.account_catalog import AccountCatalog
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_bootstrap

    data_root = tmp_path / "user-data"
    catalog = AccountCatalog(data_root)
    catalog.create_account(
        name="catalog-seed", initial_cash="100000.00",
        command_key="profile-only-catalog-seed",
    )
    catalog_bytes_before = (data_root / "accounts.json").read_bytes()
    unregistered_profile = data_root / "profiles" / ("profile-" + "a" * 32)
    unregistered_profile.mkdir(parents=True)
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))

    profile = tmp_path / "original-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    server = None
    thread = None
    try:
        account_id = None
        if prepare_identity:
            workbench = bootstrap_workbench_for(bootstrap)
            workbench.execute("initialize_account", {
                "command_key": "profile-only-http-init",
                "initial_cash": "100000.00",
            })
            configuration = workbench.execute("derive_account_configuration", {
                "minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": "controlled-unavailable-model",
                    "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
                    "trading_days": ["2026-09-28", "2026-09-29"],
                    "data_binding_id": "CONTROLLED_TEMP_PROFILE",
                    "clock_binding_id": "system-clock",
                },
            })["configuration"]
            workbench.execute("configure_account", {
                "command_key": "profile-only-http-configure",
                "configuration": configuration,
            })
            workbench.execute("assemble_account", {
                "command_key": "profile-only-http-assemble",
            })
            account_id = bootstrap.account_setup()["account"]["account_id"]

        handler = handler_for_bootstrap(bootstrap)
        assert handler._aqn_account_directory.dispatch(
            "GET", "/api/accounts/current",
        ) == (503, {"error": "ACCOUNT_CATALOG_PROFILE_UNREGISTERED"})

        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        server.daemon_threads = True
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        connection = http.client.HTTPConnection(
            "127.0.0.1", server.server_port, timeout=5,
        )
        try:
            connection.request("GET", "/api/accounts/current")
            response = connection.getresponse()
            status = response.status
            body = json.loads(response.read())
        finally:
            connection.close()

        if prepare_identity:
            assert status == 200
            assert body["schema"] == "AQN-CURRENT-ACCOUNT/1"
            assert body["status"] == "PROFILE_ONLY"
            assert body["catalog_status"] == "NOT_VERIFIED"
            assert body["account"]["account_id"] == account_id
            assert body["identity_validation"] == {
                "profile_lease": "VERIFIED",
                "account_setup": "VERIFIED",
                "configuration": "VERIFIED",
                "assembly": "VERIFIED",
            }
        else:
            assert status == 503
            assert body == {"error": "ACCOUNT_CATALOG_PROFILE_UNREGISTERED"}
        assert bootstrap.paper_application is None
        assert unregistered_profile.is_dir()
        assert (data_root / "accounts.json").read_bytes() == catalog_bytes_before
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=5)
        bootstrap.close()
        lease.close()


def test_real_http_two_accounts_cold_read_and_live_host_reconnect(tmp_path, monkeypatch):
    from contextlib import ExitStack
    from aq_next.account_catalog import AccountCatalog
    from aq_next.account_launch import AccountLauncher
    from aq_next.paper_account import inspect_account_identity
    from aq_next.paper_background_host import BackgroundHostRegistry, bind_identity_handler, new_instance_id
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_bootstrap

    root = tmp_path / "app"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(root))
    service = AccountHttpService(root)
    with server_for(service) as request:
        accounts = []
        for index, cash in enumerate(("100000.00", "260000.00")):
            payload = {"name": "Account " + str(index), "initial_cash": cash, "command_key": "http-" + str(index)}
            status, body = request("POST", "/api/accounts/create", payload)
            assert status == 200, body
            accounts.append(body["account"])
            assert request("POST", "/api/accounts/create", payload) == (200, body)
        assert accounts[0]["account_id"] != accounts[1]["account_id"]
    catalog = AccountCatalog(root)
    assert catalog.list_accounts() == accounts
    paths = [catalog.profile_path(row["account_id"]) for row in accounts]
    for path, row in zip(paths, accounts):
        identity = inspect_account_identity(path)
        assert identity["account"]["account_id"] == row["account_id"]
        assert identity["account"]["initial_cash"] == row["initial_cash"]

    # Real HTTP endpoints and original Bootstrap/Lease, no GUI, model or feed.
    with ExitStack() as cleanup:
        urls = []
        for path in paths:
            lease = ProfileLease.acquire(path)
            cleanup.callback(lease.close)
            app = create_bootstrap_application(path, lease)
            handler = handler_for_bootstrap(app)
            instance = new_instance_id()
            handler = bind_identity_handler(handler, profile_root=path, instance_id=instance)
            server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            server.daemon_threads = True
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            cleanup.callback(thread.join)
            cleanup.callback(server.server_close)
            cleanup.callback(server.shutdown)
            url = 'http://127.0.0.1:' + str(server.server_port) + '/'
            registry = BackgroundHostRegistry(path)
            registry.publish(url, instance_id=instance)
            cleanup.callback(lambda r=registry, i=instance: r.remove_if_owned(instance_id=i))
            urls.append(url)
        foreground_commands = []
        class ForegroundProcess:
            def poll(self):
                return None
        def foreground_request(command, **options):
            foreground_commands.append((command, options))
            return ForegroundProcess()
        launcher = AccountLauncher(catalog, process_launcher=foreground_request)
        service._catalog, service._launcher = catalog, launcher
        with server_for(service) as request:
            status, listing = request("GET", "/api/accounts")
            assert status == 200
            assert listing["accounts"] == accounts
            assert listing["comparison"]["schema"] == "AQN-ACCOUNT-COMPARISON/1"
            comparison_rows = listing["comparison"]["rows"]
            assert [row["account_id"] for row in comparison_rows] == [
                row["account_id"] for row in accounts
            ]
            for row, account in zip(comparison_rows, accounts):
                assert row["status"] == "UNAVAILABLE"
                assert row["host_status"] == "RUNNING"
                assert row["identity_verified"] is True
                assert row["reason_code"] == "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"
                assert row["values"]["initial_cash"] == account["initial_cash"]
                assert row["values"]["cash"] is None
            assert foreground_commands == []
            for row, url in zip(accounts, urls):
                status, body = request("POST", "/api/accounts/open", {"account_id": row["account_id"]})
                assert status == 200 and body["status"] == "RUNNING", body
                assert body["url"] == url
                assert body["foreground_requested"] is True
        assert len(foreground_commands) == 2
        assert {command[-1] for command, _ in foreground_commands} == {str(path) for path in paths}
        assert all(options["cwd"] == root for _, options in foreground_commands)
    assert AccountCatalog(root).list_accounts() == accounts


def test_launcher_failure_returns_actionable_public_reason(tmp_path):
    service = service_with_owners(tmp_path)
    service._launcher.open_account = lambda account_id, **kwargs: {
        "account_id": account_id, "status": "FAILED", "reason_code": "HOST_EXITED_BEFORE_READY", "url": None,
    }
    with server_for(service) as request:
        status, body = request("POST", "/api/accounts/open", {"account_id": "paper-account-test"})
        assert status == 503
        assert body["error"] == "HOST_EXITED_BEFORE_READY"
        assert body["url"] is None


def test_default_form_cash_creates_real_account_without_float_rounding(tmp_path):
    import re
    import subprocess
    from pathlib import Path
    from aq_next.account_catalog import AccountCatalog
    page = Path("src/aq_next/static/accounts.html").read_text(encoding="utf-8")
    default = re.search(r'id="account-cash"[^>]*value="([^"]+)"', page).group(1)
    normalized = subprocess.check_output([
        "node", "-e",
        "const {normalizeCash}=require('./src/aq_next/static/js/pages/accounts.js');"
        "process.stdout.write(normalizeCash(process.argv[1]));", default,
    ], text=True, cwd=Path.cwd()).strip()
    service = AccountHttpService(tmp_path / "application")
    with server_for(service) as request:
        payload = {"name": "Default form account", "initial_cash": normalized,
                   "command_key": "form-default-create"}
        status, body = request("POST", "/api/accounts/create", payload)
        assert status == 200
        assert body["account"]["initial_cash"] == "100000.00"
        assert request("POST", "/api/accounts/create", payload) == (200, body)
    assert AccountCatalog(service.root).list_accounts() == [body["account"]]


def test_runtime_status_route_is_isolated_and_does_not_open_accounts(tmp_path):
    service = service_with_owners(tmp_path)
    calls = []
    def status(account_id):
        calls.append(account_id)
        return {"account_id": account_id, "status": "FAILED" if account_id == "bad" else "RUNNING"}
    def forbidden_open(*args, **kwargs):
        raise AssertionError("status must not launch")
    service._launcher.account_status = status
    service._launcher.open_account = forbidden_open
    with server_for(service) as request:
        assert request("POST", "/api/accounts/status", {"account_id": "bad"})[1]["status"] == "FAILED"
        assert request("POST", "/api/accounts/status", {"account_id": "good"}) == (200, {"account_id": "good", "status": "RUNNING"})
        assert request("POST", "/api/accounts/status", {"account_id": "good"}, csrf=False)[0] == 403
        assert request("POST", "/api/accounts/status", {"account_id": "good", "profile": "other"})[0] == 400
    assert calls == ["bad", "good"]


def test_archive_actions_reuse_the_existing_status_route_and_security_fences(tmp_path):
    service = service_with_owners(tmp_path)
    payload = {
        "account_id": "paper-account-test",
        "action": "ARCHIVE",
        "command_key": "archive-from-status-route",
    }
    with server_for(service) as request:
        assert request("POST", "/api/accounts/status", payload) == (
            200, {"account_id": "paper-account-test", "status": "ARCHIVED"}
        )
        assert request("POST", "/api/accounts/status", payload, csrf=False)[0] == 403
        assert request(
            "POST", "/api/accounts/status", dict(payload, action="DELETE")
        )[0] == 400
        assert request(
            "POST", "/api/accounts/status", {"account_id": "paper-account-test", "action": "UNARCHIVE"}
        )[0] == 400
    assert service._launcher.lifecycle_calls == [
        ("ARCHIVE", "paper-account-test", "archive-from-status-route")
    ]


def test_real_http_archive_preserves_isolated_accounts_and_unarchive_does_not_start_them(
    tmp_path,
):
    from contextlib import ExitStack
    from http.server import ThreadingHTTPServer
    import os
    from pathlib import Path
    from threading import Thread
    import aq_next.account_launch as account_launch
    from aq_next.account_catalog import AccountCatalog
    from aq_next.account_launch import AccountLauncher
    from aq_next.paper_account import inspect_account_identity
    from aq_next.paper_background_host import (
        BackgroundHostRegistry, bind_identity_handler, new_instance_id,
    )
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_bootstrap

    root = tmp_path / "application"
    service = AccountHttpService(root)
    with server_for(service) as request:
        accounts = []
        for name, cash, key in (
            ("Archive target", "88000.00", "http-archive-target"),
            ("Independent active", "142000.00", "http-independent-active"),
        ):
            status, body = request(
                "POST", "/api/accounts/create",
                {"name": name, "initial_cash": cash, "command_key": key},
            )
            assert status == 200, body
            accounts.append(body["account"])

        catalog = AccountCatalog(root)
        profiles = {
            row["account_id"]: catalog.profile_path(row["account_id"]).resolve()
            for row in accounts
        }
        target = accounts[0]
        target_profile = profiles[target["account_id"]]
        ledger = target_profile / "paper.sqlite3"
        ledger_before = ledger.read_bytes()
        strategy = target_profile / "strategy-preservation-test.json"
        history = target_profile / "history-preservation-test.json"
        strategy.write_bytes(b"approved strategy evidence")
        history.write_bytes(b"paper history evidence")

        # Keep the second isolated test account occupied by the original
        # Bootstrap, ProfileLease, and identity-checked BackgroundHostRegistry.
        other = accounts[1]
        other_profile = profiles[other["account_id"]]
        foreground_commands = []

        class ForegroundProcess:
            def poll(self):
                return None

        def foreground_request(command, **options):
            foreground_commands.append((command, options))
            return ForegroundProcess()

        with ExitStack() as cleanup:
            lease = ProfileLease.acquire(other_profile)
            cleanup.callback(lease.close)
            app = create_bootstrap_application(other_profile, lease)
            handler = handler_for_bootstrap(app)
            instance = new_instance_id()
            handler = bind_identity_handler(
                handler, profile_root=other_profile, instance_id=instance,
            )
            host_server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            host_server.daemon_threads = True
            host_thread = Thread(target=host_server.serve_forever, daemon=True)
            host_thread.start()
            cleanup.callback(host_thread.join)
            cleanup.callback(host_server.server_close)
            cleanup.callback(host_server.shutdown)
            host_url = f"http://127.0.0.1:{host_server.server_port}/"
            registry = BackgroundHostRegistry(other_profile)
            registry.publish(host_url, instance_id=instance)
            cleanup.callback(
                lambda: registry.remove_if_owned(instance_id=instance)
            )

            launcher = AccountLauncher(catalog, process_launcher=foreground_request)
            service._catalog, service._launcher = catalog, launcher
            lock_key = (os.path.normcase(str(root.resolve())), other["account_id"])
            cleanup.callback(
                lambda: account_launch._ACCOUNT_ATTACH_CHILDREN.pop(lock_key, None)
            )

            occupied_archive = request(
                "POST", "/api/accounts/status", {
                    "account_id": other["account_id"],
                    "action": "ARCHIVE",
                    "command_key": "archive-live-host-must-refuse",
                },
            )
            assert occupied_archive[0] == 409
            assert occupied_archive[1]["error"] == "ACCOUNT_PROFILE_IN_USE"
            assert request(
                "POST", "/api/accounts/status", {"account_id": other["account_id"]},
            )[1]["status"] == "RUNNING"
            assert foreground_commands == []

            archive_request = {
                "account_id": target["account_id"],
                "action": "ARCHIVE",
                "command_key": "archive-target-once",
            }
            status, archived_result = request(
                "POST", "/api/accounts/status", archive_request,
            )
            assert status == 200 and archived_result["status"] == "ARCHIVED"
            metadata_after_archive = (root / "accounts.json").read_bytes()
            assert request("POST", "/api/accounts/status", archive_request) == (
                200, archived_result,
            )
            assert (root / "accounts.json").read_bytes() == metadata_after_archive

            cold_catalog = AccountCatalog(root)
            cold_rows = cold_catalog.list_accounts()
            assert [row["status"] for row in cold_rows] == ["ARCHIVED", "ACTIVE"]
            assert cold_rows[0]["initial_cash"] == "88000.00"
            assert cold_catalog.profile_path(target["account_id"]) == target_profile
            identity = inspect_account_identity(target_profile)
            assert identity["account"]["account_id"] == target["account_id"]
            assert identity["account"]["initial_cash"] == "88000.00"
            assert ledger.read_bytes() == ledger_before
            assert strategy.read_bytes() == b"approved strategy evidence"
            assert history.read_bytes() == b"paper history evidence"

            archived_open = request(
                "POST", "/api/accounts/open", {"account_id": target["account_id"]},
            )
            assert archived_open[0] == 503
            assert archived_open[1]["error"] == "ACCOUNT_ARCHIVED"
            assert foreground_commands == []

            restore_request = {
                "account_id": target["account_id"],
                "action": "UNARCHIVE",
                "command_key": "unarchive-target-once",
            }
            status, restored_result = request(
                "POST", "/api/accounts/status", restore_request,
            )
            assert status == 200 and restored_result["status"] == "ACTIVE"
            assert foreground_commands == []

            status, host_status = request(
                "POST", "/api/accounts/status", {"account_id": other["account_id"]},
            )
            assert status == 200 and host_status["status"] == "RUNNING"
            status, other_open = request(
                "POST", "/api/accounts/open", {"account_id": other["account_id"]},
            )
            assert status == 200 and other_open["status"] == "RUNNING"
            assert other_open["url"] == host_url
            assert other_open["account_id"] == other["account_id"]
            assert len(foreground_commands) == 1
            assert foreground_commands[0][0][-2:] == ["--profile-root", str(other_profile)]

        assert AccountCatalog(root).list_accounts() == [
            {**accounts[0], "status": "ACTIVE"}, accounts[1],
        ]


def _real_lifecycle_service(root):
    from aq_next.account_catalog import AccountCatalog
    from aq_next.account_launch import AccountLauncher

    def forbidden_launch(*_args, **_kwargs):
        pytest.fail("account lifecycle requests must not start a host")

    catalog = AccountCatalog(root)
    service = AccountHttpService(root)
    service._catalog = catalog
    service._launcher = AccountLauncher(catalog, process_launcher=forbidden_launch)
    return service, catalog


@pytest.mark.parametrize("first_action", ["ARCHIVE", "UNARCHIVE"])
def test_lifecycle_receipt_replays_original_commit_after_other_window_reverses(
    tmp_path, monkeypatch, first_action,
):
    from aq_next.persistence.profile_lease import ProfileLease

    root = tmp_path / "application"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(root))
    window_a, catalog_a = _real_lifecycle_service(root)
    window_b, catalog_b = _real_lifecycle_service(root)
    assert catalog_a is not catalog_b
    accounts = []
    for name, key in (("Selected account", "create-target"), ("Other private account", "create-other")):
        code, body = window_a.dispatch("POST", "/api/accounts/create", {
            "name": name, "initial_cash": "100000.00", "command_key": key,
        })
        assert code == 200, body
        accounts.append(body["account"])
    target, other = accounts
    target_profile = catalog_a.profile_path(target["account_id"])
    ledgers = [catalog_a.profile_path(row["account_id"]) / "paper.sqlite3" for row in accounts]
    ledger_bytes = [path.read_bytes() for path in ledgers]
    if first_action == "UNARCHIVE":
        assert window_b.dispatch("POST", "/api/accounts/status", {
            "account_id": target["account_id"], "action": "ARCHIVE", "command_key": "prepare-archived",
        })[0] == 200

    key_a = "  lifecycle-A-原始键  "
    key_b = "lifecycle-B-反向键"
    payload = {"account_id": target["account_id"], "action": first_action, "command_key": key_a}
    expected_receipt = {
        "schema": "AQN-ACCOUNT-LIFECYCLE-RECEIPT/1", "account_id": target["account_id"],
        "action": first_action, "command_sha256": hashlib.sha256(key_a.encode("utf-8")).hexdigest(),
        "state": "COMMITTED",
    }
    # Window A committed, but its response was lost before the UI consumed it.
    code, committed = window_a.dispatch("POST", "/api/accounts/status", payload)
    assert code == 200, committed
    assert committed["lifecycle_receipt"] == expected_receipt
    reverse_action = "UNARCHIVE" if first_action == "ARCHIVE" else "ARCHIVE"
    code, reversed_result = window_b.dispatch("POST", "/api/accounts/status", {
        "account_id": target["account_id"], "action": reverse_action, "command_key": key_b,
    })
    assert code == 200, reversed_result
    expected_current_status = "ACTIVE" if first_action == "ARCHIVE" else "ARCHIVED"
    assert reversed_result["status"] == expected_current_status
    metadata = root / "accounts.json"
    metadata_after_reverse = metadata.read_bytes()

    code, replay = window_a.dispatch("POST", "/api/accounts/status", payload)
    assert code == 200, replay
    assert replay["status"] == expected_current_status
    assert replay["lifecycle_receipt"] == expected_receipt
    assert set(replay) == {"account_id", "status", "url", "foreground_requested", "lifecycle_receipt"}
    assert metadata.read_bytes() == metadata_after_reverse
    assert [path.read_bytes() for path in ledgers] == ledger_bytes
    serialized = json.dumps(replay, ensure_ascii=False)
    for private_value in (key_a, key_b, other["account_id"], other["name"], str(target_profile)):
        assert private_value not in serialized
    assert b"lifecycle_receipt" not in metadata_after_reverse
    assert catalog_b.list_accounts() == [{**target, "status": expected_current_status}, other]

    # A committed receipt does not bypass the existing key/account/action or
    # original ProfileLease gates on a later request.
    conflicts = [
        dict(payload, action=reverse_action),
        dict(payload, account_id=other["account_id"]),
        dict(payload, command_key="create-target"),
    ]
    for conflict in conflicts:
        code, rejected = window_a.dispatch("POST", "/api/accounts/status", conflict)
        assert code == 409, rejected
        assert rejected["error"] == "ACCOUNT_CATALOG_IDEMPOTENCY_CONFLICT"
        assert "lifecycle_receipt" not in rejected
    with ProfileLease.acquire(target_profile):
        code, occupied = window_a.dispatch("POST", "/api/accounts/status", payload)
        assert code == 409, occupied
        assert occupied["error"] == "ACCOUNT_PROFILE_IN_USE"
        assert "lifecycle_receipt" not in occupied
    assert metadata.read_bytes() == metadata_after_reverse
    assert [path.read_bytes() for path in ledgers] == ledger_bytes


def test_lifecycle_receipt_requires_successful_catalog_commit(tmp_path, monkeypatch):
    root = tmp_path / "application"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(root))
    service, catalog = _real_lifecycle_service(root)
    account = catalog.create_account(name="Commit failure", initial_cash="100000.00", command_key="create")
    metadata = root / "accounts.json"
    before = metadata.read_bytes()
    ledger = catalog.profile_path(account["account_id"]) / "paper.sqlite3"
    ledger_before = ledger.read_bytes()
    payload = {"account_id": account["account_id"], "action": "ARCHIVE", "command_key": "commit-once"}

    def fail_write(_catalog):
        raise OSError("private write failure must not become a committed receipt")

    with monkeypatch.context() as failure:
        failure.setattr(catalog, "_write_catalog", fail_write)
        code, rejected = service.dispatch("POST", "/api/accounts/status", payload)
    assert code == 503, rejected
    assert rejected["error"] == "ACCOUNT_LIFECYCLE_UNAVAILABLE"
    assert "lifecycle_receipt" not in rejected
    assert "private" not in json.dumps(rejected)
    assert metadata.read_bytes() == before
    code, committed = service.dispatch("POST", "/api/accounts/status", payload)
    assert code == 200, committed
    assert committed["lifecycle_receipt"]["state"] == "COMMITTED"
    assert ledger.read_bytes() == ledger_before


def test_lifecycle_receipt_http_rejects_invalid_binding_without_disclosure(tmp_path):
    service = service_with_owners(tmp_path)
    payload = {"account_id": "paper-account-test", "action": "ARCHIVE", "command_key": "private-original-key"}
    # Older launchers without a receipt remain compatible.
    assert service.dispatch("POST", "/api/accounts/status", payload) == (
        200, {"account_id": payload["account_id"], "status": "ARCHIVED"},
    )
    receipt = {
        "schema": "AQN-ACCOUNT-LIFECYCLE-RECEIPT/1", "account_id": payload["account_id"],
        "action": "ARCHIVE", "command_sha256": hashlib.sha256(payload["command_key"].encode("utf-8")).hexdigest(),
        "state": "COMMITTED",
    }
    invalid_receipts = [
        None, [], {},
        {**receipt, "schema": "other-schema"},
        {**receipt, "account_id": "another-private-account"},
        {**receipt, "action": "UNARCHIVE"},
        {**receipt, "command_sha256": "0" * 64},
        {**receipt, "state": "PENDING"},
        {**receipt, "state": True},
        {**receipt, "command_key": payload["command_key"]},
    ]
    for invalid in invalid_receipts:
        service._launcher.archive_account = lambda *_args, **_kwargs: {
            "account_id": payload["account_id"], "status": "ACTIVE",
            "lifecycle_receipt": invalid, "private_detail": "must not escape",
        }
        assert service.dispatch("POST", "/api/accounts/status", payload) == (
            503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"},
        )
    for outer in (
        {"account_id": "another-private-account", "status": "ACTIVE"},
        {"account_id": payload["account_id"], "status": "FAILED"},
        {"account_id": payload["account_id"], "status": []},
    ):
        service._launcher.archive_account = lambda *_args, **_kwargs: {
            **outer, "lifecycle_receipt": receipt,
        }
        assert service.dispatch("POST", "/api/accounts/status", payload) == (
            503, {"error": "ACCOUNT_LIFECYCLE_UNAVAILABLE"},
        )


def test_current_account_is_bound_to_host_profile_not_browser_selection(tmp_path):
    from aq_next.account_catalog import AccountCatalog
    root = tmp_path / "application"
    catalog = AccountCatalog(root)
    accounts = [catalog.create_account(name=name, initial_cash="10000.00", command_key=name)
                for name in ("Window A", "Window B")]
    for selected in accounts:
        service = AccountHttpService(root, current_profile=catalog.profile_path(selected["account_id"]))
        with server_for(service) as request:
            expected = (200, {"status": "MANAGED", "account": selected})
            assert request("GET", "/api/accounts/current") == expected
            other = accounts[1] if selected == accounts[0] else accounts[0]
            assert request("GET", "/api/accounts/current?account_id=" + other["account_id"]) == expected
    legacy = root / "old-account"
    legacy.mkdir()
    assert AccountHttpService(root, current_profile=legacy).dispatch("GET", "/api/accounts/current") == (
        200, {"status": "LEGACY", "account": None})
    assert AccountHttpService(root).dispatch("GET", "/api/accounts/current") == (
        200, {"status": "UNBOUND", "account": None})


def test_comparison_one_slow_owner_does_not_serialize_fast_owner(monkeypatch):
    import time
    import aq_next.account_launch as account_launch

    monkeypatch.setattr(account_launch, "COMPARISON_DEADLINE_SECONDS", 0.12)
    slow_id = "paper-account-slow-comparison"
    fast_id = "paper-account-fast-comparison"
    accounts = [
        {
            "account_id": slow_id, "name": "slow", "initial_cash": "100000.00",
            "profile_name": "profile-slow", "status": "ACTIVE",
        },
        {
            "account_id": fast_id, "name": "fast", "initial_cash": "200000.00",
            "profile_name": "profile-fast", "status": "ACTIVE",
        },
    ]
    release_slow = Event()
    slow_started = Event()
    slow_finished = Event()

    class TwoOwnerLauncher:
        def account_comparison(self, account_id):
            if account_id == slow_id:
                slow_started.set()
                release_slow.wait(timeout=2)
                slow_finished.set()
                return {
                    "account_id": slow_id,
                    "host_status": "RUNNING",
                    "host_identity_verified": True,
                    "account_binding": {
                        "account_id": slow_id,
                        "initial_cash": "100000.00",
                        "profile_name": "profile-slow",
                        "status": "ACTIVE",
                    },
                    "reason_code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                    "snapshot": None,
                }
            return {
                "account_id": fast_id,
                "host_status": "RUNNING",
                "host_identity_verified": True,
                "account_binding": {
                    "account_id": fast_id,
                    "initial_cash": "200000.00",
                    "profile_name": "profile-fast",
                    "status": "ACTIVE",
                },
                "reason_code": "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE",
                "snapshot": None,
            }

    started = time.monotonic()
    rows = AccountHttpService._comparison_rows(accounts, TwoOwnerLauncher())
    elapsed = time.monotonic() - started
    try:
        assert slow_started.wait(timeout=0.5)
        assert elapsed < 0.5
        assert rows[0]["host_status"] == "FAILED"
        assert rows[0]["identity_verified"] is False
        assert rows[0]["reason_code"] == "COMPARISON_DEADLINE_EXCEEDED"
        assert rows[0]["values"]["cash"] is None
        assert rows[1]["host_status"] == "RUNNING"
        assert rows[1]["identity_verified"] is True
        assert rows[1]["reason_code"] == "ACCOUNT_COMPARISON_OWNER_UNAVAILABLE"
        assert rows[1]["values"]["cash"] is None
    finally:
        release_slow.set()
    assert slow_finished.wait(timeout=1)
