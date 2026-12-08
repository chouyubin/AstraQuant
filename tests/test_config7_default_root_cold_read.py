from __future__ import annotations

import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

import pytest

from aq_next.account_catalog import AccountCatalog
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.runtime_paths import profile_dir, user_data_dir
from aq_next.paper_background_host import (
    BackgroundHostRegistry,
    loopback_open,
    request_safe_host_exit,
)
from test_config7_process_cold_read import _child_environment, _ledger_projection
from test_daily_bootstrap_derivation import _human, _save_model


_SYMBOLS = ("002023.SZ", "601899.SH", "603992.SH")
_CASH = "100000.00"


@pytest.mark.skipif(os.name != "nt", reason="default desktop source entry is Windows-only")
def test_config7_default_root_entry_lists_and_opens_saved_managed_account(
    tmp_path: Path, monkeypatch,
):
    trace: dict[str, object] = {
        "schema": "AQN-CONFIG7-DEFAULT-ROOT-SELECTION-COLD-READ/1",
        "entry": "python -B -m aq_next.desktop",
        "child": {},
    }
    bootstrap = None
    parent_lease = None
    post_lease = None
    child = None
    selected_registry = None
    selected_url = None
    selected_token = None
    child_threads: list[threading.Thread] = []
    stdout_lines: list[str] = []
    stderr_lines: list[str] = []
    base_url = None
    csrf_token = None
    opener = build_opener(ProxyHandler({}))

    def get_json(opener, url: str, path: str) -> tuple[int, dict]:
        request = Request(url.rstrip("/") + path, headers={"Accept": "application/json"})
        with opener.open(request, timeout=10) as response:
            status = response.status
            value = json.loads(response.read().decode("utf-8"))
        return status, value

    def post_json(url: str, path: str, payload: dict, token: str) -> tuple[int, dict]:
        request = Request(
            url.rstrip("/") + path,
            data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            headers={"Accept": "application/json", "Content-Type": "application/json", "X-AQN-CSRF": token},
            method="POST",
        )
        try:
            with opener.open(request, timeout=20) as response:
                status, value = response.status, json.loads(response.read().decode("utf-8"))
        except HTTPError as response:
            status, value = response.code, json.loads(response.read().decode("utf-8"))
        return status, value

    def app_token(url: str) -> str:
        with opener.open(url.rstrip("/") + "/ui/app.js", timeout=10) as response:
            app_js = response.read().decode("utf-8")
        token_match = re.search(r'window\.__AQN_TOKEN=("[^"\r\n]+?");', app_js)
        assert token_match is not None
        return json.loads(token_match.group(1))

    try:
        isolation_root = tmp_path / "config7-default-root-isolation"
        localappdata = isolation_root / "localappdata"
        env_dirs = {
            "APPDATA": isolation_root / "appdata",
            "LOCALAPPDATA": localappdata,
            "USERPROFILE": isolation_root / "userprofile",
            "TEMP": isolation_root / "temp",
            "TMP": isolation_root / "tmp",
        }
        for key, directory in env_dirs.items():
            directory.mkdir(parents=True, exist_ok=True)
            monkeypatch.setenv(key, str(directory))
        monkeypatch.delenv("AQ_NEXT_DATA_DIR", raising=False)

        data_root = user_data_dir().resolve()
        default_profile = profile_dir().resolve()
        assert data_root == (localappdata / "AstraQuant-Next").resolve()
        assert default_profile == data_root / "profile"
        signal_root = isolation_root / "python-bootstrap"
        signal_root.mkdir(parents=True, exist_ok=True)
        (signal_root / "sitecustomize.py").write_text(
            "import signal\n"
            "def _aqn_test_ctrl_break(_signum, _frame):\n"
            "    raise KeyboardInterrupt\n"
            "if hasattr(signal, 'SIGBREAK'):\n"
            "    signal.signal(signal.SIGBREAK, _aqn_test_ctrl_break)\n",
            encoding="utf-8",
        )
        catalog = AccountCatalog(data_root)
        created = catalog.create_account(
            name="Controlled CONFIG7 default-root cold read",
            initial_cash=_CASH,
            command_key="config7-default-root-create",
        )
        account_id = created["account_id"]
        profile = catalog.profile_path(account_id).resolve(strict=True)
        assert profile.parent == (data_root / "profiles").resolve()
        trace["paths"] = {
            "parent_localappdata": str(localappdata),
            "default_data_root": str(data_root),
            "default_profile": str(default_profile),
            "managed_account_profile": str(profile),
            "aq_next_data_dir": "ABSENT",
        }

        parent_lease = ProfileLease.acquire(profile)
        bootstrap = create_bootstrap_application(profile, parent_lease)
        workbench = bootstrap_workbench_for(bootstrap)
        _save_model(profile, parent_lease)
        DataSourceSettings(profile, profile_lease=parent_lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )
        derived = workbench.execute("derive_daily_account_configuration", {
            "minimal": _human(symbols=list(_SYMBOLS)),
        })
        assert derived["status"] == "DERIVED"
        assert tuple(derived["configuration"]["symbols"]) == _SYMBOLS
        saved = workbench.execute("configure_account", {
            "command_key": "config7-default-root-save",
            "configuration": derived["configuration"],
        })
        assert saved["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
        workbench.execute("assemble_account", {
            "command_key": "config7-default-root-assemble",
        })
        account = bootstrap.account_setup()["account"]
        assert account["account_id"] == account_id
        config_projection = bootstrap.account_configuration()
        assembly_projection = bootstrap.account_assembly()
        assert bootstrap.paper_application is None
        assert bootstrap.status()["status"] == "NOT_READY"
        config = config_projection["configuration"]
        assembly = assembly_projection["assembly"]
        assert config_projection["status"] == "CONFIGURED"
        assert assembly_projection["status"] == "ASSEMBLED"
        assert tuple(config["symbols"]) == _SYMBOLS
        assert config["account_id"] == account["account_id"]
        assert assembly["configuration_digest"] == config["digest"]
        before = _ledger_projection(PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=parent_lease,
        ).snapshot())
        assert before["account_id"] == account["account_id"]
        assert before["cash"] == _CASH and before["available_cash"] == _CASH
        assert before["reserved_cash"] == "0.00"
        assert before["order_count"] == before["position_count"] == 0
        trace["saved"] = {
            "account_id": account["account_id"],
            "initial_cash": account["initial_cash"],
            "schema": config["schema"],
            "symbols": list(config["symbols"]),
            "configuration_digest": config["digest"],
            "assembly_digest": assembly["digest"],
            "ledger_before": before,
        }

        bootstrap.close()
        bootstrap = None
        parent_lease.close()
        parent_lease = None

        child_env = _child_environment(
            data_root=data_root,
            isolation_root=isolation_root,
            signal_root=signal_root,
            source_root=Path(__file__).resolve().parents[1] / "src",
        )
        child_env.pop("AQ_NEXT_DATA_DIR", None)
        argv = [sys.executable, "-B", "-m", "aq_next.desktop"]
        trace["child"] = {
            "parent_pid": os.getpid(),
            "argv": argv,
            "environment_keys": sorted(child_env),
            "localappdata_matches_parent": child_env["LOCALAPPDATA"] == str(localappdata),
            "aq_next_data_dir_present": "AQ_NEXT_DATA_DIR" in child_env,
            "service_configuration_forwarded": False,
            "profile_argument_present": any(
                arg in {"--profile", "--profile-root"} for arg in argv
            ),
        }
        registry = BackgroundHostRegistry(default_profile)
        assert registry.lookup(opener=loopback_open, timeout=0.5) is None
        trace["child"]["host_absent_before_launch"] = True
        child = subprocess.Popen(
            argv,
            cwd=str(Path(__file__).resolve().parents[1]),
            env=child_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
        trace["child"]["pid"] = child.pid
        assert child.pid != os.getpid()
        def drain(stream, lines: list[str]) -> None:
            for line in stream:
                lines.append(line.rstrip("\r\n")[-1000:])

        assert child.stdout is not None and child.stderr is not None
        child_threads = [
            threading.Thread(target=drain, args=(child.stdout, stdout_lines), daemon=True),
            threading.Thread(target=drain, args=(child.stderr, stderr_lines), daemon=True),
        ]
        for thread in child_threads:
            thread.start()

        record = registry.wait_for(opener=loopback_open, timeout=25, interval=0.1)
        if record is None:
            raise RuntimeError("DEFAULT_DESKTOP_HOST_NOT_PUBLISHED")
        assert record.process_id > 0
        assert record.profile_digest == registry.profile_digest
        base_url = record.url.rstrip("/")
        trace["child"].update({
            "host_registry_pid": record.process_id,
            "host_profile_digest": record.profile_digest,
            "host_pid_matches_desktop_launcher": record.process_id == child.pid,
            "host_identity_verified_by_registry": True,
        })
        csrf_token = app_token(base_url)

        current_code, current = get_json(opener, base_url, "/api/accounts/current")
        accounts_code, accounts = get_json(opener, base_url, "/api/accounts")
        workbench_code, cold = get_json(opener, base_url, "/api/workbench")
        assert current_code == accounts_code == workbench_code == 200
        rows = accounts.get("accounts")
        assert type(rows) is list
        trace["default_entry"] = {
            "current_status": current["status"],
            "current_account_id": (current.get("account") or {}).get("account_id"),
            "automatically_recognized": (current.get("account") or {}).get("account_id") == account_id,
            "catalog_count": len(rows),
            "target_listed": any(
                type(row) is dict and row.get("account_id") == account_id for row in rows
            ),
            "workbench_status": cold["status"],
            "stage": cold.get("stage"),
            "runtime_is_none": cold.get("runtime") is None,
            "scheduler_is_none": cold.get("scheduler") is None,
            "paper_start_requested": False,
        }
        trace["account_directory"] = {
            "default_profile_exists": default_profile.is_dir(),
            "accounts_json_exists": (data_root / "accounts.json").is_file(),
            "profiles_directory_exists": (data_root / "profiles").is_dir(),
        }

        assert current["status"] == "LEGACY" and current.get("account") is None
        assert any(type(row) is dict and row.get("account_id") == account_id for row in rows)
        assert cold.get("runtime") is None and cold.get("scheduler") is None

        selection_code, selection = post_json(
            base_url, "/api/accounts/open", {"account_id": account_id}, csrf_token,
        )
        trace["normal_selection"] = {
            "http_status": selection_code,
            "status": selection.get("status"),
            "account_id_matches": selection.get("account_id") == account_id,
            "foreground_requested": selection.get("foreground_requested"),
        }
        assert selection_code == 200
        assert selection.get("status") == "RUNNING"
        assert selection.get("account_id") == account_id
        assert selection.get("foreground_requested") is True

        selected_registry = BackgroundHostRegistry(profile)
        selected_record = selected_registry.wait_for(
            opener=loopback_open, timeout=20, interval=0.1,
        )
        assert selected_record is not None
        selected_url = selected_record.url.rstrip("/")
        selected_token = app_token(selected_url)
        trace["normal_selection"].update({
            "host_pid": selected_record.process_id,
            "host_profile_digest": selected_record.profile_digest,
            "host_identity_verified": True,
        })
        selected_current_code, selected_current = get_json(
            opener, selected_url, "/api/accounts/current",
        )
        selected_workbench_code, selected_cold = get_json(
            opener, selected_url, "/api/workbench",
        )
        selected_setup = selected_cold["account_setup"]["account"]
        selected_config_projection = selected_cold["account_configuration"]
        selected_assembly_projection = selected_cold["account_assembly"]
        selected_config = selected_config_projection["configuration"]
        selected_assembly = selected_assembly_projection["assembly"]
        trace["selected_account_cold_read"] = {
            "current_status": selected_current.get("status"),
            "account_id": (selected_current.get("account") or {}).get("account_id"),
            "workbench_status": selected_cold.get("status"),
            "stage": selected_cold.get("stage"),
            "initial_cash": selected_setup.get("initial_cash"),
            "configuration_status": selected_config_projection.get("status"),
            "configuration_schema": selected_config.get("schema"),
            "symbols": selected_config.get("symbols"),
            "configuration_digest": selected_config.get("digest"),
            "assembly_digest": selected_assembly.get("digest"),
            "runtime_is_none": selected_cold.get("runtime") is None,
            "scheduler_is_none": selected_cold.get("scheduler") is None,
            "paper_start_requested": False,
        }
        assert selected_current_code == selected_workbench_code == 200
        assert selected_current.get("status") == "MANAGED" and selected_current["account"]["account_id"] == account_id
        assert selected_setup["account_id"] == account_id and selected_setup["initial_cash"] == _CASH
        assert selected_config_projection["status"] == "CONFIGURED" and selected_assembly_projection["status"] == "ASSEMBLED"
        assert selected_config["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7" and tuple(selected_config["symbols"]) == _SYMBOLS
        assert selected_config["account_id"] == account_id and selected_config["digest"] == config["digest"]
        assert selected_assembly["digest"] == assembly["digest"]
        assert selected_assembly["configuration_digest"] == selected_config["digest"]
        assert selected_cold["runtime"] is None and selected_cold["scheduler"] is None
        assert selected_cold["application"]["status"] == "NOT_READY"
        assert selected_cold["broker_enabled"] is False and selected_cold["live_enabled"] is False
        assert not any(selected_cold["readiness"].values())

        selected_exit = request_safe_host_exit(selected_url, selected_token)
        trace["normal_selection"]["safe_exit_state"] = selected_exit.get("state")
        assert selected_exit.get("state") in {"HTTP_DRAINING", "CLOSED"}

        exit_result = request_safe_host_exit(base_url, csrf_token)
        trace["child"]["safe_exit_state"] = exit_result.get("state")
        trace["child"]["safe_exit_reason_code"] = exit_result.get("reason_code")
        assert exit_result.get("state") in {"HTTP_DRAINING", "CLOSED"}
        child_exit = child.wait(timeout=20)
        trace["child"]["exit_code"] = child_exit
        assert child_exit == 0
        for thread in child_threads:
            thread.join(timeout=5)

        post_lease = ProfileLease.acquire(profile)
        after = _ledger_projection(PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=post_lease,
        ).snapshot())
        assert after == before
        trace["ledger_after"] = after
        trace["profile_lease_reacquired"] = True
    except Exception as exc:
        code = getattr(exc, "code", None)
        trace["failure"] = {
            "exception_type": type(exc).__name__,
            "reason_code": code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{2,96}", code) else None,
        }
        if stderr_lines:
            trace["child"]["stderr_tail"] = stderr_lines[-12:]
        raise
    finally:
        if selected_registry is not None:
            try:
                selected_record = selected_registry.lookup(opener=loopback_open, timeout=0.2)
                if selected_record is not None:
                    selected_url = selected_record.url.rstrip("/")
                    if not selected_token:
                        selected_token = app_token(selected_url)
                    request_safe_host_exit(selected_url, selected_token)
            except Exception:
                pass
        if child is not None and child.poll() is None:
            if base_url and csrf_token:
                try:
                    request_safe_host_exit(base_url, csrf_token)
                    child.wait(timeout=8)
                except Exception:
                    pass
            if child.poll() is None:
                try:
                    child.send_signal(signal.CTRL_BREAK_EVENT)
                    child.wait(timeout=8)
                except Exception:
                    if child.poll() is None:
                        child.terminate()
                        try:
                            child.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
                trace["child"]["fallback_shutdown"] = True
        if child is not None:
            trace["child"].setdefault("exit_code", child.poll())
        cleanup_errors = []
        for owner_name, owner in (
            ("bootstrap", bootstrap),
            ("parent_lease", parent_lease),
            ("post_lease", post_lease),
        ):
            if owner is not None:
                try:
                    owner.close()
                except Exception as cleanup_error:
                    cleanup_errors.append({
                        "owner": owner_name,
                        "exception_type": type(cleanup_error).__name__,
                    })
        if cleanup_errors:
            trace["cleanup_errors"] = cleanup_errors
        for thread in child_threads:
            thread.join(timeout=1)
        print("AQ_CONFIG7_DEFAULT_ROOT_TRACE=" + json.dumps(trace, sort_keys=True, separators=(",", ":")))
