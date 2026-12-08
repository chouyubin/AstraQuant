from __future__ import annotations

import hashlib
import json
import os
from decimal import Decimal
from pathlib import Path
import queue
import re
import signal
import subprocess
import sys
import threading
from urllib.request import ProxyHandler, Request, build_opener

import pytest

from aq_next.account_catalog import AccountCatalog
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_daily_bootstrap_derivation import _human, _save_model


_EXPECTED_SYMBOLS = ("002023.SZ", "601899.SH", "603992.SH")
_INITIAL_CASH = "100000.00"
_REPO_ROOT = Path(__file__).resolve().parents[1]


def _ledger_projection(state: dict) -> dict[str, object]:
    orders = state["orders"]
    reserved = sum(
        (Decimal(order.get("reserved_cash", "0.00")) for order in orders.values()),
        Decimal("0.00"),
    )
    stable = {
        key: state.get(key)
        for key in (
            "account_id", "initial_cash", "cash", "version", "orders", "lots",
            "realized_pnl", "new_enabled", "hard_lock",
        )
    }
    digest = hashlib.sha256(
        json.dumps(stable, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return {
        "account_id": state["account_id"],
        "version": state["version"],
        "initial_cash": state["initial_cash"],
        "cash": state["cash"],
        "available_cash": state["available_cash"],
        "reserved_cash": f"{reserved:.2f}",
        "order_count": len(orders),
        "position_count": len(state["lots"]),
        "state_sha256": digest,
    }


def _child_environment(
    *, data_root: Path, isolation_root: Path, signal_root: Path, source_root: Path,
) -> dict[str, str]:
    system_root = os.environ.get("SystemRoot") or os.environ.get("WINDIR")
    assert system_root, "Windows SystemRoot is required for the isolated product child"
    isolated = {
        "APPDATA": isolation_root / "appdata",
        "LOCALAPPDATA": isolation_root / "localappdata",
        "USERPROFILE": isolation_root / "userprofile",
        "TEMP": isolation_root / "temp",
        "TMP": isolation_root / "tmp",
    }
    for directory in isolated.values():
        directory.mkdir(parents=True, exist_ok=True)

    env = {
        key: os.environ[key]
        for key in ("SystemRoot", "WINDIR", "SystemDrive", "COMSPEC", "PATHEXT")
        if key in os.environ
    }
    env.update({key: str(value) for key, value in isolated.items()})
    env.update({
        "AQ_NEXT_DATA_DIR": str(data_root),
        "PYTHONPATH": os.pathsep.join((str(signal_root), str(source_root))),
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUTF8": "1",
        "PATH": os.pathsep.join((
            str(Path(sys.executable).resolve().parent),
            str(Path(sys.prefix).resolve() / "Scripts"),
            str(Path(system_root) / "System32"),
        )),
    })
    return env


@pytest.mark.skipif(os.name != "nt", reason="requires a Windows child process and CTRL_BREAK")
def test_config7_saved_by_owner_is_read_from_default_source_in_cold_os_process(
    tmp_path: Path, monkeypatch,
):
    trace: dict[str, object] = {
        "schema": "AQN-CONFIG7-COLD-READ-TRACE/1",
        "source_entry": "python -B -m aq_next.web --profile <isolated-profile> --port 0",
        "events": [],
        "child": {},
    }
    child = None
    child_threads: list[threading.Thread] = []
    bootstrap = None
    parent_lease = None
    post_lease = None

    def mark(boundary: str, outcome: str) -> None:
        trace["events"].append({"boundary": boundary, "outcome": outcome})

    try:
        isolation_root = tmp_path / "config7-cold-process-isolation"
        data_root = isolation_root / "data"
        signal_root = isolation_root / "python-bootstrap"
        for name, directory in (
            ("AQ_NEXT_DATA_DIR", data_root),
            ("APPDATA", isolation_root / "appdata"),
            ("LOCALAPPDATA", isolation_root / "localappdata"),
            ("USERPROFILE", isolation_root / "userprofile"),
            ("TEMP", isolation_root / "temp"),
            ("TMP", isolation_root / "tmp"),
        ):
            directory.mkdir(parents=True, exist_ok=True)
            monkeypatch.setenv(name, str(directory))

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
        mark("AccountCatalog.create_account", "ENTER")
        created = catalog.create_account(
            name="Controlled CONFIG7 cold read",
            initial_cash=_INITIAL_CASH,
            command_key="config7-cold-read-create",
        )
        account_id = created["account_id"]
        profile = catalog.profile_path(account_id).resolve(strict=True)
        trace["account"] = {"account_id": account_id, "initial_cash": created["initial_cash"]}
        mark("AccountCatalog.create_account", "RETURN")

        parent_lease = ProfileLease.acquire(profile)
        bootstrap = create_bootstrap_application(profile, parent_lease)
        workbench = bootstrap_workbench_for(bootstrap)
        _save_model(profile, parent_lease)
        DataSourceSettings(profile, profile_lease=parent_lease).save(
            {"provider_id": "EFINANCE", "timeout": 7},
        )

        minimal = _human(symbols=list(_EXPECTED_SYMBOLS))
        mark("BootstrapWorkbench.derive_daily_account_configuration", "ENTER")
        derived = workbench.execute(
            "derive_daily_account_configuration", {"minimal": minimal},
        )
        assert derived["status"] == "DERIVED"
        assert tuple(derived["configuration"]["symbols"]) == _EXPECTED_SYMBOLS
        mark("BootstrapWorkbench.derive_daily_account_configuration", "RETURN")

        mark("BootstrapWorkbench.configure_account", "ENTER")
        saved = workbench.execute("configure_account", {
            "command_key": "config7-cold-read-save",
            "configuration": derived["configuration"],
        })
        mark("BootstrapWorkbench.configure_account", "RETURN")
        assert saved["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"

        mark("BootstrapWorkbench.assemble_account", "ENTER")
        workbench.execute("assemble_account", {"command_key": "config7-cold-read-assemble"})
        mark("BootstrapWorkbench.assemble_account", "RETURN")
        saved_projection = bootstrap.account_configuration()
        assembly_projection = bootstrap.account_assembly()
        account_projection = bootstrap.account_setup()
        assert saved_projection["status"] == "CONFIGURED"
        assert assembly_projection["status"] == "ASSEMBLED"
        assert account_projection["status"] == "INITIALIZED"
        assert bootstrap.paper_application is None
        assert bootstrap.status()["status"] == "NOT_READY"

        config = saved_projection["configuration"]
        assembly = assembly_projection["assembly"]
        assert config["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert tuple(config["symbols"]) == _EXPECTED_SYMBOLS
        assert config["account_id"] == account_id
        assert config["initial_cash"] == _INITIAL_CASH
        assert assembly["account_id"] == account_id
        assert assembly["initial_cash"] == _INITIAL_CASH
        assert assembly["configuration_digest"] == config["digest"]

        before_state = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=parent_lease,
        ).snapshot()
        before = _ledger_projection(before_state)
        assert before["account_id"] == account_id
        assert before["version"] == 0
        assert before["initial_cash"] == _INITIAL_CASH
        assert before["cash"] == _INITIAL_CASH
        assert before["available_cash"] == _INITIAL_CASH
        assert before["reserved_cash"] == "0.00"
        assert before["order_count"] == 0
        assert before["position_count"] == 0
        mark("parent ledger snapshot", "RETURN")

        trace["configuration"] = {
            "schema": config["schema"],
            "symbols": list(config["symbols"]),
            "digest": config["digest"],
        }
        trace["assembly"] = {
            "digest": assembly["digest"],
            "configuration_digest": assembly["configuration_digest"],
        }
        trace["ledger_before"] = before
        trace["parent_owner_status"] = "NOT_READY; PaperApplication unopened"

        mark("parent owner close", "ENTER")
        bootstrap.close()
        bootstrap = None
        parent_lease.close()
        parent_lease = None
        mark("parent owner close", "RETURN")

        child_env = _child_environment(
            data_root=data_root,
            isolation_root=isolation_root,
            signal_root=signal_root,
            source_root=_REPO_ROOT / "src",
        )
        argv = [
            sys.executable, "-B", "-m", "aq_next.web", "--profile", str(profile),
            "--port", "0",
        ]
        trace["child"] = {
            "parent_pid": os.getpid(),
            "argv": argv,
            "environment_keys": sorted(child_env),
            "service_configuration_forwarded": False,
        }
        child = subprocess.Popen(
            argv,
            cwd=str(_REPO_ROOT),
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
        trace["child"]["distinct_os_pid"] = child.pid != os.getpid()
        assert child.pid != os.getpid()

        stdout_queue: queue.Queue[str | None] = queue.Queue()
        stdout_lines: list[str] = []
        stderr_line_count = [0]

        def drain_stdout() -> None:
            assert child is not None and child.stdout is not None
            for line in child.stdout:
                clean = line.rstrip("\r\n")
                stdout_lines.append(clean)
                stdout_queue.put(clean)
            stdout_queue.put(None)

        def drain_stderr() -> None:
            assert child is not None and child.stderr is not None
            for _line in child.stderr:
                stderr_line_count[0] += 1

        child_threads = [
            threading.Thread(target=drain_stdout, name="config7-cold-stdout", daemon=True),
            threading.Thread(target=drain_stderr, name="config7-cold-stderr", daemon=True),
        ]
        for thread in child_threads:
            thread.start()

        mark("default source process startup", "ENTER")
        first_line = stdout_queue.get(timeout=30)
        if first_line is None:
            raise RuntimeError("DEFAULT_SOURCE_EXITED_BEFORE_READY")
        banner = re.fullmatch(r"QuantVista UI: (http://127\.0\.0\.1:\d+/)", first_line)
        assert banner is not None, "default source process emitted no loopback-ready banner"
        base_url = banner.group(1).rstrip("/")
        trace["child"].update({"ready_banner": "QuantVista UI loopback ready"})
        mark("default source process startup", "RETURN")

        opener = build_opener(ProxyHandler({}))

        def get_json(path: str) -> tuple[int, dict]:
            mark(f"GET {path}", "ENTER")
            request = Request(base_url + path, headers={"Accept": "application/json"}, method="GET")
            with opener.open(request, timeout=10) as response:
                status_code = response.status
                body = json.loads(response.read().decode("utf-8"))
            mark(f"GET {path}", "RETURN")
            return status_code, body

        current_code, current = get_json("/api/accounts/current")
        workbench_code, cold = get_json("/api/workbench")
        assert current_code == 200
        assert current["status"] == "MANAGED"
        assert current["account"]["account_id"] == account_id
        assert current["account"]["initial_cash"] == _INITIAL_CASH
        assert workbench_code == 200

        cold_setup = cold["account_setup"]["account"]
        cold_config_projection = cold["account_configuration"]
        cold_assembly_projection = cold["account_assembly"]
        cold_config = cold_config_projection["configuration"]
        cold_assembly = cold_assembly_projection["assembly"]
        assert cold["status"] == "NOT_READY"
        assert cold["application"]["status"] == "NOT_READY"
        assert cold["runtime"] is None
        assert cold["scheduler"] is None
        assert cold["broker_enabled"] is False and cold["live_enabled"] is False
        assert not any(cold["readiness"].values())
        assert cold_config_projection["status"] == "CONFIGURED"
        assert cold_assembly_projection["status"] == "ASSEMBLED"
        assert cold_setup["account_id"] == account_id
        assert cold_setup["initial_cash"] == _INITIAL_CASH
        assert cold_config["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert tuple(cold_config["symbols"]) == _EXPECTED_SYMBOLS
        assert cold_config["account_id"] == account_id
        assert cold_config["initial_cash"] == _INITIAL_CASH
        assert cold_config["digest"] == config["digest"]
        assert cold_assembly["account_id"] == account_id
        assert cold_assembly["initial_cash"] == _INITIAL_CASH
        assert cold_assembly["digest"] == assembly["digest"]
        assert cold_assembly["configuration_digest"] == cold_config["digest"]
        trace["cold_read"] = {
            "current_http_status": current_code,
            "current_status": current["status"],
            "account_id": current["account"]["account_id"],
            "workbench_http_status": workbench_code,
            "workbench_status": cold["status"],
            "account_setup_status": cold["account_setup"]["status"],
            "configuration_status": cold_config_projection["status"],
            "configuration_schema": cold_config["schema"],
            "symbols": list(cold_config["symbols"]),
            "configuration_digest": cold_config["digest"],
            "assembly_status": cold_assembly_projection["status"],
            "assembly_digest": cold_assembly["digest"],
            "assembly_configuration_digest": cold_assembly["configuration_digest"],
            "runtime_is_none": cold["runtime"] is None,
            "scheduler_is_none": cold["scheduler"] is None,
            "readiness": cold["readiness"],
            "http_methods": ["GET", "GET"],
        }

        mark("child graceful close", "ENTER")
        child.send_signal(signal.CTRL_BREAK_EVENT)
        trace["child"]["shutdown_signal"] = "CTRL_BREAK_EVENT mapped to KeyboardInterrupt by isolated sitecustomize"
        child_exit_code = child.wait(timeout=15)
        trace["child"]["exit_code"] = child_exit_code
        assert child_exit_code == 0
        mark("child graceful close", "RETURN")
        for thread in child_threads:
            thread.join(timeout=5)
        trace["child"]["stdout_line_count"] = len(stdout_lines)
        trace["child"]["stderr_line_count"] = stderr_line_count[0]

        mark("post-child ProfileLease acquire", "ENTER")
        post_lease = ProfileLease.acquire(profile)
        mark("post-child ProfileLease acquire", "RETURN")
        after_state = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=post_lease,
        ).snapshot()
        after = _ledger_projection(after_state)
        assert after == before
        trace["ledger_after"] = after
        trace["profile_lease_reacquired"] = True
        trace["paper_start_requested"] = False
        mark("post-child ledger snapshot", "RETURN")
    except Exception as exc:
        code = getattr(exc, "code", None)
        trace["failure"] = {
            "exception_type": type(exc).__name__,
            "reason_code": code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{2,96}", code) else None,
        }
        raise
    finally:
        if child is not None and child.poll() is None:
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
                trace["child"]["fallback_terminated"] = True
        if child is not None:
            trace["child"].setdefault("exit_code", child.poll())
        if bootstrap is not None:
            bootstrap.close()
        if parent_lease is not None:
            parent_lease.close()
        if post_lease is not None:
            post_lease.close()
        for thread in child_threads:
            thread.join(timeout=1)
        print("AQ_CONFIG7_COLD_READ_TRACE=" + json.dumps(trace, sort_keys=True, separators=(",", ":")))
