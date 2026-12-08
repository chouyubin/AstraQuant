"""Controlled profile backup/restore through a fresh normal web process."""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import pytest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.profile_cut_authority import (
    ProfileCutAuthority,
    ProfileCutAuthorityError,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.runtime_paths import user_data_dir


_TOKEN = re.compile(r"window\.__AQN_TOKEN=(.*?);", re.DOTALL)


class _ControlledHistoryClock:
    def __init__(self, value: str):
        self.value = value

    def __call__(self):
        from aq_next.persistence.ledger import ClockReading

        current = datetime.fromisoformat(self.value)
        return ClockReading(current, current, "CONTROLLED_SYNTHETIC_HISTORY")


def _prepare_controlled_source(
    data_root: Path, *, seed_history_fill: bool = True,
) -> tuple[str, str]:
    """Use original Bootstrap owners to create a disposable complete V8 source."""
    from aq_next.persistence import profile_backup as backup_module
    from aq_next.providers.budgeted import BudgetStore

    assert user_data_dir().resolve() == data_root.resolve()
    source = data_root / "profile"
    source.mkdir(parents=True)
    lease = ProfileLease.acquire(source)
    application = create_bootstrap_application(source, lease)
    try:
        workbench = bootstrap_workbench_for(application)
        initialized = workbench.execute(
            "initialize_account",
            {"command_key": "stage7-http-init", "initial_cash": "100000.00"},
        )
        assert initialized["status"] == "INITIALIZED"
        account_id = initialized["account_id"]
        derived = workbench.execute(
            "derive_account_configuration",
            {"minimal": {
                "symbols": ["600519.SH"],
                "strategy_version": "paper-default@1",
                "model_name": "controlled-no-inference",
                "model_provider_id": "openai-compatible",
                "trading_days": ["2026-09-28", "2026-09-29"],
            }},
        )
        assert derived["status"] == "DERIVED"
        configured = workbench.execute(
            "configure_account",
            {"command_key": "stage7-http-config", "configuration": derived["configuration"]},
        )
        assert configured["status"] == "CONFIGURED"
        assembled = workbench.execute(
            "assemble_account", {"command_key": "stage7-http-assemble"}
        )
        assert assembled["status"] == "ASSEMBLED"

        if seed_history_fill:
            # Seed one explicit controlled synthetic fill through the original
            # Ledger owner so backup/cold-reopen evidence contains funded shares,
            # fee, cash, and an audited order history rather than account genesis
            # alone. The fixture closes the Ledger again before capture.
            from aq_next.persistence.ledger import OrderTerms, PaperLedgerStore
            from test_transaction_ledger import SyntheticFixedFee, evidence

            trading_days = ("2026-09-28", "2026-09-29")
            calendar_id = "d5-controlled-calendar@1"
            clock = _ControlledHistoryClock("2026-09-28T09:00:00+08:00")
            history_policy = SyntheticFixedFee()
            history_policy.policy_id = history_policy.manifest()["id"]
            ledger = PaperLedgerStore(
                source / backup_module._PROFILE_BACKUP_V8_OWNER_PATHS["PaperLedgerStore"],
                policies={history_policy.policy_id: history_policy},
                calendars={calendar_id: trading_days},
                profile_lease=lease,
                clock=clock,
            )
            binding = ledger.bind_execution_policy(
                "stage7-http-history-bind",
                ledger.snapshot()["version"],
                policy=history_policy,
                calendar_id=calendar_id,
                calendar_days=trading_days,
            )
            resumed = ledger.control("stage7-http-history-resume", binding["version"], "resume")
            terms = OrderTerms(
                instrument_id="600519.SH",
                side="BUY",
                quantity=100,
                target_date="2026-09-28",
                decision_at="2026-09-28T08:59:00+08:00",
                knowledge_cutoff="2026-09-28T08:58:00+08:00",
                policy_id=history_policy.policy_id,
                calendar_id=calendar_id,
                strategy_id="paper-default@1",
                limit_price="10.20",
            )
            accepted = ledger.accept("stage7-http-history-buy", resumed["version"], terms)
            clock.value = "2026-09-28T16:01:00+08:00"
            ledger.confirm(
                "stage7-http-history-buy-fill",
                ledger.snapshot()["version"],
                accepted["order_id"],
                evidence(terms),
            )
            history = ledger.snapshot()
            assert history["cash"] == "98995.00"
            assert [(lot["quantity"], lot["cost"]) for lot in history["lots"]] == [(100, "1005.00")]
            ledger.control("stage7-http-history-stop", history["version"], "stop")

        budget_path = source / backup_module._PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]
        budget = BudgetStore(budget_path, profile_lease=lease)
        budget.ensure_data_usage_grant(
            "stage7-http-data-grant@1",
            1,
            account_id,
            source_config={"source": "controlled-stage7-http-profile"},
        )
        return source.name, account_id
    finally:
        application.close()
        lease.close()


def _port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _start_product_server(project_root: Path, data_root: Path, profile: Path):
    port = _port()
    environment = os.environ.copy()
    environment["AQ_NEXT_DATA_DIR"] = str(data_root)
    src = str(project_root / "src")
    existing = environment.get("PYTHONPATH")
    tests = str(project_root / "tests")
    environment["PYTHONPATH"] = os.pathsep.join(
        value for value in (src, tests, existing) if value
    )
    output: list[str] = []
    arguments = ["--profile", str(profile), "--port", str(port)]
    command = [sys.executable, "-m", "aq_next.web", *arguments]
    process = subprocess.Popen(
        command,
        cwd=project_root,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    reader = threading.Thread(target=lambda: output.extend(process.stdout or ()), daemon=True)
    reader.output = output
    reader.start()
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        try:
            with urlopen(base + "/health", timeout=0.4) as response:
                if response.status == 200:
                    with urlopen(base + "/js/terminal.js", timeout=2) as token_response:
                        match = _TOKEN.search(token_response.read().decode("utf-8"))
                    assert match is not None, "normal web entry did not issue its CSRF token"
                    return process, reader, base, json.loads(match.group(1))
        except Exception:
            time.sleep(0.1)
    details = "".join(output)[-6000:]
    process.terminate()
    process.wait(timeout=10)
    raise AssertionError(f"normal python -m aq_next.web did not start: {details}")


def _stop_product_server(process, reader) -> None:
    if process.poll() is None:
        process.terminate()
        process.wait(timeout=10)
    reader.join(timeout=2)


def _http(
    base: str,
    token: str,
    path: str,
    payload: dict | None = None,
    *,
    headers: dict[str, str] | None = None,
):
    if payload is None:
        request = Request(base + path, headers=headers or {})
    else:
        request_headers = {
            "Content-Type": "application/json",
            "X-AQN-CSRF": token,
        }
        request_headers.update(headers or {})
        request = Request(
            base + path,
            data=json.dumps(payload).encode("utf-8"),
            headers=request_headers,
        )
    try:
        with urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def _tree_digest(root: Path) -> str:
    rows = []
    for entry in sorted(root.rglob("*"), key=lambda value: value.relative_to(root).as_posix()):
        rel = entry.relative_to(root).as_posix()
        if entry.name == ".aq-next-profile.lock":
            continue
        if entry.is_dir():
            rows.append((rel, "DIR", ""))
        else:
            rows.append((rel, "FILE", hashlib.sha256(entry.read_bytes()).hexdigest()))
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


def test_v8_profile_backup_restore_and_adoption_use_normal_http_and_new_pid(tmp_path, monkeypatch):
    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    project_root = Path(__file__).resolve().parents[1]
    authority = ProfileCutAuthority.open()
    try:
        authority.identity()
    except ProfileCutAuthorityError as error:
        assert error.code == "PROFILE_CUT_AUTHORITY_UNINITIALIZED"
    else:
        raise AssertionError("fresh HTTP fixture unexpectedly provisioned Authority")

    source_process, source_reader, source_url, source_token = _start_product_server(
        project_root, data_root, source
    )
    initial_pid = source_process.pid
    resumed_process = resumed_reader = None
    target_process = target_reader = None
    cold_process = cold_reader = None
    try:
        status, empty = _http(source_url, source_token, "/api/profile-backup/bundles")
        assert status == 200 and empty == {"bundles": []}

        init_path = "/api/profile-backup/authority/initialize"
        init_payload = {"command_key": "stage7-http-authority-init"}
        status, denied_host = _http(
            source_url, source_token, init_path, init_payload,
            headers={"Host": "attacker.invalid"},
        )
        assert status == 403 and denied_host.get("code", denied_host.get("error")) == "HOST_REJECTED"
        status, denied_origin = _http(
            source_url, source_token, init_path, init_payload,
            headers={"Origin": "http://attacker.invalid"},
        )
        assert status == 403 and denied_origin.get("code", denied_origin.get("error")) == "ORIGIN_REJECTED"
        status, denied_csrf = _http(
            source_url, source_token, init_path, init_payload,
            headers={"X-AQN-CSRF": "invalid"},
        )
        assert status == 403 and denied_csrf.get("code", denied_csrf.get("error")) == "CSRF_REJECTED"
        status, denied_body = _http(
            source_url,
            source_token,
            init_path,
            {"command_key": "stage7-http-authority-init", "padding": "x" * 512_001},
        )
        assert status == 413 and denied_body.get("code", denied_body.get("error")) == "REQUEST_SIZE_INVALID"

        status, uninitialized_capture = _http(
            source_url,
            source_token,
            "/api/profile-backup/capture",
            {"command_key": "stage7-http-capture-before-authority"},
        )
        assert status == 422
        assert "PROFILE_CUT_AUTHORITY_UNINITIALIZED" in uninitialized_capture["reasons"]

        status, initialized = _http(source_url, source_token, init_path, init_payload)
        assert status == 200 and initialized["status"] == "INITIALIZED"
        assert initialized["authority_state"] == "READY"
        status, init_replay = _http(source_url, source_token, init_path, init_payload)
        assert status == 200
        assert init_replay["receipt_scope"] == "HISTORICAL_COMMAND_REPLAY"
        assert init_replay["current_eligibility"] == "NOT_ESTABLISHED"

        status, captured = _http(
            source_url,
            source_token,
            "/api/profile-backup/capture",
            {"command_key": "stage7-http-capture"},
        )
        assert status == 200, captured
        assert captured["status"] == "COMPLETE"
        assert captured["account_id"] == account_id
        assert not ({"signature", "cut_receipt", "grant", "owner_cut_rows"} & set(captured))
        bundle_ref = captured["bundle_ref"]
        profile_id = captured["profile_id"]
        assert captured.get("cut_ref")

        status, capture_replay = _http(
            source_url,
            source_token,
            "/api/profile-backup/capture",
            {"command_key": "stage7-http-capture"},
        )
        assert status == 200
        assert capture_replay["receipt_scope"] == "HISTORICAL_COMMAND_REPLAY"
        assert capture_replay["current_eligibility"] == "NOT_ESTABLISHED"
        assert capture_replay["bundle_ref"] == bundle_ref

        # Discard all capture response authority references before the new PID.
        del captured
        status, bundles = _http(source_url, source_token, "/api/profile-backup/bundles")
        assert status == 200 and bundle_ref in bundles["bundles"]
        bundle = data_root / "profile-backups" / bundle_ref

        # The original verifier remains hash-only; current eligibility comes from
        # the Authority journal lookup plus the original cold revalidation.
        from aq_next.persistence.profile_backup import verify_profile_backup

        preflight = verify_profile_backup(bundle)
        matching = verify_profile_backup(
            bundle,
            expected_manifest_sha256=preflight.manifest_sha256,
        )
        assert matching.authenticity == "HASH_MATCH_ONLY"
        status, inspected = _http(
            source_url, source_token, "/api/profile-backup/inspect", {"bundle_ref": bundle_ref}
        )
        assert status == 200, inspected.get("reasons", inspected)
        assert inspected["eligible"] is True
        assert inspected["account_id"] == account_id
        assert inspected["cut_ref"]

        status, invalid = _http(source_url, source_token, "/api/profile-backup/inspect", {
            "bundle_ref": bundle_ref,
            "cut_ref": inspected["cut_ref"],
            "owner_rows": [],
        })
        assert status == 400 and invalid["code"] == "PROFILE_BACKUP_REQUEST_INVALID"
        unknown_ref = "profile-backup-11111111-1111-4111-8111-111111111111"
        status, unknown = _http(
            source_url, source_token, "/api/profile-backup/inspect", {"bundle_ref": unknown_ref}
        )
        assert status == 404 and unknown["code"] == "PROFILE_BACKUP_BUNDLE_NOT_FOUND"
        del inspected

        # Reopen the same source profile in a new normal web PID. The client now
        # has only the listed local bundle reference and must rediscover its cut.
        _stop_product_server(source_process, source_reader)
        source_process = source_reader = None
        resumed_process, resumed_reader, resumed_url, resumed_token = _start_product_server(
            project_root, data_root, source
        )
        status, rediscovered = _http(
            resumed_url, resumed_token, "/api/profile-backup/inspect", {"bundle_ref": bundle_ref}
        )
        assert status == 200, rediscovered.get("reasons", rediscovered)
        assert rediscovered["eligible"] is True
        assert rediscovered["account_id"] == account_id

        # A pre-existing destination is rejected before publication and left intact.
        existing = data_root / "profiles" / "already-exists"
        existing.mkdir(parents=True)
        sentinel = existing / "sentinel.txt"
        sentinel.write_text("retain", encoding="utf-8")
        before_source = _tree_digest(source)
        status, collision = _http(resumed_url, resumed_token, "/api/profile-backup/restore", {
            "command_key": "stage7-http-existing-target",
            "bundle_ref": bundle_ref,
            "target_name": "already-exists",
        })
        assert status == 409 and collision["code"] == "PROFILE_RESTORE_DESTINATION_EXISTS"
        assert sentinel.read_text(encoding="utf-8") == "retain"
        assert _tree_digest(source) == before_source

        target_name = "restored-stage7-http"
        source_before_restore = _tree_digest(source)
        restore_payload = {
            "command_key": "stage7-http-restore",
            "bundle_ref": bundle_ref,
            "target_name": target_name,
        }
        status, restored = _http(resumed_url, resumed_token, "/api/profile-backup/restore", restore_payload)
        assert status == 200, restored
        assert restored["status"] == "RESTORED_PENDING_ADOPTION"
        assert restored["source_account_id"] == account_id
        assert restored["runtime_state"] == "STOPPED"
        assert restored["activation_authorized"] is False
        assert _tree_digest(source) == source_before_restore
        target = data_root / "profiles" / target_name
        marker = json.loads((target / "restore_pending.json").read_text(encoding="utf-8"))
        assert marker["state"] == "RESTORE_PENDING"
        assert marker["runtime_state"] == "STOPPED"
        assert marker["activation_authorized"] is False
        status, target_state = _http(
            resumed_url,
            resumed_token,
            f"/api/profile-backup/target-status?target_name={target_name}",
        )
        assert status == 200
        assert target_state["status"] == "PENDING"
        assert target_state["marker_status"] == "PENDING"
        assert target_state["completion_event_status"] == "NONE"
        assert target_state["runtime_state"] == "STOPPED"
        assert target_state["activation_authorized"] is False
        assert str(target) not in json.dumps(target_state)

        status, restore_replay = _http(
            resumed_url, resumed_token, "/api/profile-backup/restore", restore_payload
        )
        assert status == 200
        assert restore_replay["receipt_scope"] == "HISTORICAL_COMMAND_REPLAY"
        assert restore_replay["current_eligibility"] == "NOT_ESTABLISHED"
        status, restore_conflict = _http(
            resumed_url,
            resumed_token,
            "/api/profile-backup/restore",
            {**restore_payload, "target_name": "another-target"},
        )
        assert status == 409 and restore_conflict["code"] == "PROFILE_BACKUP_COMMAND_KEY_CONFLICT"

        # Reopen the staged target in a separate normal product PID. The only
        # pending-profile write admitted is the explicit Bootstrap adoption route.
        target_process, target_reader, target_url, target_token = _start_product_server(
            project_root, data_root, target
        )
        status, target_status = _http(target_url, target_token, "/api/workbench")
        assert status == 200
        assert target_status["profile_restore"]["marker_status"] == "PENDING"
        assert target_status["profile_restore"]["activation_authorized"] is False

        status, blocked = _http(target_url, target_token, "/api/workbench/open_paper_application", {
            "command_key": "stage7-http-must-not-open",
        })
        assert status == 409 and blocked["code"] == "PROFILE_RESTORE_PENDING"

        status, adopted = _http(target_url, target_token, "/api/profile-backup/adopt", {
            "command_key": "stage7-http-adopt",
            "bundle_ref": bundle_ref,
        })
        assert status == 200, adopted
        assert adopted["adoption_status"] == "RECORDED"
        assert adopted["profile_id"] == profile_id
        assert adopted["account_id"] == account_id
        assert adopted["runtime_state"] == "STOPPED"
        assert adopted["activation_authorized"] is False
        after = json.loads((target / "restore_pending.json").read_text(encoding="utf-8"))
        assert after["state"] == "RESTORE_PENDING"
        assert after["runtime_state"] == "STOPPED"
        assert after["activation_authorized"] is False

        status, wrong_bundle = _http(target_url, target_token, "/api/profile-backup/complete", {
            "command_key": "stage7-http-complete-wrong-bundle",
            "bundle_ref": "profile-backup-11111111-1111-4111-8111-111111111111",
        })
        assert status == 404 and wrong_bundle["code"] == "PROFILE_BACKUP_BUNDLE_NOT_FOUND"
        assert json.loads((target / "restore_pending.json").read_text(encoding="utf-8"))["state"] == "RESTORE_PENDING"

        status, completed = _http(target_url, target_token, "/api/profile-backup/complete", {
            "command_key": "stage7-http-complete",
            "bundle_ref": bundle_ref,
        })
        assert status == 200, completed
        assert completed["status"] == "COMPLETED_STOPPED"
        assert completed["marker_status"] == "COMPLETED"
        assert completed["profile_id"] == profile_id
        assert completed["account_id"] == account_id
        assert completed["runtime_state"] == "STOPPED"
        assert completed["activation_authorized"] is False
        after = json.loads((target / "restore_pending.json").read_text(encoding="utf-8"))
        assert after["state"] == "RESTORE_COMPLETED"
        assert after["runtime_state"] == "STOPPED"
        assert after["activation_authorized"] is False
        target_tree_after_completion = _tree_digest(target)
        status, completed_target_state = _http(
            target_url,
            target_token,
            f"/api/profile-backup/target-status?target_name={target_name}",
        )
        assert status == 200
        assert completed_target_state["status"] == "COMPLETED"
        assert completed_target_state["marker_status"] == "COMPLETED"
        assert completed_target_state["completion_event_status"] == "DURABLE"
        assert completed_target_state["completion_verified"] is True
        assert completed_target_state["activation_authorized"] is False

        try:
            status, completed_status = _http(target_url, target_token, "/api/workbench")
        except Exception as exc:
            target_output = "".join(getattr(target_reader, "output", ()))
            raise AssertionError(
                f"completed status request disconnected; target log: {target_output[-8000:]}"
            ) from exc
        assert status == 200, completed_status
        assert completed_status["profile_restore"]["marker_status"] == "COMPLETED"
        assert completed_status["profile_restore"]["profile_id"] == profile_id
        assert completed_status["profile_restore"]["account_id"] == account_id
        assert completed_status["runtime_state"] == "STOPPED"
        assert completed_status["runtime"] is None
        assert completed_status["scheduler"] is None
        assert completed_status["application"]["application"] is None
        assert completed_status["application"]["runtime"] is None
        assert completed_status["account_setup"]["account"]["account_id"] == account_id
        assert completed_status["account_setup"]["account"]["initial_cash"] == "100000.00"

        finance_payload = {"limit": 100}
        status, finance_page = _http(
            target_url, target_token,
            "/api/workbench/finance_archive_page", finance_payload,
        )
        assert status == 200, finance_page
        assert finance_page["account_id"] == account_id
        assert finance_page["execution_authority"] is False
        assert finance_page["through_seq"] > 0
        assert finance_page["rows"]

        status, still_stopped = _http(
            target_url, target_token, "/api/workbench/open_paper_application", {
                "command_key": "stage7-http-completed-must-not-open",
            },
        )
        assert status == 409
        assert still_stopped["code"] == "PROFILE_RESTORE_COMPLETED_READ_ONLY"

        target_pid_before_cold_reopen = target_process.pid
        _stop_product_server(target_process, target_reader)
        target_process = target_reader = None
        cold_process, cold_reader, cold_url, cold_token = _start_product_server(
            project_root, data_root, target
        )
        status, cold_status = _http(cold_url, cold_token, "/api/workbench")
        assert status == 200, cold_status
        assert cold_status["profile_restore"]["marker_status"] == "COMPLETED"
        assert cold_status["profile_restore"]["account_id"] == account_id
        assert cold_status["runtime_state"] == "STOPPED"
        assert cold_status["runtime"] is None
        assert cold_status["scheduler"] is None
        assert cold_status["application"]["application"] is None
        assert cold_status["application"]["runtime"] is None
        restored_account = cold_status["account_setup"]["account"]
        assert restored_account["cash"] == "98995.00"
        assert [
            (lot["instrument_id"], lot["quantity"], lot["cost"])
            for lot in restored_account["lots"]
        ] == [("600519.SH", 100, "1005.00")]
        status, cold_target_state = _http(
            cold_url,
            cold_token,
            f"/api/profile-backup/target-status?target_name={target_name}",
        )
        assert status == 200
        assert cold_target_state["status"] == "COMPLETED"
        assert cold_target_state["completion_event_status"] == "DURABLE"
        assert cold_target_state["completion_verified"] is True
        status, cold_finance_page = _http(
            cold_url, cold_token,
            "/api/workbench/finance_archive_page", finance_payload,
        )
        assert status == 200, cold_finance_page
        assert cold_finance_page["account_id"] == account_id
        assert cold_finance_page["execution_authority"] is False
        assert cold_finance_page["through_seq"] > 1
        assert cold_finance_page["through_seq"] == finance_page["through_seq"]
        assert cold_finance_page["through_digest"] == finance_page["through_digest"]
        assert cold_finance_page["rows"] == finance_page["rows"]
        assert _tree_digest(target) == target_tree_after_completion
        assert cold_process.pid != target_pid_before_cold_reopen
        assert _tree_digest(source) == source_before_restore
        # Even a successful cached restore command must not replay as current
        # eligibility after its source cut is revoked.
        current_cut = authority.find_profile_cut_by_manifest_sha256(
            preflight.manifest_sha256
        )
        authority.revoke_profile_cut(current_cut, reason_code="STAGE7_REVOKED_AFTER_RESTORE")
        status, revoked_restore_replay = _http(
            resumed_url, resumed_token, "/api/profile-backup/restore", restore_payload
        )
        assert status == 422
        assert revoked_restore_replay["code"] == "PROFILE_RESTORE_SOURCE_INELIGIBLE"
        assert "PROFILE_CUT_REVOKED" in revoked_restore_replay["reasons"]
        assert cold_process is not None
        pids = {resumed_process.pid, cold_process.pid}
        assert source_process is None
        assert resumed_process.pid != target_pid_before_cold_reopen
        evidence_path = os.environ.get("AQN_STAGE7_HTTP_EVIDENCE_PATH")
        if evidence_path:
            evidence = {
                "schema": "AQN-D5-BACKUP-RECOVERY-USER-FLOW-EVIDENCE/1",
                "result": "PASS",
                "web_entry": "python -m aq_next.web",
                "test_runner_pid": os.getpid(),
                "initial_web_pid": initial_pid,
                "rediscovery_web_pid": resumed_process.pid,
                "target_web_pid": target_pid_before_cold_reopen,
                "cold_reopen_web_pid": cold_process.pid,
                "new_web_pids_after_capture": sorted(pids),
                "rediscovery_and_target_are_distinct_processes": resumed_process.pid != target_pid_before_cold_reopen,
                "target_and_cold_reopen_are_distinct_processes": target_pid_before_cold_reopen != cold_process.pid,
                "cut_ref_discarded_before_restart": True,
                "python_version": sys.version.split()[0],
                "sqlite_version": sqlite3.sqlite_version,
                "data_root": str(data_root),
                "data_root_drive": data_root.drive.upper(),
                "same_profile_id": adopted["profile_id"] == profile_id,
                "same_account_id": adopted["account_id"] == account_id,
                "source_profile_tree_unchanged": _tree_digest(source) == source_before_restore,
                "completion_id": completed["completion_id"],
                "migration_id": completed["migration_id"],
                "completion_sha256": completed["completion_sha256"],
                "owner_successor_sha256": completed["owner_successor_sha256"],
                "restore_marker_after_completion": after["state"],
                "runtime_state": cold_status["runtime_state"],
                "activation_authorized": after["activation_authorized"],
                "finance_archive_through_seq": cold_finance_page["through_seq"],
                "finance_archive_nonempty": bool(cold_finance_page["rows"]),
                "finance_archive_account_id": cold_finance_page["account_id"],
                "controlled_synthetic_history": True,
                "restored_cash": restored_account["cash"],
                "restored_position_quantities": {
                    lot["instrument_id"]: lot["quantity"]
                    for lot in restored_account["lots"]
                },
                "restored_position_costs": {
                    lot["instrument_id"]: lot["cost"]
                    for lot in restored_account["lots"]
                },
                "finance_archive_unchanged_after_cold_reopen": cold_finance_page["rows"] == finance_page["rows"],
                "target_profile_tree_unchanged_by_read_only_reopen": _tree_digest(target) == target_tree_after_completion,
                "cold_reopen_same_account": cold_status["account_setup"]["account"]["account_id"] == account_id,
                "runtime_application_open": cold_status["application"]["application"] is not None,
                "scheduler_open": cold_status["scheduler"] is not None,
            }
            Path(evidence_path).write_text(
                json.dumps(evidence, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                encoding="utf-8",
            )
    finally:
        if cold_process is not None:
            _stop_product_server(cold_process, cold_reader)
        if target_process is not None:
            _stop_product_server(target_process, target_reader)
        if resumed_process is not None:
            _stop_product_server(resumed_process, resumed_reader)
        if source_process is not None:
            _stop_product_server(source_process, source_reader)


def test_http_open_target_accepts_only_a_bounded_pending_profile_name(tmp_path, monkeypatch):
    from aq_next.profile_backup_http import ProfileBackupHttpError, ProfileBackupHttpService

    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, _account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    lease = ProfileLease.acquire(source)
    application = create_bootstrap_application(source, lease)
    opened: list[Path] = []

    try:
        service = ProfileBackupHttpService(application, target_launcher=opened.append)
        initialized = service.initialize_authority({"command_key": "d5-open-target-init"})[1]
        assert initialized["status"] == "INITIALIZED"
        captured = service.capture({"command_key": "d5-open-target-capture"})[1]
        bundle_ref = captured["bundle_ref"]
        inspected = service.inspect({"bundle_ref": bundle_ref})[1]
        assert inspected["eligible"] is True
        restored = service.restore({
            "command_key": "d5-open-target-restore",
            "bundle_ref": bundle_ref,
            "target_name": "d5-open-target-account",
        })[1]
        assert restored["status"] == "RESTORED_PENDING_ADOPTION"

        status, opened_result = service.open_target({
            "command_key": "d5-open-target-open",
            "target_name": "d5-open-target-account",
        })
        assert status == 202
        assert opened_result["status"] == "TARGET_OPEN_REQUESTED"
        assert opened_result["runtime_state"] == "STOPPED"
        assert opened_result["activation_authorized"] is False
        assert opened == [(data_root / "profiles" / "d5-open-target-account").resolve()]
        assert str(opened[0]) not in json.dumps(opened_result)

        with pytest.raises(ProfileBackupHttpError) as invalid:
            service.open_target({
                "command_key": "d5-open-target-invalid",
                "target_name": "..\\outside",
            })
        assert invalid.value.status == 400
        assert invalid.value.code == "PROFILE_RESTORE_TARGET_INVALID"
        with pytest.raises(ProfileBackupHttpError) as path_injection:
            service.open_target({
                "command_key": "d5-open-target-path-injection",
                "target_name": "d5-open-target-account",
                "profile_root": str(data_root),
            })
        assert path_injection.value.status == 400
        assert path_injection.value.code == "PROFILE_BACKUP_REQUEST_INVALID"
        assert len(opened) == 1

        status, replay = service.open_target({
            "command_key": "d5-open-target-open",
            "target_name": "d5-open-target-account",
        })
        assert status == 202
        assert replay["receipt_scope"] == "HISTORICAL_COMMAND_REPLAY"
        assert len(opened) == 1
    finally:
        application.close()
        lease.close()


def test_http_completion_retry_resumes_durable_event_after_source_cut_revocation(tmp_path, monkeypatch):
    from aq_next.persistence import profile_restore_stage as restore_stage
    from aq_next.profile_backup_http import ProfileBackupHttpError, ProfileBackupHttpService

    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    source_lease = ProfileLease.acquire(source)
    source_application = create_bootstrap_application(source, source_lease)
    opened: list[Path] = []
    source_service = ProfileBackupHttpService(source_application, target_launcher=opened.append)
    target_application = target_lease = None
    try:
        assert source_service.initialize_authority({"command_key": "d5-resume-authority"})[0] == 200
        captured = source_service.capture({"command_key": "d5-resume-capture"})[1]
        bundle_ref = captured["bundle_ref"]
        inspected = source_service.inspect({"bundle_ref": bundle_ref})[1]
        assert inspected["eligible"] is True
        target_name = "d5-resume-target"
        target = data_root / "profiles" / target_name
        restored = source_service.restore({
            "command_key": "d5-resume-restore",
            "bundle_ref": bundle_ref,
            "target_name": target_name,
        })[1]
        assert restored["status"] == "RESTORED_PENDING_ADOPTION"

        target_lease = ProfileLease.acquire(target)
        target_application = create_bootstrap_application(target, target_lease)
        target_service = ProfileBackupHttpService(target_application)
        adopted = target_service.adopt({
            "command_key": "d5-resume-adopt",
            "bundle_ref": bundle_ref,
        })[1]
        assert adopted["adoption_status"] == "RECORDED"

        original_replace = restore_stage._write_stage_replacement
        interrupted = {"raised": False}

        def interrupt_after_durable_completion(path, data, **kwargs):
            if (
                Path(path) == target / "restore_pending.json"
                and b"RESTORE_COMPLETED" in data
                and not interrupted["raised"]
            ):
                interrupted["raised"] = True
                raise OSError("controlled interruption after authority event")
            return original_replace(path, data, **kwargs)

        monkeypatch.setattr(restore_stage, "_write_stage_replacement", interrupt_after_durable_completion)
        with pytest.raises(ProfileBackupHttpError) as interrupted_completion:
            target_service.complete({
                "command_key": "d5-resume-complete-first",
                "bundle_ref": bundle_ref,
            })
        monkeypatch.setattr(restore_stage, "_write_stage_replacement", original_replace)
        assert interrupted["raised"] is True
        assert interrupted_completion.value.status == 422
        assert json.loads((target / "restore_pending.json").read_text(encoding="utf-8"))["state"] == "RESTORE_PENDING"

        status, pending_state = target_service.target_status({"target_name": target_name})
        assert status == 200
        assert pending_state["status"] == "PENDING"
        assert pending_state["marker_status"] == "PENDING"
        assert pending_state["completion_event_status"] == "DURABLE"
        assert pending_state["completion_verified"] is True
        assert pending_state["activation_authorized"] is False

        source_cut = source_service.authority.find_profile_cut_by_manifest_sha256(
            captured["manifest_sha256"]
        )
        source_service.authority.revoke_profile_cut(
            source_cut,
            reason_code="D5_REVOKE_AFTER_DURABLE_COMPLETION_EVENT",
        )
        completed = target_service.complete({
            "command_key": "d5-resume-complete-retry",
            "bundle_ref": bundle_ref,
        })[1]
        assert completed["status"] == "COMPLETED_STOPPED"
        assert completed["account_id"] == account_id
        assert json.loads((target / "restore_pending.json").read_text(encoding="utf-8"))["state"] == "RESTORE_COMPLETED"
        status, completed_state = target_service.target_status({"target_name": target_name})
        assert status == 200
        assert completed_state["status"] == "COMPLETED"
        assert completed_state["completion_event_status"] == "DURABLE"
        assert completed_state["completion_verified"] is True

        target_application.close()
        target_application = None
        target_lease.close()
        target_lease = None
        status, reopened = source_service.open_target({
            "command_key": "d5-resume-open-completed",
            "target_name": target_name,
        })
        assert status == 202
        assert reopened["status"] == "TARGET_OPEN_REQUESTED"
        assert reopened["activation_authorized"] is False
        assert opened == [target.resolve()]
    finally:
        if target_application is not None:
            target_application.close()
        if target_lease is not None:
            target_lease.close()
        source_application.close()
        source_lease.close()


def test_http_target_status_get_uses_only_a_bounded_name_and_does_not_create_profiles_root(
    tmp_path,
    monkeypatch,
):
    from http.server import ThreadingHTTPServer
    from aq_next.web import handler_for_bootstrap

    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, _account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    lease = ProfileLease.acquire(source)
    application = create_bootstrap_application(source, lease)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(application))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        status, missing = _http(base, "", "/api/profile-backup/target-status?target_name=d5-missing")
        assert status == 200
        assert missing["status"] == "NOT_FOUND"
        assert missing["target_exists"] is False
        assert str(data_root) not in json.dumps(missing)
        assert not (data_root / "profiles").exists()

        status, malformed = _http(
            base,
            "",
            "/api/profile-backup/target-status?target_name=d5-missing&profile_root=outside",
        )
        assert status == 400
        assert malformed["code"] == "PROFILE_RESTORE_TARGET_STATUS_REQUEST_INVALID"
        status, traversal = _http(
            base,
            "",
            "/api/profile-backup/target-status?target_name=..%5Coutside",
        )
        assert status == 400
        assert traversal["code"] == "PROFILE_RESTORE_TARGET_INVALID"
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()
        application.close()
        lease.close()


def test_http_authority_initialize_does_not_reseed_partial_state(tmp_path, monkeypatch):
    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, _account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    authority = ProfileCutAuthority.open()
    authority.root.mkdir()
    journal = authority.root / "profile-cut-events.json"
    journal.write_bytes(b"damaged-existing-journal")
    original = journal.read_bytes()
    project_root = Path(__file__).resolve().parents[1]
    process, reader, base, token = _start_product_server(project_root, data_root, source)
    try:
        status, result = _http(
            base,
            token,
            "/api/profile-backup/authority/initialize",
            {"command_key": "stage7-http-do-not-reseed"},
        )
        assert status == 503
        assert result["code"] == "PROFILE_CUT_AUTHORITY_TAMPERED"
        assert journal.read_bytes() == original
        assert not (authority.root / "profile-cut-signing-key.dpapi").exists()
    finally:
        _stop_product_server(process, reader)


def test_http_authority_initialize_is_rejected_when_close_admission_is_latched(
    tmp_path,
    monkeypatch,
):
    from aq_next.paper_resource_close import PaperCloseError
    from aq_next.profile_backup_http import ProfileBackupHttpError, ProfileBackupHttpService

    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, _account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    lease = ProfileLease.acquire(source)
    application = create_bootstrap_application(source, lease)
    authority = ProfileCutAuthority.open()

    class ClosedAdmission:
        @staticmethod
        def enter(*_args, **_kwargs):
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_LATCHED")

    try:
        service = ProfileBackupHttpService(application)
        with monkeypatch.context() as patcher:
            patcher.setattr(application, "_close_admission", ClosedAdmission())
            try:
                service.initialize_authority({"command_key": "stage7-http-close-race"})
            except ProfileBackupHttpError as error:
                assert error.status == 409
                assert error.code == "PAPER_CLOSE_ADMISSION_LATCHED"
            else:
                raise AssertionError("close-latched Authority initialization was admitted")
        try:
            authority.identity()
        except ProfileCutAuthorityError as error:
            assert error.code == "PROFILE_CUT_AUTHORITY_UNINITIALIZED"
        else:
            raise AssertionError("close-rejected request must not initialize Authority")
    finally:
        application.close()
        lease.close()


def test_http_cached_capture_replay_does_not_authorize_revoked_bundle(tmp_path, monkeypatch):
    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, _account_id = _prepare_controlled_source(data_root)
    source = data_root / source_name
    project_root = Path(__file__).resolve().parents[1]
    process, reader, base, token = _start_product_server(project_root, data_root, source)
    try:
        status, initialized = _http(
            base,
            token,
            "/api/profile-backup/authority/initialize",
            {"command_key": "stage7-http-revoke-init"},
        )
        assert status == 200, initialized
        status, captured = _http(
            base,
            token,
            "/api/profile-backup/capture",
            {"command_key": "stage7-http-revoke-capture"},
        )
        assert status == 200, captured
        bundle_ref = captured["bundle_ref"]
        cut_ref = captured["cut_ref"]

        authority = ProfileCutAuthority.open()
        cut = authority.load_profile_cut(cut_ref)
        authority.revoke_profile_cut(cut, reason_code="STAGE7_REVOKED")

        status, replay = _http(
            base,
            token,
            "/api/profile-backup/capture",
            {"command_key": "stage7-http-revoke-capture"},
        )
        assert status == 200
        assert replay["receipt_scope"] == "HISTORICAL_COMMAND_REPLAY"
        assert replay["current_eligibility"] == "NOT_ESTABLISHED"
        status, inspection = _http(
            base,
            token,
            "/api/profile-backup/inspect",
            {"bundle_ref": bundle_ref},
        )
        assert status == 422
        assert inspection["eligible"] is False
        assert "PROFILE_CUT_REVOKED" in inspection["reasons"]
        status, restore = _http(
            base,
            token,
            "/api/profile-backup/restore",
            {
                "command_key": "stage7-http-revoked-restore",
                "bundle_ref": bundle_ref,
                "target_name": "must-not-restore-revoked-cut",
            },
        )
        assert status == 422
        assert restore["code"] == "PROFILE_RESTORE_SOURCE_INELIGIBLE"
        assert not (data_root / "profiles" / "must-not-restore-revoked-cut").exists()

        identity_before = authority.identity()
        status, reinitialize = _http(
            base,
            token,
            "/api/profile-backup/authority/initialize",
            {"command_key": "stage7-http-reinitialize-revoked"},
        )
        assert status == 200
        assert reinitialize["authority_ref"] == identity_before.authority_id
        assert authority.identity() == identity_before
        try:
            authority.find_profile_cut_by_manifest_sha256(cut.manifest_sha256)
        except ProfileCutAuthorityError as error:
            assert error.code == "PROFILE_CUT_REVOKED"
        else:
            raise AssertionError("reinitialize must not revive a revoked cut")
    finally:
        _stop_product_server(process, reader)
