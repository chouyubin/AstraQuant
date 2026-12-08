"""Controlled C71 recovery followed by real Web/History event pagination."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pytest

from aq_next.backtest_runner import ARCHIVED_REPORTS_MAX_LIMIT
from aq_next.execution.risk_event_stream import RiskEventStream
from aq_next.persistence.profile_cut_authority import (
    ProfileCutAuthority,
    ProfileCutAuthorityError,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError
from test_archive_growth_export import (
    MAX_RETAINED_RUNS,
    _seed_growth_projection,
    _seed_terminal_backtest_profile,
)
from test_backtest_runner import make_runner
from test_profile_backup_http import _http, _prepare_controlled_source


_TOKEN = re.compile(r"window\.__AQN_TOKEN=(.*?);", re.DOTALL)
_GROWTH_COUNT = 5123
_PAGE_SIZE = 50


def _port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _start_product_server(
    project_root: Path,
    data_root: Path,
    profile: Path,
    log_path: Path,
):
    port = _port()
    environment = os.environ.copy()
    environment["AQ_NEXT_DATA_DIR"] = str(data_root)
    src = str(project_root / "src")
    tests = str(project_root / "tests")
    existing = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = os.pathsep.join(
        value for value in (src, tests, existing) if value
    )
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as output:
        process = subprocess.Popen(
            [sys.executable, "-m", "aq_next.web", "--profile", str(profile), "--port", str(port)],
            cwd=project_root,
            env=environment,
            stdout=output,
            stderr=subprocess.STDOUT,
        )
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 20
    last_error = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        try:
            with urlopen(base + "/health", timeout=0.5) as response:
                assert response.status == 200
            with urlopen(base + "/js/terminal.js", timeout=2) as response:
                match = _TOKEN.search(response.read().decode("utf-8"))
            assert match is not None, "normal Web host did not issue its CSRF token"
            return process, base, json.loads(match.group(1)), port
        except Exception as error:  # startup can race with the first health request
            last_error = error
            time.sleep(0.1)
    details = log_path.read_text(encoding="utf-8", errors="replace")[-6000:]
    _stop_product_server(process)
    raise AssertionError(f"normal python -m aq_next.web did not start ({last_error}): {details}")


def _stop_product_server(process: subprocess.Popen | None) -> None:
    if process is not None and process.poll() is None:
        process.terminate()
        process.wait(timeout=10)


def _get_json(url: str) -> tuple[int, dict]:
    try:
        with urlopen(Request(url), timeout=60) as response:
            return response.status, json.loads(response.read())
    except Exception as error:
        from urllib.error import HTTPError

        if not isinstance(error, HTTPError):
            raise
        return error.code, json.loads(error.read())


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _fixed_cut_pages(base: str, account_id: str) -> dict:
    events: list[dict] = []
    page = None
    since = 0
    generation = None
    through = None
    pages = 0
    while True:
        query = {
            "since": str(since),
            "limit": str(_PAGE_SIZE),
            "round_key": "c71-growth",
        }
        if through is not None:
            query["through"] = str(through)
            query["generation"] = generation
        status, page = _get_json(base + "/api/events?" + urlencode(query))
        assert status == 200, page
        assert page.get("account_id") == account_id
        assert isinstance(page.get("generation"), str) and page["generation"]
        assert isinstance(page.get("through_event_id"), int)
        if generation is None:
            generation = page["generation"]
            through = page["through_event_id"]
        assert page["generation"] == generation
        assert page["through_event_id"] == through
        assert isinstance(page.get("latest_event_id"), int)
        assert page["latest_event_id"] >= through
        projection = page.get("projection")
        assert isinstance(projection, dict) and projection.get("code") is None
        assert projection.get("has_more") is False
        rows = page.get("events")
        assert isinstance(rows, list) and len(rows) <= _PAGE_SIZE
        pages += 1
        for event in rows:
            assert event["account_id"] == account_id
            assert event["round_key"] == "c71-growth"
            assert event["event_id"] > since
            assert event["event_id"] <= through
            since = event["event_id"]
            events.append(event)
        if not page["has_more"]:
            assert page["next_since"] is None
            break
        assert rows
        assert page["next_since"] == since
    assert len(events) == _GROWTH_COUNT
    assert len({event["event_id"] for event in events}) == _GROWTH_COUNT
    assert [event["event_id"] for event in events] == sorted(
        event["event_id"] for event in events
    )
    assert pages == (_GROWTH_COUNT + _PAGE_SIZE - 1) // _PAGE_SIZE
    return {
        "account_id": account_id,
        "generation": generation,
        "through_event_id": through,
        "page_size": _PAGE_SIZE,
        "pages": pages,
        "events": len(events),
        "first_event_id": events[0]["event_id"],
        "last_event_id": events[-1]["event_id"],
        "api_shape": {
            "event_fields": sorted(events[0]),
            "projection": projection,
            "page_fields": sorted(page),
        },
    }


@pytest.mark.skipif(os.name != "nt", reason="C71 profile cut authority uses Windows DPAPI")
def test_c71_recovered_account_history_uses_real_bounded_events_http(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configured_root = os.environ.get("AQN_D5_INTEGRATION_ROOT")
    run_root = Path(configured_root).resolve() if configured_root else tmp_path / "d5-http-flow"
    if run_root.exists() and any(run_root.iterdir()):
        raise AssertionError(f"Refusing to reuse non-empty controlled output: {run_root}")
    run_root.mkdir(parents=True, exist_ok=True)
    recovery_data_root = run_root / "recovery" / "user-data"
    recovery_data_root.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(recovery_data_root))

# Reuse C71's original Bootstrap account fixture for its HTTP recovery
    # sequence. Keep growth rows in a separate controlled account: synthetic
    # source sequences are not owner-cut backup evidence.
    recovery_source_name, recovery_account_id = _prepare_controlled_source(recovery_data_root)
    recovery_source = recovery_data_root / recovery_source_name

    project_root = Path(__file__).resolve().parents[1]
    source_process = resumed_process = recovery_target_process = history_process = None
    target_url = None
    target_token = None
    target_port = None
    keep_history_host = False
    try:
        source_process, source_url, source_token, _source_port = _start_product_server(
            project_root,
            recovery_data_root,
            recovery_source,
            run_root / "recovery-source-web.log",
        )
        authority = ProfileCutAuthority.open()
        try:
            authority.identity()
        except ProfileCutAuthorityError as error:
            assert error.code == "PROFILE_CUT_AUTHORITY_UNINITIALIZED"
        else:
            raise AssertionError("fresh controlled C71 data root unexpectedly provisioned Authority")

        status, initialized = _http(
            source_url,
            source_token,
            "/api/profile-backup/authority/initialize",
            {"command_key": "d5-c71-http-authority-init"},
        )
        assert status == 200 and initialized["status"] == "INITIALIZED", initialized
        assert initialized["authority_state"] == "READY"
        status, captured = _http(
            source_url,
            source_token,
            "/api/profile-backup/capture",
            {"command_key": "d5-c71-http-capture-growth"},
        )
        assert status == 200 and captured["status"] == "COMPLETE", captured
        assert captured["account_id"] == recovery_account_id
        bundle_ref = captured["bundle_ref"]
        profile_id = captured["profile_id"]
        del captured

        # C71 recovery requires a fresh normal Web process to rediscover the
        # locally listed bundle and perform the restore/adopt/complete routes.
        _stop_product_server(source_process)
        source_process = None
        resumed_process, source_url, source_token, _resumed_port = _start_product_server(
            project_root,
            recovery_data_root,
            recovery_source,
            run_root / "recovery-source-web-resumed.log",
        )
        status, inspected = _http(
            source_url,
            source_token,
            "/api/profile-backup/inspect",
            {"bundle_ref": bundle_ref},
        )
        assert status == 200 and inspected["eligible"] is True, inspected
        assert inspected["account_id"] == recovery_account_id
        del inspected

        target_name = "d5-archive-growth-c71-restored"
        restore_payload = {
            "command_key": "d5-c71-http-restore-growth",
            "bundle_ref": bundle_ref,
            "target_name": target_name,
        }
        status, restored = _http(
            source_url, source_token, "/api/profile-backup/restore", restore_payload
        )
        assert status == 200 and restored["status"] == "RESTORED_PENDING_ADOPTION", restored
        assert restored["source_account_id"] == recovery_account_id
        recovery_target = recovery_data_root / "profiles" / target_name
        status, pending = _http(
            source_url,
            source_token,
            f"/api/profile-backup/target-status?target_name={target_name}",
        )
        assert status == 200 and pending["status"] == "PENDING", pending

        recovery_target_process, target_url, target_token, _recovery_target_port = _start_product_server(
            project_root,
            recovery_data_root,
            recovery_target,
            run_root / "recovery-target-web.log",
        )
        status, target_workbench = _http(target_url, target_token, "/api/workbench")
        assert status == 200
        assert target_workbench["profile_restore"]["marker_status"] == "PENDING"
        status, adopted = _http(
            target_url,
            target_token,
            "/api/profile-backup/adopt",
            {"command_key": "d5-c71-http-adopt-growth", "bundle_ref": bundle_ref},
        )
        assert status == 200 and adopted["adoption_status"] == "RECORDED", adopted
        assert adopted["account_id"] == recovery_account_id
        status, completed = _http(
            target_url,
            target_token,
            "/api/profile-backup/complete",
            {"command_key": "d5-c71-http-complete-growth", "bundle_ref": bundle_ref},
        )
        assert status == 200 and completed["status"] == "COMPLETED_STOPPED", completed
        assert completed["account_id"] == recovery_account_id
        assert completed["activation_authorized"] is False

        status, completed_workbench = _http(target_url, target_token, "/api/workbench")
        assert status == 200
        assert completed_workbench["profile_restore"]["marker_status"] == "COMPLETED"
        assert completed_workbench["profile_restore"]["account_id"] == recovery_account_id
        assert completed_workbench["runtime_state"] == "STOPPED"

        # Build the actual history profile separately with Maintenance's
        # guarded RiskEventStream fixture, keeping synthetic cache rows out of
        # the C71 recovery cut. The normal Web route owns every read below.
        _stop_product_server(recovery_target_process)
        recovery_target_process = None
        _stop_product_server(resumed_process)
        resumed_process = None
        history_data_root = run_root / "history" / "user-data"
        history_data_root.mkdir(parents=True, exist_ok=True)
        monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(history_data_root))
        history_source_name, history_account_id = _prepare_controlled_source(
            history_data_root, seed_history_fill=False,
        )
        history_profile = history_data_root / history_source_name
        with ProfileLease.acquire(history_profile) as lease:
            account_config = json.loads(
                (history_profile / "paper-account-config.json").read_text(encoding="utf-8")
            )
            # Keep the selected model route structurally valid without storing
            # credentials or granting inference. The missing/revoked model grant
            # below must drive the product's unavailable-model path while this
            # test exercises only history and archive HTTP routes.
            from aq_next.providers.settings import LLMSettingsStore

            LLMSettingsStore(history_profile, profile_lease=lease).save({
                "provider_type": "openai-compatible",
                "base_url": "http://127.0.0.1:9/v1",
                "quick_model": str(account_config["model_name"]),
                "deep_model": str(account_config["model_name"]),
                "deployment": "USER_CONFIGURED_LOCAL",
                "enabled": True,
            })
            budget = BudgetStore(
                history_profile / "model-budget.sqlite3", profile_lease=lease
            )
            try:
                budget.grant(account_config["model_grant_id"])
            except BudgetedProviderError as error:
                assert error.code in {"GRANT_NOT_FOUND", "BUDGET_GRANT_NOT_FOUND"}
            else:
                # This synthetic account has no model credentials. Revoke its
                # test-only grant through the original BudgetStore owner so the
                # real product resource builder takes its unavailable-model path.
                budget.revoke_grant(account_config["model_grant_id"])
            stream = RiskEventStream(
                history_profile / "paper-risk.sqlite3", profile_lease=lease
            )
            growth_ids = _seed_growth_projection(stream, history_account_id, _GROWTH_COUNT)
            runner = make_runner(
                run_root / "backtest-fixture",
                data_root=history_profile,
                profile_lease=lease,
            )
            for index in range(MAX_RETAINED_RUNS + 25):
                _seed_terminal_backtest_profile(runner, index)
            archived_ids = runner.enforce_retention()
            assert len(archived_ids) == 25
        assert len(growth_ids) == _GROWTH_COUNT

        history_process, target_url, target_token, target_port = _start_product_server(
            project_root,
            history_data_root,
            history_profile,
            run_root / "history-web.log",
        )
        status, opened = _http(
            target_url,
            target_token,
            "/api/workbench/open_paper_application",
            {"command_key": "d5-history-open-controlled-host"},
        )
        assert status == 200, opened
        assert opened.get("host_origin") == "OPENED_NOW"
        status, history_html = _get_json_text(target_url + "/history.html")
        assert status == 200
        assert "QuantVista · 历史复盘" in history_html
        assert 'src="/js/pages/history.js"' in history_html

        pagination = _fixed_cut_pages(target_url, history_account_id)
        assert pagination["first_event_id"] == growth_ids[0]
        assert pagination["last_event_id"] == growth_ids[-1]

        archive_status, archive_first = _http(
            target_url,
            target_token,
            "/api/workbench/backtest_archived_list",
            {"limit": 20, "cursor": None},
        )
        assert archive_status == 200, archive_first
        assert archive_first["evidence_label"] == "CONTROLLED/REPLAY"
        assert len(archive_first["reports"]) == 20
        assert archive_first["has_more"] is True
        assert isinstance(archive_first["next_cursor"], str)
        assert archive_first["through_backtest_id"] == max(archived_ids)
        archive_second_status, archive_second = _http(
            target_url,
            target_token,
            "/api/workbench/backtest_archived_list",
            {"limit": 20, "cursor": archive_first["next_cursor"]},
        )
        assert archive_second_status == 200, archive_second
        assert len(archive_second["reports"]) == 5
        assert archive_second["has_more"] is False
        assert archive_second["next_cursor"] is None
        assert archive_second["through_backtest_id"] == archive_first["through_backtest_id"]
        archive_first_ids = [row["backtest_id"] for row in archive_first["reports"]]
        archive_second_ids = [row["backtest_id"] for row in archive_second["reports"]]
        assert archive_first_ids + archive_second_ids == sorted(archived_ids, reverse=True)
        archive_previous_status, archive_previous = _http(
            target_url,
            target_token,
            "/api/workbench/backtest_archived_list",
            {"limit": 20, "cursor": None},
        )
        assert archive_previous_status == 200
        assert archive_previous["reports"] == archive_first["reports"]
        invalid_cursor_status, invalid_cursor = _http(
            target_url,
            target_token,
            "/api/workbench/backtest_archived_list",
            {"limit": 20, "cursor": "!"},
        )
        assert invalid_cursor_status in {400, 422}
        assert invalid_cursor.get("code") == "BACKTEST_ARCHIVE_CURSOR_INVALID"
        limit_boundary_status, limit_boundary = _http(
            target_url,
            target_token,
            "/api/workbench/backtest_archived_list",
            {"limit": ARCHIVED_REPORTS_MAX_LIMIT + 1, "cursor": None},
        )
        assert limit_boundary_status in {400, 422}
        assert limit_boundary.get("code") == "BACKTEST_REQUEST_INVALID"
        stale_query = urlencode({
            "since": str(growth_ids[0]),
            "limit": "1",
            "through": str(pagination["through_event_id"]),
            "generation": "stale-c71-generation",
            "round_key": "c71-growth",
        })
        status, stale = _get_json(target_url + "/api/events?" + stale_query)
        assert status == 400 and stale.get("code") == "EVENT_CURSOR_INVALID", stale
        stale_generation_status = status

        source_files = [
            project_root / "src/aq_next/web.py",
            project_root / "src/aq_next/backtest_runner.py",
            project_root / "src/aq_next/workbench.py",
            project_root / "src/aq_next/persistence/profile_backup.py",
            project_root / "src/aq_next/execution/risk_event_stream.py",
            project_root / "src/aq_next/static/history.html",
            project_root / "src/aq_next/static/js/pages/history.js",
            project_root / "src/aq_next/static/js/history-records.js",
            project_root / "tests/test_archive_growth_http_flow.py",
        ]
        receipt = {
            "schema": "AQN-D5-ARCHIVE-GROWTH-C71-HTTP-INTEGRATION/1",
            "result": "PASS_CONTROLLED_HTTP_INTEGRATION",
            "evidence_class": "CONTROLLED_SYNTHETIC",
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "source_identity": {
                "repository": str(project_root),
                "branch": "main",
                "head": subprocess.check_output(
                    ["git", "rev-parse", "HEAD"], cwd=project_root, text=True
                ).strip(),
                "composition_sha256": "abf0993975d557966b4bb8d959dff322c837fad54d44ae9339de8e710afa7ae7",
                "files_sha256": {
                    str(path.relative_to(project_root)): _sha256(path)
                    for path in source_files
                },
            },
            "fixture": {
                "bootstrap_fixture": "tests/test_profile_backup_http.py::_prepare_controlled_source",
                "http_recovery_fixture": "tests/test_profile_backup_http.py C71 profile-backup flow",
                "growth_fixture_owner_path": (
                    "RiskEventStream guarded profile fixture via "
                    "tests/test_archive_growth_export.py::_seed_growth_projection"
                ),
                "recovery_account_id": recovery_account_id,
                "profile_id": profile_id,
                "recovery_target_profile": str(recovery_target),
                "history_account_id": history_account_id,
                "history_profile": str(history_profile),
                "growth_events_seeded": len(growth_ids),
                "model_grant_state": "REVOKED_OR_ABSENT; no model calls or credentials",
                "terminal_backtest_profiles_seeded": MAX_RETAINED_RUNS + 25,
                "archived_backtest_reports": len(archived_ids),
            },
            "recovery": {
                "authority": initialized["authority_state"],
                "bundle_ref": bundle_ref,
                "restore": restored["status"],
                "adoption": adopted["adoption_status"],
                "completion": completed["status"],
                "activation_authorized": completed["activation_authorized"],
            },
            "http": {
                "host_entry": "python -m aq_next.web",
                "history_url": target_url + "/history.html",
                "api_path": "/api/events",
                "pagination": pagination,
                "archived_backtest_pagination": {
                    "page_limit": 20,
                    "page_one_count": len(archive_first["reports"]),
                    "page_two_count": len(archive_second["reports"]),
                    "through_backtest_id": archive_first["through_backtest_id"],
                    "page_ids_descending": archive_first_ids + archive_second_ids,
                    "previous_reloads_first_page": archive_previous["reports"] == archive_first["reports"],
                    "invalid_cursor": {"status": invalid_cursor_status, "code": invalid_cursor["code"]},
                    "limit_overflow": {"status": limit_boundary_status, "code": limit_boundary["code"]},
                },
                "stale_generation": {"status": stale_generation_status, "code": stale["code"]},
                "host_pid": history_process.pid,
                "port": target_port,
                "host_live": history_process.poll() is None,
            },
            "export": {
                "native_showSaveFilePicker_used": False,
                "status": "NOT_EXERCISED_BY_THIS_BACKEND_INTEGRATION",
                "note": "The actual History page is served for controller inspection; no save picker was mocked or claimed as a real browser export.",
            },
            "host": {
                "data_root": str(history_data_root),
                "profile_path": str(history_profile),
                "log_path": str(run_root / "history-web.log"),
                "restart_script": str(
                    project_root / "work/d5-archive-growth-c71/integration/start-history-host.ps1"
                ),
                "restart_command": (
                    "powershell -NoProfile -ExecutionPolicy Bypass -File "
                    f"\"{project_root / 'work/d5-archive-growth-c71/integration/start-history-host.ps1'}\" "
                    f"-DataRoot \"{history_data_root}\" -ProfilePath \"{history_profile}\" -Port {target_port}"
                ),
                "stop_command": f"Stop-Process -Id {history_process.pid}",
            },
            "qualification": {
                "user_paper_uat": "NOT_READY",
                "qualification_promoted": False,
            },
        }
        evidence_path = run_root / "integration-result.json"
        evidence_path.write_text(
            json.dumps(receipt, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        keep_history_host = os.environ.get("AQN_D5_KEEP_HOST") == "1"
        if keep_history_host:
            assert history_process.poll() is None
    finally:
        _stop_product_server(source_process)
        _stop_product_server(resumed_process)
        _stop_product_server(recovery_target_process)
        if not keep_history_host:
            _stop_product_server(history_process)


def _get_json_text(url: str) -> tuple[int, str]:
    with urlopen(Request(url), timeout=30) as response:
        return response.status, response.read().decode("utf-8")

