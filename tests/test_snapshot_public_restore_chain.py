from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

def _required_path(name: str, *, must_exist: bool = True) -> Path:
    value = os.environ.get(name)
    assert value, f"explicit Stage7 public-restore opt-in requires harness variable: {name}"
    return Path(value).expanduser().resolve(strict=must_exist)


def test_nonempty_snapshot_and_unqualified_source_archive_survive_public_restore_chain():
    requested = os.environ.get("AQN_STAGE7_RUN_PUBLIC_RESTORE")
    if requested in (None, "", "0"):
        pytest.skip(
            "Stage7 public restore chain is opt-in; set "
            "AQN_STAGE7_RUN_PUBLIC_RESTORE=1 and provide the AQN_STAGE7_* harness paths"
        )
    assert requested == "1", "AQN_STAGE7_RUN_PUBLIC_RESTORE must be exactly '1'"

    composition = _required_path("AQN_STAGE7_COMPOSITION_JSON")
    probe = _required_path("AQN_STAGE7_PROBE_SCRIPT")
    evidence_root = _required_path("AQN_STAGE7_EVIDENCE_ROOT")
    run_base = _required_path("AQN_STAGE7_RUN_ROOT")
    result_root = _required_path("AQN_STAGE7_RESULT_ROOT", must_exist=False)

    # Keep generated profiles under the project D: work tree only for explicit runs.
    project_work = Path("D:/Jay/Project/AstraQuant-Next/work").resolve(strict=True)
    assert run_base.is_relative_to(project_work), "Stage7 run root must stay under project work"
    run = run_base / f"stage7-data-restore-{uuid.uuid4().hex[:12]}"
    assert not run.exists(), "refusing to overwrite a previous controlled run"

    env = os.environ.copy()
    env["AQN_STAGE7_EVIDENCE_ROOT"] = str(evidence_root)
    completed = subprocess.run(
        [
            sys.executable,
            str(probe),
            "--composition-json",
            str(composition),
            "--run-dir",
            str(run),
        ],
        cwd=str(composition.parent),
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    if run.exists():
        (run / "pytest-harness-stdout.log").write_text(completed.stdout, encoding="utf-8")
        (run / "pytest-harness-stderr.log").write_text(completed.stderr, encoding="utf-8")
    result_root.mkdir(parents=True, exist_ok=True)
    (result_root / "public-restore-test-result.json").write_text(
        json.dumps(
            {
                "test": "nonempty_snapshot_and_unqualified_source_archive_survive_public_restore_chain",
                "run_dir": str(run),
                "exit_code": completed.returncode,
                "stdout": completed.stdout,
                "stderr": completed.stderr,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    assert completed.returncode == 0, completed.stdout + "\n" + completed.stderr

    parent = json.loads((run / "report.json").read_text(encoding="utf-8"))
    child = json.loads((run / "child-report.json").read_text(encoding="utf-8"))
    assert parent["status"] == "PUBLIC_RESTORE_ADOPTION_FRESH_PROCESS_PASS"
    assert child["status"] == "FRESH_PROCESS_PASS"
    assert parent["source_unchanged"] and parent["all_imports_from_frozen_source"]
    assert child["source_unchanged"] and child["all_imports_from_frozen_source"]

    steps = parent["steps"]
    assert steps["controlled_snapshot"]["raw_rows"] == 1
    assert steps["controlled_snapshot"]["research_adjusted_rows"] == 1
    assert steps["controlled_snapshot"]["lineage_record_digest"]
    assert steps["controlled_snapshot"]["input_origin"] == "SYNTHETIC"
    assert steps["controlled_snapshot"]["fixture_class"] == "CONTROLLED_SYNTHETIC_FIXTURE"
    assert steps["source_archive"]["artifact_count"] == 4
    assert steps["source_archive"]["receipt_count"] == 2
    assert steps["source_archive"]["attempt_status"] == "RESPONSE_RECEIVED"
    assert steps["source_archive"]["record_count_observed"] == 0
    assert steps["source_archive"]["qualification"] == "NOT_ESTABLISHED"
    for field in ("rights_status", "stable_view_status", "revision_status", "retraction_status"):
        assert steps["source_archive"][field] == "UNKNOWN"

    snapshot_hash = steps["controlled_snapshot"]["content_sha256"]
    lineage_hash = steps["controlled_snapshot"]["lineage_record_digest"]
    for section in (steps["restored_snapshot"], child["steps"]["fresh_snapshot"]):
        assert section["content_sha256"] == snapshot_hash
        assert section["lineage_record_digest"] == lineage_hash
        assert section["raw_rows"] == 1
        assert section["research_adjusted_rows"] == 1
    for section in (steps["restored_source_archive"], child["steps"]["fresh_source_archive"]):
        assert section["artifact_count"] == 4
        assert section["receipt_count"] == 2
        assert section["all_bytes_match"] is True

    assert steps["capture"]["owner_count"] == 16
    assert steps["adoption"]["owner_count"] == 16
    assert child["steps"]["fresh_revalidation"]["owner_count"] == 16
    assert steps["cut_policy"]["wall_clock_expiry_field_present"] is False
    assert steps["cut_policy"]["staleness_model"] == "revocation and generation binding"
    assert steps["snapshot_tamper"]["rejection_code"] == "IMMUTABLE_STORE_CONFLICT"
    assert steps["adversarial_revalidation"]["wrong_target_rejected"] is True
    assert steps["adversarial_revalidation"]["wrong_account_rejected"] is True
    assert steps["adversarial_revalidation"]["authority_journal_unchanged"] is True
    assert steps["adoption"]["account_id"] == steps["bootstrap"]["account_id"]
    assert child["steps"]["fresh_revalidation"]["account_id"] == steps["bootstrap"]["account_id"]
    assert steps["restore"]["source_ledger_unchanged"] is True
    assert steps["adoption"]["ledger_sha256"] == steps["capture"]["captured_sqlite_sha256"]
    assert steps["bootstrap"]["inference_calls"] == 0
    assert parent["trade_actions"] == []


def _stage14_required_path(name: str, *, must_exist: bool = True) -> Path:
    value = os.environ.get(name)
    assert value, f"explicit Stage14 public-restore opt-in requires harness variable: {name}"
    return Path(value).expanduser().resolve(strict=must_exist)


def test_real_six_row_archive_survives_original_signed_public_restore_chain():
    requested = os.environ.get("AQN_STAGE14_RUN_PUBLIC_RESTORE")
    if requested in (None, "", "0"):
        pytest.skip(
            "Stage14 public restore chain is opt-in; set "
            "AQN_STAGE14_RUN_PUBLIC_RESTORE=1 and provide the AQN_STAGE14_* harness paths"
        )
    assert requested == "1", "AQN_STAGE14_RUN_PUBLIC_RESTORE must be exactly '1'"

    composition = _stage14_required_path("AQN_STAGE14_COMPOSITION_JSON")
    probe = _stage14_required_path("AQN_STAGE14_PROBE_SCRIPT")
    evidence_root = _stage14_required_path("AQN_STAGE14_EVIDENCE_ROOT")
    input_root = _stage14_required_path("AQN_STAGE14_INPUT_ROOT")
    run_base = _stage14_required_path("AQN_STAGE14_RUN_ROOT")
    result_root = _stage14_required_path("AQN_STAGE14_RESULT_ROOT", must_exist=False)

    # Keep generated profiles under the project D: work tree only for explicit runs.
    project_work = Path("D:/Jay/Project/AstraQuant-Next/work").resolve(strict=True)
    assert run_base.is_relative_to(project_work), "Stage14 run root must stay under project work"
    run = run_base / f"stage14-real-six-row-restore-{uuid.uuid4().hex[:12]}"
    assert not run.exists(), "refusing to overwrite a previous controlled run"

    env = os.environ.copy()
    env["AQN_STAGE14_EVIDENCE_ROOT"] = str(evidence_root)
    env["AQN_STAGE14_INPUT_ROOT"] = str(input_root)
    completed = subprocess.run(
        [
            sys.executable,
            str(probe),
            "--composition-json",
            str(composition),
            "--run-dir",
            str(run),
            "--input-root",
            str(input_root),
        ],
        cwd=str(composition.parent),
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    if run.exists():
        (run / "pytest-harness-stdout.log").write_text(completed.stdout, encoding="utf-8")
        (run / "pytest-harness-stderr.log").write_text(completed.stderr, encoding="utf-8")
    result_root.mkdir(parents=True, exist_ok=True)
    (result_root / "stage14-public-restore-test-result.json").write_text(
        json.dumps(
            {
                "test": "real_six_row_archive_survives_original_signed_public_restore_chain",
                "run_dir": str(run),
                "exit_code": completed.returncode,
                "stdout": completed.stdout,
                "stderr": completed.stderr,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    assert completed.returncode == 0, completed.stdout + "\n" + completed.stderr

    parent = json.loads((run / "report.json").read_text(encoding="utf-8"))
    child = json.loads((run / "child-report.json").read_text(encoding="utf-8"))
    assert parent["status"] == "STAGE14_PUBLIC_RESTORE_FRESH_PROCESS_PASS"
    assert child["status"] == "STAGE14_FRESH_PROCESS_PASS"
    assert parent["source_unchanged"] and parent["all_imports_from_frozen_source"]
    assert child["source_unchanged"] and child["all_imports_from_frozen_source"]
    assert parent["pid"] != child["pid"]
    assert parent["qualification"] == child["qualification"] == "NOT_GRANTED"
    assert parent["user_paper_uat"] == child["user_paper_uat"] == "NOT_READY"
    assert parent["full_profile_cut"] == child["full_profile_cut"] == "NOT_QUALIFIED"

    steps = parent["steps"]
    source_archive = steps["source_archive"]
    assert source_archive["artifact_count"] == 4
    assert source_archive["receipt_count"] == 1
    assert source_archive["attempt_status"] == "RESPONSE_RECEIVED"
    assert source_archive["record_count"] == 6
    assert source_archive["reported_total"] == 6
    assert source_archive["qualification"] == "NOT_ESTABLISHED"
    assert source_archive["pagination_observation"] == "UNSTABLE"
    assert source_archive["anomalies"] == ["PAGINATION_INDICATOR_MISMATCH"]
    assert source_archive["observed_at"] == "2026-10-11T08:50:10.144070+00:00"
    assert source_archive["response_sha256"] == "98c247933957c1bf24483e818b61e6674575ad75f48400299bdc4cf4a27571e6"
    assert source_archive["record_ids"] == [
        "1225475868", "1225475864", "1225475863",
        "1225475862", "1225475860", "1225475856",
    ]
    assert source_archive["query_cutoff"] == "2026-08-16T00:00:00+08:00"
    assert source_archive["import_view"]["row_count"] == 0
    assert source_archive["import_view"]["meaning"] == "NO_MARKET_SNAPSHOT_VIEW_CREATED_FOR_DISCLOSURE_ARCHIVE"
    for field in ("rights_status", "stable_view_status", "revision_status", "retraction_status"):
        assert source_archive[field] == "UNKNOWN"
    assert source_archive["metadata_rows"] == steps["restored_source_archive"]["metadata_rows"]
    assert source_archive["metadata_rows"] == child["steps"]["fresh_source_archive"]["metadata_rows"]
    assert all("known_at" not in row for row in source_archive["metadata_rows"])

    for section in (steps["restored_source_archive"], child["steps"]["fresh_source_archive"]):
        assert section["artifact_count"] == 4
        assert section["receipt_count"] == 1
        assert section["record_count"] == 6
        assert section["response_sha256"] == source_archive["response_sha256"]
        assert section["all_bytes_match"] is True

    assert steps["capture"]["owner_count"] == 16
    assert len(set(steps["capture"]["owner_ids"])) == 16
    assert steps["adoption"]["owner_count"] == 16
    assert child["steps"]["fresh_revalidation"]["owner_count"] == 16
    assert steps["adoption"]["account_id"] == steps["bootstrap"]["account_id"]
    assert child["steps"]["fresh_revalidation"]["account_id"] == steps["bootstrap"]["account_id"]
    assert steps["restore"]["source_ledger_unchanged"] is True
    assert steps["adoption"]["ledger_sha256"] == steps["capture"]["captured_sqlite_sha256"]
    assert steps["ledger_activity"]["orders"] == 0
    assert steps["ledger_activity"]["lots"] == 0
    assert steps["ledger_activity"]["label"] == "INITIALIZED_ACCOUNT_WITH_NO_ORDERS_OR_POSITIONS"
    for marker in (steps["restore_marker"], child["steps"]["restore_marker"]):
        assert marker["marker_status"] == "PENDING"
        assert marker["state"] == "RESTORE_PENDING"
        assert marker["runtime_state"] == "STOPPED"
        assert marker["activation_authorized"] is False
    assert steps["bootstrap"]["inference_calls"] == 0
    assert parent["trade_actions"] == []
