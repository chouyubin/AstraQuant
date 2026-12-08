"""Cold archive tests use only synthetic JSON bytes and temporary files."""

from __future__ import annotations

import hashlib
import json

from aq_next.backtest_runner import BacktestRunner, render_markdown_report
from aq_next.persistence import profile_backup, profile_cold_validation as cold


_RUN_ID = "bt-20261008T090000Z-a1b2c3d4"


def _entry(status: str = "COMPLETED") -> dict:
    return {
        "backtest_id": _RUN_ID,
        "status": status,
        "request_key": "btreq-" + "a" * 64,
        "created_at": "2026-10-08T09:00:00+08:00",
        "finished_at": "2026-10-08T09:06:00+08:00" if status == "COMPLETED" else None,
        "symbols": ["600000.SH"],
        "start_date": "2026-10-01",
        "end_date": "2026-10-08",
        "initial_cash": "100000.00",
        "clock_speed": 1.0,
        "data_binding_id": "EFINANCE",
        "days_total": 5,
        "days_done": 5,
        "research_calls": 0,
        "orders_filled": 0,
        "discarded_after_stop": 0,
        "data_gap": [],
        "failure_code": None,
        "report_path": None,
        "profile_path": "synthetic-path-is-not-identity",
    }


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")


def _item(path: str, class_id: str, format_id: str, payload: bytes) -> dict:
    return {
        "relative_path": path,
        "class_id": class_id,
        "format_id": format_id,
        "capture_method": "EXACT_BYTES",
        "artifact_bytes": len(payload),
        "artifact_sha256": hashlib.sha256(payload).hexdigest(),
        "validator_results": [],
    }


def _fixture(base: str):
    entry = _entry()
    report = BacktestRunner.build_report_body(entry)
    registry = {"schema_version": 1, "request_key_formula": "v1", "runs": {_RUN_ID: entry}}
    payloads = {
        f"{base}/backtest-run.json": _json_bytes(entry),
        f"{base}/backtest-runs.json": _json_bytes(registry),
        f"{base}/reports/report-{_RUN_ID}.json": _json_bytes(report),
        f"{base}/reports/report-{_RUN_ID}.md": render_markdown_report(report).encode("utf-8"),
    }
    kinds = {
        "backtest-run.json": "BACKTEST_RUN_RECORD",
        "backtest-runs.json": "BACKTEST_RUN_PROFILE_REGISTRY",
        f"reports/report-{_RUN_ID}.json": "BACKTEST_REPORT_JSON",
        f"reports/report-{_RUN_ID}.md": "BACKTEST_REPORT_MARKDOWN",
    }
    records = [
        _item(path, kinds[path[len(base) + 1:]],
              "REQ26_27_MARKDOWN" if path.endswith(".md") else "REQ26_27_JSON", raw)
        for path, raw in payloads.items()
    ]
    return records, payloads


def test_inventory_includes_archive_and_direct_run_profile_objects():
    archived = f"backtest/_archive/{_RUN_ID}/backtest-runs.json"
    direct = f"backtest/{_RUN_ID}/backtest-runs.json"
    assert cold.classify_backtest_object(archived) == ("BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON")
    assert cold.classify_backtest_object(direct) == ("BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON")
    assert profile_backup._classify(direct, set()) == ("BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON")
    assert [
        profile_backup.MANIFEST_SCHEMA, profile_backup.MANIFEST_SCHEMA_V2,
        profile_backup.MANIFEST_SCHEMA_V3, profile_backup.MANIFEST_SCHEMA_V4,
        profile_backup.MANIFEST_SCHEMA_V5, profile_backup.MANIFEST_SCHEMA_V6,
        profile_backup.MANIFEST_SCHEMA_V7, profile_backup.MANIFEST_SCHEMA_V8,
    ] == [f"AQN-PROFILE-BACKUP-MANIFEST/{version}" for version in range(1, 9)]


def test_disclosure_namespace_classifier_is_exact_for_v7_and_v8():
    artifact = f"imports/disclosures/artifacts/{'a' * 64}"
    receipt = f"imports/disclosures/receipts/{'b' * 64}.json"
    directories = (
        "imports/disclosures", "imports/disclosures/artifacts", "imports/disclosures/receipts",
    )
    expected = {
        artifact: ("DISCLOSURE_SOURCE_ARTIFACT", "CONTENT_ADDRESSED_BYTES"),
        receipt: ("DISCLOSURE_SOURCE_RECEIPT", "CONTENT_ADDRESSED_JSON"),
    }
    for schema in (profile_backup.MANIFEST_SCHEMA_V7, profile_backup.MANIFEST_SCHEMA_V8):
        for path, classification in expected.items():
            assert cold.classify_disclosure_object(path, schema) == classification
            assert profile_backup._classify(path, set(), schema) == classification
        for directory in directories:
            assert cold.is_disclosure_directory(directory, schema)
            assert profile_backup._structural_directory(directory, set(), schema)

    malformed_paths = (
        f"/imports/disclosures/artifacts/{'a' * 64}",
        f"imports/disclosures//artifacts/{'a' * 64}",
        f"imports/disclosures/../artifacts/{'a' * 64}",
        f"imports/disclosures/artifacts/./{'a' * 64}",
        f"imports/disclosures/artifacts/{'a' * 63}",
        f"imports/disclosures/artifacts/{'g' * 64}",
        "imports/disclosures/receipts/not-a-sha256.json",
        f"imports/disclosures/receipts/{'g' * 64}.json",
        f"imports\\disclosures\\artifacts\\{'a' * 64}",
    )
    for schema in (profile_backup.MANIFEST_SCHEMA_V7, profile_backup.MANIFEST_SCHEMA_V8):
        for path in malformed_paths:
            assert cold.classify_disclosure_object(path, schema) is None
            assert profile_backup._classify(path, set(), schema) is None
        for directory in (
            "imports/disclosures//artifacts", "imports/disclosures/../receipts",
            "imports/disclosures/other", "imports\\disclosures\\artifacts",
        ):
            assert not cold.is_disclosure_directory(directory, schema)
            assert not profile_backup._structural_directory(directory, set(), schema)

    unknown_schema = "AQN-PROFILE-BACKUP-MANIFEST/9"
    for path in expected:
        assert cold.classify_disclosure_object(path, unknown_schema) is None
    assert profile_backup._classify(artifact, set(), unknown_schema) is None
    assert cold.classify_disclosure_object(artifact, [unknown_schema]) is None
    for directory in directories:
        assert not cold.is_disclosure_directory(directory, unknown_schema)
        assert not profile_backup._structural_directory(directory, set(), unknown_schema)
    assert not cold.is_disclosure_directory("imports/disclosures", [unknown_schema])


def test_inventory_class_ids_and_secret_exclusions_are_explicit():
    actual = (
        set(profile_backup._TOP_OBJECT_CLASSES.values())
        | set(profile_backup._PUBLIC_RELATIVES.values())
        | {"IMMUTABLE_IMPORT_PAYLOAD", "BACKTEST_RUN_RECORD", "BACKTEST_RUN_PROFILE_REGISTRY",
           "SQLITE_BACKTEST_HISTORY", "BACKTEST_REPORT_JSON", "BACKTEST_REPORT_MARKDOWN",
               "RESTORE_ATTEMPT_HISTORY_SNAPSHOT", "DISCLOSURE_SOURCE_ARTIFACT",
               "DISCLOSURE_SOURCE_RECEIPT"}
    )
    assert actual == cold.PROFILE_BACKUP_OBJECT_CLASSES
    assert cold.PROFILE_BACKUP_EXCLUDED_CLASSES == {
        "SECRET_MATERIAL", "LEASE_CONTROL", "LEASE_CHILD_FAMILY_CONTROL",
    }


def test_archive_identity_digest_and_rendered_report_are_recomputed():
    base = f"backtest/_archive/{_RUN_ID}"
    records, payloads = _fixture(base)

    result = cold.validate_backtest_inventory(records, payloads)

    assert result["issues"] == []
    assert all(value["result"] == "PASS"
               for checks in result["validator_results"].values() for value in checks)
    assert {reference["result"] for reference in result["references"]} == {"MATCH"}


def test_direct_running_run_record_is_schema_checked_without_claiming_archive_closure():
    base = f"backtest/{_RUN_ID}"
    entry = _entry("RUNNING")
    registry = {"schema_version": 1, "request_key_formula": "v1", "runs": {_RUN_ID: entry}}
    payloads = {
        f"{base}/backtest-run.json": _json_bytes(entry),
        f"{base}/backtest-runs.json": _json_bytes(registry),
    }
    records = [
        _item(f"{base}/backtest-run.json", "BACKTEST_RUN_RECORD", "REQ26_27_JSON", payloads[f"{base}/backtest-run.json"]),
        _item(f"{base}/backtest-runs.json", "BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON", payloads[f"{base}/backtest-runs.json"]),
    ]

    result = cold.validate_backtest_inventory(records, payloads)

    assert result["references"] == []
    assert result["issues"] == []
    assert all(value["result"] == "PASS"
               for checks in result["validator_results"].values() for value in checks)


def test_cold_checks_reject_rehashed_report_with_mismatched_run_identity():
    base = f"backtest/_archive/{_RUN_ID}"
    records, payloads = _fixture(base)
    report_path = f"{base}/reports/report-{_RUN_ID}.json"
    report = json.loads(payloads[report_path])
    report["request_key"] = "btreq-" + "b" * 64
    payloads[report_path] = _json_bytes(report)
    report_item = next(item for item in records if item["relative_path"] == report_path)
    report_item["artifact_bytes"] = len(payloads[report_path])
    report_item["artifact_sha256"] = hashlib.sha256(payloads[report_path]).hexdigest()

    result = cold.validate_backtest_inventory(records, payloads)

    assert any(value["validator_id"] == "BacktestRunner.archived_report_identity/1"
               and value["result"] == "FAIL"
               for value in result["validator_results"][report_path])
    assert "PROFILE_BACKUP_BACKTEST_ARCHIVE_REFERENCE_MISMATCH" in result["issues"]


def test_cold_checks_bind_every_report_projection_to_the_run_record():
    base = f"backtest/_archive/{_RUN_ID}"
    records, payloads = _fixture(base)
    report_path = f"{base}/reports/report-{_RUN_ID}.json"
    report = json.loads(payloads[report_path])
    report["fees"] = {"commission": "1.00"}
    payloads[report_path] = _json_bytes(report)
    report_item = next(item for item in records if item["relative_path"] == report_path)
    report_item["artifact_bytes"] = len(payloads[report_path])
    report_item["artifact_sha256"] = hashlib.sha256(payloads[report_path]).hexdigest()

    result = cold.validate_backtest_inventory(records, payloads)

    assert any(value["validator_id"] == "BacktestRunner.archived_report_identity/1"
               and value["result"] == "FAIL"
               for value in result["validator_results"][report_path])
    assert "PROFILE_BACKUP_BACKTEST_ARCHIVE_REFERENCE_MISMATCH" in result["issues"]


def test_known_owner_and_lazy_absence_gaps_remain_explicit():
    mapped_paths = set(profile_backup._SQLITE_RELATIVES) - {"paper.sqlite3", "jobs.sqlite3"}
    assert all(callable(profile_backup._owner_sqlite_validator(path)) for path in mapped_paths)
    assert cold.lazy_store_absence_issues(["paper-risk.sqlite3"]) == [
        "PROFILE_BACKUP_LAZY_STORE_ABSENCE_STATE_UNKNOWN:paper-risk.sqlite3"
    ]
    assert profile_backup._ENTRY_CLOSURE_QUALIFIED is False
