from __future__ import annotations

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from aq_next.paper_account_config import (
    _body_digest,
    _parse_body,
    expected_binding_digests,
    inspect_account_configuration,
)
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_backup import _canonical
from aq_next.research.archives import ResearchArchives
from aq_next.strategy_workspace import (
    StrategyWorkspaceError,
    StrategyWorkspaceStore,
    verify_profile_backup_connection,
)


def _configuration_request() -> dict[str, object]:
    payload: dict[str, object] = {
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "0" * 64,
        "calendar_id": "SSE-2026",
        "calendar_digest": "0" * 64,
        "schedule_id": "intraday-open",
        "schedule_version": 1,
        "schedule": {
            "schedule_id": "intraday-open",
            "version": 1,
            "calendar_id": "SSE-2026",
            "trading_days": ["2026-09-15", "2026-09-16"],
            "run_times": ["10:00:00"],
            "window_start": "09:30:00",
            "window_end": "15:00:00",
            "freeze_time": "15:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
            "schema": "AQN-PAPER-SCHEDULE/1",
        },
        "symbols": ["600000.SH", "000001.SZ"],
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    policy_digest, calendar_digest = expected_binding_digests(
        policy_id=str(payload["policy_id"]),
        symbols=payload["symbols"],
        calendar_id=str(payload["calendar_id"]),
        trading_days=payload["schedule"]["trading_days"],
    )
    payload["policy_digest"] = policy_digest
    payload["calendar_digest"] = calendar_digest
    return payload


def _preset_record(
    *, preset_id: str, preset_version: int, parent: dict[str, object] | None,
    account_id: str, configuration: dict[str, object],
) -> dict[str, object]:
    account_configuration = {
        "schema": configuration["schema"],
        "digest": configuration["digest"],
        "body": configuration,
    }
    body: dict[str, object] = {
        "schema": "AQN-PAPER-EXECUTABLE-PRESET/1",
        "preset_id": preset_id,
        "preset_version": preset_version,
        "parent": parent,
        "account_id": account_id,
        "strategy_version": configuration["strategy_version"],
        "account_configuration": account_configuration,
    }
    body["preset_digest"] = "sha256:" + hashlib.sha256(_canonical(body)).hexdigest()
    return body


def _profile_context(profile: Path, lease: ProfileLease):
    application = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(application)
    account = workbench.execute(
        "initialize_account", {"command_key": "preset-init", "initial_cash": "125000.00"}
    )
    workbench.execute(
        "configure_account",
        {"command_key": "preset-config", "configuration": _configuration_request()},
    )
    configuration = inspect_account_configuration(profile)["configuration"]
    return application, str(account["account_id"]), configuration


def _schema_objects(path: Path) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(path)) as db:
        return [
            tuple(row)
            for row in db.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]


def test_typed_preset_copy_edit_events_and_cold_reopen_preserve_existing_schema(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        application, account_id, configuration = _profile_context(profile, lease)
        try:
            store = StrategyWorkspaceStore(profile, profile_lease=lease)
            store._ensure()
            ResearchArchives(profile, lease)._ensure()
            schema_before = _schema_objects(store.path)

            first_record = _preset_record(
                preset_id="preset-a", preset_version=1, parent=None,
                account_id=account_id, configuration=configuration,
            )
            first = store.save_executable_preset(
                command_key="preset-save-v1", title="趋势策略", preset=first_record,
                expected_account_id=account_id,
            )
            replay = store.save_executable_preset(
                command_key="preset-save-v1", title="趋势策略", preset=first_record,
                expected_account_id=account_id,
            )
            assert replay["idempotent"] is True
            assert replay["preset_digest"] == first["preset_digest"]

            edited_configuration = dict(configuration)
            edited_configuration["exclude_symbols"] = ["000001.SZ"]
            edited_configuration["digest"] = _body_digest(edited_configuration)
            assert _parse_body(_canonical(edited_configuration)) == edited_configuration
            parent = {
                "preset_id": "preset-a",
                "preset_version": 1,
                "preset_digest": first["preset_digest"],
            }
            second_record = _preset_record(
                preset_id="preset-a", preset_version=2, parent=parent,
                account_id=account_id, configuration=edited_configuration,
            )
            second = store.save_executable_preset(
                command_key="preset-save-v2", title="趋势策略修订", preset=second_record,
                expected_account_id=account_id,
                changes={"exclude_symbols": ["000001.SZ"]},
            )

            # A typed-looking JSON string stored in the ordinary DRAFT lane
            # remains text and never appears in the executable-preset archive.
            store.save_strategy(
                command_key="text-draft",
                title="自然语言草稿",
                content=_canonical({"record_type": "PAPER_EXECUTABLE_PRESET", "body": second_record}).decode(),
                base_version=0,
            )
            assert len(store.list_executable_presets(expected_account_id=account_id)) == 2
            assert store.get_executable_preset(
                preset_id="preset-a", expected_account_id=account_id,
            )["preset_version"] == 2
            assert store.get_executable_preset(
                preset_id="preset-a", expected_account_id=account_id,
                preset_version=1,
            )["preset_digest"] == first["preset_digest"]
            assert store.get_executable_preset(
                expected_account_id=account_id,
                preset_digest=first["preset_digest"],
            )["preset_version"] == 1

            qualification_digest = "sha256:" + "c" * 64
            qualification_report = {
                "schema": "AQN-PAPER-PRESET-QUALIFICATION/1",
                "state": "ADMISSIBLE",
                "account_id": account_id,
                "preset_id": "preset-a",
                "preset_version": 2,
                "preset_digest": second["preset_digest"],
                "evidence_digest": qualification_digest,
                "reason_codes": [],
                "dependencies": [],
                "broker_capability": False,
                "live_capability": False,
            }
            qualification_event = {
                "event_type": "QUALIFICATION_RECORDED",
                "preset_id": "preset-a",
                "preset_version": 2,
                "preset_digest": second["preset_digest"],
                "account_id": account_id,
                "details": {
                    "owner_id": "PaperRuntimeQualification",
                    "report_digest": qualification_digest,
                    "reason_codes": [],
                    "report": qualification_report,
                },
            }
            qualification = store.append_preset_event(
                command_key="preset-qualification-success",
                expected_account_id=account_id,
                event=qualification_event,
            )
            assert qualification["event"]["details"]["reason_codes"] == []
            for failure_type in ("PRESET_NOT_READY", "PRESET_REVOKED"):
                with pytest.raises(StrategyWorkspaceError, match="EXECUTABLE_PRESET_EVENT_INVALID"):
                    store.append_preset_event(
                        command_key=f"preset-empty-reasons-{failure_type.lower()}",
                        expected_account_id=account_id,
                        event={
                            **qualification_event,
                            "event_type": failure_type,
                            "details": {
                                "owner_id": "PaperRuntimeQualification",
                                "report_digest": qualification_digest,
                                "reason_codes": [],
                            },
                        },
                    )

            receipt = {
                "schema_id": "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1",
                "task_key": "task-test-1",
                "scheduled_for": "2026-10-16T10:00:00+08:00",
                "schedule_id": "intraday-open",
                "manifest_version": 1,
                "manifest_digest": "sha256:" + "a" * 64,
                "activation_generation": 1,
                "preset_ref": {"preset_id": "preset-a", "version": 2},
                "preset_digest": second["preset_digest"],
                "configuration_digest": "sha256:" + "b" * 64,
                "qualification_report_digest": qualification_digest,
                "request_digest": "sha256:" + "d" * 64,
            }
            receipt_id = "sha256:" + hashlib.sha256(_canonical(receipt)).hexdigest()
            activation_event = {
                "event_type": "ACTIVATION_RECEIPT",
                "preset_id": "preset-a",
                "preset_version": 2,
                "preset_digest": second["preset_digest"],
                "account_id": account_id,
                "details": {
                    "owner_id": "PaperApplication/PaperScheduler",
                    "receipt_id": receipt_id,
                    "effective_task_key": "task-test-1",
                    "qualification_report_digest": qualification_digest,
                    "activation_generation": 1,
                    "recorded_at": "2026-10-16T10:00:00+08:00",
                },
            }
            summary_event = store.append_preset_event(
                command_key="preset-activation-receipt-1",
                expected_account_id=account_id,
                event=activation_event,
            )
            full_activation_event = {
                **activation_event,
                "details": {**activation_event["details"], "receipt": receipt},
            }
            event = store.append_preset_event(
                command_key="preset-activation-receipt-1",
                expected_account_id=account_id,
                event=full_activation_event,
            )
            event_replay = store.append_preset_event(
                command_key="preset-activation-receipt-1",
                expected_account_id=account_id,
                event=full_activation_event,
            )
            assert "receipt" not in summary_event["event"]["details"]
            assert event["event"]["details"]["receipt"] == receipt
            assert event_replay["idempotent"] is True
            assert event_replay["event"]["event_digest"] == event["event"]["event_digest"]
            saved_events = store.list_preset_events(
                preset_id="preset-a", expected_account_id=account_id,
            )
            assert [item["event"]["event_type"] for item in saved_events] == [
                "PRESET_CREATED", "PRESET_EDITED", "QUALIFICATION_RECORDED",
                "ACTIVATION_RECEIPT", "ACTIVATION_RECEIPT",
            ]
            assert saved_events[-1]["event"]["details"]["receipt"] == receipt
            mismatched_receipt = {**receipt, "preset_digest": "sha256:" + "f" * 64}
            mismatched_receipt_id = "sha256:" + hashlib.sha256(
                _canonical(mismatched_receipt)
            ).hexdigest()
            with pytest.raises(StrategyWorkspaceError, match="EXECUTABLE_PRESET_EVENT_INVALID"):
                store.append_preset_event(
                    command_key="preset-activation-receipt-wrong-preset",
                    expected_account_id=account_id,
                    event={
                        **activation_event,
                        "details": {
                            **activation_event["details"],
                            "receipt_id": mismatched_receipt_id,
                            "receipt": mismatched_receipt,
                        },
                    },
                )
            with pytest.raises(StrategyWorkspaceError, match="PRESET_EVENT_COMMAND_REUSE_MISMATCH"):
                store.append_preset_event(
                    command_key="preset-activation-receipt-1",
                    expected_account_id=account_id,
                    event={**full_activation_event, "details": {
                        **full_activation_event["details"],
                        "recorded_at": "2026-10-16T10:01:00+08:00",
                    }},
                )
            with pytest.raises(StrategyWorkspaceError, match="EXECUTABLE_PRESET_EVENT_INVALID"):
                store.append_preset_event(
                    command_key="preset-event-capability-field",
                    expected_account_id=account_id,
                    event={**activation_event, "details": {
                        **activation_event["details"], "capability": "opaque-value",
                    }},
                )
            with pytest.raises(StrategyWorkspaceError, match="EXECUTABLE_PRESET_EVENT_INVALID"):
                store.append_preset_event(
                    command_key="preset-event-duplicate-create",
                    expected_account_id=account_id,
                    event={**activation_event, "event_type": "PRESET_CREATED",
                           "details": {"changes": {}, "parent": None}},
                )

            assert _schema_objects(store.path) == schema_before
            with closing(sqlite3.connect(f"{store.path.resolve().as_uri()}?mode=ro", uri=True)) as db:
                db.execute("PRAGMA query_only=ON")
                backup_result = verify_profile_backup_connection(db, profile_root=profile)
            assert backup_result["result"] == "PASS"
            assert backup_result["facts"]["row_chain_result"] == "PASS"

            cold_copy = tmp_path / "cold-copy" / store.FILE_NAME
            cold_copy.parent.mkdir()
            with closing(sqlite3.connect(f"{store.path.resolve().as_uri()}?mode=ro", uri=True)) as source:
                with closing(sqlite3.connect(cold_copy)) as target:
                    source.backup(target)
            with closing(sqlite3.connect(f"{cold_copy.resolve().as_uri()}?mode=ro", uri=True)) as cold_db:
                cold_db.execute("PRAGMA query_only=ON")
                cold_result = verify_profile_backup_connection(cold_db, profile_root=profile)
            assert cold_result["result"] == "PASS"
            assert cold_result["facts"]["row_chain_result"] == "PASS"

            # New store instance exercises a cold reopen of the same profile DB.
            cold_store = StrategyWorkspaceStore(profile, profile_lease=lease)
            assert cold_store.get_executable_preset(
                preset_id="preset-a", expected_account_id=account_id,
            )["preset_digest"] == second["preset_digest"]
            assert len(cold_store.list_preset_events(
                preset_id="preset-a", expected_account_id=account_id,
            )) == 5
        finally:
            application.close()


def test_profile_backup_rejects_typed_parent_drift_after_row_hash_is_recomputed(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        application, account_id, configuration = _profile_context(profile, lease)
        try:
            store = StrategyWorkspaceStore(profile, profile_lease=lease)
            ResearchArchives(profile, lease)._ensure()
            first_record = _preset_record(
                preset_id="preset-b", preset_version=1, parent=None,
                account_id=account_id, configuration=configuration,
            )
            first = store.save_executable_preset(
                command_key="preset-b-v1", title="策略 B", preset=first_record,
                expected_account_id=account_id,
            )
            edited_configuration = dict(configuration)
            edited_configuration["exclude_symbols"] = ["000001.SZ"]
            edited_configuration["digest"] = _body_digest(edited_configuration)
            second_record = _preset_record(
                preset_id="preset-b", preset_version=2,
                parent={
                    "preset_id": "preset-b", "preset_version": 1,
                    "preset_digest": first["preset_digest"],
                },
                account_id=account_id, configuration=edited_configuration,
            )
            store.save_executable_preset(
                command_key="preset-b-v2", title="策略 B 修订", preset=second_record,
                expected_account_id=account_id,
                changes={"exclude_symbols": ["000001.SZ"]},
            )

            with closing(sqlite3.connect(store.path)) as db:
                row = db.execute(
                    "SELECT version_id,content FROM strategy_versions "
                    "WHERE strategy_id=? AND version_no=1",
                    ("EXECUTABLE-PRESET:preset-b",),
                ).fetchone()
                envelope = json.loads(row[1])
                envelope["body"]["parent"]["preset_digest"] = "sha256:" + "0" * 64
                content = _canonical(envelope).decode("utf-8")
                db.execute(
                    "UPDATE strategy_versions SET content=?,content_hash=? WHERE version_id=?",
                    (content, hashlib.sha256(json.dumps(
                        content, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                    ).encode("utf-8")).hexdigest(), row[0]),
                )
                db.commit()

            with closing(sqlite3.connect(f"{store.path.resolve().as_uri()}?mode=ro", uri=True)) as db:
                db.execute("PRAGMA query_only=ON")
                with pytest.raises(ValueError, match="PROFILE_BACKUP_STRATEGY_PRESET_INVALID"):
                    verify_profile_backup_connection(db, profile_root=profile)
        finally:
            application.close()
