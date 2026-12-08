"""Controlled CONFIG/7 daily records through the original preset Workspace.

No source, model, clock, grant or READY state is supplied: these groups only
exercise the original ``PaperPresetService`` archive paths and cold reads.
"""
from __future__ import annotations

from copy import deepcopy
import json

import pytest

import aq_next.paper_account_config as account_config
from aq_next.paper_account_config import SCHEMA_V6, SCHEMA_V7, inspect_account_configuration
from aq_next.paper_presets import PaperPresetError
from aq_next.strategy_workspace import StrategyWorkspaceError, StrategyWorkspaceStore

from test_daily_preset_owner import _base_body, daily_preset_host


def _create_daily_pair(host):
    first = host.service.create({
        "command_key": "daily-workspace-root-v1",
        "title": "Daily workspace root",
        "changes": {"risk_envelope": {"max_position_lots": 3}},
    })
    second = host.service.create({
        "command_key": "daily-workspace-child-v2",
        "title": "Daily workspace child",
        "parent_preset_digest": first["preset_digest"],
        "changes": {"risk_envelope": {"minimum_listing_calendar_months": 6}},
    })
    return first, second


def _reseal(record: dict) -> None:
    unsigned = {
        field: record[field]
        for field in account_config._EXECUTABLE_PRESET_DIGEST_FIELDS
    }
    record["preset_digest"] = account_config.executable_preset_digest(unsigned)


def test_config7_service_create_list_snapshot_and_child_revision(daily_preset_host):
    host = daily_preset_host
    account_id = host.application.spec.account_id
    base = _base_body(host)
    assert base["schema"] == SCHEMA_V7

    first, second = _create_daily_pair(host)

    assert first["preset_version"] == 1
    assert first["parent"] is None
    assert first["configuration_schema"] == SCHEMA_V7
    assert second["preset_version"] == 2
    assert second["preset_id"] == first["preset_id"]
    assert second["parent"] == {
        "preset_id": first["preset_id"],
        "preset_version": 1,
        "preset_digest": first["preset_digest"],
    }
    assert second["configuration_schema"] == SCHEMA_V7
    assert second["typed_configuration"]["minimum_listing_calendar_months"] == 6

    listed = host.workspace.list_executable_presets(expected_account_id=account_id)
    assert [item["preset_digest"] for item in listed] == [
        first["preset_digest"], second["preset_digest"],
    ]
    stored_child = host.workspace.get_executable_preset(
        preset_id=second["preset_id"],
        expected_account_id=account_id,
        preset_version=2,
        preset_digest=second["preset_digest"],
    )
    assert stored_child["preset"]["account_configuration"]["schema"] == SCHEMA_V7
    assert stored_child["preset"]["account_configuration"]["body"]["schema"] == SCHEMA_V7

    events = host.workspace.list_preset_events(
        preset_id=second["preset_id"], expected_account_id=account_id,
    )
    assert [item["event"]["event_type"] for item in events] == [
        "PRESET_CREATED", "PRESET_EDITED",
    ]

    snapshot = host.service.snapshot()
    assert [
        item["preset_digest"] for item in snapshot["executable_presets"]
    ] == [first["preset_digest"], second["preset_digest"]]
    assert snapshot["qualification"]["state"] == "NOT_READY"
    assert snapshot["qualification"]["broker_capability"] is False
    assert snapshot["qualification"]["live_capability"] is False
    assert snapshot["blockers"]
    assert host.application.status()["status"] != "READY"
    assert host.owner._published is None
    assert _base_body(host) == base


def test_config7_cold_workspace_preserves_exact_records_derivation_and_events(
    daily_preset_host,
):
    host = daily_preset_host
    account_id = host.application.spec.account_id
    first, second = _create_daily_pair(host)

    base_before = _base_body(host)
    account_before = inspect_account_configuration(host.profile)
    ledger_before = host.application._runtime._ledger.snapshot()
    owner_before = (host.owner._published, host.owner._generation, host.owner._revoked)

    live_records = host.workspace.list_executable_presets(
        expected_account_id=account_id,
    )
    live_events = host.workspace.list_preset_events(
        preset_id=second["preset_id"], expected_account_id=account_id,
    )
    live_derivation = host.service._get_record(
        second["preset_digest"], include_derivation_context=True,
    )["_preset_derivation_context"]

    cold_workspace = StrategyWorkspaceStore(host.profile, profile_lease=host.lease)
    cold_records = cold_workspace.list_executable_presets(
        expected_account_id=account_id,
    )
    assert cold_records == live_records
    assert cold_workspace.get_executable_preset(
        preset_id=first["preset_id"],
        expected_account_id=account_id,
        preset_version=1,
        preset_digest=first["preset_digest"],
    ) == next(item for item in cold_records if item["preset_version"] == 1)
    assert cold_workspace.get_executable_preset(
        preset_id=second["preset_id"],
        expected_account_id=account_id,
        preset_version=2,
        preset_digest=second["preset_digest"],
    ) == next(item for item in cold_records if item["preset_version"] == 2)

    cold_events = cold_workspace.list_preset_events(
        preset_id=second["preset_id"], expected_account_id=account_id,
    )
    assert cold_events == live_events
    assert [item["event"]["event_digest"] for item in cold_events] == [
        item["event"]["event_digest"] for item in live_events
    ]

    cold_service = type(host.service)(
        application=host.application, workspace=cold_workspace,
    )
    cold_derivation = cold_service._get_record(
        second["preset_digest"], include_derivation_context=True,
    )["_preset_derivation_context"]
    assert cold_derivation == live_derivation
    assert cold_derivation["schema"] == "AQN-PAPER-PRESET-DERIVATION-CONTEXT/1"
    assert cold_derivation["base_configuration"] == base_before
    assert [
        item["preset"]["preset_digest"] for item in cold_derivation["lineage"]
    ] == [first["preset_digest"], second["preset_digest"]]
    assert [
        item["changes"] for item in cold_derivation["lineage"]
    ] == [
        {"risk_envelope": {"max_position_lots": 3}},
        {"risk_envelope": {"minimum_listing_calendar_months": 6}},
    ]

    assert _base_body(host) == base_before
    assert inspect_account_configuration(host.profile) == account_before
    assert host.application._runtime._ledger.snapshot() == ledger_before
    assert (
        host.owner._published, host.owner._generation, host.owner._revoked,
    ) == owner_before
    assert host.application.spec.account_id == account_id


def test_config7_archive_refuses_bad_digest_schema_account_and_parent(
    daily_preset_host,
):
    host = daily_preset_host
    account_id = host.application.spec.account_id
    first, second = _create_daily_pair(host)
    before = host.workspace.list_executable_presets(expected_account_id=account_id)
    root = host.workspace.get_executable_preset(
        preset_id=first["preset_id"],
        expected_account_id=account_id,
        preset_version=1,
        preset_digest=first["preset_digest"],
    )["preset"]

    malformed_digest = deepcopy(root)
    malformed_digest["account_configuration"]["digest"] = "0" * 64
    _reseal(malformed_digest)
    with pytest.raises(StrategyWorkspaceError) as digest_error:
        host.workspace.save_executable_preset(
            command_key="daily-workspace-bad-config-digest",
            title="Bad configuration digest",
            preset=malformed_digest,
            expected_account_id=account_id,
        )
    assert digest_error.value.code == "EXECUTABLE_PRESET_INVALID"

    mixed_schema = deepcopy(root)
    mixed_schema["account_configuration"]["schema"] = SCHEMA_V6
    _reseal(mixed_schema)
    with pytest.raises(StrategyWorkspaceError) as schema_error:
        host.workspace.save_executable_preset(
            command_key="daily-workspace-mixed-config-schema",
            title="Mixed configuration schema",
            preset=mixed_schema,
            expected_account_id=account_id,
        )
    assert schema_error.value.code == "EXECUTABLE_PRESET_INVALID"

    foreign_account = deepcopy(root)
    foreign_account["account_id"] = "FOREIGN-ACCOUNT"
    _reseal(foreign_account)
    with pytest.raises(StrategyWorkspaceError) as account_error:
        host.workspace.save_executable_preset(
            command_key="daily-workspace-foreign-account",
            title="Foreign account preset",
            preset=foreign_account,
            expected_account_id=account_id,
        )
    assert account_error.value.code == "EXECUTABLE_PRESET_ACCOUNT_MISMATCH"

    child = host.workspace.get_executable_preset(
        preset_id=second["preset_id"],
        expected_account_id=account_id,
        preset_version=2,
        preset_digest=second["preset_digest"],
    )["preset"]
    bad_parent = deepcopy(child)
    bad_parent["preset_version"] = 3
    bad_parent["parent"]["preset_digest"] = "sha256:" + "0" * 64
    _reseal(bad_parent)
    with pytest.raises(StrategyWorkspaceError) as parent_error:
        host.workspace.save_executable_preset(
            command_key="daily-workspace-bad-parent",
            title="Bad parent preset",
            preset=bad_parent,
            expected_account_id=account_id,
        )
    assert parent_error.value.code == "EXECUTABLE_PRESET_PARENT_INVALID"

    missing_parent = "sha256:" + "f" * 64
    with pytest.raises(PaperPresetError) as missing_parent_error:
        host.service.create({
            "command_key": "daily-workspace-missing-parent",
            "title": "Missing parent preset",
            "parent_preset_digest": missing_parent,
            "changes": {"risk_envelope": {"max_position_lots": 3}},
        })
    assert missing_parent_error.value.code == "PAPER_PRESET_NOT_FOUND"

    after = host.workspace.list_executable_presets(expected_account_id=account_id)
    assert [item["preset_digest"] for item in after] == [
        item["preset_digest"] for item in before
    ]
    assert json.loads(json.dumps(after)) == json.loads(json.dumps(before))
