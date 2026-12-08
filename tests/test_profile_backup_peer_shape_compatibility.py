"""Strict cold-dispatch compatibility for the original RiskPolicy /1 result."""

from copy import deepcopy

import pytest

from aq_next.persistence import profile_backup as backup


def _owner_validation():
    return {
        "validator_id": "RiskLockStore.backup/2",
        "result": "PASS",
        "detail_code": None,
        "facts": {
            "schema": {
                "validator_id": "SQLiteOwnerSchema/1",
                "schema_id": "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
                "result": "PASS",
                "detail_code": None,
                "facts": {},
            },
            "row_facts": {"result": "PASS", "detail_code": None, "facts": {}},
            "database_scope_result": "UNVERIFIED",
            "database_scope_detail_code": "PROFILE_BACKUP_RISK_DATABASE_SCOPE_UNVERIFIED",
        },
    }


def _dispatch_record(risk_policy_validation):
    peers = []
    for owner_id, validator_id, _module in backup._RISK_PEER_SPECS:
        validation = (
            risk_policy_validation
            if owner_id == "RiskPolicyStore"
            else {
                "validator_id": validator_id,
                "result": "PASS",
                "detail_code": None,
                "facts": {},
            }
        )
        peers.append({"owner_id": owner_id, "validation": validation})
    return {
        "validator_id": backup._SQLITE_OWNER_DISPATCH_V2,
        "result": "PASS",
        "detail_code": None,
        "facts": {
            "sqlite_quick_check": {
                "validator_id": backup._SQLITE_QUICK_CHECK_V2,
                "result": "PASS",
                "detail_code": None,
                "facts": {
                    "rows_observed": 1,
                    "bounded_read_complete": True,
                    "single_ok_row": True,
                },
            },
            "owner_validation": _owner_validation(),
            "peer_owner_results": peers,
        },
    }


def _raw_risk_policy_result():
    return {
        "validator_id": "RiskPolicyStore.read+recent_audit/1",
        "result": "PASS",
        "facts": {"account_count": 0, "audit_count": 0},
    }


def test_original_three_key_risk_policy_pass_is_accepted_without_rewriting_it():
    raw = _raw_risk_policy_result()
    assert backup._v2_risk_policy_peer_three_key_shape("RiskPolicyStore", raw)
    record = _dispatch_record(raw)
    assert backup._v2_dispatch_record_shape(record, "paper-risk.sqlite3")
    assert record["facts"]["peer_owner_results"][0]["validation"] == raw
    assert "detail_code" not in record["facts"]["peer_owner_results"][0]["validation"]


def test_existing_four_key_peer_shape_remains_accepted():
    raw = {
        **_raw_risk_policy_result(),
        "detail_code": None,
    }
    assert backup._v2_dispatch_record_shape(_dispatch_record(raw), "paper-risk.sqlite3")


@pytest.mark.parametrize(
    "mutation",
    [
        "wrong_owner",
        "wrong_validator",
        "unverified_status",
        "fail_status",
        "extra_validation_key",
        "missing_account_count",
        "extra_fact_key",
        "account_count_bool",
        "audit_count_bool",
        "account_count_negative",
        "audit_count_negative",
        "account_count_float",
        "audit_count_string",
        "audit_count_null",
    ],
)
def test_three_key_exception_rejects_every_unlisted_shape(mutation):
    owner_id = "RiskPolicyStore"
    raw = deepcopy(_raw_risk_policy_result())
    if mutation == "wrong_owner":
        owner_id = "RiskEventStream"
    elif mutation == "wrong_validator":
        raw["validator_id"] = "RiskEventStream._view+_cache_head/1"
    elif mutation == "unverified_status":
        raw["result"] = "UNVERIFIED"
    elif mutation == "fail_status":
        raw["result"] = "FAIL"
    elif mutation == "extra_validation_key":
        raw["unexpected"] = "value"
    elif mutation == "missing_account_count":
        del raw["facts"]["account_count"]
    elif mutation == "extra_fact_key":
        raw["facts"]["unexpected"] = 0
    elif mutation == "account_count_bool":
        raw["facts"]["account_count"] = True
    elif mutation == "audit_count_bool":
        raw["facts"]["audit_count"] = False
    elif mutation == "account_count_negative":
        raw["facts"]["account_count"] = -1
    elif mutation == "audit_count_negative":
        raw["facts"]["audit_count"] = -1
    elif mutation == "account_count_float":
        raw["facts"]["account_count"] = 0.0
    elif mutation == "audit_count_string":
        raw["facts"]["audit_count"] = "0"
    elif mutation == "audit_count_null":
        raw["facts"]["audit_count"] = None

    assert not backup._v2_risk_policy_peer_three_key_shape(owner_id, raw)
    record = _dispatch_record(_raw_risk_policy_result())
    peer = record["facts"]["peer_owner_results"][0]
    peer["owner_id"] = owner_id
    peer["validation"] = raw
    assert not backup._v2_dispatch_record_shape(record, "paper-risk.sqlite3")
