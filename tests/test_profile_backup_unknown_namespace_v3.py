from copy import deepcopy

import pytest

from aq_next.persistence import profile_backup


def _unknown_namespace_record():
    quick = {
        "validator_id": "SQLite.quick_check/2",
        "result": "PASS",
        "detail_code": None,
        "facts": {
            "rows_observed": 1,
            "bounded_read_complete": True,
            "single_ok_row": True,
        },
    }
    return {
        "validator_id": "ProfileBackup.sqlite_owner_dispatch/3",
        "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED",
        "facts": {
            "sqlite_quick_check": quick,
            "owner_validation": None,
            "peer_namespace_validation": None,
            "peer_owner_results": [],
            "database_scope_result": "UNVERIFIED",
            "database_scope_detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED",
        },
    }


def test_v3_exact_unobserved_namespace_unknown_record_is_accepted():
    record = _unknown_namespace_record()
    assert profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")


@pytest.mark.parametrize(
    "mutation",
    [
        "top_pass",
        "top_fail",
        "top_detail_missing",
        "top_detail_foreign",
        "scope_pass",
        "scope_fail",
        "scope_detail_missing",
        "scope_detail_foreign",
        "owner_present",
        "peer_present",
        "namespace_malformed",
        "quick_pass_malformed",
    ],
)
def test_v3_unobserved_namespace_rejects_every_noncanonical_shape(mutation):
    record = deepcopy(_unknown_namespace_record())
    facts = record["facts"]
    if mutation == "top_pass":
        record["result"] = "PASS"
        record["detail_code"] = None
    elif mutation == "top_fail":
        record["result"] = "FAIL"
    elif mutation == "top_detail_missing":
        record["detail_code"] = None
    elif mutation == "top_detail_foreign":
        record["detail_code"] = "FOREIGN_UNKNOWN"
    elif mutation == "scope_pass":
        facts["database_scope_result"] = "PASS"
    elif mutation == "scope_fail":
        facts["database_scope_result"] = "FAIL"
    elif mutation == "scope_detail_missing":
        facts["database_scope_detail_code"] = None
    elif mutation == "scope_detail_foreign":
        facts["database_scope_detail_code"] = "FOREIGN_UNKNOWN"
    elif mutation == "owner_present":
        facts["owner_validation"] = {"result": "UNVERIFIED"}
    elif mutation == "peer_present":
        facts["peer_owner_results"] = [{"owner_id": "RiskPolicyStore", "validation": {}}]
    elif mutation == "namespace_malformed":
        facts["peer_namespace_validation"] = {"validator_id": "FOREIGN", "result": "PASS"}
    else:
        facts["sqlite_quick_check"]["facts"]["single_ok_row"] = False

    assert not profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")

