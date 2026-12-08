from __future__ import annotations

import builtins
import copy
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from aq_next.paper_account import initialize_account, inspect_initialized_account
from aq_next.paper_account_config import (
    CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
    PaperAccountConfigError,
    build_config6_prospective_candidate,
    validate_config6_candidate_admission,
    validate_config6_derivation_choices,
    validate_config6_prospective_candidate,
)
from aq_next.paper_profile import profile_binding
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore
from aq_next.research import team_capacity


ROLE_IDS = (
    "market_analyst",
    "fundamental_analyst",
    "news_announcement_analyst",
    "counter_reviewer",
    "synthesizer",
)


def _choices(**overrides):
    value = {
        "model_name": "mimo-v2.6-pro",
        "max_cash_fraction": "0.20",
        "max_position_lots": 2,
        "research_interval_minutes": 15,
        "market_observation_interval_seconds": 60,
        "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
    }
    value.update(overrides)
    return value


def _route(model: str = "mimo-v2.6-pro") -> dict:
    return {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "a" * 64,
        "endpoint_identity": "https://api.xiaomimimo.com/v1",
        "protocol": "openai-chat-completions",
        "deployment": "user-configured",
        "credential_ref": "test-owned-credential-reference",
        "requested_model_id": model,
        "request_options": {},
        "capacity": {
            "context_tokens": 1_048_576,
            "output_tokens": 16,
            "max_input_bytes": 4096,
            "max_response_bytes": 8192,
            "capacity_basis": {
                "kind": "TRUSTED_CATALOG",
                "source_ref": "controlled-fixture-limit-source",
                "observed_at": "2026-10-11T05:34:02+08:00",
            },
            "token_count_method": {
                "method_id": "PRECHECK_COUNTER_UNAVAILABLE",
                "source_ref": "preflight-token-counter-not-published",
            },
        },
        "timeout_seconds": 30.0,
        "concurrency_limit": 1,
    }


def _source_config(model: str = "mimo-v2.6-pro") -> dict:
    return {
        "team_role_routes": [
            {"role_id": role_id, "primary": _route(model), "fallbacks": []}
            for role_id in ROLE_IDS
        ],
    }


def _planned_grant(account_id: str = "paper-account-0123456789", *, model: str = "mimo-v2.6-pro") -> dict:
    return {
        "grant_id": "paper-model-grant-config6",
        "grant_version": 1,
        "account_id": account_id,
        "max_output_tokens": 16,
        "max_input_bytes": 4096,
        "source_config": _source_config(model),
    }


def _candidate(
    *, account_id: str = "paper-account-0123456789",
    profile_generation: int | None = None,
    choices: dict | None = None,
    model: str = "mimo-v2.6-pro",
    route_generation: int | None = 4,
) -> dict:
    return build_config6_prospective_candidate(
        account_id=account_id,
        initial_cash="100000.00",
        profile_binding="b" * 64,
        profile_lease_generation=profile_generation,
        choices=_choices() if choices is None else choices,
        model_route_generation=route_generation,
        server_defaults={
            "universe_mode": "ALL_MARKET",
            "strategy_version": "five-role@2",
        },
        planned_model_grant=_planned_grant(account_id, model=model),
        source_projection={"MODEL_ROUTE": {"route_source": "saved-public-settings"}},
    )


def _persisted_profile_snapshot(profile: Path) -> tuple[dict[str, str], str]:
    files = {}
    for name in ("paper.sqlite3", "paper-account-config.json", "paper-account-assembly.json"):
        path = profile / name
        files[name] = (
            hashlib.sha256(path.read_bytes()).hexdigest()
            if path.is_file() else "ABSENT"
        )
    return files, json.dumps(inspect_initialized_account(profile), sort_keys=True, separators=(",", ":"))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("model_name", ""),
        ("max_cash_fraction", "0"),
        ("max_cash_fraction", "1.01"),
        ("max_cash_fraction", "1e-1"),
        ("max_cash_fraction", 0.2),
        ("max_position_lots", True),
        ("max_position_lots", 0),
        ("max_position_lots", 1_000_001),
        ("research_interval_minutes", False),
        ("research_interval_minutes", 4),
        ("research_interval_minutes", 121),
        ("market_observation_interval_seconds", True),
        ("market_observation_interval_seconds", 29),
        ("market_observation_interval_seconds", 301),
        ("closeout_choice", "SIMULATED"),
    ],
)
def test_config6_choices_reject_wrong_types_bounds_and_enums(field, value):
    choices = _choices()
    choices[field] = value
    with pytest.raises(PaperAccountConfigError) as rejected:
        validate_config6_derivation_choices(choices)
    assert rejected.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


def test_config6_choices_are_exactly_six_required_fields():
    missing = _choices()
    del missing["closeout_choice"]
    unknown = {**_choices(), "clock_binding_id": "PAPER-DEFAULT-CLOCK"}
    for value in (missing, unknown, None, []):
        with pytest.raises(PaperAccountConfigError) as rejected:
            validate_config6_derivation_choices(value)
        assert rejected.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"
    assert validate_config6_derivation_choices(_choices()) == _choices()


def test_prospective_candidate_digest_is_canonical_and_detects_changes_and_tampering():
    left = _candidate()
    right = _candidate(
        choices={
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
            "market_observation_interval_seconds": 60,
            "research_interval_minutes": 15,
            "max_position_lots": 2,
            "max_cash_fraction": "0.20",
            "model_name": "mimo-v2.6-pro",
        },
    )
    assert left == right
    assert validate_config6_prospective_candidate(left) == left
    changed = _candidate(choices=_choices(max_position_lots=3))
    assert changed["prospective_candidate_digest"] != left["prospective_candidate_digest"]
    tampered = copy.deepcopy(left)
    tampered["choices"]["max_position_lots"] = 3
    with pytest.raises(PaperAccountConfigError) as rejected:
        validate_config6_prospective_candidate(tampered)
    assert rejected.value.code == "ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_DIGEST_INVALID"


def test_missing_route_generation_is_preserved_as_unknown_not_zero():
    result = _candidate(route_generation=None)
    assert result["model_route_generation"] is None
    assert result["profile_lease_generation"] is None
    assert validate_config6_prospective_candidate(result)["model_route_generation"] is None


def test_prospective_candidate_enforces_total_canonical_size_bound():
    large = "x" * 1_100_000
    with pytest.raises(PaperAccountConfigError) as rejected:
        build_config6_prospective_candidate(
            account_id="paper-account-0123456789",
            initial_cash="100000.00",
            profile_binding="b" * 64,
            profile_lease_generation=None,
            choices=_choices(),
            model_route_generation=None,
            server_defaults={},
            planned_model_grant={"projection": large},
            source_projection={"projection": large},
        )
    assert rejected.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"


def test_candidate_admission_dto_requires_exact_shape_and_real_generations():
    candidate_digest = _candidate()["prospective_candidate_digest"]
    not_ready = {
        "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
        "owner": "MODEL_GRANT",
        "state": "NOT_READY",
        "prospective_candidate_digest": candidate_digest,
        "owner_generation": None,
        "revocation_generation": None,
        "code": "PAPER_MODEL_GRANT_NOT_READY",
        "source_projection": None,
    }
    assert validate_config6_candidate_admission(
        not_ready, expected_candidate_digest=candidate_digest,
    ) == not_ready
    admissible = {
        **not_ready,
        "state": "ADMISSIBLE",
        "owner_generation": 3,
        "revocation_generation": 2,
        "code": None,
        "source_projection": {},
    }
    assert validate_config6_candidate_admission(admissible)["state"] == "ADMISSIBLE"
    invalid_values = []
    invalid_values.append({**admissible, "owner_generation": True})
    invalid_values.append({**admissible, "revocation_generation": None})
    invalid_values.append({**not_ready, "code": None})
    invalid_values.append({**not_ready, "owner": "UNKNOWN_OWNER"})
    invalid_values.append({**not_ready, "prospective_candidate_digest": "0" * 64})
    invalid_values.append({**not_ready, "extra": True})
    for value in invalid_values:
        with pytest.raises(PaperAccountConfigError) as rejected:
            validate_config6_candidate_admission(
                value, expected_candidate_digest=candidate_digest,
            )
        assert rejected.value.code == "ACCOUNT_CONFIG_CANDIDATE_ADMISSION_INVALID"


def test_capacity_admission_is_read_only_and_does_not_construct_runtime_owner(monkeypatch):
    candidate = _candidate()

    def forbidden(*args, **kwargs):
        raise AssertionError("prospective admission must not construct TeamCapacityOwner")

    monkeypatch.setattr(team_capacity.TeamCapacityOwner, "__init__", forbidden)
    monkeypatch.setattr(team_capacity, "_AUDITED_CAPACITY_SOURCES", {})
    monkeypatch.setattr(builtins, "open", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    result = team_capacity.admit_candidate(candidate)
    assert result["state"] == "NOT_READY"
    assert result["code"] == "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED"
    assert result["owner_generation"] is None
    assert result["revocation_generation"] is None
    assert result["prospective_candidate_digest"] == candidate["prospective_candidate_digest"]


def _initialized_budget_fixture(tmp_path: Path, lease_factory, *, model: str = "mimo-v2.6-pro"):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = lease_factory(profile)
    initialized = initialize_account(
        profile, lease, command_key="stage7-initialize",
        initial_cash="100000.00", precommit_guard=lease.assert_owner,
    )
    budget_path = profile / "model-budget.sqlite3"
    store = BudgetStore(budget_path, profile_lease=lease)
    candidate = build_config6_prospective_candidate(
        account_id=initialized["account_id"],
        initial_cash=initialized["initial_cash"],
        profile_binding=profile_binding(profile),
        profile_lease_generation=None,
        choices=_choices(),
        model_route_generation=11,
        server_defaults={"universe_mode": "ALL_MARKET", "strategy_version": "five-role@2"},
        planned_model_grant=_planned_grant(initialized["account_id"], model=model),
        source_projection={"MODEL_ROUTE": {"route_source": "saved-public-settings"}},
    )
    return profile, lease, initialized, budget_path, store, candidate


def _usage_policy_exists(store: BudgetStore, *, candidate: dict) -> None:
    planned = candidate["planned_model_grant"]
    store.ensure_model_usage_grant(
        planned["grant_id"], planned["grant_version"], planned["account_id"],
        source_config=planned["source_config"],
        max_output_tokens=planned["max_output_tokens"],
        max_input_bytes=planned["max_input_bytes"],
    )


def test_budget_admission_for_unissued_grant_is_read_only_and_does_not_touch_account_ledger(
    tmp_path, isolated_profile_lease_factory,
):
    profile, _lease, _initialized, budget_path, store, candidate = _initialized_budget_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    before_files, before_account = _persisted_profile_snapshot(profile)
    before_budget = hashlib.sha256(budget_path.read_bytes()).hexdigest()
    result = store.can_issue_for_candidate(candidate)
    after_files, after_account = _persisted_profile_snapshot(profile)
    after_budget = hashlib.sha256(budget_path.read_bytes()).hexdigest()
    assert result["state"] == "NOT_READY"
    assert result["code"] == "PAPER_MODEL_GRANT_NOT_READY"
    assert result["owner_generation"] is None and result["revocation_generation"] is None
    assert before_files == after_files
    assert before_account == after_account
    assert before_budget == after_budget


def test_budget_exact_source_orphan_retry_stays_not_ready_without_persisted_candidate_binding(
    tmp_path, isolated_profile_lease_factory,
):
    profile, _lease, _initialized, budget_path, store, candidate = _initialized_budget_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    _usage_policy_exists(store, candidate=candidate)
    before_files, before_account = _persisted_profile_snapshot(profile)
    before_budget = hashlib.sha256(budget_path.read_bytes()).hexdigest()
    result = store.can_issue_for_candidate(candidate)
    after_files, after_account = _persisted_profile_snapshot(profile)
    after_budget = hashlib.sha256(budget_path.read_bytes()).hexdigest()
    assert result["state"] == "NOT_READY"
    assert result["code"] == "PAPER_MODEL_GRANT_CANDIDATE_BINDING_UNAVAILABLE"
    assert before_files == after_files
    assert before_account == after_account
    assert before_budget == after_budget


def test_budget_different_orphan_source_and_revoked_grant_are_not_admitted(
    tmp_path, isolated_profile_lease_factory,
):
    profile, _lease, initialized, budget_path, store, original = _initialized_budget_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    _usage_policy_exists(store, candidate=original)
    different_source = build_config6_prospective_candidate(
        account_id=initialized["account_id"],
        initial_cash=original["initial_cash"],
        profile_binding=original["profile_binding"],
        profile_lease_generation=original["profile_lease_generation"],
        choices=original["choices"],
        model_route_generation=original["model_route_generation"],
        server_defaults=original["server_defaults"],
        planned_model_grant=_planned_grant(initialized["account_id"], model="mimo-v2.6-flash"),
        source_projection=original["source_projection"],
    )
    before_files, before_account = _persisted_profile_snapshot(profile)
    before_budget = hashlib.sha256(budget_path.read_bytes()).hexdigest()
    conflict = store.can_issue_for_candidate(different_source)
    after_files, after_account = _persisted_profile_snapshot(profile)
    after_budget = hashlib.sha256(budget_path.read_bytes()).hexdigest()
    assert conflict["state"] == "NOT_READY"
    assert conflict["code"] == "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT"
    assert before_files == after_files
    assert before_account == after_account
    assert before_budget == after_budget

    planned = original["planned_model_grant"]
    store.revoke_grant(planned["grant_id"])
    revoked = store.can_issue_for_candidate(original)
    assert revoked["state"] == "NOT_READY"
    assert revoked["code"] == "PAPER_MODEL_GRANT_NOT_READY"

