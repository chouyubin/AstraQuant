from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import threading

import pytest

import aq_next.providers.budgeted as budgeted
from aq_next.providers.budgeted import BudgetGrant, BudgetKind, BudgetStore, ConsumptionPolicy
from test_config6_budget_namespace import _config6_owner_fixture


def test_generation_owner_is_lease_custodied_and_observation_is_exactly_issued(
    tmp_path, isolated_profile_lease_factory,
):
    lease, path, owner, _subject, _namespace, observation, _candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    assert BudgetStore.acquire_config6_owner(path, profile_lease=lease) is owner
    assert not path.exists()
    assert observation.owner_id == "MODEL_GRANT"
    assert observation.observation_generation == 1
    assert owner._config6_generation == observation.observation_generation
    assert observation.source_state_digest == owner._config6_state_digest

    copied = replace(observation)
    with pytest.raises(budgeted.BudgetedProviderError) as caught:
        with owner.pin_config6_generation(copied):
            pytest.fail("a copied observation acquired the owner pin")
    assert caught.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"


def test_generation_pin_never_opens_sqlite(tmp_path, isolated_profile_lease_factory, monkeypatch):
    lease, _path, owner, _subject, _namespace, observation, _candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )

    def forbidden_sqlite_open(*_args, **_kwargs):
        raise AssertionError("generation pin opened SQLite")

    monkeypatch.setattr(budgeted.sqlite3, "connect", forbidden_sqlite_open)
    with owner.pin_config6_generation(observation):
        assert lease.lifecycle_generation == 1
        assert owner._config6_local.pin_depth == 1
    assert owner._config6_local.pin_depth == 0


def test_cross_thread_store_mutation_waits_for_pin_and_invalidates_its_observation(
    tmp_path, isolated_profile_lease_factory,
):
    _lease, path, owner, _subject, _namespace, observation, _candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory, existing_schema3=True,
    )
    attempted = threading.Event()
    finished = threading.Event()
    failures: list[BaseException] = []

    def mutate():
        attempted.set()
        try:
            owner.register_grant(BudgetGrant(
                "controlled-foreign-grant", 1, "controlled-foreign-account", BudgetKind.MODEL,
                "CONTROLLED_MODEL_UNITS", Decimal("2"), Decimal("1"), 2, 16, 4096,
                ConsumptionPolicy.LIMITED,
            ))
        except BaseException as exc:
            failures.append(exc)
        finally:
            finished.set()

    worker = threading.Thread(target=mutate, name="config6-budget-mutation")
    with owner.pin_config6_generation(observation):
        worker.start()
        assert attempted.wait(2)
        assert not finished.wait(0.1), "mutation bypassed the pinned BudgetStore owner gate"
    worker.join(10)
    assert not worker.is_alive()
    assert not failures
    assert finished.is_set()
    assert path.exists()
    with pytest.raises(budgeted.BudgetedProviderError) as caught:
        with owner.pin_config6_generation(observation):
            pytest.fail("a pre-mutation observation remained current")
    assert caught.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"
