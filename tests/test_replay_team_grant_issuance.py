"""Controlled resource seam: real child usage store, no inference or assembly run."""
from copy import deepcopy
from datetime import datetime
import hashlib
import sqlite3

import pytest

import aq_next.paper_runtime_resources as resources
from aq_next.backtest_replay import ReplayBacktestClock
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore
from test_backtest_runner import synthetic_calendar
from test_replay_parent_model_binding import context
from test_team_role_router import _route


@pytest.fixture
def replay(context, monkeypatch):
    _, source, _, source_lease, request, _ = context
    run_id = "bt-20261001T000000Z-1234abcd"
    child = source / "backtest" / run_id
    child.mkdir(parents=True)
    account = "controlled-replay-grant-child"
    config = dict(
        deepcopy(request), schema="AQN-PAPER-ACCOUNT-CONFIG/4", account_id=account,
        model_account_id=account, model_grant_version=1,
        model_grant_id="paper-model-grant-" + hashlib.sha256(account.encode()).hexdigest()[:24],
    )
    for role in config["team_role_routes"]:
        role["primary"] = {**_route(), **role["primary"]}
    # Assembly correctness is covered by the original Runner integration.
    # This seam explicitly supplies its successful result, never product evidence.
    monkeypatch.setattr(resources, "_verify_assembled_config4", lambda p, c: None)
    states = []

    def stop_before_clients(profile, configuration, **kwargs):
        states.append(resources._read_only_config4_model_grant(
            profile, configuration, profile_lease=kwargs["profile_lease"],
        ))
        raise resources.PaperRuntimeResourceError("CONTROLLED_STOP_BEFORE_CLIENTS")

    monkeypatch.setattr(resources, "_config4_model_resources", stop_before_clients)
    with ProfileLease.acquire(child) as lease:
        args = dict(
            profile=child, configuration=config, profile_lease=lease,
            model_source_profile=source, model_source_lease=source_lease,
            replay_clock=ReplayBacktestClock(
                datetime.fromisoformat("2026-09-01T09:30:00+08:00"), synthetic_calendar(),
            ), backtest_id=run_id,
        )
        yield args, states


def _invoke(args):
    with pytest.raises(resources.PaperRuntimeResourceError, match="CONTROLLED_STOP_BEFORE_CLIENTS"):
        resources.build_replay_team_model_resources(**args)


def _policy_count(path):
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        return connection.execute("SELECT COUNT(*) FROM budget_policy_events").fetchone()[0]


def test_child_grant_issued_once_and_revocation_never_reactivated(replay):
    args, states = replay
    child, parent = args["profile"], args["model_source_profile"]
    path = child / "model-budget.sqlite3"
    _invoke(args)
    assert states == ["ACTIVE"]
    assert not (parent / "model-budget.sqlite3").exists()
    count = _policy_count(path)
    _invoke(args)
    assert states[-1] == "ACTIVE"
    assert _policy_count(path) == count
    store = BudgetStore.acquire_config6_owner(path, profile_lease=args["profile_lease"])
    store.revoke_grant(args["configuration"]["model_grant_id"])
    _invoke(args)
    assert states[-1] == "PAPER_MODEL_GRANT_REVOKED"
    assert _policy_count(path) == count


def test_wrong_child_run_identity_cannot_initialize_store(replay):
    args, states = replay
    args["backtest_id"] = "bt-20261001T000000Z-87654321"
    with pytest.raises((resources.PaperRuntimeResourceError, FileNotFoundError)):
        resources.build_replay_team_model_resources(**args)
    assert not (args["profile"] / "model-budget.sqlite3").exists()
    assert states == []


def test_rejected_assembly_cannot_initialize_store(replay, monkeypatch):
    args, states = replay

    def reject(*args):
        raise resources.PaperRuntimeResourceError("PAPER_CONFIG4_RECOVERY_BINDING_INVALID")

    monkeypatch.setattr(resources, "_verify_assembled_config4", reject)
    with pytest.raises(resources.PaperRuntimeResourceError, match="PAPER_CONFIG4_RECOVERY_BINDING_INVALID"):
        resources.build_replay_team_model_resources(**args)
    assert not (args["profile"] / "model-budget.sqlite3").exists()
    assert states == []
