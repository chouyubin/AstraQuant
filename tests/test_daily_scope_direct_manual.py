"""Controlled D031 direct-manual routing and exact receipt replay."""

import pytest

from aq_next.persistence.ledger import LedgerError, canonical
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_coordinator_manual_preview import manual_env
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_manual_application import _current_context


def test_daily_app_direct_manual_requires_root_qualification_before_runtime(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    _draft, context = _current_context(host)
    before = canonical(app._runtime._ledger.snapshot())
    calls = []

    def forbidden_submit(**_kwargs):
        calls.append("submit")
        raise AssertionError("missing Root qualification reached Runtime submission")

    monkeypatch.setattr(app._runtime, "submit_manual_order", forbidden_submit)
    with pytest.raises(LedgerError, match="PAPER_RUNTIME_QUALIFICATION_REQUIRED"):
        app.submit_manual_order(
            command_key="controlled-daily-direct-without-root-qualification",
            instrument_id=context.scope.symbols[0],
            side="BUY",
            quantity=100,
            limit_price="10.00",
        )

    assert calls == []
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert host.owner._published is None
    assert host.resources.snapshot_resolver.__self__._qualification_source_rights_issued == {}


def test_bare_runtime_direct_receipt_replay_ignores_changed_server_scope_and_clock(
    manual_env,
):
    _profile, _lease, ledger, coordinator, policy = manual_env
    runtime = object.__new__(ApplicationRuntime)
    runtime._ledger = ledger
    runtime._coordinator = coordinator
    runtime._session_store = None
    runtime._confirmed_commands = {}

    request = {
        "command_key": "controlled-daily-direct-runtime-replay",
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "10.00",
    }
    accepted = runtime.submit_manual_order(
        **request,
        policy_id=policy.policy_id,
        calendar_id="calendar@manual-preview/1",
    )
    before = canonical(ledger.snapshot())
    ledger.clock.value = "2026-09-16T10:00:00+08:00"

    reopened = object.__new__(ApplicationRuntime)
    reopened._ledger = ledger
    reopened._coordinator = coordinator
    reopened._session_store = None
    reopened._confirmed_commands = {}
    assert reopened.replay_manual_order(**request) == accepted

    replay = reopened.submit_manual_order(
        **request,
        policy_id="changed-server-policy",
        calendar_id="changed-server-calendar",
    )
    assert replay == accepted
    assert canonical(ledger.snapshot()) == before

    with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_REPLAY_CONFLICT"):
        reopened.submit_manual_order(
            **{**request, "quantity": 200},
            policy_id="changed-server-policy",
            calendar_id="changed-server-calendar",
        )
    assert canonical(ledger.snapshot()) == before
