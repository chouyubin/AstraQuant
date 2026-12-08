from __future__ import annotations

from contextlib import closing, nullcontext
from decimal import getcontext
import hashlib
import json
from pathlib import Path
import sqlite3
from threading import RLock
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

import aq_next.execution.coordinator as coordinator_module
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_application import PaperApplication, _replacement_terms
from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.runtime import ApplicationRuntimeError
from aq_next.workbench import ManualOrderPreviewRequiredError, Workbench
from test_paper_simulation_deadline import _event, _make, _manual, _persistent_runtime
from test_workbench_http import serving

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


def test_auto_buy_persists_quote_once_waits_for_knowledge_and_survives_restart(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    calls = []

    def resolve(instrument_id, target_date, side):
        calls.append((instrument_id, target_date, side))
        return "10.01"

    coordinator._price_resolver = resolve
    monkeypatch.setattr(PaperCoordinator, "_MANUAL_QUOTE_WAIT_SECONDS", 0)
    clock.set("2026-09-22T10:00:00+08:00", "2026-09-22T10:00:02+08:00")
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        with pytest.raises(ApplicationRuntimeError, match="PAPER_QUOTE_NOT_YET_KNOWN"):
            runtime.submit_manual_order(
                command_key="auto-buy",
                instrument_id="CN.SH.600519",
                side="BUY",
                quantity=100,
                limit_price=None,
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
            )
        assert ledger.snapshot()["orders"] == {}
        assert len(calls) == 1

        # A quote-only jobs record is non-financial and restart-safe.  Once
        # lower covers its original post-response upper, the same quote is
        # used to build and commit the exact order plan.
        reopened_ledger = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened_ledger,
            PaperCoordinator(
                reopened_ledger, profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease, price_resolver=resolve
            ),
            clock,
            lease,
            recover=True,
        )
        clock.set("2026-09-22T10:00:02+08:00", "2026-09-22T10:00:03+08:00")
        receipt = recovered.submit_manual_order(
            command_key="auto-buy",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="  ",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        order = reopened_ledger.snapshot()["orders"][receipt["order_id"]]
        assert order["terms"]["limit_price"] == "10.07"
        assert order["terms"]["decision_at"] == "2026-09-22T10:00:02+08:00"
        assert order["terms"]["knowledge_cutoff"] == "2026-09-22T10:00:02+08:00"
        assert len(calls) == 1

        assert recovered.submit_manual_order(
            command_key="auto-buy",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        ) == receipt
        assert len(calls) == 1
        with pytest.raises(
            ApplicationRuntimeError,
            match="MANUAL_ORDER_REPLAY_CONFLICT|INTENT_IDEMPOTENCY_CONFLICT",
        ):
            recovered.submit_manual_order(
                command_key="auto-buy",
                instrument_id="CN.SH.600519",
                side="BUY",
                quantity=200,
                limit_price=None,
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
            )
        assert len(calls) == 1

    with closing(sqlite3.connect(profile / "jobs.sqlite3")) as db:
        raw_quote = db.execute(
            "SELECT plan FROM jobs WHERE key=?",
            ("manual-price-" + hashlib.sha256(b"auto-buy").hexdigest(),),
        ).fetchone()[0]
        raw_plan = db.execute(
            "SELECT plan FROM jobs WHERE key=?",
            ("manual-" + hashlib.sha256(b"auto-buy").hexdigest(),),
        ).fetchone()[0]
    quote_basis = json.loads(raw_quote)
    order_plan = json.loads(raw_plan)
    assert quote_basis["available_at"] == "2026-09-22T10:00:02+08:00"
    assert order_plan["pricing_basis"] == quote_basis


def test_auto_durable_accept_lost_handle_recovers_exact_receipt_without_requote(tmp_path):
    profile = tmp_path / "lost-manual-handle"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    calls = []
    coordinator._price_resolver = lambda *_args: calls.append(True) or "10.01"
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)

        def lose_handle(**_kwargs):
            raise RuntimeError("CONTROLLED_MANUAL_HANDLE_LOSS")

        runtime._session_store.record_control = lose_handle
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_RESULT_UNKNOWN"):
            runtime.submit_manual_order(
                command_key="lost-auto",
                instrument_id="CN.SH.600519",
                side="BUY",
                quantity=100,
                limit_price=None,
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
            )
        before = ledger.snapshot()
        assert len(before["orders"]) == 1

        reopened_ledger = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened_ledger,
            PaperCoordinator(
                reopened_ledger,
                profile / "jobs.sqlite3", profile_lease=reopened_ledger.profile_lease,
                price_resolver=lambda *_args: pytest.fail("must not requote"),
            ),
            clock,
            lease,
            recover=True,
        )
        assert recovered.submit_manual_order(
            command_key="lost-auto",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )["state"] == "ACCEPTED"
        assert reopened_ledger.snapshot() == before
        assert calls == [True]


def test_preexisting_explicit_manual_shape_uses_same_strict_lost_handle_recovery(tmp_path):
    profile = tmp_path / "lost-explicit-handle"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        runtime._session_store.record_control = lambda **_kwargs: (_ for _ in ()).throw(
            RuntimeError("CONTROLLED_EXPLICIT_HANDLE_LOSS")
        )
        kwargs = dict(
            command_key="lost-explicit",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="10.00",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_RESULT_UNKNOWN"):
            runtime.submit_manual_order(**kwargs)
        before = ledger.snapshot()
        reopened = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened,
            PaperCoordinator(reopened, profile / "jobs.sqlite3", profile_lease=reopened.profile_lease),
            clock,
            lease,
            recover=True,
        )
        assert recovered.submit_manual_order(**kwargs)["state"] == "ACCEPTED"
        assert reopened.snapshot() == before


def test_saved_auto_full_plan_revalidates_before_first_ledger_accept(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    calls = []
    coordinator._price_resolver = lambda *_args: calls.append(True) or "10.01"
    original_accept = ledger.accept
    ledger.accept = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        RuntimeError("CONTROLLED_BEFORE_LEDGER_ACCEPT")
    )
    kwargs = dict(
        command_key="saved-auto-plan",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price=None,
        target_date="2026-09-22",
        policy_id="paper-deadline@1",
        calendar_id="calendar@1",
    )
    with pytest.raises(RuntimeError, match="CONTROLLED_BEFORE_LEDGER_ACCEPT"):
        coordinator.submit_manual_order(**kwargs)
    ledger.accept = original_accept
    assert ledger.snapshot()["orders"] == {}
    ledger.clock = lambda: ClockReading(
        clock.lower, clock.upper, "DIFFERENT_CONTROLLED_CLOCK"
    )
    reopened = PaperCoordinator(
        ledger,
        tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease,
        price_resolver=lambda *_args: pytest.fail("must not requote"),
    )
    with pytest.raises(
        LedgerError, match="PAPER_QUOTE_CLOCK_CHANGED|PAPER_QUOTE_BINDING_INVALID"
    ):
        reopened.submit_manual_order(**kwargs)
    assert ledger.snapshot()["orders"] == {}
    assert calls == [True]


def test_auto_exact_replay_after_later_anchored_pause_returns_historical_receipt(tmp_path):
    profile = tmp_path / "anchored-replay"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    calls = []
    coordinator._price_resolver = lambda *_args: calls.append(True) or "10.01"
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        kwargs = dict(
            command_key="anchored-auto",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        receipt = runtime.submit_manual_order(**kwargs)
        clock.set("2026-09-22T10:06:00+08:00")
        runtime.pause("pause-after-auto")
        before = ledger.snapshot()
        assert runtime.submit_manual_order(**kwargs) == receipt
        assert ledger.snapshot() == before
        assert calls == [True]
        reopened = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened,
            PaperCoordinator(
                reopened,
                profile / "jobs.sqlite3", profile_lease=reopened.profile_lease,
                price_resolver=lambda *_args: pytest.fail("replay must not requote"),
            ),
            clock,
            lease,
            recover=True,
        )
        assert recovered.submit_manual_order(**kwargs) == receipt
        assert reopened.snapshot() == before


def test_auto_exact_replay_next_day_uses_durable_request_date(tmp_path):
    profile = tmp_path / "next-day-replay"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    calls = []
    coordinator._price_resolver = lambda *_args: calls.append(True) or "10.01"
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        kwargs = dict(
            command_key="next-day-auto",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        receipt = runtime.submit_manual_order(**kwargs)
        before = ledger.snapshot()
        clock.set("2026-09-23T10:00:00+08:00")

        assert runtime.submit_manual_order(**kwargs) == receipt
        assert ledger.snapshot() == before
        assert calls == [True]
        reopened = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened,
            PaperCoordinator(
                reopened,
                profile / "jobs.sqlite3", profile_lease=reopened.profile_lease,
                price_resolver=lambda *_args: pytest.fail("replay must not requote"),
            ),
            clock,
            lease,
            recover=True,
        )
        assert recovered.submit_manual_order(**kwargs) == receipt
        assert reopened.snapshot() == before


def test_recovery_does_not_turn_unsubmitted_full_plan_into_first_accept(tmp_path):
    profile = tmp_path / "unsubmitted-plan"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    coordinator._price_resolver = lambda *_args: "10.01"
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        original_accept = ledger.accept
        ledger.accept = lambda *_args, **_kwargs: (_ for _ in ()).throw(
            RuntimeError("CONTROLLED_NO_FIRST_ACCEPT")
        )
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_REJECTED"):
            runtime.submit_manual_order(
                command_key="planned-only",
                instrument_id="CN.SH.600519",
                side="BUY",
                quantity=100,
                limit_price=None,
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
            )
        ledger.accept = original_accept
        assert ledger.snapshot()["orders"] == {}
        reopened = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        recovered = _persistent_runtime(
            profile,
            reopened,
            PaperCoordinator(
                reopened,
                profile / "jobs.sqlite3", profile_lease=reopened.profile_lease,
                price_resolver=lambda *_args: pytest.fail("recovery must not requote"),
            ),
            clock,
            lease,
            recover=True,
        )
        assert reopened.snapshot()["orders"] == {}
        clock.set("2026-09-23T10:00:00+08:00")
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_REJECTED"):
            recovered.submit_manual_order(
                command_key="planned-only",
                instrument_id="CN.SH.600519",
                side="BUY",
                quantity=100,
                limit_price=None,
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
            )
        assert reopened.snapshot()["orders"] == {}


def test_manual_receipt_recovery_rejects_unexplained_predecessor(tmp_path):
    profile = tmp_path / "unexplained-manual"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    coordinator._price_resolver = lambda *_args: "10.01"
    with _lease_support.at(profile) as lease:
        _persistent_runtime(profile, ledger, coordinator, clock, lease)
        ledger.control("unanchored-resume", ledger.snapshot()["version"], "resume")
        coordinator.submit_manual_order(
            command_key="unanchored-auto",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            target_date="2026-09-22",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        reopened = PaperLedgerStore(
            ledger.path, profile_lease=_lease_support.for_path(ledger.path),
            policies={policy.policy_id: policy},
            calendars=ledger.calendars,
            clock=clock,
        )
        with pytest.raises(
            ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED"
        ):
            _persistent_runtime(
                profile,
                reopened,
                PaperCoordinator(
                    reopened, profile / "jobs.sqlite3", profile_lease=reopened.profile_lease, price_resolver=lambda *_: "99.00"
                ),
                clock,
                lease,
                recover=True,
            )


def test_auto_price_bounded_wait_matures_same_quote_without_refetch(tmp_path, monkeypatch):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    calls = []

    def resolve(*_args):
        calls.append(True)
        clock.set("2026-09-22T10:00:00+08:00", "2026-09-22T10:00:02+08:00")
        return "10.01"

    def advance(_seconds):
        clock.set("2026-09-22T10:00:02+08:00", "2026-09-22T10:00:03+08:00")

    coordinator._price_resolver = resolve
    monkeypatch.setattr(coordinator_module.monotonic_time, "sleep", advance)
    receipt = coordinator.submit_manual_order(
        command_key="bounded-wait-buy",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price=None,
        target_date="2026-09-22",
        policy_id="paper-deadline@1",
        calendar_id="calendar@1",
    )
    terms = ledger.snapshot()["orders"][receipt["order_id"]]["terms"]
    assert calls == [True]
    assert terms["limit_price"] == "10.07"
    assert terms["decision_at"] == "2026-09-22T10:00:02+08:00"


def test_auto_price_uses_private_decimal_precision_and_discards_provider_change(tmp_path):
    _policy, ledger, coordinator, _clock = _make(tmp_path)
    original_precision = getcontext().prec

    def mutating_resolver(*_args):
        getcontext().prec = 3
        return "10.01"

    coordinator._price_resolver = mutating_resolver
    receipt = coordinator.submit_manual_order(
        command_key="precision-buy",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price=None,
        target_date="2026-09-22",
        policy_id="paper-deadline@1",
        calendar_id="calendar@1",
    )
    assert getcontext().prec == original_precision
    assert ledger.snapshot()["orders"][receipt["order_id"]]["terms"]["limit_price"] == "10.07"


def test_auto_sell_uses_downward_protective_rounding(tmp_path):
    _policy, ledger, coordinator, clock = _make(tmp_path)
    bought = _manual(coordinator, key="buy-before-auto-sell")
    buy_order = ledger.snapshot()["orders"][bought["order_id"]]
    clock.set("2026-09-22T10:01:00+08:00")
    coordinator.confirm("fill-before-auto-sell", bought["order_id"], _event(buy_order))

    clock.set("2026-09-23T10:00:00+08:00")
    coordinator._price_resolver = lambda *_args: "10.01"
    sold = coordinator.submit_manual_order(
        command_key="auto-sell",
        instrument_id="CN.SH.600519",
        side="SELL",
        quantity=100,
        limit_price=None,
        target_date="2026-09-23",
        policy_id="paper-deadline@1",
        calendar_id="calendar@1",
    )
    assert ledger.snapshot()["orders"][sold["order_id"]]["terms"]["limit_price"] == "9.95"


@pytest.mark.parametrize(
    ("resolver", "error"),
    [
        (None, "PAPER_QUOTE_NOT_READY"),
        (lambda *_args: None, "PAPER_QUOTE_INVALID"),
        (lambda *_args: "NaN", "PAPER_QUOTE_INVALID"),
        (lambda *_args: "0.00", "PAPER_QUOTE_INVALID"),
        (lambda *_args: (_ for _ in ()).throw(RuntimeError("offline")), "PAPER_QUOTE_NOT_READY"),
    ],
)
def test_auto_price_rejects_missing_or_bad_observed_quote(tmp_path, resolver, error):
    _policy, ledger, coordinator, _clock = _make(tmp_path)
    coordinator._price_resolver = resolver
    with pytest.raises(LedgerError, match=error):
        coordinator.submit_manual_order(
            command_key="bad-auto",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            target_date="2026-09-22",
            policy_id="paper-deadline@1",
            calendar_id="calendar@1",
        )
    assert ledger.snapshot()["orders"] == {}


def test_explicit_invalid_price_never_falls_back_to_resolver(tmp_path):
    _policy, ledger, coordinator, _clock = _make(tmp_path)
    calls = []
    coordinator._price_resolver = lambda *_args: calls.append(True) or "10.00"
    for key, price in (("zero", "0"), ("nan", "NaN")):
        with pytest.raises(LedgerError, match="INVALID_PRICE|PRICE_OUTSIDE_BOUND_RULE_DOMAIN"):
            coordinator.submit_manual_order(
                command_key=key,
                instrument_id="CN.SH.600519",
                side="BUY",
                quantity=100,
                limit_price=price,
                target_date="2026-09-22",
                policy_id="paper-deadline@1",
                calendar_id="calendar@1",
            )
    assert calls == []
    assert ledger.snapshot()["orders"] == {}


def test_auto_quote_response_crossing_market_close_is_rejected(tmp_path):
    _policy, ledger, coordinator, clock = _make(
        tmp_path, at="2026-09-22T14:59:59+08:00"
    )

    def crossing_resolver(*_args):
        clock.set("2026-09-22T15:00:00+08:00")
        return "10.00"

    coordinator._price_resolver = crossing_resolver
    with pytest.raises(LedgerError, match="INTRADAY_SESSION_CLOSED"):
        coordinator.submit_manual_order(
            command_key="cross-close",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price=None,
            target_date="2026-09-22",
            policy_id="paper-deadline@1",
            calendar_id="calendar@1",
        )
    assert ledger.snapshot()["orders"] == {}


@pytest.mark.parametrize(
    ("acquired", "retry_at", "error"),
    [
        (
            ("2026-09-22T10:00:00+08:00", "2026-09-22T10:00:02+08:00"),
            "2026-09-22T10:05:02+08:00",
            "PAPER_QUOTE_STALE",
        ),
        (
            ("2026-09-22T11:29:00+08:00", "2026-09-22T11:29:02+08:00"),
            "2026-09-22T13:00:00+08:00",
            "PAPER_QUOTE_SESSION_CHANGED",
        ),
    ],
)
def test_auto_quote_retry_cannot_refresh_ttl_or_cross_session(
    tmp_path, monkeypatch, acquired, retry_at, error
):
    _policy, ledger, coordinator, clock = _make(tmp_path, at=acquired[0])
    calls = []
    coordinator._price_resolver = lambda *_args: calls.append(True) or "10.00"
    monkeypatch.setattr(PaperCoordinator, "_MANUAL_QUOTE_WAIT_SECONDS", 0)
    clock.set(*acquired)
    kwargs = dict(
        command_key="old-auto-quote",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price=None,
        target_date="2026-09-22",
        policy_id="paper-deadline@1",
        calendar_id="calendar@1",
    )
    with pytest.raises(LedgerError, match="PAPER_QUOTE_NOT_YET_KNOWN"):
        coordinator.submit_manual_order(**kwargs)

    clock.set(retry_at)
    reopened = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease,
        price_resolver=lambda *_args: calls.append(True) or "99.00",
    )
    with pytest.raises(LedgerError, match=error):
        reopened.submit_manual_order(**kwargs)
    assert calls == [True]
    assert ledger.snapshot()["orders"] == {}


def test_preexisting_explicit_job_replays_with_byte_stable_request_and_plan(tmp_path):
    _policy, _ledger, coordinator, _clock = _make(tmp_path)
    request = {
        "command_key": "old-explicit",
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "10.00",
        "target_date": "2026-09-22",
        "policy_id": "paper-deadline@1",
        "calendar_id": "calendar@1",
    }
    old_plan = coordinator._manual_plan(
        instrument_id=request["instrument_id"],
        side=request["side"],
        quantity=request["quantity"],
        limit_price=request["limit_price"],
        target_date=request["target_date"],
        policy_id=request["policy_id"],
        calendar_id=request["calendar_id"],
    )
    job_key = "manual-" + hashlib.sha256(b"old-explicit").hexdigest()
    coordinator._saved_plan(job_key, request, lambda: old_plan)
    with closing(sqlite3.connect(coordinator.jobs_path)) as db:
        before = db.execute(
            "SELECT input,plan FROM jobs WHERE key=?", (job_key,)
        ).fetchone()
    receipt = coordinator.submit_manual_order(**request)
    with closing(sqlite3.connect(coordinator.jobs_path)) as db:
        after = db.execute(
            "SELECT input,plan FROM jobs WHERE key=?", (job_key,)
        ).fetchone()
    assert before == after == (canonical(request), canonical(old_plan))
    assert receipt["state"] == "ACCEPTED"


def test_replace_omitted_price_keeps_original_terms_and_same_key_replays(tmp_path):
    profile = tmp_path / "replace-profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        original = runtime.submit_manual_order(
            command_key="replace-source",
            instrument_id="CN.SH.600519",
            side="BUY",
            quantity=100,
            limit_price="10.00",
            policy_id=policy.policy_id,
            calendar_id="calendar@1",
        )
        original_terms = dict(
            ledger.snapshot()["orders"][original["order_id"]]["terms"]
        )
        application = object.__new__(PaperApplication)
        application._lock = RLock()
        application._closed = False
        # This low-level terms test deliberately uses an unissued fixture; C3's
        # issued-application admission gate is covered by factory-backed races.
        # The write path still resolves admission through the Runtime's Session,
        # so the fixture carries the Session's own Lease and profile root.
        application._profile_dir = runtime._profile_dir
        application._profile_lease = runtime._session_store._profile_lease
        application.intervention_scope = lambda _action, _payload: nullcontext()
        application.status = lambda: {"status": "READY"}
        application._runtime = runtime

        first = application.replace_order(
            command_key="keep-price",
            order_id=original["order_id"],
            quantity=100,
        )
        second = application.replace_order(
            command_key="keep-price",
            order_id=original["order_id"],
            quantity=100,
            limit_price="   ",
        )
        replacement = ledger.snapshot()["orders"][first["order_id"]]["terms"]
        assert second == first
        assert replacement["limit_price"] == original_terms["limit_price"]
        assert replacement["expires_at"] == original_terms["expires_at"]
        assert replacement["decision_at"] == original_terms["decision_at"]
        with pytest.raises(ApplicationRuntimeError, match="ORDER_REPLAY_CONFLICT"):
            application.replace_order(
                command_key="keep-price",
                order_id=original["order_id"],
                quantity=100,
                limit_price="10.01",
            )


def test_replacement_terms_optional_price_does_not_refresh_any_window():
    existing = {
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "target_date": "2026-09-22",
        "decision_at": "2026-09-22T10:00:00+08:00",
        "knowledge_cutoff": "2026-09-22T10:00:00+08:00",
        "policy_id": "policy@1",
        "calendar_id": "calendar@1",
        "strategy_id": "MANUAL_PAPER_ORDER@1",
        "limit_price": "10.00",
        "expires_at": "2026-09-22T10:05:00+08:00",
        "timing_policy_id": "INTRADAY_QUALIFIED_MARKET_EVENT@1",
        "market_session_start": "2026-09-22T09:30:00+08:00",
        "market_session_end": "2026-09-22T11:30:00+08:00",
        "event_allocation_policy_id": "DECLARED_EVENT_CAPACITY_ALLOCATION@2",
    }
    omitted = _replacement_terms(existing, quantity=50)
    blank = _replacement_terms(existing, quantity=50, limit_price=" \t")
    explicit = _replacement_terms(existing, quantity=50, limit_price="10.02")
    assert omitted == blank
    assert omitted.limit_price == "10.00"
    assert omitted.expires_at == existing["expires_at"]
    assert explicit.limit_price == "10.02"
    assert explicit.expires_at == existing["expires_at"]


def test_auto_quote_pending_http_is_exact_422_and_writes_no_order(tmp_path, monkeypatch):
    profile = tmp_path / "http-profile"
    profile.mkdir()
    policy, ledger, coordinator, clock = _make(profile)
    coordinator._price_resolver = lambda *_args: "10.00"
    clock.set("2026-09-22T10:00:00+08:00", "2026-09-22T10:00:02+08:00")
    monkeypatch.setattr(PaperCoordinator, "_MANUAL_QUOTE_WAIT_SECONDS", 0)
    with _lease_support.at(profile) as lease:
        runtime = _persistent_runtime(profile, ledger, coordinator, clock, lease)
        bench = Workbench(profile, runtime=runtime, profile_lease=lease)

        def execute(action, payload):
            assert action == "manual_order"
            return runtime.submit_manual_order(
                command_key=payload["command_key"],
                instrument_id=payload["instrument_id"],
                side=payload["side"],
                quantity=payload["quantity"],
                limit_price=payload.get("limit_price"),
                policy_id=policy.policy_id,
                calendar_id="calendar@1",
            )

        bench.execute = execute
        with serving(bench) as (request, _root, _token):
            with pytest.raises(HTTPError) as caught:
                request(
                    "manual_order",
                    {
                        "command_key": "http-auto",
                        "instrument_id": "CN.SH.600519",
                        "side": "BUY",
                        "quantity": 100,
                    },
                )
            assert caught.value.code == 422
            assert json.loads(caught.value.read()) == {
                "error": "MANUAL_ORDER_REJECTED: PAPER_QUOTE_NOT_YET_KNOWN"
            }
        assert ledger.snapshot()["orders"] == {}


def test_workbench_preview_and_application_normalize_omitted_null_and_blank_price():
    class FakeApplication:
        graph_runner = None

        def __init__(self):
            self.calls = []
            self.preview_calls = []
            self.confirm_calls = []
            self.submit_calls = []

        def submit_manual_order(self, **kwargs):
            self.submit_calls.append(kwargs)
            return kwargs

        def preview_manual_order(self, *, request):
            self.preview_calls.append(dict(request))
            return {
                "status": "PREVIEW_READY",
                "confirmable": True,
                "preview_id": "preview-" + request["command_key"],
                "preview_digest": "a" * 64,
                "account_id": request["account_id"],
                "ledger_version": request["expected_ledger_version"],
            }

        def confirm_manual_order_preview(self, *, request):
            self.confirm_calls.append(dict(request))
            return {"status": "ACCEPTED", "operation_receipt": {"order_id": "O-1"}}

        def replace_order(self, **kwargs):
            self.calls.append(kwargs)
            return kwargs

    fake = FakeApplication()
    bench = object.__new__(Workbench)
    bench.application = fake
    bench.validation_session = None
    bench._runtime_status = lambda: {}
    base = {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": "manual",
        "operation": "SUBMIT",
        "account_id": "paper-optional-price",
        "expected_ledger_version": 0,
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "phase_id": "CONTINUOUS",
    }
    previews = {}
    for suffix, optional_price in (
        ("missing", "MISSING"),
        ("null", None),
        ("blank", "  \t"),
        ("explicit", "10.01"),
    ):
        payload = {**base, "command_key": f"manual-{suffix}"}
        if optional_price != "MISSING":
            payload["limit_price"] = optional_price
        previews[suffix] = bench.execute("manual_order_preview", payload)
        assert previews[suffix]["status"] == "PREVIEW_READY"
        assert previews[suffix]["confirmable"] is True
    assert [item.get("limit_price") for item in fake.preview_calls] == [
        None, None, None, "10.01"
    ]
    assert all("limit_price" in item for item in fake.preview_calls)

    preview = previews["blank"]
    confirmation = {
        "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
        "command_key": "manual-blank",
        "preview_id": preview["preview_id"],
        "preview_digest": preview["preview_digest"],
        "expected_account_id": preview["account_id"],
        "expected_ledger_version": preview["ledger_version"],
    }
    assert bench.execute("manual_order_preview_confirm", confirmation)["status"] == "ACCEPTED"
    assert fake.confirm_calls == [confirmation]

    with pytest.raises(ManualOrderPreviewRequiredError) as caught:
        bench.execute("manual_order", {**base, "command_key": "legacy-direct"})
    assert caught.value.code == "MANUAL_ORDER_PREVIEW_REQUIRED"
    assert fake.submit_calls == []

    replace_base = {
        "command_key": "replace",
        "order_id": "O-1",
        "quantity": 100,
    }
    for suffix, payload in (
        ("missing", dict(replace_base)),
        ("null", {**replace_base, "limit_price": None}),
        ("blank", {**replace_base, "limit_price": "  "}),
        ("explicit", {**replace_base, "limit_price": "10.01"}),
    ):
        payload["command_key"] += "-" + suffix
        bench.execute("replace_order", payload)
    assert [item["limit_price"] for item in fake.calls[-4:]] == [
        None, None, None, "10.01"
    ]
    with pytest.raises(ValueError, match="REPLACE_ORDER_REQUEST_INVALID"):
        bench.execute("replace_order", {**replace_base, "unused": True})

    runtime_calls = []
    application = object.__new__(PaperApplication)
    application._lock = RLock()
    application._closed = False
    application.intervention_scope = lambda _action, _payload: nullcontext()
    application.status = lambda: {"status": "READY"}
    application._runtime = SimpleNamespace(
        submit_manual_order=lambda **kwargs: runtime_calls.append(kwargs) or kwargs
    )
    application._spec = SimpleNamespace(
        policy=SimpleNamespace(policy_id="policy@1"), calendar_id="calendar@1"
    )
    application.submit_manual_order(
        command_key="app-blank",
        instrument_id="CN.SH.600519",
        side="BUY",
        quantity=100,
        limit_price="   ",
    )
    assert runtime_calls[0]["limit_price"] is None
