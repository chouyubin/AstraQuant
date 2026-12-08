"""CONTROLLED original quote revocation fence through a real batch commit."""
from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

import pytest

import aq_next.data.paper_market_data as market_data
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.execution.close_available import ledger_command_key
from test_close_available import SYMBOL, TARGET, _lot
from test_close_available_preview_chain import make_env, _preview, _confirm
from test_coordinator_manual_preview import QuoteProvider


def test_original_quote_source_cannot_be_revoked_before_child_after_commit(make_env, monkeypatch):
    env = make_env(lots=[_lot("quote-scope-held", 100)])
    row = {
        "instrument_id": SYMBOL, "symbol": "600000.SH",
        "event_time": f"{TARGET}T09:59:00+08:00",
        "open": "9.05", "high": "9.05", "low": "9.05", "close": "9.05",
        "volume": 1000, "amount": 9050.0, "source": QuoteProvider.provider_id,
    }
    provider = QuoteProvider((row,))
    owner = ObservedPaperMarketData(("600000.SH",), env.ledger.clock, provider_factories=())
    market_data._minute_source_select_provider(owner, provider)
    env.raw._price_resolver = owner.price_for
    assert owner.price_reference_for(SYMBOL, TARGET)["price"] == "9.05"
    shown, request = _preview(env, "close-quote-commit-fence")
    reference = shown["evidence"]["quote_sources"][SYMBOL]["source_reference"]
    assert reference["schema"] == "AQN-PAPER-OBSERVED-QUOTE-REFERENCE/1"
    assert owner.validate_price_reference(reference) is True

    start_revocation = Event()
    probe_finished = Event()
    revoked = Event()
    lock_probe = []
    ordering = []

    def revoke_source():
        assert start_revocation.wait(5)
        # Observe the original source mutex from the other thread; this does
        # not replace or bypass the production gate or source mutation.
        source_lock = market_data._MINUTE_SOURCE_OWNER_STATE.lock
        acquired = source_lock.acquire(blocking=False)
        lock_probe.append(acquired)
        if acquired:
            source_lock.release()
        probe_finished.set()
        market_data._minute_source_select_provider(owner, None)
        ordering.append("source-revoked")
        revoked.set()

    original_fault = env.ledger.fault
    started = False

    def observe_commit(stage):
        nonlocal started
        original_fault(stage)
        if stage == "before_commit" and not started:
            started = True
            ordering.append("before-commit")
            start_revocation.set()
            assert probe_finished.wait(5)
            assert lock_probe == [False]
            assert not revoked.is_set()
        if stage == "after_commit":
            assert started and not revoked.is_set()
            assert owner.provider is provider
            ordering.append("after-commit")

    monkeypatch.setattr(env.ledger, "fault", observe_commit)
    original_submit = env.runtime.submit_manual_order
    errors = []

    def observe_submit(*args, **kwargs):
        try:
            return original_submit(*args, **kwargs)
        except BaseException as exc:
            chain = []
            while exc is not None:
                chain.append({"type": type(exc).__name__, "code": getattr(exc, "code", None), "message": str(exc)})
                exc = exc.__cause__
            errors.append(chain)
            raise

    monkeypatch.setattr(env.runtime, "submit_manual_order", observe_submit)
    before = env.ledger.snapshot()
    with ThreadPoolExecutor(max_workers=1) as executor:
        revocation = executor.submit(revoke_source)
        try:
            result = _confirm(env, request)
        finally:
            start_revocation.set()
        revocation.result(timeout=5)

    child_key = shown["impact"]["items"][0]["children"][0]["command_key"]
    assert result["status"] == "SUBMITTED", json.dumps({
        "status": result["status"], "errors": errors,
        "residual_reasons": result["operation_receipt"]["items"][0]["residual_reasons"],
        "command_status": env.ledger.command_receipt(ledger_command_key(child_key))["status"],
        "ordering": ordering, "lock_probe": lock_probe,
    }, ensure_ascii=False, indent=2)
    assert ordering[0] == "before-commit"
    assert "after-commit" in ordering
    assert ordering[-1] == "source-revoked"
    assert revoked.is_set() and owner.provider is None
    after = env.ledger.snapshot()
    assert after["version"] == before["version"] + 1
    assert len(after["orders"]) == 1
    assert next(iter(after["orders"].values()))["state"] == "ACCEPTED"
    assert after["lots"] == before["lots"]
    # Restoring the same provider cannot revive a reference whose source owner
    # generation was revoked after this accepted command completed.
    market_data._minute_source_select_provider(owner, provider)
    with pytest.raises(PaperMarketDataError) as failure:
        owner.validate_price_reference(reference)
    assert failure.value.code == "PAPER_QUOTE_SOURCE_INVALIDATED"
