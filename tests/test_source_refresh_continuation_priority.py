"""Controlled scheduling hints; no source rights, network or model authority."""
from dataclasses import replace
from datetime import datetime

import pytest

from test_paper_source_refresh_worker import source_app, run_refresh, checkpoint, BOUNDARY


def configure(case, monkeypatch, *, held=()):
    symbols = tuple(f"CN.BJ.{430000 + i:06}" for i in range(20))
    case.app._spec = replace(case.app._spec, symbols=symbols)
    original = case.app._runtime._ledger.snapshot
    monkeypatch.setattr(case.app._runtime._ledger, "snapshot", lambda: original() | {
        "lots": [{"instrument_id": symbols[i], "quantity": 100} for i in held],
    })
    return symbols


def install_hint(case, hints):
    calls = []
    def pending(**identity):
        assert not case.app._lock._is_owned(), "hint read retained App lock"
        assert identity == {"profile_lease": case.lease,
                            "account_id": case.app._spec.account_id,
                            "configuration_digest": case.app._spec.account_configuration_digest}
        calls.append(identity)
        return hints
    case.resources.pending_ifind_discovery_instruments = pending
    return calls


def test_held_then_two_continuations_leave_regular_rotation_progress(source_app, monkeypatch):
    case = source_app
    symbols = configure(case, monkeypatch, held=range(5))
    calls = install_hint(case, (symbols[0], symbols[18], symbols[18], symbols[19], symbols[17]))
    report = run_refresh(case)
    expected = list(symbols[:4]) + [symbols[18], symbols[19], symbols[4], symbols[5]]
    assert report["research_scope"]["selected_symbols"] == expected
    assert case.resources.requests[0]["instrument_ids"] == tuple(expected)
    assert checkpoint(case)["cursor"] == case.app._source_refresh_cursor == 2
    assert all(report[key] == value for key, value in BOUNDARY.items())
    assert not case.app._research_wake.is_set()

    second = run_refresh(case, datetime.fromisoformat(report["next_run_at"]))
    assert second["research_scope"]["selected_symbols"] == list(symbols[:4]) + [
        symbols[18], symbols[19], symbols[6], symbols[7]]
    assert case.app._source_refresh_cursor == 4 and len(calls) == 2


def test_continuation_overlap_counts_only_actual_rotation_positions_and_wraps(source_app, monkeypatch):
    case = source_app
    symbols = configure(case, monkeypatch)
    case.app._source_refresh_cursor = 18
    install_hint(case, (symbols[18], symbols[19]))
    first = run_refresh(case)
    assert first["research_scope"]["selected_symbols"] == [symbols[18], symbols[19], *symbols[:6]]
    # Two skipped duplicates plus six ordinary positions, not eight selected
    # plus two preselected continuations. The next ordinary item remains 6.
    assert checkpoint(case)["cursor"] == 26
    second = run_refresh(case, datetime.fromisoformat(first["next_run_at"]))
    assert second["research_scope"]["selected_symbols"] == [symbols[18], symbols[19], *symbols[6:12]]
    assert case.app._source_refresh_cursor == 32


def test_only_current_configured_canonical_bj_hints_can_take_priority(source_app, monkeypatch):
    case = source_app
    symbols = configure(case, monkeypatch)
    install_hint(case, ("CN.BJ.999999", "CN.SH.600000", "430019.BJ", None,
                       "CN.BJ.４３００１９", symbols[19]))
    report = run_refresh(case)
    assert report["research_scope"]["selected_symbols"] == [symbols[19], *symbols[:7]]
    assert case.app._source_refresh_cursor == 7


@pytest.mark.parametrize("hint", ["raises", "wrong_shape", "oversized"])
def test_unusable_hint_falls_back_to_original_bounded_rotation(source_app, monkeypatch, hint):
    case = source_app
    symbols = configure(case, monkeypatch, held=range(4))
    if hint == "raises":
        def pending(**_):
            raise RuntimeError("controlled unavailable memory owner")
        case.resources.pending_ifind_discovery_instruments = pending
    else:
        install_hint(case, list(symbols[-2:]) if hint == "wrong_shape" else tuple(symbols[-9:]))
    report = run_refresh(case)
    assert report["research_scope"]["selected_symbols"] == list(symbols[:8])
    assert case.app._source_refresh_cursor == 4


def test_ineligible_source_refresh_does_not_read_continuation_hints(source_app, monkeypatch):
    case = source_app
    configure(case, monkeypatch)
    case.app._spec = replace(case.app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/5")
    case.resources.pending_ifind_discovery_instruments = lambda **_: pytest.fail("disabled hint read")
    report = run_refresh(case)
    assert report["reason_code"] == "SOURCE_REFRESH_CONFIG6_REQUIRED"
    assert not case.resources.requests and case.app._source_refresh_cursor == 0


def test_context_change_during_hint_read_still_blocks_original_source_send(source_app, monkeypatch):
    case = source_app
    symbols = configure(case, monkeypatch)
    def changed(**_):
        case.app._spec = replace(case.app._spec, account_configuration_digest="b" * 64)
        return (symbols[-1],)
    case.resources.pending_ifind_discovery_instruments = changed
    report = run_refresh(case)
    assert report["status"] == "BACKOFF" and report["reason_code"] == "SOURCE_REFRESH_CONTEXT_CHANGED"
    assert not case.resources.requests and case.app._source_refresh_cursor == 0
    assert checkpoint(case, config="b" * 64) is None
