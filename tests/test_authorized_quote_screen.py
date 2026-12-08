from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
from types import SimpleNamespace

import pytest

from aq_next.data.eastmoney_catalog import (
    AshareDirectory,
    CatalogRow,
    EastmoneyCatalogError,
    MARKET,
    PROVIDER_ID,
    SCHEMA,
    screen_authorized_quotes,
)
from aq_next.persistence.ledger import ClockReading


AS_OF = datetime(2026, 9, 26, 2, 0, tzinfo=timezone.utc)  # 10:00 Shanghai
SCOPE_AS_OF = datetime(2026, 9, 15, 10, 0, tzinfo=timezone(timedelta(hours=8), "Asia/Shanghai"))
AUTH_DIGEST = "a" * 64


def _row(symbol: str, *, time_text: str | None, price: str | None, turnover: str | None):
    code, suffix = symbol.split(".")
    return CatalogRow(
        code=code,
        symbol=symbol,
        instrument_id=f"CN.{suffix}.{code}",
        name=f"Fixture {symbol}",
        board={"SH": "SH_MAIN", "SZ": "SZ_MAIN"}[suffix],
        last_price=price,
        turnover=turnover,
        source_as_of=time_text,
    )


def _directory(rows, *, complete=True, retrieved=None):
    count = len(rows) if retrieved is None else retrieved
    return AshareDirectory(
        schema=SCHEMA,
        provider_id=PROVIDER_ID,
        source_identity="EASTMONEY_SH_SZ_A_DIRECTORY/1",
        observed_at="2026-09-26T02:00:00Z",
        source_as_of=None,
        market=MARKET,
        reported_total=count,
        retrieved_count=count,
        eligible_count=len(rows),
        complete=complete,
        rows=tuple(rows),
        exclusion_reasons=(),
        digest=hashlib.sha256(b"eastmoney-quote-snapshot").hexdigest(),
    )


def test_screen_uses_only_authorized_fresh_positive_quotes_and_separate_digests():
    authorized = ["000001.SZ", "000002.SZ", "600000.SH", "600001.SH"]
    rows = [
        _row("000001.SZ", time_text="2026-09-26T02:00:00Z", price="10.00", turnover="100"),
        _row("000002.SZ", time_text="2026-09-26T01:00:00Z", price="20.00", turnover="1000"),
        _row("600000.SH", time_text="2026-09-26T02:00:00Z", price="0", turnover="999"),
        _row("600002.SH", time_text="2026-09-26T02:00:00Z", price="99", turnover="9999"),
    ]
    screen = screen_authorized_quotes(
        _directory(rows), authorized, AUTH_DIGEST, as_of=AS_OF,
    )

    assert screen.authorization_catalog_digest == AUTH_DIGEST
    assert screen.quote_snapshot_digest != AUTH_DIGEST
    assert screen.quote_provider_id == PROVIDER_ID
    assert screen.quote_observed_at == "2026-09-26T02:00:00Z"
    assert screen.status == "PARTIAL"
    assert screen.coverage == "PARTIAL"
    assert screen.candidate_symbols == ("000001.SZ",)
    assert screen.authorized_count == 4
    assert screen.quote_raw_count == 4
    assert screen.matched_count == 3
    assert screen.fresh_count == 2
    assert screen.missing_count == 1
    assert screen.stale_count == 1
    assert screen.invalid_count == 1
    assert screen.unauthorized_count == 1
    assert screen.missing_symbol_samples == ("600001.SH",)
    assert dict(screen.reason_counts) == {
        "AUTHORIZED_QUOTE_MISSING": 1,
        "QUOTE_STALE": 1,
        "QUOTE_UNAUTHORIZED": 1,
        "QUOTE_VALUE_INVALID": 1,
    }


def test_screen_requires_complete_source_and_never_uses_first_page_candidates():
    authorized = ["000001.SZ"]
    directory = _directory([
        _row("000001.SZ", time_text="2026-09-26T02:00:00Z", price="10", turnover="10")
    ], complete=False, retrieved=100)
    screen = screen_authorized_quotes(directory, authorized, AUTH_DIGEST, as_of=AS_OF)
    assert screen.status == "WAITING_MARKET_DATA"
    assert screen.reason_code == "DIRECTORY_INCOMPLETE"
    assert screen.coverage == "INCOMPLETE"
    assert screen.candidate_symbols == ()
    assert screen.quote_snapshot_digest is None


def test_screen_is_empty_outside_market_session_and_when_all_authorized_quotes_are_stale():
    authorized = ["000001.SZ"]
    lunchtime = _directory([
        _row("000001.SZ", time_text="2026-09-26T04:00:00Z", price="10", turnover="10")
    ])
    outside = screen_authorized_quotes(
        lunchtime, authorized, AUTH_DIGEST,
        as_of=datetime(2026, 9, 26, 4, 0, tzinfo=timezone.utc),  # 12:00 Shanghai lunch
    )
    assert outside.status == "OUTSIDE_SESSION"
    assert outside.candidate_symbols == ()

    after_close = _directory([
        _row("000001.SZ", time_text="2026-09-26T08:00:00Z", price="10", turnover="10")
    ])
    closed = screen_authorized_quotes(
        after_close, authorized, AUTH_DIGEST,
        as_of=datetime(2026, 9, 26, 8, 0, tzinfo=timezone.utc),  # 16:00 Shanghai
    )
    assert closed.status == "OUTSIDE_SESSION"
    assert closed.candidate_symbols == ()

    stale = _directory([
        _row("000001.SZ", time_text="2026-09-26T00:00:00Z", price="10", turnover="10")
    ])
    no_fresh = screen_authorized_quotes(stale, authorized, AUTH_DIGEST, as_of=AS_OF)
    assert no_fresh.status == "WAITING_MARKET_DATA"
    assert no_fresh.reason_code == "NO_FRESH_VALID_AUTHORIZED_QUOTES"
    assert no_fresh.fresh_count == 0
    assert no_fresh.candidate_symbols == ()


def test_screen_caps_and_stably_ranks_candidates_within_large_authorization():
    authorized = [f"{number:06d}.SZ" for number in range(1, 130)]
    rows = [
        _row(symbol, time_text="2026-09-26T02:00:00Z", price="1", turnover="100")
        for symbol in authorized
    ]
    screen = screen_authorized_quotes(
        _directory(rows), authorized, AUTH_DIGEST,
        as_of=AS_OF, max_candidates=128,
    )
    assert screen.authorized_count == 129
    assert screen.candidate_count == 128
    assert screen.candidate_symbols == tuple(authorized[:-1])


@pytest.mark.parametrize(
    "authorized",
    [
        [],
        ["000001.SH", "000001.SH"],
        ["000００１.SZ"],
        ["000001.SZ", "not-a-symbol"],
    ],
)
def test_screen_rejects_invalid_authorization_inputs(authorized):
    with pytest.raises(EastmoneyCatalogError, match="DIRECTORY_SCREEN_AUTHORIZATION_INVALID"):
        screen_authorized_quotes(
            _directory([]), authorized, AUTH_DIGEST, as_of=AS_OF,
        )


class _ScopeBudgetClient:
    def __init__(self, sent: int, grant: int):
        self._max_output_tokens = sent
        self._grant_id = "fixture"
        self._store = SimpleNamespace(grant=lambda _grant_id: SimpleNamespace(max_output_tokens=grant))


def _scope_provider(symbols, *, total=None, source_symbols=None, quote_time=None):
    from aq_next.data.eastmoney_catalog import EastmoneyAshareDirectoryProvider

    source_symbols = symbols if source_symbols is None else source_symbols
    source_time = SCOPE_AS_OF if quote_time is None else quote_time
    rows = []
    for index, symbol in enumerate(source_symbols):
        code, exchange = symbol.split(".")
        rows.append({
            "f12": code, "f13": 1 if exchange == "SH" else 0,
            "f14": "Fixture " + code, "f2": "10.00",
            "f6": str(10_000 + index), "f124": int(source_time.timestamp()),
        })

    def fetch(params):
        page = int(params["pn"])
        size = int(params["pz"])
        start = (page - 1) * size
        return {"data": {"total": len(rows) if total is None else total,
                         "diff": rows[start:start + size]}}

    return EastmoneyAshareDirectoryProvider(
        fetch_page=fetch, clock=lambda: SCOPE_AS_OF, page_size=100,
        max_symbols=10_000, monotonic=lambda: 100.0,
    )


def _scope_resolver(symbols, *, sent=4096, grant=4096, provider_factory=None,
                    snapshot_ready=True, research_max=8):
    """Build an isolated post-gate resolver for scope-selection unit tests.

    Real empty-catalog fail-closed behavior is covered by the owner integration
    test. This fixture does not issue or represent a production SOURCE right.
    """
    from aq_next.paper_runtime_resources import (
        AllMarketRuntimeScopeStatus, _AllMarketResearchScopeResolver,
    )

    resolver = _AllMarketResearchScopeResolver(
        symbols=tuple(symbols),
        catalog_binding={"catalog_digest": AUTH_DIGEST, "symbols_digest": "b" * 64},
        quote_provider_factory=provider_factory or (lambda: _scope_provider(symbols)),
        clock=lambda: ClockReading(SCOPE_AS_OF, SCOPE_AS_OF, "TEST_CONTROLLED"),
        model_client=_ScopeBudgetClient(sent, grant),
        research_universe_max=research_max,
        snapshot_ready=snapshot_ready,
    )
    test_gate = AllMarketRuntimeScopeStatus(
        "READY", "TEST_ONLY_RIGHTS_GATE", "", "", "", "TEST_ONLY",
    )
    resolver._cached_source_rights_status = lambda: test_gate
    return resolver


def _run_scope(resolver, task, ledger):
    """Exercise the production split: observe first, then consume its cache."""
    resolver.observe_due(ledger, reading=ClockReading(SCOPE_AS_OF, SCOPE_AS_OF, "TEST_CONTROLLED"))
    return resolver(task, ledger)


def _task_for_slot(index: int):
    from aq_next.paper_scheduler import ScheduleManifest
    from datetime import datetime, timedelta

    start = datetime(2026, 9, 15, 9, 30)
    times = tuple((start + timedelta(minutes=step)).strftime("%H:%M:%S")
                  for step in range(32))
    schedule = ScheduleManifest(
        "scope-fixture", 1, "calendar-fixture", ("2026-09-15",), times,
        "09:29:00", "10:02:00", "10:30:00",
    ).validated()
    task = SimpleNamespace(scheduled_for=f"2026-09-15T{times[index]}+08:00")
    return schedule, task


def test_scope_deep_cap_uses_sent_and_grant_limits_before_quote_requests():
    symbols = tuple(f"{600000 + index:06d}.SH" for index in range(12))
    requests = []
    resolver = _scope_resolver(
        symbols, sent=512, grant=4096,
        provider_factory=lambda: requests.append("quote") or _scope_provider(symbols),
    )
    schedule, task = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    selected, metadata = _run_scope(resolver, task, {"lots": [], "orders": {}})
    assert len(selected) == 1
    assert metadata["effective_max_output_tokens"] == 512
    assert metadata["deep_research_cap"] == 1
    assert metadata["selected_symbols"] == list(selected)
    assert requests == ["quote"]

    requests.clear()
    small = _scope_resolver(
        symbols, sent=511, grant=4096,
        provider_factory=lambda: requests.append("quote") or _scope_provider(symbols),
    )
    small.bind_schedule(schedule)
    selected, metadata = _run_scope(small, task, {"lots": [], "orders": {}})
    assert selected == ()
    assert metadata["reason_code"] == "OUTPUT_BUDGET_TOO_SMALL"
    assert metadata["deep_research_cap"] == 0
    assert requests == ["quote"]  # Cheap observation is independent of output budget.


def test_scope_rotates_candidates_and_all_held_risk_with_pending_count_independent():
    symbols = tuple(f"{600000 + index:06d}.SH" for index in range(20))
    resolver = _scope_resolver(symbols, sent=4096, grant=4096)
    schedule, first_task = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    state = {"lots": [{"instrument_id": f"CN.SH.{symbol[:6]}", "quantity": 100}
                      for symbol in symbols],
             "orders": {"pending": {"state": "ACCEPTED", "terms": {
                 "instrument_id": "CN.SH.600019", "quantity": 100}}}}
    first, metadata = _run_scope(resolver, first_task, state)
    repeated, _ = _run_scope(resolver, first_task, state)
    assert first == repeated
    assert len(first) == 8
    assert first == (symbols[-1],) + symbols[:7]
    assert metadata["pending_order_observation_count"] == 1
    assert metadata["holding_risk_count"] == 20
    assert metadata["pending_review_queue_count"] == 1
    assert metadata["holding_review_queue_count"] == 19
    assert metadata["deferred_count"] == 12

    second_task = _task_for_slot(1)[1]
    second, _ = _run_scope(resolver, second_task, state)
    third_task = _task_for_slot(2)[1]
    third, _ = _run_scope(resolver, third_task, state)
    assert second == (symbols[-1],) + symbols[7:14]
    assert third == (symbols[-1],) + symbols[14:19] + symbols[:2]
    assert set(first + second + third) == set(symbols)


def test_scope_partial_authorized_quote_intersection_is_explicit_and_source_failure_keeps_risk():
    symbols = tuple(f"{600000 + index:06d}.SH" for index in range(6))
    resolver = _scope_resolver(
        symbols, sent=512, grant=512,
        provider_factory=lambda: _scope_provider(symbols, source_symbols=symbols[:2]),
    )
    schedule, task = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    selected, metadata = _run_scope(resolver, task, {"lots": [], "orders": {}})
    assert selected == (symbols[1],)
    assert metadata["quote_coverage"] == "PARTIAL"
    assert metadata["missing_count"] == 4
    assert metadata["candidate_count"] == 2

    risk_only = _scope_resolver(
        symbols, sent=512, grant=512,
        provider_factory=lambda: (_ for _ in ()).throw(EastmoneyCatalogError("DIRECTORY_PAGE_UNAVAILABLE")),
    )
    risk_only.bind_schedule(schedule)
    selected, metadata = _run_scope(risk_only, task, {
        "lots": [{"instrument_id": "CN.SH.600000", "quantity": 100}], "orders": {},
    })
    assert selected == (symbols[0],)
    assert metadata["candidate_count"] == 0
    assert metadata["quote_error_code"] == "DIRECTORY_PAGE_UNAVAILABLE"
    assert metadata["scope_status"] == "READY"


def test_scope_rotates_new_candidates_around_a_small_risk_queue():
    symbols = tuple(f"{600000 + index:06d}.SH" for index in range(8))
    resolver = _scope_resolver(symbols, sent=1024, grant=1024)
    schedule, _ = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    ledger = {"lots": [{"instrument_id": "CN.SH.600000", "quantity": 100}], "orders": {}}
    selected_by_slot = []
    for index in range(9):
        _schedule, task = _task_for_slot(index)
        selected, metadata = _run_scope(resolver, task, ledger)
        assert len(selected) == 2
        assert metadata["candidate_count"] == 8
        assert selected[0] == symbols[0]
        assert metadata["holding_review_selected_count"] == 1
        assert metadata["candidate_selected_count"] == 1
        selected_by_slot.append(selected[1])
    assert set(selected_by_slot[:7]) == set(symbols[1:])


def test_one_slot_mixed_risk_and_candidates_uses_two_holdings_then_one_candidate():
    symbols = tuple(f"60000{index}.SH" for index in range(1, 5))
    resolver = _scope_resolver(symbols, sent=512, grant=512)
    schedule, _ = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    ledger = {"lots": [{"instrument_id": "CN.SH.600001", "quantity": 100}], "orders": {}}
    selected_by_slot = []
    for index in range(9):
        selected, metadata = _run_scope(resolver, _task_for_slot(index)[1], ledger)
        assert len(selected) == 1
        assert metadata["deep_research_cap"] == 1
        selected_by_slot.append(selected[0])
    assert selected_by_slot == [
        "600001.SH", "600001.SH", "600004.SH",
        "600001.SH", "600001.SH", "600003.SH",
        "600001.SH", "600001.SH", "600002.SH",
    ]


def test_single_slot_five_holdings_three_candidates_cover_both_queues_in_fifteen_slots():
    symbols = tuple(f"60000{index}.SH" for index in range(1, 9))
    resolver = _scope_resolver(symbols, sent=512, grant=512)
    schedule, _ = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    holdings = symbols[:5]
    ledger = {"lots": [{"instrument_id": f"CN.SH.{item[:6]}", "quantity": 100}
                       for item in holdings], "orders": {}}
    selected = []
    for index in range(15):
        result, metadata = _run_scope(resolver, _task_for_slot(index)[1], ledger)
        assert len(result) == 1
        assert metadata["candidate_count"] == 8
        selected.append(result[0])
    candidate_queue = [item for item in metadata["candidate_symbols"] if item not in holdings]
    assert set(selected[2::3]) == set(candidate_queue)
    assert set(selected) >= set(holdings)


def test_pending_queue_rotates_and_pending_removal_restores_mixed_review():
    symbols = tuple(f"60000{index}.SH" for index in range(1, 6))
    resolver = _scope_resolver(symbols, sent=512, grant=512)
    schedule, _ = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    pending_ledger = {"lots": [], "orders": {
        f"order-{index}": {"state": "ACCEPTED", "terms": {
            "instrument_id": f"CN.SH.{symbol[:6]}", "quantity": 100}}
        for index, symbol in enumerate(symbols[:3])
    }}
    rotated = [_run_scope(resolver, _task_for_slot(index)[1], pending_ledger)[0][0]
               for index in range(3)]
    assert rotated == list(symbols[:3])
    assert _run_scope(resolver, _task_for_slot(3)[1], pending_ledger)[1]["scope_selection_reason"] == "PENDING_REVIEW_PRIORITY"

    mixed_ledger = {"lots": [{"instrument_id": f"CN.SH.{symbols[3][:6]}", "quantity": 100}],
                    "orders": {}}
    selected, metadata = _run_scope(resolver, _task_for_slot(3)[1], mixed_ledger)
    assert selected[0] == symbols[3]
    assert metadata["pending_review_queue_count"] == 0
    assert metadata["scope_selection_reason"] == "PENDING_THEN_HOLDINGS_AND_CANDIDATE_ROTATION"


def test_stale_quotes_keep_existing_holdings_review_but_no_new_candidates():
    symbols = ("600001.SH", "600002.SH", "600003.SH")
    resolver = _scope_resolver(
        symbols, sent=512, grant=512,
        provider_factory=lambda: _scope_provider(symbols, source_symbols=()),
    )
    schedule, _ = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    ledger = {"lots": [{"instrument_id": "CN.SH.600001", "quantity": 100}], "orders": {}}
    selected, metadata = _run_scope(resolver, _task_for_slot(0)[1], ledger)
    assert selected == ("600001.SH",)
    assert metadata["candidate_count"] == 0
    assert metadata["candidate_selected_count"] == 0
    assert metadata["quote_coverage"] == "INCOMPLETE"


def test_twenty_second_fetch_screens_at_completion_and_future_quote_is_rejected():
    from datetime import datetime

    symbol = "600001.SH"
    zone = timezone(timedelta(hours=8), "Asia/Shanghai")
    pre = datetime(2026, 9, 15, 10, 0, 0, tzinfo=zone)
    completed = datetime(2026, 9, 15, 10, 0, 20, tzinfo=zone)
    schedule, task = _task_for_slot(2)

    for quote_second, should_select in ((18, True), (26, False)):
        state = {"now": pre}
        requests = []

        def provider_factory():
            source = _scope_provider(
                (symbol,), quote_time=datetime(
                    2026, 9, 15, 10, 0, quote_second, tzinfo=zone
                ),
            )

            class AdvancingProvider:
                def fetch_directory(self):
                    requests.append("fetch")
                    directory = source.fetch_directory()
                    state["now"] = completed
                    return directory

            return AdvancingProvider()

        resolver = _scope_resolver(
            (symbol,), sent=512, grant=512, provider_factory=provider_factory
        )
        resolver._clock = lambda: ClockReading(
            state["now"], state["now"], "TEST_CONTROLLED"
        )
        resolver.bind_schedule(schedule)
        pre_reading = ClockReading(pre, pre, "TEST_CONTROLLED")
        assert resolver.observe_due({}, reading=pre_reading)["status"] == "OBSERVED"
        selected, metadata = resolver(task, {"lots": [], "orders": {}})

        assert requests == ["fetch"]
        assert metadata["fetch_started_at"] == pre.isoformat()
        assert metadata["fetch_completed_at"] == completed.isoformat()
        assert metadata["screened_at"] == completed.isoformat()
        assert metadata["cache_hit"] is True
        assert selected == ((symbol,) if should_select else ())
        if should_select:
            assert metadata["fresh_count"] == 1
        else:
            assert metadata["candidate_count"] == 0
            assert metadata["invalid_count"] == 1


@pytest.mark.parametrize("failure", ["clock_exception", "clock_regression", "cross_session", "cross_date"])
def test_invalid_post_fetch_clock_clears_cache_and_blocks_risk_deep_scope(failure):
    from datetime import datetime

    zone = timezone(timedelta(hours=8), "Asia/Shanghai")
    symbol = "600001.SH"
    pre = datetime(2026, 9, 15, 10, 0, 0, tzinfo=zone)
    if failure == "clock_regression":
        post = datetime(2026, 9, 15, 9, 59, 59, tzinfo=zone)
    elif failure == "cross_session":
        post = datetime(2026, 9, 15, 11, 30, 0, tzinfo=zone)
    elif failure == "cross_date":
        post = datetime(2026, 9, 16, 10, 0, 1, tzinfo=zone)
    else:
        post = None
    state = {"now": pre}
    schedule, task = _task_for_slot(2)
    if failure == "cross_date":
        from dataclasses import replace
        schedule = replace(schedule, trading_days=("2026-09-15", "2026-09-16")).validated()
    source = _scope_provider((symbol,), quote_time=pre)

    class AdvancingProvider:
        def fetch_directory(self):
            directory = source.fetch_directory()
            state["now"] = post
            return directory

    resolver = _scope_resolver(
        (symbol,), sent=512, grant=512, provider_factory=AdvancingProvider
    )

    def read_clock():
        if state["now"] is None:
            raise RuntimeError("clock unavailable")
        return ClockReading(state["now"], state["now"], "TEST_CONTROLLED")

    resolver._clock = read_clock
    resolver.bind_schedule(schedule)
    observation = resolver.observe_due({}, reading=ClockReading(pre, pre, "TEST_CONTROLLED"))
    assert observation["status"] == (
        "OUTSIDE_SESSION" if failure == "cross_session" else "WAITING_CLOCK"
    )

    # A later healthy reading cannot revive a quote batch whose post-fetch
    # bounds failed or crossed the authorized session. Existing holdings are
    # therefore not sent into the deep model path on this invalid clock.
    state["now"] = datetime(
        2026, 9, 16 if failure == "cross_date" else 15, 10, 0, 21, tzinfo=zone
    )
    selected, metadata = resolver(task, {
        "lots": [{"instrument_id": "CN.SH.600001", "quantity": 100}],
        "orders": {},
    })
    assert selected == ()
    assert metadata["deep_research_symbol_count"] == 0
    assert metadata["candidate_count"] == 0
    assert metadata["reason_code"] == ("OUTSIDE_SESSION" if failure == "cross_session" else "WAITING_CLOCK")


def test_cached_quote_is_rescreened_for_consumption_session_and_nontrading_day():
    from datetime import datetime

    zone = timezone(timedelta(hours=8), "Asia/Shanghai")
    symbol = "600001.SH"
    now = {"point": datetime(2026, 9, 15, 10, 0, 0, tzinfo=zone)}
    requests = []
    source = _scope_provider((symbol,), quote_time=now["point"])

    class Provider:
        def fetch_directory(self):
            requests.append("fetch")
            directory = source.fetch_directory()
            now["point"] = datetime(2026, 9, 15, 10, 0, 20, tzinfo=zone)
            return directory

    resolver = _scope_resolver(
        (symbol,), sent=512, grant=512, provider_factory=Provider
    )
    resolver._clock = lambda: ClockReading(
        now["point"], now["point"], "TEST_CONTROLLED"
    )
    schedule, task = _task_for_slot(2)
    resolver.bind_schedule(schedule)
    pre = ClockReading(now["point"], now["point"], "TEST_CONTROLLED")
    resolver.observe_due({}, reading=pre)

    now["point"] = datetime(2026, 9, 15, 13, 0, 0, tzinfo=zone)
    selected, metadata = resolver(task, {"lots": [], "orders": {}})
    assert selected == ()
    assert metadata["reason_code"] == "WAITING_CLOCK"
    assert metadata["deep_research_symbol_count"] == 0
    assert requests == ["fetch"]

    # The same trusted wall time is outside the frozen calendar on a closed day.
    now["point"] = datetime(2026, 9, 16, 10, 0, 0, tzinfo=zone)
    selected, metadata = resolver(task, {"lots": [], "orders": {}})
    assert selected == ()
    assert metadata["reason_code"] == "OUTSIDE_SESSION"
    assert metadata["deep_research_symbol_count"] == 0
    assert requests == ["fetch"]
