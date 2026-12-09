from aq_next.data.market_source_selection import MarketSourceCandidate, MarketSourceSelector
from aq_next.market_terminal import MarketTerminalError


def test_automatic_quotes_recover_on_first_healthy_read_when_backup_fails():
    now = 0
    available = {"EASTMONEY": False, "TENCENT": True}
    calls = []
    selector = MarketSourceSelector(lambda: now)

    def attempt(upstream):
        calls.append(upstream)
        if not available[upstream]:
            raise MarketTerminalError("MARKET_SOURCE_STALE")
        return upstream

    candidates = (
        MarketSourceCandidate("EFINANCE", "EASTMONEY", lambda: attempt("EASTMONEY")),
        MarketSourceCandidate("AKSHARE", "TENCENT", lambda: attempt("TENCENT")),
    )

    def read():
        return selector.read("QUOTE", ("002023.SZ", "1d"), candidates,
                             errors=(MarketTerminalError,), data_at=lambda _: "2026-12-02")[1]

    initial = read()
    assert initial["state"] == "DEGRADED"
    assert initial["current_source"] == "AKSHARE"
    assert initial["reason_code"] == "MARKET_SOURCE_STALE"

    now = 31
    available.update(EASTMONEY=True, TENCENT=False)
    calls.clear()
    recovered = read()
    assert calls == ["TENCENT", "EASTMONEY"]
    assert recovered["state"] == "READY"
    assert recovered["current_source"] == "EFINANCE"
    assert recovered["reason_code"] == "MARKET_SOURCE_RECOVERED"

    for now in (32, 38):
        calls.clear()
        assert read()["state"] == "READY"
        assert calls == ["EASTMONEY"]


def test_one_upstream_cooldown_across_concurrent_selectors_and_permission_boundary():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    import pytest
    from aq_next.data.market_source_selection import MarketSourceUnavailable, MarketUpstreamBudget

    now = 10
    quota = MarketUpstreamBudget(lambda: now)
    selectors = [MarketSourceSelector(lambda: now, upstream_budget=quota) for _ in range(9)]
    entered, release = Event(), Event()
    calls = []

    def rate_limited():
        calls.append("primary")
        entered.set()
        assert release.wait(4)
        raise MarketTerminalError("FREE_DATA_RATE_LIMITED")

    candidates = (MarketSourceCandidate("PRIMARY", "UPSTREAM", rate_limited),
                  MarketSourceCandidate("BACKUP", "OTHER", lambda: "display"))

    def read(index, **kwargs):
        return selectors[index].read("QUOTE", index, candidates,
             errors=(MarketTerminalError,), data_at=lambda _: None, **kwargs)

    with ThreadPoolExecutor(max_workers=4) as pool:
        first = pool.submit(read, 0)
        try:
            assert entered.wait(2)
            assert read(1)[0] == "display"
        finally:
            release.set()
        assert first.result()[1]["use_scope"] == "DISPLAY_ONLY"
    for index in range(2, 9):
        assert read(index)[0] == "display"
    assert calls == ["primary"]
    for scope in ("MATCHING", "RETENTION"):
        with pytest.raises(MarketSourceUnavailable, match="MARKET_SOURCE_USE_SCOPE_DENIED"):
            read(0, use_scope=scope)
    assert calls == ["primary"]
