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
