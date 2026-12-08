from aq_next.execution.evidence_backoff import EvidenceBackoff
from concurrent.futures import ThreadPoolExecutor


def test_each_new_process_delays_legacy_queries_and_never_releases_an_order():
    clock = [0.0]
    first = EvidenceBackoff(timer=lambda: clock[0])
    assert not first.claim("legacy", legacy_overdue=True)
    clock[0] = 299
    assert not first.claim("legacy", legacy_overdue=True)
    clock[0] = 300
    assert first.claim("legacy", legacy_overdue=True)
    restarted = EvidenceBackoff(timer=lambda: clock[0])
    assert not restarted.claim("legacy", legacy_overdue=True)
    assert restarted.snapshot()[0]["next_retry_seconds"] == 300
    assert restarted.snapshot()[0]["execution_authority"] is False


def test_legacy_failed_queries_are_bounded_and_one_order_does_not_block_another():
    clock = [0.0]
    retries = EvidenceBackoff(timer=lambda: clock[0])
    calls = 0
    for second in range(6000):
        clock[0] = second
        if retries.claim("missing", legacy_overdue=True):
            calls += 1
            retries.note("missing", reason="SOURCE_UNAVAILABLE")
    assert calls == 8
    status = retries.snapshot()[0]
    assert status["status"] == "LEGACY_EVIDENCE_BLOCKED"
    assert status["next_retry_seconds"] is None
    assert retries.claim("different")
    retries.discard_terminal(["different"])
    assert [row["order_id"] for row in retries.snapshot()] == ["different"]


def test_open_window_keeps_retrying_at_a_bounded_rate_then_limits_historical_queries():
    clock = [0.0]
    retries = EvidenceBackoff(timer=lambda: clock[0])
    calls = []
    for second in range(2000):
        clock[0] = second
        if retries.claim("open"):
            calls.append(second)
    assert calls == [0, 5, 20, 50, 110, 230, 530, 830, 1130, 1430, 1730]
    assert retries.snapshot()[0]["status"] == "WAITING_FOR_EVIDENCE"
    clock[0] = 2000
    assert not retries.claim("open", legacy_overdue=True)
    assert retries.snapshot()[0]["attempt_count"] == 0
    assert retries.snapshot()[0]["next_retry_seconds"] == 300
    historical_calls = 0
    for second in range(2001, 8000):
        clock[0] = second
        historical_calls += retries.claim("open", legacy_overdue=True)
    assert historical_calls == 8
    assert retries.snapshot()[0]["status"] == "LEGACY_EVIDENCE_BLOCKED"


def test_status_never_serializes_upstream_exception_text():
    retries = EvidenceBackoff(timer=lambda: 0)
    retries.claim("order")
    retries.note("order", reason="https://upstream.invalid/?api_key=secret")
    assert retries.snapshot()[0]["reason"] == "SOURCE_UNAVAILABLE"


def test_simultaneous_claims_dispatch_once_for_the_same_order():
    retries = EvidenceBackoff(timer=lambda: 0)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: retries.claim("one-order"), range(50)))
    assert sum(results) == 1
    assert retries.snapshot()[0]["attempt_count"] == 1
