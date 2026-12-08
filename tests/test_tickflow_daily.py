import json
import threading

import pytest
import requests

from aq_next.data import tickflow_daily


class FakeResponse:
    def __init__(self, status, payload=None):
        self.status_code = status
        self.payload = payload
        self.reads = 0

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_content(self, _size):
        self.reads += 1
        if self.payload is not None:
            yield json.dumps(self.payload).encode("utf-8")


class FakeSession:
    def __init__(self, response, calls, lock):
        self.response = response
        self.calls = calls
        self.lock = lock
        self.trust_env = True

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def request(self, *args, **kwargs):
        with self.lock:
            self.calls.append((args, kwargs, self))
        return self.response


def test_reads_three_fixed_anonymous_raw_bars_without_credentials(monkeypatch):
    fixture = {"data": {
        "timestamp": [1795708800000],
        "open": [7.18], "high": [7.72], "low": [7.18],
        "close": [7.71], "volume": [143328], "amount": [107443689.0],
    }}
    calls = []
    lock = threading.Lock()
    monkeypatch.setattr(requests, "Session", lambda: FakeSession(FakeResponse(200, fixture), calls, lock))

    result = tickflow_daily.query_tickflow_free_daily()

    assert result["status"] == "DATA_AVAILABLE"
    assert result["row_count"] == 3
    assert [row["symbol"] for row in result["quotes"]] == list(tickflow_daily.TICKFLOW_FREE_DAILY_SYMBOLS)
    assert len(calls) == 3
    for (method, url), kwargs, session in calls:
        assert method == "GET"
        assert url == tickflow_daily.TICKFLOW_FREE_DAILY_URL
        assert kwargs["params"] == {
            "symbol": kwargs["params"]["symbol"], "period": "1d", "count": 1, "adjust": "none",
        }
        assert kwargs["params"]["symbol"] in tickflow_daily.TICKFLOW_FREE_DAILY_SYMBOLS
        assert kwargs["headers"] == {"Accept": "application/json"}
        assert kwargs["timeout"] == 10
        assert kwargs["verify"] is True
        assert kwargs["allow_redirects"] is False
        assert kwargs["stream"] is True
        assert session.trust_env is False
    rows = result["quotes"]
    assert all(row["source_date"] == "2026-11-27" for row in rows)
    assert all(row["adjustment_mode"] == "RAW" and row["close"] == 7.71 for row in rows)
    assert all(row["account_id"] is None and row["account_scope"] == "UNBOUND" for row in rows)
    assert all(row["price_unit"] == row["volume_unit"] == row["amount_unit"] == "UNKNOWN" for row in rows)
    assert all(row["purpose_authorization"] == row["model_use_authorization"] == "UNKNOWN" for row in rows)
    assert all(row["paper_data_eligible"] is False and row["execution_authority"] is False for row in rows)
    assert result["model_input_authorized"] is False and result["matching_authority"] is False


@pytest.mark.parametrize(("status", "expected"), [
    (401, "AUTH_REQUIRED"), (403, "ACCESS_DENIED"), (429, "RATE_LIMITED"),
])
def test_keeps_anonymous_http_auth_access_and_rate_failures_separate(monkeypatch, status, expected):
    response = FakeResponse(status, {"secret-looking": "body must not be read"})
    calls = []
    lock = threading.Lock()
    monkeypatch.setattr(requests, "Session", lambda: FakeSession(response, calls, lock))

    result = tickflow_daily.query_tickflow_free_daily()

    assert result["status"] == "NO_DATA"
    assert all(row["status"] == expected and row["http_status"] == status for row in result["quotes"])
    assert response.reads == 0
    assert "body must not be read" not in json.dumps(result)


def test_partial_and_malformed_daily_rows_remain_per_symbol(monkeypatch):
    payloads = {
        "002023.SZ": {"data": {"timestamp": [1795708800000], "close": [7.71]}},
        "601899.SH": {"data": {"timestamp": [], "close": [24.85]}},
        "603992.SH": {"data": {"timestamp": [1795708800000], "close": [0]}},
    }
    calls = []
    lock = threading.Lock()

    def session_factory():
        class RouteSession(FakeSession):
            def request(self, *args, **kwargs):
                with lock:
                    calls.append((args, kwargs, self))
                return FakeResponse(200, payloads[kwargs["params"]["symbol"]])
        return RouteSession(FakeResponse(200), calls, lock)

    monkeypatch.setattr(requests, "Session", session_factory)
    result = tickflow_daily.query_tickflow_free_daily()
    rows = {row["symbol"]: row for row in result["quotes"]}

    assert result["status"] == "PARTIAL_DATA"
    assert rows["002023.SZ"]["status"] == "QUOTE_AVAILABLE"
    assert rows["601899.SH"]["status"] == "SOURCE_DATE_MISSING"
    assert rows["603992.SH"]["status"] == "CLOSE_INVALID"


def test_configured_daily_observation_retains_raw_values_and_receipt_cutoff(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone

    from aq_next.data.configured_history import ConfiguredHistoryError
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.workbench import Workbench

    now = datetime(2026, 11, 30, 1, tzinfo=timezone.utc)
    stamp = now - timedelta(days=3)
    source_label = int(stamp.timestamp() * 1000)
    day = stamp.astimezone(tickflow_daily._SHANGHAI).date().isoformat()
    wall = now + timedelta(seconds=1)

    class TestClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return wall.astimezone(tz)

    calls = []
    lock = threading.Lock()
    closes = iter((8, 7, 7.5))

    def session():
        fixture = {"data": {"timestamp": [source_label],
                             "open": [7], "high": [9], "low": [6], "close": [next(closes)],
                             "volume": [123], "amount": [4567]}}
        return FakeSession(FakeResponse(200, fixture), calls, lock)

    monkeypatch.setattr(tickflow_daily, "datetime", TestClock)
    monkeypatch.setattr(requests, "Session", session)
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    try:
        bench = Workbench(profile, profile_lease=lease)
        payload = {"provider_id": "TICKFLOW", "operation": "daily_observation_collect",
                   "symbol": "002023.SZ", "start": day, "end": day}
        with pytest.raises(ConfiguredHistoryError, match="CONFIGURED_HISTORY_REQUEST_INVALID"):
            bench.execute("configured_history_fetch", payload | {"symbol": "600000.SH"})
        stored = bench.execute("configured_history_fetch", payload)
        assert stored["status"] == "DAILY_OBSERVATION_RETAINED"
        assert stored["row_count"] == 1
        assert stored["adjust"] == "raw"
        assert stored["source_adjustment"] == "none"
        receipt = stored["receipt"]
        assert receipt["row_dates"] == (day,)
        assert len(receipt["evidence_sha256"]) == 64
        assert datetime.fromisoformat(receipt["acquired_at_end"]) == wall
        raw_cutoff = wall

        wall += timedelta(seconds=1)
        qfq = bench.execute("configured_history_fetch", payload | {"adjust": "qfq"})
        assert qfq["status"] == "DAILY_OBSERVATION_RETAINED"
        assert qfq["source_adjustment"] == "forward_additive"
        assert qfq["observation_series"] == "TICKFLOW_FORWARD_ADDITIVE"
        assert qfq["adjustment_equivalence"] == "UNVERIFIED"
        qfq_cutoff = wall

        wall += timedelta(seconds=1)
        bench.execute("configured_history_fetch", payload | {"adjust": "qfq"})

        lease.close()
        lease = ProfileLease.acquire(profile)
        bench = Workbench(profile, profile_lease=lease)
        read = payload | {"operation": "daily_observation_read"}

        def read_as_of(cutoff, **selection):
            return bench.execute("configured_history_fetch", read | {
                "knowledge_cutoff": cutoff.isoformat(), **selection,
            })

        assert read_as_of(now)["status"] == "NO_DATA_VISIBLE_AT_CUTOFF"
        assert read_as_of(raw_cutoff, adjust="qfq")["status"] == "NO_DATA_VISIBLE_AT_CUTOFF"
        raw = read_as_of(wall)
        raw_version, = raw["rows"]
        assert raw_version["row"]["close"] == 8
        assert raw_version["row"]["volume"] == 123
        assert raw_version["row"]["amount"] == 4567
        assert raw["volume_unit"] == "UNKNOWN"
        assert raw_version["receipt"]["source_timestamp_ms"] == source_label
        assert raw_version["receipt"]["acquired_at_end"] == raw_cutoff.isoformat()

        early, = read_as_of(qfq_cutoff, adjust="qfq")["rows"]
        latest_qfq = read_as_of(wall, adjust="qfq")
        latest, = latest_qfq["rows"]
        assert early["row"]["close"] == 7
        assert latest["row"]["close"] == 7.5
        assert latest["receipt"]["source_timestamp_ms"] == source_label
        assert latest["receipt"]["acquired_at_end"] == wall.isoformat()
        assert latest["receipt"]["rights_status"] == "RIGHTS_UNKNOWN"
        for observation in (raw, latest_qfq):
            assert not observation["paper_data_eligible"]
            assert not observation["model_input_authorized"]
            assert not observation["matching_authority"]
        assert [call[1]["params"]["adjust"] for call in calls] == [
            "none", "forward_additive", "forward_additive",
        ]
    finally:
        lease.close()
