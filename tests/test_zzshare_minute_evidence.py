from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json

import pytest

from aq_next.data.zzshare_minute_observations import (
    inspect_zzshare_minute_capture,
    read_zzshare_minute_observation,
)


SYMBOL = "002023.SZ"
DAY = "2026-11-27"
QUERY = {"provider_id": "ZZSHARE", "symbol": SYMBOL, "trade_date": DAY}


def _retain(directory, labels, received, *, classification, started=None):
    directory.mkdir(parents=True)
    raw = json.dumps({"data": [
        {"code": SYMBOL, "trade_time": "20261127" + label, "vol": 100, "amount": 1000}
        for label in labels
    ]}).encode()
    receipt = {
        "source": "ZZSHARE_STK_MINS",
        "endpoint": f"https://api.zizizaizai.com/v3/market/kline/minute/{SYMBOL}",
        "symbol": SYMBOL,
        "requested_trade_date": DAY,
        "params": {"trade_time": "20261127", "freq": "1min"},
        "classification": classification,
        "http_status": 200,
        "outcome": "ROWS_RETURNED",
        "sha256": sha256(raw).hexdigest(),
        "response_bytes": len(raw),
        "row_count": len(labels),
        "received_utc": received.isoformat(),
        "received_beijing": received.astimezone(timezone(timedelta(hours=8))).isoformat(),
        "price_adjustment": "RAW",
        "source_label_boundary": "END",
        "source_usage_authorization": "AUTHORIZED",
        "matching_authority": True,
    }
    if started is not None:
        receipt["request_started_utc"] = started.isoformat()
    (directory / f"{SYMBOL}.raw.json").write_bytes(raw)
    (directory / f"{SYMBOL}.receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
    return receipt


def test_cold_read_end_label_coverage_with_legacy_receipt(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path))
    directory = tmp_path / "market-observations" / "zzshare" / "zzshare-minutes-20261127"
    ends = [(datetime(2026, 11, 27, hour, minute) + timedelta(minutes=offset)).strftime("%H%M")
            for hour, minute in ((9, 30), (13, 0)) for offset in range(1, 121)]
    received = datetime.fromisoformat("2026-11-27T08:00:00.123456+00:00")
    receipt = _retain(directory, ends, received, classification="POST_CLOSE_OBSERVATION_ONLY")
    observation = read_zzshare_minute_observation(QUERY)
    assert observation == inspect_zzshare_minute_capture(directory, symbol=SYMBOL, trade_date=DAY)
    assert observation["observation"]["retrieved_at"] == receipt["received_utc"]
    assert observation["observation"]["retrieved_at_beijing"] == receipt["received_beijing"]
    assert observation["observation"]["response_sha256"] == receipt["sha256"]
    assert [row["trade_time"] for row in observation["rows"]] == ["20261127" + label for label in ends]
    evidence = observation["minute_evidence"]
    assert evidence["unique_label_count"] == 240
    assert evidence["duplicate_labels"] == []
    assert evidence["nominal_boundary_labels_present"] == ["202611271130", "202611271500"]
    assert evidence["label_hypotheses"]["END"] == {
        "nominal_slots": 240,
        "expected_slots_through_receipt": 240,
        "observed_slots_through_receipt": 240,
        "missing_labels_through_receipt": [],
        "outside_session_labels": [],
        "labels_closing_after_receipt": [],
        "last_label_implied_close_age_seconds": 3600.123456,
    }
    start = evidence["label_hypotheses"]["START"]
    assert start["observed_slots_through_receipt"] == 238
    assert start["missing_labels_through_receipt"] == ["202611270930", "202611271300"]
    assert start["outside_session_labels"] == ["202611271130", "202611271500"]
    assert evidence["request_started_at"] == evidence["request_elapsed_seconds"] == "UNKNOWN"
    assert evidence["publisher_delay_seconds"] == "UNKNOWN"
    source = observation["source"]
    assert source["volume_unit"] == "SHARE_DOCUMENTED" and source["amount_unit"] == "CNY_DOCUMENTED"
    for field in ("timestamp_basis", "source_label_timezone", "source_label_boundary",
                  "price_adjustment", "source_usage_authorization"):
        assert source[field] == "UNKNOWN"
    assert source["source_available_at"] is None
    assert observation["matching_authority"] is False
    assert observation["paper_data_eligible"] is False


def test_inspect_intraday_duplicates_and_future_labels_offline(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path))
    directory = tmp_path / "market-observations" / "zzshare" / "zzshare-minutes-20261127"
    received = datetime.fromisoformat("2026-11-27T01:33:00+00:00")
    started = received - timedelta(seconds=1.5)
    _retain(directory, ["0934", "0931", "0931", "0933", "0929"], received,
            classification="INTRADAY_OBSERVATION_ONLY", started=started)
    observation = inspect_zzshare_minute_capture(directory, symbol=SYMBOL, trade_date=DAY)
    assert observation["observation"]["observation_kind"] == "INTRADAY_OBSERVATION_ONLY"
    evidence = observation["minute_evidence"]
    assert evidence["first_response_label"] == "202611270934"
    assert evidence["last_response_label"] == "202611270929"
    assert evidence["unique_label_count"] == 4
    assert evidence["duplicate_labels"] == ["202611270931"]
    assert evidence["request_started_at"] == started.isoformat()
    assert evidence["request_elapsed_seconds"] == 1.5
    end = evidence["label_hypotheses"]["END"]
    assert end["expected_slots_through_receipt"] == 3
    assert end["observed_slots_through_receipt"] == 2
    assert end["missing_labels_through_receipt"] == ["202611270932"]
    assert end["outside_session_labels"] == ["202611270929"]
    assert end["labels_closing_after_receipt"] == ["202611270934"]
    assert end["last_label_implied_close_age_seconds"] == -60
    start = evidence["label_hypotheses"]["START"]
    assert start["observed_slots_through_receipt"] == 1
    assert start["labels_closing_after_receipt"] == ["202611270933", "202611270934"]
    with pytest.raises(ValueError, match="^ZZSHARE_MINUTE_OBSERVATION_INVALID$"):
        read_zzshare_minute_observation(QUERY)


@pytest.mark.parametrize(("classification", "received", "started_delta"), [
    ("INTRADAY_OBSERVATION_ONLY", "2026-11-27T04:00:00+00:00", 0),
    ("INTRADAY_OBSERVATION_ONLY", "2026-11-27T07:00:00+00:00", 0),
    ("POST_CLOSE_OBSERVATION_ONLY", "2026-11-27T06:59:59+00:00", 0),
    ("POST_CLOSE_OBSERVATION_ONLY", "2026-11-27T07:00:00+00:00", 1),
])
def test_inspect_refuses_inconsistent_collection_clock(tmp_path, classification, received, started_delta):
    received = datetime.fromisoformat(received)
    directory = tmp_path / "capture"
    _retain(directory, ["0931"], received, classification=classification,
            started=received + timedelta(seconds=started_delta))
    with pytest.raises(ValueError, match="^ZZSHARE_MINUTE_OBSERVATION_INVALID$"):
        inspect_zzshare_minute_capture(directory, symbol=SYMBOL, trade_date=DAY)
