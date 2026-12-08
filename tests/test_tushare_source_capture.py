"""Controlled original TuShare acquisition, receipt and cold-cache pipeline."""
from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest

import aq_next.data.tushare_history as tushare
from aq_next.backtest_runner import BacktestRunner, ReplayCacheMarketProvider, make_replay_adapter_factory
from aq_next.data.backtest_history_cache import BacktestHistoryCache, BacktestHistoryCacheError
from aq_next.data.backtest_history_providers import BacktestHistoryProvider
from aq_next.data.backtest_history_source_chain import BacktestHistorySourceChain
from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    configured_history_cache_path,
    configured_history_fetch,
)
from aq_next.data.historical_source_receipts import (
    HistoricalSourceFetchReceipt,
    HistoricalSourceReceiptError,
    SOURCE_RECEIPT_CHAIN_SCHEMA,
    _request_body,
    cache_row_set_sha256,
    canonical_json_bytes,
    verify_chain_record,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.providers.secret_store import ProtectedSecretStore


_TOKEN = "controlled-only-tushare-capture-token"
_AT = "2026-10-25T01:00:00+00:00"
_DAY = "2026-10-16"
_SYMBOL = "920001.BJ"
_CODE = "920001"


def _response_body(symbol, provider_day):
    # Keep numeric JSON tokens, including decimal precision beyond float.
    values = {
        "ts_code": json.dumps(symbol), "trade_date": json.dumps(provider_day),
        "open": "10.123456789123", "high": "11.000000000001",
        "low": "9.500000000009", "close": "10.500000000007",
        "vol": "12.34", "amount": "123.456",
    }
    fields = tuple(reversed(tushare.API_FIELDS))
    return (
        '{"code":0,"msg":null,"data":{"fields":'
        + json.dumps(fields, separators=(",", ":"))
        + ',"items":[[' + ",".join(values[name] for name in fields) + "]]}}"
    ).encode("utf-8")


class _Transport:
    def __init__(self):
        self.calls = []
        self.bodies = []
        self.unsafe = None

    def __call__(self, url, body, timeout):
        assert url == tushare.API_ENDPOINT
        assert 0 < timeout <= tushare.MAX_TIMEOUT_SECONDS
        request = json.loads(body)
        assert request.pop("token") == _TOKEN
        assert request["api_name"] == "daily"
        assert request["fields"] == ",".join(tushare.API_FIELDS)
        self.calls.append(request)
        params = request["params"]
        raw = _response_body(params["ts_code"], params["start_date"])
        if self.unsafe is not None:
            document = json.loads(raw)
            if self.unsafe == "token_echo":
                document["note"] = _TOKEN
            elif self.unsafe == "secret_key":
                document["debug"] = {"access_token": "synthetic-provider-echo"}
            else:
                assert self.unsafe == "url_key"
                document["https://invalid.example/credential-path"] = "debug"
            raw = json.dumps(document, separators=(",", ":")).encode()
        self.bodies.append(raw)
        # Headers must never appear in the durable evidence or public output.
        return tushare.TushareTransportResponse(200, {"X-Controlled-Private": "header-only"}, raw)


@pytest.fixture
def captured_source(tmp_path, monkeypatch, isolated_profile_lease_factory):
    protected_values = {}

    def save(store, value):
        protected_values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-credential-fixture")

    def read(store):
        return protected_values.get(str(store.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    lease = isolated_profile_lease_factory(tmp_path)
    settings = DataSourceSettings(tmp_path, profile_lease=lease)
    settings.save({"provider_id": "TUSHARE", "credentials": {"token": _TOKEN}})
    transport = _Transport()
    monkeypatch.setattr(tushare, "_default_transport", transport)
    caches = []

    def cache(path=None, *, read_only=False):
        selected = path or configured_history_cache_path(tmp_path, "TUSHARE")
        result = BacktestHistoryCache(
            selected, profile_lease=lease, provider_id="TUSHARE", read_only=read_only,
        )
        caches.append(result)
        return result

    yield SimpleNamespace(
        root=tmp_path, lease=lease, settings=settings, transport=transport, cache=cache,
    )
    for instance in reversed(caches):
        instance.close()


def _service(case, *, symbol=_SYMBOL, start=_DAY, end=_DAY, adapter_factory=None):
    return configured_history_fetch(
        {"provider_id": "TUSHARE", "symbol": symbol, "start": start, "end": end, "adjust": "raw"},
        profile_root=case.root, profile_lease=case.lease,
        adapter_factory=adapter_factory,
        clock=lambda: _AT,
    )


def _no_private_material(value):
    assert not isinstance(value, (bytes, bytearray, HistoricalSourceFetchReceipt))
    if isinstance(value, dict):
        assert not {"_source_fetch_receipts", "body_base64", "evidence_bytes"}.intersection(value)
        for child in value.values():
            _no_private_material(child)
    elif isinstance(value, (tuple, list)):
        for child in value:
            _no_private_material(child)
    text = json.dumps(value, ensure_ascii=False)
    assert _TOKEN not in text
    assert "X-Controlled-Private" not in text
    assert "header-only" not in text


def _cold(case, path):
    cold = case.cache(path, read_only=True)
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        checked = BacktestHistoryCache.verify_readonly_connection(connection)
    return cold, checked


def test_original_saved_config_reordered_bj_decimal_units_and_cold_provider(captured_source):
    case = captured_source
    public = _service(case)
    assert public["cache_status"] == "STORED"
    assert public["source"]["response_evidence"] == {
        "status": "RAW_RESPONSE_RENORMALIZED", "receipt_count": 1,
        "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
    }
    _no_private_material(public)
    cache = case.cache()
    provider = BacktestHistoryProvider(cache, source="TUSHARE", configured_settings=case.settings)
    replay = provider.fetch_daily(_CODE, _DAY, _DAY, "raw", expected_dates=(_DAY,))
    assert replay["source"] == "CACHE_ONLY"
    assert len(case.transport.calls) == 1
    assert replay["rows"][0]["volume"] == 1234.0
    assert replay["rows"][0]["amount"] == 123456.0
    cold, checked = _cold(case, cache.path)
    assert checked["receipt_chain"]["count"] == 1
    record = cold.read_historical_source_receipts()[0]
    assert record["evidence"] == case.transport.bodies[0]
    receipt = HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    assert receipt.instrument_id == "CN.BJ.920001"
    assert receipt.symbol == _CODE
    assert receipt.source_available_at is None
    assert receipt.rights_status == "RIGHTS_UNKNOWN"
    assert receipt.as_dict()["query"] == case.transport.calls[0]
    parsed = tushare.parse_tushare_daily_response(
        record["evidence"], symbol=_SYMBOL, start=_DAY, end=_DAY,
        retrieved_at=receipt.acquired_at_end,
    )
    assert parsed["rows"][0]["open"] == Decimal("10.123456789123")
    assert type(parsed["rows"][0]["open"]) is Decimal
    assert parsed["rows"][0]["volume"] == Decimal("1234.00")
    assert parsed["rows"][0]["amount"] == Decimal("123456.000")
    assert tuple(parsed["source_row_sha256"]) == receipt.source_row_sha256
    assert len(cold.read_daily_bars(_CODE, _DAY, _DAY, "raw")) == 1


def test_multiple_ranges_keep_each_original_segment_and_public_results_have_no_bytes(captured_source):
    case = captured_source
    public = _service(case)
    _no_private_material(public)
    path = case.root / "data" / "backtest" / "segmented-run" / "history-cache.sqlite3"
    cache = case.cache(path)
    cache.initialize_storage()
    provider = BacktestHistoryProvider(
        cache, source="TUSHARE", configured_settings=case.settings, clock=lambda: _AT,
    )
    first, last = "2023-11-17", "2025-01-01"
    second = (date.fromisoformat(first) + timedelta(days=366)).isoformat()
    cache_symbol = "600000.SH"
    result = provider.fetch_daily(cache_symbol, first, last, "raw", expected_dates=(first, second))
    assert result["source"] == "NETWORK"
    assert [row["date"] for row in result["rows"]] == [first, second]
    assert result["source_receipt"]["response_evidence"]["receipt_count"] == 2
    _no_private_material(result)
    cold, checked = _cold(case, path)
    records = cold.read_historical_source_receipts()
    assert checked["receipt_chain"]["count"] == len(records) == 2
    assert [row["evidence"] for row in records] == case.transport.bodies[1:]
    assert [row["receipt"]["query"] for row in records] == case.transport.calls[1:]
    assert records[1]["previous_digest"] == records[0]["chain_digest"]
    assert records[0]["receipt"]["end_date"] == (date.fromisoformat(second) - timedelta(days=1)).isoformat()
    assert records[1]["receipt"]["begin_date"] == second
    assert {record["receipt"]["symbol"] for record in records} == {cache_symbol}
    assert len(cold.read_daily_bars(cache_symbol, first, last, "raw")) == 2
    assert cold.read_daily_bars("600000", first, last, "raw") == ()


def test_original_nine_prefix_inference_preserves_lowercase_provider_cache_key(captured_source):
    case = captured_source
    path = case.root / "data" / "backtest" / "nine-prefix-run" / "history-cache.sqlite3"
    cache = case.cache(path)
    cache.initialize_storage()
    provider = BacktestHistoryProvider(cache, source="TUSHARE", configured_settings=case.settings)
    result = provider.fetch_daily("900901.sh", _DAY, _DAY, "raw", expected_dates=(_DAY,))
    assert result["source"] == "NETWORK"
    assert case.transport.calls[0]["params"]["ts_code"] == "900901.SH"
    cold, checked = _cold(case, path)
    assert checked["receipt_chain"]["count"] == 1
    receipt = cold.read_historical_source_receipts()[0]["receipt"]
    assert receipt["symbol"] == "900901.sh"
    assert receipt["instrument_id"] == "CN.SH.900901"
    assert len(cold.read_daily_bars("900901.sh", _DAY, _DAY, "raw")) == 1
    assert cold.read_daily_bars("900901.SH", _DAY, _DAY, "raw") == ()
    assert cold.read_daily_bars("900901", _DAY, _DAY, "raw") == ()


def _rehash_outer_record(record):
    receipt = record["receipt"]
    receipt["evidence_sha256"] = hashlib.sha256(record["evidence"]).hexdigest()
    record["evidence_sha256"] = receipt["evidence_sha256"]
    receipt["query_digest"] = hashlib.sha256(canonical_json_bytes(receipt["query"])).hexdigest()
    request = _request_body(**{name: receipt[name] for name in (
        "provider_id", "provider_contract_id", "adapter_version", "upstream", "symbol",
        "instrument_id", "begin_date", "end_date", "adjustment", "query",
    )})
    receipt["request_digest"] = hashlib.sha256(canonical_json_bytes(request)).hexdigest()
    record["receipt_digest"] = hashlib.sha256(canonical_json_bytes(receipt)).hexdigest()
    envelope = {
        "schema_id": SOURCE_RECEIPT_CHAIN_SCHEMA, "sequence": record["sequence"],
        "previous_digest": record["previous_digest"], "receipt": receipt, "row_links": record["row_links"],
    }
    record["chain_digest"] = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
    # Establish that this is a semantic counterexample, not a stale outer hash.
    assert verify_chain_record(
        sequence=record["sequence"], previous_digest=record["previous_digest"],
        receipt_json=canonical_json_bytes(receipt).decode(), evidence_bytes=record["evidence"],
        evidence_sha256=record["evidence_sha256"], receipt_digest=record["chain_digest"],
        expected_sequence=1, expected_previous_digest=None,
        row_links_json=canonical_json_bytes(record["row_links"]).decode(),
    ) == receipt


def _insert_adversarial_copy(case, record, row, name):
    # New empty test-owned DB, initialized by its original owner. INSERT is
    # sufficient; no original row/receipt or append-only trigger is modified.
    path = case.root / "data" / "backtest" / ("corrupt-" + name) / "history-cache.sqlite3"
    copy_cache = case.cache(path)
    copy_cache.initialize_storage()
    with sqlite3.connect(path) as connection:
        original_schema = BacktestHistoryCache._schema_object_inventory(connection)
        triggers = {item[1] for item in original_schema if item[0] == "trigger"}
        assert {"historical_source_receipts_no_update", "historical_source_receipts_no_delete"} <= triggers
        assert connection.execute("SELECT COUNT(*) FROM daily_bars").fetchone()[0] == 0
        connection.execute(
            "INSERT INTO daily_bars (symbol,date,adjust,open,high,low,close,volume,amount,provider_id,fetched_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (_CODE, row["date"], "raw", *(row[field] for field in (
                "open", "high", "low", "close", "volume", "amount", "provider_id", "fetched_at",
            ))),
        )
        connection.execute(
            "INSERT INTO historical_source_receipts "
            "(sequence,receipt_digest,previous_digest,chain_digest,receipt_json,evidence,evidence_sha256,row_links_json) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (record["sequence"], record["receipt_digest"], record["previous_digest"], record["chain_digest"],
             canonical_json_bytes(record["receipt"]).decode(), record["evidence"], record["evidence_sha256"],
             canonical_json_bytes(record["row_links"]).decode()),
        )
        assert BacktestHistoryCache._schema_object_inventory(connection) == original_schema
    return path


@pytest.mark.parametrize("mutation", ["body_wrong_symbol", "source_hash", "correlated_normalized", "wrong_query"])
def test_cold_rejects_semantic_tampering_after_all_outer_hashes_are_recomputed(captured_source, mutation):
    case = captured_source
    _service(case)
    original = case.cache()
    record = deepcopy(original.read_historical_source_receipts()[0])
    row = dict(original.read_daily_bars(_CODE, _DAY, _DAY, "raw")[0])
    if mutation == "body_wrong_symbol":
        document = json.loads(record["evidence"])
        code_index = document["data"]["fields"].index("ts_code")
        document["data"]["items"][0][code_index] = "600000.SH"
        record["evidence"] = json.dumps(document, separators=(",", ":")).encode()
    elif mutation == "source_hash":
        record["receipt"]["source_row_sha256"][0] = "0" * 64
        record["row_links"][0]["source_row_sha256"] = "0" * 64
    elif mutation == "correlated_normalized":
        row["close"] = 10.75
        incoming = record["row_links"][0]["incoming_row"]
        incoming["close"] = row["close"]
        digest = cache_row_set_sha256([incoming], symbol=_CODE, adjustment="raw")
        record["receipt"]["normalized_row_set_sha256"] = digest
        record["row_links"][0]["incoming_row_sha256"] = digest
        record["row_links"][0]["stored_row_sha256"] = digest
    else:
        record["receipt"]["query"]["params"]["ts_code"] = "600000.SH"
    _rehash_outer_record(record)
    expected = {
        "body_wrong_symbol": "HISTORICAL_RECEIPT_SOURCE_EVIDENCE_INVALID",
        "source_hash": "HISTORICAL_RECEIPT_SOURCE_ROW_BINDING_INVALID",
        "correlated_normalized": "HISTORICAL_RECEIPT_CACHE_BINDING_INVALID",
        "wrong_query": "HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID",
    }[mutation]
    with pytest.raises(HistoricalSourceReceiptError) as invalid_receipt:
        HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    assert invalid_receipt.value.code == expected
    forged_path = _insert_adversarial_copy(case, record, row, mutation)
    with sqlite3.connect(forged_path.as_uri() + "?mode=ro", uri=True) as connection:
        with pytest.raises(BacktestHistoryCacheError) as refused:
            BacktestHistoryCache.verify_readonly_connection(connection)
    assert refused.value.code == expected
    with pytest.raises(BacktestHistoryCacheError) as invalid_cold:
        case.cache(forged_path, read_only=True).read_historical_source_receipts()
    assert invalid_cold.value.code == expected
    assert original.verify_historical_source_receipts()["count"] == 1
    assert original.read_daily_bars(_CODE, _DAY, _DAY, "raw")[0]["close"] == float("10.500000000007")


@pytest.mark.parametrize("unsafe", ["token_echo", "secret_key", "url_key"])
def test_sensitive_whole_response_is_rejected_before_any_cache_publication(captured_source, unsafe):
    case = captured_source
    case.transport.unsafe = unsafe
    with pytest.raises(ConfiguredHistoryError) as refused:
        _service(case)
    assert refused.value.code == "TUSHARE_RESPONSE_SENSITIVE_DATA"
    assert _TOKEN not in str(refused.value)
    assert len(case.transport.calls) == 1
    assert not configured_history_cache_path(case.root, "TUSHARE").exists()


def test_legacy_injected_adapter_keeps_rows_and_explicit_missing_response_evidence(captured_source):
    case = captured_source

    class LegacyAdapter:
        def fetch_daily(self, symbol, start, end, *, adjust):
            assert (symbol, start, end, adjust) == (_SYMBOL, _DAY, _DAY, "raw")
            return {
                "rows": [{"date": _DAY, "open": 10, "high": 11, "low": 9,
                          "close": 10.5, "volume": 1200, "amount": 12600,
                          "provider_id": "TUSHARE", "fetched_at": _AT}],
                "source": {"provider_id": "TUSHARE", "upstream": "TUSHARE_PRO",
                           "provider_contract_id": "tushare_daily_history"},
                "missing": [],
            }

    public = _service(case, adapter_factory=lambda *_args: LegacyAdapter())
    assert public["cache_status"] == "STORED"
    assert public["source"]["response_evidence"] == {
        "status": "RAW_RESPONSE_UNAVAILABLE", "receipt_count": 0,
        "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
    }
    _no_private_material(public)
    cold, checked = _cold(case, configured_history_cache_path(case.root, "TUSHARE"))
    assert len(cold.read_daily_bars(_CODE, _DAY, _DAY, "raw")) == 1
    assert cold.read_historical_source_receipts() == ()
    assert checked["receipt_chain"]["count"] == 0
    assert case.transport.calls == []


def test_runner_cache_hit_copies_segment_bodies_and_reports_public_hash_trace(
    captured_source, isolated_profile_lease_factory,
):
    case = captured_source
    first, last = "2023-11-17", "2025-01-01"
    second = (date.fromisoformat(first) + timedelta(days=366)).isoformat()
    first_end = (date.fromisoformat(second) - timedelta(days=1)).isoformat()
    for begin, end in ((first, first_end), (second, last)):
        public = _service(case, symbol="600000.SH", start=begin, end=end)
        assert public["source"]["response_evidence"]["receipt_count"] == 1
    saved = case.cache()
    saved_records = saved.read_historical_source_receipts()
    assert len(saved_records) == len(case.transport.calls) == 2
    # The original Runner also prepares qfq. Controlled factors are already
    # present in its original factor store, so this test sends no factor HTTP.
    saved.write_adjustment_factors("600000", [
        {"date": day, "adj_factor": "1", "provider_id": "TUSHARE",
         "fetched_at": _AT, "upstream": "TUSHARE_PRO", "api_name": "adj_factor",
         "contract_id": "tushare_adj_factor", "provider_contract_id": "tushare_adj_factor",
         "retrieved_at": _AT}
        for day in (first, second)
    ])
    profile = case.root / "backtest" / "controlled-ts-receipt-copy"
    run_lease = isolated_profile_lease_factory(profile)
    assert run_lease is not case.lease
    mixed = BacktestHistoryCache(profile / "history-cache.sqlite3", profile_lease=run_lease)
    local_path = profile / "source-cache" / "TUSHARE" / "history-cache.sqlite3"
    runner = BacktestRunner(data_root=case.root, profile_lease=case.lease)
    recorded = {}
    try:
        mixed.initialize_storage()
        gaps = runner._fetch_history_source_chain(
            profile=profile, lease=run_lease, cache=mixed, settings=case.settings,
            provider_id="TUSHARE", symbols=("600000.SH",), begin=first, end=last,
            expected_dates=(first, second), note=lambda **changes: recorded.update(changes),
        )
        assert gaps == []
        assert len(case.transport.calls) == 2
        assert [row["date"] for row in mixed.read_daily_bars("600000", first, last, "raw")] == [first, second]
        cold = BacktestHistoryCache(
            local_path, profile_lease=run_lease, provider_id="TUSHARE", read_only=True,
        )
        try:
            with sqlite3.connect(local_path.as_uri() + "?mode=ro", uri=True) as connection:
                verified = BacktestHistoryCache.verify_readonly_connection(connection)
            records = cold.read_historical_source_receipts()
            assert verified["receipt_chain"]["count"] == len(records) == 2
            assert [item["evidence"] for item in records] == case.transport.bodies
            assert [item["receipt_digest"] for item in records] == [
                item["receipt_digest"] for item in saved_records
            ]
            assert [item["receipt"]["query"] for item in records] == case.transport.calls
            assert saved.read_historical_source_receipts() == saved_records
            public = runner.build_report_body({
                "backtest_id": "controlled-ts-receipt-copy", "data_binding_id": "TUSHARE",
                "start_date": first, "end_date": last, **recorded,
            })
            raw = next(item for item in public["history_source_chain"] if item["adjustment"] == "raw")
            attempt, = raw["source_chain"]["attempts"]
            summary = attempt["source_receipt"]
            assert summary["response_evidence"] == {
                "status": "RAW_RESPONSE_RENORMALIZED", "receipt_count": 2,
                "selected_row_count": 2, "verified_row_count": 2,
                "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
            }
            assert summary["selected_dates"] == [first, second]
            assert summary["unverified_dates"] == []
            traces = summary["receipts"]
            assert len(traces) == 2
            for trace, record, day in zip(traces, records, (first, second), strict=True):
                assert trace["receipt_sequence"] == record["sequence"]
                assert trace["receipt_digest"] == record["receipt_digest"]
                assert trace["chain_digest"] == record["chain_digest"]
                assert trace["evidence_sha256"] == hashlib.sha256(record["evidence"]).hexdigest()
                assert trace["request_digest"] == record["receipt"]["request_digest"]
                assert trace["selected_dates"] == [day]
                assert "query" not in trace and "row_dates" not in trace
            _no_private_material(public)
        finally:
            cold.close()
    finally:
        mixed.close()


class _RangeTransport(_Transport):
    """Low HTTP seam returning at most three real daily source rows."""

    def __init__(self):
        super().__init__()
        self.close_overrides = {}

    def __call__(self, url, body, timeout):
        response = super().__call__(url, body, timeout)
        params = self.calls[-1]["params"]
        first = datetime.strptime(params["start_date"], "%Y%m%d").date()
        last = datetime.strptime(params["end_date"], "%Y%m%d").date()
        assert 0 <= (last - first).days <= 2
        document = json.loads(response.body)
        fields = document["data"]["fields"]
        items = []
        for offset in range((last - first).days + 1):
            day = first + timedelta(days=offset)
            row = json.loads(_response_body(params["ts_code"], day.strftime("%Y%m%d")))["data"]["items"][0]
            if day.isoformat() in self.close_overrides:
                row[fields.index("close")] = self.close_overrides[day.isoformat()]
            items.append(row)
        document["data"]["items"] = items
        raw = json.dumps(document, separators=(",", ":")).encode()
        self.bodies[-1] = raw
        return tushare.TushareTransportResponse(200, response.headers, raw)


def test_subset_copy_keeps_whole_supporting_receipt_and_strict_replay_winners(captured_source, monkeypatch):
    case = captured_source
    case.transport = transport = _RangeTransport()
    monkeypatch.setattr(tushare, "_default_transport", transport)
    first, middle, last = "2026-10-14", "2026-10-15", "2026-10-16"
    unrelated = "2026-10-02"
    _service(case, start=first, end=first)
    transport.close_overrides[first] = 10.25
    _service(case, start=first, end=last)
    _service(case, start=unrelated, end=unrelated)
    saved = case.cache()
    saved_records = saved.read_historical_source_receipts()
    assert len(saved_records) == len(transport.calls) == 3
    wide = saved_records[1]
    assert wide["row_links"][0]["cache_disposition"] == "CONFLICT_IGNORED"
    source_winner = saved.read_daily_bars(_CODE, first, first, "raw")[0]
    assert source_winner["close"] == float("10.500000000007")
    path = case.root / "data" / "backtest" / "subset-support" / "history-cache.sqlite3"
    target = case.cache(path)
    target.initialize_storage()
    target_winner = {**saved.read_daily_bars(_CODE, middle, middle, "raw")[0], "close": 10.75}
    assert target.write_daily_bars(_CODE, "raw", [target_winner])["written"] == 1
    copied = target.copy_tushare_source_evidence(saved, _CODE, middle, middle)
    assert copied["selected_receipt_count"] == 1
    assert copied["support_row_count"] == 3
    assert copied["linked_requested_dates"] == []
    assert copied["unlinked_requested_dates"] == [middle]
    _no_private_material(copied)
    cold, checked = _cold(case, path)
    assert checked["receipt_chain"]["count"] == 1
    record, = cold.read_historical_source_receipts()
    assert record["receipt_digest"] == wide["receipt_digest"]
    assert record["evidence"] == wide["evidence"] == transport.bodies[1]
    assert record["receipt"]["begin_date"] == first
    assert record["receipt"]["end_date"] == last
    assert record["receipt"]["row_dates"] == [first, middle, last]
    assert [row["date"] for row in cold.read_daily_bars(_CODE, unrelated, last, "raw")] == [first, middle, last]
    assert cold.read_daily_bars(_CODE, first, first, "raw")[0] == source_winner
    assert cold.read_daily_bars(_CODE, middle, middle, "raw")[0] == target_winner
    assert {link["date"] for link in record["row_links"] if link["cache_disposition"] == "CONFLICT_IGNORED"} == {first, middle}
    assert saved.read_historical_source_receipts() == saved_records

    provider = BacktestHistoryProvider(cold, source="TUSHARE", configured_settings=case.settings)
    selected = provider.fetch_daily(_CODE, middle, middle, "raw", expected_dates=(middle,))
    assert selected["source"] == "CACHE_ONLY"
    assert [row["date"] for row in selected["rows"]] == [middle]
    sliced = provider.replay_view(_CODE, middle, (middle, last), adjust="raw")
    assert [row["date"] for row in sliced["rows"]] == [middle]
    assert sliced["future_leak"] is not None
    assert sliced["source_lineage"]["rows"][0]["status"] == "CONFLICT_ONLY"
    mixed = BacktestHistoryCache(path.parent / "mixed.sqlite3", profile_lease=case.lease)
    try:
        mixed.initialize_storage()
        chain = BacktestHistorySourceChain(
            mixed, primary_source="TUSHARE", source_caches={"TUSHARE": cold},
            settings=case.settings,
        )
        chained = chain.fetch_daily(_CODE, middle, middle, "raw", expected_dates=(middle,))
        summary = chained["source_chain"]["attempts"][0]["source_receipt"]
        assert summary["response_evidence"] == {
            "status": "RAW_RESPONSE_UNAVAILABLE", "receipt_count": 0,
            "selected_row_count": 1, "verified_row_count": 0,
            "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
        }
        assert summary["selected_dates"] == summary["unverified_dates"] == [middle]
        assert summary["receipts"] == []
        _no_private_material(chained)
    finally:
        mixed.close()
    clock = {"at": datetime.fromisoformat(middle + "T09:30:00+08:00")}
    replay = ReplayCacheMarketProvider(cold, (_SYMBOL,), lambda: clock["at"])
    before_close = replay.fetch_daily((_SYMBOL,), begin=first, end=last)
    assert [row.trade_date.isoformat() for row in before_close] == [first]
    clock["at"] = datetime.fromisoformat(middle + "T17:00:00+08:00")
    visible = replay.fetch_daily((_SYMBOL,), begin=middle, end=middle)
    assert [row.trade_date.isoformat() for row in visible] == [middle]
    assert visible[0].close == Decimal("10.75")
    assert len(transport.calls) == 3


def test_single_source_support_rows_do_not_require_out_of_range_factors(
    captured_source, monkeypatch, isolated_profile_lease_factory,
):
    case = captured_source
    case.transport = transport = _RangeTransport()
    monkeypatch.setattr(tushare, "_default_transport", transport)
    first, middle, last = "2026-10-14", "2026-10-15", "2026-10-16"
    synthetic_received_at = datetime.fromisoformat("2026-10-13T16:00:00+08:00")

    class _SyntheticDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return synthetic_received_at.replace(tzinfo=None)
            return synthetic_received_at.astimezone(tz)

    with monkeypatch.context() as capture_patch:
        capture_patch.setattr(tushare, "datetime", _SyntheticDateTime)
        _service(case, start=first, end=last)
    saved = case.cache()
    profile = case.root / "backtest" / "controlled-ts-factor-window"
    run_lease = isolated_profile_lease_factory(profile)
    assert run_lease is not case.lease
    stores = []

    def run_cache(name, *, read_only=False):
        cache = BacktestHistoryCache(
            profile / name / "history-cache.sqlite3", profile_lease=run_lease,
            provider_id="TUSHARE", read_only=read_only,
        )
        stores.append(cache)
        return cache

    factors = [
        {"date": day, "adj_factor": value, "provider_id": "TUSHARE",
         "fetched_at": synthetic_received_at.isoformat(), "upstream": "TUSHARE_PRO", "api_name": "adj_factor",
         "contract_id": "tushare_adj_factor", "provider_contract_id": "tushare_adj_factor",
         "retrieved_at": synthetic_received_at.isoformat()}
        for day, value in ((middle, "2"), (last, "4"))
    ]
    try:
        for name, selected_factors in (("complete", factors), ("missing-in-range", factors[1:])):
            target = run_cache(name)
            target.initialize_storage()
            copied = target.copy_tushare_source_evidence(saved, _CODE, middle, last)
            assert copied["selected_receipt_count"] == 1
            assert copied["support_row_count"] == 3
            target.write_adjustment_factors(_CODE, selected_factors)
            assert target.read_adjustment_factors(_CODE, first, first) == ()
        cold = run_cache("complete", read_only=True)
        record, = cold.read_historical_source_receipts()
        assert record["evidence"] == transport.bodies[0]
        assert record["receipt"]["row_dates"] == [first, middle, last]
        assert [row["date"] for row in cold.read_daily_bars(_CODE, first, last, "raw")] == [first, middle, last]
        clock = {"at": datetime.fromisoformat(middle + "T17:00:00+08:00")}
        provider = make_replay_adapter_factory(
            cold, symbols=(_SYMBOL,), clock=lambda: clock["at"], lease=run_lease,
            history_date_range=(middle, last),
        )()
        raw_close = Decimal(str(cold.read_daily_bars(_CODE, middle, middle, "raw")[0]["close"]))
        # Requesting the wider supporting window must not widen the frozen
        # consumer range or make its first day's missing factor an error.
        current = provider.fetch_daily((_SYMBOL,), begin=first, end=last, adjusted=True)
        assert [row.trade_date.isoformat() for row in current] == [middle]
        assert current[0].close == raw_close
        # The last-day factor exists in SQLite but becomes an anchor only
        # after that day is visible to the original replay clock.
        clock["at"] = datetime.fromisoformat(last + "T17:00:00+08:00")
        later = provider.fetch_daily((_SYMBOL,), begin=first, end=last, adjusted=True)
        assert [row.trade_date.isoformat() for row in later] == [middle, last]
        assert later[0].close == raw_close / Decimal(2)
        assert later[1].close == raw_close
        chain_cache = BacktestHistoryCache(profile / "chain.sqlite3", profile_lease=run_lease)
        stores.append(chain_cache)
        chain_cache.initialize_storage()
        native = BacktestHistoryCache(profile / "native.sqlite3", profile_lease=run_lease, provider_id="EFINANCE")
        stores.append(native)
        native.initialize_storage()
        mixed_provider = make_replay_adapter_factory(
            chain_cache, symbols=(_SYMBOL,), clock=lambda: clock["at"], lease=run_lease,
            history_date_range=(middle, last), history_expected_dates=(middle, last),
            source_receipt_cache_paths={
                "EFINANCE": ((native.path, run_lease),),
                "TUSHARE": ((cold.path, run_lease),),
            },
            adjustment_factor_cache=cold,
        )()
        exclusive = mixed_provider.fetch_daily((_SYMBOL,), begin=middle, end=last, adjusted=True)
        assert [row.provider_id for row in exclusive] == ["TUSHARE", "TUSHARE"]
        assert [row.close for row in exclusive] == [row.close for row in later]

        def native_qfq(*args, **kwargs):
            return [{
                "\u80a1\u7968\u4ee3\u7801": _CODE, "\u65e5\u671f": middle, "\u5f00\u76d8": 20.0,
                "\u6700\u9ad8": 21.0, "\u6700\u4f4e": 19.0, "\u6536\u76d8": 20.0,
                "\u6210\u4ea4\u91cf": 10.0, "\u6210\u4ea4\u989d": 20000.0,
            }]
        BacktestHistoryProvider(
            native, source="EFINANCE", clock=lambda: datetime.fromisoformat(middle + "T18:00:00+08:00"),
            transport=SimpleNamespace(stock=SimpleNamespace(get_quote_history=native_qfq)),
        ).fetch_daily(_CODE, middle, middle, "qfq")
        chain_cache.write_daily_bars(_CODE, "qfq", native.read_daily_bars(_CODE, middle, middle, "qfq"))
        with pytest.raises(FreeMarketDataError) as partial_native:
            mixed_provider.fetch_daily((_SYMBOL,), begin=middle, end=last, adjusted=True)
        assert partial_native.value.code == "FREE_DATA_EMPTY"
        assert last in str(partial_native.value)

        missing = make_replay_adapter_factory(
            run_cache("missing-in-range", read_only=True), symbols=(_SYMBOL,),
            clock=lambda: clock["at"], lease=run_lease, history_date_range=(middle, last),
        )()
        with pytest.raises(FreeMarketDataError) as refused:
            missing.fetch_daily((_SYMBOL,), begin=first, end=last, adjusted=True)
        assert refused.value.code == "TUSHARE_ADJUSTMENT_FACTOR_MISSING"
        assert len(transport.calls) == 1
    finally:
        for cache in reversed(stores):
            cache.close()
