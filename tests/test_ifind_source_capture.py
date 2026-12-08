"""Controlled iFinD response evidence without promoting incomplete daily bars."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest

import aq_next.data.ifind_history as ifind
import aq_next.data.tushare_history as tushare
from aq_next.backtest_runner import BacktestRunner, ReplayCacheMarketProvider
from aq_next.data.backtest_history_cache import BacktestHistoryCache, BacktestHistoryCacheError
from aq_next.data.backtest_history_providers import (
    BacktestHistoryDataGapError,
    BacktestHistoryProvider,
    BacktestHistoryProviderError,
)
from aq_next.data.backtest_history_source_chain import BacktestHistorySourceChain, BacktestHistorySourceChainError
from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    configured_history_cache_path,
    configured_history_fetch,
    write_configured_history_result,
)
from aq_next.data.historical_source_receipts import (
    HistoricalSourceFetchReceipt,
    HistoricalSourceReceiptError,
    SOURCE_RECEIPT_CHAIN_SCHEMA,
    _request_body,
    cache_row_set_sha256,
    canonical_json_bytes,
    validate_ifind_daily_receipt,
    verify_chain_record,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.trading_calendar import GRADE_SYNTHETIC_TEST, build_calendar
from aq_next.providers.secret_store import ProtectedSecretStore


_ACCESS = "controlled-only-ifind-issued-access-secret"
_REFRESH = "controlled-only-ifind-refresh-secret"
_DAY = "2026-10-16"
_AT = "2026-10-25T01:00:00+00:00"
_SYMBOL = "600000.SH"
_CODE = "600000"


def _daily_body(symbol=_SYMBOL):
    # Whitespace, field order and numeric tokens are source bytes, not a
    # serialization reconstructed from the transport's decoded Mapping.
    return (
        ' { "tables" : [{"table":{"close":[10.500000000007],'
        '"low":[9.500000000009],"high":[11.000000000001],'
        '"open":[10.123456789123]},"time":["' + _DAY + '"],'
        '"thscode":"' + symbol + '"}], "errmsg":"success", "errorcode":0 }\n'
    ).encode()


class _StreamingResponse:
    status_code = 200

    def __init__(self, body):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_content(self, *, chunk_size):
        assert chunk_size == 65_536
        yield self.body[:31]
        yield b""
        yield self.body[31:]


class _Wire:
    def __init__(self):
        self.calls = []
        self.daily_body = _daily_body()
        self.history_data_body = _daily_body()
        self.token_body = json.dumps({"errorcode": 0, "data": {"access_token": _ACCESS}}).encode()

    def session(self):
        wire = self

        class Session:
            trust_env = True

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def post(self, url, *, headers, json, timeout, verify, allow_redirects, stream):
                assert self.trust_env is False
                assert verify is True and allow_redirects is False and stream is True
                assert 0 < timeout <= ifind.MAX_TIMEOUT_SECONDS
                if url == ifind.BASE_URL + ifind.TOKEN_PATH:
                    assert headers["refresh_token"] == _REFRESH
                    assert "access_token" not in headers
                    assert json == {}
                    raw = wire.token_body
                    path = ifind.TOKEN_PATH
                else:
                    assert url in {ifind.BASE_URL + ifind.HISTORY_PATH, ifind.BASE_URL + "/history_data"}
                    assert headers["access_token"] == _ACCESS
                    assert "refresh_token" not in headers
                    path = url.removeprefix(ifind.BASE_URL)
                    raw = wire.history_data_body if path == "/history_data" else wire.daily_body
                wire.calls.append({"path": path, "query": deepcopy(json)})
                return _StreamingResponse(raw)

        return Session()


@pytest.fixture
def captured_ifind(tmp_path, monkeypatch, isolated_profile_lease_factory):
    protected = {}

    def save(store, value):
        protected[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-ifind-protected-store")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: protected.get(str(store.path), ""))
    for name in ("IFIND_ACCESS_TOKEN", "IFIND_REFRESH_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    import requests

    wire = _Wire()
    monkeypatch.setattr(requests, "Session", wire.session)
    lease = isolated_profile_lease_factory(tmp_path)
    settings = DataSourceSettings(tmp_path, profile_lease=lease)

    def configure(auth_mode):
        settings.save({
            "provider_id": "IFIND", "auth_mode": auth_mode,
            "credentials": {auth_mode: _ACCESS if auth_mode == "access_token" else _REFRESH},
        })

    configure("refresh_token")
    caches = []

    def cache(path=None, *, read_only=False, owner=None):
        result = BacktestHistoryCache(
            path or configured_history_cache_path(tmp_path, "IFIND"),
            profile_lease=owner or lease, provider_id="IFIND", read_only=read_only,
        )
        caches.append(result)
        return result

    yield SimpleNamespace(root=tmp_path, lease=lease, settings=settings, wire=wire, cache=cache, configure=configure)
    for item in reversed(caches):
        item.close()


def _service(case, *, symbol=_SYMBOL, adapter_factory=None):
    return configured_history_fetch(
        {"provider_id": "IFIND", "symbol": symbol, "start": _DAY, "end": _DAY, "adjust": "raw"},
        profile_root=case.root, profile_lease=case.lease,
        adapter_factory=adapter_factory, clock=lambda: _AT,
    )


def _public_only(value):
    assert not isinstance(value, (bytes, bytearray, HistoricalSourceFetchReceipt))
    if isinstance(value, dict):
        assert not {"_source_fetch_receipts", "evidence_bytes", "body_base64", "raw_body", "headers"}.intersection(value)
        for child in value.values():
            _public_only(child)
    elif isinstance(value, (tuple, list)):
        for child in value:
            _public_only(child)
    rendered = json.dumps(value)
    assert _ACCESS not in rendered and _REFRESH not in rendered


def _cold(case, path=None, *, owner=None):
    selected = path or configured_history_cache_path(case.root, "IFIND")
    cold = case.cache(selected, read_only=True, owner=owner)
    with sqlite3.connect(selected.as_uri() + "?mode=ro", uri=True) as connection:
        checked = BacktestHistoryCache.verify_readonly_connection(connection)
    return cold, checked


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
    record["chain_digest"] = hashlib.sha256(canonical_json_bytes({
        "schema_id": SOURCE_RECEIPT_CHAIN_SCHEMA, "sequence": record["sequence"],
        "previous_digest": record["previous_digest"], "receipt": receipt, "row_links": record["row_links"],
    })).hexdigest()
    assert verify_chain_record(
        sequence=record["sequence"], previous_digest=record["previous_digest"],
        receipt_json=canonical_json_bytes(receipt).decode(), evidence_bytes=record["evidence"],
        evidence_sha256=record["evidence_sha256"], receipt_digest=record["chain_digest"],
        expected_sequence=1, expected_previous_digest=None,
        row_links_json=canonical_json_bytes(record["row_links"]).decode(),
    ) == receipt


def _insert_adversarial_copy(case, record, name):
    path = case.root / "data" / "backtest" / ("ifind-corrupt-" + name) / "history-cache.sqlite3"
    target = case.cache(path)
    target.initialize_storage()
    with sqlite3.connect(path) as connection:
        schema = BacktestHistoryCache._schema_object_inventory(connection)
        triggers = {entry[1] for entry in schema if entry[0] == "trigger"}
        assert {"historical_source_receipts_no_update", "historical_source_receipts_no_delete"} <= triggers
        assert connection.execute("SELECT COUNT(*) FROM historical_source_receipts").fetchone()[0] == 0
        connection.execute(
            "INSERT INTO historical_source_receipts "
            "(sequence,receipt_digest,previous_digest,chain_digest,receipt_json,evidence,evidence_sha256,row_links_json) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (record["sequence"], record["receipt_digest"], record["previous_digest"], record["chain_digest"],
             canonical_json_bytes(record["receipt"]).decode(), record["evidence"], record["evidence_sha256"],
             canonical_json_bytes(record["row_links"]).decode()),
        )
        assert connection.execute("SELECT COUNT(*) FROM daily_bars").fetchone()[0] == 0
        assert BacktestHistoryCache._schema_object_inventory(connection) == schema
    return path


@pytest.mark.parametrize("auth_mode", ["access_token", "refresh_token"])
def test_original_requests_transport_retains_daily_bytes_only_with_units_gap(captured_ifind, auth_mode):
    case = captured_ifind
    case.configure(auth_mode)
    public = _service(case)
    expected_paths = ([ifind.TOKEN_PATH] if auth_mode == "refresh_token" else []) + [ifind.HISTORY_PATH]
    assert [call["path"] for call in case.wire.calls] == expected_paths
    assert public["cache_status"] == "NOT_STORED"
    assert public["cache_reason_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert public["cache"]["written"] == 0
    assert len(public["rows"]) == 1
    assert public["rows"][0]["volume"] is public["rows"][0]["amount"] is None
    assert public["source"]["response_evidence"] == {
        "status": "OHLC_RESPONSE_REPARSED_UNITS_UNVERIFIED", "receipt_count": 1,
        "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
    }
    _public_only(public)
    cold, checked = _cold(case)
    assert checked["receipt_chain"]["count"] == 1
    record, = cold.read_historical_source_receipts()
    assert record["evidence"] == case.wire.daily_body
    assert record["evidence"] != case.wire.token_body
    assert record["row_links"] == []
    receipt = HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    assert receipt.outcome == "SCHEMA_ERROR"
    assert receipt.error_code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert receipt.error_type == "UNVERIFIED_UNITS"
    assert receipt.row_dates == (_DAY,)
    assert receipt.normalized_row_set_sha256 is None
    assert receipt.source_available_at is None
    assert receipt.rights_status == "RIGHTS_UNKNOWN"
    assert receipt.as_dict()["query"] == case.wire.calls[-1]["query"]
    assert receipt.as_dict()["query"] == {
        "codes": _SYMBOL, "indicators": "open,high,low,close",
        "startdate": _DAY, "enddate": _DAY,
        "functionpara": {"Interval": "D", "CPS": 1, "Fill": "Omit", "Currency": "YSHB"},
    }
    parsed = ifind.parse_ifind_daily_response(
        record["evidence"], symbol=_SYMBOL, start=_DAY, end=_DAY,
        retrieved_at=receipt.acquired_at_end,
    )
    assert parsed["rows"][0]["open"] == Decimal("10.123456789123")
    assert parsed["rows"][0]["volume"] is parsed["rows"][0]["amount"] is None
    assert tuple(parsed["source_row_sha256"]) == receipt.source_row_sha256
    assert cold.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()
    stored_bytes = cold.path.read_bytes()
    assert _ACCESS.encode() not in stored_bytes and _REFRESH.encode() not in stored_bytes
    assert case.wire.token_body not in stored_bytes
    refused = BacktestHistoryProvider(cold, source="IFIND", configured_settings=case.settings).fetch_daily(
        _CODE, _DAY, _DAY, "raw", expected_dates=(_DAY,),
    )
    assert refused["rows"] == []
    assert refused["provider_error"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert refused["source_receipt"]["response_evidence"]["eligible_daily_row_count"] == 0
    assert [call["path"] for call in case.wire.calls] == expected_paths


@pytest.mark.parametrize("mutation", ["body_wrong_symbol", "source_hash", "wrong_query"])
def test_ifind_cold_rejects_semantic_tampering_with_recomputed_outer_hashes(captured_ifind, mutation):
    case = captured_ifind
    _service(case)
    original = case.cache()
    record = deepcopy(original.read_historical_source_receipts()[0])
    if mutation == "body_wrong_symbol":
        body = json.loads(record["evidence"])
        body["tables"][0]["thscode"] = "000001.SZ"
        record["evidence"] = json.dumps(body, separators=(",", ":")).encode()
    elif mutation == "source_hash":
        record["receipt"]["source_row_sha256"][0] = "0" * 64
    else:
        record["receipt"]["query"]["codes"] = "000001.SZ"
    _rehash_outer_record(record)
    expected = {
        "body_wrong_symbol": "HISTORICAL_RECEIPT_SOURCE_EVIDENCE_INVALID",
        "source_hash": "HISTORICAL_RECEIPT_SOURCE_ROW_BINDING_INVALID",
        "wrong_query": "HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID",
    }[mutation]
    with pytest.raises(HistoricalSourceReceiptError) as invalid:
        HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    assert invalid.value.code == expected
    path = _insert_adversarial_copy(case, record, mutation)
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        with pytest.raises(BacktestHistoryCacheError) as refused:
            BacktestHistoryCache.verify_readonly_connection(connection)
    assert refused.value.code == expected
    with pytest.raises(BacktestHistoryCacheError) as invalid_cold:
        case.cache(path, read_only=True).read_historical_source_receipts()
    assert invalid_cold.value.code == expected
    assert original.verify_historical_source_receipts()["count"] == 1
    assert original.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()


@pytest.mark.parametrize("unsafe", ["actual_tokens", "url_key"])
def test_sensitive_ifind_daily_response_is_not_archived(captured_ifind, unsafe):
    case = captured_ifind
    body = json.loads(case.wire.daily_body)
    if unsafe == "actual_tokens":
        body["debug"] = _ACCESS + " " + _REFRESH
    else:
        body["debug"] = {"https://invalid.example/secret-path": "synthetic-only"}
    case.wire.daily_body = json.dumps(body, separators=(",", ":")).encode()
    public = _service(case)
    assert public["rows"] == []
    assert public["source"]["status"] == "IFIND_RESPONSE_SENSITIVE_DATA"
    assert any(row["code"] == "IFIND_RESPONSE_SENSITIVE_DATA" for row in public["missing"])
    assert public["source"]["response_evidence"]["status"] == "RAW_RESPONSE_UNAVAILABLE"
    assert public["source"]["response_evidence"]["receipt_count"] == 0
    assert public["source_receipts"] == []
    assert not configured_history_cache_path(case.root, "IFIND").exists()
    assert [call["path"] for call in case.wire.calls] == [ifind.TOKEN_PATH, ifind.HISTORY_PATH]
    _public_only(public)


def test_legacy_mapping_transport_does_not_fabricate_original_ifind_bytes(captured_ifind):
    case = captured_ifind
    calls = []

    class MappingTransport:
        def post(self, url, **_kwargs):
            calls.append(url)
            if url == ifind.BASE_URL + ifind.TOKEN_PATH:
                return json.loads(case.wire.token_body)
            assert url == ifind.BASE_URL + ifind.HISTORY_PATH
            return json.loads(case.wire.daily_body)

    def original_adapter(provider_id, config, credentials):
        assert provider_id == "IFIND"
        return ifind.IfindHistoryAdapter(config, credentials, transport=MappingTransport())

    public = _service(case, adapter_factory=original_adapter)
    assert len(public["rows"]) == 1
    assert public["rows"][0]["volume"] is public["rows"][0]["amount"] is None
    assert public["cache_reason_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert public["source"]["response_evidence"] == {
        "status": "RAW_RESPONSE_UNAVAILABLE", "receipt_count": 0,
        "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
    }
    assert public["source_receipts"] == []
    assert len(calls) == 2 and case.wire.calls == []
    assert not configured_history_cache_path(case.root, "IFIND").exists()
    _public_only(public)


def test_ifind_beijing_gap_precedes_even_refresh_token_wire(captured_ifind):
    case = captured_ifind
    public = _service(case, symbol="920001.BJ")
    assert public["rows"] == []
    assert any(row["code"] == "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED" for row in public["missing"])
    assert public["source"]["response_evidence"]["receipt_count"] == 0
    assert public["source_receipts"] == []
    assert case.wire.calls == []
    assert not configured_history_cache_path(case.root, "IFIND").exists()
    _public_only(public)


def test_original_runner_failure_copies_ifind_evidence_and_reports_units_gap(
    captured_ifind, isolated_profile_lease_factory,
):
    case = captured_ifind
    _service(case)
    original = case.cache()
    saved = original.read_historical_source_receipts()
    profile = case.root / "backtest" / "controlled-ifind-failure-copy"
    run_lease = isolated_profile_lease_factory(profile)
    assert run_lease is not case.lease
    mixed = BacktestHistoryCache(profile / "history-cache.sqlite3", profile_lease=run_lease)
    runner = BacktestRunner(data_root=case.root, profile_lease=case.lease)
    recorded = {}
    try:
        mixed.initialize_storage()
        with pytest.raises(BacktestHistoryDataGapError):
            runner._fetch_history_source_chain(
                profile=profile, lease=run_lease, cache=mixed, settings=case.settings,
                provider_id="IFIND", symbols=(_SYMBOL,), begin=_DAY, end=_DAY,
                expected_dates=(_DAY,), note=lambda **changes: recorded.update(changes),
            )
        assert mixed.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()
        assert mixed.read_historical_source_receipts() == ()
        local_path = profile / "source-cache" / "IFIND" / "history-cache.sqlite3"
        cold, checked = _cold(case, local_path, owner=run_lease)
        assert checked["receipt_chain"]["count"] == 1
        record, = cold.read_historical_source_receipts()
        assert record["evidence"] == saved[0]["evidence"] == case.wire.daily_body
        assert record["receipt_digest"] == saved[0]["receipt_digest"]
        assert record["row_links"] == []
        assert cold.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()
        public = runner.build_report_body({
            "backtest_id": "controlled-ifind-failure-copy", "data_binding_id": "IFIND",
            "start_date": _DAY, "end_date": _DAY, "status": "FAILED", **recorded,
        })
        raw = next(item for item in public["history_source_chain"] if item["adjustment"] == "raw")
        attempt, = raw["source_chain"]["attempts"]
        assert attempt["error_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        assert attempt["row_count"] == 0
        summary = attempt["source_receipt"]
        assert summary["response_evidence"] == {
            "status": "OHLC_RESPONSE_REPARSED_UNITS_UNVERIFIED", "receipt_count": 1,
            "observed_ohlc_row_count": 1, "eligible_daily_row_count": 0,
            "rights_status": "RIGHTS_UNKNOWN", "source_authenticity": "UNVERIFIED",
        }
        trace, = summary["receipts"]
        assert trace["receipt_digest"] == record["receipt_digest"]
        assert trace["chain_digest"] == record["chain_digest"]
        assert trace["evidence_sha256"] == hashlib.sha256(record["evidence"]).hexdigest()
        assert trace["outcome"] == "SCHEMA_ERROR"
        assert trace["error_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        assert trace["observed_dates"] == [_DAY]
        assert "query" not in trace
        assert public["data_gap"]
        assert original.read_historical_source_receipts() == saved
        assert [call["path"] for call in case.wire.calls] == [ifind.TOKEN_PATH, ifind.HISTORY_PATH]
        _public_only(public)
    finally:
        mixed.close()


def test_ifind_empty_response_preserves_exact_body_without_daily_rows(captured_ifind):
    case = captured_ifind
    case.wire.daily_body = b' { "errorcode":0, "tables":[], "errmsg":"success" }\n'
    public = _service(case)
    assert public["rows"] == []
    assert public["cache_status"] == "NOT_STORED"
    assert public["cache_reason_code"] == "NO_COMPLETE_DAILY_ROWS"
    assert public["source"]["response_evidence"]["status"] == "EMPTY_RESPONSE_REPARSED"
    assert public["source"]["response_evidence"]["receipt_count"] == 1
    cold, checked = _cold(case)
    assert checked["receipt_chain"]["count"] == 1
    record, = cold.read_historical_source_receipts()
    assert record["evidence"] == case.wire.daily_body
    assert record["row_links"] == []
    receipt = HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    assert receipt.outcome == "EMPTY_RESPONSE"
    assert receipt.row_dates == receipt.source_row_sha256 == ()
    assert receipt.error_code is receipt.error_type is receipt.normalized_row_set_sha256 is None
    assert cold.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()
    _public_only(public)


def test_ifind_units_gap_cannot_be_promoted_to_success_or_complete_daily_rows(captured_ifind):
    case = captured_ifind
    public = _service(case)
    cache = case.cache()
    record, = cache.read_historical_source_receipts()
    receipt = HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    validate_ifind_daily_receipt(receipt, public["rows"])
    fabricated_rows = [{**row, "volume": 0.0, "amount": 0.0} for row in public["rows"]]
    with pytest.raises(HistoricalSourceReceiptError) as invented_units:
        validate_ifind_daily_receipt(receipt, fabricated_rows)
    assert invented_units.value.code == "HISTORICAL_RECEIPT_CACHE_BINDING_INVALID"
    promoted = replace(
        receipt, outcome="SUCCESS", error_code=None, error_type=None,
        coverage_observation="ROWS_RETURNED_RANGE_UNASSESSED",
        normalized_row_set_sha256=cache_row_set_sha256(fabricated_rows, symbol=_CODE, adjustment="raw"),
    )
    forged = deepcopy(record)
    forged["receipt"] = promoted.as_dict()
    _rehash_outer_record(forged)
    with pytest.raises(HistoricalSourceReceiptError) as invalid:
        HistoricalSourceFetchReceipt.from_record(forged["receipt"], evidence_bytes=forged["evidence"])
    assert invalid.value.code == "HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID"
    with pytest.raises(BacktestHistoryCacheError) as rejected_success:
        cache.write_historical_fetch(promoted, fabricated_rows)
    assert rejected_success.value.code == "HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID"
    with pytest.raises(BacktestHistoryCacheError) as incomplete_rows:
        cache.write_historical_fetch(receipt, public["rows"])
    assert incomplete_rows.value.code == "BACKTEST_HISTORY_SOURCE_RECEIPT_ROW_INVALID"
    assert cache.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()
    assert cache.read_historical_source_receipts() == (record,)


def test_single_source_runner_publishes_both_ifind_diagnostics_and_date_gaps(captured_ifind):
    case = captured_ifind
    symbols = ("600000.SH", "000001.SZ")
    original_bodies = {}
    for symbol in symbols:
        case.wire.daily_body = original_bodies[symbol] = _daily_body(symbol)
        public = _service(case, symbol=symbol)
        assert public["cache_reason_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    saved = case.cache()
    original_records = saved.read_historical_source_receipts()
    assert len(original_records) == 2
    calls_before_run = deepcopy(case.wire.calls)
    assert len(calls_before_run) == 4
    assert case.settings.history_fallback_binding("IFIND")["configured_sources"] == []
    days = ("2026-10-12", "2026-10-13", "2026-10-14", "2026-10-15", _DAY)
    calendar = build_calendar(
        days=days, market="CN-SH-SZ", calendar_id="controlled-ifind-gap-report@1",
        source="CONTROLLED_SYNTHETIC", source_grade=GRADE_SYNTHETIC_TEST, acquired_at=_AT,
    )
    assembly_calls, model_calls = [], []

    def forbidden_assembly(**_kwargs):
        assembly_calls.append(True)
        pytest.fail("ineligible iFinD bars must fail before application assembly")

    def forbidden_model(*_args, **_kwargs):
        model_calls.append(True)
        pytest.fail("ineligible iFinD bars must fail before model construction")

    runner = BacktestRunner(
        data_root=case.root, profile_lease=case.lease,
        today_provider=lambda: date(2026, 10, 25), calendar_factory=lambda: calendar,
        assembly_builder=forbidden_assembly, budget_client_factory=forbidden_model,
    )
    submitted = runner.submit(
        symbols=symbols, start_date=days[0], end_date=days[-1],
        initial_cash="10000.00", clock_speed=7200, data_binding_id="IFIND",
    )
    backtest_id = submitted["backtest_id"]
    result = runner.run(backtest_id)
    assert result["status"] == "FAILED"
    assert result["failure_code"] == "BACKTEST_DATA_GAP"
    profile = runner.profile_path(backtest_id)
    assert profile != case.root
    assert not (profile / "paper.sqlite3").exists()
    assert assembly_calls == model_calls == []
    assert case.wire.calls == calls_before_run

    # Read the completed, original report artifact rather than constructing
    # a replacement report from a manually assembled entry.
    report = runner.report(backtest_id)
    assert report["status"] == "FAILED"
    assert report["failure_code"] == "BACKTEST_DATA_GAP"
    assert len(report["data_gap"]) == len(symbols) * len(days)
    assert {(gap["symbol"], gap["date"]) for gap in report["data_gap"]} == {
        (symbol[:6], day) for symbol in symbols for day in days
    }
    assert all(gap["reason"] for gap in report["data_gap"])
    resolutions = {row["symbol"]: row for row in report["history_source_chain"]}
    assert set(resolutions) == set(symbols)
    with case.lease.operation(), case.lease.child_profile_operation(profile) as run_lease:
        assert run_lease is not case.lease
        cold = BacktestHistoryCache(
            profile / "history-cache.sqlite3", profile_lease=run_lease,
            provider_id="IFIND", read_only=True,
        )
        try:
            records = cold.read_historical_source_receipts()
            assert len(records) == cold.verify_historical_source_receipts()["count"] == 2
            by_symbol = {record["receipt"]["query"]["codes"]: record for record in records}
            assert set(by_symbol) == set(symbols)
            for symbol in symbols:
                record = by_symbol[symbol]
                assert record["evidence"] == original_bodies[symbol]
                assert record["row_links"] == []
                assert record["receipt"]["outcome"] == "SCHEMA_ERROR"
                assert cold.read_daily_bars(symbol[:6], days[0], days[-1], "raw") == ()
                resolution = resolutions[symbol]
                assert resolution["adjustment"] == "raw"
                attempt, = resolution["source_chain"]["attempts"]
                assert attempt["error_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
                assert attempt["row_count"] == 0
                summary = attempt["source_receipt"]
                assert summary["response_evidence"]["status"] == "OHLC_RESPONSE_REPARSED_UNITS_UNVERIFIED"
                assert summary["response_evidence"]["eligible_daily_row_count"] == 0
                trace, = summary["receipts"]
                assert trace["receipt_digest"] == record["receipt_digest"]
                assert trace["chain_digest"] == record["chain_digest"]
                assert trace["evidence_sha256"] == hashlib.sha256(original_bodies[symbol]).hexdigest()
                assert trace["request_digest"] == record["receipt"]["request_digest"]
                assert trace["observed_dates"] == [_DAY]
        finally:
            cold.close()
    entry = runner._read_entry(profile)
    assert entry["research_calls"] == entry["days_done"] == 0
    assert saved.read_historical_source_receipts() == original_records
    assert case.wire.calls == calls_before_run
    _public_only(report)


def _legacy_complete_rows(days, *, provider_id="IFIND", price=42):
    return [
        {"date": day, "open": price, "high": price + 1, "low": price - 1,
         "close": price, "volume": 1000, "amount": price * 1000,
         "provider_id": provider_id, "fetched_at": _AT}
        for day in days
    ]


def test_legacy_ifind_complete_cache_is_ineligible_without_mutating_stored_rows(captured_ifind):
    case = captured_ifind
    _service(case)
    cache = case.cache()
    days = ("2026-10-15", _DAY)
    assert cache.write_daily_bars(_CODE, "raw", _legacy_complete_rows(days))["written"] == 2
    stored = cache.read_daily_bars(_CODE, days[0], days[-1], "raw")
    records = cache.read_historical_source_receipts()
    calls = deepcopy(case.wire.calls)
    provider = BacktestHistoryProvider(cache, source="IFIND", configured_settings=case.settings)
    result = provider.fetch_daily(
        _CODE, days[0], days[-1], "raw", expected_dates=days,
    )
    assert result["rows"] == []
    assert result["covered"] is False and result["cache_empty"] is True
    assert result["provider_error"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert result["gaps"] == [
        {"symbol": _CODE, "date": day, "reason": "UNCOVERED"} for day in days
    ]
    assert result["source_receipt"]["response_evidence"]["eligible_daily_row_count"] == 0
    assert result["source_receipt"]["receipts"][0]["receipt_digest"] == records[0]["receipt_digest"]
    with pytest.raises(BacktestHistoryProviderError) as refused_view:
        provider.replay_view(_CODE, days[-1], (days[0], days[-1]))
    assert refused_view.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    replay = ReplayCacheMarketProvider(cache, (_SYMBOL,), lambda: datetime.fromisoformat(_DAY + "T17:00:00+08:00"))
    with pytest.raises(FreeMarketDataError) as refused:
        replay.fetch_daily((_SYMBOL,), begin=days[0], end=days[-1])
    assert refused.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert cache.read_daily_bars(_CODE, days[0], days[-1], "raw") == stored
    assert cache.read_historical_source_receipts() == records
    assert case.wire.calls == calls
    _public_only(result)


@pytest.mark.parametrize("expected_dates", [(_DAY,), None], ids=["known_dates", "no_expected_dates"])
def test_ifind_legacy_primary_uses_original_tushare_cache_fallback(captured_ifind, monkeypatch, expected_dates):
    case = captured_ifind
    _service(case)
    primary = case.cache()
    primary.write_daily_bars(_CODE, "raw", _legacy_complete_rows((_DAY,)))
    original_rows = primary.read_daily_bars(_CODE, _DAY, _DAY, "raw")
    original_records = primary.read_historical_source_receipts()
    calls = deepcopy(case.wire.calls)
    case.settings.save({"provider_id": "TUSHARE", "credentials": {"token": "controlled-only-tushare-backup-secret"}})
    case.settings.save({"provider_id": "IFIND", "history_fallback_sources": ["TUSHARE"]})
    assert case.settings.history_fallback_binding("IFIND")["ready_sources"] == ["TUSHARE"]
    backup_wire = []

    def unexpected_backup_wire(*_args, **_kwargs):
        backup_wire.append(True)
        pytest.fail("complete original TuShare cache must not request HTTP")

    monkeypatch.setattr(tushare, "_default_transport", unexpected_backup_wire)
    backup = BacktestHistoryCache(
        configured_history_cache_path(case.root, "TUSHARE"),
        profile_lease=case.lease, provider_id="TUSHARE",
    )
    mixed = BacktestHistoryCache(case.root / "controlled-fallback" / "history-cache.sqlite3", profile_lease=case.lease)
    try:
        backup.initialize_storage()
        backup.write_daily_bars(_CODE, "raw", _legacy_complete_rows((_DAY,), provider_id="TUSHARE", price=13))
        backup_rows = backup.read_daily_bars(_CODE, _DAY, _DAY, "raw")
        mixed.initialize_storage()
        chain = BacktestHistorySourceChain(
            mixed, primary_source="IFIND", source_caches={"IFIND": primary, "TUSHARE": backup},
            settings=case.settings,
        )
        result = chain.fetch_daily(_CODE, _DAY, _DAY, "raw", expected_dates=expected_dates)
        assert result["covered"] is True and result["gaps"] == []
        assert result["fallback"] is True
        assert tuple(result["rows"]) == backup_rows
        assert {row["provider_id"] for row in result["rows"]} == {"TUSHARE"}
        first, second = result["source_chain"]["attempts"]
        assert first["provider_id"] == "IFIND" and first["row_count"] == 0
        assert first["error_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        assert first["source_receipt"]["response_evidence"]["eligible_daily_row_count"] == 0
        assert second["provider_id"] == "TUSHARE" and second["row_count"] == 1
        assert second["error_code"] is None
        assert set(result["source_chain"]["normalized_units"]) == {"TUSHARE"}
        assert mixed.read_daily_bars(_CODE, _DAY, _DAY, "raw") == backup_rows
        assert primary.read_daily_bars(_CODE, _DAY, _DAY, "raw") == original_rows
        assert primary.read_historical_source_receipts() == original_records
        assert backup_wire == [] and case.wire.calls == calls
        _public_only(result)
    finally:
        mixed.close()
        backup.close()


def test_single_source_runner_does_not_copy_legacy_ifind_daily_bars(captured_ifind):
    case = captured_ifind
    _service(case)
    days = ("2026-10-12", "2026-10-13", "2026-10-14", "2026-10-15", _DAY)
    saved = case.cache()
    assert saved.write_daily_bars(_CODE, "raw", _legacy_complete_rows(days))["written"] == len(days)
    original_rows = saved.read_daily_bars(_CODE, days[0], days[-1], "raw")
    original_records = saved.read_historical_source_receipts()
    calls = deepcopy(case.wire.calls)
    calendar = build_calendar(
        days=days, market="CN-SH-SZ", calendar_id="controlled-ifind-legacy-refusal@1",
        source="CONTROLLED_SYNTHETIC", source_grade=GRADE_SYNTHETIC_TEST, acquired_at=_AT,
    )
    forbidden_calls = []

    def forbidden_execution(*_args, **_kwargs):
        forbidden_calls.append(True)
        pytest.fail("legacy iFinD bars must not reach assembly or a model")

    runner = BacktestRunner(
        data_root=case.root, profile_lease=case.lease,
        today_provider=lambda: date(2026, 10, 25), calendar_factory=lambda: calendar,
        assembly_builder=forbidden_execution, budget_client_factory=forbidden_execution,
    )
    submitted = runner.submit(
        symbols=(_SYMBOL,), start_date=days[0], end_date=days[-1], initial_cash="10000.00",
        clock_speed=7200, data_binding_id="IFIND",
    )
    result = runner.run(submitted["backtest_id"])
    assert result["status"] == "FAILED" and result["failure_code"] == "BACKTEST_DATA_GAP"
    report = runner.report(submitted["backtest_id"])
    assert {(gap["symbol"], gap["date"]) for gap in report["data_gap"]} == {(_CODE, day) for day in days}
    attempt, = report["history_source_chain"][0]["source_chain"]["attempts"]
    assert attempt["error_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert attempt["row_count"] == 0
    trace, = attempt["source_receipt"]["receipts"]
    assert trace["receipt_digest"] == original_records[0]["receipt_digest"]
    assert trace["evidence_sha256"] == hashlib.sha256(case.wire.daily_body).hexdigest()
    profile = runner.profile_path(submitted["backtest_id"])
    with case.lease.operation(), case.lease.child_profile_operation(profile) as run_lease:
        cold = BacktestHistoryCache(
            profile / "history-cache.sqlite3", profile_lease=run_lease,
            provider_id="IFIND", read_only=True,
        )
        try:
            assert cold.read_daily_bars(_CODE, days[0], days[-1], "raw") == ()
            record, = cold.read_historical_source_receipts()
            assert record["evidence"] == original_records[0]["evidence"]
            assert record["row_links"] == []
        finally:
            cold.close()
    assert forbidden_calls == []
    assert not (profile / "paper.sqlite3").exists()
    assert saved.read_daily_bars(_CODE, days[0], days[-1], "raw") == original_rows
    assert saved.read_historical_source_receipts() == original_records
    assert case.wire.calls == calls
    _public_only(report)


def test_polluted_mixed_cache_ifind_rows_refuse_source_chain_and_replay_without_deletion(captured_ifind):
    case = captured_ifind
    _service(case)
    primary = case.cache()
    calls = deepcopy(case.wire.calls)
    mixed = BacktestHistoryCache(case.root / "controlled-polluted" / "history-cache.sqlite3", profile_lease=case.lease)
    try:
        mixed.initialize_storage()
        mixed.write_daily_bars(_CODE, "raw", _legacy_complete_rows((_DAY,)))
        stored = mixed.read_daily_bars(_CODE, _DAY, _DAY, "raw")
        chain = BacktestHistorySourceChain(
            mixed, primary_source="IFIND", source_caches={"IFIND": primary}, settings=case.settings,
        )
        with pytest.raises(BacktestHistorySourceChainError) as refused_chain:
            chain.fetch_daily(_CODE, _DAY, _DAY, "raw", expected_dates=(_DAY,))
        assert refused_chain.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        replay = ReplayCacheMarketProvider(
            mixed, (_SYMBOL,), lambda: datetime.fromisoformat(_DAY + "T17:00:00+08:00"),
        )
        with pytest.raises(FreeMarketDataError) as refused_replay:
            replay.fetch_daily((_SYMBOL,), begin=_DAY, end=_DAY)
        assert refused_replay.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        generic = BacktestHistoryProvider(mixed, source="EFINANCE")
        with pytest.raises(BacktestHistoryProviderError) as refused_view:
            generic.replay_view(_CODE, _DAY, (_DAY, _DAY))
        assert refused_view.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        assert mixed.read_daily_bars(_CODE, _DAY, _DAY, "raw") == stored
        assert mixed.read_historical_source_receipts() == ()
        assert primary.verify_historical_source_receipts()["count"] == 1
        assert case.wire.calls == calls
    finally:
        mixed.close()


def test_legacy_ifind_numeric_units_are_rejected_at_service_and_writer_boundaries(captured_ifind):
    case = captured_ifind
    complete_rows = _legacy_complete_rows((_DAY,), price=13)

    class LegacyCompleteAdapter:
        def fetch_daily(self, symbol, start, end, *, adjust):
            assert (symbol, start, end, adjust) == (_SYMBOL, _DAY, _DAY, "raw")
            # Negative producer-contract input: the fixed QuantAPI adapter
            # has never established units for these injected numeric fields.
            return {
                "rows": deepcopy(complete_rows),
                "source": {"provider_id": "IFIND", "status": "AVAILABLE"},
                "missing": [],
            }

    with pytest.raises(ConfiguredHistoryError) as service_refusal:
        _service(case, adapter_factory=lambda *_args: LegacyCompleteAdapter())
    assert service_refusal.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert not configured_history_cache_path(case.root, "IFIND").exists()
    seed = case.cache(case.root / "controlled-writer-boundary" / "history-cache.sqlite3")
    seed.initialize_storage()
    seed.write_daily_bars(_CODE, "raw", _legacy_complete_rows((_DAY,)))
    stored_rows = seed.read_daily_bars(_CODE, _DAY, _DAY, "raw")
    stored_bytes = seed.path.read_bytes()
    result = {
        "provider_id": "IFIND", "symbol": _SYMBOL, "cache_symbol": _CODE,
        "adjust": "raw", "rows": complete_rows,
    }
    with pytest.raises(ConfiguredHistoryError) as writer_refusal:
        write_configured_history_result(seed, result)
    assert writer_refusal.value.code == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert seed.path.read_bytes() == stored_bytes
    assert seed.read_daily_bars(_CODE, _DAY, _DAY, "raw") == stored_rows
    assert seed.read_historical_source_receipts() == ()
    assert case.wire.calls == []


def _history_data_query():
    return {"reqBody": {
        "codes": _SYMBOL, "indicators": "open,high,low,close",
        "startdate": _DAY, "enddate": _DAY,
        "functionpara": {"Interval": "D", "Fill": "Omit", "Currency": "YSHB"},
    }}


def _history_data_body(*, echo=None):
    selected = _history_data_query() if echo is None else echo
    return _daily_body().rstrip()[:-1] + b', "inputParams":' + json.dumps(selected).encode() + b"}\n"


@pytest.mark.parametrize("auth_mode", ["access_token", "refresh_token"])
def test_history_data_saved_protocol_preserves_both_contracts_through_runner_report(captured_ifind, auth_mode):
    case = captured_ifind
    case.configure(auth_mode)
    _service(case)
    saved = case.cache()
    old_record, = saved.read_historical_source_receipts()
    assert old_record["receipt"]["provider_contract_id"] == "ifind_daily_history"
    assert old_record["receipt"]["query"]["functionpara"]["CPS"] == 1
    case.settings.save({"provider_id": "IFIND", "history_protocol": "history_data"})
    case.wire.history_data_body = _history_data_body()
    public = _service(case)
    assert public["cache_status"] == "NOT_STORED"
    assert public["cache_reason_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert public["source"]["history_protocol"] == "history_data"
    assert public["source"]["contract_id"] == "ifind_history_data"
    assert public["source"]["upstream"] == "THS_QUANTAPI_HISTORY_DATA"
    assert public["source"]["adjust_parameter"] == {}
    expected_paths = ([ifind.TOKEN_PATH] if auth_mode == "refresh_token" else []) + [ifind.HISTORY_PATH]
    expected_paths += ([ifind.TOKEN_PATH] if auth_mode == "refresh_token" else []) + ["/history_data"]
    assert [call["path"] for call in case.wire.calls] == expected_paths
    assert case.wire.calls[-1]["query"] == _history_data_query()
    cold, checked = _cold(case)
    records = cold.read_historical_source_receipts()
    assert checked["receipt_chain"]["count"] == 2
    assert records[0] == old_record
    assert records[0]["evidence"] == case.wire.daily_body
    new = records[1]
    assert new["evidence"] == case.wire.history_data_body
    assert (new["receipt"]["provider_contract_id"], new["receipt"]["adapter_version"], new["receipt"]["upstream"]) == (
        "ifind_history_data", "AQN-IFIND-HISTORY-DATA/1", "THS_QUANTAPI_HISTORY_DATA",
    )
    assert new["receipt"]["query"] == _history_data_query()
    assert "CPS" not in new["receipt"]["query"]["reqBody"]["functionpara"]
    assert new["receipt"]["outcome"] == "SCHEMA_ERROR" and new["row_links"] == []
    assert new["previous_digest"] == old_record["chain_digest"]
    assert cold.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()
    parsed = ifind.parse_ifind_daily_response(
        new["evidence"], symbol=_SYMBOL, start=_DAY, end=_DAY,
        retrieved_at=new["receipt"]["acquired_at_end"], history_protocol="history_data",
    )
    assert parsed["rows"][0]["open"] == Decimal("10.123456789123")
    assert parsed["rows"][0]["volume"] is parsed["rows"][0]["amount"] is None
    assert tuple(parsed["source_row_sha256"]) == tuple(new["receipt"]["source_row_sha256"])
    assert _ACCESS.encode() not in cold.path.read_bytes() and _REFRESH.encode() not in cold.path.read_bytes()
    assert case.wire.token_body not in cold.path.read_bytes()
    calls = deepcopy(case.wire.calls)
    days = ("2026-10-12", "2026-10-13", "2026-10-14", "2026-10-15", _DAY)
    calendar = build_calendar(
        days=days, market="CN-SH-SZ", calendar_id="controlled-ifind-dual-contract@1",
        source="CONTROLLED_SYNTHETIC", source_grade=GRADE_SYNTHETIC_TEST, acquired_at=_AT,
    )
    runner = BacktestRunner(
        data_root=case.root, profile_lease=case.lease, today_provider=lambda: date(2026, 10, 25),
        calendar_factory=lambda: calendar,
        assembly_builder=lambda **_kwargs: pytest.fail("diagnostic-only history cannot reach assembly"),
    )
    submitted = runner.submit(
        symbols=(_SYMBOL,), start_date=days[0], end_date=days[-1], initial_cash="10000.00",
        clock_speed=7200, data_binding_id="IFIND",
    )
    assert runner.run(submitted["backtest_id"])["failure_code"] == "BACKTEST_DATA_GAP"
    report = runner.report(submitted["backtest_id"])
    summary = report["history_source_chain"][0]["source_chain"]["attempts"][0]["source_receipt"]
    assert summary["provider_contract_id"] is summary["upstream"] is summary["history_protocol"] is None
    assert [group["provider_contract_id"] for group in summary["contracts"]] == ["ifind_daily_history", "ifind_history_data"]
    for group, protocol, record in zip(summary["contracts"], ("cmd_history_quotation", "history_data"), records, strict=True):
        assert group["history_protocol"] == protocol
        assert group["adapter_version"] == record["receipt"]["adapter_version"]
        assert group["upstream"] == record["receipt"]["upstream"]
        assert group["receipt_count"] == 1 and group["observed_dates"] == [_DAY]
    assert summary["response_evidence"]["receipt_count"] == 2
    assert summary["response_evidence"]["eligible_daily_row_count"] == 0
    traces = {trace["provider_contract_id"]: trace for trace in summary["receipts"]}
    profile = runner.profile_path(submitted["backtest_id"])
    with case.lease.operation(), case.lease.child_profile_operation(profile) as run_lease:
        copied = BacktestHistoryCache(profile / "history-cache.sqlite3", profile_lease=run_lease, provider_id="IFIND", read_only=True)
        try:
            copied_records = copied.read_historical_source_receipts()
            assert [item["evidence"] for item in copied_records] == [item["evidence"] for item in records]
            for record in copied_records:
                trace = traces[record["receipt"]["provider_contract_id"]]
                assert trace["receipt_digest"] == record["receipt_digest"]
                assert trace["chain_digest"] == record["chain_digest"]
                assert trace["evidence_sha256"] == hashlib.sha256(record["evidence"]).hexdigest()
            assert copied.read_daily_bars(_CODE, days[0], days[-1], "raw") == ()
        finally:
            copied.close()
    assert saved.read_historical_source_receipts() == records
    assert case.wire.calls == calls
    _public_only(public)
    _public_only(report)


def test_ifind_history_protocol_settings_roundtrip_rejects_invalid_types_and_other_providers(captured_ifind):
    case = captured_ifind
    before = case.settings.protected_history_binding("IFIND")
    assert before["config"]["history_protocol"] == "cmd_history_quotation"
    for protocol, contract in (("history_data", "ifind_history_data"), ("cmd_history_quotation", "ifind_daily_history")):
        public = case.settings.save({"provider_id": "IFIND", "history_protocol": protocol})
        assert public["history_protocol"] == protocol
        assert public["history_protocols"] == ["cmd_history_quotation", "history_data"]
        assert public["provider_contract_id"] == contract
        reloaded = DataSourceSettings(case.root, profile_lease=case.lease)
        listed = next(item for item in reloaded.list() if item["provider_id"] == "IFIND")
        assert listed["history_protocol"] == protocol
        assert listed["history_protocols"] == ["cmd_history_quotation", "history_data"]
        assert listed["provider_contract_id"] == contract
        binding = reloaded.protected_history_binding("IFIND")
        assert binding["config"]["history_protocol"] == protocol
        assert binding["config"]["provider_contract_id"] == contract
        assert binding["credentials"] == before["credentials"]
        _public_only(public)
    for invalid in (None, True, 1, {}, [], "history-data"):
        with pytest.raises(ValueError, match="IFIND_HISTORY_PROTOCOL_UNSUPPORTED"):
            case.settings.save({"provider_id": "IFIND", "history_protocol": invalid})
    for provider_id in ("TUSHARE", "EFINANCE", "CUSTOM_REST"):
        with pytest.raises(ValueError, match="DATA_SOURCE_REQUEST_INVALID"):
            case.settings.save({"provider_id": provider_id, "history_protocol": "history_data"})
    assert case.settings.protected_history_binding("IFIND")["config"]["history_protocol"] == "cmd_history_quotation"
    assert case.wire.calls == []


def test_history_data_adjustment_beijing_and_unknown_protocol_refuse_before_token_wire(captured_ifind):
    case = captured_ifind
    case.settings.save({"provider_id": "IFIND", "history_protocol": "history_data"})
    binding = case.settings.protected_history_binding("IFIND")
    adapter = ifind.IfindHistoryAdapter(binding["config"], binding["credentials"])
    with pytest.raises(ifind.IfindHistoryError) as adjusted:
        adapter.fetch_daily(_SYMBOL, _DAY, _DAY, adjust="qfq")
    assert adjusted.value.code == "IFIND_ADJUSTMENT_UNSUPPORTED"
    public = _service(case, symbol="920001.BJ")
    assert public["rows"] == []
    assert any(item["code"] == "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED" for item in public["missing"])
    with pytest.raises(ifind.IfindHistoryError) as invalid:
        ifind.IfindHistoryAdapter({**binding["config"], "history_protocol": "not-a-protocol"}, binding["credentials"])
    assert invalid.value.code == "IFIND_HISTORY_PROTOCOL_UNSUPPORTED"
    assert case.wire.calls == []
    assert not configured_history_cache_path(case.root, "IFIND").exists()


@pytest.mark.parametrize("mutation", ["new_cps", "flat_query", "mixed_identity"])
def test_history_data_cold_rejects_cross_protocol_shapes_after_rehash(captured_ifind, mutation):
    case = captured_ifind
    case.settings.save({"provider_id": "IFIND", "history_protocol": "history_data"})
    case.wire.history_data_body = _history_data_body()
    _service(case)
    original = case.cache()
    record = deepcopy(original.read_historical_source_receipts()[0])
    if mutation == "new_cps":
        record["receipt"]["query"]["reqBody"]["functionpara"]["CPS"] = 1
    elif mutation == "flat_query":
        record["receipt"]["query"] = record["receipt"]["query"]["reqBody"]
    else:
        record["receipt"]["adapter_version"] = "AQN-IFIND-DAILY/1"
        record["receipt"]["upstream"] = "THS_QUANTAPI_CMD_HISTORY_QUOTATION"
    _rehash_outer_record(record)
    expected = "HISTORICAL_RECEIPT_SOURCE_MISMATCH" if mutation == "mixed_identity" else "HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID"
    with pytest.raises(HistoricalSourceReceiptError) as invalid:
        HistoricalSourceFetchReceipt.from_record(record["receipt"], evidence_bytes=record["evidence"])
    assert invalid.value.code == expected
    path = _insert_adversarial_copy(case, record, "protocol-" + mutation)
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        with pytest.raises(BacktestHistoryCacheError) as refused:
            BacktestHistoryCache.verify_readonly_connection(connection)
    assert refused.value.code == expected
    assert original.verify_historical_source_receipts()["count"] == 1
    assert original.read_daily_bars(_CODE, _DAY, _DAY, "raw") == ()


def test_history_data_non_raw_inputparams_rejects_whole_response(captured_ifind):
    case = captured_ifind
    case.settings.save({"provider_id": "IFIND", "history_protocol": "history_data"})
    echo = _history_data_query()
    echo["reqBody"]["functionpara"]["CPS"] = 2
    case.wire.history_data_body = _history_data_body(echo=echo)
    with pytest.raises(ifind.IfindHistoryError) as invalid:
        ifind.parse_ifind_daily_response(
            case.wire.history_data_body, symbol=_SYMBOL, start=_DAY, end=_DAY,
            retrieved_at=_AT, history_protocol="history_data",
        )
    assert invalid.value.code == "IFIND_RESPONSE_REQUEST_MISMATCH"
    public = _service(case)
    assert public["rows"] == []
    assert public["source"]["status"] == "IFIND_RESPONSE_REQUEST_MISMATCH"
    assert public["source_receipts"] == []
    assert not configured_history_cache_path(case.root, "IFIND").exists()
    _public_only(public)


@pytest.mark.parametrize("mismatch", ["metadata", "receipt"])
def test_selected_history_data_rejects_injected_legacy_identity(captured_ifind, mismatch):
    case = captured_ifind
    if mismatch == "metadata":
        case.settings.save({"provider_id": "IFIND", "history_protocol": "history_data"})
        case.wire.history_data_body = _history_data_body()
    binding = case.settings.protected_history_binding("IFIND")
    response = ifind.IfindHistoryAdapter(binding["config"], binding["credentials"]).fetch_daily(_SYMBOL, _DAY, _DAY)
    assert len(response["_source_fetch_receipts"]) == 1
    if mismatch == "metadata":
        response["source"].update(ifind.history_protocol_contract("cmd_history_quotation"))
    else:
        response["source"].update(ifind.history_protocol_contract("history_data"))
        case.settings.save({"provider_id": "IFIND", "history_protocol": "history_data"})
    calls = deepcopy(case.wire.calls)

    class ReturningAdapter:
        def fetch_daily(self, symbol, start, end, *, adjust):
            assert (symbol, start, end, adjust) == (_SYMBOL, _DAY, _DAY, "raw")
            return deepcopy(response)

    with pytest.raises(ConfiguredHistoryError) as refused:
        _service(case, adapter_factory=lambda *_args: ReturningAdapter())
    expected = "CONFIGURED_HISTORY_SOURCE_MISMATCH" if mismatch == "metadata" else "IFIND_SOURCE_EVIDENCE_INVALID"
    assert refused.value.code == expected
    assert not configured_history_cache_path(case.root, "IFIND").exists()
    assert case.wire.calls == calls
