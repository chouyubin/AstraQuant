import json
import pytest

from test_data_source_revision import revision_store, save_source
from aq_next.data.configured_history import configured_history_fetch, ConfiguredHistoryError
from aq_next.data.ifind_history import _RequestsTransport, _HttpReply
from aq_next.data.source_settings import DataSourceSettings

START = "2026-10-31T09:30:00+08:00"
END = "2026-10-31T10:30:00+08:00"


def document(*, values=None, times=None, symbol="600000.SH"):
    return {"errorcode": 0, "tables": [{"thscode": symbol,
        "time": ["2026-10-31 10:30:00"] if times is None else times,
        "table": {"volume": [0], "amount": ["123.4500"]} if values is None else values}]}


def invoke(store, lease, **kwargs):
    return configured_history_fetch({"provider_id": "IFIND", "operation": "minute_raw_liquidity",
        "symbol": "600000.SH", "start": START, "end": END, **kwargs},
        profile_root=store.root, profile_lease=lease)


def setup_transport(monkeypatch, lease, body=None, raw=None, callback=None):
    calls = []
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert url.endswith("/high_frequency")
        assert kwargs["json_body"] == {"codes": "600000.SH", "indicators": "volume,amount",
            "starttime": "2026-10-31 09:30:00", "endtime": "2026-10-31 10:30:00",
            "functionpara": {"Interval": "1", "Fill": "Original", "CPS": "no", "Timeformat": ""}}
        calls.append("raw")
        if callback: callback()
        return _HttpReply(200, None, raw if raw is not None else json.dumps(document() if body is None else body).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    return calls


def test_original_decimal_precision_and_zero_survive_no_storage_or_authority(revision_store, monkeypatch):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    raw = b'{"errorcode":0,"tables":[{"thscode":"600000.SH","time":["2026-10-31 10:30:00"],"table":{"volume":[9007199254740993.1000],"amount":[1.2300e+5]}}]}'
    calls = setup_transport(monkeypatch, lease, raw=raw)
    before = {str(p.relative_to(store.root)) for p in store.root.rglob("*")}
    result = invoke(store, lease, expected_source_revision=revision)
    assert result["rows"] == [{"time": END, "volume_raw": "9007199254740993.1000", "amount_raw": "1.2300E+5"}]
    assert result["source"]["status"] == "OK" and result["source"]["source_revision"] == revision
    assert result["source"]["volume_unit"] == result["source"]["amount_unit"] == "UNVERIFIED"
    assert result["source"]["rights_status"] == "UNKNOWN" and result["cache_status"] == "NOT_STORED"
    assert all(result[k] is False for k in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
    assert calls == ["raw"] and before == {str(p.relative_to(store.root)) for p in store.root.rglob("*")}


def test_null_missing_column_zero_and_sorted_times_are_distinct(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    setup_transport(monkeypatch, lease, document(values={"volume": [None, 0]}, times=["2026-10-31 10:30:00", "2026-10-31 09:30:00"]))
    result = invoke(store, lease)
    assert result["rows"] == [{"time": START, "volume_raw": "0", "amount_raw": None},
                              {"time": END, "volume_raw": None, "amount_raw": None}]
    assert result["source"]["status"] == "PARTIAL" and len(result["missing"]) == 3 and result["error_code"] is None
    assert all(set(m) == {"field", "time", "code"} and m["code"] == "IFIND_MINUTE_RAW_LIQUIDITY_MISSING" for m in result["missing"])


@pytest.mark.parametrize("body,code", [
    (document(values={"volume": [-1], "amount": [1]}), "IFIND_MINUTE_RAW_LIQUIDITY_VALUE_INVALID"),
    (document(values={"volume": [True], "amount": [1]}), "IFIND_MINUTE_RAW_LIQUIDITY_VALUE_INVALID"),
    (document(values={"volume": ["1e9999"], "amount": [1]}), "IFIND_MINUTE_RAW_LIQUIDITY_VALUE_INVALID"),
    (document(values={"volume": [1,2], "amount": [1,2]}, times=["2026-10-31 10:30:00"]*2), "IFIND_DUPLICATE_ROW"),
    (document(times=["2026-10-31 10:31:00"]), "IFIND_DATE_OUT_OF_RANGE"),
    (document(symbol="000001.SZ"), "IFIND_RESPONSE_SYMBOL_MISMATCH"),
    (document(values={"volume": [1]*1441}, times=["2026-10-31 09:30:00"]*1441), "IFIND_ROW_LIMIT_EXCEEDED"),
    (document(values={"volume": ["https://sensitive.invalid"], "amount": [1]}), "IFIND_RESPONSE_SENSITIVE_DATA"),
    ({**document(), "inputParams": {"indicators": "open,close"}}, "IFIND_RESPONSE_REQUEST_MISMATCH"),
])
def test_invalid_liquidity_never_returns_partial_rows(revision_store, monkeypatch, body, code):
    store, _, lease = revision_store
    save_source(store)
    calls = setup_transport(monkeypatch, lease, body)
    result = invoke(store, lease)
    assert result["rows"] == result["missing"] == [] and result["source"]["status"] == "UNAVAILABLE"
    assert result["error_code"] == code and calls == ["raw"]
    assert "sensitive.invalid" not in json.dumps(result)


@pytest.mark.parametrize("stage", ["before", "during"])
def test_original_revision_rejects_stale_source_before_or_after_io(revision_store, monkeypatch, stage):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    other = DataSourceSettings(store.root, profile_lease=lease)
    calls = setup_transport(monkeypatch, lease, callback=(lambda: save_source(other, "rotated-controlled")) if stage == "during" else None)
    if stage == "before": save_source(other, "rotated-controlled")
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        invoke(store, lease, expected_source_revision=revision)
    assert calls == ([] if stage == "before" else ["raw"])


def test_range_bj_and_added_flags_rejected_without_network(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = setup_transport(monkeypatch, lease)
    for changes, code in [({"symbol": "920001.BJ"}, "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED"),
                          ({"end": "2026-11-01T10:30:00+08:00"}, "IFIND_MINUTE_RANGE_INVALID"),
                          ({"security_query": "证券"}, "CONFIGURED_HISTORY_REQUEST_INVALID"),
                          ({"adjust": "raw"}, "CONFIGURED_HISTORY_REQUEST_INVALID")]:
        with pytest.raises(ConfiguredHistoryError, match=code): invoke(store, lease, **changes)
    assert calls == []


def test_empty_provider_result_remains_no_data(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    setup_transport(monkeypatch, lease, {"errorcode":0,"tables":[]})
    result = invoke(store, lease)
    assert result["source"]["status"] == "NO_DATA" and result["rows"] == [] and result["error_code"] is None
