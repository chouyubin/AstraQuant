from __future__ import annotations

import json
import pytest

from aq_next.data.akshare_free_market_data import (
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    AKSHARE_EASTMONEY_UPSTREAM,
    AKSHARE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
)
from aq_next.data.baostock_free_market_data import BAOSTOCK_CONTRACT_ID, BAOSTOCK_PROVIDER_ID
from aq_next.data.configured_history import ConfiguredHistoryError
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID, EASTMONEY_SOURCE, FreeMarketDataError
from scripts import probe_free_data_sources as probe


def _source(provider_id: str, *, missing_amount: bool = False) -> dict:
    if provider_id == "EFINANCE":
        adapter, contract, upstream = EFINANCE_PROVIDER_ID, EFINANCE_PROVIDER_ID, EASTMONEY_SOURCE
    elif provider_id == "BAOSTOCK":
        adapter, contract, upstream = BAOSTOCK_PROVIDER_ID, BAOSTOCK_CONTRACT_ID, "BAOSTOCK"
    else:
        adapter, contract, upstream = AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID, AKSHARE_TENCENT_UPSTREAM
    return {
        "provider_id": provider_id,
        "adapter_provider_id": adapter,
        "provider_contract_id": contract,
        "contract_id": contract,
        "upstream": upstream,
        "interval": "1d",
        "adjust": "raw",
        "price_basis": "RAW",
        "volume_unit": "股",
        "amount_unit": "元",
        "currency": "CNY",
        "coverage": "UNKNOWN",
        "source_available_at": None,
        "publication_status": "UNKNOWN",
        "read_mode": "MANUAL_FREE",
    }


def _response(provider_id: str, *, rows=None, missing=None, source=None) -> dict:
    return {
        "rows": [{
            "symbol": "600000",
            "date": "2026-11-13",
            "open": 10.0,
            "high": 11.0,
            "low": 9.0,
            "close": 10.5,
            "volume": 1234,
            "amount": 12345.67,
            "provider_id": provider_id,
            "fetched_at": "",
        }] if rows is None else rows,
        "missing": [] if missing is None else missing,
        "source": _source(provider_id) if source is None else source,
    }


class _FakeAdapter:
    effective_timeout_seconds = 5.0

    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.calls = []

    def fetch_daily(self, symbol, start, end, *, adjust):
        self.calls.append((symbol, start, end, adjust))
        if self.error is not None:
            raise self.error
        return self.response


def _builder_for(adapter):
    calls = []

    def build(provider_id, timeout_seconds, gate):
        calls.append((provider_id, timeout_seconds, gate))
        return adapter

    return build, calls


def test_probe_reports_data_source_units_and_never_calls_daily_data_realtime(monkeypatch):
    adapter = _FakeAdapter(_response("AKSHARE"))
    builder, calls = _builder_for(adapter)
    monkeypatch.setattr(probe, "_utc_now", lambda: "2026-11-15T01:02:03.000+00:00")

    record = probe.probe_provider(
        "AKSHARE", "600000.SH", "2026-11-13", "2026-11-13", 12,
        adapter_builder=builder,
    )

    assert calls[0][:2] == ("AKSHARE", 12.0)
    assert adapter.calls == [("600000.SH", "2026-11-13", "2026-11-13", "raw")]
    assert record["provider"]["actual_upstream"] == AKSHARE_TENCENT_UPSTREAM
    assert record["provider"]["provider_contract_id"] == AKSHARE_TENCENT_CONTRACT_ID
    assert record["data_dates"] == ["2026-11-13"]
    assert record["row_count"] == 1
    assert record["request"]["volume_unit"] == "股"
    assert record["request"]["amount_unit"] == "元"
    assert record["availability"] == {
        "available": True,
        "state": "AVAILABLE",
        "returned_field_completeness": "COMPLETE",
        "returned_field_completeness_basis": (
            "Returned rows only; does not establish requested date-range or market coverage."
        ),
    }
    assert record["realtime"]["is_realtime"] is False
    assert record["realtime"]["state"] == "NOT_REALTIME_DAILY_HISTORY"


def test_probe_preserves_missing_amount_as_partial_and_keeps_actual_upstream():
    missing = [{
        "provider_id": "AKSHARE", "date": "2026-11-13", "field": "amount",
        "code": "AKSHARE_AMOUNT_MISSING",
    }]
    response = _response("AKSHARE", missing=missing)
    response["rows"][0]["amount"] = None
    adapter = _FakeAdapter(response)
    builder, _ = _builder_for(adapter)

    record = probe.probe_provider(
        "AKSHARE", "600000.SH", "2026-11-13", "2026-11-13", 5,
        adapter_builder=builder,
    )

    assert record["availability"]["available"] is True
    assert record["availability"]["returned_field_completeness"] == "PARTIAL"
    assert "does not establish requested date-range or market coverage" in record["availability"][
        "returned_field_completeness_basis"
    ]
    assert record["missing_fields"] == missing
    assert record["sample_rows"][0]["amount"] is None


@pytest.mark.parametrize(
    ("provider_id", "symbol", "start", "end", "timeout", "code"),
    [
        ("NOPE", "600000.SH", "2026-11-13", "2026-11-13", 5, "CONFIGURED_HISTORY_PROVIDER_INVALID"),
        ("BAOSTOCK", "830001.BJ", "2026-11-13", "2026-11-13", 5, "BAOSTOCK_EXCHANGE_UNSUPPORTED"),
        ("EFINANCE", "600000.SH", "20261113", "2026-11-13", 5, "CONFIGURED_HISTORY_DATE_INVALID"),
        ("EFINANCE", "600000.SH", "2026-11-14", "2026-11-13", 5, "CONFIGURED_HISTORY_DATE_RANGE_INVALID"),
        ("EFINANCE", "600000.SH", "2026-11-13", "2026-11-13", 0, "CONFIGURED_HISTORY_TIMEOUT_INVALID"),
    ],
)
def test_invalid_probe_scope_fails_before_adapter_io(provider_id, symbol, start, end, timeout, code):
    def forbidden(*_args):
        pytest.fail("invalid probe input reached adapter construction")

    record = probe.probe_provider(
        provider_id, symbol, start, end, timeout, adapter_builder=forbidden,
    )

    assert record["availability"]["available"] is False
    assert record["errors"] == [{"code": code}]
    assert record["row_count"] == 0
    assert record["sample_rows"] == []


def test_provider_failure_is_reported_once_without_fallback_or_synthetic_rows():
    adapter = _FakeAdapter(error=FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "private detail"))
    builder, calls = _builder_for(adapter)

    record = probe.probe_provider(
        "EFINANCE", "600000.SH", "2026-11-13", "2026-11-13", 10,
        adapter_builder=builder,
    )

    assert [call[0] for call in calls] == ["EFINANCE"]
    assert adapter.calls == [("600000.SH", "2026-11-13", "2026-11-13", "raw")]
    assert record["errors"] == [{"code": "FREE_DATA_OPERATION_TIMEOUT"}]
    assert record["provider"]["actual_upstream"] is None
    assert record["availability"]["available"] is False
    assert record["sample_rows"] == []


def test_empty_upstream_result_is_not_filled_with_synthetic_rows():
    adapter = _FakeAdapter(_response("EFINANCE", rows=[]))
    builder, _ = _builder_for(adapter)

    record = probe.probe_provider(
        "EFINANCE", "600000.SH", "2026-11-13", "2026-11-13", 5,
        adapter_builder=builder,
    )

    assert record["errors"] == [{"code": "EFINANCE_DATA_EMPTY"}]
    assert record["row_count"] == 0
    assert record["sample_rows"] == []


def test_akshare_total_deadline_is_forwarded_to_original_worker_and_restored(monkeypatch):
    from aq_next.data import analysis_akshare_worker

    calls = []

    def original(*args, **kwargs):
        calls.append((args, kwargs))
        return "worker-result"

    monkeypatch.setattr(analysis_akshare_worker, "fetch_akshare_daily_guarded", original)
    with probe._akshare_worker_deadline(7.0):
        result = analysis_akshare_worker.fetch_akshare_daily_guarded("600000.SH")

    assert result == "worker-result"
    assert calls == [(("600000.SH",), {"timeout_seconds": 7.0})]
    assert analysis_akshare_worker.fetch_akshare_daily_guarded is original


def test_attempt_gate_rejects_changed_scope_and_caps_akshare_requests():
    gate = probe._ProbeAttemptGate(
        "AKSHARE", "600000.SH", "2026-11-13", "2026-11-13",
        operation_timeout_seconds=10,
    )
    identity = {
        "provider_id": AKSHARE_PROVIDER_ID,
        "provider_contract_id": AKSHARE_TENCENT_CONTRACT_ID,
        "instrument_id": "CN.SH.600000",
        "begin": "2026-11-13",
        "end": "2026-11-13",
        "operation": "DAILY_HISTORY",
        "price_basis": "RAW",
        "endpoint_role": "TENCENT_DAILY",
        "attempt": 1,
        "wire_begin": "2026-11-13",
        "wire_end": "2026-11-13",
    }
    with gate(identity) as check:
        check()
    assert gate.attempts == [{key: value for key, value in identity.items()}]

    altered = dict(identity, attempt=2, instrument_id="CN.SH.000001")
    with pytest.raises(FreeMarketDataError, match="FREE_DATA_ATTEMPT_REJECTED"):
        with gate(altered):
            pass


def test_akshare_bj_identity_uses_eastmoney_contract_not_tencent():
    identity = probe._expected_identity("AKSHARE", "830001.BJ")
    assert identity["provider_contract_id"] == AKSHARE_EASTMONEY_DAILY_CONTRACT_ID
    assert identity["upstream"] == AKSHARE_EASTMONEY_UPSTREAM


@pytest.mark.parametrize("timeout_text", ["nan", "inf", "-inf"])
def test_cli_non_finite_timeout_returns_json_error_without_provider_io(monkeypatch, capsys, timeout_text):
    def forbidden(*_args):
        pytest.fail("non-finite CLI timeout reached adapter construction")

    monkeypatch.setattr(probe, "_build_adapter", forbidden)
    timeout_arguments = (
        [f"--timeout={timeout_text}"] if timeout_text.startswith("-")
        else ["--timeout", timeout_text]
    )

    exit_code = probe.main([
        "--provider", "EFINANCE",
        "--symbol", "600000.SH",
        "--start", "2026-11-13",
        "--end", "2026-11-13",
        *timeout_arguments,
    ])
    record = json.loads(capsys.readouterr().out)

    assert exit_code == 2
    assert record["timeout"]["configured_seconds"] is None
    assert record["errors"] == [{"code": "CONFIGURED_HISTORY_TIMEOUT_INVALID"}]
    assert record["availability"]["available"] is False
