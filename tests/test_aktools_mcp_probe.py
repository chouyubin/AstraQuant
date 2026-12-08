"""Controlled coverage for the restricted AKTools Tencent/Eastmoney diagnostic."""

from __future__ import annotations

from datetime import date, timedelta
import json
import re

import pytest

from aq_next.providers.mcp_client import McpClientError, McpToolDescriptor, McpToolResult
from scripts import probe_aktools_mcp as probe


def _tools():
    return (
        McpToolDescriptor(
            "search_interfaces",
            "search",
            {
                "type": "object",
                "properties": {"keyword": {"type": "string"}},
                "required": ["keyword"],
            },
        ),
        McpToolDescriptor(
            "describe_interface",
            "describe",
            {
                "type": "object",
                "properties": {"name": {"type": "string"}},
                "required": ["name"],
            },
        ),
        McpToolDescriptor(
            "get_data",
            "read data",
            {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "params": {"type": ["object", "null"]},
                    "max_rows": {"type": "integer"},
                    "offset": {"type": "integer"},
                },
                "required": ["name"],
            },
        ),
    )


def _metadata_result(interface="stock_zh_a_hist_tx"):
    params = [
        {"name": "symbol", "required": False, "type": "str", "description": "market-prefixed symbol"},
        {"name": "start_date", "required": False, "type": "str", "description": "YYYYMMDD"},
        {"name": "end_date", "required": False, "type": "str", "description": "YYYYMMDD"},
        {"name": "adjust", "required": False, "type": "str", "description": "adjustment"},
    ]
    if interface == "stock_zh_a_hist":
        params.insert(1, {"name": "period", "required": False, "type": "str", "description": "period"})
    return McpToolResult(
        content_text=json.dumps(
            {
                "name": interface,
                "title": "A-share daily history",
                "source": "Tencent" if interface.endswith("_tx") else "Eastmoney",
                "source_url": "https://example.invalid/source",
                "params": params,
                "outputs": [],
                "doc": ":return: volume 统一为股，amount 统一为元",
            },
            ensure_ascii=False,
        ),
        is_error=False,
        raw_bytes=300,
        truncated=False,
    )


def _fetch_result(interface="stock_zh_a_hist_tx"):
    return McpToolResult(
        content_text=json.dumps(
            {
                "name": interface,
                "total_rows": 1,
                "offset": 0,
                "returned_rows": 1,
                "truncated": False,
                "columns": ["date", "open", "high", "low", "close", "volume", "amount"],
                "rows": [
                    {
                        "date": "2026-11-13",
                        "open": 10.21,
                        "high": 10.45,
                        "low": 10.15,
                        "close": 10.37,
                        "volume": 123456,
                        "amount": 1280000.5,
                    }
                ],
            },
            ensure_ascii=False,
        ),
        is_error=False,
        raw_bytes=350,
        truncated=False,
    )


class _FakeClient:
    events: list[tuple[str, object]] = []
    configs = []
    tools = _tools()
    metadata_result = _metadata_result()
    fetch_result = _fetch_result()

    def __init__(self, config) -> None:
        self.configs.append(config)

    def list_tools(self):
        self.events.append(("tools/list", None))
        return self.tools

    def call_tool(self, name, arguments):
        self.events.append((name, dict(arguments)))
        if name == "describe_interface":
            return self.metadata_result
        if name == "get_data":
            return self.fetch_result
        raise AssertionError(f"unexpected tool call: {name}")


@pytest.fixture(autouse=True)
def _reset_fake_client(monkeypatch):
    _FakeClient.events = []
    _FakeClient.configs = []
    _FakeClient.tools = _tools()
    _FakeClient.metadata_result = _metadata_result()
    _FakeClient.fetch_result = _fetch_result()
    monkeypatch.setattr(probe, "HttpMcpClient", _FakeClient)
    monkeypatch.setattr(probe, "_check_loopback_port", lambda _deadline: None)


def test_default_tencent_flow_uses_actual_symbol_schema_and_validates_rows() -> None:
    report = probe.run_probe()

    assert report["status"] == "REAL_DATA_CONFIRMED"
    assert report["endpoint"] == "http://127.0.0.1:18999/mcp"
    assert report["protocol_version"] == "2025-06-18"
    assert report["interface_name"] == "stock_zh_a_hist_tx"
    assert report["data_source"]["provider_identity_reported_by_aktools"] == "Tencent"
    assert report["retrieved_at_utc"] is not None
    assert report["actual_data_date_fields"] == {"date": ["2026-11-13"]}
    assert report["unit_evidence"]["fields"]["volume"]["unit"] == "股"
    assert report["unit_evidence"]["fields"]["amount"]["unit"] == "元"
    assert {"open", "high", "low", "close"}.issubset(report["unit_evidence"]["unknown_fields"])
    assert report["row_count"] == 1
    assert report["sample_rows"][0]["volume"] == 123456
    assert [event[0] for event in _FakeClient.events] == [
        "tools/list",
        "describe_interface",
        "get_data",
    ]
    call = _FakeClient.events[-1][1]
    assert call["name"] == "stock_zh_a_hist_tx"
    assert call["params"]["symbol"] == "sh600000"
    assert "period" not in call["params"]
    assert call["params"]["adjust"] == ""
    assert re.fullmatch(r"\d{8}", call["params"]["start_date"])
    assert re.fullmatch(r"\d{8}", call["params"]["end_date"])
    assert call["max_rows"] == 5
    assert call["offset"] == -5
    assert report["metadata_calls_made"] == 1
    assert report["data_calls_made"] == 1
    assert all(config.base_url == probe.ENDPOINT for config in _FakeClient.configs)
    assert all(config.http_auth_mode == "NONE" for config in _FakeClient.configs)


def test_explicit_eastmoney_option_uses_its_own_schema_without_fallback() -> None:
    _FakeClient.metadata_result = _metadata_result("stock_zh_a_hist")
    _FakeClient.fetch_result = _fetch_result("stock_zh_a_hist")

    report = probe.run_probe("stock_zh_a_hist")

    assert report["status"] == "REAL_DATA_CONFIRMED"
    call = _FakeClient.events[-1][1]
    assert call["name"] == "stock_zh_a_hist"
    assert call["params"]["symbol"] == "600000"
    assert call["params"]["period"] == "daily"
    assert [event[0] for event in _FakeClient.events].count("get_data") == 1


def test_unlisted_interface_is_rejected_without_mcp_calls() -> None:
    report = probe.run_probe("stock_zh_a_spot_em")

    assert report["status"] == "ERROR"
    assert report["error"]["code"] == "MCP_INTERFACE_NOT_ALLOWED"
    assert _FakeClient.events == []


def test_json_error_object_never_passes_as_market_data() -> None:
    _FakeClient.fetch_result = McpToolResult(
        content_text=json.dumps({"error": "upstream rejected request"}),
        is_error=False,
        raw_bytes=50,
        truncated=False,
    )

    report = probe.run_probe()

    assert report["status"] == "ERROR"
    assert report["error"]["class"] == "data"
    assert report["error"]["code"] == "MCP_DATA_INTERFACE_MISMATCH"
    assert report["data_calls_made"] == 1


def test_empty_metadata_only_fetch_never_passes() -> None:
    _FakeClient.fetch_result = McpToolResult(
        content_text=json.dumps(
            {
                "name": "stock_zh_a_hist_tx",
                "total_rows": 12,
                "returned_rows": 0,
                "columns": ["date", "open", "high", "low", "close"],
                "rows": [],
            },
            ensure_ascii=False,
        ),
        is_error=False,
        raw_bytes=100,
        truncated=False,
    )

    report = probe.run_probe()

    assert report["status"] == "ERROR"
    assert report["error"]["class"] == "data"
    assert report["error"]["code"] == "MCP_DATA_ROWS_EMPTY"
    assert report["data_calls_made"] == 1


def test_missing_ohlc_columns_never_pass() -> None:
    payload = json.loads(_FakeClient.fetch_result.content_text)
    payload["columns"] = ["date", "open", "close"]
    _FakeClient.fetch_result = McpToolResult(
        content_text=json.dumps(payload, ensure_ascii=False),
        is_error=False,
        raw_bytes=100,
        truncated=False,
    )

    report = probe.run_probe()

    assert report["status"] == "ERROR"
    assert report["error"]["class"] == "data"
    assert report["error"]["code"] == "MCP_DATA_OHLC_COLUMNS_MISSING"


@pytest.mark.parametrize(
    "mutation",
    [
        lambda row: row.update(date="2026-10-30"),
        lambda row: row.update(high=10.20),
    ],
)
def test_out_of_window_or_inconsistent_ohlc_never_pass(mutation) -> None:
    payload = json.loads(_FakeClient.fetch_result.content_text)
    mutation(payload["rows"][0])
    _FakeClient.fetch_result = McpToolResult(
        content_text=json.dumps(payload, ensure_ascii=False),
        is_error=False,
        raw_bytes=350,
        truncated=False,
    )

    report = probe.run_probe()

    assert report["status"] == "ERROR"
    assert report["error"]["code"] == "MCP_DATA_DATE_OHLC_INVALID"


def test_tool_data_error_is_preserved_without_retry_or_fallback() -> None:
    _FakeClient.fetch_result = McpToolResult(
        content_text="upstream data error: unavailable",
        is_error=True,
        raw_bytes=35,
        truncated=False,
    )

    report = probe.run_probe()

    assert report["status"] == "ERROR"
    assert report["error"] == {
        "class": "data",
        "code": "MCP_TOOL_RESULT_ERROR",
        "phase": "get_data",
        "message": "upstream data error: unavailable",
    }
    assert report["data_source"]["provider_identity_reported_by_aktools"] == "Tencent"
    assert report["retrieved_at_utc"] is not None
    assert [event[0] for event in _FakeClient.events].count("get_data") == 1


def test_transport_error_keeps_client_code_and_message(monkeypatch) -> None:
    class FailingClient(_FakeClient):
        def list_tools(self):
            self.events.append(("tools/list", None))
            raise McpClientError("MCP_SERVER_UNAVAILABLE", "connection timed out")

    monkeypatch.setattr(probe, "HttpMcpClient", FailingClient)
    report = probe.run_probe()

    assert report["error"] == {
        "class": "transport",
        "code": "MCP_SERVER_UNAVAILABLE",
        "phase": "tools/list",
        "message": "MCP_SERVER_UNAVAILABLE: connection timed out",
    }
    assert [event[0] for event in FailingClient.events] == ["tools/list"]