r"""Bounded real-data diagnostic for the installed AKTools MCP service.

Run from the project root with the project Python:
    $env:PYTHONPATH = "src"
    & ".venv\Scripts\python.exe" "scripts\probe_aktools_mcp.py"
Select only one interface with --interface. The default is stock_zh_a_hist_tx.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import math
from pathlib import Path
import re
import socket
import sys
import time
from typing import Any, Mapping, Sequence

from aq_next.providers.mcp_client import (
    PROTOCOL_VERSION,
    HttpMcpClient,
    McpClientError,
    McpToolDescriptor,
    McpToolResult,
)
from aq_next.providers.mcp_config import McpServerConfig


ENDPOINT = "http://127.0.0.1:18999/mcp"
LOOPBACK_HOST = "127.0.0.1"
LOOPBACK_PORT = 18999
OVERALL_TIMEOUT_SECONDS = 30
MAX_ROWS = 5
DEFAULT_INTERFACE_NAME = "stock_zh_a_hist_tx"
SUPPORTED_INTERFACES = ("stock_zh_a_hist_tx", "stock_zh_a_hist")
EXPECTED_TOOLS = {"search_interfaces", "describe_interface", "get_data"}
DATE_COLUMN_NAMES = {"日期", "date", "trade_date", "trading_date"}
OHLC_COLUMN_NAMES = {
    "open": {"开盘", "open"},
    "high": {"最高", "high"},
    "low": {"最低", "low"},
    "close": {"收盘", "close"},
}
DEFAULT_EVIDENCE_PATH = (
    Path(__file__).resolve().parents[1]
    / "work"
    / "free-source-delivery-20261115"
    / "mcp"
    / "aktools-mcp-probe.json"
)


class ProbeFailure(RuntimeError):
    def __init__(self, category: str, code: str, message: str, phase: str) -> None:
        super().__init__(message)
        self.category = category
        self.code = code
        self.phase = phase


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _config(timeout_seconds: int) -> McpServerConfig:
    return McpServerConfig(
        server_id="aktools-real-data-probe",
        display_name="AKTools loopback read-only diagnostic",
        transport="http",
        enabled=True,
        base_url=ENDPOINT,
        network="PRIVATE",
        timeout_seconds=timeout_seconds,
        max_output_bytes=1024 * 1024,
        tool_result_max_bytes=64 * 1024,
        max_calls_per_run=2,
    )


def _remaining_timeout(deadline: float, phase: str) -> int:
    remaining = deadline - time.monotonic()
    seconds = min(OVERALL_TIMEOUT_SECONDS, math.floor(remaining))
    if seconds < 1:
        raise ProbeFailure(
            "transport",
            "MCP_OVERALL_DEADLINE_EXCEEDED",
            "overall MCP probe deadline exhausted",
            phase,
        )
    return seconds


def _check_loopback_port(deadline: float) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ProbeFailure(
            "transport",
            "MCP_OVERALL_DEADLINE_EXCEEDED",
            "overall MCP probe deadline exhausted before port check",
            "port_check",
        )
    try:
        with socket.create_connection((LOOPBACK_HOST, LOOPBACK_PORT), timeout=min(1.0, remaining)):
            pass
    except OSError as exc:
        raise ProbeFailure("transport", "MCP_PORT_UNAVAILABLE", str(exc), "port_check") from exc


def _descriptor_schema(tool: McpToolDescriptor) -> tuple[set[str], set[str]] | None:
    schema = tool.input_schema
    properties = schema.get("properties")
    required = schema.get("required", [])
    if not isinstance(properties, Mapping) or not isinstance(required, list):
        return None
    if any(not isinstance(key, str) for key in required):
        return None
    return set(properties), set(required)


def _validate_tool_contract(tools: Sequence[McpToolDescriptor]) -> None:
    tool_map = {tool.name: tool for tool in tools}
    if len(tool_map) != len(tools) or not EXPECTED_TOOLS.issubset(tool_map):
        raise ProbeFailure(
            "unknown",
            "MCP_AKTOOLS_TOOLSET_MISMATCH",
            "tools/list did not expose search_interfaces, describe_interface, and get_data",
            "tools/list",
        )

    requirements = {
        "search_interfaces": ({"keyword"}, {"keyword"}),
        "describe_interface": ({"name"}, {"name"}),
        "get_data": ({"name", "params", "max_rows", "offset"}, {"name"}),
    }
    for name, (expected_properties, expected_required) in requirements.items():
        tool = tool_map[name]
        actual = _descriptor_schema(tool)
        if actual is None:
            raise ProbeFailure(
                "unknown",
                "MCP_AKTOOLS_TOOL_SCHEMA_INVALID",
                f"{name} has no usable object input schema",
                "tools/list",
            )
        properties, required = actual
        if not expected_properties.issubset(properties) or not expected_required.issubset(required):
            raise ProbeFailure(
                "unknown",
                "MCP_AKTOOLS_TOOL_SCHEMA_MISMATCH",
                f"{name} does not match the installed AKTools MCP tool contract",
                "tools/list",
            )


def _call_tool(
    name: str,
    arguments: Mapping[str, Any],
    *,
    deadline: float,
    report: dict[str, Any],
    kind: str,
    phase: str,
) -> McpToolResult:
    report["mcp_tool_calls"].append({"name": name, "kind": kind})
    if kind == "data":
        report["data_calls_made"] += 1
        report["data_call_started_at_utc"] = _utc_now()
    client = HttpMcpClient(_config(_remaining_timeout(deadline, phase)))
    try:
        result = client.call_tool(name, arguments)
    except McpClientError as exc:
        if kind == "data" and exc.code == "MCP_TOOL_ERROR":
            report["retrieved_at_utc"] = _utc_now()
        raise
    if kind == "data":
        report["retrieved_at_utc"] = _utc_now()
    if result.truncated:
        category = "data" if kind == "data" else "unknown"
        raise ProbeFailure(
            category,
            "MCP_TOOL_RESULT_TRUNCATED",
            f"{name} response exceeded the configured {result.raw_bytes}-byte result limit",
            phase,
        )
    if result.is_error:
        raise ProbeFailure("data", "MCP_TOOL_RESULT_ERROR", result.content_text, phase)
    return result


def _metadata_object(text: str, *, phase: str) -> Mapping[str, Any]:
    try:
        value = json.loads(text)
    except (ValueError, RecursionError):
        value = None
    if not isinstance(value, Mapping):
        raise ProbeFailure(
            "unknown",
            "MCP_AKTOOLS_METADATA_INVALID",
            f"{phase} did not return a JSON object",
            phase,
        )
    return value


def _query_parameters(
    metadata: Mapping[str, Any],
    start: date,
    end: date,
    interface_name: str,
) -> dict[str, str]:
    if interface_name not in SUPPORTED_INTERFACES:
        raise ProbeFailure(
            "unknown",
            "MCP_INTERFACE_NOT_ALLOWED",
            f"unsupported interface selection: {interface_name}",
            "describe_interface",
        )
    raw_params = metadata.get("params")
    if not isinstance(raw_params, list):
        raise ProbeFailure(
            "unknown",
            "MCP_AKTOOLS_FUNCTION_PARAMS_INVALID",
            "describe_interface did not return a params array",
            "describe_interface",
        )
    definitions = {
        item.get("name"): item
        for item in raw_params
        if isinstance(item, Mapping) and isinstance(item.get("name"), str)
    }
    if not {"symbol", "start_date", "end_date"}.issubset(definitions):
        raise ProbeFailure(
            "data",
            "MCP_AKSHARE_HISTORY_PARAMS_UNSUPPORTED",
            f"{interface_name} metadata lacks symbol/start_date/end_date",
            "describe_interface",
        )

    symbol = "sh600000" if interface_name == "stock_zh_a_hist_tx" else "600000"
    values = {
        "symbol": symbol,
        "start_date": start.strftime("%Y%m%d"),
        "end_date": end.strftime("%Y%m%d"),
        "adjust": "",
    }
    if interface_name == "stock_zh_a_hist":
        values["period"] = "daily"

    params: dict[str, str] = {}
    for name, definition in definitions.items():
        if name in values:
            params[name] = values[name]
        elif definition.get("required") is True:
            raise ProbeFailure(
                "data",
                "MCP_AKSHARE_REQUIRED_PARAM_UNSUPPORTED",
                f"{interface_name} requires unsupported parameter {name}",
                "describe_interface",
            )
    return params


def _parse_row_date(value: Any) -> date | None:
    if not isinstance(value, (str, int, float)) or isinstance(value, bool):
        return None
    text = str(value).strip()
    match = re.search(r"(?<!\d)(\d{4})[-/](\d{1,2})[-/](\d{1,2})", text)
    if match:
        try:
            return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        except ValueError:
            return None
    match = re.search(r"(?<!\d)(\d{4})(\d{2})(\d{2})(?!\d)", text)
    if match:
        try:
            return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        except ValueError:
            return None
    return None


def _field(columns: Sequence[str], aliases: set[str]) -> str | None:
    for column in columns:
        if column in aliases:
            return column
    return None


def _numeric(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _validate_market_rows(
    payload: Mapping[str, Any],
    start: date,
    end: date,
    interface_name: str,
) -> tuple[list[Mapping[str, Any]], str, dict[str, str]]:
    if payload.get("name") != interface_name:
        raise ProbeFailure(
            "data",
            "MCP_DATA_INTERFACE_MISMATCH",
            f"get_data response name was {payload.get('name')!r}",
            "get_data",
        )
    raw_rows = payload.get("rows")
    if not isinstance(raw_rows, list) or not raw_rows:
        raise ProbeFailure(
            "data",
            "MCP_DATA_ROWS_EMPTY",
            "get_data returned no market data rows",
            "get_data",
        )
    if any(not isinstance(row, Mapping) for row in raw_rows):
        raise ProbeFailure(
            "unknown",
            "MCP_DATA_ROWS_INVALID",
            "get_data rows were not objects",
            "get_data",
        )
    rows = [row for row in raw_rows if isinstance(row, Mapping)]
    returned_rows = payload.get("returned_rows")
    if type(returned_rows) is not int or returned_rows != len(rows) or returned_rows < 1:
        raise ProbeFailure(
            "unknown",
            "MCP_DATA_ROW_COUNT_MISMATCH",
            "get_data returned_rows did not match the non-empty rows array",
            "get_data",
        )

    raw_columns = payload.get("columns")
    if not isinstance(raw_columns, list) or any(not isinstance(column, str) for column in raw_columns):
        raise ProbeFailure(
            "unknown",
            "MCP_DATA_COLUMNS_INVALID",
            "get_data did not return a columns array",
            "get_data",
        )
    columns = raw_columns
    date_column = _field(columns, DATE_COLUMN_NAMES)
    ohlc = {name: _field(columns, aliases) for name, aliases in OHLC_COLUMN_NAMES.items()}
    if date_column is None or any(value is None for value in ohlc.values()):
        raise ProbeFailure(
            "data",
            "MCP_DATA_OHLC_COLUMNS_MISSING",
            f"get_data columns lack date/OHLC fields: {columns!r}",
            "get_data",
        )
    resolved = {name: value for name, value in ohlc.items() if value is not None}
    valid_rows = []
    for row in rows:
        row_date = _parse_row_date(row.get(date_column))
        values = {name: _numeric(row.get(column)) for name, column in resolved.items()}
        if row_date is None or not (start <= row_date <= end) or any(value is None for value in values.values()):
            continue
        open_value, high_value, low_value, close_value = (
            values["open"], values["high"], values["low"], values["close"]
        )
        if (
            low_value is None
            or high_value is None
            or open_value is None
            or close_value is None
            or low_value > high_value
            or not (low_value <= open_value <= high_value)
            or not (low_value <= close_value <= high_value)
        ):
            continue
        valid_rows.append(row)
    if not valid_rows:
        raise ProbeFailure(
            "data",
            "MCP_DATA_DATE_OHLC_INVALID",
            "get_data returned no row with an in-range date and numeric, internally consistent OHLC values",
            "get_data",
        )
    return valid_rows, date_column, resolved


def _unit_evidence(metadata: Mapping[str, Any], columns: Sequence[str]) -> dict[str, Any]:
    doc = str(metadata.get("doc", ""))
    outputs = metadata.get("outputs")
    output_metadata = [
        dict(item)
        for item in outputs
        if isinstance(item, Mapping)
    ] if isinstance(outputs, list) else []
    by_name = {
        str(item.get("name")): item
        for item in output_metadata
        if isinstance(item.get("name"), str)
    }
    return_description = next(
        (line.strip() for line in doc.splitlines() if re.search(r":return:", line, re.IGNORECASE)),
        None,
    )
    fields: dict[str, dict[str, str]] = {}
    unknown = []
    for column in columns:
        if column in DATE_COLUMN_NAMES:
            fields[column] = {"unit": "NOT_APPLICABLE", "evidence": "date field"}
            continue
        item = by_name.get(column, {})
        description = str(item.get("desc", item.get("description", "")))
        explicit_unit = item.get("unit")
        unit = explicit_unit.strip() if isinstance(explicit_unit, str) and explicit_unit.strip() else None
        evidence = "AKTools output metadata" if unit else "UNKNOWN"
        if unit is None:
            match = re.search(r"(?:单位|unit)\s*[:：]\s*([^\s,，;；。]+)", description, re.IGNORECASE)
            if match:
                unit = match.group(1)
                evidence = "AKTools output description"
        normalized = column.casefold()
        if unit is None and normalized == "volume" and re.search(r"volume\s*统一为股", doc, re.IGNORECASE):
            unit = "股"
            evidence = "AKTools function return documentation"
        if unit is None and normalized == "amount" and re.search(r"amount\s*统一为元", doc, re.IGNORECASE):
            unit = "元"
            evidence = "AKTools function return documentation"
        if unit is None:
            unit = "UNKNOWN"
            unknown.append(column)
        fields[column] = {
            "unit": unit,
            "evidence": evidence,
            "description": description,
        }
    return {
        "fields": fields,
        "unknown_fields": unknown,
        "function_return_description": return_description,
        "advertised_output_metadata": output_metadata,
    }


def _client_error_category(error: McpClientError, phase: str) -> str:
    code = error.code
    if code in {
        "MCP_SERVER_UNAVAILABLE",
        "MCP_APPCONTAINER_UNAVAILABLE",
        "MCP_TRANSPORT_INVALID",
        "MCP_ENDPOINT_NOT_ALLOWED",
    } or code.startswith("MCP_HTTP_"):
        return "transport"
    if phase in {"describe_interface", "get_data"} and code == "MCP_TOOL_ERROR":
        return "data"
    return "unknown"


def _empty_report(interface_name: str) -> dict[str, Any]:
    return {
        "schema": "AKTOOLS-MCP-DIAGNOSTIC/1",
        "status": "ERROR",
        "endpoint": ENDPOINT,
        "transport": "HTTP streamable MCP",
        "port_preflight": "NOT_RUN",
        "protocol_version": None,
        "tools_listed_count": None,
        "advertised_tools": [],
        "mcp_tool_calls": [],
        "metadata_calls_made": 0,
        "data_calls_made": 0,
        "interface_name": interface_name,
        "function_parameters": [],
        "call_arguments": None,
        "data_source": None,
        "retrieved_at_utc": None,
        "retrieval_time_semantics": (
            "client receive time; the AKTools get_data response does not expose upstream acquisition time"
        ),
        "actual_data_date_fields": {},
        "unit_evidence": None,
        "row_count": 0,
        "sample_rows": [],
        "error": None,
    }


def run_probe(interface_name: str = DEFAULT_INTERFACE_NAME) -> dict[str, Any]:
    report = _empty_report(interface_name)
    report["started_at_utc"] = _utc_now()
    started = time.monotonic()
    deadline = started + OVERALL_TIMEOUT_SECONDS
    phase = "port_check"
    try:
        if interface_name not in SUPPORTED_INTERFACES:
            raise ProbeFailure(
                "unknown",
                "MCP_INTERFACE_NOT_ALLOWED",
                f"unsupported interface selection: {interface_name}",
                phase,
            )
        _check_loopback_port(deadline)
        report["port_preflight"] = "LISTENING"

        phase = "tools/list"
        list_client = HttpMcpClient(_config(_remaining_timeout(deadline, phase)))
        tools = list_client.list_tools()
        report["protocol_version"] = PROTOCOL_VERSION
        report["tools_listed_count"] = len(tools)
        report["advertised_tools"] = [
            {
                "name": tool.name,
                "properties": sorted(_descriptor_schema(tool)[0]) if _descriptor_schema(tool) else [],
                "required": sorted(_descriptor_schema(tool)[1]) if _descriptor_schema(tool) else [],
            }
            for tool in tools
        ]
        _validate_tool_contract(tools)

        phase = "describe_interface"
        report["metadata_calls_made"] += 1
        describe_result = _call_tool(
            "describe_interface",
            {"name": interface_name},
            deadline=deadline,
            report=report,
            kind="metadata",
            phase=phase,
        )
        metadata = _metadata_object(describe_result.content_text, phase=phase)
        if metadata.get("name") != interface_name:
            raise ProbeFailure(
                "data",
                "MCP_AKSHARE_INTERFACE_METADATA_MISMATCH",
                "describe_interface returned metadata for a different interface",
                phase,
            )
        raw_params = metadata.get("params")
        report["function_parameters"] = [
            {
                "name": item.get("name"),
                "type": item.get("type"),
                "required": item.get("required"),
                "description": item.get("description"),
            }
            for item in raw_params
            if isinstance(item, Mapping)
        ] if isinstance(raw_params, list) else []

        today = datetime.now().astimezone().date()
        start_date = today - timedelta(days=7)
        params = _query_parameters(metadata, start_date, today, interface_name)
        provider = metadata.get("source") or "UNKNOWN"
        report["data_source"] = {
            "mcp_service": "AKTools",
            "interface": interface_name,
            "provider_identity_reported_by_aktools": provider,
            "provider_identity_origin": "describe_interface.source",
            "source_url_reported_by_aktools": metadata.get("source_url") or "UNKNOWN",
        }
        report["query_window"] = {
            "start_date": start_date.strftime("%Y%m%d"),
            "end_date": today.strftime("%Y%m%d"),
        }
        report["call_arguments"] = {
            "name": interface_name,
            "params": params,
            "max_rows": MAX_ROWS,
            "offset": -MAX_ROWS,
        }

        phase = "get_data"
        fetch_result = _call_tool(
            "get_data",
            report["call_arguments"],
            deadline=deadline,
            report=report,
            kind="data",
            phase=phase,
        )
        fetch_payload = _metadata_object(fetch_result.content_text, phase=phase)
        valid_rows, date_column, ohlc_columns = _validate_market_rows(
            fetch_payload,
            start_date,
            today,
            interface_name,
        )
        raw_columns = fetch_payload["columns"]
        report.update(
            {
                "status": "REAL_DATA_CONFIRMED",
                "actual_data_date_fields": {
                    date_column: list(dict.fromkeys(row.get(date_column) for row in valid_rows))
                },
                "ohlc_columns": ohlc_columns,
                "unit_evidence": _unit_evidence(metadata, raw_columns),
                "row_count": len(valid_rows),
                "total_rows_reported": fetch_payload.get("total_rows"),
                "sample_rows": [dict(row) for row in valid_rows[:MAX_ROWS]],
            }
        )
    except ProbeFailure as exc:
        report["error"] = {
            "class": exc.category,
            "code": exc.code,
            "phase": exc.phase,
            "message": str(exc),
        }
    except McpClientError as exc:
        report["error"] = {
            "class": _client_error_category(exc, phase),
            "code": exc.code,
            "phase": phase,
            "message": str(exc),
        }
    except Exception as exc:
        report["error"] = {
            "class": "unknown",
            "code": type(exc).__name__,
            "phase": phase,
            "message": str(exc),
        }
    finally:
        report["finished_at_utc"] = _utc_now()
        report["elapsed_seconds"] = round(time.monotonic() - started, 3)
    return report


def _non_overwriting_evidence_path(path: Path) -> Path:
    if not path.exists():
        return path
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    candidate = path.with_name(f"{path.stem}-{stamp}{path.suffix}")
    index = 2
    while candidate.exists():
        candidate = path.with_name(f"{path.stem}-{stamp}-{index}{path.suffix}")
        index += 1
    return candidate


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interface",
        choices=SUPPORTED_INTERFACES,
        default=DEFAULT_INTERFACE_NAME,
        help="one explicit AKShare daily-history interface; failure never triggers another interface",
    )
    args = parser.parse_args(argv)
    report = run_probe(interface_name=args.interface)
    evidence_path = _non_overwriting_evidence_path(DEFAULT_EVIDENCE_PATH)
    report["evidence_file"] = str(evidence_path.resolve())
    try:
        evidence_path.parent.mkdir(parents=True, exist_ok=True)
        evidence_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    except OSError as exc:
        report["evidence_write_error"] = str(exc)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 3
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "REAL_DATA_CONFIRMED" else 2


if __name__ == "__main__":
    sys.exit(main())