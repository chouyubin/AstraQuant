"""One-shot, read-only diagnostics for the configured free daily providers."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
import re
import sys
import time
from typing import Any, Mapping


SOURCE_ROOT = Path(__file__).resolve().parents[1] / "src"
if str(SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(SOURCE_ROOT))

from aq_next.data import configured_free_history as free_history  # noqa: E402
from aq_next.data.akshare_free_market_data import (  # noqa: E402
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    AKSHARE_EASTMONEY_UPSTREAM,
    AKSHARE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
    AkshareAshareProvider,
)
from aq_next.data.baostock_free_market_data import (  # noqa: E402
    BAOSTOCK_CONTRACT_ID,
    BAOSTOCK_PROVIDER_ID,
)
from aq_next.data.configured_history import (  # noqa: E402
    MAX_RANGE_DAYS,
    ConfiguredHistoryError,
    _canonical_symbol,
)
from aq_next.data.free_market_data import (  # noqa: E402
    EFINANCE_PROVIDER_ID,
    EfinanceAshareProvider,
    FreeMarketDataError,
)


_PROVIDERS = ("EFINANCE", "AKSHARE", "BAOSTOCK")
_SAFE_CODE = re.compile(r"^[A-Z][A-Z0-9_]{2,100}$")
_MAX_TIMEOUT_SECONDS = 60.0
_MAX_AKSHARE_WIRE_ATTEMPTS = 8
_SAMPLE_LIMIT = 3


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _expected_identity(provider_id: str, symbol: str) -> dict[str, str]:
    if provider_id == "EFINANCE":
        return {
            "adapter_provider_id": EFINANCE_PROVIDER_ID,
            "provider_contract_id": EFINANCE_PROVIDER_ID,
            "upstream": "EASTMONEY",
        }
    if provider_id == "AKSHARE" and symbol.endswith(".BJ"):
        return {
            "adapter_provider_id": AKSHARE_PROVIDER_ID,
            "provider_contract_id": AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
            "upstream": AKSHARE_EASTMONEY_UPSTREAM,
        }
    if provider_id == "AKSHARE":
        return {
            "adapter_provider_id": AKSHARE_PROVIDER_ID,
            "provider_contract_id": AKSHARE_TENCENT_CONTRACT_ID,
            "upstream": AKSHARE_TENCENT_UPSTREAM,
        }
    return {
        "adapter_provider_id": BAOSTOCK_PROVIDER_ID,
        "provider_contract_id": BAOSTOCK_CONTRACT_ID,
        "upstream": "BAOSTOCK",
    }


class _ProbeCurrentCheck:
    def __init__(self, owner: "_ProbeAttemptGate") -> None:
        self._owner = owner

    def __call__(self) -> None:
        self._owner.check_current()

    def check_current(self) -> None:
        self._owner.check_current()

    def validate_result(self) -> None:
        self._owner.check_current()


class _ProbeAttemptGate:
    """Validate a single requested scope at the existing worker's wire gate."""

    def __init__(
        self,
        provider_id: str,
        symbol: str,
        start: str,
        end: str,
        *,
        operation_timeout_seconds: float,
    ) -> None:
        self.provider_id = provider_id
        self.symbol = symbol
        self.start = start
        self.end = end
        self._deadline = time.monotonic() + operation_timeout_seconds
        self.attempts: list[dict[str, Any]] = []

    def check_current(self) -> None:
        if time.monotonic() >= self._deadline:
            raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "probe deadline expired")

    check_wait_current = check_current
    current = check_current

    def _validate(self, identity: Mapping[str, Any]) -> None:
        expected = _expected_identity(self.provider_id, self.symbol)
        code, exchange = self.symbol.split(".", 1)
        common = {
            "provider_id": expected["adapter_provider_id"],
            "provider_contract_id": expected["provider_contract_id"],
            "instrument_id": f"CN.{exchange}.{code}",
            "begin": self.start,
            "end": self.end,
            "operation": "DAILY_HISTORY",
        }
        if any(identity.get(key) != value for key, value in common.items()):
            raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "probe request scope changed")
        if self.provider_id == "EFINANCE":
            if identity.get("price_basis") != "RAW" or self.attempts:
                raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "unexpected efinance attempt")
            return
        if self.provider_id != "AKSHARE":
            raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "unexpected probe guard")

        role = identity.get("endpoint_role")
        if self.symbol.endswith(".BJ"):
            valid_role = role == "EASTMONEY_DAILY" and identity.get("price_basis") == "RAW"
        else:
            valid_role = (
                (role == "TENCENT_DAILY" and identity.get("price_basis") == "RAW")
                or (role in {"TENCENT_START_DATE", "TENCENT_START_DATE_FALLBACK"}
                    and identity.get("price_basis") == "RESEARCH_ADJUSTED")
            )
        if not valid_role or len(self.attempts) >= _MAX_AKSHARE_WIRE_ATTEMPTS:
            raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "unexpected AKShare endpoint attempt")
        if identity.get("attempt") != len(self.attempts) + 1:
            raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "AKShare attempt sequence changed")

    @contextmanager
    def __call__(self, identity: Mapping[str, Any]):
        self.check_current()
        self._validate(identity)
        safe_keys = (
            "provider_id", "provider_contract_id", "instrument_id", "operation",
            "begin", "end", "price_basis", "endpoint_role", "attempt",
            "wire_begin", "wire_end",
        )
        self.attempts.append({key: identity[key] for key in safe_keys if key in identity})
        yield _ProbeCurrentCheck(self)


@contextmanager
def _akshare_worker_deadline(timeout_seconds: float):
    """Pass the CLI wall-clock limit into AKShare's existing killable worker."""
    from aq_next.data import analysis_akshare_worker

    original = analysis_akshare_worker.fetch_akshare_daily_guarded

    def fetch_with_deadline(*args: Any, **kwargs: Any):
        kwargs["timeout_seconds"] = timeout_seconds
        return original(*args, **kwargs)

    analysis_akshare_worker.fetch_akshare_daily_guarded = fetch_with_deadline
    try:
        yield
    finally:
        analysis_akshare_worker.fetch_akshare_daily_guarded = original


def _build_adapter(
    provider_id: str,
    timeout_seconds: float,
    gate: _ProbeAttemptGate,
):
    adapter = free_history._default_free_adapter_factory(
        provider_id, {"timeout": timeout_seconds}, {},
    )
    if provider_id == "EFINANCE":
        adapter._provider = EfinanceAshareProvider(
            attempt_guard=gate, timeout=timeout_seconds,
        )
        adapter.effective_timeout_seconds = adapter._provider._timeout_seconds
    elif provider_id == "AKSHARE":
        adapter._provider = AkshareAshareProvider(
            attempt_guard=gate, timeout=timeout_seconds,
        )
        adapter.effective_timeout_seconds = adapter._provider._timeout_seconds
    return adapter


def _error_code(provider_id: str, exc: Exception) -> str:
    code = getattr(exc, "code", None)
    if type(code) is str and _SAFE_CODE.fullmatch(code):
        return code
    return provider_id + "_REQUEST_FAILED"


def _base_record(provider_id: str, symbol: str, start: str, end: str, timeout: Any) -> dict[str, Any]:
    identity = _expected_identity(provider_id, symbol) if provider_id in _PROVIDERS and "." in symbol else {}
    safe_timeout = (
        float(timeout)
        if type(timeout) in {int, float} and math.isfinite(timeout)
        else None
    )
    return {
        "schema": "AQN-FREE-SOURCE-PROBE/1",
        "provider": {
            "provider_id": provider_id,
            "adapter_provider_id": identity.get("adapter_provider_id"),
            "provider_contract_id": identity.get("provider_contract_id"),
            "expected_upstream": identity.get("upstream"),
            "actual_upstream": None,
        },
        "request": {
            "symbol": symbol,
            "start": start,
            "end": end,
            "interval": "1d",
            "adjust": "raw",
            "volume_unit": "股",
            "amount_unit": "元",
            "currency": "CNY",
        },
        "timeout": {
            "configured_seconds": safe_timeout,
            "effective_request_seconds": None,
            "operation_deadline_seconds": None,
        },
        "query_started_at": None,
        "response_received_at": None,
        "data_dates": [],
        "latest_data_date": None,
        "row_count": 0,
        "sample_rows": [],
        "missing_fields": [],
        "upstream_attempts": [],
        "availability": {
            "available": False,
            "state": "UNAVAILABLE",
            "returned_field_completeness": "UNKNOWN",
            "returned_field_completeness_basis": (
                "Returned rows only; does not establish requested date-range or market coverage."
            ),
        },
        "realtime": {
            "is_realtime": False,
            "state": "NOT_REALTIME_DAILY_HISTORY",
            "publisher_available_at": None,
        },
        "errors": [],
    }


def probe_provider(
    provider_id: str,
    symbol: str,
    start: str,
    end: str,
    timeout_seconds: float,
    *,
    adapter_builder=_build_adapter,
) -> dict[str, Any]:
    """Make exactly one bounded adapter call and return a safe JSON record."""
    record = _base_record(provider_id, symbol, start, end, timeout_seconds)
    try:
        if provider_id not in _PROVIDERS:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_PROVIDER_INVALID")
        canonical, _cache_symbol = _canonical_symbol(symbol)
        if provider_id == "BAOSTOCK" and not canonical.endswith((".SH", ".SZ")):
            raise ConfiguredHistoryError("BAOSTOCK_EXCHANGE_UNSUPPORTED")
        if (not isinstance(start, str) or not isinstance(end, str)
                or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", start)
                or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", end)):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_INVALID")
        first, last = date.fromisoformat(start), date.fromisoformat(end)
        if first > last or (last - first).days >= MAX_RANGE_DAYS:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_DATE_RANGE_INVALID")
        if (type(timeout_seconds) not in {int, float}
                or not math.isfinite(timeout_seconds)
                or not 1 <= timeout_seconds <= _MAX_TIMEOUT_SECONDS):
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_TIMEOUT_INVALID")
    except (ConfiguredHistoryError, TypeError, ValueError, OverflowError) as exc:
        code = _error_code(provider_id, exc) if isinstance(exc, Exception) else "PROBE_INPUT_INVALID"
        record["errors"].append({"code": code})
        return record

    operation_timeout = min(float(timeout_seconds), 10.0) if provider_id == "EFINANCE" else float(timeout_seconds)
    gate = _ProbeAttemptGate(
        provider_id, canonical, start, end,
        operation_timeout_seconds=operation_timeout,
    )
    try:
        adapter = adapter_builder(provider_id, float(timeout_seconds), gate)
        record["timeout"].update(
            effective_request_seconds=float(adapter.effective_timeout_seconds),
            operation_deadline_seconds=operation_timeout,
        )
        record["query_started_at"] = _utc_now()
        if provider_id == "AKSHARE":
            with _akshare_worker_deadline(operation_timeout):
                response = adapter.fetch_daily(canonical, start, end, adjust="raw")
        else:
            response = adapter.fetch_daily(canonical, start, end, adjust="raw")
        record["response_received_at"] = _utc_now()
        if isinstance(response, Mapping) and isinstance(response.get("rows"), list):
            for row in response["rows"]:
                if isinstance(row, dict) and row.get("fetched_at") == "":
                    row["fetched_at"] = record["response_received_at"]
        validated = free_history._validate_free_response(
            provider_id,
            response,
            canonical=canonical,
            code=canonical.split(".", 1)[0],
            first=first,
            last=last,
            fetched_at=record["response_received_at"],
        )
        source = validated["source"]
        record["provider"].update(
            adapter_provider_id=source["adapter_provider_id"],
            provider_contract_id=source["provider_contract_id"],
            actual_upstream=source["upstream"],
        )
        rows = validated["rows"]
        record["data_dates"] = [row["date"] for row in rows]
        record["latest_data_date"] = max(record["data_dates"], default=None)
        record["row_count"] = len(rows)
        record["sample_rows"] = rows[-_SAMPLE_LIMIT:]
        record["missing_fields"] = validated["missing"]
        record["availability"] = {
            "available": bool(rows),
            "state": "AVAILABLE" if rows else "UNAVAILABLE",
            "returned_field_completeness": "PARTIAL" if validated["missing"] else "COMPLETE",
            "returned_field_completeness_basis": (
                "Returned rows only; does not establish requested date-range or market coverage."
            ),
        }
    except Exception as exc:
        record["errors"].append({"code": _error_code(provider_id, exc)})
        record["response_received_at"] = record["response_received_at"] or _utc_now()
    finally:
        record["upstream_attempts"] = list(gate.attempts)
    return record


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", required=True, choices=_PROVIDERS)
    parser.add_argument("--symbol", required=True, help="one A-share code with .SH, .SZ, or .BJ")
    parser.add_argument("--start", required=True, help="inclusive YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="inclusive YYYY-MM-DD")
    parser.add_argument("--timeout", required=True, type=float, help="operation deadline in seconds (1..60)")
    parser.add_argument("--output", type=Path, help="optional JSON file; existing files are never overwritten")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    record = probe_provider(args.provider, args.symbol, args.start, args.end, args.timeout)
    rendered = json.dumps(record, ensure_ascii=False, indent=2, allow_nan=False)
    if args.output is not None:
        try:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            with args.output.open("x", encoding="utf-8", newline="\n") as stream:
                stream.write(rendered + "\n")
        except FileExistsError:
            record["errors"].append({"code": "PROBE_OUTPUT_ALREADY_EXISTS"})
            rendered = json.dumps(record, ensure_ascii=False, indent=2, allow_nan=False)
        except OSError:
            record["errors"].append({"code": "PROBE_OUTPUT_WRITE_FAILED"})
            rendered = json.dumps(record, ensure_ascii=False, indent=2, allow_nan=False)
    print(rendered)
    return 0 if record["availability"]["available"] and not record["errors"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
