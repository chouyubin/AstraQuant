"""Research-scope market acquisition bookkeeping.

The advisory research lane reads authorized saved snapshots; it never fetches
inside the source adapter.  When no authorized market input exists for a
selected instrument, the lane asks the background source-refresh lane for one
collection round (research needs data, not trading qualification — see
``docs/planning/PRODUCT_DIRECTION_20261201.md`` §4.2) and then reports what
that lane recorded.

The source-refresh lane is the only place a personal (CONFIG/7) account admits
new daily input: it owns the saved research policy, the listing preparation and
the owner's request digests.  Re-issuing those rights from the tick thread would
bypass that contract, so this module only holds the pure helpers that decide
which instruments still lack market input, which limitation codes describe why
the gap stayed open, and how the lane's report projects into a research report.
"""
from __future__ import annotations

from typing import Any, Iterable, Mapping

MARKET = "MARKET"
ACQUIRED = "RESEARCH_MARKET_ACQUIRED"
SOURCE_FAILED = "RESEARCH_MARKET_SOURCE_FAILED"
NO_DATA_TODAY = "RESEARCH_MARKET_NO_DATA_TODAY"
SNAPSHOT_UNUSABLE = "RESEARCH_MARKET_SNAPSHOT_UNUSABLE"
NOT_ATTEMPTED = "RESEARCH_MARKET_NOT_ATTEMPTED"
SOURCE_REFRESH_PENDING = "RESEARCH_MARKET_SOURCE_REFRESH_PENDING"
MAX_LIMITATION_LENGTH = 1000

#: A source-refresh report is terminal once the lane stopped collecting.
TERMINAL_REPORT_STATUSES = frozenset({"SAVED", "NOT_READY", "BACKOFF", "PAUSED", "FAILED"})


def market_covered_symbols(entries: Iterable[Mapping[str, Any]], symbols: Iterable[str]) -> tuple[str, ...]:
    """Symbols whose MARKET input is authorized and carries a value."""
    covered = set()
    for row in entries:
        if not isinstance(row, Mapping):
            continue
        if row.get("kind") != MARKET or row.get("status") != "AVAILABLE":
            continue
        if row.get("model_input_authorized") is not True or row.get("value") is None:
            continue
        symbol = row.get("instrument_id")
        if isinstance(symbol, str) and symbol:
            covered.add(symbol)
    return tuple(symbol for symbol in symbols if symbol in covered)


def market_missing_symbols(entries: Iterable[Mapping[str, Any]], symbols: Iterable[str]) -> tuple[str, ...]:
    """Symbols still lacking authorized market input, order preserved."""
    ordered = tuple(symbols)
    covered = set(market_covered_symbols(entries, ordered))
    return tuple(symbol for symbol in ordered if symbol not in covered)


def _bounded(code: str) -> str:
    return code[:MAX_LIMITATION_LENGTH]


def _day(acquisition: Mapping[str, Any] | None) -> str:
    day = (acquisition or {}).get("market_input_day")
    return day if isinstance(day, str) and day else "UNKNOWN_DAY"


def _reason(acquisition: Mapping[str, Any] | None) -> str:
    code = (acquisition or {}).get("reason_code")
    return code if isinstance(code, str) and code else "UNKNOWN"


def acquisition_limitation(acquisition: Mapping[str, Any] | None) -> str:
    """One stable code that separates a broken source from an empty trading day.

    ``FAILED`` carries the adapter error code (the source itself did not
    answer).  ``NOT_READY`` carries the day (no usable bar exists for that
    day).  ``SAVED`` still leaves a gap only when the archived snapshot could
    not be admitted as model input, which is a distinct, non-source failure.
    """
    status = (acquisition or {}).get("status")
    if status == "FAILED":
        return _bounded(f"{SOURCE_FAILED}:{_reason(acquisition)}")
    if status == "NOT_READY":
        return _bounded(f"{NO_DATA_TODAY}:{_day(acquisition)}:{_reason(acquisition)}")
    if status == "SAVED":
        return _bounded(f"{SNAPSHOT_UNUSABLE}:{_day(acquisition)}")
    return _bounded(f"{NOT_ATTEMPTED}:{_reason(acquisition)}")


def market_gap_limitations(
    acquisition: Mapping[str, Any] | None, symbols: Iterable[str],
) -> dict[str, tuple[str, ...]]:
    """Per-symbol limitation codes for market input that is still missing."""
    missing = tuple(symbols)
    if not missing:
        return {}
    if acquisition is None:
        code = f"{NOT_ATTEMPTED}:NO_ACQUISITION_ATTEMPTED"
    else:
        code = acquisition_limitation(acquisition)
    return {symbol: (code,) for symbol in missing}


def source_refresh_acquisition(
    report: Mapping[str, Any] | None, *,
    previous_request_id: Any, waited_seconds: float, as_of: Any,
) -> dict[str, Any]:
    """Project one source-refresh report into an acquisition disposition.

    Returns ``SAVED`` only for a *new* completed report that saved daily facts,
    ``NOT_READY`` when the source answered but the day has no usable bar,
    ``FAILED`` when the lane backed off after an adapter error, and
    ``NOT_ATTEMPTED``/``SOURCE_REFRESH_PENDING`` when no new attempt completed
    inside the wait budget (a pending collection is not a source failure).
    """
    boundary = {"model_input_authorized": False, "trade_eligible": False,
                "hold_eligible": False, "orders_created": 0}
    waited = round(float(waited_seconds), 1)
    if not isinstance(report, Mapping):
        return {"status": "NOT_ATTEMPTED", "source_kind": "DAILY_MARKET_SNAPSHOT",
                "reason_code": SOURCE_REFRESH_PENDING, "attempted": False,
                "waited_seconds": waited, "as_of": as_of, **boundary}
    status = report.get("status")
    request_id = report.get("request_id")
    if status not in TERMINAL_REPORT_STATUSES or request_id == previous_request_id:
        return {"status": "NOT_ATTEMPTED", "source_kind": "DAILY_MARKET_SNAPSHOT",
                "reason_code": SOURCE_REFRESH_PENDING, "attempted": False,
                "waited_seconds": waited, "as_of": as_of,
                "observed_status": status if isinstance(status, str) else None, **boundary}
    mapped = "SAVED" if status == "SAVED" else ("NOT_READY" if status == "NOT_READY" else "FAILED")
    limitations = report.get("limitations")
    return {
        "status": mapped,
        "source_kind": report.get("source_kind") or "DAILY_MARKET_SNAPSHOT",
        "reason_code": report.get("reason_code"),
        "market_input_day": report.get("market_input_day"),
        "knowledge_cutoff": report.get("knowledge_cutoff"),
        "limitations": tuple(item for item in (limitations or ()) if isinstance(item, str))[:32],
        "attempted": True,
        "waited_seconds": waited,
        "as_of": report.get("checked_at") or as_of,
        "request_id": request_id if isinstance(request_id, str) else None,
        "observed_status": status,
        **boundary,
    }


def acquisition_summary(acquisition: Mapping[str, Any] | None, *,
                        missing_before: Iterable[str], missing_after: Iterable[str]) -> dict[str, Any]:
    """Report projection of the acquisition attempt (never model input)."""
    before = tuple(missing_before)
    after = tuple(missing_after)
    if acquisition is None:
        return {"attempted": False, "status": "NOT_ATTEMPTED",
                "missing_before": list(before), "missing_after": list(after)}
    return {
        "attempted": bool(acquisition.get("attempted", True)),
        "status": str(acquisition.get("status") or "UNKNOWN"),
        "source_kind": str(acquisition.get("source_kind") or "DAILY_MARKET_SNAPSHOT"),
        "reason_code": acquisition.get("reason_code"),
        "provider_id": acquisition.get("provider_id"),
        "snapshot_id": acquisition.get("snapshot_id"),
        "market_input_day": acquisition.get("market_input_day"),
        "knowledge_cutoff": acquisition.get("knowledge_cutoff"),
        "as_of": acquisition.get("as_of") or acquisition.get("knowledge_cutoff"),
        "waited_seconds": acquisition.get("waited_seconds"),
        "acquired": bool(acquisition.get("acquired")),
        "model_input_authorized": acquisition.get("model_input_authorized") is True,
        "trade_eligible": acquisition.get("trade_eligible") is True,
        "orders_created": acquisition.get("orders_created", 0),
        "missing_before": list(before),
        "missing_after": list(after),
        "limitations": list(acquisition.get("limitations") or ()),
    }
