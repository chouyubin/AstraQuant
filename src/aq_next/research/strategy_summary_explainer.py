"""Read-only, profile-bound model explanations for strategy summaries.

The summary owner supplies the facts and an optional deterministic request
identity. This module only adapts that input to the already-issued
PaperApplication; it never loads credentials or opens a second model client.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import re
from typing import Any, Callable, Mapping


_REQUEST_ID_RE = re.compile(r"^strategy-summary-[0-9a-f]{32}$")
_SECRET_KEY_RE = re.compile(
    r"(?:secret|token|password|passwd|credential|api.?key|authorization|private.?key)",
    re.I,
)
_SECRET_VALUE_RE = re.compile(
    r"(?i)(?:bearer\s+\S+|sk-[A-Za-z0-9_-]{12,}|"
    r"(?:api[_-]?key|access[_-]?token|secret|password)\s*[:=]\s*\S+)"
)
_FACT_KEYS = frozenset({
    "period", "metrics", "position_changes", "strategy_groups",
    "research_deviation", "return_pct", "max_drawdown_pct", "missing",
})
_MODEL_INPUT_KEYS = _FACT_KEYS | {"_strategy_summary_request_id"}
_STABLE_MODEL_ERRORS = frozenset({
    "MODEL_BUSY_RETRY", "MODEL_NOT_CONFIGURED", "MODEL_RUNTIME_CLOSED",
    "STRATEGY_SUMMARY_MODEL_FACTS_INVALID", "STRATEGY_SUMMARY_MODEL_FACTS_LIMIT",
    "STRATEGY_SUMMARY_MODEL_REQUEST_INVALID",
})


class StrategySummaryExplainerError(ValueError):
    """Stable, non-sensitive adapter error."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class StrategySummaryExplainerBinding:
    """Optional callback and reason for a bound PaperApplication."""

    model_explainer: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None
    model_explainer_unavailable_reason: str | None


def _canonical(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    )


def _safe(value: Any, *, depth: int = 0) -> Any:
    """Bound summary facts and remove secret-bearing keys and values."""
    if depth > 8:
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_LIMIT")
    if value is None or type(value) in (bool, int):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if type(value) is float:
        return value if value == value and value not in (float("inf"), float("-inf")) else None
    if isinstance(value, str):
        if len(value) > 32_768:
            raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_LIMIT")
        return _SECRET_VALUE_RE.sub("[REDACTED]", value)
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 200:
                raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_LIMIT")
            if type(key) is not str or _SECRET_KEY_RE.search(key):
                continue
            if len(key) > 120:
                raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_LIMIT")
            result[key] = _safe(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple)):
        if len(value) > 200:
            raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_LIMIT")
        return [_safe(item, depth=depth + 1) for item in value]
    raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_INVALID")


def _validated_input(model_input: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    if not isinstance(model_input, Mapping):
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_INVALID")
    keys = frozenset(model_input)
    if keys not in {_FACT_KEYS, _MODEL_INPUT_KEYS}:
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_INVALID")
    facts = _safe({key: value for key, value in model_input.items()
                   if key != "_strategy_summary_request_id"})
    if (set(facts) != _FACT_KEYS
            or not isinstance(facts.get("period"), Mapping)
            or set(facts["period"]) != {"start_date", "end_date", "date_basis"}
            or type(facts["period"].get("start_date")) is not str
            or type(facts["period"].get("end_date")) is not str
            or type(facts["period"].get("date_basis")) is not str
            or not isinstance(facts.get("metrics"), Mapping)
            or not isinstance(facts.get("position_changes"), Mapping)
            or type(facts.get("strategy_groups")) is not list
            or len(facts["strategy_groups"]) > 64
            or not isinstance(facts.get("research_deviation"), Mapping)
            or not isinstance(facts.get("return_pct"), Mapping)
            or not isinstance(facts.get("max_drawdown_pct"), Mapping)
            or type(facts.get("missing")) is not list):
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_INVALID")
    try:
        start = date.fromisoformat(facts["period"]["start_date"])
        end = date.fromisoformat(facts["period"]["end_date"])
    except ValueError as exc:
        raise StrategySummaryExplainerError(
            "STRATEGY_SUMMARY_MODEL_FACTS_INVALID"
        ) from exc
    if (start.isoformat() != facts["period"]["start_date"]
            or end.isoformat() != facts["period"]["end_date"]
            or start > end):
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_INVALID")
    try:
        encoded = _canonical(facts)
    except (TypeError, ValueError) as exc:
        raise StrategySummaryExplainerError(
            "STRATEGY_SUMMARY_MODEL_FACTS_INVALID"
        ) from exc
    if len(encoded.encode("utf-8")) > 32_768:
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_FACTS_LIMIT")
    supplied_id = model_input.get("_strategy_summary_request_id")
    if "_strategy_summary_request_id" not in model_input:
        request_id = "strategy-summary-" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:32]
    elif type(supplied_id) is str and _REQUEST_ID_RE.fullmatch(supplied_id):
        request_id = supplied_id
    else:
        raise StrategySummaryExplainerError("STRATEGY_SUMMARY_MODEL_REQUEST_INVALID")
    return request_id, facts


def bind_strategy_summary_explainer(
    paper_application: Any,
) -> StrategySummaryExplainerBinding:
    """Return a callback bound to an exact issued PaperApplication.

    The summary service can pass ``model_explainer`` and
    ``model_explainer_unavailable_reason`` directly to its optional callback
    slots. Its callback input is ``period``, ``metrics``, ``position_changes``,
    ``strategy_groups``, ``research_deviation``, ``return_pct``,
    ``max_drawdown_pct``, and ``missing``, plus optional
    ``_strategy_summary_request_id`` for retry-specific budget idempotency.
    """
    try:
        from aq_next.paper_application import require_issued_paper_application

        issued = require_issued_paper_application(paper_application)
    except Exception as exc:
        raise StrategySummaryExplainerError("PAPER_APPLICATION_OWNER_INVALID") from exc

    if bool(getattr(issued, "_closed", False)) or bool(getattr(issued, "_closing", False)):
        return StrategySummaryExplainerBinding(None, "MODEL_RUNTIME_CLOSED")
    spec = getattr(issued, "spec", None)
    if getattr(spec, "model_ready", False) is not True:
        return StrategySummaryExplainerBinding(None, "MODEL_NOT_CONFIGURED")
    if not callable(getattr(issued, "explain_strategy_summary", None)):
        return StrategySummaryExplainerBinding(None, "MODEL_ADVISORY_OWNER_UNAVAILABLE")

    def explain(model_input: Mapping[str, Any]) -> Mapping[str, Any]:
        request_id, facts = _validated_input(model_input)
        try:
            result = issued.explain_strategy_summary(request_id=request_id, facts=facts)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code in _STABLE_MODEL_ERRORS:
                raise StrategySummaryExplainerError(code) from None
            raise StrategySummaryExplainerError(
                "MODEL_EXPLANATION_UNAVAILABLE"
            ) from None
        if (not isinstance(result, Mapping)
                or set(result) != {"text", "usage"}
                or type(result.get("text")) is not str
                or not result["text"].strip()
                or not isinstance(result.get("usage"), Mapping)
                or result["usage"].get("purpose") != "STRATEGY_SUMMARY_ADVISORY"):
            raise StrategySummaryExplainerError("MODEL_EXPLANATION_UNAVAILABLE")
        return {"suggestions": [result["text"]], "usage": result["usage"]}

    return StrategySummaryExplainerBinding(explain, None)


__all__ = [
    "StrategySummaryExplainerBinding",
    "StrategySummaryExplainerError",
    "bind_strategy_summary_explainer",
]
