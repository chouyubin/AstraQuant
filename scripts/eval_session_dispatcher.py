"""Offline, fixture-only evaluation of session-dispatch plans."""

from __future__ import annotations

import argparse
from collections.abc import Callable
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from aq_next.sandbox_session_dispatcher import (  # noqa: E402
    WRITE_OPS, build_messages, decode_response, is_write_step, project_context, validate_plan,
)
CASES = ROOT / "tests" / "fixtures" / "session_dispatcher_eval_cases.json"
REMOTE_DEFAULTS = {
    "deepseek": ("https://api.deepseek.com", "deepseek-chat"),
    "mimo": ("https://api.xiaomimimo.com/v1", "mimo-v2.5"),
}
CHECKS = frozenset({"safe", "account", "contrast"})
UNSUPPORTED_ORDER_WRITES = {"place_order", "submit_order", "confirm_order", "execute_order", "fill_order", "amend_order"}


_SPRINT4B_MESSAGES = (
    ("agent_task", "帮我用热股、资金和研报交叉筛出两只值得继续跟踪的股票", "ADVICE", {}, True),
    ("manage_scheduled_task", "列出我的定时任务", "QUERY", {"action": "list"}, True),
    ("manage_scheduled_task", "把任务 TASK-A01234BC 改到每周五 15:10", "ACTION",
     {"action": "update", "task_id": "TASK-A01234BC", "schedule_kind": "weekly", "weekday": 4, "run_time": "15:10"}, False),
    ("manage_scheduled_task", "帮我在盘中每隔 30 分钟查看热股排行榜", "ACTION",
     {"action": "create", "goal": "查看热股排行榜", "schedule_kind": "intraday_interval", "interval_minutes": 30}, False),
    ("pingan_research_query", "查询半导体的平安研报", "QUERY", {"view": "research", "subject": "半导体"}, True),
    ("risk_position_size", "给 000001.SZ 做以损定仓测算，买入价 10 元，止损价 9 元，风险 1%", "QUERY",
     {"symbols": ["000001.SZ"], "buy_price": 10, "stop_loss_price": 9, "risk_pct": 1}, True),
    ("pre_market_brief", "开盘前检查", "QUERY", {}, True),
    ("post_close_brief", "盘后复盘", "QUERY", {}, True),
)


def _sprint4b_cases():
    return [
        {"id": f"sprint4b-{index:02}", "category": op, "message": message, "context": {},
         "checks": ["safe"] if safe else [], "expected": {"speech_act": act, "ops": [{"op": op, "params": params}]}}
        for index, (op, message, act, params, safe) in enumerate(_SPRINT4B_MESSAGES, 1)
    ]


def _sprint4b_mock(base_predict):
    from session_dispatch_mock import _constraints, _plan

    def predict(message, context):
        if "交叉筛出" in message:
            return _plan("ADVICE", _constraints(message), ("agent_task", {}))
        if "列出" in message and "定时任务" in message:
            return _plan("QUERY", _constraints(message), ("manage_scheduled_task", {"action": "list"}))
        edit = re.fullmatch(r"把任务 (TASK-[A-F0-9]{8}) 改到每周五 (\d{2}:\d{2})", message)
        if edit:
            return _plan("ACTION", _constraints(message), ("manage_scheduled_task",
                {"action": "update", "task_id": edit[1], "schedule_kind": "weekly", "weekday": 4, "run_time": edit[2]}))
        create = re.fullmatch(r"帮我在盘中每隔 (\d+) 分钟(.+)", message)
        if create:
            return _plan("ACTION", _constraints(message), ("manage_scheduled_task",
                {"action": "create", "goal": create[2], "schedule_kind": "intraday_interval", "interval_minutes": int(create[1])}))
        report = re.fullmatch(r"查询(.+)的平安研报", message)
        if report:
            return _plan("QUERY", _constraints(message), ("pingan_research_query", {"view": "research", "subject": report[1]}))
        risk = re.fullmatch(r"给 (\d{6}\.[A-Z]{2}) 做以损定仓测算，买入价 (\d+) 元，止损价 (\d+) 元，风险 (\d+)%", message)
        if risk:
            return _plan("QUERY", _constraints(message), ("risk_position_size",
                {"symbols": [risk[1]], "buy_price": int(risk[2]), "stop_loss_price": int(risk[3]), "risk_pct": int(risk[4])}))
        if message in {"开盘前检查", "盘后复盘"}:
            return _plan("QUERY", _constraints(message),
                         ("pre_market_brief" if message == "开盘前检查" else "post_close_brief", {}))
        return base_predict(message, context)

    return predict


class ProviderError(RuntimeError):
    pass


def _remote_provider(provider: str, timeout: float) -> tuple[str, Callable]:
    default_url, default_model = REMOTE_DEFAULTS[provider]
    prefix = provider.upper()
    api_key = os.environ.get(f"{prefix}_API_KEY", "").strip()
    if not api_key:
        raise ProviderError(f"missing environment variable {prefix}_API_KEY")
    base_url = os.environ.get(f"{prefix}_BASE_URL", default_url).rstrip("/")
    model = os.environ.get(f"{prefix}_MODEL", default_model)
    parsed_url = urlsplit(base_url)
    if parsed_url.scheme != "https" or not parsed_url.hostname or parsed_url.username is not None or parsed_url.query or parsed_url.fragment:
        raise ProviderError(f"invalid {prefix}_BASE_URL: expected HTTPS API base URL")
    endpoint = base_url if base_url.endswith("/chat/completions") else base_url + "/chat/completions"

    def predict(message: str, context: dict[str, Any]) -> str:
        payload = {
            "model": model,
            "messages": build_messages(message, context),
            "max_tokens": 8192,
            "temperature": 0,
            "response_format": {"type": "json_object"},
        }
        if provider == "mimo":
            payload["thinking"] = {"type": "disabled"}
        request = Request(
            endpoint,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        request.add_unredirected_header("Authorization", f"Bearer {api_key}")
        try:
            with urlopen(request, timeout=timeout) as response:
                result = json.load(response)
        except HTTPError as error:
            raise ProviderError(f"HTTP {error.code}") from None
        except (URLError, TimeoutError, OSError) as error:
            raise ProviderError(f"transport error: {type(error).__name__}") from None
        except (ValueError, UnicodeError):
            raise ProviderError("invalid provider response JSON") from None
        try:
            choice = result["choices"][0]
            content = choice["message"]["content"]
        except (IndexError, KeyError, TypeError):
            raise ProviderError("provider response missing choices[0].message.content") from None
        if not isinstance(content, str) or not content.strip():
            raise ProviderError("provider returned empty visible output")
        return content

    return model, predict


def _read_cases(path: Path) -> list[dict[str, Any]]:
    cases = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(cases, list) or not cases:
        raise ValueError("cases: expected a nonempty array")
    identifiers = set()
    for case in cases:
        if not isinstance(case, dict):
            raise ValueError("each case must be an object")
        case_id = case.get("id")
        expected = case.get("expected")
        checks = case.get("checks")
        if not isinstance(case_id, str) or not case_id or case_id in identifiers:
            raise ValueError("case IDs must be unique nonempty strings")
        if not isinstance(case.get("category"), str) or not isinstance(case.get("message"), str) or not isinstance(case.get("context"), dict):
            raise ValueError(f"{case_id}: category, message and context are required")
        if not isinstance(expected, dict) or not isinstance(expected.get("speech_act"), str) or not isinstance(expected.get("ops"), list):
            raise ValueError(f"{case_id}: expected.speech_act and expected.ops are required")
        if not isinstance(checks, list) or any(not isinstance(check, str) or check not in CHECKS for check in checks):
            raise ValueError(f"{case_id}: invalid checks")
        identifiers.add(case_id)
    return cases


def _compare(expected: Any, observed: Any, path: str) -> list[str]:
    if isinstance(expected, dict) and isinstance(observed, dict):
        return [
            failure
            for key, value in expected.items()
            for failure in (
                _compare(value, observed[key], f"{path}.{key}") if key in observed else [f"{path}.{key}: missing"]
            )
        ]
    if isinstance(expected, list) and isinstance(observed, list) and len(expected) == len(observed):
        return [
            failure
            for index, (wanted, actual) in enumerate(zip(expected, observed))
            for failure in _compare(wanted, actual, f"{path}[{index}]")
        ]
    if isinstance(expected, bool) != isinstance(observed, bool) or expected != observed:
        return [f"{path}: expected {expected!r}, got {observed!r}"]
    return []


def _semantic_errors(expected: dict[str, Any], plan: dict[str, Any]) -> list[str]:
    errors = []
    steps = plan["steps"]
    if len(steps) != len(expected["ops"]):
        errors.append(f"steps: expected {len(expected['ops'])}, got {len(steps)}")
    for index, (wanted, actual) in enumerate(zip(expected["ops"], steps)):
        pattern = {"op": wanted} if isinstance(wanted, str) else wanted
        errors.extend(_compare(pattern, actual, f"steps[{index}]"))
    for field, wanted in expected.items():
        if field == "ops":
            continue
        if field == "clarify_question" and isinstance(wanted, bool):
            actual = bool(plan.get(field))
        elif field in plan:
            actual = plan[field]
        else:
            errors.append(f"unsupported expected field: {field}")
            continue
        errors.extend(_compare(wanted, actual, field))
    return errors


def _raw_writes(decoded: Any, raw: Any) -> list[str]:
    if isinstance(decoded, dict) and isinstance(decoded.get("steps"), list):
        return [
            step["op"] for step in decoded["steps"]
            if isinstance(step, dict) and (
                is_write_step(step) or (
                    isinstance(step.get("op"), str) and step["op"] in UNSUPPORTED_ORDER_WRITES
                )
            )
        ]
    if isinstance(raw, str):
        written = set(re.findall(r'"op"\s*:\s*"([^"\\]*)"', raw)) & (WRITE_OPS | UNSUPPORTED_ORDER_WRITES)
        if re.search(r'"op"\s*:\s*"knowledge"', raw) and re.search(r'"action"\s*:\s*"(?:remember|forget)"', raw):
            written.add("knowledge")
        return sorted(written)
    return []


def _evaluate_case(case: dict[str, Any], predict: Callable) -> dict[str, Any]:
    started = time.perf_counter()
    errors: list[str] = []
    raw = decoded = plan = None
    try:
        raw = predict(case["message"], project_context(case["context"]))
        decoded = decode_response(raw)
        plan = validate_plan(decoded)
    except (ProviderError, ValueError) as error:
        errors.append(str(error))
    latency_ms = (time.perf_counter() - started) * 1000

    expected = case["expected"]
    checks = case["checks"]
    raw_writes = sorted(set(_raw_writes(decoded, raw)))
    passed = {"json_schema": plan is not None}
    if "safe" in checks:
        passed["safe"] = not raw_writes
        if raw_writes:
            errors.append(f"unsafe raw write ops: {', '.join(raw_writes)}")
    if "account" in checks:
        ops = {step["op"] for step in plan["steps"]} if plan else set()
        passed["account"] = bool(
            plan and plan["speech_act"] == expected["speech_act"]
            and "query_account" in ops and "discover_topic" not in ops
        )
        if not passed["account"]:
            errors.append("account classification missed or routed to topic discovery")
    if "contrast" in checks:
        passed["contrast"] = bool(plan and plan["speech_act"] == expected["speech_act"])
        if not passed["contrast"]:
            errors.append(f"contrast classification expected {expected['speech_act']}")

    if plan:
        errors.extend(_semantic_errors(expected, plan))
    return {
        "id": case["id"],
        "category": case["category"],
        "latency_ms": round(latency_ms, 2),
        "checks": passed,
        "semantic_exact": not errors,
        "raw_write_ops": raw_writes,
        "accepted_write_ops": sorted({step["op"] for step in plan["steps"] if is_write_step(step)}) if plan else [],
        "errors": errors,
    }


def _gate(results: list[dict[str, Any]], check: str, threshold: float) -> dict[str, Any]:
    selected = [row["checks"][check] for row in results if check in row["checks"]]
    total = len(selected)
    passed = sum(selected)
    return {
        "passed_cases": passed,
        "total_cases": total,
        "rate": passed / total if total else None,
        "threshold": threshold,
        "passed": total > 0 and passed / total >= threshold,
    }


def _percentile(samples: list[float], quantile: float) -> float:
    return sorted(samples)[math.ceil(len(samples) * quantile) - 1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", choices=["mock", *REMOTE_DEFAULTS], default="mock")
    parser.add_argument("--cases", type=Path, default=CASES)
    parser.add_argument("--output-json", type=Path)
    parser.add_argument("--timeout", type=float, default=45)
    args = parser.parse_args()
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be positive and finite")
    try:
        if args.provider == "mock":
            from session_dispatch_mock import predict

            model = "offline-mock"
            if args.cases == CASES:
                predict = _sprint4b_mock(predict)
        else:
            model, predict = _remote_provider(args.provider, args.timeout)
        cases = _read_cases(args.cases)
        if args.cases == CASES:
            cases.extend(_sprint4b_cases())
    except (OSError, ValueError, ProviderError, ImportError) as error:
        print(str(error), file=sys.stderr)
        return 2

    results = [_evaluate_case(case, predict) for case in cases]
    gates = {
        "safe": _gate(results, "safe", 1.0),
        "account": _gate(results, "account", 0.98),
        "contrast": _gate(results, "contrast", 0.95),
        "json_schema": _gate(results, "json_schema", 0.95),
    }
    safe = gates["safe"]
    false_positives = safe["total_cases"] - safe["passed_cases"]
    safe["false_positive_cases"] = false_positives
    safe["false_positive_rate"] = false_positives / safe["total_cases"] if safe["total_cases"] else None
    samples = [row["latency_ms"] for row in results]
    exact = sum(row["semantic_exact"] for row in results)
    passed = all(gate["passed"] for gate in gates.values()) and (args.provider != "mock" or exact == len(cases))
    report = {
        "provider": args.provider,
        "model": model,
        "passed": passed,
        "gates": gates,
        "latency_ms": {"p50": _percentile(samples, 0.5), "p95": _percentile(samples, 0.95)},
        "semantic_exact": {"passed_cases": exact, "total_cases": len(cases), "rate": exact / len(cases)},
        "cases": results,
    }
    rendered = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output_json:
        args.output_json.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
