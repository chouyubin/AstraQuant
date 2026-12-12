"""Deterministic A-share research calculations and local factor projections."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Mapping, Sequence
import datetime
import decimal
from hashlib import sha256
from io import BytesIO
import json
import math
import os
from pathlib import Path, PureWindowsPath
import pickle
from queue import Empty, Queue
import re
import signal
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock, Thread, TIMEOUT_MAX
from time import monotonic
from types import FunctionType, MappingProxyType, SimpleNamespace
from typing import Any

from .persistence.path_guard import PathGuardError, assert_owned_directory, assert_regular_owned_file


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value.strip().removesuffix("%") if isinstance(value, str) else value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _wilder(values: Sequence[float]) -> float:
    average = statistics.mean(values[:14])
    for value in values[14:]:
        average += (value - average) / 14
    return average


def _macd(closes: list[float]) -> dict[str, Any] | None:
    if len(closes) < 26:
        return None
    fast = slow = closes[0]
    dea = difference = 0.0
    for close in closes[1:]:
        previous = difference
        fast += (close - fast) * (2 / 13)
        slow += (close - slow) * (2 / 27)
        dif = fast - slow
        dea += (dif - dea) * (2 / 10)
        difference = dif - dea
    cross = "NONE"
    if previous <= 0 < difference:
        cross = "GOLDEN"
    elif previous >= 0 > difference:
        cross = "DEAD"
    return {"dif": dif, "dea": dea, "hist": 2 * difference, "cross": cross}


def compute_technical_indicators(bars: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Use chronological bars, first-close EMA seeds and Wilder RSI/ATR."""
    closes, highs, lows, volumes = [], [], [], []
    for index, bar in enumerate(bars):
        for field, series in (("close", closes), ("high", highs), ("low", lows), ("volume", volumes)):
            value = _number(bar.get(field))
            if value is None or value < 0:
                raise ValueError(f"bars[{index}].{field} must be finite and nonnegative")
            series.append(value)
        if not lows[-1] <= closes[-1] <= highs[-1]:
            raise ValueError(f"bars[{index}] close must be within the high/low range")

    count = len(bars)
    periods = (5, 10, 20, 60)
    ma = {f"ma{days}": statistics.mean(closes[-days:]) if count >= days else None for days in periods}
    previous_ma20 = statistics.mean(closes[-25:-5]) if count >= 25 else None
    slope = ma["ma20"] - previous_ma20 if previous_ma20 is not None else None
    # Keep the available lookback length in the projection for existing callers.
    high_window = min(60, count) if count >= 20 else None
    high_60d = max(highs[-60:]) if count >= 60 else None
    alignment = "INSUFFICIENT_BARS"
    if count >= max(periods):
        short, medium, long, longest = ma.values()
        alignment = "BULLISH" if short > medium > long > longest else (
            "BEARISH" if short < medium < long < longest else "MIXED"
        )

    rsi = atr = volume_ratio = None
    if count >= 15:
        changes = [current - previous for previous, current in zip(closes, closes[1:])]
        gain = _wilder([max(change, 0) for change in changes])
        loss = _wilder([max(-change, 0) for change in changes])
        rsi = 100 * gain / (gain + loss) if gain or loss else 50.0
    if count >= 14:
        ranges = [highs[0] - lows[0]]
        ranges.extend(max(high, previous) - min(low, previous) for high, low, previous in zip(highs[1:], lows[1:], closes))
        atr = _wilder(ranges)
    if count >= 6:
        prior_volume = statistics.mean(volumes[-6:-1])
        if prior_volume > 0:
            volume_ratio = volumes[-1] / prior_volume

    macd = _macd(closes)
    signals = []
    if count >= 21 and closes[-1] > max(highs[-21:-1]):
        signals.append("BREAKOUT_20D_HIGH")
    if volume_ratio is not None:
        if volume_ratio >= 1.5:
            signals.append("VOLUME_SURGE")
        if volume_ratio < 1 and closes[-1] < closes[-2]:
            signals.append("PULLBACK_SHRINK_VOLUME")
    if macd and macd["cross"] != "NONE":
        signals.append(f"MACD_{macd['cross']}_CROSS")
    return {
        "bar_count": count, "latest_close": closes[-1] if count else None,
        "latest_time": (bars[-1].get("time") or bars[-1].get("date")) if count else None,
        "ma": ma, "ma_alignment": alignment, "macd": macd, "rsi14": rsi,
        "ma20_slope": slope, "ma20_slope_pct": slope / previous_ma20 * 100 if previous_ma20 else None,
        "high_60d": high_60d, "high_60d_window": high_window,
        "distance_to_60d_high_pct": (closes[-1] - high_60d) / high_60d * 100 if high_60d else None,
        "volume_ratio_5d": volume_ratio, "atr14": atr, "signals": signals,
        "support_20d": min(lows[-20:]) if count >= 20 else None,
        "resistance_20d": max(highs[-20:]) if count >= 20 else None,
    }


def daily_bar_freshness(bars, source, supplied=None):
    from aq_next.data.freshness import assess_market_freshness

    latest = bars[-1] if bars else {}
    origin = latest.get("source") or latest.get("provider_id") or source or (supplied or {}).get("source")
    record = assess_market_freshness(
        source=origin,
        observed_at=latest.get("time") or latest.get("date"), max_age_seconds=7 * 86400,
    )
    if origin and not record["source"]:
        record["raw_source"] = origin
    if supplied and supplied.get("freshness_status") in {"STALE", "UNKNOWN"}:
        if record["freshness_status"] == "FRESH":
            record["freshness_status"] = supplied["freshness_status"]
        if supplied.get("reason"):
            record["reason"] = supplied["reason"]
    return record


def evaluate_holding_radar(symbol, bars, *, name="", position=None, snapshot=None,
                           source=None, observed_at=None, freshness=None) -> dict:
    """Project daily support, resistance and ATR levels from chronological bars."""
    technical = compute_technical_indicators(bars)
    if freshness is None:
        supplied = (snapshot or {}).get("daily_freshness") or (snapshot or {}).get("freshness")
        freshness = daily_bar_freshness(bars, source, supplied)
    status = freshness["freshness_status"]
    snapshot = {**(snapshot or {}), "name": name or (snapshot or {}).get("name", "")}
    basics = evaluate_fundamentals_and_events(snapshot)
    close, ma5, ma20 = technical["latest_close"], technical["ma"]["ma5"], technical["ma"]["ma20"]
    slope = technical["ma20_slope_pct"]
    support, resistance, atr = (technical[key] for key in ("support_20d", "resistance_20d", "atr14"))
    stance, buy_zone, stop_loss, take_profit = "WATCH", None, None, None
    if status == "FRESH" and close and ma20 is not None and atr:
        stop_loss = max(0.0, ma20 - 1.5 * atr, support if support < ma20 else 0.0) or None
        take_profit = {"price": resistance, "trailing_distance": 1.5 * atr}
        if slope is not None and slope > 0 and ma5 >= ma20 and not basics["risk_flags"]:
            buy_zone = {"low": ma20, "high": ma20 + atr}
        if stop_loss is not None and close <= stop_loss:
            stance = "STOP_LOSS_WATCH"
        elif basics["risk_flags"] or (close < ma20 and slope is not None and slope < 0):
            stance = "REDUCE"
        elif slope is not None and close >= ma20:
            stance = "BUY_ZONE" if buy_zone and close <= buy_zone["high"] else "HOLD"
    labels = {"BUY_ZONE": "进入关注买区", "HOLD": "持有观察", "REDUCE": "减仓评估",
              "STOP_LOSS_WATCH": "止损观察", "WATCH": "继续观察"}
    distance = technical["distance_to_60d_high_pct"]

    def display(value, suffix=""):
        return f"{value:.2f}{suffix}" if value is not None else "暂无"

    title = " ".join(str(snapshot["name"]).split())
    zone = f"{buy_zone['low']:.2f}–{buy_zone['high']:.2f}" if buy_zone else "暂无"
    reason = None if status == "FRESH" else freshness.get("reason") or (
        "日线已过期" if status == "STALE" else "日线来源或时间未知"
    )
    return {
        "symbol": symbol, "name": title, "latest_close": close, "ma5": ma5, "ma20": ma20,
        "ma20_slope": technical["ma20_slope"], "ma20_slope_pct": slope,
        "high_60d": technical["high_60d"], "distance_to_60d_high_pct": distance,
        "high_60d_window": technical["high_60d_window"], "volume_ratio_5d": technical["volume_ratio_5d"],
        "rsi14": technical["rsi14"], "support_20d": support, "resistance_20d": resistance,
        "action_stance": stance, "buy_zone": buy_zone, "stop_loss": stop_loss, "take_profit": take_profit,
        "position": position, "source": freshness.get("source") or freshness.get("raw_source") or source,
        "observed_at": freshness.get("observed_at") or observed_at or technical["latest_time"],
        "daily_freshness": freshness, "degraded_reason": reason,
        "summary_line": f"{symbol} {title} · 资料不足：{reason}（{status}）" if reason else (
            f"{symbol} {title} · {labels[stance]}｜收盘 {display(close)}｜"
            f"MA5 {display(ma5)}｜MA20 {display(ma20)}｜MA20斜率 {display(slope, '%')}｜"
            f"距60日高 {display(distance, '%')}｜买区 {zone}｜止损参考 {display(stop_loss)}｜"
            f"压力 {display(resistance)}｜移动止盈回撤 {display(take_profit['trailing_distance'] if take_profit else None)}"
        ),
    }


_FUNDAMENTAL_NUMBERS = ("revenue_yoy_pct", "net_profit_yoy_pct", "pe_ttm", "pb", "main_net_inflow", "sector_strength")
_EVENT_FLAGS = {
    "ST": r"(?<![A-Za-z])\*?ST(?![A-Za-z])|特别处理|退市风险警示",
    "SHAREHOLDER_REDUCTION": r"减持|SHAREHOLDER_REDUCTION|SELLDOWN",
    "SHARE_UNLOCK": r"解禁|SHARE_UNLOCK",
    "EARNINGS_LOSS_WARNING": r"预亏|首亏|续亏|预告.*亏损|预计.*亏损|EARNINGS_LOSS_WARNING",
    "SUSPENSION": r"停牌|SUSPENSION|SUSPENDED",
}


def evaluate_fundamentals_and_events(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    numbers = {field: _number(snapshot.get(field)) for field in _FUNDAMENTAL_NUMBERS}
    name = str(snapshot.get("name") or "").strip()
    st_value = str(snapshot.get("is_st")).strip().lower()
    is_st = True if st_value in {"true", "1", "是"} or re.match(r"^S?\*?ST", name, re.I) else (
        False if name or st_value in {"false", "0", "否"} else None
    )
    raw_flags, events = snapshot.get("risk_flags") or (), snapshot.get("events") or ()
    flags = dict.fromkeys((raw_flags,) if isinstance(raw_flags, str) else raw_flags)
    if isinstance(events, (str, Mapping)):
        events = (events,)
    for event in (*flags, *events):
        message = str(event)
        if isinstance(event, Mapping):
            message = " ".join(str(event.get(key) or "") for key in ("type", "title", "text", "content"))
        for flag, pattern in _EVENT_FLAGS.items():
            if re.search(pattern, message, re.I):
                flags[flag] = None
    if is_st or "ST" in flags:
        is_st = True
        flags["ST"] = None
    return {**numbers, "sector": snapshot.get("sector"), "is_st": is_st,
            "risk_flags": list(flags), "missing_fields": [field for field, value in numbers.items() if value is None]}


_NUMERIC_RULES = {
    "min_volume_ratio": ("volume_ratio_5d", min), "max_volume_ratio": ("volume_ratio_5d", max),
    "rsi_min": ("rsi14", min), "rsi_max": ("rsi14", max), "pe_max": ("pe_ttm", max),
    "min_main_net_inflow": ("main_net_inflow", min),
    "min_market_cap": ("market_cap", min), "max_market_cap": ("market_cap", max),
    "distance_to_60d_high_min_pct": ("distance_to_60d_high_pct", min),
    "distance_to_60d_high_max_pct": ("distance_to_60d_high_pct", max),
}
_TECHNICAL_RULE_FIELDS = {"volume_ratio_5d", "rsi14", "distance_to_60d_high_pct"}
_POSITIVE_RULES = {"positive_ma20_slope": "ma20_slope_pct", "positive_main_net_inflow": "main_net_inflow",
                   "strong_sector": "sector_strength", "positive_growth": "net_profit_yoy_pct",
                   "positive_pe": "pe_ttm"}
_PATTERN_RULES = {"ma5_gt_ma10_gt_ma20", "ma20_gt_ma60", "no_risk_flags", "above_ma20_or_golden_cross"}
_SCREEN_RULES = {*_NUMERIC_RULES, *_POSITIVE_RULES, *_PATTERN_RULES,
                 "exclude_st", "ma_alignment", "required_signals", "sector_in", "top_n"}


def screen_candidates(universe_rows: Sequence[Mapping[str, Any]], rules: Mapping[str, Any]) -> dict[str, Any]:
    """Accept flat metric rows or raw bars; score by the number of distinct technical signals."""
    numeric_rules = []
    for rule, (field, limit) in _NUMERIC_RULES.items():
        if rules.get(rule) is not None:
            threshold = _number(rules[rule])
            if threshold is None:
                raise ValueError(f"{rule} must be a finite number")
            numeric_rules.append((rule, field, limit, threshold))

    top_n = max(0, min(50, int(rules.get("top_n", 10))))
    required = set(rules.get("required_signals") or ())
    alignment, sectors = rules.get("ma_alignment"), rules.get("sector_in")
    matched, rejected, rejections = [], Counter(), []
    for row in universe_rows:
        bars = row.get("bars")
        technical = compute_technical_indicators(bars) if bars is not None else row
        basics = evaluate_fundamentals_and_events(row)
        signals = sorted(set(technical.get("signals") or ()))
        technical_origin = bars[-1] if bars else row
        field_origins = row.get("field_sources") or {}
        checks = {}
        if rules.get("exclude_st", True):
            checks["exclude_st"] = (basics["is_st"], basics["is_st"] is False, row)
        if alignment is not None:
            value = technical.get("ma_alignment")
            checks["ma_alignment"] = (None if value == "INSUFFICIENT_BARS" and value != alignment else value,
                                      value == alignment, technical_origin)
        for rule, field, limit, threshold in numeric_rules:
            is_technical = field in _TECHNICAL_RULE_FIELDS
            value = _number((technical if is_technical else row).get(field))
            origin = technical_origin if is_technical else field_origins.get(field, {}) if field in _FUNDAMENTAL_NUMBERS else row
            checks[rule] = (value, value is not None and limit(value, threshold) == threshold, origin)
        for rule, field in _POSITIVE_RULES.items():
            if rules.get(rule):
                data = technical if field == "ma20_slope_pct" else basics
                value = _number(data.get(field))
                origin = technical_origin if data is technical else field_origins.get(field, {})
                checks[rule] = (value, value is not None and value > 0, origin)
        ma = technical.get("ma", technical)
        if not isinstance(ma, Mapping):
            raise ValueError("ma must be a mapping")
        for rule, periods in (("ma5_gt_ma10_gt_ma20", (5, 10, 20)), ("ma20_gt_ma60", (20, 60))):
            if rules.get(rule):
                values = [_number(ma.get(f"ma{period}")) for period in periods]
                passed = all(value is not None for value in values) and all(
                    left > right for left, right in zip(values, values[1:])
                )
                checks[rule] = (values if all(value is not None for value in values) else None, passed, technical_origin)
        if rules.get("no_risk_flags"):
            flags = basics["risk_flags"] or row.get("risk_flags")
            checks["no_risk_flags"] = (flags, flags is not None and not flags, row)
        if rules.get("above_ma20_or_golden_cross"):
            close, ma20 = _number(technical.get("latest_close")), _number(ma.get("ma20"))
            golden = "MACD_GOLDEN_CROSS" in signals or (technical.get("macd") or {}).get("cross") == "GOLDEN"
            checks["above_ma20_or_golden_cross"] = (
                {"close": close, "ma20": ma20, "golden_cross": golden}
                if golden or (close is not None and ma20 is not None) else None,
                golden or (close is not None and ma20 is not None and close > ma20), technical_origin,
            )
        if sectors is not None:
            sector = basics["sector"]
            checks["sector_in"] = (sector, sector is not None and sector in sectors, row)
        if required:
            checks["required_signals"] = (
                signals if technical.get("signals") is not None and technical.get("latest_time", True) else None,
                required.issubset(signals), technical_origin,
            )
        evidence = {}
        for rule, (value, _, origin) in checks.items():
            field = (_NUMERIC_RULES[rule][0] if rule in _NUMERIC_RULES else _POSITIVE_RULES.get(rule))
            financial = field in _FUNDAMENTAL_NUMBERS
            source = origin.get("source")
            observed_at = next((origin[key] for key in ("observed_at", "as_of", "time", "date", "latest_time")
                                if origin.get(key)), None)
            if not financial:
                source = source or row.get("source")
                observed_at = observed_at or row.get("as_of")
            evidence[rule] = {"value": value, "source": source, "time": observed_at}
            if financial:
                evidence[rule].update(report_period=origin.get("report_period"), observed_at=observed_at)
        failures = {rule: {**evidence[rule], "status": "MISSING_DATA" if value is None else "FAILED_RULE"}
                    for rule, (value, passed, _) in checks.items() if not passed}
        if failures:
            rejected[next(iter(failures))] += 1
            rejections.append({"symbol": row.get("symbol") or row.get("code"), "rules": failures,
                               "status": "FAILED_RULE" if any(
                                   item["status"] == "FAILED_RULE" for item in failures.values()
                               ) else "MISSING_DATA"})
            continue
        matched.append({**row, "score": len(signals), "matched_evidence": evidence})
    matched.sort(key=lambda item: (-item["score"], str(item.get("symbol") or item.get("code") or "")))
    return {"candidates": matched[:top_n], "total_scanned": len(universe_rows),
            "matched_count": len(matched), "rejected_summary": dict(rejected), "rejections": rejections}


_MODULES = {
    "math": SimpleNamespace(**{name: getattr(math, name) for name in dir(math) if not name.startswith("_")}),
    "statistics": SimpleNamespace(**{name: getattr(statistics, name) for name in (
        "mean", "fmean", "median", "stdev", "pstdev", "variance", "pvariance", "quantiles", "correlation",
    )}),
    "datetime": SimpleNamespace(date=datetime.date, datetime=datetime.datetime, time=datetime.time,
                                timedelta=datetime.timedelta, timezone=datetime.timezone),
    "decimal": SimpleNamespace(Decimal=decimal.Decimal, **{
        name: getattr(decimal, name) for name in dir(decimal) if name.startswith("ROUND_")
    }),
    "json": SimpleNamespace(dumps=json.dumps, loads=json.loads),
}
_BUILTINS = (abs, all, any, bool, dict, enumerate, filter, float, int, isinstance, len, list, map,
             max, min, range, reversed, round, sorted, str, sum, tuple, zip, ArithmeticError, ValueError)
_BLOCKED_NAMES = set("open eval exec compile __import__ getattr setattr delattr globals locals vars input".split())
# Frame reflection and string-format lookup also reach attributes outside the AST.
_BLOCKED_ATTRIBUTES = {"format", "format_map", "mro", "now", "today", "utcnow", "fromtimestamp",
                       "utcfromtimestamp", "timestamp", "astimezone"}
_ARCHIVE_LOCK = Lock()
_FACTOR_SOURCE_MAX_BYTES = 64 * 1024
_FACTOR_AST_MAX_NODES = 2000
_FACTOR_RESULT_MAX_BYTES = 256 * 1024
_FACTOR_IPC_MAX_BYTES = _FACTOR_RESULT_MAX_BYTES + 1024
_FACTOR_INPUT_MAX_BYTES = 1024 * 1024
_FACTOR_MEMORY_BYTES = 512 * 1024 * 1024
_FACTOR_ARCHIVE_SCHEMA = "AQN-FACTOR-RESULT/1"
_USE_CODE_VERSION = object()


class FactorVersionConflict(ValueError):
    code = "VERSION_CONFLICT"


def _validate_factor_name(name: str) -> None:
    if not isinstance(name, str) or re.fullmatch(r"[\w-]{1,64}", name) is None or PureWindowsPath(f"{name}.py").is_reserved():
        raise ValueError("invalid factor name")


def _factor_source_bytes(code: str) -> bytes:
    if not isinstance(code, str):
        raise ValueError("factor code must be text")
    if len(code) > _FACTOR_SOURCE_MAX_BYTES:
        raise ValueError("factor script exceeds 64 KiB of UTF-8")
    content = code.encode("utf-8")
    if len(content) > _FACTOR_SOURCE_MAX_BYTES:
        raise ValueError("factor script exceeds 64 KiB of UTF-8")
    return content


def _factor_ast(code: str) -> ast.Module:
    tree = ast.parse(code)
    for count, node in enumerate(ast.walk(tree), start=1):
        if count > _FACTOR_AST_MAX_NODES:
            raise ValueError("factor script exceeds 2000 AST nodes")
        if isinstance(node, ast.Import) and any(alias.name not in _MODULES for alias in node.names):
            raise ValueError("factor import is outside the module allowlist")
        if isinstance(node, ast.ImportFrom) and (
            node.level or node.module not in _MODULES or
            any(alias.name not in vars(_MODULES[node.module]) for alias in node.names)
        ):
            raise ValueError("factor import is outside the module allowlist")
        if isinstance(node, ast.Name) and (node.id.startswith("__") or node.id in _BLOCKED_NAMES):
            raise ValueError(f"factor name is restricted: {node.id}")
        if isinstance(node, ast.Attribute) and (
            not isinstance(node.ctx, ast.Load) or node.attr in _BLOCKED_ATTRIBUTES or
            node.attr.startswith(("_", "f_", "tb_", "gi_", "cr_", "ag_", "co_"))
        ):
            raise ValueError(f"factor attribute is restricted: {node.attr}")
        if isinstance(node, (ast.ClassDef, ast.MatchClass, ast.TryStar)) or (
            isinstance(node, ast.ExceptHandler) and node.type is None
        ):
            raise ValueError(f"factor syntax is restricted: {type(node).__name__}")
    if not any(isinstance(node, ast.FunctionDef) and node.name == "compute" for node in tree.body):
        raise ValueError("factor script must define compute(data)")
    return tree


def _encode_factor_result(value: Any) -> str:
    chunks = []
    size = 0
    for chunk in json.JSONEncoder(allow_nan=False, ensure_ascii=True).iterencode(value):
        size += len(chunk)  # ASCII output uses one byte per character in UTF-8.
        if size > _FACTOR_RESULT_MAX_BYTES:
            raise ValueError("factor result exceeds 256 KiB of JSON")
        chunks.append(chunk)
    return "".join(chunks)


def _factor_data(value: Any, *, readonly: bool) -> Any:
    if type(value) in (str, int, float, bool, type(None), decimal.Decimal, datetime.date):
        return value
    if type(value) is datetime.datetime and type(value.tzinfo) in (type(None), datetime.timezone):
        return value
    if type(value) is dict:
        copied = {_factor_data(key, readonly=readonly): _factor_data(item, readonly=readonly)
                  for key, item in value.items()}
        return MappingProxyType(copied) if readonly else copied
    if type(value) in (list, tuple):
        return tuple(_factor_data(item, readonly=readonly) for item in value)
    raise ValueError("factor data requires plain mappings, sequences and scalar values")


def _read_factor_source(source: Path) -> bytes | None:
    info = assert_regular_owned_file(source, allow_missing=True)
    if info is None:
        return None
    if info.st_size > _FACTOR_SOURCE_MAX_BYTES:
        raise PathGuardError("factor source archive exceeds 64 KiB")
    return source.read_bytes()


def _archive_factor(directory: Path, name: str, content: bytes, expected_version, value=None, *, archive_result=False):
    source, result = directory / f"{name}.py", directory / f"{name}_result.json"
    version = sha256(content).hexdigest()
    with _ARCHIVE_LOCK:
        assert_owned_directory(directory, allow_missing=True)
        original = _read_factor_source(source)
        current = sha256(original).hexdigest() if original is not None else None
        if expected_version is _USE_CODE_VERSION:
            expected_version = version if current is not None else None
        if current != expected_version:
            raise FactorVersionConflict("VERSION_CONFLICT")
        if archive_result:
            assert_regular_owned_file(result, allow_missing=True)
        directory.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=directory, prefix=".factor-") as staging:
            staged_source, staged_result, backup = (Path(staging) / path for path in ("source", "result", "backup"))
            staged_source.write_bytes(content)
            if not archive_result:
                staged_source.replace(source)
                return version, str(source), None
            archive = {"schema": _FACTOR_ARCHIVE_SCHEMA, "source_sha256": version, "result": value}
            staged_result.write_bytes(json.dumps(archive, allow_nan=False).encode("utf-8"))
            if original is not None:
                backup.write_bytes(original)
            staged_source.replace(source)
            try:
                staged_result.replace(result)
            except OSError:
                if current is None:
                    source.unlink()
                else:
                    backup.replace(source)
                raise
    return version, str(source), str(result)


def list_readonly_factor_scripts(profile_root: Path) -> list[dict[str, Any]]:
    directory = Path(profile_root) / "workspace" / "factors"
    with _ARCHIVE_LOCK:
        if assert_owned_directory(directory, allow_missing=True) is None:
            return []
        return [{"factor_name": path.stem, "path": f"workspace/factors/{path.name}",
                 "version": sha256(content).hexdigest()}
                for path in sorted(directory.glob("*.py"))
                if (content := _read_factor_source(path)) is not None]


def read_readonly_factor_script(profile_root: Path, *, factor_name: str) -> dict[str, Any]:
    _validate_factor_name(factor_name)
    directory = Path(profile_root) / "workspace" / "factors"
    source, result = directory / f"{factor_name}.py", directory / f"{factor_name}_result.json"
    with _ARCHIVE_LOCK:
        assert_owned_directory(directory, allow_missing=True)
        content = _read_factor_source(source)
        if content is None:
            raise FileNotFoundError(factor_name)
        version = sha256(content).hexdigest()
        info = assert_regular_owned_file(result, allow_missing=True)
        summary = None
        stale = False
        if info is not None:
            if info.st_size > _FACTOR_IPC_MAX_BYTES:
                raise PathGuardError("factor result archive exceeds byte limit")
            try:
                archived = json.loads(result.read_bytes())
            except (ValueError, RecursionError) as exc:
                raise PathGuardError("invalid factor result archive") from exc
            stale = not (isinstance(archived, dict) and archived.get("schema") == _FACTOR_ARCHIVE_SCHEMA
                         and archived.get("source_sha256") == version and "result" in archived)
            if not stale:
                value = archived["result"]
                summary = {"status": "OK", "size_bytes": info.st_size,
                           "modified_at": datetime.datetime.fromtimestamp(info.st_mtime, datetime.timezone.utc).isoformat()}
                if isinstance(value, (dict, list)):
                    summary["item_count"] = len(value)
                elif not isinstance(value, str) or len(value) <= 120:
                    summary["value"] = value
    return {"factor_name": factor_name, "code": content.decode("utf-8"), "version": version,
            "recent_result": summary, "result_stale": stale}


def save_readonly_factor_script(profile_root: Path, *, factor_name: str, code: str,
                                expected_version: str | None) -> dict[str, Any]:
    _validate_factor_name(factor_name)
    if expected_version is not None and (
        not isinstance(expected_version, str) or re.fullmatch(r"[0-9a-f]{64}", expected_version) is None
    ):
        raise ValueError("invalid factor version")
    directory = Path(profile_root) / "workspace" / "factors"
    content = _factor_source_bytes(code)
    try:
        compile(_factor_ast(code), f"{factor_name}.py", "exec", dont_inherit=True)
    except (SyntaxError, RecursionError) as exc:
        raise ValueError(str(exc)) from exc
    version, _, _ = _archive_factor(directory, factor_name, content, expected_version)
    return {"ok": True, "status": "OK", "factor_name": factor_name, "version": version}


class _FactorInputUnpickler(pickle.Unpickler):
    def find_class(self, module, name):
        if module == "datetime" and name in {"date", "datetime", "timezone", "timedelta"}:
            return getattr(datetime, name)
        if (module, name) == ("decimal", "Decimal"):
            return decimal.Decimal
        raise ValueError("unsupported factor input")


def _factor_worker(request: bytes) -> bytes:
    if os.name != "nt":
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (_FACTOR_MEMORY_BYTES, _FACTOR_MEMORY_BYTES))
    # The worker needs only its existing IPC handles. Deny audited network,
    # filesystem, native-library and process access before evaluating code.
    def restrict(event, _args):
        if event == "open" or event.startswith(("socket.", "subprocess.", "os.", "ctypes.", "winreg.")):
            raise PermissionError("factor worker operation denied")

    name, code, context = _FactorInputUnpickler(BytesIO(request)).load()
    try:
        _validate_factor_name(name)
        _factor_source_bytes(code)
        compiled = compile(_factor_ast(code), f"{name}.py", "exec", dont_inherit=True)
    except (SyntaxError, ValueError, RecursionError) as exc:
        return b"FACTOR_REJECTED\n" + str(exc).encode("utf-8", errors="replace")[:1024]

    def import_factor_module(name, globals=None, locals=None, fromlist=(), level=0):
        return _MODULES[name]

    sandbox = {"__builtins__": {**{fn.__name__: fn for fn in _BUILTINS}, "__import__": import_factor_module}}
    sys.addaudithook(restrict)
    try:
        with decimal.localcontext(decimal.Context(prec=28)):
            exec(compiled, sandbox)
            compute = sandbox.get("compute")
            if not isinstance(compute, FunctionType) or compute.__name__ != "compute":
                raise ValueError("factor script must define compute(data)")
            value = compute(_factor_data(context, readonly=True))
            return b"OK\n" + _encode_factor_result(value).encode("ascii")
    except Exception as exc:
        return b"FACTOR_ERROR\n" + f"{type(exc).__name__}: {exc}".encode("utf-8", errors="replace")[:1024]


def _factor_stdio_main() -> None:
    request = sys.stdin.buffer.read(_FACTOR_INPUT_MAX_BYTES + 1)
    if len(request) <= _FACTOR_INPUT_MAX_BYTES:
        sys.stdout.buffer.write(_factor_worker(request))


def _factor_frozen_main(connection) -> None:
    with connection:
        connection.send_bytes(_factor_worker(connection.recv_bytes(_FACTOR_INPUT_MAX_BYTES)))


def _factor_windows_job(handle):
    import ctypes
    from aq_next.providers.windows_appcontainer import _JOBOBJECT_EXTENDED_LIMIT_INFORMATION, _kernel32

    job = _kernel32.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    limits = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    limits.BasicLimitInformation.LimitFlags = 0x100 | 0x2000 | 0x8  # memory, kill-on-close, one process
    limits.BasicLimitInformation.ActiveProcessLimit = 1
    limits.ProcessMemoryLimit = _FACTOR_MEMORY_BYTES
    if (not _kernel32.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits))
            or not _kernel32.AssignProcessToJobObject(job, handle)):
        error = ctypes.WinError(ctypes.get_last_error())
        _kernel32.CloseHandle(job)
        raise error
    return lambda: _kernel32.CloseHandle(job)


def _factor_response(exchange, deadline):
    responses = Queue(maxsize=1)

    def transfer():
        try:
            response = exchange()
        except (OSError, EOFError, ValueError):
            response = b""
        responses.put((monotonic(), response))

    Thread(target=transfer, daemon=True, name="factor-ipc").start()
    completed, response = responses.get(timeout=max(0, deadline - monotonic()))
    if completed >= deadline:
        raise Empty
    return response


def _run_factor_process(request: bytes, deadline: float) -> bytes:
    if getattr(sys, "frozen", False):
        # The installed GUI executable dispatches multiprocessing workers
        # through freeze_support; there is no standalone Python CLI in it.
        import multiprocessing

        context = multiprocessing.get_context("spawn")
        parent, child = context.Pipe()
        worker = context.Process(target=_factor_frozen_main, args=(child,), daemon=True)
        close_job = None
        with parent, child:
            worker.start()
            child.close()
            try:
                close_job = _factor_windows_job(worker.sentinel)

                def exchange():
                    parent.send_bytes(request)
                    return parent.recv_bytes(_FACTOR_IPC_MAX_BYTES)

                return _factor_response(exchange, deadline)
            finally:
                if close_job:
                    close_job()
                elif worker.is_alive():
                    worker.kill()
                worker.join(timeout=1)
                if not worker.is_alive():
                    worker.close()

    windows = os.name == "nt"
    # Windows venv redirectors can launch a second process. The worker only
    # needs the standard library, so start the base interpreter in the job.
    executable = (getattr(sys, "_base_executable", None) or sys.executable) if windows else sys.executable
    startup = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from aq_next.quant_toolkit import _factor_stdio_main; _factor_stdio_main()"
    )
    with subprocess.Popen(
        [executable, "-I", "-S", "-B", "-c", startup, str(Path(__file__).resolve().parents[1])],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={key: os.environ[key] for key in ("SystemRoot", "WINDIR") if key in os.environ},
        creationflags=subprocess.CREATE_NO_WINDOW if windows else 0, start_new_session=not windows,
    ) as worker:
        close_job = None
        try:
            if windows:
                close_job = _factor_windows_job(int(worker._handle))

            def exchange():
                worker.stdin.write(request)
                worker.stdin.close()
                return worker.stdout.read(_FACTOR_IPC_MAX_BYTES + 1)

            return _factor_response(exchange, deadline)
        finally:
            if close_job:
                close_job()
            elif windows:
                worker.kill()
            else:
                try:
                    os.killpg(worker.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def _factor_failure(status, error):
    return {"ok": False, "status": status, "error": error}


def _compute_readonly_factor_script(*, factor_name: str, code: str,
                                    data_context: Mapping[str, Any], timeout_seconds: float) -> dict[str, Any]:
    try:
        _validate_factor_name(factor_name)
        if not 0 < timeout_seconds <= TIMEOUT_MAX:
            raise ValueError("timeout_seconds is outside the supported range")
        _factor_source_bytes(code)
        _factor_ast(code)
        request = pickle.dumps((factor_name, code, _factor_data(dict(data_context), readonly=False)))
        if len(request) > _FACTOR_INPUT_MAX_BYTES:
            raise ValueError("factor input exceeds 1 MiB")
    except (SyntaxError, TypeError, ValueError, RecursionError) as exc:
        return _factor_failure("FACTOR_REJECTED", str(exc))
    try:
        response = _run_factor_process(request, monotonic() + timeout_seconds)
    except Empty:
        return _factor_failure("FACTOR_TIMEOUT", "factor exceeded its execution deadline")
    except OSError as exc:
        return _factor_failure("FACTOR_ERROR", str(exc))
    status, _, payload = response.partition(b"\n")
    if status == b"OK" and len(payload) <= _FACTOR_RESULT_MAX_BYTES:
        try:
            return {"ok": True, "status": "OK", "result": json.loads(payload)}
        except (ValueError, RecursionError):
            pass
    if status in (b"FACTOR_REJECTED", b"FACTOR_ERROR") and len(payload) <= 1024:
        return _factor_failure(status.decode("ascii"), payload.decode("utf-8", errors="replace"))
    return _factor_failure("FACTOR_ERROR", "factor worker exited without a valid bounded result")


def preview_readonly_factor_script(*, factor_name: str, code: str,
                                   data_context: Mapping[str, Any], timeout_seconds: float = 10.0) -> dict[str, Any]:
    """Run a restricted factor with JSON output entirely in memory."""
    return _compute_readonly_factor_script(
        factor_name=factor_name, code=code, data_context=data_context, timeout_seconds=timeout_seconds,
    )


def run_readonly_factor_script(profile_root: Path, *, factor_name: str, code: str,
                               data_context: Mapping[str, Any], timeout_seconds: float = 10.0,
                               expected_version=_USE_CODE_VERSION) -> dict[str, Any]:
    """Run a restricted factor with JSON output and archive only completed results."""
    preview = _compute_readonly_factor_script(
        factor_name=factor_name, code=code, data_context=data_context, timeout_seconds=timeout_seconds,
    )
    if not preview["ok"]:
        return preview
    try:
        version, source, result = _archive_factor(
            Path(profile_root) / "workspace" / "factors", factor_name, code.encode("utf-8"),
            expected_version, preview["result"], archive_result=True,
        )
    except FactorVersionConflict as exc:
        return _factor_failure(exc.code, str(exc))
    except TimeoutError:
        raise
    except (OSError, PathGuardError) as exc:
        return {"ok": False, "status": "FACTOR_ARCHIVE_ERROR", "error": str(exc)}
    return {**preview, "source_path": source, "result_path": result, "version": version}
