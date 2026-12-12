"""Built-in A-share screens and profile-owned custom strategy configuration."""

from __future__ import annotations

import json
import os
from pathlib import Path, PureWindowsPath
import re
from tempfile import NamedTemporaryFile
from threading import Lock

from .home_conversation import contains_sensitive_home_text
from .persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from .quant_toolkit import (
    _NUMERIC_RULES, _PATTERN_RULES, _POSITIVE_RULES, _SCREEN_RULES, _number,
    evaluate_fundamentals_and_events, evaluate_holding_radar, screen_candidates,
)


BUILTIN_STRATEGY_PRESETS = {
    "short_term_sprint": {
        "name": "短线精灵 · 放量突破与动量",
        "rules": {"ma5_gt_ma10_gt_ma20": True, "positive_ma20_slope": True,
                  "distance_to_60d_high_min_pct": -8, "min_volume_ratio": 1.5, "exclude_st": True},
        "operation": "关注 MA20 至 MA20+ATR 买入区间，以 1.5×ATR 或支撑为止损参考，按 ATR 移动止盈。",
    },
    "swing_ma_slope": {
        "name": "波段趋势 · 均线斜率缩量回踩",
        "rules": {"ma20_gt_ma60": True, "positive_ma20_slope": True, "max_volume_ratio": 0.9,
                  "rsi_min": 40, "rsi_max": 65, "distance_to_60d_high_min_pct": -15,
                  "distance_to_60d_high_max_pct": -3},
    },
    "capital_resonance": {
        "name": "资金共振 · 板块轮动与主力驱动",
        "rules": {"positive_main_net_inflow": True, "strong_sector": True, "exclude_st": True},
    },
    "value_inflection": {
        "name": "价值拐点 · 基本面安全边际与右侧企稳",
        "rules": {"positive_growth": True, "positive_pe": True, "pe_max": 35,
                  "no_risk_flags": True, "above_ma20_or_golden_cross": True},
    },
    "holding_radar": {"name": "持仓体检 · 每日操作雷达", "rules": {}},
}

_LOCK = Lock()
_ID = re.compile(r"[\w-]{1,64}")
_AMOUNT = r"(-?\d+(?:\.\d+)?)"
_CLAUSES = {
    "非ST": "exclude_st", "排除ST": "exclude_st", "MA5>MA10>MA20": "ma5_gt_ma10_gt_ma20",
    "MA20>MA60": "ma20_gt_ma60", "MA20斜率>0": "positive_ma20_slope",
    "主力净流入为正": "positive_main_net_inflow", "板块强势": "strong_sector",
    "净利润同比正增长": "positive_growth", "无风险雷区": "no_risk_flags",
    "站上MA20或MACD金叉": "above_ma20_or_golden_cross",
}
_CLAUSE_LIMITS = (
    (r"量比(?:>=|≥|至少|不低于|不少于)", "min_volume_ratio"),
    (r"量比(?:<=|≤|至多|不高于|不超过)", "max_volume_ratio"),
    (r"(?:PE|市盈率)(?:<=|≤|至多|不高于|不超过)", "pe_max"),
    (r"RSI(?:>=|≥|至少)", "rsi_min"),
    (r"RSI(?:<=|≤|至多)", "rsi_max"),
    (r"距60日高(?:>=|≥|至少)", "distance_to_60d_high_min_pct"),
    (r"距60日高(?:<=|≤|至多)", "distance_to_60d_high_max_pct"),
)


def _parse_prompt(prompt: str) -> dict:
    """Parse supported clauses joined by Chinese punctuation or '且'."""
    rules = {}

    def intersect(key, value):
        stricter = max if _NUMERIC_RULES[key][1] is min else min
        rules[key] = stricter(rules.get(key, value), value)

    for clause in re.split(r"[，,；;。]|并且|且", re.sub(r"\s+", "", prompt).upper()):
        if not clause:
            continue
        if clause in _CLAUSES:
            rules[_CLAUSES[clause]] = True
            continue
        interval = re.fullmatch(rf"(RSI|距60日高){_AMOUNT}%?(?:至|到){_AMOUNT}%?", clause)
        if interval:
            metric, lower, upper = interval.groups()
            keys = ("rsi_min", "rsi_max") if metric == "RSI" else (
                "distance_to_60d_high_min_pct", "distance_to_60d_high_max_pct",
            )
            intersect(keys[0], float(lower))
            intersect(keys[1], float(upper))
            continue
        for pattern, rule in _CLAUSE_LIMITS:
            match = re.fullmatch(pattern + _AMOUNT + (r"%?" if clause.startswith("距") else ""), clause)
            if match:
                intersect(rule, float(match[1]))
                break
        else:
            raise ValueError(f"无法识别的策略条件：{clause}。请提供结构化 rules。")
    return rules


def _custom_preset(preset: dict) -> dict:
    preset_id = preset.get("preset_id", preset.get("id"))
    name = str(preset.get("name") or "").strip()
    prompt = str(preset.get("prompt") or preset.get("natural_language") or "").strip()
    if not isinstance(preset_id, str) or not _ID.fullmatch(preset_id) or preset_id in BUILTIN_STRATEGY_PRESETS:
        raise ValueError("自定义策略 ID 无效或与内置方案重名")
    if not name or any(map(contains_sensitive_home_text, (preset_id, name, prompt))):
        raise ValueError("策略名称或内容无效")
    supplied_rules = preset.get("rules")
    rules = _parse_prompt(prompt) if supplied_rules is None else supplied_rules
    if not isinstance(rules, dict) or not rules or rules.keys() - _SCREEN_RULES:
        raise ValueError("请提供受支持的策略筛选规则")
    for key, value in rules.items():
        if key in _NUMERIC_RULES:
            if _number(value) is None:
                raise ValueError(f"{key} 必须是有限数值")
        elif key in _PATTERN_RULES or key in _POSITIVE_RULES or key == "exclude_st":
            if type(value) is not bool:
                raise ValueError(f"{key} 必须是布尔值")
        elif key == "top_n":
            if type(value) is not int or not 1 <= value <= 50:
                raise ValueError("top_n 必须是 1 至 50 的整数")
        elif key == "ma_alignment":
            if value not in ("BULLISH", "BEARISH", "MIXED", "INSUFFICIENT_BARS"):
                raise ValueError("ma_alignment 无效")
        elif not isinstance(value, (list, tuple)) or not value or any(
            not isinstance(item, str) or not item.strip() or contains_sensitive_home_text(item) for item in value
        ):
            raise ValueError(f"{key} 必须是非空文本列表")
    for low, high in (("rsi_min", "rsi_max"), ("min_volume_ratio", "max_volume_ratio"),
                      ("distance_to_60d_high_min_pct", "distance_to_60d_high_max_pct"),
                      ("min_market_cap", "max_market_cap")):
        if low in rules and high in rules and _number(rules[low]) > _number(rules[high]):
            raise ValueError(f"{low} 不能大于 {high}")
    item = {"preset_id": preset_id, "name": name, "rules": rules, "prompt": prompt, "builtin": False}
    factor = preset.get("factor_script")
    if factor is not None:
        if not isinstance(factor, str) or not re.fullmatch(r"[\w-]{1,64}\.py", factor) or (
            PureWindowsPath(factor).is_reserved() or contains_sensitive_home_text(factor)
        ):
            raise ValueError("factor_script 必须是独立的 .py 文件名")
        item["factor_script"] = factor
    return item


class StrategyPresetStore:
    """Read each configuration from disk and verify every committed mutation."""

    def __init__(self, profile_root: Path):
        self.path = Path(profile_root) / "workspace" / "strategies" / "presets.json"

    def _read(self) -> dict:
        assert_owned_directory(self.path.parent, allow_missing=True)
        if assert_regular_owned_file(self.path, allow_missing=True) is None:
            return {"custom_presets": {}, "active_preset_ids": list(BUILTIN_STRATEGY_PRESETS)}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def _write(self, state) -> dict:
        encoded = json.dumps(state, ensure_ascii=False, indent=2, allow_nan=False)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with NamedTemporaryFile(dir=self.path.parent, prefix=".presets-", delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(encoded.encode("utf-8"))
                stream.flush()
                os.fsync(stream.fileno())
            assert_regular_owned_file(temporary)
            assert_regular_owned_file(self.path, allow_missing=True)
            temporary.replace(self.path)
            temporary = None
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        verified = self._read()
        if verified != json.loads(encoded):
            raise OSError("策略配置写入后读回不一致")
        return verified

    def list_presets(self) -> dict:
        state = self._read()
        builtin = [{"preset_id": key, "builtin": True, **value}
                   for key, value in BUILTIN_STRATEGY_PRESETS.items()]
        return {"presets": [*json.loads(json.dumps(builtin)), *state["custom_presets"].values()],
                "active_preset_ids": state["active_preset_ids"]}

    def save_custom_preset(self, preset_dict) -> dict:
        item = _custom_preset(preset_dict)
        with _LOCK:
            state = self._read()
            state["custom_presets"][item["preset_id"]] = item
            return self._write(state)["custom_presets"][item["preset_id"]]

    def delete_custom_preset(self, preset_id) -> bool:
        if preset_id in BUILTIN_STRATEGY_PRESETS:
            raise ValueError("内置方案不可删除")
        with _LOCK:
            state = self._read()
            if state["custom_presets"].pop(preset_id, None) is None:
                return False
            state["active_preset_ids"] = [key for key in state["active_preset_ids"] if key != preset_id]
            self._write(state)
            return True

    def set_active_presets(self, preset_ids) -> list:
        if isinstance(preset_ids, str):
            raise ValueError("启用组合必须是策略 ID 列表")
        active = list(dict.fromkeys(preset_ids))
        with _LOCK:
            state = self._read()
            if set(active) - (BUILTIN_STRATEGY_PRESETS.keys() | state["custom_presets"].keys()):
                raise ValueError("启用组合包含未知策略 ID")
            state["active_preset_ids"] = active
            return self._write(state)["active_preset_ids"]

    def run_preset_screen(self, preset_id, universe_rows) -> dict:
        preset = next((item for item in self.list_presets()["presets"] if item["preset_id"] == preset_id), None)
        if preset is None:
            raise ValueError("未知策略 ID")
        return self._screen(preset, universe_rows)

    def run_active_presets(self, universe_rows) -> dict:
        config = self.list_presets()
        by_id = {preset["preset_id"]: preset for preset in config["presets"]}
        return {key: self._screen(by_id[key], universe_rows) for key in config["active_preset_ids"]}

    @staticmethod
    def _screen(preset, universe_rows) -> dict:
        preset_id = preset["preset_id"]

        def radar_for(row):
            cached = row.get("holding_radar")
            freshness = row.get("daily_freshness")
            if cached and cached.get("daily_freshness") == freshness and freshness:
                return cached
            return evaluate_holding_radar(
                row.get("symbol") or row.get("code"), row.get("bars") or (),
                name=row.get("name") or "", position=row.get("position"), snapshot=row,
                source=row.get("source"), observed_at=row.get("observed_at"),
            )

        if preset_id == "holding_radar":
            radar = [radar_for(row) for row in universe_rows]
            result = {"radars": radar, "total_scanned": len(radar)}
            lines = [row["summary_line"] for row in radar]
        else:
            result = screen_candidates(universe_rows, preset["rules"])
            lines = [f"{row.get('symbol') or row.get('code')} {row.get('name') or ''}".strip()
                     for row in result["candidates"]]
            lines.insert(0, f"扫描 {result['total_scanned']} 只，符合 {result['matched_count']} 只")
            if preset.get("operation") and result["candidates"]:
                for row in result["candidates"]:
                    radar = radar_for(row)
                    lines.append(radar["summary_line"])
                    if radar["buy_zone"]:
                        lines.append(preset["operation"])
        return {"preset_id": preset_id, **result, "brief": "\n".join([preset["name"], *lines])}
