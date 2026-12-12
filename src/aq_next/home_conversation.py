"""Strict parsing helpers for the existing Paper home conversation route.

The parser only recognizes a small, explicit order vocabulary. It never calls
an order owner; callers may turn a complete parse into a draft request for the
existing manual preview endpoint.
"""

from __future__ import annotations

from dataclasses import dataclass
from collections.abc import Mapping
from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re


PREVIEW_REQUEST_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
OPTIMIZATION_RECOMMENDATION_SCHEMA = "AQN-STRATEGY-OPTIMIZATION-RECOMMENDATION/1"
OPTIMIZATION_RESPONSE_CONTRACT = "HOME_OPTIMIZATION_RECOMMENDATION/1"
RISK_RECOMMENDATION_SCHEMA = "AQN-PAPER-RISK-RECOMMENDATION/1"
RISK_RESPONSE_CONTRACT = "HOME_RISK_RECOMMENDATION/1"
MAX_HOME_COMMAND_KEY = 128
MAX_HOME_MESSAGE = 4_000
_BACKTEST_SYMBOL = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_OPTIONAL_DECIMAL = re.compile(r"^-?[0-9]{1,8}(?:\.[0-9]{1,4})?$")
_ISO_DATE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_OPTIMIZATION_HINT = re.compile(
    r"回测|样本内|样本外|优化|策略|调优|研究区间|测试区间|股票池|数据绑定|收益目标|回撤目标"
)
_STRATEGY_CHANGE_HINT = re.compile(
    r"(?:调整|修改|更改|变更|改进|优化).{0,10}(?:策略|下轮|下一轮|方向|参数)|"
    r"(?:策略|下轮方向|下一轮方向).{0,8}(?:调整|修改|更改|变更|优化)"
)
_STRATEGY_EXPLICIT_CHANGE_TO_HINT = re.compile(
    r"(?:把|将).{0,8}(?:策略|预设|下轮方向|下一轮方向).{0,8}"
    r"(?:改为|改成|调整为|调整成|修改为|修改成|变更为|变更成|设为|设成)"
)
_STRATEGY_CHANGE_HISTORY_QUERY = re.compile(
    r"(?:解释|说明|查看|查询|回顾|复盘).{0,10}"
    r"(?:策略|预设|下轮方向|下一轮方向)?"
    r"(?:调整|修改|更改|变更|优化)(?:记录|历史|内容|原因|过程|结果)"
)
_STRATEGY_READ_ONLY_HINT = re.compile(
    r"(?:当前|现在|现行|已生效|目前).{0,12}(?:策略|预设)|"
    r"(?:策略|预设).{0,12}(?:是什么|是啥|说明|解释|介绍|当前内容|生效内容)|"
    r"解释.{0,8}(?:当前|现行|已生效)?策略"
)
_RISK_HINT = re.compile(
    r"风险建议|风控建议|风险配置|风控配置|调整风险|调整风控|风险上限|风控上限|"
    r"单只仓位|总仓位|最多\s*[0-9０-９]+\s*(?:只|种)|最大回撤|每日亏损|当日亏损|"
    r"仓位比例|净值占比|最大持仓种类|证券种类上限|单只股票.*%|总仓位.*%",
    re.IGNORECASE,
)
_RISK_FOLLOWUP_VALUE = re.compile(
    r"(?:[0-9]{1,8}(?:\.[0-9]{1,4})?\s*(?:%|％|元|人民币|只|种|只证券|种证券))|"
    r"百分比|比例|金额单位|单位是|按净值|按累计净盈亏|按当日净盈亏|按已实现净盈亏|"
    r"统计口径|口径是|启用|关闭|暂不设置|保留",
    re.IGNORECASE,
)
_OPTIMIZATION_FOLLOWUP_VALUE = re.compile(
    r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{1,3}(?:\.[0-9]+)?\s*%|"
    r"[0-9]{6}(?:\.(?:SH|SZ|BJ))?|样本内|样本外|区间|收益|回撤|目标|标的|股票)",
    re.IGNORECASE,
)
_HOME_TOPIC_SWITCH = re.compile(
    r"买入|卖出|撤单|改单|清仓|委托|下单|账本|持仓|风险状态|风控状态|运行状态|账户状态|"
    r"行情|新闻|公告|连接状态|模型设置|账户设置|换个话题|另一个问题|其他问题|不聊回测|停止回测",
    re.IGNORECASE,
)
_MODEL_RECOMMENDATION_FIELDS = {
    "title", "goal_description", "target_return_pct", "max_drawdown_pct",
    "symbols", "intervals",
}
_MODEL_INTERVAL_FIELDS = {"kind", "start_date", "end_date"}
_SOURCE_CONTEXT_FIELDS = {
    "account_id", "configuration_schema", "configuration_digest",
    "strategy_version", "data_binding_id", "account_symbols",
    "backtest_symbols", "initial_cash",
}
_FINAL_RECOMMENDATION_FIELDS = {
    "schema", "account_id", "source", "model_source", "source_context",
    "title", "goal_description", "target_return_pct", "max_drawdown_pct",
    "symbols", "intervals", "missing_fields", "status",
}
_FINAL_INTERVAL_FIELDS = {
    "interval_id", "kind", "start_date", "end_date", "data_binding_id",
}
_MODEL_SOURCE_FIELDS = {"model", "provider_id", "evidence_origin"}
_RISK_SOURCE_CONTEXT_FIELDS = {
    "account_id", "risk_policy_version", "policy_digest",
    "pending_candidate_digest", "daily_loss_basis",
}
_MODEL_RISK_FIELDS = {"rationale", "rules", "clarification_questions"}
_RISK_RULES = {
    "max_position_pct": ("R9", "PERCENT", False),
    "max_total_position_pct": ("R10", "PERCENT", False),
    "max_holdings": ("R15", "SECURITIES", True),
    "max_daily_loss": ("R11", "CNY", True),
    "max_drawdown_pct": ("R12", "PERCENT", True),
}
_RISK_DECIMAL = re.compile(r"^[0-9]{1,8}(?:\.[0-9]{1,4})?$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_HOME_RISK_ID = re.compile(r"^HOME-RISK-[0-9a-f]{32}$")

_LEAD = r"(?:请帮我|帮我|请|我想|我要|我打算)?\s*"
_INSTRUMENT = r"CN\.(?:SH|SZ|BJ)\.\d{6}"
_ORDER_ID = r"O-[0-9a-f]{24}"
_SUBMIT = re.compile(
    rf"^{_LEAD}(?P<verb>买入|买|卖出|卖)\s+(?P<instrument>{_INSTRUMENT})"
    r"\s+数量\s*(?P<quantity>[0-9]+)\s+限价\s*(?P<price>[0-9]+(?:\.[0-9]{1,8})?)\s*$"
)
# A second, deliberately finite sentence shape. The original quantity syntax
# remains unchanged above; this spelling requires an explicit share unit.
_EXPLICIT_MARKET_INSTRUMENT = r"(?:CN\.(?:SH|SZ|BJ)\.[0-9]{6}(?![0-9])|[0-9]{6}\.(?:SH|SZ|BJ))"
_SUBMIT_SHARES = re.compile(
    rf"^{_LEAD}(?P<verb>买入|买|卖出|卖)\s*[:：]?\s*"
    rf"(?P<instrument>{_EXPLICIT_MARKET_INSTRUMENT})\s*[,，]?\s*"
    r"(?:数量\s*[:：]?\s*)?(?P<quantity>[0-9]+)\s*股\s*[,，]?\s*"
    r"限价\s*[:：]?\s*(?P<price>[0-9]+(?:\.[0-9]{1,8})?)\s*元?\s*[。.]?\s*$",
    re.IGNORECASE,
)
_CANCEL = re.compile(rf"^{_LEAD}撤单\s+(?P<order_id>{_ORDER_ID})\s*$")
_REPLACE = re.compile(
    rf"^{_LEAD}(?:改单|改订单|改委托|修改订单|修改委托)\s+(?P<order_id>{_ORDER_ID})"
    r"\s+新单数量\s*(?P<quantity>[0-9]+)\s+限价\s*(?P<price>[0-9]+(?:\.[0-9]{1,8})?)\s*$"
)
_REPLACE_INTENT = re.compile(
    r"改单|改订单|改委托|改价|改量|修改订单|修改委托|替换订单|替换委托|新单数量|"
    r"(?:订单|委托|O-[0-9a-f]+).*?(?:改成|改为|修改)"
)
_CLOSE_AVAILABLE = re.compile(rf"^{_LEAD}(?:清仓|清可卖部分|卖出全部可卖)\s*$")
_CLOSE_AVAILABLE_INTENT = re.compile(
    rf"^{_LEAD}(?:清仓|清可卖|卖出全部|全部卖出)"
)
_POSITION_CHANGE_INTENT = re.compile(rf"^{_LEAD}(?:加仓|减仓|平仓)")
_ACTION_INTENT = re.compile(
    rf"^{_LEAD}(?P<verb>买入|买|卖出|卖|撤单)(?:\s|$|CN\.|[0-9:：])",
    re.IGNORECASE,
)
_REASON = re.compile(r"^[A-Z][A-Z0-9_]{0,95}$")


@dataclass(frozen=True)
class ParsedHomeAction:
    """A parser result; fields are present only for a complete instruction."""

    action_intent: bool
    operation: str | None
    fields: dict[str, object] | None
    reply: str | None
    blockers: tuple[str, ...] = ()


@dataclass(frozen=True)
class ValidatedHomeChatRequest:
    command: str
    message: str
    parsed: ParsedHomeAction
    has_mcp_source_ids: bool
    has_plugin_source_ids: bool
    source_ids: object
    plugin_source_ids: object
    context_mode: str | None
    history_limit: int | None
    thread_id: str | None


def wants_optimization_recommendation(message: object) -> bool:
    """Route strategy/backtest discussion through the bounded suggestion DTO."""

    return (
        isinstance(message, str)
        and _OPTIMIZATION_HINT.search(message) is not None
        and (
            not is_strategy_read_only_query(message)
            or re.fullmatch(r"\s*(?:请(?:帮我)?|帮我)?(?:把|将)(?:当前|现行|已生效)策略整理为回测建议[。！!]?\s*", message) is not None
        )
        and not wants_strategy_feedback(message)
    )


def wants_strategy_feedback(message: object) -> bool:
    """Recognize an explicit request to change strategy or next-round direction."""

    if not isinstance(message, str):
        return False
    if _STRATEGY_EXPLICIT_CHANGE_TO_HINT.search(message) is not None:
        return True
    if _STRATEGY_CHANGE_HISTORY_QUERY.search(message) is not None:
        return False
    return _STRATEGY_CHANGE_HINT.search(message) is not None


def is_strategy_read_only_query(message: object) -> bool:
    """Keep questions about the current strategy in ordinary read-only chat."""

    return (
        isinstance(message, str)
        and not wants_strategy_feedback(message)
        and (
            _STRATEGY_READ_ONLY_HINT.search(message) is not None
            or _STRATEGY_CHANGE_HISTORY_QUERY.search(message) is not None
        )
    )


def wants_risk_recommendation(message: object) -> bool:
    """Route concrete risk-limit discussion through a non-executable DTO."""

    return isinstance(message, str) and _RISK_HINT.search(message) is not None


def is_risk_recommendation_followup(message: object) -> bool:
    """Recognize concise units or values answering a pending risk question."""

    return (
        isinstance(message, str)
        and not is_explicit_home_topic_switch(message)
        and _RISK_FOLLOWUP_VALUE.search(message) is not None
    )


def is_explicit_home_topic_switch(message: object) -> bool:
    """Recognize a clear move to another Home conversation topic."""

    return isinstance(message, str) and _HOME_TOPIC_SWITCH.search(message) is not None


def is_optimization_recommendation_followup(message: object) -> bool:
    """Recognize concise values that can answer a pending recommendation question."""

    return (
        isinstance(message, str)
        and not is_explicit_home_topic_switch(message)
        and _OPTIMIZATION_FOLLOWUP_VALUE.search(message) is not None
    )


def backtest_symbols_from_account_symbols(values: object) -> list[str]:
    """Project only supported SH/SZ/BJ symbols already present in the account pool."""

    if not isinstance(values, (list, tuple)):
        return []
    projected: list[str] = []
    for raw in values:
        if type(raw) is not str or not raw.strip():
            continue
        symbol = raw.strip().upper()
        match = re.fullmatch(r"CN\.(SH|SZ|BJ)\.([0-9]{6})", symbol)
        if match is not None:
            projected.append(f"{match.group(2)}.{match.group(1)}")
        elif _BACKTEST_SYMBOL.fullmatch(symbol) is not None:
            projected.append(symbol)
    return list(dict.fromkeys(projected))[:10]


def _optional_text(value: object, maximum: int, *, code: str) -> str | None:
    if value is None:
        return None
    if type(value) is not str or len(value.strip()) > maximum:
        raise ValueError(code)
    normalized = value.strip()
    return normalized or None


def _optional_decimal(value: object, *, code: str, maximum: int = 16) -> str | None:
    if value is None:
        return None
    if type(value) is not str or len(value) > maximum or _OPTIONAL_DECIMAL.fullmatch(value) is None:
        raise ValueError(code)
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError(code) from None
    if not number.is_finite():
        raise ValueError(code)
    return value


def _iso_date_or_none(value: object, *, code: str) -> str | None:
    if value is None:
        return None
    if type(value) is not str or _ISO_DATE.fullmatch(value) is None:
        raise ValueError(code)
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError:
        raise ValueError(code) from None
    return value


def _source_context(value: object) -> dict[str, object]:
    if type(value) is not dict or set(value) != _SOURCE_CONTEXT_FIELDS:
        raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
    account_id = value["account_id"]
    if type(account_id) is not str or not account_id.strip() or len(account_id) > 128:
        raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
    normalized: dict[str, object] = {"account_id": account_id}
    for field, maximum in (
        ("configuration_schema", 64), ("configuration_digest", 128),
        ("strategy_version", 128), ("data_binding_id", 64),
    ):
        normalized[field] = _optional_text(
            value[field], maximum, code="HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID",
        )
    for field in ("account_symbols", "backtest_symbols"):
        symbols = value[field]
        if (
            type(symbols) is not list or len(symbols) > 256
            or any(type(item) is not str or not item.strip() or len(item) > 64 for item in symbols)
            or len(symbols) != len(set(symbols))
        ):
            raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
        normalized[field] = list(symbols)
    if any(_BACKTEST_SYMBOL.fullmatch(item) is None for item in normalized["backtest_symbols"]):
        raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
    if normalized["backtest_symbols"] != backtest_symbols_from_account_symbols(normalized["account_symbols"]):
        raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
    cash = _optional_text(value["initial_cash"], 32, code="HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
    if cash is not None:
        try:
            amount = Decimal(cash)
        except InvalidOperation:
            raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID") from None
        if not amount.is_finite() or amount <= 0 or amount != amount.quantize(Decimal("0.01")):
            raise ValueError("HOME_OPTIMIZATION_SOURCE_CONTEXT_INVALID")
    normalized["initial_cash"] = cash
    return normalized


def _model_source(value: object) -> dict[str, str | None]:
    value = value if type(value) is dict else {}
    result: dict[str, str | None] = {}
    for field in _MODEL_SOURCE_FIELDS:
        item = value.get(field)
        if item is not None and (type(item) is not str or len(item) > 128):
            item = None
        result[field] = item
    return result


def _missing_fields(recommendation: dict[str, object]) -> list[str]:
    missing: list[str] = []
    if not recommendation["title"]:
        missing.append("BATCH_TITLE_REQUIRED")
    if not recommendation["goal_description"]:
        missing.append("GOAL_DESCRIPTION_REQUIRED")
    if recommendation["target_return_pct"] is None:
        missing.append("RETURN_TARGET_REQUIRED")
    if recommendation["max_drawdown_pct"] is None:
        missing.append("MAX_DRAWDOWN_TARGET_REQUIRED")
    if not recommendation["symbols"]:
        missing.append("SYMBOLS_REQUIRED")
    source = recommendation["source_context"]
    if source["configuration_digest"] is None or source["configuration_schema"] is None:
        missing.append("ACCOUNT_CONFIGURATION_VERSION_REQUIRED")
    if not source["initial_cash"]:
        missing.append("INITIAL_CASH_REQUIRED")
    if not source["data_binding_id"]:
        missing.append("DATA_BINDING_REQUIRED")
    in_sample = [row for row in recommendation["intervals"] if row["kind"] == "IN_SAMPLE"]
    out_sample = [row for row in recommendation["intervals"] if row["kind"] == "OUT_OF_SAMPLE"]
    if not in_sample:
        missing.append("IN_SAMPLE_INTERVAL_REQUIRED")
    if not out_sample:
        missing.append("OUT_OF_SAMPLE_INTERVAL_REQUIRED")
    for index, row in enumerate(recommendation["intervals"], start=1):
        if row["start_date"] is None:
            missing.append(f"INTERVAL_{index}_START_DATE_REQUIRED")
        if row["end_date"] is None:
            missing.append(f"INTERVAL_{index}_END_DATE_REQUIRED")
    if any(row["data_binding_id"] is None for row in recommendation["intervals"]):
        missing.append("DATA_BINDING_REQUIRED")
    if in_sample and out_sample and all(row["end_date"] for row in in_sample) and all(
        row["start_date"] for row in out_sample
    ) and min(row["start_date"] for row in out_sample) <= max(row["end_date"] for row in in_sample):
        missing.append("OUT_OF_SAMPLE_INTERVAL_MUST_FOLLOW_IN_SAMPLE")
    return list(dict.fromkeys(missing))


def bind_home_optimization_recommendation(
    value: object,
    *,
    source_context: object,
    model_source: object,
) -> dict[str, object]:
    """Validate model fields, then attach only server-owned account provenance."""

    if type(value) is not dict or set(value) != _MODEL_RECOMMENDATION_FIELDS:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    source = _source_context(source_context)
    title = _optional_text(value["title"], 106, code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    goal = _optional_text(value["goal_description"], 512, code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    return_target = _optional_decimal(value["target_return_pct"], code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    drawdown_target = _optional_decimal(value["max_drawdown_pct"], code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    if drawdown_target is not None and not Decimal("0") <= Decimal(drawdown_target) <= Decimal("100"):
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    symbols = value["symbols"]
    allowed_symbols = set(source["backtest_symbols"])
    if (
        type(symbols) is not list or len(symbols) > 10
        or any(type(item) is not str or _BACKTEST_SYMBOL.fullmatch(item) is None for item in symbols)
        or len(symbols) != len(set(symbols))
        or not set(symbols) <= allowed_symbols
    ):
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    raw_intervals = value["intervals"]
    if type(raw_intervals) is not list or not 2 <= len(raw_intervals) <= 4:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    intervals: list[dict[str, object]] = []
    for index, raw in enumerate(raw_intervals, start=1):
        if type(raw) is not dict or set(raw) != _MODEL_INTERVAL_FIELDS:
            raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
        if raw["kind"] not in {"IN_SAMPLE", "OUT_OF_SAMPLE"}:
            raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
        start = _iso_date_or_none(raw["start_date"], code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
        end = _iso_date_or_none(raw["end_date"], code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
        if start is not None and end is not None and start > end:
            raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
        intervals.append({
            "interval_id": f"period-{index}",
            "kind": raw["kind"],
            "start_date": start,
            "end_date": end,
            "data_binding_id": source["data_binding_id"],
        })
    recommendation: dict[str, object] = {
        "schema": OPTIMIZATION_RECOMMENDATION_SCHEMA,
        "account_id": source["account_id"],
        "source": "MODEL_HOME_CHAT",
        "model_source": _model_source(model_source),
        "source_context": source,
        "title": title,
        "goal_description": goal,
        "target_return_pct": return_target,
        "max_drawdown_pct": drawdown_target,
        "symbols": list(symbols),
        "intervals": intervals,
    }
    missing = _missing_fields(recommendation)
    recommendation["missing_fields"] = missing
    recommendation["status"] = "NEEDS_INPUT" if missing else "READY_TO_LOAD"
    return recommendation


def validate_home_optimization_recommendation(value: object) -> dict[str, object]:
    """Validate the durable server-bound DTO used by cold reads and the UI."""

    if type(value) is not dict or set(value) != _FINAL_RECOMMENDATION_FIELDS:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    if value.get("schema") != OPTIMIZATION_RECOMMENDATION_SCHEMA or value.get("source") != "MODEL_HOME_CHAT":
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    source = _source_context(value.get("source_context"))
    if value.get("account_id") != source["account_id"]:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    model_source = value.get("model_source")
    if type(model_source) is not dict or set(model_source) != _MODEL_SOURCE_FIELDS:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    if any(item is not None and (type(item) is not str or len(item) > 128) for item in model_source.values()):
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    model_value = {
        "title": value.get("title"),
        "goal_description": value.get("goal_description"),
        "target_return_pct": value.get("target_return_pct"),
        "max_drawdown_pct": value.get("max_drawdown_pct"),
        "symbols": value.get("symbols"),
        "intervals": [
            {key: row.get(key) for key in _MODEL_INTERVAL_FIELDS}
            for row in value.get("intervals", [])
            if type(row) is dict and set(row) == _FINAL_INTERVAL_FIELDS
        ] if type(value.get("intervals")) is list else value.get("intervals"),
    }
    rebuilt = bind_home_optimization_recommendation(
        model_value, source_context=source, model_source=model_source,
    )
    if value != rebuilt:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    return rebuilt


def parse_home_optimization_model_response(
    content: object,
    *,
    source_context: object,
    model_source: object,
) -> dict[str, object]:
    """Parse one model completion into a reply plus a non-authoritative draft."""

    if type(content) is not str or not content.strip() or len(content) > 12_000:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")

    def unique_object(pairs):
        result = {}
        for key, item in pairs:
            if key in result:
                raise ValueError("duplicate JSON field")
            result[key] = item
        return result

    try:
        parsed = json.loads(content, object_pairs_hook=unique_object)
    except (json.JSONDecodeError, ValueError):
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID") from None
    if type(parsed) is not dict or set(parsed) != {"reply", "optimization_recommendation"}:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    reply = _optional_text(parsed["reply"], 8_000, code="HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    if reply is None:
        raise ValueError("HOME_OPTIMIZATION_RECOMMENDATION_INVALID")
    raw_recommendation = parsed["optimization_recommendation"]
    if raw_recommendation is None:
        return {
            "reply": reply,
            "action_proposal": None,
            "blockers": ["HOME_OPTIMIZATION_RECOMMENDATION_NOT_PROVIDED"],
            "optimization_recommendation": None,
        }
    recommendation = bind_home_optimization_recommendation(
        raw_recommendation,
        source_context=source_context,
        model_source=model_source,
    )
    return {
        "reply": reply,
        "action_proposal": None,
        "blockers": list(recommendation["missing_fields"]),
        "optimization_recommendation": recommendation,
    }


def _risk_source_context(value: object) -> dict[str, object]:
    if type(value) is not dict or set(value) != _RISK_SOURCE_CONTEXT_FIELDS:
        raise ValueError("HOME_RISK_SOURCE_CONTEXT_INVALID")
    account_id = value["account_id"]
    version = value["risk_policy_version"]
    policy_digest = value["policy_digest"]
    pending_digest = value["pending_candidate_digest"]
    daily_basis = value["daily_loss_basis"]
    if (type(account_id) is not str or not account_id.strip() or len(account_id) > 128
            or type(version) is not int or version < 1
            or type(policy_digest) is not str or _SHA256.fullmatch(policy_digest) is None
            or (pending_digest is not None
                and (type(pending_digest) is not str or _SHA256.fullmatch(pending_digest) is None))
            or type(daily_basis) is not str
            or daily_basis not in {"CUMULATIVE_NET", "DAILY_NET", "DAILY_REALIZED"}):
        raise ValueError("HOME_RISK_SOURCE_CONTEXT_INVALID")
    return {
        "account_id": account_id,
        "risk_policy_version": version,
        "policy_digest": policy_digest,
        "pending_candidate_digest": pending_digest,
        "daily_loss_basis": daily_basis,
    }


def _risk_rule_value(key: str, value: object, unit: object) -> object:
    _rule, expected_unit, _optional = _RISK_RULES[key]
    if unit != expected_unit:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    if key == "max_holdings":
        if type(value) is not int or value <= 0:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        return value
    if type(value) is not str or len(value) > 16 or _RISK_DECIMAL.fullmatch(value) is None:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID") from None
    if not number.is_finite() or number <= 0:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    if unit == "PERCENT":
        if number > 100:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    elif unit == "CNY" and key == "max_daily_loss":
        return value
    else:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    return value


def bind_home_risk_recommendation(
    value: object,
    *,
    source_context: object,
    model_source: object,
    command_key: object | None = None,
    recommendation_id: object | None = None,
) -> dict[str, object]:
    """Bind a strict model proposal to server-owned active risk identity."""

    if type(value) is not dict or set(value) != _MODEL_RISK_FIELDS:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    source = _risk_source_context(source_context)
    rationale = _optional_text(value["rationale"], 1_000, code="HOME_RISK_RECOMMENDATION_INVALID")
    if rationale is None:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    raw_rules = value["rules"]
    if type(raw_rules) is not list or len(raw_rules) > len(_RISK_RULES):
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    rules: list[dict[str, object]] = []
    seen: set[str] = set()
    for raw in raw_rules:
        if type(raw) is not dict:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        key = raw.get("key")
        if type(key) is not str or key not in _RISK_RULES or key in seen:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        seen.add(key)
        rule, expected_unit, optional = _RISK_RULES[key]
        expected_fields = {"key", "value", "unit", "rationale"} | ({"enabled"} if optional else set())
        if set(raw) != expected_fields:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        rule_rationale = _optional_text(
            raw["rationale"], 800, code="HOME_RISK_RECOMMENDATION_INVALID",
        )
        if rule_rationale is None:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        enabled = raw.get("enabled")
        if optional and type(enabled) is not bool:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        raw_value = raw["value"]
        if optional and enabled is False:
            if raw_value is not None:
                raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
            normalized_value = None
        else:
            normalized_value = _risk_rule_value(key, raw_value, raw["unit"])
        if raw["unit"] != expected_unit:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        row: dict[str, object] = {
            "key": key,
            "rule": rule,
            "value": normalized_value,
            "unit": expected_unit,
            "rationale": rule_rationale,
        }
        if optional:
            row["enabled"] = enabled
        rules.append(row)
    raw_questions = value["clarification_questions"]
    if (type(raw_questions) is not list or len(raw_questions) > 8
            or any(type(item) is not str or not item.strip() or len(item.strip()) > 500 for item in raw_questions)):
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    questions = list(dict.fromkeys(item.strip() for item in raw_questions))
    if not rules and not questions:
        questions.append("请说明要讨论的具体规则、阈值和单位；目前没有可载入条目。")
    if recommendation_id is None:
        if type(command_key) is not str or not command_key.strip() or len(command_key) > 128:
            raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
        recommendation_id = "HOME-RISK-" + hashlib.sha256(
            (command_key + "\x00" + source["account_id"] + "\x00"
             + str(source["risk_policy_version"]) + "\x00" + source["policy_digest"]).encode("utf-8")
        ).hexdigest()[:32]
    if type(recommendation_id) is not str or _HOME_RISK_ID.fullmatch(recommendation_id) is None:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    recommendation: dict[str, object] = {
        "schema": RISK_RECOMMENDATION_SCHEMA,
        "recommendation_id": recommendation_id,
        "account_id": source["account_id"],
        "source": "MODEL_HOME_CHAT",
        "model_source": _model_source(model_source),
        "source_context": source,
        "rationale": rationale,
        "rules": rules,
        "clarification_questions": questions,
        "status": "NEEDS_CLARIFICATION" if questions else "READY_TO_LOAD",
    }
    return recommendation


def validate_home_risk_recommendation(value: object) -> dict[str, object]:
    """Validate the durable, server-bound risk suggestion before cold reads."""

    expected = {
        "schema", "recommendation_id", "account_id", "source", "model_source",
        "source_context", "rationale", "rules", "clarification_questions", "status",
    }
    if type(value) is not dict or set(value) != expected:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    source_context = value.get("source_context")
    model_source = value.get("model_source")
    if (value.get("schema") != RISK_RECOMMENDATION_SCHEMA
            or value.get("source") != "MODEL_HOME_CHAT"
            or type(source_context) is not dict
            or value.get("account_id") != source_context.get("account_id")
            or type(model_source) is not dict
            or set(model_source) != _MODEL_SOURCE_FIELDS
            or any(item is not None and (type(item) is not str or len(item) > 128)
                   for item in model_source.values())):
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    raw_rules = value.get("rules")
    model_rules = []
    if type(raw_rules) is list:
        for row in raw_rules:
            if type(row) is not dict:
                raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
            key = row.get("key")
            if type(key) is not str or key not in _RISK_RULES:
                raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
            model_rules.append({
                field: row[field] for field in ("key", "value", "unit", "rationale", "enabled") if field in row
            })
            if set(row) != ({"key", "rule", "value", "unit", "rationale"}
                            | ({"enabled"} if _RISK_RULES[key][2] else set())):
                raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
            if row.get("rule") != _RISK_RULES[key][0]:
                raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    else:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    rebuilt = bind_home_risk_recommendation(
        {
            "rationale": value.get("rationale"),
            "rules": model_rules,
            "clarification_questions": value.get("clarification_questions"),
        },
        source_context=value.get("source_context"),
        model_source=value.get("model_source"),
        recommendation_id=value.get("recommendation_id"),
    )
    if value != rebuilt or value.get("status") not in {"NEEDS_CLARIFICATION", "READY_TO_LOAD"}:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    return rebuilt


def parse_home_risk_model_response(
    content: object,
    *,
    source_context: object,
    model_source: object,
    command_key: object,
) -> dict[str, object]:
    """Parse strict JSON into a bound recommendation with no approval authority."""

    if type(content) is not str or not content.strip() or len(content) > 12_000:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")

    def unique_object(pairs):
        result = {}
        for key, item in pairs:
            if key in result:
                raise ValueError("duplicate JSON field")
            result[key] = item
        return result

    try:
        parsed = json.loads(content, object_pairs_hook=unique_object)
    except (json.JSONDecodeError, ValueError):
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID") from None
    if type(parsed) is not dict or set(parsed) != {"reply", "risk_recommendation"}:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    reply = _optional_text(parsed["reply"], 8_000, code="HOME_RISK_RECOMMENDATION_INVALID")
    if reply is None:
        raise ValueError("HOME_RISK_RECOMMENDATION_INVALID")
    raw_recommendation = parsed["risk_recommendation"]
    if raw_recommendation is None:
        return {
            "reply": reply,
            "action_proposal": None,
            "blockers": ["HOME_RISK_RECOMMENDATION_NOT_PROVIDED"],
            "risk_recommendation": None,
        }
    recommendation = bind_home_risk_recommendation(
        raw_recommendation,
        source_context=source_context,
        model_source=model_source,
        command_key=command_key,
    )
    blockers = ["HOME_RISK_CLARIFICATION_REQUIRED"] if recommendation["status"] == "NEEDS_CLARIFICATION" else []
    return {
        "reply": reply,
        "action_proposal": None,
        "blockers": blockers,
        "risk_recommendation": recommendation,
    }


def internal_command_key(command_key: object) -> str:
    """Return a bounded, home-only idempotency key for the shared chat store."""

    if (
        not isinstance(command_key, str)
        or not command_key.strip()
        or len(command_key) > MAX_HOME_COMMAND_KEY
    ):
        raise ValueError("HOME_CHAT_REQUEST_INVALID")
    return "HOME-" + hashlib.sha256(command_key.strip().encode("utf-8")).hexdigest()


def proposal_command_key(command_key: object) -> str:
    """Return the stable original-preview key for one home draft."""

    return "HOME-PREVIEW-" + hashlib.sha256(
        str(command_key).strip().encode("utf-8")
    ).hexdigest()


def parse_home_action(message: object) -> ParsedHomeAction:
    """Parse explicit orders and requests to preview the current sellable list.

    Text without a recognized order intent stays on the ordinary discussion
    route. Order-like but incomplete text is sent for clarification and is
    never passed to the model for completion.
    """

    if not isinstance(message, str) or not message.strip() or len(message.strip()) > MAX_HOME_MESSAGE:
        raise ValueError("HOME_CHAT_REQUEST_INVALID")
    text = message.strip()

    replacement = _REPLACE.fullmatch(text)
    if replacement is not None:
        quantity_text = replacement.group("quantity")
        quantity = int(quantity_text) if len(quantity_text) <= 10 else 0
        if not 1 <= quantity <= 1_000_000_000:
            return ParsedHomeAction(
                True, None, None,
                "新单数量必须是 1 到 1000000000 之间的整数，请重新输入。",
                ("ORDER_QUANTITY_INVALID",),
            )
        price_text = replacement.group("price")
        if len(price_text) > 128 or Decimal(price_text) <= 0:
            return ParsedHomeAction(
                True, None, None, "请提供大于零的明确限价。",
                ("ORDER_LIMIT_PRICE_INVALID",),
            )
        return ParsedHomeAction(
            True, "REPLACE",
            {"order_id": replacement.group("order_id"),
             "quantity": quantity, "limit_price": price_text},
            f"已识别为改单草稿：撤销原订单未成交部分后，新委托 {quantity} 股，限价 {price_text}；"
            "旧单已成交部分保留，不计入新单数量。尚未预览或改单，请先核对完整预览再本人确认。",
        )

    if _REPLACE_INTENT.search(text):
        if re.search(_ORDER_ID, text) is None:
            blocker = "ORDER_ID_REQUIRED" if "O-" not in text else "ORDER_ID_INVALID"
        elif "新单数量" not in text:
            blocker = "ORDER_REPLACEMENT_QUANTITY_SEMANTICS_REQUIRED"
        elif "限价" not in text:
            blocker = "ORDER_LIMIT_PRICE_REQUIRED"
        else:
            blocker = "ORDER_INSTRUCTION_INVALID"
        return ParsedHomeAction(
            True, None, None,
            "请一次明确一笔改单的原订单编号、新单数量和限价，例如："
            "改单 O-0123456789abcdef01234567 新单数量200 限价10.00。"
            "新单数量是替换新委托的股数，旧单已成交部分另行保留；"
            "总数量、剩余量或追加量不能直接代作新单数量。尚未生成可执行操作。",
            (blocker,),
        )

    if _CLOSE_AVAILABLE.fullmatch(text):
        return ParsedHomeAction(
            True, "CLOSE_AVAILABLE", {},
            "已识别为当前账户清可卖部分的预览草稿，尚未提交卖单。"
            "请先核对冻结清单中的证券、可卖数量、限价、费用和不可卖原因，再本人确认一次；"
            "未解禁、已冻结或其他不可卖部分不会被强制卖出，提交成功也不代表已成交。",
        )
    if _CLOSE_AVAILABLE_INTENT.search(text):
        return ParsedHomeAction(
            True, None, None,
            "如需预览当前账户全部可卖部分，请单独输入“清仓”或“卖出全部可卖”。"
            "证券、可卖数量和限价由原账户预览冻结并展示后再确认，模型不会补齐。"
            "指定部分证券或混合其他指令时，请分别明确操作。尚未生成可执行操作。",
            ("CLOSE_AVAILABLE_INSTRUCTION_INVALID",),
        )

    if _POSITION_CHANGE_INTENT.match(text):
        return ParsedHomeAction(
            True, None, None,
            "如需模拟加仓或减仓，请用“买入”或“卖出”明确证券代码、数量和限价；"
            "如需预览当前账户全部可卖部分，请单独输入“清仓”。",
            ("ORDER_POSITION_CHANGE_TERMS_REQUIRED",),
        )

    # Only the full-width ASCII dot is an equivalent decimal/market separator;
    # do not NFKC arbitrary numerals, units, questions or conditional language.
    submit = _SUBMIT.fullmatch(text) or _SUBMIT_SHARES.fullmatch(text.replace("．", "."))
    if submit is not None:
        verb = submit.group("verb")
        quantity_text = submit.group("quantity")
        try:
            quantity = int(quantity_text)
        except ValueError:
            quantity = 0
        if not 1 <= quantity <= 1_000_000_000:
            return ParsedHomeAction(
                True, None, None,
                "数量必须是 1 到 1000000000 之间的整数，请重新输入。",
                ("ORDER_QUANTITY_INVALID",),
            )
        price_text = submit.group("price")
        try:
            price = Decimal(price_text)
        except InvalidOperation:
            price = Decimal("NaN")
        if not price.is_finite() or price <= 0:
            return ParsedHomeAction(
                True, None, None,
                "请提供大于零的明确限价。",
                ("ORDER_LIMIT_PRICE_INVALID",),
            )
        instrument = submit.group("instrument").upper()
        suffix_instrument = re.fullmatch(r"([0-9]{6})\.(SH|SZ|BJ)", instrument)
        if suffix_instrument is not None:
            instrument = f"CN.{suffix_instrument.group(2)}.{suffix_instrument.group(1)}"
        return ParsedHomeAction(
            True,
            "SUBMIT",
            {
                "instrument_id": instrument,
                "side": "BUY" if verb in {"买入", "买"} else "SELL",
                "quantity": quantity,
                "limit_price": price_text,
            },
            "已识别为手动委托草稿，尚未预览或提交。",
        )

    cancel = _CANCEL.fullmatch(text)
    if cancel is not None:
        return ParsedHomeAction(
            True,
            "CANCEL",
            {"order_id": cancel.group("order_id")},
            "已识别为撤单草稿，尚未预览或撤单。",
        )

    if _ACTION_INTENT.match(text):
        verb_match = re.match(rf"^{_LEAD}(?P<verb>买入|买|卖出|卖|撤单)", text)
        verb = verb_match.group("verb") if verb_match is not None else ""
        if verb in {"撤单"}:
            blocker = "ORDER_ID_REQUIRED" if not re.search(r"\bO-", text) else "ORDER_ID_INVALID"
            reply = "请提供完整的撤单编号，例如：撤单 O-0123456789abcdef01234567。"
        else:
            missing: list[str] = []
            if not re.search(_EXPLICIT_MARKET_INSTRUMENT, text, re.IGNORECASE):
                missing.append("证券代码")
            if "数量" not in text and re.search(r"[0-9]+\s*股", text) is None:
                missing.append("数量")
            if "限价" not in text:
                missing.append("限价")
            if missing:
                blocker = {
                    "证券代码": "ORDER_INSTRUMENT_ID_REQUIRED",
                    "数量": "ORDER_QUANTITY_REQUIRED",
                    "限价": "ORDER_LIMIT_PRICE_REQUIRED",
                }[missing[0]]
                reply = "请补充明确的" + "、".join(missing) + "。示例：买入600519.SH 100股，限价10.00元。证券须明确SH/SZ/BJ市场。"
            else:
                blocker = "ORDER_INSTRUCTION_INVALID"
                reply = "委托格式无法确认，请一次明确一笔“买入/卖出 带市场的证券代码 整数股 限价明确价格”。疑问、条件、比例、市价或模糊数量不会生成委托草稿。"
        return ParsedHomeAction(True, None, None, reply, (blocker,))

    return ParsedHomeAction(False, None, None, None)


def parse_home_chat_action(message: object) -> ParsedHomeAction:
    """Paper home entry points reject credentials before routing any message."""
    if contains_sensitive_home_text(message):
        raise ValueError("HOME_CHAT_SENSITIVE_INPUT_REJECTED")
    return parse_home_action(message)


def personal_home_control_reply(message: object) -> dict[str, object] | None:
    """Match the Home controller's exact pause and stop commands."""
    if isinstance(message, str) and message.strip() in {"暂停", "暂停新增", "暂停模拟", "暂停运行", "停止模拟"}:
        return {
            "reply": "请切换到「总控 · 账户模型」，再执行这条账户控制指令。",
            "action_proposal": None,
            "blockers": ["HOME_CHAT_ACCOUNT_CONTROL_REQUIRED"],
        }
    return None


def validate_home_chat_request(payload: object) -> ValidatedHomeChatRequest:
    """Apply the existing home_chat envelope and intent checks without side effects."""

    if (
        type(payload) is not dict
        or not {"command_key", "message"}.issubset(payload)
        or set(payload) - {"command_key", "message", "mcp_source_ids", "plugin_source_ids",
                            "context_mode", "history_limit", "thread_id"}
    ):
        raise ValueError("HOME_CHAT_REQUEST_INVALID")
    thread_id = payload.get("thread_id")
    if "thread_id" in payload and (
        type(thread_id) is not str or re.fullmatch(r"HOME-THREAD-[0-9a-f]{32}", thread_id) is None
    ):
        raise ValueError("HOME_THREAD_NOT_FOUND")
    context_mode = payload.get("context_mode")
    history_limit = payload.get("history_limit")
    if ("context_mode" in payload and context_mode not in ("message_only", "account")) or (
        "history_limit" in payload and (type(history_limit) is not int or not 0 <= history_limit <= 8)
    ) or (context_mode != "account" and history_limit not in (None, 0)):
        raise ValueError("HOME_CHAT_REQUEST_INVALID")
    if context_mode == "message_only" and ("mcp_source_ids" in payload or "plugin_source_ids" in payload):
        raise ValueError("HOME_CHAT_REQUEST_INVALID")
    has_mcp_source_ids = "mcp_source_ids" in payload
    has_plugin_source_ids = "plugin_source_ids" in payload
    source_ids = payload.get("mcp_source_ids")
    plugin_source_ids = payload.get("plugin_source_ids")
    if has_mcp_source_ids and source_ids is None:
        raise ValueError("HOME_CHAT_MCP_SOURCES_INVALID")
    if has_plugin_source_ids and plugin_source_ids is None:
        raise ValueError("HOME_CHAT_PLUGIN_SOURCES_INVALID")
    message = payload["message"]
    parsed = parse_home_chat_action(message)
    command = internal_command_key(payload["command_key"])
    if parsed.action_intent:
        if has_mcp_source_ids:
            raise ValueError("HOME_CHAT_MCP_SOURCES_ORDER_UNSUPPORTED")
        if has_plugin_source_ids:
            raise ValueError("HOME_CHAT_PLUGIN_SOURCES_ORDER_UNSUPPORTED")
    if (
        has_mcp_source_ids
        and has_plugin_source_ids
        and type(source_ids) is list
        and type(plugin_source_ids) is list
        and len(source_ids) + len(plugin_source_ids) > 4
    ):
        raise ValueError("HOME_CHAT_PLUGIN_SOURCES_INVALID")
    return ValidatedHomeChatRequest(
        command=command,
        message=message,
        parsed=parsed,
        has_mcp_source_ids=has_mcp_source_ids,
        has_plugin_source_ids=has_plugin_source_ids,
        source_ids=source_ids,
        plugin_source_ids=plugin_source_ids,
        context_mode=context_mode,
        history_limit=history_limit,
        thread_id=thread_id,
    )


def build_preview_proposal(
    *,
    parsed: ParsedHomeAction,
    command_key: str,
    account_id: object,
    ledger_version: object,
) -> dict[str, object]:
    """Bind parsed terms to the current account and Ledger snapshot."""

    if not parsed.action_intent or parsed.operation is None or parsed.fields is None:
        raise ValueError("HOME_ORDER_PARSE_REQUIRED")
    if (
        not isinstance(account_id, str)
        or not account_id
        or type(ledger_version) is not int
        or ledger_version < 0
    ):
        raise ValueError("HOME_ORDER_BINDING_INVALID")
    proposal: dict[str, object] = {
        "schema": PREVIEW_REQUEST_SCHEMA,
        "command_key": command_key,
        "operation": parsed.operation,
        "account_id": account_id,
        "expected_ledger_version": ledger_version,
    }
    proposal.update(parsed.fields)
    return proposal


def stable_blocker(value: object, *, fallback: str = "HOME_CONVERSATION_UNAVAILABLE") -> str:
    """Keep response blockers to stable owner reason codes."""

    return value if isinstance(value, str) and _REASON.fullmatch(value) else fallback


_SECRET_FIELD = r"(?:api[_ -]?key|passw(?:or)?d|secret|token|authorization|cookie|credentials?|密码|口令|密钥|私钥|令牌)"
_HOME_CONTEXT_SECRET = re.compile(
    rf"(?i)(?:bearer\s+\S+|{_SECRET_FIELD}['\"]?\s*(?:[:：=]|是|为|叫做?|\bis\b)\s*\S+|(?:密码|口令|password|passwd)\s+\S+|sk-[A-Za-z0-9_-]{{16,}})"
)
_SENSITIVE_KEY = re.compile(rf"(?:^|[_ -]|(?<=[a-z])(?=(?-i:[A-Z]))){_SECRET_FIELD}$", re.I)
_HOME_CONTEXT_SYNTHETIC = {"SYNTHETIC", "TEST_SERVER", "REMOTE_TEST_SERVICE"}


def contains_sensitive_home_text(value: object) -> bool:
    """Identify credential-like text before it enters Home chat or its context."""

    if isinstance(value, Mapping):
        return any(_SENSITIVE_KEY.search(str(key).strip()) or contains_sensitive_home_text(item)
                   for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return any(contains_sensitive_home_text(item) for item in value)
    return isinstance(value, str) and _HOME_CONTEXT_SECRET.search(value) is not None


def redact_home_data(value):
    if isinstance(value, Mapping):
        return {key: redact_home_data(item) for key, item in value.items()
                if not _SENSITIVE_KEY.search(str(key).strip())}
    if isinstance(value, (list, tuple)):
        return [redact_home_data(item) for item in value]
    return "[敏感内容已省略]" if contains_sensitive_home_text(value) else value


def _home_context_text(value: object, maximum: int = 128) -> str | None:
    if (type(value) is not str or not value.strip() or len(value) > maximum
            or contains_sensitive_home_text(value)):
        return None
    return value


def _home_context_money(value: object) -> str | None:
    # Ledger values are exact decimal strings; absent/malformed is not zero.
    if type(value) is not str or re.fullmatch(r"-?[0-9]{1,20}(?:\.[0-9]{1,8})?", value) is None:
        return None
    return value


def _home_context_hash(value: object) -> str | None:
    return value if type(value) is str and _SHA256.fullmatch(value) else None


def _home_research_context(record, *, kind, inventory, synthetic_session):
    if not isinstance(record, Mapping):
        return None
    provenance = record.get("provenance")
    provenance = provenance if isinstance(provenance, Mapping) else {}
    task = record.get("task")
    task = task if isinstance(task, Mapping) else {}
    evidence = record.get("graph_evidence")
    evidence = evidence if isinstance(evidence, Mapping) else {}
    content_hash = _home_context_hash(provenance.get("snapshot_content_hash")) or _home_context_hash(record.get("snapshot_hash"))
    matching = [row for row in inventory if content_hash and row["content_hash"] == content_hash]
    origins = {row["origin"] for row in matching}
    recorded_origin = _home_context_text(provenance.get("data_origin")) or _home_context_text(task.get("data_origin")) or _home_context_text(record.get("origin"))
    synthetic = synthetic_session or any(
        item.get("synthetic") is True
        or any(item.get(key) in _HOME_CONTEXT_SYNTHETIC for key in ("data_origin", "origin", "model_origin", "evidence_origin")
               if type(item.get(key)) is str)
        for item in (record, provenance, task, evidence)
    ) or "SYNTHETIC" in origins
    observed = (not synthetic and recorded_origin in {None, "OBSERVED_FREE"}
                and (not origins or origins == {"OBSERVED_FREE"})
                and (recorded_origin == "OBSERVED_FREE" or origins == {"OBSERVED_FREE"}))
    result = {
        "record_id": _home_context_text(record.get("record_id") or record.get("result_id")),
        "task_id": _home_context_text(task.get("task_id") or evidence.get("task_id")),
        "snapshot_content_hash": content_hash,
        "snapshot_ref": _home_context_text(provenance.get("snapshot_ref") or task.get("snapshot_id"), 256),
        "data_origin": recorded_origin or (next(iter(origins)) if len(origins) == 1 else None),
        "recorded_at": _home_context_text(record.get("research_completed_at") or record.get("as_of_time"), 64),
        "strategy_version": _home_context_text(task.get("strategy_version")),
        "record_status": _home_context_text(record.get("status"), 64),
        "evidence_status": "EXCLUDED_SYNTHETIC" if synthetic else "RECORDED_OBSERVED_RESEARCH" if observed else "UNVERIFIED",
        "current_market_freshness": "UNKNOWN",
        "execution_authority": False,
    }
    if not observed:
        return result
    # Existing saved conclusions are reference material, not new source access,
    # current quotes, or an instruction to accept an old intent.
    if kind == "graph_record" and record.get("status") == "COMPLETED":
        result["recorded_summary"] = {
            key: _home_context_text(record.get(key), 320)
            for key in ("instrument_id", "action_bias", "bull_thesis", "bear_thesis")
        }
    elif kind == "latest_runtime_result":
        intents = record.get("intents")
        if isinstance(intents, (list, tuple)):
            result["recorded_intents"] = [
                {key: _home_context_text(row.get(key), 320 if key == "rationale" else 128)
                 for key in ("instrument_id", "action", "rationale", "expires_at")}
                for row in intents[:3] if isinstance(row, Mapping)
                and row.get("data_origin") not in _HOME_CONTEXT_SYNTHETIC
                and row.get("model_origin") not in _HOME_CONTEXT_SYNTHETIC
            ]
            result["intent_count"] = len(intents)
            result["intents_truncated"] = len(intents) > 3
    return result


def build_home_account_context(
    *, account_id, strategy_version, configuration_digest, ledger_snapshot,
    snapshot_summaries, research_context, synthetic_session=False,
) -> dict[str, object]:
    """Project bounded same-profile facts for Home without I/O or authority.

    Callers supply original server-owned Ledger/summary/research projections.
    Snapshot rows describe saved inventory only: no raw prices, credentials,
    fresh-data claim, or model-use permission is derived from their presence.
    """
    missing = []
    account = _home_context_text(account_id)
    strategy = _home_context_text(strategy_version)
    configuration = _home_context_hash(configuration_digest)
    for value, code in ((account, "ACCOUNT_ID_UNAVAILABLE"), (strategy, "STRATEGY_VERSION_UNAVAILABLE"),
                        (configuration, "ACCOUNT_CONFIGURATION_DIGEST_UNAVAILABLE")):
        if value is None:
            missing.append(code)
    ledger = ledger_snapshot if isinstance(ledger_snapshot, Mapping) else {}
    ledger_bound = (account is not None and ledger.get("account_id") == account
                    and type(ledger.get("version")) is int and ledger["version"] >= 0)
    funds = {
        "status": "RECORDED" if ledger_bound else "UNAVAILABLE",
        "funds_and_fills": "SIMULATED", "version": ledger.get("version") if ledger_bound else None,
        "cash": None, "available_cash": None, "realized_pnl": None, "order_count": None,
        "positions": [], "position_lot_count": None, "positions_truncated": False,
    }
    if ledger_bound:
        for key in ("cash", "available_cash", "realized_pnl"):
            funds[key] = _home_context_money(ledger.get(key))
            if funds[key] is None:
                missing.append("LEDGER_" + key.upper() + "_UNAVAILABLE")
        orders = ledger.get("orders")
        if isinstance(orders, Mapping) and all(
            type(order_id) is str and order_id.strip() and isinstance(order, Mapping)
            for order_id, order in orders.items()
        ):
            funds["order_count"] = len(orders)
        else:
            missing.append("LEDGER_ORDERS_UNAVAILABLE")
        lots = ledger.get("lots")
        if isinstance(lots, (list, tuple)):
            funds["position_lot_count"] = len(lots)
            funds["positions_truncated"] = len(lots) > 12
            for row in lots[:12]:
                if (not isinstance(row, Mapping) or type(row.get("instrument_id")) is not str
                        or re.fullmatch(_INSTRUMENT, row["instrument_id"]) is None
                        or type(row.get("quantity")) is not int or row["quantity"] < 0):
                    missing.append("LEDGER_POSITION_UNAVAILABLE")
                    continue
                funds["positions"].append({
                    "instrument_id": row["instrument_id"], "quantity": row["quantity"],
                    "recorded_cost": _home_context_money(row.get("cost")),
                    "sellable_date": _home_context_text(row.get("sellable_date"), 10),
                })
        else:
            missing.append("LEDGER_POSITIONS_UNAVAILABLE")
    else:
        missing.append("LEDGER_ACCOUNT_MISMATCH" if ledger and account and ledger.get("account_id") != account else "LEDGER_UNAVAILABLE")
    raw_snapshots = snapshot_summaries if isinstance(snapshot_summaries, (list, tuple)) else []
    snapshots = []
    for row in raw_snapshots[-8:]:
        if not isinstance(row, Mapping):
            missing.append("SNAPSHOT_METADATA_UNAVAILABLE")
            continue
        item = {key: _home_context_text(row.get(key), 128) for key in (
            "snapshot_id", "revision_id", "origin", "source_provider_id", "status", "cutoff",
        )}
        item["content_hash"] = _home_context_hash(row.get("content_hash"))
        for key in ("real_data_eligible", "research_eligible"):
            item[key] = row.get(key) if type(row.get(key)) is bool else None
        coverage = row.get("raw_price_coverage")
        item["raw_price_coverage"] = {
            key: _home_context_text(coverage.get(key), 10) for key in ("start_date", "end_date")
        } if isinstance(coverage, Mapping) else None
        item["evidence_status"] = "EXCLUDED_SYNTHETIC" if item["origin"] == "SYNTHETIC" else "RECORDED_OBSERVED_METADATA" if item["origin"] == "OBSERVED_FREE" else "UNVERIFIED"
        snapshots.append(item)
    if not snapshots:
        missing.append("SAVED_SNAPSHOT_METADATA_UNAVAILABLE")
    research = {}
    if isinstance(research_context, Mapping):
        for kind in ("graph_record", "latest_runtime_result"):
            row = research_context.get(kind)
            if isinstance(row, Mapping) and row.get("account_id") not in {None, account}:
                missing.append("RESEARCH_ACCOUNT_MISMATCH")
                continue
            item = _home_research_context(row, kind=kind, inventory=snapshots, synthetic_session=synthetic_session is True)
            if item is not None:
                research[kind] = item
    return {
        "schema": "AQN-HOME-ACCOUNT-CONTEXT/1",
        "account": {"account_id": account, "strategy_version": strategy, "configuration_digest": configuration},
        "ledger": funds,
        "data_inventory": {"status": "RECORDED_METADATA" if snapshots else "UNAVAILABLE", "snapshots": snapshots,
                           "snapshots_truncated": len(raw_snapshots) > 8, "metadata_only": True,
                           "model_input_authorized": None, "execution_authority": False},
        "research_context": research,
        "missing_fields": list(dict.fromkeys(missing)),
        "current_market_freshness": "UNKNOWN", "history_not_current_market_evidence": True,
        "execution_authority": False,
    }


def build_home_configuration_context(
    *, configuration, account_id, configuration_digest, strategy_version,
) -> dict[str, object]:
    """Project a verified saved configuration envelope without I/O or authority."""
    expected_account = _home_context_text(account_id)
    expected_digest = _home_context_hash(configuration_digest)
    current_strategy = _home_context_text(strategy_version)
    result: dict[str, object] = {
        "schema": "AQN-HOME-ACCOUNT-CONFIGURATION-CONTEXT/1",
        "status": "UNKNOWN",
        "scope": "ACCOUNT_CONFIGURED_ENVELOPE_ONLY",
        "account_id": None,
        "configuration_digest": None,
        "current_strategy_version": current_strategy,
        "configured_strategy_version": None,
        "strategy_version_matches_configuration": None,
        "initial_cash": None,
        "max_position_lots": None,
        "max_position_lots_unit": "BOARD_TRADING_LOTS_PER_INSTRUMENT",
        "max_position_lots_unit_description": "每个标的最多持有的板块交易单位数，具体股数按该板块规则换算。",
        "max_cash_fraction": None,
        "max_cash_fraction_basis": "INITIAL_CASH",
        "max_cash_fraction_basis_description": "该比例以初始资金为基数。",
        "missing_fields": [],
        "execution_authority": False,
    }
    missing: list[str] = []
    if expected_account is None:
        missing.append("CURRENT_ACCOUNT_ID_UNAVAILABLE")
    if expected_digest is None:
        missing.append("CURRENT_CONFIGURATION_DIGEST_UNAVAILABLE")
    if current_strategy is None:
        missing.append("CURRENT_STRATEGY_VERSION_UNAVAILABLE")

    if not isinstance(configuration, Mapping):
        missing.append("CONFIGURATION_INSPECTION_UNAVAILABLE")
    elif configuration.get("status") != "CONFIGURED":
        missing.append("CONFIGURATION_NOT_CONFIGURED")
    else:
        body = configuration.get("configuration")
        if not isinstance(body, Mapping):
            missing.append("CONFIGURATION_BODY_UNAVAILABLE")
        elif body.get("status") != "CONFIGURED":
            missing.append("CONFIGURATION_BODY_STATUS_INVALID")
        else:
            if (expected_account is not None
                    and (type(body.get("account_id")) is not str
                         or body.get("account_id") != account_id)):
                missing.append("CONFIGURATION_ACCOUNT_MISMATCH")
            if (expected_digest is not None
                    and (type(body.get("digest")) is not str
                         or body.get("digest") != configuration_digest)):
                missing.append("CONFIGURATION_DIGEST_MISMATCH")

            identity_bound = (
                expected_account is not None
                and expected_digest is not None
                and type(body.get("account_id")) is str
                and body.get("account_id") == account_id
                and type(body.get("digest")) is str
                and body.get("digest") == configuration_digest
            )
            if identity_bound:
                result["status"] = "CONFIGURED"
                result["account_id"] = expected_account
                result["configuration_digest"] = expected_digest

                configured_strategy = _home_context_text(body.get("strategy_version"))
                if configured_strategy is None:
                    missing.append("CONFIGURED_STRATEGY_VERSION_UNKNOWN")
                else:
                    result["configured_strategy_version"] = configured_strategy
                    if current_strategy is not None:
                        result["strategy_version_matches_configuration"] = (
                            configured_strategy == current_strategy
                        )

                initial_cash = _home_context_money(body.get("initial_cash"))
                try:
                    initial_cash_amount = Decimal(initial_cash) if initial_cash is not None else None
                except (InvalidOperation, ValueError):
                    initial_cash_amount = None
                if (initial_cash_amount is None or not initial_cash_amount.is_finite()
                        or initial_cash_amount <= 0):
                    missing.append("INITIAL_CASH_UNKNOWN")
                else:
                    result["initial_cash"] = initial_cash

                lots = body.get("max_position_lots")
                # Keep this projection aligned with the original CONFIG risk
                # envelope's bounded integer validator.
                if type(lots) is not int or not 1 <= lots <= 1_000_000:
                    missing.append("MAX_POSITION_LOTS_UNKNOWN")
                else:
                    result["max_position_lots"] = lots

                fraction = body.get("max_cash_fraction")
                try:
                    fraction_value = (
                        Decimal(fraction)
                        if type(fraction) is str and len(fraction) <= 32
                        else None
                    )
                except (InvalidOperation, ValueError):
                    fraction_value = None
                if (fraction_value is None or not fraction_value.is_finite()
                        or not Decimal("0") < fraction_value <= Decimal("1")):
                    missing.append("MAX_CASH_FRACTION_UNKNOWN")
                else:
                    result["max_cash_fraction"] = fraction

    result["missing_fields"] = list(dict.fromkeys(missing))
    return result
