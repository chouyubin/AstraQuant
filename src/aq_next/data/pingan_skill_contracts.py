"""Request and response contracts of the bundled Ping An Skills."""

from functools import lru_cache
import json
from pathlib import Path
import re


ORIGIN = "https://ai.stock.pingan.com"
MARKET_PATHS = {
    "quote": "stockDynamic",
    "sector": "blockDynamic",
    "sector_stocks": "constituentDynamic",
    "fundflow": "capitalFlow",
    "kline": "klineData",
}
DIFY_PATH = "e-server-transfer-service/dify/retrieval"
GUYOUQUAN_KNOWLEDGE_IDS = {
    "search_circle": "1_3_287_v2",
    "hot_posts": "1_3_288_v2",
}
DIFY_AUTH_ENV = {
    "news-search": "PINGAN_NEWS_DIFY_TOKEN",
    "research-report": "RESEARCH_TOKEN",
    "guyouquan-query": "PINGAN_GUYOUQUAN_DIFY_TOKEN",
}
_ASSETS = Path(__file__).resolve().parents[1] / "static" / "integrations" / "pingan-skill"
_EXCHANGE_SUFFIX = re.compile(r"([0-9]{6})\.(SH|SZ|BJ)")
_EXCHANGE_PREFIX = re.compile(r"(SH|SZ|BJ)([0-9]{6})")
_SECTOR_CODE = re.compile(r"(?:PA)?([0-9]{8})")
_PROVIDER_CODE = re.compile(r"[A-Z][A-Z0-9]*[0-9]")


class PingAnSkillError(RuntimeError):
    def __init__(self, code, message, status_code=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


def invalid(message):
    return PingAnSkillError("INVALID_ARGUMENT", message)


def integer(value, name, low, high=None):
    if type(value) is not int or value < low or (high is not None and value > high):
        bounds = f"{low}～{high}" if high is not None else f"大于等于 {low}"
        raise invalid(f"{name} 必须为 {bounds} 的整数。")
    return value


def choice(value, choices, name):
    if not isinstance(value, (str, int)) or value not in choices:
        raise invalid(f"{name} 超出支持范围。")
    return value


def question_text(value):
    if not isinstance(value, str) or not value.strip():
        raise invalid("请输入查询关键词。")
    return value.strip()


def to_pingan_symbol(symbol):
    value = question_text(symbol).upper()
    match = _EXCHANGE_SUFFIX.fullmatch(value)
    if match:
        return match[2] + match[1]
    if _PROVIDER_CODE.fullmatch(value):
        return value
    raise invalid("请输入带市场标识的证券代码。")


def from_pingan_symbol(symbol):
    value = question_text(symbol).upper()
    match = _EXCHANGE_PREFIX.fullmatch(value)
    return f"{match[2]}.{match[1]}" if match else value


@lru_cache(maxsize=1)
def _sector_codes():
    return json.loads((_ASSETS / "sector_codes.json").read_text(encoding="utf-8"))


def to_pingan_sector_code(sector):
    value = question_text(sector)
    code = _sector_codes().get(value.removesuffix("板块"))
    if code:
        return code
    match = _SECTOR_CODE.fullmatch(value.upper())
    if match:
        return "PA" + match[1]
    return to_pingan_symbol(value)


@lru_cache(maxsize=1)
def _label_map():
    mapping = []
    for line in (_ASSETS / "label_value_ids").read_text(encoding="utf-8-sig").splitlines():
        parts = line.split(None, 3)
        if len(parts) == 4 and not line.lstrip().startswith("#") and parts[2].isascii() and parts[2].isdigit():
            mapping.append((parts[3].strip(), int(parts[2])))
    return tuple(mapping)


def report_label_ids(keyword):
    labels = _label_map()
    exact = [label_id for value, label_id in labels if value == keyword]
    partial = [label_id for value, label_id in labels if keyword in value or value in keyword]
    return list(dict.fromkeys(exact + partial))


def report_records(records, threshold, top_k):
    def score(record):
        try:
            return float(record.get("score"))
        except (TypeError, ValueError):
            return 0.0

    results, names = [], set()
    for record in sorted(records, key=score, reverse=True):
        if not score(record) >= threshold:
            continue
        metadata = record.get("metadata")
        description = metadata.get("description") if isinstance(metadata, dict) else None
        name = record.get("title") or description or "未知文档"
        if not isinstance(name, str):
            name = "未知文档"
        if name in names:
            continue
        names.add(name)
        content = record.get("content")
        content = content.strip() if isinstance(content, str) else ""
        summary = content if len(content) <= 300 else content[:300] + "..."
        results.append({"title": name, "score": score(record), "content": summary})
        if len(results) == top_k:
            break
    return results


HOT_MODULES = {"hot_stock", "hot_select", "hot_watch", "hot_surge"}
HOT_TYPES = {"aStock", "etf", "block", "hkStock", "bond"}
_HOT_NOISE = {
    "tagList", "page", "size", "total", "calcDate", "cnt", "firmVolume",
    "fusion", "avgPrice", "news",
}
_DATE_PREFIX = re.compile(r"\d{4}-\d{2}-\d{2}")


def slim_hot_stocks(node):
    if isinstance(node, list):
        return [slim_hot_stocks(item) for item in node]
    if not isinstance(node, dict):
        return node
    result = {}
    for key, value in node.items():
        if key in _HOT_NOISE:
            continue
        match = _DATE_PREFIX.match(value.strip()) if key == "updateTime" and isinstance(value, str) else None
        result[key] = match[0] if match else slim_hot_stocks(value)
    return result


def etf_payload(filters):
    payload = {key: value for key, value in filters.items() if value is not None}
    if payload.keys() - {"wheres", "fields", "orderBy", "orderType", "pageSize", "key"}:
        raise invalid("存在不支持的 ETF 筛选参数。")
    question_text(payload.get("fields"))
    if "pageSize" in payload:
        integer(payload["pageSize"], "pageSize", 1, 100)
    if "orderType" in payload:
        choice(payload["orderType"], {"A", "D"}, "orderType")
    if "orderBy" in payload:
        question_text(payload["orderBy"])
    conditions = payload.get("wheres", [])
    if not isinstance(conditions, list):
        raise invalid("wheres 必须为筛选条件数组。")
    normalized = []
    for condition in conditions:
        if not isinstance(condition, dict) or condition.keys() != {"field", "type", "value"}:
            raise invalid("ETF 筛选条件必须包含 field、type 和 value。")
        field = question_text(condition["field"])
        integer(condition["type"], "type", 0, 8)
        value = condition["value"]
        if field in {"code", "indexCode"}:
            codes = [to_pingan_symbol(code) for code in question_text(value).split(",")]
            if any(not re.fullmatch(r"(SH|SZ)[0-9]{6}", code) for code in codes):
                raise invalid("基金和指数代码需要沪深市场标识。")
            value = ",".join(codes)
        normalized.append({**condition, "field": field, "value": value})
    if "wheres" in payload:
        payload["wheres"] = normalized
    return {**payload, "key": "ETF_FILTER"}


_FUND_RANK_DIRECTIONS = {
    "avgreturn": "D", "yearlyroe": "D", "maxWithdraw": "A",
    "volatilityRatio": "A", "sharpRatio": "D", "kamaRatio": "D",
    "maxEntangleDay": "A", "profitability": "D",
}
_FUND_RANK_KEYS = {"hot": "rank3881", "popularity": "rank3882", "dingtou": "rank3863"}
_FUND_PERIODS = {
    "day", "week", "month", "quarter", "halfyear", "year", "twoyear",
    "threeyear", "fiveyear", "thisyear", "sincefound",
}
_FUND_ENUM_MAX = {"specifiRisk": 5, "scaleType": 5, "setupTimeType": 6, "rateDiscountType": 2}


def mutual_fund_payload(filters):
    params = {key: value for key, value in filters.items() if value is not None}
    mode = choice(params.pop("command", "special" if "type" in params else "rank"), {"rank", "special"}, "command")
    if mode == "special":
        board = choice(params.pop("type", None), _FUND_RANK_KEYS, "type")
        sort_fields = {"ordeField": "rankNo", "sortType": "A", "rankKey": _FUND_RANK_KEYS[board]}
        default_period = "quarter"
    else:
        field = choice(params.pop("field", "avgreturn"), _FUND_RANK_DIRECTIONS, "field")
        direction = choice(params.pop("sortType", _FUND_RANK_DIRECTIONS[field]), {"A", "D"}, "sortType")
        sort_fields = {"ordeField": field, "sortType": direction}
        default_period = "week"
    period = choice(params.pop("period", default_period), _FUND_PERIODS, "period")
    size = integer(params.pop("pageSize", 5), "pageSize", 1)
    if params.keys() - (_FUND_ENUM_MAX.keys() | {"firstITypes", "fundKyp"}):
        raise invalid("存在不支持的场外基金筛选参数。")
    for key in params.keys() & _FUND_ENUM_MAX.keys():
        params[key] = choice(str(params[key]), {str(i) for i in range(1, _FUND_ENUM_MAX[key] + 1)}, key)
    if "firstITypes" in params:
        question_text(params["firstITypes"])
    if "fundKyp" in params:
        tags = question_text(params["fundKyp"]).split(",")
        if len(tags) > 3 or any(not tag.strip() for tag in tags):
            raise invalid("fundKyp 最多支持 3 个标签。")
    return {
        **sort_fields, **params, "stageType": period, "pageSize": size,
        "channel": "10038", "curPage": 1, "isSales": "0", "isBuy": "0",
    }



# Authorization header values distributed with the official Dify Skill scripts.
# The user X-API-Key is required separately for all seven Skills.
DIFY_AUTHORIZATION = {
  "news-search": "Bearer e4c34022e6a64e0d83dfea24b1540415",
  "research-report": "Bearer e4c34022e6a64e0d83dfea24b1540415",
  "guyouquan-query": "Bearer e4c34022e6a64e0d83dfea24b1540415"
}
