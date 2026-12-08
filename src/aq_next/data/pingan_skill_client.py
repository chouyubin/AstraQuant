"""Read-only client for the seven official Ping An securities AI Skills."""

from collections import OrderedDict
from copy import deepcopy
from datetime import datetime, time as midnight, timedelta, timezone
import hashlib
from http.client import HTTPException
import json
import math
import os
from threading import RLock
import time
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request
import uuid

from aq_next.data.market_transport import market_opener
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.secret_store import SecretStorageError
from aq_next.data.pingan_skill_contracts import (
    DIFY_AUTH_ENV,
    DIFY_AUTHORIZATION,
    DIFY_PATH,
    GUYOUQUAN_KNOWLEDGE_IDS,
    HOT_MODULES,
    HOT_TYPES,
    MARKET_PATHS,
    ORIGIN,
    PingAnSkillError,
    choice,
    etf_payload,
    from_pingan_symbol,
    integer,
    invalid,
    mutual_fund_payload,
    question_text,
    report_label_ids,
    report_records,
    slim_hot_stocks,
    to_pingan_sector_code,
    to_pingan_symbol,
)


_TTL = {"quote": 15, "sector": 60, "sector_stocks": 60, "fundflow": 60}
_QUOTE_FIELDS = {
    "code", "name", "price", "change", "change_pct", "open", "high", "low", "prev_close",
    "volume", "amount", "turnover_pct", "pe_ttm", "pb", "market_cap", "circ_market_cap",
    "tracking_index", "premium_rate", "fund_size", "iopv", "as_of",
}
_QUOTE_TIME_FIELDS = ("asOf", "quote_time", "quoteTime", "trade_time", "tradeTime", "timestamp", "datetime", "time")
_DEFAULT_TTL = 300
_CACHE_LIMIT = 256
_COOLDOWN_LIMIT = 256
_CACHE = OrderedDict()
_COOLDOWNS = {}
_QUOTA_MEMORY = OrderedDict()
_QUOTA_FIELD = "pingan_daily_quota"
_SKILLS = (
    "market-query", "news-search", "research-report", "hot-stock",
    "etf-filter", "guyouquan-query", "mutual-fund-filter",
)
_STATE_LOCK = RLock()
_SHANGHAI = timezone(timedelta(hours=8))
_MAX_RESPONSE_BYTES = 8 * 1024 * 1024
_NO_CACHE = object()

_ERRORS = {
    "RATE_LIMIT_EXCEEDED": "平安接口调用频率超限，请稍后重试。",
    "DAILY_QUOTA_EXCEEDED": "平安接口今日调用配额已耗尽。",
}


class _RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _read_json(response):
    raw = response.read(_MAX_RESPONSE_BYTES + 1)
    if len(raw) > _MAX_RESPONSE_BYTES:
        return None
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError, RecursionError):
        return None


def _http_post(url, headers, payload, timeout):
    request = Request(url, json.dumps(payload, ensure_ascii=False).encode("utf-8"), headers, method="POST")
    try:
        with market_opener(_RejectRedirects()).open(request, timeout=timeout) as response:
            return response.status, _read_json(response)
    except HTTPError as error:
        with error:
            return error.code, _read_json(error) if error.code == 429 else None


def _quota_now():
    return datetime.now(_SHANGHAI)


def _seconds_to_shanghai_midnight(now):
    tomorrow = datetime.combine(now.date() + timedelta(days=1), midnight(), _SHANGHAI)
    return (tomorrow - now).total_seconds()


def _rate_limit_code(body):
    if isinstance(body, dict) and body.get("error_code") == "DAILY_QUOTA_EXCEEDED":
        return "DAILY_QUOTA_EXCEEDED"
    return "RATE_LIMIT_EXCEEDED"


def _check_status(status, body):
    if status == 401:
        raise PingAnSkillError("AUTH_KEY_INVALID", "平安 API Key 无效或已过期。", status)
    if status == 403:
        raise PingAnSkillError("AUTH_FORBIDDEN", "平安 API Key 无效或无此接口权限。", status)
    if status == 429:
        code = _rate_limit_code(body)
        raise PingAnSkillError(code, _ERRORS[code], status)
    if status >= 500:
        raise PingAnSkillError("SERVICE_UNAVAILABLE", "平安服务暂时不可用。", status)
    if not 200 <= status < 300:
        raise PingAnSkillError("HTTP_ERROR", "平安请求失败。", status)


def _invalid_response():
    return PingAnSkillError("INVALID_RESPONSE", "平安接口返回格式无效。")


def _upstream_error():
    return PingAnSkillError("UPSTREAM_ERROR", "平安接口未能完成查询。")


def _require_dict(value):
    if not isinstance(value, dict):
        raise _invalid_response()
    return value


def _require_list(value):
    if not isinstance(value, list):
        raise _invalid_response()
    return value


def _dictionary_rows(value):
    rows = _require_list(value)
    if any(not isinstance(row, dict) for row in rows):
        raise _invalid_response()
    return rows


def _market_result(body):
    if body.get("code") != 0:
        raise _upstream_error()
    data = _require_dict(body.get("data", {}))
    items = data.get("items")
    _dictionary_rows([] if items is None else items)
    not_found = data.get("not_found")
    _require_list([] if not_found is None else not_found)
    return {
        **data,
        "items": [] if items is None else items,
        "not_found": [] if not_found is None else not_found,
    }


def _dify_records(body):
    records = body.get("records") or []
    if not records and body.get("msg"):
        raise _upstream_error()
    return _dictionary_rows(records)


def _hot_result(body):
    if body.get("code") not in (None, 0):
        raise _upstream_error()
    data = body.get("data", body)
    if isinstance(data, dict):
        if data.get("status", 1) != 1:
            raise _upstream_error()
        data = data.get("results", data) or {}
    return slim_hot_stocks(data)


def _circle_result(body, field, default):
    if body.get("msg") is not None and body.get("status") != "1":
        raise _upstream_error()
    return body.get(field, default)


def _fund_result(body):
    if body.get("code") not in (None, 0):
        raise _upstream_error()
    return [
        {key: value for key, value in row.items() if key != "rankExpandList"}
        for row in _dictionary_rows(body.get("data", []))
    ]


def _etf_result(body):
    if body.get("code") not in (None, 0):
        raise _upstream_error()
    return body.get("rows", body)


def _redact(value, credentials):
    if isinstance(value, str):
        for credential in credentials:
            if credential:
                value = value.replace(credential, "[REDACTED]")
    elif isinstance(value, list):
        value = [_redact(item, credentials) for item in value]
    elif isinstance(value, dict):
        value = {_redact(key, credentials): _redact(item, credentials) for key, item in value.items()}
    return value


def _sha(value):
    return hashlib.sha256(value.encode("utf-8")).digest()


def _quota_record(raw, now):
    day = now.date().isoformat()
    counts = {}
    if isinstance(raw, dict) and raw.get("date") == day and isinstance(raw.get("calls_by_skill"), dict):
        counts = {skill: count for skill, count in raw["calls_by_skill"].items()
                  if skill in _SKILLS and type(count) is int and count >= 0}
    deadline = raw.get("cooldown_until") if isinstance(raw, dict) else None
    try:
        parsed = datetime.fromisoformat(deadline)
        deadline = parsed.astimezone(_SHANGHAI).isoformat() if parsed.utcoffset() is not None else None
    except (ValueError, TypeError):
        deadline = None
    return {"date": day, "calls_by_skill": counts, "cooldown_until": deadline}


class PingAnSkillClient:
    """A fixed-origin client; injected transports accept (url, headers, payload, timeout)."""

    def __init__(self, *, source_settings=None, api_key=None, transport=None, timeout=8.0):
        if isinstance(timeout, bool) or not isinstance(timeout, (float, int)) or not math.isfinite(timeout) or timeout <= 0:
            raise invalid("请求超时设置必须大于零。")
        self._source_settings = source_settings
        if api_key is not None and not isinstance(api_key, str):
            raise invalid("API Key 必须为字符串。")
        self._explicit_key = api_key
        self._transport = transport if transport is not None else _http_post
        self.timeout = timeout

    def _credential(self):
        saved = ""
        if self._source_settings is not None:
            saved = self._source_settings.pingan_skill_api_key()
        return (saved or "").strip() or (self._explicit_key or "").strip() or os.getenv("PINGAN_SKILL_APIKEY", "").strip()

    @property
    def configured(self):
        return bool(self._credential())

    def _credential_scope(self, credential):
        # Cache and cooldown share a credential scope across short-lived clients.
        try:
            hash(self._transport)
        except TypeError:
            return id(self), _sha(credential)
        return self._transport, _sha(credential)

    def _profile_quota(self, now, *, update=None):
        settings = self._source_settings
        lease = getattr(settings, "_profile_lease", None)
        if type(lease) is not ProfileLease:
            return None
        from aq_next.data.source_settings import _LOCK as settings_lock

        store = settings.secret_store
        admission = lease.commit_operation() if update else lease.operation()
        with (admission, lease.store_path_scope(store.path, allow_leaf_replacement=update is not None),
              settings_lock):
            if not store.path.exists():
                return None
            state = json.loads(store.read())
            if state["schema"] != "AQN-DATA-CONNECTIONS/1":
                raise ValueError("DATA_SOURCE_STORAGE_INVALID")
            binding = state["connections"].get("PINGAN_SKILL")
            if binding is None:
                return None
            config = binding["config"]
            record = _quota_record(config.get(_QUOTA_FIELD), now)
            if update:
                update(record)
                config[_QUOTA_FIELD] = record
                store.save(json.dumps(state, ensure_ascii=False))
            return record

    def _quota_access(self, scope, now, *, update=None):
        try:
            profile = self._profile_quota(now, update=update)
        except (ProfileLeaseError, SecretStorageError, OSError, TypeError, ValueError, KeyError, AttributeError):
            profile = None
            storage = "PROFILE_UNAVAILABLE"
        else:
            storage = "PROFILE" if profile is not None else "MEMORY"
        if profile is not None:
            return profile, storage
        with _STATE_LOCK:
            memory = _quota_record(_QUOTA_MEMORY.get(scope), now)
            if update:
                update(memory)
                _QUOTA_MEMORY[scope] = memory
                _QUOTA_MEMORY.move_to_end(scope)
                while len(_QUOTA_MEMORY) > _COOLDOWN_LIMIT:
                    _QUOTA_MEMORY.popitem(last=False)
            return memory, storage

    def quota_summary(self):
        """Summarize locally observed requests without returning credential material."""
        now = _quota_now()
        try:
            credential = self._credential()
        except (ProfileLeaseError, SecretStorageError, OSError):
            credential = ""
        record, storage = self._quota_access(self._credential_scope(credential), now)
        deadline = record["cooldown_until"]
        return {**record, "total_calls": sum(record["calls_by_skill"].values()), "storage_status": storage,
                "cooldown_active": deadline is not None and datetime.fromisoformat(deadline) > now}

    def _cached_response(self, scope, key, bypass_cache):
        with _STATE_LOCK:
            now = time.monotonic()
            cached = _CACHE.get(key)
            if cached is not None:
                if cached[0] <= now:
                    del _CACHE[key]
                elif not bypass_cache:
                    _CACHE.move_to_end(key)
                    return deepcopy(cached[1])
            cooldown = _COOLDOWNS.get(scope)
            if cooldown and cooldown[0] > now:
                raise PingAnSkillError(cooldown[1], _ERRORS[cooldown[1]], 429)
        return _NO_CACHE

    def _set_cooldown(self, scope, body):
        code = _rate_limit_code(body)
        observed_at = _quota_now()
        seconds = _seconds_to_shanghai_midnight(observed_at) if code == "DAILY_QUOTA_EXCEEDED" else 30
        with _STATE_LOCK:
            now = time.monotonic()
            for key, cooldown in tuple(_COOLDOWNS.items()):
                if cooldown[0] <= now:
                    del _COOLDOWNS[key]
            deadline = now + seconds
            existing = _COOLDOWNS.get(scope)
            if existing is None or (
                code == "DAILY_QUOTA_EXCEEDED" and existing[1] != code
            ) or (existing[1] == code and existing[0] < deadline):
                if scope not in _COOLDOWNS and len(_COOLDOWNS) >= _COOLDOWN_LIMIT:
                    del _COOLDOWNS[min(_COOLDOWNS, key=lambda key: _COOLDOWNS[key][0])]
                _COOLDOWNS[scope] = deadline, code

        deadline_at = (observed_at + timedelta(seconds=seconds)).isoformat()

        def record_cooldown(record):
            if not record["cooldown_until"] or deadline_at > record["cooldown_until"]:
                record["cooldown_until"] = deadline_at

        self._quota_access(scope, observed_at, update=record_cooldown)

    def _request(self, operation, skill, path, payload, decode, *, bypass_cache=False, dify=False):
        credential = self._credential()
        if not credential:
            raise PingAnSkillError("MISSING_API_KEY", "请在「设置 → 行情来源 → 平安证券 AI Skill」填写并保存 API Key。")

        auth_header = ""
        if dify:
            override = os.getenv(DIFY_AUTH_ENV[skill], "").strip()
            auth_header = f"Bearer {override}" if override else DIFY_AUTHORIZATION[skill]

        scope = self._credential_scope(credential)
        try:
            serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
        except (TypeError, ValueError, RecursionError):
            raise invalid("请求参数必须为有效的 JSON 数据。") from None
        key = scope, skill, path, _sha(auth_header), _sha(serialized)
        cached = self._cached_response(scope, key, bypass_cache)
        if cached is not _NO_CACHE:
            return cached

        request_id = str(uuid.uuid4())
        headers = {"X-API-Key": credential, "Content-Type": "application/json"}
        if skill == "research-report":
            headers["requestID"] = f"skill_{int(time.time())}_{uuid.uuid4().hex[:8]}"
        else:
            headers.update({"X-Skill-ID": skill, "X-Request-ID": request_id})
        if skill == "market-query":
            headers.update({"channelId": "c_lite_adapgaty_a_skill", "requestId": request_id})
        if auth_header:
            headers["Authorization"] = auth_header
        if operation == "hot_holdings":
            payload = {**payload, "requestId": request_id}

        def count_request(record):
            counts = record["calls_by_skill"]
            counts[skill] = counts.get(skill, 0) + 1

        self._quota_access(scope, _quota_now(), update=count_request)
        try:
            status, body = self._transport(f"{ORIGIN}/{path}", headers, payload, self.timeout)
        except TimeoutError:
            raise PingAnSkillError("TIMEOUT", "平安接口请求超时。") from None
        except URLError as error:
            if isinstance(error.reason, TimeoutError):
                raise PingAnSkillError("TIMEOUT", "平安接口请求超时。") from None
            raise PingAnSkillError("NETWORK_UNAVAILABLE", "无法连接平安服务。") from None
        except (OSError, HTTPException, ValueError, RuntimeError):
            raise PingAnSkillError("NETWORK_UNAVAILABLE", "无法连接平安服务。") from None
        if type(status) is not int:
            raise _invalid_response()
        if status == 429:
            self._set_cooldown(scope, body)
        _check_status(status, body)
        data = decode(_require_dict(body))
        data = _redact(data, (credential, auth_header.removeprefix("Bearer ")))
        with _STATE_LOCK:
            _CACHE[key] = time.monotonic() + _TTL.get(operation, _DEFAULT_TTL), deepcopy(data)
            _CACHE.move_to_end(key)
            while len(_CACHE) > _CACHE_LIMIT:
                _CACHE.popitem(last=False)
        return data

    def _market(self, operation, payload, *, bypass_cache=False):
        return self._request(
            operation, "market-query", f"restapi/hangqing/adapter/hangQing/{MARKET_PATHS[operation]}",
            payload, _market_result, bypass_cache=bypass_cache,
        )

    def _market_batches(self, operation, symbols, *, bypass_cache=False):
        if isinstance(symbols, str):
            symbols = symbols.split(",")
        try:
            codes = list(dict.fromkeys(to_pingan_symbol(code) for code in symbols))
        except TypeError:
            raise invalid("请输入证券代码列表。") from None
        if not codes:
            raise invalid("至少需要一个证券代码。")
        result = {"items": [], "not_found": []}
        for start in range(0, len(codes), 5):
            batch = self._market(operation, {"codes": codes[start:start + 5]}, bypass_cache=bypass_cache)
            result["items"].extend(batch.get("items") or [])
            result["not_found"].extend(batch.get("not_found") or [])
        return result

    def query_quotes(self, symbols, *, bypass_cache=False):
        result = self._market_batches("quote", symbols, bypass_cache=bypass_cache)
        items = []
        for row in result["items"]:
            quote = {key: value for key, value in row.items() if key in _QUOTE_FIELDS}
            if not quote.get("as_of"):
                for field in _QUOTE_TIME_FIELDS:
                    value = row.get(field)
                    if isinstance(value, str) and len(value) > 10:
                        try:
                            timestamp = datetime.fromisoformat(value)
                        except ValueError:
                            continue
                        quote["as_of"] = (timestamp.astimezone(_SHANGHAI) if timestamp.tzinfo
                                          else timestamp.replace(tzinfo=_SHANGHAI)).isoformat()
                        break
            items.append(quote)
        return {**result, "items": items, "authority": "RESEARCH_INPUT_ONLY", "execution_evidence": False}

    def query_sector(self, sector_code):
        return self._market("sector", {"sector_code": to_pingan_sector_code(sector_code)})

    def query_sector_stocks(self, sector_code, limit=5):
        return self._market(
            "sector_stocks", {"sector_code": to_pingan_sector_code(sector_code), "limit": integer(limit, "limit", 1, 20)},
        )

    def query_fundflow(self, symbols):
        return self._market_batches("fundflow", symbols)

    def query_kline(self, symbol, last_n=20):
        return self._market("kline", {"code": to_pingan_symbol(symbol), "last_n": integer(last_n, "last_n", 1, 180)})

    def search_news(self, query, top_k=5):
        payload = self._dify_payload("1_3_237_v2", query, top_k)
        return self._request(
            "news", "news-search", f"restapi/zixun/{DIFY_PATH}", payload, _dify_records, dify=True,
        )

    @staticmethod
    def _dify_payload(knowledge_id, question, top_k, maximum=None):
        return {
            "knowledge_id": knowledge_id, "query": question_text(question),
            "retrieval_setting": {"top_k": integer(top_k, "top_k", 1, maximum), "score_threshold": 0.1},
        }

    def search_research_reports(self, keyword, top_k=5, threshold=0.3):
        keyword = question_text(keyword)
        integer(top_k, "top_k", 1, 50)
        if not isinstance(threshold, (float, int)) or not 0.1 <= threshold <= 0.9:
            raise invalid("threshold 必须在 0.1～0.9 之间。")

        def retrieve(query):
            payload = {
                "knowledge_id": "1_5_520_v2", "query": query,
                "retrieval_setting": {"top_k": top_k, "score_threshhold": threshold},
            }
            rows = self._request(
                "research", "research-report", f"restapi/yanbao/{DIFY_PATH}", payload, _dify_records, dify=True,
            )
            return report_records(rows, threshold, top_k)

        tags = report_label_ids(keyword)
        if tags:
            tagged_query = json.dumps({"question": keyword, "label_value_ids": tags}, ensure_ascii=False)
            tagged_results = retrieve(tagged_query)
            if tagged_results:
                return tagged_results
        return retrieve(keyword)

    def query_hot_stocks(self, module_code="hot_stock", type_code="aStock", time_range=2, size=10):
        payload = {
            "moduleCode": choice(module_code, HOT_MODULES, "module_code"),
            "typeCode": choice(type_code, HOT_TYPES, "type_code"),
            "timeRange": integer(time_range, "time_range", 1, 2),
            "page": 1, "size": integer(size, "size", 1, 100),
        }
        return self._request("hot", "hot-stock", "restapi/hotstock/isspContentService/hotStock/list", payload, _hot_result)

    def filter_etfs(self, **filters):
        return self._request("etf", "etf-filter", "restapi/jinku/omm/v2/http/mop/vault/query", etf_payload(filters), _etf_result)

    def query_guyouquan(self, action, **params):
        choice(action, {"search_circle", "hot_posts", "hot_holdings"}, "action")
        if action == "hot_holdings":
            if params.keys() - {"circle_id"}:
                raise invalid("热门持仓只接受 circle_id。")
            payload = {"channel": "PASkill", "body": {"circleId": integer(params.get("circle_id"), "circle_id", 1), "sortType": "1"}}
            return self._request(
                action, "guyouquan-query", "restapi/guyouquan/follow-svc/option/stockFriendCircle/queryHotStock",
                payload, lambda body: _circle_result(body, "results", {}),
            )
        if params.keys() - {"question", "top_k", "query"}:
            raise invalid("股友圈检索只接受查询关键词和 top_k。")
        payload = self._dify_payload(
            GUYOUQUAN_KNOWLEDGE_IDS[action], params.get("question", params.get("query")), params.get("top_k", 5), 20,
        )
        return self._request(
            action, "guyouquan-query", f"restapi/guyouquan/{DIFY_PATH}", payload,
            lambda body: _circle_result(body, "records", []), dify=True,
        )

    def filter_mutual_funds(self, **filters):
        return self._request(
            "fund", "mutual-fund-filter", "restapi/jinku/omm/v2/http/shelf/inside/queryFundRankList",
            mutual_fund_payload(filters), _fund_result,
        )

