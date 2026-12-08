"""One-shot, profile-bound TickFlow quote check for the three-symbol pool."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import math
import re
from time import monotonic


TICKFLOW_API_URL = "https://api.tickflow.org/v1/quotes"
TICKFLOW_REGISTRATION_URL = "https://tickflow.org/auth/register/"
TICKFLOW_SYMBOLS = ("002023.SZ", "601899.SH", "603992.SH")
TICKFLOW_TIMEOUT_SECONDS = 10
_MAX_RESPONSE_BYTES = 262_144
_SOURCE_REVISION = re.compile(r"dsr_[0-9a-f]{32}\Z")

_HTTP_FAILURES = {
    400: ("REQUEST_REJECTED", "TickFlow 拒绝了本次请求；未读取错误正文。"),
    401: ("AUTH_INVALID", "Key 未通过认证（HTTP 401）；请在本机核对后重新保存。"),
    403: ("ACCESS_DENIED", "服务拒绝此请求（HTTP 403）；账号权限或用途授权未知。"),
    404: ("ENDPOINT_NOT_FOUND", "TickFlow 接口路径未找到（HTTP 404）。"),
    429: ("RATE_LIMITED", "已达到请求频率限制（HTTP 429）；本次不会自动重试。"),
}


def _iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _quote_time(value) -> str | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    try:
        # TickFlow's official realtime SDK examples convert timestamp / 1000.
        return _iso_utc(datetime.fromtimestamp(value / 1000, tz=timezone.utc))
    except (OverflowError, OSError, ValueError):
        return None


def _number(value, *, positive=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or (value <= 0 if positive else value < 0):
        return None
    return value


def _session_name(value) -> str:
    if not isinstance(value, str):
        return "UNKNOWN"
    value = value.strip()
    if not value or len(value) > 32 or not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        return "UNKNOWN"
    return value


def _base_row(*, account_id, symbol, source_revision, first_received):
    return {
        "account_id": account_id,
        "symbol": symbol,
        "source": "TICKFLOW",
        "quote_time": None,
        "first_received": first_received,
        "first_received_clock_status": "LOCAL_CLOCK_UNVERIFIED",
        "adjustment_mode": "RAW",
        "price": None,
        "volume": None,
        "amount": None,
        "price_unit": "UNKNOWN",
        "volume_unit": "UNKNOWN",
        "amount_unit": "UNKNOWN",
        "status": "NO_QUOTE_RETURNED",
        "market_session": "UNKNOWN",
        "after_hours_status": "UNKNOWN",
        "depth_availability": "UNKNOWN",
        "depth_status": "NOT_REQUESTED",
        "depth_authorization": "UNKNOWN",
        "purpose_authorization": "UNKNOWN",
        "model_use_authorization": "UNKNOWN",
        "execution_authority": False,
        "paper_data_eligible": False,
        "source_revision": source_revision,
    }


def _response_rows(data, *, account_id, source_revision, first_received):
    by_symbol: dict[str, list[dict]] = {symbol: [] for symbol in TICKFLOW_SYMBOLS}
    for item in data:
        if type(item) is not dict:
            continue
        symbol = item.get("symbol")
        if symbol in by_symbol:
            by_symbol[symbol].append(item)

    rows = []
    for symbol in TICKFLOW_SYMBOLS:
        row = _base_row(
            account_id=account_id,
            symbol=symbol,
            source_revision=source_revision,
            first_received=first_received,
        )
        candidates = by_symbol[symbol]
        if len(candidates) > 1:
            row["status"] = "DUPLICATE_SYMBOL"
            rows.append(row)
            continue
        if not candidates:
            rows.append(row)
            continue

        item = candidates[0]
        row["market_session"] = _session_name(item.get("session"))
        row["quote_time"] = _quote_time(item.get("timestamp"))
        row["price"] = _number(item.get("last_price"), positive=True)
        row["volume"] = _number(item.get("volume"))
        row["amount"] = _number(item.get("amount"))
        if row["price"] is None:
            row["status"] = "PRICE_MISSING"
        elif row["quote_time"] is None:
            row["status"] = "QUOTE_TIME_MISSING"
        else:
            row["status"] = "QUOTE_AVAILABLE"
        rows.append(row)
    return rows


def query_tickflow_quotes(*, api_key: str, account_id: str, source_revision: str) -> dict:
    """Make one bounded request; return only the small allowlisted quote DTO."""
    if not isinstance(api_key, str) or not api_key:
        return {"status": "CREDENTIAL_REQUIRED", "message": "请先在本机保存 TickFlow Key。", "quotes": []}
    if (not isinstance(account_id, str) or not account_id.strip()
            or len(account_id) > 256 or any(ord(char) < 0x20 for char in account_id)):
        return {"status": "ACCOUNT_NOT_INITIALIZED", "message": "当前账户身份未确认；没有发送请求。", "quotes": []}
    if not isinstance(source_revision, str) or not _SOURCE_REVISION.fullmatch(source_revision):
        return {"status": "SOURCE_REVISION_REQUIRED", "message": "来源修订身份未确认；没有发送请求。", "quotes": []}

    import requests

    started = monotonic()
    try:
        with requests.Session() as session:
            session.trust_env = False
            with session.request(
                "POST",
                TICKFLOW_API_URL,
                headers={"Accept": "application/json", "Content-Type": "application/json", "x-api-key": api_key},
                json={"symbols": list(TICKFLOW_SYMBOLS)},
                timeout=TICKFLOW_TIMEOUT_SECONDS,
                verify=True,
                allow_redirects=False,
                stream=True,
            ) as response:
                http_status = int(response.status_code)
                if http_status in _HTTP_FAILURES:
                    status, message = _HTTP_FAILURES[http_status]
                    return {
                        "status": status,
                        "http_status": http_status,
                        "message": message,
                        "quotes": [],
                        "paper_data_eligible": False,
                        "execution_authority": False,
                    }
                if 300 <= http_status < 400:
                    return {"status": "REDIRECT_BLOCKED", "http_status": http_status,
                            "message": "重定向已阻止；没有向其他地址发送 Key。", "quotes": [],
                            "paper_data_eligible": False, "execution_authority": False}
                if not 200 <= http_status < 300:
                    return {"status": "HTTP_ERROR", "http_status": http_status,
                            "message": f"TickFlow 请求失败（HTTP {http_status}）；未读取错误正文。", "quotes": [],
                            "paper_data_eligible": False, "execution_authority": False}

                raw = bytearray()
                for chunk in response.iter_content(16_384):
                    raw.extend(chunk)
                    if len(raw) > _MAX_RESPONSE_BYTES:
                        return {"status": "RESPONSE_TOO_LARGE", "message": "TickFlow 响应超过本地上限。", "quotes": [],
                                "paper_data_eligible": False, "execution_authority": False}
    except Exception as exc:
        # Request exception strings can include request metadata; expose only the class.
        return {"status": "CONNECTION_FAILED", "message": f"连接检查失败（{type(exc).__name__}）。",
                "quotes": [], "paper_data_eligible": False, "execution_authority": False,
                "latency_ms": int((monotonic() - started) * 1000)}

    first_received = _iso_utc(datetime.now(timezone.utc))
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"status": "PROVIDER_RESPONSE_INVALID", "message": "TickFlow 响应格式无效。", "quotes": [],
                "paper_data_eligible": False, "execution_authority": False,
                "latency_ms": int((monotonic() - started) * 1000)}
    data = payload.get("data") if type(payload) is dict else None
    if type(data) is not list:
        return {"status": "PROVIDER_RESPONSE_INVALID", "message": "TickFlow 响应缺少行情列表。", "quotes": [],
                "paper_data_eligible": False, "execution_authority": False,
                "latency_ms": int((monotonic() - started) * 1000)}

    quotes = _response_rows(
        data,
        account_id=account_id,
        source_revision=source_revision,
        first_received=first_received,
    )
    available = sum(row["status"] == "QUOTE_AVAILABLE" for row in quotes)
    return {
        "status": "DATA_AVAILABLE" if available else "NO_DATA",
        "row_count": available,
        "quotes": quotes,
        "message": "本次只读查询已完成；用途授权、量价单位、盘后语义和 Paper 资格仍未确认。",
        "paper_data_eligible": False,
        "execution_authority": False,
        "latency_ms": int((monotonic() - started) * 1000),
    }
