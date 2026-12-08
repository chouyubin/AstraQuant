"""Data connection profiles. Secrets and their destination are one DPAPI record.

Connection checks prove availability only; they never issue Paper fill authority.
The registry remains readable by the legacy API. This store is the product's
authoritative connection configuration, independent of the model credential.
"""
from __future__ import annotations

from dataclasses import asdict
import importlib.util
import json
from math import isfinite
import os
from pathlib import Path
import re
from datetime import date, datetime, timedelta, timezone
from threading import RLock
from time import monotonic
from urllib.parse import urlparse
from uuid import uuid4
from ipaddress import ip_address
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.data.provider_registry import (
    BUILTIN_PROVIDERS, PINGAN_SKILL_PROVIDER, ProviderRegistry,
)
from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
from aq_next.data.free_market_data import (
    BAOSTOCK_PROVIDER_CONTRACT_ID,
    BAOSTOCK_PROVIDER_ID,
    EFINANCE_PROVIDER_ID,
    HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
    HITHINK_FINANCE_PROVIDER_ID,
    YAHOO_FINANCE_PROVIDER_CONTRACT_ID,
    YAHOO_FINANCE_PROVIDER_ID,
)
from aq_next.providers.secret_store import ProtectedSecretStore, SecretStorageError
from aq_next.data.personal_research_policy import (
    PERSONAL_LOCAL_RESEARCH, STRICT, research_policy_metadata, validate_research_policy_mode,
)


_LOCK = RLock()
_FIELDS = {"none": (), "api_key_header": ("api_key",), "bearer": ("token",),
           "token": ("token",), "access_token": ("access_token",),
           "refresh_token": ("refresh_token",), "sdk_env": ()}
_ENV = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}\Z")
_HEADER = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}\Z")
_FIELD_TARGET = re.compile(r"(?:symbol|timestamp|open|high|low|close|volume|research_[A-Za-z0-9_]{1,60})\Z")
_IFIND_HISTORY_PROTOCOLS = ("cmd_history_quotation", "history_data")

# Only daily raw OHLCV adapters with an explicit row contract can participate
# in the source chain. iFinD remains a primary-only binding because its daily
# volume/amount units are not verified; custom mappings are outside this
# contract.
HISTORY_FALLBACKS = {
    "EFINANCE": ("AKSHARE", "TUSHARE"),
    "AKSHARE": ("EFINANCE", "TUSHARE"),
    "TUSHARE": ("EFINANCE", "AKSHARE"),
    "IFIND": ("EFINANCE", "AKSHARE", "TUSHARE"),
}


def _history_fallback_sources(primary, value):
    if primary not in HISTORY_FALLBACKS:
        if value in (None, [], ()):
            return ()
        raise ValueError("DATA_SOURCE_HISTORY_FALLBACK_INVALID")
    if type(value) not in (list, tuple):
        raise ValueError("DATA_SOURCE_HISTORY_FALLBACK_INVALID")
    if any(type(item) is not str for item in value):
        raise ValueError("DATA_SOURCE_HISTORY_FALLBACK_INVALID")
    normalized = tuple(value)
    if (len(set(normalized)) != len(normalized)
            or any(item not in HISTORY_FALLBACKS[primary] for item in normalized)):
        raise ValueError("DATA_SOURCE_HISTORY_FALLBACK_INVALID")
    return normalized


def _preset(identifier, name, url, mode, auth, *, env="", header="X-API-Key", docs="", adapter="RESEARCH_ONLY", notes=""):
    return dict(provider_id=identifier, display_name=name, kind=mode, base_url=url,
                auth_env=env, authority="RESEARCH_INPUT_ONLY",
                capabilities=["daily_ohlcv"], notes=notes, connection_mode=mode,
                connection_modes=[mode], auth_mode=auth[0], auth_modes=list(auth),
                auth_header=header, timeout=20, docs_url=docs, adapter_status=adapter)


PRESETS = (
    _preset(PINGAN_SKILL_PROVIDER.provider_id, PINGAN_SKILL_PROVIDER.display_name,
            PINGAN_SKILL_PROVIDER.base_url, "http", ("api_key_header",),
            env=PINGAN_SKILL_PROVIDER.auth_env,
            docs="https://stock.pingan.com/huodong/aiskill/skillPage/index.html#/",
            notes=PINGAN_SKILL_PROVIDER.notes),
    _preset("TICKFLOW", "TickFlow 三股实时行情", "https://api.tickflow.org", "http", ("api_key_header",),
            header="x-api-key", docs="https://docs.tickflow.org/zh-Hans/api-reference/实时行情/批量查询实时行情",
            notes="仅用户点击时一次批量查询 002023.SZ、601899.SH、603992.SH；不后台轮询、不请求盘口；量价单位及用途授权未知，Paper 未资格化。"),
    _preset("EFINANCE", "东方财富行情", "https://push2his.eastmoney.com", "http", ("none",),
            notes="Paper 使用内置固定端点；本页参数仅用于连通检查。改写地址、认证或超时后，Paper 会拒绝此绑定；恢复默认值即可。"),
    _preset("AKSHARE", "AKShare", "local://akshare", "sdk", ("none",),
            docs="https://akshare.akfamily.xyz", notes="内置日线适配器在沪深范围使用腾讯，含北交所的范围使用东方财富；分钟适配器使用新浪。固定绑定支持个人研究学习的手动查询，来源与时间信息随结果返回。Paper 资格由运行时核验。"),
    _preset("YAHOO_FINANCE", "Yahoo Finance（雅虎财经）", "https://query1.finance.yahoo.com", "http", ("none",),
            docs="https://help.yahoo.com/kb/SLN2311.html", adapter="PUBLIC_RESEARCH_ONLY",
            notes="公开行情检查，受地区和访问限流影响；不是官方交易或实时成交接口。"),
    _preset("IFIND", "同花顺 iFinD", "https://quantapi.51ifind.com/api/v1", "http", ("access_token", "refresh_token"),
            env="IFIND_ACCESS_TOKEN", docs="https://ftwc.51ifind.com/gwstatic/static/ds_web/quantapi-web/en/example.html",
            notes="支持 access_token，或用 refresh_token 获取现有 access_token；不轮换账号令牌。"),
    _preset("TUSHARE", "TuShare Pro", "https://api.tushare.pro", "http", ("token",),
            env="TUSHARE_TOKEN", docs="https://tushare.pro/document/1?doc_id=130",
            notes="Token 放在 JSON 请求体；数据权限取决于供应商账号。"),
    _preset("CNINFO", "巨潮资讯公告", "https://www.cninfo.com.cn", "http", ("none",),
            adapter="SOURCE_REGISTRATION_REQUIRED",
            notes="选择宿主已登记的公告来源绑定；保存不授予模型使用权，也不证明公告覆盖。"),
    _preset("BAOSTOCK", "BaoStock", "local://baostock", "sdk", ("none",),
            docs="https://baostock.com", adapter="SDK_CONFIGURED", notes="无需账号的沪深 A 股手动日线查询，仅支持 1d / RAW；不支持北交所。停牌价格可能沿用前收盘，来源可见时间未知，不具备 Paper 资格。"),
    _preset("CUSTOM_REST", "自定义 REST 数据源", "https://example.com", "http", ("none", "api_key_header", "bearer"),
            adapter="RESEARCH_ADAPTER_READY", notes="支持有界 HTTP JSON 记录读取与显式字段映射；不具备 Paper 资格。"),
)


# UI-facing capability statements are deliberately separate from connection
# success and Paper authority. They describe only adapter paths that are
# implemented for research/display; source freshness or rights are not implied.
_SOURCE_DISPLAY_METADATA = {
    "PINGAN_SKILL": {
        "adapter_provider_id": "PINGAN_SKILL",
        "provider_contract_id": "PINGAN-SKILL-RESEARCH/1",
        "upstream": "PINGAN_OFFICIAL_AI_SKILL",
        "authority": PINGAN_SKILL_PROVIDER.authority,
        "capabilities": list(PINGAN_SKILL_PROVIDER.capabilities),
        "data_domains": list(PINGAN_SKILL_PROVIDER.capabilities),
        "adjustment_modes": [],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "execution_evidence": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": ["五档盘口不可用；行情仅用于展示和投研。"],
    },
    "TICKFLOW": {
        "adapter_provider_id": "TICKFLOW",
        "provider_contract_id": "TICKFLOW-REALTIME-QUOTE-CHECK/1",
        "upstream": "TICKFLOW_OFFICIAL_API",
        "capabilities": ["realtime_quotes"],
        "data_domains": ["intraday_quotes"],
        "adjustment_modes": ["RAW"],
        "registration_url": "https://tickflow.org/auth/register/",
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "quote volume and amount units are not specified by the documented response contract",
            "provider session semantics and after-hours cause are unknown when not explicitly returned",
            "depth is not requested; purpose rights, model-use rights, and Paper eligibility remain unknown",
        ],
    },
    "CUSTOM_REST": {
        "adapter_provider_id": "CUSTOM_REST",
        "provider_contract_id": "CUSTOM_REST",
        "upstream": "USER_CONFIGURED_CUSTOM_REST",
        "capabilities": ["custom_rest_mapped_records"],
        "data_domains": ["custom_rest_mapped_records"],
        "adjustment_modes": [],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "user-configured field mapping is not a market-data source qualification",
            "source freshness, rights, security coverage, and execution capacity are unverified",
        ],
    },
    "EFINANCE": {
        "adapter_provider_id": EFINANCE_PROVIDER_ID,
        "provider_contract_id": EFINANCE_PROVIDER_ID,
        "upstream": "EASTMONEY",
        "capabilities": [
            "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
            "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
        ],
        "data_domains": [
            "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
            "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
        ],
        "adjustment_modes": ["RAW", "FORWARD_ADJUSTED"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "daily source availability is not independently timestamped per row",
            "security status, complete corporate actions, and execution capacity are not proven",
        ],
    },
    "AKSHARE": {
        "adapter_provider_id": AKSHARE_PROVIDER_ID,
        "provider_contract_id": AKSHARE_PROVIDER_ID,
        "upstream": "TENCENT_EASTMONEY_DAILY_SINA_MINUTE",
        "upstreams_by_domain": {"daily_ohlcv": "TENCENT_OR_EASTMONEY", "intraday": "SINA"},
        "capabilities": [
            "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
            "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
        ],
        "data_domains": [
            "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
            "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
        ],
        "adjustment_modes": ["RAW", "FORWARD_ADJUSTED"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "daily SH/SZ scopes use Tencent; scopes containing BSE use Eastmoney; minute data uses Sina",
            "daily source availability, security status, complete corporate actions, and execution capacity are not proven",
        ],
    },
    "BAOSTOCK": {
        "adapter_provider_id": BAOSTOCK_PROVIDER_ID,
        "provider_contract_id": BAOSTOCK_PROVIDER_CONTRACT_ID,
        "upstream": "BAOSTOCK",
        "capabilities": ["historical_daily_bars"],
        "data_domains": ["historical_daily_bars"],
        "adjustment_modes": ["RAW", "FORWARD_ADJUSTED"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "daily history usually enters after 17:30 Asia/Shanghai; row availability timestamp unknown; not real-time",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "suspended closes may be carried forward",
            "previous close may be an ex-rights reference; corporate-action event coverage is unverified",
        ],
    },
    "YAHOO_FINANCE": {
        "adapter_provider_id": YAHOO_FINANCE_PROVIDER_ID,
        "provider_contract_id": YAHOO_FINANCE_PROVIDER_CONTRACT_ID,
        "upstream": "YAHOO_FINANCE",
        "capabilities": ["daily_ohlcv"],
        "data_domains": ["daily_ohlcv"],
        "adjustment_modes": ["RAW", "AUTO_ADJUSTED"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "DELAYED_30M",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "daily rows have no per-security source-availability timestamp",
            "Yahoo dividend and split fields do not prove complete A-share corporate actions",
        ],
    },
    "HITHINK_FINANCE_API": {
        "adapter_provider_id": HITHINK_FINANCE_PROVIDER_ID,
        "provider_contract_id": HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
        "upstream": "HITHINK_FUYAO",
        "capabilities": ["historical_daily"],
        "data_domains": ["historical_daily"],
        "adjustment_modes": ["RAW", "FORWARD_ADJUSTED"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "response-level timestamps are not per-security availability times",
            "per-row raw digest, security status, and complete corporate-action coverage are unavailable",
        ],
    },
    "TUSHARE": {
        "adapter_provider_id": "TUSHARE",
        "provider_contract_id": "tushare_daily_history",
        "upstream": "TUSHARE_PRO",
        "capabilities": ["daily_ohlcv_raw"],
        "data_domains": ["daily_ohlcv"],
        "adjustment_modes": ["RAW"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "daily raw OHLCV source availability and rights are not independently qualified",
            "does not provide security status, disclosures, financials, news, minute bars, or real-time authority",
        ],
    },
    "IFIND": {
        "adapter_provider_id": "IFIND",
        "provider_contract_id": "ifind_daily_history",
        "upstream": "IFIND_QUANTAPI",
        "capabilities": ["daily_ohlc_raw", "minute_ohlc_raw", "realtime_quote_readonly"],
        "data_domains": ["daily_ohlc", "minute_ohlc", "realtime_price_observation"],
        "adjustment_modes": ["RAW"],
        "display": True,
        "research": True,
        "paper_confirmation": False,
        "delay_label": "UNKNOWN",
        "paper_eligibility": "NOT_QUALIFIED",
        "evidence_limitations": [
            "raw daily/minute OHLC and manual realtime price observations; volume and amount cannot be normalized without a verified field/unit contract",
            "realtime endpoint prices have unverified freshness and rights; provider time may be missing; no model or execution authority",
            "minute OHLC is retained as read-only price observations with original response evidence; not admitted to model input or execution",
            "does not provide verified volume or amount, security status, disclosures, financials, news, qualified minute bars, or real-time authority",
        ],
    },
}

_ADAPTER_MODULES = {
    "PINGAN_SKILL": "aq_next.data.pingan_skill_client",
    "TICKFLOW": "aq_next.data.tickflow_quotes",
    "EFINANCE": "aq_next.data.free_market_data",
    "AKSHARE": "aq_next.data.akshare_free_market_data",
    "BAOSTOCK": "aq_next.data.baostock_free_market_data",
    "YAHOO_FINANCE": "aq_next.data.yahoo_free_market_data",
    "HITHINK_FINANCE_API": "aq_next.data.hithink_free_market_data",
    "TUSHARE": "aq_next.data.tushare_history",
    "IFIND": "aq_next.data.ifind_history",
    "CUSTOM_REST": "aq_next.data.custom_http",
}


def _adapter_status(identifier):
    module = _ADAPTER_MODULES.get(identifier)
    if module is None:
        return "ADAPTER_REQUIRED"
    try:
        present = importlib.util.find_spec(module) is not None
    except (ImportError, ModuleNotFoundError, ValueError):
        present = False
    return "RESEARCH_ADAPTER_READY" if present else "RESEARCH_ADAPTER_PENDING"


def _ifind_history_metadata(config):
    """Resolve protocol identity from code, never saved presentation fields."""
    protocol = config.get("history_protocol", _IFIND_HISTORY_PROTOCOLS[0])
    if type(protocol) is not str or protocol not in _IFIND_HISTORY_PROTOCOLS:
        raise ValueError("IFIND_HISTORY_PROTOCOL_UNSUPPORTED")
    from aq_next.data.ifind_history import history_protocol_contract

    contract = history_protocol_contract(protocol)
    return {
        "history_protocol": protocol,
        "history_protocols": list(_IFIND_HISTORY_PROTOCOLS),
        "provider_contract_id": contract["provider_contract_id"],
        "upstream": contract["upstream"],
    }


def _defaults(record):
    value = dict(record)
    local = value["provider_id"] == "LOCAL_REPLAY"
    value.setdefault("connection_mode", "file" if local else "http")
    value.setdefault("connection_modes", [value["connection_mode"]])
    value.setdefault("auth_mode", "none" if local else "api_key_header")
    value.setdefault("auth_modes", [value["auth_mode"]])
    value.setdefault("auth_header", "X-api-key")
    value.setdefault("timeout", 20)
    value.setdefault("docs_url", "")
    value.setdefault("adapter_status", "LOCAL_REPLAY" if local else "RESEARCH_ONLY")
    value.setdefault("file_path", "")
    value["research_policy_mode"] = STRICT
    if value.get("provider_id") == "IFIND":
        value.setdefault("history_protocol", _IFIND_HISTORY_PROTOCOLS[0])
        value["history_protocols"] = list(_IFIND_HISTORY_PROTOCOLS)
    if value.get("provider_id") == "CUSTOM_REST":
        value.setdefault("method", "GET")
        value.setdefault("path", "/")
        value.setdefault("records_path", "data.items")
        value.setdefault("field_mapping", {})
        value.setdefault("timestamp_unit", "ISO8601")
        value.setdefault("timezone", "UTC")
        value.setdefault("price_unit", "UNSPECIFIED")
        value.setdefault("volume_unit", "UNSPECIFIED")
        value.setdefault("max_response_bytes", 262144)
        value.setdefault("max_records", 500)
    return value


def _source_revision(config, binding, *, storage_error=False):
    """Public identity of the saved binding, never a credential fingerprint."""
    if storage_error:
        return {"source_revision": None, "source_revision_status": "STORAGE_INVALID"}
    revision = binding.get("config", {}).get("source_revision")
    fields = _FIELDS[config["auth_mode"]]
    stored = binding.get("credentials", {})
    # Environment fallback can change outside this store or process. Do not
    # inspect/hash its value or claim a persisted revision tracks that change.
    external = bool(config["provider_id"] != "PINGAN_SKILL"
                    and fields and not stored.get(fields[0]) and config.get("auth_env"))
    status = ("EXTERNAL_ENV_UNTRACKED" if external else
              "TRACKED" if revision is not None else
              "LEGACY_UNTRACKED" if binding else "UNSAVED")
    return {"source_revision": revision if status == "TRACKED" else None, "source_revision_status": status}


def _is_loopback_host(hostname):
    if not isinstance(hostname, str) or not hostname:
        return False
    if hostname.lower() == "localhost":
        return True
    try:
        return ip_address(hostname).is_loopback
    except ValueError:
        return False


def _path_expression(value, *, allow_empty=False):
    if not isinstance(value, str) or len(value) > 512 or any(ord(c) < 0x20 for c in value):
        return False
    if not value:
        return allow_empty
    return all(part for part in value.split("."))


def _validate_config(config, baseline):
    config["research_policy_mode"] = validate_research_policy_mode(config.get("research_policy_mode", STRICT))
    if config.get("provider_id") == "IFIND":
        config.update(_ifind_history_metadata(config))
    elif "history_protocol" in config or "history_protocols" in config:
        raise ValueError("DATA_SOURCE_REQUEST_INVALID")
    if config.get("provider_id") == "CNINFO":
        if type(config.get("disclosure_enabled", False)) is not bool:
            raise ValueError("DISCLOSURE_CONFIGURATION_INVALID")
        registration_id = config.get("disclosure_registration_id", "")
        if (type(registration_id) is not str or
                (registration_id and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}", registration_id) is None)):
            raise ValueError("DISCLOSURE_REGISTRATION_ID_INVALID")
        if config.get("base_url") != baseline["base_url"] or config.get("auth_env"):
            raise ValueError("CNINFO_REGISTRATION_BINDING_REQUIRED")
    if config.get("provider_id") == "PINGAN_SKILL":
        fixed_fields = ("base_url", "auth_env", "connection_mode", "auth_mode", "auth_header")
        if any(config.get(field) != baseline[field] for field in fixed_fields):
            raise ValueError("PINGAN_SKILL_BINDING_FIXED")
    if config.get("provider_id") == "TICKFLOW":
        fixed_fields = ("base_url", "auth_env", "connection_mode", "auth_mode", "auth_header", "timeout")
        if any(config.get(field) != baseline.get(field) for field in fixed_fields):
            raise ValueError("TICKFLOW_BINDING_FIXED")
    if config["connection_mode"] not in baseline["connection_modes"] or config["auth_mode"] not in baseline["auth_modes"]:
        raise ValueError("DATA_SOURCE_MODE_INVALID")
    if type(config["timeout"]) not in (int, float) or not 1 <= config["timeout"] <= 60:
        raise ValueError("DATA_SOURCE_TIMEOUT_INVALID")
    if not isinstance(config["base_url"], str) or len(config["base_url"]) > 2048:
        raise ValueError("DATA_SOURCE_URL_INVALID")
    config["base_url"] = config["base_url"].strip().rstrip("/")
    parsed = urlparse(config["base_url"])
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("DATA_SOURCE_URL_INVALID")
    if config["connection_mode"] == "http":
        try:
            parsed.port
        except ValueError as exc:
            raise ValueError("DATA_SOURCE_URL_INVALID") from exc
        valid_https = parsed.scheme == "https" and bool(parsed.hostname)
        valid_loopback_http = (
            config.get("provider_id") == "CUSTOM_REST"
            and parsed.scheme == "http"
            and _is_loopback_host(parsed.hostname)
        )
        if not (valid_https or valid_loopback_http):
            raise ValueError("DATA_SOURCE_HTTPS_REQUIRED")
    elif parsed.scheme != "local":
        raise ValueError("DATA_SOURCE_LOCAL_URL_REQUIRED")
    config["auth_env"] = config.get("auth_env") or ""
    if not isinstance(config["auth_env"], str) or (config["auth_env"] and not _ENV.fullmatch(config["auth_env"])):
        raise ValueError("DATA_SOURCE_ENV_INVALID")
    if not isinstance(config["auth_header"], str) or not _HEADER.fullmatch(config["auth_header"]) or config["auth_header"].lower() in {"host", "cookie", "content-length", "transfer-encoding"}:
        raise ValueError("DATA_SOURCE_HEADER_INVALID")
    if (config.get("provider_id") == "CUSTOM_REST"
            and config["auth_header"].lower() in {"authorization", "proxy-authorization"}):
        raise ValueError("DATA_SOURCE_HEADER_INVALID")
    if not isinstance(config["file_path"], str) or len(config["file_path"]) > 4096:
        raise ValueError("DATA_SOURCE_PATH_INVALID")
    if config.get("provider_id") == "CUSTOM_REST":
        if config.get("method") not in {"GET", "POST"}:
            raise ValueError("CUSTOM_HTTP_METHOD_INVALID")
        path = config.get("path")
        if (not isinstance(path, str) or not path.startswith("/") or len(path) > 1024
                or any(ord(char) < 0x20 for char in path) or "?" in path or "#" in path
                or "\\" in path or any(part in {".", ".."} for part in path.split("/"))):
            raise ValueError("CUSTOM_HTTP_PATH_INVALID")
        if not _path_expression(config.get("records_path")):
            raise ValueError("CUSTOM_HTTP_RECORDS_PATH_INVALID")
        mapping = config.get("field_mapping")
        if type(mapping) is not dict or len(mapping) > 32:
            raise ValueError("CUSTOM_HTTP_FIELD_MAPPING_INVALID")
        for target, source in mapping.items():
            if (not isinstance(target, str) or not _FIELD_TARGET.fullmatch(target)
                    or not _path_expression(source)):
                raise ValueError("CUSTOM_HTTP_FIELD_MAPPING_INVALID")
        if config.get("timestamp_unit") not in {"ISO8601", "EPOCH_SECONDS", "EPOCH_MILLISECONDS"}:
            raise ValueError("CUSTOM_HTTP_TIMESTAMP_UNIT_INVALID")
        if not isinstance(config.get("timezone"), str) or len(config["timezone"]) > 64:
            raise ValueError("CUSTOM_HTTP_TIMEZONE_INVALID")
        try:
            ZoneInfo(config["timezone"])
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("CUSTOM_HTTP_TIMEZONE_INVALID") from exc
        if config.get("price_unit") not in {"CNY_PER_SHARE", "USD_PER_SHARE", "OTHER_PER_SHARE", "UNSPECIFIED"}:
            raise ValueError("CUSTOM_HTTP_PRICE_UNIT_INVALID")
        if config.get("volume_unit") not in {"SHARES", "LOTS", "CONTRACTS", "UNSPECIFIED"}:
            raise ValueError("CUSTOM_HTTP_VOLUME_UNIT_INVALID")
        for field, low, high in (("max_response_bytes", 1024, 2_097_152), ("max_records", 1, 5000)):
            value = config.get(field)
            if type(value) is not int or not low <= value <= high:
                raise ValueError("CUSTOM_HTTP_BOUND_INVALID")


DEFAULT_MINUTE_SOURCE_ORDER = ("AKSHARE", "EFINANCE", "TENCENT_MINUTE")
SUPPORTED_MINUTE_SOURCES = frozenset(DEFAULT_MINUTE_SOURCE_ORDER)


def normalize_minute_source_order(raw: object) -> list[str]:
    if not isinstance(raw, (list, tuple)) or not raw:
        raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
    order: list[str] = []
    for item in raw:
        if type(item) is not str:
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        key = item.strip().upper()
        if key not in SUPPORTED_MINUTE_SOURCES:
            raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
        if key not in order:
            order.append(key)
    if not order:
        raise ValueError("MINUTE_SOURCE_ORDER_INVALID")
    return order


class DataSourceSettings:
    def __init__(self, root, *, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise SecretStorageError("PROFILE_LEASE_REQUIRED")
        self._profile_lease = profile_lease
        self.root = Path(root)
        self._profile_store_target = bind_profile_store_target(
            profile_lease, self.root / "data-sources.dpapi",
        )
        self.secret_store = ProtectedSecretStore(
            self.root, "data-sources.dpapi", profile_lease=profile_lease,
        )

    def _read_envelope(self):
        if not self.secret_store.path.exists():
            return {}, list(DEFAULT_MINUTE_SOURCE_ORDER), False
        try:
            value = json.loads(self.secret_store.read())
            keys = set(value) if type(value) is dict else set()
            if (not {"schema", "connections"} <= keys
                    or keys - {"schema", "connections", "minute_source_order"}
                    or value["schema"] != "AQN-DATA-CONNECTIONS/1"
                    or type(value["connections"]) is not dict):
                raise ValueError()
            raw_minute_order = value.get("minute_source_order")
            minute_order = (
                list(DEFAULT_MINUTE_SOURCE_ORDER)
                if raw_minute_order is None
                else normalize_minute_source_order(raw_minute_order)
            )
            catalog = self._catalog()
            normalized = {}
            for identifier, binding in value["connections"].items():
                if identifier not in catalog or type(binding) is not dict or set(binding) != {"config", "credentials"}:
                    raise ValueError()
                config, credentials = binding["config"], binding["credentials"]
                if type(config) is not dict or type(credentials) is not dict:
                    raise ValueError()
                if "source_revision" in config and (type(config["source_revision"]) is not str
                        or re.fullmatch(r"dsr_[0-9a-f]{32}", config["source_revision"]) is None):
                    raise ValueError()
                fallback_sources = _history_fallback_sources(
                    identifier, config.get("history_fallback_sources", []),
                )
                effective = {**catalog[identifier], **config}
                if effective["provider_id"] != identifier:
                    raise ValueError()
                _validate_config(effective, catalog[identifier])
                fields = _FIELDS[effective["auth_mode"]]
                if set(credentials) - set(fields) or any(type(item) is not str or len(item) > 4096 or "\r" in item or "\n" in item for item in credentials.values()):
                    raise ValueError()
                # Older UI builds stored an "enabled" flag that never selected
                # a runtime provider. Accept it for profile compatibility, but
                # remove it from the public settings contract.
                clean_config = dict(config)
                clean_config.pop("enabled", None)
                clean_config.pop("research_policy", None)
                if "history_fallback_sources" in clean_config:
                    clean_config["history_fallback_sources"] = list(fallback_sources)
                normalized[identifier] = {"config": clean_config, "credentials": credentials}
            return normalized, minute_order, ("minute_source_order" in value)
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise SecretStorageError("DATA_SOURCE_STORAGE_INVALID") from exc

    def _read(self):
        return self._read_envelope()[0]

    def _write_envelope(self, saved, *, minute_order=None, preserve_existing_order: bool = True):
        envelope = {"schema": "AQN-DATA-CONNECTIONS/1", "connections": saved}
        if minute_order is not None:
            envelope["minute_source_order"] = normalize_minute_source_order(minute_order)
        elif preserve_existing_order and self.secret_store.path.exists():
            try:
                _, existing_order, had_explicit = self._read_envelope()
                if had_explicit:
                    envelope["minute_source_order"] = existing_order
            except SecretStorageError:
                pass
        self.secret_store.save(json.dumps(envelope, ensure_ascii=False))

    @profile_store_operation
    def minute_source_order(self) -> list[str]:
        with _LOCK:
            return list(self._read_envelope()[1])

    @profile_store_commit
    def save_minute_source_order(self, order) -> list[str]:
        normalized = normalize_minute_source_order(order)
        with _LOCK:
            saved = self._read()
            self._write_envelope(saved, minute_order=normalized, preserve_existing_order=False)
            return list(normalized)

    @profile_store_operation
    def public_status(self) -> dict:
        with _LOCK:
            saved, minute_order, _ = self._read_envelope()
            pingan = saved.get("PINGAN_SKILL") or {}
            p_cfg = pingan.get("config") or {}
            p_creds = pingan.get("credentials") or {}
            rev = p_cfg.get("source_revision")
            pingan_verified = bool(
                rev and p_cfg.get("pingan_verified_revision") == rev and str(p_creds.get("api_key") or "").strip()
            )
            return {
                "daily_priority": (
                    ["PINGAN_SKILL", "AKSHARE", "EFINANCE"] if pingan_verified else ["AKSHARE", "EFINANCE"]
                ),
                "minute_source_order": list(minute_order),
                "realtime_overlay": "PINGAN_SKILL" if pingan_verified else None,
                "pingan_verified": pingan_verified,
                "pingan_minute_supported": False,
                "supported_minute_sources": list(DEFAULT_MINUTE_SOURCE_ORDER),
            }

    def _catalog(self):
        path = self.root / "providers.json"
        sources = (
            ProviderRegistry(path, profile_lease=self._profile_lease).list()
            if path.exists() else BUILTIN_PROVIDERS
        )
        records = {}
        for provider in sources:
            record = _defaults(asdict(provider))
            # ProviderRegistry.enabled belongs to its legacy API; this settings
            # store cannot enable a source in Paper and must not imply that it can.
            record.pop("enabled", None)
            records[provider.provider_id] = record
        for preset in PRESETS:
            if preset["provider_id"] in {"CUSTOM_REST", "CNINFO", "TICKFLOW", "PINGAN_SKILL"}:
                # Versioned adapter presets take precedence over legacy
                # registry entries with the same ID.
                records[preset["provider_id"]] = _defaults(preset)
            else:
                records.setdefault(preset["provider_id"], _defaults(preset))
        records["CNINFO"].update(
            capabilities=["issuer_disclosures"], data_domains=["NEWS_ANNOUNCEMENT"],
            disclosure_enabled=False, disclosure_registration_id="",
            paper_data_eligible=False,
        )
        for identifier, metadata in _SOURCE_DISPLAY_METADATA.items():
            if identifier not in records:
                continue
            record = dict(records[identifier])
            record.update(metadata)
            record["capabilities"] = list(metadata["capabilities"])
            record["data_domains"] = list(metadata["data_domains"])
            record["paper_data_eligible"] = False
            record["adapter_status"] = _adapter_status(identifier)
            if identifier == "IFIND":
                record.update(_ifind_history_metadata(record))
            records[identifier] = record
        return records

    @staticmethod
    def _credentials(config, supplied):
        result = {key: value for key, value in supplied.items() if key in _FIELDS[config["auth_mode"]] and value}
        fields = _FIELDS[config["auth_mode"]]
        if (config["provider_id"] != "PINGAN_SKILL" and fields
                and not result.get(fields[0]) and config.get("auth_env")):
            value = os.environ.get(config["auth_env"], "")
            if value:
                result[fields[0]] = value
        return result

    @profile_store_operation
    def list(self):
        with _LOCK:
            error = None
            try:
                saved = self._read()
            except (SecretStorageError, OSError):
                saved = {}
                error = "DATA_SOURCE_STORAGE_INVALID"
            result = []
            for identifier, baseline in self._catalog().items():
                binding = saved.get(identifier, {})
                config = {**baseline, **binding.get("config", {})}
                # Profile data stores connection settings only. Public source
                # capability and authority always come from the current
                # versioned catalog, never from stale saved presentation data.
                metadata = _SOURCE_DISPLAY_METADATA.get(identifier)
                if metadata is not None:
                    config.update(metadata)
                    config["capabilities"] = list(metadata["capabilities"])
                    config["data_domains"] = list(metadata["data_domains"])
                    config["paper_data_eligible"] = False
                    config["adapter_status"] = _adapter_status(identifier)
                if identifier == "IFIND":
                    config.update(_ifind_history_metadata(config))
                credentials = {} if error else self._credentials(config, binding.get("credentials", {}))
                config.update(_source_revision(config, binding, storage_error=bool(error)))
                if identifier == "PINGAN_SKILL":
                    verified_revision = config.pop("pingan_verified_revision", None)
                    verified_at = config.pop("pingan_verified_at", None)
                    verified_sample = config.pop("pingan_verified_sample", None)
                    config.pop("pingan_daily_quota", None)
                    is_verified = (
                        not error
                        and bool(credentials.get("api_key"))
                        and config.get("source_revision_status") == "TRACKED"
                        and isinstance(verified_revision, str)
                        and verified_revision == config.get("source_revision")
                    )
                    config["verified"] = is_verified
                    config["verified_at"] = verified_at if is_verified and isinstance(verified_at, str) else None
                    config["verified_sample"] = (
                        dict(verified_sample)
                        if is_verified and isinstance(verified_sample, dict)
                        else None
                    )
                config["research_policy"] = research_policy_metadata(config.get("research_policy_mode", STRICT))
                config.update(credential_fields=list(_FIELDS[config["auth_mode"]]),
                              credential_configured={key: bool(credentials.get(key)) for key in _FIELDS[config["auth_mode"]]},
                              configuration_error=error)
                if identifier in HISTORY_FALLBACKS:
                    config["history_fallback_sources"] = list(
                        _history_fallback_sources(
                            identifier, config.get("history_fallback_sources", []),
                        ),
                    )
                # Mode-choice metadata is only needed by backend validation;
                # this catalog currently offers one connection mode per source.
                config.pop("connection_modes", None)
                result.append(config)
            return result

    @profile_store_commit
    def save(self, payload):
        if type(payload) is dict and 'if_unsaved' in payload:
            if (payload.get('if_unsaved') is not True or payload.get('provider_id') != 'AKSHARE'
                    or payload.get('research_policy_mode') != PERSONAL_LOCAL_RESEARCH
                    or set(payload) - {'provider_id', 'research_policy_mode', 'command_key', 'if_unsaved'}):
                raise ValueError("DATA_SOURCE_REQUEST_INVALID")
            with _LOCK:
                if self.research_policy_binding('AKSHARE')['configured']:
                    return next(row for row in self.list() if row['provider_id'] == 'AKSHARE')
                return self._save({key: value for key, value in payload.items() if key != 'if_unsaved'})
        return self._save(payload)

    @profile_store_commit
    def _commit_personal_tencent_revision(self, expected, target_revision):
        """Publish a prepared Tencent selection once, using the saved revision as CAS."""
        if type(target_revision) is not str or re.fullmatch(r"dsr_[0-9a-f]{32}", target_revision) is None:
            raise ValueError("DATA_SOURCE_REVISION_INVALID")
        with _LOCK:
            current = self.research_policy_binding("AKSHARE")
            if (current["source_revision"] == target_revision
                    and current["research_policy_mode"] == PERSONAL_LOCAL_RESEARCH):
                return current
            if current != expected:
                raise ValueError("DAILY_SOURCE_TRANSITION_TARGET_REVISION_CHANGED")
            self._save({"provider_id": "AKSHARE", "research_policy_mode": PERSONAL_LOCAL_RESEARCH},
                       source_revision=target_revision)
            return self.research_policy_binding("AKSHARE")

    def _save(self, payload, *, source_revision=None):
        custom_fields = {
            "method", "path", "records_path", "field_mapping", "timestamp_unit",
            "timezone", "price_unit", "volume_unit", "max_response_bytes", "max_records",
        }
        disclosure_fields = {"disclosure_enabled", "disclosure_registration_id"}
        allowed = {"command_key", "provider_id", "base_url", "auth_env", "connection_mode", "auth_mode", "auth_header", "timeout", "credentials", "clear_credentials", "file_path", "history_fallback_sources", "history_protocol", "research_policy_mode", *custom_fields, *disclosure_fields}
        if type(payload) is not dict or set(payload) - allowed:
            raise ValueError("DATA_SOURCE_REQUEST_INVALID")
        with _LOCK:
            identifier = payload.get("provider_id")
            catalog = self._catalog()
            if not isinstance(identifier, str) or identifier not in catalog:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            if identifier != "CUSTOM_REST" and set(payload) & custom_fields:
                raise ValueError("DATA_SOURCE_REQUEST_INVALID")
            if identifier != "CNINFO" and set(payload) & disclosure_fields:
                raise ValueError("DATA_SOURCE_REQUEST_INVALID")
            if identifier != "IFIND" and "history_protocol" in payload:
                raise ValueError("DATA_SOURCE_REQUEST_INVALID")
            saved = self._read()
            prior = saved.get(identifier, {"config": catalog[identifier], "credentials": {}})
            config = {**catalog[identifier], **prior["config"]}
            for field in disclosure_fields:
                if field in payload:
                    config[field] = payload[field]
            if "history_fallback_sources" in payload:
                config["history_fallback_sources"] = list(
                    _history_fallback_sources(
                        identifier, payload["history_fallback_sources"],
                    ),
                )
            for field in ("base_url", "auth_env", "connection_mode", "auth_mode", "auth_header", "timeout", "file_path", "research_policy_mode"):
                if field in payload:
                    config[field] = payload[field]
            if identifier == "IFIND" and "history_protocol" in payload:
                config["history_protocol"] = payload["history_protocol"]
            if identifier == "CUSTOM_REST":
                for field in custom_fields:
                    if field in payload:
                        config[field] = payload[field]
                # CustomHTTP credentials are always explicitly supplied to the
                # profile-bound protected store; environment fallback is not
                # part of this product-facing adapter.
                config["auth_env"] = ""
            forbidden_headers = {"host", "cookie", "content-length", "transfer-encoding", "authorization", "proxy-authorization"}
            if identifier == "CUSTOM_REST" and config["auth_header"].lower() in forbidden_headers:
                raise ValueError("DATA_SOURCE_HEADER_INVALID")
            _validate_config(config, catalog[identifier])
            supplied = payload.get("credentials", {})
            if type(supplied) is not dict or set(supplied) - set(_FIELDS[config["auth_mode"]]) or any(type(v) is not str or len(v) > 4096 or "\r" in v or "\n" in v for v in supplied.values()):
                raise ValueError("DATA_SOURCE_CREDENTIAL_INVALID")
            if identifier == "PINGAN_SKILL":
                clear = payload.get("clear_credentials", False)
                if type(clear) is not bool or (clear and any(supplied.values())):
                    raise ValueError("DATA_SOURCE_CREDENTIAL_INVALID")
                supplied = {field: value.strip() for field, value in supplied.items()}
            binding_fields = ("base_url", "auth_mode", "auth_header", "connection_mode", "auth_env")
            changed = any(config.get(f) != prior["config"].get(f) for f in binding_fields)
            credentials = {} if changed or payload.get("clear_credentials") is True else dict(prior["credentials"])
            credentials.update({k: v for k, v in supplied.items() if v})
            # An environment reference is an explicit credential destination.
            # Retargeting a saved profile must rebind the reference explicitly.
            if changed and any(config.get(f) != prior["config"].get(f) for f in ("base_url", "auth_mode", "auth_header", "connection_mode")) and "auth_env" not in payload:
                config["auth_env"] = ""
            # Rotate on every successful save, including credential replacement
            # with unchanged public booleans. Persist atomically with its binding.
            config["source_revision"] = source_revision or "dsr_" + uuid4().hex
            config.pop("source_revision_status", None)
            if identifier == "PINGAN_SKILL":
                config.pop("pingan_verified_revision", None)
                config.pop("pingan_verified_at", None)
                config.pop("pingan_verified_sample", None)
            saved[identifier] = {"config": config, "credentials": credentials}
            self._write_envelope(saved)
            return next(item for item in self.list() if item["provider_id"] == identifier)

    @profile_store_operation
    def research_policy_binding(self, identifier):
        """Public saved choice and original revision, without credentials or grants."""
        with _LOCK:
            baseline = self._catalog().get(identifier)
            if baseline is None:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            binding = self._read().get(identifier, {})
            config = {**baseline, **binding.get("config", {})}
            mode = validate_research_policy_mode(config.get("research_policy_mode", STRICT))
            return {
                "provider_id": identifier,
                "configured": bool(binding),
                "research_policy_mode": mode,
                **_source_revision(config, binding),
                "research_policy": research_policy_metadata(mode),
            }

    @profile_store_operation
    def revision(self, identifier):
        """Short profile-bound public revision read, including legacy/env gaps."""
        with _LOCK:
            baseline = self._catalog().get(identifier)
            if baseline is None:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            try:
                binding = self._read().get(identifier, {})
            except (SecretStorageError, OSError):
                return _source_revision(baseline, {}, storage_error=True)
            config = {**baseline, **binding.get("config", {})}
            return _source_revision(config, binding)

    @profile_store_operation
    def disclosure_binding(self):
        """Return only a saved server registration selection, never rights."""
        with _LOCK:
            baseline = self._catalog()["CNINFO"]
            saved = self._read().get("CNINFO", {})
            config = {**baseline, **saved.get("config", {})}
            _validate_config(config, baseline)
            return {
                "provider_id": "CNINFO",
                "enabled": config["disclosure_enabled"],
                "registration_id": config["disclosure_registration_id"],
                "rights_verified": False,
            }

    @profile_store_operation
    def custom_http_binding(self):
        """Return the internal CUSTOM_REST binding to its profile-bound service.

        This deliberately reads only values persisted in the existing DPAPI
        envelope. The public list/status DTO remains credential-free.
        """
        with _LOCK:
            catalog = self._catalog()
            baseline = catalog.get("CUSTOM_REST")
            if baseline is None:
                raise ValueError("CUSTOM_HTTP_CONFIGURATION_UNAVAILABLE")
            saved = self._read()
            binding = saved.get("CUSTOM_REST")
            if binding is None:
                return {"configured": False, "config": dict(baseline), "credentials": {}}
            config = {**baseline, **binding["config"]}
            _validate_config(config, baseline)
            return {
                "configured": True,
                "config": config,
                "credentials": dict(binding["credentials"]),
            }

    @profile_store_operation
    def pingan_skill_api_key(self) -> str:
        """Read the profile-saved Key for the dedicated PingAn client."""
        with _LOCK:
            saved = self._read().get("PINGAN_SKILL", {})
            return saved.get("credentials", {}).get("api_key", "").strip()

    @profile_store_operation
    def pingan_skill_verified_api_key(self) -> str:
        """Read the saved PingAn Key only when the current revision passed live probe verification."""
        with _LOCK:
            saved = self._read().get("PINGAN_SKILL", {})
            config = saved.get("config", {})
            revision = config.get("source_revision")
            if not revision or config.get("pingan_verified_revision") != revision:
                return ""
            return saved.get("credentials", {}).get("api_key", "").strip()

    @profile_store_operation
    def _load_pingan_probe_target(self):
        with _LOCK:
            baseline = self._catalog().get("PINGAN_SKILL")
            if baseline is None:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            config = next((item for item in self.list() if item["provider_id"] == "PINGAN_SKILL"), None)
            if config is None:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            _validate_config(config, baseline)
            saved = self._read().get("PINGAN_SKILL", {})
            credentials = self._credentials(config, saved.get("credentials", {}))
            return (
                credentials.get("api_key", "").strip(),
                config["timeout"],
                config.get("source_revision"),
            )

    @profile_store_commit
    def _record_pingan_verification(self, expected_revision, *, verified: bool, sample=None) -> bool:
        if not isinstance(expected_revision, str) or not expected_revision:
            return False
        with _LOCK:
            saved = self._read()
            binding = saved.get("PINGAN_SKILL")
            if not isinstance(binding, dict):
                return False
            config = dict(binding.get("config") or {})
            if config.get("source_revision") != expected_revision:
                return False
            has_key = bool((binding.get("credentials") or {}).get("api_key", "").strip())
            if verified and has_key:
                now_shanghai = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
                config["pingan_verified_revision"] = expected_revision
                config["pingan_verified_at"] = now_shanghai
                if isinstance(sample, dict):
                    config["pingan_verified_sample"] = {
                        "symbol": str(sample.get("symbol") or "600519.SH"),
                        "name": str(sample.get("name") or "")[:80],
                        "price": sample.get("price"),
                    }
            else:
                config.pop("pingan_verified_revision", None)
                config.pop("pingan_verified_at", None)
                config.pop("pingan_verified_sample", None)
            saved["PINGAN_SKILL"] = {"config": config, "credentials": dict(binding.get("credentials") or {})}
            self._write_envelope(saved)
            return bool(verified and has_key)

    @profile_store_operation
    def protected_history_binding(self, identifier):
        """Return an internal configured-history binding from this profile.

        This method is for the owner adapter factory only. Public source DTOs
        continue to omit credentials, and callers must not return or log this
        value. The read operation ends before any provider I/O begins.
        """
        # The manual free-daily entry may read the original credential-free
        # EF HTTP / AK and BaoStock SDK bindings. This does not add them to the protected
        # Runner/cache provider enum.
        if identifier not in {"TUSHARE", "IFIND", "HITHINK_FINANCE_API", "EFINANCE", "AKSHARE", "BAOSTOCK"}:
            raise ValueError("CONFIGURED_HISTORY_PROVIDER_INVALID")
        with _LOCK:
            catalog = self._catalog()
            baseline = catalog.get(identifier)
            if baseline is None:
                raise ValueError("CONFIGURED_HISTORY_PROVIDER_UNAVAILABLE")
            saved = self._read()
            binding = saved.get(identifier, {})
            config = {**baseline, **binding.get("config", {})}
            try:
                _validate_config(config, baseline)
            except Exception as exc:
                raise ValueError("CONFIGURED_HISTORY_CONFIGURATION_INVALID") from exc
            config.update(_source_revision(config, binding))
            credentials = self._credentials(
                config, binding.get("credentials", {}),
            )
            return {
                "configured": bool(binding) or any(credentials.values()),
                "config": dict(config),
                "credentials": dict(credentials),
            }

    @profile_store_operation
    def history_fallback_binding(self, primary_provider_id):
        """Return an explicit, credential-free daily-history fallback plan.

        The order is saved on the primary provider's existing profile binding.
        Configured credential sources are reported ready only when their
        required secret is present; the secret itself never leaves the
        protected binding method.
        """
        if primary_provider_id not in HISTORY_FALLBACKS:
            raise ValueError("DATA_SOURCE_HISTORY_FALLBACK_INVALID")
        with _LOCK:
            saved = self._read()
            primary = saved.get(primary_provider_id, {})
            configured = _history_fallback_sources(
                primary_provider_id,
                primary.get("config", {}).get("history_fallback_sources", []),
            )
            ready = []
            blocked = []
            for provider_id in configured:
                if provider_id == "TUSHARE":
                    try:
                        binding = self.protected_history_binding(provider_id)
                    except Exception:
                        blocked.append({
                            "provider_id": provider_id,
                            "code": "TUSHARE_CONFIGURATION_UNAVAILABLE",
                        })
                        continue
                    credentials = binding.get("credentials", {})
                    if type(credentials.get("token")) is not str or not credentials["token"].strip():
                        blocked.append({
                            "provider_id": provider_id,
                            "code": "TUSHARE_CREDENTIALS_MISSING",
                        })
                        continue
                ready.append(provider_id)
            return {
                "primary_provider_id": primary_provider_id,
                "configured_sources": list(configured),
                "ready_sources": ready,
                "blocked_sources": blocked,
            }

    def test(self, identifier, *, account_id=None):
        if identifier == "PINGAN_SKILL":
            saved_key, timeout, revision = self._load_pingan_probe_target()
            started = monotonic()
            result = _probe_pingan_skill(saved_key, timeout)
            verified = False
            if revision:
                if result.get("status") == "DATA_AVAILABLE":
                    sample = (result.get("quotes") or [None])[0]
                    verified = self._record_pingan_verification(revision, verified=True, sample=sample)
                elif result.get("status") in {"AUTH_INVALID", "ACCESS_DENIED", "CREDENTIAL_REQUIRED"}:
                    self._record_pingan_verification(revision, verified=False)
            return {
                **result, "verified": verified, "latency_ms": int((monotonic() - started) * 1000),
                "authority": PINGAN_SKILL_PROVIDER.authority, "execution_evidence": False,
                "paper_data_eligible": False, "execution_authority": False,
            }
        return self._test_under_operation(identifier, account_id=account_id)

    @profile_store_operation
    def _test_under_operation(self, identifier, *, account_id=None):
        if identifier == "CNINFO":
            binding = self.disclosure_binding()
            return {
                "status": "NOT_READY", "code": "CNINFO_PRODUCTION_REGISTRATION_REQUIRED",
                "message": "保存的公告来源需由当前宿主核对 transport、来源证据及模型使用权；连通检查不授予公告覆盖。",
                "registration_id": binding["registration_id"],
                "paper_data_eligible": False,
            }
        if identifier == "TICKFLOW" and (
                not isinstance(account_id, str) or not account_id.strip()):
            return {"status": "ACCOUNT_NOT_INITIALIZED", "message": "当前账户身份未确认；没有发送请求。",
                    "quotes": [], "paper_data_eligible": False, "execution_authority": False}
        with _LOCK:
            baseline = self._catalog().get(identifier)
            if baseline is None:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            config = next((item for item in self.list() if item["provider_id"] == identifier), None)
            if config is None:
                raise ValueError("DATA_SOURCE_NOT_FOUND")
            _validate_config(config, baseline)
            saved = self._read().get(identifier, {})
            credentials = self._credentials(config, saved.get("credentials", {}))
        started = monotonic()
        if any(not credentials.get(field) for field in _FIELDS[config["auth_mode"]]):
            return dict(status="CREDENTIAL_REQUIRED", message="请保存凭据或配置对应环境变量。")
        if identifier == "TICKFLOW":
            if (config.get("source_revision_status") != "TRACKED"
                    or not config.get("source_revision")):
                return {"status": "SOURCE_REVISION_REQUIRED", "message": "来源修订身份未确认；没有发送请求。",
                        "quotes": [], "paper_data_eligible": False, "execution_authority": False}
            from aq_next.data.tickflow_quotes import query_tickflow_quotes
            try:
                result = query_tickflow_quotes(
                    api_key=credentials["api_key"],
                    account_id=account_id,
                    source_revision=config["source_revision"],
                )
            except Exception as exc:
                result = {"status": "CONNECTION_FAILED",
                          "message": f"连接检查失败（{type(exc).__name__}）。",
                          "quotes": [], "paper_data_eligible": False,
                          "execution_authority": False}
            return {**result, "source_revision": config["source_revision"],
                    "source_revision_status": config["source_revision_status"],
                    "account_id": account_id, "paper_data_eligible": False,
                    "execution_authority": False}
        if config["connection_mode"] == "file":
            path = config.get("file_path")
            ready = bool(path and Path(path).is_file())
            return dict(status="FILE_AVAILABLE" if ready else "FILE_NOT_CONFIGURED", message="文件存在；尚未验证数据字段。" if ready else "请选择本地数据文件。")
        if config["connection_mode"] == "sdk":
            module = {"AKSHARE": "akshare", "BAOSTOCK": "baostock"}.get(identifier)
            present = bool(module and importlib.util.find_spec(module))
            return dict(status="SDK_AVAILABLE" if present else "SDK_NOT_INSTALLED", message="本机 SDK 已安装；尚未验证数据权限。" if present else "本机尚未安装对应 SDK。")
        try:
            result = _probe(config, credentials, baseline)
        except Exception as exc:
            # Transport errors can embed headers, tokens and response bodies.
            result = dict(status="CONNECTION_FAILED", message=f"连接检查失败（{type(exc).__name__}）；请检查地址、认证和网络。")
        return {**result, "latency_ms": int((monotonic() - started) * 1000), "paper_data_eligible": False}


def _probe_pingan_skill(saved_key, timeout):
    if not saved_key:
        return {"status": "CREDENTIAL_REQUIRED", "message": "请先填写并保存 PINGAN_SKILL_APIKEY。"}

    from aq_next.data.pingan_skill_client import PingAnSkillClient, PingAnSkillError

    try:
        result = PingAnSkillClient(api_key=saved_key, timeout=min(timeout, 8)).query_quotes(
            ["SH600519"], bypass_cache=True,
        )
    except PingAnSkillError as exc:
        status, message = {
            "AUTH_KEY_INVALID": ("AUTH_INVALID", "API Key 无效（401）；请核对后重新保存。"),
            "AUTH_FORBIDDEN": ("ACCESS_DENIED", "API Key 无权访问此接口（403）。"),
            "RATE_LIMIT_EXCEEDED": ("RATE_LIMITED", "请求频率超限（429）；请稍后检查。"),
            "DAILY_QUOTA_EXCEEDED": ("DAILY_QUOTA_EXCEEDED", "今日配额已用完（429）。"),
            "SERVICE_UNAVAILABLE": ("SERVICE_UNAVAILABLE", "平安证券服务暂不可用。"),
            "NETWORK_UNAVAILABLE": ("NETWORK_UNAVAILABLE", "网络不可用，请检查连接。"),
            "TIMEOUT": ("NETWORK_UNAVAILABLE", "连接平安证券服务超时，请检查网络。"),
        }.get(exc.code, ("PROVIDER_ERROR", "平安证券响应无法确认，请稍后检查。"))
        return {"status": status, "message": message, "http_status": exc.status_code}
    for row in result.get("items", []):
        name = row.get("name")
        price = row.get("price")
        try:
            price = float(price) if type(price) in (int, float, str) else 0
        except (ValueError, OverflowError):
            continue
        if (row.get("code") not in ("600519.SH", "SH600519") or not isinstance(name, str)
                or not name.strip() or not isfinite(price) or price <= 0):
            continue
        name = name.replace(saved_key, "[已隐藏]").strip()[:80]
        return {"status": "DATA_AVAILABLE", "message": f"已连通，{name}，现价 {price} 元。",
                "quotes": [{"symbol": "600519.SH", "name": name, "price": price}], "row_count": 1}
    return {"status": "NO_DATA", "message": "接口有响应，但本次未收到有效行情。", "row_count": 0}


def _probe(config, credentials, baseline):
    import requests
    # Defense in depth for a caller loading historical profiles: verify=True
    # does not protect a plain-HTTP URL.
    _validate_config(dict(config), baseline)
    base = config["base_url"]
    headers = {"Accept": "application/json"}
    mode = config["auth_mode"]
    if mode == "api_key_header": headers[config["auth_header"]] = credentials["api_key"]
    if mode == "bearer": headers["Authorization"] = "Bearer " + credentials["token"]
    identifier = config["provider_id"]
    # The bounded probe consumes one small query, never a broad universe scan.
    with requests.Session() as session:
        session.trust_env = False

        def request(method, url, **kwargs):
            with session.request(method, url, headers=headers, timeout=config["timeout"], verify=True, allow_redirects=False, stream=True, **kwargs) as response:
                if response.status_code in (401, 403): return {"_status": "AUTH_FAILED"}
                if not 200 <= response.status_code < 300: return {"_status": "HTTP_ERROR", "_http": response.status_code}
                raw = bytearray()
                for chunk in response.iter_content(65536):
                    raw.extend(chunk)
                    if len(raw) > 2_000_000: raise ValueError("RESPONSE_TOO_LARGE")
                body = json.loads(raw)
                if type(body) is not dict: raise ValueError("RESPONSE_OBJECT_REQUIRED")
                if identifier in {"HITHINK_FINANCE_API", "TUSHARE", "IFIND"}:
                    field = "errorcode" if identifier == "IFIND" else "code"
                    if type(body.get(field)) is not int or body[field] != 0:
                        return {"_status": "PROVIDER_ERROR", "_message": "供应商业务校验未通过，请核对凭据、账号权限与请求参数。"}
                if identifier == "YAHOO_FINANCE" and (body.get("chart") or {}).get("error"):
                    return {"_status": "PROVIDER_ERROR"}
                return body

        if identifier == "YAHOO_FINANCE":
            body = request("GET", base + "/v8/finance/chart/600000.SS", params={"interval": "1d", "range": "5d"})
            rows = body.get("chart", {}).get("result") or []
            count = len(rows[0].get("timestamp", [])) if rows else 0
        elif identifier == "TUSHARE":
            today = date.today()
            body = request("POST", base, json={"api_name": "trade_cal", "token": credentials["token"], "params": {"exchange": "SSE", "start_date": (today - timedelta(days=1)).strftime("%Y%m%d"), "end_date": today.strftime("%Y%m%d")}, "fields": "cal_date,is_open"})
            count = len(body.get("data", {}).get("items", [])) if body.get("code") == 0 else 0
        elif identifier == "IFIND":
            if mode == "refresh_token":
                headers["refresh_token"] = credentials["refresh_token"]
                token_body = request("POST", base + "/get_access_token")
                headers.pop("refresh_token", None)
                if token_body.get("_status"):
                    return dict(status=token_body["_status"], message=token_body.get("_message", "服务拒绝认证或请求；请核对连接配置。"))
                token = token_body.get("data", {}).get("access_token")
                if not token: return dict(status="AUTH_FAILED", message="未获得可用 access_token。")
            else: token = credentials["access_token"]
            headers["access_token"] = token
            body = request("POST", base + "/real_time_quotation", json={"codes": "600000.SH", "indicators": "latest"})
            count = len(body.get("tables", [])) if body.get("errorcode") == 0 else 0
        elif identifier == "EFINANCE":
            body = request("GET", base + "/api/qt/stock/kline/get", params={"secid": "1.600000", "klt": "101", "fqt": "0", "lmt": "1", "end": "20500101", "fields1": "f1,f2,f3,f4,f5,f6", "fields2": "f51,f52,f53,f54,f55,f56,f57"})
            count = len((body.get("data") or {}).get("klines", []))
        elif identifier == "HITHINK_FINANCE_API":
            from aq_next.data.hithink_snapshot_contract import SNAPSHOT_PATH
            body = request("GET", base + SNAPSHOT_PATH, params={"thscodes": "600000.SH"})
            if body.get("_status"):
                return dict(status=body["_status"], message=body.get("_message", "服务拒绝认证或请求；请核对连接配置。"))
            data = body.get("data")
            items = data.get("item") if type(data) is dict else None
            if type(items) is not list or any(type(item) is not dict for item in items):
                return dict(status="PROVIDER_ERROR", message="供应商响应格式无效；请核对接口版本与请求参数。")
            # The precise financial contract is validated by its adapter.
            count = len(items)
        else:
            body = request("GET", base)
            count = 0
            if not body.get("_status"):
                return dict(status="HTTP_REACHABLE", message="已获得 JSON 响应；自定义数据字段尚未适配。")
        if body.get("_status"):
            return dict(status=body["_status"], message=body.get("_message", "服务拒绝认证或请求；请核对连接配置。"))
        return dict(status="DATA_AVAILABLE" if count else "NO_DATA", row_count=count,
                    message="已读到研究数据；不代表可用成交证据。" if count else "接口有响应，但本次未读到有效行情记录。")
