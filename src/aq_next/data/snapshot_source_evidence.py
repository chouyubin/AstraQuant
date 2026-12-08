"""Immutable, non-authorizing source material embedded in market snapshots.

Only the existing SnapshotStore stores these bytes. Hashes prove byte identity,
not authenticity, source publication time, licensing, or model-input permission.
Cold validation independently normalizes supported sources; other adapters keep
an explicit normalizer gap. This module performs no network or credential I/O.
"""
from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import re
from threading import local
from typing import Any, Mapping
from urllib.parse import urlsplit


SCHEMA_ID = "AQN-SNAPSHOT-SOURCE-EVIDENCE/1"
MAX_BODY_BYTES = 2 * 1024 * 1024
MAX_TOTAL_BODY_BYTES = 16 * 1024 * 1024
MAX_ROWS = 50_000
MAX_CAPTURES = 512
_SHA = re.compile(r"[0-9a-f]{64}")
_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}")
_SECRET_KEYS = frozenset({
    "authorization", "proxyauthorization", "password", "passwd", "pwd",
    "token", "accesstoken", "refreshtoken", "idtoken", "apikey", "secret",
    "clientsecret", "credential", "credentials", "cookie", "setcookie",
})
_EF_FIELDS = ("日期", "开盘", "收盘", "最高", "最低", "成交量", "成交额", "振幅", "涨跌幅", "涨跌额", "换手率")
_EF_META = {
    "open": ("开盘", "CNY_PER_SHARE", "IDENTITY"),
    "high": ("最高", "CNY_PER_SHARE", "IDENTITY"),
    "low": ("最低", "CNY_PER_SHARE", "IDENTITY"),
    "close": ("收盘", "CNY_PER_SHARE", "IDENTITY"),
    "volume": ("成交量", "SHARE", "LOT_100_TO_SHARE"),
    "amount_cny": ("成交额", "CNY", "IDENTITY"),
    "turnover_rate_pct": ("换手率", "PERCENT", "IDENTITY"),
}
_AK_PROVIDER = "akshare-tencent-sina@1.18.95"
_AK_EM_CONTRACT = "akshare-stock-zh-a-hist-eastmoney-daily@1.18.95"
_AK_TX_CONTRACT = "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95"
_AK_TX_WRAPPER = re.compile(
    rb"[ \t\r\n]*(?:kline|kline_day(?:qfq)?[0-9]{4})[ \t]*=[ \t]*(\{.*\})[ \t\r\n]*;?[ \t\r\n]*",
    re.DOTALL,
)
_AK_COLD_PROJECTION = local()
_AK_PROJECTION_SCALARS = (str, int, float, Decimal, bool, type(None))


class SnapshotSourceEvidenceError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class SourceResponseCapture:
    provider_id: str
    provider_contract_id: str
    upstream: str
    instrument_id: str
    price_basis: str
    body: bytes
    acquired_at_start: str
    acquired_at_end: str
    clock_basis: str


def _canonical(value: Any) -> str:
    # Preserve JSON number types while retaining the precision of cold-read
    # Decimal values. Converting Decimal to str would make a source number
    # indistinguishable from a forged quoted string in the saved row excerpt.
    if value is None or type(value) in (str, bool, int):
        return json.dumps(value, ensure_ascii=False, allow_nan=False)
    if type(value) is float or isinstance(value, Decimal):
        number = Decimal(str(value))
        if not number.is_finite():
            return _unsupported()
        return str(number)
    if isinstance(value, Mapping):
        if any(type(key) is not str for key in value):
            return _unsupported()
        return "{" + ",".join(_canonical(key) + ":" + _canonical(value[key]) for key in sorted(value)) + "}"
    if type(value) in (list, tuple):
        return "[" + ",".join(_canonical(item) for item in value) + "]"
    return _unsupported()


def _unsupported():
    raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_VALUE_INVALID")


def _hash(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _time(value: Any) -> datetime:
    if type(value) is not str or len(value) > 64:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError
        return parsed
    except ValueError as exc:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_TIME_INVALID") from exc


def _safe_shape(value: Any) -> None:
    pending, count = [(value, 0)], 0
    while pending:
        node, depth = pending.pop()
        count += 1
        if count > 200_000 or depth > 32:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_JSON_LIMIT")
        if isinstance(node, dict):
            for key, child in node.items():
                if type(key) is not str or len(key) > 512:
                    raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_JSON_INVALID")
                if re.sub(r"[^a-z0-9]", "", key.lower()) in _SECRET_KEYS:
                    raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SENSITIVE_FIELDS")
                pending.append((child, depth + 1))
        elif isinstance(node, list):
            pending.extend((child, depth + 1) for child in node)
        elif isinstance(node, str):
            if len(node) > 65_536:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_JSON_LIMIT")
        elif node is None or type(node) in (int, bool):
            pass
        elif isinstance(node, (Decimal, float)):
            if not Decimal(str(node)).is_finite():
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_JSON_INVALID")
        else:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_JSON_INVALID")


def _json(raw: bytes | str) -> Any:
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_DUPLICATE_JSON_KEY")
            result[key] = value
        return result
    try:
        result = json.loads(raw, object_pairs_hook=pairs, parse_float=Decimal,
                            parse_constant=lambda _value: _unsupported())
        _safe_shape(result)
        return result
    except SnapshotSourceEvidenceError:
        raise
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_JSON_INVALID") from exc


def _text(value: Any, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if type(value) is not str or not value.strip() or len(value) > 512:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_IDENTITY_INVALID")
    if "://" in value:
        try:
            url = urlsplit(value)
            if url.scheme != "https" or not url.hostname or url.username or url.password or url.query or url.fragment:
                raise ValueError
        except ValueError as exc:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_LOCATOR_UNSAFE") from exc
    return value


def _decode_capture_body(capture: SourceResponseCapture) -> Any:
    """Decode only this capture's contract; wrappers never apply to EF/F10."""
    if (
        capture.provider_id != _AK_PROVIDER
        or capture.provider_contract_id not in {_AK_EM_CONTRACT, _AK_TX_CONTRACT}
    ):
        return _json(capture.body)
    from aq_next.data.custom_http import CustomHttpDataService, CustomHttpError

    raw = capture.body
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_BODY_BYTES:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_INVALID")
    if capture.provider_contract_id == _AK_TX_CONTRACT:
        match = _AK_TX_WRAPPER.fullmatch(raw)
        if match is None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        raw = match.group(1)
    try:
        # Reuse the full successful-response safety scan without settings or
        # credentials. The complete original bytes remain the archived body.
        document = CustomHttpDataService._decode_response(raw)
    except CustomHttpError as exc:
        code = (
            "SOURCE_EVIDENCE_SENSITIVE_FIELDS"
            if exc.code == "CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA"
            else "SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID"
        )
        raise SnapshotSourceEvidenceError(code) from None
    if type(document) is not dict:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
    _safe_shape(document)
    return document


def _capture_metadata(capture: SourceResponseCapture, *, parsed_body=None) -> dict[str, Any]:
    if type(capture) is not SourceResponseCapture or type(capture.body) is not bytes or not 0 < len(capture.body) <= MAX_BODY_BYTES:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_INVALID")
    if parsed_body is None:
        _decode_capture_body(capture)
    meta = {name: _text(getattr(capture, name)) for name in (
        "provider_id", "provider_contract_id", "upstream", "instrument_id", "price_basis", "clock_basis",
    )}
    if _ID.fullmatch(capture.instrument_id) is None or capture.price_basis not in {"RAW", "RESEARCH_ADJUSTED", "FINANCIAL"}:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_IDENTITY_INVALID")
    if _time(capture.acquired_at_start) > _time(capture.acquired_at_end):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_TIME_INVALID")
    meta.update(acquired_at_start=capture.acquired_at_start, acquired_at_end=capture.acquired_at_end,
                body_sha256=hashlib.sha256(capture.body).hexdigest())
    return meta


def _saved_rows(payload: Mapping[str, Any]) -> dict[tuple[str, str, str, str], Mapping[str, Any]]:
    result = {}
    prices = payload.get("prices", {})
    for domain, basis, rows in (
        ("MARKET", "RAW", prices.get("raw", [])),
        ("MARKET", "RESEARCH_ADJUSTED", prices.get("research_adjusted", [])),
        ("FINANCIAL", "FINANCIAL", payload.get("financials", [])),
    ):
        for row in rows:
            key = (domain, row["instrument_id"], row["trade_date" if domain == "MARKET" else "period_end"], basis)
            if key in result:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_DUPLICATE_ROW")
            result[key] = row
    if len(result) > MAX_ROWS:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_LIMIT")
    return result


def _row_key(row):
    return row["domain"], row["instrument_id"], row["record_date"], row["price_basis"]


def _base_row(key, saved, *, provider_id=None, provider_contract_id=None, upstream=None):
    return dict(domain=key[0], instrument_id=key[1], record_date=key[2], price_basis=key[3],
                normalized_row_sha256=_hash(saved), provider_id=provider_id,
                provider_contract_id=provider_contract_id, upstream=upstream,
                source_row_json=None, source_row_sha256=None, declared_source_row_sha256=None,
                source_row_scope="UNAVAILABLE", source_adjustment=None, limitations=[], response_id=None,
                first_observation_response_id=None, capture_status="ROW_UNAVAILABLE",
                verification_status="ROW_UNAVAILABLE", missing_reason="SOURCE_ROW_UNAVAILABLE",
                availability={"snapshot_available_at": saved["available_at"], "source_available_at": None,
                              "source_time_status": "UNCONFIRMED"}, field_sources={})


def _ef_source_row(body: bytes, entry, *, decoded=None, row_cache=None) -> dict[str, Any]:
    from aq_next.data.free_market_data import _quote_id
    cache_key = entry["response_id"]
    if row_cache is not None and cache_key in row_cache:
        if entry["record_date"] not in row_cache[cache_key]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_ROW_MISSING")
        return row_cache[cache_key][entry["record_date"]]
    document = _json(body) if decoded is None else decoded
    data = document.get("data") if isinstance(document, dict) else None
    if type(document.get("rc")) is not int or document["rc"] != 0 or not isinstance(data, dict):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_EFINANCE_RESPONSE_INVALID")
    market, code = _quote_id(entry["instrument_id"].split(".")[-1]).split(".")
    if str(data.get("code") or "").strip().zfill(6) != code or type(data.get("market")) is not int or data["market"] != int(market):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_IDENTITY_MISMATCH")
    klines = data.get("klines")
    if type(klines) is not list or any(type(row) is not str for row in klines):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_EFINANCE_RESPONSE_INVALID")
    indexed = {}
    for line in klines:
        values = line.split(",")
        if len(values) != len(_EF_FIELDS):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_EFINANCE_RESPONSE_INVALID")
        if values[0] in indexed:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_DUPLICATE_ROW")
        indexed[values[0]] = dict(zip(_EF_FIELDS, values), 股票名称=str(data.get("name") or "").strip(), 股票代码=code)
    if entry["record_date"] not in indexed:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_ROW_MISSING")
    if row_cache is not None:
        row_cache[cache_key] = indexed
    return indexed[entry["record_date"]]


def _ef_field_sources(saved, raw=None):
    result = {name: dict(upstream_field=meta[0], unit=meta[1], conversion=meta[2])
              for name, meta in _EF_META.items() if saved.get(name) is not None}
    if raw is not None and "收盘" not in raw and " 收盘" in raw:
        result["close"]["upstream_field"] = " 收盘"
    return result


def _market_kind(entry):
    provider, contract = entry["provider_id"], entry["provider_contract_id"]
    if provider == "efinance-eastmoney@0.5.9":
        return "EFINANCE"
    if provider == "baostock-python-sdk":
        return "BAOSTOCK"
    if provider == "akshare-tencent-sina@1.18.95":
        if contract == "akshare-stock-zh-a-hist-eastmoney-daily@1.18.95":
            return "AKSHARE_EM"
        if contract == "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95":
            return "AKSHARE_TX"
    if provider == "yfinance-yahoo-finance@1.4.1":
        return "YAHOO"
    return None


def _same_sdk_row(left, right) -> bool:
    if type(left) is not dict or type(right) is not dict or set(left) != set(right):
        return False
    for key, value in left.items():
        other = right[key]
        if type(value) in (int, float, Decimal) and type(other) in (int, float, Decimal):
            # Exact numeric equality permits pandas' integral dtype promotion,
            # but never rounds a float or accepts a quoted numeric substitute.
            if Decimal(str(value)) != Decimal(str(other)):
                return False
        elif type(value) is not type(other) or value != other:
            return False
    return True


def _ak_tx_branch(data, instrument_id):
    parts = instrument_id.split(".")
    ticker = parts[1].lower() + parts[-1]
    security = data.get(ticker) if type(data) is dict else None
    if type(security) is not dict:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_IDENTITY_MISMATCH")
    # stock_zh_a_hist_tx chooses by presence, regardless of the request's
    # adjust parameter. Preserve that fallback and report its basis gap.
    branch = next((name for name in ("day", "hfqday", "qfqday") if name in security), None)
    return ticker, security, branch


def _project_ak_response(document, capture, kind):
    """Pinned SDK's dataframe projection only; no SDK fetch or transport."""
    import pandas as pd

    code = capture.instrument_id.split(".")[-1]
    data = document.get("data")
    if type(data) is not dict:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
    if kind == "AKSHARE_EM":
        if "rc" in document and (type(document["rc"]) is not int or document["rc"] != 0):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        if "code" in data and str(data["code"]).strip().zfill(6) != code:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_IDENTITY_MISMATCH")
        if "market" in data and (type(data["market"]) is not int or data["market"] != (1 if code.startswith("6") else 0)):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_IDENTITY_MISMATCH")
        lines = data.get("klines")
        if type(lines) is not list or not 0 < len(lines) <= MAX_ROWS or any(type(line) is not str for line in lines):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        rows = [line.split(",") for line in lines]
        if any(len(row) != len(_EF_FIELDS) for row in rows):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        frame = pd.DataFrame(rows, columns=_EF_FIELDS)
        # This is exactly the SDK's request-symbol projection, not a claim
        # that every upstream response contains its own security identity.
        frame["股票代码"] = code
        date_field, numeric_fields, branch = "日期", _EF_FIELDS[1:], None
    else:
        if "code" in document and (type(document["code"]) is not int or document["code"] != 0):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        ticker, security, branch = _ak_tx_branch(data, capture.instrument_id)
        rows = security.get(branch)
        if (type(rows) is not list or not 0 < len(rows) <= MAX_ROWS
                or any(type(row) is not list or len(row) < 9 for row in rows)):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        fields = ("date", "open", "close", "high", "low", "volume", "turnover", "amount")
        frame = pd.DataFrame([[row[index] for index in (0, 1, 2, 3, 4, 5, 7, 8)] for row in rows], columns=fields)
        date_field, numeric_fields = "date", fields[1:]
    frame[date_field] = pd.to_datetime(frame[date_field], errors="coerce").dt.date
    for field in numeric_fields:
        frame[field] = pd.to_numeric(frame[field], errors="coerce")
    if kind == "AKSHARE_TX":
        if not ticker.startswith(("sh688", "sz399", "sh000", "sz000")):
            frame["volume"] = frame["volume"] * 100
        frame["turnover"] = frame["turnover"] / 100
        frame["amount"] = frame["amount"] * 10000
        frame.drop_duplicates(inplace=True, ignore_index=True)
    indexed = {}
    for row in frame.to_dict(orient="records"):
        if type(row[date_field]) is not date:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_ROW_INVALID")
        row[date_field] = row[date_field].isoformat()
        _safe_shape(row)
        indexed.setdefault(row[date_field], []).append(row)
    return indexed, branch


class _AkColdProjectionMemo:
    """Only ephemeral pure SDK projections, not an archive or rights cache."""

    def __init__(self, read_epoch):
        self._read_epoch = read_epoch
        self._epoch = self._current_epoch()
        self._retained_rows = 0
        self._retained_bodies = set()
        self._retained_body_bytes = 0
        self._entries = {}

    def _current_epoch(self):
        try:
            return self._read_epoch()
        except Exception:
            # The original verifier owns authority/error classification. A
            # failed optimization identity check only disables reuse.
            return None

    def clear(self):
        self._epoch = None
        self._entries.clear()
        self._retained_bodies.clear()

    def _active(self):
        if self._epoch is None or self._current_epoch() != self._epoch:
            self.clear()
            return False
        return True

    def project(self, snapshot, document, capture, kind, body_hash):
        if not self._active():
            return _project_ak_response(document, capture, kind)
        try:
            branch = (
                _ak_tx_branch(document.get("data"), capture.instrument_id)[2]
                if kind == "AKSHARE_TX" else None
            )
        except SnapshotSourceEvidenceError:
            # Let the original projector select the error deterministically.
            return _project_ak_response(document, capture, kind)
        # Cold Store loads also validate other archived revisions. Keep each
        # identity disjoint, and bound the combined retained work for the pass.
        key = (snapshot, body_hash, kind, capture.provider_id, capture.provider_contract_id,
               capture.upstream, capture.instrument_id, capture.price_basis, branch)
        retained = self._entries.get(key)
        if retained is not None:
            return {day: [dict(row) for row in rows] for day, rows in retained}, branch
        indexed, actual_branch = _project_ak_response(document, capture, kind)
        count = sum(map(len, indexed.values()))
        size = 0 if body_hash in self._retained_bodies else len(capture.body)
        if (actual_branch == branch and len(self._entries) < MAX_CAPTURES
                and self._retained_rows + count <= MAX_ROWS
                and self._retained_body_bytes + size <= MAX_TOTAL_BODY_BYTES
                and self._active()):
            # The verified SDK projection is a table of scalars. Retain only
            # detached immutable values, not caller- or pandas-owned objects.
            frozen = tuple((day, tuple(tuple(row.items()) for row in rows)) for day, rows in indexed.items())
            if all(type(value) in _AK_PROJECTION_SCALARS
                   for _, rows in frozen for row in rows for _, value in row):
                self._entries[key] = frozen
                self._retained_rows += count
                self._retained_bodies.add(body_hash)
                self._retained_body_bytes += size
        return indexed, actual_branch


@contextmanager
def _local_ak_cold_projection_memo(read_epoch):
    """One original, synchronous daily model-input payload verification."""
    previous = getattr(_AK_COLD_PROJECTION, "memo", None)
    memo = _AkColdProjectionMemo(read_epoch)
    _AK_COLD_PROJECTION.memo = memo
    try:
        yield
    finally:
        memo.clear()
        if previous is None:
            del _AK_COLD_PROJECTION.memo
        else:
            _AK_COLD_PROJECTION.memo = previous


def _ak_capture_rows(capture, *, row_cache=None, decoded=None, cold_projection=None):
    """Cache both successful and failed bounded body decodes per operation."""
    cache = {} if row_cache is None else row_cache
    if type(capture) is not SourceResponseCapture:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_INVALID")
    memo_key = ("AK_CAPTURE", id(capture))
    memo = cache.get(memo_key)
    if memo is None or memo[0] is not capture:
        try:
            if capture.provider_id != _AK_PROVIDER or capture.provider_contract_id not in (_AK_EM_CONTRACT, _AK_TX_CONTRACT):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
            # Validate metadata first; the contract-specific decode follows.
            meta = _capture_metadata(capture, parsed_body=True)
            kind = _market_kind(meta)
            if (capture.upstream != ("EASTMONEY" if kind == "AKSHARE_EM" else "TENCENT")
                    or capture.price_basis not in {"RAW", "RESEARCH_ADJUSTED"}):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
            budget = cache.setdefault("AK_BUDGET", {"bodies": {}, "captures": 0, "total": 0, "decoded_total": 0})
            body_hash = meta["body_sha256"]
            size = 0 if body_hash in budget["bodies"] else len(capture.body)
            if budget["captures"] >= MAX_CAPTURES or budget["total"] + size > MAX_TOTAL_BODY_BYTES:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
            budget["captures"] += 1
            budget["total"] += size
            budget["bodies"][body_hash] = len(capture.body)
            memo = (capture, meta, kind)
        except SnapshotSourceEvidenceError as exc:
            memo = (capture, None, exc.code)
        cache[memo_key] = memo
    if memo[1] is None:
        raise SnapshotSourceEvidenceError(memo[2])
    _original, meta, kind = memo
    body_key = ("AK_BODY", capture.provider_id, capture.provider_contract_id, meta["body_sha256"])
    rows_key = ("AK_ROWS", body_key, capture.instrument_id, capture.price_basis, capture.upstream)
    cached = cache.get(rows_key)
    if cached is None:
        try:
            parsed = cache.get(body_key)
            if parsed is None:
                try:
                    budget = cache["AK_BUDGET"]
                    if budget["decoded_total"] + len(capture.body) > MAX_TOTAL_BODY_BYTES:
                        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
                    budget["decoded_total"] += len(capture.body)
                    parsed = (True, _decode_capture_body(capture) if decoded is None else decoded)
                except SnapshotSourceEvidenceError as exc:
                    parsed = (False, exc.code)
                cache[body_key] = parsed
            if not parsed[0]:
                raise SnapshotSourceEvidenceError(parsed[1])
            if cold_projection is None:
                projected = _project_ak_response(parsed[1], capture, kind)
            else:
                memo, snapshot = cold_projection
                projected = memo.project(snapshot, parsed[1], capture, kind, meta["body_sha256"])
            cached = (True, projected)
        except SnapshotSourceEvidenceError as exc:
            cached = (False, exc.code)
        except Exception:
            cached = (False, "SOURCE_EVIDENCE_AKSHARE_RESPONSE_INVALID")
        cache[rows_key] = cached
    if not cached[0]:
        raise SnapshotSourceEvidenceError(cached[1])
    return cached[1]


def tencent_daily_adjusted_day_missing(snapshot, *, instrument_id: str, trade_day: str) -> bool:
    """Diagnose an unmatched RAW day from an already validated snapshot's retained captures."""
    if snapshot.source_evidence_json is None:
        return False
    try:
        manifest = json.loads(snapshot.source_evidence_json)
        matched = {}
        cache = {}
        expected_branches = {"RAW": "day", "RESEARCH_ADJUSTED": "qfqday"}
        for capture_id, meta in manifest["captures"].items():
            basis = meta["price_basis"]
            if (meta["instrument_id"] != instrument_id or meta["provider_id"] != _AK_PROVIDER
                    or meta["provider_contract_id"] != _AK_TX_CONTRACT or meta["upstream"] != "TENCENT"
                    or basis not in expected_branches):
                continue
            if (basis in matched or _time(meta["acquired_at_end"]) > snapshot.knowledge_cutoff
                    or _hash(meta) != capture_id):
                return False
            body = base64.b64decode(manifest["bodies"][meta["body_sha256"]], validate=True)
            if hashlib.sha256(body).hexdigest() != meta["body_sha256"]:
                return False
            capture = SourceResponseCapture(
                **{key: value for key, value in meta.items() if key != "body_sha256"}, body=body,
            )
            rows, branch = _ak_capture_rows(capture, row_cache=cache)
            if branch != expected_branches[basis]:
                return False
            matched[basis] = len(rows.get(trade_day, ()))
        return matched == {"RAW": 1, "RESEARCH_ADJUSTED": 0}
    except (KeyError, TypeError, ValueError, SnapshotSourceEvidenceError):
        return False


def _ak_source_row(capture, entry, raw, *, row_cache=None, decoded=None, cold_projection=None):
    indexed, branch = _ak_capture_rows(
        capture, row_cache=row_cache, decoded=decoded, cold_projection=cold_projection,
    )
    candidates = indexed.get(entry["record_date"], ())
    if len(candidates) > 1:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_DUPLICATE_ROW")
    matching = list(candidates) if raw is None else [row for row in candidates if _same_sdk_row(row, raw)]
    if len(matching) != 1:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
    return matching[0], branch


def match_akshare_response_capture(quote, captures, *, row_cache=None):
    """Return an exact matching observed body; unsafe/unknown rows stay absent.

    The caller keeps ``row_cache`` for one bounded fetch, including failures.
    No use permission or source-issued identity/adjustment follows from a match.
    """
    from aq_next.data.free_market_data import DailyQuote

    if type(quote) is not DailyQuote or type(captures) not in (list, tuple) or len(captures) > MAX_CAPTURES:
        return None
    basis = {
        "RAW_AKSHARE_EM": "RAW", "AKSHARE_EM_QFQ": "RESEARCH_ADJUSTED",
        "RAW_AKSHARE_TX": "RAW", "AKSHARE_TX_QFQ": "RESEARCH_ADJUSTED",
    }.get(quote.adjustment)
    if basis is None or type(quote.source_row_json) is not str or len(quote.source_row_json) > 65_536:
        return None
    cache = {} if row_cache is None else row_cache
    if type(cache) is not dict:
        return None
    try:
        raw = _json(quote.source_row_json)
        entry = {"record_date": quote.trade_date.isoformat()}
        for capture in captures:
            if (type(capture) is not SourceResponseCapture
                    or capture.provider_id != quote.provider_id
                    or capture.provider_contract_id != quote.provider_contract_id
                    or capture.upstream != quote.upstream or capture.instrument_id != quote.instrument_id
                    or capture.price_basis != basis):
                continue
            try:
                _ak_source_row(capture, entry, raw, row_cache=cache)
            except SnapshotSourceEvidenceError:
                continue
            return capture
    except Exception:
        return None
    return None


def _market_adjustment_gap(entry, saved):
    pair = {
        "EFINANCE": ("RAW_EFINANCE_FQT0", "EFINANCE_FQT1"),
        "BAOSTOCK": ("RAW_BAOSTOCK_UNADJUSTED_3", "RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2"),
        "AKSHARE_EM": ("RAW_AKSHARE_EM", "AKSHARE_EM_QFQ"),
        "AKSHARE_TX": ("RAW_AKSHARE_TX", "AKSHARE_TX_QFQ"),
        "YAHOO": ("RAW_YAHOO_FINANCE", "YAHOO_FINANCE_AUTO_ADJUSTED"),
    }.get(_market_kind(entry))
    if pair is None:
        return None
    actual = entry["source_adjustment"]
    adjusted = entry["price_basis"] == "RESEARCH_ADJUSTED"
    if actual in pair and actual != pair[1 if adjusted else 0]:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH")
    if actual not in pair:
        return "SOURCE_ADJUSTMENT_UNVERIFIED"
    if adjusted:
        known_versions = {pair[1] + "@" + (entry["provider_contract_id"] or "")}
        if _market_kind(entry) == "EFINANCE":
            known_versions.add("EFINANCE_FQT1@0.5.9")
        elif _market_kind(entry) in {"AKSHARE_EM", "AKSHARE_TX"}:
            known_versions.add(pair[1] + "@1.18.95")
        if saved.get("adjustment_version") not in known_versions:
            return "ADJUSTMENT_VERSION_UNVERIFIED"
    return None


def _compare_market_values(saved, values):
    for name, value in values.items():
        if value is None:
            if saved.get(name) is not None:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NORMALIZED_ROW_MISMATCH")
        elif saved.get(name) is None or Decimal(str(saved[name])) != Decimal(str(value)):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NORMALIZED_ROW_MISMATCH")


def _market_availability(entry, saved):
    from aq_next.data.free_market_data import daily_bar_available_at
    if _time(saved["available_at"]) != daily_bar_available_at(date.fromisoformat(entry["record_date"])):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AVAILABILITY_MISMATCH")
    # This verifies only the original snapshot builder's local daily rule.
    # None of these SDK rows establishes an upstream publication timestamp.
    if entry["availability"]["source_available_at"] is not None:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_PUBLICATION_UNCONFIRMED")


def _sdk_field_sources(kind, saved):
    if kind == "AKSHARE_EM":
        return _ef_field_sources(saved)
    names = {name: name for name in ("open", "high", "low", "close", "volume")}
    if kind == "YAHOO":
        names = {name: name.title() for name in names}
    result = {name: {"upstream_field": upstream,
                     "unit": "SHARE" if name == "volume" else "CNY_PER_SHARE", "conversion": "IDENTITY"}
              for name, upstream in names.items()}
    if kind == "AKSHARE_TX":
        if saved.get("amount_cny") is not None:
            result["amount_cny"] = {"upstream_field": "amount", "unit": "CNY", "conversion": "IDENTITY"}
        if saved.get("turnover_rate_pct") is not None:
            result["turnover_rate_pct"] = {"upstream_field": "turnover", "unit": "PERCENT", "conversion": "RATIO_TO_PERCENT_100"}
    return result


def _verify_sdk(entry, saved, raw):
    """Replay only these SDKs' original field normalization, without requests."""
    from aq_next.data.free_market_data import _decimal, _instrument_id, _quote_metric_decimal, _volume
    kind = _market_kind(entry)
    if kind == "BAOSTOCK":
        from aq_next.data.baostock_free_market_data import _decimal as bao_decimal, _volume as bao_volume
        if entry["provider_contract_id"] != "baostock-a-share-daily-history-v1":
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
        expected_code = entry["instrument_id"].split(".")[1].lower() + "." + entry["instrument_id"].split(".")[2]
        if str(raw.get("code", "")).strip().lower() != expected_code or str(raw.get("date", "")).strip() != entry["record_date"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_IDENTITY_MISMATCH")
        expected_flag = "2" if entry["price_basis"] == "RESEARCH_ADJUSTED" else "3"
        if str(raw.get("adjustflag", "")).strip() != expected_flag:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH")
        expected_upstream = {"provider": "baostock-python-sdk", "tradestatus": raw.get("tradestatus") or "UNKNOWN",
                             "preclose": raw.get("preclose") or "UNKNOWN", "adjustflag": expected_flag}
        if _json(entry["upstream"]) != expected_upstream:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
        values = {name: bao_decimal(raw.get(name), name) for name in ("open", "high", "low", "close")}
        values.update(volume=bao_volume(raw.get("volume")), amount_cny=None, turnover_rate_pct=None)
    elif kind == "AKSHARE_EM":
        if entry["upstream"] != "EASTMONEY" or _instrument_id(str(raw["股票代码"]).strip().zfill(6)) != entry["instrument_id"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_IDENTITY_MISMATCH")
        if date.fromisoformat(str(raw["日期"])[:10]).isoformat() != entry["record_date"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_IDENTITY_MISMATCH")
        values = {name: _decimal(raw[upstream], name) for name, upstream in (("open", "开盘"), ("high", "最高"), ("low", "最低"), ("close", "收盘"))}
        values.update(volume=_volume(raw["成交量"]) * 100,
                      amount_cny=_quote_metric_decimal(raw["成交额"], "amount_cny", max_value=Decimal("1000000000000000000")),
                      turnover_rate_pct=_quote_metric_decimal(raw["换手率"], "turnover_rate_pct", max_value=Decimal("10000")))
    elif kind == "AKSHARE_TX":
        if entry["upstream"] != "TENCENT":
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
        if date.fromisoformat(str(raw["date"])[:10]).isoformat() != entry["record_date"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_IDENTITY_MISMATCH")
        values = {name: _decimal(raw[name], name) for name in ("open", "high", "low", "close")}
        values.update(volume=_volume(raw["volume"]),
                      amount_cny=_quote_metric_decimal(raw["amount"], "amount_cny", max_value=Decimal("1000000000000000000")),
                      turnover_rate_pct=_quote_metric_decimal(raw["turnover"], "turnover_rate_pct", max_value=Decimal("100")) * 100)
    elif kind == "YAHOO":
        from aq_next.data.yahoo_free_market_data import _price, _volume as yahoo_volume, _trade_date, _action_value
        if entry["provider_contract_id"] != "yahoo-finance-ashare-daily-research-v1" or entry["upstream"] != "YAHOO_FINANCE":
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
        if _trade_date(raw["Date"]).isoformat() != entry["record_date"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_IDENTITY_MISMATCH")
        if entry["price_basis"] != "RAW":
            # yfinance's auto_adjust projection is not an original source row.
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH")
        values = {name: _price(raw[name.title()], name) for name in ("open", "high", "low", "close")}
        values.update(volume=yahoo_volume(raw["Volume"]), amount_cny=None, turnover_rate_pct=None)
        for name in ("Dividends", "Stock Splits"):
            _action_value(raw[name], name)
        if "Adj Close" in raw:
            _price(raw["Adj Close"], "Adj Close")
    else:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NORMALIZER_UNAVAILABLE")
    _compare_market_values(saved, values)
    _market_availability(entry, saved)
    if entry["field_sources"] != _sdk_field_sources(kind, saved):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_SOURCES_MISMATCH")


def _limitations(entry, verification):
    result = []
    if entry["domain"] == "MARKET" and verification != "ROW_UNAVAILABLE" and _market_kind(entry) is not None:
        result.append("SOURCE_PUBLICATION_UNVERIFIED")
        if entry["response_id"] is None:
            result.append("RAW_RESPONSE_UNAVAILABLE")
        if _market_kind(entry) in {"EFINANCE", "AKSHARE_EM", "AKSHARE_TX", "YAHOO"}:
            result.append("SOURCE_ADJUSTMENT_ECHO_UNAVAILABLE")
        # AKShare EM fills 股票代码 from its request symbol; it is not an HTTP
        # response identity echo, even though it remains useful for row binding.
        if _market_kind(entry) in {"AKSHARE_EM", "AKSHARE_TX", "YAHOO"}:
            result.append("SOURCE_SECURITY_ID_UNAVAILABLE")
    if verification in {"SOURCE_ADJUSTMENT_UNVERIFIED", "ADJUSTMENT_VERSION_UNVERIFIED"}:
        result.append(verification)
    if verification == "CURRENT_RESPONSE_PIT_UNVERIFIED":
        result.append("FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE")
    return sorted(result)


def _verify_ef(entry, saved, raw, capture, *, decoded=None, row_cache=None):
    from aq_next.data.free_market_data import (
        EFINANCE_PROVIDER_ID, _decimal, _instrument_id, _quote_metric_decimal,
        _value, _volume, daily_bar_available_at,
    )
    if entry["provider_contract_id"] != EFINANCE_PROVIDER_ID or entry["upstream"] != "EASTMONEY":
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SOURCE_IDENTITY_MISMATCH")
    if capture is not None:
        wire = _ef_source_row(capture.body, entry, decoded=decoded, row_cache=row_cache)
        if any(key not in wire or _canonical(value) != _canonical(wire[key]) for key, value in raw.items()):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
        raw = wire  # Re-normalize the response, not the caller's projected row.
    code = str(_value(raw, "股票代码", "股票代码 ")).strip().zfill(6)
    if _instrument_id(code) != entry["instrument_id"] or str(_value(raw, "日期")).strip() != entry["record_date"]:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_IDENTITY_MISMATCH")
    values = {name: _decimal(_value(raw, upstream), name) for name, upstream in (
        ("open", "开盘"), ("high", "最高"), ("low", "最低"),
    )}
    values["close"] = _decimal(_value(raw, "收盘", " 收盘"), "close")
    values["volume"] = _volume(_value(raw, "成交量")) * 100
    values["amount_cny"] = _quote_metric_decimal(_value(raw, "成交额"), "amount_cny", max_value=Decimal("1000000000000000000"))
    values["turnover_rate_pct"] = _quote_metric_decimal(_value(raw, "换手率"), "turnover_rate_pct", max_value=Decimal("10000"))
    for name, value in values.items():
        if value is None:
            if saved.get(name) is not None:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NORMALIZED_ROW_MISMATCH")
        elif saved.get(name) is None or Decimal(str(saved[name])) != Decimal(str(value)):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NORMALIZED_ROW_MISMATCH")
    if _time(saved["available_at"]) != daily_bar_available_at(date.fromisoformat(entry["record_date"])):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AVAILABILITY_MISMATCH")
    if entry["availability"]["source_available_at"] is not None:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_PUBLICATION_UNCONFIRMED")
    expected = _ef_field_sources(saved, raw)
    if entry["field_sources"] != expected:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_SOURCES_MISMATCH")


def _verification(entry, saved, captures, *, decoded_captures=None, ef_row_cache=None,
                  ak_row_cache=None, cold_projection=None):
    raw = _json(entry["source_row_json"]) if entry["source_row_json"] is not None else None
    capture = captures.get(entry["response_id"])
    decoded = (decoded_captures or {}).get(entry["response_id"])
    adjustment_gap = _market_adjustment_gap(entry, saved) if entry["domain"] == "MARKET" else None
    if entry["domain"] == "MARKET" and entry["provider_id"] == "efinance-eastmoney@0.5.9" and (raw is not None or capture is not None):
        if raw is None:
            raw = _ef_source_row(capture.body, entry, decoded=decoded, row_cache=ef_row_cache)
        _verify_ef(entry, saved, raw, capture, decoded=decoded, row_cache=ef_row_cache)
        return adjustment_gap or ("RAW_RESPONSE_RENORMALIZED" if capture is not None else "ROW_RENORMALIZED")
    if entry["domain"] == "MARKET" and _market_kind(entry) in {"AKSHARE_EM", "AKSHARE_TX"} and (raw is not None or capture is not None):
        if capture is not None:
            raw, branch = _ak_source_row(
                capture, entry, raw, row_cache=ak_row_cache, decoded=decoded,
                cold_projection=cold_projection,
            )
            if _market_kind(entry) == "AKSHARE_TX" and branch != (
                "qfqday" if entry["price_basis"] == "RESEARCH_ADJUSTED" else "day"
            ):
                adjustment_gap = "SOURCE_ADJUSTMENT_UNVERIFIED"
        _verify_sdk(entry, saved, raw)
        return adjustment_gap or ("RAW_RESPONSE_RENORMALIZED" if capture is not None else "ROW_RENORMALIZED")
    if entry["domain"] == "MARKET" and _market_kind(entry) in {"BAOSTOCK", "YAHOO"} and raw is not None:
        _verify_sdk(entry, saved, raw)
        return adjustment_gap or "ROW_RENORMALIZED"
    if entry["domain"] == "FINANCIAL" and entry["provider_id"] == "baostock-profit-observed@v1" and capture is not None:
        from aq_next.data.baostock_observed_financials import validate_financial_source_capture

        if entry["field_sources"] != saved.get("provenance", {}).get("field_sources", {}):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_SOURCES_MISMATCH")
        if raw is None or sum(_canonical(row) == _canonical(raw)
                              for row in _decode_capture_body(capture).get("rows", [])) != 1:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
        validate_financial_source_capture(capture,
            record={key: value for key, value in saved.items() if key != "provenance"},
            provenance=saved.get("provenance", {}),
            first_observation_capture=captures.get(entry["first_observation_response_id"]))
        return "RAW_RESPONSE_RENORMALIZED"
    if entry["domain"] == "FINANCIAL" and entry["provider_id"] == "eastmoney-f10-main-financials@public-v1" and capture is not None:
        from aq_next.data.observed_financials import FinancialDataError, validate_financial_source_capture
        if entry["field_sources"] != saved.get("provenance", {}).get("field_sources", {}):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_SOURCES_MISMATCH")
        if raw is not None:
            response_rows = (decoded if decoded is not None else _decode_capture_body(capture)).get("result", {}).get("data", [])
            if sum(_canonical(row) == _canonical(raw) for row in response_rows) != 1:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
        try:
            validate_financial_source_capture(capture,
                record={key: value for key, value in saved.items() if key != "provenance"},
                provenance=saved.get("provenance", {}),
                first_observation_capture=captures.get(entry["first_observation_response_id"]))
        except FinancialDataError as exc:
            if exc.code == "FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE":
                return "CURRENT_RESPONSE_PIT_UNVERIFIED"
            raise
        return "RAW_RESPONSE_RENORMALIZED"
    return "NORMALIZER_UNAVAILABLE" if raw is not None or capture is not None else "ROW_UNAVAILABLE"


def attach_snapshot_source_evidence(payload: dict, raw_quotes=(), adjusted_quotes=(), financial_batch=None) -> dict:
    """Attach observed material; unsafe raw bodies are omitted with an exact gap.

Re-entry preserves existing market evidence when the Paper owner adds financial
rows. A capture's context has its own identity even when its body is deduplicated.
"""
    result = dict(payload)
    previous = payload.get("source_evidence") or {}
    bodies = dict(previous.get("bodies", {}))
    capture_meta = dict(previous.get("captures", {}))
    entries = {_row_key(row): dict(row) for row in previous.get("rows", [])}
    saved_rows = _saved_rows(payload)
    captures = {}
    capture_memo = {}  # Retain exact immutable objects; never cache across calls.
    decoded_capture_bodies = {}
    decoded_total = 0

    def add_capture(capture):
        nonlocal decoded_total
        cached = capture_memo.get(id(capture))
        if cached is not None and cached[0] is capture:
            if cached[2] is not None:
                raise SnapshotSourceEvidenceError(cached[2])
            return cached[1]
        try:
            meta = _capture_metadata(capture, parsed_body=True)
            decode_key = (capture.provider_id, capture.provider_contract_id, meta["body_sha256"])
            decoded = decoded_capture_bodies.get(decode_key)
            if decoded is None:
                try:
                    if decoded_total + len(capture.body) > MAX_TOTAL_BODY_BYTES:
                        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
                    decoded_total += len(capture.body)
                    decoded = (True, _decode_capture_body(capture))
                except SnapshotSourceEvidenceError as exc:
                    decoded = (False, exc.code)
                decoded_capture_bodies[decode_key] = decoded
            if not decoded[0]:
                raise SnapshotSourceEvidenceError(decoded[1])
        except SnapshotSourceEvidenceError as exc:
            capture_memo[id(capture)] = (capture, None, exc.code)
            raise
        capture_id = _hash(meta)
        body_hash = meta["body_sha256"]
        if (capture_id not in capture_meta and len(capture_meta) >= MAX_CAPTURES
                or body_hash not in bodies and sum(len(value) * 3 // 4 for value in bodies.values()) + len(capture.body) > MAX_TOTAL_BODY_BYTES):
            capture_memo[id(capture)] = (capture, None, "SOURCE_EVIDENCE_RESPONSE_LIMIT")
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
        capture_meta[capture_id] = meta
        bodies[body_hash] = base64.b64encode(capture.body).decode("ascii")
        captures[capture_id] = capture
        capture_memo[id(capture)] = (capture, capture_id, None)
        return capture_id

    for basis, quotes in (("RAW", raw_quotes), ("RESEARCH_ADJUSTED", adjusted_quotes)):
        for quote in quotes:
            key = ("MARKET", quote.instrument_id, quote.trade_date.isoformat(), basis)
            if key not in saved_rows:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_NOT_IN_SNAPSHOT")
            saved = saved_rows[key]
            entry = _base_row(key, saved, provider_id=quote.provider_id or None,
                              provider_contract_id=quote.provider_contract_id or None, upstream=quote.upstream or None)
            entry["source_adjustment"] = getattr(quote, "adjustment", None)
            row_json = getattr(quote, "source_row_json", None)
            if row_json is not None:
                try:
                    raw = _json(row_json)
                    if type(raw) is not dict:
                        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
                    entry.update(source_row_json=_canonical(raw), source_row_sha256=_hash(raw),
                                 source_row_scope="CAPTURED_FIELDS_ONLY", capture_status="ROW_ONLY",
                                 missing_reason="RAW_RESPONSE_UNAVAILABLE")
                except SnapshotSourceEvidenceError as exc:
                    entry["missing_reason"] = exc.code
            entry["declared_source_row_sha256"] = quote.raw_row_sha256
            capture = getattr(quote, "source_response", None)
            if capture is not None:
                try:
                    entry["response_id"] = add_capture(capture)
                    entry.update(capture_status="RAW_RESPONSE_AVAILABLE", missing_reason=None)
                except SnapshotSourceEvidenceError as exc:
                    entry["missing_reason"] = exc.code
            if quote.source_available_at is not None:
                entry["availability"].update(source_available_at=quote.source_available_at.isoformat(), source_time_status="DECLARED_SOURCE_TIME")
            if _market_kind(entry) is not None:
                entry["availability"]["source_time_status"] = "LOCAL_DAILY_PUBLICATION_RULE_ONLY"
            if quote.provider_id == "efinance-eastmoney@0.5.9" and (entry["source_row_json"] is not None or entry["response_id"] is not None):
                entry["field_sources"] = _ef_field_sources(saved, _json(entry["source_row_json"]) if entry["source_row_json"] is not None else None)
            elif _market_kind(entry) in {"BAOSTOCK", "AKSHARE_EM", "AKSHARE_TX", "YAHOO"} and (entry["source_row_json"] is not None or entry["response_id"] is not None):
                entry["field_sources"] = _sdk_field_sources(_market_kind(entry), saved)
            entries[key] = entry

    if financial_batch is not None:
        for capture in getattr(financial_batch, "source_responses", ()):
            try:
                add_capture(capture)
            except SnapshotSourceEvidenceError:
                pass  # Rows below remain explicitly without a usable raw response.
        for key, saved in saved_rows.items():
            if key[0] != "FINANCIAL":
                continue
            provenance = saved.get("provenance", {})
            entry = _base_row(key, saved, provider_id=provenance.get("provider_id"),
                              provider_contract_id=("AQN-BAOSTOCK-PROFIT-SDK-RESPONSE/1"
                                  if provenance.get("schema") == "AQN-FINANCIAL-PROVENANCE/3"
                                  else "AQN-EASTMONEY-F10-FINANCIAL-RESPONSE/1"),
                              upstream=provenance.get("source"))
            entry["field_sources"] = provenance.get("field_sources", {})
            for capture_id, capture in captures.items():
                if capture.instrument_id != key[1] or capture.price_basis != "FINANCIAL":
                    continue
                if (hashlib.sha256(capture.body).hexdigest() == provenance.get("raw_sha256")
                        and _time(capture.acquired_at_end) == _time(provenance.get("observed_at"))):
                    entry.update(response_id=capture_id, capture_status="RAW_RESPONSE_AVAILABLE", missing_reason=None)
                if _time(capture.acquired_at_end) == _time(provenance.get("first_observed_at")):
                    entry["first_observation_response_id"] = capture_id
            if entry["response_id"] is not None:
                body = _decode_capture_body(captures[entry["response_id"]])
                if provenance.get("schema") == "AQN-FINANCIAL-PROVENANCE/3":
                    matches = [row for row in body.get("rows", []) if row.get("statDate") == key[2]]
                else:
                    matches = [row for row in body.get("result", {}).get("data", [])
                               if str(row.get("REPORT_DATE", ""))[:10] == key[2]]
                if len(matches) == 1:
                    entry.update(source_row_json=_canonical(matches[0]), source_row_sha256=_hash(matches[0]),
                                 source_row_scope="CAPTURED_FIELDS_ONLY")
            entry["declared_source_row_sha256"] = provenance.get("row_sha256")
            entries[key] = entry

    for key, saved in saved_rows.items():
        entries.setdefault(key, _base_row(key, saved))
    manifest = dict(schema_id=SCHEMA_ID, snapshot_id=payload["snapshot_id"], revision_id=payload["revision_id"],
                    rights_status="RIGHTS_UNKNOWN", source_authenticity="UNVERIFIED",
                    bodies=bodies, captures=capture_meta, rows=list(entries.values()))
    result["source_evidence"] = manifest
    # One shared checker computes rather than trusts verification statuses.
    validate_snapshot_source_evidence(result, _populate=True)
    return result


def validate_snapshot_source_evidence(payload: Mapping[str, Any], *, _populate: bool = False) -> str | None:
    """Cold-validate source bytes and return immutable metadata JSON, or None.

No original source fact or licensing permission follows from this validation.
Unsupported adapters remain explicitly unverified. Invalid asserted evidence
rejects the import instead of silently promoting a caller's self-reported hash.
"""
    manifest = payload.get("source_evidence")
    if manifest is None:
        return None
    if (type(manifest) is not dict or set(manifest) != {"schema_id", "snapshot_id", "revision_id", "rights_status", "source_authenticity", "bodies", "captures", "rows"}
            or manifest["schema_id"] != SCHEMA_ID or manifest["snapshot_id"] != payload.get("snapshot_id")
            or manifest["revision_id"] != payload.get("revision_id") or manifest["rights_status"] != "RIGHTS_UNKNOWN"
            or manifest["source_authenticity"] != "UNVERIFIED"):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_MANIFEST_INVALID")
    bodies, captures, total = {}, {}, 0
    decoded_bodies, decoded_captures, ef_row_cache, ak_row_cache = {}, {}, {}, {}
    if (type(manifest["bodies"]) is not dict or type(manifest["captures"]) is not dict
            or len(manifest["bodies"]) > MAX_CAPTURES or len(manifest["captures"]) > MAX_CAPTURES):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
    for body_hash, encoded in manifest["bodies"].items():
        if type(body_hash) is not str or _SHA.fullmatch(body_hash) is None or type(encoded) is not str or len(encoded) > (MAX_BODY_BYTES + 2) // 3 * 4:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_INVALID")
        try:
            body = base64.b64decode(encoded, validate=True)
        except (ValueError, UnicodeError) as exc:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_INVALID") from exc
        total += len(body)
        if not body or len(body) > MAX_BODY_BYTES or total > MAX_TOTAL_BODY_BYTES:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
        if hashlib.sha256(body).hexdigest() != body_hash:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_BODY_HASH_MISMATCH")
        bodies[body_hash] = body
    decoded_total, referenced_bodies = 0, set()
    for capture_id, meta in manifest["captures"].items():
        if type(meta) is not dict or set(meta) != {"provider_id", "provider_contract_id", "upstream", "instrument_id", "price_basis", "clock_basis", "acquired_at_start", "acquired_at_end", "body_sha256"}:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_INVALID")
        if type(meta["body_sha256"]) is not str or meta["body_sha256"] not in bodies:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_BODY_MISSING")
        capture = SourceResponseCapture(**{key: value for key, value in meta.items() if key != "body_sha256"}, body=bodies[meta["body_sha256"]])
        checked_meta = _capture_metadata(capture, parsed_body=True)
        if _hash(checked_meta) != capture_id:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_HASH_MISMATCH")
        # A Tencent capture can admit only its own wrapper, never lend that
        # decoded object to EF/F10 or another contract with identical bytes.
        decode_key = (capture.provider_id, capture.provider_contract_id, meta["body_sha256"])
        if decode_key not in decoded_bodies:
            decoded_total += len(capture.body)
            if decoded_total > MAX_TOTAL_BODY_BYTES:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
            decoded_bodies[decode_key] = _decode_capture_body(capture)
        decoded_captures[capture_id] = decoded_bodies[decode_key]
        referenced_bodies.add(meta["body_sha256"])
        captures[capture_id] = capture
    if referenced_bodies != set(bodies):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_BINDING_MISMATCH")
    # Cross-field reuse can apply only after this document's own hashed and
    # decoded bodies/captures passed. The per-document AK_BUDGET and all saved
    # row, provenance and cutoff validations below still run on every read.
    memo = None if _populate else getattr(_AK_COLD_PROJECTION, "memo", None)
    snapshot = (manifest["snapshot_id"], manifest["revision_id"])
    cold_projection = (
        (memo, snapshot) if memo is not None
        and all(type(key) is str and 0 < len(key) <= 256 for key in snapshot)
        else None
    )
    saved_rows, seen = _saved_rows(payload), set()
    if type(manifest["rows"]) is not list or len(manifest["rows"]) > MAX_ROWS:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_LIMIT")
    row_fields = set(_base_row(("MARKET", "CN.SH.600000", "2026-01-01", "RAW"), {"available_at": ""}))
    for entry in manifest["rows"]:
        if type(entry) is not dict or set(entry) != row_fields:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
        key = _row_key(entry)
        if key not in saved_rows or key in seen:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_NOT_IN_SNAPSHOT")
        seen.add(key)
        saved = saved_rows[key]
        if entry["normalized_row_sha256"] != _hash(saved):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NORMALIZED_HASH_MISMATCH")
        if entry["declared_source_row_sha256"] is not None and (type(entry["declared_source_row_sha256"]) is not str or _SHA.fullmatch(entry["declared_source_row_sha256"]) is None):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
        for name in ("provider_id", "provider_contract_id", "upstream"):
            _text(entry[name], optional=True)
        _text(entry["source_adjustment"], optional=True)
        if entry["domain"] == "FINANCIAL" and entry["source_adjustment"] is not None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH")
        availability = entry["availability"]
        if type(availability) is not dict or set(availability) != {"snapshot_available_at", "source_available_at", "source_time_status"} or availability["snapshot_available_at"] != saved["available_at"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AVAILABILITY_MISMATCH")
        _time(availability["snapshot_available_at"])
        if availability["source_available_at"] is not None:
            _time(availability["source_available_at"])
        if availability["source_time_status"] not in {"UNCONFIRMED", "DECLARED_SOURCE_TIME", "LOCAL_DAILY_PUBLICATION_RULE_ONLY"}:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AVAILABILITY_MISMATCH")
        raw = None
        if entry["source_row_json"] is not None:
            if type(entry["source_row_json"]) is not str or len(entry["source_row_json"]) > 65_536:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
            raw = _json(entry["source_row_json"])
            if type(raw) is not dict or _hash(raw) != entry["source_row_sha256"]:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
        elif entry["source_row_sha256"] is not None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RAW_ROW_MISMATCH")
        if entry["source_row_scope"] != ("CAPTURED_FIELDS_ONLY" if raw is not None else "UNAVAILABLE"):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
        for name in ("response_id", "first_observation_response_id"):
            capture = captures.get(entry[name])
            if entry[name] is not None and (capture is None or capture.provider_id != entry["provider_id"]
                    or capture.provider_contract_id != entry["provider_contract_id"] or capture.upstream != entry["upstream"]
                    or capture.instrument_id != entry["instrument_id"] or capture.price_basis != entry["price_basis"]):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_BINDING_MISMATCH")
        expected_status = "RAW_RESPONSE_AVAILABLE" if entry["response_id"] is not None else "ROW_ONLY" if raw is not None else "ROW_UNAVAILABLE"
        if entry["capture_status"] != expected_status or type(entry["field_sources"]) is not dict:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
        try:
            verification = _verification(
                entry, saved, captures, decoded_captures=decoded_captures,
                ef_row_cache=ef_row_cache, ak_row_cache=ak_row_cache, cold_projection=cold_projection,
            )
        except SnapshotSourceEvidenceError:
            raise
        except Exception as exc:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RENORMALIZATION_FAILED") from exc
        if _populate:
            entry["verification_status"] = verification
            entry["limitations"] = _limitations(entry, verification)
            if verification == "CURRENT_RESPONSE_PIT_UNVERIFIED":
                entry["missing_reason"] = "FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE"
            elif verification in {"ADJUSTMENT_VERSION_UNVERIFIED", "SOURCE_ADJUSTMENT_UNVERIFIED"}:
                entry["missing_reason"] = verification
        elif entry["verification_status"] != verification:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_VERIFICATION_STATUS_MISMATCH")
        if entry["limitations"] != _limitations(entry, verification):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_LIMITATIONS_MISMATCH")
        if (verification == "CURRENT_RESPONSE_PIT_UNVERIFIED" and entry["missing_reason"] != "FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE"
                or verification in {"ADJUSTMENT_VERSION_UNVERIFIED", "SOURCE_ADJUSTMENT_UNVERIFIED"} and entry["missing_reason"] != verification):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_MISSING_REASON_MISMATCH")
    if seen != set(saved_rows):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_COVERAGE_MISMATCH")
    return _canonical(manifest)


def project_snapshot_model_input_evidence(
    snapshot, *, instrument_id: str, domain: str, field: str, price_basis: str,
    records_json: str, knowledge_cutoff: datetime | str,
) -> dict[str, Any]:
    """Bind an exact model selection to evidence in an already cold-read Snapshot.

    The original SnapshotStore must supply this snapshot. This pure projection
    performs no storage, transport, permission or authenticity decision, and
    does not repeat or replace the store's source normalizers. Capture times
    remain local acquisition facts, never inferred publication timestamps.
    """
    from aq_next.data.snapshots import Snapshot, _FINANCIAL_FIELD_SOURCES

    if (type(snapshot) is not Snapshot or type(instrument_id) is not str
            or _ID.fullmatch(instrument_id) is None
            or type(domain) is not str or domain not in {"MARKET", "FINANCIAL"}
            or type(price_basis) is not str or price_basis not in {"RAW", "RESEARCH_ADJUSTED"}
            or (domain == "FINANCIAL" and price_basis != "RAW")
            or type(field) is not str or re.fullmatch(r"[a-z][a-z0-9_]{0,63}", field) is None
            or type(records_json) is not str or not 0 < len(records_json) <= 65_536):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SELECTION_INVALID")
    try:
        cutoff = _time(knowledge_cutoff.isoformat() if type(knowledge_cutoff) is datetime else knowledge_cutoff)
        cutoff = cutoff.astimezone(timezone(timedelta(hours=8)))
    except (SnapshotSourceEvidenceError, TypeError, ValueError):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CUTOFF_INVALID") from None
    records = _json(records_json)
    if type(records) is not list or not 1 <= len(records) <= 20:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SELECTION_INVALID")
    if snapshot.source_evidence_json is None:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_MANIFEST_MISSING")
    try:
        # This is the canonical manifest returned by the original cold parser,
        # not a second source document or a reconstructed provider response.
        manifest = json.loads(snapshot.source_evidence_json, parse_float=Decimal,
                              parse_constant=lambda _value: _unsupported())
    except (TypeError, ValueError, RecursionError):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_MANIFEST_INVALID") from None
    if (type(manifest) is not dict or manifest.get("schema_id") != SCHEMA_ID
            or manifest.get("snapshot_id") != snapshot.snapshot_id
            or manifest.get("revision_id") != snapshot.revision_id
            or manifest.get("rights_status") != "RIGHTS_UNKNOWN"
            or manifest.get("source_authenticity") != "UNVERIFIED"
            or type(manifest.get("rows")) is not list or len(manifest["rows"]) > MAX_ROWS
            or type(manifest.get("captures")) is not dict
            or type(manifest.get("bodies")) is not dict):
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_MANIFEST_INVALID")

    financial = domain == "FINANCIAL"
    basis = "FINANCIAL" if financial else price_basis
    if financial:
        from aq_next.data.baostock_observed_financials import FIELD_SOURCES as bs_fields
        units = {**_FINANCIAL_FIELD_SOURCES, **bs_fields}
    else:
        units = _EF_META
    if field not in units:
        raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_MISSING")
    unit = units[field][1]
    date_key = "period_end" if financial else "trade_date"
    expected_keys = {"value", "unit", date_key, "available_at"}
    expected_keys |= {"published_at"} if financial else {"price_basis"}
    if price_basis == "RESEARCH_ADJUSTED":
        expected_keys.add("adjustment_version")
    selected_dates = set()
    for record in records:
        if (type(record) is not dict or set(record) != expected_keys
                or any(type(value) is not str for value in record.values())):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SELECTION_INVALID")
        if record[date_key] in selected_dates:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SELECTION_INVALID")
        selected_dates.add(record[date_key])

    candidates = snapshot.financials if financial else (
        snapshot.raw_prices if price_basis == "RAW" else snapshot.research_prices
    )
    normalized_rows = {}
    for row in candidates:
        if row.instrument_id != instrument_id:
            continue
        day = (row.period_end if financial else row.trade_date).isoformat()
        if day in selected_dates:
            if day in normalized_rows:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_AMBIGUOUS")
            normalized_rows[day] = row
    entries = {}
    row_fields = set(_base_row((domain, instrument_id, "", basis), {"available_at": ""}))
    for entry in manifest["rows"]:
        if type(entry) is not dict:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
        if (entry.get("domain"), entry.get("instrument_id"), entry.get("price_basis")) != (domain, instrument_id, basis):
            continue
        day = entry.get("record_date")
        if type(day) is not str:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
        if day in selected_dates:
            if set(entry) != row_fields or day in entries:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_INVALID")
            entries[day] = entry

    checked_bodies = set()
    selected_body_bytes = 0

    def capture_metadata(capture_id, entry):
        nonlocal selected_body_bytes
        if type(capture_id) is not str or capture_id not in manifest["captures"]:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_MISSING")
        meta = manifest["captures"][capture_id]
        expected = {"provider_id", "provider_contract_id", "upstream", "instrument_id", "price_basis",
                    "clock_basis", "acquired_at_start", "acquired_at_end", "body_sha256"}
        if (type(meta) is not dict or set(meta) != expected or _hash(meta) != capture_id
                or any(meta[name] != entry[name] for name in (
                    "provider_id", "provider_contract_id", "upstream", "instrument_id", "price_basis"))
                or _time(meta["acquired_at_start"]) > _time(meta["acquired_at_end"])):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_BINDING_MISMATCH")
        if _time(meta["acquired_at_end"]) > cutoff:
            # A later local observation cannot establish knowledge at the
            # selection cutoff, even when a daily publication rule is earlier.
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AFTER_CUTOFF")
        body_hash = meta["body_sha256"]
        if type(body_hash) is not str or _SHA.fullmatch(body_hash) is None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_BODY_MISSING")
        if body_hash not in checked_bodies:
            encoded = manifest["bodies"].get(body_hash)
            if type(encoded) is not str or len(encoded) > (MAX_BODY_BYTES + 2) // 3 * 4:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_BODY_MISSING")
            try:
                body = base64.b64decode(encoded, validate=True)
            except (ValueError, UnicodeError):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_INVALID") from None
            selected_body_bytes += len(body)
            if not body or len(body) > MAX_BODY_BYTES or selected_body_bytes > MAX_TOTAL_BODY_BYTES:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_RESPONSE_LIMIT")
            if hashlib.sha256(body).hexdigest() != body_hash:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_BODY_HASH_MISMATCH")
            checked_bodies.add(body_hash)
        return dict(meta)

    projected = []
    for record in records:
        day = record[date_key]
        row, entry = normalized_rows.get(day), entries.get(day)
        if row is None or entry is None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ROW_MISSING")
        row_day = row.period_end if financial else row.trade_date
        if (row.available_at > cutoff or row_day > cutoff.date()
                or (financial and row.published_at > cutoff)):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AFTER_CUTOFF")
        value = dict(row.fields).get(field) if financial else getattr(row, field)
        if value is None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_MISSING")
        expected_record = {"value": str(value), "unit": unit, date_key: day,
                           "available_at": row.available_at.isoformat()}
        if financial:
            expected_record["published_at"] = row.published_at.isoformat()
        else:
            expected_record["price_basis"] = price_basis
            if row.basis.value != price_basis:
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH")
            if price_basis == "RESEARCH_ADJUSTED":
                expected_record["adjustment_version"] = row.adjustment_version
        if record != expected_record:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_SELECTION_MISMATCH")
        availability = entry["availability"]
        if (type(availability) is not dict
                or _time(availability.get("snapshot_available_at")) != row.available_at):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_AVAILABILITY_MISMATCH")
        field_sources = entry["field_sources"]
        if type(field_sources) is not dict or field not in field_sources:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_MISSING")
        meta = field_sources[field]
        if (type(meta) is not dict or set(meta) != {"upstream_field", "unit", "conversion"}
                or meta["unit"] != unit
                or any(type(value) is not str or not value for value in meta.values())):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIELD_SOURCES_MISMATCH")
        if entry["response_id"] is None:
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_MISSING")
        if (entry["capture_status"] != "RAW_RESPONSE_AVAILABLE"
                or entry["verification_status"] != "RAW_RESPONSE_RENORMALIZED"):
            raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_NOT_RENORMALIZED")
        capture = capture_metadata(entry["response_id"], entry)
        first = (capture_metadata(entry["first_observation_response_id"], entry)
                 if entry["first_observation_response_id"] is not None else None)
        provenance = None
        if financial:
            provenance = dict(row.provenance)
            lineage = provenance.get("field_sources")
            if type(lineage) is tuple:
                provenance["field_sources"] = {name: dict(values) for name, values in lineage}
            if provenance.get("schema") == "AQN-FINANCIAL-PROVENANCE/3":
                provenance["unverified_units"] = dict(provenance["unverified_units"])
            if (type(provenance.get("field_sources")) is not dict
                    or provenance["field_sources"].get(field) != meta
                    or provenance.get("provider_id") != entry["provider_id"]
                    or provenance.get("source") != entry["upstream"]
                    or provenance.get("raw_sha256") != capture["body_sha256"]
                    or provenance.get("row_sha256") != entry["declared_source_row_sha256"]
                    or _time(provenance.get("observed_at")) != _time(capture["acquired_at_end"])):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FINANCIAL_PROVENANCE_MISMATCH")
            first_at = _time(provenance.get("first_observed_at"))
            if first is None and first_at != _time(capture["acquired_at_end"]):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_FIRST_OBSERVATION_MISSING")
            if first is not None and first_at != _time(first["acquired_at_end"]):
                raise SnapshotSourceEvidenceError("SOURCE_EVIDENCE_CAPTURE_BINDING_MISMATCH")
        source = {name: value for name, value in entry.items() if name != "source_row_json"}
        source["field_sources"] = {field: dict(meta)}
        projected.append({"record": dict(record), "source": source, "capture": capture,
                          "first_observation_capture": first, "financial_provenance": provenance})
    return {
        "schema_id": "AQN-SNAPSHOT-MODEL-SOURCE-SELECTION/1",
        "snapshot_id": snapshot.snapshot_id, "revision_id": snapshot.revision_id,
        "content_hash": snapshot.content_hash, "instrument_id": instrument_id,
        "domain": domain, "field": field, "price_basis": price_basis, "records": projected,
    }
