"""Bounded parsers for captured Eastmoney public announcement/news pages."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime
from typing import Any

SCHEMA = "AQN-PUBLIC-CONTENT-OBSERVATION/1"
KIND_ANNOUNCEMENT_METADATA = "ANNOUNCEMENT_METADATA"
KIND_KEYWORD_NEWS = "KEYWORD_NEWS"
QUALIFICATION = "UNQUALIFIED_OBSERVATION"
UNKNOWN = "UNKNOWN"
PAGINATION_OBSERVATION = "OBSERVED_PAGE_ONLY"
NEWS_ASSOCIATION = "KEYWORD_ONLY"
NEWS_CONTENT_KIND = "SEARCH_EXCERPT"
FORMAT_AQNPUBLIC_CALLBACK = "AQNPUBLIC_CALLBACK"
FORMAT_PLAIN_JSON = "PLAIN_JSON"

ERROR_CODES = frozenset(
    {
        "INVALID_ARGUMENT",
        "INVALID_RAW",
        "MALFORMED_PAYLOAD",
        "SOURCE_NOT_SUCCESS",
        "PAGINATION_MISMATCH",
        "DUPLICATE_IDENTIFIER",
        "RECORD_LIMIT",
    }
)

_MAX_RAW_BYTES = 256 * 1024
_MIN_PAGE_NUMBER = 1
_MAX_PAGE_NUMBER = 10
_MIN_PAGE_SIZE = 1
_MAX_PAGE_SIZE = 100
_MAX_OBSERVED_AT_CHARS = 128
_MAX_ID_CHARS = 64
_MAX_TIME_CHARS = 128
_MAX_LABEL_CHARS = 1024
_MAX_TEXT_CHARS = 16_384
_MAX_URL_CHARS = 4096
_MAX_JSON_DEPTH = 64

_INSTRUMENT_ID_RE = re.compile(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}")
_STOCK_CODE_RE = re.compile(r"[0-9]{6}")
_ALNUM_ID_RE = re.compile(r"[A-Za-z0-9]+")
_AQNPUBLIC_PREFIX = "aqnPublic("


class PublicContentError(ValueError):
    """Public parser failure with a stable, bounded error code."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


class _DuplicateJsonKey(ValueError):
    pass


class _InvalidJsonConstant(ValueError):
    pass


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateJsonKey
        result[key] = value
    return result


def _reject_non_finite_constant(_value: str) -> None:
    raise _InvalidJsonConstant


def _ensure_finite_json(value: Any, depth: int = 0) -> None:
    if depth > _MAX_JSON_DEPTH:
        raise PublicContentError("MALFORMED_PAYLOAD", "JSON nesting is too deep")
    if type(value) is float and not math.isfinite(value):
        raise PublicContentError("MALFORMED_PAYLOAD", "JSON number is not finite")
    if type(value) is str:
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise PublicContentError("MALFORMED_PAYLOAD", "JSON string is not valid UTF-8") from exc
    if type(value) is dict:
        for key, child in value.items():
            _ensure_finite_json(key, depth + 1)
            _ensure_finite_json(child, depth + 1)
    elif type(value) is list:
        for child in value:
            _ensure_finite_json(child, depth + 1)


def _decode_utf8(raw: bytes) -> str:
    if type(raw) is not bytes:
        raise PublicContentError("INVALID_RAW", "raw input must be bytes")
    if len(raw) == 0:
        raise PublicContentError("INVALID_RAW", "raw input must not be empty")
    if len(raw) > _MAX_RAW_BYTES:
        raise PublicContentError("INVALID_RAW", "raw input exceeds 256 KiB")
    try:
        return raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise PublicContentError("INVALID_RAW", "raw input is not valid UTF-8") from exc


def _loads_json_object(text: str) -> dict[str, Any]:
    try:
        value = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_non_finite_constant,
        )
    except (_DuplicateJsonKey, _InvalidJsonConstant, json.JSONDecodeError, RecursionError, ValueError) as exc:
        raise PublicContentError("MALFORMED_PAYLOAD", "payload is not finite UTF-8 JSON") from exc
    if type(value) is not dict:
        raise PublicContentError("MALFORMED_PAYLOAD", "payload must be a JSON object")
    _ensure_finite_json(value)
    return value


def _exact_int(
    value: Any,
    *,
    minimum: int,
    maximum: int | None,
    error_code: str,
) -> int:
    if type(value) is not int:
        raise PublicContentError(error_code, "integer field has the wrong type")
    if value < minimum or (maximum is not None and value > maximum):
        raise PublicContentError(error_code, "integer field is out of range")
    return value


def _required_string(
    container: dict[str, Any],
    key: str,
    *,
    max_chars: int,
    allow_empty: bool = False,
) -> str:
    if key not in container:
        raise PublicContentError("MALFORMED_PAYLOAD", "required string field is missing")
    value = container[key]
    if type(value) is not str:
        raise PublicContentError("MALFORMED_PAYLOAD", "string field has the wrong type")
    if len(value) > max_chars:
        raise PublicContentError("MALFORMED_PAYLOAD", "string field exceeds its bound")
    if not allow_empty and value == "":
        raise PublicContentError("MALFORMED_PAYLOAD", "required string field is empty")
    return value


def _optional_string(container: dict[str, Any], key: str, *, max_chars: int) -> str | None:
    if key not in container:
        return None
    value = container[key]
    if type(value) is not str:
        raise PublicContentError("MALFORMED_PAYLOAD", "string field has the wrong type")
    if len(value) > max_chars:
        raise PublicContentError("MALFORMED_PAYLOAD", "string field exceeds its bound")
    return value


def _validate_identifier(value: str, *, field: str) -> str:
    if len(value) > _MAX_ID_CHARS or _ALNUM_ID_RE.fullmatch(value) is None:
        raise PublicContentError("MALFORMED_PAYLOAD", f"{field} must be bounded alphanumeric text")
    return value


def _validate_query_arguments(
    instrument_id: str,
    observed_at: str,
    page_number: int,
    page_size: int,
) -> str:
    if type(instrument_id) is not str or _INSTRUMENT_ID_RE.fullmatch(instrument_id) is None:
        raise PublicContentError("INVALID_ARGUMENT", "instrument_id is not canonical CN.SH/SZ/BJ")
    if type(observed_at) is not str or len(observed_at) > _MAX_OBSERVED_AT_CHARS:
        raise PublicContentError("INVALID_ARGUMENT", "observed_at must be a bounded ISO string")
    if observed_at.startswith((" ", "\t", "\r", "\n")) or observed_at.endswith((" ", "\t", "\r", "\n")):
        raise PublicContentError("INVALID_ARGUMENT", "observed_at must not have edge whitespace")
    iso_text = observed_at[:-1] + "+00:00" if observed_at.endswith("Z") else observed_at
    try:
        parsed_observed_at = datetime.fromisoformat(iso_text)
    except ValueError as exc:
        raise PublicContentError("INVALID_ARGUMENT", "observed_at is not ISO-8601") from exc
    if parsed_observed_at.tzinfo is None or parsed_observed_at.utcoffset() is None:
        raise PublicContentError("INVALID_ARGUMENT", "observed_at must include a timezone")
    _exact_int(
        page_number,
        minimum=_MIN_PAGE_NUMBER,
        maximum=_MAX_PAGE_NUMBER,
        error_code="INVALID_ARGUMENT",
    )
    _exact_int(
        page_size,
        minimum=_MIN_PAGE_SIZE,
        maximum=_MAX_PAGE_SIZE,
        error_code="INVALID_ARGUMENT",
    )
    return instrument_id.rsplit(".", 1)[1]


def _expected_received(total: int, page_number: int, page_size: int) -> int:
    offset = (page_number - 1) * page_size
    return max(0, min(page_size, total - offset))


def _check_page_counts(
    received_count: int,
    reported_total: int,
    page_number: int,
    page_size: int,
) -> None:
    if reported_total < received_count:
        raise PublicContentError("PAGINATION_MISMATCH", "reported total is below received count")
    expected = _expected_received(reported_total, page_number, page_size)
    if received_count != expected:
        raise PublicContentError("PAGINATION_MISMATCH", "page list count does not match pagination")


def _base_result(
    *,
    kind: str,
    instrument_id: str,
    observed_at: str,
    raw: bytes,
    page_number: int,
    page_size: int,
    reported_total: int,
    records: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "schema": SCHEMA,
        "kind": kind,
        "query_instrument_id": instrument_id,
        "observed_at": observed_at,
        "response_sha256": hashlib.sha256(raw).hexdigest(),
        "page_number": page_number,
        "page_size": page_size,
        "reported_total": reported_total,
        "received_count": len(records),
        "records": records,
        "qualification": QUALIFICATION,
        "source_rights": UNKNOWN,
        "historical_pit": UNKNOWN,
        "coverage": UNKNOWN,
        "pagination_observation": PAGINATION_OBSERVATION,
    }


def _announcement_code(entry: Any) -> dict[str, Any]:
    if type(entry) is not dict:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement code entry must be an object")
    stock_code = _required_string(entry, "stock_code", max_chars=6)
    if _STOCK_CODE_RE.fullmatch(stock_code) is None:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement stock_code must be six digits")
    mapped: dict[str, Any] = {"stock_code": stock_code}
    for key in ("ann_type", "inner_code", "market_code", "short_name"):
        value = _optional_string(entry, key, max_chars=_MAX_LABEL_CHARS)
        if value is not None:
            mapped[key] = value
    return mapped


def _announcement_columns(entry: Any) -> list[dict[str, str]]:
    if type(entry) is not list:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement columns must be a list")
    columns: list[dict[str, str]] = []
    for column in entry:
        if type(column) is not dict:
            raise PublicContentError("MALFORMED_PAYLOAD", "announcement column must be an object")
        column_code = _required_string(column, "column_code", max_chars=_MAX_LABEL_CHARS)
        column_name = _required_string(column, "column_name", max_chars=_MAX_LABEL_CHARS)
        columns.append({"column_code": column_code, "column_name": column_name})
    return columns


def _announcement_record(
    entry: Any,
    *,
    query_stock_code: str,
    seen_art_codes: set[str],
) -> dict[str, Any]:
    if type(entry) is not dict:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement record must be an object")

    art_code = _required_string(entry, "art_code", max_chars=_MAX_ID_CHARS)
    _validate_identifier(art_code, field="art_code")
    if art_code in seen_art_codes:
        raise PublicContentError("DUPLICATE_IDENTIFIER", "announcement art_code is duplicated")
    seen_art_codes.add(art_code)

    title = _required_string(entry, "title", max_chars=_MAX_TEXT_CHARS)
    notice_date = _required_string(entry, "notice_date", max_chars=_MAX_TIME_CHARS)
    display_time = _required_string(entry, "display_time", max_chars=_MAX_TIME_CHARS)
    ei_time = _required_string(entry, "eiTime", max_chars=_MAX_TIME_CHARS)
    sort_date = _required_string(entry, "sort_date", max_chars=_MAX_TIME_CHARS)

    raw_codes = entry.get("codes")
    if type(raw_codes) is not list or not raw_codes:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement codes must be a nonempty list")
    codes: list[dict[str, Any]] = []
    seen_stock_codes: set[str] = set()
    for raw_code in raw_codes:
        code = _announcement_code(raw_code)
        stock_code = code["stock_code"]
        if stock_code in seen_stock_codes:
            raise PublicContentError("DUPLICATE_IDENTIFIER", "announcement stock_code is duplicated")
        seen_stock_codes.add(stock_code)
        codes.append(code)
    if query_stock_code not in seen_stock_codes:
        raise PublicContentError(
            "MALFORMED_PAYLOAD",
            "announcement record does not include the query stock code",
        )

    columns = _announcement_columns(entry.get("columns"))
    return {
        "art_code": art_code,
        "codes": codes,
        "columns": columns,
        "title": title,
        "notice_date": notice_date,
        "display_time": display_time,
        "eiTime": ei_time,
        "sort_date": sort_date,
        "detail_url": (
            "https://data.eastmoney.com/notices/detail/"
            f"{query_stock_code}/{art_code}.html"
        ),
    }


def parse_announcement_page(
    raw: bytes,
    *,
    instrument_id: str,
    observed_at: str,
    page_number: int = 1,
    page_size: int = 10,
) -> dict[str, Any]:
    """Parse one bounded Eastmoney announcement metadata page."""
    query_stock_code = _validate_query_arguments(
        instrument_id,
        observed_at,
        page_number,
        page_size,
    )
    text = _decode_utf8(raw)
    payload = _loads_json_object(text)

    if "success" not in payload:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement success field is missing")
    success = payload["success"]
    if type(success) is not int:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement success has the wrong type")
    if success != 1:
        raise PublicContentError("SOURCE_NOT_SUCCESS", "announcement source was not successful")

    if "error" not in payload:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement error field is missing")
    error = payload["error"]
    if type(error) is not str:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement error has the wrong type")
    if error != "":
        raise PublicContentError("SOURCE_NOT_SUCCESS", "announcement source reported an error")

    data = payload.get("data")
    if type(data) is not dict:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement data must be an object")
    for key in ("list", "page_index", "page_size", "total_hits"):
        if key not in data:
            raise PublicContentError("MALFORMED_PAYLOAD", "announcement pagination field is missing")

    source_page_index = _exact_int(
        data["page_index"],
        minimum=1,
        maximum=None,
        error_code="MALFORMED_PAYLOAD",
    )
    source_page_size = _exact_int(
        data["page_size"],
        minimum=1,
        maximum=None,
        error_code="MALFORMED_PAYLOAD",
    )
    if source_page_index != page_number or source_page_size != page_size:
        raise PublicContentError("PAGINATION_MISMATCH", "announcement page echo does not match query")

    reported_total = _exact_int(
        data["total_hits"],
        minimum=0,
        maximum=None,
        error_code="MALFORMED_PAYLOAD",
    )
    raw_records = data["list"]
    if type(raw_records) is not list:
        raise PublicContentError("MALFORMED_PAYLOAD", "announcement list must be a list")
    if len(raw_records) > page_size or len(raw_records) > _MAX_PAGE_SIZE:
        raise PublicContentError("RECORD_LIMIT", "announcement page exceeds its record bound")
    _check_page_counts(len(raw_records), reported_total, page_number, page_size)

    records: list[dict[str, Any]] = []
    seen_art_codes: set[str] = set()
    for raw_record in raw_records:
        records.append(
            _announcement_record(
                raw_record,
                query_stock_code=query_stock_code,
                seen_art_codes=seen_art_codes,
            )
        )

    return _base_result(
        kind=KIND_ANNOUNCEMENT_METADATA,
        instrument_id=instrument_id,
        observed_at=observed_at,
        raw=raw,
        page_number=page_number,
        page_size=page_size,
        reported_total=reported_total,
        records=records,
    )


def _news_payload(text: str) -> tuple[dict[str, Any], str]:
    if text.startswith(_AQNPUBLIC_PREFIX):
        if text.endswith(");"):
            json_text = text[len(_AQNPUBLIC_PREFIX) : -2]
        elif text.endswith(")"):
            json_text = text[len(_AQNPUBLIC_PREFIX) : -1]
        else:
            raise PublicContentError("MALFORMED_PAYLOAD", "news callback wrapper is not anchored")
        return _loads_json_object(json_text), FORMAT_AQNPUBLIC_CALLBACK
    if text.startswith("{"):
        return _loads_json_object(text), FORMAT_PLAIN_JSON
    raise PublicContentError("MALFORMED_PAYLOAD", "news payload format is not supported")


def _news_record(
    entry: Any,
    *,
    seen_codes: set[str],
) -> dict[str, Any]:
    if type(entry) is not dict:
        raise PublicContentError("MALFORMED_PAYLOAD", "news record must be an object")

    code = _required_string(entry, "code", max_chars=_MAX_ID_CHARS)
    _validate_identifier(code, field="news code")
    if code in seen_codes:
        raise PublicContentError("DUPLICATE_IDENTIFIER", "news article code is duplicated")
    seen_codes.add(code)

    date = _required_string(entry, "date", max_chars=_MAX_TIME_CHARS)
    title = _required_string(entry, "title", max_chars=_MAX_TEXT_CHARS)
    content = _required_string(
        entry,
        "content",
        max_chars=_MAX_TEXT_CHARS,
        allow_empty=True,
    )
    media_name = _required_string(
        entry,
        "mediaName",
        max_chars=_MAX_LABEL_CHARS,
        allow_empty=True,
    )
    url = _required_string(entry, "url", max_chars=_MAX_URL_CHARS, allow_empty=True)
    image = _required_string(entry, "image", max_chars=_MAX_URL_CHARS, allow_empty=True)

    return {
        "code": code,
        "date": date,
        "title": title,
        "content": content,
        "mediaName": media_name,
        "url": url,
        "image": image,
        "association": NEWS_ASSOCIATION,
        "content_kind": NEWS_CONTENT_KIND,
    }


def parse_news_page(
    raw: bytes,
    *,
    instrument_id: str,
    observed_at: str,
    page_number: int = 1,
    page_size: int = 10,
) -> dict[str, Any]:
    """Parse one bounded Eastmoney keyword-news observation page."""
    _validate_query_arguments(
        instrument_id,
        observed_at,
        page_number,
        page_size,
    )
    text = _decode_utf8(raw)
    payload, payload_format = _news_payload(text)

    if "code" not in payload:
        raise PublicContentError("MALFORMED_PAYLOAD", "news code field is missing")
    code = payload["code"]
    if type(code) is not int:
        raise PublicContentError("MALFORMED_PAYLOAD", "news code has the wrong type")
    if code != 0:
        raise PublicContentError("SOURCE_NOT_SUCCESS", "news source was not successful")

    if "bizCode" not in payload:
        raise PublicContentError("MALFORMED_PAYLOAD", "news bizCode field is missing")
    biz_code = payload["bizCode"]
    if type(biz_code) is not str:
        raise PublicContentError("MALFORMED_PAYLOAD", "news bizCode has the wrong type")
    if biz_code != "":
        raise PublicContentError("SOURCE_NOT_SUCCESS", "news source reported a bizCode error")

    if "hitsTotal" not in payload:
        raise PublicContentError("MALFORMED_PAYLOAD", "news hitsTotal field is missing")
    reported_total = _exact_int(
        payload["hitsTotal"],
        minimum=0,
        maximum=None,
        error_code="MALFORMED_PAYLOAD",
    )

    result = payload.get("result")
    if type(result) is not dict:
        raise PublicContentError("MALFORMED_PAYLOAD", "news result must be an object")
    if "cmsArticleWebOld" not in result:
        raise PublicContentError("MALFORMED_PAYLOAD", "news result field is missing")
    raw_records = result["cmsArticleWebOld"]
    if type(raw_records) is not list:
        raise PublicContentError("MALFORMED_PAYLOAD", "news article list must be a list")
    if len(raw_records) > page_size or len(raw_records) > _MAX_PAGE_SIZE:
        raise PublicContentError("RECORD_LIMIT", "news page exceeds its record bound")
    _check_page_counts(len(raw_records), reported_total, page_number, page_size)

    records: list[dict[str, Any]] = []
    seen_codes: set[str] = set()
    for raw_record in raw_records:
        records.append(_news_record(raw_record, seen_codes=seen_codes))

    observation = _base_result(
        kind=KIND_KEYWORD_NEWS,
        instrument_id=instrument_id,
        observed_at=observed_at,
        raw=raw,
        page_number=page_number,
        page_size=page_size,
        reported_total=reported_total,
        records=records,
    )
    observation["payload_format"] = payload_format
    observation["association"] = NEWS_ASSOCIATION
    observation["content_kind"] = NEWS_CONTENT_KIND
    return observation
