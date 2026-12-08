"""Controlled checks for the bounded Eastmoney public-content parsers."""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path
from typing import Any, Callable

import pytest

from aq_next.data import eastmoney_public_content as public_content
from aq_next.data.eastmoney_public_content import (
    PublicContentError,
    parse_announcement_page,
    parse_news_page,
)


@pytest.mark.parametrize("case", ["unicode_query", "unicode_code", "unpaired_surrogate"])
def test_noncanonical_digits_and_non_utf8_json_strings_are_refused(case):
    observed = "2026-11-05T03:42:47+00:00"
    if case == "unicode_query":
        with pytest.raises(PublicContentError) as caught:
            parse_news_page(b"{}", instrument_id="CN.SH.\u0666\u0660\u0660\u0660\u0660\u0660", observed_at=observed)
        assert caught.value.code == "INVALID_ARGUMENT"
    elif case == "unicode_code":
        row = _announcement_record("AN202611050001", extra_codes=("\u0666\u0660\u0660\u0660\u0660\u0660",))
        raw = json.dumps(_announcement_payload([row], total=1)).encode()
        with pytest.raises(PublicContentError) as caught:
            parse_announcement_page(raw, instrument_id="CN.BJ.920000", observed_at=observed)
        assert caught.value.code == "MALFORMED_PAYLOAD"
    else:
        row = _news_record(1)
        row["title"] = "\ud800"
        raw = json.dumps(_news_payload([row], total=1)).encode()
        with pytest.raises(PublicContentError) as caught:
            parse_news_page(raw, instrument_id="CN.BJ.920000", observed_at=observed)
        assert caught.value.code == "MALFORMED_PAYLOAD"


def _announcement_record(
    art_code: str,
    *,
    stock_code: str = "920000",
    extra_codes: tuple[str, ...] = (),
    notice_date: str = "2026-11-03 00:00:00",
    display_time: str = "2026-11-02 17:39:05:454",
) -> dict[str, Any]:
    codes = [
        {
            "ann_type": "A,BJ",
            "inner_code": "30427548551061",
            "market_code": "0",
            "short_name": "合成北交所",
            "stock_code": stock_code,
        }
    ]
    codes.extend(
        {
            "ann_type": "A,BJ",
            "inner_code": f"extra{index}",
            "market_code": "0",
            "short_name": f"共同披露{index}",
            "stock_code": extra,
        }
        for index, extra in enumerate(extra_codes, start=1)
    )
    return {
        "art_code": art_code,
        "codes": codes,
        "columns": [
            {"column_code": "001002008", "column_name": "其他"},
            {"column_code": "001002001", "column_name": "重大事项"},
        ],
        "display_time": display_time,
        "eiTime": "2026-11-02 17:40:15:000",
        "notice_date": notice_date,
        "sort_date": "2026-11-03 12:00:00",
        "title": "合成北交所公告标题",
        "language": "0",
    }


def _announcement_payload(
    records: list[dict[str, Any]],
    *,
    total: int,
    page_index: int = 1,
    page_size: int = 10,
    success: int | bool | str = 1,
    error: str = "",
) -> dict[str, Any]:
    return {
        "success": success,
        "error": error,
        "data": {
            "list": records,
            "page_index": page_index,
            "page_size": page_size,
            "total_hits": total,
        },
    }


def _news_record(index: int, *, query_text: str = "920000") -> dict[str, Any]:
    return {
        "date": "2026-11-04 21:11:00",
        "code": f"20261104392220697{index}",
        "title": f"合成标题{index}<em>{query_text}</em>",
        "content": f"合成检索摘录{index}<em>{query_text}</em>，不是正文。",
        "mediaName": "合成媒体",
        "url": f"http://example.invalid/article/{index}",
        "image": "",
    }


def _news_payload(
    records: list[dict[str, Any]],
    *,
    total: int,
    code: int | bool = 0,
    biz_code: str = "",
) -> dict[str, Any]:
    return {
        "bizCode": biz_code,
        "bizMsg": "",
        "code": code,
        "extra": {},
        "hitsTotal": total,
        "msg": "OK",
        "result": {"cmsArticleWebOld": records},
    }


def _callback_bytes(payload: dict[str, Any], *, semicolon: bool = False) -> bytes:
    text = "aqnPublic(" + json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + ")"
    if semicolon:
        text += ";"
    return text.encode("utf-8")


def _assert_public_shape(result: dict[str, Any], *, kind: str) -> None:
    assert result["schema"] == "AQN-PUBLIC-CONTENT-OBSERVATION/1"
    assert result["kind"] == kind
    assert result["qualification"] == "UNQUALIFIED_OBSERVATION"
    assert result["source_rights"] == "UNKNOWN"
    assert result["historical_pit"] == "UNKNOWN"
    assert result["coverage"] == "UNKNOWN"
    assert result["pagination_observation"] == "OBSERVED_PAGE_ONLY"
    assert result["received_count"] == len(result["records"])


def _assert_error(call: Callable[[], Any], code: str) -> PublicContentError:
    with pytest.raises(PublicContentError) as raised:
        call()
    assert raised.value.code == code
    assert len(str(raised.value)) <= 240
    return raised.value


def test_good_announcement_and_news_observations() -> None:
    instrument_id = "CN.BJ.920000"
    observed_at = "2026-11-05T12:34:56+08:00"
    announcement_records = [
        _announcement_record("AN1", extra_codes=("920001",)),
        _announcement_record("AN2"),
        _announcement_record("AN3"),
    ]
    announcement_raw = json.dumps(
        _announcement_payload(announcement_records, total=3),
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    announcement = parse_announcement_page(
        announcement_raw,
        instrument_id=instrument_id,
        observed_at=observed_at,
        page_number=1,
        page_size=10,
    )
    _assert_public_shape(announcement, kind="ANNOUNCEMENT_METADATA")
    assert announcement["query_instrument_id"] == instrument_id
    assert announcement["observed_at"] == observed_at
    assert announcement["response_sha256"] == hashlib.sha256(announcement_raw).hexdigest()
    assert announcement["reported_total"] == 3
    assert announcement["received_count"] == 3
    first = announcement["records"][0]
    assert [code["stock_code"] for code in first["codes"]] == ["920000", "920001"]
    assert first["columns"] == [
        {"column_code": "001002008", "column_name": "其他"},
        {"column_code": "001002001", "column_name": "重大事项"},
    ]
    assert first["notice_date"] == "2026-11-03 00:00:00"
    assert first["display_time"] == "2026-11-02 17:39:05:454"
    assert first["notice_date"] != first["display_time"]
    assert first["eiTime"] == "2026-11-02 17:40:15:000"
    assert first["sort_date"] == "2026-11-03 12:00:00"
    assert first["detail_url"] == (
        "https://data.eastmoney.com/notices/detail/920000/AN1.html"
    )
    assert not {"published_at", "available_at", "body", "pdf_url"} & set(first)

    empty_announcement = parse_announcement_page(
        json.dumps(_announcement_payload([], total=0)).encode("utf-8"),
        instrument_id=instrument_id,
        observed_at=observed_at,
    )
    _assert_public_shape(empty_announcement, kind="ANNOUNCEMENT_METADATA")
    assert empty_announcement["reported_total"] == 0
    assert empty_announcement["records"] == []
    assert empty_announcement["coverage"] == "UNKNOWN"

    news_records = [_news_record(index) for index in range(10)]
    news_raw = _callback_bytes(_news_payload(news_records, total=198), semicolon=True)
    news = parse_news_page(
        news_raw,
        instrument_id=instrument_id,
        observed_at=observed_at,
        page_number=1,
        page_size=10,
    )
    _assert_public_shape(news, kind="KEYWORD_NEWS")
    assert news["payload_format"] == "AQNPUBLIC_CALLBACK"
    assert news["association"] == "KEYWORD_ONLY"
    assert news["content_kind"] == "SEARCH_EXCERPT"
    assert news["reported_total"] == 198
    assert news["received_count"] == 10
    assert news["page_size"] == 10
    assert news["response_sha256"] == hashlib.sha256(news_raw).hexdigest()
    first_news = news["records"][0]
    assert first_news["date"] == "2026-11-04 21:11:00"
    assert "<em>920000</em>" in first_news["title"]
    assert "<em>920000</em>" in first_news["content"]
    assert first_news["mediaName"] == "合成媒体"
    assert first_news["url"] == "http://example.invalid/article/0"
    assert first_news["association"] == "KEYWORD_ONLY"
    assert first_news["content_kind"] == "SEARCH_EXCERPT"
    assert not {"published_at", "available_at", "document_body", "is_complete"} & set(first_news)

    plain_payload = _news_payload([_news_record(99)], total=1)
    plain_news = parse_news_page(
        json.dumps(plain_payload, ensure_ascii=False).encode("utf-8"),
        instrument_id="CN.SH.600000",
        observed_at=observed_at,
    )
    assert plain_news["payload_format"] == "PLAIN_JSON"
    assert plain_news["reported_total"] == 1

    empty_news = parse_news_page(
        _callback_bytes(_news_payload([], total=0)),
        instrument_id=instrument_id,
        observed_at=observed_at,
    )
    _assert_public_shape(empty_news, kind="KEYWORD_NEWS")
    assert empty_news["reported_total"] == 0
    assert empty_news["records"] == []
    assert empty_news["coverage"] == "UNKNOWN"


def test_malformed_type_code_duplicate_size_and_wrapper_refusals() -> None:
    instrument_id = "CN.BJ.920000"
    observed_at = "2026-11-05T12:34:56+08:00"

    _assert_error(
        lambda: parse_announcement_page(
            b"{}",
            instrument_id="CN.SH.60000",
            observed_at=observed_at,
        ),
        "INVALID_ARGUMENT",
    )
    _assert_error(
        lambda: parse_announcement_page(
            b"{}",
            instrument_id=instrument_id,
            observed_at="2026-11-05T12:34:56",
        ),
        "INVALID_ARGUMENT",
    )
    _assert_error(
        lambda: parse_announcement_page(
            b"{}",
            instrument_id=instrument_id,
            observed_at=observed_at,
            page_number=True,
        ),
        "INVALID_ARGUMENT",
    )
    _assert_error(
        lambda: parse_announcement_page(
            b"{}",
            instrument_id=instrument_id,
            observed_at=observed_at,
            page_size=101,
        ),
        "INVALID_ARGUMENT",
    )
    _assert_error(
        lambda: parse_announcement_page(
            bytearray(b"{}"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "INVALID_RAW",
    )
    _assert_error(
        lambda: parse_announcement_page(
            b"x" * (256 * 1024 + 1),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "INVALID_RAW",
    )
    _assert_error(
        lambda: parse_news_page(
            b"\xff",
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "INVALID_RAW",
    )

    duplicate_keys = (
        b'{"success":1,"success":1,"error":"","data":{"list":[],'
        b'"page_index":1,"page_size":10,"total_hits":0}}'
    )
    _assert_error(
        lambda: parse_announcement_page(
            duplicate_keys,
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload([], total=0, success="1")
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload([], total=0, success=0)
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "SOURCE_NOT_SUCCESS",
    )
    missing_data = {"success": 1, "error": ""}
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(missing_data).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload([], total=0, page_index=2)
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "PAGINATION_MISMATCH",
    )
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload(
                    [_announcement_record("AN1"), _announcement_record("AN1")],
                    total=2,
                )
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "DUPLICATE_IDENTIFIER",
    )
    wrong_issuer = _announcement_record("AN1", stock_code="920001")
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload([wrong_issuer], total=1)
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    bad_type_record = _announcement_record("AN1")
    bad_type_record["notice_date"] = 20261103
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload([bad_type_record], total=1)
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    _assert_error(
        lambda: parse_announcement_page(
            json.dumps(
                _announcement_payload(
                    [_announcement_record("AN1")],
                    total=0,
                    page_size=1,
                    page_index=1,
                )
            ).encode("utf-8"),
            instrument_id=instrument_id,
            observed_at=observed_at,
            page_size=1,
        ),
        "PAGINATION_MISMATCH",
    )

    valid_news = _news_payload([_news_record(0)], total=1)
    leading_space = b" " + _callback_bytes(valid_news)
    _assert_error(
        lambda: parse_news_page(
            leading_space,
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    trailing_junk = _callback_bytes(valid_news) + b";x"
    _assert_error(
        lambda: parse_news_page(
            trailing_junk,
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    _assert_error(
        lambda: parse_news_page(
            b"window.aqnPublic({})",
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    _assert_error(
        lambda: parse_news_page(
            _callback_bytes(_news_payload([], total=0, code=1)),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "SOURCE_NOT_SUCCESS",
    )
    _assert_error(
        lambda: parse_news_page(
            _callback_bytes(_news_payload([], total=0, biz_code="ERR")),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "SOURCE_NOT_SUCCESS",
    )
    missing_biz_code = {"code": 0, "result": {"cmsArticleWebOld": [], "hitsTotal": 0}}
    _assert_error(
        lambda: parse_news_page(
            _callback_bytes(missing_biz_code),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )
    duplicate_news = [_news_record(1), _news_record(1)]
    _assert_error(
        lambda: parse_news_page(
            _callback_bytes(_news_payload(duplicate_news, total=2)),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "DUPLICATE_IDENTIFIER",
    )
    short_page = _news_payload([_news_record(0)], total=198)
    _assert_error(
        lambda: parse_news_page(
            _callback_bytes(short_page),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "PAGINATION_MISMATCH",
    )
    bad_article_code = _news_record(0)
    bad_article_code["code"] = "bad-id"
    _assert_error(
        lambda: parse_news_page(
            _callback_bytes(_news_payload([bad_article_code], total=1)),
            instrument_id=instrument_id,
            observed_at=observed_at,
        ),
        "MALFORMED_PAYLOAD",
    )


def test_ast_limits_and_unqualified_result_claims() -> None:
    module_path = Path(public_content.__file__)
    module_source = module_path.read_text(encoding="utf-8")
    tree = ast.parse(module_source, filename=str(module_path))

    allowed_imports = {"__future__", "datetime", "hashlib", "json", "math", "re", "typing"}
    imported_roots: set[str] = set()
    function_names: set[str] = set()
    class_names: set[str] = set()
    called_name_ids: set[str] = set()
    called_attribute_names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_roots.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_roots.add(node.module.split(".", 1)[0])
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function_names.add(node.name)
        elif isinstance(node, ast.ClassDef):
            class_names.add(node.name)
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                called_name_ids.add(node.func.id)
            elif isinstance(node.func, ast.Attribute):
                called_attribute_names.add(node.func.attr)

    assert imported_roots <= allowed_imports
    assert not ({"eval", "exec", "compile", "__import__"} & called_name_ids)
    assert "urlopen" not in called_attribute_names
    assert not ({"Source", "ProviderDisclosureBatch"} & class_names)
    assert not ({"fetch", "download", "request", "post"} & function_names)
    assert "ProviderDisclosureBatch" not in module_source
    assert "READY" not in module_source
    assert "permission" not in module_source.lower()

    observed_at = "2026-11-05T12:34:56+08:00"
    announcement = parse_announcement_page(
        json.dumps(
            _announcement_payload([_announcement_record("AN1")], total=1)
        ).encode("utf-8"),
        instrument_id="CN.BJ.920000",
        observed_at=observed_at,
    )
    news = parse_news_page(
        _callback_bytes(_news_payload([_news_record(0)], total=1)),
        instrument_id="CN.BJ.920000",
        observed_at=observed_at,
    )

    forbidden_result_keys = {
        "available_at",
        "body",
        "document_body",
        "pdf_url",
        "published_at",
        "ready",
        "permission",
    }

    def collect_keys(value: Any) -> set[str]:
        keys: set[str] = set()
        if type(value) is dict:
            keys.update(value.keys())
            for child in value.values():
                keys.update(collect_keys(child))
        elif type(value) is list:
            for child in value:
                keys.update(collect_keys(child))
        return keys

    for result in (announcement, news):
        assert not (forbidden_result_keys & collect_keys(result))
        assert result["source_rights"] == "UNKNOWN"
        assert result["historical_pit"] == "UNKNOWN"
        assert result["coverage"] == "UNKNOWN"
        assert result["qualification"] == "UNQUALIFIED_OBSERVATION"
        assert result["observed_at"] == observed_at
