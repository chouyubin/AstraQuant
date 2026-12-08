"""Controlled official BSE contract tests; no network or SOURCE qualification."""

from datetime import datetime, timedelta
import hashlib
import json
from urllib.parse import parse_qs

import pytest

import aq_next.data.official_bse_directory as bse


NOW = datetime.fromisoformat("2026-11-15T00:05:00.123456+08:00")


def _row(code="920000", *, listed="20201223"):
    return {"xxzqdm": code, "xxzqjc": "受控目录公司", "fxssrq": listed,
            "xxgprq": "19990101", "xxzqjb": "T", "xxfcbj": "2"}


def _page(number=0, *, total=3, size=2, rows=None):
    pages = (total + size - 1) // size
    if rows is None:
        rows = [_row(f"{920000 + index:06d}")
                for index in range(number * size, min(total, (number + 1) * size))]
    return {"number": number, "numberOfElements": len(rows), "size": size,
            "totalElements": total, "totalPages": pages, "content": rows,
            "firstPage": number == 0, "lastPage": number == pages - 1, "sort": None}


def _raw(page):
    return b"null(" + json.dumps([page], ensure_ascii=True, separators=(",", ":")).encode() + b")"


def _provider(pages=None, *, calls=None, **kwargs):
    if pages is None:
        pages = [_raw(_page(0)), _raw(_page(1))]
    if calls is None:
        calls = []

    def fetch(page, timeout):
        calls.append((page, timeout))
        value = pages[page]
        if isinstance(value, Exception):
            raise value
        return value

    return bse.OfficialBseDirectoryProvider(
        page_fetcher=fetch, clock=kwargs.pop("clock", lambda: NOW),
        monotonic=kwargs.pop("monotonic", lambda: 100.0), **kwargs,
    )


def test_complete_observed_pages_preserve_raw_identity_and_official_date_semantics():
    calls = []
    source = _provider(calls=calls)
    assert calls == []  # construction and binding are pure reads
    assert source.binding_snapshot() == source.binding_snapshot()
    result = source.fetch_directory()
    assert calls == [(0, 8.0), (1, 8.0)]
    assert result.partition.provider_id == bse.PROVIDER_ID
    assert result.partition.query_identity == bse.QUERY_IDENTITY
    assert result.partition.reported_total == result.partition.retrieved_count == 3
    assert result.partition.eligible_count == 3 and result.partition.excluded_count == 0
    assert bse.LISTING_DATE_NOTE in result.partition.coverage_basis
    assert [row.symbol for row in result.rows] == ["920000.BJ", "920001.BJ", "920002.BJ"]
    assert all(row.listing_date == "2020-12-23" and row.source_as_of is None
               and row.last_price is None and row.turnover is None for row in result.rows)
    assert result.observed_at_end == "2026-11-14T16:05:00.123456Z"
    for page, capture in enumerate(result.captures):
        assert capture.page_number == page and capture.raw_bytes == _raw(_page(page))
        assert capture.sha256 == hashlib.sha256(capture.raw_bytes).hexdigest()
    assert len(result.digest) == 64


@pytest.mark.parametrize("patch", [
    {"number": True}, {"number": 1}, {"numberOfElements": 1},
    {"size": 0}, {"totalPages": 3}, {"firstPage": 1}, {"lastPage": True},
])
def test_malformed_page_counts_and_flags_fail_before_next_request(patch):
    calls = []
    source = _provider([_raw({**_page(), **patch})], calls=calls)
    with pytest.raises(bse.OfficialBseDirectoryError, match="pagination_invalid"):
        source.fetch_directory()
    assert len(calls) == 1


@pytest.mark.parametrize("second,code", [
    (_page(1, total=4), "pagination_changed"),
    (_page(1, rows=[_row("920000")]), "duplicate_or_unordered_member"),
    (_page(1, rows=[]), "pagination_invalid"),
])
def test_later_page_drift_duplicate_or_short_page_never_publishes_subset(second, code):
    calls = []
    with pytest.raises(bse.OfficialBseDirectoryError, match=code):
        _provider([_raw(_page()), _raw(second)], calls=calls).fetch_directory()
    assert [page for page, _ in calls] == [0, 1]


@pytest.mark.parametrize("patch,code", [
    ({"fxssrq": None}, "listing_date_invalid"),
    ({"fxssrq": 20201223}, "listing_date_invalid"),
    ({"fxssrq": "20260230"}, "listing_date_invalid"),
    ({"fxssrq": "20261116"}, "listing_date_invalid"),
    ({"xxzqdm": "９２００００"}, "row_invalid"),
    ({"xxfcbj": "1"}, "row_invalid"),
    ({"xxzqjc": "\ud800"}, "row_invalid"),
])
def test_invalid_member_fails_entire_directory_without_date_fallback(patch, code):
    page = _page(total=1, rows=[{**_row(), **patch}])
    with pytest.raises(bse.OfficialBseDirectoryError, match=code):
        _provider([_raw(page)]).fetch_directory()


def test_listing_date_uses_current_shanghai_day_not_utc_day():
    result = _provider([_raw(_page(total=1, rows=[_row(listed="20261115")]))]).fetch_directory()
    assert result.rows[0].listing_date == "2026-11-15"


@pytest.mark.parametrize("raw", [
    b"<html>200 OK</html>", b'callback([{}])',
    b'null([{"number":0,"number":0}])', b'null([{"number":NaN}])',
])
def test_http_success_text_or_ambiguous_json_is_not_directory_success(raw):
    with pytest.raises(bse.OfficialBseDirectoryError, match="response_invalid"):
        _provider([raw]).fetch_directory()


@pytest.mark.parametrize("kwargs", [
    {"request_timeout": float("nan")}, {"overall_deadline_seconds": float("inf")},
    {"max_pages": True}, {"request_timeout": 0}, {"total_read_limit": 8 * 1024 * 1024 + 1},
])
def test_invalid_bound_configuration_is_rejected_before_network(kwargs):
    with pytest.raises(bse.OfficialBseDirectoryError, match="configuration_invalid"):
        bse.OfficialBseDirectoryProvider(**kwargs)


def test_pages_and_total_bytes_have_independent_hard_limits():
    calls = []
    with pytest.raises(bse.OfficialBseDirectoryError, match="pagination_limit"):
        _provider(calls=calls, max_pages=1).fetch_directory()
    assert len(calls) == 1
    with pytest.raises(bse.OfficialBseDirectoryError, match="response_size_limit"):
        _provider(total_read_limit=len(_raw(_page()))).fetch_directory()
    with pytest.raises(bse.OfficialBseDirectoryError, match="response_size_limit"):
        _provider(read_limit=32).fetch_directory()


def test_failure_is_not_retried_and_does_not_return_previous_page():
    calls = []
    with pytest.raises(bse.OfficialBseDirectoryError) as error:
        _provider([_raw(_page()), OSError("controlled upstream failure")], calls=calls).fetch_directory()
    assert str(error.value) == "official_bse_directory_error:fetch_failed"
    assert [page for page, _ in calls] == [0, 1]


def test_shared_deadline_reduces_second_timeout_and_checks_final_digest(monkeypatch):
    ticks, calls = [100.0], []

    def fetch(page, timeout):
        calls.append((page, timeout))
        ticks[0] += 0.75
        return _raw(_page(page))

    source = bse.OfficialBseDirectoryProvider(
        page_fetcher=fetch, monotonic=lambda: ticks[0], clock=lambda: NOW,
        request_timeout=1.0, overall_deadline_seconds=1.0,
    )
    with pytest.raises(bse.OfficialBseDirectoryError, match="deadline_exceeded"):
        source.fetch_directory()
    assert calls == [(0, 1.0), (1, 0.25)]
    ticks[0] = 100.0
    source = _provider(monotonic=lambda: ticks[0])
    original_digest = bse._snapshot_digest

    def late_digest(*args):
        digest = original_digest(*args)
        ticks[0] += 121
        return digest

    monkeypatch.setattr(bse, "_snapshot_digest", late_digest)
    with pytest.raises(bse.OfficialBseDirectoryError, match="deadline_exceeded"):
        source.fetch_directory()


def test_wall_clock_rollback_refuses_publication():
    instants = iter((NOW, NOW, NOW - timedelta(seconds=1)))
    with pytest.raises(bse.OfficialBseDirectoryError, match="clock_rollback"):
        _provider(clock=lambda: next(instants)).fetch_directory()


def test_default_post_transport_is_fixed_bounded_and_closes_response(monkeypatch):
    from io import BytesIO

    raw = _raw(_page(total=1))
    seen = []

    class Response(BytesIO):
        status = 200
        headers = {"Content-Length": str(len(raw)), "Content-Type": "text/html;charset=utf-8"}

        def geturl(self):
            return bse.LIST_ENDPOINT

    response = Response(raw)

    class Opener:
        def open(self, request, *, timeout):
            seen.append((request, timeout))
            return response

    def opener(handler):
        assert handler.redirect_request(None, None, 302, None, None, "https://example.invalid") is None
        return Opener()

    monkeypatch.setattr(bse, "build_opener", opener)
    source = bse.OfficialBseDirectoryProvider(clock=lambda: NOW, monotonic=lambda: 100.0)
    assert source.fetch_directory().partition.retrieved_count == 1
    assert response.closed and len(seen) == 1
    request, timeout = seen[0]
    assert request.full_url == bse.LIST_ENDPOINT and request.get_method() == "POST"
    assert request.get_header("User-agent") == "AstraQuant-PersonalResearch/1.0"
    assert timeout == 8.0
    assert parse_qs(request.data.decode(), keep_blank_values=True) == {
        "page": ["0"], "typejb": ["T"], "xxfcbj[]": ["2"], "xxzqdm": [""],
        "sortfield": ["xxzqdm"], "sorttype": ["asc"],
    }
