"""Targeted controlled checks for the new Eastmoney listing-date reader."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator

from aq_next.data.eastmoney_listing_dates import (
    CONTRACT_ID,
    ENDPOINT,
    EastmoneyListingDateProvider,
    ListingDateCapture,
    ListingDateError,
)


URL_FIELDS = "fields=f57%2Cf58%2Cf189"
START_TEXT = "2026-11-04T03:04:05.123456Z"
END_TEXT = "2026-11-04T03:04:05.654321Z"
START_AT = datetime(2026, 11, 4, 3, 4, 5, 123456, tzinfo=timezone.utc)
END_AT = datetime(2026, 11, 4, 3, 4, 5, 654321, tzinfo=timezone.utc)


def _payload(code: str, listing: object, name: str = "示例公司") -> bytes:
    body = {"rc": 0, "data": {"f57": code, "f58": name, "f189": listing}}
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _clock(*values: datetime):
    remaining = iter(values)

    def read_clock() -> datetime:
        return next(remaining)

    return read_clock


@contextmanager
def _refusal(expected: str) -> Iterator[None]:
    try:
        yield
    except ListingDateError as exc:
        assert exc.code == expected, (exc.code, expected)
    else:
        raise AssertionError(f"expected ListingDateError {expected}")


def test_sh_sz_bj_capture_urls_dates_digest_interval_facts_and_lazy_binding() -> None:
    lazy = EastmoneyListingDateProvider()
    lazy_snapshot = lazy.binding_snapshot()
    assert isinstance(lazy_snapshot, tuple)
    assert lazy_snapshot[:4] == (
        "EASTMONEY_SINGLE_STOCK_LISTING_METADATA",
        "EASTMONEY_SINGLE_STOCK_LISTING_METADATA/1",
        ENDPOINT,
        ("f57", "f58", "f189"),
    )

    cases = (
        ("CN.SH.600000", "1.600000", "600000", "20200102"),
        ("CN.SZ.000001", "0.000001", "000001", "19910114"),
        ("CN.BJ.920992", "0.920992", "920992", "20221018"),
    )
    for instrument_id, secid, code, raw_listing in cases:
        raw = _payload(code, int(raw_listing), name=f"公司{code}")
        calls: list[tuple[str, float, int]] = []

        def controlled(
            url: str,
            timeout_seconds: float,
            max_response_bytes: int,
            *,
            raw_value: bytes = raw,
            call_log: list[tuple[str, float, int]] = calls,
        ) -> bytes:
            call_log.append((url, timeout_seconds, max_response_bytes))
            return raw_value

        provider = EastmoneyListingDateProvider(
            transport=controlled,
            clock=_clock(START_AT, END_AT),
            timeout_seconds=2.25,
            max_response_bytes=4096,
            overall_deadline_seconds=4.0,
        )
        capture = provider.fetch(instrument_id)
        expected_url = (
            f"{ENDPOINT}?secid={secid}&{URL_FIELDS}&fltt=2&invt=2"
        )
        assert calls == [(expected_url, 2.25, 4096)]
        assert capture == ListingDateCapture(
            instrument_id=instrument_id,
            listing_date=f"{raw_listing[:4]}-{raw_listing[4:6]}-{raw_listing[6:]}",
            name=f"公司{code}",
            raw_bytes=raw,
            response_digest=hashlib.sha256(raw).hexdigest(),
            observed_at_start=START_TEXT,
            observed_at_end=END_TEXT,
            source_identity=f"{CONTRACT_ID}|{expected_url}",
        )
        assert capture.raw_bytes is raw
        assert capture.response_digest == hashlib.sha256(raw).hexdigest()
        assert capture.facts() == {
            "schema": "AQN-DAILY-LISTING-AGE/1",
            "instrument_id": instrument_id,
            "listing_date": f"{raw_listing[:4]}-{raw_listing[4:6]}-{raw_listing[6:]}",
            "observed_at": END_TEXT,
            "source_identity": f"{CONTRACT_ID}|{expected_url}",
            "response_digest": hashlib.sha256(raw).hexdigest(),
        }


def test_missing_invalid_mismatched_future_dates_refuse_and_binding_replacement_changes() -> None:
    fixed = datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc)
    invalid_cases = (
        ("missing", {"f57": "600000", "f58": "公司"}, "LISTING_RESPONSE_FIELDS_INVALID"),
        ("float", {"f57": "600000", "f58": "公司", "f189": 20200101.0}, "LISTING_DATE_INVALID"),
        ("calendar", {"f57": "600000", "f58": "公司", "f189": "20260230"}, "LISTING_DATE_INVALID"),
        ("mismatch", {"f57": "600001", "f58": "公司", "f189": "20200101"}, "LISTING_CODE_MISMATCH"),
        ("future", {"f57": "600000", "f58": "公司", "f189": "20990101"}, "LISTING_DATE_FUTURE"),
    )
    for label, fields, expected in invalid_cases:
        body = {"rc": 0, "data": fields}
        raw = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        provider = EastmoneyListingDateProvider(
            transport=lambda url, timeout_seconds, limit, value=raw: value,
            clock=_clock(fixed, fixed),
        )
        with _refusal(expected):
            provider.fetch("CN.SH.600000")
        assert label in {"missing", "float", "calendar", "mismatch", "future"}

    valid_raw = _payload("600000", "20200101")

    def make_same_name():
        def same_name(
            url: str,
            timeout_seconds: float,
            max_response_bytes: int,
            *,
            value: bytes = valid_raw,
        ) -> bytes:
            return value

        return same_name

    first = make_same_name()
    second = make_same_name()
    provider = EastmoneyListingDateProvider(
        transport=first,
        clock=_clock(fixed, fixed),
    )
    before = provider.binding_snapshot()
    provider._transport = second
    after = provider.binding_snapshot()
    assert first.__name__ == second.__name__ == "same_name"
    assert first is not second
    assert before != after
    assert before[7] != after[7]


def test_deadline_after_processing_read_size_and_shanghai_midnight() -> None:
    oversized_calls: list[tuple[str, float, int]] = []

    def oversized(
        url: str,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> bytes:
        oversized_calls.append((url, timeout_seconds, max_response_bytes))
        return b"x" * (max_response_bytes + 1)

    bounded = EastmoneyListingDateProvider(
        transport=oversized,
        max_response_bytes=7,
    )
    with _refusal("LISTING_RESPONSE_SIZE"):
        bounded.fetch("CN.SZ.000001")
    assert oversized_calls[0][2] == 7

    raw = _payload("600000", "20200101")
    ticks = iter((0.0, 5.1))
    late = EastmoneyListingDateProvider(
        transport=lambda url, timeout_seconds, limit, value=raw: value,
        clock=_clock(fixed := datetime(2026, 1, 2, tzinfo=timezone.utc), fixed),
        monotonic=lambda: next(ticks),
        timeout_seconds=3.0,
        overall_deadline_seconds=5.0,
    )
    with _refusal("LISTING_DEADLINE_EXCEEDED"):
        late.fetch("CN.SH.600000")

    midnight_utc = datetime(2025, 12, 31, 16, 30, tzinfo=timezone.utc)
    midnight_calls: list[tuple[str, float, int]] = []

    def midnight_transport(
        url: str,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> bytes:
        midnight_calls.append((url, timeout_seconds, max_response_bytes))
        return _payload("600000", "20260101")

    shanghai_new_year = EastmoneyListingDateProvider(
        transport=midnight_transport,
        clock=_clock(midnight_utc, midnight_utc),
    )
    capture = shanghai_new_year.fetch("CN.SH.600000")
    assert capture.listing_date == "2026-01-01"
    assert capture.observed_at_end == "2025-12-31T16:30:00.000000Z"
    assert capture.facts()["observed_at"] == "2025-12-31T16:30:00.000000Z"
    assert len(midnight_calls) == 1