"""Pins for the SZSE XLSX budget, its bounded retry, and the deadline bound.

The real SZSE workbook download needs tens of seconds (measured 40.1/41.5/52.7 s
for 545178 bytes), so the pristine fetcher gets its own budget.  Injected
fetchers are test or embedder transports and keep the original
min(page_timeout_seconds, remaining) contract with exactly one call.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

import aq_next.data.official_ashare_directory as official
from aq_next.data.official_ashare_directory import (
    FETCH_DEADLINE_SECONDS,
    OfficialAshareDirectoryProvider,
    OfficialDirectoryError,
    PAGE_TIMEOUT_SECONDS,
    SZ_XLSX_ATTEMPTS,
    SZ_XLSX_TIMEOUT_SECONDS,
)


NOW = datetime(2026, 9, 26, 3, 0, tzinfo=timezone.utc)


def _provider(*, monotonic, page_timeout_seconds=PAGE_TIMEOUT_SECONDS, deadline_seconds=60.0,
              page_size=None, sh_page_fetcher=None, sz_xlsx_fetcher=None) -> OfficialAshareDirectoryProvider:
    extra = {} if page_size is None else {"page_size": page_size}
    return OfficialAshareDirectoryProvider(
        page_timeout_seconds=page_timeout_seconds,
        **extra,
        deadline_seconds=deadline_seconds,
        clock=lambda: NOW,
        monotonic=monotonic,
        sh_page_fetcher=sh_page_fetcher,
        sz_xlsx_fetcher=sz_xlsx_fetcher,
    )


def _fail_source() -> None:
    raise OfficialDirectoryError("DIRECTORY_SOURCE_UNAVAILABLE", "SZSE")


def test_injected_constructor_fetcher_keeps_page_timeout_and_runs_once():
    """A constructor-injected fetcher is a transport, not the real download."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return b"injected-xlsx"

    provider = _provider(
        monotonic=lambda: 10.0,
        page_timeout_seconds=0.5,
        sh_page_fetcher=lambda *args: {},
        sz_xlsx_fetcher=fetch_xlsx,
    )
    assert provider._fetch_sz_xlsx_bytes(110.0) == b"injected-xlsx"
    assert timeouts == [0.5]
    assert timeouts[0] < SZ_XLSX_TIMEOUT_SECONDS


def test_instance_injected_fetcher_keeps_page_timeout_and_runs_once():
    """The pinned instance attribute keeps the old contract as well."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return b"instance-injected"

    provider = _provider(
        monotonic=lambda: 10.0,
        page_timeout_seconds=1.0,
        sh_page_fetcher=lambda *args: {},
        sz_xlsx_fetcher=lambda timeout: b"unused",
    )
    provider._sz_xlsx_fetcher = fetch_xlsx
    assert provider._fetch_sz_xlsx_bytes(110.0) == b"instance-injected"
    assert timeouts == [1.0]
    assert timeouts[0] < SZ_XLSX_TIMEOUT_SECONDS


def test_module_patched_sz_xlsx_fetcher_keeps_page_timeout_and_runs_once(monkeypatch):
    """A monkeypatched module attribute is an injected fetcher too."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return b"module-injected"

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    provider = _provider(monotonic=lambda: 10.0, page_timeout_seconds=0.5)
    assert provider._fetch_sz_xlsx_bytes(14.0) == b"module-injected"
    assert provider._fetch_sz_xlsx_bytes(10.2) == b"module-injected"
    assert timeouts == pytest.approx([0.5, 0.2])
    assert all(timeout <= 0.5 for timeout in timeouts)


def test_pristine_sz_xlsx_fetch_uses_the_measured_budget(monkeypatch):
    """The real download path gets tens of seconds, not the 4 s page timeout."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return b"real-xlsx"

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(monotonic=lambda: 1000.0)
    assert provider._fetch_sz_xlsx_bytes(1140.0) == b"real-xlsx"
    assert timeouts == [SZ_XLSX_TIMEOUT_SECONDS]
    assert SZ_XLSX_TIMEOUT_SECONDS > PAGE_TIMEOUT_SECONDS * 10
    assert FETCH_DEADLINE_SECONDS >= SZ_XLSX_ATTEMPTS * SZ_XLSX_TIMEOUT_SECONDS


def test_pristine_sz_xlsx_fetch_clamps_to_remaining_deadline(monkeypatch):
    """A short remaining window is passed through instead of the full budget."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return b"clamped-xlsx"

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(monotonic=lambda: 1000.0)
    assert provider._fetch_sz_xlsx_bytes(1030.0) == b"clamped-xlsx"
    assert timeouts == [30.0]
    assert timeouts[0] < SZ_XLSX_TIMEOUT_SECONDS


def test_pristine_sz_xlsx_retries_once_after_transient_failure(monkeypatch):
    """One transient TLS stall is retried; the second attempt publishes."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        if len(timeouts) == 1:
            raise OfficialDirectoryError("DIRECTORY_SOURCE_UNAVAILABLE", "SZSE")
        return b"recovered-xlsx"

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(monotonic=lambda: 1000.0)
    assert provider._fetch_sz_xlsx_bytes(1140.0) == b"recovered-xlsx"
    assert timeouts == [SZ_XLSX_TIMEOUT_SECONDS, SZ_XLSX_TIMEOUT_SECONDS]
    assert len(timeouts) == SZ_XLSX_ATTEMPTS


def test_pristine_sz_xlsx_exhaustion_keeps_directory_source_unavailable(monkeypatch):
    """Exhausting the bounded retries keeps the existing failure vocabulary."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        _fail_source()

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(monotonic=lambda: 1000.0)
    with pytest.raises(OfficialDirectoryError) as failure:
        provider._fetch_sz_xlsx_bytes(1140.0)
    assert failure.value.code == "DIRECTORY_SOURCE_UNAVAILABLE"
    assert len(timeouts) == SZ_XLSX_ATTEMPTS == 2


def test_pristine_sz_xlsx_does_not_start_an_attempt_that_cannot_finish(monkeypatch):
    """A retry only starts while the whole budget still fits the deadline."""
    state = {"now": 0.0}
    timeouts: list[float] = []

    def clock() -> float:
        return state["now"]

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        state["now"] += 50.0
        _fail_source()

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(monotonic=clock)
    with pytest.raises(OfficialDirectoryError) as failure:
        provider._fetch_sz_xlsx_bytes(100.0)
    assert failure.value.code == "DIRECTORY_SOURCE_UNAVAILABLE"
    assert timeouts == [SZ_XLSX_TIMEOUT_SECONDS]


def test_pristine_sz_xlsx_refuses_to_fetch_past_the_deadline(monkeypatch):
    """No attempt is made once the caller deadline is already spent."""
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return b"never"

    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(monotonic=lambda: 500.0)
    with pytest.raises(OfficialDirectoryError) as failure:
        provider._fetch_sz_xlsx_bytes(500.0)
    assert failure.value.code == "DIRECTORY_DEADLINE_EXCEEDED"
    assert timeouts == []
    with pytest.raises(OfficialDirectoryError) as failure:
        provider._fetch_sz_xlsx_bytes(480.0)
    assert failure.value.code == "DIRECTORY_DEADLINE_EXCEEDED"
    assert timeouts == []


def test_full_batch_hands_injected_sz_fetcher_the_page_timeout():
    """End to end: an injected fetcher still sees the page timeout once."""
    from test_official_ashare_directory import _provider as fixture_provider
    from test_official_ashare_directory import _valid_inputs, _xlsx

    sh_groups, sz_rows = _valid_inputs()
    timeouts: list[float] = []

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return _xlsx(sz_rows)

    provider = fixture_provider(sh_groups, sz_rows, page_size=2)
    provider._sz_xlsx_fetcher = fetch_xlsx
    directory = provider.fetch_directory()
    assert directory.complete is True
    assert timeouts == [PAGE_TIMEOUT_SECONDS]


def test_full_batch_gives_pristine_sz_fetcher_the_measured_budget(monkeypatch):
    """End to end: the real download path gets the documented budget."""
    from test_official_ashare_directory import _valid_inputs, _xlsx

    sh_groups, sz_rows = _valid_inputs()
    page_size = 2
    timeouts: list[float] = []

    def fetch_sse(stock_type: str, page: int, requested_size: int, timeout: float):
        assert requested_size == page_size
        assert 0 < timeout <= PAGE_TIMEOUT_SECONDS
        partition = "SH_MAIN_A" if stock_type == "1" else "SH_STAR_A"
        rows = sh_groups[partition]
        page_count = (len(rows) + page_size - 1) // page_size
        return {
            "result": rows[(page - 1) * page_size:page * page_size],
            "pageHelp": {
                "total": len(rows),
                "pageCount": page_count,
                "pageSize": page_size,
                "pageNo": page,
            },
        }

    def fetch_xlsx(timeout: float) -> bytes:
        timeouts.append(timeout)
        return _xlsx(sz_rows)

    monkeypatch.setattr(official, "_fetch_sse_page", fetch_sse)
    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_xlsx)
    monkeypatch.setattr(official, "_PRISTINE_SZ_XLSX_FETCHER", fetch_xlsx)
    provider = _provider(
        monotonic=lambda: 10.0,
        page_size=page_size,
        deadline_seconds=FETCH_DEADLINE_SECONDS,
    )
    directory = provider._fetch_batch_direct(10.0 + FETCH_DEADLINE_SECONDS)
    assert directory.complete is True
    assert timeouts == [SZ_XLSX_TIMEOUT_SECONDS]
