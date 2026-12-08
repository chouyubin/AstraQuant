from __future__ import annotations

from datetime import datetime, timezone
from decimal import Overflow, localcontext
import json
import subprocess
import time

import pytest

from aq_next.data import eastmoney_catalog as catalog
from aq_next.data.eastmoney_catalog import (
    EastmoneyCatalogError,
    EastmoneyAshareDirectoryProvider,
    screen_new_candidates,
)


NOW = datetime(2026, 9, 25, 5, 0, tzinfo=timezone.utc)
NOW_EPOCH = int(NOW.timestamp())


def _row(code: str, *, market: int = 0, name: str | None = None,
         price: str = "10.25", turnover: str = "1000", timestamp: int | str | None = NOW_EPOCH):
    return {
        "f12": code,
        "f13": market,
        "f14": name or f"Stock {code}",
        "f2": price,
        "f6": turnover,
        "f124": timestamp,
    }


def _provider(rows, *, page_size=100, reported_total=None):
    calls = []

    def fetch(params):
        calls.append(dict(params))
        page = int(params["pn"])
        start = (page - 1) * page_size
        return {"data": {
            "total": len(rows) if reported_total is None else reported_total,
            "diff": rows[start:start + page_size],
        }}

    provider = EastmoneyAshareDirectoryProvider(
        fetch_page=fetch,
        clock=lambda: NOW,
        page_size=page_size,
        max_symbols=10_000,
        monotonic=lambda: 100.0,
    )
    return provider, calls


def test_complete_paginated_catalog_keeps_membership_separate_from_quote_time():
    rows = [
        _row("000001", timestamp=NOW_EPOCH - 86_400),
        _row("600000", market=1, timestamp=NOW_EPOCH - 86_400),
        _row("300001", timestamp=None),
    ]
    provider, calls = _provider(rows, page_size=2)

    directory = provider.fetch_directory()

    assert directory.complete is True
    assert directory.reported_total == directory.retrieved_count == 3
    assert directory.eligible_count == 3
    assert [row.symbol for row in directory.rows] == ["000001.SZ", "300001.SZ", "600000.SH"]
    assert directory.source_as_of is None
    assert directory.observed_at == "2026-09-25T05:00:00Z"
    assert directory.rows[0].source_as_of == "2026-09-24T05:00:00Z"
    assert directory.rows[1].source_as_of is None
    assert len(calls) == 2
    assert [call["pn"] for call in calls] == ["1", "2"]
    assert all(call["fs"] == calls[0]["fs"] for call in calls)

    screen = screen_new_candidates(directory, as_of=NOW)
    assert screen.complete is True
    assert screen.candidate_symbols == ()
    assert dict(screen.exclusion_reasons) == {"QUOTE_STALE": 2, "QUOTE_TIME_UNKNOWN": 1}
    assert screen.catalog_digest == directory.digest


def test_partial_page_and_duplicate_identity_never_produce_complete_catalog():
    partial_provider, _ = _provider([_row("000001")], page_size=1, reported_total=2)
    partial = partial_provider.fetch_directory()
    assert partial.complete is False
    assert partial.retrieved_count == 1
    assert dict(partial.exclusion_reasons)["DIRECTORY_PAGE_COUNT_MISMATCH"] == 1

    duplicate_provider, _ = _provider([_row("000001"), _row("000001")], page_size=1)
    duplicate = duplicate_provider.fetch_directory()
    assert duplicate.complete is False
    assert duplicate.retrieved_count == 2
    assert dict(duplicate.exclusion_reasons)["DIRECTORY_DUPLICATE_ID"] == 1
    screen = screen_new_candidates(duplicate, as_of=NOW)
    assert screen.complete is False
    assert screen.candidate_symbols == ()
    assert dict(screen.exclusion_reasons) == {"DIRECTORY_INCOMPLETE": 1}


def test_membership_excludes_non_cash_a_board_without_making_quote_data_authoritative():
    provider, _ = _provider([_row("510300", market=1, price="-", turnover="-")])

    directory = provider.fetch_directory()

    assert directory.complete is True
    assert directory.reported_total == directory.retrieved_count == 1
    assert directory.eligible_count == 0
    assert directory.rows == ()
    assert dict(directory.exclusion_reasons) == {"UNSUPPORTED_BOARD": 1}


def test_fresh_candidates_rank_turnover_then_canonical_symbol_and_apply_cap():
    rows = [
        _row("000003", turnover="90"),
        _row("000002", turnover="100"),
        _row("000001", turnover="100"),
    ]
    provider, _ = _provider(rows, page_size=2)
    directory = provider.fetch_directory()

    screen = screen_new_candidates(directory, as_of=NOW, max_candidates=2)

    assert screen.candidate_symbols == ("000001.SZ", "000002.SZ")
    assert screen.candidate_count == 2
    assert screen.source_time_min == screen.source_time_max == "2026-09-25T05:00:00Z"


def test_page_failure_is_not_retried_or_hidden_as_a_complete_catalog():
    calls = []

    def fetch(params):
        calls.append(dict(params))
        if params["pn"] == "1":
            return {"data": {"total": 2, "diff": [_row("000001")]}}
        raise OSError("offline fixture")

    provider = EastmoneyAshareDirectoryProvider(
        fetch_page=fetch,
        clock=lambda: NOW,
        page_size=1,
        monotonic=lambda: 100.0,
    )

    try:
        provider.fetch_directory()
    except OSError as exc:
        assert str(exc) == "offline fixture"
    else:
        raise AssertionError("page failure must propagate")
    assert [call["pn"] for call in calls] == ["1", "2"]


def test_deadline_crossed_by_final_page_never_yields_complete_directory_or_screen():
    now = [0.0]

    def fetch(_params):
        now[0] = 100.0
        return {"data": {"total": 1, "diff": [_row("000001")]}}

    provider = EastmoneyAshareDirectoryProvider(
        fetch_page=fetch,
        clock=lambda: NOW,
        page_size=1,
        deadline_seconds=1.0,
        monotonic=lambda: now[0],
    )

    directory = provider.fetch_directory()

    assert directory.complete is False
    assert dict(directory.exclusion_reasons)["DIRECTORY_DEADLINE_EXCEEDED"] == 1
    screen = screen_new_candidates(directory, as_of=NOW)
    assert screen.candidate_symbols == ()
    assert dict(screen.exclusion_reasons) == {"DIRECTORY_INCOMPLETE": 1}


def test_total_must_be_an_exact_integer_and_fullwidth_digits_are_not_instruments():
    bad_total, _ = _provider([_row("000001")], reported_total=1.9)
    with pytest.raises(EastmoneyCatalogError) as total_error:
        bad_total.fetch_directory()
    assert total_error.value.code == "DIRECTORY_TOTAL_INVALID"

    unicode_provider, _ = _provider([_row("000１２３")])
    directory = unicode_provider.fetch_directory()
    assert directory.complete is True
    assert directory.eligible_count == 0
    assert dict(directory.exclusion_reasons) == {"INSTRUMENT_ID_INVALID": 1}


def test_unbounded_and_context_sensitive_decimal_values_cannot_break_screen_sorting():
    rows = [
        _row("000001", turnover="1e999999999"),
        _row("000002", turnover="100"),
        _row("000003", turnover="20"),
        _row("000004", turnover="1e-40"),
        _row("000005", turnover="9" * 65),
    ]
    provider, _ = _provider(rows)
    directory = provider.fetch_directory()
    assert directory.complete is True

    with localcontext() as context:
        context.prec = 1
        context.traps[Overflow] = True
        screen = screen_new_candidates(directory, as_of=NOW)

    assert screen.candidate_symbols == ("000002.SZ", "000003.SZ")
    assert dict(screen.exclusion_reasons) == {"QUOTE_VALUE_INVALID": 3}


def test_parent_worker_rebuilds_and_verifies_fixed_schema_result_without_network():
    directory, _ = _provider([_row("000001")])
    record = directory.fetch_directory().record()
    calls = []

    def run(command, _deadline, _environment):
        calls.append(command)
        request_path, result_path = map(__import__("pathlib").Path, command[-2:])
        assert json.loads(request_path.read_text(encoding="utf-8")) == {
            "schema": "AQN-SH-SZ-A-WORKER/1",
            "page_size": 1,
            "max_symbols": 1,
            "page_timeout_seconds": 0.1,
            "deadline_seconds": 1.0,
        }
        result_path.write_text(json.dumps({
            "schema": "AQN-SH-SZ-A-WORKER/1", "ok": True,
            "directory": record, "error_code": None,
        }), encoding="utf-8")
        return 0

    provider = EastmoneyAshareDirectoryProvider(
        clock=lambda: NOW,
        monotonic=lambda: 0.0,
        page_size=1,
        max_symbols=1,
        page_timeout_seconds=0.1,
        deadline_seconds=1.0,
        worker_process_runner=run,
    )
    rebuilt = provider.fetch_directory()
    assert rebuilt.complete is True
    assert rebuilt.digest == record["digest"]
    assert rebuilt.rows[0].source_as_of == "2026-09-25T05:00:00Z"
    assert len(calls) == 1
    assert "--aqn-internal-eastmoney-catalog-worker" in calls[0]


def test_parent_checks_absolute_deadline_after_result_reconstruction(monkeypatch):
    template, _ = _provider([_row("000001")])
    record = template.fetch_directory().record()
    now = [0.0]

    def run(command, _deadline, _environment):
        result_path = __import__("pathlib").Path(command[-1])
        result_path.write_text(json.dumps({
            "schema": "AQN-SH-SZ-A-WORKER/1", "ok": True,
            "directory": record, "error_code": None,
        }), encoding="utf-8")
        return 0

    original = catalog._directory_from_record

    def decode_after_expiry(value):
        directory = original(value)
        now[0] = 100.0
        return directory

    monkeypatch.setattr(catalog, "_directory_from_record", decode_after_expiry)
    provider = EastmoneyAshareDirectoryProvider(
        deadline_seconds=1.0,
        monotonic=lambda: now[0],
        worker_process_runner=run,
    )
    with pytest.raises(EastmoneyCatalogError) as error:
        provider.fetch_directory()
    assert error.value.code == "DIRECTORY_DEADLINE_EXCEEDED"


def test_frozen_parent_worker_uses_frozen_command_and_keeps_limits(monkeypatch):
    import sys

    template, _ = _provider([_row("000001")])
    record = template.fetch_directory().record()
    commands = []

    def run(command, _deadline, _environment):
        commands.append(command)
        request_path, result_path = map(__import__("pathlib").Path, command[-2:])
        request = json.loads(request_path.read_text(encoding="utf-8"))
        assert request["page_size"] == 2
        assert request["max_symbols"] == 10
        result_path.write_text(json.dumps({
            "schema": "AQN-SH-SZ-A-WORKER/1", "ok": True,
            "directory": record, "error_code": None,
        }), encoding="utf-8")
        return 0

    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", "AstraQuant-Next.exe")
    provider = EastmoneyAshareDirectoryProvider(
        page_size=2,
        max_symbols=10,
        monotonic=lambda: 10.0,
        deadline_seconds=5.0,
        worker_process_runner=run,
    )
    assert provider.fetch_directory().complete is True
    assert commands[0][0] == "AstraQuant-Next.exe"
    assert commands[0][1] == "--aqn-internal-eastmoney-catalog-worker"


def test_desktop_dispatches_internal_catalog_worker_before_ui_start(monkeypatch):
    import aq_next.desktop as desktop

    monkeypatch.setattr(catalog, "worker_main", lambda argv: 7)
    with pytest.raises(SystemExit) as result:
        desktop.main(["--aqn-internal-eastmoney-catalog-worker", "request", "result"])
    assert result.value.code == 7


def test_worker_deadline_uses_kill_and_reap_and_maps_to_directory_error():
    class FakeProcess:
        def __init__(self):
            self.returncode = None
            self.killed = False
            self.communicate_calls = []

        def communicate(self, timeout=None):
            self.communicate_calls.append(timeout)
            if timeout is not None:
                raise subprocess.TimeoutExpired("eastmoney-worker", timeout)
            self.returncode = -9
            return b"", b""

        def kill(self):
            self.killed = True

    process = FakeProcess()

    def run(_command, deadline, environment):
        from aq_next.data.sina_minute_worker import _run_worker_process

        _run_worker_process(
            ["eastmoney-worker"], deadline=deadline, environment=environment,
            popen_factory=lambda *_args, **_kwargs: process,
        )
        return process.returncode

    provider = EastmoneyAshareDirectoryProvider(
        clock=lambda: NOW,
        monotonic=lambda: time.monotonic(),
        deadline_seconds=30.0,
        worker_process_runner=run,
    )

    with pytest.raises(EastmoneyCatalogError) as error:
        provider.fetch_directory()
    assert error.value.code == "DIRECTORY_DEADLINE_EXCEEDED"
    assert process.killed is True
    assert len(process.communicate_calls) == 2
    assert process.communicate_calls[0] is not None
    assert process.communicate_calls[1] is None
