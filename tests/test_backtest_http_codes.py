"""B9: web.py precise HTTP status mapping for the backtest refusal codes.

Every assertion here goes over the REAL HTTP boundary (status line + JSON
body), reusing the "serving" context manager from
tests/test_workbench_http.py -- the same ThreadingHTTPServer +
handler_for_workbench wiring the product uses, with one bound workbench
and CSRF token.  A direct Workbench.execute call would only prove the
workbench mapping, not the web.py except-branch status codes this task
delivers, so the socket boundary is the point.

The backtest fixtures are the B6 synthetic ones, imported unchanged from
tests/test_backtest_workbench.py: a GRADE_SYNTHETIC_TEST calendar, an
in-memory efinance-shaped transport (no network), the deterministic
zero-cost HOLD stub (no price, signal or model capability is fabricated),
and a tmp_path-local data root -- data/profile is never touched.

One deliberate 409 substitution (reported to the orchestrator): the PLAN
word list maps BACKTEST_RUN_TERMINAL to 409, but that code is only ever
raised inside BacktestRunner.run (backtest_runner.py L884-889), which is
called exclusively by the workbench background drive thread (workbench.py
_backtest_drive) whose exceptions land in the registry and are never
re-raised on any HTTP path -- so no HTTP request can observe
BACKTEST_RUN_TERMINAL.  Per the task brief ("409 (dui zhong tai yun xing
chong fu ti jiao ... ; huo RUNNING shi report -> BACKTEST_RUN_NOT_REPORTABLE,
xuan ke shi xian zhe)") this file asserts the achievable 409:
backtest_report on a RUNNING run -> 409 BACKTEST_RUN_NOT_REPORTABLE
(runner.report L1362-1364).
"""

from __future__ import annotations

import json
import time
from urllib.error import HTTPError

import pytest

from test_backtest_workbench import (
    make_workbench,
    patched_replay_transport,
    run_payload,
    stub_budget_factory,  # noqa: F401  (pytest fixture, imported on purpose)
)
from test_workbench_http import serving


def _expect_http(action, payload, *, status, code=None, subcode=None):
    """Assert one POST /api/workbench/<action> maps to one HTTP status."""

    def call(request):
        with pytest.raises(HTTPError) as error:
            request(action, payload)
        assert error.value.code == status, json.load(error.value)
        body = json.load(error.value)
        assert isinstance(body, dict) and "error" in body
        if code is not None:
            assert body.get("code") == code, body
            assert code in body["error"], body
        if subcode is not None:
            assert body.get("subcode") == subcode, body
        return body

    return call


def _wait_for_terminal(request, backtest_id, timeout=120.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = request("backtest_status", {"backtest_id": backtest_id})
        if state["status"] in {"STOPPED", "COMPLETED", "FAILED"}:
            return state
        time.sleep(0.05)
    raise AssertionError(f"backtest {backtest_id} did not reach a terminal state")


# ---------------------------------------------------------------------------
# 400: BACKTEST_REQUEST_INVALID (subcodes verbatim) / REPLAY_CLOCK_SPEED_INVALID
# ---------------------------------------------------------------------------


def test_backtest_request_invalid_maps_to_400(tmp_path, monkeypatch):
    bench = make_workbench(tmp_path, monkeypatch)
    payload = run_payload(symbols=["002023.SZ"], clock_speed=600)
    runner = bench._backtest_runner()
    for provider_id in ("EFINANCE", "AKSHARE", "TUSHARE", "IFIND"):
        assert runner.validate_request(**payload, data_binding_id=provider_id) == {
            **payload, "symbols": ("002023.SZ",), "data_binding_id": provider_id,
        }
    with serving(bench) as (request, _, _):
        _expect_http(
            "backtest_run", {**payload, "data_binding_id": "TICKFLOW"},
            status=400, code="BACKTEST_REQUEST_INVALID", subcode="UNSUPPORTED_HISTORY_SOURCE",
        )(request)
        _expect_http(
            "backtest_run", run_payload(symbols=["INVALID"], data_binding_id="EFINANCE"),
            status=400, code="BACKTEST_REQUEST_INVALID", subcode="INVALID_SYMBOLS",
        )(request)
        _expect_http(
            "backtest_run", run_payload(end_date="2026-12-31"),
            status=400, code="BACKTEST_REQUEST_INVALID", subcode="RANGE_IN_FUTURE",
        )(request)
        _expect_http(
            "backtest_run", run_payload(clock_speed=99999),
            status=400, code="REPLAY_CLOCK_SPEED_INVALID",
        )(request)


# ---------------------------------------------------------------------------
# 404: unknown backtest_id on backtest_status
# ---------------------------------------------------------------------------


def test_backtest_unknown_id_maps_to_404(tmp_path, monkeypatch):
    bench = make_workbench(tmp_path, monkeypatch)
    with serving(bench) as (request, _, _):
        _expect_http(
            "backtest_status", {"backtest_id": "bt-99991231T235959Z-00000000"},
            status=404, code="BACKTEST_RUN_NOT_FOUND",
        )(request)


# ---------------------------------------------------------------------------
# 409: RUNNING run refuses report (BACKTEST_RUN_NOT_REPORTABLE)
# ---------------------------------------------------------------------------


def test_backtest_running_report_maps_to_409(tmp_path, monkeypatch, stub_budget_factory):
    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    with serving(bench) as (request, _, _):
        # clock_speed=1 keeps the replay slow enough that the run is still
        # RUNNING when the very next request lands (the registry entry is
        # written synchronously inside submit, before the drive thread
        # starts), so the refusal is not a race on a finished run.
        submitted = request("backtest_run", run_payload(clock_speed=1))
        assert submitted["status"] == "RUNNING"
        _expect_http(
            "backtest_report", {"backtest_id": submitted["backtest_id"]},
            status=409, code="BACKTEST_RUN_NOT_REPORTABLE",
        )(request)
        # Clean shutdown of the replay thread: user stop, then terminal.
        stop = request("backtest_stop", {
            "backtest_id": submitted["backtest_id"], "command_key": "b9-http-stop-1",
        })
        assert stop["stop_accepted"] is True
        final = _wait_for_terminal(request, submitted["backtest_id"])
        assert final["status"] == "STOPPED"


# ---------------------------------------------------------------------------
# 200: idempotent resubmission of a RUNNING request_key (deduplicated=true)
# ---------------------------------------------------------------------------


def test_backtest_run_idempotent_hit_is_200_deduplicated(
    tmp_path, monkeypatch, stub_budget_factory
):
    from pathlib import Path

    patched_replay_transport(monkeypatch)
    bench = make_workbench(tmp_path, monkeypatch, stub_budget=stub_budget_factory)
    with serving(bench) as (request, _, _):
        first = request("backtest_run", run_payload())
        assert first["deduplicated"] is False
        # The dedup scan only answers while the first run still holds its
        # profile lease, so wait for the drive thread to actually hold it
        # (same discipline as tests/test_backtest_workbench.py).
        profile = Path(first["profile_path"])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if bench._backtest_runner()._lease_alive(profile):
                break
            time.sleep(0.05)
        second = request("backtest_run", run_payload())
        assert second["deduplicated"] is True
        assert second["backtest_id"] == first["backtest_id"]
        final = _wait_for_terminal(request, first["backtest_id"])
        assert final["status"] in {"STOPPED", "COMPLETED", "FAILED"}


# ---------------------------------------------------------------------------
# 422 preserved byte-for-byte: a non-backtest ValueError keeps the exact
# legacy body shape ({"error": str} only, no code/subcode keys added).
# ---------------------------------------------------------------------------


def test_non_backtest_valueerror_still_maps_to_422(tmp_path, monkeypatch):
    bench = make_workbench(tmp_path, monkeypatch)
    forged = {
        "command_key": "forged-b9-control",
        "application": {"profile": "outside", "policy": "allow", "calendar": "all"},
        "runtime": {"broker_capability": True},
        "clock": "2026-09-15T18:00:00+08:00",
        "schedule": {"plan_state": "ACTIVE"},
    }
    with serving(bench) as (request, _, _):
        with pytest.raises(HTTPError) as error:
            request("pause", forged)
        assert error.value.code == 422
        body = json.load(error.value)
        # The legacy shape is exactly one key: no "code"/"subcode" leakage
        # from the B9 branch onto non-backtest failures.
        assert set(body) == {"error"}
