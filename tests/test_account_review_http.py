"""Controlled Bootstrap HTTP coverage for the original-owner account review."""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import re
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from aq_next.desktop import start_backend
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_FINANCE_FILES = (
    "model-budget.sqlite3", "paper.sqlite3", "jobs.sqlite3",
    "paper-session.sqlite3", "paper-scheduler.sqlite3", "paper-scheduler.anchor",
    "paper-risk.sqlite3",
)


def _bootstrap(profile):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        return create_bootstrap_application(profile, lease), lease
    except BaseException:
        lease.close()
        raise


def _csrf_token(base_url):
    with urlopen(base_url + "workbench.js", timeout=5) as response:
        source = response.read().decode("utf-8")
    match = re.search(r"window\.__AQN_TOKEN=(.*?);", source)
    assert match is not None
    return json.loads(match.group(1))


def _post(base_url, token, action, payload):
    request = Request(
        base_url + "api/workbench/" + action,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-AQN-CSRF": token,
        },
    )
    try:
        with urlopen(request, timeout=10) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def _finance_hashes(profile):
    return {
        name: hashlib.sha256((profile / name).read_bytes()).hexdigest()
        for name in _FINANCE_FILES
        if (profile / name).is_file()
    }


def test_account_review_original_bootstrap_http_and_cold_reads(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease = _bootstrap(profile)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        token = _csrf_token(backend.url)
        today = datetime.now(_SHANGHAI).date().isoformat()
        status, body = _post(
            backend.url, token, "account_review_generate", {"date": today},
        )
        assert status == 422
        assert body["error"] == "ACCOUNT_NOT_INITIALIZED"
        assert not any((profile / name).exists() for name in _FINANCE_FILES)
        assert not (profile / "account-review.sqlite3").exists()

        status, initialized = _post(
            backend.url, token, "initialize_account",
            {"command_key": "account-review-http-init", "initial_cash": "100000.00"},
        )
        assert status == 200, initialized
        account_id = initialized["account_id"]

        # This is the real initialized Ledger owner and Genesis row, read back
        # without placing an order, settling, or opening a Paper runtime.
        from aq_next.persistence.ledger import PaperLedgerStore

        ledger_snapshot = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease,
        ).snapshot()
        assert ledger_snapshot["account_id"] == account_id
        assert ledger_snapshot["version"] >= 0

        finance_before_review = _finance_hashes(profile)
        status, generated = _post(
            backend.url, token, "account_review_generate", {"date": today},
        )
        assert status == 200, generated
        report = generated["report"]
        assert report["account_id"] == account_id
        assert report["date"] == today
        assert report["sections"]["orders_and_fills"]["activity"] == "NO_LEDGER_ACTIVITY_OBSERVED"
        assert report["sections"]["orders_and_fills"]["order_count"] == 0
        daily_realized = report["sections"]["orders_and_fills"]["daily_realized_pnl"]
        assert daily_realized["status"] == "KNOWN"
        assert daily_realized["value"] == "0.00"
        assert daily_realized["reason"] is None
        ledger_source = next(row for row in report["sources"] if row["owner"] == "PaperLedgerStore")
        assert ledger_source["status"] == "AVAILABLE"
        assert len(ledger_source["head_sha256"]) == 64
        assert report["sections"]["judgment_and_deviations"]["status"] == "BLOCKED"
        assert report["sections"]["judgment_and_deviations"]["reason"] == "MODEL_RUNTIME_NOT_OPEN"

        status, page = _post(
            backend.url, token, "account_review_list", {"limit": 10, "cursor": None},
        )
        assert status == 200
        assert [row["review_id"] for row in page["reports"]] == [report["review_id"]]
        status, fetched = _post(
            backend.url, token, "account_review_get", {"review_id": report["review_id"]},
        )
        assert status == 200 and fetched["report"] == report

        # Account identity is always bound from Bootstrap, never caller input.
        status, rejected = _post(
            backend.url, token, "account_review_get",
            {"review_id": report["review_id"], "account_id": "paper-account-other"},
        )
        assert status == 422
        assert rejected["error"] == "REQUEST_FIELDS_INVALID"
        assert _finance_hashes(profile) == finance_before_review
    finally:
        backend.close()
        bootstrap.close()
        lease.close()

    # Cold Bootstrap retains report get/list access through the same original
    # profile while only reopening existing owners read-only.
    cold_bootstrap, cold_lease = _bootstrap(profile)
    cold_backend = start_backend(handler=handler_for_bootstrap(cold_bootstrap))
    try:
        cold_token = _csrf_token(cold_backend.url)
        finance_before_cold_reads = _finance_hashes(profile)
        status, page = _post(
            cold_backend.url, cold_token, "account_review_list",
            {"limit": 10, "cursor": None},
        )
        assert status == 200
        assert [row["review_id"] for row in page["reports"]] == [report["review_id"]]
        status, fetched = _post(
            cold_backend.url, cold_token, "account_review_get",
            {"review_id": report["review_id"]},
        )
        assert status == 200 and fetched["report"] == report
        assert _finance_hashes(profile) == finance_before_cold_reads
    finally:
        cold_backend.close()
        cold_bootstrap.close()
        cold_lease.close()
