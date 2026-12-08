"""New archived-plan exports using original async jobs; no financial account."""
from copy import deepcopy
import csv
import hashlib
import io
import json
from threading import Event
from types import MappingProxyType

import pytest

from aq_next.history_export import HistoryExportError, HistoryExportManager


ACCOUNT = "archive-export-account"
REF = "CAA-" + "A" * 32
SESSION = "original-archived-session"
REASONS = ["ARCHIVE_SESSION_HEAD_UNANCHORED", "ARCHIVE_JOBS_HISTORY_UNVERIFIED"]
PROGRESS = ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
            "terminal_without_fill_quantity", "residual_quantity")


def item(sequence=90, key="=SUM(1,2)\nlegacy\x00" + "x" * 300, **changes):
    return {"sequence": sequence, "command_key": key, "record_status": "VALID", "status": "UNKNOWN",
            "completion_state": None, "current_result_available": False, "ledger_version": None,
            "requires_new_preview": None, "read_only": True, "result_locator": None,
            "plan": None if changes.get("record_status") == "CORRUPT" else {
                "schema": "AQN-CLOSE-AVAILABLE/1", "account_id": ACCOUNT, "command_key": key,
                "items": [{"instrument_id": "CN.SH.600000", "held_quantity": 200,
                           "planned_quantity": 100, "limit_price": "12.34"}],
            },
            "archive_locator": {"archive_ref": REF, "session_id": SESSION, "sequence": sequence, "command_key": key},
            "summary": {"instrument_count": 1, "instruments": ["CN.SH.600000"], "instruments_truncated": False,
                        "initial_held_quantity": 200, "planned_quantity": 100, "estimated_fee_total": None,
                        **{field: None for field in PROGRESS}},
            "source": "ARCHIVED_SESSION", "verification_status": "UNVERIFIED", "verification_reasons": list(REASONS),
            "state_digest": "a" * 64, "attention_digest": "b" * 64,
            "error_code": "ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE", **changes}


def page(*items, **changes):
    return {"schema": "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1", "account_id": ACCOUNT, "session_id": SESSION,
            "archive_ref": REF, "source": "ARCHIVED_SESSION", "read_only": True, "order": "SEQUENCE_DESC",
            "verification_status": "UNVERIFIED", "verification_reasons": list(REASONS),
            "financial_state_scope": "ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN",
            "through": {"sequence": 100, "digest": "c" * 64}, "items": list(items), "next_cursor": None,
            "limit": 50, "scanned_count": 100, "scan_limit": 256, **changes}


def payload(fmt="json", **changes):
    return {"export_kind": "close_available_plans", "format": fmt, "account_id": ACCOUNT, "archive_ref": REF, **changes}


@pytest.fixture
def setup(tmp_path):
    profile = tmp_path / "raw-profile"
    profile.mkdir()
    manager = HistoryExportManager(tmp_path / "exports")
    yield manager, profile
    manager.close()
    assert not list(profile.iterdir())


def start(manager, profile, reader, fmt="json"):
    return manager.prepare_close_available_plans(payload(fmt), account_id=ACCOUNT, profile_root=profile, page_reader=reader)


def finished(manager, profile, ticket):
    manager._jobs[ticket["export_id"]].thread.join(timeout=3)
    assert not manager._jobs[ticket["export_id"]].thread.is_alive()
    return manager.status(ticket["export_id"], profile_root=profile, account_id=ACCOUNT)


def download(manager, profile, ticket):
    stream, metadata = manager.open_download(ticket["export_id"], profile_root=profile, account_id=ACCOUNT)
    try:
        return stream.read(), metadata
    finally:
        stream.close()
        manager.close_download(ticket["export_id"])


@pytest.mark.parametrize("fmt", ["json", "csv"])
def test_streams_all_pages_and_empty_segments_preserving_unknown_legacy_and_corrupt_rows(setup, fmt):
    manager, profile = setup
    first = item(350)
    last = item(20, None, record_status="CORRUPT", summary=None, error_code="PAPER_SESSION_CLOSE_PLAN_INVALID")
    cut = {"sequence": 400, "digest": "c" * 64}
    pages = {None: page(first, through=cut, next_cursor="older"),
             "older": page(through=cut, scanned_count=256, next_cursor="last"),
             "last": page(last, through=cut, scanned_count=44)}
    original = deepcopy(pages)
    calls = []

    def reader(*, archive_ref, cursor=None, limit=50):
        calls.append((archive_ref, cursor, limit))
        return MappingProxyType(pages[cursor])

    ticket = start(manager, profile, reader, fmt)
    assert ticket["status"] == "PREPARING" and ticket["session_id"] is None
    assert ticket["through"] is None and ticket["verification_reasons"] == []
    assert "generation" not in ticket and "through_sequence" not in ticket and "through_event_id" not in ticket
    ready = finished(manager, profile, ticket)
    assert ready["status"] == "READY" and ready["complete"] is True
    assert ready["record_count"] == 2 and ready["progress"]["pages_read"] == 3
    assert ready["filters"] == {"archive_ref": REF}
    assert ready["archive_ref"] == REF and ready["session_id"] == SESSION
    assert ready["through"] == original[None]["through"] and ready["verification_reasons"] == REASONS
    data, metadata = download(manager, profile, ticket)
    assert ready["byte_count"] == len(data) and ready["sha256"] == hashlib.sha256(data).hexdigest()
    assert metadata["filename"].startswith("aqn-close-available-plans-")
    assert metadata["archive_ref"] == REF and metadata["verification_status"] == "UNVERIFIED"
    if fmt == "json":
        document = json.loads(data)
        assert document["items"] == [first, last]
        assert document["complete"] is True and document["record_count"] == 2
        assert document["execution_authority"] is False and document["verification_status"] == "UNVERIFIED"
    else:
        rows = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))
        assert [row["row_type"] for row in rows] == ["metadata", "record", "record", "completion"]
        assert rows[0]["verification_status"] == "UNVERIFIED"
        assert rows[1]["command_key"].startswith("'=SUM")
        assert json.loads(rows[1]["record"]) == first and json.loads(rows[2]["record"]) == last
        assert rows[-1]["record_count"] == "2" and rows[-1]["complete"] == "True"
    assert calls == [(REF, None, 50), (REF, "older", 50), (REF, "last", 50)]
    assert pages == original


def test_empty_archived_genesis_produces_complete_zero_record_file(setup):
    manager, profile = setup
    ticket = start(manager, profile, lambda **kw: page(through={"sequence": 0, "digest": "GENESIS"}, scanned_count=0))
    ready = finished(manager, profile, ticket)
    assert ready["status"] == "READY" and ready["record_count"] == 0
    assert json.loads(download(manager, profile, ticket)[0])["items"] == []


@pytest.mark.parametrize("code", ["CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED", "CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED",
                                  "PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED"])
def test_source_failure_after_partial_write_keeps_exact_error_and_no_download(setup, code):
    manager, profile = setup
    calls = []

    def reader(**kw):
        calls.append(kw["cursor"])
        if kw["cursor"] is None:
            return page(item(), scanned_count=20, next_cursor="continuation")
        error = RuntimeError(code)
        error.code = code
        raise error

    ticket = start(manager, profile, reader)
    failed = finished(manager, profile, ticket)
    assert failed["status"] == "FAILED" and failed["error_code"] == code
    assert failed["progress"]["records_written"] == 1 and failed["download_url"] is None
    assert failed["cleanup_status"] == "COMPLETE" and "complete" not in failed
    assert list(manager.root.iterdir()) == [] and calls == [None, "continuation"]
    with pytest.raises(HistoryExportError, match=code):
        download(manager, profile, ticket)


@pytest.mark.parametrize("change", [
    {"account_id": "other-account"}, {"archive_ref": "CAA-other"}, {"session_id": "other-session"},
    {"through": {"sequence": 999, "digest": "d" * 64}},
    {"verification_reasons": REASONS + ["ARCHIVE_PROFILE_BINDING_UNVERIFIED"]},
])
def test_later_page_cannot_change_frozen_archive_scope(setup, change):
    manager, profile = setup
    ticket = start(manager, profile, lambda **kw: page(item(), scanned_count=20, next_cursor="older") if kw["cursor"] is None
                   else page(item(20), scanned_count=80, **change))
    failed = finished(manager, profile, ticket)
    assert failed["status"] == "FAILED" and failed["error_code"] == "HISTORY_EXPORT_SCOPE_CHANGED"
    assert failed["download_url"] is None and failed["cleanup_status"] == "COMPLETE"


@pytest.mark.parametrize("change", [
    {"current_result_available": True}, {"result_locator": {"command_key": "current-key"}},
    {"verification_status": "VERIFIED"}, {"summary": {**item()["summary"], "filled_quantity": 0}},
])
def test_archived_items_must_keep_unknown_financial_state_and_unverified_identity(setup, change):
    manager, profile = setup
    ticket = start(manager, profile, lambda **kw: page(item(**change)))
    failed = finished(manager, profile, ticket)
    assert failed["status"] == "FAILED" and failed["error_code"] == "HISTORY_EXPORT_SOURCE_INVALID"
    assert failed["download_url"] is None and failed["cleanup_status"] == "COMPLETE"


def test_empty_page_cursor_cycle_is_not_published_as_complete(setup):
    manager, profile = setup
    pages = {None: page(scanned_count=1, next_cursor="a"), "a": page(scanned_count=1, next_cursor="b"),
             "b": page(scanned_count=1, next_cursor="a")}
    ticket = start(manager, profile, lambda **kw: pages[kw["cursor"]])
    failed = finished(manager, profile, ticket)
    assert failed["status"] == "FAILED" and failed["error_code"] == "HISTORY_EXPORT_SOURCE_INVALID"
    assert failed["download_url"] is None


def test_cancel_while_reader_is_blocked_retains_original_cleanup_then_removes_partial_file(setup):
    manager, profile = setup
    entered, release = Event(), Event()

    def reader(**kw):
        if kw["cursor"] is None:
            return page(item(), scanned_count=20, next_cursor="blocked")
        entered.set()
        assert release.wait(3)
        return page(item(20), scanned_count=80)

    ticket = start(manager, profile, reader)
    try:
        assert entered.wait(2)
        cancelled = manager.cancel(ticket["export_id"], profile_root=profile, account_id=ACCOUNT)
        assert cancelled["status"] == "CANCELLED" and cancelled["cleanup_status"] == "PENDING"
        assert cancelled["download_url"] is None
    finally:
        release.set()
    terminal = finished(manager, profile, ticket)
    assert terminal["status"] == "CANCELLED" and terminal["cleanup_status"] == "COMPLETE"
    assert list(manager.root.iterdir()) == []


@pytest.mark.parametrize(("settings", "error"), [({"max_records": 1}, "HISTORY_EXPORT_RECORD_LIMIT"),
                                                 ({"max_bytes": 600}, "HISTORY_EXPORT_BYTE_LIMIT")])
def test_original_record_and_byte_limits_never_expose_partial_download(tmp_path, settings, error):
    profile = tmp_path / "scope"
    profile.mkdir()
    manager = HistoryExportManager(tmp_path / "exports", **settings)
    try:
        ticket = start(manager, profile, lambda **kw: page(item(), item(20)))
        failed = finished(manager, profile, ticket)
        assert failed["status"] == "FAILED" and failed["error_code"] == error
        assert failed["download_url"] is None and list(manager.root.iterdir()) == []
    finally:
        manager.close()


def test_request_scope_and_original_download_authorization_remain_bound(setup, tmp_path):
    manager, profile = setup
    for bad in [payload(format="jsonl"), payload(account_id="other"), payload(path="outside.sqlite"), payload(archive_ref="")]:
        with pytest.raises(HistoryExportError):
            manager.prepare_close_available_plans(bad, account_id=ACCOUNT, profile_root=profile,
                                                  page_reader=lambda **kw: pytest.fail("invalid request read source"))
    assert manager.root is None
    ticket = start(manager, profile, lambda **kw: page(item()))
    assert finished(manager, profile, ticket)["status"] == "READY"
    other = tmp_path / "other-profile"
    other.mkdir()
    for current_profile, current_account in [(profile, "other"), (other, ACCOUNT)]:
        with pytest.raises(HistoryExportError, match="HISTORY_EXPORT_NOT_FOUND"):
            manager.open_download(ticket["export_id"], profile_root=current_profile, account_id=current_account)


def test_premature_end_before_the_fixed_sequence_is_not_a_complete_file(setup):
    manager, profile = setup
    ticket = start(manager, profile, lambda **kw: page(item(), scanned_count=20))
    failed = finished(manager, profile, ticket)
    assert failed["status"] == "FAILED" and failed["error_code"] == "HISTORY_EXPORT_SOURCE_INVALID"
    assert failed["progress"]["records_written"] == 1
    assert failed["download_url"] is None and failed["cleanup_status"] == "COMPLETE"
    assert list(manager.root.iterdir()) == []


@pytest.mark.parametrize("fmt", ["json", "csv"])
def test_full_original_plan_preserves_more_than_eight_instruments_beyond_summary(setup, fmt):
    manager, profile = setup
    original = item()
    instruments = [f"CN.SH.{600000 + index}" for index in range(12)]
    original["plan"]["items"] = [
        {"instrument_id": instrument, "held_quantity": 200 + index,
         "planned_quantity": 100 + index, "limit_price": f"{index + 10}.01",
         "original_reasons": ["T1_NOT_SELLABLE"], "unknown_estimated_fee": None}
        for index, instrument in enumerate(instruments)
    ]
    original["plan"]["original_extra"] = {"nested": ["原文", None, {"preserve": True}]}
    original["summary"].update(instrument_count=12, instruments=instruments[:8], instruments_truncated=True,
                               initial_held_quantity=sum(200 + index for index in range(12)),
                               planned_quantity=sum(100 + index for index in range(12)))
    before = deepcopy(original)
    ticket = start(manager, profile, lambda **kw: page(original), fmt)
    ready = finished(manager, profile, ticket)
    assert ready["status"] == "READY" and ready["record_count"] == 1
    data, _ = download(manager, profile, ticket)
    if fmt == "json":
        exported = json.loads(data)["items"][0]
    else:
        rows = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))
        exported = json.loads(next(row["record"] for row in rows if row["row_type"] == "record"))
    assert exported == before and original == before
    assert len(exported["summary"]["instruments"]) == 8 and len(exported["plan"]["items"]) == 12
    assert exported["plan"]["items"][-1]["instrument_id"] == instruments[-1]


@pytest.mark.parametrize("case", ["wrong-account", "wrong-key", "missing", "not-dict", "items-not-list", "corrupt-nonnull"])
def test_original_plan_requires_bound_valid_dictionary_or_explicit_corrupt_null(setup, case):
    manager, profile = setup
    original = item()
    if case == "wrong-account":
        original["plan"]["account_id"] = "other-account"
    elif case == "wrong-key":
        original["plan"]["command_key"] = "other-key"
    elif case == "missing":
        del original["plan"]
    elif case == "not-dict":
        original["plan"] = None
    elif case == "items-not-list":
        original["plan"]["items"] = {}
    else:
        original["record_status"] = "CORRUPT"
        original["summary"] = None
    ticket = start(manager, profile, lambda **kw: page(original))
    failed = finished(manager, profile, ticket)
    assert failed["status"] == "FAILED" and failed["error_code"] == "HISTORY_EXPORT_SOURCE_INVALID"
    assert failed["download_url"] is None and failed["cleanup_status"] == "COMPLETE"
