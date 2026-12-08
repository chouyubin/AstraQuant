"""Controlled source callbacks: terminal receipts do not free live workers."""
from threading import Event

import pytest

from aq_next.history_export import HistoryExportError, HistoryExportManager


def event_payload():
    return {"format": "json", "account_id": "controlled", "generation": "g1",
            "through_event_id": 0, "filters": {}}


def empty_page(**_):
    return {"account_id": "controlled", "generation": "g1", "through_event_id": 0,
            "latest_event_id": 0, "projection": {"code": None, "has_more": False},
            "events": [], "has_more": False, "next_since": None}


@pytest.mark.parametrize("terminal", ["cancel", "timeout"])
def test_terminal_readers_retain_capacity_until_they_return(tmp_path, terminal):
    profile = tmp_path / "profile"
    profile.mkdir()
    manager = HistoryExportManager(tmp_path / "exports")
    scope = {"profile_root": profile, "account_id": "controlled"}
    release = Event()
    event_entered, snapshot_entered = Event(), Event()
    observed_cancel = []

    def event_reader(**kwargs):
        event_entered.set()
        assert release.wait(5)
        return empty_page(**kwargs)

    def snapshot_preparer(*, archive_query, cancelled):
        snapshot_entered.set()
        assert release.wait(5)
        observed_cancel.append(cancelled())
        return {}  # A cancelled/failed worker must never consume this snapshot.

    def must_not_read(**_):
        pytest.fail("capacity rejection must not start a source callback")

    try:
        first = manager.prepare(event_payload(), page_reader=event_reader, **scope)
        second = manager.prepare_research_archives(
            {"export_kind": "research_archives", "format": "json", "account_id": "controlled"},
            snapshot_preparer=snapshot_preparer, page_reader=must_not_read, **scope)
        assert event_entered.wait(2) and snapshot_entered.wait(2)
        jobs = [manager._jobs[first["export_id"]], manager._jobs[second["export_id"]]]
        if terminal == "timeout":
            with manager._lock:
                for job in jobs:
                    job.created_monotonic -= manager.prepare_timeout_seconds + 1
        for job in jobs:
            receipt = (manager.cancel(job.export_id, **scope) if terminal == "cancel"
                       else manager.status(job.export_id, **scope))
            assert receipt["status"] == ("CANCELLED" if terminal == "cancel" else "FAILED")
            assert receipt["cleanup_status"] == "PENDING"
            assert receipt["error_code"] == ("HISTORY_EXPORT_CANCELLED" if terminal == "cancel"
                                              else "HISTORY_EXPORT_TIMEOUT")
            assert receipt["download_url"] is None
            with pytest.raises(HistoryExportError) as denied:
                manager.open_download(job.export_id, **scope)
            assert denied.value.status == 409

        admissions = [
            lambda: manager.prepare(event_payload(), page_reader=must_not_read, **scope),
            lambda: manager.prepare_strategy_messages(
                {"export_kind": "strategy_messages", "format": "json", "account_id": "controlled"},
                page_reader=must_not_read, **scope),
            lambda: manager.prepare_research_archives(
                {"export_kind": "research_archives", "format": "json", "account_id": "controlled"},
                snapshot_preparer=must_not_read, page_reader=must_not_read, **scope),
            lambda: manager.prepare_close_available_plans(
                {"export_kind": "close_available_plans", "format": "json", "account_id": "controlled",
                 "archive_ref": "controlled-ref"}, page_reader=must_not_read, **scope),
        ]
        for admit in admissions:
            with pytest.raises(HistoryExportError) as busy:
                admit()
            assert busy.value.code == "HISTORY_EXPORT_CAPACITY"
        assert len(manager._jobs) == 2
        release.set()
        for job in jobs:
            job.thread.join(2)
            assert not job.thread.is_alive()
            assert manager.status(job.export_id, **scope)["cleanup_status"] == "COMPLETE"
            assert not job.part_path.exists() and not job.final_path.exists()
        assert observed_cancel == [True]
        assert list(manager.root.iterdir()) == []

        accepted = manager.prepare(event_payload(), page_reader=empty_page, **scope)
        manager._jobs[accepted["export_id"]].thread.join(2)
        assert manager.status(accepted["export_id"], **scope)["status"] == "READY"
    finally:
        release.set()
        manager.close()
    assert manager.root is None
