"""Original App/Scheduler receipt path; controlled local observations only."""
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta

import pytest

from test_paper_source_refresh_worker import source_app, run_refresh, checkpoint, BOUNDARY
from test_data_source_revision import revision_store
from test_limited_minute_observation_sources import acquire, POINT
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.minute_replay_imports import MinuteReplayImportStore


def prepare(case, monkeypatch):
    # The original source_app is an explicit scheduling-only CONFIG6 fixture.
    case.app._spec = replace(case.app._spec, symbols=("600000.SH", "000001.SZ"))
    local = (DataSourceSettings(case.lease.profile_root, profile_lease=case.lease), {}, case.lease)
    saved = acquire(local, monkeypatch)
    item = saved["observation"]
    result = {"status": "SAVED", "source_kind": "IFIND_MINUTE_OBSERVATION",
        "observations": [{"observation_id": item["observation_id"], "content_digest": item["content_digest"],
                          "instrument_id": "CN.SH.600000"}],
        "knowledge_cutoff": POINT.isoformat(), "limitations": ["CONTROLLED_RAW_NOT_AUTHORIZED"], **BOUNDARY}
    case.app._research_wake.clear()
    return result


def test_original_app_cold_verifies_minute_receipts_persists_partial_scope_and_wakes(source_app, revision_store, monkeypatch):
    case = source_app
    result = prepare(case, monkeypatch)
    result["missing"] = [{"instrument_id": "CN.SZ.000001", "code": "IFIND_MINUTE_AUTHORIZATION_REQUIRED"}]
    case.resources.refresh = lambda request: deepcopy(result)
    monkeypatch.setattr(case.store, "load_imported_snapshot", lambda *a, **kw: pytest.fail("minute routed as daily snapshot"))
    report = run_refresh(case, POINT)
    assert report["status"] == "SAVED" and report["observations"] == result["observations"]
    assert report["missing"] == result["missing"]
    assert "SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE" in report["limitations"]
    assert case.app._research_wake.is_set()
    persisted = checkpoint(case)["report"]
    assert persisted["source_kind"] == "IFIND_MINUTE_OBSERVATION"
    assert persisted["observations"] == result["observations"] and persisted["missing"] == result["missing"]
    assert "snapshot_content_hash" not in report and "snapshot_id" not in report
    assert all(report[key] == value for key, value in BOUNDARY.items())
    assert all(persisted[key] == value for key, value in BOUNDARY.items())


@pytest.mark.parametrize("change", ["digest", "instrument", "duplicate", "time", "tamper", "account"])
def test_unverified_minute_refresh_never_wakes_or_persists_saved_reference(source_app, revision_store, monkeypatch, change):
    case = source_app
    result = prepare(case, monkeypatch)
    if change == "digest": result["observations"][0]["content_digest"] = "0"*64
    if change == "instrument": result["observations"][0]["instrument_id"] = "CN.SZ.000001"
    if change == "duplicate": result["observations"].append(deepcopy(result["observations"][0]))
    if change == "time": result["knowledge_cutoff"] = (POINT-timedelta(minutes=1)).isoformat()
    if change == "tamper":
        store = MinuteReplayImportStore(case.lease.profile_root, profile_lease=case.lease)
        path = store.root / result["observations"][0]["observation_id"] / "source-response.json"
        path.write_bytes(path.read_bytes().replace(b"10.5", b"10.6"))
    if change == "account":
        original = case.app._runtime._ledger.snapshot
        monkeypatch.setattr(case.app._runtime._ledger, "snapshot", lambda: original() | {"account_id": "OTHER"})
    case.resources.refresh = lambda request: result
    report = run_refresh(case, POINT)
    assert report["status"] == "BACKOFF"
    assert "observations" not in report and not case.app._research_wake.is_set()
    assert checkpoint(case)["report"]["status"] == "BACKOFF"


@pytest.mark.parametrize("status", ["NOT_READY", "FAILED"])
def test_unsaved_minute_refresh_retains_gap_and_does_not_wake(source_app, monkeypatch, status):
    case = source_app
    symbol = "CN.SH.600519"
    case.resources.refresh = lambda request: {"status": status, "source_kind": "IFIND_MINUTE_OBSERVATION",
        "missing": [{"instrument_id": symbol, "code": "IFIND_AUTHORITY_REQUIRED"}], **BOUNDARY}
    case.app._research_wake.clear()
    report = run_refresh(case)
    assert report["status"] == ("BACKOFF" if status == "FAILED" else "NOT_READY")
    assert report["missing"] == [{"instrument_id": symbol, "code": "IFIND_AUTHORITY_REQUIRED"}]
    assert not case.app._research_wake.is_set()
    assert checkpoint(case)["report"]["missing"] == report["missing"]


def test_context_change_during_cold_read_does_not_publish_old_source_receipt(source_app, revision_store, monkeypatch):
    case = source_app
    result = prepare(case, monkeypatch)
    case.resources.refresh = lambda request: result
    original = MinuteReplayImportStore.read_ifind_minute_observation
    def changed(store, observation_id):
        raw = original(store, observation_id)
        case.app._spec = replace(case.app._spec, account_configuration_digest="b"*64)
        return raw
    monkeypatch.setattr(MinuteReplayImportStore, "read_ifind_minute_observation", changed)
    report = run_refresh(case, POINT)
    assert report["status"] == "BACKOFF" and report["reason_code"] == "SOURCE_REFRESH_CONTEXT_CHANGED"
    assert not case.app._research_wake.is_set()
    assert checkpoint(case)["report"]["status"] == "RUNNING"
    assert checkpoint(case, config="b"*64) is None
