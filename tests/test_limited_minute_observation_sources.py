"""New controlled receipt -> original registry -> limited research seam only."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
from threading import RLock
from types import SimpleNamespace

import pytest

import test_ifind_combined_minute_observation as saved
from test_data_source_revision import revision_store
from test_limited_analysis_pipeline import make_limited_analysis_case
from aq_next.data.configured_history import configured_history_fetch
from aq_next.data.ifind_history import IfindHistoryAdapter
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.data.snapshot_model_input import SnapshotModelInputError, MinuteObservationModelInputRightsEvidence
from aq_next.persistence.ledger import ClockReading
from aq_next.research.limited_sources import collect_saved_analysis_sources, LimitedSourceError
from aq_next.research.limited_analysis import _source_summary

POINT = datetime.fromisoformat("2026-10-31T10:31:27+08:00")
BEGIN = POINT.replace(hour=0, minute=0, second=0)


def acquire(case, monkeypatch):
    # Fixed acquisition clock and controlled raw HTTP fixture; no external service.
    monkeypatch.setattr(saved, "configured_history_fetch", lambda *a, **kw: configured_history_fetch(
        *a, **kw, adapter_factory=lambda provider, config, credentials: IfindHistoryAdapter(
            config, credentials, clock=lambda: POINT.replace(second=0))))
    return saved.collect(case, monkeypatch)[0]


def gather(case, owner, app, **changes):
    args = dict(snapshot_store=owner._snapshot_store, profile_lease=case[2], registry=owner, application=app,
        account_id=app._spec.account_id, configuration_digest=app._spec.account_configuration_digest,
        snapshot_hashes=(), instrument_ids=("CN.SH.600000",), knowledge_cutoff=POINT,
        required_uses=("LOCAL_MODEL_INPUT",), minute_window_start=BEGIN)
    return collect_saved_analysis_sources(**(args | changes))


def minute(result):
    return next(row for row in result["entries"] if row["evidence_ref"].startswith("saved-minute-analysis:"))


def admitted(result):
    return tuple(row for row in result["entries"] if row["status"] == "AVAILABLE")


def recheck(result, entries=None):
    entries = admitted(result) if entries is None else entries
    return result["assert_model_input_current"](tuple(row["evidence_ref"] for row in entries), entries=entries)


def test_saved_raw_minutes_without_original_authority_stay_field_local_gaps(revision_store, monkeypatch):
    receipt = acquire(revision_store, monkeypatch)
    owner, app = saved.registry(revision_store)
    result = gather(revision_store, owner, app)
    row = minute(result)
    assert row["status"] == "NOT_QUALIFIED" and row["value"] is None and not row["model_input_authorized"]
    summary = next(item for item in result["source_summary"]["entries"] if item["evidence_ref"] == row["evidence_ref"])
    assert summary["observation_id"] == receipt["observation"]["observation_id"]
    assert summary["domain"] == "MINUTE_MARKET" and summary["period"] == "1m"
    assert summary["field_status"][0]["limitations"] == ["SNAPSHOT_MODEL_INPUT_IFIND_MINUTE_AUTHORITY_REQUIRED"]
    assert summary["field_status"][-1]["limitations"] == ["SNAPSHOT_MODEL_INPUT_FIELD_MISSING_OR_AFTER_CUTOFF"]
    assert all(item["status"] == "NOT_PROVIDED" for item in result["entries"] if item is not row)
    recheck(result)


def test_authorized_partial_minute_values_keep_units_and_recheck_original_capability(revision_store, monkeypatch):
    acquire(revision_store, monkeypatch)
    live = [True]
    def authority(request):
        if not live[0]: raise SnapshotModelInputError("IFIND_RIGHTS_REVOKED")
        return saved.authority(request)
    owner, app = saved.registry(revision_store, authority)
    result = gather(revision_store, owner, app)
    row = minute(result)
    assert row["status"] == "AVAILABLE"
    value = row["value"]
    assert value["domain"] == "MINUTE_MARKET" and value["period"] == "1m"
    assert [item["field"] for item in value["fields"]] == list(saved.FIELDS[:-1])
    volume = value["fields"][-1]["records"][0]
    assert volume["value"] == "9007199254740993.1000" and volume["unit"] == "PROVIDER_TEST_UNIT"
    assert volume["timestamp_basis"] == "END" and "amount_cny" not in str(value)
    assert "PARTIAL_FIELD_COVERAGE" in row["limitations"]
    recheck(result)
    changed = deepcopy(row)
    changed["value"]["fields"][0]["records"][0]["value"] = "999"
    with pytest.raises(LimitedSourceError, match="ENTRY_CHANGED"):
        recheck(result, (changed,))
    live[0] = False
    with pytest.raises(SnapshotModelInputError, match="EVIDENCE_CHANGED"):
        recheck(result)


def test_newly_acquired_historical_bars_cannot_enter_an_earlier_cutoff(revision_store, monkeypatch):
    acquire(revision_store, monkeypatch)
    calls = []
    owner, app = saved.registry(revision_store, lambda request: calls.append(request) or saved.authority(request))
    result = gather(revision_store, owner, app, knowledge_cutoff=POINT.replace(minute=30, second=45))
    row = minute(result)
    assert row["value"] is None and "MINUTE_OBSERVATION_AFTER_CUTOFF" in row["limitations"]
    assert calls == []


def test_overlapping_request_window_cannot_supply_values_outside_selected_window(revision_store, monkeypatch):
    monkeypatch.setattr(saved, "END", "2026-10-31T10:31:00+08:00")
    acquire(revision_store, monkeypatch)
    owner, app = saved.registry(revision_store, saved.authority)
    # Saved request reaches 10:31, but the response contains only 10:30.
    result = gather(revision_store, owner, app, minute_window_start=POINT.replace(minute=30, second=30))
    # The collector conservatively rounds the lower bound up, never includes
    # the 10:30 value as though it were inside a 10:30:30 requested window.
    row = minute(result)
    assert row["value"] is None
    assert "MINUTE_FIELD_OUTSIDE_DISCOVERY_WINDOW" in row["limitations"]


def test_bounded_discovery_and_missing_bj_observation_are_explicit_in_summary(revision_store, monkeypatch):
    acquire(revision_store, monkeypatch)
    original = MinuteReplayImportStore.discover_ifind_minute_observations
    def truncated(self, **kwargs):
        assert kwargs["limit"] == 20 and kwargs["scan_limit"] == 256
        assert kwargs["end"].endswith("10:31:00+08:00")
        return original(self, **kwargs) | {"truncated": True}
    monkeypatch.setattr(MinuteReplayImportStore, "discover_ifind_minute_observations", truncated)
    owner, app = saved.registry(revision_store)
    result = gather(revision_store, owner, app, instrument_ids=("CN.SH.600000", "CN.BJ.920001"))
    summary = _source_summary({"entries": result["entries"], "knowledge_cutoff": POINT.isoformat()}, result["source_summary"])
    row = next(item for item in summary["entries"] if item.get("observation_id"))
    assert row["discovery_truncated"] is True
    assert row["discovery_scope"] == "BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY"
    assert row["requested_start"] == saved.START and row["requested_end"] == saved.END
    assert row["model_input_authorized"] is False
    missing = next(item for item in summary["entries"] if item.get("domain") == "MINUTE_MARKET" and item["instrument_id"].startswith("CN.BJ"))
    assert "MINUTE_OBSERVATION_NOT_FOUND_IN_BOUNDED_WINDOW" in missing["limitations"]
    assert missing["discovery_truncated"] is True and "observation_id" not in missing


def test_app_saved_minute_reaches_original_five_role_pipeline_without_execution(
        revision_store, tmp_path, isolated_profile_lease_factory, monkeypatch):
    import json
    from test_team_role_router import _Response
    calls = []
    def model(request, *, timeout):
        body = json.loads(request.data)
        payload = json.loads(body["messages"][1]["content"])
        calls.append(payload)
        reference = next(item["evidence_ref"] for item in payload["source_bundle"]["entries"]
                         if item["evidence_ref"].startswith("saved-minute-analysis:"))
        output = {"summary": "Controlled minute source", "observations": ["Original minute observation."],
            "concerns": ["No execution authority."], "evidence_refs": [reference], "limitations": ["CONTROLLED"],
            "next_research": None}
        return _Response({"model": body["model"], "choices": [{"message": {"content": json.dumps(output)}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 70}}, request.full_url)
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory, opener=model)
    local_case = (DataSourceSettings(case.lease.profile_root, profile_lease=case.lease), {}, case.lease)
    receipt = acquire(local_case, monkeypatch)
    def authority(request):
        import json
        records = json.loads(request.records_json)
        return MinuteObservationModelInputRightsEvidence(request_digest=request.request_digest,
            allowed_uses=request.required_uses, source_evidence_digest="1"*64, rights_evidence_digest="2"*64,
            rights_generation="CONTROLLED", revocation_generation="CONTROLLED", unit="CONTROLLED_UNIT",
            timestamp_basis="END", available_at=tuple(row["timestamp"] for row in records))
    owner, app = saved.registry(local_case, authority)
    app._spec = SimpleNamespace(account_id="limited-account", account_configuration_digest="c"*64, symbols=("600000.SH",))
    app._account_configuration_digest = "c"*64
    app._lock = RLock()
    app._scheduler = SimpleNamespace(research_window_state=lambda clock: {"active": True})
    app._runtime._assert_emergency_stop_clear = lambda: None
    app._ensure_research_followup_scope = lambda: None
    app._record_research_followup = lambda *a, **kw: None
    app._limited_analysis_due, app._limited_analysis_running, app._limited_analysis_cursor = None, False, 0
    @contextmanager
    def permit():
        yield "CONTROLLED_PERMIT"
    @contextmanager
    def dispatcher(**kwargs):
        assert kwargs["application"] is app and kwargs["profile_lease"] is case.lease
        yield case.dispatcher
    app._intervention_gate = SimpleNamespace(automatic_run=permit)
    app._assert_followup_current = lambda value: case.lease.assert_owner()
    app._runtime_qualification_resources.analysis_only_dispatcher = dispatcher
    app._research_team_runner_factory = SimpleNamespace(disclosure_registry=None, record_store=case.records)
    result = app._run_limited_analysis_if_due(ClockReading(POINT, POINT, "CONTROLLED_MINUTE"),
        {"account_id": "limited-account", "version": 1, "cash": "100000", "lots": []}, {"reasons": ["NOT_QUALIFIED"]})
    assert result["status"] == "LIMITED_ANALYSIS" and len(calls) == 5
    report = result["limited_analysis"]
    assert report["trade_eligible"] is False and report["orders_created"] == 0
    for call in calls:
        source = next(item for item in call["source_bundle"]["entries"] if item["evidence_ref"].startswith("saved-minute-analysis:"))
        assert source["status"] == "AVAILABLE" and source["value"]["period"] == "1m"
        assert source["value"]["observation_id"] == receipt["observation"]["observation_id"]
        assert all(item["field"] != "amount_raw" for item in source["value"]["fields"])
    summary = next(row for row in report["source_summary"]["entries"] if row.get("domain") == "MINUTE_MARKET")
    assert summary["discovery_start"] == "2026-10-31T00:00:00+08:00"
    assert summary["content_digest"] == receipt["observation"]["content_digest"]
    assert "value" not in summary and "snapshot_id" not in summary
