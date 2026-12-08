import json
from datetime import datetime
from types import SimpleNamespace

import pytest

from test_data_source_revision import revision_store, save_source
from test_ifind_selected_minute_observation import ENTITY_RAW, MINUTE_RAW, SYMBOL, QUERY, START, END
from aq_next.data.analysis_snapshot_acquisition import (AnalysisSnapshotAttemptGuard,
    AnalysisSnapshotAcquisitionError, build_ifind_analysis_source_preflight)
from aq_next.data.configured_history import collect_ifind_analysis_minute_observation, ConfiguredHistoryError
from aq_next.data.snapshots import SnapshotStore
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import BudgetStore, ReservationStatus
from aq_next.providers.data import DataUsageCapability


AT = datetime.fromisoformat("2026-10-31T11:00:00+08:00")


@pytest.fixture
def automatic_case(revision_store, monkeypatch):
    import requests
    settings, _, lease = revision_store
    revision = save_source(settings)["source_revision"]
    snapshot = SnapshotStore(settings.root / "imports", profile_lease=lease)
    runtime = SimpleNamespace(_snapshot_store=snapshot, profile_lease=lease)
    reading = ClockReading(AT, AT, "CONTROLLED_CLOCK")
    owner = SimpleNamespace(_runtime=runtime, _clock=lambda: reading, _reading=lambda: reading)
    case = SimpleNamespace(settings=settings, lease=lease, revision=revision, wires=[], requests=[],
        deny=False, revoke=False, rotate=False, fault=None, before_wire_revoke=False, budget=None)
    def entitled(request):
        case.requests.append(request)
        if case.deny:
            raise AnalysisSnapshotAcquisitionError("CONTROLLED_IFIND_RIGHTS_REVOKED")
        return {"provider_id":"IFIND", "entitlement":"CONTROLLED_TEST_ONLY", "configuration_digest":"a"*64}
    def usage_factory(*, source_config, max_input_bytes):
        if case.budget is None:
            case.budget = BudgetStore(settings.root / "model-budget.sqlite3", profile_lease=lease)
        return DataUsageCapability.after_entitlement_preflight(store=case.budget, grant_id="controlled-ifind-data",
            grant_version=1, account_id="controlled-account", source_config=source_config, max_input_bytes=max_input_bytes)
    def current(): lease.assert_owner()
    case.guard = AnalysisSnapshotAttemptGuard(owner=owner, instrument_ids=("CN.BJ.920001",),
        request_id="controlled-ifind-refresh", assert_current=current,
        preflight_data_usage=build_ifind_analysis_source_preflight(acquisition_preflight=entitled),
        data_usage_capability_factory=usage_factory, verify_source_clock=lambda sample: None)
    class Reply:
        status_code = 200
        def __init__(self, body): self.body=body
        def __enter__(self): return self
        def __exit__(self,*_args): return False
        def iter_content(self,chunk_size):
            if case.revoke: case.budget.revoke_grant("controlled-ifind-data")
            if case.rotate: save_source(settings, "controlled-rotated")
            yield self.body
    class Session:
        def __enter__(self):
            if case.before_wire_revoke: case.deny=True
            return self
        def __exit__(self,*_args): return False
        def wire(self, operation, body, kwargs):
            assert not lease._active_operations
            assert kwargs["verify"] is True and kwargs["allow_redirects"] is False and kwargs["stream"] is True
            assert 0 < kwargs["timeout"] <= 30
            assert case.guard.pending[-1]["started"] is True
            case.wires.append(operation)
            if case.fault == "disconnect": raise OSError("must be redacted")
            reply=Reply(body)
            if case.fault == "denied": reply.status_code=403
            return reply
        def get(self,url,**kwargs): return self.wire("ENTITY_LOOKUP",ENTITY_RAW,kwargs)
        def post(self,url,**kwargs):
            if url.endswith("get_access_token"):
                return self.wire("REFRESH_ACCESS_TOKEN", b'{"errorcode":0,"data":{"access_token":"controlled-issued-token"}}',kwargs)
            return self.wire("MINUTE_OBSERVATION", MINUTE_RAW,kwargs)
    monkeypatch.setattr(requests,"Session",Session)
    return case


def acquire(case, **overrides):
    return collect_ifind_analysis_minute_observation(SYMBOL, start=START, end=END,
        profile_root=case.settings.root, profile_lease=case.lease, attempt_guard=case.guard,
        expected_source_revision=case.revision, security_query=QUERY, **overrides)


def test_real_guard_accounts_each_wire_and_only_settles_after_observation_saved(automatic_case):
    case=automatic_case
    result=acquire(case)
    assert case.wires == ["ENTITY_LOOKUP","MINUTE_OBSERVATION"]
    assert len(case.guard.pending)==2 and all(not item["settled"] for item in case.guard.pending)
    assert (case.settings.root/"minute-replay-datasets"/result["observation"]["observation_id"]/"security-response.json").exists()
    assert result["model_input_authorized"] is False and datetime.fromisoformat(result["source"]["retrieved_at"].replace("Z", "+00:00")) == AT
    assert {r["operation"] for r in case.requests} == set(case.wires)
    assert all(r["source_revision"]==case.revision and r["security_query"]==QUERY for r in case.requests)
    assert "controlled-revision-token" not in json.dumps(case.requests)
    case.guard.finish(success=True)
    assert all(item["settled"] for item in case.guard.pending)


def test_refresh_authentication_is_a_separate_guarded_data_attempt(automatic_case):
    case=automatic_case
    public=case.settings.save({"provider_id":"IFIND","auth_mode":"refresh_token","auth_env":"",
        "credentials":{"refresh_token":"controlled-refresh-secret"}})
    case.revision=public["source_revision"]
    acquire(case)
    assert case.wires==["REFRESH_ACCESS_TOKEN","ENTITY_LOOKUP","MINUTE_OBSERVATION"]
    assert len(case.guard.pending)==3
    assert all(r["requested_fields"]==[] for r in case.requests if r["operation"]=="REFRESH_ACCESS_TOKEN")
    assert "controlled-refresh-secret" not in json.dumps(case.requests)
    case.guard.finish(success=True)


def test_missing_source_authority_does_not_send_or_create_budget(automatic_case):
    case=automatic_case
    case.guard.preflight=build_ifind_analysis_source_preflight()
    with pytest.raises(ConfiguredHistoryError,match="ANALYSIS_SOURCE_IFIND_ENTITLEMENT_REQUIRED"): acquire(case)
    assert case.wires==[] and case.budget is None
    case.guard.finish(success=False)


def test_rights_revoke_between_context_entry_and_real_wire_is_unsent(automatic_case):
    case=automatic_case
    case.before_wire_revoke=True
    with pytest.raises(ConfiguredHistoryError,match="CONTROLLED_IFIND_RIGHTS_REVOKED"): acquire(case)
    assert case.wires==[] and len(case.guard.pending)==1
    assert case.guard.pending[0]["started"] is False and case.guard.pending[0]["settled"] is True
    case.guard.finish(success=False)


@pytest.mark.parametrize("failure",["revoke","rotate","disconnect","denied"])
def test_revoked_grant_revision_or_http_failure_does_not_publish_and_settles(automatic_case,failure):
    case=automatic_case
    if failure in {"revoke","rotate"}: setattr(case,failure,True)
    else: case.fault=failure
    with pytest.raises(ConfiguredHistoryError): acquire(case)
    assert case.wires==["ENTITY_LOOKUP"]
    assert not (case.settings.root/"minute-replay-datasets").exists()
    case.guard.finish(success=False)
    assert all(item["settled"] for item in case.guard.pending)


def test_automatic_network_rejects_caller_broad_lease_and_clock_future(automatic_case):
    case=automatic_case
    with case.lease.operation():
        with pytest.raises(ConfiguredHistoryError,match="IFIND_ANALYSIS_NETWORK_LEASE_HELD"): acquire(case)
    with pytest.raises(ConfiguredHistoryError,match="IFIND_ANALYSIS_WINDOW_AFTER_CLOCK"):
        collect_ifind_analysis_minute_observation(SYMBOL,start=START,end="2026-10-31T14:00:00+08:00",
            profile_root=case.settings.root,profile_lease=case.lease,attempt_guard=case.guard,security_query=QUERY)
    assert case.wires==[] and case.budget is None


@pytest.mark.parametrize("change",["operation","fields","symbol","window","revision"])
def test_preflight_rejects_unregistered_scope_without_calling_rights_reader(automatic_case,change):
    case=automatic_case
    acquire(case)
    request=dict(case.requests[0]);request.pop("requested_fields")
    if change=="operation":request["operation"]="DAILY_HISTORY"
    if change=="fields":request["requested_fields"]=["close"]
    if change=="symbol":request["symbol"]="600000.SH"
    if change=="window":request["end"]="2026-11-01T10:30:00+08:00"
    if change=="revision":request["source_revision_status"]="EXTERNAL_ENV_UNTRACKED"
    called=[]
    check=build_ifind_analysis_source_preflight(acquisition_preflight=lambda value:called.append(value))
    with pytest.raises(AnalysisSnapshotAcquisitionError,match="ANALYSIS_SOURCE_IFIND_SCOPE_INVALID"):check(request)
    assert called==[]
    case.guard.finish(success=True)


def test_missing_original_data_capability_cannot_send(automatic_case):
    case=automatic_case
    case.guard.capability_factory=lambda **kwargs: None
    with pytest.raises(ConfiguredHistoryError,match="ANALYSIS_SOURCE_DATA_CAPABILITY_INVALID"): acquire(case)
    assert case.wires==[] and case.guard.pending==[]
    case.guard.finish(success=False)


def test_untracked_configuration_is_manual_only(automatic_case,monkeypatch):
    case=automatic_case
    monkeypatch.setenv("AQN_AUTOMATIC_CONTROLLED_IFIND", "controlled-env-only")
    case.settings.save({"provider_id":"IFIND","auth_mode":"access_token","auth_env":"AQN_AUTOMATIC_CONTROLLED_IFIND"})
    with pytest.raises(ConfiguredHistoryError,match="IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED"):
        collect_ifind_analysis_minute_observation(SYMBOL,start=START,end=END,profile_root=case.settings.root,
            profile_lease=case.lease,attempt_guard=case.guard,security_query=QUERY)
    assert case.wires==[] and case.budget is None


def test_publication_rechecks_original_guard_before_any_observation_write(automatic_case,monkeypatch):
    case=automatic_case
    def refuse_publish(guard):
        assert guard is case.guard and case.wires==["ENTITY_LOOKUP","MINUTE_OBSERVATION"]
        raise AnalysisSnapshotAcquisitionError("CONTROLLED_PUBLICATION_REVOKED")
    monkeypatch.setattr(AnalysisSnapshotAttemptGuard,"assert_publishable",refuse_publish)
    with pytest.raises(ConfiguredHistoryError,match="CONTROLLED_PUBLICATION_REVOKED"): acquire(case)
    assert not (case.settings.root/"minute-replay-datasets").exists()
    case.guard.finish(success=False)
    assert all(item["settled"] for item in case.guard.pending)
