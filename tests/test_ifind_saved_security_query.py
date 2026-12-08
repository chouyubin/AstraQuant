from datetime import datetime,timedelta
from pathlib import Path

import pytest

from test_data_source_revision import revision_store,save_source
from test_ifind_selected_minute_observation import acquire_selected,fetch,SYMBOL,QUERY
from aq_next.data.configured_history import read_saved_ifind_security_query,ConfiguredHistoryError
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.ifind_history import _RequestsTransport
from aq_next.data.minute_replay_imports import MinuteReplayImportStore,MinuteReplayImportError


def saved(case,monkeypatch):
    payload,_=acquire_selected(case,monkeypatch)
    result=fetch(case,payload)
    observation=result["observation"]
    cutoff=datetime.fromisoformat(observation["retrieved_at"].replace("Z","+00:00"))+timedelta(seconds=1)
    return observation,dict(symbol=SYMBOL,profile_root=case[0].root,profile_lease=case[2],
        source_revision=observation["source_revision"],knowledge_cutoff=cutoff,not_before=cutoff-timedelta(days=90))


def test_saved_query_is_local_revision_bound_hint_not_qualified_identity(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    def forbidden(*args,**kwargs):raise AssertionError("no live binding or network permitted")
    monkeypatch.setattr(DataSourceSettings,"protected_history_binding",forbidden)
    monkeypatch.setattr(_RequestsTransport,"get",forbidden)
    monkeypatch.setattr(_RequestsTransport,"post",forbidden)
    result=read_saved_ifind_security_query(**request)
    assert result["status"]=="FOUND" and result["selection"]["query"]==QUERY
    assert result["selection"]["observation_id"]==observation["observation_id"]
    assert result["selection"]["content_digest"]==observation["content_digest"]
    assert result["requires_entity_recheck"] is True
    assert result["selection_scope"]=="BOUNDED_SAVED_CANDIDATES_NOT_LATEST"
    assert result["paper_data_eligible"] is result["model_input_authorized"] is result["execution_authority"] is False
    assert result["source_authenticity"]=="UNVERIFIED" and result["rights_status"]=="UNKNOWN"


def test_window_future_and_new_revision_are_visible_missing_evidence(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    late=read_saved_ifind_security_query(**{**request,"not_before":request["knowledge_cutoff"]})
    assert late["status"]=="NOT_READY" and late["outside_window_count"]==1
    assert "IFIND_SAVED_SECURITY_OUTSIDE_WINDOW" in late["limitations"]
    early=read_saved_ifind_security_query(**{**request,"knowledge_cutoff":request["not_before"]})
    assert early["status"]=="NOT_READY" and early["future_count"]==1
    public=save_source(revision_store[0],"controlled-rotated")
    with pytest.raises(ConfiguredHistoryError,match="IFIND_SOURCE_REVISION_CHANGED"):
        read_saved_ifind_security_query(**request)
    changed=read_saved_ifind_security_query(**{**request,"source_revision":public["source_revision"]})
    assert changed["status"]=="NOT_READY" and changed["revision_mismatch_count"]==1


def test_corrupt_dual_bytes_are_unavailable_not_a_query_or_empty_success(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    store=MinuteReplayImportStore(revision_store[0].root,profile_lease=revision_store[2])
    (store.root/observation["observation_id"]/"security-response.json").write_bytes(b"{}")
    result=read_saved_ifind_security_query(**request)
    assert result["status"]=="NOT_READY" and result["selection"] is None
    assert result["unavailable"]==[{"observation_id":observation["observation_id"],"code":"MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"}]
    assert "IFIND_SAVED_SECURITY_RECORD_UNAVAILABLE" in result["limitations"]


def test_bounded_scan_can_report_no_candidate_without_claiming_absence(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    store=MinuteReplayImportStore(revision_store[0].root,profile_lease=revision_store[2])
    first=store.root/("mrd_"+"f"*32);first.mkdir()
    from aq_next.data import minute_replay_imports as storage
    class Entries:
        def __init__(self):self.rows=iter((first,store.root/observation["observation_id"]))
        def __next__(self):return next(self.rows)
        def close(self):pass
    monkeypatch.setattr(storage,"_open_security_enumeration",lambda path:Entries())
    direct={key:request[key] for key in ("symbol","source_revision","knowledge_cutoff","not_before")}
    result=store.find_ifind_saved_security_query(**direct,scan_limit=1)
    assert result["status"]=="NOT_READY" and result["truncated"] is True and result["scanned_count"]==1
    assert result["unavailable"] and "IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED" in result["limitations"]
    result=store.find_ifind_saved_security_query(**direct,scan_limit=2)
    assert result["status"]=="FOUND" and result["unavailable"] and result["scanned_count"]==2
    storage.close_ifind_saved_security_discoveries(profile_lease=revision_store[2])


def test_profile_scope_and_naive_clock_cannot_discover_other_owner(revision_store,monkeypatch):
    _,request=saved(revision_store,monkeypatch)
    with pytest.raises(ConfiguredHistoryError):
        read_saved_ifind_security_query(**{**request,"profile_root":revision_store[0].root/"other"})
    with pytest.raises(ConfiguredHistoryError,match="IFIND_SAVED_SECURITY_SCOPE_INVALID"):
        read_saved_ifind_security_query(**{**request,"knowledge_cutoff":datetime(2026,10,31)})
    with pytest.raises(ConfiguredHistoryError,match="IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED"):
        read_saved_ifind_security_query(**{**request,"source_revision":None})
