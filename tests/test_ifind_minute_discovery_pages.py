from copy import deepcopy
import hashlib
from datetime import datetime,timedelta
from threading import Event
import pytest
from test_data_source_revision import revision_store
from test_ifind_selected_minute_observation import acquire_selected,fetch,ENTITY_RAW,MINUTE_RAW,SYMBOL
from test_ifind_combined_minute_observation import START,END
from test_ifind_saved_security_paging import Enumeration,enumeration
from aq_next.data import minute_replay_imports as storage
from aq_next.data.minute_replay_imports import MinuteReplayImportStore,MinuteReplayImportError
from aq_next.data.ifind_history import _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings


def records(case,monkeypatch,count=1,ignored=260):
    payload,_=acquire_selected(case,monkeypatch);result=fetch(case,payload)
    store=MinuteReplayImportStore(case[0].root,profile_lease=case[2]);summaries=[result['observation']]
    base=datetime.fromisoformat(result['source']['retrieved_at'].replace('Z','+00:00'))
    for n in range(1,count):
        source=deepcopy(result['source']);source['retrieved_at']=(base+timedelta(seconds=n)).isoformat()
        source['acquired_at_end']=source['retrieved_at']
        source['response_evidence']={'kind':'HTTP_RESPONSE_BYTES','sha256':hashlib.sha256(MINUTE_RAW).hexdigest()}
        from aq_next.data.ifind_minute_observations import build_manifest
        build_manifest(source,MINUTE_RAW,result['rows'],security_raw=ENTITY_RAW)
        summaries.append(store.store_ifind_minute_observation(source,MINUTE_RAW,result['rows'],security_raw=ENTITY_RAW))
    names=[f'ignored-{n}' for n in range(ignored)]
    for name in names:(store.root/name).mkdir()
    streams=enumeration(monkeypatch,store.root,names+[s['observation_id'] for s in summaries])
    def forbidden(*args,**kwargs):pytest.fail('No network or credentials in directory pages')
    monkeypatch.setattr(DataSourceSettings,'protected_history_binding',forbidden)
    monkeypatch.setattr(_RequestsTransport,'get',forbidden);monkeypatch.setattr(_RequestsTransport,'post',forbidden)
    return store,summaries,streams


def page(store,cursor=None,**kwargs):
    return store.discover_ifind_minute_observation_page(symbol=SYMBOL,start=START,end=END,cursor=cursor,**kwargs)


def auto_scope(summary):
    cutoff=datetime.fromisoformat(summary['retrieved_at'].replace('Z','+00:00'))+timedelta(days=1)
    return dict(symbol=SYMBOL,source_revision=summary['source_revision'],knowledge_cutoff=cutoff,not_before=cutoff-timedelta(days=90),scan_limit=1)


def test_more_than_256_entries_and_20_matches_are_reachable_without_skipping_cold_records(revision_store,monkeypatch):
    store,expected,streams=records(revision_store,monkeypatch,21)
    cursor=None;seen=[];total=0;identity=None
    for number in range(1,15):
        result=page(MinuteReplayImportStore(store.account_root,profile_lease=store.profile_lease),cursor)
        identity=identity or result['discovery_id'];assert result['discovery_id']==identity
        assert result['schema_id']=='AQN-IFIND-MINUTE-DISCOVERY-PAGE/1' and result['page_number']==number
        assert len(result['observations'])<=20 and result['scanned_count']<=256
        assert result['truncated']==(result['next_cursor'] is not None)
        total+=result['scanned_count'];assert result['scanned_total']==total
        seen.extend(result['observations']);cursor=result['next_cursor']
        assert result['read_only'] is True and result['execution_authority'] is False
        if cursor is None:break
    assert len(seen)==21 and {r['observation_id'] for r in seen}=={r['observation_id'] for r in expected}
    assert {r['content_digest'] for r in seen}=={r['content_digest'] for r in expected}
    assert total==281 and len(streams)==1 and streams[0].closed.is_set()
    assert all(r['model_input_authorized'] is False and r['volume_unit']=='UNVERIFIED' for r in seen)


def test_page_cursor_scope_single_use_and_auto_namespace_are_distinct(revision_store,monkeypatch):
    store,expected,streams=records(revision_store,monkeypatch,ignored=600)
    first=page(store);cursor=first['next_cursor'];auto=store.find_ifind_saved_security_query(**auto_scope(expected[0]))
    for kwargs in [dict(symbol='920002.BJ',start=START,end=END),dict(symbol=SYMBOL,start='2026-10-31T09:31:00+08:00',end=END)]:
        with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CURSOR_INVALID'):
            store.discover_ifind_minute_observation_page(**kwargs,cursor=cursor)
    with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CURSOR_INVALID'):page(store,auto['next_cursor'])
    with pytest.raises(MinuteReplayImportError,match='IFIND_SAVED_SECURITY_CURSOR_INVALID'):
        store.find_ifind_saved_security_query(**auto_scope(expected[0]),cursor=cursor)
    second=page(store,cursor)
    assert second['page_number']==2 and second['next_cursor']!=cursor
    with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CURSOR_INVALID'):page(store,cursor)
    assert storage.close_ifind_minute_observation_pages(profile_lease=store.profile_lease,cursor=auto['next_cursor'])=={'closed':0,'pending':0}
    assert storage.close_ifind_saved_security_discoveries(profile_lease=store.profile_lease,cursor=second['next_cursor'])=={'closed':0,'pending':0}
    assert storage.close_ifind_minute_observation_pages(profile_lease=store.profile_lease,cursor=cursor)=={'closed':1,'pending':0}
    assert not streams[1].closed.is_set()
    storage.close_ifind_saved_security_discoveries(profile_lease=store.profile_lease)


def test_directory_change_refuses_continuation_and_requires_manual_restart(revision_store,monkeypatch):
    store,_,streams=records(revision_store,monkeypatch);first=page(store)
    (store.root/'added-after-page').mkdir()
    with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CHANGED'):page(store,first['next_cursor'])
    assert streams[0].closed.is_set()
    with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CURSOR_INVALID'):page(store,first['next_cursor'])


def test_later_damaged_dual_response_is_unavailable_not_selectable(revision_store,monkeypatch):
    store,expected,streams=records(revision_store,monkeypatch);first=page(store)
    (store.root/expected[0]['observation_id']/'security-response.json').write_bytes(b'{}')
    result=page(store,first['next_cursor'])
    assert result['observations']==[] and result['unavailable']==[{'observation_id':expected[0]['observation_id'],'code':'MINUTE_REPLAY_DATASET_INTEGRITY_INVALID'}]
    assert result['next_cursor'] is None and result['scope']=='BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY'


def test_manual_expiry_without_more_requests_does_not_expire_auto_session(revision_store,monkeypatch):
    store,expected,streams=records(revision_store,monkeypatch)
    auto=store.find_ifind_saved_security_query(**auto_scope(expected[0]))
    monkeypatch.setattr(storage,'_MINUTE_DISCOVERY_TTL',0.03)
    result=page(store)
    assert streams[1].closed.wait(3) and not streams[0].closed.is_set()
    with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CURSOR_INVALID'):page(store,result['next_cursor'])
    resumed=store.find_ifind_saved_security_query(**auto_scope(expected[0]),cursor=auto['next_cursor'])
    assert resumed['scanned_total']==2
    storage.close_ifind_saved_security_discoveries(profile_lease=store.profile_lease)


def test_shared_eight_handle_limit_reserves_two_manual_and_six_auto(revision_store,monkeypatch):
    store,expected,streams=records(revision_store,monkeypatch)
    for _ in range(6):store.find_ifind_saved_security_query(**auto_scope(expected[0]))
    with pytest.raises(MinuteReplayImportError,match='IFIND_SAVED_SECURITY_DISCOVERY_LIMIT'):
        store.find_ifind_saved_security_query(**auto_scope(expected[0]))
    one,two=page(store),page(store)
    with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_LIMIT'):page(store)
    assert storage.close_ifind_minute_observation_pages(profile_lease=store.profile_lease)=={'closed':2,'pending':0}
    assert sum(not stream.closed.is_set() for stream in streams)==6
    assert storage.close_ifind_saved_security_discoveries(profile_lease=store.profile_lease)=={'closed':6,'pending':0}
    assert storage.close_ifind_minute_observation_pages(profile_lease=store.profile_lease,cursor=one['next_cursor'])=={'closed':0,'pending':0}


def test_empty_original_directory_page_does_not_create_store_or_claim_snapshot(revision_store):
    store=MinuteReplayImportStore(revision_store[0].root,profile_lease=revision_store[2])
    result=page(store)
    assert result['observations']==result['unavailable']==[] and result['next_cursor'] is None
    assert result['scanned_count']==result['scanned_total']==0 and result['page_number']==1
    assert result['directory_consistency']=='METADATA_CHECKED_NOT_SNAPSHOT' and not store.root.exists()


def test_manual_active_page_cancel_closes_without_publishing_partial_results(revision_store,monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    store,_,_=records(revision_store,monkeypatch)
    entered,release=Event(),Event()
    class Blocked(Enumeration):
        def __next__(self):
            entered.set();assert release.wait(3);return super().__next__()
    stream=Blocked(['ignored-0'])
    monkeypatch.setattr(storage,'_open_security_enumeration',lambda root:stream)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending=pool.submit(page,store)
        assert entered.wait(3)
        try:
            assert storage.close_ifind_minute_observation_pages(profile_lease=store.profile_lease)=={'closed':0,'pending':1}
        finally:release.set()
        with pytest.raises(MinuteReplayImportError,match='IFIND_MINUTE_DISCOVERY_CURSOR_INVALID'):pending.result(timeout=3)
    assert stream.closed.is_set()


def test_empty_terminal_page_is_valid_after_exact_scan_boundary(revision_store,monkeypatch):
    store=MinuteReplayImportStore(revision_store[0].root,profile_lease=revision_store[2]);store.root.mkdir()
    for n in range(256):(store.root/f'ignored-{n}').mkdir()
    first=page(store)
    assert first['scanned_count']==256 and first['truncated'] is True
    second=page(store,first['next_cursor'])
    assert second['page_number']==2 and second['scanned_count']==0 and second['scanned_total']==256
    assert second['observations']==[] and second['next_cursor'] is None and second['truncated'] is False
    assert second['discovery_id']==first['discovery_id'] and second['directory_consistency']=='METADATA_CHECKED_NOT_SNAPSHOT'
