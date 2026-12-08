from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from threading import Event
import time
import pytest
from test_data_source_revision import revision_store, save_source
from test_ifind_saved_security_query import saved
from aq_next.data import minute_replay_imports as storage
from aq_next.data.configured_history import read_saved_ifind_security_query, close_saved_ifind_security_discovery, ConfiguredHistoryError
from aq_next.data.minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.ifind_history import _RequestsTransport


class Enumeration:
    def __init__(self,names): self.names=iter(names);self.read=[];self.closed=Event()
    def __next__(self):
        name=next(self.names);self.read.append(name);return SimpleNamespace(name=name)
    def close(self): self.closed.set()


def enumeration(monkeypatch,root,names):
    streams=[];original=storage._open_security_enumeration
    def factory(path):
        if Path(path)==root:
            value=Enumeration(names);streams.append(value);return value
        return original(path)
    monkeypatch.setattr(storage,'_open_security_enumeration',factory)
    return streams


def setup(case,monkeypatch,ignored=3):
    observation,request=saved(case,monkeypatch)
    root=case[0].root/storage.STORE_DIRECTORY
    names=[f'ignored-{n:04}' for n in range(ignored)]
    for name in names:(root/name).mkdir()
    names.append(observation['observation_id'])
    streams=enumeration(monkeypatch,root,names)
    return observation,request,root,streams


def direct(request):
    return {key:request[key] for key in ('symbol','source_revision','knowledge_cutoff','not_before')}


def forbid_network(monkeypatch):
    def forbidden(*args,**kwargs):pytest.fail('No network or credential binding permitted')
    monkeypatch.setattr(DataSourceSettings,'protected_history_binding',forbidden)
    monkeypatch.setattr(_RequestsTransport,'get',forbidden);monkeypatch.setattr(_RequestsTransport,'post',forbidden)


def test_bj_beyond_first_256_advances_same_handle_and_cold_verifies_original_bytes(revision_store,monkeypatch):
    observation,request,root,streams=setup(revision_store,monkeypatch,260);forbid_network(monkeypatch)
    pages=[];cursor=None
    for _ in range(8):
        page=read_saved_ifind_security_query(**request,cursor=cursor);pages.append(page)
        assert page['scanned_count']<=256 and page['coverage']=='BOUNDED_LIVE_DIRECTORY_NOT_COMPLETE_HISTORY'
        assert page['cursor_idle_timeout_seconds']==86400
        if page['discovery_state']=='FOUND':break
        assert page['discovery_state']=='IN_PROGRESS' and page['truncated'] is True
        cursor=page['next_cursor'];assert cursor and str(root) not in cursor
    assert len(pages)>=2 and pages[-1]['selection']['observation_id']==observation['observation_id']
    assert len(streams)==1 and len(streams[0].read)==261 and streams[0].closed.is_set()
    assert pages[-1]['scanned_total']==261 and pages[-1]['next_cursor'] is None
    assert pages[-1]['requires_entity_recheck'] is True and pages[-1]['execution_authority'] is False


def test_empty_final_page_is_explicit_exhaustion_not_history_absence(revision_store,monkeypatch):
    _,request,root,streams=setup(revision_store,monkeypatch,2)
    # One nonmatching row per page, then a real candidate excluded by this fixed revision.
    changed=save_source(revision_store[0],'controlled-rotation')
    request['source_revision']=changed['source_revision']
    cursor=None;pages=[]
    for _ in range(5):
        page=read_saved_ifind_security_query(**request,cursor=cursor,scan_limit=1);pages.append(page)
        if not page['next_cursor']:break
        cursor=page['next_cursor']
    assert pages[-1]['scanned_count']==0 and pages[-1]['discovery_state']=='EXHAUSTED'
    assert pages[-1]['status']=='NOT_READY' and pages[-1]['selection'] is None
    assert pages[-1]['directory_consistency']=='METADATA_CHECKED_NOT_SNAPSHOT'
    assert streams[0].closed.is_set() and len(streams)==1


def test_cursor_scope_single_use_and_cross_lease_boundaries(revision_store,monkeypatch,tmp_path):
    _,request,root,streams=setup(revision_store,monkeypatch)
    store=MinuteReplayImportStore(root.parent,profile_lease=revision_store[2]);scope=direct(request)
    first=store.find_ifind_saved_security_query(**scope,scan_limit=1);cursor=first['next_cursor']
    for altered in ({**scope,'knowledge_cutoff':scope['knowledge_cutoff']+timedelta(seconds=1)},
                    {**scope,'symbol':'920002.BJ'},{**scope,'source_revision':'dsr_'+'f'*32}):
        with pytest.raises(MinuteReplayImportError,match='IFIND_SAVED_SECURITY_CURSOR_INVALID'):
            store.find_ifind_saved_security_query(**altered,cursor=cursor)
    other=tmp_path/'other';other.mkdir()
    with ProfileLease.acquire(other) as other_lease:
        with pytest.raises(MinuteReplayImportError,match='IFIND_SAVED_SECURITY_CURSOR_INVALID'):
            MinuteReplayImportStore(other,profile_lease=other_lease).find_ifind_saved_security_query(**scope,cursor=cursor)
        assert close_saved_ifind_security_discovery(profile_lease=other_lease,cursor=cursor)=={'closed':0,'pending':0}
    second=store.find_ifind_saved_security_query(**scope,cursor=cursor,scan_limit=1)
    with pytest.raises(MinuteReplayImportError,match='IFIND_SAVED_SECURITY_CURSOR_INVALID'):
        store.find_ifind_saved_security_query(**scope,cursor=cursor)
    assert second['scanned_total']==2 and second['next_cursor']!=cursor
    assert close_saved_ifind_security_discovery(profile_lease=revision_store[2],cursor=second['next_cursor'])=={'closed':1,'pending':0}
    assert streams[0].closed.is_set()


def test_directory_change_rejects_cursor_and_closes_handle(revision_store,monkeypatch):
    _,request,root,streams=setup(revision_store,monkeypatch)
    first=read_saved_ifind_security_query(**request,scan_limit=1)
    (root/'new-entry').mkdir()
    with pytest.raises(ConfiguredHistoryError,match='IFIND_SAVED_SECURITY_DISCOVERY_CHANGED'):
        read_saved_ifind_security_query(**request,cursor=first['next_cursor'])
    assert streams[0].closed.is_set()


def test_corrupt_candidate_later_page_stays_unavailable_not_selected(revision_store,monkeypatch):
    observation,request,root,streams=setup(revision_store,monkeypatch,1)
    first=read_saved_ifind_security_query(**request,scan_limit=1)
    (root/observation['observation_id']/'security-response.json').write_bytes(b'{}')
    result=read_saved_ifind_security_query(**request,cursor=first['next_cursor'])
    assert result['status']=='NOT_READY' and result['selection'] is None
    assert result['unavailable'][0]['observation_id']==observation['observation_id']
    assert result['discovery_state']=='EXHAUSTED' and streams[0].closed.is_set()


def test_source_rotation_cancels_continuation_before_any_more_enumeration(revision_store,monkeypatch):
    _,request,root,streams=setup(revision_store,monkeypatch)
    first=read_saved_ifind_security_query(**request,scan_limit=1)
    save_source(revision_store[0],'controlled-rotated')
    with pytest.raises(ConfiguredHistoryError,match='IFIND_SOURCE_REVISION_CHANGED'):
        read_saved_ifind_security_query(**request,cursor=first['next_cursor'])
    assert len(streams[0].read)==1 and streams[0].closed.is_set()


def test_idle_expiry_releases_handle_without_further_discovery_request(revision_store,monkeypatch):
    _,request,root,streams=setup(revision_store,monkeypatch)
    monkeypatch.setattr(storage,'_SECURITY_DISCOVERY_TTL',0.03)
    first=read_saved_ifind_security_query(**request,scan_limit=1)
    assert streams[0].closed.wait(3)
    with pytest.raises(ConfiguredHistoryError,match='IFIND_SAVED_SECURITY_CURSOR_INVALID'):
        read_saved_ifind_security_query(**request,cursor=first['next_cursor'])


def test_lease_close_releases_idle_handle_without_followup_request(revision_store,monkeypatch):
    _,request,root,streams=setup(revision_store,monkeypatch)
    read_saved_ifind_security_query(**request,scan_limit=1)
    revision_store[2].close()
    assert streams[0].closed.wait(3)


def test_session_limit_and_explicit_cancel_do_not_hold_global_lock_or_lease_between_pages(revision_store,monkeypatch):
    _,request,root,streams=setup(revision_store,monkeypatch)
    monkeypatch.setattr(storage,'_SECURITY_DISCOVERY_LIMIT',2)
    read_saved_ifind_security_query(**request,scan_limit=1)
    read_saved_ifind_security_query(**request,scan_limit=1)
    with pytest.raises(ConfiguredHistoryError,match='IFIND_SAVED_SECURITY_DISCOVERY_LIMIT'):
        read_saved_ifind_security_query(**request,scan_limit=1)
    assert close_saved_ifind_security_discovery(profile_lease=revision_store[2])=={'closed':2,'pending':0}
    assert all(stream.closed.is_set() for stream in streams)
    with revision_store[2].operation():pass


def test_cancel_active_page_is_nonblocking_and_worker_closes_before_return(revision_store,monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    _,request,root,_=setup(revision_store,monkeypatch)
    entered,release=Event(),Event()
    class Blocking(Enumeration):
        def __next__(self):
            entered.set()
            assert release.wait(3)
            return super().__next__()
    stream=Blocking(['ignored-0000'])
    monkeypatch.setattr(storage,'_open_security_enumeration',lambda path:stream)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(read_saved_ifind_security_query,**request,scan_limit=1)
        assert entered.wait(3)
        try:
            assert close_saved_ifind_security_discovery(profile_lease=revision_store[2])=={'closed':0,'pending':1}
        finally:release.set()
        with pytest.raises(ConfiguredHistoryError,match='IFIND_SAVED_SECURITY_CURSOR_INVALID'):future.result(timeout=3)
    assert stream.closed.is_set()
    assert close_saved_ifind_security_discovery(profile_lease=revision_store[2])=={'closed':0,'pending':0}


def test_original_windows_scandir_advances_across_fresh_store_instances_without_reopening(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    root=revision_store[0].root/storage.STORE_DIRECTORY
    for n in range(3):(root/f'ignored-{n}').mkdir()
    request['source_revision']=save_source(revision_store[0],'new-controlled-revision')['source_revision']
    original=storage._open_security_enumeration;opened=[]
    def capture(path):
        value=original(path);opened.append(value);return value
    monkeypatch.setattr(storage,'_open_security_enumeration',capture)
    cursor=None;pages=[]
    for _ in range(6):
        page=read_saved_ifind_security_query(**request,cursor=cursor,scan_limit=1);pages.append(page)
        if page['next_cursor'] is None:break
        cursor=page['next_cursor']
    assert len(opened)==1 and len(pages)==5 and pages[-1]['discovery_state']=='EXHAUSTED'
    assert pages[-1]['scanned_total']==4 and sum(p['revision_mismatch_count'] for p in pages)==1
    with pytest.raises(StopIteration):next(opened[0])
