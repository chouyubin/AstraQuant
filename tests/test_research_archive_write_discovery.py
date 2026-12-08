"""Bounded original archive command discovery; isolated temporary owners only."""
import pytest
import sqlite3
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.archives import ResearchArchives, dispatch
from aq_next.strategy_workspace import StrategyWorkspaceError
from test_research_archive_write_read import owner, saved, lookup


def page(service, **payload):
    return dispatch('research_archive_write_list',payload,profile=service.store.profile,lease=service.lease)


def test_empty_discovery_does_not_create_store(owner):
    service,_=owner
    result=page(service)
    assert result['items']==[] and result['through']=={'rowid':0,'digest':'GENESIS'}
    assert result['absence_meaning']=='NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION'
    assert not service.store.path.exists()


def test_save_changed_and_noop_visibility_reconstruct_exact_original_request(owner,monkeypatch):
    service,_=owner
    request,receipt=saved(service)
    hide={'command_key':'hide','archive_id':receipt['archive_id'],'expected_version':1,'visible':False}
    service.write('research_archive_visibility',hide)
    noop={**hide,'command_key':'hide-noop','expected_version':2}
    service.write('research_archive_visibility',noop)
    before=service.store.path.read_bytes()
    monkeypatch.setattr(ResearchArchives,'write',lambda *args:pytest.fail('No replay'))
    result=page(service)
    assert [item['request'] for item in result['items']]==[noop,hide,request]
    assert all(item['status']=='NOT_QUERIED' and item['record_status']=='RECONSTRUCTED' for item in result['items'])
    assert lookup(service,noop,'research_archive_visibility')['status']=='RESOLVED'
    assert service.store.path.read_bytes()==before


def test_fixed_cut_pagination_cross_instance_excludes_later_writes(owner):
    service,lease=owner
    request,receipt=saved(service)
    for n in range(3): service.write('save_research_archive',{**request,'command_key':f'save-{n}'})
    first=page(service,limit=2)
    assert first['scanned_count']==2 and first['truncated'] is True
    service.write('save_research_archive',{**request,'command_key':'later'})
    second=page(ResearchArchives(service.store.profile,lease),limit=2,cursor=first['next_cursor'])
    assert second['through']==first['through'] and second['next_cursor'] is None
    keys=[item['command_key'] for item in first['items']+second['items']]
    assert len(keys)==len(set(keys))==4 and 'later' not in keys
    assert first['scan_limit']==50


def test_corrupt_unreconstructable_rows_visible_and_cursor_anchor_changes_rejected(owner):
    service,_=owner
    request,_=saved(service)
    service.write('save_research_archive',{**request,'command_key':'latest'})
    first=page(service,limit=1)
    with sqlite3.connect(service.store.path) as db:
        db.execute('DROP TRIGGER research_archive_commands_no_update')
        db.execute('UPDATE research_archive_commands SET request_digest=? WHERE command_key=?',('f'*64,request['command_key']))
    second=page(service,cursor=first['next_cursor'])
    item=second['items'][0]
    assert item['status']=='UNKNOWN' and item['record_status']=='UNAVAILABLE'
    assert item['request'] is None and item['command_key'] is None
    with sqlite3.connect(service.store.path) as db:
        db.execute("UPDATE research_archive_commands SET receipt_digest=? WHERE command_key='latest'",('e'*64,))
    with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID'):
        page(service,cursor=first['next_cursor'])


def test_cursor_tamper_other_profile_new_lease_and_process_restart_require_rediscovery(tmp_path,monkeypatch):
    import aq_next.research.archives as module
    profile=tmp_path/'first'
    with ProfileLease.acquire(profile) as lease:
        service=ResearchArchives(profile,lease)
        request,_=saved(service);service.write('save_research_archive',{**request,'command_key':'second'})
        cursor=page(service,limit=1)['next_cursor']
        for bad in [cursor+'0','invalid']:
            with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID'):page(service,cursor=bad)
        with ProfileLease.acquire(tmp_path/'other') as other:
            with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID'):
                page(ResearchArchives(other.profile_root,other),cursor=cursor)
        monkeypatch.setattr(module,'_ARCHIVE_DISCOVERY_SECRET',b'process-changed')
        with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID'):page(service,cursor=cursor)
        monkeypatch.undo()
    with ProfileLease.acquire(profile) as lease:
        service=ResearchArchives(profile,lease)
        with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID'):page(service,cursor=cursor)
        assert len(page(service)['items'])==2


def test_cursor_monotonic_expiry_and_page_limit_are_explicit(owner,monkeypatch):
    import aq_next.research.archives as module
    service,_=owner
    request,_=saved(service)
    service.write('save_research_archive',{**request,'command_key':'second'})
    first=page(service,limit=1)
    original_time=module.time.monotonic()
    monkeypatch.setattr(module.time,'monotonic',lambda:original_time+601)
    with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID'):
        page(service,cursor=first['next_cursor'])
    monkeypatch.undo()
    for limit in [0,51,True,'20']:
        with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_REQUEST_INVALID'):page(service,limit=limit)
