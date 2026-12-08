"""Original archive commands, controlled temporary profiles; no models/orders."""
import hashlib
import sqlite3

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.archives import ResearchArchives, dispatch
from aq_next.strategy_workspace import StrategyWorkspaceError


@pytest.fixture
def owner(tmp_path):
    with ProfileLease.acquire(tmp_path / 'archive-read') as lease:
        yield ResearchArchives(lease.profile_root, lease), lease


def saved(service):
    service.store.chat(command_key='discussion', channel='room', message='controlled original discussion', model_client=None,
        model_ready=False, model_name=None, model_reason='MODEL_CAPABILITY_NOT_READY')
    source = service.catalogue()['source_candidates'][0]
    request = {'command_key':'save-controlled', **{key:source[key] for key in ('source_kind','source_id','source_digest')}}
    receipt = service.write('save_research_archive',request)
    return request, receipt


def lookup(service,request,action='save_research_archive'):
    return dispatch('research_archive_write_read',{'action':action,'request':request},profile=service.store.profile,lease=service.lease)


def test_absent_database_and_command_remain_unknown_without_creation(owner):
    service,lease=owner
    request={'command_key':'unknown','source_kind':'TEAM','source_id':'original','source_digest':'a'*64}
    assert not service.store.path.exists()
    result=lookup(service,request)
    assert result['status']=='UNKNOWN' and result['result'] is None and result['read_only'] is True
    assert not service.store.path.exists()
    service.store.chat(command_key='only-chat',channel='room',message='controlled',model_client=None,model_ready=False,model_name=None,model_reason='MODEL_CAPABILITY_NOT_READY')
    before=service.store.path.read_bytes()
    assert lookup(service,request)['status']=='UNKNOWN'
    assert before==service.store.path.read_bytes()


def test_saved_and_historical_visibility_receipt_are_read_without_replay(owner,monkeypatch):
    service,lease=owner
    request,receipt=saved(service)
    hide={'command_key':'hide-controlled','archive_id':receipt['archive_id'],'expected_version':1,'visible':False}
    hidden=service.write('research_archive_visibility',hide)
    service.write('research_archive_visibility',{'command_key':'show-later','archive_id':receipt['archive_id'],'expected_version':2,'visible':True})
    before=hashlib.sha256(service.store.path.read_bytes()).hexdigest()
    monkeypatch.setattr(ResearchArchives,'write',lambda *args:pytest.fail('lookup must not write'))
    result=lookup(service,request)
    assert result['status']=='RESOLVED' and result['result']=={**receipt,'idempotent':True}
    assert result['request']==request and result['action']=='save_research_archive'
    result=lookup(service,hide,'research_archive_visibility')
    assert result['result']=={**hidden,'idempotent':True} and result['result']['visible'] is False
    assert hashlib.sha256(service.store.path.read_bytes()).hexdigest()==before


def test_wrong_original_request_never_resolves_same_command(owner):
    service,lease=owner
    request,_=saved(service)
    result=lookup(service,{**request,'source_id':'different original'})
    assert result['status']=='UNKNOWN' and result['error_code']=='RESEARCH_ARCHIVE_COMMAND_CONFLICT'
    assert result['result'] is None
    for bad in [{'command_key':request['command_key']},{**request,'extra':'not original'}]:
        with pytest.raises(StrategyWorkspaceError,match='RESEARCH_ARCHIVE_REQUEST_INVALID'):
            lookup(service,bad)


def test_corrupt_receipt_preserves_unknown_and_does_not_repair(owner):
    service,lease=owner
    request,_=saved(service)
    with sqlite3.connect(service.store.path) as db:
        db.execute('DROP TRIGGER research_archive_commands_no_update')
        db.execute("UPDATE research_archive_commands SET receipt_digest=?",('f'*64,))
    before=service.store.path.read_bytes()
    result=lookup(service,request)
    assert result['status']=='UNKNOWN' and result['error_code']=='RESEARCH_ARCHIVE_RECEIPT_UNVERIFIED'
    assert service.store.path.read_bytes()==before


def test_reopened_owner_reads_durable_receipt_and_other_profile_does_not(tmp_path):
    profile=tmp_path/'first'
    with ProfileLease.acquire(profile) as lease:
        service=ResearchArchives(profile,lease)
        request,receipt=saved(service)
    with ProfileLease.acquire(profile) as lease:
        service=ResearchArchives(profile,lease)
        assert lookup(service,request)['result']=={**receipt,'idempotent':True}
    with ProfileLease.acquire(tmp_path/'second') as lease:
        other=ResearchArchives(lease.profile_root,lease)
        assert lookup(other,request)['status']=='UNKNOWN'
        assert not other.store.path.exists()
