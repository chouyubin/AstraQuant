"""Controlled disk waits in original BJ discovery must not hold shared gates."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

from aq_next.data.configured_history import read_saved_ifind_security_query, ConfiguredHistoryError, configured_history_fetch
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.data.ifind_history import _RequestsTransport
from aq_next.strategy_workspace import StrategyWorkspaceStore
from test_data_source_revision import revision_store, save_source
from test_ifind_saved_security_query import saved
from test_ifind_selected_minute_observation import QUERY, SYMBOL
from test_ifind_combined_minute_observation import START, END


def blocked_scan(case,monkeypatch):
    root=MinuteReplayImportStore(case[0].root,profile_lease=case[2]).root
    original=Path.iterdir
    entered,release=Event(),Event()
    def delayed(path):
        if path==root:
            entered.set()
            assert release.wait(8),'controlled scan was not released'
        return original(path)
    monkeypatch.setattr(Path,'iterdir',delayed)
    return entered,release


def forbid_network(monkeypatch):
    def forbidden(*args,**kwargs):pytest.fail('Discovery/revision rejection must not send provider requests')
    monkeypatch.setattr(_RequestsTransport,'get',forbidden)
    monkeypatch.setattr(_RequestsTransport,'post',forbidden)


def test_blocked_directory_scan_allows_same_lease_independent_durable_commit(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    forbid_network(monkeypatch)
    entered,release=blocked_scan(revision_store,monkeypatch)
    store=StrategyWorkspaceStore(revision_store[0].root,profile_lease=revision_store[2])
    with ThreadPoolExecutor(max_workers=2) as pool:
        scan=pool.submit(read_saved_ifind_security_query,**request)
        try:
            assert entered.wait(3)
            commit=pool.submit(store.save_strategy,command_key='independent-draft',content='controlled inert draft',title='Controlled draft')
            receipt=commit.result(timeout=3)
            assert receipt and not release.is_set() and not scan.done()
        finally:release.set()
        result=scan.result(timeout=3)
    assert result['status']=='FOUND' and result['selection']['observation_id']==observation['observation_id']
    assert result['requires_entity_recheck'] is True and result['execution_authority'] is False


def test_revision_rotates_while_scan_waits_then_rejects_found_old_query(revision_store,monkeypatch):
    _,request=saved(revision_store,monkeypatch)
    forbid_network(monkeypatch)
    entered,release=blocked_scan(revision_store,monkeypatch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        scan=pool.submit(read_saved_ifind_security_query,**request)
        try:
            assert entered.wait(3)
            rotated=pool.submit(save_source,revision_store[0],'controlled-rotated').result(timeout=3)
            assert rotated['source_revision']!=request['source_revision'] and not scan.done()
        finally:release.set()
        with pytest.raises(ConfiguredHistoryError,match='IFIND_SOURCE_REVISION_CHANGED'):scan.result(timeout=3)
    # The existing acquiring path still rechecks before even get_entities.
    with pytest.raises(ConfiguredHistoryError,match='IFIND_SOURCE_REVISION_CHANGED'):
        configured_history_fetch({'provider_id':'IFIND','operation':'minute_observation','symbol':SYMBOL,'security_query':QUERY,
            'start':START,'end':END,'expected_source_revision':request['source_revision']},
            profile_root=revision_store[0].root,profile_lease=revision_store[2])


def test_lease_close_generation_during_scan_cannot_return_candidate(revision_store,monkeypatch):
    _,request=saved(revision_store,monkeypatch)
    forbid_network(monkeypatch)
    entered,release=blocked_scan(revision_store,monkeypatch)
    lease=revision_store[2]
    generation=lease.lifecycle_generation
    with ThreadPoolExecutor(max_workers=1) as pool:
        scan=pool.submit(read_saved_ifind_security_query,**request)
        try:
            assert entered.wait(3)
            attempt=lease.begin_close_bounded(close_id='11111111-2222-3333-4444-555555555555',timeout_seconds=0.01)
            assert lease.lifecycle_generation!=generation
        finally:release.set()
        with pytest.raises(ConfiguredHistoryError) as failure:scan.result(timeout=3)
        assert failure.value.code in {'PROFILE_LEASE_CLOSE_BUSY','PAPER_PROFILE_LEASE_GENERATION_STALE','PAPER_PROFILE_LEASE_NOT_ACTIVE'}
        assert lease.finish_close(attempt.ticket).state=='RELEASED'


def test_scan_failure_does_not_expose_old_query_or_skip_cold_validation(revision_store,monkeypatch):
    observation,request=saved(revision_store,monkeypatch)
    forbid_network(monkeypatch)
    store=MinuteReplayImportStore(revision_store[0].root,profile_lease=revision_store[2])
    (store.root/observation['observation_id']/'security-response.json').write_bytes(b'{}')
    result=read_saved_ifind_security_query(**request)
    assert result['status']=='NOT_READY' and result['selection'] is None
    assert result['unavailable'][0]['code']=='MINUTE_REPLAY_DATASET_INTEGRITY_INVALID'

