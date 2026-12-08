"""Minute saved checkpoints through the original read-only notification sources."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from aq_next.notification_sources import AccountNotificationSources, NotificationSourceError
from aq_next.notifications import AccountNotificationCenter
from aq_next.paper_application import PaperApplication
from aq_next.paper_scheduler import PaperScheduler
from test_research_followup_notification_snapshot import owned_app, ACCOUNT, CONFIG
from test_research_followup_notification_consumer import checkpoint, adapter, snapshot, items, NOW


ORIGINAL_LIMITS=['IFIND_MINUTE_SOURCE_AUTHENTICITY_UNVERIFIED','IFIND_MINUTE_MODEL_RIGHTS_UNVERIFIED']
def minute():
    return {'status':'SAVED','source_kind':'IFIND_MINUTE_OBSERVATION','observations':[{
        'instrument_id':'CN.SH.600000','observation_id':'mrd_'+'1'*32,'content_digest':'a'*64}],
        'knowledge_cutoff':'2026-10-31T09:30:00+08:00','missing':[],
        'research_scope':{'selected_symbols':['CN.SH.600000'],'total_symbols':1,'not_scanned_this_batch':0},
        'limitations':list(ORIGINAL_LIMITS),'model_input_authorized':False,'trade_eligible':False,'hold_eligible':False,'orders_created':0}


def project(report):
    source,_,_=adapter(snapshot(PaperApplication._followup_checkpoint_report(report)))
    return source.research_followup_events()


def test_real_durable_minute_checkpoint_resolves_collection_only_and_cold_deduplicates(owned_app,monkeypatch):
    app,scheduler,lease,calls=owned_app
    center=AccountNotificationCenter(lease.profile_root,lease,ACCOUNT)
    source=AccountNotificationSources(SimpleNamespace(paper_application=app),ACCOUNT)
    def forbidden(*args,**kwargs):pytest.fail('Notifications may not status/fetch/model/start')
    monkeypatch.setattr(app,'status',forbidden)
    monkeypatch.setattr(app,'_run_source_refresh_if_due',forbidden)
    monkeypatch.setattr(app,'_research_observation_clock',forbidden)
    initial={'status':'BACKOFF','reason_code':'ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED',
        'limitations':['MODEL_INPUT_RIGHTS_UNVERIFIED','SOURCE_AUTHENTICITY_UNVERIFIED']}
    scheduler.record_research_followup('SOURCE_REFRESH',ACCOUNT,CONFIG,checkpoint(initial))
    center.ingest_research_followup_notifications(source.research_followup_events(),now=NOW,windows_enabled=False)
    report=PaperApplication._followup_checkpoint_report(minute())
    scheduler.record_research_followup('SOURCE_REFRESH',ACCOUNT,CONFIG,checkpoint(report,2))
    events=source.research_followup_events()
    assert events[0]['state']=='BLOCKED' and set(events[0]['reason_codes'])==set(ORIGINAL_LIMITS)
    assert 'ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED' in events[0]['resolved_reason_codes']
    assert not {'MODEL_INPUT_RIGHTS_UNVERIFIED','SOURCE_AUTHENTICITY_UNVERIFIED'} & set(events[0]['resolved_reason_codes'])
    center.ingest_research_followup_notifications(events,now=NOW,windows_enabled=False)
    recovered=[item for item in items(center) if item['source_events'][0]['type']=='RESEARCH_SOURCE_RECOVERED']
    assert len(recovered)==1 and 'ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED' in recovered[0]['message']
    before=deepcopy(items(center))
    scheduler.close()
    reopened=PaperScheduler.open(lease.profile_root,profile_lease=lease,runner=forbidden)
    app._scheduler=reopened
    try:
        cold=AccountNotificationCenter(lease.profile_root,lease,ACCOUNT)
        cold.ingest_research_followup_notifications(source.research_followup_events(),now=NOW,windows_enabled=False)
        assert items(cold)==before and calls==[]
    finally:reopened.close()


@pytest.mark.parametrize('gap',['missing','rotation','truncated','unreported','outside'])
def test_partial_scope_never_clears_existing_issues(gap):
    report=minute()
    if gap=='missing':
        report['research_scope']={'selected_symbols':['CN.SH.600000','CN.BJ.920001'],'total_symbols':2,'not_scanned_this_batch':0}
        report['missing']=[{'instrument_id':'CN.BJ.920001','code':'IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED'}]
        report['limitations'].append('SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE')
    elif gap=='rotation':report['research_scope'].update(total_symbols=9,not_scanned_this_batch=8)
    elif gap=='truncated':report['limitations'].append('IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED')
    elif gap=='unreported':report['research_scope'].update(selected_symbols=['CN.SH.600000','CN.SZ.000001'],total_symbols=2)
    else:report['limitations'].append('HELD_SECURITY_OUTSIDE_CONFIGURED_SOURCE_SCOPE')
    event=project(report)[0]
    assert event['state']=='BLOCKED' and not event.get('resolved_reason_codes')
    assert set(ORIGINAL_LIMITS)<=set(event['reason_codes'])
    if gap=='missing':assert 'IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED' in event['reason_codes']


@pytest.mark.parametrize('change',['id','digest','symbol','duplicate','cutoff','scope','authority','bool_orders','missing_scope'])
def test_invalid_minute_saved_projection_cannot_emit_recovery(change):
    report=minute()
    if change=='id':report['observations'][0]['observation_id']='daily-snapshot'
    elif change=='digest':report['observations'][0]['content_digest']='bad'
    elif change=='symbol':report['observations'][0]['instrument_id']='CN.SZ.000001'
    elif change=='duplicate':report['observations'].append(deepcopy(report['observations'][0]))
    elif change=='cutoff':report['knowledge_cutoff']='2026-10-31T09:30:00'
    elif change=='scope':report['research_scope']['not_scanned_this_batch']=1
    elif change=='authority':report['model_input_authorized']=True
    elif change=='bool_orders':report['orders_created']=False
    else:report.pop('research_scope')
    # Daily identifiers cannot rescue malformed minute observations.
    report.update(snapshot_id='daily',snapshot_content_hash='b'*64)
    with pytest.raises(NotificationSourceError,match='RESEARCH_FOLLOWUP_MINUTE_OBSERVATION_UNVERIFIED'):project(report)


@pytest.mark.parametrize('status',['NOT_READY','BACKOFF'])
def test_unsaved_minute_checkpoint_reports_original_per_security_code_without_recovery(status):
    report=minute();report.update(status=status,observations=[])
    report['missing']=[{'instrument_id':'CN.SH.600000','code':'IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED'}]
    event=project(report)[0]
    assert event['state']=='BLOCKED' and 'IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED' in event['reason_codes']
    assert not event.get('resolved_reason_codes')


def test_missing_original_limits_does_not_invent_qualification_or_blanket_recovery():
    report=minute();report['limitations']=[]
    assert project(report)==[]
    report['limitations']=['MODEL_INPUT_RIGHTS_UNVERIFIED']
    event=project(report)[0]
    assert event['reason_codes']==['MODEL_INPUT_RIGHTS_UNVERIFIED'] and not event.get('resolved_reason_codes')
