"""Route configured history through the real Bootstrap without market I/O."""
from threading import get_ident

import pytest

from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application, BootstrapApplicationError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench
from test_paper_start_application import _assembled_profile, _ready_resource_factory


@pytest.mark.parametrize("opened", [False, True])
def test_configured_fetch_routes_to_bound_workbench_outside_broad_profile_operation(tmp_path, monkeypatch, opened):
    if opened:
        profile=_assembled_profile(tmp_path)
        lease=ProfileLease.acquire(profile)
        app=create_bootstrap_application(profile, lease, resource_factory=_ready_resource_factory())
        app.open_paper_application(command_key="configured-history-route-open")
    else:
        profile=tmp_path / "profile"; profile.mkdir()
        lease=ProfileLease.acquire(profile)
        app=create_bootstrap_application(profile, lease)
    calls=[]
    def fetch(owner, payload):
        with lease._operation_changed:
            assert not lease._active_operations.get(get_ident(), 0)
        calls.append((owner.root, owner._profile_lease, owner.application, dict(payload)))
        return {"interval":"1m", "paper_data_eligible":False}
    monkeypatch.setattr(Workbench, "_configured_history_fetch", fetch)
    request={"provider_id":"IFIND", "symbol":"600000.SH", "start":"2026-10-30T09:30:00+08:00", "end":"2026-10-30T15:00:00+08:00", "adjust":"raw", "interval":"1m"}
    try:
        result=bootstrap_workbench_for(app).execute("configured_history_fetch", request)
        assert result == {"interval":"1m", "paper_data_eligible":False}
        assert calls == [(profile, lease, app.paper_application, request)]
    finally:
        app.close(); lease.close()


def test_configured_fetch_retains_transfer_admission(tmp_path, monkeypatch):
    profile=tmp_path / "profile"; profile.mkdir()
    lease=ProfileLease.acquire(profile); app=create_bootstrap_application(profile, lease)
    calls=[]
    def deny(_self):
        raise BootstrapApplicationError("PROFILE_TRANSFER_ACTIVE")
    monkeypatch.setattr(type(app), "_require_transfer_execution", deny)
    monkeypatch.setattr(Workbench, "_configured_history_fetch", lambda *args: calls.append(args))
    try:
        with pytest.raises(BootstrapApplicationError, match="PROFILE_TRANSFER_ACTIVE"):
            bootstrap_workbench_for(app).execute("configured_history_fetch", {})
        assert calls == []
    finally:
        app.close(); lease.close()


def test_bootstrap_cold_ifind_observation_list_and_read_do_not_open_source_or_paper(tmp_path, monkeypatch):
    from aq_next.data.minute_replay_imports import MinuteReplayImportStore
    from aq_next.data.source_settings import DataSourceSettings
    from aq_next.data.ifind_history import IfindHistoryAdapter
    from test_ifind_minute_observation_storage import observation

    profile=tmp_path / 'profile'; profile.mkdir()
    lease=ProfileLease.acquire(profile); app=create_bootstrap_application(profile, lease)
    source, raw, rows=observation()
    saved=MinuteReplayImportStore(profile, profile_lease=lease).store_ifind_price_observation(source, raw, rows)
    def forbidden(*args, **kwargs):
        pytest.fail('cold read must not load source configuration or contact iFinD')
    monkeypatch.setattr(DataSourceSettings, '__init__', forbidden)
    monkeypatch.setattr(IfindHistoryAdapter, '__init__', forbidden)
    try:
        workbench=bootstrap_workbench_for(app)
        listed=workbench.execute('configured_history_fetch', {'provider_id':'IFIND','interval':'1m','operation':'list'})
        assert listed['observations'][0]['observation_id'] == saved['observation_id']
        cold=workbench.execute('configured_history_fetch', {'provider_id':'IFIND','interval':'1m','operation':'read','observation_id':saved['observation_id']})
        assert cold['rows'] == rows
        assert cold['cache_status'] == 'STORED_PRICE_ONLY'
        assert cold['paper_data_eligible'] is False
        assert cold['model_input_authorized'] is False
        assert app.paper_application is None
    finally:
        app.close(); lease.close()


def test_bootstrap_ifind_quote_reaches_original_provider_without_opening_paper(tmp_path, monkeypatch):
    import json
    from aq_next.data import configured_history
    from aq_next.data.ifind_history import _HttpReply, _RequestsTransport

    profile=tmp_path / 'profile'; profile.mkdir()
    lease=ProfileLease.acquire(profile); app=create_bootstrap_application(profile, lease)
    # Synthetic credentials only: the binding still carries this profile's
    # real, stable source revision, so the pre/post provider-I/O revision
    # recheck compares the owner's own value instead of an invented one.
    from aq_next.data.source_settings import DataSourceSettings
    revision = DataSourceSettings(profile, profile_lease=lease).revision('IFIND')
    monkeypatch.setattr(configured_history, '_load_binding', lambda provider, settings: (
        {'provider_id':'IFIND','auth_mode':'access_token', **revision},
        {'access_token':'controlled-quote-token'}))
    body={'errorcode':0,'tables':[{'thscode':'600000.SH','time':['2026-10-30 14:59:31'],
          'table':{'open':['10'],'high':['11'],'low':['9'],'latest':['10.5']}}]}
    calls=[]
    def post(_self, url, **kwargs):
        calls.append((url, kwargs['json_body']))
        assert not lease._active_operations.get(get_ident(), 0)
        return _HttpReply(200, body, json.dumps(body).encode())
    monkeypatch.setattr(_RequestsTransport, 'post', post)
    try:
        result=bootstrap_workbench_for(app).execute('configured_history_fetch',
            {'provider_id':'IFIND','operation':'quote','symbol':'600000.SH'})
        assert calls == [('https://quantapi.51ifind.com/api/v1/real_time_quotation',
                          {'codes':'600000.SH','indicators':'open,high,low,latest'})]
        assert result['quote']['latest'] == 10.5
        assert result['source']['provider_time'] == '2026-10-30T14:59:31+08:00'
        assert result['source']['freshness_status'] == 'UNVERIFIED'
        assert all(result[key] is False for key in ('paper_data_eligible','model_input_authorized','execution_authority'))
        assert result['cache_status'] == 'NOT_STORED' and app.paper_application is None
        assert 'controlled-quote-token' not in json.dumps(result)
    finally:
        app.close(); lease.close()
