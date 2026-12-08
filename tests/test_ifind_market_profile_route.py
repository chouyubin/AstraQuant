"""IFIND chart routing must stay inside the handler's exact profile."""
import json
from threading import get_ident
from urllib.request import urlopen

import pytest

from aq_next.data import configured_history
from aq_next.desktop import start_backend
from aq_next.market_terminal import MarketTerminal, MarketTerminalError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import Handler, handler_for_bootstrap, handler_for_workbench
from aq_next.workbench import Workbench


@pytest.mark.parametrize('owner_kind', ['bootstrap','workbench'])
def test_market_ifind_binds_real_handler_profile_and_avoids_broad_lease(tmp_path, monkeypatch, owner_kind):
    profile=tmp_path / 'profile'; profile.mkdir()
    lease=ProfileLease.acquire(profile); app=None
    seen=[]
    def source(symbol, *, interval, start, end, profile_root, profile_lease, expected_source_revision):
        assert not lease._active_operations.get(get_ident(), 0)
        assert expected_source_revision is None
        seen.append((symbol,interval,start,end,profile_root,profile_lease))
        return {'source_id':'CONTROLLED','data':{
            'source_revision':None,'source_revision_status':'EXTERNAL_ENV_UNTRACKED'}}
    def terminal_read(_self, symbol, *, interval, limit, provider_id, ifind_history_reader):
        assert provider_id == 'IFIND'
        return ifind_history_reader(symbol,interval=interval,start='2026-10-30',end='2026-10-31')
    monkeypatch.setattr(configured_history,'read_ifind_chart_history',source,raising=False)
    monkeypatch.setattr(MarketTerminal,'read',terminal_read)
    try:
        if owner_kind == 'bootstrap':
            app=create_bootstrap_application(profile,lease)
            handler=handler_for_bootstrap(app)
        else:
            handler=handler_for_workbench(Workbench(profile,profile_lease=lease))
        server=start_backend(handler=handler)
        try:
            with urlopen(server.url+'api/market-data?symbol=600000.SH&interval=1d&limit=20&provider_id=IFIND',timeout=3) as response:
                assert json.load(response) == {'source_id':'CONTROLLED','data':{
                    'source_revision':None,'source_revision_status':'EXTERNAL_ENV_UNTRACKED'}}
        finally:
            server.close()
        assert seen == [('600000.SH','1d','2026-10-30','2026-10-31',profile.resolve(),lease)]
        if app is not None:
            assert app.paper_application is None
    finally:
        if app is not None: app.close()
        lease.close()


def test_market_ifind_rejects_cross_profile_binding(tmp_path):
    left=tmp_path / 'left'; right=tmp_path / 'right'; left.mkdir(); right.mkdir()
    lease=ProfileLease.acquire(left)
    handler=object.__new__(Handler)
    handler._aqn_bootstrap=None
    handler._aqn_profile_root=right
    handler._aqn_profile_lease=lease
    try:
        with pytest.raises(MarketTerminalError,match='IFIND_PROFILE_BINDING_MISMATCH'):
            handler._ifind_market_profile_binding()
    finally:
        lease.close()


def test_actual_http_chart_path_renders_only_controlled_ifind_price_bars(tmp_path, monkeypatch):
    from datetime import datetime
    from aq_next.data.ifind_history import _HttpReply, _RequestsTransport
    from aq_next.data.source_settings import DataSourceSettings

    profile=tmp_path / 'profile'; profile.mkdir()
    lease=ProfileLease.acquire(profile)
    app=create_bootstrap_application(profile,lease)
    original_init=MarketTerminal.__init__
    monkeypatch.setattr(MarketTerminal,'__init__',
        lambda self, *a, **kw: original_init(self,*a,wall_clock=lambda:datetime.fromisoformat('2026-10-30T14:00:00+08:00'),**kw))
    monkeypatch.setattr(configured_history,'_load_binding', lambda provider, settings: (
        {'provider_id':'IFIND','auth_mode':'access_token'}, {'access_token':'controlled-chart'}))
    monkeypatch.setattr(DataSourceSettings, 'revision', lambda _self, provider: {
        'source_revision': None, 'source_revision_status': 'LEGACY_UNTRACKED'})
    body={'errorcode':0,'tables':[{'thscode':'600000.SH','time':['2026-10-30 14:00:00'],
          'table':{'open':[10],'high':[11],'low':[9],'close':[10.5]}}]}
    calls=[]
    def transport(_self,url,**kwargs):
        assert not lease._active_operations.get(get_ident(),0)
        calls.append(url)
        return _HttpReply(200,body,json.dumps(body).encode())
    monkeypatch.setattr(_RequestsTransport,'post',transport)
    server=start_backend(handler=handler_for_bootstrap(app))
    try:
        with urlopen(server.url+'api/market-data?symbol=600000.SH&interval=1m&limit=20&provider_id=IFIND',timeout=3) as reply:
            result=json.load(reply)
        assert calls == ['https://quantapi.51ifind.com/api/v1/high_frequency']
        assert result['bars'][0]['close'] == '10.5' and result['bars'][0]['volume'] is None
        assert result['quote']['previous_close'] is None
        assert result['data']['rights_status'] == 'UNKNOWN'
        assert result['data']['paper_data_eligible'] is False
        assert not (profile/'minute-replay-datasets').exists()
        assert not server.server.market_terminal.cached_marks()
        assert app.paper_application is None and 'controlled-chart' not in json.dumps(result)
    finally:
        server.close(); app.close(); lease.close()
