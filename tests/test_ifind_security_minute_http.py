from __future__ import annotations

import json
from datetime import datetime
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

import pytest

import _lease_support
from test_data_source_revision import save_source
from test_ifind_security_minute_chart import QUERY, SYMBOL, minute
from test_ifind_security_search import entities, reply
from test_workbench_http import bootstrap_serving
from aq_next.data.ifind_history import _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.market_terminal import MarketTerminal
from aq_next.providers.secret_store import ProtectedSecretStore


def test_verified_ifind_minute_chart_through_bootstrap_http(tmp_path, monkeypatch, capsys):
    records = {}

    def save_secret(store, value):
        records[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b'controlled-envelope')

    monkeypatch.setattr(ProtectedSecretStore, 'save', save_secret)
    monkeypatch.setattr(ProtectedSecretStore, 'read', lambda store: records[str(store.path)])
    lease = _lease_support.open_for(tmp_path)
    settings = DataSourceSettings(tmp_path, profile_lease=lease)
    revision = save_source(settings)['source_revision']
    calls = []

    def search(_self, url, **kwargs):
        assert not lease._active_operations
        assert url.endswith('/ds_service_basic/api/v1/get_entities')
        assert json.loads(kwargs['params']['entities']) == [QUERY]
        assert kwargs['params']['market'] == 'A股'
        calls.append('search')
        return reply(entities())

    def history(_self, url, **kwargs):
        assert not lease._active_operations
        assert url.endswith('/high_frequency')
        assert kwargs['json_body']['codes'] == SYMBOL
        calls.append('minute')
        return reply(minute())

    monkeypatch.setattr(_RequestsTransport, 'get', search)
    monkeypatch.setattr(_RequestsTransport, 'post', history)
    original_init = MarketTerminal.__init__

    def fixed_time_init(self, *args, **kwargs):
        kwargs['wall_clock'] = lambda: datetime.fromisoformat('2026-10-31T10:30:00+08:00')
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(MarketTerminal, '__init__', fixed_time_init)
    params = {'symbol': SYMBOL, 'provider_id': 'IFIND', 'interval': '1m',
              'security_query': QUERY, 'expected_source_revision': revision}
    try:
        with bootstrap_serving(tmp_path) as (_, root, _):
            with urlopen(root + '/api/market-data?' + urlencode(params), timeout=5) as response:
                payload = json.load(response)
            assert payload['security'] == {'query': QUERY, 'name': '提供方北交证券',
                                           'symbol': SYMBOL, 'verification': 'IFIND_GET_ENTITIES_RECHECKED'}
            assert payload['symbol'] == SYMBOL and payload['interval'] == '1m'
            assert payload['bars'][0]['close'] == '10.5'
            assert payload['bars'][0]['volume'] is None and payload['bars'][0]['amount'] is None
            assert payload['data']['source_revision'] == revision
            assert payload['data']['paper_data_eligible'] is False
            assert payload['data']['execution_authority'] is False
            for override in ({'interval': '1d'}, {'provider_id': 'EFINANCE'}, {'security_query': ' '}):
                with pytest.raises(HTTPError) as rejected:
                    urlopen(root + '/api/market-data?' + urlencode({**params, **override}), timeout=5)
                assert rejected.value.code == 422
            duplicate = urlencode(list(params.items()) + [('security_query', '另一证券')])
            with pytest.raises(HTTPError) as rejected:
                urlopen(root + '/api/market-data?' + duplicate, timeout=5)
            assert rejected.value.code == 422
        assert calls == ['search', 'minute']
        captured = capsys.readouterr()
        assert QUERY not in captured.err
        assert urlencode({'security_query': QUERY}) not in captured.err
        assert '[redacted]' in captured.err
    finally:
        _lease_support.clear()
