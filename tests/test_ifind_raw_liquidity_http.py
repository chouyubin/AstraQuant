from __future__ import annotations

import json

import _lease_support
from test_data_source_revision import save_source
from test_ifind_minute_raw_liquidity import START, END
from test_workbench_http import bootstrap_serving
from aq_next.data.ifind_history import _HttpReply, _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.providers.secret_store import ProtectedSecretStore


def test_ifind_raw_minute_values_through_bootstrap_http(tmp_path, monkeypatch):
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
    raw = b'{"errorcode":0,"tables":[{"thscode":"600000.SH","time":["2026-10-31 10:30:00"],"table":{"volume":[9007199254740993.1000],"amount":[null]}}]}'

    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert url.endswith('/high_frequency')
        assert kwargs['headers']['access_token'] == 'controlled-revision-token'
        assert kwargs['json_body']['codes'] == '600000.SH'
        assert kwargs['json_body']['indicators'] == 'volume,amount'
        calls.append('raw-minute')
        return _HttpReply(200, None, raw)

    monkeypatch.setattr(_RequestsTransport, 'post', post)
    try:
        with bootstrap_serving(tmp_path) as (request, _, _):
            status, response = request('configured_history_fetch', {
                'provider_id': 'IFIND', 'operation': 'minute_raw_liquidity',
                'symbol': '600000.SH', 'start': START, 'end': END,
                'expected_source_revision': revision,
            })
            assert status == 200 and response['operation'] == 'minute_raw_liquidity'
            assert response['rows'] == [{'time': END, 'volume_raw': '9007199254740993.1000', 'amount_raw': None}]
            assert response['source']['source_revision'] == revision
            assert response['source']['volume_unit'] == response['source']['amount_unit'] == 'UNVERIFIED'
            assert response['source']['rights_status'] == 'UNKNOWN' and response['source']['status'] == 'PARTIAL'
            assert response['paper_data_eligible'] is False and response['model_input_authorized'] is False
            assert response['execution_authority'] is False and response['cache_status'] == 'NOT_STORED'
            assert 'controlled-revision-token' not in json.dumps(response)
        assert calls == ['raw-minute']
    finally:
        _lease_support.clear()
