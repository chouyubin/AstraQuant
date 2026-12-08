from __future__ import annotations

import json

import pytest

import _lease_support
from test_data_source_revision import save_source
from test_workbench_http import bootstrap_serving
from aq_next.data.ifind_history import _HttpReply, _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.providers.secret_store import ProtectedSecretStore


def test_ifind_security_search_and_verified_quote_through_bootstrap_http(tmp_path, monkeypatch):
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
    symbol = '920799.BJ'
    query = '测试证券'
    search = {'thscodes': [symbol], 'datas': [{'thscode': symbol, 'name': query}]}
    quote = {'errorcode': 0, 'tables': [{'thscode': symbol, 'time': ['2026-10-30 14:00:01'],
              'table': {'open': [10], 'high': [11], 'low': [9], 'latest': [10.5]}}]}

    def get(_self, url, **kwargs):
        assert not lease._active_operations
        assert url == 'https://quantapi.51ifind.com/ds_service_basic/api/v1/get_entities'
        assert kwargs['headers']['access_token'] == 'controlled-revision-token'
        assert json.loads(kwargs['params']['entities']) == [query]
        assert kwargs['params']['market'] == 'A股'
        calls.append('search')
        return _HttpReply(200, search)

    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert url.endswith('/real_time_quotation')
        assert kwargs['headers']['access_token'] == 'controlled-revision-token'
        calls.append('quote')
        return _HttpReply(200, quote)

    monkeypatch.setattr(_RequestsTransport, 'get', get)
    monkeypatch.setattr(_RequestsTransport, 'post', post)
    try:
        with bootstrap_serving(tmp_path) as (request, _, _):
            status, result = request('configured_history_fetch', {
                'provider_id': 'IFIND', 'operation': 'search_security',
                'query': query, 'expected_source_revision': revision,
            })
            assert status == 200
            assert result['operation'] == 'search_security'
            assert result['candidates'] == [{'name': query, 'symbol': symbol}]
            assert result['source']['source_revision'] == revision
            status, result = request('configured_history_fetch', {
                'provider_id': 'IFIND', 'operation': 'quote_by_security',
                'query': query, 'symbol': symbol, 'expected_source_revision': revision,
            })
            assert status == 200
            assert result['operation'] == 'quote' and result['symbol'] == symbol
            assert result['security'] == {'query': query, 'name': query, 'symbol': symbol,
                                         'verification': 'IFIND_GET_ENTITIES_RECHECKED'}
            assert result['quote']['latest'] == 10.5
            assert result['source']['source_revision'] == revision
            assert result['execution_authority'] is False
            assert result['paper_data_eligible'] is False
            assert 'controlled-revision-token' not in json.dumps(result)
        assert calls == ['search', 'search', 'quote']
    finally:
        _lease_support.clear()
