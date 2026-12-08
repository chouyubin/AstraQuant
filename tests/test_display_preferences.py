"""CONTROLLED display preferences through the actual leased desktop HTTP host."""
from contextlib import contextmanager
import hashlib
import json
import re
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.desktop import start_backend
from aq_next.web import handler_for_bootstrap
from test_paper_bootstrap import _bootstrap, _workbench


@contextmanager
def display_host(profile):
    application, lease = _bootstrap(profile)
    if application.account_setup()['can_initialize']:
        _workbench(application).execute('initialize_account', {
            'command_key': 'display-account-init', 'initial_cash': '100000.00'})
    handler = handler_for_bootstrap(application)
    backend = start_backend(handler=handler)
    try:
        with urlopen(backend.url + 'js/terminal.js', timeout=3) as response:
            token = json.loads(re.match(r'window\.__AQN_TOKEN=(.*?);',
                                       response.read().decode())[1])
        yield application, lease, backend, handler, token
    finally:
        backend.close()
        application.close()
        lease.close()


def request(backend, path, payload=None, token=None, **headers):
    if payload is not None:
        headers['Content-Type'] = 'application/json'
    if token is not None:
        headers['X-AQN-CSRF'] = token
    req = Request(backend.url + path,
                  data=None if payload is None else json.dumps(payload).encode(),
                  headers=headers)
    try:
        with urlopen(req, timeout=3) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def financial_files(profile):
    return {file.name: hashlib.sha256(file.read_bytes()).hexdigest()
            for file in profile.iterdir() if file.is_file()
            and file.suffix in {'.sqlite3', '.json', '.anchor'}
            and file.name != 'ui-preferences.json'}


def script_preferences(backend):
    with urlopen(backend.url + 'js/state.js', timeout=3) as response:
        script = response.read().decode()
    match = re.match(r'window\.__AQN_DISPLAY_PREFERENCES=(.*?);\n', script)
    assert match, 'shared state module needs profile-bound preferences before initialization'
    return json.loads(match[1])


def test_pending_initial_setup_is_bound_to_current_unconfigured_account(tmp_path):
    from pathlib import Path
    import subprocess
    import sys

    from test_paper_bootstrap import _configure_models, _derive_minimal

    profile = tmp_path / 'profile'
    route = 'api/display-preferences'
    old_payload = {'initial_scope_skipped': True}
    with display_host(profile) as (app, _lease, backend, _handler, token):
        account = app.account_setup()
        config = app.account_configuration()
        financial = financial_files(profile)
        assert config['status'] == 'UNCONFIGURED'
        draft = {'account_id': account['account']['account_id'], 'strategy_version': 'market-paper@1'}
        payload = {**old_payload, 'pending_initial_setup': draft}
        status, legacy = request(backend, route, old_payload, token)
        assert status == 200 and legacy == {'theme': 'light', 'persisted': False, **old_payload}
        assert request(backend, route) == (200, legacy)
        assert request(backend, route, {
            **payload, 'pending_initial_setup': {**draft, 'strategy_version': 'market-only@1'},
        }, token)[0] == 400
        announcement_draft = {**draft, 'strategy_version': 'paper-default@1'}
        assert request(backend, route, {
            **payload, 'pending_initial_setup': announcement_draft,
        }, token) == (200, {**legacy, 'pending_initial_setup': announcement_draft})
        status, saved = request(backend, route, payload, token)
        assert status == 200 and saved == {**legacy, 'pending_initial_setup': draft}
        assert request(backend, route, old_payload, token) == (200, saved)
        assert request(backend, route) == (200, saved)
        assert script_preferences(backend) == saved
        assert financial_files(profile) == financial
        assert app.account_setup() == account and app.account_configuration() == config

    child = subprocess.run(
        [sys.executable, '-c', """
import json
from pathlib import Path
import sys
from test_display_preferences import display_host, request, script_preferences
with display_host(Path(sys.argv[1])) as (_, _, backend, _, _):
    print(json.dumps([request(backend, 'api/display-preferences'), script_preferences(backend)]))
""", str(profile)],
        cwd=Path(__file__).parent,
        capture_output=True, text=True, timeout=35,
        check=True,
    )
    assert json.loads(child.stdout) == [[200, saved], saved]

    other_profile = tmp_path / 'other-profile'
    with display_host(other_profile) as (other, _lease, backend, _handler, token):
        assert other.account_setup()['account']['account_id'] != draft['account_id']
        # A copied display file still may not disclose or apply a foreign draft.
        (other_profile / 'ui-preferences.json').write_bytes((profile / 'ui-preferences.json').read_bytes())
        assert request(backend, route) == (200, legacy)
        assert script_preferences(backend) == legacy
        assert request(backend, route, payload, token)[0] == 409
        assert request(backend, route) == (200, legacy)

    with display_host(profile) as (app, lease, backend, _handler, token):
        _configure_models(profile, profile_lease=lease, quick='quick-model', deep='deep-model')
        workbench = _workbench(app)
        issued = workbench.execute('derive_account_configuration', {'minimal': _derive_minimal('quick-model')})
        workbench.execute('configure_account', {
            'command_key': 'display-complete-configuration', 'configuration': issued['configuration'],
        })
        config = app.account_configuration()
        assert config['status'] == 'CONFIGURED'
        assert config['configuration']['strategy_version'] == 'paper-default@1'
        financial = financial_files(profile)
        assert request(backend, route) == (200, legacy)
        assert script_preferences(backend) == legacy
        assert request(backend, route, payload, token)[0] == 409
        assert app.account_setup() == account and app.account_configuration() == config
        assert financial_files(profile) == financial


def test_theme_survives_new_http_origin_and_profile_reopen_without_financial_writes(tmp_path):
    profile = tmp_path / 'profile'
    with display_host(profile) as (app, _lease, backend, handler, token):
        account = app.account_setup()
        financial = financial_files(profile)
        assert request(backend, 'api/display-preferences') == (200, {'theme': 'light', 'persisted': False})
        assert not (profile / 'ui-preferences.json').exists()
        assert request(backend, 'api/display-preferences', {'theme': 'dark'}, token) == (
            200, {'theme': 'dark', 'persisted': True})
        other_origin = start_backend(handler=handler)
        try:
            assert other_origin.url != backend.url
            assert script_preferences(other_origin) == {'theme': 'dark', 'persisted': True}
        finally:
            other_origin.close()
        assert financial_files(profile) == financial
        assert app.account_setup() == account
    with display_host(profile) as (app, _lease, backend, _handler, token):
        assert script_preferences(backend) == {'theme': 'dark', 'persisted': True}
        assert request(backend, 'api/display-preferences', {'theme': 'light'}, token) == (
            200, {'theme': 'light', 'persisted': True})
        assert financial_files(profile) == financial
        assert app.account_setup() == account


def test_chart_watchlist_survives_new_origin_and_keeps_theme_and_account_independent(tmp_path):
    profile = tmp_path / 'profile'
    add = {'watchlist_symbol': '002023.SZ', 'watchlist_present': True}
    with display_host(profile) as (app, _lease, backend, _handler, token):
        account, financial = app.account_setup(), financial_files(profile)
        assert request(backend, 'api/display-preferences', add, token) == (
            200, {'theme': 'light', 'persisted': False, 'chart_watchlist': ['002023.SZ']})
        assert request(backend, 'api/display-preferences', {'theme': 'dark'}, token)[1]['chart_watchlist'] == ['002023.SZ']
        assert request(backend, 'api/display-preferences', {**add, 'watchlist_symbol': 'BAD'}, token)[0] == 400
        assert account == app.account_setup() and financial == financial_files(profile)
    with display_host(profile) as (app, _lease, backend, _handler, token):
        assert script_preferences(backend) == {'theme': 'dark', 'persisted': True, 'chart_watchlist': ['002023.SZ']}
        assert request(backend, 'api/display-preferences', {**add, 'watchlist_present': False}, token) == (
            200, {'theme': 'dark', 'persisted': True, 'chart_watchlist': []})
        assert account == app.account_setup() and financial == financial_files(profile)


def test_replace_selected_watchlist_symbol_is_atomic_and_survives_profile_reopen(tmp_path, monkeypatch):
    from aq_next.persistence import display_preferences

    profile = tmp_path / 'profile'
    route = 'api/display-preferences'
    first, second, replacement = '002023.SZ', '601899.SH', '603992.SH'
    replace = {'replace_watchlist_symbol': first, 'with_watchlist_symbol': replacement,
               'expected_watchlist': [first, second]}
    with display_host(profile) as (app, _lease, backend, _handler, token):
        initial_financial = financial_files(profile)
        initial_account = app.account_setup()
        for symbol in (first, second):
            assert request(backend, route, {'watchlist_symbol': symbol, 'watchlist_present': True}, token)[0] == 200
        assert request(backend, route, {'chart_selected_symbol': first}, token)[0] == 200
        assert request(backend, route, {'candidate_symbols': [first], 'expected_candidate_symbols': []}, token)[0] == 200
        assert request(backend, route, {**replace, 'expected_watchlist': [first]}, token)[0] == 409
        assert request(backend, route, {**replace, 'with_watchlist_symbol': second}, token)[0] == 409
        before = request(backend, route)[1]
        with monkeypatch.context() as patch:
            def unavailable(*_args, **_kwargs):
                raise OSError('controlled replacement failure')
            patch.setattr(display_preferences, 'atomic_write', unavailable)
            assert request(backend, route, replace, token)[0] == 503
        assert request(backend, route)[1] == before
        code, after = request(backend, route, replace, token)
        assert code == 200
        assert after['chart_watchlist'] == [replacement, second]
        assert after['chart_selected_symbol'] == replacement
        assert after['candidate_symbols'] == [first]
        assert request(backend, route, {'chart_selected_symbol': first}, token)[0] == 409
        assert app.account_setup() == initial_account
        assert financial_files(profile) == initial_financial
    with display_host(profile) as (_app, _lease, backend, _handler, token):
        assert script_preferences(backend)['chart_selected_symbol'] == replacement
        remove = {'watchlist_symbol': replacement, 'watchlist_present': False}
        code, after = request(backend, route, remove, token)
        assert code == 200 and 'chart_selected_symbol' not in after
        assert after['chart_watchlist'] == [second]
        assert after['candidate_symbols'] == [first]


def test_candidate_stock_pool_is_reviewed_and_persisted_without_financial_writes(tmp_path):
    profile = tmp_path / 'profile'
    route = 'api/display-preferences'
    first, second = '002023.SZ', '601899.SH'
    with display_host(profile) as (app, _lease, backend, _handler, token):
        account, financial = app.account_setup(), financial_files(profile)
        for symbol in (first, second):
            assert request(backend, route, {'watchlist_symbol': symbol, 'watchlist_present': True}, token)[0] == 200
        assert request(backend, route, {'watchlist_symbol': second, 'watchlist_present': False,
                                        'expected_watchlist': [second]}, token)[0] == 409
        assert request(backend, route, {'candidate_symbols': [first], 'expected_candidate_symbols': []}, token)[0] == 200
        assert request(backend, route, {'candidate_symbols': [second], 'expected_candidate_symbols': []}, token)[0] == 409
        assert request(backend, route, {'candidate_symbols': ['603992.SH'],
                                        'expected_candidate_symbols': [first]}, token)[0] == 409
        assert request(backend, route, {'candidate_symbols': [second],
                                        'expected_candidate_symbols': [first]}, token)[0] == 200
        assert account == app.account_setup() and financial == financial_files(profile)
    with display_host(profile) as (app, _lease, backend, _handler, _token):
        prefs = script_preferences(backend)
        assert prefs['candidate_symbols'] == [second]
        assert prefs['chart_watchlist'] == [first, second]
        assert account == app.account_setup() and financial == financial_files(profile)


@pytest.mark.parametrize('payload', [
    {'theme': 'system'}, {'theme': True}, {'theme': []},
    {'theme': 'dark', 'new_enabled': True}, {},
])
def test_invalid_display_write_does_not_create_a_file_or_change_the_account(tmp_path, payload):
    profile = tmp_path / 'profile'
    with display_host(profile) as (app, _lease, backend, _handler, token):
        account, files = app.account_setup(), financial_files(profile)
        assert request(backend, 'api/display-preferences', payload, token)[0] == 400
        assert not (profile / 'ui-preferences.json').exists()
        assert financial_files(profile) == files and app.account_setup() == account


def test_theme_write_keeps_existing_host_origin_and_csrf_guards(tmp_path):
    profile = tmp_path / 'profile'
    with display_host(profile) as (_app, _lease, backend, _handler, token):
        assert request(backend, 'api/display-preferences', {'theme': 'dark'})[0] == 403
        assert request(backend, 'api/display-preferences', {'theme': 'dark'}, token,
                       Origin='https://example.invalid')[0] == 403
        assert request(backend, 'api/display-preferences', {'theme': 'dark'}, token,
                       Host='example.invalid')[0] == 403
        assert not (profile / 'ui-preferences.json').exists()


def test_corrupt_preferences_are_reported_and_preserved_on_read(tmp_path):
    profile = tmp_path / 'profile'
    with display_host(profile) as (_app, _lease, backend, _handler, _token):
        path = profile / 'ui-preferences.json'
        path.write_bytes(b'{broken-display-setting')
        before = path.read_bytes()
        status, body = request(backend, 'api/display-preferences')
        assert status == 503 and body['code'] == 'DISPLAY_PREFERENCES_INVALID'
        assert script_preferences(backend) == {
            'theme': 'light', 'persisted': False, 'code': 'DISPLAY_PREFERENCES_INVALID'}
        assert path.read_bytes() == before


def test_lost_profile_lease_blocks_display_write_without_touching_existing_bytes(tmp_path):
    profile = tmp_path / 'profile'
    with display_host(profile) as (_app, lease, backend, _handler, token):
        assert request(backend, 'api/display-preferences', {'theme': 'dark'}, token)[0] == 200
        path = profile / 'ui-preferences.json'
        before = path.read_bytes()
        lease.close()
        assert request(backend, 'api/display-preferences', {'theme': 'light'}, token)[0] == 503
        assert path.read_bytes() == before


def test_atomic_display_write_failure_keeps_last_saved_preference(tmp_path, monkeypatch):
    import aq_next.providers.secret_store as file_io

    profile = tmp_path / 'profile'
    with display_host(profile) as (_app, _lease, backend, _handler, token):
        assert request(backend, 'api/display-preferences', {'theme': 'dark'}, token)[0] == 200
        path = profile / 'ui-preferences.json'
        before = path.read_bytes()

        def fail_replace(*_args, **_kwargs):
            raise OSError('controlled atomic replace failure')

        monkeypatch.setattr(file_io.os, 'replace', fail_replace)
        assert request(backend, 'api/display-preferences', {'theme': 'light'}, token)[0] == 503
        assert path.read_bytes() == before
        assert request(backend, 'api/display-preferences') == (200, {'theme': 'dark', 'persisted': True})
        assert not list(profile.glob('.aqn-write-*'))


def test_linked_preference_file_is_rejected_without_reading_or_replacing_its_target(tmp_path):
    import os

    profile = tmp_path / 'profile'
    with display_host(profile) as (app, _lease, backend, _handler, token):
        target = tmp_path / 'other-owned-display.json'
        original = b'{"schema":"AQN-DISPLAY-PREFERENCES/1","theme":"dark"}'
        target.write_bytes(original)
        os.link(target, profile / 'ui-preferences.json')
        account, files = app.account_setup(), financial_files(profile)
        assert request(backend, 'api/display-preferences')[0] == 503
        assert request(backend, 'api/display-preferences', {'theme': 'light'}, token)[0] == 503
        assert target.read_bytes() == original
        assert (profile / 'ui-preferences.json').stat().st_nlink == 2
        assert financial_files(profile) == files and app.account_setup() == account


def test_custom_profile_handler_requires_the_matching_explicit_lease(tmp_path):
    from aq_next.web import handler_for_profile

    profile = tmp_path / 'profile'
    with display_host(profile) as (_app, lease, _backend, _handler, _token):
        other = tmp_path / 'other-profile'
        other.mkdir()
        with pytest.raises(ValueError, match='DISPLAY_PREFERENCES_PROFILE_MISMATCH'):
            handler_for_profile(other, profile_lease=lease)
        handler = handler_for_profile(profile, profile_lease=lease)
        backend = start_backend(handler=handler)
        try:
            assert request(backend, 'api/display-preferences') == (200, {'theme': 'light', 'persisted': False})
            assert script_preferences(backend) == {'theme': 'light', 'persisted': False}
        finally:
            backend.close()
        assert not (other / 'ui-preferences.json').exists()


def test_unleased_handler_cannot_infer_display_write_authority_from_a_profile_path(tmp_path):
    from aq_next.web import handler_for_profile

    profile = tmp_path / 'profile'
    profile.mkdir()
    backend = start_backend(handler=handler_for_profile(profile))
    try:
        assert request(backend, 'api/display-preferences') == (
            503, {'error': 'DISPLAY_PREFERENCES_UNAVAILABLE', 'code': 'DISPLAY_PREFERENCES_UNAVAILABLE'})
        assert script_preferences(backend)['code'] == 'DISPLAY_PREFERENCES_UNAVAILABLE'
        assert list(profile.iterdir()) == []
    finally:
        backend.close()
