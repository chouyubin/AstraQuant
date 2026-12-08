"""Non-financial display preferences for one explicitly leased profile."""
from __future__ import annotations

import json
import re
from threading import RLock

from aq_next.paper_account import (
    PaperAccountError, inspect_initialized_account, profile_initialization_lock,
)
from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration
from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import atomic_write


_PREFERENCE_FIELDS = {
    'chart_watchlist', 'candidate_symbols', 'initial_scope_skipped',
    'pending_initial_setup', 'chart_selected_symbol',
}
_INITIAL_SETUP_STRATEGIES = ('market-paper@1', 'paper-default@1')
_CHART_SYMBOL = re.compile(r'(?:(?:60[0135]|68[89])\d{3}\.SH|(?:00[0123]|30[01])\d{3}\.SZ)')

def _chart_symbol(value):
    return type(value) is str and _CHART_SYMBOL.fullmatch(value) is not None


def _chart_symbol_list(rows):
    return (type(rows) is list and len(rows) <= 16
            and all(_chart_symbol(row) for row in rows) and len(set(rows)) == len(rows))


def _valid_pending_initial_setup(value):
    if type(value) is not dict or set(value) != {'account_id', 'strategy_version'}:
        return False
    account_id = value['account_id']
    return (type(account_id) is str and 0 < len(account_id) <= 256
            and type(value['strategy_version']) is str
            and value['strategy_version'] in _INITIAL_SETUP_STRATEGIES)


class DisplayPreferencesError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class DisplayPreferences:
    def __init__(self, lease: ProfileLease):
        if type(lease) is not ProfileLease:
            raise DisplayPreferencesError('DISPLAY_PREFERENCES_LEASE_REQUIRED')
        self.root = lease.profile_root
        self.path = self.root / 'ui-preferences.json'
        self._lease = lease
        self._lock = RLock()

    def _check_path(self):
        assert_owned_directory(self.root)
        return assert_regular_owned_file(self.path, allow_missing=True)

    def _matches_pending_account(self, draft) -> bool:
        with profile_initialization_lock(self.root):
            try:
                if inspect_account_configuration(self.root)['status'] != 'UNCONFIGURED':
                    return False
                setup = inspect_initialized_account(self.root)
            except (PaperAccountError, PaperAccountConfigError):
                return False
            return setup is not None and setup['account']['account_id'] == draft['account_id']

    def read(self) -> dict:
        with self._lock, self._lease.operation():
            file = self._check_path()
            if file is None:
                return {'theme': 'light', 'persisted': False}
            try:
                if file.st_size > 4096:
                    raise ValueError('display preference too large')
                with self.path.open('rb') as stream:
                    raw = stream.read(4097)
                if len(raw) > 4096:
                    raise ValueError('display preference too large')
                value = json.loads(raw)
                if (type(value) is not dict or set(value) - ({'schema', 'theme'} | _PREFERENCE_FIELDS)
                        or value.get('schema') != 'AQN-DISPLAY-PREFERENCES/1'
                        or type(value.get('theme', 'light')) is not str
                        or value.get('theme', 'light') not in {'light', 'dark'}):
                    raise ValueError('display preference invalid')
                if 'initial_scope_skipped' in value and value['initial_scope_skipped'] is not True:
                    raise ValueError('display setup preference invalid')
                if ('pending_initial_setup' in value
                        and not _valid_pending_initial_setup(value['pending_initial_setup'])):
                    raise ValueError('display setup draft invalid')
                for key in ('chart_watchlist', 'candidate_symbols'):
                    if key in value and not _chart_symbol_list(value[key]):
                        raise ValueError('display symbols invalid')
                if ('chart_selected_symbol' in value
                        and value['chart_selected_symbol'] not in value.get('chart_watchlist', [])):
                    raise ValueError('display selected symbol invalid')
            except (ValueError, UnicodeDecodeError) as error:
                raise DisplayPreferencesError('DISPLAY_PREFERENCES_INVALID') from error
            draft = value.get('pending_initial_setup')
            if draft is not None and not self._matches_pending_account(draft):
                del value['pending_initial_setup']
            return {'theme': 'light', 'persisted': 'theme' in value, **{key: value[key] for key in _PREFERENCE_FIELDS | {'theme'} if key in value}}

    def save(self, payload: dict) -> dict:
        if type(payload) is not dict:
            raise DisplayPreferencesError('DISPLAY_PREFERENCES_REQUEST_INVALID')
        if set(payload) == {'theme'} and type(payload['theme']) is str and payload['theme'] in {'light', 'dark'}:
            theme = payload['theme']
            edit = 'theme'
        elif (set(payload) in ({'watchlist_symbol', 'watchlist_present'},
                              {'watchlist_symbol', 'watchlist_present', 'expected_watchlist'})
              and _chart_symbol(payload['watchlist_symbol']) and type(payload['watchlist_present']) is bool
              and _chart_symbol_list(payload.get('expected_watchlist', []))):
            theme = None
            edit = 'watchlist'
        elif (set(payload) == {'replace_watchlist_symbol', 'with_watchlist_symbol', 'expected_watchlist'}
              and _chart_symbol(payload['replace_watchlist_symbol']) and _chart_symbol(payload['with_watchlist_symbol'])
              and _chart_symbol_list(payload['expected_watchlist'])):
            edit = 'replace_watchlist'
        elif set(payload) == {'chart_selected_symbol'} and _chart_symbol(payload['chart_selected_symbol']):
            edit = 'select_chart'
        elif (set(payload) == {'candidate_symbols', 'expected_candidate_symbols'}
              and _chart_symbol_list(payload['candidate_symbols']) and payload['candidate_symbols']
              and _chart_symbol_list(payload['expected_candidate_symbols'])):
            theme = None
            edit = 'candidates'
        elif (set(payload) in ({'initial_scope_skipped'}, {'initial_scope_skipped', 'pending_initial_setup'})
              and payload['initial_scope_skipped'] is True
              and ('pending_initial_setup' not in payload
                   or _valid_pending_initial_setup(payload['pending_initial_setup']))):
            theme = None
            edit = 'initial_scope'
        else:
            raise DisplayPreferencesError('DISPLAY_PREFERENCES_REQUEST_INVALID')
        # Initial configuration uses the same profile lock. Keep account
        # validation and the atomic draft write on the same side of that save.
        with self._lock, self._lease.operation(), profile_initialization_lock(self.root):
            value = self.read()
            if edit == 'watchlist':
                symbol = payload['watchlist_symbol']
                rows = value.get('chart_watchlist', [])
                if 'expected_watchlist' in payload and payload['expected_watchlist'] != rows:
                    raise DisplayPreferencesError('DISPLAY_WATCHLIST_CHANGED')
                if payload['watchlist_present'] and symbol not in rows:
                    if len(rows) >= 16:
                        raise DisplayPreferencesError('DISPLAY_PREFERENCES_REQUEST_INVALID')
                    rows = [*rows, symbol]
                elif not payload['watchlist_present']:
                    rows = [item for item in rows if item != symbol]
                value['chart_watchlist'] = rows
                if value.get('chart_selected_symbol') not in rows:
                    value.pop('chart_selected_symbol', None)
            elif edit == 'replace_watchlist':
                rows = value.get('chart_watchlist', [])
                old = payload['replace_watchlist_symbol']
                new = payload['with_watchlist_symbol']
                if payload['expected_watchlist'] != rows or old not in rows or new in rows:
                    raise DisplayPreferencesError('DISPLAY_WATCHLIST_CHANGED')
                value['chart_watchlist'] = [new if item == old else item for item in rows]
                if value.get('chart_selected_symbol') == old:
                    value['chart_selected_symbol'] = new
            elif edit == 'select_chart':
                symbol = payload['chart_selected_symbol']
                if symbol not in value.get('chart_watchlist', []):
                    raise DisplayPreferencesError('DISPLAY_WATCHLIST_CHANGED')
                value['chart_selected_symbol'] = symbol
            elif edit == 'candidates':
                if (payload['expected_candidate_symbols'] != value.get('candidate_symbols', [])
                        or not set(payload['candidate_symbols']).issubset(value.get('chart_watchlist', []))):
                    raise DisplayPreferencesError('DISPLAY_WATCHLIST_CHANGED')
                value['candidate_symbols'] = payload['candidate_symbols']
            elif edit == 'initial_scope':
                draft = payload.get('pending_initial_setup')
                if draft is not None:
                    if not self._matches_pending_account(draft):
                        raise DisplayPreferencesError('DISPLAY_INITIAL_SETUP_ACCOUNT_MISMATCH')
                    value['pending_initial_setup'] = draft
                value['initial_scope_skipped'] = True
            else:
                value['theme'] = theme
            theme_persisted = edit == 'theme' or value['persisted']
            raw = json.dumps({'schema': 'AQN-DISPLAY-PREFERENCES/1', **{
                key: field for key, field in value.items() if key in _PREFERENCE_FIELDS or (key == 'theme' and theme_persisted)
            }}, sort_keys=True).encode('utf-8')
            with self._lease.commit_operation():
                self._check_path()
                atomic_write(self.path, raw, profile_lease=self._lease)
            return {**value, 'persisted': theme_persisted}
