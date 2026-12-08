"""CONTROLLED history reads reuse verified source owners and the events API."""
import sqlite3
from threading import Event, Thread

import pytest

from aq_next.execution.risk_event_stream import RiskEventStream, RiskEventStreamError
from test_ledger_round_quota import accept
from test_paper_event_projection import component_projection, events
from test_risk_http_routes import _get, risk_app, risk_serving
from test_workbench import issued_application
from test_transaction_ledger import evidence, terms
from test_research_team_records import _role_record, _run_record
from aq_next.research.team_records import TeamRecordStore


def test_frozen_history_pages_do_not_absorb_concurrent_financial_events(isolated_profile_lease_factory, tmp_path):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (projection, ledger, _clock, *_):
        accepted, _ = accept(ledger, 'first-history')
        original = events(projection)
        first = projection.stream.query(limit=2)
        boundary = first['through_event_id']
        generation = first['generation']
        ledger.cancel('later-cancel', ledger.snapshot()['version'], accepted['order_id'])
        accept(ledger, 'later-history')
        assert projection.catch_up()['code'] is None
        before = ledger.snapshot()
        collected = list(first['events'])
        page = first
        while page['has_more']:
            page = projection.stream.query(since_event_id=page['next_since'], limit=2,
                                           through_event_id=boundary, generation=generation)
            collected.extend(page['events'])
        assert collected == original
        assert page['latest_event_id'] > boundary
        assert ledger.snapshot() == before


def test_history_date_symbol_and_event_filters_preserve_actual_fill_fee(isolated_profile_lease_factory, tmp_path):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (projection, ledger, clock, *_):
        accepted, _ = accept(ledger, 'history-fee')
        clock.value = '2026-09-15T16:01:00+08:00'
        receipt = ledger.confirm('history-confirm', ledger.snapshot()['version'],
                                 accepted['order_id'], evidence(terms()))
        all_events = events(projection)
        before = ledger.snapshot()
        page = projection.stream.query(filters={'from_day': '2026-09-15', 'to_day': '2026-09-15',
                                                 'instrument_id': terms().instrument_id, 'event_type': 'FILL_RECORDED'})
        assert len(page['events']) == 1
        fill = page['events'][0]
        assert fill in all_events
        assert fill['payload']['fee'] == receipt['result']['fees']
        assert fill['references']['fill_id'] == 'history-confirm'
        assert ledger.snapshot() == before
        assert projection.stream.query(filters={'to_day': '2026-09-14'})['events'] == []


@pytest.mark.parametrize('filters', [
    {'from_day': '2026-02-30'}, {'to_day': '2026-2-01'},
    {'from_day': '2026-09-16', 'to_day': '2026-09-15'},
    {'from_day': "2026-09-15' OR 1=1--"}, {'to_day': True},
])
def test_invalid_history_dates_are_rejected_without_reinterpreting_time(isolated_profile_lease_factory, tmp_path, filters):
    stream = RiskEventStream(tmp_path/'risk.sqlite3', profile_lease=isolated_profile_lease_factory((tmp_path/'risk.sqlite3').parent))
    with pytest.raises(RiskEventStreamError, match='EVENT_FILTER_INVALID'):
        stream.query(filters=filters)


def test_rebuilt_cache_invalidates_history_generation_and_unknown_dates_stay_unknown(isolated_profile_lease_factory, tmp_path):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (projection, ledger, *_):
        accept(ledger, 'history-generation')
        original = events(projection)
        captured = projection.stream.query()
        with sqlite3.connect(projection.stream.path) as db:
            db.execute('DROP TABLE risk_events')
        projection.stream = RiskEventStream(projection.stream.path, profile_lease=isolated_profile_lease_factory((projection.stream.path).parent))
        assert events(projection)
        with pytest.raises(RiskEventStreamError, match='EVENT_CURSOR_INVALID'):
            projection.stream.query(generation=captured['generation'],
                                    through_event_id=captured['through_event_id'])
        projection.stream.append_event('CONTROLLED_UNKNOWN_DAY', 1, 'ERROR_RECOVERABLE',
            trading_day=None, occurred_at=None, time_basis='SOURCE_TIME_UNKNOWN',
            payload={'component': 'history-test', 'recoverable_code': 'UNKNOWN_DAY'},
            account_id=ledger.snapshot()['account_id'])
        unfiltered = projection.stream.query()['events']
        filtered = projection.stream.query(filters={'from_day': '2026-09-15'})['events']
        unknown = next(row for row in unfiltered if row['source'] == 'CONTROLLED_UNKNOWN_DAY')
        assert unknown['trading_day'] is None and unknown['occurred_at'] is None
        assert unknown not in filtered
        assert {row['digest'] for row in filtered} == {row['digest'] for row in original}


def test_actual_events_http_supports_fixed_history_cursor_and_account_identity(risk_app):
    application, hub, account = risk_app
    stream = hub['event_stream']
    for index in range(3):
        stream.append_event('CONTROLLED_HTTP_HISTORY', index, 'RISK_EVALUATED',
                            trading_day='2026-09-15', account_id=account, payload={'outcome': 'PASS'})
    with risk_serving(application, None) as (root, _token):
        status, first = _get(root, '/api/events?limit=1&from_day=2026-09-15&to_day=2026-09-15')
        assert status == 200
        assert first['account_id'] == account
        boundary, generation = first['through_event_id'], first['generation']
        stream.append_event('CONTROLLED_HTTP_HISTORY', 3, 'RISK_EVALUATED',
                            trading_day='2026-09-15', account_id=account, payload={'outcome': 'PASS'})
        status, rest = _get(root, f'/api/events?since={first["next_since"]}&through={boundary}&generation={generation}')
        assert status == 200
        assert [row['event_id'] for row in first['events'] + rest['events']] == [1,2,3]
        status, body = _get(root, f'/api/events?through={boundary}&generation=wrong-account-cache')
        assert status == 400 and body['code'] == 'EVENT_CURSOR_INVALID'
        status, body = _get(root, '/api/events?from_day=2026-02-30')
        assert status == 400 and body['code'] == 'EVENT_FILTER_INVALID'


def test_http_event_boundary_and_source_heads_share_the_projection_read(issued_application, monkeypatch):
    app = issued_application
    projection = app._ensure_risk_hub()['event_projection']
    team = TeamRecordStore(
        app.profile_dir, profile_lease=app._profile_lease
    )
    def append_role_fact(key):
        # The original source verifier requires a matching persisted run for
        # every role. These are failed synthetic runs with no intent/order.
        team.put_run(_run_record(run_id=key, task_id=key, status="FAILED", intent_actions=()))
        team.put_role(_role_record(record_id=key, run_id=key, task_id=key))

    append_role_fact("history-read-1")
    projection_state = projection.catch_up()
    assert projection_state["code"] is None, projection_state
    original = projection.catch_up
    native_query = projection.stream.query
    entered, release, competing_started, competing_done = Event(), Event(), Event(), Event()
    paused = False
    results, failures = {}, []

    def cached_query_with_response_barrier(**options):
        nonlocal paused
        page = native_query(**options)
        if not paused:
            paused = True
            entered.set()
            assert release.wait(5), 'controlled cached response barrier timed out'
        return page

    def competing_projection():
        try:
            competing_started.set()
            original()
        except BaseException as error:
            failures.append(error)
        finally:
            competing_done.set()

    monkeypatch.setattr(projection.stream, "query", cached_query_with_response_barrier)
    before = app._runtime._coordinator.ledger.snapshot()
    with risk_serving(app, None) as (root, _token):
        def read_history():
            try:
                results['response'] = _get(root, '/api/events?limit=200')
            except BaseException as error:
                failures.append(error)

        reader = Thread(target=read_history)
        competing = Thread(target=competing_projection)
        reader.start()
        try:
            assert entered.wait(5)
            commit_mutex = app._runtime._session_store._record_lock
            assert commit_mutex.acquire(False), 'history must not hold the financial completion mutex'
            commit_mutex.release()
            # A source owner can append without the presentation mutex. The
            # other projector must wait until this response has read its cut.
            append_role_fact("history-read-2")
            competing.start()
            assert competing_started.wait(5)
            blocked = not competing_done.wait(.1)
        finally:
            release.set()
            reader.join(5)
            if competing.ident is not None:
                competing.join(5)
        assert not failures and not reader.is_alive() and not competing.is_alive()
    status, body = results['response']
    assert status == 200
    assert body["projection"]["status"] == "CACHE_ONLY"
    roles = [row for row in body['events'] if row['source'].startswith('team.roles/v1/')]
    head = next(source for source in body['projection']['sources'] if source['source'] == 'team.roles/v1')
    assert max(row['source_seq'] for row in roles) <= head['head_seq']
    assert blocked, 'concurrent catch-up crossed the declared response cut'
    assert {row['source_seq'] for row in roles} == {1}
    assert any(row['source_seq'] == 2 and row['source'].startswith('team.roles/v1/')
               for row in projection.stream.query()['events'])
    assert app._runtime._coordinator.ledger.snapshot() == before


def test_invalid_history_query_does_not_run_a_projection_pass(isolated_profile_lease_factory, tmp_path):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (projection, *_):
        def forbidden(**_kwargs):
            pytest.fail('invalid query must not project source records')
        projection.catch_up = forbidden
        with pytest.raises(RiskEventStreamError, match='EVENT_FILTER_INVALID'):
            projection.query(filters={'from_day': '2026-02-30'})


def test_history_query_after_lease_loss_has_no_cache_read_or_write(isolated_profile_lease_factory, tmp_path):
    with component_projection(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory) as (projection, _ledger, _clock, scheduler, *_):
        scheduler._profile_lease.close()
        before = projection.stream.path.read_bytes()
        projection.stream.query = lambda **_kwargs: pytest.fail('lost owner must not query the cache')
        with pytest.raises(RiskEventStreamError, match='PROFILE_LEASE_NOT_OWNER'):
            projection.query()
        assert projection.stream.path.read_bytes() == before

