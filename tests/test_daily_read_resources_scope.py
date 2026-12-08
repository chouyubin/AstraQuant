"""Daily DATA-view resource scope remains separate from model qualification."""
from threading import Thread
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_source import (
    DailyScopeSourceViewError, daily_scope_source_view,
)
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
from test_daily_scope_account_source import _host, _view
from test_daily_source_consumer_binding import daily_source_host
from test_daily_scope_source_view import _future_task


def _read_digest(host, *, application=None):
    root = host.application
    return host.resources.daily_read_resources_scope_digest(
        application=root if application is None else application,
        profile_lease=root._profile_lease,
        execution_policy=root._spec.policy,
    )


def test_account_data_scope_survives_model_revoke_but_phase_scope_stays_strict(daily_source_host):
    host = _host(daily_source_host)
    resources = host.resources
    application = host.application
    owner = resources._runtime_qualification_owner
    phase_before = resources.phase_selection_resources_scope_digest(
        application=application, profile_lease=application._profile_lease,
        execution_policy=application._spec.policy,
    )

    with _view(host) as view:
        assert view.purpose == "ACCOUNT_OBSERVATION"
        before_epoch = owner._daily_source_use_epoch()
        before = _read_digest(host)
        owner.revoke()
        after_epoch = owner._daily_source_use_epoch()
        after = _read_digest(host)

        assert before != after
        assert after_epoch != before_epoch
        assert after_epoch["owner_source_use_generation"] == (
            before_epoch["owner_source_use_generation"] + 1
        )
        with pytest.raises(PaperRuntimeResourceError) as refused:
            resources.phase_selection_resources_scope_digest(
                application=application, profile_lease=application._profile_lease,
                execution_policy=application._spec.policy,
            )
        assert refused.value.code == "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID"
        assert host.market._qualification_source_rights_issued == {}

    assert phase_before


def test_daily_read_scope_rejects_no_view_task_view_foreign_root_and_retired_graph(
    daily_source_host, monkeypatch,
):
    host = _host(daily_source_host)
    app = host.application
    owner = host.resources._runtime_qualification_owner

    with pytest.raises(PaperRuntimeResourceError):
        _read_digest(host)

    _draft, task = _future_task(host)
    with daily_scope_source_view(
        owner=host.market, resources=host.resources, application=app, task=task,
    ):
        with pytest.raises(PaperRuntimeResourceError):
            _read_digest(host)

    calls = []
    foreign_root = SimpleNamespace(
        _resolve_daily_scope_account_context=lambda **kwargs: calls.append(kwargs),
    )
    with _view(host):
        with pytest.raises(PaperRuntimeResourceError):
            _read_digest(host, application=foreign_root)
    assert calls == []

    calls.clear()
    with monkeypatch.context() as patch:
        patch.setattr(
            app, "_resolve_daily_scope_account_context",
            lambda **kwargs: calls.append(kwargs),
        )
        owner.retire()
        with pytest.raises(DailyScopeSourceViewError):
            with _view(host):
                pytest.fail("retired graph must refuse before selector callback")
        with pytest.raises(PaperRuntimeResourceError):
            _read_digest(host)
    assert calls == []


def test_daily_read_scope_requires_private_view_on_calling_thread(daily_source_host):
    from aq_next import daily_scope_source as source_module

    host = _host(daily_source_host)
    with _view(host) as issued_view:
        entry = source_module._SELECTIONS.entry
        for substitute in ({"purpose": "ACCOUNT_OBSERVATION"}, SimpleNamespace()):
            source_module._SELECTIONS.entry = (host.market, substitute)
            with pytest.raises(PaperRuntimeResourceError):
                _read_digest(host)
        source_module._SELECTIONS.entry = entry
        issued_view.assert_current()
        assert _read_digest(host)

        returned = []

        def read_from_other_thread():
            try:
                returned.append(_read_digest(host))
            except Exception as exc:
                returned.append(exc)

        thread = Thread(target=read_from_other_thread, daemon=True)
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert len(returned) == 1
        assert isinstance(returned[0], PaperRuntimeResourceError)
