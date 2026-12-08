"""Task-purpose admission on real isolated owners, without model/data I/O."""
from datetime import datetime, timedelta, timezone
from inspect import getattr_static
from time import monotonic
from types import SimpleNamespace

import pytest

from aq_next import paper_runtime_resources as resources_module
from aq_next._paper_model_qualification import require_personal_research_task_permit
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from test_personal_research_source import personal_source


_ORIGINAL_CLOCK = resources_module.WindowsNtpClock
_ORIGINAL_CLOCK_CALL = getattr_static(_ORIGINAL_CLOCK, "__call__")
_ORIGINAL_CLOCK_COMMIT = getattr_static(_ORIGINAL_CLOCK, "commit_reading")
_ORIGINAL_CLOCK_REFRESH = getattr_static(_ORIGINAL_CLOCK, "_refresh")
_ORIGINAL_CLOCK_STATUS = getattr_static(_ORIGINAL_CLOCK, "status")


class _ControlledClockSampleSource:
    """Advance the original clock only through its original refresh method."""

    def __init__(self, initial_at, started):
        if type(initial_at) is str:
            initial_at = datetime.fromisoformat(initial_at)
        if (type(initial_at) is not datetime or initial_at.tzinfo is None
                or initial_at.utcoffset() is None):
            raise AssertionError("controlled initial_at must be timezone-aware")
        self._anchor_utc = initial_at.astimezone(timezone.utc)
        self._anchor_monotonic = started
        self._source = None

    def sample(self, clock):
        sampled = clock._monotonic()
        return (
            sampled,
            self._anchor_utc + timedelta(seconds=sampled - self._anchor_monotonic),
        )

    def bind(self, clock):
        source = self._assert_original_owner(clock)
        if self._source is None:
            self._source = source
        elif source != self._source:
            raise AssertionError("controlled clock source binding changed")

    def _assert_original_owner(self, clock):
        if (type(clock) is not _ORIGINAL_CLOCK
                or getattr_static(_ORIGINAL_CLOCK, "__call__") is not _ORIGINAL_CLOCK_CALL
                or getattr_static(_ORIGINAL_CLOCK, "commit_reading") is not _ORIGINAL_CLOCK_COMMIT
                or getattr_static(_ORIGINAL_CLOCK, "_refresh") is not _ORIGINAL_CLOCK_REFRESH
                or getattr_static(_ORIGINAL_CLOCK, "status") is not _ORIGINAL_CLOCK_STATUS
                or "__call__" in vars(clock) or "commit_reading" in vars(clock)
                or "status" in vars(clock)
                or clock._monotonic is not monotonic
                or clock._source is None or clock.provider_id != clock._source.provider_id):
            raise AssertionError("controlled sampling requires the original trusted clock owner")
        return clock._source

    def advance_to(self, clock, value):
        if type(value) is str:
            value = datetime.fromisoformat(value)
        if type(value) is not datetime or value.tzinfo is None or value.utcoffset() is None:
            raise AssertionError("controlled clock target must be timezone-aware")
        target = value.astimezone(timezone.utc)
        self.bind(clock)
        lock = getattr(clock, "_lock", None)
        if lock is None:
            raise AssertionError("original clock lock is missing")
        with lock:
            current = _ORIGINAL_CLOCK_CALL(clock)
            if target < current.upper:
                raise AssertionError("controlled clock target precedes the current reading")
            monotonic_now = clock._monotonic()
            generation = clock.calibration_generation
            self._anchor_utc = target
            self._anchor_monotonic = monotonic_now
            _ORIGINAL_CLOCK_REFRESH(clock, monotonic_now)
            reading = _ORIGINAL_CLOCK_COMMIT(clock)
            status = _ORIGINAL_CLOCK_STATUS(clock)
            if (clock.calibration_generation != generation + 1
                    or reading.lower < current.upper or reading.lower < target
                    or reading.origin != clock.provider_id
                    or status.get("trusted") is not True
                    or status.get("provider") != clock.provider_id):
                raise AssertionError("original clock refresh did not commit the requested forward sample")
            return reading


def _install_original_clock_sampling(monkeypatch, *, initial_at=None):
    """Real clock owner with controlled external sampling, never a ready DTO."""
    original_build = resources_module.build_product_runtime_resources
    started = monotonic()
    if initial_at is None:
        initial_at = datetime(2026, 11, 4, 8, 30, tzinfo=timezone.utc)
    sample_source = _ControlledClockSampleSource(initial_at, started)

    def sample(clock, _offset):
        return sample_source.sample(clock)

    monkeypatch.setattr(_ORIGINAL_CLOCK, "_probe_offset", lambda *_args, **_kwargs: 0.0)
    monkeypatch.setattr(_ORIGINAL_CLOCK, "_sample_anchor", sample)

    def build(*args, **kwargs):
        from pathlib import Path
        from aq_next.providers.budgeted import BudgetStore

        monkeypatch.setattr(resources_module, "WindowsNtpClock", _ORIGINAL_CLOCK)
        profile, configuration = args[:2]
        routes = [route for role in configuration["team_role_routes"]
                  for route in (role["primary"], *role["fallbacks"])]
        # The original bounded route producer caps input bytes at 64 KiB.
        # Match the real saved route policy through its original grant owner;
        # the older shared fixture issued a fixed 200,000-byte usage policy.
        BudgetStore(Path(profile) / "model-budget.sqlite3", profile_lease=kwargs["profile_lease"]).ensure_model_usage_grant(
            configuration["model_grant_id"], configuration["model_grant_version"], configuration["model_account_id"],
            source_config={"team_role_routes": configuration["team_role_routes"]},
            max_output_tokens=max(route["capacity"]["output_tokens"] for route in routes),
            max_input_bytes=max(route["capacity"]["max_input_bytes"] for route in routes),
        )
        return original_build(*args, **kwargs)

    monkeypatch.setattr(resources_module, "build_product_runtime_resources", build)
    return sample_source


@pytest.fixture
def personal_task_clock(monkeypatch, request):
    from dataclasses import asdict
    import aq_next.paper_application as app_module
    import test_personal_research_source as source_fixture
    from aq_next.providers.team_model_config import default_team_model_config
    from aq_next.research.team_capacity import build_config4_team_role_routes

    fixture_parameter = getattr(request, "param", None)
    initial_at = (
        fixture_parameter.get("initial_at")
        if type(fixture_parameter) is dict else fixture_parameter
    )
    sample_source = _install_original_clock_sampling(monkeypatch, initial_at=initial_at)
    original_binding = source_fixture._controlled_model_binding
    original_open = app_module.open_assembled_paper_application

    def bounded_binding(*args, **kwargs):
        _route, capability = original_binding(*args, **kwargs)
        # The controlled positive route mirrors the approved profile's saved
        # primary timeout. Budget-exhaustion cases remain separate negatives.
        routes = build_config4_team_role_routes(
            asdict(capability.config), default_team_model_config(), max_input_bytes=200_000,
            max_output_tokens=128, timeout_seconds=120, max_response_bytes=64_000,
            unknown_observed_at="2026-11-03T00:00:00+08:00",
        )
        return routes[0]["primary"], capability

    monkeypatch.setattr(source_fixture, "_controlled_model_binding", bounded_binding)
    monkeypatch.setattr(app_module, "open_assembled_paper_application",
                        lambda **kwargs: original_open(**{**kwargs, "auto_tick": False}))
    return sample_source


@pytest.fixture
def personal_task_case(personal_task_clock, personal_source):
    personal_source.clock = personal_source.resources.ledger_clock
    return personal_source


def _inspect(case, **changes):
    return case.resources.inspect_personal_research_admission(**{
        "application": case.app, "profile_lease": case.lease,
        "execution_policy": case.app.spec.policy, **changes,
    })


def test_personal_admission_without_trusted_clock_does_not_issue_rights(personal_source):
    case = personal_source
    before = case.app._runtime._ledger.snapshot()
    issued = dict(case.market._qualification_source_rights_issued)
    result = _inspect(case)
    assert result["purpose"] == "PERSONAL_CURRENT_RESEARCH"
    assert result["status"] == "NOT_READY" and result["reason_codes"]
    assert result["execution_authority"] is False and result["rights_status"] == "UNKNOWN"
    assert case.market._qualification_source_rights_issued == issued
    assert case.app._runtime._ledger.snapshot() == before


@pytest.mark.parametrize("personal_source", ["STRICT"], indirect=True)
def test_personal_admission_cannot_borrow_strict_mode(personal_source):
    result = _inspect(personal_source)
    assert result["status"] == "NOT_READY"
    assert result["reason_codes"] == ["PERSONAL_RESEARCH_POLICY_REQUIRED"]
    assert not personal_source.market._qualification_source_rights_issued


def test_personal_admission_rejects_foreign_application(personal_source):
    result = _inspect(personal_source, application=object())
    assert result["status"] == "NOT_READY"
    assert result["reason_codes"] == ["PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"]


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "local_model": True, "model_grant": True,
}], indirect=True)
def test_original_personal_admission_is_distinct_from_full_qualification(personal_task_case):
    case = personal_task_case
    result = _inspect(case)
    assert result["status"] == "ADMISSIBLE", (case.resources.research_team_readiness, result["reason_codes"])
    assert result["execution_authority"] is False and result["rights_status"] == "UNKNOWN"
    assert not case.market._qualification_source_rights_issued
    owner = case.resources._runtime_qualification_owner
    assert owner._inference_qualification._receipt is None
    assert owner._inference_qualification._active_permit is None


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "local_model": True, "model_grant": True,
}], indirect=True)
def test_original_cninfo_document_admission_is_current_and_revoked_with_owner(personal_task_case):
    from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata

    case = personal_task_case
    admission = case.resources.cninfo_public_notices._document_admission
    assert admission() == research_policy_metadata(PERSONAL_LOCAL_RESEARCH)

    owner = case.resources._issued_runtime_qualification_owner()
    owner.retire()
    with pytest.raises(resources_module.PaperRuntimeResourceError, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        admission()


@pytest.mark.parametrize("value", [None, {}, {"qualification": "PERSONAL_RESEARCH"}, object()])
def test_task_consumer_rejects_labels_instead_of_original_permit(value):
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_TASK_PERMIT_REQUIRED"):
        require_personal_research_task_permit(value, task=None, evidence={}, evidence_refs=())


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "local_model": True, "model_grant": True,
}], indirect=True)
def test_original_personal_control_requires_single_current_run_and_refresh_owner(personal_task_case):
    case = personal_task_case
    lifecycle = case.resources._runtime_qualification_owner._inference_qualification
    before = case.app._runtime._ledger.snapshot()
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
        lifecycle._personal_control(case.app, require_automatic=True)
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_SOURCE_REFRESH_OWNER_REQUIRED"):
        case.resources.prepare_personal_research_sources(
            application=case.app, profile_lease=case.lease, execution_policy=case.app.spec.policy,
            assert_current=lambda: None, assert_wait_current=lambda: None,
            instrument_ids=("CN.SH.600000",), request_id="personal-source-owner-required",
            clock=case.resources.ledger_clock.commit_reading(),
        )
    gate = case.app._intervention_gate
    with gate.automatic_run() as original:
        assert lifecycle._personal_control(case.app, require_automatic=True) == (original, before["version"])
        with gate.automatic_run():
            with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
                lifecycle._personal_control(case.app, require_automatic=True, expected_permit=original)
        with gate.intervention("personal-control-test", "PAUSE", {}):
            with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
                lifecycle._personal_control(case.app, require_automatic=True, expected_permit=original)
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
            lifecycle._personal_control(case.app, require_automatic=True, expected_permit=original)
    assert case.app._runtime._ledger.snapshot() == before
    assert lifecycle._active_permit is None


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "local_model": True, "model_grant": True,
}], indirect=True)
def test_execution_owner_requires_completed_original_task_and_never_accepts_labels(personal_task_case):
    from aq_next._paper_model_qualification import _PersonalTaskExecutionCapability

    case = personal_task_case
    owner = case.resources._issued_runtime_qualification_owner()
    common = dict(resources=case.resources, application=case.app, profile_lease=case.lease,
                  execution_policy=case.app.spec.policy)
    assert owner.current_personal_task_execution_capability(resources=case.resources, application=case.app) is None
    for value in (None, object(), {"qualification": "PERSONAL_RESEARCH", "task_id": "claimed"}):
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_TASK_EXECUTION_CAPABILITY_REVOKED"):
            owner.revalidate_personal_task_execution(value, **common)
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_TASK_EXECUTION_COMPLETED_PERMIT_REQUIRED"):
        with owner.personal_completed_task_execution_context(**common, scheduled_task=None, result=None, snapshot=None):
            pytest.fail("unfinished task acquired execution authority")
    with pytest.raises(TypeError, match="PERSONAL_TASK_EXECUTION_CAPABILITY_PRIVATE"):
        _PersonalTaskExecutionCapability(_token=object())
    assert owner._inference_qualification._receipt is None
    assert case.app._runtime_qualified_capability is None


def test_personal_clock_forward_sampling_keeps_expiry_rollback_and_owner_guards():
    from aq_next._paper_model_qualification import _InferenceQualificationLifecycle as Lifecycle
    from test_paper_model_qualification_probe import _synthetic_clock_owner

    # This tests the original clock algorithm only; it issues no task, source,
    # MODEL or financial authority. External sampling is fully controlled.
    owner, resources, clock = _synthetic_clock_owner()
    configuration = {"clock_binding_id": resources_module.PAPER_DEFAULT_CLOCK_BINDING_ID}
    first = clock.commit_reading()
    scope = SimpleNamespace(
        _expires_at=(first.lower + timedelta(minutes=5)).isoformat(),
        _clock_ref=lambda: clock, _clock_generation=clock.calibration_generation,
        _clock_binding_id=clock._source.binding_id, _clock_provider_id=clock.provider_id,
        _clock_issued_lower=first.lower, _clock_issued_upper=first.upper,
    )
    Lifecycle._personal_task_clock_state(owner, resources, configuration, scope)
    clock._monotonic = lambda: 183.0
    clock._probe_offset = lambda *, attempts: 0.0
    clock._sample_anchor = lambda _offset: (183.0, first.lower + timedelta(seconds=83))
    with clock._lock:
        clock._refresh(183.0)
    current = Lifecycle._personal_task_clock_state(owner, resources, configuration, scope)
    assert current[2] == 2 and current[3].lower == first.lower + timedelta(seconds=83)
    scope._expires_at = current[3].upper.isoformat()
    with pytest.raises(ValueError, match="TRUSTED_CLOCK_EXPIRED"):
        Lifecycle._personal_task_clock_state(owner, resources, configuration, scope)
    scope._expires_at = (first.lower + timedelta(minutes=5)).isoformat()
    clock._monotonic = lambda: 182.0
    with pytest.raises(resources_module.PaperRuntimeResourceError, match="PAPER_TRUSTED_CLOCK_ROLLBACK"):
        Lifecycle._personal_task_clock_state(owner, resources, configuration, scope)
    clock._monotonic = lambda: 183.0
    old_anchor = clock._sampled_at_utc
    clock._sampled_at_utc = first.lower
    with pytest.raises(ValueError, match="TRUSTED_CLOCK_ROLLBACK"):
        Lifecycle._personal_task_clock_state(owner, resources, configuration, scope)
    clock._sampled_at_utc = old_anchor
    _other_owner, _other_resources, other_clock = _synthetic_clock_owner()
    resources.ledger_clock = other_clock
    with pytest.raises(ValueError, match="TRUSTED_CLOCK_NOT_READY"):
        Lifecycle._personal_task_clock_state(owner, resources, configuration, scope)


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "all_market": True, "official_listing": True,
}], indirect=True)
def test_personal_source_preparation_observes_same_cold_listing_owner_once(personal_source):
    case = personal_source
    directory = case.bootstrap._config6_calendar_producer._config6_directory_provider
    assert directory._config6_directory is None
    original_configuration = case.bootstrap.account_configuration()
    original_ledger = case.app._runtime._ledger.snapshot()
    checks = []

    def current():
        checks.append("current")
        case.resources.personal_research_policy_assert_current()

    args = dict(application=case.app, profile_lease=case.lease,
                assert_current=current, assert_wait_current=case.lease.assert_owner)
    observed = case.resources._prepare_personal_listing_observation(**args)
    assert observed["status"] == "OBSERVED" and observed["fetched"] is True
    assert observed["directory_digest"] == directory._config6_directory.digest
    reused = case.resources._prepare_personal_listing_observation(**args)
    assert reused["fetched"] is False and reused["directory_digest"] == observed["directory_digest"]
    assert case.directory_fetches == ["OFFICIAL_SH_SZ"]
    assert len(checks) >= 4
    assert case.bootstrap.account_configuration() == original_configuration
    assert case.app._runtime._ledger.snapshot() == original_ledger
    assert not case.market._qualification_source_rights_issued


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "local_model": True, "model_grant": True,
}], indirect=True)
def test_personal_manual_owner_is_local_and_keeps_original_control_fences(personal_task_case, monkeypatch):
    import socket

    case = personal_task_case
    app, resources = case.app, case.resources
    owner = resources._issued_runtime_qualification_owner()
    common = dict(resources=resources, application=app, profile_lease=case.lease, execution_policy=app.spec.policy)
    app.control("manual-owner-enable", "RESUME")

    def forbidden(*_args, **_kwargs):
        raise AssertionError("manual owner must not perform network, clock sampling or model I/O")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(_ORIGINAL_CLOCK, "_probe_offset", forbidden)
    monkeypatch.setattr(_ORIGINAL_CLOCK, "_sample_anchor", forbidden)
    before = app._runtime._ledger.snapshot()
    assert owner.assert_personal_manual_order_admission(**common) is owner
    assert owner._published is None and owner._inference_qualification._receipt is None
    assert owner.current_personal_task_execution_capability(resources=resources, application=app) is None
    assert not case.market._qualification_source_rights_issued

    gate = app._intervention_gate
    with gate.intervention("manual-preview", "MANUAL_ORDER_PREVIEW", {}):
        assert owner.assert_personal_manual_order_admission(**common) is owner
        with gate.intervention("operator-pause", "PAUSE", {}):
            with pytest.raises(PaperRuntimeQualificationError, match="CONTROL_CHANGED"):
                owner.assert_personal_manual_order_admission(**common)
    with gate.automatic_run():
        with pytest.raises(PaperRuntimeQualificationError, match="CONTROL_CHANGED"):
            owner.assert_personal_manual_order_admission(**common)
    with pytest.raises(PaperRuntimeQualificationError, match="BINDING_INVALID"):
        owner.assert_personal_manual_order_admission(**{**common, "application": object()})

    clock = resources.ledger_clock
    generation = clock._calibration_generation
    clock._calibration_generation = generation + 1
    assert owner.assert_personal_manual_order_admission(**common) is owner
    clock._calibration_generation = generation
    with pytest.raises(PaperRuntimeQualificationError, match="TRUSTED_CLOCK_CHANGED"):
        owner.assert_personal_manual_order_admission(**common)
    clock._calibration_generation = generation + 1
    with monkeypatch.context() as changed:
        changed.setattr(clock, "_last_error", "PAPER_TRUSTED_CLOCK_STALE")
        with pytest.raises(resources_module.PaperRuntimeResourceError, match="PAPER_TRUSTED_CLOCK_STALE"):
            owner.assert_personal_manual_order_admission(**common)
    with monkeypatch.context() as changed:
        changed.setattr(resources, "personal_research_policy_assert_current", lambda: {"mode": "PERSONAL_LOCAL_RESEARCH"})
        with pytest.raises(PaperRuntimeQualificationError, match="POLICY_REVOKED"):
            owner.assert_personal_manual_order_admission(**common)
    assert app._runtime._ledger.snapshot() == before
    app.control("manual-owner-pause", "PAUSE")
    with pytest.raises(PaperRuntimeQualificationError, match="CONTROL_NOT_ACTIVE"):
        owner.assert_personal_manual_order_admission(**common)
    app.control("manual-owner-resume", "RESUME")
    assert owner.assert_personal_manual_order_admission(**common) is owner
    case.settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"})
    with pytest.raises(Exception, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        owner.assert_personal_manual_order_admission(**common)
    assert owner._published is None


@pytest.mark.parametrize("personal_source", ["STRICT"], indirect=True)
def test_strict_manual_cannot_borrow_personal_owner(personal_task_case):
    case = personal_task_case
    owner = case.resources._issued_runtime_qualification_owner()
    common = dict(resources=case.resources, application=case.app, profile_lease=case.lease,
                  execution_policy=case.app.spec.policy)
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_POLICY_REQUIRED"):
        owner.assert_personal_manual_order_admission(**common)
    with pytest.raises(PaperRuntimeQualificationError, match="PAPER_RUNTIME_QUALIFICATION_REQUIRED"):
        owner._manual_qualification_binding(**common)
    assert owner._published is None
