"""Human Paper orders through original isolated owners; no network or model I/O."""
from contextlib import contextmanager
from copy import copy
from datetime import datetime
from functools import wraps
import hashlib
import json
import sys
from threading import Event, Lock, current_thread, get_ident
from time import monotonic
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_source import (
    daily_scope_manual_source_view, daily_read_source_rights_binding,
    require_daily_manual_source_rights,
)
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.data.paper_daily_listing_source import (
    LISTING_FACTS_PURPOSE, LISTING_SOURCE_USE_CONTRACT, daily_listing_source_binding,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_application import PaperApplicationError
from aq_next.runtime import ApplicationRuntimeError
import aq_next.paper_application as paper_application_module
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from test_paper_application_manual_preview import _paper_preview_request, _confirm_request


_ORIGINAL_OPEN_ASSEMBLED_PAPER_APPLICATION = paper_application_module.open_assembled_paper_application


def _manual_host_phase(stage, started_monotonic):
    import os

    if os.environ.get("AQ_MANUAL_HOST_PHASE_TRACE") != "1":
        return
    print("MANUAL_HOST_PHASE " + json.dumps({
        "stage": stage,
        "elapsed_monotonic_s": round(monotonic() - started_monotonic, 3),
    }, sort_keys=True), flush=True)


@pytest.fixture
def personal_manual_case(tmp_path, monkeypatch, request):
    import socket
    import test_free_four_board_directory as directory
    from test_personal_research_source import personal_source
    from test_personal_research_task_permit import personal_task_clock

    fixture_parameter = getattr(request, "param", None)
    fixture_options = fixture_parameter if type(fixture_parameter) is dict else {}
    scheduler_round_case = fixture_options.get("persist_scheduler_round") is True
    initial_at = fixture_options.get("initial_at")
    phase_started = monotonic()
    _manual_host_phase("fixture_start", phase_started)

    def no_network(*_args, **_kwargs):
        raise AssertionError("controlled manual fixture must not access any real socket")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket.socket, "sendto", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    # Keep the original monotonic clock required by manual execution fences;
    # only the external sample and directory response are controlled.
    clock_sample_source = personal_task_clock.__wrapped__(
        monkeypatch, SimpleNamespace(param={"initial_at": initial_at}),
    )
    if scheduler_round_case:
        from datetime import timedelta, timezone
        from test_personal_research_task_permit import _ORIGINAL_CLOCK

        sample_started = monotonic()

        def original_clock_sample_at_scheduler_slot(clock, _offset):
            sampled = clock._monotonic()
            at = datetime(2026, 11, 4, 8, 0, 2, tzinfo=timezone.utc)
            return sampled, at + timedelta(seconds=sampled - sample_started)

        monkeypatch.setattr(
            _ORIGINAL_CLOCK, "_sample_anchor", original_clock_sample_at_scheduler_slot,
        )
    source_options = {
        "mode": "PERSONAL_LOCAL_RESEARCH", "model_grant": True,
        "local_model": True, "acquisition": True, "official_listing": True,
    }
    source_options["clock_sample_source"] = clock_sample_source
    if initial_at is not None:
        source_options["initial_at"] = initial_at
    source_request = SimpleNamespace(param=source_options)
    generator = personal_source.__wrapped__(tmp_path, monkeypatch, source_request)
    _manual_host_phase("fixture_personal_source_start", phase_started)
    case = next(generator)
    if scheduler_round_case:
        # The original schedule has a 16:00 slot with a 60-second lateness
        # bound. Keep the source observation no later than its trusted reading.
        monkeypatch.setattr(directory, "NOW", datetime.fromisoformat("2026-11-04T16:00:00+08:00"))
    case.clock = case.resources.ledger_clock
    case._manual_host_phase_started = phase_started
    _manual_host_phase("fixture_case_ready", phase_started)
    try:
        yield case
    finally:
        _manual_host_phase("fixture_cleanup_start", phase_started)
        generator.close()
        _manual_host_phase("fixture_cleanup_done", phase_started)


def _enable(case):
    case.app.control("personal-manual-enable", "RESUME")
    owner = case.resources._issued_runtime_qualification_owner()
    assert case.app._assert_manual_order_admission() is owner
    assert owner._published is None and case.app._runtime_qualified_capability is None
    return owner


def _persist_controlled_manual_scheduler_round(case):
    """Persist the original Scheduler task needed for the governed shared round."""
    from aq_next.paper_scheduler import BoundedClock

    app = case.app
    scheduler = app._scheduler
    reading = case.resources.ledger_clock()
    tick_clock = BoundedClock(
        reading.lower, reading.upper, reading.origin, trusted=True,
    )
    original_runner = scheduler._runner
    try:
        scheduler._runner = lambda _task: {
            "controlled_source": "PERSONAL_MANUAL_RISK_ROUND"
        }
        result = app.tick(tick_clock)
    finally:
        scheduler._runner = original_runner
    if result.get("status") != "SUCCEEDED" or type(result.get("task_key")) is not str:
        raise AssertionError(f"original Scheduler did not persist the manual round: {dict(result)}")
    current_round = scheduler.current_round_key(case.resources.ledger_clock())
    if current_round != result["task_key"]:
        raise AssertionError("the persisted Scheduler task is not the current risk round")
    return result["task_key"]


@pytest.mark.parametrize(
    "personal_manual_case", [{"persist_scheduler_round": True}], indirect=True,
)
def test_config7_scheduler_tick_persists_personal_current_round_without_config6_analysis(
    personal_manual_case,
):
    case = personal_manual_case
    assert case.app._spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    _enable(case)
    ledger_before = case.app._runtime._ledger.snapshot()

    task_key = _persist_controlled_manual_scheduler_round(case)

    assert case.app._scheduler.status().get("last_task_key") == task_key
    assert case.app._scheduler.current_round_key(case.resources.ledger_clock()) == task_key
    assert case.app._runtime._ledger.snapshot() == ledger_before


def _install_controlled_manual_news_transport(case, monkeypatch):
    """Keep NEWS transport offline and retain its current-thread lock checks."""
    import base64
    import traceback
    from pathlib import Path
    import aq_next.data.cninfo_disclosure_adapter as cninfo
    import aq_next.data.cninfo_public_documents as documents
    from test_cninfo_disclosure_adapter import _notice_query_row
    from test_cninfo_public_documents import _pdf
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    class ObservedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = cls.fromisoformat(case.resources.ledger_clock().lower.isoformat())
            return value if tz is None else value.astimezone(tz)

    monkeypatch.setattr(cninfo, "datetime", ObservedTime)
    monkeypatch.setattr(documents, "datetime", ObservedTime)
    rows = [_notice_query_row("notice-0", secCode="600000", orgId="gssh0600000")]
    source = _FakeCNInfoPublicSource({1: _public_page(1, rows, total_pages=0)})
    source.landing = source.landing.replace(b"600519", b"600000").replace(
        b"gssh0600519", b"gssh0600000",
    )
    pdf = _pdf()
    events = []
    observation_complete = Event()
    assertion_check_complete = Event()

    def outside_locks(stage):
        thread_id = get_ident()
        lease_operations = case.lease._active_operations.get(thread_id, 0)
        app_lock_owned = case.app._lock._is_owned()
        stack = [
            {"file": Path(frame.filename).name, "function": frame.name, "line": frame.lineno}
            for frame in traceback.extract_stack(limit=9)[:-1]
        ]
        row = {
            "stage": stage,
            "thread_id": thread_id,
            "thread_name": current_thread().name,
            "lease_current_thread_operations": lease_operations,
            "app_lock_owned_by_current_thread": app_lock_owned,
            "stack": stack,
        }
        events.append(row)
        observation_complete.set()
        try:
            try:
                assert not lease_operations
            except AssertionError as exc:
                row["failed_assertion"] = "lease_current_thread_operations"
                row["assertion_frames"] = [
                    {"file": Path(frame.filename).name, "function": frame.name, "line": frame.lineno}
                    for frame in traceback.extract_tb(exc.__traceback__, limit=4)
                ]
                raise
            try:
                assert not app_lock_owned
            except AssertionError as exc:
                row["failed_assertion"] = "app_lock_owned_by_current_thread"
                row["assertion_frames"] = [
                    {"file": Path(frame.filename).name, "function": frame.name, "line": frame.lineno}
                    for frame in traceback.extract_tb(exc.__traceback__, limit=4)
                ]
                raise
        finally:
            assertion_check_complete.set()

    def fetch(request, timeout):
        outside_locks("CNINFO_HTTP")
        return source(request, timeout)

    def worker(value, *, deadline, current):
        outside_locks("CNINFO_DOCUMENT_WORKER_" + value["operation"].upper())
        current()
        if value["operation"] == "fetch":
            return {"status": "RESPONSE_RECEIVED", "http_status": 200,
                    "content_type": "application/pdf",
                    "body": base64.b64encode(pdf).decode("ascii")}
        return documents._parse_pdf(base64.b64decode(value["raw"], validate=True))

    monkeypatch.setattr(cninfo.CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fetch))
    monkeypatch.setattr(documents, "_run_worker", worker)
    return SimpleNamespace(
        source=source, events=events, observation_complete=observation_complete,
        assertion_check_complete=assertion_check_complete, source_thread_stack=None,
    )


def _bounded_source_thread_stack(app):
    import sys
    from pathlib import Path

    thread = getattr(app, "_source_thread", None)
    thread_id = getattr(thread, "ident", None)
    frame = sys._current_frames().get(thread_id) if type(thread_id) is int else None
    frames = []
    while frame is not None and len(frames) < 8:
        filename = Path(frame.f_code.co_filename)
        try:
            filename = filename.resolve().relative_to(Path.cwd().resolve()).as_posix()
        except (OSError, ValueError):
            filename = filename.name
        frames.append({
            "filename": str(filename), "function": frame.f_code.co_name,
            "lineno": frame.f_lineno,
        })
        frame = frame.f_back
    return {
        "thread_id": thread_id,
        "thread_name": getattr(thread, "name", None),
        "thread_alive": bool(thread is not None and thread.is_alive()),
        "frames": frames,
    }


def _start_manual_preview_safe_stack_timer(*, enabled, app=None, lease=None):
    if not enabled:
        return None

    import sys
    from pathlib import Path
    from threading import Timer, enumerate as enumerate_threads, get_ident

    repository_root = Path(__file__).resolve().parents[1]

    def emit_safe_stack_snapshot():
        thread_frames = None
        thread_names = {}
        selected_frames = []
        frame = None
        active = None
        rows = []
        try:
            thread_frames = sys._current_frames()
            thread_names = {thread.ident: thread.name for thread in enumerate_threads()}
            current_ident = get_ident()
            selected_frames = sorted(
                (
                    (thread_id, active_frame)
                    for thread_id, active_frame in thread_frames.items()
                    if thread_id != current_ident
                ),
                key=lambda item: (
                    thread_names.get(item[0]) != "MainThread",
                    thread_names.get(item[0], "unknown"),
                ),
            )[:16]
            for _thread_id, active in selected_frames:
                stack = []
                frame = active
                while frame is not None and len(stack) < 16:
                    source_path = Path(frame.f_code.co_filename)
                    if not source_path.is_absolute():
                        source_path = repository_root / source_path
                    try:
                        safe_path = source_path.relative_to(repository_root).as_posix()
                    except ValueError:
                        safe_path = "<external>/" + source_path.name
                    stack.append({
                        "file": safe_path,
                        "function": frame.f_code.co_name,
                        "line": frame.f_lineno,
                    })
                    frame = frame.f_back
                rows.append(stack)
            print(
                "MANUAL_PREVIEW_SAFE_STACK " + json.dumps(
                    rows, sort_keys=True, separators=(",", ":"),
                ),
                flush=True,
            )
            scheduler = getattr(app, "_scheduler", None)
            lock_owners = []
            for label, lock in (
                ("app", getattr(app, "_lock", None)),
                ("scheduler", getattr(scheduler, "_lock", None)),
                ("scheduler_profile", getattr(scheduler, "_profile_lock", None)),
                ("profile_store_order", getattr(lease, "_store_scope_order_lock", None)),
                ("profile_sqlite", getattr(lease, "_sqlite_connection_lock", None)),
                ("profile_close", getattr(lease, "_close_lock", None)),
            ):
                if lock is None:
                    continue
                representation = repr(lock)

                def integer_after(token):
                    start = representation.find(token)
                    if start < 0:
                        return None
                    start += len(token)
                    end = start
                    while end < len(representation) and representation[end].isdigit():
                        end += 1
                    return int(representation[start:end]) if end > start else None

                lock_owners.append({
                    "lock": label,
                    "locked": representation.startswith("<locked "),
                    "owner_thread_id": integer_after("owner="),
                    "recursion_count": integer_after("count="),
                })
            print(
                "MANUAL_PREVIEW_LOCK_STATE " + json.dumps({
                    "locks": lock_owners,
                    "threads": [
                        {"thread_id": thread_id, "thread_name": name}
                        for thread_id, name in sorted(thread_names.items())
                    ],
                }, sort_keys=True, separators=(",", ":")),
                flush=True,
            )
        except BaseException:
            pass
        finally:
            frame = None
            active = None
            selected_frames.clear()
            thread_names.clear()
            rows.clear()
            if thread_frames is not None:
                thread_frames.clear()

    timer = Timer(15.0, emit_safe_stack_snapshot)
    timer.name = "aqn-manual-preview-safe-stack"
    timer.daemon = True
    timer.start()
    return timer


def test_personal_manual_current_owner_and_source_view_do_not_require_models(personal_manual_case, monkeypatch):
    case = personal_manual_case
    owner = _enable(case)
    from aq_next.data import paper_daily_acquisition

    original_policy_scope = paper_daily_acquisition._factory_policy_validation_scope
    policy_scope_events = []

    @contextmanager
    def tracked_policy_scope(market_owner):
        policy_scope_events.append(("enter", market_owner))
        with original_policy_scope(market_owner):
            yield
        policy_scope_events.append(("exit", market_owner))

    monkeypatch.setattr(
        paper_daily_acquisition, "_factory_policy_validation_scope", tracked_policy_scope,
    )
    original_read = DataSourceSettings._read
    policy_reads = []

    def counted_policy_read(settings):
        policy_reads.append(settings)
        return original_read(settings)

    monkeypatch.setattr(DataSourceSettings, "_read", counted_policy_read)
    before = case.app._runtime.read_ledger()
    flags = tuple(getattr(case.app.spec, key) for key in (
        "model_ready", "real_data_ready", "trusted_clock_ready", "paper_fill_ready",
    ))

    def forbidden(*_args, **_kwargs):
        pytest.fail("manual local admission attempted model I/O or external clock sampling")

    monkeypatch.setattr(type(case.clock), "_probe_offset", forbidden)
    monkeypatch.setattr(type(case.clock), "_sample_anchor", forbidden)
    for client in case.resources.research_team_runner_factory._route_clients.values():
        monkeypatch.setattr(client, "_opener", forbidden)
    with daily_scope_manual_source_view(owner=case.market, resources=case.resources, application=case.app) as view:
        reads_before_rights = len(policy_reads)
        right = require_daily_manual_source_rights(case.market)
        reads_after_rights = len(policy_reads)
        assert policy_scope_events == [("enter", case.market), ("exit", case.market)]
        assert reads_after_rights >= reads_before_rights + 2  # Fresh scope entry and exit.
        assert case.market._provider_factories[0].research_policy["mode"] == "PERSONAL_LOCAL_RESEARCH"
        assert len(policy_reads) == reads_after_rights + 1  # The next request reads the saved binding again.
        assert right.qualification == "PERSONAL_RESEARCH"
        assert right.account_id == before["account_id"] and right.symbols == view.read_symbols
        assert case.app._assert_manual_order_admission() is owner
        case.app._assert_runtime_qualified()  # Original final fence consumes this manual view only.
        binding = daily_read_source_rights_binding(case.market)
        for forged in (copy(right), SimpleNamespace(qualification="PERSONAL_RESEARCH")):
            with pytest.raises(PaperMarketDataError):
                ObservedPaperMarketData.revalidate_qualification_source_rights(case.market, forged, **binding)
    assert case.app._runtime.read_ledger() == before
    assert flags == tuple(getattr(case.app.spec, key) for key in (
        "model_ready", "real_data_ready", "trusted_clock_ready", "paper_fill_ready",
    ))
    case.app.control("personal-manual-pause", "PAUSE")
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_MANUAL_ORDER_CONTROL_NOT_ACTIVE"):
        case.app._assert_manual_order_admission()
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_MANUAL_ORDER_CONTROL_NOT_ACTIVE"):
        case.app.preview_manual_order(request=_paper_preview_request(case.app, "manual-paused", "SUBMIT",
            instrument_id="CN.SH.600000", side="BUY", quantity=100, limit_price="10.00"))


def test_personal_manual_resource_digest_rechecks_entry_exit_and_rejects_exit_revocation(
    personal_manual_case, monkeypatch,
):
    case = personal_manual_case
    _enable(case)
    qualification = case.resources._issued_runtime_qualification_owner()
    original = type(qualification)._current_daily_read_view
    calls = []
    revoke_on_exit = False

    def tracked_current_view(owner, **kwargs):
        nonlocal revoke_on_exit
        if owner is qualification:
            calls.append(kwargs.get("return_manual_binding", False))
            if revoke_on_exit and len(calls) == 2:
                qualification.revoke()
        return original(owner, **kwargs)

    monkeypatch.setattr(
        type(qualification), "_current_daily_read_view", tracked_current_view,
    )
    with daily_scope_manual_source_view(
        owner=case.market, resources=case.resources, application=case.app,
    ):
        scope_digest = qualification.daily_manual_resources_scope_digest(
            resources=case.resources, application=case.app,
            profile_lease=case.lease, execution_policy=case.app._spec.policy,
        )
    assert len(scope_digest) == 64
    assert calls == [True, True]

    calls.clear()
    revoke_on_exit = True
    with pytest.raises(
        PaperRuntimeQualificationError,
        match="PERSONAL_RESEARCH_POLICY_REVOKED",
    ):
        with daily_scope_manual_source_view(
            owner=case.market, resources=case.resources, application=case.app,
        ):
            qualification.daily_manual_resources_scope_digest(
                resources=case.resources, application=case.app,
                profile_lease=case.lease, execution_policy=case.app._spec.policy,
            )
    assert calls == [True, True]


def test_personal_manual_listing_rights_bind_the_scoped_view(personal_manual_case, tmp_path, monkeypatch):
    case = personal_manual_case
    _enable(case)
    prepared = case.resources._prepare_personal_listing_observation(
        application=case.app, profile_lease=case.lease,
        assert_current=case.app._assert_manual_order_admission,
        assert_wait_current=case.app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED"
    from test_personal_research_source import _issue

    root_right = _issue(case, purpose=LISTING_FACTS_PURPOSE)
    assert root_right.provider_contract_id == LISTING_SOURCE_USE_CONTRACT
    root_spec = case.app._runtime._daily_research_spec
    root_binding = daily_listing_source_binding(case.market, root_spec)
    # Match the original caller boundary: renew only through the real clock
    # callable after setup and immediately before the manual source scope.
    case.resources.ledger_clock()

    with daily_scope_manual_source_view(
        owner=case.market, resources=case.resources, application=case.app,
    ) as view:
        manual_binding = daily_listing_source_binding(case.market, view.spec)
        assert root_binding != manual_binding
        assert any(
            type(entry) is tuple and len(entry) == 5 and entry[0] is root_right
            for entry in case.market._qualification_source_rights_issued.values()
        )
        qualification = case.resources._issued_runtime_qualification_owner()
        original_current_view = type(qualification)._current_daily_read_view
        original_admission = type(qualification).assert_personal_manual_order_admission
        current_view_checks = []
        admission_calls = []

        def counted_current_view(owner, **kwargs):
            if owner is qualification:
                current_view_checks.append(kwargs.get("return_manual_binding", False))
            return original_current_view(owner, **kwargs)

        def counted_admission(owner, **kwargs):
            if owner is qualification:
                admission_calls.append(None)
            return original_admission(owner, **kwargs)

        monkeypatch.setattr(
            type(qualification), "_current_daily_read_view", counted_current_view,
        )
        monkeypatch.setattr(
            type(qualification), "assert_personal_manual_order_admission", counted_admission,
        )
        checks_before = len(current_view_checks)
        admissions_before = len(admission_calls)
        facts_right = require_daily_manual_source_rights(
            case.market, purpose="DAILY_PAPER_FACTS",
        )
        assert len(current_view_checks) - checks_before == 4
        assert len(admission_calls) - admissions_before == 8
        checks_before = len(current_view_checks)
        admissions_before = len(admission_calls)
        model_right = require_daily_manual_source_rights(
            case.market, purpose="MODEL_QUALIFICATION",
        )
        assert len(current_view_checks) - checks_before == 4
        assert len(admission_calls) - admissions_before == 8
        assert facts_right.qualification == "PERSONAL_RESEARCH"
        assert model_right.qualification == "PERSONAL_RESEARCH"
        checks_before = len(current_view_checks)
        admissions_before = len(admission_calls)
        right = _trace_manual_source_rights_call(
            lambda: require_daily_manual_source_rights(
                case.market, purpose=LISTING_FACTS_PURPOSE,
            ),
            clock=case.resources.ledger_clock, tmp_path=tmp_path,
        )
        assert len(current_view_checks) - checks_before == 4
        assert len(admission_calls) - admissions_before == 8
        assert right.provider_contract_id == LISTING_SOURCE_USE_CONTRACT
        assert right.purpose == LISTING_FACTS_PURPOSE
        assert right.qualification == "PERSONAL_RESEARCH"
        checks_before = len(current_view_checks)
        admissions_before = len(admission_calls)
        binding = daily_read_source_rights_binding(
            case.market, purpose=LISTING_FACTS_PURPOSE,
        )
        assert len(current_view_checks) - checks_before == 2
        assert len(admission_calls) - admissions_before == 5
        checks_before = len(current_view_checks)
        admissions_before = len(admission_calls)
        assert ObservedPaperMarketData.revalidate_qualification_source_rights(
            case.market, right, **binding,
        ) is right
        assert len(current_view_checks) - checks_before == 2
        assert len(admission_calls) - admissions_before >= 5
        wrong_scope = {**binding, "qualified_scope_digest": "0" * 64}
        with pytest.raises(PaperMarketDataError):
            ObservedPaperMarketData.revalidate_qualification_source_rights(
                case.market, right, **wrong_scope,
            )
    case.market.revoke_qualification_source_rights(right)
    with pytest.raises(
        PaperMarketDataError,
        match="PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT",
    ):
        ObservedPaperMarketData.revalidate_qualification_source_rights(
            case.market, right, **binding,
        )


def test_personal_manual_revoked_owner_and_missing_fence_reject_before_collection(personal_manual_case):
    case = personal_manual_case
    owner = _enable(case)
    before = case.app._runtime.read_ledger()
    ledger = case.app._runtime._ledger
    validator = ledger.risk_admission_validator
    ledger.risk_admission_validator = None
    with pytest.raises(PaperApplicationError, match="RISK_GATE_NOT_READY"):
        case.app._assert_manual_order_admission()
    ledger.risk_admission_validator = validator
    owner.revoke()
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        case.app.submit_manual_order(command_key="manual-revoked", instrument_id="CN.SH.600000",
                                    side="BUY", quantity=100, limit_price="10.00")
    assert case.app._runtime.read_ledger() == before


def _manual_snapshot(case, monkeypatch):
    from aq_next.data import paper_daily_acquisition
    from test_personal_research_source import _issue
    from test_personal_team_run import _acquired_inputs

    # Reuse controlled raw/qfq transport, but request precisely the original
    # manual contract: prices plus observed listing, without financial/NEWS.
    _issue(case, purpose="DAILY_LISTING_FACTS")
    acquire = paper_daily_acquisition.acquire_daily_snapshot_from_runtime
    with monkeypatch.context() as patch:
        patch.setattr(paper_daily_acquisition, "acquire_daily_snapshot_from_runtime",
            lambda owner, task, **kwargs: acquire(owner, task,
                **{**kwargs, "include_financials": False, "include_listing_facts": True}))
        return _acquired_inputs(case, patch)


def _rebind_personal_source_rights_inputs(case):
    """Rebuild the original fixture inputs from the case's current owner graph."""
    app, resources, lease = case.app, case.resources, case.lease
    scope = resources.model_qualification_probe_scope(
        application=app, profile_lease=lease, execution_policy=app.spec.policy,
    )
    case.scope = scope
    case.inputs = dict(
        resources=resources, application=app, profile_lease=lease,
        execution_policy=app.spec.policy,
        configuration_digest=app.spec.account_configuration_digest,
        resource_binding_digest=scope.resource_binding_digest,
        qualified_scope_digest=scope.qualified_scope_digest,
        symbols=scope.symbols, purpose="DAILY_PAPER_FACTS",
    )
    return scope


def _install_controlled_manual_daily_source(case, monkeypatch):
    """Stub only the wire reader; the original manual path owns SOURCE rights."""
    import json
    from datetime import date
    from decimal import Decimal

    from aq_next.data import analysis_akshare_worker as worker
    from aq_next.data.akshare_free_market_data import (
        AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID,
    )
    from aq_next.data.free_market_data import DailyQuote, canonical_row_sha256
    from aq_next.data.snapshot_source_evidence import (
        SourceResponseCapture, _capture_metadata, _project_ak_response,
    )
    from aq_next.data.snapshot_model_input import _canonical

    def daily(symbols, *, begin, end, adjusted, attempt_guard, upstream_policy):
        proxy = worker._AttemptRequests(None, dict(
            symbols=symbols, begin=begin, end=end, adjusted=adjusted,
            upstream_policy=upstream_policy, timeout_seconds=5,
        ))
        rows = []
        for symbol in symbols:
            trade_day = "2026-11-04"
            assert begin <= trade_day <= end, (begin, end)
            code, exchange = symbol.split(".")
            ticker = exchange.lower() + code
            identity = proxy._identity(
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
                {"param": f"{ticker},day,{begin},{end},640,{'qfq' if adjusted else ''}"},
            )
            with attempt_guard(identity) as check:
                check()
                body = {"data": {ticker: {"qfqday" if adjusted else "day": [[
                    trade_day, "10", "10", "10", "10", "23", "unused", "0.29", "2.53",
                ]]}}}
                capture = SourceResponseCapture(
                    AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID, "TENCENT",
                    "CN." + exchange + "." + code,
                    "RESEARCH_ADJUSTED" if adjusted else "RAW",
                    (
                        ("kline_dayqfq2026=" if adjusted else "kline_day2026=")
                        + json.dumps(body)
                    ).encode(),
                    case.clock().lower.isoformat(), case.clock().upper.isoformat(),
                    "LOCAL_SYSTEM_CLOCK",
                )
                _capture_metadata(capture)
                indexed, _ = _project_ak_response(body, capture, "AKSHARE_TX")
                raw = indexed[trade_day][0]
                rows.append(DailyQuote(
                    capture.instrument_id, symbol, code, date.fromisoformat(trade_day),
                    *(Decimal(str(raw[key])) for key in ("open", "high", "low", "close")),
                    int(raw["volume"]), "AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX",
                    source="TENCENT", provider_id=AKSHARE_PROVIDER_ID,
                    provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID,
                    upstream="TENCENT", raw_row_sha256=canonical_row_sha256(raw),
                    amount_cny=Decimal(str(raw["amount"])),
                    turnover_rate_pct=Decimal(str(raw["turnover"])) * 100,
                    source_row_json=_canonical(raw), source_response=capture,
                ))
                check.validate_result()
        return tuple(rows)

    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", daily)


@contextmanager
def _trace_manual_source_rights_if_requested(monkeypatch):
    """Report scope changes and original-issuer checks only on explicit trace runs."""
    import json
    import os
    import re

    from aq_next.data import paper_daily_acquisition
    from aq_next.data.paper_daily_source_consumer import daily_source_static_binding

    if os.environ.get("AQ_MANUAL_RIGHTS_IDENTITY_DIAGNOSTIC") != "1":
        yield
        return

    original_current_rights = paper_daily_acquisition._current_rights
    records = []
    last_state = {}

    def summarize(owner, capability, spec):
        source_revision = None
        try:
            source_revision = daily_source_static_binding(owner, spec).get("source_revision")
        except Exception:
            pass
        try:
            checked = owner.revalidate_qualification_source_rights(
                capability,
                resources=capability._resources,
                application=capability._application,
                profile_lease=capability._profile_lease,
                execution_policy=capability._policy,
                configuration_digest=capability.configuration_digest,
                resource_binding_digest=capability.resource_binding_digest,
                qualified_scope_digest=capability.qualified_scope_digest,
                symbols=capability.symbols,
                purpose=capability.purpose,
            )
            issuer_check = "REVALIDATED_SAME_OBJECT" if checked is capability else "REVALIDATED_OTHER_OBJECT"
        except Exception as exc:
            code = getattr(exc, "code", None)
            issuer_check = code if type(code) is str and re.fullmatch(
                r"[A-Z][A-Z0-9_]{0,95}", code,
            ) else type(exc).__name__
        return {
            "object_id": id(capability),
            "configuration_digest": capability.configuration_digest,
            "resource_binding_digest": capability.resource_binding_digest,
            "qualified_scope_digest": capability.qualified_scope_digest,
            "symbols": list(capability.symbols),
            "purpose": capability.purpose,
            "provider_id": capability.provider_id,
            "provider_contract_id": capability.provider_contract_id,
            "source_revision_current": source_revision,
            "qualification": capability.qualification,
            "source_generation": capability.source_generation,
            "rights_generation": capability.rights_generation,
            "revocation_generation": capability.revocation_generation,
            "request_binding_digest": capability._binding_digest,
            "evidence_digest": capability.evidence_digest,
            "revoked": id(capability) in owner._qualification_source_rights_revoked,
            "issuer_revalidation": issuer_check,
        }

    def trace_current_rights(owner, spec, instruments, *, purpose):
        capability = original_current_rights(owner, spec, instruments, purpose=purpose)
        issued = tuple(
            entry[0] for entry in tuple(owner._qualification_source_rights_issued.values())
            if type(entry) is tuple and len(entry) == 5
            and getattr(entry[0], "purpose", None) == purpose
            and getattr(entry[0], "provider_contract_id", None) == "AQN-PAPER-DAILY-SOURCE-USE/1"
        )
        state = tuple((id(item), item._binding_digest) for item in issued)
        if last_state.get(purpose) != state:
            records.append({
                "purpose": purpose,
                "selected_object_id": id(capability),
                "owner_generation": owner._qualification_source_rights_generation,
                "rights": [summarize(owner, item, spec) for item in issued],
            })
            last_state[purpose] = state
        return capability

    with monkeypatch.context() as trace_patch:
        trace_patch.setattr(paper_daily_acquisition, "_current_rights", trace_current_rights)
        try:
            yield
        finally:
            print(
                "MANUAL_SOURCE_RIGHTS_SEMANTIC_DIAGNOSTIC "
                + json.dumps(records, sort_keys=True),
                flush=True,
            )


def _trace_manual_source_rights_call(call, *, clock, tmp_path):
    """Opt-in, sanitized trace of the original rights issuer during preview."""
    import json
    import math
    import os
    import re
    import sys
    import time

    if os.environ.get("AQ_PERSONAL_MANUAL_RIGHTS_DIAGNOSTIC") != "1":
        return call()

    from aq_next.data.paper_market_data import ObservedPaperMarketData

    target = ObservedPaperMarketData.issue_qualification_source_rights
    target_code = target.__code__
    target_globals = target.__globals__
    started: dict[int, int] = {}
    events = []
    previous_trace = sys.gettrace()
    call_error = None

    def safe_request_contract(frame):
        request = frame.f_locals.get("request")
        value = request.get("provider_contract_id") if type(request) is dict else None
        return value if type(value) is str and re.fullmatch(r"[A-Z0-9._/-]{1,128}", value) else None

    def safe_code(exc):
        try:
            value = vars(exc).get("code")
        except BaseException:
            return None
        return value if type(value) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", value) else None

    def exception_chain(root):
        if root is None:
            return None
        pending = [("call_error", root)]
        seen = set()
        records = []
        truncated = False
        while pending:
            relation, exc = pending.pop(0)
            if exc is None or id(exc) in seen:
                continue
            if len(records) >= 12:
                truncated = True
                break
            seen.add(id(exc))
            frames = []
            frames_truncated = False
            try:
                tb = BaseException.__getattribute__(exc, "__traceback__")
                while tb is not None and len(frames) < 16:
                    code_obj = tb.tb_frame.f_code
                    frames.append({
                        "file": os.path.basename(code_obj.co_filename),
                        "function": code_obj.co_name[:160],
                        "line": tb.tb_lineno,
                    })
                    tb = tb.tb_next
                frames_truncated = tb is not None
            except BaseException:
                frames.append({"traceback_unavailable": True})
            records.append({
                "via": relation,
                "exception_type": type(exc).__name__,
                "code": safe_code(exc),
                "frames": frames,
                "frames_truncated": frames_truncated,
            })
            try:
                cause = BaseException.__getattribute__(exc, "__cause__")
                context = BaseException.__getattribute__(exc, "__context__")
            except BaseException:
                cause = context = None
            if cause is not None and id(cause) not in seen:
                pending.append(("cause", cause))
            if context is not None and id(context) not in seen:
                pending.append(("context", context))
        return {"event": "call_error_chain", "exceptions": records, "truncated": truncated}

    def clock_status_event():
        try:
            status = clock.status()
            if type(status) is not dict:
                status = {}
            fields = {}
            for name in ("provider", "trusted", "sample_age_seconds", "max_sample_age_seconds", "code"):
                value = status.get(name)
                if name == "provider":
                    if type(value) is str and re.fullmatch(r"[A-Z0-9._@/-]{1,128}", value):
                        fields[name] = value
                elif name == "trusted":
                    if type(value) is bool:
                        fields[name] = value
                elif name == "code":
                    if type(value) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", value):
                        fields[name] = value
                elif type(value) in (int, float) and type(value) is not bool:
                    if type(value) is int or math.isfinite(value):
                        fields[name] = value
            generation = clock.calibration_generation
            if type(generation) is int and generation >= 0:
                fields["calibration_generation"] = generation
            return {"event": "clock_status", **fields}
        except BaseException as exc:
            return {
                "event": "clock_status_error",
                "exception_type": type(exc).__name__,
                "code": safe_code(exc),
            }

    def trace(frame, event, argument):
        if frame.f_code is not target_code or frame.f_globals is not target_globals:
            return None
        key = id(frame)
        if event == "call":
            started[key] = time.monotonic_ns()
            return trace
        elapsed_ms = round((time.monotonic_ns() - started.get(key, time.monotonic_ns())) / 1_000_000, 3)
        contract_id = safe_request_contract(frame)
        if event == "exception":
            exception_type, exception, _traceback = argument
            code = getattr(exception, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
                code = None
            events.append({
                "event": "exception",
                "exception_type": exception_type.__name__,
                "code": code,
                "provider_contract_id": contract_id,
                "elapsed_ms": elapsed_ms,
            })
        elif event == "return":
            events.append({
                "event": "return",
                "return_type": type(argument).__name__,
                "provider_contract_id": contract_id,
                "elapsed_ms": elapsed_ms,
            })
            started.pop(key, None)
        return trace

    try:
        sys.settrace(trace)
        try:
            return call()
        except BaseException as exc:
            call_error = exc
            raise
    finally:
        sys.settrace(previous_trace)
        chain_event = exception_chain(call_error)
        if chain_event is not None:
            events.append(chain_event)
        events.append(clock_status_event())
        try:
            path = tmp_path / "personal-manual-source-rights-diagnostic.jsonl"
            with path.open("w", encoding="utf-8") as stream:
                for event in events:
                    stream.write(json.dumps(event, sort_keys=True) + "\n")
            print("PERSONAL_MANUAL_RIGHTS_DIAGNOSTIC " + json.dumps(events, sort_keys=True), flush=True)
        except BaseException:
            # Diagnostic I/O must not replace the original preview result or error.
            pass


def test_profile_one_personal_manual_listing_rights_call(request, tmp_path):
    """Opt-in cProfile for one original local manual SOURCE-rights call only."""
    import cProfile
    import json
    import os
    import pstats
    import re
    import time
    from pathlib import Path

    if os.environ.get("AQ_PERSONAL_MANUAL_RIGHTS_CPROFILE") != "1":
        pytest.skip("set AQ_PERSONAL_MANUAL_RIGHTS_CPROFILE=1 for the bounded local profile")

    case = request.getfixturevalue("personal_manual_case")
    _enable(case)
    prepared = case.resources._prepare_personal_listing_observation(
        application=case.app, profile_lease=case.lease,
        assert_current=case.app._assert_manual_order_admission,
        assert_wait_current=case.app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED"
    case.resources.ledger_clock()
    from test_personal_research_source import _issue

    root_right = _issue(case, purpose=LISTING_FACTS_PURPOSE)
    assert root_right.provider_contract_id == LISTING_SOURCE_USE_CONTRACT

    from aq_next.paper_session import PaperSessionStore
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.persistence.path_guard import assert_owned_directory

    qualification_owner = case.resources._issued_runtime_qualification_owner()
    factory = case.market._provider_factories[0]
    ledger_type = type(case.app._runtime._ledger)
    scheduler_type = type(case.app._scheduler)

    def function_key(function):
        function = getattr(function, "__func__", function)
        code = getattr(function, "__code__", None)
        return None if code is None else (code.co_filename, code.co_firstlineno, code.co_name)

    focused_functions = {
        "manual_admission": type(qualification_owner).assert_personal_manual_order_admission,
        "PaperSessionStore.load": PaperSessionStore.load,
        "ledger.snapshot": ledger_type.snapshot,
        "scheduler.status": scheduler_type.status,
        "factory._validated_config": type(factory)._validated_config,
        "ProfileLease.assert_owner": ProfileLease.assert_owner,
        "ProfileLease.revalidate_lifecycle": ProfileLease.revalidate_lifecycle,
        "path_guard.assert_owned_directory": assert_owned_directory,
    }

    def row_for(label, function, profile_stats):
        key = function_key(function)
        values = profile_stats.get(key) if key is not None else None
        if values is None:
            return {
                "function": label, "calls": 0, "primitive_calls": 0,
                "leaf_seconds": 0.0, "cumulative_seconds": 0.0,
            }
        primitive_calls, calls, leaf, cumulative, _callers = values
        return {
            "function": label, "calls": calls, "primitive_calls": primitive_calls,
            "leaf_seconds": round(leaf, 6),
            "cumulative_seconds": round(cumulative, 6),
        }

    def module_rows(profile_stats, filename):
        rows = []
        for (path, line, name), values in profile_stats.items():
            if Path(path).name != filename or values[1] == 0:
                continue
            primitive_calls, calls, leaf, cumulative, _callers = values
            rows.append({
                "function": f"{name}:{line}", "calls": calls,
                "primitive_calls": primitive_calls,
                "leaf_seconds": round(leaf, 6),
                "cumulative_seconds": round(cumulative, 6),
            })
        return sorted(rows, key=lambda item: item["function"])

    def profile_one_rights_call():
        marker_name = os.environ.get("AQ_PERSONAL_MANUAL_RIGHTS_CPROFILE_START_MARKER")
        if marker_name:
            Path(marker_name).write_text(str(time.monotonic_ns()), encoding="ascii")

        profile = cProfile.Profile()
        wall_started = time.perf_counter_ns()
        outcome = {"kind": "return"}
        right = None
        try:
            right = profile.runcall(
                require_daily_manual_source_rights,
                case.market,
                purpose=LISTING_FACTS_PURPOSE,
            )
            outcome.update({
                "result_type": type(right).__name__,
                "provider_contract_id": right.provider_contract_id
                if type(getattr(right, "provider_contract_id", None)) is str
                and re.fullmatch(r"[A-Z0-9._/-]{1,128}", right.provider_contract_id)
                else None,
            })
        except BaseException as exc:
            try:
                code = vars(exc).get("code")
            except BaseException:
                code = None
            outcome = {
                "kind": "exception",
                "exception_type": type(exc).__name__,
                "code": code if type(code) is str
                and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) else None,
            }
            raise
        finally:
            wall_seconds = (time.perf_counter_ns() - wall_started) / 1_000_000_000
            profile.disable()
            report_stats = pstats.Stats(profile)
            focused = [
                row_for(label, function, report_stats.stats)
                for label, function in focused_functions.items()
            ]
            lease_rows = module_rows(report_stats.stats, "profile_lease.py")
            report = {
                "event": "personal_manual_single_rights_cprofile",
                "purpose": LISTING_FACTS_PURPOSE,
                "outcome": outcome,
                "call_wall_seconds": round(wall_seconds, 6),
                "cprofile_total_seconds": round(report_stats.total_tt, 6),
                "focused_functions": focused,
                "profile_lease_module": {
                    "calls_total": sum(row["calls"] for row in lease_rows),
                    "leaf_seconds_total": round(sum(row["leaf_seconds"] for row in lease_rows), 6),
                    "functions": lease_rows,
                },
                "path_guard_functions": module_rows(report_stats.stats, "path_guard.py"),
                "cumulative_note": "Per-function cumulative values overlap; do not sum them.",
            }
            try:
                report_path = tmp_path / "personal-manual-single-rights-cprofile.json"
                report_path.write_text(json.dumps(report, sort_keys=True), encoding="utf-8")
                print("PERSONAL_MANUAL_SINGLE_RIGHTS_CPROFILE " + json.dumps(report, sort_keys=True), flush=True)
                print("PERSONAL_MANUAL_SINGLE_RIGHTS_CPROFILE_FILE " + str(report_path), flush=True)
            except BaseException:
                # Reporting must not replace the original rights result or exception.
                pass

        assert right is not None
        assert right.provider_contract_id == LISTING_SOURCE_USE_CONTRACT

    with daily_scope_manual_source_view(
        owner=case.market, resources=case.resources, application=case.app,
    ):
        profile_one_rights_call()


@pytest.mark.parametrize(
    "personal_manual_case", [{"persist_scheduler_round": True}], indirect=True,
)
def test_personal_manual_preview_confirm_and_receipt_replay_use_original_owners(
    personal_manual_case, monkeypatch, tmp_path
):
    case = personal_manual_case
    app, runtime = case.app, case.app._runtime
    test_started = monotonic()
    owner = _enable(case)
    scheduler_round_key = _persist_controlled_manual_scheduler_round(case)
    print("MANUAL_SCHEDULER_RISK_ROUND " + json.dumps({
        "task_key": scheduler_round_key,
        "runner": "CONTROLLED_LOCAL_RESULT_NO_MODEL_OR_MARKET_IO",
    }, sort_keys=True), flush=True)
    prepared = case.resources._prepare_personal_listing_observation(
        application=app, profile_lease=case.lease,
        assert_current=app._assert_manual_order_admission,
        assert_wait_current=app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED"
    snapshot = _manual_snapshot(case, monkeypatch)
    assert snapshot is not None
    # This isolated fixture disables the ordinary scheduler pump. Let the
    # original clock callable renew only if its normal lease has expired,
    # after acquisition completes and before manual admission starts.
    case.resources.ledger_clock()
    from aq_next.data.paper_daily_acquisition_receipt import (
        _root_listing_supplier_binding_json,
        validate_daily_listing_snapshot_acquisition,
    )
    from aq_next.persistence.ledger import canonical

    root_listing_binding = canonical(daily_listing_source_binding(
        case.market, runtime._daily_research_spec,
    ))
    with daily_scope_manual_source_view(
        owner=case.market, resources=case.resources, application=app,
    ) as view:
        manual_listing_binding = canonical(daily_listing_source_binding(case.market, view.spec))
        assert manual_listing_binding != root_listing_binding
        require_daily_manual_source_rights(
            case.market, purpose="DAILY_PAPER_FACTS",
        )
        require_daily_manual_source_rights(
            case.market, purpose="MODEL_QUALIFICATION",
        )
        assert require_daily_manual_source_rights(
            case.market, purpose="DAILY_LISTING_FACTS",
        ) is not None
        receipt = validate_daily_listing_snapshot_acquisition(
            case.market, snapshot, instrument_ids=("CN.SH.600000",),
        )
        assert receipt.listing_binding_json == _root_listing_supplier_binding_json(
            case.market, runtime,
        )
    request = _paper_preview_request(app, "personal-manual-buy", "SUBMIT",
        instrument_id="CN.SH.600000", side="BUY", quantity=100, limit_price="10.00")
    before = runtime.read_ledger()
    preview = dict(_trace_manual_source_rights_call(
        lambda: app.preview_manual_order(request=request),
        clock=case.resources.ledger_clock, tmp_path=tmp_path,
    ))
    def original_clock_probe():
        try:
            reading = case.resources.ledger_clock()
            return {
                "origin": reading.origin,
                "lower": reading.lower.isoformat(),
                "upper": reading.upper.isoformat(),
            }
        except Exception as exc:
            code = getattr(exc, "code", None)
            return {
                "error_type": type(exc).__name__,
                "error_code": code if type(code) is str else None,
            }

    preview_return_monotonic = monotonic()
    preview_clock_probe_started = monotonic()
    preview_return_clock = original_clock_probe()
    preview_clock_probe_elapsed = monotonic() - preview_clock_probe_started
    preview_evidence = preview.get("evidence")
    preview_trusted_clock = (
        preview_evidence.get("trusted_clock")
        if type(preview_evidence) is dict else None
    )
    if type(preview_trusted_clock) is dict:
        preview_trusted_clock = {
            key: preview_trusted_clock.get(key) for key in ("origin", "lower", "upper")
        }
    print("MANUAL_PREVIEW_RETURN " + json.dumps({
        "status": preview.get("status"),
        "test_elapsed_seconds": round(preview_return_monotonic - test_started, 3),
        "fixture_elapsed_seconds": round(
            preview_return_monotonic - case._manual_host_phase_started, 3,
        ),
        "trusted_clock_in_preview": preview_trusted_clock,
        "expires_at": preview.get("expires_at"),
        "trusted_clock_after_return": preview_return_clock,
        "clock_probe_elapsed_seconds": round(preview_clock_probe_elapsed, 3),
    }, sort_keys=True), flush=True)
    assert preview["status"] == "PREVIEW_READY" and preview["confirmable"] is True, preview
    assert runtime.read_ledger() == before
    confirmation = _confirm_request(preview, request["command_key"])
    coordinator = runtime._coordinator._coordinator
    saved_preview = coordinator._manual_preview_record(request["command_key"])
    saved_preview_record = saved_preview[1] if type(saved_preview) is tuple else {}
    saved_policy_id = (
        saved_preview_record.get("policy_id")
        if type(saved_preview_record) is dict else None
    )
    manual_preview_error_mappings = []
    risk_gate_refusals = []
    risk_gate = coordinator.risk_gate
    original_risk_refuse = type(risk_gate)._refuse

    def observe_risk_gate_refusal(code):
        import sys

        if code == "RISK_GATE_NOT_READY" and len(risk_gate_refusals) < 12:
            def safe_code(value):
                if (type(value) is str and 1 <= len(value) <= 160 and value.isascii()
                        and all(char.isupper() or char.isdigit() or char == "_" for char in value)):
                    return value
                return None

            def frame_row(frame, line):
                filename = frame.f_code.co_filename
                return {
                    "file": filename.replace("/", "\\").rsplit("\\", 1)[-1],
                    "function": frame.f_code.co_name,
                    "line": line,
                }

            error = sys.exc_info()[1]
            caller = sys._getframe(1)
            frames = []
            traceback = getattr(error, "__traceback__", None)
            while traceback is not None:
                frames.append(frame_row(traceback.tb_frame, traceback.tb_lineno))
                traceback = traceback.tb_next
            cause = getattr(error, "__cause__", None)
            cause_frames = []
            traceback = getattr(cause, "__traceback__", None)
            while traceback is not None:
                cause_frames.append(frame_row(traceback.tb_frame, traceback.tb_lineno))
                traceback = traceback.tb_next
            risk_gate_refusals.append({
                "code": code,
                "callsite": frame_row(caller, caller.f_lineno),
                "exception_type": type(error).__name__ if error is not None else None,
                "exception_code": safe_code(getattr(error, "code", None)),
                "cause_type": type(cause).__name__ if cause is not None else None,
                "cause_code": safe_code(getattr(cause, "code", None)),
                "exception_frames": frames[-5:],
                "cause_frames": cause_frames[-5:],
            })
        return original_risk_refuse(code)

    monkeypatch.setattr(risk_gate, "_refuse", observe_risk_gate_refusal)
    original_manual_preview_error = coordinator._manual_preview_error

    def observe_manual_preview_error(
        operation, code, *, account_id=None, ledger_version=None,
    ):
        result = original_manual_preview_error(
            operation, code, account_id=account_id, ledger_version=ledger_version,
        )
        if len(manual_preview_error_mappings) < 16:
            manual_preview_error_mappings.append({
                "operation": operation if type(operation) is str else type(operation).__name__,
                "code": code if type(code) is str else type(code).__name__,
                "status": result.get("status") if type(result) is dict else None,
                "public_code": result.get("error_code") if type(result) is dict else None,
            })
        return result

    monkeypatch.setattr(
        coordinator, "_manual_preview_error", observe_manual_preview_error,
    )

    def safe_error_chain(exc):
        import re

        chain = []
        seen = set()
        current = exc
        for _depth in range(4):
            if current is None or id(current) in seen:
                break
            seen.add(id(current))
            code = getattr(current, "code", None)
            chain.append({
                "type": type(current).__name__,
                "code": code if type(code) is str and re.fullmatch(
                    r"[A-Z][A-Z0-9_]{0,95}", code,
                ) else None,
            })
            current = getattr(current, "__cause__", None) or getattr(
                current, "__context__", None,
            )
        return chain

    def manual_confirm_readiness():
        read_error = None
        try:
            state = runtime.read_ledger()
            read_source = "RUNTIME_READ"
        except Exception as exc:
            read_error = safe_error_chain(exc)
            state = runtime._ledger.snapshot()
            read_source = "READ_ONLY_LEDGER_SNAPSHOT_AFTER_RUNTIME_READ_ERROR"
        pending = state.get("timing_pending")
        policy = runtime._ledger.policies.get(saved_policy_id)
        return {
            "ledger_version": state.get("version"),
            "read_source": read_source,
            "read_error": read_error,
            "new_enabled": state.get("new_enabled"),
            "hard_lock": state.get("hard_lock"),
            "timing_pending": bool(pending),
            "timing_pending_type": type(pending).__name__,
            "timing_pending_count": (
                len(pending) if type(pending) in (dict, list, tuple, set) else None
            ),
            "pending_commit": type(state.get("pending_commit")) is dict,
            "order_count": (
                len(state.get("orders", {}))
                if type(state.get("orders")) is dict else None
            ),
            "order_states": sorted({
                row.get("state") for row in state.get("orders", {}).values()
                if type(row) is dict and type(row.get("state")) is str
            }) if type(state.get("orders")) is dict else None,
            "provisional_anchor_present": (
                runtime._session_store.provisional_ledger_anchor() is not None
                if runtime._session_store is not None else False
            ),
            "policy_type": (
                f"{type(policy).__module__}.{type(policy).__qualname__}"
                if policy is not None else None
            ),
        }

    readiness_before_confirm = manual_confirm_readiness()

    from aq_next.paper_runtime_qualification import (
        PaperRuntimeQualificationError, _RuntimeQualificationOwner,
    )

    original_admission = _RuntimeQualificationOwner.assert_personal_manual_order_admission
    pending_fence_checks = []
    pending_fence_negative_elapsed = []
    pending_admission_control_rejections = []

    def expect_pending_rejection(qualification_owner, kwargs):
        probe_started = monotonic()
        try:
            with pytest.raises(PaperRuntimeQualificationError):
                original_admission(qualification_owner, **kwargs)
        finally:
            pending_fence_negative_elapsed.append(monotonic() - probe_started)

    def check_exact_pending_binding(qualification_owner, **kwargs):
        fence = kwargs.get("_manual_scope_fence")
        application = kwargs.get("application")
        pending_observation = (
            application._runtime._ledger._current_pending_durability_observation()
            if application is not None else None
        )
        if (fence is not None and pending_observation is not None
                and not pending_fence_checks):
            assert fence.receipt_record.get("operation") == "SUBMIT"
            assert fence.confirm_request is not None

            # Ordinary admission and stale preview/confirm bindings cannot
            # borrow the current Ledger observer's pending command.
            unbound = dict(kwargs, _manual_scope_fence=None)
            expect_pending_rejection(qualification_owner, unbound)

            command_key = fence.command_key
            fence.command_key = command_key + "-foreign"
            try:
                expect_pending_rejection(qualification_owner, kwargs)
            finally:
                fence.command_key = command_key

            expected_version = fence.expected_ledger_version
            fence.expected_ledger_version = expected_version + 1
            try:
                expect_pending_rejection(qualification_owner, kwargs)
            finally:
                fence.expected_ledger_version = expected_version

            preview_record = fence.preview_record
            owner_plan = dict(preview_record["owner_plan"])
            terms = dict(owner_plan["terms"])
            terms["quantity"] += 1
            owner_plan["terms"] = terms
            fence.preview_record = dict(preview_record, owner_plan=owner_plan)
            try:
                expect_pending_rejection(qualification_owner, kwargs)
            finally:
                fence.preview_record = preview_record

            confirm_request = fence.confirm_request
            fence.confirm_request = dict(confirm_request, preview_digest="0" * 64)
            try:
                expect_pending_rejection(qualification_owner, kwargs)
            finally:
                fence.confirm_request = confirm_request
            pending_fence_checks.append(True)
        try:
            return original_admission(qualification_owner, **kwargs)
        except BaseException as exc:
            if getattr(exc, "code", None) == "PERSONAL_MANUAL_ORDER_CONTROL_NOT_ACTIVE":
                admission_frames = []
                traceback = exc.__traceback__
                while traceback is not None:
                    frame = traceback.tb_frame
                    code = frame.f_code
                    if code is original_admission.__code__:
                        local = frame.f_locals
                        state = local.get("state")
                        status = local.get("status")
                        application_state = vars(local.get("application"))
                        caller_chain = []
                        caller = frame.f_back
                        while caller is not None and len(caller_chain) < 16:
                            caller_code = caller.f_code
                            caller_chain.append({
                                "file": caller_code.co_filename.rsplit("\\", 1)[-1].rsplit("/", 1)[-1],
                                "function": caller_code.co_name,
                                "line": caller.f_lineno,
                            })
                            caller = caller.f_back
                        admission_frames.append({
                            "line": traceback.tb_lineno,
                            "caller_chain": caller_chain,
                            "fence_present": local.get("_manual_scope_fence") is not None,
                            "pending_observation_present": local.get("pending_observation") is not None,
                            "pending_state": (
                                local.get("pending_state")
                                if type(local.get("pending_state")) is bool else None
                            ),
                            "pending_present": (
                                local.get("pending_present")
                                if type(local.get("pending_present")) is bool else None
                            ),
                            "pending_matches": (
                                local.get("pending_matches")
                                if type(local.get("pending_matches")) is bool else None
                            ),
                            "plan_active": (
                                status.get("plan_state") == "ACTIVE"
                                if type(status) is dict else None
                            ),
                            "process_running": (
                                status.get("process_state") == "RUNNING"
                                if type(status) is dict else None
                            ),
                            "read_enabled": (
                                state.get("read_enabled") is True
                                if type(state) is dict else None
                            ),
                            "new_enabled": (
                                state.get("new_enabled") is True
                                if type(state) is dict else None
                            ),
                            "hard_lock_clear": (
                                state.get("hard_lock") is False
                                if type(state) is dict else None
                            ),
                            "risk_recovery_error_present": bool(
                                application_state.get("_risk_recovery_error")
                            ),
                            "close_research_quiesced": (
                                application_state.get("_close_research_quiesced") is True
                            ),
                        })
                    traceback = traceback.tb_next
                pending_admission_control_rejections.append({
                    "admission_frames": admission_frames,
                })
            raise

    monkeypatch.setattr(
        _RuntimeQualificationOwner,
        "assert_personal_manual_order_admission",
        check_exact_pending_binding,
    )
    confirm_start_monotonic = monotonic()
    confirm_clock_probe_started = monotonic()
    confirm_start_clock = original_clock_probe()
    confirm_clock_probe_elapsed = monotonic() - confirm_clock_probe_started
    confirm_call_started = monotonic()
    print("MANUAL_CONFIRM_START " + json.dumps({
        "test_elapsed_seconds": round(confirm_start_monotonic - test_started, 3),
        "fixture_elapsed_seconds": round(
            confirm_start_monotonic - case._manual_host_phase_started, 3,
        ),
        "trusted_clock_before_call": confirm_start_clock,
        "clock_probe_elapsed_seconds": round(confirm_clock_probe_elapsed, 3),
        "ledger_readiness": readiness_before_confirm,
    }, sort_keys=True), flush=True)
    accepted = None
    confirm_error = None
    try:
        accepted = dict(app.confirm_manual_order_preview(request=confirmation))
    except Exception as exc:
        confirm_error = exc
    confirm_return_monotonic = monotonic()
    confirm_end_clock_probe_started = monotonic()
    confirm_end_clock = original_clock_probe()
    confirm_end_clock_probe_elapsed = monotonic() - confirm_end_clock_probe_started
    print("MANUAL_CONFIRM_END " + json.dumps({
        "test_elapsed_seconds": round(confirm_return_monotonic - test_started, 3),
        "fixture_elapsed_seconds": round(
            confirm_return_monotonic - case._manual_host_phase_started, 3,
        ),
        "confirm_call_elapsed_seconds": round(confirm_return_monotonic - confirm_call_started, 3),
        "status": accepted.get("status") if type(accepted) is dict else None,
        "error_type": type(confirm_error).__name__ if confirm_error is not None else None,
        "error_code": (
            getattr(confirm_error, "code", None)
            if type(getattr(confirm_error, "code", None)) is str else None
        ) if confirm_error is not None else None,
        "error_cause_chain": safe_error_chain(confirm_error) if confirm_error is not None else [],
        "trusted_clock_after_return": confirm_end_clock,
        "clock_probe_elapsed_seconds": round(confirm_end_clock_probe_elapsed, 3),
        "ledger_readiness_after": manual_confirm_readiness(),
        "manual_preview_error_mappings": manual_preview_error_mappings,
        "risk_gate_refusals": risk_gate_refusals,
        "pending_fence_negative_probe_count": len(pending_fence_negative_elapsed),
        "pending_fence_negative_probe_elapsed_seconds": [
            round(value, 3) for value in pending_fence_negative_elapsed
        ],
        "pending_admission_control_rejections": pending_admission_control_rejections,
    }, sort_keys=True), flush=True)
    if confirm_error is not None:
        raise confirm_error
    assert accepted["status"] == "ACCEPTED", accepted
    assert pending_fence_checks == [True]
    assert len(pending_fence_negative_elapsed) == 5
    order_id = accepted["operation_receipt"]["order_id"]
    after = runtime.read_ledger()
    assert order_id in after["orders"] and len(after["orders"]) == 1
    assert after["lots"] == before["lots"]  # Accepting is not a fill.
    assert owner._published is None and app._runtime_qualified_capability is None

    wrong = {**confirmation, "preview_digest": "0" * 64}
    manual_ledger_key = "manual-" + hashlib.sha256(
        request["command_key"].encode(),
    ).hexdigest()
    receipt_before_wrong = runtime._ledger.command_receipt(manual_ledger_key)
    assert receipt_before_wrong["status"] == "COMMITTED"
    wrong_started = monotonic()
    with pytest.raises(ApplicationRuntimeError) as replay_conflict:
        app.confirm_manual_order_preview(request=wrong)
    wrong_elapsed = monotonic() - wrong_started
    assert replay_conflict.value.code == "MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT"
    assert runtime.read_ledger() == after
    assert runtime._ledger.command_receipt(manual_ledger_key) == receipt_before_wrong
    print("MANUAL_WRONG_DIGEST_NEGATIVE " + json.dumps({
        "elapsed_seconds": round(wrong_elapsed, 3),
        "error_code": replay_conflict.value.code,
        "status": "REJECTED",
    }, sort_keys=True), flush=True)

    app.control("personal-manual-after-pause", "PAUSE")
    owner.revoke()
    paused = runtime.read_ledger()
    assert dict(app.confirm_manual_order_preview(request=confirmation)) == accepted
    assert runtime.read_ledger() == paused


def test_personal_manual_preview_guard_and_scheduler_status_lock_order_probe(
    personal_manual_case, monkeypatch,
):
    """Verify Scheduler reads complete while a manual source callback is active."""
    from threading import Thread

    from aq_next.runtime import _LeaseFencedCoordinator

    case = personal_manual_case
    app = case.app
    runtime = app._runtime
    fenced = runtime._coordinator
    scheduler = app._scheduler
    lease = case.lease
    assert type(fenced) is _LeaseFencedCoordinator
    assert fenced._session_store is runtime._session_store
    assert scheduler._profile_lease is lease
    raw = fenced._coordinator

    status_done = Event()
    status_result = {}
    probe = {}
    status_thread_holder = {}

    def lock_owner_id(lock):
        representation = repr(lock)
        marker = "owner="
        start = representation.find(marker)
        if start < 0:
            return None
        start += len(marker)
        end = start
        while end < len(representation) and representation[end].isdigit():
            end += 1
        return int(representation[start:end]) if end > start else None

    def read_scheduler_status():
        try:
            status_result["value"] = scheduler.status()
        except BaseException as exc:
            code = getattr(exc, "code", None)
            status_result["error_code"] = (
                code if type(code) is str
                and all(char in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for char in code)
                else type(exc).__name__
            )
        finally:
            status_done.set()

    def controlled_preview_callback(*_args, **_kwargs):
        thread = Thread(
            target=read_scheduler_status,
            name="aqn-manual-lock-order-probe-status",
            daemon=True,
        )
        status_thread_holder["thread"] = thread
        thread.start()
        thread_id = thread.ident
        completed_during_callback = status_done.wait(timeout=2.0)
        scheduler_lock_available = scheduler._lock.acquire(blocking=False)
        if scheduler_lock_available:
            scheduler._lock.release()
        probe.update({
            "preview_thread_id": get_ident(),
            "status_thread_id": thread_id,
            "preview_holds_store_order_lock": lease._store_scope_order_lock._is_owned(),
            "preview_holds_sqlite_lock": lease._sqlite_connection_lock._is_owned(),
            "store_order_lock_owner": lock_owner_id(lease._store_scope_order_lock),
            "sqlite_lock_owner": lock_owner_id(lease._sqlite_connection_lock),
            "scheduler_lock_owner": lock_owner_id(scheduler._lock),
            "scheduler_profile_lock_owner": lock_owner_id(scheduler._profile_lock),
            "scheduler_lock_available_to_preview": scheduler_lock_available,
            "status_completed_during_preview_callback": completed_during_callback,
        })
        return {"status": "CONTROLLED_PREVIEW_CALLBACK"}

    monkeypatch.setattr(raw, "preview_manual_order", controlled_preview_callback)
    result = fenced.preview_manual_order(request={"command_key": "lock-order-probe"})
    thread = status_thread_holder.get("thread")
    assert thread is not None
    thread.join(timeout=2.0)
    probe["status_completed_after_preview_guard_released"] = status_done.is_set()
    assert result == {"status": "CONTROLLED_PREVIEW_CALLBACK"}
    assert probe["preview_holds_store_order_lock"] is False, probe
    assert probe["preview_holds_sqlite_lock"] is False, probe
    assert probe["status_completed_during_preview_callback"] is True, probe
    assert "value" in status_result and "error_code" not in status_result, status_result
    print(
        "MANUAL_LOCK_ORDER_PROBE " + json.dumps(
            probe, sort_keys=True, separators=(",", ":"),
        ),
        flush=True,
    )


def test_personal_manual_preview_rechecks_app_scope_after_source_before_saving(
    personal_manual_case, monkeypatch,
):
    import re

    from aq_next.runtime import ApplicationRuntimeError

    case = personal_manual_case
    _enable(case)
    app = case.app
    runtime = app._runtime
    raw = runtime._coordinator._coordinator
    before = runtime.read_ledger()
    financial_keys = ("cash", "available_cash", "lots", "realized_pnl", "orders")

    def financial_state(ledger_state):
        return {key: ledger_state[key] for key in financial_keys}

    def account_state(ledger_state):
        return {key: ledger_state[key] for key in ("cash", "lots", "realized_pnl")}

    request = _paper_preview_request(
        app, "personal-manual-pause-during-preview", "SUBMIT",
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        limit_price="10.00",
    )
    fixture_preflight = {}
    preflight_stage = "original_listing_producer"

    def safe_code_chain(exc):
        chain = []
        current = exc
        while current is not None and len(chain) < 4:
            code = getattr(current, "code", None)
            if (type(code) is not str
                    or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None):
                code = None
            chain.append({"type": type(current).__name__, "code": code})
            current = current.__cause__ or current.__context__
        return json.dumps(chain, sort_keys=True, separators=(",", ":"))

    try:
        directory_fetches_before = tuple(case.directory_fetches)
        prepared_listing = case.resources._prepare_personal_listing_observation(
            application=app, profile_lease=case.lease,
            assert_current=app._assert_manual_order_admission,
            assert_wait_current=app._assert_manual_order_admission,
        )
        assert prepared_listing["status"] == "OBSERVED", prepared_listing
        assert tuple(case.directory_fetches[len(directory_fetches_before):]) == (
            "OFFICIAL_SH_SZ",
        )
        case.resources.ledger_clock()
        preflight_stage = "manual_admission"
        assert app._manual_order_preset_binding_required()
        activation = app._manual_order_active_binding()
        preflight_stage = "daily_scope_and_preset"
        daily_scope_context = app._manual_order_daily_context(request)
        policy_id, calendar_id, preset_binding = app._manual_order_preset_context(
            activation, daily_scope_context=daily_scope_context,
        )
        policy_id, calendar_id, daily_exit_binding = (
            app._manual_order_daily_exit_selection(
                request, daily_scope_context=daily_scope_context,
                activation_binding=activation, policy_id=policy_id,
                calendar_id=calendar_id, preset_binding=preset_binding,
            )
        )
        if app._manual_order_active_binding() != activation:
            raise AssertionError("active preset changed during source-scope preflight")
        app._assert_manual_order_admission()
        preflight_stage = "original_daily_source_scope"
        with runtime._manual_daily_scope_source_scope(
            context=daily_scope_context, policy_id=policy_id,
            calendar_id=calendar_id, preset_binding=preset_binding,
            bind_preset=True, instrument_id=request["instrument_id"],
            side=request["side"], daily_exit_binding=daily_exit_binding,
        ) as source_scope:
            source_scope.assert_current()
        fixture_preflight.update({
            "config7_preset_bound": True,
            "manual_admission_valid": True,
            "original_source_scope_current": True,
        })
    except Exception as exc:
        pytest.fail(
            "manual fixture source/scope preflight failed "
            f"at {preflight_stage}; exception_chain={safe_code_chain(exc)}"
        )
    observed = {}

    def source_complete_then_pause(*_args, **kwargs):
        observed["store_scope_lock_held_before_pause"] = (
            case.lease._store_scope_order_lock._is_owned()
        )
        observed["sqlite_lock_held_before_pause"] = (
            case.lease._sqlite_connection_lock._is_owned()
        )
        pause_result = app.control("personal-manual-preview-source-pause", "PAUSE")
        paused_ledger = runtime.read_ledger()
        paused_scheduler = app._scheduler.status()
        observed["pause_completed"] = True
        observed["pause_result_plan_state"] = pause_result["scheduler"]["plan_state"]
        observed["paused_plan_state"] = paused_scheduler["plan_state"]
        observed["paused_new_enabled"] = paused_ledger["new_enabled"]
        observed["paused_financial_state"] = financial_state(paused_ledger)
        recheck = kwargs.get("preview_recheck")
        assert callable(recheck)
        recheck()
        return {"status": "UNREACHABLE"}

    monkeypatch.setattr(raw, "preview_manual_order", source_complete_then_pause)
    with pytest.raises(ApplicationRuntimeError) as rejected:
        app.preview_manual_order(request=request)

    if not observed:
        pytest.fail(
            "raw Coordinator preview callback was not reached; "
            f"fixture_preflight={json.dumps(fixture_preflight, sort_keys=True)}; "
            f"exception_chain={safe_code_chain(rejected.value)}"
        )
    assert observed["store_scope_lock_held_before_pause"] is False
    assert observed["sqlite_lock_held_before_pause"] is False
    assert observed["pause_completed"] is True
    assert observed["pause_result_plan_state"] == "PAUSED"
    assert observed["paused_plan_state"] == "PAUSED"
    assert observed["paused_new_enabled"] is False
    assert account_state(observed["paused_financial_state"]) == account_state(before)
    assert rejected.value.code == "PERSONAL_MANUAL_ORDER_CONTROL_CHANGED"
    assert raw._manual_preview_record(request["command_key"]) is None
    after_recheck = runtime.read_ledger()
    assert after_recheck["new_enabled"] is False
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    assert financial_state(after_recheck) == observed["paused_financial_state"]


def test_personal_manual_preview_rechecks_original_source_view_after_fresh_reading(
    personal_manual_case, monkeypatch,
):
    from aq_next.daily_scope_source import current_daily_scope_source_view
    from aq_next.execution.coordinator import (
        manual_daily_scope_binding, manual_daily_scope_binding_status,
    )

    case = personal_manual_case
    _enable(case)
    app = case.app
    runtime = app._runtime
    raw = runtime._coordinator._coordinator
    directory_fetches_before = tuple(case.directory_fetches)
    prepared = case.resources._prepare_personal_listing_observation(
        application=app, profile_lease=case.lease,
        assert_current=app._assert_manual_order_admission,
        assert_wait_current=app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED", prepared
    assert tuple(case.directory_fetches[len(directory_fetches_before):]) == (
        "OFFICIAL_SH_SZ",
    )
    case.resources.ledger_clock()
    request = _paper_preview_request(
        app, "personal-manual-fresh-reading-recheck", "SUBMIT",
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        limit_price="10.00",
    )
    observed = {}

    def recheck_original_view(*_args, **kwargs):
        view = current_daily_scope_source_view(app._runtime_execution_owner)
        assert view is not None and view.account_context is not None
        bound_context = view.account_context

        deadline = monotonic() + 2.5
        fresh_context = app._manual_order_daily_context(request)
        while fresh_context.reading == bound_context.reading and monotonic() < deadline:
            Event().wait(0.025)
            fresh_context = app._manual_order_daily_context(request)
        assert fresh_context.reading != bound_context.reading
        saved_binding = manual_daily_scope_binding(
            bound_context, account_id=app._spec.account_id,
        )
        fresh_binding = manual_daily_scope_binding(
            fresh_context, account_id=app._spec.account_id,
        )
        assert manual_daily_scope_binding_status(saved_binding, fresh_binding) is None

        preview_recheck = kwargs.get("preview_recheck")
        assert callable(preview_recheck)
        preview_recheck()
        assert current_daily_scope_source_view(app._runtime_execution_owner) is view
        view.assert_current()
        observed.update({
            "fresh_reading_changed": True,
            "fresh_binding_matched": True,
            "recheck_completed": True,
            "original_view_current": True,
        })
        return runtime._manual_preview_refusal(
            "NOT_READY", "TEST_RECHECK_CALLBACK_ONLY",
            operation=request["operation"],
        )

    monkeypatch.setattr(raw, "preview_manual_order", recheck_original_view)
    result = app.preview_manual_order(request=request)
    assert result["schema"] == "AQN-PAPER-MANUAL-ORDER-PREVIEW/1"
    assert result["status"] == "NOT_READY"
    assert result["error_code"] == "TEST_RECHECK_CALLBACK_ONLY"
    assert observed == {
        "fresh_reading_changed": True,
        "fresh_binding_matched": True,
        "recheck_completed": True,
        "original_view_current": True,
    }
    assert raw._manual_preview_record(request["command_key"]) is None


@pytest.fixture
def _manual_config_real_bootstrap_calendar(monkeypatch):
    import test_daily_account_config
    from aq_next.paper_profile import calendar_binding_digest

    original_request = test_daily_account_config.request

    def request_with_bootstrap_calendar(*args, **kwargs):
        configuration = original_request(*args, **kwargs)
        configuration["calendar_id"] = "CN-EXCHANGE-SSE"
        configuration["schedule"]["calendar_id"] = "CN-EXCHANGE-SSE"
        configuration["calendar_digest"] = calendar_binding_digest(
            "CN-EXCHANGE-SSE", tuple(configuration["schedule"]["trading_days"]),
        )
        return configuration

    monkeypatch.setattr(test_daily_account_config, "request", request_with_bootstrap_calendar)


def test_personal_manual_reopened_bootstrap_rebinds_source_rights_inputs(
    _manual_config_real_bootstrap_calendar, personal_manual_case,
):
    case = personal_manual_case
    previous_bootstrap = case.bootstrap
    profile = previous_bootstrap._profile_dir
    calendar_owner = previous_bootstrap._config6_calendar_producer
    assert calendar_owner is not None
    old_inputs = case.inputs

    from aq_next.data.trading_calendar import SOURCE_AKSHARE_SINA, TradingCalendarProducer
    from aq_next.paper_bootstrap import create_bootstrap_application
    from test_personal_research_source import _issue

    previous_bootstrap.close()

    def reuse_calendar_owner(_profile, *, profile_lease, minimum_listing_calendar_months=None):
        assert profile_lease is case.lease
        assert minimum_listing_calendar_months == (
            calendar_owner._config6_directory_provider._minimum_listing_calendar_months
        )
        return calendar_owner

    bootstrap = create_bootstrap_application(
        profile, case.lease, calendar_producer_factory=reuse_calendar_owner,
    )
    try:
        bootstrap.open_paper_application(command_key="manual-owner-input-reopen")
        bootstrap.bind_execution_policy(command_key="manual-owner-input-bind")
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        case.bootstrap = bootstrap
        case.app = app
        case.resources = resources
        case.market = resources.snapshot_resolver.__self__
        case.clock = resources.ledger_clock

        assert old_inputs["application"] is not app
        owner = _enable(case)
        prepared = resources._prepare_personal_listing_observation(
            application=app, profile_lease=case.lease,
            assert_current=app._assert_manual_order_admission,
            assert_wait_current=app._assert_manual_order_admission,
        )
        assert prepared["status"] == "OBSERVED"
        assert app._assert_manual_order_admission() is owner
        scope = _rebind_personal_source_rights_inputs(case)
        assert case.inputs["resources"] is resources
        assert case.inputs["application"] is app
        assert case.inputs["execution_policy"] is app.spec.policy
        assert case.inputs["resource_binding_digest"] == scope.resource_binding_digest
        assert case.inputs["qualified_scope_digest"] == scope.qualified_scope_digest
        assert _issue(case, purpose="DAILY_LISTING_FACTS") is not None
        assert type(calendar_owner) is TradingCalendarProducer
        assert calendar_owner._profile_lease is case.lease
        assert calendar_owner.source == SOURCE_AKSHARE_SINA
    finally:
        bootstrap.close()


def test_personal_manual_original_bootstrap_pump_refreshes_clock_and_closes_ledger(
    _manual_config_real_bootstrap_calendar, personal_manual_case, monkeypatch,
):
    """Exercise the default Bootstrap pump with the original leased NTP clock."""
    case = personal_manual_case
    phase_started = getattr(case, "_manual_host_phase_started", monotonic())

    def phase(stage):
        _manual_host_phase(stage, phase_started)

    phase("host_test_start")
    previous_bootstrap = case.bootstrap
    profile = previous_bootstrap._profile_dir
    calendar_owner = previous_bootstrap._config6_calendar_producer
    assert calendar_owner is not None

    import aq_next.paper_runtime_resources as resources_module
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError
    from aq_next.data.trading_calendar import SOURCE_AKSHARE_SINA, TradingCalendarProducer
    from test_personal_research_task_permit import _ORIGINAL_CLOCK

    diagnostic_started = monotonic()
    diagnostic_events = []
    diagnostic_lock = Lock()
    diagnostic_buckets = ("main", "scheduler", "source", "research", "other")
    diagnostic_probe_counts = {
        key: {"initial_attempts_3": 0, "refresh_attempts_1": 0, "other_attempts": 0}
        for key in diagnostic_buckets
    }
    diagnostic_clock_calls = {
        key: {"calls": 0, "errors": 0, "last_error": None}
        for key in diagnostic_buckets
    }
    diagnostic_method_names = (
        "start_scheduler", "_scheduler_loop", "_scheduler_iteration_body",
        "_scheduler_iteration_body_impl", "_host_recovery_pending",
        "_ensure_host_recovery_current", "_process_pending_fills",
        "_risk_settlement_tick", "_risk_next_day_recheck",
    )
    diagnostic_methods = {
        name: {"calls": 0, "completed": 0, "active": 0, "failures": 0,
               "last_seconds": None, "max_seconds": 0.0, "last_error": None,
               "active_started_at": None}
        for name in diagnostic_method_names
    }
    diagnostic_scope_contexts = []
    diagnostic_scope_mismatches = []
    diagnostic_app = getattr(previous_bootstrap, "_paper_application", None)
    diagnostic_clock = case.resources.ledger_clock
    diagnostic_failure_code = None
    diagnostic_exception_chain = []
    diagnostic_last_stage = None
    diagnostic_failure_stage = None

    def diagnostic_bucket():
        return {
            "MainThread": "main",
            "aq-next-paper-scheduler": "scheduler",
            "aq-next-paper-source-refresh": "source",
            "aq-next-paper-research": "research",
        }.get(current_thread().name, "other")

    def diagnostic_code(value):
        if (type(value) is str and 1 <= len(value) <= 96
                and all(character in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for character in value)):
            return value
        return "OTHER" if value is not None else None

    def diagnostic_exception_summary(exc):
        rows, seen = [], set()
        current = exc
        while current is not None and id(current) not in seen and len(rows) < 8:
            seen.add(id(current))
            code = getattr(current, "code", None)
            if code is None:
                code = getattr(current, "error_code", None)
            rows.append({"type": type(current).__name__, "code": diagnostic_code(code)})
            current = current.__cause__ if current.__cause__ is not None else current.__context__
        return rows

    def diagnostic_lock_state(lock):
        if lock is None:
            return None, None
        owned = None
        available = None
        try:
            owned_probe = getattr(lock, "_is_owned", None)
            owned = bool(owned_probe()) if callable(owned_probe) else None
        except BaseException:
            pass
        try:
            available = bool(lock.acquire(blocking=False))
            if available:
                lock.release()
        except BaseException:
            available = None
        return owned, available

    def record_diagnostic(stage):
        nonlocal diagnostic_last_stage
        diagnostic_last_stage = stage
        try:
            now = monotonic()
            clock = diagnostic_clock
            generation = getattr(clock, "calibration_generation", None)
            age = None
            if clock is not None:
                try:
                    age = round(max(0.0, clock._monotonic() - clock._sampled_at_monotonic), 3)
                except BaseException:
                    pass
            app = diagnostic_app
            pump = getattr(app, "_scheduler_thread", None) if app is not None else None
            pump_alive = bool(pump is not None and pump.is_alive())
            raw_scheduler_error = getattr(app, "_scheduler_error", None) if app is not None else None
            scheduler_error = diagnostic_code(raw_scheduler_error)
            app_lock = getattr(app, "_lock", None) if app is not None else None
            app_lock_owned, app_lock_available = diagnostic_lock_state(app_lock)
            lease = case.lease
            active_operations, active_commits = lease._close_counts()
            current_id = get_ident()
            profile_counts = {
                "active_operations": active_operations,
                "active_commits": active_commits,
                "current_thread_operations": lease._active_operations.get(current_id, 0),
                "current_thread_commits": lease._commit_operations.get(current_id, 0),
                "sqlite_scopes": len(lease._sqlite_connection_scopes),
            }
            with diagnostic_lock:
                refresh_probe_counts = {
                    key: value["refresh_attempts_1"]
                    for key, value in diagnostic_probe_counts.items()
                }
            generation_value = generation if type(generation) is int else None
            event = {
                "stage": stage,
                "elapsed_monotonic_s": round(now - diagnostic_started, 3),
                "clock_age_s": age,
                "clock_generation": generation_value,
                "successful_refreshes_since_initial_sample": (
                    max(0, generation_value - 1) if generation_value is not None else None
                ),
                "refresh_probe_calls_by_thread": refresh_probe_counts,
                "auto_tick": bool(app._auto_tick) if app is not None else None,
                "pump_alive": pump_alive,
                "pump_stop_set": bool(app._scheduler_stop.is_set()) if app is not None else None,
                "scheduler_error": scheduler_error,
                "scheduler_iteration_active": getattr(app, "_scheduler_iteration_active", None)
                if app is not None else None,
                "app_lock_owned_by_current_thread": app_lock_owned,
                "app_lock_available": app_lock_available,
                "profile_lease_counts": profile_counts,
                "failure_code": diagnostic_failure_code,
            }
            if len(diagnostic_events) < 32:
                diagnostic_events.append(event)
        except BaseException:
            # Diagnostics must never replace the original test result.
            pass

    def finish_method_diagnostic(name, started, error=None):
        try:
            elapsed = round(monotonic() - started, 3)
            with diagnostic_lock:
                state = diagnostic_methods[name]
                state["active"] = max(0, state["active"] - 1)
                state["active_started_at"] = None
                state["last_seconds"] = elapsed
                state["max_seconds"] = max(state["max_seconds"], elapsed)
                if error is None:
                    state["completed"] += 1
                    state["last_error"] = None
                else:
                    state["failures"] += 1
                    state["last_error"] = diagnostic_code(error)
        except BaseException:
            pass

    def instrument_pump_method(name, original):
        @wraps(original)
        def observed(self, *args, **kwargs):
            in_scope = (
                name == "start_scheduler"
                or current_thread().name == "aq-next-paper-scheduler"
            )
            if not in_scope:
                return original(self, *args, **kwargs)
            started = monotonic()
            try:
                with diagnostic_lock:
                    state = diagnostic_methods[name]
                    state["calls"] += 1
                    state["active"] += 1
                    if state["active_started_at"] is None:
                        state["active_started_at"] = monotonic()
            except BaseException:
                pass
            try:
                result = original(self, *args, **kwargs)
            except BaseException as exc:
                finish_method_diagnostic(name, started, getattr(exc, "code", type(exc).__name__))
                raise
            finish_method_diagnostic(name, started)
            return result
        return observed

    def observe_clock_call(original):
        @wraps(original)
        def observed(self, *args, **kwargs):
            bucket = diagnostic_bucket()
            try:
                with diagnostic_lock:
                    diagnostic_clock_calls[bucket]["calls"] += 1
            except BaseException:
                pass
            try:
                return original(self, *args, **kwargs)
            except BaseException as exc:
                try:
                    with diagnostic_lock:
                        state = diagnostic_clock_calls[bucket]
                        state["errors"] += 1
                        state["last_error"] = diagnostic_code(
                            getattr(exc, "code", type(exc).__name__),
                        )
                except BaseException:
                    pass
                raise
        return observed

    record_diagnostic("fixture_ready")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", _ORIGINAL_CLOCK)
    monkeypatch.setattr(
        paper_application_module,
        "open_assembled_paper_application",
        _ORIGINAL_OPEN_ASSEMBLED_PAPER_APPLICATION,
    )
    probe_threads = []

    def controlled_probe(self, *, attempts):
        probe_threads.append((attempts, current_thread().name))
        bucket = diagnostic_bucket()
        try:
            with diagnostic_lock:
                if attempts == 3:
                    diagnostic_probe_counts[bucket]["initial_attempts_3"] += 1
                elif attempts == 1:
                    diagnostic_probe_counts[bucket]["refresh_attempts_1"] += 1
                else:
                    diagnostic_probe_counts[bucket]["other_attempts"] += 1
        except BaseException:
            pass
        return 0.0

    def reuse_calendar_owner(_profile, *, profile_lease, minimum_listing_calendar_months=None):
        assert profile_lease is case.lease
        assert minimum_listing_calendar_months == (
            calendar_owner._config6_directory_provider._minimum_listing_calendar_months
        )
        return calendar_owner

    bootstrap = None
    manual_news_transport = None
    wake = Event()
    try:
        phase("previous_bootstrap_close_start")
        previous_bootstrap.close()
        phase("previous_bootstrap_closed")
        record_diagnostic("fixture_bootstrap_closed")
        monkeypatch.setattr(_ORIGINAL_CLOCK, "_probe_offset", controlled_probe)
        monkeypatch.setattr(
            _ORIGINAL_CLOCK, "__call__",
            observe_clock_call(_ORIGINAL_CLOCK.__call__),
        )
        for method_name in diagnostic_method_names:
            original_method = getattr(paper_application_module.PaperApplication, method_name)
            monkeypatch.setattr(
                paper_application_module.PaperApplication, method_name,
                instrument_pump_method(method_name, original_method),
            )
        from aq_next.execution import coordinator as coordinator_module

        original_scope_status = coordinator_module.manual_daily_scope_binding_status
        original_scope_binding = coordinator_module.manual_daily_scope_binding

        def diagnostic_json_sha256(value):
            try:
                encoded = json.dumps(
                    value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                ).encode("utf-8")
                return hashlib.sha256(encoded).hexdigest()
            except BaseException:
                return None

        def diagnostic_source(function):
            code = getattr(function, "__code__", None)
            return {
                "module": getattr(function, "__module__", None),
                "qualname": getattr(function, "__qualname__", None),
                "line": getattr(code, "co_firstlineno", None),
            }

        def diagnostic_binding_summary(binding):
            if type(binding) is not dict:
                return {"type": type(binding).__name__}
            summary = {"schema": binding.get("schema")}
            for name in ("schedule_id", "policy_id", "calendar_id"):
                value = binding.get(name)
                if type(value) is str and len(value) <= 128:
                    summary[name] = value
            for name in ("schedule_version", "ledger_version"):
                value = binding.get(name)
                if type(value) is int:
                    summary[name] = value
            for name in ("observation_trading_day", "reference_trading_day"):
                value = binding.get(name)
                if type(value) is str and len(value) == 10:
                    summary[name] = value
            if type(binding.get("closing")) is bool:
                summary["closing"] = binding["closing"]
            for name in (
                "account_id", "root_configuration_digest", "scope_id", "scope_record",
                "scope_digest", "schedule_digest", "policy_manifest_digest", "calendar_digest",
                "read_symbols", "held_instrument_ids", "ledger_state_digest",
                "scheduler_head",
            ):
                if name in binding:
                    summary[name + "_sha256"] = diagnostic_json_sha256(binding[name])
            head = binding.get("scheduler_head")
            if (type(head) is list and len(head) == 2 and type(head[0]) is int):
                summary["scheduler_head_sequence"] = head[0]
            return summary

        def trace_scope_binding(context, *, account_id):
            binding = original_scope_binding(context, account_id=account_id)
            try:
                reading = getattr(context, "reading", None)
                lower = getattr(reading, "lower", None)
                upper = getattr(reading, "upper", None)
                clock = diagnostic_clock
                generation = getattr(clock, "calibration_generation", None)
                origin = getattr(reading, "origin", None)
                row = {
                    "producer": diagnostic_source(
                        paper_application_module.PaperApplication._resolve_daily_scope_account_context,
                    ),
                    "lower": lower.isoformat() if isinstance(lower, datetime) else None,
                    "upper": upper.isoformat() if isinstance(upper, datetime) else None,
                    "clock_origin": origin if type(origin) is str and len(origin) <= 128 else None,
                    "clock_generation": generation if type(generation) is int else None,
                    "binding": diagnostic_binding_summary(binding),
                }
                with diagnostic_lock:
                    if len(diagnostic_scope_contexts) < 16:
                        diagnostic_scope_contexts.append(row)
            except BaseException:
                pass
            return binding

        monkeypatch.setattr(
            coordinator_module, "manual_daily_scope_binding", trace_scope_binding,
        )

        def trace_scope_status(saved, current, **kwargs):
            result = original_scope_status(saved, current, **kwargs)
            if result is not None:
                try:
                    changed_fields = []
                    if type(saved) is dict and type(current) is dict:
                        changed_fields = sorted(
                            key for key in set(saved) | set(current)
                            if saved.get(key) != current.get(key)
                        )
                    row = {
                        "comparator": diagnostic_source(original_scope_status),
                        "classification": result[0] if type(result) is tuple else "UNKNOWN",
                        "code": diagnostic_code(result[1])
                        if type(result) is tuple and len(result) > 1 else "UNKNOWN",
                        "changed_fields": changed_fields[:32],
                        "saved": diagnostic_binding_summary(saved),
                        "current": diagnostic_binding_summary(current),
                    }
                    with diagnostic_lock:
                        if len(diagnostic_scope_mismatches) < 8:
                            diagnostic_scope_mismatches.append(row)
                except BaseException:
                    pass
            return result

        monkeypatch.setattr(
            coordinator_module, "manual_daily_scope_binding_status", trace_scope_status,
        )
        phase("bootstrap_reopen_start")
        bootstrap = create_bootstrap_application(
            profile, case.lease, calendar_producer_factory=reuse_calendar_owner,
        )
        phase("bootstrap_constructed")
        record_diagnostic("bootstrap_constructed")
        configuration = bootstrap.account_configuration()["configuration"]
        from pathlib import Path

        owner_identity = {
            "type": type(calendar_owner) is TradingCalendarProducer,
            "lease": calendar_owner._profile_lease is bootstrap._profile_lease,
            "profile": Path(calendar_owner.profile).resolve(strict=True)
                == bootstrap.profile_dir.resolve(strict=True),
            "market": calendar_owner.market == "CN",
            "calendar": calendar_owner.calendar_id == configuration["calendar_id"],
            "source": calendar_owner.source == SOURCE_AKSHARE_SINA,
        }
        assert all(owner_identity.values()), owner_identity
        phase("paper_application_open_start")
        bootstrap.open_paper_application(command_key="manual-host-clock-open")
        phase("paper_application_open_done")
        record_diagnostic("paper_application_opened")
        bootstrap.bind_execution_policy(command_key="manual-host-clock-bind")
        phase("bootstrap_reopened_and_policy_bound")
        record_diagnostic("execution_policy_bound")
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        clock = resources.ledger_clock
        diagnostic_app = app
        diagnostic_clock = clock
        record_diagnostic("clock_and_pump_bound")
        assert type(clock) is _ORIGINAL_CLOCK
        assert clock is app._runtime._ledger.clock
        assert app._auto_tick is True
        assert app._scheduler_thread is not None and app._scheduler_thread.is_alive()
        starting_generation = clock.calibration_generation
        started_monotonic = monotonic()

        case.bootstrap = bootstrap
        case.app = app
        case.resources = resources
        case.market = resources.snapshot_resolver.__self__
        case.clock = clock

        # The fixture's rights inputs belonged to the Bootstrap that was just
        # closed. Recompute them from the current original owner graph before
        # the manual acquisition helper issues its scoped SOURCE rights.
        _rebind_personal_source_rights_inputs(case)

        phase("resume_start")
        bootstrap.control_paper_application(
            command_key="manual-host-clock-resume", action="RESUME",
        )
        phase("resume_done")
        record_diagnostic("paper_resumed")
        owner = resources._issued_runtime_qualification_owner()
        assert app._assert_manual_order_admission() is owner
        record_diagnostic("manual_admission_passed")
        phase("listing_observation_start")
        prepared = resources._prepare_personal_listing_observation(
            application=app, profile_lease=case.lease,
            assert_current=app._assert_manual_order_admission,
            assert_wait_current=app._assert_manual_order_admission,
        )
        assert prepared["status"] == "OBSERVED"
        phase("listing_observation_done")
        record_diagnostic("listing_observation_prepared")
        _install_controlled_manual_daily_source(case, monkeypatch)
        record_diagnostic("offline_daily_transport_installed")
        # Config/7's original source worker prepares its bounded CNInfo
        # observation before daily snapshot acquisition; keep both transports
        # inside the existing offline owner fixture.
        manual_news_transport = _install_controlled_manual_news_transport(case, monkeypatch)
        record_diagnostic("offline_personal_news_transport_installed")
        assert app._scheduler_thread.is_alive()
        # Manual preview consumes its own original daily acquisition receipt.
        # The autonomous NEWS/analysis refresh remains a separate background
        # path and is deliberately not treated as a prerequisite or as complete.
        phase("manual_snapshot_start")
        record_diagnostic("manual_daily_snapshot_acquisition")
        snapshot = _manual_snapshot(case, monkeypatch)
        phase("manual_snapshot_acquired")
        assert snapshot is not None
        app._runtime._verify_issued_snapshot(snapshot)
        from aq_next.data.paper_daily_acquisition_receipt import (
            _root_listing_supplier_binding_json,
            validate_daily_listing_snapshot_acquisition,
        )

        source_receipt = validate_daily_listing_snapshot_acquisition(
            case.market, snapshot, instrument_ids=("CN.SH.600000",),
        )
        manual_cutoff = snapshot.knowledge_cutoff
        assert (manual_cutoff.tzinfo is not None and manual_cutoff.utcoffset() is not None
                and manual_cutoff <= clock().lower)
        assert source_receipt.content_hash == snapshot.content_hash
        assert source_receipt.scope == ("CN.SH.600000",)
        assert "CN.SH.600000" in source_receipt.scope
        assert source_receipt.listing_scope == ("CN.SH.600000",)
        assert source_receipt.listing_binding_json == _root_listing_supplier_binding_json(
            case.market, app._runtime,
        )
        assert sum(capture.instrument_id == "CN.SH.600000"
                   for capture in source_receipt.listing_captures) == 1
        assert all(datetime.fromisoformat(capture.observed_at_end) <= manual_cutoff
                   for capture in source_receipt.listing_captures)
        phase("manual_snapshot_receipt_verified")
        record_diagnostic("manual_daily_snapshot_receipt_verified")

        workbench = bootstrap_workbench_for(bootstrap)
        record_diagnostic("workbench_ready")
        request = _paper_preview_request(
            app, "manual-host-clock-submit", "SUBMIT",
            instrument_id="CN.SH.600000", side="BUY", quantity=100,
            limit_price="10.00",
        )
        before = app._runtime.read_ledger()
        preview_started = monotonic()
        phase("preview_start")
        record_diagnostic("preview_enter")
        import os

        preview_stack_timer = _start_manual_preview_safe_stack_timer(
            enabled=os.environ.get("AQ_MANUAL_PREVIEW_STACK_TRACE") == "1",
            app=app, lease=case.lease,
        )
        try:
            try:
                with _trace_manual_source_rights_if_requested(monkeypatch):
                    preview = dict(workbench.execute("manual_order_preview", request))
            except BaseException as exc:
                phase("preview_error")
                diagnostic_last_stage = "manual_order_preview"
                diagnostic_failure_stage = "manual_order_preview"
                diagnostic_failure_code = diagnostic_code(getattr(exc, "code", type(exc).__name__))
                diagnostic_exception_chain = diagnostic_exception_summary(exc)
                record_diagnostic("preview_raised")
                raise
        finally:
            if preview_stack_timer is not None:
                preview_stack_timer.cancel()
                preview_stack_timer.join(timeout=1.0)
        preview_elapsed = monotonic() - preview_started
        phase("preview_done")
        record_diagnostic("preview_returned")
        assert preview["status"] == "PREVIEW_READY" and preview["confirmable"] is True, {
            **preview, "preview_elapsed_seconds": preview_elapsed,
        }
        assert app._runtime.read_ledger() == before
        confirmation = _confirm_request(preview, request["command_key"])
        confirm_started = monotonic()
        phase("confirm_start")
        record_diagnostic("confirm_enter")

        confirmation_causes = []
        listing_codes = []

        def add_confirmation_cause(boundary, code, status=None):
            safe_code = diagnostic_code(code)
            safe_status = diagnostic_code(status)
            item = {"boundary": boundary, "code": safe_code}
            if safe_status is not None:
                item["status"] = safe_status
            if len(confirmation_causes) < 8 and item not in confirmation_causes:
                confirmation_causes.append(item)

        def add_confirmation_exception(boundary, exc):
            chain = []
            seen = set()
            current = exc
            while current is not None and id(current) not in seen and len(chain) < 4:
                seen.add(id(current))
                exception_type = type(current).__name__
                if (type(exception_type) is not str or not exception_type
                        or len(exception_type) > 64
                        or not exception_type[0].isalpha()
                        or not all(char.isalnum() or char == "_" for char in exception_type)):
                    exception_type = "OTHER"
                code = getattr(current, "code", None)
                if code is None:
                    code = getattr(current, "error_code", None)
                chain.append({"type": exception_type, "code": diagnostic_code(code)})
                current = current.__cause__ if current.__cause__ is not None else current.__context__
            item = {"boundary": boundary, "exception_chain": chain}
            if len(confirmation_causes) < 8 and item not in confirmation_causes:
                confirmation_causes.append(item)

        # The application rebuilds the daily context during confirmation and
        # suppresses several owner exceptions into an unavailable binding.
        # Observe only safe exception classes/codes before that existing catch.
        for method_name in (
            "_manual_order_active_binding_locked",
            "_manual_order_daily_context",
            "_manual_order_preset_context",
            "_manual_order_daily_exit_selection",
        ):
            original = getattr(app, method_name)

            def observe_application_method(*args, _original=original, _name=method_name, **kwargs):
                try:
                    return _original(*args, **kwargs)
                except Exception as exc:
                    add_confirmation_exception(_name, exc)
                    raise

            monkeypatch.setattr(app, method_name, observe_application_method)

        original_daily_scope_source_scope = app._runtime._manual_daily_scope_source_scope

        def observe_daily_scope_source_scope(*args, **kwargs):
            try:
                return original_daily_scope_source_scope(*args, **kwargs)
            except Exception as exc:
                add_confirmation_exception("daily_scope_source_scope", exc)
                raise

        monkeypatch.setattr(
            app._runtime, "_manual_daily_scope_source_scope", observe_daily_scope_source_scope,
        )

        coordinator = getattr(
            app._runtime._coordinator, "_coordinator", app._runtime._coordinator,
        )
        original_preview_current = coordinator._manual_preview_current

        def observe_preview_current(*args, **kwargs):
            try:
                result = original_preview_current(*args, **kwargs)
            except Exception as exc:
                add_confirmation_exception("manual_preview_current", exc)
                raise
            if type(result) is tuple and len(result) == 2:
                add_confirmation_cause(
                    "manual_preview_current", result[1], status=result[0],
                )
            return result

        monkeypatch.setattr(coordinator, "_manual_preview_current", observe_preview_current)
        original_preview_error = coordinator._manual_preview_error

        def observe_preview_error(operation, code, **kwargs):
            result = original_preview_error(operation, code, **kwargs)
            add_confirmation_cause(
                "manual_preview_error", code,
                status=result.get("status") if type(result) is dict else None,
            )
            return result

        monkeypatch.setattr(coordinator, "_manual_preview_error", observe_preview_error)

        from aq_next.data import paper_daily_listing_source

        original_listing_verify = paper_daily_listing_source._verify_listing_request

        def observe_listing_verify(*args, **kwargs):
            try:
                return original_listing_verify(*args, **kwargs)
            except Exception as exc:
                code = diagnostic_code(getattr(exc, "code", None))
                if code not in {None, "OTHER"} and code not in listing_codes and len(listing_codes) < 8:
                    listing_codes.append(code)
                add_confirmation_exception("listing_request", exc)
                raise

        monkeypatch.setattr(
            paper_daily_listing_source, "_verify_listing_request", observe_listing_verify,
        )
        import sys

        admission_method = app._assert_manual_order_admission
        admission_code = getattr(getattr(admission_method, "__func__", None), "__code__", None)
        previous_trace = sys.gettrace()
        admission_trace_status = "UNAVAILABLE"
        trace_installed = False
        if admission_code is not None and previous_trace is None:
            def trace_admission(frame, event, arg):
                if frame.f_code is admission_code:
                    if event == "exception" and type(arg) is tuple and len(arg) == 3:
                        add_confirmation_exception("manual_order_admission", arg[1])
                    return trace_admission
                return None

            sys.settrace(trace_admission)
            trace_installed = True
            admission_trace_status = "ACTIVE"
        elif previous_trace is not None:
            admission_trace_status = "EXISTING_TRACE_PRESERVED"
        try:
            accepted = dict(workbench.execute("manual_order_preview_confirm", confirmation))
        finally:
            if trace_installed:
                sys.settrace(previous_trace)
        confirm_elapsed = monotonic() - confirm_started
        phase("confirm_done")
        record_diagnostic("confirm_returned")
        allowed_statuses = {
            "ACCEPTED", "CANCELLED", "REPLACED", "REJECTED", "STALE",
            "EXPIRED", "INVALIDATED", "NOT_READY", "UNKNOWN",
        }

        def bounded_codes(value):
            if type(value) is str:
                value = [value]
            if type(value) not in {list, tuple}:
                return []
            result = []
            for item in value[:8]:
                code = diagnostic_code(item)
                if code not in {None, "OTHER"} and code not in result:
                    result.append(code)
            return result

        for code in bounded_codes(accepted.get("listing_codes")):
            if code not in listing_codes and len(listing_codes) < 8:
                listing_codes.append(code)
        reason_codes = bounded_codes(accepted.get("reason_codes"))
        for key in ("reason", "reason_code"):
            code = diagnostic_code(accepted.get(key))
            if code not in {None, "OTHER"} and code not in reason_codes and len(reason_codes) < 8:
                reason_codes.append(code)
        confirmation_diagnostic = {
            "status": accepted.get("status") if accepted.get("status") in allowed_statuses else "UNKNOWN",
            "error_code": diagnostic_code(accepted.get("error_code")),
            "reason_codes": reason_codes,
            "listing_codes": listing_codes[:8],
            "cause": confirmation_causes[:8],
            "admission_trace": admission_trace_status,
        }
        print(
            "MANUAL_CONFIRM_DIAGNOSTIC " + json.dumps(
                confirmation_diagnostic, sort_keys=True, separators=(",", ":"),
            ),
            flush=True,
        )
        assert accepted["status"] == "ACCEPTED", (
            "manual confirmation did not reach ACCEPTED; see MANUAL_CONFIRM_DIAGNOSTIC"
        )
        print(
            "MANUAL_HOST_CLOCK_TIMING "
            f"preview_seconds={preview_elapsed:.3f} confirm_seconds={confirm_elapsed:.3f}",
            flush=True,
        )
        order_id = accepted["operation_receipt"]["order_id"]
        after = app._runtime.read_ledger()
        assert order_id in after["orders"]
        assert len(after["orders"]) == len(before["orders"]) + 1
        assert after["lots"] == before["lots"]
        record_diagnostic("ledger_confirmed_once")
        replayed = dict(workbench.execute("manual_order_preview_confirm", confirmation))
        assert replayed == accepted
        assert app._runtime.read_ledger() == after
        assert len(app._runtime.read_ledger()["orders"]) == len(before["orders"]) + 1
        phase("confirmation_replay_done")
        record_diagnostic("ledger_confirmation_replay_idempotent")

        phase("clock_pump_positive_start")
        if clock.calibration_generation == starting_generation:
            age = clock._monotonic() - clock._sampled_at_monotonic
            remaining = max(0.0, clock._MAX_SAMPLE_AGE_SECONDS - age + 1.0)
            deadline = monotonic() + remaining + 8.0
            while clock.calibration_generation == starting_generation and monotonic() < deadline:
                wake.wait(0.1)
                wake.clear()
        assert clock.calibration_generation > starting_generation, {
            "elapsed_monotonic": monotonic() - started_monotonic,
            "clock_status": clock.status(),
            "probe_threads": probe_threads,
        }
        record_diagnostic("pump_refresh_observed")
        assert any(
            attempts == 1 and thread_name == "aq-next-paper-scheduler"
            for attempts, thread_name in probe_threads
        ), probe_threads
        assert clock.status()["trusted"] is True
        assert app._scheduler_thread.is_alive()
        phase("clock_pump_positive_done")

        phase("clock_negative_stop_workers_start")
        for stop, signal in (
            (app._scheduler_stop, app._scheduler_wake),
            (app._source_stop, app._source_wake),
            (app._research_stop, app._research_wake),
        ):
            stop.set()
            signal.set()
        for worker in (app._scheduler_thread, app._source_thread, app._research_thread):
            if worker is not None:
                worker.join(timeout=5)
                assert not worker.is_alive(), worker.name
        phase("clock_negative_wait_start")
        record_diagnostic("pump_stopped_for_negative")

        age = clock._monotonic() - clock._sampled_at_monotonic
        remaining = max(0.0, clock._MAX_SAMPLE_AGE_SECONDS - age + 1.0)

        def unavailable_probe(_self, *, attempts):
            raise PaperRuntimeResourceError(
                "PAPER_TRUSTED_CLOCK_NOT_READY", "controlled NTP sample unavailable",
            )

        monkeypatch.setattr(_ORIGINAL_CLOCK, "_probe_offset", unavailable_probe)
        deadline = monotonic() + remaining + 8.0
        while (clock.status().get("code") != "PAPER_TRUSTED_CLOCK_STALE"
               and monotonic() < deadline):
            wake.wait(0.1)
            wake.clear()
        assert clock.status().get("code") == "PAPER_TRUSTED_CLOCK_STALE"
        phase("clock_negative_stale_observed")
        record_diagnostic("stale_clock_negative_observed")
        stale_request = _paper_preview_request(
            app, "manual-host-clock-stale", "SUBMIT",
            instrument_id="CN.SH.600000", side="BUY", quantity=100,
            limit_price="10.00",
        )
        before_stale = app._runtime.read_ledger()
        with pytest.raises(Exception) as stale:
            workbench.execute("manual_order_preview", stale_request)
        assert getattr(stale.value, "code", None) == "PAPER_TRUSTED_CLOCK_STALE"
        record_diagnostic("stale_manual_request_rejected")
        assert app._runtime.read_ledger() == before_stale

        monkeypatch.setattr(_ORIGINAL_CLOCK, "_probe_offset", controlled_probe)
        wake.wait(clock._REFRESH_RETRY_SECONDS + 0.2)
        assert clock().origin == clock.provider_id
        phase("clock_recovered")
        record_diagnostic("clock_recovered_after_controlled_sample")
        owner.revoke()
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
            app._assert_manual_order_admission()
        assert app._runtime.read_ledger() == before_stale
        phase("owner_revocation_checked")
        record_diagnostic("revoked_owner_negative_observed")
    except BaseException as exc:
        if diagnostic_failure_code is None:
            diagnostic_failure_code = diagnostic_code(getattr(exc, "code", type(exc).__name__))
        if not diagnostic_exception_chain:
            diagnostic_exception_chain = diagnostic_exception_summary(exc)
        if diagnostic_failure_stage is None:
            diagnostic_failure_stage = (
                diagnostic_last_stage if diagnostic_last_stage is not None
                else "before_first_diagnostic_stage"
            )
        record_diagnostic("test_raised")
        raise
    finally:
        phase("host_cleanup_start")
        record_diagnostic("finally_before_close")
        try:
            with diagnostic_lock:
                method_summary = {}
                final_monotonic = monotonic()
                for key, value in diagnostic_methods.items():
                    row = dict(value)
                    active_started_at = row.pop("active_started_at", None)
                    row["active_elapsed_s"] = (
                        round(final_monotonic - active_started_at, 3)
                        if active_started_at is not None else None
                    )
                    method_summary[key] = row
                probe_summary = {key: dict(value) for key, value in diagnostic_probe_counts.items()}
                clock_summary = {key: dict(value) for key, value in diagnostic_clock_calls.items()}
            import os

            source_thread_stack = None
            if (diagnostic_app is not None
                    and os.environ.get("AQ_MANUAL_HOST_PHASE_TRACE") == "1"):
                source_thread_stack = _bounded_source_thread_stack(diagnostic_app)
            print(
                "MANUAL_HOST_CLOCK_DIAGNOSTIC " + json.dumps({
                    "schema": "MANUAL-HOST-CLOCK-DIAGNOSTIC/1",
                    "events": diagnostic_events,
                    "pump_methods": method_summary,
                    "probe_calls_by_thread": probe_summary,
                    "clock_calls_by_thread": clock_summary,
                    "scope_contexts": diagnostic_scope_contexts,
                    "scope_mismatches": diagnostic_scope_mismatches,
                    "news_transport_checks": (
                        manual_news_transport.events if manual_news_transport is not None else []
                    ),
                    "failure_code": diagnostic_failure_code,
                    "exception_chain": diagnostic_exception_chain,
                    "last_stage": diagnostic_failure_stage or diagnostic_last_stage,
                    "source_thread_stack": source_thread_stack,
                }, sort_keys=True, separators=(",", ":")),
                flush=True,
            )
        except BaseException:
            pass
        if bootstrap is not None:
            bootstrap.close()
        phase("host_cleanup_done")


def test_personal_manual_original_bootstrap_news_transport_lock_diagnostic(
    _manual_config_real_bootstrap_calendar, personal_manual_case, monkeypatch,
):
    """Capture lock ownership at original NEWS transport callbacks, then stop."""
    case = personal_manual_case
    previous_bootstrap = case.bootstrap
    profile = previous_bootstrap._profile_dir
    calendar_owner = previous_bootstrap._config6_calendar_producer
    assert calendar_owner is not None

    import aq_next.paper_runtime_resources as resources_module
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.data.trading_calendar import SOURCE_AKSHARE_SINA, TradingCalendarProducer
    from test_personal_research_task_permit import _ORIGINAL_CLOCK

    previous_bootstrap.close()
    monkeypatch.setattr(resources_module, "WindowsNtpClock", _ORIGINAL_CLOCK)
    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application",
        _ORIGINAL_OPEN_ASSEMBLED_PAPER_APPLICATION,
    )

    def controlled_probe(_self, *, attempts):
        return 0.0

    monkeypatch.setattr(_ORIGINAL_CLOCK, "_probe_offset", controlled_probe)

    def reuse_calendar_owner(_profile, *, profile_lease, minimum_listing_calendar_months=None):
        assert profile_lease is case.lease
        assert minimum_listing_calendar_months == (
            calendar_owner._config6_directory_provider._minimum_listing_calendar_months
        )
        return calendar_owner

    bootstrap = create_bootstrap_application(
        profile, case.lease, calendar_producer_factory=reuse_calendar_owner,
    )
    transport_holder = {"value": None}
    app_holder = {"value": None}
    original_start_scheduler = paper_application_module.PaperApplication.start_scheduler

    def start_scheduler_with_offline_news(app):
        resources = bootstrap._paper_resources
        assert resources is not None
        case.bootstrap = bootstrap
        case.app = app
        case.resources = resources
        case.clock = resources.ledger_clock
        case.market = resources.snapshot_resolver.__self__
        app_holder["value"] = app
        transport_holder["value"] = _install_controlled_manual_news_transport(
            case, monkeypatch,
        )
        return original_start_scheduler(app)

    monkeypatch.setattr(
        paper_application_module.PaperApplication, "start_scheduler",
        start_scheduler_with_offline_news,
    )
    try:
        configuration = bootstrap.account_configuration()["configuration"]
        assert (type(calendar_owner) is TradingCalendarProducer
                and calendar_owner._profile_lease is bootstrap._profile_lease
                and calendar_owner.market == "CN"
                and calendar_owner.calendar_id == configuration["calendar_id"]
                and calendar_owner.source == SOURCE_AKSHARE_SINA)
        bootstrap.open_paper_application(command_key="manual-news-lock-diagnostic-open")
        bootstrap.bind_execution_policy(command_key="manual-news-lock-diagnostic-bind")
        app = bootstrap.paper_application
        assert app._auto_tick is True
        bootstrap.control_paper_application(
            command_key="manual-news-lock-diagnostic-resume", action="RESUME",
        )
        transport = transport_holder["value"]
        assert transport is not None
        observed = transport.observation_complete.wait(timeout=150.0)
        if not observed:
            transport.source_thread_stack = _bounded_source_thread_stack(app)
        else:
            transport.assertion_check_complete.wait(timeout=2.0)
        assert observed, {
            "observation_timeout_seconds": 150,
            "transport_checks": transport.events,
            "source_thread_stack": transport.source_thread_stack,
            "source_status": app._source_refresh_status.get("status"),
            "source_reason_code": app._source_refresh_status.get("reason_code"),
        }
        failures = [row for row in transport.events if row.get("failed_assertion")]
        assert not failures, json.dumps(failures, sort_keys=True)
        assert transport.events[0]["stage"] in {
            "CNINFO_HTTP", "CNINFO_DOCUMENT_WORKER_FETCH", "CNINFO_DOCUMENT_WORKER_PARSE",
        }, transport.events
    finally:
        app = app_holder["value"]
        transport = transport_holder["value"]
        if app is not None:
            app._source_stop.set()
            app._source_wake.set()
        try:
            bootstrap.close()
        finally:
            print(
                "MANUAL_NEWS_TRANSPORT_LOCK_DIAGNOSTIC " + json.dumps({
                    "schema": "MANUAL-NEWS-TRANSPORT-LOCK-DIAGNOSTIC/1",
                    "checks": transport.events if transport is not None else [],
                    "source_thread_stack": (
                        transport.source_thread_stack if transport is not None else None
                    ),
                }, sort_keys=True, separators=(",", ":")),
                flush=True,
            )
