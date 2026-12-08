"""Original Resources NEWS preparation/checkpoint seams; no real I/O or model."""
import base64
from copy import deepcopy
from datetime import datetime, timedelta
import socket
from threading import get_ident
from time import monotonic
from types import SimpleNamespace

import pytest

import aq_next.data.cninfo_disclosure_adapter as cninfo
import aq_next.data.cninfo_public_documents as documents
import aq_next.paper_runtime_resources as resources_module
from aq_next.data.equity_disclosures import REQUIRED_LOCAL_USES
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
from test_cninfo_disclosure_adapter import _notice_query_row
from test_cninfo_public_documents import _pdf
from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page
from test_personal_research_source import personal_source
from test_personal_research_task_permit import personal_task_case, personal_task_clock


PERSONAL_NEWS = pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "local_model": True, "model_grant": True,
    "symbols": ["600000.SH", "000001.SZ"], "official_listing": True,
}], indirect=True)
SELECTED = ("CN.SH.600000", "CN.SZ.000001")


@pytest.fixture(autouse=True)
def controlled_transports_only(monkeypatch):
    import test_free_four_board_directory as directory_fixture

    # Existing synthetic listing/BSE fixtures must precede this test's original
    # clock sample. This changes fixture observations, never a production time.
    monkeypatch.setattr(directory_fixture, "NOW", datetime.fromisoformat("2026-11-03T08:00:00+08:00"))
    attempts = []

    def forbidden(*_args, **_kwargs):
        attempts.append(True)
        raise AssertionError("External transport is forbidden in Resources NEWS tests")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket.socket, "sendto", forbidden)
    yield
    assert attempts == [], "An unconfigured transport attempted to leave the controlled fixture"


def _transport(case, monkeypatch, *, count=1, after_metadata=None, before_pdf=None, controlled_budget=False):
    # The four-document limit is independent of machine-dependent local guard
    # cost. Its fixture advances acquisition time only at controlled I/O seams;
    # it does not establish a real wall-clock completion guarantee. The separate
    # expiry test advances past the actual deadline and must stop before PDF I/O.
    budget_time = [monotonic()]
    acquisition_time = SimpleNamespace(monotonic=lambda: budget_time[0])
    if controlled_budget:
        for module in (resources_module, cninfo, documents):
            monkeypatch.setattr(module, "time", acquisition_time)
    current_time = acquisition_time.monotonic if controlled_budget else monotonic

    class ObservedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = cls.fromisoformat(case.resources.ledger_clock().lower.isoformat())
            return value if tz is None else value.astimezone(tz)

    monkeypatch.setattr(cninfo, "datetime", ObservedTime)
    monkeypatch.setattr(documents, "datetime", ObservedTime)
    rows = [_notice_query_row("notice-" + str(index), secCode="600000", orgId="gssh0600000")
            for index in range(count)]
    source = _FakeCNInfoPublicSource({1: _public_page(count, rows, total_pages=0)})
    source.landing = source.landing.replace(b"600519", b"600000").replace(b"gssh0600519", b"gssh0600000")
    calls, pdf = [], _pdf()

    def outside_locks():
        assert not case.lease._active_operations.get(get_ident(), 0)
        assert not case.app._lock._is_owned()

    def fetch(request, timeout):
        outside_locks()
        result = source(request, timeout)
        if controlled_budget:
            budget_time[0] += 0.25
        if after_metadata is not None and len(source.requests) == 2:
            after_metadata()
        return result

    def worker(value, *, deadline, current):
        outside_locks()
        current()
        if controlled_budget:
            assert 0 < deadline - current_time() <= 30
            budget_time[0] += 0.25
        calls.append(value["operation"])
        if value["operation"] == "fetch":
            if before_pdf is not None:
                before_pdf()
                current()
            assert 0 < deadline - current_time() <= 30
            return {"status": "RESPONSE_RECEIVED", "http_status": 200, "content_type": "application/pdf",
                    "body": base64.b64encode(pdf).decode("ascii")}
        return documents._parse_pdf(base64.b64decode(value["raw"], validate=True))

    monkeypatch.setattr(cninfo.CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fetch))
    monkeypatch.setattr(documents, "_run_worker", worker)
    return SimpleNamespace(source=source, calls=calls, monotonic=current_time)


def _arguments(case, request_id="controlled-news-refresh"):
    return dict(application=case.app, profile_lease=case.lease, instrument_ids=SELECTED,
                request_id=request_id, clock=case.resources.ledger_clock.commit_reading(),
                assert_current=case.resources.personal_research_policy_assert_current,
                assert_wait_current=case.lease.assert_owner)


def _prepare(case, **changes):
    prior = case.app._source_refresh_running
    case.app._source_refresh_running = True
    try:
        return case.resources.prepare_personal_research_sources(
            **{**_arguments(case), "execution_policy": case.app.spec.policy, **changes},
        )
    finally:
        case.app._source_refresh_running = prior


@pytest.mark.parametrize("count,expected", [(0, "SUFFICIENT"), (1, "SUFFICIENT"), (5, "INSUFFICIENT")])
@PERSONAL_NEWS
def test_original_resources_prepares_only_first_selected_with_one_document_budget(personal_task_case, monkeypatch, count, expected):
    case = personal_task_case
    wire = _transport(case, monkeypatch, count=count, controlled_budget=count == 5)
    before = case.app._runtime._ledger.snapshot()
    flags = (case.resources.model_ready, case.resources.data_ready, case.resources.paper_fill_ready)
    started = wire.monotonic()
    result = _prepare(case)
    assert wire.monotonic() - started < 60
    report = result["news_preparation"]
    assert set(report) == {"request_id", "requested_instrument_ids", "prepared", "unprepared_instrument_ids", "reason_code"}
    assert report["requested_instrument_ids"] == list(SELECTED)
    assert report["unprepared_instrument_ids"] == [SELECTED[1]]
    assert len(report["prepared"]) == 1
    entry = report["prepared"][0]
    assert entry["instrument_id"] == SELECTED[0]
    assert entry["schema_id"] == "AQN-CNINFO-PERSONAL-PREPARATION/1"
    assert len(entry["document_receipt_refs"]) == bool(count)
    start, end = map(datetime.fromisoformat, entry["requested_window"])
    assert end - start == timedelta(days=30)
    assert len(wire.source.requests) == 2
    assert wire.calls == [operation for _ in range(min(count, 4)) for operation in ("fetch", "parse")]
    registry = case.resources.equity_disclosure_registry
    resolution = registry.resolve_coverage_result(
        SELECTED[0], case.resources.ledger_clock().lower.isoformat(),
        source_clock=case.resources.ledger_clock, required_uses=REQUIRED_LOCAL_USES,
    )
    value = resolution.as_dict()["personal_observation"]
    assert value["request_observation"]["task_sufficiency"] == expected
    assert value["coverage_status"] == value["rights_status"] == "UNKNOWN"
    assert resolution.coverage is None and resolution.status == "COVERAGE_GAP"
    if count == 5:
        assert value["request_observation"]["missing_document_ids"] == ["notice-4"]
    assert case.app._runtime._ledger.snapshot() == before
    assert flags == (case.resources.model_ready, case.resources.data_ready, case.resources.paper_fill_ready)


@PERSONAL_NEWS
def test_shared_deadline_preserves_metadata_ref_without_starting_pdf(personal_task_case, monkeypatch):
    case = personal_task_case
    elapsed = [0.0]
    monkeypatch.setattr(resources_module, "time", SimpleNamespace(monotonic=lambda: monotonic() + elapsed[0]))
    wire = _transport(case, monkeypatch, after_metadata=lambda: elapsed.__setitem__(0, 61.0))
    report = _prepare(case)["news_preparation"]
    assert report["reason_code"] == "PERSONAL_NEWS_PREPARATION_DEADLINE_EXCEEDED"
    assert len(report["prepared"]) == 1 and report["prepared"][0]["document_receipt_refs"] == []
    assert len(wire.source.requests) == 2 and wire.calls == []
    assert report["unprepared_instrument_ids"] == [SELECTED[1]]


@PERSONAL_NEWS
def test_original_pause_guard_stops_pdf_and_keeps_bound_metadata_error_report(personal_task_case, monkeypatch):
    case = personal_task_case
    intervention = case.app._intervention_gate.intervention("controlled-news-pause", "PAUSE", {})
    entered = []

    def pause():
        intervention.__enter__()
        entered.append(True)

    wire = _transport(case, monkeypatch, before_pdf=pause)
    before = case.app._runtime._ledger.snapshot()
    try:
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED") as rejected:
            _prepare(case)
        report = rejected.value.report["news_preparation"]
        assert len(report["prepared"]) == 1 and report["prepared"][0]["document_receipt_refs"] == []
        assert wire.calls == ["fetch"]
        assert case.app._runtime._ledger.snapshot() == before
    finally:
        if entered:
            intervention.__exit__(None, None, None)


@PERSONAL_NEWS
def test_original_cold_resources_rebind_refs_and_reject_changed_identity_and_revocation(personal_task_case, monkeypatch):
    case = personal_task_case
    wire = _transport(case, monkeypatch)
    report = _prepare(case)["news_preparation"]
    old_owner = case.resources.equity_disclosure_registry._personal_observation_owner
    before = case.app._runtime._ledger.snapshot()
    directory_factory = case.bootstrap._catalog_provider_factory
    case.bootstrap.close()
    reopened = create_bootstrap_application(case.lease.profile_root, case.lease,
                                            catalog_provider_factory=directory_factory)
    try:
        reopened.open_paper_application(command_key="controlled-news-cold-open")
        reopened.bind_execution_policy(command_key="controlled-news-cold-bind")
        case.app, case.resources = reopened.paper_application, reopened._paper_resources
        owner = case.resources.equity_disclosure_registry._personal_observation_owner
        assert owner is not old_owner and owner._prepared_observation is None
        original_calls = (len(wire.source.requests), len(wire.calls))
        cold = deepcopy(report)
        cold["prepared"][0]["source_generation"] += 17
        restored = _prepare(case, news_preparation=cold)["news_preparation"]
        assert restored["prepared"][0]["source_generation"] == owner.source_generation
        assert restored["prepared"][0]["notice_receipt_ref"] == report["prepared"][0]["notice_receipt_ref"]
        assert restored["prepared"][0]["document_receipt_refs"] == report["prepared"][0]["document_receipt_refs"]
        assert (len(wire.source.requests), len(wire.calls)) == original_calls
        for field in ("account_id", "configuration_digest", "source_revision"):
            changed = deepcopy(report)
            changed["prepared"][0][field] = "foreign"
            with pytest.raises(PaperRuntimeResourceError, match="PERSONAL_NEWS_PREPARATION_INVALID"):
                case.resources.restore_personal_news_preparation(**_arguments(case), news_preparation=changed)
        assert case.app._runtime._ledger.snapshot() == before
        case.settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"})
        with pytest.raises(PaperMarketDataError, match="^PERSONAL_RESEARCH_POLICY_REVOKED$"):
            case.resources.restore_personal_news_preparation(**_arguments(case), news_preparation=report)
        assert (len(wire.source.requests), len(wire.calls)) == original_calls
    finally:
        reopened.close()


def test_personal_source_preparation_budget_covers_the_official_directory_fetch():
    # The listing fetch inside preparation runs on the official directory
    # provider's own 150 s budget (2 * 55 s SZSE attempts plus the Shanghai
    # pages), and the NEWS preparation keeps its separate 60 s inner cap. A
    # smaller outer budget expires before the listing observation can be
    # recorded, so the outer value must cover both and still leave margin.
    from aq_next.data.official_ashare_directory import FETCH_DEADLINE_SECONDS

    budget = resources_module._PERSONAL_SOURCE_PREPARATION_SECONDS
    assert budget > FETCH_DEADLINE_SECONDS
    assert budget > 150.0
    assert budget >= FETCH_DEADLINE_SECONDS + 60.0


@PERSONAL_NEWS
def test_new_notice_requires_new_daily_snapshot_without_relabeling_old_cutoff(personal_task_case, monkeypatch):
    import aq_next.data.paper_daily_acquisition as acquisition
    import aq_next.data.paper_daily_acquisition_receipt as receipts
    import aq_next.data.paper_daily_market_data as daily
    import aq_next.data.paper_daily_source_consumer as consumer

    case = personal_task_case
    _transport(case, monkeypatch)
    _prepare(case)
    floor, _binding = case.resources._personal_news_snapshot_cutoff(
        application=case.app, profile_lease=case.lease, instrument_ids=SELECTED,
    )
    old = SimpleNamespace(snapshot_id="old", content_hash="a" * 64, knowledge_cutoff=floor - timedelta(seconds=10), issues=())
    fresh = SimpleNamespace(snapshot_id="new", content_hash="b" * 64, knowledge_cutoff=case.resources.ledger_clock().lower, issues=())
    original_cutoff = old.knowledge_cutoff
    selected = [fresh]
    calls = []

    def acquire(owner, task, **kwargs):
        assert not case.lease._active_operations.get(get_ident(), 0)
        assert not case.app._lock._is_owned()
        kwargs["assert_current"]()
        calls.append((owner, task.task_key, kwargs["symbols"]))
        return selected[0]

    monkeypatch.setattr(consumer, "_cold_snapshot", lambda *_args, **_kwargs: old)
    monkeypatch.setattr(consumer, "daily_source_reference_day", lambda *_args, **_kwargs: "2026-11-03")
    monkeypatch.setattr(acquisition, "acquire_daily_snapshot_from_runtime", acquire)
    monkeypatch.setattr(receipts, "validate_daily_snapshot_acquisition", lambda *_args, **_kwargs: None)
    projected = []

    def check_fresh_bar(snapshot, *, instrument_id, trading_day, observed_at):
        assert snapshot is fresh, "Old NEWS cutoff cannot be reused"
        assert observed_at.lower >= snapshot.knowledge_cutoff
        projected.append((instrument_id, trading_day))

    monkeypatch.setattr(daily, "build_daily_open_bar", check_fresh_bar)
    args = _arguments(case)
    args.pop("clock")
    saved = case.resources.refresh_daily_snapshot(**args)
    assert saved["status"] == "SAVED" and saved["acquired"] is True and saved["snapshot_id"] == "new"
    assert saved["knowledge_cutoff"] == fresh.knowledge_cutoff.isoformat()
    assert len(calls) == 1 and old.knowledge_cutoff == original_cutoff
    selected[0] = old
    refused = case.resources.refresh_daily_snapshot(**{**args, "request_id": "controlled-news-old-cutoff"})
    assert refused["status"] == "FAILED" and refused["reason_code"] == "PERSONAL_NEWS_SNAPSHOT_CUTOFF_INSUFFICIENT"
    assert len(calls) == 2 and old.knowledge_cutoff == original_cutoff
    assert projected == [(instrument, "2026-11-03") for instrument in SELECTED]


@pytest.mark.parametrize(
    ("cached", "terminal_raw"),
    [(False, True), (True, True), (False, False), (True, False)],
    ids=["fresh", "cache-hit", "fresh-terminal-gap", "cache-gap-then-fresh"],
)
def test_daily_refresh_requires_exact_terminal_raw(
    tmp_path, isolated_profile_lease_factory, monkeypatch, cached, terminal_raw,
):
    """Real cold RAW data from synthetic wire; no OS secrets or provider I/O."""
    import json
    from threading import RLock

    from aq_next.data import paper_daily_acquisition, paper_daily_acquisition_receipt
    from aq_next.data import paper_daily_market_data, paper_daily_source_consumer
    from aq_next.data.snapshots import SnapshotStore, SourceOrigin
    from aq_next.persistence.ledger import ClockReading
    from test_snapshot_source_evidence import CUTOFF, _case

    instrument = SELECTED[0]
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    document, _, _ = _case()
    imported = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=CUTOFF, source_origin=SourceOrigin.OBSERVED_FREE,
    )
    snapshot = store.load_imported_snapshot(imported.content_hash, knowledge_cutoff=CUTOFF)
    bar_day = CUTOFF.date()
    reference_day = bar_day if terminal_raw else bar_day + timedelta(days=1)
    reference = reference_day.isoformat()
    post = CUTOFF + (reference_day - bar_day) + timedelta(seconds=1)
    # A fresh capture at CUTOFF is not yet observable at this start reading.
    pre = CUTOFF - timedelta(seconds=1) if not cached and terminal_raw else post
    initial_reading = ClockReading(pre, pre, "CONTROLLED_SOURCE_REFRESH_CLOCK")
    final_reading = ClockReading(post, post, initial_reading.origin)
    market = SimpleNamespace(_reading=lambda: final_reading)
    spec = SimpleNamespace(account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7")
    runtime = SimpleNamespace(_snapshot_store=store)
    app = SimpleNamespace(_lock=RLock(), _runtime=runtime, _spec=spec)
    resources = SimpleNamespace(
        snapshot_store=store,
        _assert_analysis_snapshot_host=lambda **_kwargs: (runtime, market),
        _personal_news_snapshot_cutoff=lambda **_kwargs: (None, None),
    )

    calls = []
    monkeypatch.setattr(
        paper_daily_source_consumer, "_context",
        lambda owner: (runtime, spec, {}, (reference,), initial_reading),
    )
    monkeypatch.setattr(
        paper_daily_source_consumer, "daily_source_reference_day", lambda owner, *, reading: reference,
    )

    def cold(owner, selected_spec, instruments, cutoff, *, required_trading_day, **_kwargs):
        assert owner is market and selected_spec is spec and instruments == (instrument,)
        assert cutoff == initial_reading.lower and required_trading_day == reference
        # For the rejection seam, force the cache candidate through discovery
        # so the shared final RAW check, not discovery's prefilter, rejects it.
        return snapshot if cached else None

    def acquire(owner, task, *, symbols, daily_range, **_kwargs):
        assert owner is market and task.task_key == "controlled-raw-readiness"
        assert symbols == ("600000.SH",) and daily_range[1] == reference
        calls.append("acquire")
        return snapshot

    def receipt(owner, selected_snapshot, *, instrument_ids):
        assert owner is market and selected_snapshot is snapshot and instrument_ids == (instrument,)
        calls.append("receipt")

    project = paper_daily_market_data.build_daily_open_bar

    def build(selected_snapshot, *, instrument_id, trading_day, observed_at):
        assert selected_snapshot is snapshot and instrument_id == instrument and trading_day == reference
        calls.append(("raw", observed_at))
        return project(selected_snapshot, instrument_id=instrument_id, trading_day=trading_day,
                       observed_at=observed_at)

    monkeypatch.setattr(paper_daily_source_consumer, "_cold_snapshot", cold)
    monkeypatch.setattr(paper_daily_acquisition, "acquire_daily_snapshot_from_runtime", acquire)
    monkeypatch.setattr(paper_daily_acquisition_receipt, "validate_daily_snapshot_acquisition", receipt)
    monkeypatch.setattr(paper_daily_market_data, "build_daily_open_bar", build)

    report = resources_module.PaperRuntimeResources.refresh_daily_snapshot(
        resources, application=app, profile_lease=lease, instrument_ids=(instrument,),
        request_id="controlled-raw-readiness", assert_current=lambda: None,
    )

    assert report["source_kind"] == "DAILY_MARKET_SNAPSHOT"
    assert report["model_input_authorized"] is report["trade_eligible"] is report["hold_eligible"] is False
    assert report["orders_created"] == 0
    assert calls.count("acquire") == (not cached or not terminal_raw)
    assert calls.count("receipt") == 1
    assert [call[1] for call in calls if type(call) is tuple] == (
        [initial_reading] if cached and terminal_raw else
        [initial_reading, final_reading] if cached else [final_reading]
    )
    if terminal_raw:
        assert report["status"] == "SAVED"
        assert report["market_input_day"] == reference and report["acquired"] is not cached
        assert report["snapshot_id"] == snapshot.snapshot_id
        assert report["knowledge_cutoff"] == CUTOFF.isoformat()
    else:
        assert report["status"] == "NOT_READY"
        assert report["reason_code"] == "DAILY_OPEN_RAW_BAR_UNAVAILABLE"
        assert f"DAILY_SNAPSHOT_ARCHIVED_NOT_USABLE:{instrument}:{reference}" in report["limitations"]
        assert "market_input_day" not in report and "snapshot_content_hash" not in report
        archived = store.load_imported_snapshot(snapshot.content_hash, knowledge_cutoff=CUTOFF)
        assert archived.raw_bar(instrument, bar_day).trade_date == bar_day
        with pytest.raises(LookupError):
            archived.raw_bar(instrument, reference_day)


def test_prepared_candidate_hint_keeps_original_screen_and_pending_holding_slots():
    from test_authorized_quote_screen import _scope_resolver, _task_for_slot, SCOPE_AS_OF
    from aq_next.persistence.ledger import ClockReading
    from aq_next.paper_runtime_resources import AllMarketRuntimeScopeStatus

    symbols = ("600001.SH", "600002.SH", "600003.SH", "600004.SH")
    resolver = _scope_resolver(symbols, sent=512, grant=512)
    # This is a post-gate selection fixture, not evidence of an issued right or
    # a personal execution capability. Match the current typed status contract.
    test_gate = AllMarketRuntimeScopeStatus(
        "PERSONAL_RESEARCH", "TEST_ONLY_POST_GATE", "", "", "", "PERSONAL_RESEARCH",
    )
    resolver._cached_source_rights_status = lambda: test_gate
    schedule, task = _task_for_slot(0)
    resolver.bind_schedule(schedule)
    ledger = {"lots": [], "orders": {}}
    resolver.observe_due(ledger, reading=ClockReading(SCOPE_AS_OF, SCOPE_AS_OF, "TEST_CONTROLLED"))
    selected, metadata = resolver(task, ledger, preferred_instrument_ids=("CN.SH.600002",))
    assert selected == ("600002.SH",), metadata
    # This explicit hint was not observed in the original filtered catalog.
    unknown, _ = resolver(task, ledger, preferred_instrument_ids=("CN.SH.699999",))
    ordinary, _ = resolver(task, ledger)
    assert unknown == ordinary and "699999.SH" not in unknown
    holding = {"lots": [{"instrument_id": "CN.SH.600001", "quantity": 100}], "orders": {}}
    protected, _ = resolver(task, holding, preferred_instrument_ids=("CN.SH.600002",))
    assert protected == ("600001.SH",)
    pending = {"lots": [], "orders": {"pending": {
        "state": "ACCEPTED", "terms": {"instrument_id": "CN.SH.600003", "quantity": 100},
    }}}
    protected, _ = resolver(task, pending, preferred_instrument_ids=("CN.SH.600002",))
    assert protected == ("600003.SH",)
