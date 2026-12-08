"""Offline Root handoff regression; no App bootstrap, worker or provider.

Synthetic owner inputs stand in for settled acquisition and the upstream
Scheduler/admission proofs. The original runner selection, receipt readers,
Store, Runtime fingerprint/bytes checks and live same-clock reads still run.
"""
from collections import Counter
from dataclasses import replace
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import sys
from threading import Lock, RLock, get_ident
from types import SimpleNamespace
from weakref import ref

import pytest


_DAYS = ("2026-09-18", "2026-09-21", "2026-09-22", "2026-09-23")
_CAPTURE_DAY = _DAYS[1]
_CUTOFF = datetime.fromisoformat(_CAPTURE_DAY + "T16:20:00+08:00")
_SYMBOLS = ("000001.SZ", "600000.SH")
_IDS = ("CN.SH.600000", "CN.SZ.000001")
_RECEIPT_ERROR = "PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"


class _ColdResolverReached(Exception):
    pass


class _WarmResearchBoundaryReached(Exception):
    pass


@pytest.fixture(scope="module")
def _no_transport():
    # Arm before lazily importing the product. This unit test needs neither
    # a network-enabled SDK nor a real child, including on the cold route.
    blocked = {"akshare", "baostock", "efinance", "httpx", "openai", "requests", "urllib3", "yfinance"}
    trips = []
    armed = True

    def refuse(kind):
        trips.append(kind)
        raise AssertionError(kind)

    def audit(event, _args):
        if armed and (event.startswith("socket.") or event in {
            "subprocess.Popen", "os.exec", "os.fork", "os.forkpty",
            "os.posix_spawn", "os.startfile", "os.startfile/2", "os.system",
        }):
            refuse(event)

    class NoProviderImports:
        def find_spec(self, fullname, _path=None, _target=None):
            if fullname.split(".")[0] in blocked:
                refuse("provider_import:" + fullname.split(".")[0])

    finder = NoProviderImports()
    sys.addaudithook(audit)
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        armed = False
        sys.meta_path.remove(finder)
        assert not trips


def _payload():
    bars = [dict(instrument_id=item, trade_date=day, available_at=day + "T15:40:00+08:00",
                 open="10", high="10", low="10", close="10", volume=100)
            for day in _DAYS[:3] for item in _IDS]
    # The importer excludes the last date: it was not known by the cutoff.
    return {
        "schema": "AQN-MARKET-SNAPSHOT/0.1", "snapshot_id": "fixture-root-snapshot",
        "revision_id": "fixture-root-revision", "snapshot_at": _CUTOFF.isoformat(),
        "timezone": "Asia/Shanghai", "source": {"provider_id": "fixture-root-only"},
        "instruments": [dict(instrument_id=item, symbol=item.split(".")[2] + "." + item.split(".")[1],
                             name="Fixture", exchange=exchange)
                        for item, exchange in zip(_IDS, ("SSE", "SZSE"))],
        "prices": {"raw": bars, "research_adjusted": [dict(row, adjustment_version="fixture-qfq") for row in bars]},
        "financials": [dict(instrument_id=item, period_end="2026-06-30",
                            published_at="2026-08-10T16:00:00+08:00", available_at=_CUTOFF.isoformat(),
                            fields={"revenue": "1"}) for item in _IDS],
    }


@pytest.fixture
def root(tmp_path, monkeypatch, _no_transport):
    from aq_next import daily_scope_source, paper_runtime_resources as clock_module
    from aq_next.data import paper_daily_acquisition as acquisition, paper_daily_acquisition_receipt as receipts
    from aq_next.data import paper_daily_financial_source as financial, paper_daily_listing_source as listing
    from aq_next.data import paper_daily_market_data as raw, paper_daily_source_consumer as sources
    from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
    from aq_next.data.paper_market_data import ObservedPaperMarketData
    from aq_next.data.snapshot_source_evidence import attach_snapshot_source_evidence
    from aq_next.data.snapshots import SnapshotStore, SourceOrigin
    from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
    from aq_next.paper_application import PaperApplication, PaperApplicationSpec, _ScheduledResearchRunner
    from aq_next.paper_scheduler import ScheduleManifest, ScheduledPaperResearch
    from aq_next.persistence.ledger import canonical
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.runtime import ApplicationRuntime, _fingerprint

    isolated = tmp_path / "user-data"
    isolated.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(isolated))
    post = dict(cold=[], warm=[], rights=Counter(), claimed=None)
    with ProfileLease.acquire(tmp_path / "profile") as lease:
        store = SnapshotStore(lease.profile_root / "imports", profile_lease=lease)
        snapshot = store.import_json(json.dumps(attach_snapshot_source_evidence(_payload())),
                                     knowledge_cutoff=_CUTOFF, source_origin=SourceOrigin.OBSERVED_FREE)
        assert max(row.trade_date for row in snapshot.raw_prices) == date.fromisoformat(_CAPTURE_DAY)
        policy = paper_default_daily_policy_from_config(
            policy_id="fixture-policy", known_at="2026-09-17T08:00:00+08:00", instruments=_IDS,
            participation_rate="0.10", daily_bar_source_provider_contract_ids=(AKSHARE_TENCENT_CONTRACT_ID,),
            max_order_quantity=100,
        )
        schedule = ScheduleManifest("fixture-schedule", 1, "fixture-calendar", _DAYS, ("16:30:00",),
                                    "16:30:00", "16:30:25", "16:30:30").validated()
        spec = PaperApplicationSpec(
            mode="PAPER", account_id="fixture-account", initial_cash="0.00", strategy_version="fixture-strategy",
            policy=policy, calendar_id=schedule.calendar_id, calendar_days=_DAYS, schedule=schedule, symbols=_SYMBOLS,
            model_grant_id="unused", model_grant_version=1, model_account_id="unused", model_name="unused",
            model_provider_id="unused", data_binding_id="AKSHARE", clock_binding_id="unused",
            account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7", account_configuration_digest="f" * 64,
        )
        # Use the genuine Windows clock reading/status against a fixed recent
        # in-process sample. No OS bootstrap, probe, renewal or widened lease.
        clock = clock_module.WindowsNtpClock.__new__(clock_module.WindowsNtpClock)
        clock._source = clock_module._resolve_clock_source(clock_module.PAPER_DEFAULT_CLOCK_BINDING_ID)
        clock._lock = RLock()
        clock._monotonic = lambda: 20.0
        clock._sampled_at_monotonic = 20.0
        clock._calibration_generation = 1
        clock._alignment_floor = clock._last_error = None
        clock._retry_after = 0.0
        clock._last_refresh_diagnostic = (None, None, None, None)

        def task_on(day):
            slot = datetime.fromisoformat(day + "T16:30:00+08:00")
            claim = slot + timedelta(seconds=1)
            clock._sampled_at_utc = claim + timedelta(seconds=1)
            task = ScheduledPaperResearch(
                "fixture-task", schedule.schedule_id, schedule.version, "e" * 64, schedule.calendar_id,
                slot.isoformat(), claim.isoformat(), (claim + timedelta(seconds=1)).isoformat(), clock.provider_id,
            )
            post["claimed"] = task
            return task

        task = task_on(_CAPTURE_DAY)
        runtime = ApplicationRuntime.__new__(ApplicationRuntime)
        runtime.profile_lease = lease
        runtime._profile_dir = lease.profile_root
        runtime._snapshot_store = store
        runtime._snapshot_store_path = store.import_dir.resolve()
        runtime._daily_research_spec = spec
        runtime._issued_snapshots = {id(snapshot): (snapshot, _fingerprint(snapshot), snapshot.stored_path.resolve())}
        runtime._ledger = SimpleNamespace(profile_lease=lease, clock=clock, policies={policy.policy_id: policy},
                                          calendars={schedule.calendar_id: _DAYS}, snapshot=lambda: {})
        runtime._assert_emergency_stop_clear = lambda: None
        market = ObservedPaperMarketData.__new__(ObservedPaperMarketData)
        market._runtime, market._clock, market.symbols = runtime, clock, _SYMBOLS
        market._provider_factories = ()
        market._daily_acquisition_lock = Lock()
        market._qualification_source_rights_generation = 5
        resolver = market.snapshot
        runner = _ScheduledResearchRunner(runtime, spec, clock.research, resolver)
        app = PaperApplication.__new__(PaperApplication)
        app._runtime, app._spec, app._profile_lease = runtime, spec, lease
        app._lock = RLock()
        app._closed = app._closing = app._close_research_quiesced = False
        app._scheduler = SimpleNamespace(_runner=runner, _profile_lease=lease, _callback_thread_id=get_ident())
        app._followup_scope_identity = (spec.account_id, spec.account_configuration_digest)
        app._pending_personal_news_preparation = lambda: None
        app._assert_personal_research_admission = lambda: None
        app._host_recovery_pending = lambda: False
        resources = SimpleNamespace(
            snapshot_resolver=resolver, snapshot_store=store, ledger_clock=clock, trusted_clock_ready=False,
            personal_research_policy_assert_current=lambda: None,
            execution_consumers_binding=lambda **_: (None, market),
            _personal_news_snapshot_cutoff=lambda **_: (None, None),
        )
        app._runtime_qualification_resources = resources

        def scheduled(owner, selected):
            assert owner is app and selected is post["claimed"]
            return {}, schedule

        app._personal_task_execution_owner = lambda: (
            resources, SimpleNamespace(_inference_qualification=SimpleNamespace(_personal_scheduled_task=scheduled)),
        )
        binding = {"fixture": "root-source"}
        listing_binding = {"fixture": "root-listing"}
        monkeypatch.setattr(sources, "daily_source_static_binding", lambda *_: binding)
        monkeypatch.setattr(listing, "daily_listing_source_binding", lambda *_: listing_binding)

        def check_root_inputs(current_spec):
            assert current_spec.policy is spec.policy and current_spec.schedule is schedule
            assert (current_spec.account_id, current_spec.account_configuration_digest,
                    current_spec.calendar_id, current_spec.calendar_days) == (
                        spec.account_id, spec.account_configuration_digest, schedule.calendar_id, _DAYS,
                    )

        def right(owner, current_spec, instruments, *, purpose):
            assert owner is market and instruments == _IDS
            check_root_inputs(current_spec)
            post["rights"][purpose] += 1

        monkeypatch.setattr(sources, "_current_rights", right)
        monkeypatch.setattr(listing, "_current_listing_rights", lambda *args: right(*args, purpose="LISTING"))
        monkeypatch.setattr(financial, "_current_financial_rights", lambda *args: right(*args, purpose="F10"))

        def raw_boundary(candidate, *, instrument_id, trading_day, observed_at):
            assert candidate is snapshot and snapshot.raw_bar(instrument_id, date.fromisoformat(trading_day)).available_at <= observed_at.lower
            post["rights"]["RAW_BAR"] += 1

        monkeypatch.setattr(raw, "build_daily_open_bar", raw_boundary)
        receipt = receipts._DailySourceAcquisitionReceipt.__new__(receipts._DailySourceAcquisitionReceipt)
        for name, val in dict(
            _owner=market, _store=store, _lease=lease, _issued_snapshot=ref(snapshot),
            lifecycle_generation=lease.lifecycle_generation, content_hash=snapshot.content_hash,
            snapshot_id=snapshot.snapshot_id, revision_id=snapshot.revision_id,
            scope=_IDS, financial_scope=_IDS, listing_scope=_IDS, listing_captures=(),
            listing_binding_json=canonical(listing_binding), binding_json=canonical(binding),
            rights_generation=market._qualification_source_rights_generation,
            source_manifest_digest=sha256(snapshot.source_evidence_json.encode()).hexdigest(), data_usage_ids=(),
        ).items():
            object.__setattr__(receipt, name, val)
        market._daily_acquisition_receipts = {snapshot.content_hash: receipt}
        saved = dict(status="SAVED", source_kind="DAILY_MARKET_SNAPSHOT", snapshot_id=snapshot.snapshot_id,
                     snapshot_content_hash=snapshot.content_hash, knowledge_cutoff=_CUTOFF.isoformat(),
                     market_input_day=_CAPTURE_DAY)
        app._source_refresh_status = dict(saved)

        def cold(owner, selected, **kwargs):
            assert owner is market and selected is post["claimed"]
            assert kwargs == {"symbols": None, "include_listing_facts": True, "include_financials": True}
            post["cold"].append(selected)
            raise _ColdResolverReached

        def warm(candidate, current_spec, selected):
            assert candidate is snapshot and selected is post["claimed"]
            check_root_inputs(current_spec)
            post["warm"].append(candidate)
            raise _WarmResearchBoundaryReached

        monkeypatch.setattr(acquisition, "acquire_daily_snapshot_from_runtime", cold)
        runner._research_scope = warm
        yield SimpleNamespace(app=app, market=market, clock=clock, resources=resources, runner=runner,
                              task=task, task_on=task_on, receipt=receipt, snapshot=snapshot, saved=saved,
                              post=post, views=daily_scope_source,
                              run=lambda selected=task: runner._run_task(selected, personal_research_application=app))


def test_known_current_root_reuses_exact_object_with_only_live_clock(root):
    assert root.resources.trusted_clock_ready is False and root.app._spec.trusted_clock_ready is False
    assert root.app._research_observation_clock().trusted
    with pytest.raises(_WarmResearchBoundaryReached):
        root.run()
    assert len(root.post["warm"]) == 1 and root.post["warm"][0] is root.snapshot
    assert root.post["cold"] == []
    assert set(root.post["rights"]) == {"DAILY_PAPER_FACTS", "MODEL_QUALIFICATION", "F10", "LISTING", "RAW_BAR"}
    assert root.post["rights"]["RAW_BAR"] == 2


@pytest.mark.parametrize("absence", ["no_saved", "no_live_receipt", "genuine_old_capture"])
def test_ordinary_miss_reaches_same_existing_cold_path(root, absence):
    task = root.task
    if absence == "no_saved":
        root.app._source_refresh_status = {"status": "WAITING"}
    elif absence == "no_live_receipt":
        root.market._daily_acquisition_receipts.clear()
    else:
        task = root.task_on(_DAYS[2])
    with pytest.raises(_ColdResolverReached):
        root.run(task)
    assert root.post["cold"] == [task] and root.post["warm"] == []


@pytest.mark.parametrize("forged_day", [_DAYS[0], _DAYS[2], "20260921"])
def test_known_receipt_refuses_contradictory_locator_day_never_falls_back(root, forged_day):
    root.app._source_refresh_status["market_input_day"] = forged_day
    # A well-formed future locator even matches the next task's day; its
    # immutable RAW max still says it never captured that day.
    task = root.task_on(_DAYS[2]) if forged_day == _DAYS[2] else root.task
    with pytest.raises(RuntimeError, match=f"^{_RECEIPT_ERROR}$"):
        root.run(task)
    assert root.post["cold"] == root.post["warm"] == []


@pytest.mark.parametrize("field", ["_owner", "_store", "_lease", "rights_generation"])
def test_known_receipt_owner_or_rights_change_never_falls_back(root, field):
    object.__setattr__(root.receipt, field, object())
    with pytest.raises(RuntimeError, match=f"^{_RECEIPT_ERROR}$"):
        root.run()
    assert root.post["cold"] == root.post["warm"] == []


def test_same_hash_foreign_snapshot_and_foreign_view_never_fall_back(root, monkeypatch):
    copy = replace(root.snapshot)
    object.__setattr__(root.receipt, "_issued_snapshot", ref(copy))
    with pytest.raises(RuntimeError, match="UNTRUSTED_SNAPSHOT"):
        root.run()
    object.__setattr__(root.receipt, "_issued_snapshot", ref(root.snapshot))
    monkeypatch.setattr(root.views, "current_daily_scope_source_view", lambda owner: object())
    with pytest.raises(RuntimeError, match=f"^{_RECEIPT_ERROR}$"):
        root.run()
    assert root.post["cold"] == root.post["warm"] == []


def test_mutated_original_storage_never_falls_back(root):
    path = root.snapshot.stored_path
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(RuntimeError, match="SNAPSHOT_STORAGE_INVALID"):
        root.run()
    assert root.post["cold"] == root.post["warm"] == []


def test_known_receipt_does_not_borrow_trust_from_boot_flags(root):
    root.resources.trusted_clock_ready = True
    root.clock._last_error = "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
    root.clock._retry_after = 25.0
    with pytest.raises(RuntimeError, match="^PAPER_TRUSTED_CLOCK_STALE$"):
        root.runner._prepared_personal_root_snapshot(root.app, root.app._spec, root.task)
    assert root.post["cold"] == root.post["warm"] == []


def test_nonpersonal_original_route_ignores_known_personal_locator(root):
    root.runner._spec = replace(root.app._spec, real_data_ready=True, trusted_clock_ready=True, paper_fill_ready=True)
    root.app._source_refresh_status["market_input_day"] = "intentionally invalid for a personal read"
    with pytest.raises(_ColdResolverReached):
        root.runner._run_task(root.task)
    assert root.post["cold"] == [root.task] and root.post["warm"] == []


@pytest.mark.parametrize("strict_projection", [False, True])
def test_status_replacing_readiness_does_not_rebind_root(root, strict_projection):
    app = root.app
    if strict_projection:
        projected = replace(app._spec, model_ready=True, real_data_ready=True,
                            trusted_clock_ready=True, paper_fill_ready=True)
        app._spec = root.runner._spec = app._runtime._daily_research_spec = projected
    changed = []

    def reset_strict_projection():
        before = app._spec
        app._invalidate_runtime_readiness(clear_capability=False)
        assert app._spec is not before
        assert app._spec is root.runner._spec is app._runtime._daily_research_spec
        assert not any((app._spec.model_ready, app._spec.real_data_ready,
                        app._spec.trusted_clock_ready, app._spec.paper_fill_ready))
        changed.append(app._spec)

    def before_locator():
        # The runner has already selected the spec but not entered warm lookup.
        reset_strict_projection()
        return None

    def during_locator(**_):
        # The receipt's first owner/spec/clock read and rights are complete;
        # its final _context will see this readiness-only replacement.
        reset_strict_projection()
        return None, None

    app._pending_personal_news_preparation = before_locator
    root.resources._personal_news_snapshot_cutoff = during_locator
    with pytest.raises(_WarmResearchBoundaryReached):
        root.run()
    assert len(changed) == 2 and changed[0] is not changed[1]
    assert root.post["warm"][0] is root.snapshot and root.post["cold"] == []


@pytest.mark.parametrize("phase", ["before", "during"])
@pytest.mark.parametrize("field", ["policy", "account_id", "account_configuration_digest", "calendar_days", "source_owner"])
def test_real_root_binding_change_cannot_be_a_readiness_replacement(root, phase, field):
    spec = root.app._spec
    observed = []

    def change():
        observed.append(field)
        if field == "source_owner":
            other = type(root.market).__new__(type(root.market))
            other._clock = root.clock
            root.resources.snapshot_resolver = other.snapshot
        else:
            value = {"policy": replace(spec.policy), "account_id": "other-account",
                     "account_configuration_digest": "a" * 64,
                     "calendar_days": (*_DAYS[:-1], "2026-09-24")}[field]
            changed = replace(spec, **{field: value})
            root.app._spec = root.runner._spec = root.app._runtime._daily_research_spec = changed

    def before_locator():
        change()
        return None

    def during_locator(**_):
        change()
        return None, None

    if phase == "before":
        root.app._pending_personal_news_preparation = before_locator
    else:
        root.resources._personal_news_snapshot_cutoff = during_locator
    code = _RECEIPT_ERROR
    if phase == "during":
        code = {"policy": "PAPER_DAILY_SOURCE_LEDGER_BINDING_INVALID",
                "calendar_days": "PAPER_DAILY_SOURCE_CALENDAR_BINDING_INVALID"}.get(field, code)
    with pytest.raises(RuntimeError, match=f"^{code}$"):
        root.run()
    assert observed == [field]
    assert root.post["cold"] == root.post["warm"] == []


def test_other_genuine_profile_lease_cannot_supply_known_root_receipt(root, tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease

    with ProfileLease.acquire(tmp_path / "foreign-profile") as another_lease:
        root.app._profile_lease = another_lease
        with pytest.raises(RuntimeError, match=f"^{_RECEIPT_ERROR}$"):
            root.run()
    assert root.post["cold"] == root.post["warm"] == []


def test_original_live_source_rights_refusal_is_not_a_cold_miss(root, monkeypatch):
    from aq_next.data import paper_daily_source_consumer
    from aq_next.data.paper_market_data import PaperMarketDataError

    def revoked(owner, _spec, instruments, *, purpose):
        assert owner is root.market and instruments == _IDS and purpose == "DAILY_PAPER_FACTS"
        raise PaperMarketDataError("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")

    monkeypatch.setattr(paper_daily_source_consumer, "_current_rights", revoked)
    with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_SOURCE_RIGHTS_NOT_READY$"):
        root.run()
    assert root.post["cold"] == root.post["warm"] == []


def test_warm_handoff_still_rechecks_half_open_close(root):
    def reach_closed_boundary(**_):
        close = datetime.fromisoformat(_CAPTURE_DAY + "T" + root.app._spec.schedule.freeze_time + "+08:00")
        root.clock._sampled_at_utc = close - timedelta(seconds=1)
        assert root.clock.research() == close
        return None, None

    root.resources._personal_news_snapshot_cutoff = reach_closed_boundary
    with pytest.raises(RuntimeError, match="^PAPER_APPLICATION_TASK_CLOCK_INCONSISTENT$"):
        root.run()
    assert root.post["cold"] == root.post["warm"] == []
