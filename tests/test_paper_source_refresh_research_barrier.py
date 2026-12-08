"""The collector must not retire the source world an in-flight research run holds.

A personal (CONFIG/7) automatic research run captures model-input evidence at
dispatch and revalidates it before every role dispatch. The evidence digests
embed the owner qualification-source rights generation, so a collection that
issues fresh rights and saves a new snapshot underneath that run invalidates it
mid-flight as SNAPSHOT_MODEL_INPUT_EVIDENCE_CHANGED /
PERSONAL_RESEARCH_POLICY_REVOKED, and the run never reaches a terminal tick.
The collector therefore waits for the run to end instead of racing it, without
weakening any fail-closed check.
"""
from dataclasses import replace
from datetime import datetime, timedelta
import json
from threading import Event, Thread
from types import SimpleNamespace

import pytest

from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.ledger import ClockReading
from test_paper_application import _create

CONFIG = "b" * 64
POINT = datetime.fromisoformat("2026-09-15T18:02:01+08:00")
SYMBOL = "CN.SH.600519"
BOUNDARY = {"model_input_authorized": False, "trade_eligible": False,
            "hold_eligible": False, "orders_created": 0}


def bounded(point=POINT):
    return BoundedClock(point, point, "CONTROLLED_SOURCE_WORKER_CLOCK", trusted=True)


def ready_status():
    return {"status": "READY", "reasons": [], "runtime": {"ledger": {"new_enabled": True}}}


class _CommitClock:
    """The owner ledger clock the personal preparation path commits a reading on."""

    def __init__(self):
        self.readings = []

    def commit_reading(self):
        reading = ClockReading(POINT, POINT, "CONTROLLED_PERSONAL_NEWS_CLOCK")
        self.readings.append(reading)
        return reading


class PersonalResource:
    """A controlled owner: records every collection attempt it is asked for."""

    def __init__(self, store, *, schema):
        self.snapshot_store = store
        self.schema = schema
        self.requests = []
        self.prepare_calls = []
        self.snapshot_model_input_registry = None
        self.ledger_clock = _CommitClock()
        # A callable policy assert_current is exactly what makes
        # _uses_personal_research_tasks() true for CONFIG/7.
        self.personal_research_policy_assert_current = lambda: {"mode": "PERSONAL_LOCAL_RESEARCH"}

    def invalidate_model_inference_probe(self):
        pass

    def prepare_personal_research_sources(self, **request):
        request["assert_current"]()
        requested = list(request["instrument_ids"])
        self.prepare_calls.append({"request_id": request["request_id"], "instrument_ids": requested})
        return {"news_preparation": {
            "request_id": request["request_id"],
            "requested_instrument_ids": requested,
            "prepared": [],
            "unprepared_instrument_ids": requested,
            "reason_code": None,
        }}

    def refresh_analysis_snapshot(self, **request):
        request["assert_current"]()
        self.requests.append(request)
        return {"status": "NOT_READY", "reason_code": "CONTROLLED_SOURCE_NOT_CONFIGURED",
                "limitations": [], **BOUNDARY}


@pytest.fixture
def source_app(tmp_path):
    """Build one controlled collector app per requested account configuration."""
    opened = []

    def build(schema):
        case = _open(tmp_path / schema.rsplit("/", 1)[-1], schema)
        opened.append(case)
        return case

    try:
        yield build
    finally:
        for case in opened:
            case.app.close()
            case.lease.close()


def _open(tmp_path, schema):
    tmp_path.mkdir(parents=True, exist_ok=True)
    app, profile, lease, store, client, clock = _create(tmp_path, "http://127.0.0.1:1/v1")
    app.status = ready_status
    app.control("source-barrier-resume", "RESUME")
    # Scheduling-only projection, mirroring the existing controlled collector
    # fixtures: no fabricated account owner is assembled here.
    app._spec = replace(app._spec, account_configuration_schema=schema,
                        account_configuration_digest=CONFIG, trusted_clock_ready=True)
    resources = PersonalResource(store, schema=schema)
    app._runtime_qualification_resources = resources
    app._ensure_research_followup_scope()
    return SimpleNamespace(app=app, profile=profile, lease=lease, store=store, client=client,
                           clock=clock, resources=resources, schema=schema)


class _LiveResearchRun:
    """Hold one real automatic research permit on a foreign thread.

    Production arrangement: the scheduler tick owns automatic_run() on its own
    thread while the source worker thread collects and holds no permit.
    """

    HOLD_SECONDS = 60.0

    def __init__(self, gate):
        self.gate, self.permit = gate, None
        self.entered, self.release, self.finished = Event(), Event(), Event()
        self.failure = None
        self.thread = Thread(target=self._work, name="controlled-research-run")

    def _work(self):
        try:
            with self.gate.automatic_run() as permit:
                if permit is None:
                    raise AssertionError("gate refused the controlled research run")
                self.permit = permit
                self.entered.set()
                if not self.release.wait(self.HOLD_SECONDS):
                    raise AssertionError("controlled research run was not released")
                self.gate.assert_permit(permit)
        except BaseException as exc:  # noqa: BLE001 - re-raised on the owner thread
            self.failure = exc
        finally:
            self.finished.set()

    def __enter__(self):
        self.thread.start()
        assert self.entered.wait(60), "controlled research run never started"
        assert self.failure is None, self.failure
        return self

    def __exit__(self, *_exc):
        self.release.set()
        assert self.finished.wait(60), "controlled research run did not finish"
        self.thread.join(60)
        if self.failure is not None:
            raise self.failure
        return False


def run_refresh(case, point=POINT):
    case.clock.value = point.isoformat()
    with case.app._profile_operation():
        return case.app._run_source_refresh_if_due(bounded(point))


def checkpoint(case):
    return case.app._scheduler.read_research_followup(
        "SOURCE_REFRESH", case.app._spec.account_id, CONFIG,
    )


def prepared_news(case, request_id="CONTROLLED-NEWS-REQUEST-1"):
    """A completed personal news preparation no task has consumed yet."""
    start = datetime.fromisoformat("2026-09-01T00:00:00+08:00")
    return {
        "request_id": request_id,
        "requested_instrument_ids": [SYMBOL],
        "prepared": [{
            "schema_id": "AQN-CNINFO-PERSONAL-PREPARATION/1",
            "instrument_id": SYMBOL,
            "notice_receipt_ref": "disclosure-evidence:sha256:" + "c" * 64,
            "document_receipt_refs": [],
            "requested_window": [start.isoformat(), (start + timedelta(days=30)).isoformat()],
            "account_id": case.app._spec.account_id,
            "configuration_digest": CONFIG,
            "source_generation": 1,
            "source_revision": "controlled-revision-1",
        }],
        "unprepared_instrument_ids": [],
        "reason_code": None,
    }


def test_in_flight_personal_research_run_defers_collection_then_retries(source_app):
    case = source_app("AQN-PAPER-ACCOUNT-CONFIG/7")
    app, gate, resources = case.app, case.app._intervention_gate, case.resources
    assert app._uses_personal_research_tasks() is True
    assert app._source_refresh_status["status"] == "NOT_CHECKED"

    with _LiveResearchRun(gate) as run:
        assert gate.has_active_runs() is True
        assert gate.current_permit() is None  # the collector thread holds none
        deferred = run_refresh(case)

        # Deferred, not collected: no rights issued, no snapshot saved.
        assert deferred["status"] == "WAITING"
        assert deferred["reason_code"] == "SOURCE_REFRESH_RESEARCH_IN_FLIGHT"
        assert resources.prepare_calls == []
        assert resources.requests == []
        assert resources.ledger_clock.readings == []
        # The deferral publishes no failure, reserves no slot, writes nothing.
        assert app._source_refresh_running is False
        assert app._source_dispatch_idle.is_set() is True
        assert app._source_refresh_status["status"] == "NOT_CHECKED"
        assert app._source_refresh_due is None
        assert checkpoint(case) is None
        # The live run keeps its control authority: the barrier never revokes.
        assert gate.has_active_runs() is True
        assert gate.assert_permit(run.permit) is None

    # The run is over; the very next attempt collects.
    collected = run_refresh(case)
    assert collected["status"] == "NOT_READY"
    assert collected["reason_code"] == "CONTROLLED_SOURCE_NOT_CONFIGURED"
    assert len(resources.prepare_calls) == 1
    assert resources.prepare_calls[0]["instrument_ids"] == [SYMBOL]
    assert len(resources.requests) == 1
    assert app._source_refresh_running is False
    assert checkpoint(case)["report"]["status"] == "NOT_READY"
    assert case.client.budget_store.state("app-model@1").used_calls == 0


def test_config6_model_run_never_defers_collection(source_app):
    case = source_app("AQN-PAPER-ACCOUNT-CONFIG/6")
    app, gate, resources = case.app, case.app._intervention_gate, case.resources
    assert app._uses_personal_research_tasks() is False

    with _LiveResearchRun(gate):
        assert gate.has_active_runs() is True
        report = run_refresh(case)
    # Unchanged: a CONFIG6 model run never blocks the independent collector.
    assert report["status"] == "NOT_READY"
    assert report["reason_code"] == "CONTROLLED_SOURCE_NOT_CONFIGURED"
    assert resources.prepare_calls == []
    assert len(resources.requests) == 1


def test_deferral_preserves_the_unconsumed_news_preparation_hint(source_app):
    case = source_app("AQN-PAPER-ACCOUNT-CONFIG/7")
    app, resources = case.app, case.resources
    hint = prepared_news(case)
    with app._lock:
        app._source_refresh_status = {"status": "SAVED", "news_preparation": hint}
    before = json.dumps(app._pending_personal_news_preparation(), sort_keys=True)
    assert json.loads(before)["prepared"][0]["instrument_id"] == SYMBOL

    with _LiveResearchRun(app._intervention_gate):
        deferred = run_refresh(case)
        assert deferred["status"] == "WAITING"
        # The status carrier is untouched, so the pending hint is not dropped.
        assert app._source_refresh_status["status"] == "SAVED"
        assert json.dumps(app._pending_personal_news_preparation(), sort_keys=True) == before
        assert resources.prepare_calls == [] and resources.requests == []
