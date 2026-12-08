"""CONTROLLED: original persisted owners and loopback model, no natural profile."""
from contextlib import contextmanager
from dataclasses import replace
import json
import sqlite3
from threading import Event, Thread

import pytest

from aq_next.execution.round_attribution import diagnose_round_attribution, RoundAttributionError
from aq_next.paper_application import _research_outcome, _acceptance_receipt_summary, _fill_command_key
from aq_next.paper_scheduler import PaperScheduler
from aq_next.persistence.ledger import OrderTerms
from test_paper_session import _persistent, _research_one, _recover
from test_runtime_chain import VirtualClock, _accept, _event, model_server
from test_paper_scheduler import _manifest, _clock
from test_ledger_round_quota import admission
from test_workbench import issued_application
from test_risk_http_routes import risk_serving, _get, _post


@contextmanager
def historical_round(tmp_path, model_server, *, confirmed=False, failed=False):
    server, url = model_server
    clock = VirtualClock()
    runtime, profile, snapshots, client, policy, lease = _persistent(tmp_path, url, clock)
    saved = {}

    def runner(task):
        server.actions[task.task_key] = "BUY"
        _snapshot, result = _research_one(runtime, task.task_key)
        accepted = _accept(runtime, result, "2026-09-15")
        receipt = accepted
        if confirmed:
            clock.value = "2026-09-15T16:01:00+08:00"
            event = _event("2026-09-15")
            key = _fill_command_key(accepted["order_id"], event)
            receipt = runtime.confirm(key, accepted["order_id"], event)
        row = {"instrument_id": result.intents[0].instrument_id, "action": "BUY",
               "status": receipt["state"], "receipt": _acceptance_receipt_summary(receipt)}
        if failed:
            row = {"instrument_id": result.intents[0].instrument_id, "action": "BUY",
                   "status": "ERROR", "error": {"code": "CONTROLLED_AFTER_ACCEPT_FAILURE"}}
        saved.update(result=result, accepted=accepted, receipt=receipt, task=task)
        return _research_outcome(result, automatic_acceptance="FAILED" if failed else "COMPLETED",
            acceptance_binding={"task_key": task.task_key, "schedule_id": task.schedule_id,
                "manifest_version": task.manifest_version, "target_date": "2026-09-15",
                "policy_id": "runtime-policy@1", "calendar_id": "runtime-calendar@1"},
            automatic_acceptances=[row])

    # ``_persistent`` builds through ``_build_paper``, which already created the
    # one scheduler this profile can own and bound it to the coordinator this
    # round's runtime shares.  A profile owns exactly one scheduler file, so
    # reuse that instance: creating a second one raises
    # ``SCHEDULER_ALREADY_EXISTS`` and binding a different one raises
    # ``PAPER_EMERGENCY_STOP_OWNER_CONFLICT``.  The fixture built it with a
    # placeholder runner and the default schedule, so install this round's
    # schedule and runner before ticking.
    coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
    scheduler = coordinator._emergency_control_owner
    scheduler._runner = runner
    manifest = replace(
        _manifest(version=scheduler.status()["manifest_version"] + 1),
        schedule_id=scheduler.status()["schedule_id"],
        calendar_id="runtime-calendar@1",
    )
    scheduler.install_manifest("controlled-install-manifest", manifest)
    runtime.bind_emergency_control_owner(scheduler)
    try:
        tick = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert tick["status"] == ("FAILED" if failed else "SUCCEEDED"), tick
        yield runtime, scheduler, saved, (profile, snapshots, client, policy, clock, lease)
    finally:
        scheduler.close()
        lease.close()


def original_rows(profile):
    result = {}
    for filename, tables in (("paper.sqlite3", ("state", "audit", "commands")),
                             ("jobs.sqlite3", ("jobs", "job_events", "paper_session_binding")),
                             ("paper-session.sqlite3", ("metadata", "handles", "handle_events")),
                             ("paper-scheduler.sqlite3", ("events",))):
        with sqlite3.connect(profile / filename) as db:
            for table in tables:
                result[(filename, table)] = db.execute(f"SELECT * FROM {table}").fetchall()
    return result


@pytest.mark.parametrize("confirmed", [False, True])
def test_full_original_chain_is_source_only_and_never_mutates_owners(tmp_path, model_server, confirmed):
    with historical_round(tmp_path, model_server, confirmed=confirmed) as (runtime, scheduler, saved, env):
        before = original_rows(env[0])
        report = diagnose_round_attribution(runtime, scheduler)
        row = report["rows"][0]
        assert row["status"] == "ROUND_SOURCE_PROVEN", row
        assert row["round_key"] == saved["task"].task_key
        assert row["proof"]["accept_version"] == saved["accepted"]["version"]
        assert bool(row["proof"]["confirmation"]) is confirmed
        if confirmed:
            assert row["proof"]["confirmation"]["version"] == saved["receipt"]["version"] > row["proof"]["accept_version"]
        assert report["quota_history_code"] == "QUOTA_HISTORY_UNATTRIBUTED"
        assert report["read_only"] is True
        assert report["execution_authority"] is report["new_orders_authorized"] is False
        assert report["repair_available"] is True
        assert row["proof"]["historical_risk_approved"] is False
        encoded = json.dumps(report, ensure_ascii=False)
        for forbidden in ("测试服务器", "rationale", "evidence_refs", "provider_id", "model", "snapshot_ref"):
            assert forbidden not in encoded
        assert original_rows(env[0]) == before
        assert diagnose_round_attribution(runtime, scheduler) == report


def test_source_remains_exact_after_later_cancel_and_runtime_reopen(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, saved, env):
        runtime.cancel_order(command_key="controlled-later-cancel", order_id=saved["accepted"]["order_id"])
        profile, snapshots, client, policy, clock, lease = env
        before = original_rows(profile)
        reopened = _recover(profile, snapshots, client, policy, clock, lease)
        report = diagnose_round_attribution(reopened, scheduler)
        assert report["rows"][0]["status"] == "ROUND_SOURCE_PROVEN", report
        assert report["ledger_version"] > report["rows"][0]["proof"]["accept_version"]
        assert original_rows(profile) == before


def test_failed_scheduler_does_not_repair_an_already_accepted_order(tmp_path, model_server):
    with historical_round(tmp_path, model_server, failed=True) as (runtime, scheduler, saved, env):
        before = original_rows(env[0])
        assert runtime._ledger.command_receipt(next(row["key"] for row in runtime._coordinator._coordinator.event_facts()["rows"]
            if row["key"].startswith("intent-")))["status"] == "COMMITTED"
        assert diagnose_round_attribution(runtime, scheduler)["rows"][0]["status"] == "UNKNOWN_BLOCKED"
        assert original_rows(env[0]) == before


@pytest.mark.parametrize("missing", ["RESEARCH", "ACCEPTANCE_PREPARED", "ACCEPTANCE", "CONFIRMATION"])
def test_missing_handle_never_uses_jobs_as_research_output(tmp_path, model_server, monkeypatch, missing):
    with historical_round(tmp_path, model_server, confirmed=True) as (runtime, scheduler, _saved, _env):
        load = runtime._session_store.load
        def incomplete_load():
            meta, rows = load()
            return meta, [row for row in rows if row[1] != missing]
        monkeypatch.setattr(runtime._session_store, "load", incomplete_load)
        report = diagnose_round_attribution(runtime, scheduler)
        assert report["rows"][0]["status"] == "UNKNOWN_BLOCKED", report
        assert report["rows"][0]["proof"] is None


@pytest.mark.parametrize("owner", ["jobs", "ledger"])
def test_missing_exact_command_plan_or_accept_receipt_remains_unknown(tmp_path, model_server, monkeypatch, owner):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, _env):
        if owner == "jobs":
            target = runtime._coordinator._coordinator
            facts = target.event_facts
            def no_intent(**kwargs):
                page = facts(**kwargs)
                page["rows"] = [row for row in page["rows"] if not row["key"].startswith("intent-")]
                return page
            monkeypatch.setattr(target, "event_facts", no_intent)
        else:
            receipt = runtime._ledger.command_receipt
            def absent(key, **kwargs):
                return {"status": "ABSENT", "key": key} if key.startswith("intent-") else receipt(key, **kwargs)
            monkeypatch.setattr(runtime._ledger, "command_receipt", absent)
        assert diagnose_round_attribution(runtime, scheduler)["rows"][0]["status"] == "UNKNOWN_BLOCKED"


def test_ledger_advancement_during_read_invalidates_whole_diagnostic(tmp_path, model_server, monkeypatch):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, saved, _env):
        facts = scheduler.event_facts
        changed = False
        def interleave(**kwargs):
            nonlocal changed
            result = facts(**kwargs)
            if not changed:
                changed = True
                runtime.cancel_order(command_key="controlled-interleaved-cancel", order_id=saved["accepted"]["order_id"])
            return result
        monkeypatch.setattr(scheduler, "event_facts", interleave)
        with pytest.raises(RoundAttributionError, match="ROUND_SOURCE_CHANGED"):
            diagnose_round_attribution(runtime, scheduler)


def test_bound_is_explicit_and_no_partial_candidates_escape(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, _env):
        with pytest.raises(RoundAttributionError, match="ROUND_SOURCE_LIMIT_EXCEEDED"):
            diagnose_round_attribution(runtime, scheduler, maximum=1)


def test_orphan_legacy_quota_bytes_are_preserved_independently(tmp_path, model_server):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, env):
        path = env[0] / "paper-risk.sqlite3"
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE round_quota_reservation (state TEXT)")
            db.execute("INSERT INTO round_quota_reservation VALUES ('UNKNOWN')")
        before = path.read_bytes()
        report = diagnose_round_attribution(runtime, scheduler, legacy_quota_path=path)
        assert report["migration_code"] == "QUOTA_MIGRATION_REQUIRED"
        assert report["rows"][0]["status"] == "ROUND_SOURCE_PROVEN"
        assert path.read_bytes() == before


def test_recorded_admission_requires_original_receipt_and_manual_sources_stay_separate(tmp_path, model_server, monkeypatch):
    with historical_round(tmp_path, model_server) as (runtime, scheduler, _saved, _env):
        original_order = next(iter(runtime._ledger.snapshot()["orders"].values()))
        runtime.cancel_order(command_key="controlled-before-manual", order_id=original_order["order_id"])
        terms = OrderTerms(**original_order["terms"])
        bound = admission(runtime._ledger, terms)
        receipt = runtime._ledger.accept("controlled-manual-admission", bound.ledger_version, terms, risk_admission=bound)
        report = diagnose_round_attribution(runtime, scheduler)
        row = next(row for row in report["rows"] if row["order_id"] == receipt["order_id"])
        assert row["status"] == "ADMISSION_RECORDED" and row["proof"] is None
        read_receipt = runtime._ledger.command_receipt
        monkeypatch.setattr(runtime._ledger, "command_receipt", lambda key, **kwargs:
            {"status": "ABSENT"} if key == "controlled-manual-admission" else read_receipt(key, **kwargs))
        row = next(row for row in diagnose_round_attribution(runtime, scheduler)["rows"] if row["order_id"] == receipt["order_id"])
        assert row["status"] == "UNKNOWN_BLOCKED"


def test_actual_application_http_diagnostic_has_no_write_or_status_side_effect(issued_application, monkeypatch):
    application = issued_application
    # Build the original Workbench before forbidding status (its constructor reads it).
    with risk_serving(application, {}) as (root, token):
        monkeypatch.setattr(application, "_ensure_risk_hub", lambda: (_ for _ in ()).throw(AssertionError("unexpected Risk construction")))
        monkeypatch.setattr(application, "status", lambda: (_ for _ in ()).throw(AssertionError("unexpected status")))
        before = application._runtime._ledger.snapshot()
        status, report = _get(root, "/api/round-attribution")
        assert status == 200, report
        assert report["rows"] == [] and report["read_only"] is True
        assert _post(root, "/api/round-attribution", {"round_key": "forged"}, token)[0] == 422
        assert application._runtime._ledger.snapshot() == before


def test_http_diagnostic_remains_readable_while_research_holds_application_lock(issued_application):
    application = issued_application
    acquired, release, finished = Event(), Event(), Event()
    outcome = []

    def research_lock():
        with application._lock:
            acquired.set()
            assert release.wait(5)

    with risk_serving(application, {}) as (root, _token):
        before = application._runtime._ledger.snapshot()
        holder = Thread(target=research_lock)
        holder.start()
        assert acquired.wait(2)

        def query():
            try:
                outcome.append(_get(root, "/api/round-attribution"))
            finally:
                finished.set()

        reader = Thread(target=query)
        reader.start()
        try:
            assert finished.wait(2), "diagnostic waited on the long application research lock"
            assert outcome and outcome[0][0] == 200, outcome
            assert outcome[0][1]["read_only"] is True
            assert outcome[0][1]["execution_authority"] is False
            assert application._runtime._ledger.snapshot() == before
        finally:
            release.set()
            holder.join(2)
            reader.join(3)


def test_actual_http_maintenance_rejects_untrusted_fields_missing_source_and_csrf_without_writes(issued_application):
    application = issued_application
    with risk_serving(application, {}) as (root, token):
        before = original_rows(application.profile_dir)
        payload = dict(order_id="missing-order", proof_digest="f" * 64,
                       expected_ledger_version=application._runtime._ledger.snapshot()["version"], command_key="controlled-http-maintenance")
        assert _post(root, "/api/round-attribution", payload, "wrong-token")[0] == 403
        status, body = _post(root, "/api/round-attribution", dict(payload, round_key="client-chosen-round"), token)
        assert status == 422 and body["code"] == "ROUND_ATTRIBUTION_REQUEST_INVALID"
        status, body = _post(root, "/api/round-attribution", payload, token)
        assert status == 422 and body["code"] == "ROUND_ATTRIBUTION_SOURCE_REQUIRED"
        assert original_rows(application.profile_dir) == before
