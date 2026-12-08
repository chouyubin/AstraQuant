from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
from pathlib import Path
import sqlite3
import threading

import pytest

import aq_next.paper_application as paper_application
from aq_next.core import Charge, FeeLine, FeeProfile, FeeScope, FeeUniverse, Fixed, Rounding
from aq_next.data.snapshots import SCHEMA_VERSION, SnapshotStore
from aq_next.execution.finite_policy import SimulationRule, SyntheticFinitePolicy
from aq_next.paper_application import (
    PaperApplicationError,
    PaperApplicationSpec,
    create_paper_application,
    recover_paper_application,
)
from aq_next.paper_profile import (
    PaperProfileError,
    calendar_binding_digest,
    policy_binding_digest,
    profile_binding,
)
from aq_next.paper_session import PaperSessionError
from aq_next.paper_scheduler import BoundedClock, PaperScheduler, PaperSchedulerError, ScheduleManifest
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


class _Clock:
    value = "2026-09-15T18:01:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


class _ModelHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        payload = json.loads(raw)
        self.server.requests.append(payload)
        binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
        content = {
            "task_id": binding["task_id"],
            "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [
                {
                    "instrument_id": instrument_id,
                    "action": "HOLD",
                    "rationale": "fixed test research",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence": ["test fixture only"],
                    "invalidation_conditions": ["input changes"],
                }
                for instrument_id in binding["instruments"]
            ],
        }
        response = json.dumps(
            {"choices": [{"message": {"content": json.dumps(content)}}], "usage": {"completion_tokens": 12}}
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)


@pytest.fixture
def model_url():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _ModelHandler)
    server.requests = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server, f"http://127.0.0.1:{server.server_port}/v1"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _fee(side: str) -> FeeProfile:
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), side, "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-14", "2026-09-21", ("TOTAL",), ("total",))
    return FeeProfile(
        f"app-fee-{side}@1",
        scope,
        "2026-09-14",
        "2026-09-21",
        "2026-09-14T17:00:00+08:00",
        ("TOTAL",),
        universe,
        (FeeLine("total", "TOTAL", Charge(("TOTAL",), Fixed("0.00"), Rounding("0.01", "EXACT"))),),
        (),
        Rounding("0.01", "EXACT"),
    )


def _policy() -> SyntheticFinitePolicy:
    return SyntheticFinitePolicy(
        "app-policy@1",
        _fee("BUY"),
        _fee("SELL"),
        (SimulationRule("CN.SH.600519", "10.00", "10.20", 100, 100, 200),),
        "2026-09-14T17:00:00+08:00",
        "1.00",
    )


CALENDAR = ("2026-09-15", "2026-09-16")


def _spec(**changes) -> PaperApplicationSpec:
    base = PaperApplicationSpec(
        mode="PAPER",
        account_id="app-paper",
        initial_cash="10000.00",
        strategy_version="APP-STRATEGY@1",
        policy=_policy(),
        calendar_id="app-calendar@1",
        calendar_days=CALENDAR,
        schedule=ScheduleManifest(
            "app-schedule@1",
            1,
            "app-calendar@1",
            CALENDAR,
            ("18:02:00",),
            "18:00:00",
            "19:00:00",
            "19:00:00",
            max_lateness_seconds=60,
        ),
        symbols=("600519.SH",),
        model_grant_id="app-model@1",
        model_grant_version=1,
        model_account_id="app-model-account",
        model_name="fixture-model",
        model_provider_id="APP_TEST_SERVER",
        data_binding_id="app-data@1",
        clock_binding_id="app-clock@1",
    )
    return replace(base, **changes)


def _snapshot_bytes() -> bytes:
    item = {
        "instrument_id": "CN.SH.600519",
        "symbol": "600519.SH",
        "name": "fixture",
        "exchange": "SSE",
    }
    price = {
        "instrument_id": item["instrument_id"],
        "trade_date": "2026-09-14",
        "available_at": "2026-09-14T17:00:00+08:00",
        "open": "10.00",
        "high": "10.00",
        "low": "10.00",
        "close": "10.00",
        "volume": 10000,
    }
    payload = {
        "schema": SCHEMA_VERSION,
        "snapshot_id": "app-snapshot",
        "revision_id": "app-r1",
        "supersedes": None,
        "snapshot_at": "2026-09-14T18:00:00+08:00",
        "timezone": "Asia/Shanghai",
        "source": {"provider_id": "APP_FIXTURE", "origin": "OBSERVED", "locator": "fixture://local"},
        "instruments": [item],
        "calendar": [
            {
                "exchange": "SSE",
                "trade_date": "2026-09-14",
                "is_trading_day": True,
                "available_at": "2026-09-13T18:00:00+08:00",
            }
        ],
        "prices": {"raw": [price], "research_adjusted": [{**price, "adjustment_version": "SYN-QFQ@1"}]},
        "financials": [
            {
                "instrument_id": item["instrument_id"],
                "period_end": "2026-06-30",
                "published_at": "2026-08-30T18:00:00+08:00",
                "available_at": "2026-08-30T18:01:00+08:00",
                "fields": {"revenue": "100.00", "net_profit": "10.00"},
            }
        ],
        "event_responses": [
            {
                "instrument_id": item["instrument_id"],
                "status": "NO_EVENT",
                "available_at": "2026-09-14T18:00:00+08:00",
                "coverage_start": "2026-09-14",
                "coverage_end": "2026-09-14",
                "events": [],
            }
        ],
    }
    return json.dumps(payload, separators=(",", ":")).encode()


def _write_profile_manifest(profile: Path, spec: PaperApplicationSpec) -> None:
    body = {
        "schema": "AQN-PAPER-PROFILE/1",
        "profile_id": "app-profile@1",
        "profile_binding": profile_binding(profile),
        "account_id": spec.account_id,
        "initial_cash": spec.initial_cash,
        "strategy_version": spec.strategy_version,
        "policy_id": spec.policy.policy_id,
        "policy_digest": policy_binding_digest(spec.policy.manifest()),
        "calendar_digest": calendar_binding_digest(spec.calendar_id, spec.calendar_days),
        "schedule": {
            "schema": spec.schedule.schema,
            "schedule_id": spec.schedule.schedule_id,
            "version": spec.schedule.version,
            "calendar_id": spec.schedule.calendar_id,
            "trading_days": list(spec.schedule.trading_days),
            "run_times": list(spec.schedule.run_times),
            "window_start": spec.schedule.window_start,
            "window_end": spec.schedule.window_end,
            "freeze_time": spec.schedule.freeze_time,
            "max_lateness_seconds": spec.schedule.max_lateness_seconds,
            "max_clock_uncertainty_seconds": spec.schedule.max_clock_uncertainty_seconds,
            "timezone": spec.schedule.timezone,
        },
        "symbols": list(spec.symbols),
        "model_grant_id": spec.model_grant_id,
        "model_grant_version": spec.model_grant_version,
        "model_account_id": spec.model_account_id,
        "model_name": spec.model_name,
        "model_provider_id": spec.model_provider_id,
        "data_binding_id": spec.data_binding_id,
        "clock_binding_id": spec.clock_binding_id,
    }
    (profile / "paper-profile.json").write_text(
        json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )


def _dependencies(tmp_path: Path, model_url: str):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(
        BudgetGrant(
            "app-model@1",
            1,
            "app-model-account",
            BudgetKind.MODEL,
            "USD",
            Decimal("20"),
            Decimal("1"),
            20,
            128,
        )
    )
    client = BudgetedModelClient(
        store=budget,
        grant_id="app-model@1",
        provider_config=LLMProviderConfig(
            "openai-compatible", model_url, "fixture-model", "fixture-model", 30, 2
        ),
        api_key="test-secret",
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "APP_TEST_SERVER"),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
    )
    _write_profile_manifest(profile, _spec())
    return profile, lease, SnapshotStore(profile / "imports", profile_lease=lease), client, _Clock()


def _create(tmp_path, url, *, spec=None, resolver=lambda _: None, closers=()):
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    selected_spec = spec or _spec()
    research_clock = lambda: datetime.fromisoformat(clock.value)
    app = create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=selected_spec,
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=research_clock,
        snapshot_resolver=resolver,
        resource_closers=closers,
    )
    return app, profile, lease, snapshots, client, clock


def _recover(profile, lease, snapshots, client, clock, *, spec=None, resolver=lambda _: None):
    selected_spec = spec or _spec()
    research_clock = lambda: datetime.fromisoformat(clock.value)
    return recover_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=selected_spec,
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=research_clock,
        snapshot_resolver=resolver,
    )


def _profile_bytes(profile: Path) -> dict[str, bytes]:
    result = {}
    for path in profile.rglob("*"):
        key = path.relative_to(profile).as_posix()
        if path.is_symlink():
            result[key] = b"SYMLINK:" + str(path.readlink()).encode()
            continue
        if not path.is_file():
            continue
        if path.name == ".aq-next-profile.lock":
            result[key] = f"LOCKED:{path.stat().st_size}".encode()
        else:
            result[key] = path.read_bytes()
    return result


def test_recover_missing_files_does_not_create_any_state(model_url, tmp_path):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    before = {path.name for path in profile.iterdir()}
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_RECOVERY_FILE_MISSING"):
        _recover(profile, lease, snapshots, client, clock)
    assert {path.name for path in profile.iterdir()} == before
    lease.close()


@pytest.mark.parametrize(
    "relative_path",
    (PaperScheduler.ANCHOR_FILE_NAME, "paper.sqlite3-journal"),
)
def test_create_rejects_dangling_state_links_without_changes(
    model_url, tmp_path, relative_path
):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    dangling = profile / relative_path
    try:
        dangling.symlink_to(profile / "missing-link-target")
    except OSError as exc:
        lease.close()
        pytest.skip(f"platform cannot create test symlink: {exc}")
    before = _profile_bytes(profile)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CREATE_STATE_EXISTS"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    assert _profile_bytes(profile) == before
    lease.close()


def test_recover_missing_budget_database_is_byte_preserving(model_url, tmp_path):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    app.close()
    (profile / "model-budget.sqlite3").unlink()
    before = _profile_bytes(profile)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_RECOVERY_FILE_MISSING"):
        _recover(profile, lease, snapshots, client, clock)
    assert _profile_bytes(profile) == before
    assert not (profile / "model-budget.sqlite3").exists()
    lease.close()


def test_invalid_create_inputs_are_byte_preserving_and_retryable(model_url, tmp_path):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    before = _profile_bytes(profile)
    common = dict(
        profile_dir=profile,
        profile_lease=lease,
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _: None,
    )
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_INITIAL_CASH_INVALID"):
        create_paper_application(spec=_spec(initial_cash=True), **common)
    assert _profile_bytes(profile) == before
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_SCHEDULE_INVALID"):
        create_paper_application(
            spec=_spec(schedule=replace(_spec().schedule, run_times=())), **common
        )
    assert _profile_bytes(profile) == before
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_POLICY_INVALID"):
        create_paper_application(spec=_spec(policy=replace(_policy(), rules=())), **common)
    assert _profile_bytes(profile) == before
    app = create_paper_application(spec=_spec(), **common)
    app.close()
    lease.close()


def test_paused_state_survives_restart(model_url, tmp_path):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    assert app.status()["scheduler"]["plan_state"] == "PAUSED"
    assert app.status()["runtime"]["ledger"]["new_enabled"] is False
    app.close()
    recovered = _recover(profile, lease, snapshots, client, clock)
    assert recovered.status()["scheduler"]["plan_state"] == "PAUSED"
    assert recovered.status()["runtime"]["ledger"]["new_enabled"] is False
    recovered.close()
    lease.close()


def test_unready_host_accepts_pause_and_stop_but_never_resumes_after_reopen(model_url, tmp_path):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    before = app.status()
    assert before["status"] == "NOT_READY"
    assert before["reasons"]
    assert before["runtime"]["ledger"]["orders"] == {}

    # The host is open but missing model/data/clock capability. PAUSE and STOP
    # remain available because they only reduce risk; RESUME remains gated.
    app.control("unready-pause", "PAUSE")
    paused = app.status()
    assert paused["scheduler"]["plan_state"] == "PAUSED"
    assert paused["runtime"]["ledger"]["new_enabled"] is False
    assert paused["runtime"]["ledger"]["orders"] == {}
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        app.control("unready-resume", "RESUME")

    app.control("unready-stop", "STOP")
    stopped = app.status()
    assert stopped["scheduler"]["plan_state"] == "STOPPED"
    assert stopped["runtime"]["ledger"]["new_enabled"] is False
    assert stopped["runtime"]["ledger"]["orders"] == {}
    app.close()

    recovered = _recover(profile, lease, snapshots, client, clock)
    after_reopen = recovered.status()
    assert after_reopen["status"] == "NOT_READY"
    assert after_reopen["scheduler"]["plan_state"] == "STOPPED"
    assert after_reopen["runtime"]["ledger"]["new_enabled"] is False
    assert after_reopen["runtime"]["ledger"]["orders"] == {}
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        recovered.control("unready-resume-after-reopen", "RESUME")
    recovered.close()
    lease.close()


@pytest.mark.parametrize(
    "changes",
    [
        {"data_binding_id": "app-data@2"},
        {"clock_binding_id": "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"},
    ],
    ids=["data-binding", "clock-binding"],
)
def test_recovery_rejects_changed_manifest_digest_without_mutating_core(model_url, tmp_path, changes):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    app.close()
    changed = _spec(**changes)
    _write_profile_manifest(profile, changed)
    before = _profile_bytes(profile)

    with pytest.raises(PaperSessionError, match="PAPER_SESSION_BINDING_MISMATCH"):
        _recover(profile, lease, snapshots, client, clock, spec=changed)

    assert _profile_bytes(profile) == before
    lease.close()


def test_recovery_rejects_legacy_session_before_any_database_write(model_url, tmp_path):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    app.close()
    session_path = profile / "paper-session.sqlite3"
    with sqlite3.connect(session_path) as db:
        body = json.loads(db.execute("SELECT body FROM metadata WHERE id=1").fetchone()[0])
        body["schema"] = "AQN-PAPER-SESSION/3"
        body.pop("configuration_digest")
        unsigned = dict(body)
        unsigned.pop("binding_hash")
        body["binding_hash"] = hashlib.sha256(
            json.dumps(
                unsigned, ensure_ascii=True, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        db.execute(
            "UPDATE metadata SET body=? WHERE id=1",
            (json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")),),
        )
    before = _profile_bytes(profile)

    with pytest.raises(PaperSessionError, match="PAPER_SESSION_SCHEMA_INVALID"):
        _recover(profile, lease, snapshots, client, clock)

    assert _profile_bytes(profile) == before
    lease.close()


@pytest.mark.parametrize(
    ("file_name", "error"),
    [
        ("paper.sqlite3", "PAPER_APPLICATION_LEDGER_PREFLIGHT_INVALID"),
        ("jobs.sqlite3", "PAPER_APPLICATION_JOBS_PREFLIGHT_INVALID"),
    ],
)
def test_recovery_rejects_truncated_core_database_without_recreating_schema(
    model_url, tmp_path, file_name, error,
):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    app.close()
    damaged = profile / file_name
    damaged.write_bytes(b"")
    before = _profile_bytes(profile)

    with pytest.raises(PaperApplicationError, match=error):
        _recover(profile, lease, snapshots, client, clock)

    assert _profile_bytes(profile) == before
    assert damaged.stat().st_size == 0
    lease.close()


def test_create_rejects_policy_digest_mismatch_before_core_state(model_url, tmp_path):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    body = json.loads((profile / "paper-profile.json").read_text(encoding="utf-8"))
    body["policy_digest"] = "0" * 64
    (profile / "paper-profile.json").write_text(
        json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    before = _profile_bytes(profile)

    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_PROFILE_BINDING_MISMATCH"):
        create_paper_application(
            profile_dir=profile, profile_lease=lease, spec=_spec(),
            snapshot_store=snapshots, budget_client=client, ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )

    assert _profile_bytes(profile) == before
    assert not (profile / "paper.sqlite3").exists()
    lease.close()


def test_manifest_replacement_at_assembly_boundary_fails_before_core_state(
    model_url, tmp_path, monkeypatch,
):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    original_assemble = paper_application._assemble
    replacement = _spec(data_binding_id="app-data@2")

    def replace_then_assemble(**kwargs):
        _write_profile_manifest(profile, replacement)
        return original_assemble(**kwargs)

    monkeypatch.setattr(paper_application, "_assemble", replace_then_assemble)
    with pytest.raises(PaperProfileError, match="PAPER_PROFILE_CHANGED_DURING_ASSEMBLY"):
        create_paper_application(
            profile_dir=profile, profile_lease=lease, spec=_spec(),
            snapshot_store=snapshots, budget_client=client, ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )

    assert not any(
        (profile / name).exists()
        for name in (
            "paper.sqlite3", "jobs.sqlite3", "paper-session.sqlite3",
            "paper-scheduler.sqlite3", "paper-scheduler.anchor",
        )
    )
    lease.close()


def test_factory_issuance_is_identity_bound_and_revoked_after_close(model_url, tmp_path):
    _, url = model_url
    app, _profile, lease, _snapshots, _client, _clock = _create(tmp_path, url)
    forged = object.__new__(paper_application.PaperApplication)
    forged.__dict__.update(app.__dict__)

    assert paper_application.require_issued_paper_application(app) is app
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_FACTORY_ISSUED"):
        paper_application.require_issued_paper_application(forged)

    app.close()
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_FACTORY_ISSUED"):
        paper_application.require_issued_paper_application(app)
    lease.close()


def test_scheduler_stop_is_terminal_across_recovery(model_url, tmp_path):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    app.control("test-stop", "STOP")
    app.close()
    recovered = _recover(profile, lease, snapshots, client, clock)
    assert recovered.status()["scheduler"]["plan_state"] == "STOPPED"
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
        recovered.control("test-restart", "RESUME")
    recovered.close()
    lease.close()


def test_recovery_rejects_noncurrent_schedule_before_runtime_repair(model_url, tmp_path):
    _, url = model_url
    app, profile, lease, snapshots, client, clock = _create(tmp_path, url)
    app.install_schedule_manifest(
        replace(_spec().schedule, version=2), command_key="test-install-v2"
    )
    app.close()
    before = _profile_bytes(profile)

    with pytest.raises(
        PaperApplicationError, match="PAPER_APPLICATION_SCHEDULER_PREFLIGHT_INVALID"
    ):
        _recover(profile, lease, snapshots, client, clock)

    assert _profile_bytes(profile) == before
    lease.close()


def test_shadow_and_broker_live_capabilities_are_rejected_or_locked(model_url, tmp_path):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_MODE_NOT_PAPER"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(mode="SHADOW"),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    assert not (profile / "paper.sqlite3").exists()
    app = create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=_spec(),
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _: None,
    )
    status = app.status()
    assert status["mode"] == "PAPER"
    assert status["broker_capability"] is status["live_capability"] is False
    assert status["runtime"]["broker_capability"] is status["runtime"]["live_capability"] is False
    app.close()
    lease.close()


def test_path_exact_type_and_manifest_bindings_fail_before_state_creation(model_url, tmp_path):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_lease = ProfileLease.acquire(outside)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_SNAPSHOT_PATH_INVALID"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(),
            snapshot_store=SnapshotStore(outside, profile_lease=outside_lease),
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    outside_lease.close()
    class SnapshotSubclass(SnapshotStore):
        pass
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_SNAPSHOT_STORE_TYPE_INVALID"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(),
            snapshot_store=SnapshotSubclass(profile / "imports", profile_lease=lease),
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    bad_schedule = replace(_spec().schedule, calendar_id="other-calendar")
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CALENDAR_BINDING_MISMATCH"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(schedule=bad_schedule),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_MODEL_BINDING_MISMATCH"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(model_name="different-model"),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    other_profile = tmp_path / "other-profile"
    other_profile.mkdir()
    other_lease = ProfileLease.acquire(other_profile)
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_LEASE_PROFILE_MISMATCH"):
        create_paper_application(
            profile_dir=profile,
            profile_lease=other_lease,
            spec=_spec(),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
        )
    other_lease.close()
    assert not (profile / "paper.sqlite3").exists()
    lease.close()


def test_not_ready_never_calls_resolver_or_uses_implicit_clock(model_url, tmp_path):
    _, url = model_url
    called = []
    app, _, lease, _, _, _ = _create(tmp_path, url, resolver=lambda task: called.append(task))
    result = app.tick(
        BoundedClock(
            datetime.fromisoformat("2026-09-15T18:02:00+08:00"),
            datetime.fromisoformat("2026-09-15T18:02:00+08:00"),
            "HOST_ATTESTED_CLOCK",
        )
    )
    assert result["status"] == "NOT_READY"
    assert called == []
    app.close()
    lease.close()


def test_readiness_boole_cannot_create_application_without_verified_adapters(
    model_url, tmp_path,
):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    calls = []
    with pytest.raises(
        PaperApplicationError, match="PAPER_APPLICATION_VERIFIED_READINESS_UNAVAILABLE"
    ):
        create_paper_application(
            profile_dir=profile, profile_lease=lease,
            spec=_spec(real_data_ready=True, trusted_clock_ready=True),
            snapshot_store=snapshots, budget_client=client, ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda task: calls.append(task),
        )
    assert calls == []
    assert not (profile / "paper.sqlite3").exists()
    lease.close()


def test_create_scheduler_failure_rolls_back_only_new_core_state_and_retry_succeeds(
    model_url, tmp_path, monkeypatch
):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    marker = profile / "keep-me.txt"
    marker.write_text("preserve", encoding="utf-8")

    def fail_after_partial_scheduler(cls, profile_dir, **_kwargs):
        (profile_dir / cls.FILE_NAME).write_bytes(b"partial-scheduler")
        (profile_dir / cls.ANCHOR_FILE_NAME).write_bytes(b"partial-anchor")
        raise PaperSchedulerError("INJECTED_SCHEDULER_CREATE_FAILURE")

    with monkeypatch.context() as patch:
        patch.setattr(PaperScheduler, "create", classmethod(fail_after_partial_scheduler))
        with pytest.raises(PaperSchedulerError, match="INJECTED_SCHEDULER_CREATE_FAILURE"):
            create_paper_application(
                profile_dir=profile,
                profile_lease=lease,
                spec=_spec(),
                snapshot_store=snapshots,
                budget_client=client,
                ledger_clock=clock,
                research_clock=lambda: datetime.fromisoformat(clock.value),
                snapshot_resolver=lambda _: None,
            )

    core_names = (
        "paper.sqlite3", "jobs.sqlite3", "paper-session.sqlite3",
        PaperScheduler.FILE_NAME, PaperScheduler.ANCHOR_FILE_NAME,
    )
    assert not any((profile / name).exists() for name in core_names)
    assert marker.read_text(encoding="utf-8") == "preserve"
    assert (profile / "model-budget.sqlite3").exists()
    lease.assert_owner()

    application = create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=_spec(),
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _: None,
    )
    application.close()
    lease.close()


def test_create_rollback_failure_is_explicit_and_preserves_failed_path_for_diagnosis(
    model_url, tmp_path, monkeypatch
):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)

    def fail_with_non_file_anchor(cls, profile_dir, **_kwargs):
        (profile_dir / cls.ANCHOR_FILE_NAME).mkdir()
        raise PaperSchedulerError("INJECTED_SCHEDULER_CREATE_FAILURE")

    with monkeypatch.context() as patch:
        patch.setattr(PaperScheduler, "create", classmethod(fail_with_non_file_anchor))
        with pytest.raises(PaperApplicationError) as failure:
            create_paper_application(
                profile_dir=profile,
                profile_lease=lease,
                spec=_spec(),
                snapshot_store=snapshots,
                budget_client=client,
                ledger_clock=clock,
                research_clock=lambda: datetime.fromisoformat(clock.value),
                snapshot_resolver=lambda _: None,
            )
    assert failure.value.code == "PAPER_APPLICATION_CREATE_ROLLBACK_FAILED"
    assert PaperScheduler.ANCHOR_FILE_NAME in str(failure.value)
    assert (profile / PaperScheduler.ANCHOR_FILE_NAME).is_dir()
    assert not any(
        (profile / name).exists()
        for name in ("paper.sqlite3", "jobs.sqlite3", "paper-session.sqlite3", PaperScheduler.FILE_NAME)
    )
    lease.assert_owner()
    lease.close()


@pytest.mark.parametrize(
    ("real_data_ready", "trusted_clock_ready"),
    ((True, True), (True, False), (False, True)),
)
def test_caller_readiness_flags_never_unlock_unverified_paper(
    model_url, tmp_path, real_data_ready, trusted_clock_ready,
):
    server, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    resolved = []
    before = _profile_bytes(profile)
    with pytest.raises(
        PaperApplicationError,
        match="PAPER_APPLICATION_VERIFIED_READINESS_UNAVAILABLE",
    ):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(
                real_data_ready=real_data_ready,
                trusted_clock_ready=trusted_clock_ready,
            ),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda task: resolved.append(task),
        )
    assert _profile_bytes(profile) == before
    assert resolved == []
    assert server.requests == []
    lease.close()


def test_arbitrary_readiness_capability_is_rejected_before_core_creation(
    model_url, tmp_path,
):
    _, url = model_url
    profile, lease, snapshots, client, clock = _dependencies(tmp_path, url)
    before = _profile_bytes(profile)
    with pytest.raises(
        PaperApplicationError,
        match="PAPER_APPLICATION_READINESS_CAPABILITY_UNSUPPORTED",
    ):
        create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=_spec(),
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _: None,
            readiness_capability=object(),
        )
    assert _profile_bytes(profile) == before
    lease.close()
