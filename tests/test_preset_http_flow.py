from __future__ import annotations

from http.server import ThreadingHTTPServer
import json
import re
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import aq_next.paper_runtime_qualification as qualification
import aq_next.paper_runtime_resources as runtime_resources
from aq_next.contracts import digest
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.web import handler_for_bootstrap

from test_paper_application_config6_static_open import _make_account


def test_bootstrap_http_preset_copy_preview_activate_and_replay(tmp_path, monkeypatch):
    import aq_next.paper_application as paper_application_module
    from test_paper_application import _Clock

    monkeypatch.setattr(_Clock, "value", "2026-10-05T10:00:00+08:00")
    profile, lease, setup_bootstrap, _configuration = _make_account(
        tmp_path, monkeypatch, "preset-http-profile", explicit_grant=True,
    )
    setup_bootstrap.close()

    class ControlledTrustedClock(_Clock):
        provider_id = "CONTROLLED_TEST_CLOCK"

    monkeypatch.setattr(
        runtime_resources,
        "WindowsNtpClock",
        lambda **_kwargs: ControlledTrustedClock(),
    )

    original_open = paper_application_module.open_assembled_paper_application

    def open_without_scheduler_worker(**kwargs):
        # Keep the real Scheduler ACTIVE and its 10:00 task unclaimed so the
        # explicit HTTP confirmation owns the next-slot reservation.
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(
        paper_application_module,
        "open_assembled_paper_application",
        open_without_scheduler_worker,
    )
    bootstrap = create_bootstrap_application(profile, lease)
    server = None
    thread = None
    try:
        opened = bootstrap.open_paper_application(command_key="preset-http-open")
        assert opened["host_origin"] == "OPENED_NOW"
        assert opened["status"] == "NOT_READY"
        bound = bootstrap.bind_execution_policy(command_key="preset-http-bind")
        assert bound["status"] == "BOUND"
        application = bootstrap.paper_application
        assert application is not None
        resources = bootstrap._paper_resources
        assert type(resources) is PaperRuntimeResources
        qualification_owner = resources._runtime_qualification_owner
        # Match the existing controlled owner-publication test seam. This
        # admits only this wiring fixture and carries no source or UAT rights.
        rows = (qualification._verified(
            "controlled.preset_http", {"scope": "SOURCE_WIRING_ONLY"},
        ),)
        monkeypatch.setattr(qualification_owner, "_collect", lambda **_kwargs: rows)
        qualification_owner._generation = 1
        capability = qualification.PaperRuntimeQualifiedCapability(
            owner=qualification_owner,
            lease=lease,
            generation=qualification_owner._generation,
            binding_digest=qualification_owner._binding_digest(
                json.loads(qualification_owner._configuration_json),
            ),
            evidence_digest=digest([row.as_dict() for row in rows]),
            _token=qualification._CAPABILITY_TOKEN,
        )
        qualification_owner._published = capability
        monkeypatch.setattr(
            qualification_owner, "publish", lambda **_kwargs: capability,
        )
        qualified = application.qualify_runtime()
        assert qualified["state"] == "QUALIFIED", qualified
        assert application._runtime_qualified_capability is capability
        assert application.status()["status"] == "READY", application.status()
        bootstrap.control_paper_application(
            command_key="preset-http-resume", action="RESUME",
        )
        next_target = dict(application.preset_activation_target())
        bootstrap_workbench = bootstrap_workbench_for(bootstrap)
        owner_workbench = bootstrap_workbench._workbench_for_current_state()
        assert owner_workbench._profile_lease is application._profile_lease
        assert owner_workbench.strategy_store._profile_lease is application._profile_lease
        assert owner_workbench.strategy_store.profile.resolve() == application._profile_dir.resolve()
        assert application._profile_dir.resolve() == lease.profile_root.resolve()
        assert type(application._runtime_qualification_resources) is PaperRuntimeResources
        assert application.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/6"

        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(bootstrap))
        server.daemon_threads = True
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        root = f"http://127.0.0.1:{server.server_port}"
        with urlopen(root + "/js/terminal.js", timeout=5) as response:
            token_match = re.match(
                r"window\.__AQN_TOKEN=(.*?);",
                response.read().decode("utf-8"),
            )
        assert token_match is not None
        token = json.loads(token_match.group(1))

        def request(action=None, payload=None):
            if action is None:
                request_value = Request(root + "/api/workbench")
            else:
                request_value = Request(
                    root + "/api/workbench/" + action,
                    data=json.dumps(payload or {}).encode("utf-8"),
                    headers={
                        "Content-Type": "application/json",
                        "X-AQN-CSRF": token,
                    },
                )
            try:
                with urlopen(request_value, timeout=15) as response:
                    return response.status, json.loads(response.read().decode("utf-8"))
            except HTTPError as exc:
                body = json.loads(exc.read().decode("utf-8"))
                raise AssertionError(f"HTTP {exc.code}: {body}") from exc

        status, state = request()
        assert status == 200
        projection = state["strategy_workspace"]["executable_presets"]
        assert projection["versions"] == []
        assert projection["blockers"] == []

        owner_workbench = bootstrap_workbench._delegated_workbench
        assert owner_workbench is not None
        assert owner_workbench._profile_lease is lease
        assert owner_workbench.strategy_store._profile_lease is lease
        assert owner_workbench.application is application
        preset_service = owner_workbench._paper_preset_service()
        assert preset_service._application is application
        assert preset_service._workspace is owner_workbench.strategy_store
        assert application._paper_preset_service is preset_service

        status, first = request(
            "create_paper_preset",
            {
                "command_key": "preset-http-create-1",
                "title": "Controlled base",
                "changes": {"research_universe_max": 1},
            },
        )
        assert status == 200
        assert first["preset_version"] == 1
        assert first["state"] == "DRAFT"

        status, second = request(
            "create_paper_preset",
            {
                "command_key": "preset-http-create-2",
                "title": "Controlled copy",
                "parent_preset_digest": first["preset_digest"],
                "changes": {"research_universe_max": 2},
            },
        )
        assert status == 200
        assert second["preset_id"] == first["preset_id"]
        assert second["preset_version"] == 2
        assert second["parent"]["preset_digest"] == first["preset_digest"]

        status, draft = request(
            "save_strategy",
            {
                "command_key": "preset-http-text-draft",
                "title": "Typed JSON remains text",
                "content": json.dumps(second, ensure_ascii=False, sort_keys=True),
                "base_version": 0,
            },
        )
        assert status == 200
        assert draft["status"] == "SAVED"

        status, state = request()
        assert status == 200
        versions = state["strategy_workspace"]["executable_presets"]["versions"]
        assert state["strategy_workspace"]["strategy"]["current"]["title"] == "Typed JSON remains text"
        assert [item["preset_digest"] for item in versions] == [
            first["preset_digest"], second["preset_digest"],
        ]

        ledger_before = application._runtime._ledger.snapshot()
        status, preview = request(
            "preview_paper_preset_activation",
            {"preset_digest": second["preset_digest"]},
        )
        assert status == 200
        assert preview["state"] == "PREVIEW_AVAILABLE"
        assert preview["preview_ref"]
        assert preview["blockers"] == []
        assert preview["qualification"]["state"] == "ADMISSIBLE"
        assert preview["qualification"]["broker_capability"] is False
        assert preview["qualification"]["live_capability"] is False
        assert "research_universe_max" in preview["diff"]
        assert application._runtime._ledger.snapshot() == ledger_before
        assert dict(application.preset_activation_target())["expected_head"] == next_target["expected_head"]
        assert dict(application.preset_activation_target())["task_key"] == next_target["task_key"]

        activation_request = {
            "command_key": "preset-http-activate-1",
            "preview_ref": preview["preview_ref"],
        }
        status, receipt = request("activate_paper_preset", activation_request)
        assert status == 200
        assert receipt["task_key"] == next_target["task_key"]
        assert receipt["preset_digest"] == second["preset_digest"]
        assert receipt["preset_ref"] == {
            "preset_id": second["preset_id"], "version": second["preset_version"],
        }
        status, replay = request("activate_paper_preset", activation_request)
        assert status == 200
        assert replay == receipt
        assert application.preset_activation_receipt(
            "preset-http-activate-1"
        )["task_key"] == receipt["task_key"]
        assert application._runtime._ledger.snapshot() == ledger_before

        status, state = request()
        assert status == 200
        pending = state["strategy_workspace"]["executable_presets"]["pending_reference"]
        assert pending["preset_digest"] == second["preset_digest"]
        assert pending["task_key"] == receipt["task_key"]
        assert state["strategy_workspace"]["executable_presets"]["active_reference"] is None
        assert bootstrap.account_configuration()["configuration"]["digest"] == _configuration["digest"]

        events = owner_workbench.strategy_store.list_preset_events(
            preset_id=second["preset_id"],
            expected_account_id=application.spec.account_id,
        )
        event_types = [item["event"]["event_type"] for item in events]
        assert "PRESET_CREATED" in event_types
        assert "PRESET_EDITED" in event_types
        assert "ACTIVATION_RECEIPT" in event_types
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=5)
        bootstrap.close()
        lease.close()


def test_bootstrap_http_all_market_risk_cadence_preset_binds_next_round_and_replays(
    tmp_path, monkeypatch,
):
    from datetime import datetime, timedelta, timezone

    import aq_next.paper_account_config as account_config
    import aq_next.paper_application as paper_application_module
    from aq_next.data.eastmoney_catalog import (
        EastmoneyAshareDirectoryProvider,
        PROVIDER_ID as EASTMONEY_DIRECTORY_PROVIDER_ID,
    )
    from aq_next.paper_account_config import _interval_run_times, _symbols_digest, derive_account_request
    from aq_next.paper_profile import policy_binding_digest
    from aq_next.paper_runtime_resources import build_product_runtime_resources
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.paper_scheduler import BoundedClock
    from aq_next.runtime import ApplicationRuntimeError
    from test_paper_account_config_v6_static import _minimal6
    from test_paper_application import _Clock

    # Activate before the first 10:00 slot, then advance the controlled trusted
    # clock to that slot so the 30-minute successor cadence is observable as
    # 10:30 immediately after consumption.
    now = datetime(2026, 10, 5, 1, 45, tzinfo=timezone.utc)
    row = {
        "f12": "600000",
        "f13": 1,
        "f14": "Controlled Shanghai A-share",
        "f2": "10.25",
        "f6": "1000",
        "f124": int(now.timestamp()),
    }

    def fetch_directory_page(_params):
        return {"data": {"total": 1, "diff": [row]}}

    directory_provider = EastmoneyAshareDirectoryProvider(
        fetch_page=fetch_directory_page,
        clock=lambda: now,
        page_size=100,
        max_symbols=10_000,
        monotonic=lambda: 100.0,
    )
    profile = tmp_path / "preset-http-all-market-profile"
    profile.mkdir()
    monkeypatch.setattr(account_config, "validate_config4_current_bindings", lambda *_a, **_k: None)
    lease = ProfileLease.acquire(profile)

    def resource_factory(profile_dir, configuration, *, profile_lease):
        return build_product_runtime_resources(
            profile_dir,
            configuration,
            profile_lease=profile_lease,
            paper_provider_factories=(),
            spot_directory_provider_factory=lambda: None,
        )

    bootstrap = create_bootstrap_application(
        profile,
        lease,
        resource_factory=resource_factory,
        catalog_provider_factory=lambda: directory_provider,
    )
    server = None
    thread = None
    try:
        setup_workbench = bootstrap_workbench_for(bootstrap)
        initialized = setup_workbench.execute(
            "initialize_account",
            {"command_key": "preset-http-all-market-initialize", "initial_cash": "100000.00"},
        )
        directory = bootstrap.fetch_all_market_directory()
        symbols = [item.symbol for item in directory.rows]
        assert symbols == ["600000.SH"]
        catalog_binding = {
            "schema": directory.schema,
            "provider_id": EASTMONEY_DIRECTORY_PROVIDER_ID,
            "market": directory.market,
            "observed_at": directory.observed_at,
            "catalog_digest": directory.digest,
            "symbols_digest": _symbols_digest(symbols),
            "reported_total": directory.reported_total,
            "retrieved_count": directory.retrieved_count,
            "eligible_count": directory.eligible_count,
        }
        minimal = _minimal6()
        minimal.update({
            "symbols": symbols,
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "catalog_binding": catalog_binding,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
        })
        configuration_request = derive_account_request(
            minimal,
            account_id=initialized["account_id"],
            initial_cash=initialized["initial_cash"],
        )
        bootstrap.issue_derived_configuration(configuration_request)
        configuration = bootstrap.configure_account(
            command_key="preset-http-all-market-configure",
            configuration=configuration_request,
        )
        assembled = setup_workbench.execute(
            "assemble_account",
            {"command_key": "preset-http-all-market-assemble"},
        )
        assert assembled["status"] == "ASSEMBLED"
        assert assembled["configuration_digest"] == configuration["digest"]
        assert configuration["universe_mode"] == "ALL_MARKET"
        assert configuration["catalog_binding"] == catalog_binding
        assert configuration["max_position_lots"] == 2
        assert configuration["max_cash_fraction"] == "0.30"
        assert configuration["research_interval_minutes"] == 15

        monkeypatch.setattr(_Clock, "value", "2026-10-05T10:00:00+08:00")

        # Keep the real trusted-clock owner and its exact runtime type. Control
        # its NTP offset and UTC anchor so the test stays off external time
        # services and runs on the configured 2026-10-05 trading day.
        monkeypatch.setattr(
            runtime_resources.WindowsNtpClock,
            "_probe_offset",
            lambda _self, *, attempts: 0.0,
        )
        monkeypatch.setattr(
            runtime_resources.WindowsNtpClock,
            "_sample_anchor",
            lambda self, _offset: (self._monotonic(), now),
        )
        original_open = paper_application_module.open_assembled_paper_application

        def open_without_scheduler_worker(**kwargs):
            # Keep the original Scheduler's 10:00 task due and unclaimed for
            # the explicit HTTP confirmation below.
            kwargs["auto_tick"] = False
            return original_open(**kwargs)

        monkeypatch.setattr(
            paper_application_module,
            "open_assembled_paper_application",
            open_without_scheduler_worker,
        )
        opened = bootstrap.open_paper_application(command_key="preset-http-all-market-open")
        assert opened["host_origin"] == "OPENED_NOW"
        bootstrap.bind_execution_policy(command_key="preset-http-all-market-bind")
        application = bootstrap.paper_application
        assert application is not None
        assert application.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/6"
        assert application.spec.universe_mode == "ALL_MARKET"
        assert application.spec.symbols == ("600000.SH",)
        assert type(bootstrap._paper_resources) is PaperRuntimeResources

        # Publish the repository's established SOURCE_WIRING_ONLY test
        # capability. This fixture has no model credential or external
        # provider; qualification does not claim product readiness. The
        # original Application resolver and Scheduler remain unpatched below.
        qualification_owner = bootstrap._paper_resources._runtime_qualification_owner
        qualification_rows = (qualification._verified(
            "controlled.preset_http_risk_cadence",
            {"scope": "SOURCE_WIRING_ONLY"},
        ),)
        monkeypatch.setattr(
            qualification_owner, "_collect", lambda **_kwargs: qualification_rows,
        )
        qualification_owner._generation = 1
        capability = qualification.PaperRuntimeQualifiedCapability(
            owner=qualification_owner,
            lease=lease,
            generation=qualification_owner._generation,
            binding_digest=qualification_owner._binding_digest(
                json.loads(qualification_owner._configuration_json),
            ),
            evidence_digest=digest([
                row.as_dict() for row in qualification_rows
            ]),
            _token=qualification._CAPABILITY_TOKEN,
        )
        qualification_owner._published = capability
        monkeypatch.setattr(
            qualification_owner, "publish", lambda **_kwargs: capability,
        )
        qualified = application.qualify_runtime()
        assert qualified["state"] == "QUALIFIED", qualified
        assert application.status()["status"] == "READY", application.status()
        bootstrap.control_paper_application(
            command_key="preset-http-all-market-resume", action="RESUME",
        )
        scheduler_verified = application._scheduler._read_verified()
        scheduler_state = scheduler_verified["state"]
        active_manifest = scheduler_verified["manifests"][(
            scheduler_state["schedule_id"], scheduler_state["manifest_version"],
        )][0]
        not_before = application._scheduler._not_before
        assert not_before is not None
        due_slot = next(
            datetime.fromisoformat(
                f"{not_before.date().isoformat()}T{run_time}+08:00"
            )
            for run_time in sorted(active_manifest.run_times)
            if datetime.fromisoformat(
                f"{not_before.date().isoformat()}T{run_time}+08:00"
            ) >= not_before
        )
        clock_owner = application._runtime._ledger.clock
        assert type(clock_owner) is runtime_resources.WindowsNtpClock
        # ALL_MARKET/LAYERED activation starts after its bounded clock reading.
        # Advance this controlled NTP sample to the next actual schedule slot,
        # leaving the owner's lateness and monotonicity guards active.
        clock_owner._sampled_at_utc = due_slot.astimezone(timezone.utc)
        next_target = dict(application.inspect_preset_activation_target())
        assert next_target["task_key"]

        bootstrap_workbench = bootstrap_workbench_for(bootstrap)
        owner_workbench = bootstrap_workbench._workbench_for_current_state()
        assert owner_workbench._profile_lease is lease
        assert owner_workbench.strategy_store._profile_lease is lease
        assert owner_workbench.application is application
        preset_service = owner_workbench._paper_preset_service()
        assert preset_service._application is application
        assert preset_service._workspace is owner_workbench.strategy_store
        assert application._paper_preset_service is preset_service

        server = ThreadingHTTPServer(
            ("127.0.0.1", 0), handler_for_bootstrap(bootstrap),
        )
        server.daemon_threads = True
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        root = f"http://127.0.0.1:{server.server_port}"
        with urlopen(root + "/js/terminal.js", timeout=5) as response:
            token_match = re.match(
                r"window\.__AQN_TOKEN=(.*?);",
                response.read().decode("utf-8"),
            )
        assert token_match is not None
        token = json.loads(token_match.group(1))

        def request(action=None, payload=None):
            if action is None:
                request_value = Request(root + "/api/workbench")
            else:
                request_value = Request(
                    root + "/api/workbench/" + action,
                    data=json.dumps(payload or {}).encode("utf-8"),
                    headers={
                        "Content-Type": "application/json",
                        "X-AQN-CSRF": token,
                    },
                )
            try:
                with urlopen(request_value, timeout=15) as response:
                    return response.status, json.loads(response.read().decode("utf-8"))
            except HTTPError as exc:
                body = json.loads(exc.read().decode("utf-8"))
                raise AssertionError(f"HTTP {exc.code}: {body}") from exc

        status, state = request()
        assert status == 200
        projection = state["strategy_workspace"]["executable_presets"]
        assert projection["versions"] == []
        assert projection["blockers"] == []

        status, preset = request(
            "create_paper_preset",
            {
                "command_key": "preset-http-all-market-create",
                "title": "All-market risk and cadence",
                "changes": {
                    "risk_envelope": {
                        "max_position_lots": 3,
                        "max_cash_fraction": "0.25",
                    },
                    "research_interval_minutes": 30,
                },
            },
        )
        assert status == 200
        assert preset["preset_version"] == 1
        assert preset["state"] == "DRAFT"
        assert preset["typed_configuration"]["max_position_lots"] == 3
        assert preset["typed_configuration"]["max_cash_fraction"] == "0.25"
        assert preset["typed_configuration"]["research_interval_minutes"] == 30

        ledger_before = application._runtime._ledger.snapshot()
        status, preview = request(
            "preview_paper_preset_activation",
            {"preset_digest": preset["preset_digest"]},
        )
        assert status == 200
        assert preview["state"] == "PREVIEW_AVAILABLE"
        assert preview["preview_ref"]
        assert preview["blockers"] == []
        assert preview["qualification"]["state"] == "ADMISSIBLE"
        assert preview["qualification"]["broker_capability"] is False
        assert preview["qualification"]["live_capability"] is False
        base_schedule = configuration["schedule"]
        expected_run_times = sorted(
            set(_interval_run_times(30)) | {"09:15:00", "14:57:00", "15:05:00"}
        )
        assert preview["diff"] == {
            "max_position_lots": {
                "before": {"present": True, "value": 2},
                "after": {"present": True, "value": 3},
            },
            "max_cash_fraction": {
                "before": {"present": True, "value": "0.30"},
                "after": {"present": True, "value": "0.25"},
            },
            "research_interval_minutes": {
                "before": {"present": True, "value": 15},
                "after": {"present": True, "value": 30},
            },
            "schedule": {
                "before": {
                    "version": base_schedule["version"],
                    "run_times": base_schedule["run_times"],
                },
                "after": {
                    "version": base_schedule["version"] + 1,
                    "run_times": expected_run_times,
                },
            },
        }
        assert application._runtime._ledger.snapshot() == ledger_before
        target_before_confirmation = dict(application.inspect_preset_activation_target())
        assert target_before_confirmation["expected_head"] == next_target["expected_head"]
        assert target_before_confirmation["task_key"] == next_target["task_key"]

        activation_request = {
            "command_key": "preset-http-all-market-confirm",
            "preview_ref": preview["preview_ref"],
        }
        status, receipt = request("activate_paper_preset", activation_request)
        assert status == 200
        assert receipt["task_key"] == next_target["task_key"]
        assert receipt["preset_ref"] == {
            "preset_id": preset["preset_id"], "version": preset["preset_version"],
        }
        assert receipt["preset_digest"].removeprefix("sha256:") == preset["preset_digest"].removeprefix("sha256:")

        # The original Scheduler projects the reserved next task binding; the
        # original Application resolves that binding to the full target CONFIG/6.
        verified = application._scheduler._read_verified()
        scheduler_binding = application._scheduler._preset_binding_for_task(
            verified, next_target,
        )
        assert scheduler_binding is not None
        assert scheduler_binding["task_key"] == next_target["task_key"]
        assert scheduler_binding["preset_digest"] == preset["preset_digest"].removeprefix("sha256:")
        resolved = application._resolve_preset_configuration(scheduler_binding)
        target_configuration = resolved["configuration"]
        assert resolved["configuration_digest"] == scheduler_binding["configuration_digest"]
        assert target_configuration["max_position_lots"] == 3
        assert target_configuration["max_cash_fraction"] == "0.25"
        assert target_configuration["research_interval_minutes"] == 30
        assert target_configuration["schedule"]["version"] == base_schedule["version"] + 1
        assert target_configuration["schedule"]["run_times"] == expected_run_times
        assert target_configuration["policy_digest"] != configuration["policy_digest"]
        assert target_configuration["policy_digest"] == policy_binding_digest(
            target_configuration["execution_bundle"]["policy_manifest"]
        )

        status, replay = request("activate_paper_preset", activation_request)
        assert status == 200
        assert replay == receipt
        assert dict(application.preset_activation_receipt(
            "preset-http-all-market-confirm"
        )) == {**receipt, "state": "PENDING"}
        assert application._runtime._ledger.snapshot() == ledger_before

        status, state = request()
        assert status == 200
        pending = state["strategy_workspace"]["executable_presets"]["pending_reference"]
        assert pending["preset_digest"] == preset["preset_digest"]
        assert pending["task_key"] == receipt["task_key"]
        assert state["strategy_workspace"]["executable_presets"]["active_reference"] is None
        assert bootstrap.account_configuration()["configuration"]["digest"] == configuration["digest"]

        events = owner_workbench.strategy_store.list_preset_events(
            preset_id=preset["preset_id"],
            expected_account_id=application.spec.account_id,
        )
        event_types = [item["event"]["event_type"] for item in events]
        assert "PRESET_CREATED" in event_types
        assert "QUALIFICATION_RECORDED" in event_types
        assert "ACTIVATION_RECEIPT" in event_types

        ledger_before_consumption = application._runtime._ledger.snapshot()
        original_policy_bindings = dict(ledger_before_consumption["policy_bindings"])
        target_policy_id = target_configuration["policy_id"]
        assert target_policy_id != configuration["policy_id"]
        assert target_policy_id not in original_policy_bindings

        # Guard against external research. This controlled catalog has no
        # issued ALL_MARKET source rights, so the original App scope owner
        # should stop at WAITING_MARKET_DATA after the real preset execution-
        # spec resolver binds its target policy.
        controlled_research_calls = []

        def suppress_external_research(
            _snapshot, *, task_id, expires_at, symbols, mode,
            bounded_not_before=None, bounded_not_after=None,
            preset_activation_binding=None,
        ):
            controlled_research_calls.append({
                "task_id": task_id,
                "symbols": tuple(symbols),
                "mode": mode,
                "expires_at": expires_at,
                "bounded_not_before": bounded_not_before,
                "bounded_not_after": bounded_not_after,
                "preset_activation_binding": dict(preset_activation_binding or {}),
            })
            raise ApplicationRuntimeError(
                "CONTROLLED_TEST_RESEARCH_SUPPRESSED",
                "the HTTP integration test does not call an external research provider",
            )

        monkeypatch.setattr(
            application._runtime, "research_snapshot", suppress_external_research,
        )
        clock_reading = application._runtime._ledger.clock()
        consumed = application.tick(BoundedClock(
            clock_reading.lower,
            clock_reading.upper,
            clock_reading.origin,
            trusted=True,
        ))
        assert controlled_research_calls == []
        assert consumed["status"] == "SKIPPED"
        assert consumed["task_key"] == receipt["task_key"]
        assert consumed["outcome"]["status"] == "SKIPPED"
        assert consumed["outcome"]["skip_reason"] == "WAITING_MARKET_DATA"
        assert consumed["outcome"]["research_scope"]["reason_code"] == "WAITING_MARKET_DATA"

        ledger_after_consumption = application._runtime._ledger.snapshot()
        assert all(
            ledger_after_consumption["policy_bindings"].get(policy_id) == binding
            for policy_id, binding in original_policy_bindings.items()
        )
        assert target_policy_id in ledger_after_consumption["policy_bindings"]
        target_manifest_body = json.loads(
            ledger_after_consumption["policy_bindings"][target_policy_id]
        )
        assert policy_binding_digest(target_manifest_body) == target_configuration["policy_digest"]

        scheduler_verified = application._scheduler._read_verified()
        scheduler_state = scheduler_verified["state"]
        effective_manifest = scheduler_verified["manifests"][(
            scheduler_state["schedule_id"], scheduler_state["manifest_version"],
        )][0]
        assert scheduler_state["manifest_version"] == target_configuration["schedule"]["version"]
        assert tuple(effective_manifest.run_times) == tuple(expected_run_times)
        expected_next_run_at = (
            datetime.fromisoformat(next_target["scheduled_for"]) + timedelta(minutes=30)
        )
        assert datetime.fromisoformat(scheduler_state["next_run_at"]) == expected_next_run_at
        consumed_task = scheduler_verified["tasks"][receipt["task_key"]]
        assert consumed_task["status"] == "SKIPPED"
        assert consumed_task["preset_activation_binding"]["configuration_digest"] == (
            scheduler_binding["configuration_digest"]
        )
        assert application.preset_activation_receipt(
            "preset-http-all-market-confirm"
        )["state"] == "ACTIVE"
        assert application._runtime._ledger.snapshot()["policy_bindings"] == (
            ledger_after_consumption["policy_bindings"]
        )
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=5)
        bootstrap.close()
        lease.close()
