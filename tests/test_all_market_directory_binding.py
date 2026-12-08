from __future__ import annotations

from datetime import datetime, timezone
import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


NOW = datetime(2026, 9, 25, 5, 0, tzinfo=timezone.utc)
STALE_EPOCH = int(datetime(2026, 9, 24, 5, 0, tzinfo=timezone.utc).timestamp())


def _row(code: str) -> dict[str, object]:
    return {
        "f12": code,
        "f13": 0,
        "f14": f"Fixture {code}",
        "f2": "10.25",
        "f6": "1000",
        "f124": STALE_EPOCH,
    }


def _provider(rows: list[dict[str, object]], *, page_size: int = 100, total: int | None = None):
    from io import BytesIO

    from openpyxl import Workbook

    from aq_next.data.official_ashare_directory import OfficialAshareDirectoryProvider

    sh_groups: dict[str, list[dict[str, object]]] = {
        "SH_MAIN_A": [], "SH_STAR_A": [],
    }
    sz_rows: list[dict[str, object]] = []
    for source_row in rows:
        code = source_row["f12"]
        market = source_row["f13"]
        name = source_row["f14"]
        if market == 1 and code.startswith(("600", "601", "603", "605", "606")):
            sh_groups["SH_MAIN_A"].append({
                "A_STOCK_CODE": code, "SEC_NAME_CN": name,
                "LIST_DATE": "2000-01-01", "PRODUCT_STATUS": "TEST_ONLY",
            })
        elif market == 1 and code.startswith(("688", "689")):
            sh_groups["SH_STAR_A"].append({
                "A_STOCK_CODE": code, "SEC_NAME_CN": name,
                "LIST_DATE": "2000-01-01", "PRODUCT_STATUS": "TEST_ONLY",
            })
        else:
            sz_rows.append({
                "板块": "创业板" if code.startswith(("300", "301", "302")) else "主板",
                "A股代码": code, "A股简称": name,
                "A股上市日期": "2000-01-01", "产品状态": "TEST_ONLY",
                "退市日期": None,
            })

    # Keep all three controlled official partitions present. These young rows
    # are observed but excluded from the issued universe by the 12-month rule.
    if not sh_groups["SH_MAIN_A"]:
        sh_groups["SH_MAIN_A"].append({
            "A_STOCK_CODE": "600999", "SEC_NAME_CN": "TEST_ONLY young SH main",
            "LIST_DATE": "2026-09-01", "PRODUCT_STATUS": "TEST_ONLY",
        })
    if not sh_groups["SH_STAR_A"]:
        sh_groups["SH_STAR_A"].append({
            "A_STOCK_CODE": "688999", "SEC_NAME_CN": "TEST_ONLY young SH STAR",
            "LIST_DATE": "2026-09-01", "PRODUCT_STATUS": "TEST_ONLY",
        })

    workbook = Workbook()
    sheet = workbook.active
    headers = ["板块", "A股代码", "A股简称", "A股上市日期", "产品状态", "退市日期"]
    sheet.append(headers)
    for row in sz_rows:
        sheet.append([row.get(header) for header in headers])
    output = BytesIO()
    workbook.save(output)
    xlsx = output.getvalue()

    def fetch_sh(partition_id: str, page: int, requested_size: int, _timeout: float):
        source_rows = sh_groups[partition_id]
        reported = len(source_rows)
        if partition_id == "SH_MAIN_A" and total is not None and total != len(rows):
            reported = total
        page_count = (reported + requested_size - 1) // requested_size
        start = (page - 1) * requested_size
        return {
            "result": source_rows[start:start + requested_size],
            "pageHelp": {
                "total": reported, "pageCount": page_count,
                "pageSize": requested_size, "pageNo": page,
            },
        }

    return OfficialAshareDirectoryProvider(
        page_size=page_size, clock=lambda: NOW, monotonic=lambda: 100.0,
        sh_page_fetcher=fetch_sh, sz_xlsx_fetcher=lambda _timeout: xlsx,
    )


def _bse_provider():
    import json

    from aq_next.data.eastmoney_bse_directory import EastmoneyBseDirectoryProvider

    def page_fetcher(_page: int, _size: int, _timeout: float) -> bytes:
        return json.dumps({"rc": 0, "data": {"total": 1, "diff": [{
            "f12": "920992", "f13": 0, "f14": "TEST_ONLY young BSE member",
        }]}}).encode("utf-8")

    def metadata_fetcher(_code: str, _timeout: float) -> bytes:
        return json.dumps({"rc": 0, "data": {
            "f57": "920992", "f58": "TEST_ONLY young BSE member", "f189": 20260601,
        }}).encode("utf-8")

    return EastmoneyBseDirectoryProvider(
        page_fetcher=page_fetcher, metadata_fetcher=metadata_fetcher,
        clock=lambda: NOW, monotonic=lambda: 100.0, page_size=1,
    )


def _four_board_provider(
    profile: Path, profile_lease, official_provider, *,
    minimum_listing_calendar_months: int, listing_age_reference_day=None,
):
    from aq_next.data.four_board_directory import FourBoardDirectoryProvider
    from aq_next.data.source_settings import DataSourceSettings

    return FourBoardDirectoryProvider(
        settings=DataSourceSettings(profile, profile_lease=profile_lease),
        official_provider=official_provider, bse_provider=_bse_provider(),
        minimum_listing_calendar_months=minimum_listing_calendar_months,
        listing_age_reference_day=listing_age_reference_day,
        clock=lambda: NOW,
    )


def _open_bootstrap(
    profile: Path, *, provider_factory=None, resource_factory=None,
    calendar_factory=None,
):
    from aq_next.paper_bootstrap import create_bootstrap_application

    profile.mkdir(parents=True, exist_ok=True)
    lease = _lease_support.at(profile)
    directory_factory = None
    if provider_factory is not None:
        def directory_factory(
            *, minimum_listing_calendar_months: int,
            listing_age_reference_day=None,
        ):
            return _four_board_provider(
                profile, lease, provider_factory(),
                minimum_listing_calendar_months=minimum_listing_calendar_months,
                listing_age_reference_day=listing_age_reference_day,
            )
    try:
        bootstrap = create_bootstrap_application(
            profile, lease, catalog_provider_factory=directory_factory,
            resource_factory=resource_factory,
            calendar_producer_factory=calendar_factory,
        )
    except BaseException:
        lease.close()
        raise
    from aq_next.paper_bootstrap import bootstrap_workbench_for

    return bootstrap, bootstrap_workbench_for(bootstrap), lease


def _minimal() -> dict[str, object]:
    return {
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
        "model_name": "quick-model",
        "trading_days": ["2026-09-28", "2026-09-29"],
    }


def _initialize(workbench) -> None:
    workbench.execute(
        "initialize_account", {"command_key": "all-market-init-1", "initial_cash": "100000.00"}
    )
    from aq_next.providers.settings import LLMSettingsStore

    LLMSettingsStore(workbench.application.profile_dir, profile_lease=_lease_support.at(workbench.application.profile_dir)).save({
        "provider_type": "openai-compatible",
        "base_url": "https://api.example.invalid/v1",
        "quick_model": "quick-model",
        "deep_model": "deep-model",
        "deployment": "USER_CONFIGURED_REMOTE",
        "enabled": True,
        "display_name": "Offline fixture",
        "api_key": "sk-test-not-a-real-credential",
    })


def _write_profile(profile: Path, spec) -> None:
    from aq_next.paper_profile import (
        SCHEMA,
        calendar_binding_digest,
        policy_binding_digest,
        profile_binding,
    )

    body = {
        "schema": SCHEMA,
        "profile_id": "all-market-test-profile@1",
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
        "universe_mode": spec.universe_mode,
        "research_mode": spec.research_mode,
        "catalog_binding": spec.catalog_binding.body(),
    }
    if spec.research_interval_minutes is not None:
        body["research_interval_minutes"] = spec.research_interval_minutes
    if spec.market_observation_interval_seconds is not None:
        body["market_observation_interval_seconds"] = spec.market_observation_interval_seconds
    (profile / "paper-profile.json").write_text(
        json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )


def test_server_derived_129_member_directory_configures_and_reopens_same_binding(tmp_path):
    from aq_next.paper_account_assembly import inspect_account_assembly
    from aq_next.paper_application import _validate_spec, spec_from_account_configuration
    from aq_next.paper_bootstrap import BootstrapApplicationError

    rows = [_row(f"{number:06d}") for number in range(1, 130)]
    provider = _provider(rows, page_size=100)
    profile = tmp_path / "profile"

    def unconnected_resources(profile_dir, _configuration, *, profile_lease):
        from aq_next.data.snapshots import SnapshotStore
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        return PaperRuntimeResources(
            snapshot_store=SnapshotStore(
                profile_dir / "imports", profile_lease=profile_lease,
            ),
            budget_client=object(), ledger_clock=lambda: None,
            research_clock=lambda: NOW,
            snapshot_resolver=lambda *_args: pytest.fail(
                "unconnected runtime must not resolve snapshots"
            ),
        )

    bootstrap, workbench, lease = _open_bootstrap(
        profile, provider_factory=lambda: provider,
        resource_factory=unconnected_resources,
    )
    try:
        _initialize(workbench)
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )
        configuration = derived["configuration"]
        assert derived["status"] == "DERIVED"
        assert len(configuration["symbols"]) == 129
        assert configuration["catalog_binding"]["reported_total"] == 132
        assert configuration["catalog_binding"]["eligible_count"] == 129
        # Stale quote timestamps do not erase separately fetched membership.
        assert configuration["catalog_binding"]["observed_at"] == "2026-09-25T05:00:00Z"

        workbench.execute("configure_account", {
            "command_key": "all-market-config-1",
            "configuration": configuration,
        })
        assembled = workbench.execute(
            "assemble_account", {"command_key": "all-market-assemble-1"}
        )
        assert assembled["status"] == "ASSEMBLED"
        assert inspect_account_assembly(profile)["status"] == "ASSEMBLED"
        with pytest.raises(BootstrapApplicationError) as not_ready:
            workbench.execute("open_paper_application", {
                "command_key": "all-market-open-1",
            })
        assert not_ready.value.code == "ALL_MARKET_RUNTIME_NOT_CONNECTED"

        saved = bootstrap.account_configuration()["configuration"]
        assert saved["symbols"] == configuration["symbols"]
        assert saved["catalog_binding"] == configuration["catalog_binding"]
        spec = spec_from_account_configuration(
            saved,
            model_grant_id=saved["model_grant_id"],
            model_grant_version=saved["model_grant_version"],
            model_account_id=saved["model_account_id"],
            model_name=saved["model_name"],
            model_provider_id=saved["model_provider_id"],
        )
        _validate_spec(spec)
        assert spec.universe_mode == "ALL_MARKET"
        assert len(spec.policy.rules) == 129
        from aq_next.paper_profile import policy_binding_digest
        assert policy_binding_digest(spec.policy.manifest()) == saved["policy_digest"]

        _write_profile(profile, spec)
        from aq_next.paper_profile import load_paper_profile
        from aq_next.paper_application import _validated_configuration

        manifest = load_paper_profile(lease)
        assert manifest.universe_mode == "ALL_MARKET"
        assert len(manifest.symbols) == 129
        assert _validated_configuration(lease, spec).catalog_binding == spec.catalog_binding

        # Simulate the original recovery source: the already initialized Paper
        # ledger carries the exact policy/calendar manifest. Repair must retain
        # the saved directory identity from the config file while rebuilding
        # the ordinary policy binding from ledger state.
        from aq_next.persistence.ledger import PaperLedgerStore

        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
            policies={spec.policy.policy_id: spec.policy},
            calendars={spec.calendar_id: spec.calendar_days},
        )
        ledger_state = ledger.snapshot()
        ledger.bind_execution_policy(
            "all-market-ledger-bind-1",
            ledger_state["version"],
            policy=spec.policy,
            calendar_id=spec.calendar_id,
            calendar_days=spec.calendar_days,
        )
        repaired = bootstrap.repair_account_configuration(
            command_key="all-market-repair-1"
        )
        assert repaired["universe_mode"] == "ALL_MARKET"
        assert repaired["research_mode"] == "LAYERED"
        assert repaired["catalog_binding"] == configuration["catalog_binding"]
        assert repaired["symbols"] == configuration["symbols"]
    finally:
        bootstrap.close()
        lease.close()


def test_new_all_market_setup_derives_default_cadence_and_calendar_server_side(tmp_path):
    from datetime import timedelta
    from aq_next.data.trading_calendar import (
        GRADE_SYNTHETIC_TEST,
        TradingCalendar,
        TradingCalendarProducer,
        content_version_of,
    )

    calendar_days: list[str] = []
    calendar_status_calls: list[int] = []

    def calendar_factory(
        profile, *, profile_lease, minimum_listing_calendar_months=None,
        listing_age_reference_day=None,
    ):
        selected_listing_months = (
            12 if minimum_listing_calendar_months is None
            else minimum_listing_calendar_months
        )
        directory_provider = _four_board_provider(
            profile, profile_lease, _provider([_row("000001")]),
            minimum_listing_calendar_months=selected_listing_months,
            listing_age_reference_day=listing_age_reference_day,
        )
        producer = TradingCalendarProducer(
            profile,
            profile_lease=profile_lease,
            calendar_id="CONTROLLED-CALENDAR",
            source="CONTROLLED_TEST_FIXTURE",
            fetch=lambda: pytest.fail("controlled calendar must stay offline"),
            directory_provider=directory_provider,
        )

        def upcoming(*, as_of, horizon):
            current = as_of.date()
            while len(calendar_days) < horizon:
                if current.weekday() < 5:
                    calendar_days.append(current.isoformat())
                current += timedelta(days=1)
            rows = tuple(calendar_days)
            calendar = TradingCalendar(
                market="CN", calendar_id="CONTROLLED-CALENDAR",
                source="CONTROLLED_TEST_FIXTURE", source_grade=GRADE_SYNTHETIC_TEST,
                coverage_start=rows[0], coverage_end=rows[-1],
                acquired_at="2026-09-26T09:00:00+08:00",
                content_version=content_version_of(rows), days=rows,
            )
            producer._write_cache(calendar)
            return calendar, rows[:horizon]

        def status():
            calendar_status_calls.append(1)
            return {
                "status": "CACHED", "source": "CONTROLLED_TEST_FIXTURE",
                "source_grade": GRADE_SYNTHETIC_TEST,
                "coverage_start": calendar_days[0], "coverage_end": calendar_days[-1],
                "next_trading_day": calendar_days[0],
            }

        producer.upcoming = upcoming
        producer.status = status
        return producer

    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(
        profile, provider_factory=lambda: _provider([_row("000001")]),
        calendar_factory=calendar_factory,
    )
    try:
        _initialize(workbench)
        minimal = {
            "universe_mode": "ALL_MARKET", "research_mode": "LAYERED",
            "model_name": "quick-model", "max_cash_fraction": "0.20",
            "max_position_lots": 1, "clock_binding_id": "PAPER-DEFAULT-CLOCK",
        }
        original = copy.deepcopy(minimal)
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": minimal}
        )
        configuration = derived["configuration"]
        assert minimal == original, "defaults must not mutate the submitted mapping"
        assert configuration["strategy_version"] == "paper-default@1"
        assert configuration["model_provider_id"] == "USER_CONFIGURED_OPENAI_COMPATIBLE"
        assert configuration["research_interval_minutes"] == 15
        assert configuration["market_observation_interval_seconds"] == 60
        assert configuration["clock_binding_id"] == "PAPER-DEFAULT-CLOCK"
        run_times = configuration["schedule"]["run_times"]
        assert len(run_times) == 16
        assert run_times[0] == "09:30:00" and run_times[-1] == "14:45:00"
        assert all(not ("11:30:00" <= value < "13:00:00") for value in run_times)
        assert configuration["schedule"]["trading_days"] == calendar_days[:20]
        assert derived["calendar_provenance"]["source"] == "CONTROLLED_TEST_FIXTURE"
        projected = workbench.status()["trading_calendar"]
        assert projected["source"] == "CONTROLLED_TEST_FIXTURE"
        assert projected["source_grade"] == GRADE_SYNTHETIC_TEST
        assert calendar_status_calls == [1]
        workbench.execute("configure_account", {
            "command_key": "all-market-default-cadence-configure",
            "configuration": configuration,
        })
        assembled = workbench.execute(
            "assemble_account", {"command_key": "all-market-default-cadence-assemble"}
        )
        assert assembled["status"] == "ASSEMBLED"
        saved = bootstrap.account_configuration()["configuration"]
        assert saved["research_interval_minutes"] == 15
        assert saved["market_observation_interval_seconds"] == 60
    finally:
        bootstrap.close()
        lease.close()


def test_all_market_configure_requires_this_application_derived_payload(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    rows = [_row("000001")]
    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(profile, provider_factory=lambda: _provider(rows))
    try:
        _initialize(workbench)
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("configure_account", {
                "command_key": "all-market-config-1",
                "configuration": {"universe_mode": "ALL_MARKET"},
            })
        assert failure.value.code == "ACCOUNT_CONFIGURATION_NOT_ISSUED"
        assert bootstrap.account_configuration()["status"] == "UNCONFIGURED"
    finally:
        bootstrap.close()
        lease.close()


def test_server_issued_all_market_spec_selects_v2_on_create_and_bootstrap_reopen(tmp_path, monkeypatch):
    """The saved server-issued mode, not a caller flag, selects runtime v2."""
    import subprocess
    from aq_next import paper_runtime_resources
    from aq_next.paper_runtime_resources import (
        WindowsNtpClock,
        build_product_runtime_resources,
    )
    from aq_next.paper_bootstrap import BootstrapApplicationError

    rows = [_row("000001")]
    profile = tmp_path / "profile"

    if paper_runtime_resources.os.name != "nt":
        pytest.skip("WindowsNtpClock is a Windows-only provider")
    probe_commands = []

    def fake_ntp_probe(command, **kwargs):
        probe_commands.append((command, kwargs))
        return subprocess.CompletedProcess(
            args=command, returncode=0,
            stdout=b"14:40:00, +0.125s\n", stderr=b"",
        )

    monkeypatch.setattr(paper_runtime_resources.subprocess, "run", fake_ntp_probe)
    constructed_resources = []

    def resources(profile_dir, configuration, *, profile_lease):
        built = build_product_runtime_resources(
            profile_dir,
            configuration, profile_lease=profile_lease,
            paper_provider_factories=(),
            spot_directory_provider_factory=lambda: None,
        )
        constructed_resources.append(built)
        return built

    bootstrap, workbench, lease = _open_bootstrap(
        profile,
        provider_factory=lambda: _provider(rows),
        resource_factory=resources,
    )
    try:
        _initialize(workbench)
        configuration = workbench.execute(
            "derive_account_configuration", {"minimal": {
                **_minimal(),
                "clock_binding_id": "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1",
            }}
        )["configuration"]
        assert configuration["clock_binding_id"] == "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"
        workbench.execute("configure_account", {
            "command_key": "v2-config-1", "configuration": configuration,
        })
        workbench.execute("assemble_account", {"command_key": "v2-assemble-1"})
        opened = workbench.execute(
            "open_paper_application", {"command_key": "v2-open-1"}
        )
        assert opened["host_origin"] == "OPENED_NOW"
        assert bootstrap.paper_application.spec.universe_mode == "ALL_MARKET"
        assert bootstrap.paper_application.spec.research_mode == "LAYERED"
        assert bootstrap.paper_application.spec.clock_binding_id == "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"
        assert bootstrap.paper_application._runtime._decision_schema_version == 2
        application = bootstrap.paper_application
        clock = application._runtime._ledger.clock
        assert type(clock) is WindowsNtpClock
        assert clock.provider_id == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert clock.commit_reading().origin == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert clock.status()["provider"] == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert constructed_resources[-1].readiness_capability.clock_evidence == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert application.status()["clock"]["provider"] == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert len(probe_commands) == 1
        assert probe_commands[0][0][2] == "/computer:time.cloudflare.com"
        assert probe_commands[0][1]["shell"] is False
        assert probe_commands[0][1]["timeout"] == 5
        with pytest.raises(BootstrapApplicationError) as changed_clock:
            workbench.execute("configure_account", {
                "command_key": "v2-config-change-clock-1",
                "configuration": {
                    **configuration,
                    "clock_binding_id": "PAPER-DEFAULT-CLOCK",
                },
            })
        assert changed_clock.value.code == "ACCOUNT_CONFIGURATION_NOT_ISSUED"
        assert bootstrap.account_configuration()["configuration"]["clock_binding_id"] == "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"

        bootstrap.close()
        lease.close()
        bootstrap, workbench, lease = _open_bootstrap(
            profile,
            provider_factory=lambda: pytest.fail("reopen must not fetch the directory"),
            resource_factory=resources,
        )
        reopened = workbench.execute(
            "open_paper_application", {"command_key": "v2-open-recover-1"}
        )
        assert reopened["host_origin"] == "OPENED_NOW"
        recovered = bootstrap.paper_application
        assert bootstrap.account_configuration()["configuration"]["clock_binding_id"] == "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"
        assert recovered.spec.clock_binding_id == "PAPER-CLOCK-WINDOWS-NTP-CLOUDFLARE-V1"
        assert recovered._runtime._ledger.clock.provider_id == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert recovered.status()["clock"]["provider"] == "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
        assert len(probe_commands) == 2
        assert all(
            command[0][2] == "/computer:time.cloudflare.com"
            for command in probe_commands
        )
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("action", ["pause", "stop"])
def test_server_issued_layered_control_applies_pause_and_stop_order_policy(tmp_path, action):
    from datetime import timedelta

    from aq_next.data.snapshots import SnapshotStore
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.paper_runtime_resources import (
        PaperRuntimeReadinessCapability,
        PaperRuntimeResources,
        _deferred_model_client,
    )
    from aq_next.paper_scheduler import BoundedClock
    from aq_next.persistence.ledger import ClockReading

    profile = tmp_path / f"profile-{action}"
    point = datetime(2026, 9, 28, 10, 0, tzinfo=timezone(timedelta(hours=8)))

    class Clock:
        def __init__(self):
            self.point = point

        def __call__(self):
            return ClockReading(
                self.point,
                self.point + timedelta(seconds=1),
                "CONTROLLED_D3_CLOCK",
            )

        def research(self):
            return self.point

        def commit_reading(self):
            return self()

    clock = Clock()

    def resources(profile_dir, configuration, *, profile_lease):
        capability = PaperRuntimeReadinessCapability(
            model_ready=True,
            data_ready=True,
            trusted_clock_ready=True,
            model_evidence="CONTROLLED_TEST_MODEL",
            data_evidence="CONTROLLED_TEST_DATA",
            clock_evidence="CONTROLLED_D3_CLOCK",
            paper_fill_ready=True,
            fill_evidence="CONTROLLED_TEST_FILL",
        )
        return PaperRuntimeResources(
            snapshot_store=SnapshotStore(profile_dir / "imports", profile_lease=_lease_support.for_import_dir(profile_dir / 'imports')),
            budget_client=_deferred_model_client(profile_dir, configuration, profile_lease=profile_lease),
            ledger_clock=clock,
            research_clock=clock.research,
            snapshot_resolver=lambda *_args, **_kwargs: pytest.fail("no research snapshot expected"),
            model_ready=True,
            data_ready=True,
            trusted_clock_ready=True,
            paper_fill_ready=True,
            readiness_capability=capability,
            research_scope_resolver=lambda *_args: (
                (), {"scope_status": "WAITING", "reason_code": "WAITING_MARKET_DATA"}
            ),
        )

    bootstrap, workbench, lease = _open_bootstrap(
        profile,
        provider_factory=lambda: _provider([_row("000001")]),
        resource_factory=resources,
    )
    try:
        _initialize(workbench)
        configuration = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        workbench.execute("configure_account", {
            "command_key": f"{action}-config", "configuration": configuration,
        })
        workbench.execute("assemble_account", {"command_key": f"{action}-assemble"})
        started = workbench.execute(
            "start_paper_application", {"command_key": f"{action}-start"}
        )
        assert started["status"] == "STARTED"

        # Install one controlled Scheduler result through the original owner
        # so the subsequent manual order has a persisted Risk round. No model,
        # market source, or fill call is made by this runner.
        application = bootstrap.paper_application
        original_runner = application._scheduler._runner
        try:
            clock.point = point + timedelta(minutes=15)
            application._scheduler._runner = lambda _task: {
                "controlled_source": "ALL_MARKET_CONTROL_ORDER_RISK_ROUND"
            }
            tick = application.tick(BoundedClock(
                clock.point,
                clock.point + timedelta(seconds=1),
                "CONTROLLED_ALL_MARKET_RISK_ROUND",
                trusted=True,
            ))
            assert tick.get("status") == "SUCCEEDED", tick
        finally:
            application._scheduler._runner = original_runner

        code, exchange = configuration["symbols"][0].split(".")
        instrument_id = f"CN.{exchange}.{code}"
        # Seed the control-path order through the original PaperApplication
        # owner.  The external Workbench direct-submit action now requires the
        # preview/confirm route and is tested separately.
        accepted = application.submit_manual_order(
            command_key=f"{action}-manual-buy",
            instrument_id=instrument_id,
            side="BUY",
            quantity=100,
            limit_price="10.25",
        )
        order_id = accepted["order_id"]
        before = bootstrap.paper_application._runtime.read_ledger()
        assert before["orders"][order_id]["state"] == "ACCEPTED"

        controlled = workbench.execute(
            action, {"command_key": f"{action}-control"}
        )
        after = bootstrap.paper_application._runtime.read_ledger()
        assert after["orders"][order_id]["terms"] == before["orders"][order_id]["terms"]
        assert after["new_enabled"] is False
        assert bootstrap.paper_application._scheduler.status()["plan_state"] == (
            "PAUSED" if action == "pause" else "STOPPED"
        )

        cancellations = controlled["runtime"]["cancellations"]
        if action == "pause":
            assert cancellations == []
            assert after["orders"][order_id]["state"] == "ACCEPTED"
            from aq_next.runtime import ApplicationRuntimeError

            with pytest.raises(
                ApplicationRuntimeError,
                match="PLAN_STOPPED_OR_RECOVERY_REQUIRED",
            ):
                application.submit_manual_order(
                    command_key=f"{action}-post-pause-buy",
                    instrument_id=instrument_id,
                    side="BUY",
                    quantity=100,
                    limit_price="10.25",
                )
            assert application._runtime.read_ledger() == after
        else:
            assert len(cancellations) == 1
            assert cancellations[0]["order_id"] == order_id
            assert cancellations[0]["state"] == "CANCELLED"
            assert cancellations[0]["timing_status"] == "VERIFIED"
            assert after["orders"][order_id]["state"] == "CANCELLED"

        runtime = bootstrap.paper_application._runtime
        if action == "pause":
            # Replay a previously committed cancellation receipt after the
            # current PAUSE policy changed to retain accepted-order tails.
            historical_key = f"{action}-historical-control"
            historical = runtime.pause(
                historical_key,
                cancel_pending=True,
                cancellation_owner=getattr(
                    bootstrap.paper_application, "_paper_order_cancellation_owner", None
                ),
            )
            assert len(historical["cancellations"]) == 1
            assert historical["cancellations"][0]["timing_status"] == "VERIFIED"
            cancelled_version = runtime.read_ledger()["version"]
            replayed = bootstrap.paper_application.control(
                historical_key, action.upper(),
            )
            assert replayed["runtime"] == historical
            assert len(replayed["runtime"]["cancellations"]) == 1
            assert runtime.read_ledger()["version"] == cancelled_version
        else:
            # A same-key STOP replay returns its exact verified cancellation
            # receipt and does not cancel again or change the Ledger version.
            stopped_version = runtime.read_ledger()["version"]
            replayed = bootstrap.paper_application.control(
                f"{action}-control", action.upper(),
            )
            assert replayed["runtime"] == controlled["runtime"]
            assert replayed["runtime"]["cancellations"] == cancellations
            assert runtime.read_ledger()["version"] == stopped_version
    finally:
        bootstrap.close()
        lease.close()


def test_all_market_v2_mixed_runner_outcome_survives_workbench_and_recovery(tmp_path, monkeypatch):
    """Exercise v2 execution order, persisted scheduler DTO, and read-only Workbench projection."""
    from datetime import timedelta
    from decimal import Decimal
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import hashlib
    import sqlite3
    import threading

    from aq_next.data.snapshots import SnapshotStore, SourceOrigin
    from aq_next.paper_bootstrap import create_bootstrap_application, bootstrap_workbench_for
    import aq_next.paper_application as paper_application_module
    from aq_next.paper_runtime_resources import (
        PaperRuntimeReadinessCapability,
        PaperRuntimeResources,
    )
    from aq_next.paper_scheduler import BoundedClock
    from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore, canonical
    from aq_next.providers.budgeted import (
        BudgetGrant, BudgetKind, BudgetStore, BudgetedModelClient,
        EvidenceOrigin, ModelLocation, ModelServiceEvidence,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig

    original_open = paper_application_module.open_assembled_paper_application

    def controlled_open(**kwargs):
        return original_open(**{**kwargs, "auto_tick": False})

    monkeypatch.setattr(
        paper_application_module, "open_assembled_paper_application", controlled_open,
    )

    shanghai = timezone(timedelta(hours=8), "Asia/Shanghai")
    class Clock:
        point = datetime(2026, 9, 28, 9, 59, 0, tzinfo=shanghai)

        def __call__(self):
            return ClockReading(self.point, self.point + timedelta(seconds=1), "CONTROLLED_C2_CLOCK")

        def research(self):
            return self.point

        def commit_reading(self):
            return self()

    clock = Clock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            binding = json.loads(request["messages"][1]["content"].split("\n", 1)[0])
            self.server.requests.append(binding)
            intents = []
            for instrument_id in binding["instruments"]:
                action, weight = self.server.decisions[instrument_id]
                intents.append({
                    "instrument_id": instrument_id,
                    "action": action,
                    "target_weight_bps": weight,
                    "rationale": f"controlled {action} rationale",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence": ["controlled fixture only"],
                    "invalidation_conditions": ["fixture ends"],
                })
            content = {
                "task_id": binding["task_id"],
                "snapshot_id": binding["snapshot_id"],
                "strategy_version": binding["strategy_version"],
                "intents": intents,
            }
            raw = json.dumps({
                "choices": [{"message": {"content": json.dumps(content)}}],
                "usage": {"completion_tokens": 40},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.requests = []
    server.decisions = {
        "CN.SZ.000001": ("BUY", 1),
        "CN.SZ.000002": ("HOLD", 500),
        "CN.SH.600519": ("EXIT", 0),
    }
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    # Extend the existing controlled snapshot with a third instrument so the
    # actual model order can be BUY -> HOLD -> EXIT while the runner processes
    # the held EXIT first.
    from test_automatic_paper_runner import _snapshot_bytes
    snapshot_doc = json.loads(_snapshot_bytes())
    snapshot_doc["snapshot_id"] = "all-market-v2-scheduler-snapshot"
    snapshot_doc["snapshot_at"] = "2026-09-25T18:00:00+08:00"
    avail = "2026-09-25T15:00:00+08:00"
    snapshot_doc["calendar"].extend([
        {
            "exchange": exchange, "trade_date": "2026-09-25",
            "is_trading_day": True, "available_at": "2026-09-24T18:00:00+08:00",
        }
        for exchange in ("SSE", "SZSE")
    ])
    instrument = {
        "instrument_id": "CN.SZ.000002", "symbol": "000002.SZ",
        "name": "controlled-c", "exchange": "SZSE",
    }
    snapshot_doc["instruments"].append(instrument)
    price = {
        "instrument_id": "CN.SZ.000002", "trade_date": "2026-09-25",
        "available_at": avail, "open": "10.00", "high": "10.00",
        "low": "10.00", "close": "10.00", "volume": 10000,
    }
    snapshot_doc["prices"]["raw"].append(price)
    snapshot_doc["prices"]["research_adjusted"].append({
        **price, "adjustment_version": "CONTROLLED-QFQ@1",
    })
    snapshot_doc["financials"].append({
        "instrument_id": "CN.SZ.000002", "period_end": "2026-06-30",
        "published_at": "2026-08-30T18:00:00+08:00",
        "available_at": "2026-08-30T18:01:00+08:00",
        "fields": {"revenue": "100.00", "net_profit": "10.00"},
    })
    snapshot_doc["event_responses"].append({
        "instrument_id": "CN.SZ.000002", "status": "NO_EVENT",
        "available_at": avail, "coverage_start": "2026-09-25",
        "coverage_end": "2026-09-25", "events": [],
    })
    snapshot_bytes = json.dumps(snapshot_doc, ensure_ascii=False, separators=(",", ":")).encode()
    snapshot_calls = []
    scope_calls = []
    profile = tmp_path / "profile"
    symbols = ("000001.SZ", "000002.SZ", "600519.SH")

    class SnapshotResolver:
        runtime = None

        def bind_runtime(self, runtime):
            self.runtime = runtime

        def __call__(self, _task, *, symbols=None):
            snapshot_calls.append(tuple(symbols or ()))
            self.last_snapshot = self.runtime.import_snapshot(
                snapshot_bytes,
                cutoff=datetime.fromisoformat("2026-09-25T18:00:00+08:00"),
                source_origin=SourceOrigin.OBSERVED_FREE,
            )
            return self.last_snapshot

    snapshot_resolver = SnapshotResolver()

    class ScopeResolver:
        def __call__(self, _task, _ledger):
            scope_calls.append("scope")
            return symbols, {
                "scope_status": "READY", "selected_symbols": list(symbols),
                "authorization_symbol_count": 3, "candidate_count": 3,
                "deep_research_symbol_count": 3,
            }

    scope_resolver = ScopeResolver()
    valuation_calls = []
    valuation_control = {"block_next": False}
    valuation_control_lock = threading.Lock()
    valuation_entered = threading.Event()
    valuation_release = threading.Event()

    def resource_factory(profile_dir, configuration, *, profile_lease):
        budget_store = BudgetStore(profile_dir / "model-budget.sqlite3", profile_lease=_lease_support.for_path(profile_dir / 'model-budget.sqlite3'))
        grant = BudgetGrant(
            str(configuration["model_grant_id"]),
            int(configuration["model_grant_version"]),
            str(configuration["model_account_id"]),
            BudgetKind.MODEL, "USER_MODEL_CALL_UNITS", Decimal("16"),
            Decimal("1"), 16, 2048, 64_000,
        )
        try:
            budget_store.register_grant(grant)
        except Exception:
            assert budget_store.grant(grant.grant_id).canonical() == grant.canonical()
        client = BudgetedModelClient(
            store=budget_store,
            grant_id=grant.grant_id,
            provider_config=LLMProviderConfig(
                "openai-compatible", f"http://127.0.0.1:{server.server_port}/v1",
                str(configuration["model_name"]), str(configuration["model_name"]), 2, 0,
                max_output_tokens=2048, max_input_bytes=64_000,
            ),
            api_key="controlled-test-key",
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL,
                "USER_CONFIGURED_OPENAI_COMPATIBLE",
            ),
            request_worst_cost="1", max_output_tokens=2048, timeout_seconds=2,
        )

        def valuation_resolver(instrument_ids, target_date):
            valuation_calls.append(tuple(instrument_ids))
            with valuation_control_lock:
                should_block = (
                    valuation_control["block_next"]
                    and len(instrument_ids) < len(symbols)
                )
                if should_block:
                    valuation_control["block_next"] = False
            if should_block:
                valuation_entered.set()
                if not valuation_release.wait(8):
                    raise RuntimeError("CONTROLLED_VALUATION_BLOCK_NOT_RELEASED")
            state = PaperLedgerStore(
                profile_dir / "paper.sqlite3", profile_lease=_lease_support.for_path(profile_dir / 'paper.sqlite3'),
                policies={spec.policy.policy_id: spec.policy},
                calendars={spec.calendar_id: spec.calendar_days},
                clock=clock,
            ).snapshot()
            reading = clock.commit_reading()
            mark_rows = [{
                "instrument_id": instrument_id,
                "price": "10.00", "provider_id": "CONTROLLED_C2_MARKS",
                "price_basis": "RAW", "event_time": reading.lower.isoformat(),
                "raw_row_digest": hashlib.sha256(instrument_id.encode()).hexdigest(),
            } for instrument_id in instrument_ids]
            body = {
                "schema": "AQN-PAPER-VALUATION-MARKS/1",
                "account_id": state["account_id"], "ledger_version": state["version"],
                "target_date": target_date, "provider_id": "CONTROLLED_C2_MARKS",
                "clock_origin": reading.origin, "observed_at": reading.upper.isoformat(),
                "instrument_ids": list(instrument_ids), "marks": mark_rows,
            }
            body["digest"] = hashlib.sha256(canonical(body).encode()).hexdigest()
            return body

        return PaperRuntimeResources(
            snapshot_store=SnapshotStore(profile_dir / "imports", profile_lease=_lease_support.for_import_dir(profile_dir / 'imports')),
            budget_client=client, ledger_clock=clock, research_clock=clock.research,
            snapshot_resolver=snapshot_resolver, closers=(), model_ready=True,
            data_ready=True, paper_fill_ready=True, trusted_clock_ready=True,
            readiness_capability=PaperRuntimeReadinessCapability(
                True, True, True, "CONTROLLED_MODEL", "CONTROLLED_MARKET",
                "CONTROLLED_CLOCK", True, "CONTROLLED_PAPER_FILL",
            ),
            graph_runner=None, price_resolver=None, event_resolver=None,
            research_team_runner=None, research_scope_resolver=scope_resolver,
            valuation_resolver=valuation_resolver,
        )

    rows = [
        {**_row("000001"), "f13": 0},
        {**_row("000002"), "f13": 0},
        {**_row("600519"), "f13": 1},
    ]
    bootstrap, setup, lease = _open_bootstrap(
        profile, provider_factory=lambda: _provider(rows),
        resource_factory=resource_factory,
    )
    reopened = None
    reopened_lease = None
    superseded_no_order = {}
    try:
        _initialize(setup)
        from aq_next.providers.settings import LLMSettingsStore
        LLMSettingsStore(profile, profile_lease=_lease_support.at(profile)).save({"max_output_tokens": 2048})
        minimal = {**_minimal(), "trading_days": [
            "2026-09-28", "2026-09-29", "2026-09-30",
        ]}
        derived_configuration = setup.execute(
            "derive_account_configuration", {"minimal": minimal}
        )["configuration"]
        setup.execute("configure_account", {
            "command_key": "mixed-v2-config", "configuration": derived_configuration,
        })
        configuration = setup.status()["account_configuration"]["configuration"]
        # Seed before assembly creates the session's first authoritative
        # ledger anchor; no profile or account is reconstructed.
        from aq_next.paper_application import spec_from_account_configuration
        spec = spec_from_account_configuration(
            configuration,
            model_grant_id=configuration["model_grant_id"],
            model_grant_version=configuration["model_grant_version"],
            model_account_id=configuration["model_account_id"],
            model_name=configuration["model_name"],
            model_provider_id=configuration["model_provider_id"],
            model_ready=True, real_data_ready=True, trusted_clock_ready=True,
            paper_fill_ready=True,
        )
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
            policies={spec.policy.policy_id: spec.policy},
            calendars={spec.calendar_id: spec.calendar_days},
            clock=clock,
        )
        before = ledger.snapshot()
        def seed_lot(state):
            state["cash"] = str(Decimal(state["cash"]) - Decimal("1000.00"))
            state["lots"].append({
                "instrument_id": "CN.SH.600519", "quantity": 100,
                "sellable_date": "2026-09-28", "cost": "1000.00",
                "order_id": "controlled-seed-position",
            })
            return {"seeded": 100}
        ledger._command(
            "controlled-seed-position",
            {"action": "CONTROLLED_TEST_SEED", "instrument_id": "CN.SH.600519", "quantity": 100},
            before["version"], seed_lot,
        )
        setup.execute("assemble_account", {"command_key": "mixed-v2-assemble"})

        opened = setup.execute(
            "open_paper_application", {"command_key": "mixed-v2-open"}
        )
        assert opened["host_origin"] == "OPENED_NOW"
        application = bootstrap.paper_application
        assert application._runtime._decision_schema_version == 2
        application.bind_execution_policy(command_key="mixed-v2-bind-policy")
        application.control("mixed-v2-resume", "RESUME")

        issued_results = []
        accept_failures = []
        runtime = application._runtime
        runner_raw = []
        original_runner = application._scheduler._runner
        def capture_runner(task):
            raw = original_runner(task)
            runner_raw.append(raw)
            return raw
        application._scheduler._runner = capture_runner
        original_research = runtime.research_snapshot
        def capture_result(*args, **kwargs):
            result = original_research(*args, **kwargs)
            issued_results.append(result)
            return result
        runtime.research_snapshot = capture_result
        original_accept = runtime.accept_intent
        def capture_accept(result, **kwargs):
            try:
                return original_accept(result, **kwargs)
            except Exception as exc:
                accept_failures.append((
                    getattr(exc, "code", None), repr(exc),
                    getattr(exc.__cause__, "code", None), repr(exc.__cause__),
                    result.ledger_version, runtime.read_ledger()["version"],
                    runtime._result_expected_versions.get(result.result_id),
                ))
                raise
        runtime.accept_intent = capture_accept

        clock.point = datetime(2026, 9, 28, 10, 0, 2, tzinfo=shanghai)
        tick_result = application.tick(BoundedClock(
            datetime(2026, 9, 28, 10, 0, 1, tzinfo=shanghai),
            datetime(2026, 9, 28, 10, 0, 2, tzinfo=shanghai),
            "CONTROLLED_C2_CLOCK", trusted=True,
        ))
        state = setup.status()
        outcome = state["scheduler"]["last_task"]["outcome"]
        assert len(issued_results) == 1, (
            application.spec.schedule.run_times, tick_result,
            application.status()["scheduler"],
            getattr(snapshot_resolver, "last_snapshot", None),
            accept_failures,
        )
        assert datetime.fromisoformat(issued_results[0].task.expires_at) == datetime(
            2026, 9, 28, 11, 30, tzinfo=shanghai
        )
        assert [item.action for item in issued_results[0].intents] == ["BUY", "HOLD", "EXIT"]
        assert "actions" in outcome, (outcome, tick_result, application.spec.schedule.run_times, runner_raw)
        assert outcome["actions"] == ["EXIT", "BUY", "HOLD"]
        summaries = outcome["intent_summaries"]
        rows_out = outcome["automatic_acceptances"]
        assert [(item["instrument_id"], item["action"]) for item in summaries] == [
            (row["instrument_id"], row["action"]) for row in rows_out
        ]
        assert [row["status"] for row in rows_out] == ["ACCEPTED", "NO_ORDER", "HOLD"], (rows_out, accept_failures)
        assert rows_out[0]["sizing"]["planned_quantity"] == 100
        assert rows_out[1]["sizing"]["planned_quantity"] == 0
        assert rows_out[2].get("sizing") is None
        # Send the real Workbench projection from the production scheduler and
        # PaperApplication through the same JavaScript consumer used by the
        # research-details view. No model/clock/account data beyond the fields
        # the view consumes is passed to Node.
        import subprocess
        project_root = Path(__file__).resolve().parents[1]
        consumer_state = {
            "stage": state["stage"],
            "validation": state["validation"],
            "account_configuration": state["account_configuration"],
            "scheduler": state["scheduler"],
            "research_team": state.get("research_team"),
        }
        consumer_script = r"""
import fs from 'node:fs';
import { pathToFileURL } from 'node:url';
const { renderTeam } = await import(pathToFileURL(process.argv[1]).href);
const state = JSON.parse(fs.readFileSync(0, 'utf8'));
const html = renderTeam(state);
const task = state.scheduler.last_task;
const outcome = task.outcome;
const intent = outcome.intent_summaries[0];
const acceptance = outcome.automatic_acceptances.find((item) => item.instrument_id === intent.instrument_id);
const aggregateLabel = ({
  COMPLETED: '自动接受处理完成',
  PARTIAL: '自动接受处理部分失败',
  FAILED: '自动接受处理失败',
})[outcome.automatic_acceptance];
if (!aggregateLabel || !html.includes(aggregateLabel)) {
  throw new Error(`real producer aggregate outcome missing from team view: ${outcome.automatic_acceptance}`);
}
const intentHtml = (html, instrumentId) => {
  const rows = html.match(/<article class="research-outcome-intent">[\s\S]*?<\/article>/g) || [];
  const row = rows.find((item) => item.includes(`标的 ${instrumentId} ·`));
  if (!row) throw new Error(`rendered intent row missing: ${instrumentId}`);
  return row;
};
const required = [task.task_key, intent.instrument_id, intent.rationale,
  `${(intent.target_weight_bps / 100).toFixed(2)}%`, `${acceptance.sizing.planned_quantity} 股`];
for (const value of required) {
  if (!value || !html.includes(value)) throw new Error(`real scheduler outcome missing from team view: ${value}`);
}
const aggregateCases = [
  ['COMPLETED', '自动接受处理完成'],
  ['PARTIAL', '自动接受处理部分失败'],
  ['FAILED', '自动接受处理失败'],
];
for (const [status, label] of aggregateCases) {
  const variant = structuredClone(state);
  variant.scheduler.last_task.outcome.automatic_acceptance = status;
  if (!renderTeam(variant).includes(label)) throw new Error(`aggregate status not rendered: ${status}`);
}
const missingAggregate = structuredClone(state);
delete missingAggregate.scheduler.last_task.outcome.automatic_acceptance;
if (!renderTeam(missingAggregate).includes('自动接受处理状态未提供（未知）')) {
  throw new Error('missing aggregate status was not rendered as unknown');
}
const rowCases = [
  ['ACCEPTED', '权威 Paper 账本已接受，尚非成交'],
  ['FILLED', 'FILLED 成交回执（仅此行回执，不代表最新账本状态）'],
  ['NO_FILL', 'NO_FILL 回执（本次处理未确认成交，不代表最新账本状态）'],
  ['NO_EVENT', 'NO_EVENT 回执（本次处理没有可用行情事件，不代表最新账本状态）'],
];
const rowHtml = [];
for (const [status, label] of rowCases) {
  const variant = structuredClone(state);
  const row = variant.scheduler.last_task.outcome.automatic_acceptances.find(
    (item) => item.instrument_id === intent.instrument_id);
  row.status = status;
  if (row.receipt) row.receipt.state = status;
  const rendered = intentHtml(renderTeam(variant), intent.instrument_id);
  if (!rendered.includes(label)) throw new Error(`row receipt status not rendered: ${status}`);
  if (!rendered.includes('后端计划 100 股')) throw new Error(`backend plan quantity lost: ${status}`);
  if (/成交(?:数量)?\s*100\s*股/.test(rendered)) throw new Error(`plan mislabeled as fill quantity: ${status}`);
  rowHtml.push(rendered);
}
if (new Set(rowHtml).size !== rowCases.length) throw new Error('distinct receipt statuses rendered identically');
const acceptedVariant = rowHtml[0];
if (acceptedVariant.includes('已成交')) throw new Error('ACCEPTED was presented as a completed trade');
const acceptedThenFillError = structuredClone(state);
const failedRow = acceptedThenFillError.scheduler.last_task.outcome.automatic_acceptances.find(
  (item) => item.instrument_id === intent.instrument_id);
failedRow.status = 'ERROR';
delete failedRow.receipt;
failedRow.error = { code: 'PAPER_APPLICATION_AUTOMATIC_FILL_CONFIRM_FAILED' };
const fillErrorHtml = intentHtml(renderTeam(acceptedThenFillError), intent.instrument_id);
if (!fillErrorHtml.includes('该次自动处理失败，订单状态请查账本')
    || !fillErrorHtml.includes('PAPER_APPLICATION_AUTOMATIC_FILL_CONFIRM_FAILED')) {
  throw new Error('fill-confirmation error lacks an honest unknown order-state explanation');
}
if (fillErrorHtml.includes('委托被拒绝') || fillErrorHtml.includes('本轮未生成委托')) {
  throw new Error('fill-confirmation error was incorrectly presented as an order rejection');
}
const actualRows = new Map(outcome.automatic_acceptances.map((row) => [row.status, row.status]));
if (!actualRows.has('ACCEPTED') || !actualRows.has('NO_ORDER') || !actualRows.has('HOLD')) {
  throw new Error(`unexpected controlled producer receipt set: ${[...actualRows.keys()].join(',')}`);
}
for (const row of outcome.automatic_acceptances.filter((item) => ['NO_ORDER', 'HOLD'].includes(item.status))) {
  const label = row.status === 'NO_ORDER'
    ? 'NO_ORDER 回执：本轮未生成委托' : 'HOLD 回执：观望，没有创建委托';
  if (!intentHtml(html, row.instrument_id).includes(label)) {
    throw new Error(`real producer row status not rendered: ${row.status}`);
  }
}
if (state.research_team?.latest_run) throw new Error('Stage 1 test unexpectedly relies on TeamRecordStore');
process.stdout.write('real scheduler aggregate and receipt outcomes rendered through renderTeam');
"""
        consumer = subprocess.run(
            ["node", "--input-type=module", "-e", consumer_script,
             str(project_root / "src" / "aq_next" / "static" / "js" / "views" / "team.js")],
            cwd=project_root,
            input=json.dumps(consumer_state, ensure_ascii=True, separators=(",", ":")),
            text=True, capture_output=True, timeout=20,
        )
        assert consumer.returncode == 0, (consumer.stdout, consumer.stderr)
        assert consumer.stdout == "real scheduler aggregate and receipt outcomes rendered through renderTeam"
        assert len(server.requests) == 1
        assert len(snapshot_calls) == 1 and len(scope_calls) == 1

        # Status is a bounded cached projection: a UI read reuses the durable
        # scheduler outcome without another scope, snapshot, or model request.
        assert state["scheduler"]["last_task"]["outcome"]["result_id"] == outcome["result_id"]
        assert len(server.requests) == 1 and len(snapshot_calls) == 1 and len(scope_calls) == 1
        bootstrap.close()
        lease.close()
        bootstrap = None

        reopened_lease = _lease_support.at(profile)
        reopened = create_bootstrap_application(
            profile, reopened_lease, resource_factory=resource_factory,
        )
        reopened_workbench = bootstrap_workbench_for(reopened)
        reopened_workbench.execute(
            "open_paper_application", {"command_key": "mixed-v2-reopen"}
        )
        recovered_scheduler_bytes = (profile / "paper-scheduler.sqlite3").read_bytes()
        recovered_state = reopened_workbench.status()
        recovered_outcome = recovered_state["scheduler"]["last_task"]["outcome"]
        assert recovered_outcome == outcome
        assert len(server.requests) == 1 and len(snapshot_calls) == 1 and len(scope_calls) == 1
        assert (profile / "paper-scheduler.sqlite3").read_bytes() == recovered_scheduler_bytes

        # Recovered resources must support a genuinely new research pass, not
        # only replaying the previously persisted result.  This tick exercises
        # the post-recovery valuation callback through the scheduler/runtime.
        recovered_app = reopened.paper_application
        marks_before_research = len(valuation_calls)
        clock.point = datetime(2026, 9, 28, 14, 0, 2, tzinfo=shanghai)
        recovered_app.tick(BoundedClock(
            datetime(2026, 9, 28, 14, 0, 1, tzinfo=shanghai),
            datetime(2026, 9, 28, 14, 0, 2, tzinfo=shanghai),
            "CONTROLLED_C2_CLOCK", trusted=True,
        ))
        assert len(valuation_calls) > marks_before_research, valuation_calls
        assert len(server.requests) == 2

        # A pause admitted while a real v2 valuation is blocked invalidates
        # the active run before it can turn a saved below-lot NO_ORDER plan
        # into a successful result.  The control finishes after the scheduler
        # releases its normal application lock; no new order may appear.
        with valuation_control_lock:
            valuation_control["block_next"] = True
        before_race_orders = set(recovered_app._runtime.read_ledger()["orders"])
        race_acceptance_codes = []
        original_recovered_accept = recovered_app._runtime.accept_intent

        def capture_race_accept(*args, **kwargs):
            if "result" not in superseded_no_order:
                superseded_no_order["result"] = args[0]
                superseded_no_order["instrument_id"] = kwargs.get("instrument_id")
            try:
                return original_recovered_accept(*args, **kwargs)
            except Exception as exc:
                race_acceptance_codes.append(getattr(exc, "code", None))
                raise

        recovered_app._runtime.accept_intent = capture_race_accept
        clock.point = datetime(2026, 9, 29, 10, 0, 2, tzinfo=shanghai)
        tick_errors = []
        tick_results = []
        pause_results = []

        def run_blocked_tick():
            try:
                tick_results.append(recovered_app.tick(BoundedClock(
                    datetime(2026, 9, 29, 10, 0, 1, tzinfo=shanghai),
                    datetime(2026, 9, 29, 10, 0, 2, tzinfo=shanghai),
                    "CONTROLLED_C2_CLOCK", trusted=True,
                )))
            except Exception as exc:
                tick_errors.append(exc)

        tick_thread = threading.Thread(target=run_blocked_tick, daemon=True)
        tick_thread.start()
        assert valuation_entered.wait(5), "the controlled v2 valuation did not block"

        def pause_during_valuation():
            try:
                pause_results.append(reopened_workbench.execute(
                    "pause", {"command_key": "c3-pause-during-valuation"}
                ))
            except Exception as exc:
                tick_errors.append(exc)

        pause_thread = threading.Thread(target=pause_during_valuation, daemon=True)
        pause_thread.start()
        admission_deadline = threading.Event()
        import time as _time
        end_wait = _time.monotonic() + 5
        while recovered_app._intervention_gate._pending == 0 and _time.monotonic() < end_wait:
            admission_deadline.wait(0.01)
        assert recovered_app._intervention_gate._pending > 0, "pause was not admitted before the app lock"
        valuation_release.set()
        tick_thread.join(timeout=8)
        pause_thread.join(timeout=8)
        assert not tick_thread.is_alive() and not pause_thread.is_alive()
        assert not tick_errors, tick_errors
        assert pause_results, "the admitted pause did not finish"
        assert "AUTO_RESEARCH_SUPERSEDED" in race_acceptance_codes, (
            race_acceptance_codes, tick_results, tick_errors,
            reopened_workbench.status()["scheduler"], valuation_calls,
        )
        assert set(recovered_app._runtime.read_ledger()["orders"]) == before_race_orders
        failed_slot = reopened_workbench.status()["scheduler"]["last_task"]
        assert failed_slot["status"] == "FAILED", failed_slot
        assert failed_slot["outcome"].get("runner_reason") == "AUTO_RESEARCH_SUPERSEDED", failed_slot
        failed_outcome = failed_slot.get("outcome")
        if isinstance(failed_outcome, dict):
            assert failed_outcome.get("automatic_acceptance") != "COMPLETED", failed_outcome
            assert not any(
                row.get("status") in {"ACCEPTED", "NO_ORDER"}
                for row in failed_outcome.get("automatic_acceptances", ())
            ), failed_outcome
        assert recovered_app._intervention_gate._pending == 0
        assert superseded_no_order.get("result") is not None, race_acceptance_codes
        assert superseded_no_order.get("instrument_id") == "CN.SH.600519", superseded_no_order
        stale_result = superseded_no_order["result"]
        stale_instrument = superseded_no_order["instrument_id"]
        stale_prepared = recovered_app._runtime._prepared_acceptances[
            (stale_result.result_id, stale_instrument)
        ]
        from aq_next.runtime import _research_causality_kwargs
        stale_causality = _research_causality_kwargs(
            stale_result, recovered_app._runtime._result_snapshot_bindings[stale_result.result_id]
        )
        with pytest.raises(LedgerError, match="INTENT_RECEIPT_NOT_FOUND"):
            recovered_app._runtime._coordinator.reconcile_intent(
                stale_result.intent_for(stale_instrument),
                target_date="2026-09-29",
                policy_id=recovered_app.spec.policy.policy_id,
                calendar_id=recovered_app.spec.calendar_id,
                expected_version=stale_prepared[1],
                require_durable_order_receipt=True,
                **stale_causality,
            )

        # The ledger's pre-commit hook runs before the final gate.  An
        # intervention admitted while it is blocked must cause rollback and
        # zero new orders; after_commit runs after the gate is released, so an
        # intervention can be admitted there while at most the already
        # committed order survives.
        server.decisions["CN.SZ.000001"] = ("BUY", 10_000)
        ledger = recovered_app._runtime._ledger
        original_fault = ledger.fault

        def commit_race(stage, scheduled_for, key, *, expected_order_delta):
            entered = threading.Event()
            release = threading.Event()
            fault_state = {"armed": True}
            tick_result = []
            tick_failure = []
            pause_result = []

            def controlled_fault(point):
                if point == stage and fault_state["armed"]:
                    fault_state["armed"] = False
                    entered.set()
                    if not release.wait(8):
                        raise RuntimeError("CONTROLLED_COMMIT_FAULT_NOT_RELEASED")
                else:
                    original_fault(point)

            reopened_workbench.execute(
                "resume", {"command_key": f"c3-resume-{key}"}
            )
            ledger.fault = controlled_fault
            before = set(ledger.snapshot()["orders"])
            with sqlite3.connect(profile / "paper.sqlite3") as db:
                before_commands = {row[0] for row in db.execute("SELECT key FROM commands")}
            point = datetime.fromisoformat(scheduled_for).replace(second=2)
            clock.point = point

            def run_tick():
                try:
                    tick_result.append(recovered_app.tick(BoundedClock(
                        point.replace(second=1), point,
                        "CONTROLLED_C2_CLOCK", trusted=True,
                    )))
                except Exception as exc:
                    tick_failure.append(exc)

            def pause():
                try:
                    pause_result.append(reopened_workbench.execute(
                        "pause", {"command_key": key}
                    ))
                except Exception as exc:
                    tick_failure.append(exc)

            tick_worker = threading.Thread(target=run_tick, daemon=True)
            pause_worker = None
            try:
                tick_worker.start()
                assert entered.wait(5), f"{stage} hook was not reached"
                pause_worker = threading.Thread(target=pause, daemon=True)
                pause_worker.start()
                admission_end = _time.monotonic() + 5
                while recovered_app._intervention_gate._pending == 0 and _time.monotonic() < admission_end:
                    admission_deadline.wait(0.01)
                assert recovered_app._intervention_gate._pending > 0, (
                    f"pause was not admitted while {stage} was blocked"
                )
                if stage == "after_commit":
                    with sqlite3.connect(profile / "paper.sqlite3") as db:
                        during_commands = {row[0] for row in db.execute("SELECT key FROM commands")}
                    assert len(during_commands - before_commands) == 1, (
                        before_commands, during_commands,
                    )
                release.set()
                tick_worker.join(timeout=8)
                pause_worker.join(timeout=8)
                assert not tick_worker.is_alive() and not pause_worker.is_alive()
                assert not tick_failure, tick_failure
                assert pause_result, "the admitted pause did not finish"
                after = set(ledger.snapshot()["orders"])
                assert len(after - before) == expected_order_delta, (stage, before, after, tick_result)
                task = reopened_workbench.status()["scheduler"]["last_task"]
                assert task["status"] == "FAILED", task
                assert task["outcome"].get("runner_reason") == "AUTO_RESEARCH_SUPERSEDED", task
                assert recovered_app._intervention_gate._pending == 0
            finally:
                release.set()
                ledger.fault = original_fault
                tick_worker.join(timeout=8)
                if pause_worker is not None:
                    pause_worker.join(timeout=8)

        commit_race(
            "before_commit", "2026-09-29T14:00:02+08:00",
            "c3-pause-before-commit", expected_order_delta=0,
        )
        before_after_commit = set(ledger.snapshot()["orders"])
        commit_race(
            "after_commit", "2026-09-30T10:00:02+08:00",
            "c3-pause-after-commit", expected_order_delta=1,
        )
        assert len(set(ledger.snapshot()["orders"]) - before_after_commit) == 1
    finally:
        valuation_release.set()
        if bootstrap is not None:
            bootstrap.close()
            lease.close()
        if reopened is not None:
            reopened.close()
            reopened_lease.close()
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=2)

    lease = _lease_support.at(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=resource_factory,
    )
    workbench = bootstrap_workbench_for(bootstrap)
    try:
        reopened = workbench.execute(
            "open_paper_application", {"command_key": "v2-open-after-restart"}
        )
        assert reopened["host_origin"] == "OPENED_NOW"
        assert bootstrap.paper_application.spec.universe_mode == "ALL_MARKET"
        assert bootstrap.paper_application._runtime._decision_schema_version == 2
        runtime = bootstrap.paper_application._runtime
        stale_result = superseded_no_order["result"]
        stale_instrument = superseded_no_order["instrument_id"]
        stale_key = (stale_result.result_id, stale_instrument)
        assert stale_result.result_id in runtime._recovered_results
        assert stale_key in runtime._prepared_acceptances
        assert stale_key not in runtime._accepted_intents
        stale_prepared = runtime._prepared_acceptances[stale_key]
        recovered_stale_intent = runtime._recovered_results[stale_result.result_id].intent_for(stale_instrument)
        with pytest.raises(LedgerError, match="INTENT_RECEIPT_NOT_FOUND"):
            runtime._coordinator.reconcile_intent(
                recovered_stale_intent,
                target_date="2026-09-29",
                policy_id=bootstrap.paper_application.spec.policy.policy_id,
                calendar_id=bootstrap.paper_application.spec.calendar_id,
                expected_version=stale_prepared[1],
                require_durable_order_receipt=True,
                **_research_causality_kwargs(
                    runtime._recovered_results[stale_result.result_id],
                    runtime._result_snapshot_bindings[stale_result.result_id],
                ),
            )
        before_stale_replay = runtime.read_ledger()["version"]
        with pytest.raises(Exception) as stale_replay:
            runtime.accept_intent(
                runtime._recovered_results[stale_result.result_id],
                instrument_id=stale_instrument,
                target_date="2026-09-29",
                policy_id=bootstrap.paper_application.spec.policy.policy_id,
                calendar_id=bootstrap.paper_application.spec.calendar_id,
            )
        assert getattr(stale_replay.value, "code", None) == "ACCEPTANCE_NOT_COMMITTED"
        assert stale_key not in runtime._accepted_intents
        assert runtime.read_ledger()["version"] == before_stale_replay
        _meta, session_rows = runtime._session_store.load()
        assert not any(
            kind == "ACCEPTANCE"
            and body.get("binding", {}).get("result_id") == stale_result.result_id
            and body.get("binding", {}).get("instrument_id") == stale_instrument
            for _key, kind, body, _binding_hash, _seq in session_rows
        )
        # A later clock and unrelated control changes cannot reprice or
        # duplicate either persisted decision; exact receipts replay from the
        # jobs/session handles without another mark or model request.
        clock.point = datetime(2026, 9, 28, 11, 31, 0, tzinfo=shanghai)
        bootstrap.paper_application.control("mixed-v2-replay-pause", "PAUSE")
        bootstrap.paper_application.control("mixed-v2-replay-resume", "RESUME")
        before_version = runtime.read_ledger()["version"]
        accepted = runtime.accept_intent(
            issued_results[0], instrument_id="CN.SH.600519",
            target_date="2026-09-28",
            policy_id=bootstrap.paper_application.spec.policy.policy_id,
            calendar_id=bootstrap.paper_application.spec.calendar_id,
        )
        assert accepted["state"] == "ACCEPTED"
        assert accepted["order_id"] == rows_out[0]["receipt"]["order_id"]
        assert accepted["version"] == rows_out[0]["receipt"]["version"]
        assert accepted["sizing"] == rows_out[0]["sizing"]
        with sqlite3.connect(profile / "paper.sqlite3") as db:
            command_results = [json.loads(row[0]) for row in db.execute("SELECT result FROM commands")]
        matches = [item for item in command_results if item.get("order_id") == accepted["order_id"]]
        assert len(matches) == 1
        raw_acceptance = matches[0]
        assert "sizing" not in raw_acceptance
        assert {key: value for key, value in accepted.items() if key != "sizing"} == raw_acceptance
        no_order = runtime.accept_intent(
            issued_results[0], instrument_id="CN.SZ.000001",
            target_date="2026-09-28",
            policy_id=bootstrap.paper_application.spec.policy.policy_id,
            calendar_id=bootstrap.paper_application.spec.calendar_id,
        )
        assert no_order["state"] == "NO_ORDER"
        assert no_order["orders_created"] == 0
        assert no_order["sizing"] == rows_out[1]["sizing"]
        assert runtime.read_ledger()["version"] == before_version
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("client_fields", [
    {"symbols": ["000001.SZ"]},
    {"catalog_binding": {"complete": True}},
])
def test_all_market_derive_rejects_client_directory_claims_before_fetch(tmp_path, client_fields):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    calls = []
    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(
        profile,
        provider_factory=lambda: calls.append("fetch") or _provider([_row("000001")]),
    )
    try:
        _initialize(workbench)
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("derive_account_configuration", {
                "minimal": {**_minimal(), **client_fields},
            })
        assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"
        assert calls == []
        assert bootstrap.account_configuration()["status"] == "UNCONFIGURED"
    finally:
        bootstrap.close()
        lease.close()


def test_all_market_configure_rejects_mutated_derived_member_without_writing(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(
        profile, provider_factory=lambda: _provider([_row("000001"), _row("000002")])
    )
    try:
        _initialize(workbench)
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        forged = copy.deepcopy(derived)
        forged["symbols"][0] = "000003.SZ"
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("configure_account", {
                "command_key": "all-market-config-1", "configuration": forged,
            })
        assert failure.value.code == "ACCOUNT_CONFIGURATION_NOT_ISSUED"
        assert bootstrap.account_configuration()["status"] == "UNCONFIGURED"
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize(("rows", "total", "expected_code"), [
    ([_row("000001")], 2, "DIRECTORY_PRIMARY_SOURCE_UNAVAILABLE"),
    ([_row("000001"), _row("000001")], 2, "DIRECTORY_PRIMARY_SOURCE_UNAVAILABLE"),
    ([], 0, "DIRECTORY_PRIMARY_SOURCE_UNAVAILABLE"),
])
def test_invalid_official_directory_never_writes_configuration(
    tmp_path, rows, total, expected_code
):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(
        profile,
        provider_factory=lambda: _provider(rows, page_size=100, total=total),
    )
    try:
        _initialize(workbench)
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "derive_account_configuration", {"minimal": _minimal()}
            )
        assert failure.value.code == expected_code
        assert bootstrap.account_configuration()["status"] == "UNCONFIGURED"
        assert not (profile / "paper-account-config.json").exists()
    finally:
        bootstrap.close()
        lease.close()


def test_saved_configuration_replays_after_bootstrap_restart_without_directory_fetch(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    rows = [_row("000001"), _row("000002")]
    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(
        profile, provider_factory=lambda: _provider(rows)
    )
    try:
        _initialize(workbench)
        configuration = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        first = workbench.execute("configure_account", {
            "command_key": "all-market-config-1", "configuration": configuration,
        })
        assert first["status"] == "CONFIGURED"
        bootstrap.close()
        lease.close()

        # No directory source exists on this reopened, already configured account.
        bootstrap, workbench, lease = _open_bootstrap(
            profile,
            provider_factory=lambda: (_ for _ in ()).throw(AssertionError("must not fetch")),
        )
        replay = workbench.execute("configure_account", {
            "command_key": "all-market-config-1", "configuration": configuration,
        })
        assert replay == first
        with pytest.raises(BootstrapApplicationError) as conflict:
            workbench.execute("configure_account", {
                "command_key": "all-market-config-2", "configuration": configuration,
            })
        assert conflict.value.code == "ACCOUNT_CONFIGURATION_NOT_ISSUED"
    finally:
        bootstrap.close()
        lease.close()


def test_unsaved_derived_configuration_requires_rederivation_after_restart(tmp_path):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    bootstrap, workbench, lease = _open_bootstrap(
        profile, provider_factory=lambda: _provider([_row("000001")])
    )
    try:
        _initialize(workbench)
        configuration = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        bootstrap.close()
        lease.close()

        bootstrap, workbench, lease = _open_bootstrap(
            profile, provider_factory=lambda: _provider([_row("000001")])
        )
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("configure_account", {
                "command_key": "all-market-config-1", "configuration": configuration,
            })
        assert failure.value.code == "ACCOUNT_CONFIGURATION_NOT_ISSUED"
        assert bootstrap.account_configuration()["status"] == "UNCONFIGURED"
    finally:
        bootstrap.close()
        lease.close()


def _valid_all_market_symbols() -> list[str]:
    codes = (
        *(f"{prefix}{index:03d}.SH" for prefix in ("600", "601", "603", "605", "606")
          for index in range(1000)),
        *(f"{prefix}{index:03d}.SZ" for prefix in ("000", "001", "002", "003")
          for index in range(1000)),
        *(f"{prefix}{index:03d}.SH" for prefix in ("688", "689")
          for index in range(1000)),
    )
    return sorted(codes[:10_000])


def test_all_market_10000_symbol_config_and_policy_codecs_roundtrip(tmp_path):
    import hashlib
    import test_paper_account_config_v6_static as config6_fixture

    from aq_next.paper_account_config import (
        MAX_BYTES,
        PaperAccountConfigError,
        _build_body,
        _normalize_request,
        _parse_body,
        derive_account_request,
    )
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    from aq_next.paper_profile import policy_binding_digest

    symbols = _valid_all_market_symbols()
    assert len(symbols) == 10_000
    minimal = config6_fixture._minimal6(account_id="all-market-account")
    policy_without_phase = config6_fixture.paper_default_policy_from_config(
        policy_id="CONFIG6-PAPER-POLICY",
        known_at=f"{config6_fixture.TRADING_DAYS[0]}T00:00:00+08:00",
        instruments=symbols,
        lower="0.01",
        upper="100000.00",
        max_position_lots=2,
        max_cash_fraction="0.30",
        simulation_closeout_policy_id=(
            config6_fixture.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
        ),
        quantity_contract_id=config6_fixture.A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=config6_fixture.PAPER_PARTIAL_FILL,
        capacity_policy_id=config6_fixture.PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=config6_fixture.ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=(config6_fixture.SOURCE_ID,),
    )
    phase = config6_fixture.validate_phase_manifest_block(
        config6_fixture._phase_manifest(),
        expected_minute_source_ids=(config6_fixture.SOURCE_ID,),
        expected_minute_participation_rate="0.10",
    )
    execution_policy = config6_fixture.paper_default_policy_with_phase_execution(
        policy_without_phase, phase,
    )
    manifest = execution_policy.manifest()
    minimal["symbols"] = list(symbols)
    minimal["execution_bundle"]["policy_manifest"] = manifest
    minimal["phase_execution_binding"].update({
        "execution_policy_digest": config6_fixture.policy_binding_digest(manifest),
        "phase_manifest_digest": phase.manifest_digest,
    })
    minimal.update({
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
        "catalog_binding": {
            "schema": "AQN-SH-SZ-A-DIRECTORY/1",
            "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
            "market": "SH_SZ_A",
            "observed_at": "2026-10-05T00:00:00Z",
            "catalog_digest": hashlib.sha256(b"CONTROLLED_ALL_MARKET_CATALOG").hexdigest(),
            "symbols_digest": config6_fixture.config._symbols_digest(symbols),
            "reported_total": len(symbols),
            "retrieved_count": len(symbols),
            "eligible_count": len(symbols),
        },
    })
    request = derive_account_request(
        minimal,
        account_id="all-market-account",
        initial_cash="100000.00",
    )
    normalized = _normalize_request(
        request, account_id="all-market-account", initial_cash="100000.00"
    )
    body = _build_body(command_key="all-market-config-1", request=normalized)
    raw = (json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n").encode()
    assert 256 * 1024 < len(raw) < MAX_BYTES
    reopened = _parse_body(raw)
    assert reopened["symbols"] == symbols
    assert reopened["catalog_binding"] == minimal["catalog_binding"]
    policy = paper_default_policy_from_manifest(
        reopened["execution_bundle"]["policy_manifest"]
    )
    from aq_next.paper_profile import (
        SCHEMA as PROFILE_SCHEMA,
        calendar_binding_digest,
        load_paper_profile,
        policy_binding_digest,
        profile_binding,
    )
    assert len(policy.rules) == 10_000
    assert policy_binding_digest(policy.manifest()) == reopened["policy_digest"]

    profile = tmp_path / "large-profile"
    profile.mkdir()
    profile_body = {
        "schema": PROFILE_SCHEMA,
        "profile_id": "all-market-large-profile@1",
        "profile_binding": profile_binding(profile),
        "account_id": reopened["account_id"],
        "initial_cash": reopened["initial_cash"],
        "strategy_version": reopened["strategy_version"],
        "policy_id": reopened["policy_id"],
        "policy_digest": policy_binding_digest(policy.manifest()),
        "calendar_digest": calendar_binding_digest(
            reopened["calendar_id"], tuple(reopened["schedule"]["trading_days"])
        ),
        "schedule": reopened["schedule"],
        "symbols": reopened["symbols"],
        "model_grant_id": reopened["model_grant_id"],
        "model_grant_version": reopened["model_grant_version"],
        "model_account_id": reopened["model_account_id"],
        "model_name": reopened["model_name"],
        "model_provider_id": reopened["model_provider_id"],
        "data_binding_id": reopened["data_binding_id"],
        "clock_binding_id": reopened["clock_binding_id"],
        "universe_mode": reopened["universe_mode"],
        "research_mode": reopened["research_mode"],
        "catalog_binding": reopened["catalog_binding"],
    }
    profile_path = profile / "paper-profile.json"
    profile_raw = json.dumps(
        profile_body, ensure_ascii=True, sort_keys=True, separators=(",", ":")
    ).encode()
    assert len(profile_raw) < 256 * 1024
    profile_path.write_bytes(profile_raw)
    large_lease = _lease_support.at(profile)
    try:
        reopened_profile = load_paper_profile(large_lease)
        assert len(reopened_profile.symbols) == 10_000
        assert reopened_profile.catalog_binding.catalog_digest == reopened["catalog_binding"]["catalog_digest"]
    finally:
        large_lease.close()

    too_many = {
        **minimal,
        "symbols": [*symbols, "999999.SZ"],
        "catalog_binding": {**minimal["catalog_binding"], "eligible_count": 10_001,
                            "reported_total": 10_001, "retrieved_count": 10_001},
    }
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(
            too_many, account_id="all-market-account", initial_cash="100000.00"
        )
    assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"


def test_config_and_profile_document_byte_caps_are_bounded_and_independent():
    from aq_next.paper_account_config import MAX_BYTES, PaperAccountConfigError, _parse_body
    from aq_next.paper_profile import MAX_BYTES as PROFILE_MAX_BYTES, PaperProfileError, parse_paper_profile

    assert MAX_BYTES == 2 * 1024 * 1024
    assert PROFILE_MAX_BYTES == 256 * 1024
    with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_FILE_INVALID"):
        _parse_body(b"{" + b" " * MAX_BYTES)
    with pytest.raises(PaperProfileError, match="PAPER_PROFILE_SIZE_INVALID"):
        parse_paper_profile(b"{" + b" " * PROFILE_MAX_BYTES)


def test_universe_digest_types_fail_with_a_stable_configuration_error():
    from aq_next.paper_account_config import PaperAccountConfigError, derive_account_request

    minimal = {
        **_minimal(),
        "strategy_version": "paper-default@1",
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "symbols": ["000001.SZ"],
        "catalog_binding": {
            "schema": "AQN-SH-SZ-A-DIRECTORY/1",
            "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
            "market": "SH_SZ_A",
            "observed_at": "2026-09-25T05:00:00Z",
            "catalog_digest": 123,
            "symbols_digest": hashlib.sha256(b'["000001.SZ"]').hexdigest(),
            "reported_total": 1,
            "retrieved_count": 1,
            "eligible_count": 1,
        },
    }
    with pytest.raises(PaperAccountConfigError) as failure:
        derive_account_request(
            minimal, account_id="all-market-account", initial_cash="100000.00"
        )
    assert failure.value.code == "ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID"
