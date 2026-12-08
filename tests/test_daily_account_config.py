"""CONTROLLED CONFIG/7 serialization and original owner writes; no network/UAT."""
from copy import deepcopy
import hashlib
import json

import pytest

import aq_next.paper_account_config as cfg
from aq_next.account_catalog import AccountCatalog
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_bootstrap import _configured_policy, execution_timing_envelope
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.research.team_binding import MODEL_ROLE_IDS, ROLE_SPEC_VERSION
from test_paper_account_config_v4 import _routes, _controlled_model_binding
import _lease_support


def request(account_id="CONTROLLED-CONFIG7-ACCOUNT", *, routes=None):
    days = ("2026-11-03", "2026-11-04", "2026-11-05")
    policy = paper_default_daily_policy_from_config(
        policy_id="CONTROLLED-CONFIG7-DAILY", known_at="2026-11-03T00:00:00+08:00",
        instruments=("600000.SH",), max_order_quantity=1000, max_position_lots=2,
        max_cash_fraction="0.20", minimum_listing_calendar_months=12,
        participation_rate="0.10", daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    schedule = ScheduleManifest(
        schedule_id="CONTROLLED-DAILY-RESEARCH", version=1, calendar_id="CONTROLLED-CALENDAR",
        trading_days=days, run_times=("16:00:00",), window_start="15:05:00",
        window_end="17:00:00", freeze_time="17:00:00",
    ).body()
    return {
        "strategy_version": "controlled-strategy", "policy_id": policy.policy_id,
        "policy_digest": policy_binding_digest(policy.manifest()),
        "calendar_id": schedule["calendar_id"],
        "calendar_digest": calendar_binding_digest(schedule["calendar_id"], days),
        "schedule_id": schedule["schedule_id"], "schedule_version": 1, "schedule": schedule,
        "symbols": ["600000.SH"], "model_grant_version": 1,
        "model_grant_id": "paper-model-grant-" + hashlib.sha256(account_id.encode()).hexdigest()[:24],
        "model_account_id": account_id, "model_name": "quick-model",
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "data_binding_id": "EFINANCE-DAILY-CONTROLLED", "clock_binding_id": "system-clock",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "team_role_routes": routes if routes is not None else _routes(),
        "daily_bar_source_provider_contract_ids": [EFINANCE_PROVIDER_ID],
        "daily_execution_bundle": build_daily_execution_bundle(policy),
        "max_position_lots": 2, "max_cash_fraction": "0.20", "minimum_listing_calendar_months": 12,
    }


def body():
    normalized = cfg._normalize_request(request(), account_id="CONTROLLED-CONFIG7-ACCOUNT", initial_cash="100000.00")
    return cfg._build_body(command_key="controlled-config7", request=normalized)


def test_daily_body_rebuilds_original_policy_and_bootstrap_timing_without_minute_ids():
    candidate = body()
    assert candidate["schema"] == cfg.SCHEMA_V7
    assert cfg._parse_body(cfg._canonical(candidate).encode()) == candidate
    assert not {"minute_bar_source_provider_contract_ids", "execution_bundle", "phase_execution_binding"} & candidate.keys()
    policy = _configured_policy({"configuration": candidate})
    assert policy.manifest()["implementation"] == "paper-default-policy/10"
    assert execution_timing_envelope(policy)["policy_id"] == "NEXT_TRADING_DAY_DAILY_OPEN@1"


def test_config7_parse_cache_returns_fresh_body_and_cold_validates_changed_bytes():
    candidate = body()
    raw = cfg._canonical(candidate).encode("utf-8")

    first = cfg._parse_body(raw)
    second = cfg._parse_body(raw)

    assert raw in cfg._CONFIG7_PARSE_CACHE
    assert first == second == candidate
    assert first is not second
    assert first["team_role_routes"] is not second["team_role_routes"]
    first["symbols"].append("999999.SH")
    assert second["symbols"] == candidate["symbols"]

    changed = deepcopy(candidate)
    changed["command_key"] = "changed-config7-command"
    changed_raw = cfg._canonical(changed).encode("utf-8")
    with pytest.raises(cfg.PaperAccountConfigError, match="ACCOUNT_CONFIG_DIGEST_INVALID"):
        cfg._parse_body(changed_raw)
    assert changed_raw not in cfg._CONFIG7_PARSE_CACHE


def test_config7_parse_cache_is_lru_bounded_to_four_raw_bodies():
    seed = body()
    raw_bodies = []
    for index in range(5):
        candidate = deepcopy(seed)
        candidate["command_key"] = f"config7-cache-{index}"
        candidate["digest"] = cfg._body_digest(candidate)
        raw = cfg._canonical(candidate).encode("utf-8")
        assert cfg._parse_body(raw) == candidate
        raw_bodies.append(raw)
        if index == 3:
            cfg._parse_body(raw_bodies[0])

    assert len(cfg._CONFIG7_PARSE_CACHE) <= cfg._CONFIG7_PARSE_CACHE_MAX_ENTRIES == 4
    assert raw_bodies[0] in cfg._CONFIG7_PARSE_CACHE
    assert raw_bodies[1] not in cfg._CONFIG7_PARSE_CACHE
    assert raw_bodies[4] in cfg._CONFIG7_PARSE_CACHE


@pytest.mark.parametrize("change", ["minute_field", "schema6", "source_choice", "cash"])
def test_resigned_daily_body_cannot_mix_legacy_mode_or_change_bound_source(change):
    candidate = body()
    if change == "minute_field":
        candidate["minute_bar_source_provider_contract_ids"] = [EFINANCE_PROVIDER_ID]
    elif change == "schema6":
        candidate["schema"] = cfg.SCHEMA_V6
    elif change == "source_choice":
        candidate["daily_bar_source_provider_contract_ids"] = ["CONTROLLED-OTHER"]
    else:
        candidate["initial_cash"] = "-1.00"
    candidate["digest"] = cfg._body_digest(candidate)
    with pytest.raises(cfg.PaperAccountConfigError):
        cfg._parse_body(cfg._canonical(candidate).encode())


def test_current_model_settings_are_required_even_when_daily_facts_adapter_exists(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    try:
        normalized = cfg._normalize_request(request(), account_id="CONTROLLED-CONFIG7-ACCOUNT", initial_cash="100000.00")
        with pytest.raises(cfg.PaperAccountConfigError, match="ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"):
            cfg.validate_config4_current_bindings(tmp_path, normalized, profile_lease=lease)
    finally:
        _lease_support.clear()


def test_original_account_owner_saves_and_replays_daily_config_without_moving_money(tmp_path):
    catalog = AccountCatalog(tmp_path / "controlled-catalog")
    created = catalog.create_account(name="CONTROLLED CONFIG7", initial_cash="100000.00", command_key="controlled-create")
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    try:
        # Original protected test-settings owner, example.invalid; no request.
        route, _config = _controlled_model_binding(profile, profile_lease=lease)
        routes = [{"role_id": role, "primary": deepcopy(route), "fallbacks": []} for role in MODEL_ROLE_IDS]
        payload = request(created["account_id"], routes=routes)
        ledger_path = profile / "paper.sqlite3"
        before = ledger_path.read_bytes()
        saved = cfg.save_account_configuration(
            profile, profile_lease=lease, command_key="controlled-daily-save", configuration=payload,
        )
        assert saved["schema"] == cfg.SCHEMA_V7
        assert cfg.inspect_account_configuration(profile)["configuration"] == saved
        assert cfg.save_account_configuration(
            profile, profile_lease=lease, command_key="controlled-daily-save", configuration=payload,
        ) == saved
        assert ledger_path.read_bytes() == before
        state = PaperLedgerStore(ledger_path, policies={}, calendars={}, profile_lease=lease).snapshot()
        assert state["version"] == 0 and state["cash"] == "100000.00" and state["orders"] == {}
    finally:
        _lease_support.clear()
