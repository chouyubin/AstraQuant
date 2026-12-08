"""Prepare the approved daily defaults for the original account-config owner.

The host resolves account/model/universe owners before calling this pure
compiler. It neither saves configuration nor grants source/model authority.
The scheduler's physical-day envelope carries the 16:00 task; the independent
D007/D013 policy still checks the complete-day/next-open decision window.
"""
from __future__ import annotations

from datetime import datetime

from aq_next.contracts import digest
from aq_next.data.akshare_free_market_data import (
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID, AKSHARE_TENCENT_CONTRACT_ID,
)
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.trading_calendar import TradingCalendar
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.execution.paper_default_policy import (
    _CONFIG6_POLICY_MAX_ORDER_QUANTITY, _CONFIG6_POLICY_PARTICIPATION_RATE,
    paper_default_daily_policy_from_config,
)
from aq_next.paper_account_config import (
    PaperAccountConfigError, _risk_envelope,
)
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import SHANGHAI
from aq_next.research.team_binding import ROLE_SPEC_VERSION


DAILY_DEFAULT_RUN_TIMES = ("16:00:00",)  # User decision D-017.
_DAILY_SOURCES = {
    "EFINANCE": (EFINANCE_PROVIDER_ID,),
    "AKSHARE": tuple(sorted((AKSHARE_TENCENT_CONTRACT_ID, AKSHARE_EASTMONEY_DAILY_CONTRACT_ID))),
}
_PINNED_LOCAL_MODEL_PROVIDER_ID = "llama-cpp"
_PINNED_LOCAL_MODEL_NAME = "aqn-qwen3-4b-pinned-candidate"
_DAILY_MODEL_SOURCE_SAVED_QUICK = "SAVED_QUICK"
_DAILY_MODEL_SOURCE_PINNED_LOCAL_QWEN = "PINNED_LOCAL_QWEN"
_SCHEDULE_CHOICES = frozenset({
    "run_times", "window_start", "window_end", "freeze_time",
    "max_lateness_seconds", "max_clock_uncertainty_seconds",
})
_BOUND_FIELDS = frozenset({
    "research_team_role_spec_version", "team_role_routes", "daily_execution_bundle",
    "daily_bar_source_provider_contract_ids", "minute_bar_source_provider_contract_ids",
    "execution_bundle", "phase_execution_binding", "simulation_closeout_policy_id",
    "reference_interval_seconds", "research_interval_minutes",
})


def local_daily_model_team_role_routes(*, observed_at):
    """Build the fixed, credential-free local route set for the pinned daily model."""
    try:
        instant = datetime.fromisoformat(observed_at)
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError
        observed = instant.isoformat()
    except (TypeError, ValueError, OverflowError):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY") from None

    from aq_next.research.team_binding import (
        BINDING_SCHEMA_ID, MODEL_ROLE_IDS, ROLE_DEPENDENCIES, build_team_binding,
    )

    route = {
        "provider_id": _PINNED_LOCAL_MODEL_PROVIDER_ID,
        "public_connection_digest": digest({
            "schema": "AQN-PAPER-PINNED-LOCAL-MODEL-ROUTE/1",
            "provider_id": _PINNED_LOCAL_MODEL_PROVIDER_ID,
            "model_id": _PINNED_LOCAL_MODEL_NAME,
            "spec_id": "qwen3-4b-q4-k-m@bc640142c66e1fdd12af0bd68f40445458f3869b+llama-b10970",
        }),
        "endpoint_identity": "PROJECT_PINNED_LOCAL_QWEN3_4B",
        "protocol": "llama-cpp",
        "deployment": "PROJECT_PINNED_LOCAL",
        "credential_ref": None,
        "requested_model_id": _PINNED_LOCAL_MODEL_NAME,
        "request_options": {},
        "capacity": {
            "context_tokens": 4096,
            "output_tokens": 512,
            "max_input_bytes": 64_000,
            "max_response_bytes": 2_000_000,
            "capacity_basis": {
                "kind": "MANUAL_DECLARED",
                "source_ref": "PROJECT_PINNED_LOCAL_MODEL_SPEC",
                "observed_at": observed,
            },
            "token_count_method": {
                "method_id": "TOKEN_COUNT_NOT_ESTIMATED",
                "source_ref": "LOCAL_MODEL_BOUNDED_REQUEST_POLICY",
            },
            "admission_mode": "BOUNDED",
        },
        "timeout_seconds": 60.0,
        "concurrency_limit": 1,
    }
    role_rows = [
        {
            "role_id": role_id,
            "order": order,
            "depends_on": list(ROLE_DEPENDENCIES[role_id]),
            "prompt_digest": "0" * 64,
            "response_schema_digest": "0" * 64,
            "primary": route,
            "fallbacks": [],
        }
        for order, role_id in enumerate(MODEL_ROLE_IDS, start=1)
    ]
    binding = build_team_binding({
        "schema_id": BINDING_SCHEMA_ID,
        "run_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "task_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "task_payload_digest": "0" * 64,
        "snapshot_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "snapshot_hash": "0" * 64,
        "evidence_digest": "0" * 64,
        "account_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "profile_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "account_profile_binding_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "strategy_version": "paper-default@1",
        "preset_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        "preset_version": "paper-default@1",
        "preset_digest": "0" * 64,
        "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
        "created_at": "2000-01-01T00:00:00+00:00",
        "expires_at": "2000-01-01T00:01:00+00:00",
        "role_spec_version": ROLE_SPEC_VERSION,
        "roles": role_rows,
        "usage_grant": {
            "grant_id": "local-model-route-template",
            "version": 1,
            "account_id": "CONFIG7-LOCAL-MODEL-ROUTES",
        },
    })
    return [
        {"role_id": role["role_id"], "primary": role["primary"], "fallbacks": role["fallbacks"]}
        for role in binding["roles"]
    ]


def calendar_days_with_daily_reference(calendar, upcoming, *, as_of):
    """Keep the published latest complete day as well as the sourced horizon."""
    if (type(calendar) is not TradingCalendar or type(as_of) is not datetime
            or as_of.tzinfo is None or as_of.utcoffset() is None
            or type(upcoming) is not tuple or not upcoming):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_CALENDAR_INVALID")
    local = as_of.astimezone(SHANGHAI)
    days = tuple(calendar.days)
    if (not calendar.covers(local.date()) or not set(upcoming).issubset(days)
            or tuple(sorted(set(upcoming))) != upcoming or upcoming[0] < local.date().isoformat()):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_CALENDAR_INVALID")
    completed = [day for day in days if datetime.combine(
        datetime.fromisoformat(day).date(), DAILY_COMPLETION_TIME, SHANGHAI,
    ) <= local]
    if not completed:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_CALENDAR_REFERENCE_MISSING")
    return tuple(sorted(set((completed[-1], *upcoming))))


def prepare_daily_derivation_selection(selection, *, trading_days, calendar_id, team_role_routes):
    """Add server-owned /10 identities to resolved human choices, without I/O."""
    if (type(selection) is not dict or _BOUND_FIELDS & set(selection)
            or type(trading_days) is not tuple or not trading_days
            or tuple(sorted(set(trading_days))) != trading_days):
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_DERIVATION_INVALID")
    provider = selection.get("data_binding_id")
    if type(provider) is not str or provider not in _DAILY_SOURCES:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_SOURCE_INVALID")
    override = selection.get("schedule", {})
    if type(override) is not dict or set(override) - _SCHEDULE_CHOICES:
        raise PaperAccountConfigError("ACCOUNT_CONFIG_DAILY_SCHEDULE_INVALID")
    # Retain the original scheduler lateness/uncertainty defaults (60/1).
    # No additional intraday trigger is generated from this carrier window.
    schedule = ScheduleManifest(
        schedule_id="PAPER-DAILY-RESEARCH@1", version=1,
        calendar_id=calendar_id, trading_days=trading_days,
        run_times=tuple(override.get("run_times", DAILY_DEFAULT_RUN_TIMES)),
        window_start=override.get("window_start", "00:00:00"),
        window_end=override.get("window_end", "23:59:59"),
        freeze_time=override.get("freeze_time", "23:59:59"),
        **{field: override[field] for field in (
            "max_lateness_seconds", "max_clock_uncertainty_seconds",
        ) if field in override},
    ).validated()
    risk = _risk_envelope(selection)
    # The listing-age default is the original account derivation default.
    risk.setdefault("minimum_listing_calendar_months", 12)
    policy = paper_default_daily_policy_from_config(
        policy_id="PAPER-DEFAULT-DAILY-POLICY@1",
        known_at=trading_days[0] + "T00:00:00+08:00",
        instruments=tuple(selection.get("symbols", ())),
        max_order_quantity=_CONFIG6_POLICY_MAX_ORDER_QUANTITY,
        participation_rate=_CONFIG6_POLICY_PARTICIPATION_RATE,
        daily_bar_source_provider_contract_ids=_DAILY_SOURCES[provider], **risk,
    )
    return {
        **selection, **risk, "trading_days": list(trading_days), "schedule": schedule.body(),
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "team_role_routes": team_role_routes,
        "daily_bar_source_provider_contract_ids": list(_DAILY_SOURCES[provider]),
        "daily_execution_bundle": build_daily_execution_bundle(policy),
    }
