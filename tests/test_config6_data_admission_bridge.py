from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from aq_next.data import equity_disclosures, paper_market_data, paper_phase_evidence
from aq_next.data.trading_calendar import TradingCalendarProducer
from aq_next.paper_account_config import (
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.persistence.profile_lease import ProfileLease


def _seed(account_id: str) -> dict[str, object]:
    grant_id = "paper-model-grant-" + hashlib.sha256(
        account_id.encode("utf-8"),
    ).hexdigest()[:24]
    return {
        "schema": "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/2",
        "account_id": account_id,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": "a" * 64,
        "profile_lease_instance_nonce": "b" * 64,
        "profile_lease_lifecycle_generation": 3,
        "canonical_choices": {
            "model_name": "mimo-v2.6-pro",
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        },
        "public_model_route_projection_digest": "c" * 64,
        "public_model_route_generation": 4,
        "server_defaults": {
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "strategy_version": "paper-default@1",
            "schedule_id": "paper-default-schedule",
            "schedule_version": 2,
            "calendar_id": "CN-EXCHANGE-SSE",
            "calendar_digest": "d" * 64,
            "trading_days": ["2026-10-14", "2026-10-15"],
            "trusted_clock_display_name": "可信系统时钟",
        },
        "planned_grant_identity": {
            "account_id": account_id,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": account_id,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


@pytest.fixture
def admission_owners(tmp_path: Path):
    candidate = build_config6_prospective_candidate_v2(
        seed_payload=_seed("paper-account-data-admission"),
    )
    subject = build_config6_prospective_subject(candidate)
    foreign_candidate = build_config6_prospective_candidate_v2(
        seed_payload=_seed("paper-account-data-admission-foreign"),
    )
    foreign_subject = build_config6_prospective_subject(foreign_candidate)

    pit_owner = paper_market_data.ObservedPaperMarketData(
        (), lambda: pytest.fail("PIT bridge input validation sampled the clock"),
        provider_factories=(),
    )
    news_owner = equity_disclosures.EquityDisclosureProviderRegistry(())

    profile = tmp_path / "calendar-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calendar_owner = TradingCalendarProducer(
        profile,
        profile_lease=lease,
        fetch=lambda: pytest.fail("calendar bridge input validation fetched data"),
        clock=lambda: pytest.fail("calendar bridge input validation sampled the clock"),
    )

    owners = (
        (
            "PHASE_SOURCE",
            lambda value, issued_subject: paper_phase_evidence.admit_candidate(
                value, subject=issued_subject,
            ),
            "PHASE_SOURCE_CANDIDATE_INVALID",
        ),
        (
            "MINUTE_SOURCE",
            lambda value, issued_subject: paper_market_data.admit_candidate(
                value, subject=issued_subject,
            ),
            "PAPER_MINUTE_SOURCE_CANDIDATE_INVALID",
        ),
        (
            "PIT_RIGHTS",
            lambda value, issued_subject: pit_owner.admit_candidate(
                value, subject=issued_subject,
            ),
            "PAPER_CONFIG6_PIT_SOURCE_CANDIDATE_INVALID",
        ),
        (
            "CALENDAR",
            lambda value, issued_subject: calendar_owner.admit_candidate(
                value, subject=issued_subject,
            ),
            "CALENDAR_OWNER_CANDIDATE_INVALID",
        ),
        (
            "NEWS_RIGHTS",
            lambda value, issued_subject: news_owner.admit_candidate(
                value, subject=issued_subject,
            ),
            "PAPER_CONFIG6_NEWS_SOURCE_CANDIDATE_INVALID",
        ),
    )
    try:
        yield candidate, subject, foreign_subject, owners
    finally:
        lease.close()


@pytest.mark.parametrize("adapter_index", range(5))
def test_every_bridge_requires_exact_v2_candidate_and_issued_subject(
    admission_owners, adapter_index,
):
    candidate, subject, foreign_subject, owners = admission_owners
    owner_name, admit, invalid_code = owners[adapter_index]
    legacy_candidate = {
        "schema": "AQN-PAPER-CONFIG6-PROSPECTIVE-CANDIDATE/1",
    }

    with pytest.raises(Exception) as legacy_error:
        admit(legacy_candidate, subject)
    assert getattr(legacy_error.value, "code", None) == invalid_code

    with pytest.raises(Exception) as foreign_subject_error:
        admit(candidate, foreign_subject)
    assert getattr(foreign_subject_error.value, "code", None) == invalid_code

    assert owner_name
