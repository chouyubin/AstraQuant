"""CONTROLLED daily-scope policy draft checks; not Source/activation UAT.

These tests exercise only the pure draft builder over locally constructed
parents and proposal records.  They make no live, qualified, Source or
adoption claims.
"""

import hashlib
import json

import pytest

from aq_next.daily_scope_versions import (
    DailyScopeVersionProposal,
    KIND_CALENDAR,
    KIND_UNIVERSE,
)
from aq_next.execution.daily_scope_policy import (
    DRAFT_SCHEMA,
    DailyScopePolicyDraft,
    DailyScopePolicyError,
    draft_daily_scope_policy,
)
from aq_next.execution.lot_rules import board_lot_for, quantity_rule_for
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_daily_policy_from_config,
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import canonical

_KNOWN_AT = "2026-11-03T15:05:00+08:00"
_CALENDAR_ID = "controlled-calendar"
_UNIVERSE_ID = "controlled-universe"
_CURRENT_DAYS = ("2026-11-03", "2026-11-04")
_TARGET_DAY = "2026-11-03"  # known_at's China date, for certified quantity rules


def _parent() -> PaperDefaultPolicy:
    return paper_default_daily_policy_from_config(
        policy_id="controlled-daily-parent",
        known_at=_KNOWN_AT,
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=("controlled-daily-source/1",),
    )


def _calendar_proposal(
    *, items=("2026-11-04", "2026-11-05", "2026-11-06"),
    current_id=_CALENDAR_ID, version_hex="a",
) -> DailyScopeVersionProposal:
    return DailyScopeVersionProposal(
        kind=KIND_CALENDAR,
        base_id="controlled-calendar-base",
        current_id=current_id,
        version_id="dsv1-" + version_hex * 64,
        items=items,
        effective_from="2026-11-04",
        source_provider_id="controlled-calendar-source",
        source_digest="0" * 64,
        source_observed_at="2026-11-03T15:00:00+08:00",
    )


def _universe_proposal(
    *, items=("000001.SZ", "600000.SH", "688001.SH"),
    current_id=_UNIVERSE_ID, version_hex="b", months=12,
) -> DailyScopeVersionProposal:
    return DailyScopeVersionProposal(
        kind=KIND_UNIVERSE,
        base_id="controlled-universe-base",
        current_id=current_id,
        version_id="dsv1-" + version_hex * 64,
        items=items,
        effective_from="2026-11-04",
        source_provider_id="controlled-directory-source",
        source_digest="1" * 64,
        source_observed_at="2026-11-03T15:00:00+08:00",
        minimum_listing_calendar_months=months,
    )


def _stripped(manifest: dict) -> dict:
    return {
        key: value for key, value in manifest.items()
        if key not in {"policy_id", "rules"}
    }


def _draft(parent, **kwargs):
    kwargs.setdefault("calendar_id", _CALENDAR_ID)
    kwargs.setdefault("trading_days", _CURRENT_DAYS)
    kwargs.setdefault("universe_id", _UNIVERSE_ID)
    return draft_daily_scope_policy(parent, **kwargs)


def test_group1_full_scope_draft_rebuilds_certified_rules_and_protects_contract():
    parent = _parent()
    parent_manifest = parent.manifest()
    parent_manifest_before = canonical(parent_manifest)
    parent_rules_before = parent.rules
    cal = _calendar_proposal()
    uni = _universe_proposal()
    assert uni.minimum_listing_calendar_months == (
        parent.effective_minimum_listing_calendar_months
    )

    draft = _draft(
        parent, calendar_proposal=cal, universe_proposal=uni,
    )

    # Draft identity and scope fields.
    assert type(draft) is DailyScopePolicyDraft
    policy = draft.policy
    assert type(policy) is PaperDefaultPolicy
    assert policy.policy_id != parent.policy_id
    assert policy.policy_id.startswith("daily-scope-policy-")
    assert draft.calendar_id == cal.version_id
    assert draft.trading_days == cal.items
    assert draft.calendar_version_id == cal.version_id
    assert draft.universe_version_id == uni.version_id
    assert draft.parent_policy_digest == hashlib.sha256(
        parent_manifest_before.encode("utf-8"),
    ).hexdigest()

    manifest = policy.manifest()
    assert manifest["implementation"] == "paper-default-policy/10"
    assert len(manifest["rules"]) == len(uni.items)

    # Certified board/quantity rules for the new ordinary and STAR symbols.
    sz_rule = policy.rule_for_instrument("000001.SZ")
    star_rule = policy.rule_for_instrument("688001.SH")
    sz_cert = quantity_rule_for("000001.SZ", _TARGET_DAY)
    star_cert = quantity_rule_for("688001.SH", _TARGET_DAY)
    sz_lot = board_lot_for("000001.SZ").min_quantity
    star_lot = board_lot_for("688001.SH").min_quantity
    assert sz_lot != star_lot  # ordinary main board vs STAR board sizing
    for rule, cert, lot in (
        (sz_rule, sz_cert, sz_lot),
        (star_rule, star_cert, star_lot),
    ):
        assert rule.buy_step == cert.buy_step
        assert rule.max_quantity == min(1000, cert.maximum)
        assert rule.max_quantity >= cert.buy_minimum
        assert rule.max_position == lot * 10
    assert star_rule.max_position == star_lot * 10

    # Shared instrument keeps its original rule semantics.
    parent_shared = parent.rule_for_instrument("600000.SH")
    shared = policy.rule_for_instrument("600000.SH")
    assert shared == parent_shared

    # Protected manifest portions (fees, risk, quantity, source, lifecycle).
    assert _stripped(manifest) == _stripped(parent_manifest)
    assert policy.fee_profiles == parent.fee_profiles
    assert policy.known_at == parent.known_at
    assert policy.max_cash_fraction == parent.max_cash_fraction
    assert policy.max_order_quantity == parent.max_order_quantity
    assert policy.minimum_listing_calendar_months == (
        parent.minimum_listing_calendar_months
    )
    assert policy.participation_rate == parent.participation_rate
    assert policy.max_pairs == parent.max_pairs

    # Parent is not mutated.
    assert canonical(parent.manifest()) == parent_manifest_before
    assert parent.rules == parent_rules_before

    # Strict original /10 parser and canonical roundtrip.
    reparsed = paper_default_policy_from_manifest(
        json.loads(canonical(policy.manifest())),
    )
    assert canonical(reparsed.manifest()) == canonical(policy.manifest())

    # Record: JSON-safe, schema-tagged, hard authority facts.
    record = draft.record()
    assert record["schema"] == DRAFT_SCHEMA == (
        "AQN-PAPER-DAILY-SCOPE-POLICY-DRAFT/1"
    )
    assert record["policy_manifest"] == policy.manifest()
    assert record["calendar_id"] == draft.calendar_id
    assert record["trading_days"] == list(draft.trading_days)
    assert record["parent_policy_digest"] == draft.parent_policy_digest
    assert record["calendar_version_id"] == draft.calendar_version_id
    assert record["universe_version_id"] == draft.universe_version_id
    assert record["source_authority"] is False
    assert record["activation_authority"] is False
    assert json.dumps(record, allow_nan=False)


def test_group2_calendar_only_and_universe_only_keep_unaffected_fields():
    parent = _parent()
    parent_manifest = parent.manifest()
    cal = _calendar_proposal()
    uni = _universe_proposal()

    # Calendar-only: rules byte-identical, identity still distinct.
    cal_only = _draft(parent, calendar_proposal=cal)
    assert cal_only.policy.policy_id != parent.policy_id
    assert cal_only.policy.rules == parent.rules
    assert _stripped(cal_only.policy.manifest()) == _stripped(parent_manifest)
    assert cal_only.calendar_id == cal.version_id
    assert cal_only.trading_days == cal.items
    assert cal_only.calendar_version_id == cal.version_id
    assert cal_only.universe_version_id is None
    cal_again = _draft(parent, calendar_proposal=cal)
    assert cal_again.policy.policy_id == cal_only.policy.policy_id

    # Universe-only: current calendar retained verbatim, shared rule kept.
    uni_only = _draft(parent, universe_proposal=uni)
    assert uni_only.policy.policy_id != parent.policy_id
    assert uni_only.policy.policy_id != cal_only.policy.policy_id
    assert uni_only.calendar_id == _CALENDAR_ID
    assert uni_only.trading_days == _CURRENT_DAYS
    assert uni_only.calendar_version_id is None
    assert uni_only.universe_version_id == uni.version_id
    assert _stripped(uni_only.policy.manifest()) == _stripped(parent_manifest)
    assert uni_only.policy.rules[
        [rule.instrument_id for rule in uni_only.policy.rules].index("600000.SH")
    ] == parent.rule_for_instrument("600000.SH")
    uni_again = _draft(parent, universe_proposal=uni)
    assert uni_again.policy.policy_id == uni_only.policy.policy_id

    # Deterministic identity: same inputs -> same id; different scope -> new id.
    assert cal_only.policy.policy_id != uni_only.policy.policy_id
    assert canonical(parent.manifest()) == canonical(parent_manifest)


def test_group3_scope_link_threshold_calendar_and_parent_refusals():
    parent = _parent()

    # Wrong proposal kind for its purpose.
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent, calendar_proposal=_universe_proposal())
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_PROPOSAL_LINK_INVALID"

    # Wrong current links on both purposes.
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(
            parent,
            calendar_proposal=_calendar_proposal(current_id="other-calendar"),
        )
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_PROPOSAL_LINK_INVALID"
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(
            parent,
            universe_proposal=_universe_proposal(current_id="other-universe"),
        )
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_PROPOSAL_LINK_INVALID"

    # D024 threshold must equal the parent's effective listing months.
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent, universe_proposal=_universe_proposal(months=6))
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_LISTING_MONTHS_MISMATCH"

    # Malformed current calendar day tuples.
    for bad_days in (
        ["2026-11-03", "2026-11-04"],               # not a tuple
        ("2026-11-04", "2026-02-30"),               # not a real date
        ("2026-11-05", "2026-11-04"),               # not sorted
        ("2026-11-04", "2026-11-04"),               # not unique
        (),                                        # empty
    ):
        with pytest.raises(DailyScopePolicyError) as excinfo:
            _draft(parent, trading_days=bad_days)
        assert excinfo.value.code == "DAILY_SCOPE_POLICY_INPUT_INVALID"
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent, calendar_id=" controlled-calendar")
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_INPUT_INVALID"

    # Wrong proposal object type.
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent, calendar_proposal={"kind": KIND_CALENDAR})
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_INPUT_INVALID"

    # Non-daily parent cannot be drafted.
    intraday = paper_default_policy_from_config(
        policy_id="controlled-intraday", known_at=_KNOWN_AT,
        instruments=("600000.SH",),
    )
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(intraday, calendar_proposal=_calendar_proposal())
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_PARENT_INVALID"

    # Missing change: no proposal at all.
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent)
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_CHANGE_MISSING"

    # Missing change: calendar proposal semantically equals the current days.
    unchanged_cal = _calendar_proposal(items=_CURRENT_DAYS)
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent, calendar_proposal=unchanged_cal)
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_CHANGE_MISSING"

    # Missing change: universe proposal equals the parent instrument set.
    unchanged_uni = _universe_proposal(items=("600000.SH",))
    with pytest.raises(DailyScopePolicyError) as excinfo:
        _draft(parent, universe_proposal=unchanged_uni)
    assert excinfo.value.code == "DAILY_SCOPE_POLICY_CHANGE_MISSING"

