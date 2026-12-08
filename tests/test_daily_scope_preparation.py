"""CONTROLLED daily-scope task-draft preparation checks; no live/Source UAT.

These three groups exercise only immutable local data, the original proposal
archive and the original pure policy/binding/schedule APIs.  They create no
scheduler, Ledger, Runtime, account, activation or Source state.
"""

from __future__ import annotations

from dataclasses import replace
import hashlib
import json
from pathlib import Path

import pytest

from aq_next.daily_scope_binding import (
    canonical_daily_scope_task_binding,
    parse_daily_scope_task_binding,
)
from aq_next.daily_scope_preparation import (
    DailyScopePreparationError,
    DailyScopeTaskDraft,
    prepare_daily_scope_task_draft,
    rehydrate_daily_scope_task_draft,
)
from aq_next.daily_scope_versions import DailyScopeVersionProposal
from aq_next.data.daily_scope_source import DailyScopeSourceProposals
from aq_next.execution.daily_scope_policy import DailyScopePolicyDraft
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_daily_policy_from_config,
)
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.data.snapshots import SnapshotStore
from aq_next.persistence.profile_lease import ProfileLease


ACCOUNT_ID = "paper-account-066"
CONFIGURATION_DIGEST = "c" * 64
PARENT_SCOPE_ID = "parent-scope-066"
_CALENDAR_ID = "controlled-calendar"
_UNIVERSE_ID = "controlled-universe"
_CURRENT_DAYS = ("2026-11-03", "2026-11-04")
_KNOWN_AT = "2026-11-03T15:05:00+08:00"
_SOURCE_STATE_DIGEST = "3" * 64


def _parent() -> PaperDefaultPolicy:
    return paper_default_daily_policy_from_config(
        policy_id="controlled-daily-parent-066",
        known_at=_KNOWN_AT,
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=("controlled-daily-source/1",),
    )


def _calendar_proposal(
    *,
    items=("2026-11-04", "2026-11-05", "2026-11-06"),
    current_id=_CALENDAR_ID,
    version_hex="a",
) -> DailyScopeVersionProposal:
    return DailyScopeVersionProposal(
        kind="CALENDAR",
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
    parent: PaperDefaultPolicy,
    *,
    items=("000001.SZ", "600000.SH", "688001.SH"),
    current_id=_UNIVERSE_ID,
    version_hex="b",
) -> DailyScopeVersionProposal:
    return DailyScopeVersionProposal(
        kind="UNIVERSE",
        base_id="controlled-universe-base",
        current_id=current_id,
        version_id="dsv1-" + version_hex * 64,
        items=items,
        effective_from="2026-11-04",
        source_provider_id="controlled-directory-source",
        source_digest="1" * 64,
        source_observed_at="2026-11-03T15:00:00+08:00",
        minimum_listing_calendar_months=(
            parent.effective_minimum_listing_calendar_months
        ),
    )


def _proposals(
    parent: PaperDefaultPolicy,
    *,
    calendar: DailyScopeVersionProposal | None,
    universe: DailyScopeVersionProposal | None,
) -> DailyScopeSourceProposals:
    return DailyScopeSourceProposals(
        subject_digest="s" * 64,
        source_state_digest=_SOURCE_STATE_DIGEST,
        observation_generation=6,
        calendar=calendar,
        universe=universe,
    )


def _schedule() -> ScheduleManifest:
    return ScheduleManifest(
        schedule_id="paper-daily-066",
        version=7,
        calendar_id=_CALENDAR_ID,
        trading_days=_CURRENT_DAYS,
        run_times=("09:00:00", "14:30:00"),
        window_start="08:55:00",
        window_end="14:35:00",
        freeze_time="14:40:00",
        max_lateness_seconds=45,
        max_clock_uncertainty_seconds=3,
        timezone="Asia/Shanghai",
    )


def _args(parent: PaperDefaultPolicy, **overrides):
    args = dict(
        account_id=ACCOUNT_ID,
        configuration_digest=CONFIGURATION_DIGEST,
        parent_scope_id=PARENT_SCOPE_ID,
        parent_policy=parent,
        calendar_id=_CALENDAR_ID,
        trading_days=_CURRENT_DAYS,
        universe_id=_UNIVERSE_ID,
        schedule=_schedule(),
    )
    args.update(overrides)
    return args


def _rehydrate_args(parent: PaperDefaultPolicy, **overrides):
    """Use the original current scope inputs while taking schedule separately."""
    schedule = overrides.pop("schedule", None)
    for key in ("calendar_id", "trading_days", "universe_id"):
        overrides.pop(key, None)
    args = _args(parent)
    args.pop("schedule")
    args.update(overrides)
    if schedule is not None:
        args["schedule"] = schedule
    return args

def _file_names(root: Path) -> frozenset[str]:
    return frozenset(
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file()
    )


@pytest.fixture
def preparation_env(tmp_path):
    profile_root = tmp_path / "profile"
    snapshot_root = profile_root / "imports" / "market_snapshots"
    lease = ProfileLease.acquire(profile_root)
    store = SnapshotStore(snapshot_root, profile_lease=lease)
    try:
        yield store, lease, snapshot_root
    finally:
        try:
            lease.close()
        except Exception:
            pass


def test_group1_roundtrip_preserves_schedule_terms_parent_and_deterministic_identity(
    preparation_env,
):
    store, _lease, snapshot_root = preparation_env
    parent = _parent()
    parent_manifest = parent.manifest()
    parent_rules = parent.rules
    current_schedule = _schedule()
    proposals = _proposals(
        parent,
        calendar=_calendar_proposal(),
        universe=_universe_proposal(parent),
    )

    draft = prepare_daily_scope_task_draft(
        store,
        **_args(parent, schedule=current_schedule, proposals=proposals),
    )

    assert type(draft) is DailyScopeTaskDraft
    assert type(draft.policy_draft) is DailyScopePolicyDraft
    assert type(draft.schedule) is ScheduleManifest
    assert draft.schedule.validated() is draft.schedule
    assert draft.schedule.version == current_schedule.version + 1
    assert draft.schedule.calendar_id == draft.policy_draft.calendar_id
    assert draft.schedule.trading_days == draft.policy_draft.trading_days
    assert draft.schedule.daily_scope_binding_json == draft.binding_json
    assert draft.schedule.run_times == current_schedule.run_times
    assert draft.schedule.window_start == current_schedule.window_start
    assert draft.schedule.window_end == current_schedule.window_end
    assert draft.schedule.freeze_time == current_schedule.freeze_time
    assert (
        draft.schedule.max_lateness_seconds
        == current_schedule.max_lateness_seconds
    )
    assert (
        draft.schedule.max_clock_uncertainty_seconds
        == current_schedule.max_clock_uncertainty_seconds
    )
    assert draft.schedule.timezone == current_schedule.timezone
    assert draft.schedule.schema == current_schedule.schema
    assert draft.schedule.schedule_id == current_schedule.schedule_id
    assert "16:00:00" not in draft.schedule.run_times

    binding = parse_daily_scope_task_binding(draft.binding_json)
    public_without_scope = {
        key: value for key, value in binding.items() if key != "scope_id"
    }
    expected_scope_id = "daily-scope-" + hashlib.sha256(
        json.dumps(
            public_without_scope,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    assert binding["scope_id"] == expected_scope_id
    assert binding["account_id"] == ACCOUNT_ID
    assert binding["root_configuration_digest"] == CONFIGURATION_DIGEST
    assert binding["parent_scope_id"] == PARENT_SCOPE_ID
    assert binding["parent_policy_id"] == parent.policy_id
    assert binding["parent_policy_digest"] == (
        draft.policy_draft.parent_policy_digest
    )
    assert binding["policy_id"] == draft.policy_draft.policy.policy_id
    assert binding["calendar_id"] == draft.policy_draft.calendar_id
    assert binding["universe_id"] == proposals.universe.version_id
    assert binding["source_state_digest"] == _SOURCE_STATE_DIGEST
    assert binding["source_authority"] is False
    assert binding["activation_authority"] is False
    assert draft.record()["source_authority"] is False
    assert draft.record()["activation_authority"] is False

    # Both concrete public proposals are archived under the exact inputs.
    from aq_next.daily_scope_archive import read_daily_scope_proposal

    restored_calendar = read_daily_scope_proposal(
        store,
        binding["calendar_proposal_ref"],
        expected_account_id=ACCOUNT_ID,
        expected_configuration_digest=CONFIGURATION_DIGEST,
    )
    restored_universe = read_daily_scope_proposal(
        store,
        binding["universe_proposal_ref"],
        expected_account_id=ACCOUNT_ID,
        expected_configuration_digest=CONFIGURATION_DIGEST,
    )
    assert restored_calendar == proposals.calendar
    assert restored_universe == proposals.universe

    # The cold path reads those refs and performs no store/file creation.
    cold_files = _file_names(snapshot_root)
    rehydrated = rehydrate_daily_scope_task_draft(
        store,
        **_rehydrate_args(
            parent,
            schedule=draft.schedule,
            calendar_id=draft.policy_draft.calendar_id,
            trading_days=draft.policy_draft.trading_days,
            universe_id=_UNIVERSE_ID,
        ),
    )
    assert rehydrated == draft
    assert _file_names(snapshot_root) == cold_files

    # Preparation and rehydration do not mutate the supplied parent policy.
    assert parent.manifest() == parent_manifest
    assert parent.rules == parent_rules


def test_group2_single_kind_succeeds_and_change_linkage_or_binding_rejects(
    preparation_env,
):
    store, _lease, snapshot_root = preparation_env
    parent = _parent()

    calendar_only = prepare_daily_scope_task_draft(
        store,
        **_args(
            parent,
            proposals=_proposals(
                parent, calendar=_calendar_proposal(), universe=None,
            ),
        ),
    )
    calendar_binding = parse_daily_scope_task_binding(
        calendar_only.binding_json
    )
    assert calendar_binding["calendar_proposal_ref"] is not None
    assert calendar_binding["universe_proposal_ref"] is None
    assert calendar_binding["universe_id"] == _UNIVERSE_ID
    assert calendar_only.schedule.trading_days == (
        "2026-11-04", "2026-11-05", "2026-11-06",
    )

    universe_only = prepare_daily_scope_task_draft(
        store,
        **_args(
            parent,
            proposals=_proposals(
                parent, calendar=None, universe=_universe_proposal(parent),
            ),
        ),
    )
    universe_binding = parse_daily_scope_task_binding(
        universe_only.binding_json
    )
    assert universe_binding["calendar_proposal_ref"] is None
    assert universe_binding["universe_proposal_ref"] is not None
    assert universe_binding["calendar_id"] == _CALENDAR_ID
    assert universe_only.schedule.calendar_id == _CALENDAR_ID
    assert universe_only.schedule.trading_days == _CURRENT_DAYS

    files_before_refusals = _file_names(snapshot_root)

    with pytest.raises(DailyScopePreparationError) as unchanged:
        prepare_daily_scope_task_draft(
            store,
            **_args(
                parent,
                proposals=_proposals(
                    parent,
                    calendar=_calendar_proposal(items=_CURRENT_DAYS),
                    universe=_universe_proposal(
                        parent, items=("600000.SH",),
                    ),
                ),
            ),
        )
    assert unchanged.value.code == "DAILY_SCOPE_PREPARATION_CHANGE_MISSING"

    with pytest.raises(DailyScopePreparationError) as linkage:
        prepare_daily_scope_task_draft(
            store,
            **_args(
                parent,
                proposals=_proposals(
                    parent,
                    calendar=_calendar_proposal(
                        current_id="wrong-current-calendar",
                    ),
                    universe=None,
                ),
            ),
        )
    assert linkage.value.code == "DAILY_SCOPE_PREPARATION_PROPOSAL_LINK_INVALID"

    with pytest.raises(DailyScopePreparationError) as wrong_bundle:
        prepare_daily_scope_task_draft(
            store,
            **_args(parent, proposals=object()),
        )
    assert wrong_bundle.value.code == (
        "DAILY_SCOPE_PREPARATION_PROPOSALS_INVALID"
    )

    with pytest.raises(DailyScopePreparationError) as schedule_mismatch:
        prepare_daily_scope_task_draft(
            store,
            **_args(
                parent,
                schedule=replace(_schedule(), calendar_id="other-calendar"),
                proposals=_proposals(
                    parent, calendar=_calendar_proposal(), universe=None,
                ),
            ),
        )
    assert schedule_mismatch.value.code == (
        "DAILY_SCOPE_PREPARATION_SCHEDULE_MISMATCH"
    )

    valid_proposals = _proposals(
        parent, calendar=_calendar_proposal(), universe=None,
    )
    bad_public_inputs = (
        {"account_id": ""},
        {"configuration_digest": "C" * 64},
        {"parent_scope_id": "parent scope"},
        {"proposals": DailyScopeSourceProposals(
            subject_digest="s" * 64,
            source_state_digest="not-a-digest",
            observation_generation=6,
            calendar=_calendar_proposal(),
            universe=None,
        )},
    )
    for overrides in bad_public_inputs:
        args = _args(parent, proposals=valid_proposals)
        args.update(overrides)
        with pytest.raises(DailyScopePreparationError) as refusal:
            prepare_daily_scope_task_draft(store, **args)
        assert refusal.value.code in {
            "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
            "DAILY_SCOPE_PREPARATION_INPUT_INVALID",
        }

    # Rejected inputs are checked before either proposal archive write.
    assert _file_names(snapshot_root) == files_before_refusals


def test_group3_cold_artifact_account_parent_and_schedule_tamper_reject(
    preparation_env,
):
    store, _lease, snapshot_root = preparation_env
    parent = _parent()
    proposals = _proposals(
        parent,
        calendar=_calendar_proposal(),
        universe=_universe_proposal(parent),
    )
    prepared = prepare_daily_scope_task_draft(
        store,
        **_args(parent, proposals=proposals),
    )
    baseline = rehydrate_daily_scope_task_draft(
        store,
        **_rehydrate_args(
            parent,
            schedule=prepared.schedule,
            calendar_id=prepared.policy_draft.calendar_id,
            trading_days=prepared.policy_draft.trading_days,
        ),
    )
    assert baseline == prepared
    cold_files = _file_names(snapshot_root)

    with pytest.raises(DailyScopePreparationError) as account:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                parent,
                schedule=prepared.schedule,
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
                account_id="paper-account-other",
            ),
        )
    assert account.value.code == "DAILY_SCOPE_PREPARATION_ACCOUNT_MISMATCH"

    with pytest.raises(DailyScopePreparationError) as parent_scope:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                parent,
                schedule=prepared.schedule,
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
                parent_scope_id="parent-scope-tampered",
            ),
        )
    assert parent_scope.value.code == "DAILY_SCOPE_PREPARATION_PARENT_MISMATCH"

    other_parent = paper_default_daily_policy_from_config(
        policy_id="controlled-daily-parent-tampered",
        known_at=_KNOWN_AT,
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=("controlled-daily-source/1",),
    )
    with pytest.raises(DailyScopePreparationError) as parent_policy:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                other_parent,
                schedule=prepared.schedule,
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
            ),
        )
    assert parent_policy.value.code == "DAILY_SCOPE_PREPARATION_PARENT_MISMATCH"

    wrong_days = ("2026-11-07", "2026-11-08", "2026-11-09")
    with pytest.raises(DailyScopePreparationError) as schedule_days:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                parent,
                schedule=replace(
                    prepared.schedule, trading_days=wrong_days,
                ),
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
            ),
        )
    assert schedule_days.value.code == (
        "DAILY_SCOPE_PREPARATION_SCHEDULE_MISMATCH"
    )

    with pytest.raises(DailyScopePreparationError) as missing_binding:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                parent,
                schedule=replace(
                    prepared.schedule, daily_scope_binding_json=None,
                ),
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
            ),
        )
    assert missing_binding.value.code == (
        "DAILY_SCOPE_PREPARATION_BINDING_MISSING"
    )

    # A canonically re-signed binding still cannot invent a missing artifact.
    missing_fields = json.loads(prepared.binding_json)
    missing_ref = "snapshot-content:sha256:" + "0" * 64
    assert missing_ref != parse_daily_scope_task_binding(
        prepared.binding_json
    )["calendar_proposal_ref"]
    assert missing_ref != parse_daily_scope_task_binding(
        prepared.binding_json
    )["universe_proposal_ref"]
    missing_fields["calendar_proposal_ref"] = missing_ref
    missing_fields.pop("scope_id")
    missing_fields["scope_id"] = "daily-scope-" + hashlib.sha256(
        json.dumps(
            missing_fields,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    missing_text = canonical_daily_scope_task_binding(missing_fields)
    with pytest.raises(DailyScopePreparationError) as missing_artifact:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                parent,
                schedule=replace(
                    prepared.schedule,
                    daily_scope_binding_json=missing_text,
                ),
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
            ),
        )
    assert missing_artifact.value.code == (
        "DAILY_SCOPE_PREPARATION_ARTIFACT_MISSING"
    )

    # Controlled same-length corruption of this group's own archived artifact.
    calendar_ref = parse_daily_scope_task_binding(
        prepared.binding_json
    )["calendar_proposal_ref"]
    artifact_digest = calendar_ref.rsplit(":", 1)[1]
    artifact_path = store._disclosure_object_path(
        "artifacts", artifact_digest, suffix="", create=False,
    )
    raw = artifact_path.read_bytes()
    changed = raw.replace(
        b'"source_digest":"' + b"0" * 64,
        b'"source_digest":"' + b"d" * 64,
    )
    assert changed != raw and len(changed) == len(raw)
    artifact_path.write_bytes(changed)
    with pytest.raises(DailyScopePreparationError) as tampered:
        rehydrate_daily_scope_task_draft(
            store,
            **_rehydrate_args(
                parent,
                schedule=prepared.schedule,
                calendar_id=prepared.policy_draft.calendar_id,
                trading_days=prepared.policy_draft.trading_days,
            ),
        )
    assert tampered.value.code == (
        "DAILY_SCOPE_PREPARATION_ARTIFACT_TAMPERED"
    )

    # Cold refusals create no artifact, pointer, event or replacement file.
    assert _file_names(snapshot_root) == cold_files
