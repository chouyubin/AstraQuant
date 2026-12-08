"""Compose and cold-rehydrate an inert future daily-scope task draft.

This module joins already-validated immutable data: the original daily
``PaperDefaultPolicy``, the current ``ScheduleManifest``, a public
``DailyScopeSourceProposals`` bundle, the original proposal archive helpers and
the canonical task binding.  It creates no path, database, current pointer,
event, Source observation, activation fact or account/runtime state.  A
successful result is only deterministic data for Main to revalidate and adopt
separately.

Preparation calls the original pure policy draft builder before any archive
write and archives each supplied proposal through the original immutable
SnapshotStore helper.  Rehydration is deliberately cold: it parses the existing
strict binding, reads only the proposals referenced by that binding, rebuilds
the original policy draft and compares the complete linkage.  Neither path
invokes Ledger, Runtime, Resources or Scheduler methods other than immutable
``ScheduleManifest`` validation, and neither issues or infers Source,
licensing, readiness or activation authority.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import json
from typing import Any

from aq_next.daily_scope_archive import (
    DailyScopeArchiveError,
    archive_daily_scope_proposal,
    read_daily_scope_proposal,
)
from aq_next.daily_scope_binding import (
    SCHEMA_ID,
    DailyScopeBindingError,
    canonical_daily_scope_task_binding,
    parse_daily_scope_task_binding,
)
from aq_next.daily_scope_versions import DailyScopeVersionProposal
from aq_next.data.daily_scope_source import DailyScopeSourceProposals
from aq_next.execution.daily_scope_policy import (
    DailyScopePolicyDraft,
    DailyScopePolicyError,
    draft_daily_scope_policy,
)
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.paper_scheduler import PaperSchedulerError, ScheduleManifest


SCOPE_ID_PREFIX = "daily-scope-"
_PREFLIGHT_REFERENCE = "snapshot-content:sha256:" + "0" * 64
_PROBE_SCOPE_ID = "daily-scope-canonical-fields-probe"


class DailyScopePreparationError(ValueError):
    """Stable public refusal for task-draft composition or cold rehydration."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _binding_fields(
    *,
    account_id: str,
    configuration_digest: str,
    parent_scope_id: str,
    parent_policy: PaperDefaultPolicy,
    policy_draft: DailyScopePolicyDraft,
    universe_id: str,
    source_state_digest: str,
    calendar_proposal_ref: str | None,
    universe_proposal_ref: str | None,
) -> dict[str, Any]:
    return {
        "schema_id": SCHEMA_ID,
        "account_id": account_id,
        "root_configuration_digest": configuration_digest,
        "parent_scope_id": parent_scope_id,
        "parent_policy_id": parent_policy.policy_id,
        "parent_policy_digest": policy_draft.parent_policy_digest,
        "policy_id": policy_draft.policy.policy_id,
        "calendar_id": policy_draft.calendar_id,
        "universe_id": universe_id,
        "source_state_digest": source_state_digest,
        "calendar_proposal_ref": calendar_proposal_ref,
        "universe_proposal_ref": universe_proposal_ref,
        "source_authority": False,
        "activation_authority": False,
    }


def _build_binding(fields: dict[str, Any]) -> tuple[dict[str, Any], str]:
    """Validate public fields, derive the scope id and return canonical JSON."""
    probe = dict(fields)
    probe["scope_id"] = _PROBE_SCOPE_ID
    try:
        canonical_daily_scope_task_binding(probe)
    except DailyScopeBindingError as exc:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
            exc.code,
        ) from exc

    without_scope_id = {key: value for key, value in fields.items() if key != "scope_id"}
    scope_id = SCOPE_ID_PREFIX + hashlib.sha256(
        _canonical_json(without_scope_id).encode("utf-8")
    ).hexdigest()
    binding = dict(fields, scope_id=scope_id)
    try:
        binding_json = canonical_daily_scope_task_binding(binding)
        parsed = parse_daily_scope_task_binding(binding_json)
    except DailyScopeBindingError as exc:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
            exc.code,
        ) from exc
    if parsed != binding or parsed["scope_id"] != scope_id:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
            "canonical binding did not round-trip through the original parser",
        )
    return binding, binding_json


def _policy_refusal(exc: DailyScopePolicyError) -> DailyScopePreparationError:
    mapping = {
        "DAILY_SCOPE_POLICY_INPUT_INVALID": "DAILY_SCOPE_PREPARATION_INPUT_INVALID",
        "DAILY_SCOPE_POLICY_PROPOSAL_LINK_INVALID":
            "DAILY_SCOPE_PREPARATION_PROPOSAL_LINK_INVALID",
        "DAILY_SCOPE_POLICY_CHANGE_MISSING":
            "DAILY_SCOPE_PREPARATION_CHANGE_MISSING",
        "DAILY_SCOPE_POLICY_LISTING_MONTHS_MISMATCH":
            "DAILY_SCOPE_PREPARATION_PROPOSAL_LINK_INVALID",
    }
    return DailyScopePreparationError(
        mapping.get(
            exc.code,
            "DAILY_SCOPE_PREPARATION_POLICY_DRAFT_FAILED",
        ),
        exc.code,
    )


def _archive_write_refusal(exc: DailyScopeArchiveError) -> DailyScopePreparationError:
    mapping = {
        "DAILY_SCOPE_ARCHIVE_ACCOUNT_ID_INVALID":
            "DAILY_SCOPE_PREPARATION_INPUT_INVALID",
        "DAILY_SCOPE_ARCHIVE_CONFIGURATION_DIGEST_INVALID":
            "DAILY_SCOPE_PREPARATION_INPUT_INVALID",
        "DAILY_SCOPE_ARCHIVE_ACCOUNT_MISMATCH":
            "DAILY_SCOPE_PREPARATION_ACCOUNT_MISMATCH",
        "DAILY_SCOPE_ARCHIVE_CONFIGURATION_MISMATCH":
            "DAILY_SCOPE_PREPARATION_CONFIGURATION_MISMATCH",
        "DAILY_SCOPE_ARCHIVE_STORE_INVALID":
            "DAILY_SCOPE_PREPARATION_STORE_INVALID",
        "DAILY_SCOPE_ARCHIVE_PROPOSAL_INVALID":
            "DAILY_SCOPE_PREPARATION_PROPOSAL_INVALID",
    }
    return DailyScopePreparationError(
        mapping.get(
            exc.code,
            "DAILY_SCOPE_PREPARATION_ARCHIVE_WRITE_FAILED",
        ),
        exc.code,
    )


def _cold_read_refusal(exc: DailyScopeArchiveError) -> DailyScopePreparationError:
    mapping = {
        "DAILY_SCOPE_ARCHIVE_ACCOUNT_MISMATCH":
            "DAILY_SCOPE_PREPARATION_ACCOUNT_MISMATCH",
        "DAILY_SCOPE_ARCHIVE_CONFIGURATION_MISMATCH":
            "DAILY_SCOPE_PREPARATION_CONFIGURATION_MISMATCH",
        "DAILY_SCOPE_ARCHIVE_NOT_FOUND":
            "DAILY_SCOPE_PREPARATION_ARTIFACT_MISSING",
        "DAILY_SCOPE_ARCHIVE_CONTENT_HASH_MISMATCH":
            "DAILY_SCOPE_PREPARATION_ARTIFACT_TAMPERED",
        "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID":
            "DAILY_SCOPE_PREPARATION_ARTIFACT_TAMPERED",
        "DAILY_SCOPE_ARCHIVE_RECORD_INVALID":
            "DAILY_SCOPE_PREPARATION_ARTIFACT_TAMPERED",
        "DAILY_SCOPE_ARCHIVE_ROUND_TRIP_INVALID":
            "DAILY_SCOPE_PREPARATION_ARTIFACT_TAMPERED",
        "DAILY_SCOPE_ARCHIVE_STORE_INVALID":
            "DAILY_SCOPE_PREPARATION_STORE_INVALID",
        "DAILY_SCOPE_ARCHIVE_STORE_FAILURE":
            "DAILY_SCOPE_PREPARATION_STORE_READ_FAILED",
        "DAILY_SCOPE_ARCHIVE_REFERENCE_INVALID":
            "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
    }
    return DailyScopePreparationError(
        mapping.get(
            exc.code,
            "DAILY_SCOPE_PREPARATION_ARTIFACT_INVALID",
        ),
        exc.code,
    )


def _validated_schedule(schedule: object) -> ScheduleManifest:
    if type(schedule) is not ScheduleManifest:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_INPUT_INVALID",
            "schedule must be the exact ScheduleManifest type",
        )
    try:
        schedule.validated()
    except PaperSchedulerError as exc:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_SCHEDULE_INVALID",
            exc.code,
        ) from exc
    return schedule


def _require_proposals(proposals: object) -> DailyScopeSourceProposals:
    if type(proposals) is not DailyScopeSourceProposals:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_PROPOSALS_INVALID",
            "proposals must be the exact DailyScopeSourceProposals type",
        )
    return proposals


@dataclass(frozen=True)
class DailyScopeTaskDraft:
    """Immutable, non-authoritative daily-scope preparation result."""

    policy_draft: DailyScopePolicyDraft
    schedule: ScheduleManifest
    binding_json: str

    def __post_init__(self) -> None:
        if type(self.policy_draft) is not DailyScopePolicyDraft:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_DRAFT_INVALID",
                "policy_draft must be the exact DailyScopePolicyDraft type",
            )
        if type(self.schedule) is not ScheduleManifest:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_DRAFT_INVALID",
                "schedule must be the exact ScheduleManifest type",
            )
        try:
            binding = parse_daily_scope_task_binding(self.binding_json)
            self.schedule.validated()
        except DailyScopeBindingError as exc:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
                exc.code,
            ) from exc
        except PaperSchedulerError as exc:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_SCHEDULE_INVALID",
                exc.code,
            ) from exc

        if self.schedule.daily_scope_binding_json != self.binding_json:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_DRAFT_INVALID",
                "schedule does not carry this exact binding",
            )
        if (
            self.schedule.calendar_id != self.policy_draft.calendar_id
            or self.schedule.trading_days != self.policy_draft.trading_days
        ):
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_DRAFT_INVALID",
                "schedule calendar/day output differs from the policy draft",
            )
        try:
            scope_id = SCOPE_ID_PREFIX + hashlib.sha256(
                _canonical_json(
                    {key: value for key, value in binding.items() if key != "scope_id"}
                ).encode("utf-8")
            ).hexdigest()
        except (TypeError, ValueError, UnicodeError) as exc:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
                "binding scope identity is not canonical",
            ) from exc
        if binding["scope_id"] != scope_id:
            raise DailyScopePreparationError(
                "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
                "binding scope identity is not deterministic",
            )

    def record(self) -> dict[str, Any]:
        """Small public projection; it grants no Source or activation authority."""
        binding = parse_daily_scope_task_binding(self.binding_json)
        return {
            "scope_id": binding["scope_id"],
            "policy_id": binding["policy_id"],
            "parent_policy_id": binding["parent_policy_id"],
            "calendar_id": self.schedule.calendar_id,
            "universe_id": binding["universe_id"],
            "schedule_id": self.schedule.schedule_id,
            "schedule_version": self.schedule.version,
            "trading_days": list(self.schedule.trading_days),
            "binding": binding,
            "source_authority": False,
            "activation_authority": False,
        }


def prepare_daily_scope_task_draft(
    store: Any,
    *,
    account_id: str,
    configuration_digest: str,
    parent_scope_id: str,
    parent_policy: PaperDefaultPolicy,
    calendar_id: str,
    trading_days: tuple[str, ...],
    universe_id: str,
    schedule: ScheduleManifest,
    proposals: DailyScopeSourceProposals,
) -> DailyScopeTaskDraft:
    """Compose one deterministic future task draft without adopting anything."""
    source_proposals = _require_proposals(proposals)
    current_schedule = _validated_schedule(schedule)

    try:
        policy_draft = draft_daily_scope_policy(
            parent_policy,
            calendar_id=calendar_id,
            trading_days=trading_days,
            universe_id=universe_id,
            calendar_proposal=source_proposals.calendar,
            universe_proposal=source_proposals.universe,
        )
    except DailyScopePolicyError as exc:
        raise _policy_refusal(exc) from exc

    if (
        current_schedule.calendar_id != calendar_id
        or current_schedule.trading_days != trading_days
    ):
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_SCHEDULE_MISMATCH",
            "schedule calendar_id/trading_days do not match the current scope inputs",
        )

    next_universe_id = (
        source_proposals.universe.version_id
        if source_proposals.universe is not None
        else universe_id
    )

    # Validate every non-archive binding fact before the first store write.
    _build_binding(_binding_fields(
        account_id=account_id,
        configuration_digest=configuration_digest,
        parent_scope_id=parent_scope_id,
        parent_policy=parent_policy,
        policy_draft=policy_draft,
        universe_id=next_universe_id,
        source_state_digest=source_proposals.source_state_digest,
        calendar_proposal_ref=_PREFLIGHT_REFERENCE
        if source_proposals.calendar is not None else None,
        universe_proposal_ref=_PREFLIGHT_REFERENCE
        if source_proposals.universe is not None else None,
    ))

    calendar_ref: str | None = None
    if source_proposals.calendar is not None:
        try:
            calendar_ref = archive_daily_scope_proposal(
                store,
                source_proposals.calendar,
                account_id=account_id,
                configuration_digest=configuration_digest,
            )
        except DailyScopeArchiveError as exc:
            raise _archive_write_refusal(exc) from exc

    universe_ref: str | None = None
    if source_proposals.universe is not None:
        try:
            universe_ref = archive_daily_scope_proposal(
                store,
                source_proposals.universe,
                account_id=account_id,
                configuration_digest=configuration_digest,
            )
        except DailyScopeArchiveError as exc:
            raise _archive_write_refusal(exc) from exc

    _binding, binding_json = _build_binding(_binding_fields(
        account_id=account_id,
        configuration_digest=configuration_digest,
        parent_scope_id=parent_scope_id,
        parent_policy=parent_policy,
        policy_draft=policy_draft,
        universe_id=next_universe_id,
        source_state_digest=source_proposals.source_state_digest,
        calendar_proposal_ref=calendar_ref,
        universe_proposal_ref=universe_ref,
    ))
    next_schedule = replace(
        current_schedule,
        version=current_schedule.version + 1,
        calendar_id=policy_draft.calendar_id,
        trading_days=policy_draft.trading_days,
        daily_scope_binding_json=binding_json,
    )
    return DailyScopeTaskDraft(
        policy_draft=policy_draft,
        schedule=next_schedule,
        binding_json=binding_json,
    )


def rehydrate_daily_scope_task_draft(
    store: Any,
    *,
    schedule: ScheduleManifest,
    account_id: str,
    configuration_digest: str,
    parent_scope_id: str,
    parent_policy: PaperDefaultPolicy,
    calendar_id: str,
    trading_days: tuple[str, ...],
    universe_id: str,
) -> DailyScopeTaskDraft:
    """Cold-rehydrate one existing draft; this path never writes or repairs."""
    current_schedule = _validated_schedule(schedule)
    binding_json = current_schedule.daily_scope_binding_json
    if binding_json is None:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_BINDING_MISSING",
            "schedule has no daily-scope task binding",
        )
    try:
        binding = parse_daily_scope_task_binding(binding_json)
    except DailyScopeBindingError as exc:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_BINDING_INVALID",
            exc.code,
        ) from exc

    if binding["account_id"] != account_id:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_ACCOUNT_MISMATCH",
            "binding account differs from the expected account",
        )
    if binding["root_configuration_digest"] != configuration_digest:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_CONFIGURATION_MISMATCH",
            "binding root configuration differs from the expected configuration",
        )
    if binding["parent_scope_id"] != parent_scope_id:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_PARENT_MISMATCH",
            "binding parent scope differs from the expected parent scope",
        )
    if type(parent_policy) is not PaperDefaultPolicy:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_INPUT_INVALID",
            "parent_policy must be the exact PaperDefaultPolicy type",
        )
    if binding["parent_policy_id"] != parent_policy.policy_id:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_PARENT_MISMATCH",
            "binding parent policy differs from the expected parent policy",
        )

    def cold_proposal(reference: str | None) -> DailyScopeVersionProposal | None:
        if reference is None:
            return None
        try:
            return read_daily_scope_proposal(
                store,
                reference,
                expected_account_id=account_id,
                expected_configuration_digest=configuration_digest,
            )
        except DailyScopeArchiveError as exc:
            raise _cold_read_refusal(exc) from exc

    calendar_proposal = cold_proposal(binding["calendar_proposal_ref"])
    universe_proposal = cold_proposal(binding["universe_proposal_ref"])

    try:
        policy_draft = draft_daily_scope_policy(
            parent_policy,
            calendar_id=calendar_id,
            trading_days=trading_days,
            universe_id=universe_id,
            calendar_proposal=calendar_proposal,
            universe_proposal=universe_proposal,
        )
    except DailyScopePolicyError as exc:
        raise _policy_refusal(exc) from exc

    expected_universe_id = (
        universe_proposal.version_id
        if universe_proposal is not None
        else universe_id
    )
    expected, expected_json = _build_binding(_binding_fields(
        account_id=account_id,
        configuration_digest=configuration_digest,
        parent_scope_id=parent_scope_id,
        parent_policy=parent_policy,
        policy_draft=policy_draft,
        universe_id=expected_universe_id,
        # Strict parsing checks this public digest's shape only.  The cold
        # signature has no independent Source observation, so no provenance,
        # readiness or activation assertion is derived from it.
        source_state_digest=binding["source_state_digest"],
        calendar_proposal_ref=binding["calendar_proposal_ref"],
        universe_proposal_ref=binding["universe_proposal_ref"],
    ))
    if expected != binding or expected_json != binding_json:
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_BINDING_MISMATCH",
            "reconstructed public linkage differs from the stored binding",
        )

    if (
        current_schedule.calendar_id != policy_draft.calendar_id
        or current_schedule.trading_days != policy_draft.trading_days
    ):
        raise DailyScopePreparationError(
            "DAILY_SCOPE_PREPARATION_SCHEDULE_MISMATCH",
            "schedule calendar/day output differs from the reconstructed draft",
        )

    return DailyScopeTaskDraft(
        policy_draft=policy_draft,
        schedule=current_schedule,
        binding_json=binding_json,
    )


__all__ = [
    "DailyScopePreparationError",
    "DailyScopeTaskDraft",
    "prepare_daily_scope_task_draft",
    "rehydrate_daily_scope_task_draft",
    "SCOPE_ID_PREFIX",
]