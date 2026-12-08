"""Pure draft builder for a future daily-scope policy version (D023 / D024).

This module only drafts an immutable successor ``PaperDefaultPolicy`` for a
daily-open account whose calendar and/or universe scope will change in the
future.  It is never authority: a well-formed draft cannot activate itself,
grant or renew Source, change source-membership authorization, qualify
research, or authorize orders.  Shape, type, grade and digest facts read from
the supplied proposals remain ordinary data checks -- never Source proof and
never a clock/calendar qualification -- and ``record()`` hard-codes
``source_authority=False`` and ``activation_authority=False``.

Main owns original Source verification, account and current-parent lineage
revalidation, old-order preservation, actual registration, effective scope,
scheduler/runtime adoption, publication and docs.  This module performs no
persistence, no filesystem or settings access, and calls no Ledger,
scheduler, session, runtime or resources method.

The successor's per-instrument rules are built only through the original
installed factory (``paper_default_daily_policy_from_config``) and its
certified exchange/quantity sources, then re-checked with the original strict
``/10`` manifest parser and a canonical roundtrip.  Every fee profile,
risk bound, quantity/capacity/participation/source contract and next-open
lifecycle term of the parent is retained, or the draft refuses; a nonstandard
parent that cannot be losslessly rebuilt is refused, never defaulted or
reduced.

Stable public error codes:

* ``DAILY_SCOPE_POLICY_PARENT_INVALID``
* ``DAILY_SCOPE_POLICY_INPUT_INVALID``
* ``DAILY_SCOPE_POLICY_PROPOSAL_LINK_INVALID``
* ``DAILY_SCOPE_POLICY_CHANGE_MISSING``
* ``DAILY_SCOPE_POLICY_LISTING_MONTHS_MISMATCH``
* ``DAILY_SCOPE_POLICY_REBUILD_FAILED``
* ``DAILY_SCOPE_POLICY_CONTRACT_CHANGED``
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
import json
import re

from aq_next.daily_scope_versions import (
    DailyScopeVersionProposal,
    KIND_CALENDAR,
    KIND_UNIVERSE,
)
from aq_next.execution.lot_rules import board_lot_for
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    instrument_key,
    paper_default_daily_policy_from_config,
    paper_default_policy_from_manifest,
)

DRAFT_SCHEMA = "AQN-PAPER-DAILY-SCOPE-POLICY-DRAFT/1"
_SCOPE_ID_MAX_LENGTH = 128
_DATE_TEXT = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")


class DailyScopePolicyError(ValueError):
    """Refusal carrying a stable public ``code`` (a draft is never authority)."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True)
class DailyScopePolicyDraft:
    """Immutable, non-activating draft of a future daily-scope policy."""

    policy: PaperDefaultPolicy
    calendar_id: str
    trading_days: tuple[str, ...]
    parent_policy_digest: str
    calendar_version_id: str | None
    universe_version_id: str | None

    def record(self) -> dict:
        """Small JSON-safe record; both authority facts are hard ``False``."""
        return {
            "schema": DRAFT_SCHEMA,
            "policy_manifest": self.policy.manifest(),
            "calendar_id": self.calendar_id,
            "trading_days": list(self.trading_days),
            "parent_policy_digest": self.parent_policy_digest,
            "calendar_version_id": self.calendar_version_id,
            "universe_version_id": self.universe_version_id,
            "source_authority": False,
            "activation_authority": False,
        }


def _canonical_json(value: object) -> str:
    """Same canonical bytes the original manifest digest conventions use."""
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    )


def _require_scope_id(value: object, field_name: str) -> str:
    if (
        type(value) is not str
        or not value
        or value != value.strip()
        or len(value) > _SCOPE_ID_MAX_LENGTH
    ):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_INPUT_INVALID",
            f"{field_name} must be a bounded non-empty canonical id "
            f"(<= {_SCOPE_ID_MAX_LENGTH} chars, no surrounding space)",
        )
    return value


def _require_trading_days(value: object) -> tuple[str, ...]:
    if type(value) is not tuple or not value:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_INPUT_INVALID",
            "trading_days must be a non-empty tuple of canonical real dates",
        )
    parsed: list[str] = []
    for index, item in enumerate(value):
        if type(item) is not str or _DATE_TEXT.fullmatch(item) is None:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_INPUT_INVALID",
                f"trading_days[{index}]={item!r} is not a canonical date",
            )
        try:
            day = date.fromisoformat(item)
        except ValueError:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_INPUT_INVALID",
                f"trading_days[{index}]={item!r} is not a real date",
            ) from None
        if day.isoformat() != item:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_INPUT_INVALID",
                f"trading_days[{index}]={item!r} is not a canonical real date",
            )
        parsed.append(item)
    if len(set(parsed)) != len(parsed):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_INPUT_INVALID", "trading_days must be unique",
        )
    if list(parsed) != sorted(parsed):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_INPUT_INVALID", "trading_days must be sorted",
        )
    return tuple(parsed)


def _require_proposal(
    proposal: object,
    *,
    field_name: str,
    kind: str,
    current_id: str,
) -> DailyScopeVersionProposal | None:
    if proposal is None:
        return None
    if type(proposal) is not DailyScopeVersionProposal:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_INPUT_INVALID",
            f"{field_name} must be a DailyScopeVersionProposal or None",
        )
    if proposal.kind != kind or proposal.current_id != current_id:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PROPOSAL_LINK_INVALID",
            f"{field_name} kind={proposal.kind!r} current_id="
            f"{proposal.current_id!r} does not match its purpose "
            f"(kind={kind!r}, current_id={current_id!r})",
        )
    return proposal


def _parent_rebuild_config(parent: PaperDefaultPolicy) -> dict:
    """Recover the exact original factory inputs from a validated daily parent."""
    rules = parent.rules
    if type(rules) is not tuple or not rules:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent has no instrument rules to rebuild from",
        )
    keys = [instrument_key(rule.instrument_id) for rule in rules]
    if any(not key for key in keys) or len(set(keys)) != len(keys):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent instrument rules are not uniquely keyed",
        )
    lower, upper = rules[0].lower, rules[0].upper
    lots_values: set[int] = set()
    for rule in rules:
        if rule.lower != lower or rule.upper != upper:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_PARENT_INVALID",
                "parent price bounds are not uniform across its rules",
            )
        try:
            lot = board_lot_for(rule.instrument_id).min_quantity
        except ValueError as exc:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_PARENT_INVALID",
                f"parent rule board is not certified: {exc}",
            ) from exc
        if lot < 1 or rule.max_position % lot != 0:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_PARENT_INVALID",
                "parent max_position is not a whole multiple of its board lot",
            )
        lots_values.add(rule.max_position // lot)
    if len(lots_values) != 1:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent max_position_lots is not uniform across its rules",
        )
    max_position_lots = lots_values.pop()
    if not 1 <= max_position_lots <= 1_000_000:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            f"parent max_position_lots={max_position_lots!r} is out of range",
        )
    if parent.daily_open_json is None:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent carries no daily contract block",
        )
    try:
        block = json.loads(parent.daily_open_json)
        if type(block) is not dict:
            raise TypeError("daily contract block is not an object")
        source_ids = tuple(block["source_provider_contract_ids"])
        block_rate = block["participation_rate"]
    except (TypeError, ValueError, KeyError) as exc:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            f"parent daily contract block is unreadable: {exc}",
        ) from exc
    if block_rate != parent.participation_rate:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent participation rate disagrees with its daily contract block",
        )
    if (
        not source_ids
        or any(
            type(value) is not str or not value or value != value.strip()
            for value in source_ids
        )
        or len(source_ids) != len(set(source_ids))
    ):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent daily source provider contract ids are not canonical",
        )
    return {
        "lower": lower,
        "upper": upper,
        "max_position_lots": max_position_lots,
        "source_provider_contract_ids": source_ids,
    }


def draft_daily_scope_policy(
    parent_policy: object,
    *,
    calendar_id: str,
    trading_days: tuple[str, ...],
    universe_id: str,
    calendar_proposal: DailyScopeVersionProposal | None = None,
    universe_proposal: DailyScopeVersionProposal | None = None,
) -> DailyScopePolicyDraft:
    """Draft one distinct successor policy for a changed future daily scope.

    The draft is inert data: it never activates, never grants Source, never
    changes source-membership authorization, never qualifies research and
    never authorizes orders.  Main must revalidate the original source,
    account and current parent lineage plus old-order preservation before any
    adoption.
    """
    # --- exact original daily /10 parent, losslessly rebuildable ---
    if type(parent_policy) is not PaperDefaultPolicy:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent_policy must be the original PaperDefaultPolicy instance",
        )
    try:
        parent_manifest = parent_policy.manifest()
    except ValueError as exc:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            f"parent manifest is unreadable: {exc}",
        ) from exc
    if (
        type(parent_manifest) is not dict
        or parent_manifest.get("implementation") != "paper-default-policy/10"
        or parent_policy.daily_open_json is None
    ):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent is not an exact daily paper-default-policy/10 policy",
        )
    try:
        reparsed_parent = paper_default_policy_from_manifest(
            json.loads(_canonical_json(parent_manifest)),
        )
    except ValueError as exc:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            f"parent fails the original strict /10 parser: {exc}",
        ) from exc
    if _canonical_json(reparsed_parent.manifest()) != _canonical_json(parent_manifest):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "parent manifest is not losslessly rebuildable",
        )
    parent_config = _parent_rebuild_config(parent_policy)

    # --- bounded canonical current scope inputs ---
    calendar_id = _require_scope_id(calendar_id, "calendar_id")
    universe_id = _require_scope_id(universe_id, "universe_id")
    trading_days = _require_trading_days(trading_days)

    # --- exact proposal types and purpose/current links ---
    calendar_proposal = _require_proposal(
        calendar_proposal, field_name="calendar_proposal",
        kind=KIND_CALENDAR, current_id=calendar_id,
    )
    universe_proposal = _require_proposal(
        universe_proposal, field_name="universe_proposal",
        kind=KIND_UNIVERSE, current_id=universe_id,
    )

    # D024's threshold is the parent's own listing term; matching it is not
    # a risk approval and this draft never reinterprets it as one.
    if (
        universe_proposal is not None
        and universe_proposal.minimum_listing_calendar_months
            != parent_policy.effective_minimum_listing_calendar_months
    ):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_LISTING_MONTHS_MISMATCH",
            f"universe proposal minimum_listing_calendar_months="
            f"{universe_proposal.minimum_listing_calendar_months!r} != parent "
            f"effective_minimum_listing_calendar_months="
            f"{parent_policy.effective_minimum_listing_calendar_months!r}",
        )

    # --- at least one proposal must be an actual scope change ---
    if calendar_proposal is None and universe_proposal is None:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_CHANGE_MISSING",
            "at least one calendar or universe proposal is required",
        )
    calendar_changed = (
        calendar_proposal is not None
        and tuple(calendar_proposal.items) != trading_days
    )
    parent_keys = {
        instrument_key(rule.instrument_id) for rule in parent_policy.rules
    }
    universe_changed = (
        universe_proposal is not None
        and {
            instrument_key(item) for item in universe_proposal.items
        } != parent_keys
    )
    if not calendar_changed and not universe_changed:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_CHANGE_MISSING",
            "no supplied proposal is an actual scope change",
        )

    # --- successor identity: parent manifest digest + exact version ids ---
    parent_policy_digest = hashlib.sha256(
        _canonical_json(parent_manifest).encode("utf-8"),
    ).hexdigest()
    calendar_version_id = (
        calendar_proposal.version_id if calendar_proposal is not None else None
    )
    universe_version_id = (
        universe_proposal.version_id if universe_proposal is not None else None
    )
    identity_payload = _canonical_json({
        "parent_policy_digest": parent_policy_digest,
        "calendar_version_id": calendar_version_id,
        "universe_version_id": universe_version_id,
    })
    new_policy_id = "daily-scope-policy-" + hashlib.sha256(
        identity_payload.encode("utf-8"),
    ).hexdigest()
    if new_policy_id == parent_policy.policy_id:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_PARENT_INVALID",
            "successor policy_id would not be distinct from the parent",
        )

    # --- successor scope: new CAL version when supplied, else verbatim ---
    if calendar_proposal is not None:
        draft_calendar_id = calendar_proposal.version_id
        draft_trading_days = tuple(calendar_proposal.items)
    else:
        draft_calendar_id = calendar_id
        draft_trading_days = trading_days
    if universe_proposal is not None:
        instruments = tuple(universe_proposal.items)
    else:
        instruments = tuple(rule.instrument_id for rule in parent_policy.rules)

    # --- build ONLY via the original installed factory/certified sources ---
    try:
        policy = paper_default_daily_policy_from_config(
            policy_id=new_policy_id,
            known_at=parent_policy.known_at,
            instruments=instruments,
            lower=parent_config["lower"],
            upper=parent_config["upper"],
            max_position_lots=parent_config["max_position_lots"],
            max_cash_fraction=parent_policy.max_cash_fraction,
            minimum_listing_calendar_months=(
                parent_policy.minimum_listing_calendar_months
            ),
            participation_rate=parent_policy.participation_rate,
            daily_bar_source_provider_contract_ids=(
                parent_config["source_provider_contract_ids"]
            ),
            max_order_quantity=parent_policy.max_order_quantity,
        )
    except ValueError as exc:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_REBUILD_FAILED",
            f"original factory refused the successor: {exc}",
        ) from exc

    # --- strict original /10 parser and canonical roundtrip ---
    try:
        reparsed = paper_default_policy_from_manifest(
            json.loads(_canonical_json(policy.manifest())),
        )
    except ValueError as exc:
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_REBUILD_FAILED",
            f"successor fails the original strict /10 parser: {exc}",
        ) from exc
    if _canonical_json(reparsed.manifest()) != _canonical_json(policy.manifest()):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_REBUILD_FAILED",
            "successor manifest is not losslessly rebuildable",
        )

    # --- protected contract: everything but identity and instruments ---
    parent_rest = {
        key: value for key, value in parent_manifest.items()
        if key not in {"policy_id", "rules"}
    }
    successor_manifest = policy.manifest()
    successor_rest = {
        key: value for key, value in successor_manifest.items()
        if key not in {"policy_id", "rules"}
    }
    if _canonical_json(parent_rest) != _canonical_json(successor_rest):
        raise DailyScopePolicyError(
            "DAILY_SCOPE_POLICY_CONTRACT_CHANGED",
            "successor would change a protected non-identity/non-instrument "
            "contract (fees, risk, quantity, source or lifecycle)",
        )

    # --- instrument rules ---
    if universe_proposal is None:
        if policy.rules != parent_policy.rules:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_CONTRACT_CHANGED",
                "calendar-only renewal must preserve every instrument rule "
                "exactly",
            )
    else:
        successor_rules: dict[str, object] = {}
        for rule in policy.rules:
            key = instrument_key(rule.instrument_id)
            if key in successor_rules:
                raise DailyScopePolicyError(
                    "DAILY_SCOPE_POLICY_CONTRACT_CHANGED",
                    "successor produced duplicate instrument rules",
                )
            successor_rules[key] = rule
        expected_keys = {
            instrument_key(item) for item in universe_proposal.items
        }
        if set(successor_rules) != expected_keys:
            raise DailyScopePolicyError(
                "DAILY_SCOPE_POLICY_CONTRACT_CHANGED",
                "successor instrument set differs from the universe proposal",
            )
        for rule in parent_policy.rules:
            shared = successor_rules.get(instrument_key(rule.instrument_id))
            if shared is None:
                continue
            if (
                shared.lower, shared.upper, shared.buy_step,
                shared.max_quantity, shared.max_position,
            ) != (
                rule.lower, rule.upper, rule.buy_step,
                rule.max_quantity, rule.max_position,
            ):
                raise DailyScopePolicyError(
                    "DAILY_SCOPE_POLICY_CONTRACT_CHANGED",
                    f"shared instrument rule for {rule.instrument_id!r} "
                    "would change semantics",
                )

    return DailyScopePolicyDraft(
        policy=policy,
        calendar_id=draft_calendar_id,
        trading_days=draft_trading_days,
        parent_policy_digest=parent_policy_digest,
        calendar_version_id=calendar_version_id,
        universe_version_id=universe_version_id,
    )


__all__ = [
    "DRAFT_SCHEMA",
    "DailyScopePolicyDraft",
    "DailyScopePolicyError",
    "draft_daily_scope_policy",
]
