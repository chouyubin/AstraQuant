"""Independent contract baseline for the binding digests.

Why this file exists
--------------------
``expected_binding_digests`` is the single production definition, and most
tests legitimately reuse it to build fixtures.  That is convenient but it also
means those tests would keep passing if the helper quietly stopped binding a
field: both sides of the assertion would drift together.

This file is the other kind of check.  The expected manifest is written out by
hand with literal values, the canonicalisation rule is re-stated from its
documented definition (``json.dumps(..., sort_keys=True, separators=(",", ":"),
ensure_ascii=True)``), and the expected digest is computed with ``hashlib``
directly.  Nothing here calls ``expected_binding_digests`` or
``policy_binding_digest`` to produce an expected value.

What a matching digest proves, and what it does not
---------------------------------------------------
It proves the policy manifest the ledger binds is byte-for-byte the content
listed below.  It does **not** prove the exchange calendar is real, that a model
grant has been issued, that the strategy is approved, or that trading is ready.
Those are separate qualifications and this file does not stand in for them.
"""

from __future__ import annotations

import hashlib
import json

import pytest

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest


POLICY_ID = "PAPER_DEFAULT_POLICY"
KNOWN_AT = "2026-09-21T00:00:00+08:00"
INSTRUMENTS = ("CN.SH.600000",)
CALENDAR_ID = "PAPER-DEFAULT-CALENDAR"
TRADING_DAYS = ("2026-09-21", "2026-09-22")


def _canonical(value) -> bytes:
    """The documented canonicalisation rule, re-stated here on purpose."""
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _scope(side: str) -> dict:
    return {
        "currency": "CNY",
        "markets": ["CN"],
        "security_classes": ["A_SHARE_EQUITY"],
        "side": side,
        "simulated_investor_class": "PAPER_DEFAULT_ONLY",
    }


# One charge is (economic id, rate, minimum).  These are written out rather
# than derived, so a rate edit in production has to be mirrored here by hand.
_COMMISSION = ("commission", "0.0003", "5.00")
_TRANSFER = ("transfer_fee", "0.00001", None)
_STAMP_AT_ONE_PER_MILLE = ("stamp_duty", "0.001", None)
_STAMP_AT_HALF_PER_MILLE = ("stamp_duty", "0.0005", None)

_BUY_TERMS = [_COMMISSION, _TRANSFER]
_SELL_TERMS_BEFORE_2023_08_28 = [_COMMISSION, _TRANSFER, _STAMP_AT_ONE_PER_MILLE]
_SELL_TERMS_CURRENT = [_COMMISSION, _TRANSFER, _STAMP_AT_HALF_PER_MILLE]

_GROSS_BASIS = "GROSS_NOTIONAL_QUANTITY_X_PRICE"
# Stable ASCII citation keys, not the human-readable citation text.  The text
# lives in the schedule document; binding it would make the digest depend on
# the language the citation is written in, and the digest rule
# (``ensure_ascii=True``) would then disagree with the ledger's own
# canonicaliser (``ensure_ascii=False``) over the same manifest.
_SIMULATION_ASSUMPTION = "SIMULATION_ASSUMPTION_COMMISSION"
_TRANSFER_SOURCE = "CHINACLEAR_TRANSFER_FEE_NOTICE_2022_04_28"
_STAMP_SOURCE_CURRENT = "MOF_STA_ANNOUNCEMENT_2023_NO_39"
_STAMP_SOURCE_BEFORE = "STAMP_DUTY_SELL_SIDE_BEFORE_MOF_STA_2023_NO_39"


def _line(term: tuple) -> dict:
    economic_fee_id, rate, minimum = term
    return {
        "economic_fee_id": economic_fee_id,
        "line_id": economic_fee_id,
        "treatment": {
            "covers": [economic_fee_id],
            "expression": {"rate": rate},
            "maximum": None,
            "minimum": minimum,
            "rounding": {"mode": "CEILING", "quantum": "0.01"},
        },
    }


def _fee_profile(
    side: str,
    version: str,
    effective_from: str,
    effective_until: str | None,
    terms: list,
) -> dict:
    economic_ids = [term[0] for term in terms]
    # A null boundary is only legal with controlled evidence that the boundary
    # really is absent.  The commission has a minimum; none of the three has a
    # maximum.
    no_bound = [
        f"{term[0]}:{boundary}"
        for term in terms
        for boundary, value in (("minimum", term[2]), ("maximum", None))
        if value is None
    ]
    return {
        "aggregation": "ONE_ORDER_ONE_EVENT",
        "context_capability": "SUPPORTED",
        "economic_fee_universe": economic_ids,
        "effective_from": effective_from,
        "effective_until_exclusive": effective_until,
        "known_at": KNOWN_AT,
        "lines": [_line(term) for term in terms],
        "parameters": [],
        "profile_ref": f"cn-a-share-paper-fee-{version}-{side.lower()}",
        "scope": _scope(side),
        "total_rounding": {"mode": "EXACT", "quantum": "0.01"},
        "universe": {
            "effective_from": effective_from,
            "effective_until_exclusive": effective_until,
            "no_minimum_or_maximum": no_bound,
            "obligation_requirement": "NONE_CERTIFIED",
            "required_economic_ids": economic_ids,
            "scope": _scope(side),
        },
    }


def _schedule_term(
    economic_fee_id: str,
    sides: list,
    rate: str,
    minimum: str | None,
    source_id: str,
    published_at: str,
    assumption: bool,
) -> dict:
    return {
        "economic_fee_id": economic_fee_id,
        "sides": sides,
        "basis": _GROSS_BASIS,
        "rate": rate,
        "minimum": minimum,
        "maximum": None,
        "rounding": {"mode": "CEILING", "quantum": "0.01"},
        "source_id": source_id,
        "published_at": published_at,
        "assumption": assumption,
    }


def _fee_schedule() -> dict:
    """The provenance block: which source each rate comes from, and when.

    ``effective_until_exclusive`` is ``None`` for the current version on
    purpose.  ``None`` means "no announced end date is known" -- it is not a
    claim that the rate stays correct indefinitely, and no far-future sentinel
    date is used to imply one.
    """
    return {
        "schedule_id": "cn-a-share-paper-fee",
        "currency": "CNY",
        "market": "CN",
        "security_class": "A_SHARE_EQUITY",
        "simulated_investor_class": "PAPER_DEFAULT_ONLY",
        "versions": [
            {
                "version": "2022-04-29",
                "effective_from": "2022-04-29",
                "effective_until_exclusive": "2023-08-28",
                "review_after": "2023-08-28",
                "terms": [
                    _schedule_term(
                        "commission", ["BUY", "SELL"], "0.0003", "5.00",
                        _SIMULATION_ASSUMPTION, "2026-09-19", True,
                    ),
                    _schedule_term(
                        "transfer_fee", ["BUY", "SELL"], "0.00001", None,
                        _TRANSFER_SOURCE, "2022-04-28", False,
                    ),
                    _schedule_term(
                        "stamp_duty", ["SELL"], "0.001", None,
                        _STAMP_SOURCE_BEFORE, "2008-09-19", False,
                    ),
                ],
            },
            {
                "version": "2023-08-28",
                "effective_from": "2023-08-28",
                "effective_until_exclusive": None,
                "review_after": "2027-08-28",
                "terms": [
                    _schedule_term(
                        "commission", ["BUY", "SELL"], "0.0003", "5.00",
                        _SIMULATION_ASSUMPTION, "2026-09-19", True,
                    ),
                    _schedule_term(
                        "transfer_fee", ["BUY", "SELL"], "0.00001", None,
                        _TRANSFER_SOURCE, "2022-04-28", False,
                    ),
                    _schedule_term(
                        "stamp_duty", ["SELL"], "0.0005", None,
                        _STAMP_SOURCE_CURRENT, "2023-08-27", False,
                    ),
                ],
            },
        ],
    }


def expected_policy_manifest() -> dict:
    """The full manifest for POLICY_ID / KNOWN_AT / INSTRUMENTS, written by hand."""
    return {
        "event_allocation": {"policy_id": "DECLARED_EVENT_CAPACITY_ALLOCATION@2"},
        "execution_timing": {
            "policy_id": "INTRADAY_QUALIFIED_MARKET_EVENT@1",
            "sessions": [
                {"end": "11:30:00", "start": "09:30:00"},
                {"end": "15:00:00", "start": "13:00:00"},
            ],
            "timezone": "Asia/Shanghai",
        },
        # Ordered as production builds them: every version, BUY then SELL.
        "fee_profiles": [
            _fee_profile("BUY", "2022-04-29", "2022-04-29", "2023-08-28", _BUY_TERMS),
            _fee_profile(
                "SELL", "2022-04-29", "2022-04-29", "2023-08-28",
                _SELL_TERMS_BEFORE_2023_08_28,
            ),
            _fee_profile("BUY", "2023-08-28", "2023-08-28", None, _BUY_TERMS),
            _fee_profile("SELL", "2023-08-28", "2023-08-28", None, _SELL_TERMS_CURRENT),
        ],
        "fee_schedule": _fee_schedule(),
        "implementation": "paper-default-policy/2",
        "known_at": KNOWN_AT,
        "max_cash_fraction": "0.20",
        "max_pairs": 100000,
        "origin": "PAPER_DEFAULT",
        "policy_id": POLICY_ID,
        "rules": [
            {
                "buy_step": 100,
                "instrument_id": "CN.SH.600000",
                "lower": "0.01",
                "max_position": 100,
                "max_quantity": 100,
                "upper": "100000.00",
            }
        ],
    }


def _production_manifest() -> dict:
    return paper_default_policy_from_config(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=INSTRUMENTS
    ).manifest()


def _independent_policy_digest() -> str:
    return hashlib.sha256(_canonical(expected_policy_manifest())).hexdigest()


def _independent_calendar_digest() -> str:
    return hashlib.sha256(
        _canonical({"calendar_id": CALENDAR_ID, "trading_days": list(TRADING_DAYS)})
    ).hexdigest()


# --- 1. the fixed contract content ------------------------------------------


def test_the_hand_written_manifest_is_the_one_the_policy_builds() -> None:
    """The literal contract above must equal the production manifest.

    Compared as canonical bytes, not as Python objects: the production manifest
    carries tuples (``rules``, ``scope.markets``) where the literal carries
    lists, and both serialize to the same JSON array.  The digest is taken over
    the bytes, so the bytes are what has to agree.
    """
    assert _canonical(expected_policy_manifest()) == _canonical(_production_manifest())


def test_canonical_bytes_are_stable_and_ordered() -> None:
    """Re-state the canonicalisation rule so a change to it cannot pass silently."""
    raw = _canonical(expected_policy_manifest())

    assert isinstance(raw, bytes)
    # The compact-separator rule is stated on a probe value whose content has
    # no spaces of its own.  It can no longer be stated as "no space in the
    # manifest bytes": the fee schedule now binds its source strings, and those
    # legitimately contain ", " and " ".
    probe = _canonical({"b": 1, "a": {"d": [1, 2]}})
    assert probe == b'{"a":{"d":[1,2]},"b":1}'
    assert b" " not in probe
    # sort_keys=True: keys are ordered, so the first key is alphabetically first.
    assert raw.startswith(b'{"event_allocation":')
    assert raw.rstrip().endswith(b"}")
    assert b"2099" not in raw, (
        "no far-future sentinel may stand in for an open-ended rate claim"
    )


def test_every_bound_field_is_present_with_its_expected_value() -> None:
    """Spell out the fields that must enter the binding, so a drop is visible."""
    manifest = _production_manifest()

    assert manifest["implementation"] == "paper-default-policy/2"
    assert manifest["origin"] == "PAPER_DEFAULT"
    assert manifest["policy_id"] == POLICY_ID
    assert manifest["known_at"] == KNOWN_AT
    assert manifest["max_cash_fraction"] == "0.20"
    assert manifest["max_pairs"] == 100000
    assert manifest["execution_timing"]["policy_id"] == "INTRADAY_QUALIFIED_MARKET_EVENT@1"
    assert manifest["event_allocation"]["policy_id"] == "DECLARED_EVENT_CAPACITY_ALLOCATION@2"
    assert [dict(rule) for rule in manifest["rules"]] == [
        {
            "buy_step": 100,
            "instrument_id": "CN.SH.600000",
            "lower": "0.01",
            "max_position": 100,
            "max_quantity": 100,
            "upper": "100000.00",
        }
    ]
    assert [profile["profile_ref"] for profile in manifest["fee_profiles"]] == [
        "cn-a-share-paper-fee-2022-04-29-buy",
        "cn-a-share-paper-fee-2022-04-29-sell",
        "cn-a-share-paper-fee-2023-08-28-buy",
        "cn-a-share-paper-fee-2023-08-28-sell",
    ]
    # Each charge is its own line, so a minimum can attach to the commission
    # alone instead of flooring the whole total.
    current_buy = manifest["fee_profiles"][2]
    assert [line["line_id"] for line in current_buy["lines"]] == [
        "commission",
        "transfer_fee",
    ]
    assert current_buy["lines"][0]["treatment"]["minimum"] == "5.00"
    assert current_buy["lines"][1]["treatment"]["minimum"] is None
    current_sell = manifest["fee_profiles"][3]
    assert [line["line_id"] for line in current_sell["lines"]] == [
        "commission",
        "transfer_fee",
        "stamp_duty",
    ]
    assert current_sell["lines"][2]["treatment"]["expression"] == {"rate": "0.0005"}
    # The version before the 2023 halving keeps its own stamp duty rate.
    early_sell = manifest["fee_profiles"][1]
    assert early_sell["lines"][2]["treatment"]["expression"] == {"rate": "0.001"}
    assert early_sell["effective_until_exclusive"] == "2023-08-28"
    assert manifest["fee_schedule"]["schedule_id"] == "cn-a-share-paper-fee"


# --- 2. independent expected values -----------------------------------------


def test_production_policy_digest_equals_the_independent_computation() -> None:
    """sha256 over the hand-written canonical bytes must match production."""
    assert policy_binding_digest(_production_manifest()) == _independent_policy_digest()


def test_production_calendar_digest_equals_the_independent_computation() -> None:
    assert (
        calendar_binding_digest(CALENDAR_ID, TRADING_DAYS) == _independent_calendar_digest()
    )


def test_the_digest_matches_the_bytes_the_ledger_will_persist() -> None:
    """``policy_binding_digest`` claims to digest "the exact policy manifest that
    the ledger will persist", and the ledger persists ``ledger.canonical(...)``.

    Those are two different canonicalisers: ``paper_profile._canonical`` uses
    ``ensure_ascii=True`` and ``ledger.canonical`` uses ``ensure_ascii=False``.
    They agree only while the manifest is pure ASCII, so the agreement was an
    accident rather than a property -- and it stopped holding the moment a
    non-ASCII citation was added to the fee schedule.  This test makes the
    agreement explicit so the next such addition fails here instead of
    silently making every bound account's digest unverifiable.
    """
    from aq_next.persistence.ledger import canonical as ledger_canonical

    manifest = _production_manifest()
    persisted = ledger_canonical(manifest).encode("utf-8")

    assert hashlib.sha256(persisted).hexdigest() == policy_binding_digest(manifest)
    # Restate why: the manifest must stay ASCII, or the two disagree.
    assert persisted.decode("utf-8").isascii(), (
        "a non-ASCII value entered the bound manifest; the digest rule and the "
        "ledger's canonicaliser no longer agree on it"
    )


def test_the_independent_digests_are_not_accidentally_constant() -> None:
    """Guard the guard: different content must give a different expected value."""
    other = expected_policy_manifest()
    other["rules"] = [dict(other["rules"][0], instrument_id="CN.SZ.000001")]

    assert hashlib.sha256(_canonical(other)).hexdigest() != _independent_policy_digest()


# --- 3. the digest is sensitive to every bound field ------------------------
#
# A helper that dropped a field, or returned a constant, would still satisfy
# every test that builds both sides from that helper.  These mutations are
# applied to the *expected* copy only, which is safe, and each one must move
# the digest: if a field can be changed without moving it, that field is not
# actually bound.


@pytest.mark.parametrize(
    "mutate,label",
    [
        (lambda m: m.__setitem__("known_at", "2026-09-22T00:00:00+08:00"), "policy known_at"),
        (lambda m: m.__setitem__("policy_id", "OTHER_POLICY"), "policy_id"),
        (lambda m: m.__setitem__("max_cash_fraction", "0.99"), "max_cash_fraction"),
        (lambda m: m.__setitem__("max_pairs", 1), "max_pairs"),
        (lambda m: m.__setitem__("origin", "SYNTHETIC"), "origin"),
        (
            lambda m: m["rules"][0].__setitem__("instrument_id", "CN.SZ.000001"),
            "rule instrument",
        ),
        (lambda m: m["rules"][0].__setitem__("lower", "0.02"), "rule lower bound"),
        (lambda m: m["rules"][0].__setitem__("upper", "99999.00"), "rule upper bound"),
        (lambda m: m["rules"][0].__setitem__("max_quantity", 200), "rule max_quantity"),
        (lambda m: m["rules"][0].__setitem__("max_position", 200), "rule max_position"),
        (lambda m: m["rules"][0].__setitem__("buy_step", 200), "rule buy_step"),
        (
            lambda m: m["execution_timing"]["sessions"].append(
                {"end": "15:30:00", "start": "15:00:00"}
            ),
            "execution session",
        ),
        (
            lambda m: m["execution_timing"].__setitem__("timezone", "UTC"),
            "execution timezone",
        ),
        (
            lambda m: m["execution_timing"].__setitem__("policy_id", "OTHER_TIMING"),
            "execution timing policy",
        ),
        (
            lambda m: m["event_allocation"].__setitem__("policy_id", "OTHER_ALLOCATION"),
            "event allocation policy",
        ),
        (
            lambda m: m["fee_profiles"][2]["lines"][0]["treatment"]["expression"].__setitem__(
                "rate", "0.0004"
            ),
            "current commission rate",
        ),
        (
            lambda m: m["fee_profiles"][2]["lines"][0]["treatment"].__setitem__(
                "minimum", "0.00"
            ),
            "commission minimum",
        ),
        (
            lambda m: m["fee_profiles"][2]["lines"][1]["treatment"].__setitem__(
                "minimum", "0.01"
            ),
            "transfer fee minimum",
        ),
        (
            # The *historical* version must be bound too: editing only it must
            # still move the digest, or a repriced history would go unnoticed.
            lambda m: m["fee_profiles"][1]["lines"][2]["treatment"]["expression"].__setitem__(
                "rate", "0.0005"
            ),
            "superseded stamp duty rate",
        ),
        (
            lambda m: m["fee_profiles"][2].__setitem__("effective_from", "2026-09-22"),
            "fee effective_from",
        ),
        (
            lambda m: m["fee_profiles"][2].__setitem__(
                "effective_until_exclusive", "2099-12-31"
            ),
            "fee effective_until",
        ),
        (
            lambda m: m["fee_profiles"][2]["scope"].__setitem__("side", "SELL"),
            "fee scope side",
        ),
        (
            lambda m: m["fee_profiles"][3].__setitem__(
                "economic_fee_universe", ["commission"]
            ),
            "fee universe",
        ),
        (
            lambda m: m["fee_schedule"]["versions"][0]["terms"][2].__setitem__(
                "rate", "0.0005"
            ),
            "schedule historical rate",
        ),
        (
            lambda m: m["fee_schedule"]["versions"][1]["terms"][0].__setitem__(
                "source_id", "SOME_OTHER_SOURCE"
            ),
            "schedule source",
        ),
        (
            lambda m: m["fee_schedule"]["versions"][1]["terms"][0].__setitem__(
                "assumption", False
            ),
            "schedule assumption flag",
        ),
        (
            lambda m: m["fee_schedule"]["versions"][1].__setitem__(
                "review_after", "2099-12-31"
            ),
            "schedule review horizon",
        ),
    ],
)
def test_changing_a_bound_field_moves_the_expected_digest(mutate, label) -> None:
    manifest = expected_policy_manifest()
    before = hashlib.sha256(_canonical(manifest)).hexdigest()

    mutate(manifest)

    after = hashlib.sha256(_canonical(manifest)).hexdigest()
    assert after != before, f"the digest does not bind {label}"


def test_changing_the_calendar_moves_the_expected_digest() -> None:
    before = hashlib.sha256(
        _canonical({"calendar_id": CALENDAR_ID, "trading_days": list(TRADING_DAYS)})
    ).hexdigest()

    for changed in (
        {"calendar_id": "OTHER-CALENDAR", "trading_days": list(TRADING_DAYS)},
        {"calendar_id": CALENDAR_ID, "trading_days": ["2026-09-21"]},
        {"calendar_id": CALENDAR_ID, "trading_days": ["2026-09-22", "2026-09-21"]},
    ):
        assert hashlib.sha256(_canonical(changed)).hexdigest() != before


# --- 4. a changed bound field with a stale digest is refused ----------------


def _application(profile):
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    return application, lease, bootstrap_workbench_for(application)


def _minimal():
    return {
        "symbols": ["600000.SH"],
        "strategy_version": "paper-default@1",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "trading_days": ["2026-09-21", "2026-09-22"],
    }


def test_a_changed_calendar_with_the_old_digest_is_refused_without_partial_update(tmp_path):
    """Widening the trading days must not be accepted under the previous digest."""
    from aq_next.paper_account_config import FILE_NAME, inspect_account_configuration
    from aq_next.paper_bootstrap import BootstrapApplicationError

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "c-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]

        # Same payload, but the calendar it names now covers a different range.
        tampered = json.loads(json.dumps(derived))
        tampered["schedule"]["trading_days"] = ["2026-09-21", "2026-09-22", "2026-09-23"]

        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account", {"command_key": "c-cfg", "configuration": tampered}
            )
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"

        # No partial update: the configuration was never written at all.
        assert not (profile / FILE_NAME).exists()
        assert inspect_account_configuration(profile)["status"] == "UNCONFIGURED"
    finally:
        application.close()
        lease.close()


def test_a_tampered_saved_file_is_detected_and_never_rewritten(tmp_path):
    """Recomputing the outer body digest must not legitimise a changed binding.

    This is the attack the rule exists for: edit the stored schedule and fix up
    the file's own ``digest`` so the structural check passes.  The binding check
    has to catch it, and the reader must not "repair" the file by rewriting it.
    """
    from aq_next.paper_account_config import (
        FILE_NAME,
        PaperAccountConfigError,
        _body_digest,
        _canonical,
        inspect_account_configuration,
    )

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "t-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        workbench.execute(
            "configure_account", {"command_key": "t-cfg", "configuration": derived}
        )
        path = profile / FILE_NAME
        original = path.read_bytes()

        body = json.loads(original.decode("utf-8"))
        body["schedule"]["trading_days"] = ["2026-09-21", "2026-09-22", "2026-09-23"]
        # The attacker repairs the file's own digest over the edited body.
        body["digest"] = _body_digest(body)
        path.write_bytes((_canonical(body) + "\n").encode("utf-8"))
        tampered_bytes = path.read_bytes()
        assert tampered_bytes != original

        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"

        # The reader reports the fault; it does not rewrite the file into a
        # "repaired" state, and it does not silently fall back to UNCONFIGURED.
        assert path.read_bytes() == tampered_bytes
    finally:
        application.close()
        lease.close()
