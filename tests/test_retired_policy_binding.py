"""The retired ``paper-default-policy/1`` binding must stay recognisable.

A configuration written before the fee schedule was versioned carries the
``/1`` digest.  The current code cannot produce that digest any more, so
without this the read path would report it as a hard mismatch -- damage --
rather than as a binding that has been superseded and needs re-assembly.

The digest below is the independent reference, not a value copied out of the
builder.  It was computed twice from the *old* code, extracted from commit
``41789c1`` into a scratch tree: once from that commit's hand-written contract
baseline, and once from that commit's production
``paper_default_policy_from_config(...).manifest()``.  Both gave the same
value, so it is a real fingerprint of the retired policy rather than a
self-consistency check.

What a match proves, and what it does not
----------------------------------------
A stored digest that reproduces from the frozen builder was produced by that
version of this code, so the file is internally consistent and its ledger is
worth preserving.  It does **not** prove the account is still correct to trade:
the retired schedule undercharged fees, which is exactly why the identity
moved.  A superseded binding is a reason to re-assemble, never a reason to
resume.
"""

from __future__ import annotations

import json

import pytest

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.paper_default_policy_retired import (
    RETIRED_IMPLEMENTATION,
    retired_policy_manifest,
)
from aq_next.paper_profile import policy_binding_digest

POLICY_ID = "PAPER_DEFAULT_POLICY"
KNOWN_AT = "2026-09-21T00:00:00+08:00"
INSTRUMENTS = ("CN.SH.600000",)

# The /1 fingerprint: computed from commit 41789c1, two independent ways.
RETIRED_DIGEST = "98a6ee960bc09debfe11d704aa9b0edf163d99fedb6c4d17c429ff7f41f90305"


def _retired_digest(**overrides) -> str:
    kwargs = {"policy_id": POLICY_ID, "known_at": KNOWN_AT, "instruments": INSTRUMENTS}
    kwargs.update(overrides)
    return policy_binding_digest(retired_policy_manifest(**kwargs))


def _current_manifest() -> dict:
    return paper_default_policy_from_config(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=INSTRUMENTS
    ).manifest()


# --- 1. the frozen builder really is the old policy -------------------------


def test_the_frozen_builder_reproduces_the_retired_digest() -> None:
    """If this fails, the builder drifted and the superseded check is wrong."""
    assert _retired_digest() == RETIRED_DIGEST


def test_the_retired_manifest_carries_no_commission_minimum() -> None:
    """Guard the guard: the old schedule's defining defect must still be in it.

    Adding the minimum here would move the digest, so this is a second,
    readable statement of why the identity moved in the first place.
    """
    manifest = retired_policy_manifest(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=INSTRUMENTS
    )

    assert manifest["implementation"] == RETIRED_IMPLEMENTATION
    for side in ("buy_profile", "sell_profile"):
        treatment = manifest[side]["lines"][0]["treatment"]
        assert treatment["minimum"] is None
        # ``asdict`` keeps the tuple for a nested frozen dataclass field.
        assert tuple(treatment["covers"]) == ("TOTAL",)
        assert manifest[side]["effective_until_exclusive"] == "2099-12-31"


# --- 2. the identity really moved -------------------------------------------


def test_the_current_policy_no_longer_produces_the_retired_digest() -> None:
    """Otherwise the superseded branch would be dead code and every /1 account
    would still be reported as damaged."""
    current = _current_manifest()

    assert current["implementation"] == "paper-default-policy/2"
    assert policy_binding_digest(current) != RETIRED_DIGEST


def test_the_two_manifests_differ_only_in_the_fee_identity() -> None:
    """State the size of the change, so a future drift is visible.

    The rules, the clock, the risk fraction and the timing policies are
    unchanged; only the fee identity and the fee profiles moved.
    """
    retired, current = retired_policy_manifest(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=INSTRUMENTS
    ), _current_manifest()

    assert set(current) - set(retired) == {"fee_profiles", "fee_schedule"}
    assert set(retired) - set(current) == {"buy_profile", "sell_profile"}
    for shared in ("origin", "policy_id", "known_at", "max_cash_fraction", "max_pairs"):
        assert current[shared] == retired[shared], shared
    assert current["rules"] == retired["rules"]
    assert current["execution_timing"] == retired["execution_timing"]
    assert current["event_allocation"] == retired["event_allocation"]


# --- 3. it is a fingerprint, not a way through ------------------------------


def test_the_retired_digest_depends_on_the_inputs_it_is_compared_against() -> None:
    """A tampered body cannot land on the retired digest by accident.

    The comparison is made with the same inputs the stored configuration
    names, so widening the calendar or changing the symbols moves the expected
    value instead of matching something.
    """
    assert _retired_digest(instruments=("CN.SZ.000001",)) != RETIRED_DIGEST
    assert _retired_digest(known_at="2026-09-22T00:00:00+08:00") != RETIRED_DIGEST
    assert _retired_digest(policy_id="OTHER_POLICY") != RETIRED_DIGEST


def test_recognising_a_retired_binding_does_not_build_a_runnable_policy() -> None:
    """The retired object is never bound and never prices an order.

    It is deliberately not an instance of the current policy type, so it
    cannot be handed to the ledger's binding path by mistake.
    """
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy

    manifest = retired_policy_manifest(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=INSTRUMENTS
    )

    assert not isinstance(manifest, PaperDefaultPolicy)
    assert isinstance(manifest, dict)
    with pytest.raises(TypeError):
        paper_default_policy_from_config(
            policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=INSTRUMENTS,
            fee_schedule="paper-default-policy/1",
        )


# --- 4. the read path tells a superseded binding from a tampered one --------

_SYMBOLS = ["600000.SH"]
_STAR_SYMBOLS = ["688001.SH"]
_TRADING_DAYS = ["2026-09-21", "2026-09-22"]


def _minimal(symbols=None) -> dict:
    return {
        "symbols": list(symbols or _SYMBOLS),
        "strategy_version": "paper-default@1",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "trading_days": list(_TRADING_DAYS),
    }


def _configured_profile(tmp_path, symbols=None, *, legacy_defaults=True):
    """A real configured account, written through the real write path."""
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    workbench = bootstrap_workbench_for(application)
    workbench.execute(
        "initialize_account", {"command_key": "r-init", "initial_cash": "125000.00"}
    )
    derived = workbench.execute(
        "derive_account_configuration", {"minimal": _minimal(symbols)}
    )["configuration"]
    if legacy_defaults:
        # Historical CONFIG/3 left the risk fields absent. New derivation writes
        # the effective 12-month default, which was not part of retired digests.
        from aq_next.paper_account_config import expected_binding_digests
        assert derived.pop("minimum_listing_calendar_months") == 12
        derived["policy_digest"], derived["calendar_digest"] = expected_binding_digests(
            policy_id=derived["policy_id"], symbols=derived["symbols"],
            calendar_id=derived["calendar_id"], trading_days=derived["schedule"]["trading_days"],
        )
    workbench.execute(
        "configure_account", {"command_key": "r-cfg", "configuration": derived}
    )
    # Assemble too, so the assembly path is exercised as well as the config
    # read path.  Assembly does not open the host, so the workbench status still
    # takes its operator-facing branch.
    workbench.execute("assemble_account", {"command_key": "r-asm"})
    return application, lease, profile, derived


def _rewrite(profile, mutate) -> None:
    """Edit the stored body and repair the file's own digest over the edit."""
    import json

    from aq_next.paper_account_config import FILE_NAME, _body_digest, _canonical

    path = profile / FILE_NAME
    body = json.loads(path.read_bytes().decode("utf-8"))
    mutate(body)
    body["digest"] = _body_digest(body)
    path.write_bytes((_canonical(body) + "\n").encode("utf-8"))


def _retired_digest_for_the_configuration(derived) -> str:
    return policy_binding_digest(
        retired_policy_manifest(
            policy_id=derived["policy_id"],
            known_at=f"{derived['schedule']['trading_days'][0]}T00:00:00+08:00",
            instruments=tuple(derived["symbols"]),
        )
    )


def test_a_binding_written_under_the_old_identity_is_reported_as_superseded(tmp_path) -> None:
    """The whole point: not damage, so the account can be re-assembled."""
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration

    application, lease, profile, derived = _configured_profile(tmp_path)
    try:
        # First confirm the file is healthy as written, so the change below is
        # the only difference.
        assert inspect_account_configuration(profile)["status"] == "CONFIGURED"
        retired = _retired_digest_for_the_configuration(derived)
        assert retired != derived["policy_digest"], "the identity did not move"

        _rewrite(profile, lambda body: body.__setitem__("policy_digest", retired))

        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_POLICY_SUPERSEDED"
    finally:
        application.close()
        lease.close()


def test_a_tampered_calendar_is_still_a_hard_mismatch(tmp_path) -> None:
    """Guard the guard: the superseded branch must not become a way through.

    The stored policy digest here is the *retired* one, so if the branch were
    reachable on a calendar change this would report SUPERSEDED instead of
    MISMATCH.  It must not: widening the trading days is not a superseded
    binding.
    """
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration

    application, lease, profile, derived = _configured_profile(tmp_path)
    try:
        retired = _retired_digest_for_the_configuration(derived)

        def mutate(body):
            body["policy_digest"] = retired
            body["schedule"]["trading_days"] = list(_TRADING_DAYS) + ["2026-09-23"]

        _rewrite(profile, mutate)

        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
    finally:
        application.close()
        lease.close()


def test_an_unrelated_policy_digest_is_still_a_hard_mismatch(tmp_path) -> None:
    """A digest that reproduces from nothing is not a retired binding."""
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration

    application, lease, profile, _ = _configured_profile(tmp_path)
    try:
        _rewrite(profile, lambda body: body.__setitem__("policy_digest", "c" * 64))

        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
    finally:
        application.close()
        lease.close()


def test_the_status_surface_reports_the_superseded_binding(tmp_path) -> None:
    """The operator has to be able to see it from the status, not from an error.

    The operator-facing detail lives on the workbench status, which is what the
    UI reads; ``BootstrapApplication.status`` is the thin NOT_READY view.
    """
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    application, lease, profile, derived = _configured_profile(tmp_path)
    retired = _retired_digest_for_the_configuration(derived)
    _rewrite(profile, lambda body: body.__setitem__("policy_digest", retired))
    application.close()
    # The lease has to be released before it can be re-acquired.
    lease.close()

    reopened_lease = ProfileLease.acquire(profile)
    try:
        reopened = create_bootstrap_application(profile, reopened_lease)
        try:
            status = bootstrap_workbench_for(reopened).status()
            assert status["account_configuration"]["status"] == "POLICY_BINDING_SUPERSEDED"
            assert status["account_configuration"]["reason"] == "ACCOUNT_CONFIG_POLICY_SUPERSEDED"
            assert status["account_assembly"]["status"] == "NEEDS_REASSEMBLY"
            assert status["account_assembly"]["reason"] == "ACCOUNT_ASSEMBLY_CONFIG_SUPERSEDED"
            # Not ready, and never presented as ready.
            assert status["user_paper_uat"] == "NOT_READY"
            assert status["stage"] == "ACCOUNT_SETUP_NOT_READY"
        finally:
            reopened.close()
    finally:
        reopened_lease.close()


# --- 5. the /2 identity: the uniform 100-share lot --------------------------


def test_the_v2_builder_restores_the_uniform_lot_for_a_star_symbol() -> None:
    """``/2`` applied the main-board lot to every instrument.

    That is exactly what was wrong for the STAR market, so rebuilding it has to
    put the 100-share lot back and move the identity back to ``/2``.
    """
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config
    from aq_next.execution.paper_default_policy_retired import retired_policy_manifest_v2

    retired = retired_policy_manifest_v2(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=("688001.SH",)
    )
    current = paper_default_policy_from_config(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=("688001.SH",)
    ).manifest()

    assert retired["implementation"] == "paper-default-policy/2"
    assert retired["rules"][0]["buy_step"] == 100
    assert retired["rules"][0]["max_quantity"] == 100
    assert retired["rules"][0]["max_position"] == 100
    # The current rule is the STAR minimum, so the two must not agree.
    assert current["rules"][0]["buy_step"] == 200
    assert policy_binding_digest(retired) != policy_binding_digest(current)


def test_a_main_board_configuration_is_identical_under_both_identities() -> None:
    """The scoping claim, from the other side.

    A main-board rule did not change, so ``/2`` and the current identity produce
    the same bytes apart from the version string -- which is why no main-board
    account is disturbed by a fix aimed at the STAR market.
    """
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config
    from aq_next.execution.paper_default_policy_retired import retired_policy_manifest_v2

    retired = retired_policy_manifest_v2(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=("600000.SH",)
    )
    current = paper_default_policy_from_config(
        policy_id=POLICY_ID, known_at=KNOWN_AT, instruments=("600000.SH",)
    ).manifest()

    # Compared as canonical bytes, not as Python objects: the retired rebuild
    # carries lists where production carries tuples, and both serialise to the
    # same JSON array.  The digest is taken over the bytes, so the bytes are
    # what has to agree.
    def canonical_without_version(manifest: dict) -> str:
        return json.dumps(
            {k: v for k, v in manifest.items() if k != "implementation"},
            ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        )

    assert canonical_without_version(retired) == canonical_without_version(current)


def test_a_star_configuration_bound_under_the_uniform_lot_is_superseded(tmp_path) -> None:
    """The migration path for the only accounts this change can affect."""
    from aq_next.execution.paper_default_policy_retired import retired_policy_manifest_v2
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration

    application, lease, profile, derived = _configured_profile(tmp_path, _STAR_SYMBOLS)
    try:
        assert inspect_account_configuration(profile)["status"] == "CONFIGURED"
        retired = policy_binding_digest(
            retired_policy_manifest_v2(
                policy_id=derived["policy_id"],
                known_at=f"{derived['schedule']['trading_days'][0]}T00:00:00+08:00",
                instruments=tuple(derived["symbols"]),
            )
        )
        assert retired != derived["policy_digest"], "the STAR rule did not change the identity"

        _rewrite(profile, lambda body: body.__setitem__("policy_digest", retired))

        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_POLICY_SUPERSEDED"
    finally:
        application.close()
        lease.close()


def test_a_tampered_star_configuration_is_still_a_hard_mismatch(tmp_path) -> None:
    """Guard the guard: ``/2`` must not become a way through for a STAR account."""
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration

    application, lease, profile, derived = _configured_profile(tmp_path, _STAR_SYMBOLS)
    try:
        def mutate(body):
            body["policy_digest"] = _retired_digest_for_the_configuration(derived)
            body["schedule"]["trading_days"] = list(_TRADING_DAYS) + ["2026-09-23"]

        _rewrite(profile, mutate)

        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
    finally:
        application.close()
        lease.close()


def test_retired_digest_with_explicit_risk_is_still_rejected(tmp_path):
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration

    application, lease, profile, derived = _configured_profile(tmp_path, legacy_defaults=False)
    try:
        def mutate(body):
            body["policy_digest"] = _retired_digest_for_the_configuration(derived)
            body["max_position_lots"] = 2

        _rewrite(profile, mutate)
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
    finally:
        application.close()
        lease.close()
