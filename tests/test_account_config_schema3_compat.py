"""schema /3 compatibility for accounts configured under an older schema.

Changing the tests to reject the old placeholder hole was necessary, but it must
not turn every previously-configured account into an unreadable one.  These
tests cover the old-account paths the schema bump has to keep honest:

* a legal ``/2`` file is refused *by name* but its data is preserved, and the
  account can be brought forward through the explicit upgrade path;
* the superseded material is archived verbatim, so the migration is auditable
  and the old placeholder is never reinterpreted as having been valid;
* an upgrade that cannot be recorded does not happen at all;
* upgrading never re-initialises, never copies a balance, never lifts a pause,
  and never rewrites an already accepted order contract.

They deliberately do not build a general migration framework -- only the
transitions this repository actually has accounts for.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from aq_next.paper_account import inspect_account_setup
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.paper_account_config import (
    FILE_NAME,
    LEGACY_ARCHIVE_NAME,
    PaperAccountConfigError,
    _body_digest,
    _canonical,
    expected_binding_digests,
    inspect_account_configuration,
)
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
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


TRADING_DAYS = ["2026-09-21", "2026-09-22"]


def _application(profile: Path, *, resource_factory=None):
    profile.mkdir(parents=True, exist_ok=True)
    lease = _lease_support.at(profile)
    try:
        application = create_bootstrap_application(
            profile, lease, resource_factory=resource_factory
        )
    except BaseException:
        lease.close()
        raise
    return application, lease, bootstrap_workbench_for(application)


def _minimal() -> dict:
    return {
        "symbols": ["600000.SH"],
        "strategy_version": "paper-default@1",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "trading_days": list(TRADING_DAYS),
    }


def _legacy_body(account: dict, *, schema: str, digest_policy: str, digest_calendar: str,
                 account_id: str | None = None, initial_cash: str | None = None) -> dict:
    """A structurally complete body under an older schema."""
    body = {
        "schema": schema,
        "status": "CONFIGURED",
        "command_key": "legacy-cfg",
        "account_id": account_id if account_id is not None else account["account_id"],
        "initial_cash": initial_cash if initial_cash is not None else account["initial_cash"],
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": digest_policy,
        "calendar_id": "PAPER-DEFAULT-CALENDAR",
        "calendar_digest": digest_calendar,
        "schedule_id": "PAPER-DEFAULT-SCHEDULE",
        "schedule_version": 1,
        "schedule": {
            "schedule_id": "PAPER-DEFAULT-SCHEDULE",
            "version": 1,
            "calendar_id": "PAPER-DEFAULT-CALENDAR",
            "trading_days": list(TRADING_DAYS),
            "run_times": ["10:00:00"],
            "window_start": "09:30:00",
            "window_end": "15:00:00",
            "freeze_time": "15:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
            "schema": "AQN-PAPER-SCHEDULE/1",
        },
        "symbols": ["600000.SH"],
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    body["digest"] = _body_digest(body)
    return body


def _write_legacy(profile: Path, body: dict) -> bytes:
    payload = (_canonical(body) + "\n").encode("utf-8")
    (profile / FILE_NAME).write_bytes(payload)
    return payload


def _real_digests() -> tuple[str, str]:
    return expected_binding_digests(
        policy_id="PAPER_DEFAULT_POLICY",
        symbols=["600000.SH"],
        calendar_id="PAPER-DEFAULT-CALENDAR",
        trading_days=TRADING_DAYS,
    )


# --- 1. a legal /2 is refused by name, data preserved, upgradeable ----------


def test_a_legal_config2_is_refused_by_name_and_its_data_is_preserved(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "c2-init", "initial_cash": "125000.00"}
        )
        account = inspect_account_setup(profile)["account"]
        policy_digest, calendar_digest = _real_digests()
        original = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=policy_digest, digest_calendar=calendar_digest,
            ),
        )

        # Refused by name -- not silently reported as UNCONFIGURED, and not
        # silently accepted.
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED"

        # The reader did not touch the file.
        assert (profile / FILE_NAME).read_bytes() == original
    finally:
        application.close()
        lease.close()


def test_upgrading_a_legal_config2_preserves_the_old_material(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "c2u-init", "initial_cash": "125000.00"}
        )
        account = inspect_account_setup(profile)["account"]
        policy_digest, calendar_digest = _real_digests()
        original = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=policy_digest, digest_calendar=calendar_digest,
            ),
        )

        upgraded = workbench.execute(
            "configure_account",
            {
                "command_key": "c2u-cfg",
                "configuration": workbench.execute(
                    "derive_account_configuration", {"minimal": _minimal()}
                )["configuration"],
            },
        )

        assert upgraded["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/3"
        assert inspect_account_configuration(profile)["status"] == "CONFIGURED"
        # The superseded declaration is kept byte-for-byte.
        archive = profile / LEGACY_ARCHIVE_NAME
        assert archive.read_bytes() == original
        assert json.loads(archive.read_text(encoding="utf-8"))["schema"] == (
            "AQN-PAPER-ACCOUNT-CONFIG/2"
        )
    finally:
        application.close()
        lease.close()


def test_a_placeholder_config2_is_archived_verbatim_not_treated_as_valid(tmp_path):
    """The old placeholder is preserved as evidence, not blessed as a binding."""
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "ph-init", "initial_cash": "125000.00"}
        )
        account = inspect_account_setup(profile)["account"]
        placeholder = "a" * 64
        original = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=placeholder, digest_calendar="b" * 64,
            ),
        )

        workbench.execute(
            "configure_account",
            {
                "command_key": "ph-cfg",
                "configuration": workbench.execute(
                    "derive_account_configuration", {"minimal": _minimal()}
                )["configuration"],
            },
        )

        archived = json.loads((profile / LEGACY_ARCHIVE_NAME).read_text(encoding="utf-8"))
        # The archive shows the placeholder exactly as it was, so nobody can
        # later claim it ever described a real policy.
        assert archived["policy_digest"] == placeholder
        assert (profile / LEGACY_ARCHIVE_NAME).read_bytes() == original
        # The live configuration, by contrast, carries a real digest.
        live = inspect_account_configuration(profile)["configuration"]
        assert live["policy_digest"] != placeholder
    finally:
        application.close()
        lease.close()


def test_the_archive_is_write_once_so_the_oldest_material_survives(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "wo-init", "initial_cash": "125000.00"}
        )
        account = inspect_account_setup(profile)["account"]
        policy_digest, calendar_digest = _real_digests()
        first = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=policy_digest, digest_calendar=calendar_digest,
            ),
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        workbench.execute(
            "configure_account", {"command_key": "wo-cfg", "configuration": derived}
        )
        assert (profile / LEGACY_ARCHIVE_NAME).read_bytes() == first

        # A second legacy file written afterwards must not displace the first
        # archive: the original declaration is the one worth keeping.
        second = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy="c" * 64, digest_calendar="d" * 64,
            ),
        )
        assert second != first
        workbench.execute(
            "configure_account", {"command_key": "wo-cfg2", "configuration": derived}
        )
        assert (profile / LEGACY_ARCHIVE_NAME).read_bytes() == first
    finally:
        application.close()
        lease.close()


# --- 2. unverifiable legacy state is refused, not repaired ------------------


def test_a_config2_naming_another_account_is_refused_and_left_alone(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "mm-init", "initial_cash": "125000.00"}
        )
        account = inspect_account_setup(profile)["account"]
        policy_digest, calendar_digest = _real_digests()
        original = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=policy_digest, digest_calendar=calendar_digest,
                account_id="paper-account-" + "0" * 32,
            ),
        )

        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account",
                {
                    "command_key": "mm-cfg",
                    "configuration": workbench.execute(
                        "derive_account_configuration", {"minimal": _minimal()}
                    )["configuration"],
                },
            )
        assert failure.value.code == "ACCOUNT_CONFIG_ACCOUNT_MISMATCH"

        # Nothing was replaced and nothing was archived.
        assert (profile / FILE_NAME).read_bytes() == original
        assert not (profile / LEGACY_ARCHIVE_NAME).exists()
    finally:
        application.close()
        lease.close()


def test_a_failed_archive_aborts_the_upgrade_and_keeps_the_original(tmp_path, monkeypatch):
    """If the old material cannot be recorded, the upgrade must not happen."""
    import aq_next.paper_account_config as config_module

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "ar-init", "initial_cash": "125000.00"}
        )
        account = inspect_account_setup(profile)["account"]
        policy_digest, calendar_digest = _real_digests()
        original = _write_legacy(
            profile,
            _legacy_body(
                account, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=policy_digest, digest_calendar=calendar_digest,
            ),
        )
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]

        def _boom(*_args, **_kwargs):
            raise config_module.PaperAccountConfigError("ACCOUNT_CONFIG_LEGACY_ARCHIVE_FAILED")

        monkeypatch.setattr(config_module, "_preserve_legacy_material", _boom)

        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account", {"command_key": "ar-cfg", "configuration": derived}
            )
        assert failure.value.code == "ACCOUNT_CONFIG_LEGACY_ARCHIVE_FAILED"

        # No half-migrated state: the original file is untouched.
        assert (profile / FILE_NAME).read_bytes() == original
        assert not (profile / LEGACY_ARCHIVE_NAME).exists()
    finally:
        application.close()
        lease.close()


# --- 3. the upgrade is a configuration change, nothing more -----------------


def test_upgrading_does_not_reinitialise_or_move_money(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "mo-init", "initial_cash": "125000.00"}
        )
        before = inspect_account_setup(profile)["account"]
        policy_digest, calendar_digest = _real_digests()
        _write_legacy(
            profile,
            _legacy_body(
                before, schema="AQN-PAPER-ACCOUNT-CONFIG/2",
                digest_policy=policy_digest, digest_calendar=calendar_digest,
            ),
        )

        workbench.execute(
            "configure_account",
            {
                "command_key": "mo-cfg",
                "configuration": workbench.execute(
                    "derive_account_configuration", {"minimal": _minimal()}
                )["configuration"],
            },
        )

        after = inspect_account_setup(profile)["account"]
        assert after["account_id"] == before["account_id"]
        assert after["initial_cash"] == before["initial_cash"]
        assert after["origin"] == before["origin"]
        # Still exactly one initialization: the upgrade did not add a deposit.
        assert after["version"] == before["version"]
    finally:
        application.close()
        lease.close()


# --- 4. a legacy config must not brick an otherwise healthy account ---------
#
# Found on a real profile: the /3 change made `inspect_account_assembly` fail
# for a legacy configuration, which made `_validate_account_core` refuse, which
# made the product entry unable to start at all.  An account that is merely
# carrying an old configuration file must stay openable -- otherwise the
# controlled upgrade is unreachable and the only way forward is deleting the
# account, which is exactly what the schema change must not require.


def _assembled_then_downgraded(tmp_path):
    """A fully assembled account whose configuration is then aged back to /2."""
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    workbench.execute(
        "initialize_account", {"command_key": "lg-init", "initial_cash": "125000.00"}
    )
    derived = workbench.execute(
        "derive_account_configuration", {"minimal": _minimal()}
    )["configuration"]
    workbench.execute("configure_account", {"command_key": "lg-cfg", "configuration": derived})
    workbench.execute("assemble_account", {"command_key": "lg-asm"})

    account = inspect_account_setup(profile)["account"]
    # Rewrite the live file under the previous schema, exactly as an account
    # configured before the schema bump would look on disk: a structurally
    # complete /2 body carrying the old placeholder digests.
    body = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/2",
        "status": "CONFIGURED",
        "command_key": "lg-cfg",
        "account_id": account["account_id"],
        "initial_cash": account["initial_cash"],
        **derived,
        "policy_digest": "a" * 64,
        "calendar_digest": "b" * 64,
    }
    body["digest"] = _body_digest(body)
    (profile / FILE_NAME).write_bytes((_canonical(body) + "\n").encode("utf-8"))

    application.close()
    lease.close()
    return profile


def test_an_account_with_a_legacy_config_still_opens(tmp_path):
    """The product entry must start rather than refuse to take over."""
    profile = _assembled_then_downgraded(tmp_path)

    lease = _lease_support.at(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        assert application is not None
    finally:
        if application is not None:
            application.close()
        lease.close()


def test_status_reports_the_legacy_state_instead_of_raising(tmp_path):
    """The endpoint the operator reads must not be the one that breaks."""
    profile = _assembled_then_downgraded(tmp_path)

    lease = _lease_support.at(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        state = bootstrap_workbench_for(application).status()

        assert state["account_setup"]["status"] == "INITIALIZED"
        assert state["account_configuration"]["status"] == "LEGACY_SCHEMA_REQUIRES_UPGRADE"
        assert state["account_configuration"]["reason"] == "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED"
        assert state["account_assembly"]["status"] == "BLOCKED_BY_LEGACY_CONFIG"
        # The account itself is untouched and still visible.
        assert state["account_setup"]["account"]["cash"] == "125000.00"
    finally:
        if application is not None:
            application.close()
        lease.close()


def test_upgrading_an_assembled_account_is_allowed_and_needs_reassembly(tmp_path):
    """The upgrade is allowed; the assembly then has to be rebuilt.

    The receipt, the session and the scheduler are all bound to the digest of
    the file being replaced, so the upgrade cannot leave the assembly valid.
    What matters is that it leaves the account *reachable*: the status names the
    state instead of hiding it behind an error.
    """
    profile = _assembled_then_downgraded(tmp_path)

    lease = _lease_support.at(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        saved = workbench.execute(
            "configure_account", {"command_key": "lg-up", "configuration": derived}
        )
        assert saved["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/3"

        state = workbench.status()
        assert state["account_configuration"]["status"] == "CONFIGURED"
        assert state["account_assembly"]["status"] == "NEEDS_REASSEMBLY"
        assert state["account_assembly"]["reason"] == "ACCOUNT_ASSEMBLY_RECEIPT_STALE"
    finally:
        if application is not None:
            application.close()
        lease.close()


def test_reassembly_restores_a_usable_assembly_without_losing_anything(tmp_path):
    """The whole recovery: upgrade, then re-assemble, then it is usable again."""
    import sqlite3

    profile = _assembled_then_downgraded(tmp_path)
    with sqlite3.connect(profile / "paper.sqlite3") as db:
        before_account = json.loads(
            db.execute("SELECT body FROM state WHERE id=1").fetchone()[0]
        )
    with sqlite3.connect(profile / "jobs.sqlite3") as db:
        before_jobs = db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]

    lease = _lease_support.at(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        # A different symbol set, so the policy the new configuration names is
        # genuinely different from the one the ledger was bound to.  Without
        # that the ledger rebinding would not be exercised at all.
        derived = workbench.execute(
            "derive_account_configuration",
            {"minimal": {**_minimal(), "symbols": ["600000.SH", "000001.SZ"]}},
        )["configuration"]
        workbench.execute(
            "configure_account", {"command_key": "lg-up2", "configuration": derived}
        )
        workbench.execute("reassemble_account", {"command_key": "lg-re"})

        state = workbench.status()
        assert state["account_assembly"]["status"] == "ASSEMBLED"
        assert state["account_configuration"]["status"] == "CONFIGURED"
    finally:
        if application is not None:
            application.close()
        lease.close()

    # The account itself must be untouched: the binding advance is allowed, the
    # money and the positions are not.
    with sqlite3.connect(profile / "paper.sqlite3") as db:
        body = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
    assert body["account_id"] == before_account["account_id"]
    assert body["cash"] == before_account["cash"]
    assert body["initial_cash"] == before_account["initial_cash"]
    assert body["lots"] == before_account["lots"]
    assert body["orders"] == before_account["orders"]
    # ...and the ledger now names the policy the new configuration asked for.
    assert body["policy_bindings"]["PAPER_DEFAULT_POLICY"]
    assert body["version"] > before_account["version"]
    # jobs.sqlite3 is extended, never rewritten: the hand-over appends a
    # sentinel so the rebinding is recorded in the chain itself.
    with sqlite3.connect(profile / "jobs.sqlite3") as db:
        after_jobs = db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        sentinels = db.execute(
            "SELECT COUNT(*) FROM jobs WHERE key LIKE 'paper-session:%'"
        ).fetchone()[0]
        events = db.execute("SELECT COUNT(*) FROM job_events").fetchone()[0]
    assert after_jobs > before_jobs
    assert sentinels >= 2, "the hand-over must be recorded in the chain"
    assert events == after_jobs, "the job event chain must still match the jobs"

    # The superseded siblings are kept, not deleted.
    from aq_next.paper_account_assembly import REASSEMBLY_ARCHIVE_SUFFIX

    archived = sorted(p.name for p in profile.glob(f"*.{REASSEMBLY_ARCHIVE_SUFFIX}"))
    assert any("paper-session" in name for name in archived)
    assert any("paper-scheduler" in name for name in archived)
    assert any("paper-account-assembly" in name for name in archived)


def test_reassembly_is_refused_when_the_account_is_not_quiescent(tmp_path):
    """A schedule change with work in flight could strand it, so it is refused.

    The lot is injected into the snapshot the guard reads rather than written
    into the ledger: hand-editing the ledger would break its own chain and the
    test would then be measuring the wrong refusal.
    """
    from unittest import mock

    from aq_next.persistence.ledger import PaperLedgerStore

    profile = _assembled_then_downgraded(tmp_path)
    lease = _lease_support.at(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": _minimal()}
        )["configuration"]
        workbench.execute(
            "configure_account", {"command_key": "lg-up3", "configuration": derived}
        )

        real_snapshot = PaperLedgerStore.snapshot

        def _with_lot(self):
            state = real_snapshot(self)
            state["lots"] = [
                {"instrument_id": "CN.SH.600000", "quantity": 100, "cost": "900.00",
                 "sellable_date": "2026-09-22", "order_id": "O-x"}
            ]
            return state

        with mock.patch.object(PaperLedgerStore, "snapshot", _with_lot):
            with pytest.raises(BootstrapApplicationError) as failure:
                workbench.execute("reassemble_account", {"command_key": "lg-re2"})
        assert failure.value.code == "ACCOUNT_ASSEMBLY_NOT_QUIESCENT"
    finally:
        if application is not None:
            application.close()
        lease.close()


# --- 5. repairing a configuration onto the ledger's own binding -------------
#
# A PAPER_DEFAULT account's policy and calendar bindings are immutable per id:
# the ledger refuses to replace one with a different manifest.  So a
# configuration can only be brought forward to the binding the ledger already
# holds -- and that binding is the independently verifiable source for what it
# should say.  Found on the real profile, where the configuration named a policy
# the ledger had never been bound to.


def test_a_configuration_is_rebuilt_from_the_ledgers_own_binding(tmp_path):
    from aq_next.paper_account_config import (
        derive_request_from_ledger_bindings,
        expected_binding_digests,
    )
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config
    from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest

    manifest = paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-18T00:00:00+08:00",
        instruments=("600000.SH", "000001.SZ"),
    ).manifest()

    request = derive_request_from_ledger_bindings(
        policy_manifest=manifest,
        calendar_id="SSE-2026",
        calendar_days=["2026-09-18"],
        strategy_version="paper-default@1",
        model_name="qwen3-4b",
        model_provider_id="llama-cpp",
    )

    # The rebuilt digests are the ledger's own binding, not a fresh policy that
    # merely looks similar.
    assert request["policy_digest"] == policy_binding_digest(manifest)
    assert request["calendar_digest"] == calendar_binding_digest("SSE-2026", ("2026-09-18",))
    assert request["symbols"] == ["600000.SH", "000001.SZ"]
    assert request["schedule"]["trading_days"] == ["2026-09-18"]
    assert request["schedule"]["calendar_id"] == "SSE-2026"


def test_a_binding_that_cannot_be_reproduced_is_refused():
    """Reconstruction is only a repair if it reproduces the binding exactly."""
    from aq_next.paper_account_config import (
        PaperAccountConfigError,
        derive_request_from_ledger_bindings,
    )

    manifest = {
        "policy_id": "PAPER_DEFAULT_POLICY",
        # known_at does not match the first calendar day, so the policy this
        # would rebuild is not the one the manifest describes.
        "known_at": "2026-09-01T00:00:00+08:00",
        "rules": [{"instrument_id": "600000.SH"}],
    }

    with pytest.raises(PaperAccountConfigError) as failure:
        derive_request_from_ledger_bindings(
            policy_manifest=manifest,
            calendar_id="SSE-2026",
            calendar_days=["2026-09-18"],
            strategy_version="paper-default@1",
            model_name="qwen3-4b",
            model_provider_id="llama-cpp",
        )
    assert failure.value.code == "ACCOUNT_CONFIG_LEDGER_BINDING_NOT_REPRODUCIBLE"


def test_the_repair_action_makes_an_inconsistent_account_consistent(tmp_path):
    """The end-to-end repair: the configuration ends up naming what the ledger binds.

    Built by binding the policy into the ledger first and only then aging the
    configuration back to a placeholder /2 body, which is the shape a real
    legacy account had: the ledger holds the truth, the file holds a digest that
    proves nothing.
    """
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.persistence.ledger import PaperLedgerStore
    from test_paper_start_application import _ready_resource_factory

    profile = tmp_path / "profile"
    application, lease, workbench = _application(
        profile, resource_factory=_ready_resource_factory()
    )
    try:
        workbench.execute(
            "initialize_account", {"command_key": "rp-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration",
            {"minimal": {**_minimal(), "symbols": ["600000.SH", "000001.SZ"]}},
        )["configuration"]
        workbench.execute(
            "configure_account", {"command_key": "rp-cfg", "configuration": derived}
        )
        workbench.execute("assemble_account", {"command_key": "rp-asm"})
        workbench.execute("open_paper_application", {"command_key": "rp-open"})
        workbench.execute("bind_execution_policy", {"command_key": "rp-bind"})
    finally:
        application.close()
        lease.close()

    ledger = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={})
    bound = ledger.snapshot()
    assert bound["policy_bindings"], "precondition: the ledger holds a binding"
    bound_calendar_id = next(iter(bound["calendar_bindings"]))
    bound_days = list(bound["calendar_bindings"][bound_calendar_id])

    # Age the file back to a placeholder /2 body, keeping the same account.
    # The identity, not the pristine initializer history: this account has been
    # opened, so `inspect_account_setup` no longer describes it.
    from aq_next.paper_account import inspect_account_identity

    account = inspect_account_identity(profile)["account"]
    body = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/2",
        "status": "CONFIGURED",
        "command_key": "rp-cfg",
        "account_id": account["account_id"],
        "initial_cash": account["initial_cash"],
        **derived,
        "policy_digest": "a" * 64,
        "calendar_digest": "b" * 64,
    }
    body["digest"] = _body_digest(body)
    (profile / FILE_NAME).write_bytes((_canonical(body) + "\n").encode("utf-8"))

    lease = _lease_support.at(profile)
    application = None
    try:
        application = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(application)
        repaired = workbench.execute(
            "repair_account_configuration", {"command_key": "rp-repair"}
        )
        # The repaired digests are the ledger's binding, and the schedule names
        # exactly the calendar the ledger bound.
        assert repaired["policy_digest"] == policy_binding_digest(
            json.loads(bound["policy_bindings"]["PAPER_DEFAULT_POLICY"])
        )
        assert repaired["calendar_id"] == bound_calendar_id
        assert repaired["schedule"]["trading_days"] == bound_days
        assert inspect_account_configuration(profile)["status"] == "CONFIGURED"
    finally:
        if application is not None:
            application.close()
        lease.close()

    # The ledger's own binding is untouched: the repair moves the file onto it,
    # never the other way round.
    after = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}).snapshot()
    assert after["policy_bindings"] == bound["policy_bindings"]
    assert after["calendar_bindings"] == bound["calendar_bindings"]
    assert after["cash"] == bound["cash"]
    assert after["lots"] == bound["lots"]


def test_the_repair_refuses_to_invent_a_model_identity(tmp_path):
    """A repair must not fabricate the part it cannot know.

    The ledger's binding carries the policy, not the model, so the model
    identity can only come from the file being repaired.  This used to fall
    back to ``qwen3-4b``/``llama-cpp`` when the field was absent, which would
    bind the account to a model it was never configured with -- and
    ``derive_request_from_ledger_bindings`` promises a repair rather than a
    guess.  Refusing leaves the operator able to re-configure; inventing does
    not announce itself at all.
    """
    import json

    from aq_next.paper_account_config import (
        FILE_NAME,
        PaperAccountConfigError,
        _body_digest,
        _canonical,
    )
    from aq_next.paper_bootstrap import (
        BootstrapApplicationError,
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.persistence.profile_lease import ProfileLease
    from test_paper_start_application import _ready_resource_factory

    profile = tmp_path / "profile"
    application, lease, workbench = _application(
        profile, resource_factory=_ready_resource_factory()
    )
    try:
        workbench.execute(
            "initialize_account", {"command_key": "ri-init", "initial_cash": "125000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration",
            {"minimal": {**_minimal(), "symbols": ["600000.SH"]}},
        )["configuration"]
        workbench.execute(
            "configure_account", {"command_key": "ri-cfg", "configuration": derived}
        )
        workbench.execute("assemble_account", {"command_key": "ri-asm"})
        workbench.execute("open_paper_application", {"command_key": "ri-open"})
        workbench.execute("bind_execution_policy", {"command_key": "ri-bind"})
    finally:
        application.close()
        lease.close()

    bound = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}).snapshot()
    assert bound["policy_bindings"], "precondition: the ledger holds a binding"

    from aq_next.paper_account import inspect_account_identity

    account = inspect_account_identity(profile)["account"]

    # Age the file back to a /2 body -- but without the model identity, which is
    # the state a file in this path can legitimately be in.
    body = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/2",
        "status": "CONFIGURED",
        "command_key": "ri-cfg",
        "account_id": account["account_id"],
        "initial_cash": account["initial_cash"],
        **{k: v for k, v in derived.items() if k not in {"model_name", "model_provider_id"}},
        "policy_digest": "a" * 64,
        "calendar_digest": "b" * 64,
    }
    body["digest"] = _body_digest(body)
    path = profile / FILE_NAME
    path.write_bytes((_canonical(body) + "\n").encode("utf-8"))
    before = path.read_bytes()

    reopened_lease = _lease_support.at(profile)
    try:
        reopened = create_bootstrap_application(profile, reopened_lease)
        try:
            with pytest.raises(BootstrapApplicationError) as failure:
                bootstrap_workbench_for(reopened).execute(
                    "repair_account_configuration", {"command_key": "ri-repair"}
                )
            assert failure.value.code == "ACCOUNT_CONFIG_MODEL_IDENTITY_MISSING"
        finally:
            reopened.close()
    finally:
        reopened_lease.close()

    # Nothing was written: a refused repair leaves the file exactly as it was,
    # and never substitutes an identity of its own.
    assert path.read_bytes() == before
    assert b"qwen3-4b" not in before
    after = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}).snapshot()
    assert after["policy_bindings"] == bound["policy_bindings"]
    assert after["calendar_bindings"] == bound["calendar_bindings"]
    assert after["cash"] == bound["cash"]
    assert after["lots"] == bound["lots"]
