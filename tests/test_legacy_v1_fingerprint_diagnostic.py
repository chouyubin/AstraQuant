from __future__ import annotations

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest


_MINIMAL = {
    "symbols": ["600000.SH"],
    "strategy_version": "paper-default@1",
    "model_name": "qwen3-4b",
    "model_provider_id": "llama-cpp",
    "trading_days": ["2026-09-21", "2026-09-22"],
}


def _configured_profile(tmp_path: Path):
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        bootstrap = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(bootstrap)
        workbench.execute(
            "initialize_account",
            {"command_key": "legacy-init", "initial_cash": "125000.00"},
        )
        configuration = workbench.execute(
            "derive_account_configuration", {"minimal": copy.deepcopy(_MINIMAL)}
        )["configuration"]
        workbench.execute(
            "configure_account",
            {"command_key": "legacy-config", "configuration": configuration},
        )
        workbench.execute("assemble_account", {"command_key": "legacy-assemble"})
        return bootstrap, lease, profile
    except BaseException:
        lease.close()
        raise


def _legacy_manifest(body: dict) -> dict:
    """Build the fee-only historical projection from the in-tree /1 template."""
    from aq_next.execution.paper_default_policy_retired import retired_policy_manifest
    from aq_next.paper_account_config import _canonical

    manifest = json.loads(
        _canonical(
            retired_policy_manifest(
                policy_id=body["policy_id"],
                known_at=f"{body['schedule']['trading_days'][0]}T00:00:00+08:00",
                instruments=tuple(body["symbols"]),
            )
        )
    )
    manifest["buy_profile"]["lines"][0]["treatment"]["expression"] = {
        "rate": "0.0003",
    }
    manifest["sell_profile"]["lines"][0]["treatment"]["expression"] = {
        "terms": [{"rate": "0.0003"}, {"rate": "0.0010"}],
    }
    return manifest


def _write_legacy_policy_digest(profile: Path) -> dict:
    from aq_next.paper_account_config import FILE_NAME
    from aq_next.paper_profile import policy_binding_digest

    path = profile / FILE_NAME
    body = json.loads(path.read_bytes().decode("utf-8"))
    body["policy_digest"] = policy_binding_digest(_legacy_manifest(body))
    return _write_body(profile, body)


def _write_body(profile: Path, body: dict) -> dict:
    from aq_next.paper_account_config import FILE_NAME, _body_digest, _canonical

    stored = copy.deepcopy(body)
    stored["digest"] = _body_digest(stored)
    (profile / FILE_NAME).write_bytes((_canonical(stored) + "\n").encode("utf-8"))
    return stored


def _profile_hashes(profile: Path) -> dict[str, str]:
    import hashlib

    return {
        path.relative_to(profile).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in profile.rglob("*")
        if path.is_file() and path.name != ".aq-next-profile.lock"
    }


def _close(bootstrap, lease) -> None:
    bootstrap._paper_application = None
    bootstrap._paper_resources = None
    bootstrap.close()
    lease.close()


def test_fee_only_v1_policy_digest_is_fingerprinted_but_parser_still_rejects(tmp_path):
    from aq_next.paper_account_config import (
        FILE_NAME,
        PaperAccountConfigError,
        diagnose_account_configuration,
        inspect_account_configuration,
    )

    bootstrap, lease, profile = _configured_profile(tmp_path)
    try:
        _write_legacy_policy_digest(profile)
        before = _profile_hashes(profile)

        with pytest.raises(PaperAccountConfigError) as rejected:
            inspect_account_configuration(profile)
        assert rejected.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"

        diagnostic = diagnose_account_configuration(profile)
        assert diagnostic["status"] == "REJECTED"
        assert diagnostic["reason"] == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
        assert diagnostic["policy_binding"] == "UNREPRODUCED"
        assert diagnostic["ledger_binding"] == "NOT_READ"
        assert diagnostic["migration_candidate"]["status"] == "NOT_ISSUED"
        assert diagnostic["profile_mutation"] == "NONE"
        assert diagnostic["legacy_policy_fingerprint"] == {
            "schema": "AQN-LEGACY-POLICY-FINGERPRINT/1",
            "status": "LEGACY_V1_FEE_FINGERPRINT_ONLY",
            "classification": "CONFIG_POLICY_DIGEST_FINGERPRINT_ONLY",
            "stored_manifest": "NOT_REVALIDATED",
            "execution_authority": False,
            "migration_authority": False,
        }
        assert (profile / FILE_NAME).exists()
        assert _profile_hashes(profile) == before
    finally:
        _close(bootstrap, lease)


@pytest.mark.parametrize("runtime_present", [False, True], ids=["no-runtime", "active-runtime"])
def test_bootstrap_status_carries_fixed_fingerprint_without_changing_rejection(
    tmp_path, monkeypatch, runtime_present
):
    from aq_next import paper_bootstrap
    from aq_next.paper_bootstrap import bootstrap_workbench_for

    bootstrap, lease, profile = _configured_profile(tmp_path)
    try:
        _write_legacy_policy_digest(profile)
        before = _profile_hashes(profile)
        if runtime_present:
            bootstrap._paper_application = SimpleNamespace(
                spec=SimpleNamespace(policy=object())
            )
            workbench = bootstrap_workbench_for(bootstrap)
            workbench._delegated_workbench = SimpleNamespace(
                status=lambda: {"runtime_state": "SYNTHETIC_PAUSED"}
            )
            monkeypatch.setattr(
                paper_bootstrap,
                "execution_timing_envelope",
                lambda _policy: {"status": "SYNTHETIC"},
            )
            monkeypatch.setattr(
                paper_bootstrap,
                "inspect_assembled_runtime_gaps",
                lambda _profile: None,
            )
        else:
            workbench = bootstrap_workbench_for(bootstrap)

        monkeypatch.setattr(
            bootstrap,
            "trading_calendar_status",
            lambda: {"status": "SYNTHETIC_READ_ONLY"},
        )
        status = workbench.status()
        configuration = status["account_configuration"]

        assert configuration["status"] == "STALE_DIGEST_REQUIRES_RECONFIGURE"
        assert configuration["reason"] == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
        assert configuration["configuration"] is None
        assert configuration["policy_binding"] == "UNREPRODUCED"
        assert configuration["legacy_policy_fingerprint"]["classification"] == (
            "CONFIG_POLICY_DIGEST_FINGERPRINT_ONLY"
        )
        assert configuration["legacy_policy_fingerprint"]["execution_authority"] is False
        assert configuration["legacy_policy_fingerprint"]["migration_authority"] is False
        assert _profile_hashes(profile) == before
    finally:
        _close(bootstrap, lease)


def test_projection_requires_exact_current_fee_ast_and_old_fee_only_projection():
    from aq_next.execution.paper_default_policy_retired import retired_policy_manifest
    from aq_next.paper_account_config import (
        _canonical,
        _legacy_v1_fee_policy_manifest_for_config,
        _project_legacy_v1_fee_policy_template,
    )

    body = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/3",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "symbols": ["600000.SH"],
        "schedule": {"trading_days": ["2026-09-21", "2026-09-22"]},
    }
    template = json.loads(
        _canonical(
            retired_policy_manifest(
                policy_id=body["policy_id"],
                known_at="2026-09-21T00:00:00+08:00",
                instruments=tuple(body["symbols"]),
            )
        )
    )
    projected = _project_legacy_v1_fee_policy_template(template)
    assert projected == _legacy_manifest(body)
    assert _legacy_v1_fee_policy_manifest_for_config(body) == projected

    altered = copy.deepcopy(template)
    altered["sell_profile"]["lines"][0]["treatment"]["expression"]["terms"].reverse()
    assert _project_legacy_v1_fee_policy_template(altered) is None

    altered = copy.deepcopy(template)
    altered["buy_profile"]["lines"][0]["treatment"]["expression"]["terms"][0][
        "rate"
    ] = "0.00031"
    assert _project_legacy_v1_fee_policy_template(altered) is None

    altered = copy.deepcopy(template)
    altered["sell_profile"]["lines"][0]["treatment"]["expression"]["terms"][0][
        "rate"
    ] = 0.0003
    assert _project_legacy_v1_fee_policy_template(altered) is None


def test_tampered_fee_ast_and_nonfee_manifest_digests_stay_rejected(tmp_path):
    from aq_next.paper_account_config import diagnose_account_configuration
    from aq_next.paper_profile import policy_binding_digest

    bootstrap, lease, profile = _configured_profile(tmp_path)
    try:
        body = _write_legacy_policy_digest(profile)
        expected = _legacy_manifest(body)
        mutations = (
            (
                "unknown field",
                lambda value: value.update({"extra": "field"}),
            ),
            (
                "schema marker",
                lambda value: value.update({"schema": "AQN-LEGACY-POLICY/2"}),
            ),
            (
                "buy rate",
                lambda value: value["buy_profile"]["lines"][0]["treatment"][
                    "expression"
                ].update({"rate": "0.00031"}),
            ),
            (
                "sell term order",
                lambda value: value["sell_profile"]["lines"][0]["treatment"][
                    "expression"
                ]["terms"].reverse(),
            ),
            (
                "fee rate type",
                lambda value: value["sell_profile"]["lines"][0]["treatment"][
                    "expression"
                ]["terms"][0].update({"rate": 0.0003}),
            ),
            (
                "known_at",
                lambda value: value.update({"known_at": "2026-09-22T00:00:00+08:00"}),
            ),
            (
                "implementation",
                lambda value: value.update({"implementation": "paper-default-policy/2"}),
            ),
            (
                "cash fraction",
                lambda value: value.update({"max_cash_fraction": "0.19"}),
            ),
            (
                "risk rule",
                lambda value: value["rules"][0].update({"lower": "0.02"}),
            ),
            (
                "execution timing",
                lambda value: value["execution_timing"].update({"timezone": "UTC"}),
            ),
        )
        for label, mutate in mutations:
            tampered = copy.deepcopy(expected)
            mutate(tampered)
            altered_body = copy.deepcopy(body)
            altered_body["policy_digest"] = policy_binding_digest(tampered)
            _write_body(profile, altered_body)
            before = _profile_hashes(profile)
            diagnostic = diagnose_account_configuration(profile)
            assert diagnostic["status"] == "REJECTED", label
            assert diagnostic["reason"] == "ACCOUNT_CONFIG_DIGEST_MISMATCH", label
            assert diagnostic["policy_binding"] == "UNREPRODUCED", label
            assert "legacy_policy_fingerprint" not in diagnostic, label
            assert diagnostic["ledger_binding"] == "NOT_READ", label
            assert diagnostic["profile_mutation"] == "NONE", label
            assert _profile_hashes(profile) == before, label
    finally:
        _close(bootstrap, lease)


def test_body_schema_digest_account_and_calendar_tampering_stays_rejected(tmp_path):
    from aq_next.paper_account_config import (
        FILE_NAME,
        calendar_binding_digest,
        diagnose_account_configuration,
    )

    bootstrap, lease, profile = _configured_profile(tmp_path)
    try:
        body = _write_legacy_policy_digest(profile)
        mutations = (
            (
                "configuration schema",
                lambda value: value.update({"schema": "AQN-PAPER-ACCOUNT-CONFIG/4"}),
            ),
            (
                "unknown body field",
                lambda value: value.update({"unrecognized": "extra"}),
            ),
            (
                "policy identity",
                lambda value: value.update({"policy_id": "OTHER_POLICY"}),
            ),
            (
                "symbol",
                lambda value: value.update({"symbols": ["000001.SZ"]}),
            ),
            (
                "known_at input",
                lambda value: value["schedule"]["trading_days"].__setitem__(
                    slice(None), ["2026-09-22", "2026-09-23"]
                ),
            ),
            (
                "account identity",
                lambda value: value.update({"account_id": "different-account"}),
            ),
            (
                "calendar digest",
                lambda value: value.update({"calendar_digest": "0" * 64}),
            ),
        )
        for label, mutate in mutations:
            altered = copy.deepcopy(body)
            mutate(altered)
            if label == "known_at input":
                altered["calendar_digest"] = calendar_binding_digest(
                    altered["calendar_id"],
                    tuple(altered["schedule"]["trading_days"]),
                )
            _write_body(profile, altered)
            before = _profile_hashes(profile)
            diagnostic = diagnose_account_configuration(profile)
            assert diagnostic["status"] == "REJECTED", label
            assert "legacy_policy_fingerprint" not in diagnostic, label
            assert diagnostic["ledger_binding"] == "NOT_READ", label
            assert diagnostic["profile_mutation"] == "NONE", label
            if label == "account identity":
                assert diagnostic["reason"] == "ACCOUNT_CONFIG_ACCOUNT_MISMATCH"
            if label == "calendar digest":
                assert diagnostic["calendar_binding"] == "MISMATCH"
            assert _profile_hashes(profile) == before, label

        invalid = copy.deepcopy(body)
        invalid["digest"] = "0" * 64
        from aq_next.paper_account_config import _canonical

        (profile / FILE_NAME).write_bytes(
            (_canonical(invalid) + "\n").encode("utf-8")
        )
        before = _profile_hashes(profile)
        diagnostic = diagnose_account_configuration(profile)
        assert diagnostic["reason"] == "ACCOUNT_CONFIG_DIGEST_INVALID"
        assert "legacy_policy_fingerprint" not in diagnostic
        assert _profile_hashes(profile) == before
    finally:
        _close(bootstrap, lease)
