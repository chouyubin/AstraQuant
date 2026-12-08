from __future__ import annotations

import copy
import hashlib
import json

import pytest

from aq_next.paper_profile import (
    PaperProfileError,
    load_paper_profile,
    parse_paper_profile,
    profile_binding,
    publish_c16_paper_profile_manifest,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


def _body():
    return {
        "schema": "AQN-PAPER-PROFILE/1",
        "profile_id": "paper-default@1",
        "profile_binding": "3" * 64,
        "account_id": "paper-account@1",
        "initial_cash": "100000.00",
        "strategy_version": "paper-strategy@1",
        "policy_id": "paper-policy@1",
        "policy_digest": "1" * 64,
        "calendar_digest": "2" * 64,
        "schedule": {
            "schema": "AQN-PAPER-SCHEDULE/1", "schedule_id": "paper-schedule@1",
            "version": 1, "calendar_id": "paper-calendar@1",
            "trading_days": ["2026-09-15", "2026-09-16"], "run_times": ["18:02:00"],
            "window_start": "18:00:00", "window_end": "19:00:00",
            "freeze_time": "19:00:00", "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1, "timezone": "Asia/Shanghai",
        },
        "symbols": ["600519.SH", "000001.SZ"],
        "model_grant_id": "paper-model@1", "model_grant_version": 1,
        "model_account_id": "paper-model-account", "model_name": "pinned-model",
        "model_provider_id": "verified-local-provider",
        "data_binding_id": "market-data-binding@1", "clock_binding_id": "clock-binding@1",
    }


def _raw(body=None):
    return json.dumps(body or _body(), ensure_ascii=True, separators=(",", ":")).encode()


def _c16_configuration():
    from aq_next.paper_account_config import expected_binding_digests

    body = {
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "a" * 64,
        "calendar_id": "SSE-2026",
        "calendar_digest": "b" * 64,
        "schedule_id": "intraday-open",
        "schedule_version": 1,
        "schedule": {
            "schedule_id": "intraday-open",
            "version": 1,
            "calendar_id": "SSE-2026",
            "trading_days": ["2026-09-15", "2026-09-16"],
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
    body["policy_digest"], body["calendar_digest"] = expected_binding_digests(
        policy_id=body["policy_id"],
        symbols=body["symbols"],
        calendar_id=body["calendar_id"],
        trading_days=body["schedule"]["trading_days"],
    )
    return body


def _prepare_c16(profile, *, configure=True, assemble=True, config_request=None):
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application

    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    # Keep this publisher-owner fixture intentionally unpublished so it can
    # prove first publication and no-clobber behavior independently of the
    # normal Model-owned post-assembly Bootstrap caller.
    bootstrap._publish_c16_profile_after_assembly = lambda _result: None
    workbench = bootstrap_workbench_for(bootstrap)
    initialized = workbench.execute(
        "initialize_account",
        {"command_key": "profile-publish-init", "initial_cash": "90000.00"},
    )
    assert initialized["status"] == "INITIALIZED"
    configured = None
    assembly = None
    if configure:
        if callable(config_request):
            request = config_request(initialized)
            from aq_next.paper_account_config import save_account_configuration

            configured = save_account_configuration(
                profile,
                profile_lease=lease,
                command_key="profile-publish-config",
                configuration=request,
            )
            if assemble:
                from aq_next.paper_account_assembly import assemble_account_siblings

                assembly = assemble_account_siblings(
                    profile, lease, command_key="profile-publish-assembly",
                )
        else:
            request = _c16_configuration() if config_request is None else config_request
            configured = workbench.execute(
                "configure_account",
                {"command_key": "profile-publish-config", "configuration": request},
            )
        assert configured["status"] == "CONFIGURED"
    if assemble and not callable(config_request):
        assert configured is not None
        assembly = workbench.execute(
            "assemble_account", {"command_key": "profile-publish-assembly"}
        )
        assert assembly["status"] == "ASSEMBLED"
    return bootstrap, lease, configured, assembly


def _profile_file_bytes(profile):
    return {
        path.name: path.read_bytes()
        for path in profile.iterdir()
        if path.is_file() and path.name != ".aq-next-profile.lock"
    }


def test_manifest_is_strict_and_contains_no_self_reported_readiness():
    manifest = parse_paper_profile(_raw())
    assert manifest.schedule.calendar_id == "paper-calendar@1"
    assert manifest.symbols == ("600519.SH", "000001.SZ")
    assert len(manifest.digest) == 64
    assert "ready" not in json.dumps(manifest.body()).lower()
    assert parse_paper_profile(json.dumps(_body(), indent=2).encode()).digest == manifest.digest


@pytest.mark.parametrize("mutation", [
    lambda body: body.update(ready=True),
    lambda body: body.pop("clock_binding_id"),
    lambda body: body["symbols"].append("600519.SH"),
    lambda body: body.update(initial_cash="1e9"),
    lambda body: body["schedule"].update(timezone="UTC"),
    lambda body: body["schedule"].update(trading_days={"2026-09-15": 0, "2026-09-16": 0}),
    lambda body: body["schedule"].update(run_times={"18:02:00": 0}),
    lambda body: body["schedule"].update(schedule_id="相同计划"),
    lambda body: body["schedule"].update(schedule_id=" "),
    lambda body: body.update(symbols=[f"{index:06d}.SH" for index in range(129)]),
])
def test_unknown_missing_or_invalid_fields_fail_closed(mutation):
    body = copy.deepcopy(_body())
    mutation(body)
    with pytest.raises(PaperProfileError):
        parse_paper_profile(_raw(body))


def test_duplicate_json_key_is_rejected():
    raw = _raw()[:-1] + b',"profile_id":"other"}'
    with pytest.raises(PaperProfileError) as failure:
        parse_paper_profile(raw)
    assert failure.value.code == "PAPER_PROFILE_DUPLICATE_KEY"


def test_load_requires_exact_leased_profile_and_rejects_linked_file(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    path = profile / "paper-profile.json"
    body = _body()
    body["profile_binding"] = profile_binding(profile)
    path.write_bytes(_raw(body))
    assert load_paper_profile(lease).profile_id == "paper-default@1"
    path.unlink()
    target = tmp_path / "outside.json"
    target.write_bytes(_raw())
    try:
        path.symlink_to(target)
    except OSError as exc:
        pytest.fail(f"required link fixture unavailable: {exc}")
    with pytest.raises(PaperProfileError) as failure:
        load_paper_profile(lease)
    assert failure.value.code == "PAPER_PROFILE_PATH_UNTRUSTED"
    lease.close()


def test_manifest_cannot_be_copied_to_another_profile(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"
    first_lease = ProfileLease.acquire(first)
    second_lease = ProfileLease.acquire(second)
    body = _body()
    body["profile_binding"] = profile_binding(first)
    raw = _raw(body)
    (first / "paper-profile.json").write_bytes(raw)
    (second / "paper-profile.json").write_bytes(raw)
    assert load_paper_profile(first_lease).profile_binding == body["profile_binding"]
    with pytest.raises(PaperProfileError) as failure:
        load_paper_profile(second_lease)
    assert failure.value.code == "PAPER_PROFILE_BINDING_MISMATCH"
    first_lease.close()
    second_lease.close()


def test_reentrant_close_during_parse_is_rejected_and_lease_remains_owned(tmp_path, monkeypatch):
    import aq_next.paper_profile as paper_profile

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    body = _body()
    body["profile_binding"] = profile_binding(profile)
    (profile / "paper-profile.json").write_bytes(_raw(body))
    original = paper_profile.parse_paper_profile

    def close_during_parse(raw):
        with pytest.raises(ProfileLeaseError) as failure:
            lease.close()
        assert failure.value.code == "PROFILE_LEASE_BUSY"
        return original(raw)

    monkeypatch.setattr(paper_profile, "parse_paper_profile", close_during_parse)
    assert load_paper_profile(lease).account_id == "paper-account@1"
    lease.assert_owner()
    lease.close()


def test_c16_publisher_adds_only_manifest_then_reuses_exact_bytes(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease, configured, _assembly = _prepare_c16(profile)
    try:
        before = _profile_file_bytes(profile)
        publication = publish_c16_paper_profile_manifest(lease)
        after_first = _profile_file_bytes(profile)
        manifest_path = profile / "paper-profile.json"
        raw = manifest_path.read_bytes()
        assert publication.outcome == "PUBLISHED"
        assert publication.manifest.profile_id == configured["account_id"]
        assert publication.manifest.account_id == configured["account_id"]
        assert publication.artifact_sha256 == hashlib.sha256(raw).hexdigest()
        assert set(after_first) == set(before) | {"paper-profile.json"}
        assert {name: after_first[name] for name in before} == before

        # A valid legacy profile ID remains its identity; publication is a
        # read-only reuse and hashes the exact existing artifact bytes.
        existing_body = publication.manifest.body()
        existing_body["profile_id"] = "legacy-c16-profile"
        legacy_raw = _raw(existing_body)
        manifest_path.write_bytes(legacy_raw)
        before_reuse = _profile_file_bytes(profile)
        reused = publish_c16_paper_profile_manifest(lease)
        assert reused.outcome == "EXISTING"
        assert reused.manifest.profile_id == "legacy-c16-profile"
        assert reused.artifact_sha256 == hashlib.sha256(legacy_raw).hexdigest()
        assert _profile_file_bytes(profile) == before_reuse
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("schema_version", [3, 4, 5, 6])
def test_c16_publisher_accepts_config3_through_config6_without_rewriting_source(
    tmp_path, monkeypatch, schema_version,
):
    from aq_next import paper_account_config as config

    monkeypatch.setattr(config, "validate_config4_current_bindings", lambda *_a, **_k: None)

    def request_for(initialized):
        account_id = initialized["account_id"]
        initial_cash = initialized["initial_cash"]
        if schema_version == 3:
            return _c16_configuration()
        if schema_version == 4:
            from test_paper_account_config_v4 import _minimal as minimal4

            minimal = minimal4()
        elif schema_version == 5:
            from test_paper_account_config_v5 import _bundle as bundle5
            from test_paper_account_config_v5 import _minimal as minimal5

            minimal = minimal5(bundle=bundle5())
        else:
            from test_paper_account_config_v6_static import _derive6

            return _derive6(account_id=account_id, initial_cash=initial_cash)
        return config.derive_account_request(
            minimal, account_id=account_id, initial_cash=initial_cash,
        )

    profile = tmp_path / f"profile-config{schema_version}"
    bootstrap, lease, _configured, _assembly = _prepare_c16(
        profile, config_request=request_for,
    )
    try:
        before = _profile_file_bytes(profile)
        source_config = config.inspect_account_configuration(profile)["configuration"]
        expected_schema = {
            3: config.SCHEMA,
            4: config.SCHEMA_V4,
            5: config.SCHEMA_V5,
            6: config.SCHEMA_V6,
        }[schema_version]
        assert source_config["schema"] == expected_schema

        publication = publish_c16_paper_profile_manifest(lease)
        after = _profile_file_bytes(profile)
        manifest_body = publication.manifest.body()

        assert publication.outcome == "PUBLISHED"
        assert publication.manifest.account_id == source_config["account_id"]
        assert set(after) == set(before) | {"paper-profile.json"}
        assert {name: after[name] for name in before} == before
        assert after["paper-account-config.json"] == before["paper-account-config.json"]
        assert not {
            "research_team_role_spec_version",
            "minute_bar_source_provider_contract_ids",
            "team_role_routes",
            "execution_bundle",
            "phase_execution_binding",
        } & set(manifest_body)

        if schema_version == 6:
            reread = config.inspect_account_configuration(profile)["configuration"]
            assert reread == source_config
            assert reread["team_role_routes"] == source_config["team_role_routes"]
            assert reread["execution_bundle"] == source_config["execution_bundle"]
            assert reread["phase_execution_binding"] == source_config["phase_execution_binding"]
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("damage", ["malformed", "conflicting"])
def test_c16_publisher_refuses_malformed_or_conflicting_manifest_without_repair(
    tmp_path, damage
):
    profile = tmp_path / "profile"
    bootstrap, lease, _configured, _assembly = _prepare_c16(profile)
    try:
        publication = publish_c16_paper_profile_manifest(lease)
        path = profile / "paper-profile.json"
        if damage == "malformed":
            rejected = b"{not-json"
        else:
            body = publication.manifest.body()
            body["strategy_version"] = "other-strategy@1"
            rejected = _raw(body)
        path.write_bytes(rejected)
        protected_before = {
            name: data
            for name, data in _profile_file_bytes(profile).items()
            if name != path.name
        }
        with pytest.raises(PaperProfileError):
            publish_c16_paper_profile_manifest(lease)
        assert path.read_bytes() == rejected
        assert {
            name: data
            for name, data in _profile_file_bytes(profile).items()
            if name != path.name
        } == protected_before
    finally:
        bootstrap.close()
        lease.close()


def test_c16_publisher_requires_configuration_and_assembly_without_mutation(tmp_path):
    profile = tmp_path / "profile"
    bootstrap, lease, _configured, _assembly = _prepare_c16(profile, assemble=False)
    try:
        protected_before = _profile_file_bytes(profile)
        with pytest.raises(PaperProfileError) as failure:
            publish_c16_paper_profile_manifest(lease)
        assert failure.value.code == "PAPER_PROFILE_ASSEMBLY_MISSING"
        assert _profile_file_bytes(profile) == protected_before
        assert not (profile / "paper-profile.json").exists()
    finally:
        bootstrap.close()
        lease.close()


def test_c16_publisher_rejects_missing_ledger_or_configuration_without_mutation(tmp_path):
    empty_profile = tmp_path / "empty-profile"
    empty_profile.mkdir()
    empty_lease = ProfileLease.acquire(empty_profile)
    try:
        before = _profile_file_bytes(empty_profile)
        with pytest.raises(PaperProfileError) as failure:
            publish_c16_paper_profile_manifest(empty_lease)
        assert failure.value.code == "PAPER_PROFILE_ACCOUNT_NOT_INITIALIZED"
        assert _profile_file_bytes(empty_profile) == before
    finally:
        empty_lease.close()

    profile = tmp_path / "missing-config-profile"
    bootstrap, lease, _configured, _assembly = _prepare_c16(
        profile, configure=False, assemble=False
    )
    try:
        ledger_before = (profile / "paper.sqlite3").read_bytes()
        with pytest.raises(PaperProfileError) as failure:
            publish_c16_paper_profile_manifest(lease)
        assert failure.value.code == "PAPER_PROFILE_CONFIGURATION_MISSING"
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
        assert not (profile / "paper-profile.json").exists()
    finally:
        bootstrap.close()
        lease.close()


def test_c16_publisher_blocks_pending_restore_marker_without_mutation(tmp_path, monkeypatch):
    from aq_next.persistence import profile_restore_stage

    profile = tmp_path / "profile"
    bootstrap, lease, _configured, _assembly = _prepare_c16(profile)
    monkeypatch.setattr(
        profile_restore_stage, "verify_restore_pending_marker", lambda _root: "PENDING"
    )
    try:
        before = _profile_file_bytes(profile)
        with pytest.raises(PaperProfileError) as failure:
            publish_c16_paper_profile_manifest(lease)
        assert failure.value.code == "PAPER_PROFILE_RESTORE_MARKER_BLOCKED"
        assert _profile_file_bytes(profile) == before
    finally:
        bootstrap.close()
        lease.close()


def test_c16_publisher_does_not_replace_manifest_that_appears_at_commit(tmp_path, monkeypatch):
    import aq_next.paper_profile as paper_profile

    profile = tmp_path / "profile"
    bootstrap, lease, _configured, _assembly = _prepare_c16(profile)
    path = profile / "paper-profile.json"
    concurrent_bytes = b"concurrent publisher owns this path"
    original_rename = paper_profile._rename_profile_file_without_replace

    def concurrent_publish(source, destination):
        assert destination == path
        path.write_bytes(concurrent_bytes)
        return original_rename(source, destination)

    monkeypatch.setattr(
        paper_profile, "_rename_profile_file_without_replace", concurrent_publish
    )
    try:
        with pytest.raises(PaperProfileError) as failure:
            publish_c16_paper_profile_manifest(lease)
        assert failure.value.code == "PAPER_PROFILE_ALREADY_EXISTS"
        assert path.read_bytes() == concurrent_bytes
        assert (profile / "paper.sqlite3").is_file()
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize(
    "changed_source", ["paper-account-config.json", "paper-account-assembly.json"]
)
def test_c16_publisher_rolls_back_own_manifest_if_source_changes_after_commit(
    tmp_path, monkeypatch, changed_source
):
    import aq_next.paper_profile as paper_profile

    profile = tmp_path / "profile"
    bootstrap, lease, _configured, _assembly = _prepare_c16(profile)
    ledger_before = (profile / "paper.sqlite3").read_bytes()
    original_write = paper_profile._write_profile_manifest_without_replace

    def write_then_change_source(root, payload):
        committed = original_write(root, payload)
        (root / changed_source).write_bytes(b"changed after owner validation")
        return committed

    monkeypatch.setattr(
        paper_profile, "_write_profile_manifest_without_replace", write_then_change_source
    )
    try:
        with pytest.raises(PaperProfileError):
            publish_c16_paper_profile_manifest(lease)
        assert not (profile / "paper-profile.json").exists()
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
    finally:
        bootstrap.close()
        lease.close()
