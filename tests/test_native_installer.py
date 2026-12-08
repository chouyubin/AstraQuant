"""Synthetic package checks for the native Setup installation owner."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import ctypes
import shutil
from types import SimpleNamespace

import pytest

from aq_next import native_installer as installer


EXECUTABLE = installer.EXECUTABLE
MANIFEST = installer.MANIFEST
LICENSE = installer.LICENSE
ENVIRONMENT = installer.ENVIRONMENT


def _write_package(
    directory: Path,
    *,
    build_id: str,
    git_head: str,
    executable_bytes: bytes | None = None,
    environment_bytes: bytes | None = None,
) -> dict[str, str]:
    directory.mkdir(parents=True)
    executable_bytes = executable_bytes or (b"MZ synthetic package executable " + build_id.encode())
    license_bytes = b"synthetic license companion"
    executable_hash = hashlib.sha256(executable_bytes).hexdigest()
    license_hash = hashlib.sha256(license_bytes).hexdigest()
    (directory / EXECUTABLE).write_bytes(executable_bytes)
    (directory / LICENSE).write_bytes(license_bytes)
    if environment_bytes is not None:
        (directory / ENVIRONMENT).write_bytes(environment_bytes)
    manifest = {
        "build_id": build_id,
        "executable": EXECUTABLE,
        "sha256": executable_hash,
        "git_head": git_head,
        "source_origin": "WORKSPACE",
        "source_manifest_sha256": "1" * 64,
        "release_manifest_sha256": "2" * 64,
        "companions": [{
            "path": LICENSE,
            "source_path": "vendor/TRADINGAGENTS-LICENSE",
            "sha256": license_hash,
        }],
    }
    manifest_bytes = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    (directory / MANIFEST).write_bytes(manifest_bytes)
    return {
        "expected_build_id": build_id,
        "expected_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "expected_executable_sha256": executable_hash,
        "expected_license_sha256": license_hash,
        "expected_environment_sha256": (
            hashlib.sha256(environment_bytes).hexdigest()
            if environment_bytes is not None else installer.ENVIRONMENT_ABSENT
        ),
    }


def _write_old_install(directory: Path, *, build_id: str, git_head: str) -> dict[str, str]:
    directory.mkdir(parents=True)
    executable_bytes = b"MZ previous installed build " + build_id.encode()
    executable_hash = hashlib.sha256(executable_bytes).hexdigest()
    (directory / EXECUTABLE).write_bytes(executable_bytes)
    manifest = {
        "build_id": build_id,
        "executable": EXECUTABLE,
        "sha256": executable_hash,
        "git_head": git_head,
    }
    manifest_bytes = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    (directory / MANIFEST).write_bytes(manifest_bytes)
    return {
        "build_id": build_id,
        "executable_sha256": executable_hash,
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
    }


def _install(package: Path, target: Path, expected: dict[str, str]) -> dict:
    return installer.install_package(package, target, **expected)


def test_package_validation_returns_exact_companion_environment_and_preset_identity(tmp_path):
    package = tmp_path / "package"
    expected = _write_package(
        package, build_id="new-build", git_head="a" * 40,
        environment_bytes=b"fixture-package==3.2\n",
    )

    identity = installer.validate_package(package, **expected)

    assert identity == {
        "build_id": "new-build",
        "git_head": "a" * 40,
        "manifest_sha256": expected["expected_manifest_sha256"],
        "executable_sha256": expected["expected_executable_sha256"],
        "companions": [{"path": LICENSE, "sha256": expected["expected_license_sha256"]}],
        "environment_sha256": expected["expected_environment_sha256"],
    }


def test_unbound_environment_is_rejected_before_install_directory_creation(tmp_path):
    package = tmp_path / "package"
    expected = _write_package(
        package, build_id="env-present", git_head="b" * 40,
        environment_bytes=b"not-bound-as-absent\n",
    )
    expected["expected_environment_sha256"] = installer.ENVIRONMENT_ABSENT
    target = tmp_path / "new-install"

    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)

    assert caught.value.code == "INSTALL_PACKAGE_HASH_MISMATCH"
    assert not target.exists()


def test_unknown_existing_target_is_left_untouched(tmp_path):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="fresh-build", git_head="c" * 40)
    target = tmp_path / "unknown-install"
    target.mkdir()
    marker = target / "user-file.bin"
    marker.write_bytes(b"preserve unknown directory")

    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)

    assert caught.value.code == "INSTALL_TARGET_EXISTS_UNKNOWN"
    assert caught.value.target_reason == "PACKAGE_FILES_MISSING"
    assert marker.read_bytes() == b"preserve unknown directory"
    assert not list(tmp_path.glob(".unknown-install.upgrade-*"))


@pytest.mark.parametrize("existing_empty", [False, True], ids=["new-path", "existing-empty"])
def test_fresh_native_install_writes_bounded_identity_receipt(tmp_path, existing_empty):
    package = tmp_path / "package"
    expected = _write_package(
        package, build_id="fresh-build", git_head="c" * 40,
        environment_bytes=b"safe-fixture==1.0\n",
    )
    target = tmp_path / "install"
    if existing_empty:
        target.mkdir()

    identity = _install(package, target, expected)
    receipt = json.loads((target / installer.RECEIPT).read_text(encoding="utf-8"))

    assert identity["install_mode"] == "FRESH"
    assert identity["environment_sha256"] == expected["expected_environment_sha256"]
    assert receipt["build_id"] == "fresh-build"
    assert receipt["git_head"] == "c" * 40
    assert receipt["manifest_sha256"] == expected["expected_manifest_sha256"]
    assert receipt["environment_sha256"] == expected["expected_environment_sha256"]
    assert receipt["companions"] == [{
        "path": LICENSE,
        "sha256": expected["expected_license_sha256"],
    }]
    assert receipt["user_paper_uat"] == "NOT_READY"
    assert "upgrade" not in receipt
    assert not list(tmp_path.glob(".install.empty-*"))
    assert (target / ENVIRONMENT).read_bytes() == b"safe-fixture==1.0\n"


def test_fresh_failure_stays_staged_and_publish_never_clobbers_unknown_target(
    tmp_path, monkeypatch,
):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="fresh-recovery", git_head="d" * 40)
    target = tmp_path / "install"
    original_copy = installer._copy_exclusive

    def fail_license_copy(source, destination, expected_sha256, *, stage):
        if destination.name == LICENSE:
            raise installer.NativeInstallError("INSTALL_IO_FAILED", stage)
        return original_copy(source, destination, expected_sha256, stage=stage)

    monkeypatch.setattr(installer, "_copy_exclusive", fail_license_copy)
    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)

    assert caught.value.code == "INSTALL_IO_FAILED"
    assert not target.exists()
    failed_stages = list(tmp_path.glob(".install.fresh-*"))
    assert len(failed_stages) == 1
    assert (failed_stages[0] / EXECUTABLE).is_file()
    assert (failed_stages[0] / MANIFEST).is_file()
    assert not (failed_stages[0] / LICENSE).exists()

    monkeypatch.setattr(installer, "_copy_exclusive", original_copy)
    recovered = _install(package, target, expected)
    receipt = json.loads((target / installer.RECEIPT).read_text(encoding="utf-8"))
    assert recovered["install_mode"] == "FRESH"
    assert recovered["build_id"] == expected["expected_build_id"]
    assert recovered["manifest_sha256"] == expected["expected_manifest_sha256"]
    assert receipt["build_id"] == expected["expected_build_id"]
    assert receipt["manifest_sha256"] == expected["expected_manifest_sha256"]
    assert failed_stages[0].is_dir()
    assert not (failed_stages[0] / LICENSE).exists()

    raced_target = tmp_path / "raced-install"
    marker_bytes = b"preserve pre-existing user file"
    original_rename = installer._rename_no_clobber
    injected = False

    def occupy_target_before_publish(source, destination, *, stage):
        nonlocal injected
        if destination == raced_target and stage == "FRESH_COPY" and not injected:
            injected = True
            raced_target.mkdir()
            (raced_target / "user-file.bin").write_bytes(marker_bytes)
        return original_rename(source, destination, stage=stage)

    monkeypatch.setattr(installer, "_rename_no_clobber", occupy_target_before_publish)
    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, raced_target, expected)

    assert injected
    assert caught.value.code == "INSTALL_TARGET_CHANGED"
    assert (raced_target / "user-file.bin").read_bytes() == marker_bytes
    assert len(list(tmp_path.glob(".raced-install.fresh-*"))) == 1


@pytest.mark.parametrize("failure_point", ["copy", "before-move", "during-move", "publish", "new-occupant"])
def test_existing_empty_target_preserves_original_on_failure(tmp_path, monkeypatch, failure_point):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="fresh-build", git_head="e" * 40)
    target = tmp_path / "install"
    target.mkdir()
    original_identity = target.stat()
    original_copy = installer._copy_exclusive
    original_rename = installer._rename_no_clobber

    def copy(source, destination, expected_hash, *, stage):
        if destination.name == LICENSE:
            if failure_point == "copy":
                raise installer.NativeInstallError("INSTALL_IO_FAILED", stage)
            if failure_point == "before-move":
                (target / "user-file.bin").write_bytes(b"new user file")
        return original_copy(source, destination, expected_hash, stage=stage)

    def rename(source, destination, *, stage):
        if failure_point == "during-move" and source == target:
            (target / "user-file.bin").write_bytes(b"new user file")
        if source.name.startswith(".install.fresh-") and destination == target:
            if failure_point == "publish":
                raise installer.NativeInstallError("INSTALL_SWAP_FAILED", stage)
            if failure_point == "new-occupant":
                target.mkdir()
                (target / "user-file.bin").write_bytes(b"new user file")
        return original_rename(source, destination, stage=stage)

    monkeypatch.setattr(installer, "_copy_exclusive", copy)
    monkeypatch.setattr(installer, "_rename_no_clobber", rename)
    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)
    assert target.is_dir() and not (target / installer.RECEIPT).exists()
    retained = list(tmp_path.glob(".install.empty-*"))
    if failure_point == "new-occupant":
        original, = retained
        assert caught.value.rollback_state == "RESTORE_REQUIRED"
        assert not list(original.iterdir())
    else:
        assert not retained
        original = target
    assert (original.stat().st_dev, original.stat().st_ino) == (original_identity.st_dev, original_identity.st_ino)
    if failure_point in {"before-move", "during-move", "new-occupant"}:
        assert (target / "user-file.bin").read_bytes() == b"new user file"
    else:
        assert not list(target.iterdir())
    assert len(list(tmp_path.glob(".install.fresh-*"))) == 1


@pytest.mark.parametrize(("damaged_file", "reason"), [
    (MANIFEST, "MANIFEST_INVALID"),
    (EXECUTABLE, "EXECUTABLE_HASH_MISMATCH"),
])
def test_unknown_existing_target_support_explains_failed_file_without_exposing_selected_path(
    tmp_path, damaged_file, reason,
):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="fresh-build", git_head="c" * 40)
    target = tmp_path / "existing-install"
    _write_old_install(target, build_id="prior-build", git_head="d" * 40)
    contents = b"invalid manifest" if damaged_file == MANIFEST else b"MZdifferent executable"
    (target / damaged_file).write_bytes(contents)
    support_file = package / "install-support.txt"
    args = [
        "--package-directory", str(package), "--install-directory", str(target),
        "--support-result-file", str(support_file),
    ]
    for name, value in expected.items():
        args.extend(("--" + name.replace("_", "-"), value))
    assert installer.internal_main(args) == 1
    support = support_file.read_text(encoding="ascii")
    assert f"target_reason={reason}\n" in support
    assert str(target) not in support
    assert (target / damaged_file).read_bytes() == contents


def test_internal_entry_emits_fixed_size_support_identity_without_environment_contents(tmp_path):
    package = tmp_path / "package"
    environment_bytes = b"private-fixture-package==1.0\n"
    expected = _write_package(
        package, build_id="support-build", git_head="c" * 40,
        environment_bytes=environment_bytes,
    )
    target = tmp_path / "install"
    support = package / ".aqn-native-install-support.txt"
    arguments = [
        "--package-directory", str(package),
        "--install-directory", str(target),
        "--expected-build-id", expected["expected_build_id"],
        "--expected-manifest-sha256", expected["expected_manifest_sha256"],
        "--expected-executable-sha256", expected["expected_executable_sha256"],
        "--expected-license-sha256", expected["expected_license_sha256"],
        "--expected-environment-sha256", expected["expected_environment_sha256"],
        "--support-result-file", str(support),
    ]

    result = installer.internal_main(arguments)
    receipt = support.read_bytes()

    assert result == 0
    assert len(receipt) <= 3072
    assert b"schema=AQN-NATIVE-INSTALL-SUPPORT/1" in receipt
    assert b"status=SUCCEEDED" in receipt
    assert f"build_id={expected['expected_build_id']}".encode() in receipt
    assert f"environment_sha256={expected['expected_environment_sha256']}".encode() in receipt
    assert environment_bytes not in receipt
    assert "private-fixture-package" not in receipt.decode("ascii")


def test_package_hardlink_is_rejected_before_install_directory_creation(tmp_path):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="linked-build", git_head="d" * 40)
    os.link(package / EXECUTABLE, package / "extra-link")
    target = tmp_path / "new-install"

    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)

    assert caught.value.code == "INSTALL_PATH_REJECTED"
    assert not target.exists()


@pytest.mark.parametrize("retained_legacy", [False, True])
def test_upgrade_receipt_uses_new_git_head_and_actual_retained_rollback(tmp_path, monkeypatch, retained_legacy):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="new-build", git_head="e" * 40)
    target = tmp_path / "install"
    old_identity = _write_old_install(target, build_id="old-build", git_head="f" * 40)
    profile = {
        "profile_id": "1" * 64,
        "bundle_ref": "profile-backup-12345678-1234-4234-8234-123456789abc",
        "backup_status": "succeeded",
    }
    if retained_legacy:
        retained = tmp_path / ("install.rollback-" + "1" * 32)
        _write_old_install(retained, build_id="previous-rollback", git_head="c" * 40)
        profile["bundle_ref"] = profile["bundle_ref"].replace("profile-backup-", "preassembly-backup-")
        profile["degraded_prepare_reason"] = installer.VERIFIED_PREASSEMBLY_RESEARCH

    def run_helper(command, **kwargs):
        assert command[0].endswith(EXECUTABLE)
        assert command[1] == "--aqn-internal-prepare-upgrade"
        result_file = Path(command[3])
        assert result_file.parent == Path(command[0]).parent
        assert re.fullmatch(r"\.aqn-upgrade-[0-9a-f]{32}\.json", result_file.name)
        result_file.write_text(json.dumps({
            "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1",
            "status": "SUCCEEDED",
            "can_continue": True,
            "profiles": [profile],
        }), encoding="utf-8")
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(installer.subprocess, "run", run_helper)
    monkeypatch.setattr(installer, "_assert_executable_not_running", lambda _path: None)

    support = package / ".aqn-native-install-support.txt"
    arguments = [
        "--package-directory", str(package),
        "--install-directory", str(target),
        "--expected-build-id", expected["expected_build_id"],
        "--expected-manifest-sha256", expected["expected_manifest_sha256"],
        "--expected-executable-sha256", expected["expected_executable_sha256"],
        "--expected-license-sha256", expected["expected_license_sha256"],
        "--expected-environment-sha256", expected["expected_environment_sha256"],
        "--support-result-file", str(support),
    ]
    result = installer.internal_main(arguments)
    receipt = json.loads((target / installer.RECEIPT).read_text(encoding="utf-8"))
    rollback = Path(receipt["upgrade"]["rollback_directory"])
    support_result = support.read_text(encoding="ascii")

    assert result == 0
    assert receipt["git_head"] == "e" * 40
    assert receipt["git_head"] != "f" * 40
    assert receipt["upgrade"]["previous_build_id"] == old_identity["build_id"]
    assert receipt["upgrade"]["previous_sha256"] == old_identity["executable_sha256"]
    assert Path(receipt["upgrade"]["rollback_directory"]) == rollback
    assert rollback.is_dir()
    assert (rollback / EXECUTABLE).read_bytes().startswith(b"MZ previous installed build")
    assert receipt["upgrade"]["pre_upgrade_profiles"] == [
        {key: value for key, value in profile.items() if key != "backup_status"}
    ]
    assert installer._validate_identity_receipt(receipt, target)["git_head"] == "e" * 40
    if retained_legacy:
        assert installer._existing_identity(retained)["build_id"] == "previous-rollback"
    assert support_result.splitlines()[4] == "rollback_state=OLD_RETAINED"
    assert rollback.is_dir()


def test_failed_candidate_swap_restores_old_and_preserves_staged_candidate(tmp_path, monkeypatch):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="new-build", git_head="a" * 40)
    target = tmp_path / "install"
    _write_old_install(target, build_id="old-build", git_head="b" * 40)
    monkeypatch.setattr(installer, "_run_upgrade_prepare", lambda *_args: [])
    monkeypatch.setattr(installer, "_assert_executable_not_running", lambda _path: None)
    original_rename = installer._rename_no_clobber

    def fail_candidate_move(source, destination, *, stage):
        if stage == "SWAP_CANDIDATE" and source.name.startswith(".install.upgrade-"):
            raise installer.NativeInstallError("INSTALL_SWAP_FAILED", stage)
        return original_rename(source, destination, stage=stage)

    monkeypatch.setattr(installer, "_rename_no_clobber", fail_candidate_move)
    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)

    staged = list(tmp_path.glob(".install.upgrade-*"))
    assert caught.value.rollback_state == "RESTORED"
    assert installer._existing_identity(target)["build_id"] == "old-build"
    assert len(staged) == 1
    assert (staged[0] / EXECUTABLE).read_bytes().startswith(b"MZ synthetic package executable")
    assert not list(tmp_path.glob("install.rollback-*"))


def test_unknown_target_occupant_is_never_moved_during_failed_candidate_swap(tmp_path, monkeypatch):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="new-build", git_head="a" * 40)
    target = tmp_path / "install"
    _write_old_install(target, build_id="old-build", git_head="b" * 40)
    monkeypatch.setattr(installer, "_run_upgrade_prepare", lambda *_args: [])
    monkeypatch.setattr(installer, "_assert_executable_not_running", lambda _path: None)
    original_rename = installer._rename_no_clobber

    def occupy_target_before_candidate_move(source, destination, *, stage):
        if stage == "SWAP_CANDIDATE" and source.name.startswith(".install.upgrade-"):
            destination.mkdir()
            (destination / "foreign-marker.txt").write_text("leave in place", encoding="utf-8")
            raise installer.NativeInstallError("INSTALL_SWAP_FAILED", stage)
        return original_rename(source, destination, stage=stage)

    monkeypatch.setattr(installer, "_rename_no_clobber", occupy_target_before_candidate_move)
    with pytest.raises(installer.NativeInstallError) as caught:
        _install(package, target, expected)

    assert caught.value.rollback_state == "RESTORE_REQUIRED"
    assert (target / "foreign-marker.txt").read_text(encoding="utf-8") == "leave in place"
    assert Path(caught.value.rollback_directory).is_dir()
    assert installer._existing_identity(Path(caught.value.rollback_directory))["build_id"] == "old-build"
    assert Path(caught.value.candidate_path).is_dir()


def test_process_enumeration_api_failure_is_not_treated_as_empty(monkeypatch):
    fetch = lambda _handle, _entry: False
    entry = ctypes.c_int(0)
    monkeypatch.setattr(installer.ctypes, "get_last_error", lambda: 18)
    assert installer._process_entry_call(fetch, None, entry, stage="VERIFY_STOPPED") is False

    monkeypatch.setattr(installer.ctypes, "get_last_error", lambda: 5)

    with pytest.raises(installer.NativeInstallError) as caught:
        installer._process_entry_call(fetch, None, entry, stage="VERIFY_STOPPED")

    assert caught.value.code == "INSTALL_PROCESS_INSPECTION_FAILED"
    assert caught.value.stage == "VERIFY_STOPPED"


def test_desktop_dispatches_native_install_before_ui_and_release_manifest_carries_module():
    root = Path(__file__).resolve().parents[1]
    desktop = (root / "src/aq_next/desktop.py").read_text(encoding="utf-8")
    source_manifest = json.loads((root / "packaging/release-sources.json").read_text(encoding="utf-8"))
    native_dispatch = desktop.index('arguments[0] == "--aqn-internal-native-install"')
    upgrade_dispatch = desktop.index('arguments[0] == "--aqn-internal-prepare-upgrade"')
    ui_parser = desktop.index('parser = argparse.ArgumentParser(description="QuantVista desktop")')

    assert native_dispatch < upgrade_dispatch < ui_parser
    assert "src/aq_next/native_installer.py" in source_manifest["paths"]


def _select_frozen_install(target: Path, monkeypatch) -> None:
    monkeypatch.setattr(installer.sys, "frozen", True, raising=False)
    monkeypatch.setattr(installer.sys, "executable", str(target / EXECUTABLE))


def test_installed_identity_cold_reads_are_stable_and_read_only(tmp_path, monkeypatch):
    package = tmp_path / "package"
    expected = _write_package(
        package,
        build_id="identity-build",
        git_head="a" * 40,
        environment_bytes=b"synthetic-dependency==1.0\n",
    )
    target = tmp_path / "install"
    _install(package, target, expected)
    _select_frozen_install(target, monkeypatch)
    receipt_before = (target / installer.RECEIPT).read_bytes()

    first = installer.inspect_installed_candidate_identity(target)
    second = installer.inspect_installed_candidate_identity(target)

    assert first == second
    assert set(first) == {
        "schema", "status", "error_code", "candidate_fingerprint_sha256",
        "installation_instance_fingerprint_sha256", "identity",
        "technical_acceptance", "user_acceptance",
    }
    assert first["schema"] == "AQN-INSTALLED-CANDIDATE-IDENTITY/1"
    assert first["status"] == "IDENTITY_VERIFIED_ONLY"
    assert first["error_code"] == "NONE"
    assert first["identity"]["build_id"] == "identity-build"
    assert first["identity"]["git_head"] == "a" * 40
    assert first["identity"]["environment_sha256"] == expected["expected_environment_sha256"]
    assert first["technical_acceptance"] == "NOT_ESTABLISHED"
    assert first["user_acceptance"] == "NOT_ESTABLISHED"
    assert receipt_before == (target / installer.RECEIPT).read_bytes()


@pytest.mark.parametrize("environment_bytes", [None, b"present-dependency==2.0\n"])
def test_installed_identity_verifies_environment_present_and_absent_branches(
    tmp_path, monkeypatch, environment_bytes
):
    package = tmp_path / "package"
    expected = _write_package(
        package,
        build_id="identity-env-branch",
        git_head="b" * 40,
        environment_bytes=environment_bytes,
    )
    target = tmp_path / "install"
    _install(package, target, expected)
    _select_frozen_install(target, monkeypatch)

    result = installer.inspect_installed_candidate_identity(target)

    assert result["status"] == "IDENTITY_VERIFIED_ONLY"
    assert result["identity"]["environment_sha256"] == expected["expected_environment_sha256"]
    assert (target / ENVIRONMENT).exists() is (environment_bytes is not None)


@pytest.mark.parametrize("mutated_name", [EXECUTABLE, LICENSE, ENVIRONMENT, MANIFEST])
def test_installed_identity_rejects_changed_current_package_bytes(
    tmp_path, monkeypatch, mutated_name
):
    package = tmp_path / "package"
    expected = _write_package(
        package,
        build_id="identity-mutated-file",
        git_head="c" * 40,
        environment_bytes=b"bound-dependency==3.0\n",
    )
    target = tmp_path / "install"
    _install(package, target, expected)
    _select_frozen_install(target, monkeypatch)
    file_path = target / mutated_name
    file_path.write_bytes(file_path.read_bytes() + b"changed")
    receipt_before = (target / installer.RECEIPT).read_bytes()

    result = installer.inspect_installed_candidate_identity(target)

    assert result["status"] == "IDENTITY_UNVERIFIED"
    assert result["error_code"] == "INSTALL_IDENTITY_CONTENT_MISMATCH"
    assert result["candidate_fingerprint_sha256"] is None
    assert result["installation_instance_fingerprint_sha256"] is None
    assert receipt_before == (target / installer.RECEIPT).read_bytes()


def test_installed_identity_rejects_receipt_digest_mismatch_and_legacy_receipt(
    tmp_path, monkeypatch
):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="identity-receipt", git_head="d" * 40)
    target = tmp_path / "install"
    _install(package, target, expected)
    _select_frozen_install(target, monkeypatch)
    receipt_path = target / installer.RECEIPT
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["sha256"] = "0" * 64
    receipt_path.write_text(json.dumps(receipt, sort_keys=True, separators=(",", ":")), encoding="utf-8")

    changed_digest = installer.inspect_installed_candidate_identity(target)
    assert changed_digest["status"] == "IDENTITY_UNVERIFIED"
    assert changed_digest["error_code"] == "INSTALL_IDENTITY_CONTENT_MISMATCH"

    receipt.pop("manifest_sha256")
    receipt_path.write_text(json.dumps(receipt, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    legacy = installer.inspect_installed_candidate_identity(target)
    assert legacy["status"] == "IDENTITY_UNVERIFIED"
    assert legacy["error_code"] == "INSTALL_IDENTITY_RECEIPT_INVALID"


def test_installed_identity_rejects_copied_receipt_path_and_separates_install_instances(
    tmp_path, monkeypatch
):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="identity-instance", git_head="e" * 40)
    original = tmp_path / "original-install"
    _install(package, original, expected)

    copied = tmp_path / "copied-install"
    shutil.copytree(original, copied)
    _select_frozen_install(copied, monkeypatch)
    copied_result = installer.inspect_installed_candidate_identity(copied)
    assert copied_result["status"] == "IDENTITY_UNVERIFIED"
    assert copied_result["error_code"] == "INSTALL_IDENTITY_DIRECTORY_MISMATCH"

    _select_frozen_install(original, monkeypatch)
    original_result = installer.inspect_installed_candidate_identity(original)
    second_install = tmp_path / "second-install"
    _install(package, second_install, expected)
    _select_frozen_install(second_install, monkeypatch)
    second_result = installer.inspect_installed_candidate_identity(second_install)

    assert original_result["status"] == "IDENTITY_VERIFIED_ONLY"
    assert second_result["status"] == "IDENTITY_VERIFIED_ONLY"
    assert original_result["candidate_fingerprint_sha256"] == second_result["candidate_fingerprint_sha256"]
    assert (
        original_result["installation_instance_fingerprint_sha256"]
        != second_result["installation_instance_fingerprint_sha256"]
    )


def test_installed_identity_rejects_non_frozen_and_changed_receipt_changes_instance_hash(
    tmp_path, monkeypatch
):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="identity-context", git_head="f" * 40)
    target = tmp_path / "install"
    _install(package, target, expected)
    monkeypatch.setattr(installer.sys, "frozen", False, raising=False)

    non_frozen = installer.inspect_installed_candidate_identity(target)
    assert non_frozen["status"] == "IDENTITY_UNVERIFIED"
    assert non_frozen["error_code"] == "INSTALL_IDENTITY_NOT_FROZEN"

    monkeypatch.setattr(installer.sys, "frozen", True, raising=False)
    monkeypatch.setattr(installer.sys, "executable", str(target / "other-launcher.exe"))
    other_executable = installer.inspect_installed_candidate_identity(target)
    assert other_executable["status"] == "IDENTITY_UNVERIFIED"
    assert other_executable["error_code"] == "INSTALL_IDENTITY_DIRECTORY_MISMATCH"

    _select_frozen_install(target, monkeypatch)
    original = installer.inspect_installed_candidate_identity(target)
    receipt_path = target / installer.RECEIPT
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["installed_utc"] = "2026-11-16T10:00:00Z"
    receipt_path.write_text(json.dumps(receipt, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    changed_receipt = installer.inspect_installed_candidate_identity(target)

    assert original["status"] == changed_receipt["status"] == "IDENTITY_VERIFIED_ONLY"
    assert original["candidate_fingerprint_sha256"] == changed_receipt["candidate_fingerprint_sha256"]
    assert (
        original["installation_instance_fingerprint_sha256"]
        != changed_receipt["installation_instance_fingerprint_sha256"]
    )


def test_installed_identity_second_directory_recheck_failure_is_finite(
    tmp_path, monkeypatch
):
    package = tmp_path / "package"
    expected = _write_package(package, build_id="identity-recheck", git_head="a" * 40)
    target = tmp_path / "install"
    _install(package, target, expected)
    _select_frozen_install(target, monkeypatch)

    original_validate = installer.validate_package
    original_check_directory = installer._check_directory
    state = {"snapshot_validated": False}

    def validate_then_arm(*args, **kwargs):
        identity = original_validate(*args, **kwargs)
        state["snapshot_validated"] = True
        return identity

    def fail_second_root_check(path, *, stage, missing=False):
        if state["snapshot_validated"] and path == target:
            raise installer.NativeInstallError("INSTALL_PATH_REJECTED", stage)
        return original_check_directory(path, stage=stage, missing=missing)

    monkeypatch.setattr(installer, "validate_package", validate_then_arm)
    monkeypatch.setattr(installer, "_check_directory", fail_second_root_check)

    result = installer.inspect_installed_candidate_identity(target)

    assert state["snapshot_validated"] is True
    assert result["schema"] == "AQN-INSTALLED-CANDIDATE-IDENTITY/1"
    assert result["status"] == "IDENTITY_UNVERIFIED"
    assert result["error_code"] == "INSTALL_IDENTITY_CONTENT_MISMATCH"
    assert result["error_code"] in installer.IDENTITY_ERRORS
    assert result["candidate_fingerprint_sha256"] is None
    assert result["installation_instance_fingerprint_sha256"] is None
    assert result["technical_acceptance"] == "NOT_ESTABLISHED"
    assert result["user_acceptance"] == "NOT_ESTABLISHED"

@pytest.mark.parametrize(("shape", "reason"), [
    ("missing", "PAPER_PROFILE_MANIFEST_MISSING"),
    ("directory", "PAPER_PROFILE_PATH_UNTRUSTED"),
    ("malformed", "PAPER_PROFILE_JSON_INVALID"),
])
def test_upgrade_support_preserves_preassembly_rejection(tmp_path, monkeypatch, shape, reason):
    from aq_next.desktop import _prepare_existing_profiles
    from aq_next.paper_account import initialize_account, inspect_initialized_account
    from aq_next.persistence.profile_lease import ProfileLease

    data_root = tmp_path / "data"
    profile = data_root / "explicit-profile"
    profile.mkdir(parents=True)
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(data_root))
    with ProfileLease.acquire(profile) as lease:
        initialize_account(profile, lease, command_key="setup", initial_cash="100000.00",
                           precommit_guard=lambda: None)
    before = inspect_initialized_account(profile)
    assert before["status"] == "COMPLETE"
    marker = profile / "paper-profile.json"
    if shape == "malformed":
        marker.write_text("{", encoding="utf-8")
    elif shape == "directory":
        marker.mkdir()
    inner = _prepare_existing_profiles([profile])
    assert inner["error_code"] == reason
    assert inner["can_continue"] is False and inner["profiles"] == []
    assert inspect_initialized_account(profile) == before

    package = tmp_path / "package"
    expected = _write_package(package, build_id="new-build", git_head="e" * 40)
    target = tmp_path / "install"
    old = _write_old_install(target, build_id="old-build", git_head="f" * 40)
    def return_receipt(command, **kwargs):
        Path(command[3]).write_text(json.dumps(inner), encoding="utf-8")
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(installer.subprocess, "run", return_receipt)
    support = package / ".aqn-native-install-support.txt"
    args = ["--package-directory", str(package), "--install-directory", str(target),
            "--support-result-file", str(support)]
    for key, value in expected.items():
        args.extend(["--" + key.replace("_", "-"), value])
    assert installer.internal_main(args) == 1
    lines = support.read_text(encoding="ascii").splitlines()
    assert "stage=PRE_UPGRADE_BACKUP" in lines
    assert "error_code=INSTALL_PROFILE_PREPARE_FAILED" in lines
    assert "rollback_state=NOT_STARTED" in lines
    assert f"prepare_reason={reason}" in lines
    assert hashlib.sha256((target / EXECUTABLE).read_bytes()).hexdigest() == old["executable_sha256"]


@pytest.mark.parametrize("overrides", [
    {"error_code": "UNTRUSTED_FREE_TEXT"},
    {"profiles": [{"malformed": True}]},
    {"schema": "unexpected"},
    {"unexpected": "field"},
])
def test_upgrade_support_rejects_unknown_reason_or_invalid_receipt(overrides):
    inner = {"schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
             "can_continue": False, "profiles": [], "error_code": "PAPER_PROFILE_MANIFEST_MISSING"}
    with pytest.raises(installer.NativeInstallError) as caught:
        installer._validate_prepare_receipt({**inner, **overrides})
    assert caught.value.code == "INSTALL_PROFILE_PREPARE_FAILED"
    assert caught.value.prepare_reason is None


@pytest.mark.parametrize(("condition", "child_exit", "reason"), [
    ("ok", 0, None),
    ("layout", 0, "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"),
    ("winerror5", 41, "PROFILE_UPGRADE_RESULT_ACCESS_DENIED"),
    ("collision", 42, "PROFILE_UPGRADE_RESULT_PATH_REJECTED"),
    ("write-io", 43, "PROFILE_UPGRADE_RESULT_WRITE_FAILED"),
])
def test_prepare_helper_exit_becomes_bounded_support(tmp_path, monkeypatch, condition, child_exit, reason):
    import subprocess
    import sys

    package = tmp_path / "package"
    expected = _write_package(package, build_id="current", git_head="9" * 40)
    target = tmp_path / "install"
    old = _write_old_install(target, build_id="previous", git_head="8" * 40)
    profile = tmp_path / "data"
    profile.mkdir()
    if condition == "layout":
        if os.name != "nt":
            pytest.skip("the Windows helper owns preassembly upgrades")
        weixin = profile / "profile" / "personal-weixin"
        weixin.mkdir(parents=True)
        (profile / "profile" / "unrecognized-test-file.secret").write_text("private test data")
        monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(profile))
    real_run = subprocess.run
    runner = """
import os, sys
from pathlib import Path
from aq_next import desktop
condition, executable, *args = sys.argv[1:]
sys.frozen = True
sys.executable = executable
result = Path(args[-1])
if condition == "winerror5":
    original = Path.resolve
    def resolve(self, strict=False):
        if self == Path(executable):
            raise PermissionError(13, "test-only", str(self), 5)
        return original(self, strict=strict)
    Path.resolve = resolve
elif condition == "collision":
    result.write_bytes(b"pre-existing")
elif condition == "write-io":
    original = os.open
    def opened(path, flags, *rest, **kwargs):
        if path == result and flags & os.O_EXCL:
            raise OSError(28, "test-only")
        return original(path, flags, *rest, **kwargs)
    os.open = opened
desktop.main(args)
"""
    def child(command, **kwargs):
        completed = real_run([sys.executable, "-c", runner, condition, *command],
                             capture_output=True, text=True, check=False)
        assert completed.returncode == child_exit, completed.stderr
        assert not completed.stderr and not completed.stdout
        if condition == "collision":
            assert Path(command[-1]).read_bytes() == b"pre-existing"
        return completed

    monkeypatch.setattr(installer.subprocess, "run", child)
    monkeypatch.setattr(installer, "_assert_executable_not_running", lambda _path: None)
    support = package / ".aqn-native-install-support.txt"
    args = ["--package-directory", str(package), "--install-directory", str(target),
            "--support-result-file", str(support)]
    for key, value in expected.items():
        args.extend(["--" + key.replace("_", "-"), value])
    assert installer.internal_main(args) == (1 if reason else 0)
    lines = support.read_text(encoding="ascii").splitlines()
    if condition == "layout":
        assert "prepare_detail=UNKNOWN_PATH" in lines
        assert "unrecognized-test-file.secret" not in "\n".join(lines)
        assert "private test data" not in "\n".join(lines)
    if reason:
        assert "stage=PRE_UPGRADE_BACKUP" in lines
        assert "error_code=INSTALL_PROFILE_PREPARE_FAILED" in lines
        assert "rollback_state=NOT_STARTED" in lines
        assert f"prepare_reason={reason}" in lines
        assert hashlib.sha256((target / EXECUTABLE).read_bytes()).hexdigest() == old["executable_sha256"]
    else:
        assert "status=SUCCEEDED" in lines
        assert not any(line.startswith("prepare_reason=") for line in lines)


@pytest.mark.parametrize("detail", ["C:/private/token.pem", "UNKNOWN_PATH\r\nstatus=SUCCEEDED", ["UNKNOWN_PATH"]])
def test_upgrade_support_omits_untrusted_layout_detail(detail):
    reason = "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"
    inner = {"schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
             "can_continue": False, "profiles": [], "error_code": reason,
             "prepare_detail": detail}
    with pytest.raises(installer.NativeInstallError) as caught:
        installer._validate_prepare_receipt(inner)
    assert caught.value.prepare_reason == reason
    assert caught.value.prepare_detail is None
    payload = installer._support_payload(
        status="FAILED", stage="PRE_UPGRADE_BACKUP", error_code=caught.value.code,
        rollback_state="NOT_STARTED", identity=None, helper_exit_code="1",
        prepare_reason=reason, prepare_detail=detail,
    )
    assert b"prepare_detail=" not in payload
    assert b"prepare_reason=PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED" in payload
