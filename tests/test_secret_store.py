import os
import json
import subprocess
import sys

import pytest

from aq_next.persistence import profile_lease
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.settings import LLMSettingsStore
from aq_next.providers import secret_store
from aq_next.providers.secret_store import SecretStorageError


def _write_profile_file(profile_lease, path, raw):
    with profile_lease.commit_operation():
        profile_lease.assert_store_path(path).write_bytes(raw)


def test_atomic_write_replaces_bound_leaf_and_advances_credential_revision(
    tmp_path, isolated_profile_lease_factory
):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    target = profile_lease.assert_store_path(tmp_path / "settings.json")

    secret_store.atomic_write(target, b'{"generation":1}', profile_lease=profile_lease)
    assert secret_store._credential_revision(profile_lease) == 1
    secret_store.atomic_write(target, b'{"generation":2}', profile_lease=profile_lease)
    assert secret_store._credential_revision(profile_lease) == 2
    assert target.read_bytes() == b'{"generation":2}'


def test_atomic_write_post_replace_exception_invalidates_credential_binding(
    tmp_path, isolated_profile_lease_factory, monkeypatch
):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    target = profile_lease.assert_store_path(tmp_path / "settings.json")
    secret_store.atomic_write(target, b'{"generation":1}', profile_lease=profile_lease)
    revision_before = secret_store._credential_revision(profile_lease)
    settings = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
    binding_before = settings._credential_binding_identity()
    original = secret_store._atomic_write

    def replace_then_raise(path, raw, *, profile_lease):
        original(path, raw, profile_lease=profile_lease)
        raise OSError("injected post-replace failure")

    monkeypatch.setattr(secret_store, "_atomic_write", replace_then_raise)
    with pytest.raises(OSError, match="injected post-replace failure"):
        secret_store.atomic_write(
            target, b'{"generation":2}', profile_lease=profile_lease
        )

    assert secret_store._credential_revision(profile_lease) == revision_before + 1
    assert target.read_bytes() == b'{"generation":2}'
    assert settings._credential_binding_identity() != binding_before


@pytest.mark.skipif(os.name != "nt", reason="Windows replacement-attempt boundary")
def test_atomic_write_pre_replace_exception_keeps_credential_revision(
    tmp_path, isolated_profile_lease_factory, monkeypatch
):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    target = profile_lease.assert_store_path(tmp_path / "settings.json")
    secret_store.atomic_write(target, b'{"generation":1}', profile_lease=profile_lease)
    revision_before = secret_store._credential_revision(profile_lease)

    def fail_before_replacement(path, raw, *, profile_lease):
        raise OSError("injected before replacement attempt")

    monkeypatch.setattr(secret_store, "_atomic_write", fail_before_replacement)
    with pytest.raises(OSError, match="injected before replacement attempt"):
        secret_store.atomic_write(
            target, b'{"generation":2}', profile_lease=profile_lease
        )

    assert secret_store._credential_revision(profile_lease) == revision_before
    assert target.read_bytes() == b'{"generation":1}'


@pytest.mark.skipif(os.name != "nt", reason="Windows post-ReplaceFile recovery boundary")
def test_atomic_write_exception_inside_replace_invalidates_and_blocks_lease(
    tmp_path, isolated_profile_lease_factory, monkeypatch
):
    lease = isolated_profile_lease_factory(tmp_path)
    target = lease.assert_store_path(tmp_path / "settings.json")
    secret_store.atomic_write(target, b'{"generation":1}', profile_lease=lease)
    revision_before = secret_store._credential_revision(lease)
    original_replace = profile_lease._windows_replace_file

    def replace_then_raise(replaced_path, replacement_path, backup_path):
        original_replace(replaced_path, replacement_path, backup_path)
        raise OSError("injected after native replacement")

    monkeypatch.setattr(
        profile_lease, "_windows_replace_file", replace_then_raise
    )
    with pytest.raises(ProfileLeaseError):
        secret_store.atomic_write(
            target, b'{"generation":2}', profile_lease=lease
        )

    assert secret_store._credential_revision(lease) == revision_before + 1
    assert target.read_bytes() == b'{"generation":2}'
    with pytest.raises(ProfileLeaseError) as recovery_blocked:
        LLMSettingsStore(tmp_path, profile_lease=lease)._credential_binding_identity()
    assert recovery_blocked.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
    journal_path = next(tmp_path.glob(".aqn-store-recovery-*.json"))
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert (tmp_path / journal["expected_pin"]).read_bytes() == b'{"generation":1}'
    assert (tmp_path / journal["staged_pin"]).read_bytes() == b'{"generation":2}'
    assert (tmp_path / journal["displaced_backup"]).read_bytes() == b'{"generation":1}'
    lease.close()
    reopened_lease = ProfileLease.acquire(tmp_path)
    try:
        with pytest.raises(ProfileLeaseError) as reopened_blocked:
            reopened_lease.assert_store_path(tmp_path / "settings.json")
        assert reopened_blocked.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
        with pytest.raises(ProfileLeaseError):
            LLMSettingsStore(tmp_path, profile_lease=reopened_lease).save(
                {"base_url": "https://must-remain-blocked.invalid/v1"}
            )
    finally:
        reopened_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows process-interruption recovery boundary")
def test_atomic_write_process_exit_after_replace_keeps_recovery_journal(tmp_path):
    target = tmp_path / "settings.json"
    target.write_bytes(b'{"generation":1}')
    child = r'''
import os
import sys
from pathlib import Path
from aq_next.persistence import profile_lease
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import atomic_write

root = Path(sys.argv[1])
lease = ProfileLease.acquire(root)
target = lease.assert_store_path(root / "settings.json")
original_replace = profile_lease._windows_replace_file

def replace_then_exit(*args):
    original_replace(*args)
    os._exit(73)

profile_lease._windows_replace_file = replace_then_exit
atomic_write(target, b'{"generation":2}', profile_lease=lease)
os._exit(74)
'''
    result = subprocess.run(
        [sys.executable, "-c", child, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 73, result.stdout + result.stderr
    assert target.read_bytes() == b'{"generation":2}'
    journal_path = next(tmp_path.glob(".aqn-store-recovery-*.json"))
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    assert (tmp_path / journal["expected_pin"]).read_bytes() == b'{"generation":1}'
    assert (tmp_path / journal["staged_pin"]).read_bytes() == b'{"generation":2}'
    assert (tmp_path / journal["displaced_backup"]).read_bytes() == b'{"generation":1}'

    reopened_lease = ProfileLease.acquire(tmp_path)
    try:
        with pytest.raises(ProfileLeaseError) as blocked:
            reopened_lease.assert_store_path(target)
        assert blocked.value.code == "PROFILE_STORE_RECOVERY_REQUIRED"
        with pytest.raises(ProfileLeaseError):
            LLMSettingsStore(tmp_path, profile_lease=reopened_lease).save(
                {"base_url": "https://must-remain-blocked.invalid/v1"}
            )
    finally:
        reopened_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_dpapi_round_trip_clear_and_corruption(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
    store.save({"api_key": "isolated-test-key-947"})
    assert b"isolated-test-key-947" not in store.secrets_path.read_bytes()
    assert store.api_key() == "isolated-test-key-947"
    assert LLMSettingsStore(tmp_path, profile_lease=profile_lease).api_key() == "isolated-test-key-947"
    store.save({"api_key": ""})
    assert store.api_key() == "isolated-test-key-947"
    store.save({"api_key": "", "clear_api_key": True})
    assert store.api_key() == ""
    raw = store.secrets_path.read_bytes()
    _write_profile_file(profile_lease, store.secrets_path, raw[:-8] + b"corrupt!")
    with pytest.raises(SecretStorageError):
        store.api_key()
    assert store.public_config()["api_key_set"] is False


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_legacy_secret_never_imported_and_clear_does_not_resurrect(tmp_path, isolated_profile_lease_factory):
    legacy = tmp_path / "secrets.json"
    profile_lease = isolated_profile_lease_factory(tmp_path)
    _write_profile_file(profile_lease, legacy, b'{"openai_compatible_api_key":"legacy-test-key"}')
    original = legacy.read_bytes()
    store = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
    with pytest.raises(SecretStorageError, match="LEGACY_SECRET_REENTRY_REQUIRED"):
        store.api_key()
    assert store.public_config()["secret_status"] == "LEGACY_SECRET_REENTRY_REQUIRED"
    store.save({"api_key": "", "clear_api_key": True})
    assert store.api_key() == ""
    assert not legacy.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_concurrent_endpoint_secret_pairs_are_bound_to_one_generation(tmp_path, isolated_profile_lease_factory):
    from concurrent.futures import ThreadPoolExecutor
    profile_lease = isolated_profile_lease_factory(tmp_path)
    def update(index):
        store = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
        store.save({"base_url": f"https://server-{index}.invalid/v1", "api_key": f"key-{index}"})
        config, key = store.connection_settings()
        assert config.base_url == f"https://server-{key.removeprefix('key-')}.invalid/v1"
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(update, range(20)))
    # The public cache cannot redirect a credential bound in the protected file.
    store = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
    config, key = store.connection_settings()
    _write_profile_file(profile_lease, store.settings_path, b'{"base_url":"https://wrong.invalid"}')
    assert store.connection_settings() == (config, key)


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_first_credential_cannot_promote_unprotected_endpoint(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b'{"base_url":"https://attacker.invalid/v1"}')
    store.save({"api_key": "new-test-key"})
    config, key = store.connection_settings()
    assert config.provider_type == "offline-demo"
    assert "attacker" not in config.base_url
    assert key == "new-test-key"


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_corrupt_legacy_cache_allows_explicit_safe_reentry(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = LLMSettingsStore(tmp_path, profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b'{broken')
    _write_profile_file(profile_lease, store.secret_store.legacy, b'legacy-plaintext')
    assert store.public_config()["api_key_set"] is False
    store.save({"base_url": "http://127.0.0.1:1/v1", "api_key": "reentered-test-key"})
    assert store.connection_settings()[0].base_url == "http://127.0.0.1:1/v1"
    assert not store.secret_store.legacy.exists()
