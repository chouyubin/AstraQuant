from __future__ import annotations

from dataclasses import asdict, replace
import ast
import hashlib
import importlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import textwrap
import threading
import time
import uuid

import pytest

from aq_next.paper_account_config import (
    CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
    Config6OwnerGenerationObservation,
    PaperAccountConfigError,
    build_config6_prospective_candidate_v2,
    build_config6_prospective_subject,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.secret_store import SecretStorageError
from aq_next.providers.settings import DEFAULT_LLM_SETTINGS, LLMSettingsStore


ACCOUNT_ID = "paper-account-0123456789"
_CONTROLLED_CIPHER_MARKER = b"CONTROLLED-STAGE11-CREDENTIAL\0"


def _seed() -> dict[str, object]:
    grant_id = "paper-model-grant-" + hashlib.sha256(
        ACCOUNT_ID.encode("utf-8")
    ).hexdigest()[:24]
    return {
        "schema": CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
        "account_id": ACCOUNT_ID,
        "initial_cash_minor": 10_000_000,
        "profile_binding_hash": "a" * 64,
        "profile_lease_instance_nonce": "b" * 64,
        "profile_lease_lifecycle_generation": 3,
        "canonical_choices": {
            "model_name": "mimo-v2.6-pro",
            "max_cash_fraction": "0.20",
            "max_position_lots": 2,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        },
        "public_model_route_projection_digest": "c" * 64,
        "public_model_route_generation": 4,
        "server_defaults": {
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "strategy_version": "paper-default@1",
            "schedule_id": "paper-default-schedule",
            "schedule_version": 2,
            "calendar_id": "CN-TRADE-DAYS-2026",
            "calendar_digest": "d" * 64,
            "trading_days": ["2026-10-14", "2026-10-15"],
            "trusted_clock_display_name": "可信系统时钟",
        },
        "planned_grant_identity": {
            "account_id": ACCOUNT_ID,
            "model_grant_id": grant_id,
            "model_grant_version": 1,
            "model_account_id": ACCOUNT_ID,
        },
        "selected_source_route_scope_projection": {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "requested_model_id": "mimo-v2.6-pro",
            "route_scope": {"endpoint_identity": "https://example.invalid/v1"},
        },
    }


def _subject():
    candidate = build_config6_prospective_candidate_v2(seed_payload=_seed())
    return build_config6_prospective_subject(candidate)


def _controlled_crypt(raw: bytes, *, decrypt: bool) -> bytes:
    if decrypt:
        if not raw.startswith(_CONTROLLED_CIPHER_MARKER):
            raise ValueError("controlled test envelope mismatch")
        return raw[len(_CONTROLLED_CIPHER_MARKER):]
    return _CONTROLLED_CIPHER_MARKER + raw


def _configured_store(tmp_path, isolated_profile_lease_factory, monkeypatch):
    import aq_next.providers.secret_store as secret_store
    from aq_next.providers.team_model_config import default_team_model_config

    monkeypatch.setattr(secret_store, "_crypt", _controlled_crypt)
    root = tmp_path / ("profile-" + uuid.uuid4().hex)
    lease = isolated_profile_lease_factory(root)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://api.example.invalid/v1",
        quick_model="stage11-controlled-quick",
        deep_model="stage11-controlled-deep",
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="STAGE11_CONTROLLED_KEY_REF",
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    )
    store = LLMSettingsStore(root, profile_lease=lease)
    store.save({
        **asdict(config),
        "team_model_config": default_team_model_config(),
        "api_key": "CONTROLLED-TEST-KEY-ONLY",
    })
    return store, lease, config


def _error_code(error: BaseException) -> str | None:
    return getattr(error, "code", None)


def _forbidden(*_args, **_kwargs):
    raise AssertionError("MODEL_ROUTE called a forbidden decrypting accessor")


def test_public_projection_observation_and_pin_never_decrypt(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.providers.secret_store as secret_store

    store, _lease, _config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    subject = _subject()
    original_identity = store._credential_binding_identity
    identity_calls = []

    def tracked_identity():
        result = original_identity()
        identity_calls.append(result)
        return result

    def no_decrypt(raw: bytes, *, decrypt: bool) -> bytes:
        if decrypt:
            raise AssertionError("MODEL_ROUTE decrypted the credential artifact")
        return _controlled_crypt(raw, decrypt=False)

    with monkeypatch.context() as scoped:
        for name in (
            "public_config", "connection_settings", "_binding", "api_key",
            "_connection_settings_with_credential_binding",
        ):
            scoped.setattr(store, name, _forbidden)
        scoped.setattr(store.secret_store, "read", _forbidden)
        scoped.setattr(secret_store, "_crypt", no_decrypt)
        scoped.setattr(store, "_credential_binding_identity", tracked_identity)

        public = store.public_model_route_projection()
        observation = store.observe_config6_generation(subject=subject)
        with store.pin_config6_generation(observation):
            pass

    assert public["schema"] == "AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1"
    assert public["state"] == "READY"
    assert public["generation"] == 1
    assert set(public) == {
        "schema", "state", "projection", "projection_digest", "generation", "blockers",
    }
    assert re.fullmatch(r"[0-9a-f]{64}", public["projection_digest"])
    assert public["blockers"] == []
    assert public["projection"]["connection"]["api_key_ref"] == "STAGE11_CONTROLLED_KEY_REF"
    assert "api_key" not in public["projection"]["connection"]
    public_text = json.dumps(public, ensure_ascii=False, sort_keys=True)
    assert "CONTROLLED-TEST-KEY-ONLY" not in public_text
    assert _CONTROLLED_CIPHER_MARKER.decode("ascii", errors="ignore") not in public_text

    assert type(observation) is Config6OwnerGenerationObservation
    assert observation.owner_id == "MODEL_ROUTE"
    assert observation.owner_instance_nonce == store._model_route_owner_nonce
    assert observation.observation_generation == public["generation"]
    assert observation.subject_digest == subject.prospective_candidate_digest
    assert observation.state == "READY" and observation.blockers == ()
    assert re.fullmatch(r"[0-9a-f]{64}", observation.source_state_digest)
    assert all(
        type(identity) is tuple and re.fullmatch(r"[0-9a-f]{64}", identity[0])
        and type(identity[1]) is int
        for identity in identity_calls
    )
    assert len(identity_calls) >= 3


@pytest.mark.parametrize(
    "settings_bytes",
    [
        None,
        b"{",
        b'{"provider_type":"openai-compatible"}',
        b'{"api_key":"PLAINTEXT-TEST-MARKER"}',
    ],
    ids=["missing", "corrupt", "incomplete", "plaintext-key-field"],
)
def test_unverifiable_public_settings_remain_model_route_not_ready(
    tmp_path, isolated_profile_lease_factory, settings_bytes,
):
    root = tmp_path / ("profile-" + uuid.uuid4().hex)
    lease = isolated_profile_lease_factory(root)
    store = LLMSettingsStore(root, profile_lease=lease)
    if settings_bytes is not None:
        root.mkdir(parents=True, exist_ok=True)
        store.settings_path.write_bytes(settings_bytes)

    public = store.public_model_route_projection()
    observation = store.observe_config6_generation(subject=_subject())

    assert public["state"] == "NOT_READY"
    assert public["projection"] is None
    assert public["projection_digest"] is None
    assert public["generation"] == 1
    assert public["blockers"] == [{
        "owner": "MODEL_ROUTE", "code": "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
    }]
    assert observation.state == "NOT_READY"
    assert observation.observation_generation == 1
    assert tuple((item.owner, item.code) for item in observation.blockers) == (
        ("MODEL_ROUTE", "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"),
    )
    assert "PLAINTEXT-TEST-MARKER" not in json.dumps(public) + repr(observation)
    with pytest.raises(PaperAccountConfigError) as rejected:
        with store.pin_config6_generation(observation):
            pass
    assert rejected.value.code == "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"


def test_observations_reject_copy_tamper_and_foreign_store(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, lease, _config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    observation = store.observe_config6_generation(subject=_subject())

    copied = replace(observation)
    with pytest.raises(PaperAccountConfigError) as copied_error:
        with store.pin_config6_generation(copied):
            pass
    assert copied_error.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"

    foreign = LLMSettingsStore(store.root, profile_lease=lease)
    with pytest.raises(PaperAccountConfigError) as foreign_error:
        with foreign.pin_config6_generation(observation):
            pass
    assert foreign_error.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"

    object.__setattr__(observation, "source_state_digest", "f" * 64)
    with pytest.raises(PaperAccountConfigError) as tampered_error:
        with store.pin_config6_generation(observation):
            pass
    assert tampered_error.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"


def test_pin_rejects_same_thread_mutation_and_waits_for_cross_thread_save(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.providers.secret_store as secret_store

    store, _lease, config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    before = store.public_model_route_projection()
    observed = store.observe_config6_generation(subject=_subject())
    started = threading.Event()
    finished = threading.Event()
    worker_errors: list[BaseException] = []

    def cross_thread_save() -> None:
        started.set()
        try:
            store.save({"api_key": "CONTROLLED-TEST-KEY-ROTATED"})
        except BaseException as exc:  # surfaced in the test thread below
            worker_errors.append(exc)
        finally:
            finished.set()

    with store.pin_config6_generation(observed):
        with pytest.raises(SecretStorageError) as same_thread_error:
            store.save({"api_key": "CONTROLLED-SAME-THREAD-REJECTED"})
        assert same_thread_error.value.args[0] == "CREDENTIAL_DISPATCH_FENCE_UPGRADE"

        worker = threading.Thread(target=cross_thread_save, daemon=True)
        worker.start()
        assert started.wait(timeout=3)
        assert not finished.wait(timeout=0.1)

    worker.join(timeout=8)
    assert not worker.is_alive()
    assert not worker_errors
    assert finished.is_set()

    after_credential_change = store.public_model_route_projection()
    observed_after_credential_change = store.observe_config6_generation(subject=_subject())
    assert after_credential_change["projection_digest"] == before["projection_digest"]
    assert after_credential_change["generation"] > before["generation"]
    assert observed_after_credential_change.source_state_digest != observed.source_state_digest
    with pytest.raises(PaperAccountConfigError) as stale_key:
        with store.pin_config6_generation(observed):
            pass
    assert stale_key.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"

    store.save({"quick_model": "stage11-controlled-updated-route"})
    after_settings_change = store.public_model_route_projection()
    observed_after_settings_change = store.observe_config6_generation(subject=_subject())
    assert after_settings_change["projection_digest"] != after_credential_change["projection_digest"]
    assert after_settings_change["generation"] > after_credential_change["generation"]
    with pytest.raises(PaperAccountConfigError) as stale_settings:
        with store.pin_config6_generation(observed_after_credential_change):
            pass
    assert stale_settings.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"


def test_partial_public_cache_write_invalidates_route_and_observations(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.providers.settings as settings_module

    store, lease, _config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    before = store.public_model_route_projection()
    old_observation = store.observe_config6_generation(subject=_subject())
    old_settings_bytes = store.settings_path.read_bytes()
    old_artifact_identity = store._credential_binding_identity()
    secret_saves = []
    original_secret_save = store.secret_store.save
    original_atomic_write = settings_module.atomic_write

    def track_secret_save(value):
        secret_saves.append(True)
        return original_secret_save(value)

    def fail_public_cache_write(path, *args, **kwargs):
        if Path(path).resolve() == store.settings_path.resolve():
            raise OSError("controlled public-cache write failure")
        return original_atomic_write(path, *args, **kwargs)

    with monkeypatch.context() as scoped:
        scoped.setattr(store.secret_store, "save", track_secret_save)
        scoped.setattr(settings_module, "atomic_write", fail_public_cache_write)
        with pytest.raises(OSError, match="controlled public-cache write failure"):
            store.save({
                "base_url": "https://controlled-envelope-only.example.invalid/v9",
                "quick_model": "controlled-envelope-only-model",
                "api_key": "CONTROLLED-TEST-KEY-ROTATED",
            })

    assert before["state"] == "READY"
    assert secret_saves == [True]
    assert store.settings_path.read_bytes() == old_settings_bytes
    assert store._credential_binding_identity() != old_artifact_identity

    after_failed_save = store.public_model_route_projection()
    assert after_failed_save["state"] == "NOT_READY"
    assert after_failed_save["projection"] is None
    assert after_failed_save["projection_digest"] is None
    assert after_failed_save["generation"] > before["generation"]
    assert after_failed_save["blockers"] == [{
        "owner": "MODEL_ROUTE", "code": "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
    }]
    with pytest.raises(PaperAccountConfigError) as old_stale:
        with store.pin_config6_generation(old_observation):
            pass
    assert old_stale.value.code == "PAPER_CONFIG6_OWNER_GENERATION_STALE"

    fresh_after_failure = store.observe_config6_generation(subject=_subject())
    assert fresh_after_failure.state == "NOT_READY"
    with pytest.raises(PaperAccountConfigError) as fresh_not_ready:
        with store.pin_config6_generation(fresh_after_failure):
            pass
    assert fresh_not_ready.value.code == "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"

    reconstructed = LLMSettingsStore(store.root, profile_lease=lease)
    reconstructed_projection = reconstructed.public_model_route_projection()
    assert reconstructed_projection["state"] == "NOT_READY"
    reconstructed_observation = reconstructed.observe_config6_generation(
        subject=_subject(),
    )
    assert reconstructed_observation.state == "NOT_READY"

    store.save({
        "base_url": "https://controlled-envelope-only.example.invalid/v9",
        "quick_model": "controlled-envelope-only-model",
        "api_key": "CONTROLLED-TEST-KEY-ROTATED",
    })
    recovered = store.public_model_route_projection()
    assert recovered["state"] == "READY"
    assert recovered["projection"]["connection"]["base_url"] == (
        "https://controlled-envelope-only.example.invalid/v9"
    )
    assert recovered["generation"] > after_failed_save["generation"]
    recovered_observation = store.observe_config6_generation(subject=_subject())
    with store.pin_config6_generation(recovered_observation):
        pass
    print("AQ_STAGE11_PARTIAL_SAVE_FAIL_CLOSED=" + json.dumps({
        "secret_envelope_write_succeeded": True,
        "old_observation_rejected": old_stale.value.code,
        "same_store_after_partial_save": after_failed_save["state"],
        "fresh_observation_after_partial_save": fresh_after_failure.state,
        "reconstructed_store_after_partial_save": reconstructed_projection["state"],
        "pin_after_successful_save": "READY_ACCEPTED",
    }, sort_keys=True))


def test_reconstructed_store_requires_its_own_successful_save_witness(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, lease, config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    original = store.public_model_route_projection()
    assert original["state"] == "READY"

    reconstructed = LLMSettingsStore(store.root, profile_lease=lease)
    before_save = reconstructed.public_model_route_projection()
    assert before_save["state"] == "NOT_READY"
    old_owner_observation = reconstructed.observe_config6_generation(
        subject=_subject(),
    )
    assert old_owner_observation.state == "NOT_READY"
    with pytest.raises(PaperAccountConfigError) as not_ready:
        with reconstructed.pin_config6_generation(old_owner_observation):
            pass
    assert not_ready.value.code == "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"

    reconstructed.save({
        **asdict(config),
        "api_key": "CONTROLLED-TEST-KEY-ONLY",
    })
    after_save = reconstructed.public_model_route_projection()
    assert after_save["state"] == "READY"
    after_save_observation = reconstructed.observe_config6_generation(
        subject=_subject(),
    )
    with reconstructed.pin_config6_generation(after_save_observation):
        pass

    # The successful save changed the shared artifact revision, invalidating
    # the previous store instance's in-memory witness.
    assert store.public_model_route_projection()["state"] == "NOT_READY"


def test_closed_original_lease_projection_returns_not_ready_and_fences_fail_closed(
    tmp_path, monkeypatch,
):
    import aq_next.providers.secret_store as secret_store
    from aq_next.providers.team_model_config import default_team_model_config

    monkeypatch.setattr(secret_store, "_crypt", _controlled_crypt)
    root = tmp_path / ("closed-owner-" + uuid.uuid4().hex)
    lease = ProfileLease.acquire(root)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://api.example.invalid/v1",
        quick_model="stage11-controlled-quick",
        deep_model="stage11-controlled-deep",
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="STAGE11_CONTROLLED_KEY_REF",
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    )
    store = LLMSettingsStore(root, profile_lease=lease)
    store.save({
        **asdict(config),
        "team_model_config": default_team_model_config(),
        "api_key": "CONTROLLED-TEST-KEY-ONLY",
    })
    observation = store.observe_config6_generation(subject=_subject())
    lease.close()

    result = store.public_model_route_projection()
    assert set(result) == {
        "schema", "state", "projection", "projection_digest", "generation", "blockers",
    }
    assert result["state"] == "NOT_READY"
    assert result["projection"] is None
    assert result["projection_digest"] is None
    assert result["generation"] is None
    assert result["blockers"] == [{
        "owner": "MODEL_ROUTE", "code": "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
    }]
    with pytest.raises(ProfileLeaseError):
        store.observe_config6_generation(subject=_subject())
    with pytest.raises(ProfileLeaseError):
        with store.pin_config6_generation(observation):
            pass


def test_projection_maps_only_expected_model_route_config_error(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, _lease, _config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    expected = PaperAccountConfigError("ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY")

    def expected_failure(**_kwargs):
        raise expected

    monkeypatch.setattr(store, "_model_route_store_fence", expected_failure)
    assert store.public_model_route_projection() == {
        "schema": "AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1",
        "state": "NOT_READY",
        "projection": None,
        "projection_digest": None,
        "generation": None,
        "blockers": [{
            "owner": "MODEL_ROUTE",
            "code": "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
        }],
    }


def test_projection_propagates_unexpected_paper_account_config_error(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, _lease, _config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )
    unexpected = PaperAccountConfigError("ACCOUNT_CONFIG_OWNER_GENERATION_INVALID")

    def unexpected_failure(**_kwargs):
        raise unexpected

    monkeypatch.setattr(store, "_model_route_store_fence", unexpected_failure)
    with pytest.raises(PaperAccountConfigError) as caught:
        store.public_model_route_projection()
    assert caught.value is unexpected
    assert caught.value.code == "ACCOUNT_CONFIG_OWNER_GENERATION_INVALID"


def test_projection_does_not_mask_unexpected_fence_programming_error(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, _lease, _config = _configured_store(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
    )

    def unexpected_failure(**_kwargs):
        raise RuntimeError("controlled projection programming fault")

    monkeypatch.setattr(store, "_model_route_store_fence", unexpected_failure)
    with pytest.raises(RuntimeError, match="controlled projection programming fault"):
        store.public_model_route_projection()


def test_store_reload_invalidates_existing_owner_observation(
    tmp_path, monkeypatch,
):
    import aq_next.providers.secret_store as secret_store

    script = textwrap.dedent(
        r'''
        import importlib, json, os, secrets, tempfile
        from dataclasses import asdict
        from pathlib import Path
        from aq_next.paper_account_config import (
            CONFIG6_PROSPECTIVE_CANDIDATE_SCHEMA_V2,
            PaperAccountConfigError,
            build_config6_prospective_candidate_v2,
            build_config6_prospective_subject,
        )
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.providers.openai_compatible import LLMProviderConfig
        import aq_next.providers.secret_store as secret_store
        settings_module = importlib.import_module("aq_next.providers.settings")
        marker = b"CONTROLLED-STAGE11-CREDENTIAL\0"
        def fake_crypt(raw, *, decrypt):
            if decrypt:
                if not raw.startswith(marker): raise ValueError("bad fixture")
                return raw[len(marker):]
            return marker + raw
        secret_store._crypt = fake_crypt
        account_id = "paper-account-0123456789"
        seed = json.loads(os.environ["AQ_STAGE11_PROBE_SEED"])
        candidate = build_config6_prospective_candidate_v2(seed_payload=seed)
        subject = build_config6_prospective_subject(candidate)
        with tempfile.TemporaryDirectory(prefix="aqn-stage11-model-route-") as temp:
            root = Path(temp) / "profile"
            lease = ProfileLease.acquire(root)
            try:
                config = LLMProviderConfig(
                    provider_type="openai-compatible", base_url="https://api.example.invalid/v1",
                    quick_model="stage11-controlled-quick", deep_model="stage11-controlled-deep",
                    timeout=2.0, max_retries=0, protocol="openai-chat-completions",
                    deployment="USER_CONFIGURED_REMOTE", api_key_ref="STAGE11_CONTROLLED_KEY_REF",
                    max_output_tokens=32, max_input_bytes=4096, enabled=True,
                )
                store = settings_module.LLMSettingsStore(root, profile_lease=lease)
                store.save({**asdict(config), "api_key":"CONTROLLED-TEST-KEY-ONLY"})
                old = store.observe_config6_generation(subject=subject)
                old_nonce = old.owner_instance_nonce
                importlib.reload(settings_module)
                try:
                    with store.pin_config6_generation(old): pass
                except PaperAccountConfigError as exc:
                    old_error = exc.code
                else:
                    raise AssertionError("pre-reload observation remained pinnable")
                rebuilt = settings_module.LLMSettingsStore(root, profile_lease=lease)
                current = rebuilt.observe_config6_generation(subject=subject)
                assert current.owner_instance_nonce != old_nonce
                assert current.observation_generation == 1
                assert current.state == "NOT_READY"
                try:
                    with rebuilt.pin_config6_generation(current): pass
                except PaperAccountConfigError as exc:
                    rebuilt_error = exc.code
                else:
                    raise AssertionError("reconstructed owner pinned without a save witness")
                print("AQ_STAGE11_MODEL_ROUTE_RELOAD=" + json.dumps({
                    "old_observation_rejected": old_error,
                    "nonce_rotated": current.owner_instance_nonce != old_nonce,
                    "new_owner_generation": current.observation_generation,
                    "new_owner_state": current.state,
                    "new_owner_pin_rejected": rebuilt_error,
                }, sort_keys=True))
            finally:
                lease.close()
        '''
    )
    environment = os.environ.copy()
    environment["AQ_STAGE11_PROBE_SEED"] = json.dumps(_seed(), sort_keys=True)
    candidate_root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=candidate_root,
        env=environment,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, f"reload probe failed\n{result.stdout}\n{result.stderr}"
    reports = [
        line.split("=", 1)[1]
        for line in result.stdout.splitlines()
        if line.startswith("AQ_STAGE11_MODEL_ROUTE_RELOAD=")
    ]
    assert len(reports) == 1
    report = json.loads(reports[0])
    assert report == {
        "new_owner_generation": 1,
        "new_owner_state": "NOT_READY",
        "new_owner_pin_rejected": "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
        "nonce_rotated": True,
        "old_observation_rejected": "PAPER_CONFIG6_OWNER_GENERATION_STALE",
    }
    print("AQ_STAGE11_MODEL_ROUTE_RELOAD=" + json.dumps(report, sort_keys=True))


def _assert_candidate_import_manifest() -> list[dict[str, str]]:
    manifest_value = os.environ.get("AQ_STAGE11_IMPORT_MANIFEST")
    expected_sha = os.environ.get("AQ_STAGE11_IMPORT_MANIFEST_SHA256")
    assert manifest_value and expected_sha
    manifest_path = Path(manifest_value).resolve(strict=True)
    raw = manifest_path.read_bytes()
    actual_sha = hashlib.sha256(raw).hexdigest()
    assert actual_sha == expected_sha
    manifest = json.loads(raw.decode("utf-8"))
    candidate_root = Path(__file__).resolve().parents[1]
    assert Path(manifest["root"]).resolve() == candidate_root
    expected_files = manifest["files"]
    evidence: list[dict[str, str]] = []
    seen: set[str] = set()
    for name, module in tuple(sys.modules.items()):
        origin = getattr(module, "__file__", None)
        if not origin:
            continue
        path = Path(origin).resolve()
        if path.suffix == ".pyc":
            try:
                path = Path(importlib.util.source_from_cache(str(path))).resolve()
            except (ValueError, NotImplementedError):
                continue
        try:
            relative = path.relative_to(candidate_root).as_posix()
        except ValueError:
            continue
        if path.suffix != ".py" or not path.is_file():
            raise AssertionError(f"unexpected candidate import path: {path}")
        expected = expected_files.get(relative)
        assert expected is not None, f"candidate import is absent from manifest: {relative}"
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        assert actual == expected, f"candidate import hash mismatch: {relative}"
        key = f"{name}|{relative}"
        if key not in seen:
            evidence.append({"name": name, "path": str(path), "sha256": actual})
            seen.add(key)
    names = {item["name"] for item in evidence}
    assert "aq_next.providers.settings" in names
    assert "test_config6_model_route_generation" in names
    print("AQ_STAGE11_IMPORT_PROVENANCE=" + json.dumps({
        "candidate_root": str(candidate_root),
        "manifest_path": str(manifest_path),
        "manifest_sha256": actual_sha,
        "modules": evidence,
    }, sort_keys=True))
    return evidence


def test_pytest_process_binds_candidate_imports_and_forbidden_call_surface():
    import aq_next.providers.settings as settings_module

    imported = _assert_candidate_import_manifest()
    assert imported
    forbidden = {
        "public_config", "connection_settings", "_binding", "api_key",
        "_connection_settings_with_credential_binding", "read",
    }
    method_names = (
        "_public_model_route_projection_locked",
        "_model_route_snapshot_locked",
        "public_model_route_projection",
        "observe_config6_generation",
        "pin_config6_generation",
    )
    for name in method_names:
        source = __import__("inspect").getsource(getattr(LLMSettingsStore, name))
        tree = ast.parse(textwrap.dedent(source))
        called_attributes = {
            node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)
        }
        assert not (called_attributes & forbidden), (name, called_attributes & forbidden)
    assert settings_module._MODEL_ROUTE_PROJECTION_SCHEMA == "AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1"
