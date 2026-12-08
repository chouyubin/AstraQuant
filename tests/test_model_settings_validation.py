"""The settings command must validate the effective endpoint before storing it.

Saving a configuration the model loader will later refuse used to be accepted,
so a public plain-HTTP endpoint under a local deployment was stored happily and
only surfaced much later as an unexplained failure to open the Paper host.  The
product command boundary now validates the merged configuration first and
returns the loader's own error code.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.settings import LLMSettingsStore
from aq_next.providers.secret_store import SecretStorageError
from aq_next.providers.team_model_config import default_team_model_config
from aq_next.workbench import Workbench


@pytest.fixture
def profile_lease(tmp_path: Path):
    lease = ProfileLease.acquire(tmp_path / "profile")
    try:
        yield lease
    finally:
        lease.close()


def _local_config(**overrides) -> dict:
    config = {
        "provider_type": "openai-compatible",
        "display_name": "validation probe",
        "deep_model": "probe-model",
        "quick_model": "probe-model",
        "base_url": "http://127.0.0.1:9/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_LOCAL",
        "timeout": 30,
        "max_retries": 0,
        "enabled": True,
    }
    config.update(overrides)
    return config


def _write_profile_file(profile_lease: ProfileLease, path: Path, raw: bytes) -> None:
    with profile_lease.commit_operation():
        profile_lease.assert_store_path(path).write_bytes(raw)


@pytest.mark.parametrize("port", [1234, 11434, 8080])
def test_local_openai_preset_paths_append_v1_once(port):
    from aq_next.providers.openai_compatible import _endpoint

    endpoint = f"http://127.0.0.1:{port}/v1"
    assert _endpoint(endpoint, "models") == endpoint + "/models"
    assert _endpoint(endpoint, "chat/completions") == endpoint + "/chat/completions"


def test_openai_compatible_preset_paths_preserve_the_documented_version():
    from aq_next.providers.openai_compatible import _endpoint

    endpoint = "https://open.bigmodel.cn/api/paas/v4"
    assert _endpoint(endpoint, "models") == endpoint + "/models"
    assert _endpoint(endpoint + "/", "chat/completions") == endpoint + "/chat/completions"
    from aq_next.providers.budgeted import _chat_endpoint, _responses_endpoint

    assert _chat_endpoint(endpoint + "/") == endpoint + "/chat/completions"
    assert _responses_endpoint(endpoint + "/") == endpoint + "/responses"


def test_new_product_model_settings_do_not_select_an_endpoint_or_model(tmp_path, profile_lease):
    profile = tmp_path / "profile"
    workbench = Workbench(profile, profile_lease=profile_lease)
    public = workbench.model_settings()
    assert (public["base_url"], public["quick_model"], public["deep_model"]) == ("", "", "")
    assert public["enabled"] is False and public["api_key_set"] is False
    assert not (profile / "settings.json").exists()


def test_local_deployment_accepts_a_loopback_endpoint(tmp_path: Path, profile_lease: ProfileLease) -> None:
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)

    result = workbench.execute(
        "save_model_settings",
        {"command_key": "validate-ok", "config": _local_config()},
    )

    assert result["status"] == "SAVED"
    assert result["config"]["base_url"] == "http://127.0.0.1:9/v1"


def test_model_settings_save_preserves_validated_capacity_metadata(
    tmp_path: Path, profile_lease: ProfileLease,
) -> None:
    profile = tmp_path / "profile"
    workbench = Workbench(profile, profile_lease=profile_lease)
    unknown = {
        "capacity_context_tokens": None,
        "capacity_context_source": "UNKNOWN",
        "capacity_context_source_ref": None,
        "capacity_context_observed_at": None,
        "capacity_context_model_id": None,
    }
    declared = {
        "capacity_context_tokens": 8192,
        "capacity_context_source": "MANUAL_DECLARED",
        "capacity_context_source_ref": "USER_SETTINGS",
        "capacity_context_observed_at": "2026-11-29T08:00:00+08:00",
        "capacity_context_model_id": "probe-model",
    }
    for capacity in (unknown, declared):
        result = workbench.execute("save_model_settings", {
            "command_key": capacity["capacity_context_source"],
            "config": _local_config(**capacity),
        })
        assert result["status"] == "SAVED"
        assert {name: result["config"][name] for name in capacity} == capacity

    for overrides, error in (
        ({"capacity_context_tokens": -1}, "capacity_context_tokens must be positive"),
        ({"capacity_context_source": "VERIFIED"}, "capacity_context_source is invalid"),
        ({"capacity_context_authorized": True}, "MODEL_SETTINGS_REQUEST_INVALID"),
    ):
        with pytest.raises(ValueError, match=error):
            workbench.execute("save_model_settings", {
                "command_key": next(iter(overrides)),
                "config": _local_config(**(declared | overrides)),
            })
    saved = LLMSettingsStore(profile, profile_lease=profile_lease).public_config()
    assert {name: saved[name] for name in declared} == declared


@pytest.mark.parametrize(
    ("provider_type", "protocol"),
    (
        ("anthropic", "anthropic-messages"),
        ("google-gemini", "google-gemini-generate-content"),
    ),
)
def test_native_provider_settings_save_and_cold_read_keep_the_existing_credential_owner(
    tmp_path: Path, profile_lease: ProfileLease, provider_type: str, protocol: str,
) -> None:
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)
    payload = _local_config(
        provider_type=provider_type,
        protocol=protocol,
        base_url="http://127.0.0.1:9955",
        quick_model="native-model",
        deep_model="native-model",
        api_key="fake-native-key",
    )

    result = workbench.execute(
        "save_model_settings", {"command_key": f"save-{provider_type}", "config": payload},
    )

    assert result["status"] == "SAVED"
    assert result["config"]["provider_type"] == provider_type
    assert result["config"]["protocol"] == protocol
    cold_config, cold_key = LLMSettingsStore(
        tmp_path / "profile", profile_lease=profile_lease,
    ).connection_settings()
    assert cold_config.provider_type == provider_type
    assert cold_config.protocol == protocol
    assert cold_config.quick_model == "native-model"
    assert cold_key == "fake-native-key"


def test_offline_demo_settings_can_be_saved_without_enabling_model_or_key(tmp_path: Path, profile_lease: ProfileLease) -> None:
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)

    result = workbench.execute(
        "save_model_settings",
        {
            "command_key": "offline-settings-save",
            "config": _local_config(
                provider_type="offline-demo",
                deployment="OFFLINE",
                max_output_tokens=256,
                enabled=False,
            ),
        },
    )

    assert result["status"] == "SAVED"
    assert result["config"]["provider_type"] == "offline-demo"
    assert result["config"]["deployment"] == "OFFLINE"
    assert result["config"]["max_output_tokens"] == 256
    assert result["config"]["enabled"] is False
    assert result["config"]["api_key_set"] is False
    assert result["config"]["secret_status"] == "NOT_SET"


def test_offline_demo_refuses_to_retain_an_existing_key_for_same_connection(tmp_path: Path, profile_lease: ProfileLease) -> None:
    root = tmp_path / "profile"
    store = LLMSettingsStore(root, profile_lease=profile_lease)
    offline_config = _local_config(
        provider_type="offline-demo", deployment="OFFLINE", enabled=False
    )
    store.save({**offline_config, "api_key": "isolated-test-only-key"})
    workbench = Workbench(root, profile_lease=profile_lease)

    with pytest.raises(Exception) as error:
        workbench.execute(
            "save_model_settings",
            {
                "command_key": "offline-settings-no-retained-key",
                "config": _local_config(
                    provider_type="offline-demo",
                    deployment="OFFLINE",
                    max_output_tokens=256,
                    enabled=False,
                ),
            },
        )

    assert getattr(error.value, "code", None) == "OFFLINE_DEMO_CREDENTIAL_MUST_BE_CLEARED"
    assert store.public_config()["api_key_set"] is True


@pytest.mark.parametrize(
    "overrides",
    [
        {"deployment": "USER_CONFIGURED_LOCAL"},
        {"enabled": True},
        {"api_key": "not-a-secret-test-value"},
    ],
)
def test_offline_demo_rejects_executable_or_credentialed_configuration(
    tmp_path: Path, profile_lease: ProfileLease, overrides: dict
) -> None:
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)
    invalid_config = {
        "provider_type": "offline-demo",
        "deployment": "OFFLINE",
        "max_output_tokens": 256,
        "enabled": False,
    }
    invalid_config.update(overrides)

    with pytest.raises(Exception) as error:
        workbench.execute(
            "save_model_settings",
            {
                "command_key": "offline-settings-bad-deployment",
                "config": _local_config(**invalid_config),
            },
        )

    assert getattr(error.value, "code", None) == "OFFLINE_DEMO_CONFIGURATION_NOT_ALLOWED"


def test_local_deployment_refuses_a_public_plain_http_endpoint(tmp_path: Path, profile_lease: ProfileLease) -> None:
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)

    with pytest.raises(Exception) as error:
        workbench.execute(
            "save_model_settings",
            {"command_key": "validate-bad", "config": _local_config(base_url="http://example.com/v1")},
        )

    assert getattr(error.value, "code", None) == "MODEL_LOCAL_ENDPOINT_NOT_ALLOWED"
    # The refused configuration must not have been persisted.
    assert LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease).merged_config({}).base_url != "http://example.com/v1"


def test_remote_deployment_refuses_a_plain_http_endpoint(tmp_path: Path, profile_lease: ProfileLease) -> None:
    workbench = Workbench(tmp_path / "profile", profile_lease=profile_lease)

    with pytest.raises(Exception) as error:
        workbench.execute(
            "save_model_settings",
            {
                "command_key": "validate-remote",
                "config": _local_config(
                    base_url="http://example.com/v1", deployment="USER_CONFIGURED_REMOTE"
                ),
            },
        )

    assert getattr(error.value, "code", None) == "MODEL_REMOTE_TLS_REQUIRED"


def test_merged_config_reports_what_save_would_persist(tmp_path: Path, profile_lease: ProfileLease) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)

    merged = store.merged_config({"base_url": "http://127.0.0.1:9/v1"})

    # The merge is over the defaults, so unset fields keep their default value
    # and the helper stays read-only.
    assert merged.base_url == "http://127.0.0.1:9/v1"
    assert store.merged_config({}).base_url != "http://127.0.0.1:9/v1"


@pytest.mark.parametrize(
    "payload",
    [
        {"base_url": "http://127.0.0.1:9/v1"},
        {"api_key": ""},
    ],
)
def test_corrupt_optional_settings_still_rejects_without_explicit_reentry(
    tmp_path: Path, profile_lease: ProfileLease, payload: dict
) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b"{broken")

    with pytest.raises(SecretStorageError) as error:
        store.save(payload)

    assert str(error.value) == "SETTINGS_STORAGE_INVALID"
    assert store.settings_path.read_bytes() == b"{broken"
    assert not store.secrets_path.exists()


@pytest.mark.parametrize(
    "payload",
    [
        {"api_key": 123},
        {"api_key": None},
        {"api_key": "   "},
        {"clear_api_key": "true"},
    ],
)
def test_safe_reentry_rejects_wrong_credential_field_types(
    tmp_path: Path, profile_lease: ProfileLease, payload: dict
) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b"{broken")

    with pytest.raises(SecretStorageError) as error:
        store.save(payload)

    assert str(error.value) == "MODEL_SETTINGS_REQUEST_INVALID"
    assert store.settings_path.read_bytes() == b"{broken"
    assert not store.secrets_path.exists()


def test_safe_reentry_validates_connection_before_resetting_optional_settings(
    tmp_path: Path, profile_lease: ProfileLease
) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b"{broken")

    with pytest.raises(ValueError, match="base_url is required"):
        store.save({"base_url": "", "api_key": "valid-test-key"})

    assert store.settings_path.read_bytes() == b"{broken"
    assert not store.secrets_path.exists()


def test_explicit_clear_can_recover_corrupt_optional_settings(tmp_path: Path, profile_lease: ProfileLease) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b"{broken")
    _write_profile_file(profile_lease, store.secret_store.legacy, b"legacy-test-value")

    result = store.save({"base_url": "http://127.0.0.1:9/v1", "clear_api_key": True})

    assert result["base_url"] == "http://127.0.0.1:9/v1"
    assert result["api_key_set"] is False
    assert result["team_model_config_saved"] is False
    assert not store.secret_store.legacy.exists()


def test_safe_reentry_reaches_original_protected_and_atomic_writers(
    tmp_path: Path, profile_lease: ProfileLease, monkeypatch: pytest.MonkeyPatch
) -> None:
    from aq_next.providers import settings as settings_module

    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b"{broken")
    _write_profile_file(profile_lease, store.secret_store.legacy, b"legacy-test-value")
    writer_calls: list[str] = []
    original_secret_save = store.secret_store.save
    original_atomic_write = settings_module.atomic_write

    def observe_secret_save(raw: str) -> None:
        writer_calls.append("protected-secret")
        original_secret_save(raw)

    def observe_atomic_write(path: Path, raw: bytes, *, profile_lease: ProfileLease) -> None:
        writer_calls.append("public-settings")
        original_atomic_write(path, raw, profile_lease=profile_lease)

    monkeypatch.setattr(store.secret_store, "save", observe_secret_save)
    monkeypatch.setattr(settings_module, "atomic_write", observe_atomic_write)

    result = store.save({"base_url": "http://127.0.0.1:9/v1", "api_key": "writer-test-key"})

    assert writer_calls == ["protected-secret", "public-settings"]
    assert result["base_url"] == "http://127.0.0.1:9/v1"
    assert store.connection_settings()[1] == "writer-test-key"
    assert not store.secret_store.legacy.exists()


def test_safe_reentry_preserves_valid_saved_team_model_configuration(
    tmp_path: Path, profile_lease: ProfileLease
) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    team_config = default_team_model_config()
    store.save({"team_model_config": team_config})

    result = store.save({"api_key": "valid-test-key"})

    assert result["team_model_config_saved"] is True
    assert result["team_model_config"] == team_config


def test_safe_reentry_does_not_suppress_settings_read_or_lease_failures(
    tmp_path: Path, profile_lease: ProfileLease, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)
    _write_profile_file(profile_lease, store.settings_path, b"{}")
    original_read_bytes = Path.read_bytes

    def fail_settings_read(path: Path) -> bytes:
        if path == store.settings_path:
            raise PermissionError("injected settings read failure")
        return original_read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", fail_settings_read)
    with pytest.raises(SecretStorageError) as error:
        store.save({"api_key": "valid-test-key"})

    assert str(error.value) == "SETTINGS_STORAGE_INVALID"
    assert isinstance(error.value.__cause__, PermissionError)
    assert not store.secrets_path.exists()


def test_safe_reentry_does_not_suppress_profile_lease_errors(
    tmp_path: Path, profile_lease: ProfileLease, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = LLMSettingsStore(tmp_path / "profile", profile_lease=profile_lease)

    def fail_team_settings_read() -> tuple[dict, bool]:
        raise ProfileLeaseError("PROFILE_STORE_PATH_INVALID", "injected lease failure")

    monkeypatch.setattr(store, "_saved_team_model_config", fail_team_settings_read)
    with pytest.raises(ProfileLeaseError) as error:
        store.save({"api_key": "valid-test-key"})

    assert error.value.code == "PROFILE_STORE_PATH_INVALID"
    assert not store.secrets_path.exists()
