from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import logging
import re

_LOGGER = logging.getLogger(__name__)
import secrets
from time import monotonic
from typing import Any, Iterator
import weakref

from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.providers.openai_compatible import (
    LLMProviderConfig,
    effective_output_tokens,
    provider_connection_identity,
)
from aq_next.providers.secret_store import (
    ProtectedSecretStore,
    SecretStorageError,
    _credential_dispatch_gate,
    _credential_mutation_fence,
    _credential_binding_lock,
    _credential_revision,
    atomic_write,
)
from aq_next.providers.team_model_config import (
    TeamModelConfigError,
    default_team_model_config,
    normalize_team_model_config,
    team_model_status,
)

DEFAULT_LLM_SETTINGS = LLMProviderConfig(base_url="", quick_model="", deep_model="", deployment="OFFLINE")
_MODEL_ROUTE_MODULE_EPOCH = secrets.token_hex(32)
_MODEL_ROUTE_PROJECTION_SCHEMA = "AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1"
_MODEL_ROUTE_PROJECTION_DOMAIN = b"AQN-MODEL-ROUTE-PUBLIC-PROJECTION/1\n"
_MODEL_ROUTE_OWNER_STATE_DOMAIN = b"AQN-MODEL-ROUTE-OWNER-STATE/1\n"
_MODEL_ROUTE_ERROR = "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY"
_MODEL_ROUTE_STALE = "PAPER_CONFIG6_OWNER_GENERATION_STALE"
_MODEL_ROUTE_DIGEST = re.compile(r"^[0-9a-f]{64}$")


class _ModelRouteProjectionUnavailable(ValueError):
    """The saved public settings do not prove an exact route projection."""


def _model_route_json_bytes(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _model_route_digest(domain: bytes, value: object) -> str:
    digest = hashlib.sha256()
    digest.update(domain)
    digest.update(_model_route_json_bytes(value))
    return digest.hexdigest()


def _model_route_unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _ModelRouteProjectionUnavailable("duplicate settings key")
        result[key] = value
    return result


def _model_route_observation_snapshot(observation: object) -> tuple[object, ...]:
    return (
        observation.schema,
        observation.owner_id,
        observation.owner_instance_nonce,
        observation.observation_generation,
        observation.subject_digest,
        observation.source_state_digest,
        observation.state,
        tuple((item.owner, item.code) for item in observation.blockers),
    )


def _drop_model_route_observation(
    owner_ref: weakref.ReferenceType,
    identity: int,
    observation_ref: weakref.ReferenceType,
) -> None:
    owner = owner_ref()
    if owner is None:
        return
    current = owner._model_route_observations.get(identity)
    if current is not None and current[0] is observation_ref:
        owner._model_route_observations.pop(identity, None)


@contextmanager
def _credential_dispatch_reader(profile_lease: ProfileLease) -> Iterator[None]:
    """Wait for the original credential writer fence and hold its read side."""
    gate = _credential_dispatch_gate(profile_lease)
    while not gate.acquire_reader(monotonic() + 60.0):
        # MODEL_ROUTE pins have no RPC deadline. Retry the existing bounded
        # wait so a live writer can finish without imposing a pin lifetime cap.
        pass
    try:
        yield None
    finally:
        gate.release_reader()


class _MalformedSettingsDocument(ValueError):
    """Known corrupt public settings content, distinct from storage failures."""


_LOCAL_SERVICE_PRESETS = frozenset({"lm-studio", "ollama", "llama-cpp", "local-openai"})


def _display_service_preset(value, *, provider_type, deployment):
    if (type(value) is str and value in _LOCAL_SERVICE_PRESETS
            and provider_type == "openai-compatible" and deployment == "USER_CONFIGURED_LOCAL"):
        return value
    return None


class LLMSettingsStore:
    """One atomic DPAPI envelope binds endpoint configuration and its credential.

    settings.json is only a non-secret view/cache. Connection constructors must
    use connection_settings() to receive both values from one generation.
    """
    def __init__(self, root: str | Path, *, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise SecretStorageError("PROFILE_LEASE_REQUIRED")
        self._profile_lease = profile_lease
        self.root = Path(root)
        self._profile_store_target = bind_profile_store_target(
            profile_lease, self.root / "settings.json",
        )
        self.settings_path = self._profile_store_target
        self._service_preset_path = self.root / "model-service-preset.json"
        self.secret_store = ProtectedSecretStore(
            self.root, profile_lease=profile_lease,
        )
        self.secrets_path = self.secret_store.path
        self._lock = _credential_binding_lock(self.root)
        self._model_route_module_epoch = _MODEL_ROUTE_MODULE_EPOCH
        self._model_route_owner_process_id = os.getpid()
        self._model_route_owner_nonce = secrets.token_hex(32)
        self._model_route_owner_generation = 0
        self._model_route_last_state_digest: str | None = None
        self._model_route_last_credential_revision: int | None = None
        self._model_route_save_witness: tuple[str, str, int] | None = None
        self._model_route_observations: dict[
            int, tuple[weakref.ReferenceType, tuple[object, ...]]
        ] = {}

    def _named_chat_store(self) -> ProtectedSecretStore:
        return ProtectedSecretStore(
            self.root, "chat-model-services.dpapi", profile_lease=self._profile_lease,
        )

    def _named_chat_rows(self, store: ProtectedSecretStore) -> dict:
        if not store.path.exists():
            return {}
        try:
            envelope = json.loads(store.read(), object_pairs_hook=_model_route_unique_object)
            if set(envelope) != {"schema", "services"} or envelope["schema"] != "AQN-NAMED-MODEL-SERVICES/1":
                raise ValueError()
            rows = envelope["services"]
            if type(rows) is not dict or len(rows) > 8:
                raise ValueError()
            for service_id, row in rows.items():
                if (not re.fullmatch(r"svc-[0-9a-f]{24}", service_id)
                        or type(row) is not dict or set(row) != {"config", "api_key"}
                        or type(row["api_key"]) is not str):
                    raise ValueError()
                self._config(row["config"])
            return rows
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise SecretStorageError("NAMED_MODEL_SETTINGS_INVALID") from exc

    @staticmethod
    def _public_named_chat_row(service_id: str, config: LLMProviderConfig, key: str) -> dict:
        return {
            "service_id": service_id, "display_name": config.display_name, "provider_type": config.provider_type,
            "protocol": config.protocol, "deployment": config.deployment, "base_url": config.base_url,
            "enabled": config.enabled, "quick_model": config.quick_model, "deep_model": config.deep_model,
            "api_key_set": bool(key),
        }

    @profile_store_operation
    def named_chat_connections(self):
        """Internal atomic read of the saved connections for passive chat discovery."""
        with self._lock:
            rows = self._named_chat_rows(self._named_chat_store())
            return [(service_id, self._config(row["config"]), row["api_key"]) for service_id, row in rows.items()]

    @profile_store_operation
    def named_chat_services(self) -> list[dict]:
        with self._lock:
            rows = self._named_chat_rows(self._named_chat_store())
            return [
                self._public_named_chat_row(service_id, self._config(row["config"]), row["api_key"])
                for service_id, row in rows.items()
            ]

    @profile_store_operation
    def named_chat_service(self, service_id: str) -> tuple[LLMProviderConfig, str]:
        with self._lock:
            row = self._named_chat_rows(self._named_chat_store()).get(service_id)
            if row is None:
                raise SecretStorageError("NAMED_MODEL_SERVICE_NOT_FOUND")
            return self._config(row["config"]), row["api_key"]

    @profile_store_commit
    def save_named_chat_service(self, service_id: str, payload: dict, *, create: bool) -> dict:
        from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint

        fields = {"provider_type", "display_name", "quick_model", "deep_model", "base_url",
                  "protocol", "deployment", "enabled", "api_key", "clear_api_key"}
        if (type(service_id) is not str or not re.fullmatch(r"svc-[0-9a-f]{24}", service_id)
                or type(payload) is not dict or set(payload) - fields
                or any(type(payload[name]) is not bool for name in fields & {"enabled", "clear_api_key"} & payload.keys())
                or any(type(payload[name]) is not str for name in payload.keys() - {"enabled", "clear_api_key"})):
            raise ValueError("NAMED_MODEL_SETTINGS_REQUEST_INVALID")
        with _credential_mutation_fence(self._profile_lease), self._lock:
            store = self._named_chat_store()
            rows = self._named_chat_rows(store)
            current = rows.get(service_id)
            if current is None and not create:
                raise ValueError("NAMED_MODEL_SERVICE_NOT_FOUND")
            if current is None and len(rows) >= 8:
                raise ValueError("NAMED_MODEL_SERVICE_LIMIT")
            raw = dict(current["config"]) if current else asdict(DEFAULT_LLM_SETTINGS)
            raw.update({name: value.strip() if isinstance(value, str) else value
                        for name, value in payload.items() if name in raw})
            if (not raw["display_name"] or len(raw["display_name"]) > 80
                    or not all(0 < len(raw[name]) <= 512 for name in ("quick_model", "deep_model"))
                    or len(raw["base_url"]) > 512 or raw["provider_type"] == "offline-demo"):
                raise ValueError("NAMED_MODEL_SETTINGS_REQUEST_INVALID")
            try:
                config = self._config(raw)
                validate_user_endpoint(config)
            except ConfiguredModelError as exc:
                raise ValueError(exc.code) from None
            supplied = payload.get("api_key", "")
            if len(supplied) > 1024 or (supplied and not supplied.strip()) or (supplied and payload.get("clear_api_key")):
                raise ValueError("NAMED_MODEL_SETTINGS_REQUEST_INVALID")
            key = ""
            if not payload.get("clear_api_key"):
                key = supplied or (
                    current["api_key"] if current and
                    provider_connection_identity(self._config(current["config"])) == provider_connection_identity(config)
                    else ""
                )
            row = {"config": asdict(config), "api_key": key}
            if create and current is not None and current != row:
                raise ValueError("NAMED_MODEL_SERVICE_COMMAND_CONFLICT")
            if current != row:
                rows[service_id] = row
                store.save(json.dumps({"schema": "AQN-NAMED-MODEL-SERVICES/1", "services": rows}, ensure_ascii=False))
            return self._public_named_chat_row(service_id, config, key)

    def _legacy_config(self):
        if not self.settings_path.exists():
            return asdict(DEFAULT_LLM_SETTINGS)
        try:
            raw = json.loads(self.settings_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict): raise ValueError()
        except (ValueError, OSError) as exc:
            raise SecretStorageError("LEGACY_CONFIGURATION_INVALID") from exc
        return {key: raw.get(key, value) for key, value in asdict(LLMProviderConfig()).items()}

    @staticmethod
    def _config(raw):
        deployment = str(raw.get("deployment", "LEGACY_UNVERIFIED"))
        saved_output_tokens = int(raw.get("max_output_tokens", 512))
        output_tokens = effective_output_tokens(saved_output_tokens, deployment)
        if output_tokens != saved_output_tokens:
            # A local deployment cannot answer one complete structured role
            # response inside the remote-shaped saved envelope, and a truncated
            # answer is indistinguishable from a model that read nothing.  The
            # floor is applied where the saved settings are normalized so the
            # usage grant, the role route and the client all carry one number.
            _LOGGER.info(
                "local deployment output budget raised from %d to %d tokens"
                " (deployment=%s)", saved_output_tokens, output_tokens, deployment,
            )
        return LLMProviderConfig(
            provider_type=str(raw["provider_type"]), base_url=str(raw["base_url"]),
            quick_model=str(raw["quick_model"]), deep_model=str(raw["deep_model"]),
            timeout=float(raw["timeout"]), max_retries=int(raw["max_retries"]),
            protocol=str(raw.get("protocol", "openai-chat-completions")),
            deployment=deployment,
            api_key_ref=str(raw.get("api_key_ref", "AQN_MODEL_API_KEY")),
            reasoning_effort=(str(raw["reasoning_effort"]) if raw.get("reasoning_effort") else None),
            max_output_tokens=output_tokens,
            max_input_bytes=int(raw.get("max_input_bytes", 64_000)),
            capacity_context_tokens=(
                int(raw["capacity_context_tokens"])
                if raw.get("capacity_context_tokens") is not None else None
            ),
            capacity_context_source=str(raw.get("capacity_context_source", "UNKNOWN")),
            capacity_context_source_ref=(
                str(raw["capacity_context_source_ref"])
                if raw.get("capacity_context_source_ref") is not None else None
            ),
            capacity_context_observed_at=(
                str(raw["capacity_context_observed_at"])
                if raw.get("capacity_context_observed_at") is not None else None
            ),
            capacity_context_model_id=(
                str(raw["capacity_context_model_id"])
                if raw.get("capacity_context_model_id") is not None else None
            ),
            display_name=str(raw.get("display_name", "")),
            compatibility_profile=str(raw.get("compatibility_profile", "openai-compatible")),
            enabled=bool(raw.get("enabled", False)),
        )

    def _connection_envelope(self):
        if self.secret_store.legacy.exists():
            raise SecretStorageError("LEGACY_SECRET_REENTRY_REQUIRED")
        if not self.secrets_path.exists():
            return None
        try:
            envelope = json.loads(self.secret_store.read())
            if set(envelope) != {"schema", "config", "api_key"} or envelope["schema"] != "AQN-CONNECTION/1":
                raise ValueError()
            if type(envelope["api_key"]) is not str or type(envelope["config"]) is not dict:
                raise ValueError()
            return envelope
        except (ValueError, TypeError, KeyError) as exc:
            raise SecretStorageError("CONNECTION_STORAGE_INVALID") from exc

    def _binding(self):
        envelope = self._connection_envelope()
        if envelope is None:
            # Unprotected historical settings never become credential authority.
            return asdict(DEFAULT_LLM_SETTINGS), ""
        try:
            return asdict(self._config(envelope["config"])), envelope["api_key"]
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            raise SecretStorageError("CONNECTION_STORAGE_INVALID") from exc

    def _first_model_setup(self):
        envelope = self._connection_envelope()
        for path in (self.settings_path, self._service_preset_path):
            self._profile_lease.assert_store_path(path)
        if envelope is None:
            status = "CONFIGURED" if (
                self.settings_path.exists() or self._service_preset_path.exists()
                or self._named_chat_rows(self._named_chat_store())
            ) else "NOT_REQUIRED"
            return status, None

        raw = envelope["config"]
        state = raw.get("first_model_setup")
        try:
            config = self._config(raw)
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            raise SecretStorageError("CONNECTION_STORAGE_INVALID") from exc
        if "first_model_setup" not in raw:
            return "CONFIGURED", None
        if state == {"state": "PENDING"}:
            if config != DEFAULT_LLM_SETTINGS or envelope["api_key"]:
                raise SecretStorageError("CONNECTION_STORAGE_INVALID")
            if (self.settings_path.exists() or self._service_preset_path.exists()
                    or self._named_chat_rows(self._named_chat_store())):
                return "CONFIGURED", None
            return "REQUIRED", None
        if (type(state) is dict and set(state) == {"state", "command_key"}
                and state["state"] == "COMPLETED"
                and type(state["command_key"]) is str
                and 1 <= len(state["command_key"]) <= 128
                and config.enabled and config.quick_model == config.deep_model):
            return "CONFIGURED", (state["command_key"], config, envelope["api_key"])
        raise SecretStorageError("CONNECTION_STORAGE_INVALID")

    @profile_store_operation
    def first_model_setup_status(self) -> str:
        with self._lock:
            return self._first_model_setup()[0]

    @profile_store_commit
    def mark_new_profile_for_model_setup(self) -> None:
        with _credential_mutation_fence(self._profile_lease), self._lock:
            if (not self._profile_lease.created_profile_root or self.secrets_path.exists()
                    or self._first_model_setup()[0] != "NOT_REQUIRED"):
                return
            raw = asdict(DEFAULT_LLM_SETTINGS)
            raw["first_model_setup"] = {"state": "PENDING"}
            self.secret_store.save(json.dumps({
                "schema": "AQN-CONNECTION/1", "config": raw, "api_key": "",
            }, ensure_ascii=False))

    @profile_store_operation
    def replay_first_model_setup(self, command_key, config, api_key) -> bool:
        with self._lock:
            status, receipt = self._first_model_setup()
            if status == "REQUIRED":
                return False
            if receipt is None or receipt[0] != command_key:
                raise ValueError("FIRST_MODEL_SETUP_NOT_REQUIRED")
            if receipt[1] != config or not secrets.compare_digest(
                receipt[2].encode("utf-8"), api_key.encode("utf-8"),
            ):
                raise ValueError("FIRST_MODEL_SETUP_COMMAND_CONFLICT")
            return True

    @profile_store_commit
    def save_first_model_setup(self, command_key, config, api_key) -> None:
        with _credential_mutation_fence(self._profile_lease), self._lock:
            if self.replay_first_model_setup(command_key, config, api_key):
                return
            raw = asdict(config)
            raw["first_model_setup"] = {"state": "COMPLETED", "command_key": command_key}
            # The existing protected connection is the sole authority. This
            # commit neither writes the public cache nor issues a Paper route proof.
            self.secret_store.save(json.dumps({
                "schema": "AQN-CONNECTION/1", "config": raw, "api_key": api_key,
            }, ensure_ascii=False))

    def _saved_team_model_config(self) -> tuple[dict[str, Any], bool]:
        """Read the optional secret-free role configuration from settings.json."""
        if not self.settings_path.exists():
            return default_team_model_config(), False
        try:
            self._profile_lease.assert_store_path(self.settings_path)
            raw_bytes = self.settings_path.read_bytes()
            if len(raw_bytes) > 1_048_576:
                raise _MalformedSettingsDocument()
            raw = json.loads(raw_bytes.decode("utf-8"))
            if not isinstance(raw, dict):
                raise _MalformedSettingsDocument()
        except (ValueError, OSError, UnicodeDecodeError) as exc:
            raise SecretStorageError("SETTINGS_STORAGE_INVALID") from exc
        if "team_model_config" not in raw:
            return default_team_model_config(), False
        try:
            return normalize_team_model_config(raw["team_model_config"]), True
        except TeamModelConfigError as exc:
            raise SecretStorageError("TEAM_MODEL_SETTINGS_INVALID") from exc

    @profile_store_operation
    def team_model_settings(self) -> tuple[dict[str, Any], bool]:
        """Return sanitized team settings and whether the user explicitly saved them."""
        with self._lock:
            return self._saved_team_model_config()

    @profile_store_operation
    def connection_settings(self):
        with self._lock:
            raw, key = self._binding()
            return self._config(raw), key

    def _credential_artifact_digest_locked(self) -> str:
        """Hash only the public settings bytes and encrypted credential artifact."""
        if self.secret_store.legacy.exists():
            raise SecretStorageError("LEGACY_SECRET_REENTRY_REQUIRED")
        self._profile_lease.assert_store_path(self.settings_path)
        self._profile_lease.assert_store_path(self.secrets_path)
        if self.settings_path.exists():
            settings_raw = self.settings_path.read_bytes()
            if len(settings_raw) > 1_048_576:
                raise SecretStorageError("SETTINGS_STORAGE_INVALID")
        else:
            settings_raw = b"<SETTINGS_ABSENT>"
        if self.secrets_path.exists():
            encrypted_raw = self.secrets_path.read_bytes()
            if len(encrypted_raw) > 65_536:
                raise SecretStorageError("CONNECTION_STORAGE_INVALID")
        else:
            encrypted_raw = b"<CREDENTIAL_ABSENT>"
        digest = hashlib.sha256()
        digest.update(b"AQN-MODEL-CREDENTIAL-ARTIFACT/1\0")
        digest.update(len(settings_raw).to_bytes(8, "big"))
        digest.update(settings_raw)
        digest.update(len(encrypted_raw).to_bytes(8, "big"))
        digest.update(encrypted_raw)
        return digest.hexdigest()

    @profile_store_operation
    def _connection_settings_with_credential_binding(self):
        """Return one settings/key read plus a non-secret owner identity.

        The identity never contains decrypted key material. Callers that build
        product role clients must retain the exact in-process receipt; public
        status continues to expose neither this digest nor a credential.
        """
        with self._lock:
            raw, key = self._binding()
            config = self._config(raw)
            artifact_digest = self._credential_artifact_digest_locked()
            revision = _credential_revision(self._profile_lease)
            return config, key, artifact_digest, revision

    @profile_store_operation
    def _credential_binding_identity(self) -> tuple[str, int]:
        """Read the local encrypted-artifact identity without decrypting it."""
        with self._lock:
            return (
                self._credential_artifact_digest_locked(),
                _credential_revision(self._profile_lease),
            )

    @staticmethod
    def _model_route_error(code: str):
        from aq_next.paper_account_config import PaperAccountConfigError

        return PaperAccountConfigError(code)

    def _assert_model_route_owner(self, *, code: str = _MODEL_ROUTE_ERROR) -> None:
        if (
            self._model_route_module_epoch != _MODEL_ROUTE_MODULE_EPOCH
            or self._model_route_owner_process_id != os.getpid()
        ):
            raise self._model_route_error(code)

    @contextmanager
    def _model_route_store_fence(self, *, stale_code: str = _MODEL_ROUTE_ERROR):
        """Hold the original Lease, settings path, credential reader, and store lock."""
        self._assert_model_route_owner(code=stale_code)
        if type(self._profile_lease) is not ProfileLease:
            raise self._model_route_error(_MODEL_ROUTE_ERROR)
        with self._profile_lease.operation():
            with self._profile_lease.store_path_scope(self.settings_path):
                with _credential_dispatch_reader(self._profile_lease):
                    with self._lock:
                        self._assert_model_route_owner(code=stale_code)
                        yield None

    def _public_model_route_projection_locked(self) -> tuple[dict[str, Any], str]:
        """Validate only saved public settings; never inspect the key envelope."""
        try:
            self._profile_lease.assert_store_path(self.settings_path)
            raw_bytes = self.settings_path.read_bytes()
        except OSError as exc:
            raise _ModelRouteProjectionUnavailable("settings unavailable") from exc
        except ProfileLeaseError as exc:
            raise _ModelRouteProjectionUnavailable("settings path unverified") from exc
        if len(raw_bytes) > 1_048_576:
            raise _ModelRouteProjectionUnavailable("settings too large")
        if re.search(rb'"api_key"\s*:', raw_bytes, flags=re.IGNORECASE):
            raise _ModelRouteProjectionUnavailable("plaintext credential field present")
        try:
            raw = json.loads(
                raw_bytes.decode("utf-8"), object_pairs_hook=_model_route_unique_object,
            )
        except (ValueError, UnicodeDecodeError, TypeError) as exc:
            raise _ModelRouteProjectionUnavailable("settings document invalid") from exc
        if type(raw) is not dict:
            raise _ModelRouteProjectionUnavailable("settings root invalid")

        connection_fields = set(asdict(DEFAULT_LLM_SETTINGS))
        optional_capacity_fields = {
            "capacity_context_tokens", "capacity_context_source",
            "capacity_context_source_ref", "capacity_context_observed_at",
            "capacity_context_model_id",
        }
        if (
            not (connection_fields - optional_capacity_fields).issubset(raw)
            or set(raw) - connection_fields - {"team_model_config"}
        ):
            raise _ModelRouteProjectionUnavailable("public settings shape incomplete")
        default_connection = asdict(DEFAULT_LLM_SETTINGS)
        saved_connection = {
            name: raw.get(name, default_connection[name]) for name in connection_fields
        }
        from aq_next.providers.team_model_config import (
            TeamModelConfigError,
            default_team_model_config,
            normalize_team_model_config,
        )
        try:
            connection = asdict(self._config(saved_connection))
            if _model_route_json_bytes(connection) != _model_route_json_bytes(saved_connection):
                raise _ModelRouteProjectionUnavailable("connection settings not canonical")
            credential_ref = connection.get("api_key_ref")
            if type(credential_ref) is not str or not credential_ref.strip():
                raise _ModelRouteProjectionUnavailable("credential reference unavailable")
            team_model_config_saved = "team_model_config" in raw
            if team_model_config_saved:
                team_model_config = normalize_team_model_config(raw["team_model_config"])
                if (
                    _model_route_json_bytes(team_model_config)
                    != _model_route_json_bytes(raw["team_model_config"])
                ):
                    raise _ModelRouteProjectionUnavailable("team model settings not canonical")
            else:
                # This is the established legacy effective setting, marked as
                # unsaved so a caller cannot mistake it for user confirmation.
                team_model_config = default_team_model_config()
        except TeamModelConfigError as exc:
            raise _ModelRouteProjectionUnavailable("team model settings invalid") from exc
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise _ModelRouteProjectionUnavailable("connection settings invalid") from exc

        credential_reference_identity = hashlib.sha256(
            b"AQN-MODEL-ROUTE-CREDENTIAL-REFERENCE/1\0"
            + credential_ref.encode("utf-8")
        ).hexdigest()
        projection = {
            "schema": "AQN-MODEL-ROUTE-SETTINGS/1",
            "connection": connection,
            "credential_reference_identity": credential_reference_identity,
            "team_model_config": team_model_config,
            "team_model_config_saved": team_model_config_saved,
        }
        projection_digest = _model_route_digest(_MODEL_ROUTE_PROJECTION_DOMAIN, projection)
        return projection, projection_digest

    def _model_route_snapshot_locked(self) -> dict[str, Any]:
        """Capture a genuine public-settings and opaque credential identity snapshot."""
        try:
            artifact_identity = self._credential_binding_identity()
        except (ProfileLeaseError, SecretStorageError, OSError) as exc:
            raise self._model_route_error(_MODEL_ROUTE_ERROR) from exc
        if (
            type(artifact_identity) is not tuple
            or len(artifact_identity) != 2
            or type(artifact_identity[0]) is not str
            or _MODEL_ROUTE_DIGEST.fullmatch(artifact_identity[0]) is None
            or type(artifact_identity[1]) is not int
            or artifact_identity[1] < 0
        ):
            raise self._model_route_error(_MODEL_ROUTE_ERROR)
        artifact_digest, revision = artifact_identity

        witness = self._model_route_save_witness
        witness_matches = (
            type(witness) is tuple
            and len(witness) == 3
            and type(witness[0]) is str
            and witness[0] == self._model_route_owner_nonce
            and type(witness[1]) is str
            and witness[1] == artifact_digest
            and type(witness[2]) is int
            and witness[2] == revision
        )
        try:
            if not witness_matches:
                raise _ModelRouteProjectionUnavailable(
                    "no complete in-memory save witness"
                )
            projection, projection_digest = self._public_model_route_projection_locked()
            projection_error = None
            credential_reference_identity = projection["credential_reference_identity"]
        except _ModelRouteProjectionUnavailable:
            projection = None
            projection_digest = None
            projection_error = _MODEL_ROUTE_ERROR
            credential_reference_identity = None

        snapshot = {
            "schema": "AQN-MODEL-ROUTE-OWNER-SNAPSHOT/1",
            "settings_path": os.path.normcase(str(self.settings_path.resolve(strict=False))),
            "projection_digest": projection_digest,
            "credential_reference_identity": credential_reference_identity,
            "projection_error": projection_error,
            "encrypted_artifact_digest": artifact_digest,
            "credential_revision": revision,
        }
        source_state_digest = _model_route_digest(_MODEL_ROUTE_OWNER_STATE_DOMAIN, snapshot)
        previous_digest = self._model_route_last_state_digest
        previous_revision = self._model_route_last_credential_revision
        if previous_digest is None:
            self._model_route_owner_generation = 1
        elif source_state_digest != previous_digest:
            revision_delta = revision - (previous_revision if previous_revision is not None else revision)
            if revision_delta < 0:
                raise self._model_route_error(_MODEL_ROUTE_ERROR)
            self._model_route_owner_generation += max(1, revision_delta)
        self._model_route_last_state_digest = source_state_digest
        self._model_route_last_credential_revision = revision
        return {
            "projection": projection,
            "projection_digest": projection_digest,
            "state": "READY" if projection is not None else "NOT_READY",
            "source_state_digest": source_state_digest,
            "generation": self._model_route_owner_generation,
            "blocker_code": None if projection is not None else _MODEL_ROUTE_ERROR,
        }

    def public_model_route_projection(self) -> dict[str, Any]:
        """Return the no-decrypt projection contract for the later Bootstrap.

        The exact result has ``schema``, ``state``, ``projection``,
        ``projection_digest``, ``generation``, and ``blockers``. For READY,
        Bootstrap copies ``projection_digest`` and ``generation`` into the
        prospective seed. ``projection`` contains only the saved public
        LLMProviderConfig fields, credential reference identity, normalized
        team model settings, and whether those team settings were saved. It
        contains neither an API key nor encrypted bytes. The opaque encrypted
        artifact digest and credential revision are bound into owner state and
        its observation digest; this projection does not certify credential
        availability, provider eligibility, deployment rights, or execution.
        READY additionally requires this original store instance's in-memory
        witness from a fully completed save whose current opaque artifact
        identity still matches. A reconstructed store without its own
        successful save witness remains NOT_READY.
        """
        from aq_next.paper_account_config import PaperAccountConfigError

        try:
            with self._model_route_store_fence():
                snapshot = self._model_route_snapshot_locked()
        except PaperAccountConfigError as exc:
            # This projection's owner-fence and snapshot producers emit only
            # _MODEL_ROUTE_ERROR. Errors from observe/pin must remain visible.
            if exc.code != _MODEL_ROUTE_ERROR:
                raise
            snapshot = None
        except (ProfileLeaseError, SecretStorageError, OSError):
            snapshot = None
        if snapshot is None:
            return {
                "schema": _MODEL_ROUTE_PROJECTION_SCHEMA,
                "state": "NOT_READY",
                "projection": None,
                "projection_digest": None,
                "generation": None,
                "blockers": [{"owner": "MODEL_ROUTE", "code": _MODEL_ROUTE_ERROR}],
            }
        blockers = (
            [] if snapshot["state"] == "READY" else
            [{"owner": "MODEL_ROUTE", "code": snapshot["blocker_code"]}]
        )
        return {
            "schema": _MODEL_ROUTE_PROJECTION_SCHEMA,
            "state": snapshot["state"],
            "projection": snapshot["projection"],
            "projection_digest": snapshot["projection_digest"],
            "generation": snapshot["generation"],
            "blockers": blockers,
        }

    def observe_config6_generation(self, *, subject: object):
        """Issue an exact MODEL_ROUTE snapshot bound to an owner-issued subject."""
        from aq_next.paper_account_config import (
            AdmissionBlocker,
            CONFIG6_OWNER_GENERATION_SCHEMA,
            Config6OwnerGenerationObservation,
            PaperAccountConfigError,
            validate_config6_owner_generation_observation,
            validate_config6_prospective_subject,
        )

        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise self._model_route_error("ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID") from exc
        with self._model_route_store_fence():
            snapshot = self._model_route_snapshot_locked()
            blockers = (
                () if snapshot["state"] == "READY" else
                (AdmissionBlocker("MODEL_ROUTE", snapshot["blocker_code"]),)
            )
            observation = Config6OwnerGenerationObservation(
                schema=CONFIG6_OWNER_GENERATION_SCHEMA,
                owner_id="MODEL_ROUTE",
                owner_instance_nonce=self._model_route_owner_nonce,
                observation_generation=snapshot["generation"],
                subject_digest=verified_subject.prospective_candidate_digest,
                source_state_digest=snapshot["source_state_digest"],
                state=snapshot["state"],
                blockers=blockers,
            )
            try:
                verified = validate_config6_owner_generation_observation(
                    observation,
                    expected_owner="MODEL_ROUTE",
                    expected_subject_digest=verified_subject.prospective_candidate_digest,
                )
            except PaperAccountConfigError as exc:
                raise self._model_route_error("ACCOUNT_CONFIG_OWNER_GENERATION_INVALID") from exc
            identity = id(verified)
            owner_ref = weakref.ref(self)
            reference = weakref.ref(
                verified,
                lambda current, observation_id=identity, store_ref=owner_ref:
                    _drop_model_route_observation(store_ref, observation_id, current),
            )
            for old_identity, entry in tuple(self._model_route_observations.items()):
                if entry[0]() is None:
                    self._model_route_observations.pop(old_identity, None)
            self._model_route_observations[identity] = (
                reference, _model_route_observation_snapshot(verified),
            )
            return verified

    @contextmanager
    def pin_config6_generation(
        self,
        observed: object,
        *,
        own_commit_continuation: object | None = None,
    ) -> Iterator[None]:
        """Hold this store's original settings/credential fence through account save."""
        from aq_next.paper_account_config import (
            PaperAccountConfigError,
            validate_config6_owner_generation_observation,
        )

        if own_commit_continuation is not None:
            raise self._model_route_error(
                "PAPER_CONFIG6_OWNER_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
            )
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner="MODEL_ROUTE",
            )
        except PaperAccountConfigError as exc:
            raise self._model_route_error("ACCOUNT_CONFIG_OWNER_GENERATION_INVALID") from exc
        with self._model_route_store_fence(stale_code=_MODEL_ROUTE_STALE):
            try:
                snapshot = self._model_route_snapshot_locked()
            except (PaperAccountConfigError, ProfileLeaseError, SecretStorageError, OSError) as exc:
                raise self._model_route_error(_MODEL_ROUTE_STALE) from exc
            issued = self._model_route_observations.get(id(verified))
            exact_issued = (
                issued is not None and issued[0]() is verified
                and issued[1] == _model_route_observation_snapshot(verified)
            )
            exact_current = (
                exact_issued
                and verified.owner_instance_nonce == self._model_route_owner_nonce
                and verified.observation_generation == snapshot["generation"]
                and verified.source_state_digest == snapshot["source_state_digest"]
                and verified.state == snapshot["state"]
                and tuple((item.owner, item.code) for item in verified.blockers)
                == (() if snapshot["state"] == "READY" else (("MODEL_ROUTE", _MODEL_ROUTE_ERROR),))
            )
            if not exact_current:
                raise self._model_route_error(_MODEL_ROUTE_STALE)
            if verified.state != "READY":
                raise self._model_route_error(_MODEL_ROUTE_ERROR)
            yield None

    @profile_store_operation
    def config(self) -> LLMProviderConfig:
        with self._lock:
            if self.secret_store.legacy.exists():
                return self._config(self._legacy_config())
            return self.connection_settings()[0]

    @profile_store_operation
    def api_key(self) -> str:
        return self.connection_settings()[1]

    @staticmethod
    def _service_preset_binding(config: LLMProviderConfig) -> str:
        identity = json.dumps(provider_connection_identity(config)).encode("utf-8")
        return hashlib.sha256(identity).hexdigest()

    def _read_service_preset(self, config: LLMProviderConfig) -> str | None:
        try:
            path = self._profile_lease.assert_store_path(self._service_preset_path)
            with path.open("rb") as stream:
                row = json.loads(stream.read(512))
        except (OSError, ValueError, ProfileLeaseError):
            return None
        if type(row) is not dict or row.get("connection") != self._service_preset_binding(config):
            return None
        return _display_service_preset(
            row.get("service_preset"), provider_type=config.provider_type, deployment=config.deployment,
        )

    def _write_service_preset(self, config: LLMProviderConfig, preset: str | None) -> None:
        if preset is None and not self._service_preset_path.exists():
            return
        value = {"connection": self._service_preset_binding(config), "service_preset": preset}
        atomic_write(self._service_preset_path, json.dumps(value).encode("utf-8"), profile_lease=self._profile_lease)

    @profile_store_operation
    def public_config(self) -> dict[str, Any]:
        with self._lock:
            try:
                config, key = self.connection_settings()
                value = asdict(config)
                value.update(api_key_set=bool(key), secret_status="PROTECTED" if key else "NOT_SET")
            except SecretStorageError as exc:
                try:
                    config = self._config(self._legacy_config())
                except (SecretStorageError, ValueError, TypeError, KeyError):
                    config = DEFAULT_LLM_SETTINGS
                value = asdict(config)
                value.update(api_key_set=False, secret_status=str(exc))
            value["service_preset"] = self._read_service_preset(config)
            try:
                team_config, team_config_saved = self._saved_team_model_config()
                team_config_error = None
            except SecretStorageError as exc:
                team_config = default_team_model_config()
                team_config_saved = True
                team_config_error = str(exc)
            value["team_model_config"] = team_config
            value["team_model_config_saved"] = team_config_saved
            from aq_next.research.team_capacity import build_team_capacity_diagnostics
            value["capacity_diagnostics"] = build_team_capacity_diagnostics(
                value, team_config, configuration_valid=team_config_error is None,
            )
            value["team_model_status"] = team_model_status(value, team_config)
            if team_config_error:
                value["team_model_status"] = [
                    {
                        "role_id": item["role_id"],
                        "configuration": "NOT_READY",
                        "readiness": "NOT_READY",
                        "reason": team_config_error,
                    }
                    for item in value["team_model_status"]
                ]
                value["team_model_config_error"] = team_config_error
            return value

    @profile_store_operation
    def merged_config(self, payload: dict[str, Any]) -> Any:
        """Return the configuration ``save(payload)`` would persist.

        Exposed so the product command boundary can validate the effective
        endpoint *before* it is stored.  Saving an endpoint that the model
        loader will later refuse (for example a public plain-HTTP host under a
        local deployment) used to be accepted here and only surfaced much later
        as an unexplained failure to open the Paper host.
        """
        with self._lock:
            try:
                current, _key = self._binding()
            except SecretStorageError:
                current = asdict(DEFAULT_LLM_SETTINGS)
            merged = dict(current)
            for name in merged:
                if name in payload and (name == "reasoning_effort" or payload[name] is not None):
                    merged[name] = payload[name]
            return self._config(merged)

    @profile_store_commit
    def save(self, payload: dict[str, Any]) -> dict[str, Any]:
        with _credential_mutation_fence(self._profile_lease), self._lock:
            if type(payload) is not dict:
                raise SecretStorageError("MODEL_SETTINGS_REQUEST_INVALID")
            clear_api_key = payload.get("clear_api_key", False)
            if type(clear_api_key) is not bool:
                raise SecretStorageError("MODEL_SETTINGS_REQUEST_INVALID")
            api_key = payload.get("api_key")
            if "api_key" in payload and type(api_key) is not str:
                raise SecretStorageError("MODEL_SETTINGS_REQUEST_INVALID")
            if api_key and not api_key.strip():
                raise SecretStorageError("MODEL_SETTINGS_REQUEST_INVALID")
            replace_key = bool(api_key) or clear_api_key

            try:
                current, key = self._binding()
            except SecretStorageError:
                if not replace_key:
                    raise
                current, key = asdict(DEFAULT_LLM_SETTINGS), ""
            previous_config = self._config(current)
            for name in current:
                if name in payload and (name == "reasoning_effort" or payload[name] is not None):
                    current[name] = payload[name]
            config = self._config(current)
            same_connection = provider_connection_identity(config) == provider_connection_identity(previous_config)
            preset_supplied = "service_preset" in payload
            preset = payload.get("service_preset")
            service_preset = _display_service_preset(
                preset, provider_type=config.provider_type, deployment=config.deployment,
            )
            if preset_supplied and preset is not None and service_preset is None:
                raise SecretStorageError("MODEL_SETTINGS_REQUEST_INVALID")

            # Validate the effective connection before reading optional public
            # role settings. Only known document corruption may be reset by an
            # explicit credential replacement/clear; storage and lease errors
            # remain fail-closed.
            team_config_supplied = "team_model_config" in payload
            if team_config_supplied:
                try:
                    team_model_config = normalize_team_model_config(payload["team_model_config"])
                except TeamModelConfigError as exc:
                    raise SecretStorageError(exc.code) from exc
                team_config_saved = True
            else:
                try:
                    team_model_config, team_config_saved = self._saved_team_model_config()
                except SecretStorageError as exc:
                    known_corrupt_document = isinstance(
                        exc.__cause__,
                        (json.JSONDecodeError, UnicodeDecodeError, _MalformedSettingsDocument),
                    )
                    if (
                        not replace_key
                        or str(exc) != "SETTINGS_STORAGE_INVALID"
                        or not known_corrupt_document
                    ):
                        raise
                    team_model_config, team_config_saved = default_team_model_config(), False

            # Both settings.json and secrets.dpapi are parts of the credential
            # identity. A display-only change must leave both files untouched.
            if preset_supplied and not replace_key and config == previous_config:
                try:
                    same_team = not team_config_supplied or self._saved_team_model_config() == (team_model_config, True)
                except SecretStorageError:
                    same_team = False
                if same_team:
                    self._write_service_preset(config, service_preset)
                    return self.public_config()

            if clear_api_key:
                key = ""
            elif api_key:
                key = api_key
            elif not same_connection:
                # A blank key means "keep" only for the same connection.  It
                # must never transfer a credential to a newly selected target.
                key = ""
            envelope = dict(schema="AQN-CONNECTION/1", config=asdict(config), api_key=key)
            # A prior route proof is no longer valid once this original save
            # begins publishing a new envelope/cache pair. Failures from this
            # point leave the owner without a route witness.
            self._model_route_save_witness = None
            self.secret_store.save(json.dumps(envelope, ensure_ascii=False))
            # This explicit credential replacement/clear retires the old plaintext.
            # No legacy credential is read or copied into the new envelope.
            if replace_key and self.secret_store.legacy.exists():
                self.secret_store.legacy.unlink()
            public_value = asdict(config)
            if team_config_saved:
                public_value["team_model_config"] = team_model_config
            public_bytes = json.dumps(
                public_value, ensure_ascii=False, indent=2,
            ).encode("utf-8")
            atomic_write(
                self.settings_path,
                public_bytes,
                profile_lease=self._profile_lease,
            )
            if self.settings_path.read_bytes() == public_bytes:
                identity = self._credential_binding_identity()
                if (
                    type(identity) is tuple
                    and len(identity) == 2
                    and type(identity[0]) is str
                    and _MODEL_ROUTE_DIGEST.fullmatch(identity[0]) is not None
                    and type(identity[1]) is int
                    and identity[1] >= 0
                ):
                    self._model_route_save_witness = (
                        self._model_route_owner_nonce,
                        identity[0],
                        identity[1],
                    )
            if preset_supplied or not same_connection:
                self._write_service_preset(config, service_preset)
            return self.public_config()
