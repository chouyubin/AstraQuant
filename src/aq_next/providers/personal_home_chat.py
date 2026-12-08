"""Explicit conversation with saved model services, isolated from account tools and history."""

from collections import OrderedDict
from dataclasses import replace
from hashlib import sha256
from ipaddress import ip_address
import json
from pathlib import Path
from secrets import token_hex
from threading import RLock
from time import monotonic
from urllib.parse import urlsplit

from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.providers.budgeted import BudgetStore, BudgetedProviderError
from aq_next.providers.chat_connection_snapshot import (
    check_key, directory_check, model_capability_entry, project_check, recent_checks,
)
from aq_next.providers.configured_model import (
    ConfiguredModelCapability, ConfiguredModelError, configured_provider_id, validate_user_endpoint,
)
from aq_next.providers.openai_compatible import (
    MANUAL_REASONING_LEVELS, PROBED_REASONING_LEVELS,
    _XIAOMI_MIMO_CATALOG_2026_09_22, mimo_token_plan_thinking,
    provider_connection_identity, reasoning_effort_status,
)
from aq_next.providers.secret_store import SecretStorageError, _credential_dispatch_gate
from aq_next.providers.settings import LLMSettingsStore


_HISTORY_LIMIT = 4
_HISTORY = OrderedDict()
_HISTORY_LOCK = RLock()


def _service_scope(lease, service_id, config, api_key, model):
    identity = (service_id, model, provider_connection_identity(config), sha256(api_key.encode()).hexdigest())
    return lease, identity


def _history_messages(scope, keys):
    messages = []
    with _HISTORY_LOCK:
        for key in keys:
            prior = _HISTORY.get(key)
            if prior is None or prior[0] != scope:
                raise ValueError("PERSONAL_CHAT_HISTORY_UNAVAILABLE")
            messages.extend(({"role": "user", "content": prior[1]},
                             {"role": "assistant", "content": prior[2]}))
    return messages


def _remember_turn(scope, prompt, reply):
    key = token_hex(16)
    with _HISTORY_LOCK:
        _HISTORY[key] = (scope, prompt, reply[:2_000])
        if len(_HISTORY) > 256:
            _HISTORY.popitem(last=False)
    return key


def saved_chat_configuration_blocker(config, *, allow_remote=False) -> str | None:
    if not config.enabled:
        return "MODEL_NOT_ENABLED"
    if not configured_provider_id(config.provider_type, config.protocol):
        return "MODEL_PROVIDER_NOT_CONFIGURED"
    try:
        validate_user_endpoint(config)
        if allow_remote and config.deployment == "USER_CONFIGURED_REMOTE":
            return None
        hostname = urlsplit(config.base_url).hostname
        if hostname == "localhost":
            loopback = True
        else:
            loopback = ip_address(hostname or "").is_loopback
    except (ConfiguredModelError, ValueError):
        loopback = False
    if config.deployment != "USER_CONFIGURED_LOCAL" or not loopback:
        return "PERSONAL_CHAT_LOOPBACK_MODEL_REQUIRED"
    return None


def _saved_models(config) -> tuple[str, ...]:
    return tuple(dict.fromkeys(model for model in (config.quick_model, config.deep_model) if model and len(model) <= 512))


def _apply_input_limit(row, limit, origin):
    input_limit = row.get("input_token_limit")
    if input_limit and (limit is None or input_limit < limit):
        return input_limit, "input_limit"
    return limit, origin


def _capabilities(config, rows):
    models = _saved_models(config)
    by_model = {row["id"]: row for row in rows}
    if config.deployment == "USER_CONFIGURED_REMOTE":
        result = {}
        for model in models:
            row = by_model.get(model, {})
            advertised = row.get("supported_reasoning_efforts")
            limit, origin, levels = None, "unknown", []
            if (config.base_url.rstrip("/") == "https://api.openai.com/v1"
                    and config.protocol in {"openai-chat-completions", "openai-responses"}
                    and model == "gpt-5-2025-08-07"):
                limit, origin, levels = 400000, "preset", ["minimal", "low", "medium", "high"]
            elif mimo_token_plan_thinking(config.base_url, config.protocol, model):
                limit = _XIAOMI_MIMO_CATALOG_2026_09_22[model]["context_window"]
                origin, levels = "preset", ["enabled", "disabled"]
            if row.get("loaded_context_tokens"):
                limit, origin = row["loaded_context_tokens"], "detected"
            elif row.get("context_window") or row.get("training_context_tokens"):
                limit = row.get("context_window") or row["training_context_tokens"]
                origin = "preset" if row.get("context_source") == "model_catalog" else "directory"
            elif (limit is None and config.capacity_context_model_id == model
                    and config.capacity_context_tokens and config.capacity_context_source in {"MANUAL_DECLARED", "PROVIDER_REPORTED"}):
                limit = config.capacity_context_tokens
                origin = "manual" if config.capacity_context_source == "MANUAL_DECLARED" else "directory"
            limit, origin = _apply_input_limit(row, limit, origin)
            if isinstance(advertised, list) or limit is not None:
                result[model] = {"context_limit": limit, "context_origin": origin, "reasoning_levels": levels,
                                 "reasoning_effort_status": "PRESET" if levels else "UNKNOWN"}
                if isinstance(advertised, list):
                    result[model].update(reasoning_effort_status=reasoning_effort_status(row),
                                         reasoning_levels=list(advertised))
                if row.get("reasoning_control"):
                    result[model]["reasoning_control"] = row["reasoning_control"]
        return result
    result = {}
    for model in models:
        row = by_model.get(model, {})
        limit = row.get("loaded_context_tokens")
        origin = "detected" if limit else "unknown"
        if not limit and config.capacity_context_source == "MANUAL_DECLARED" and config.capacity_context_model_id == model:
            limit, origin = config.capacity_context_tokens, "manual"
        if not limit and row.get("context_window") and row.get("context_source") not in {
            "max_context_length", "top_provider.max_context_length", "token_limits.max_context_length", "lm_studio.max_context_length",
        }:
            limit, origin = row["context_window"], "directory"
        limit, origin = _apply_input_limit(row, limit, origin)
        result[model] = {"context_limit": limit, "context_origin": origin,
                         "theoretical_context": (row.get("training_context_tokens") or row.get("maximum_context_tokens")
                                                 or row.get("context_window")),
                         "reasoning_effort_status": reasoning_effort_status(row),
                         "reasoning_levels": row.get("supported_reasoning_efforts", [])}
        if row.get("reasoning_control"):
            result[model]["reasoning_control"] = row["reasoning_control"]
    return result


def _connection_id(provider_type, protocol, deployment, base_url):
    fields = json.dumps([provider_type, protocol, deployment, base_url], separators=(",", ":"))
    return sha256(fields.encode()).hexdigest()


def _config_connection_id(config):
    return _connection_id(config.provider_type, config.protocol, config.deployment, config.base_url)


def _model_option(model, provider, protocol, service_id, label, remote, levels, connection_id):
    return {"model": model, "provider": provider, "protocol": protocol, "service_id": service_id,
            "service_label": label, "remote": remote, "reasoning_levels": [], "reasoning_effort_status": "UNKNOWN",
            "context_origin": "unknown", "context_limit": None, **levels,
            "connection_id": connection_id}


def _manual_levels(config, capability, *, directory_checked):
    if (directory_checked and config.provider_type == "openai-compatible"
            and config.protocol in {"openai-chat-completions", "openai-responses"}
            and capability.get("reasoning_effort_status", "UNKNOWN") == "UNKNOWN"
            and not capability.get("reasoning_levels")):
        return MANUAL_REASONING_LEVELS
    return ()


def chat_options(store: LLMSettingsStore, payload: object) -> dict:
    if (type(payload) is not dict or set(payload) - {"service_id"}
            or ("service_id" in payload and (type(payload["service_id"]) is not str
                or not payload["service_id"] or len(payload["service_id"]) > 128))):
        raise ValueError("PERSONAL_CHAT_REQUEST_INVALID")
    try:
        config, api_key = store.connection_settings()
        default_remote = config.deployment == "USER_CONFIGURED_REMOTE" and bool(api_key)
        blocker = saved_chat_configuration_blocker(config, allow_remote=default_remote)
    except (ProfileLeaseError, SecretStorageError, OSError, ValueError):
        config = None
        default_remote = False
        blocker = "MODEL_SETTINGS_UNAVAILABLE"
    saved_models = () if blocker else _saved_models(config)
    blocker = blocker or (None if saved_models else "MODEL_CONFIGURATION_SAVE_REQUIRED")
    checks = recent_checks(store)
    models = []

    def append_service(service_id, connection, key, label):
        provider = configured_provider_id(connection.provider_type, connection.protocol)
        if not provider or not connection.enabled:
            return
        remote = connection.deployment == "USER_CONFIGURED_REMOTE"
        saved = _saved_models(connection)
        snapshots = {model: checks.get(check_key(service_id, connection, key, model)) for model in saved}
        directory = directory_check(store, connection, key)
        evidence = {model: model_capability_entry(model, snapshots[model], directory) for model in saved}
        caps = _capabilities(connection, [row for row, _ in evidence.values() if row is not None])
        for model in saved:
            capability = caps.get(model, {})
            evidence_row, timing = evidence[model]
            models.append({
                **_model_option(model, provider, connection.protocol, service_id, label, remote,
                                capability, _config_connection_id(connection)),
                **project_check(snapshots[model]),
                **(timing or {"capability_checked_at": None, "capability_freshness": "UNVERIFIED"}),
                "manual_reasoning_levels": list(_manual_levels(
                    connection, capability, directory_checked=evidence_row is not None,
                )),
            })

    if saved_models:
        append_service("default", config, api_key, urlsplit(config.base_url).hostname or "")
    for service_id, connection, key in store.named_chat_connections():
        append_service(service_id, connection, key, connection.display_name)
    return {"models": models, "context_scopes": ["message-only", "recent-personal"],
            "history_limit": _HISTORY_LIMIT, "blocker": None if models else blocker}


def chat(
    root: str | Path, *, profile_lease, store: LLMSettingsStore, payload: object,
    thread_exchange=None, local_research_exchange=None, remote_grant_check=None,
) -> dict:
    exchange = local_research_exchange or thread_exchange
    required = {"command_key", "message", "model", "reasoning_effort", "context_scope"}
    if (
        type(payload) is not dict
        or not required.issubset(payload)
        or set(payload) - (required | {"service_id", "allow_remote", "history_keys", "connection_id", "context_tokens",
                                      "reasoning_effort_manual"})
        or any(type(payload[key]) is not str or not payload[key].strip()
               for key in ("command_key", "message", "model"))
        or len(payload["command_key"]) > 128
        or len(payload["message"]) > 2000
        or len(payload["model"]) > 512
        or payload["context_scope"] not in ("message-only", "recent-personal")
    ):
        raise ValueError("PERSONAL_CHAT_REQUEST_INVALID")
    service_id = payload.get("service_id", "default")
    history_keys = payload.get("history_keys", [])
    opted_remote = payload.get("allow_remote", False)
    if (type(service_id) is not str or not service_id or len(service_id) > 128
            or type(opted_remote) is not bool
            or type(history_keys) is not list or len(history_keys) > _HISTORY_LIMIT
            or any(type(key) is not str or len(key) != 32 for key in history_keys)
            or len(set(history_keys)) != len(history_keys)
            or (exchange is not None and bool(history_keys))
            or (exchange is None and bool(history_keys) != (payload["context_scope"] == "recent-personal"))
            or (local_research_exchange is not None and (thread_exchange is not None or opted_remote))):
        raise ValueError("PERSONAL_CHAT_REQUEST_INVALID")
    from aq_next.home_conversation import contains_sensitive_home_text
    if contains_sensitive_home_text(payload["message"]):
        raise ValueError("HOME_CHAT_SENSITIVE_INPUT_REJECTED")
    reasoning_effort = payload["reasoning_effort"]
    manual_reasoning = payload.get("reasoning_effort_manual", False)
    if type(manual_reasoning) is not bool or (manual_reasoning and reasoning_effort not in MANUAL_REASONING_LEVELS):
        raise ValueError("PERSONAL_CHAT_REASONING_UNVERIFIED")
    if reasoning_effort is not None and reasoning_effort not in PROBED_REASONING_LEVELS:
        raise ValueError("PERSONAL_CHAT_REASONING_UNVERIFIED")

    command_key = payload["command_key"].strip()
    model = payload["model"]
    gate = _credential_dispatch_gate(profile_lease)
    if not gate.acquire_reader(monotonic() + 5.0):
        raise ValueError("MODEL_SETTINGS_BUSY")
    try:
        if service_id == "default":
            config, api_key = store.connection_settings()
        else:
            config, api_key = store.named_chat_service(service_id)
        remote = config.deployment == "USER_CONFIGURED_REMOTE"
        if local_research_exchange is not None and config.deployment != "USER_CONFIGURED_LOCAL":
            raise ValueError("HOME_RESEARCH_LOCAL_MODEL_REQUIRED")
        if remote and not opted_remote and "service_id" in payload:
            raise ValueError("PERSONAL_CHAT_REMOTE_CONFIRMATION_REQUIRED")
        if remote and opted_remote and payload.get("connection_id") != _config_connection_id(config):
            raise ValueError("PERSONAL_CHAT_REMOTE_SELECTION_CHANGED")
        blocker = saved_chat_configuration_blocker(config, allow_remote=remote and opted_remote)
        if blocker:
            raise ValueError(blocker)
        if model not in _saved_models(config):
            raise ValueError("MODEL_CONFIGURATION_SAVE_REQUIRED")
        if remote and not api_key:
            raise ValueError("MODEL_CREDENTIAL_MISSING")
        requested = payload.get("context_tokens")
        if requested is not None and (type(requested) is not int or not 1 <= requested <= 16_777_216):
            raise ValueError("PERSONAL_CHAT_CONTEXT_INVALID")
        caps = {}
        directory_checked = False
        if reasoning_effort or "context_tokens" in payload:
            identity = check_key(service_id, config, api_key, model)
            snapshot = recent_checks(store).get(identity)
            row, _ = model_capability_entry(model, snapshot, directory_check(store, config, api_key))
            directory_checked = row is not None
            rows = [row] if directory_checked else []
            caps = _capabilities(config, rows).get(model, {})
        if manual_reasoning:
            if reasoning_effort not in _manual_levels(config, caps, directory_checked=directory_checked):
                raise ValueError("PERSONAL_CHAT_REASONING_UNVERIFIED")
        elif reasoning_effort and reasoning_effort not in caps.get("reasoning_levels", []):
            raise ValueError("PERSONAL_CHAT_REASONING_UNVERIFIED")
        limit = caps.get("context_limit")
        if requested and limit and requested > limit:
            raise ValueError("PERSONAL_CHAT_CONTEXT_LIMIT_CHANGED")
        window = requested or limit
        scope = _service_scope(profile_lease, service_id, config, api_key, model)
        prompt = payload["message"].strip()
        if exchange is None:
            messages = _history_messages(scope, history_keys)
        else:
            route = "personal:" + sha256(json.dumps(
                [service_id, model, _config_connection_id(config)], separators=(",", ":"),
            ).encode()).hexdigest()
            prior, messages = exchange(
                route, prompt, payload["context_scope"] == "recent-personal", {
                    "reasoning_effort": reasoning_effort, "context_scope": payload["context_scope"],
                    "context_tokens": requested,
                    **({"reasoning_effort_manual": True} if manual_reasoning else {}),
            },
            )
            if prior is not None:
                return prior
        if local_research_exchange is None:
            messages.append({"role": "user", "content": prompt})
        capability = ConfiguredModelCapability(
            replace(config, reasoning_effort=None), api_key,
        )
        grant_id = "personal-home-chat@1"
        account_id = "personal-home-chat-settings"
        if service_id != "default":
            suffix = ":" + sha256(service_id.encode()).hexdigest()[:24]
            grant_id += suffix
            account_id += suffix
        client = capability.create_usage_client(
            store=BudgetStore(Path(root) / "model-budget.sqlite3", profile_lease=profile_lease),
            grant_id=grant_id, grant_version=1,
            account_id=account_id, selected_model=model,
            selected_reasoning_effort=reasoning_effort,
            reported_reasoning_efforts=caps.get("reasoning_levels", ()),
            manual_reasoning_effort=manual_reasoning,
        )
        removed = 0
        while True:
            prepared = client.prepare_request(messages)
            # Conservative UTF-8 wire bound including templates/framing and output reserve.
            estimate = len(prepared.wire_bytes) + 32 * (1 + len(messages))
            if not window or estimate + prepared.max_output_tokens <= window:
                break
            if len(messages) < 3:
                raise ValueError("PERSONAL_CHAT_CONTEXT_TOO_SMALL")
            messages = messages[2:]
            removed += 1
        if remote and remote_grant_check:
            remote_grant_check(config, api_key)
        response = client.complete_with_metadata(
            f"personal-home-chat:{command_key}", messages,
            expected_body_digest=prepared.body_digest,
        )
        result = response.receipt
    except (ConfiguredModelError, BudgetedProviderError, ProfileLeaseError, SecretStorageError) as exc:
        raise ValueError(getattr(exc, "code", None) or "PERSONAL_CHAT_MODEL_UNAVAILABLE") from None
    except OSError:
        raise ValueError("PERSONAL_CHAT_MODEL_UNAVAILABLE") from None
    finally:
        gate.release_reader()
    return {
        "command_key": command_key, "reply": result.content,
        "model": result.model, "reported_model": response.response_reported_model,
        "provider": result.provider_id,
        "protocol": config.protocol, "reasoning_effort": reasoning_effort,
        "reasoning_effort_manual": manual_reasoning,
        "context_scope": payload["context_scope"], "cached": result.cached,
        "service_id": service_id, "history_key": (
            _remember_turn(scope, prompt, result.content) if exchange is None else None
        ),
        "context_tokens": window, "context_origin": ("manual_budget" if requested else caps.get("context_origin", "unknown")),
        "input_estimate": estimate, "reserved_output_tokens": prepared.max_output_tokens, "omitted_history_turns": removed,
        "execution_authority": False,
    }
