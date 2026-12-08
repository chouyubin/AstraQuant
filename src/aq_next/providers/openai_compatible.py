from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
import json
import re
import socket
from time import monotonic
from typing import Any, Callable, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

from aq_next.providers.native_protocols import (
    ANTHROPIC_MESSAGES,
    GOOGLE_GEMINI_GENERATE_CONTENT,
    NATIVE_PROTOCOLS,
    build_native_request_body,
    native_endpoint,
    native_headers,
    native_model_details,
    native_model_next_page,
    parse_native_completion,
    provider_type_for_protocol,
)


_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
_MAX_NATIVE_MODEL_DIRECTORY_PAGES = 20
_MAX_LOCAL_CONTEXT_TOKENS = 16_777_216
_LLAMA_MODEL_OWNERS = ("llamacpp", "llama.cpp")


def reasoning_effort_status(model_detail: Mapping[str, Any]) -> str:
    """Identify the source of a list, including an explicitly empty one."""
    if isinstance(model_detail.get("supported_reasoning_efforts"), list):
        return "PRESET" if model_detail.get("reasoning_effort_source") == "model_catalog" else "PROVIDER_REPORTED"
    return "UNKNOWN"


def _local_models_endpoint(base_url: str):
    parsed = urlparse(base_url)
    if (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost", "::1"}
            and parsed.path.rstrip("/") in {"", "/v1"}):
        return parsed
    return None

# A loopback deployment decodes one structured role answer at local speed, so a
# remote-shaped output envelope can cut the JSON before the contract is complete
# (observed: the market analyst answer was truncated at 512 tokens while it
# already carried the real open/high/low/close series).  Local deployments
# therefore keep a floor for one complete answer; remote deployments keep
# exactly the budget the operator saved.
LOCAL_OUTPUT_TOKEN_FLOOR = 1_536
# The role observation contract refuses a route wider than this
# (``aq_next.research.observation`` bounds every bounded role answer at 2 048),
# so the local ceiling is the product bound rather than an extra local opinion.
LOCAL_OUTPUT_TOKEN_CEILING = 2_048
LOCAL_DEPLOYMENT_IDS = frozenset({"USER_CONFIGURED_LOCAL"})


def effective_output_tokens(configured: int, deployment: str) -> int:
    """Return the output budget a saved connection is allowed to use.

    ``configured`` is what the operator saved.  A local deployment below the
    floor is raised to it (and the raise is recorded by the caller), every
    other deployment is returned unchanged so remote cost stays predictable.
    """
    if deployment in LOCAL_DEPLOYMENT_IDS and 0 < configured < LOCAL_OUTPUT_TOKEN_FLOOR:
        return LOCAL_OUTPUT_TOKEN_FLOOR
    return configured

OPENAI_REASONING_LEVELS = ("minimal", "low", "medium", "high")
REASONING_SWITCH_VALUES = ("enabled", "disabled")
MANUAL_REASONING_LEVELS = ("none", *OPENAI_REASONING_LEVELS, "xhigh", "max", "ultra")
PROBED_REASONING_LEVELS = (*MANUAL_REASONING_LEVELS, *REASONING_SWITCH_VALUES)


def _reported_reasoning_efforts(item: Mapping[str, Any]) -> list[str] | None:
    capabilities = item.get("capabilities")
    if not isinstance(capabilities, Mapping):
        capabilities = {}
    reasoning = item.get("reasoning")
    studio = capabilities.get("reasoning")
    for advertised in (
        item.get("supported_reasoning_efforts"),
        item.get("reasoning_efforts"),
        item.get("supported_reasoning_levels"),
        capabilities.get("supported_reasoning_efforts"),
        capabilities.get("reasoning_efforts"),
        capabilities.get("supported_reasoning_levels"),
        reasoning.get("supported_efforts") if isinstance(reasoning, Mapping) else None,
        studio.get("allowed_options") if isinstance(studio, Mapping) else None,
    ):
        if not isinstance(advertised, list):
            continue
        levels = []
        for entry in advertised:
            effort = entry.get("effort") if isinstance(entry, Mapping) else entry
            if isinstance(effort, str) and effort in PROBED_REASONING_LEVELS and effort not in levels:
                levels.append(effort)
        return levels
    return None

# Xiaomi's public model directory currently advertises ids but omits token
# limits. Keep this narrow fallback keyed to the official origin and the
# published catalog (2026-09-22); endpoint-advertised values always take
# precedence. The model probe still requires the live directory to list the
# selected id before this metadata can be used.
_XIAOMI_MIMO_CATALOG_2026_09_22 = {
    "mimo-v2.6-pro": {"context_window": 1_048_576, "max_output_tokens": 131_072},
    "mimo-v2.6-flash": {"context_window": 1_048_576, "max_output_tokens": 131_072},
    "mimo-v2.6-pro-ultraspeed": {"context_window": 1_048_576, "max_output_tokens": 131_072},
}
_XIAOMI_MIMO_CATALOG_SOURCE = "xiaomi_official_model_catalog_2026-09-22"


class _RejectRedirects(HTTPRedirectHandler):
    """Keep credentials on the exact endpoint selected by the user."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


_DEFAULT_OPENER = build_opener(_RejectRedirects()).open


class ConnectionStatus(StrEnum):
    CONNECTED = "CONNECTED"
    CONNECTED_NO_MODEL_DIRECTORY = "CONNECTED_NO_MODEL_DIRECTORY"
    AUTH_FAILED = "AUTH_FAILED"
    MODEL_NOT_FOUND = "MODEL_NOT_FOUND"
    TIMEOUT = "TIMEOUT"
    UNREACHABLE = "UNREACHABLE"
    REDIRECT_REJECTED = "REDIRECT_REJECTED"
    OFFLINE_DEMO_PROVIDER = "OFFLINE_DEMO_PROVIDER"


def _validate_provider_protocol(provider_type: str, protocol: str) -> None:
    if provider_type not in {"openai-compatible", "anthropic", "google-gemini", "offline-demo"}:
        raise ValueError(f"unsupported provider_type: {provider_type}")
    if protocol not in {"openai-chat-completions", "openai-responses", *NATIVE_PROTOCOLS}:
        raise ValueError(f"unsupported protocol: {protocol}")
    expected_provider = provider_type_for_protocol(protocol)
    if expected_provider is not None and provider_type != expected_provider:
        raise ValueError("provider_type does not match the native protocol")
    if protocol in {"openai-chat-completions", "openai-responses"} and provider_type not in {
        "openai-compatible", "offline-demo",
    }:
        raise ValueError("provider_type does not match the OpenAI protocol")


@dataclass(frozen=True)
class ModelDirectoryConfig:
    """Connection-only settings for an optional model directory."""

    provider_type: str
    base_url: str
    protocol: str
    deployment: str
    compatibility_profile: str
    timeout: float
    max_retries: int = 0

    def __post_init__(self) -> None:
        _validate_provider_protocol(self.provider_type, self.protocol)
        if not self.base_url.strip():
            raise ValueError("base_url is required")
        if not 0 < self.timeout <= 30:
            raise ValueError("directory timeout is invalid")



@dataclass(frozen=True)
class LLMProviderConfig:
    provider_type: str = "offline-demo"
    base_url: str = "http://127.0.0.1:1234/v1"
    quick_model: str = "gpt-4o-mini"
    deep_model: str = "gpt-4o-mini"
    timeout: float = 30.0
    max_retries: int = 2
    protocol: str = "openai-chat-completions"
    deployment: str = "LEGACY_UNVERIFIED"
    api_key_ref: str = "AQN_MODEL_API_KEY"
    reasoning_effort: str | None = None
    max_output_tokens: int = 512
    max_input_bytes: int = 64_000
    capacity_context_tokens: int | None = None
    capacity_context_source: str = "UNKNOWN"
    capacity_context_source_ref: str | None = None
    capacity_context_observed_at: str | None = None
    capacity_context_model_id: str | None = None
    display_name: str = ""
    compatibility_profile: str = "openai-compatible"
    enabled: bool = False

    def __post_init__(self) -> None:
        _validate_provider_protocol(self.provider_type, self.protocol)
        if self.deployment not in {"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE", "MANAGED_LOCAL", "TEST_REMOTE", "OFFLINE", "LEGACY_UNVERIFIED"}:
            raise ValueError(f"unsupported deployment: {self.deployment}")
        unconfigured = (self.provider_type == "offline-demo" and self.deployment == "OFFLINE"
                        and self.enabled is False and (self.base_url, self.quick_model, self.deep_model) == ("", "", ""))
        if not unconfigured:
            if not self.base_url.strip():
                raise ValueError("base_url is required")
            if not self.quick_model.strip() or not self.deep_model.strip():
                raise ValueError("quick_model and deep_model are required")
        if self.timeout <= 0:
            raise ValueError("timeout must be positive")
        if self.max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if not isinstance(self.api_key_ref, str) or not self.api_key_ref.strip():
            raise ValueError("api_key_ref is required")
        if self.reasoning_effort is not None and self.reasoning_effort not in PROBED_REASONING_LEVELS:
            raise ValueError("reasoning_effort is invalid")
        if not isinstance(self.max_output_tokens, int) or self.max_output_tokens < 1:
            raise ValueError("max_output_tokens must be positive")
        if not isinstance(self.max_input_bytes, int) or self.max_input_bytes < 1:
            raise ValueError("max_input_bytes must be positive")
        if self.capacity_context_source not in {"UNKNOWN", "MANUAL_DECLARED", "PROVIDER_REPORTED"}:
            raise ValueError("capacity_context_source is invalid")
        if self.capacity_context_source == "UNKNOWN":
            if self.capacity_context_tokens is not None:
                raise ValueError("unknown capacity cannot declare a context limit")
            if self.capacity_context_source_ref is not None or self.capacity_context_observed_at is not None:
                raise ValueError("unknown capacity cannot carry source metadata")
            if self.capacity_context_model_id is not None:
                raise ValueError("unknown capacity cannot bind a model id")
        else:
            if (type(self.capacity_context_tokens) is not int
                    or not 1 <= self.capacity_context_tokens <= 10_000_000_000):
                raise ValueError("capacity_context_tokens must be positive")
            if (not isinstance(self.capacity_context_source_ref, str)
                    or not self.capacity_context_source_ref.strip()
                    or len(self.capacity_context_source_ref) > 512):
                raise ValueError("capacity_context_source_ref is invalid")
            if (not isinstance(self.capacity_context_model_id, str)
                    or not self.capacity_context_model_id.strip()
                    or len(self.capacity_context_model_id) > 512):
                raise ValueError("capacity_context_model_id is required")
            if not isinstance(self.capacity_context_observed_at, str):
                raise ValueError("capacity_context_observed_at is required")
            from datetime import datetime
            try:
                instant = datetime.fromisoformat(self.capacity_context_observed_at)
                if instant.tzinfo is None or instant.utcoffset() is None:
                    raise ValueError
            except (TypeError, ValueError, OverflowError):
                raise ValueError("capacity_context_observed_at is invalid") from None
        if not isinstance(self.display_name, str) or len(self.display_name) > 256:
            raise ValueError("display_name is invalid")
        if not isinstance(self.compatibility_profile, str) or not self.compatibility_profile.strip():
            raise ValueError("compatibility_profile is required")
        if not isinstance(self.enabled, bool):
            raise ValueError("enabled must be boolean")


@dataclass(frozen=True)
class ProviderConnectionResult:
    status: ConnectionStatus
    model: str
    message: str
    latency_ms: int | None = None


class ProviderRequestError(RuntimeError):
    def __init__(self, status: ConnectionStatus, message: str):
        super().__init__(message)
        self.status = status


def _base_url(value: str) -> str:
    return value.strip().rstrip("/") + "/"


def _endpoint(base_url: str, path: str) -> str:
    parsed = urlparse(base_url.strip())
    try:
        parsed.port
    except ValueError as exc:
        raise ValueError("invalid endpoint port") from exc
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("invalid endpoint URL")
    normalized = _base_url(base_url)
    if "/v1/" in normalized or re.search(r"/v[0-9]+/?$", parsed.path):
        return urljoin(normalized, path.lstrip("/"))
    return urljoin(normalized, "v1/" + path.lstrip("/"))


def provider_connection_identity(config: LLMProviderConfig | ModelDirectoryConfig) -> tuple[str, ...]:
    """Canonical identity to which an in-memory or persisted key is bound."""
    raw = config.base_url.strip()
    parsed = urlparse(raw)
    try:
        port = parsed.port
    except ValueError:
        endpoint = raw
    else:
        host = (parsed.hostname or "").casefold().rstrip(".")
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        scheme = parsed.scheme.casefold()
        if port is not None and not (
            (scheme == "https" and port == 443) or (scheme == "http" and port == 80)
        ):
            host = f"{host}:{port}"
        path = parsed.path.rstrip("/") or "/"
        endpoint = f"{scheme}://{host}{path}"
        if parsed.username or parsed.password or parsed.query or parsed.fragment:
            endpoint = raw
    return (
        config.provider_type,
        endpoint,
        config.protocol,
        config.deployment,
        config.compatibility_profile,
    )


def mimo_token_plan_thinking(base_url: str, protocol: str, model: str) -> bool:
    return (base_url.rstrip("/") in {
                "https://token-plan-cn.xiaomimimo.com/v1",
                "https://api.xiaomimimo.com/v1",
            }
            and protocol == "openai-chat-completions"
            and model in _XIAOMI_MIMO_CATALOG_2026_09_22)


def mimo_request_options(base_url: str, protocol: str) -> dict[str, Any]:
    """Return the bounded wire options required by Xiaomi MiMo.

    MiMo-V2.5 enables thinking by default.  Its ``max_tokens`` budget includes
    both reasoning and visible output, so a strict JSON research response can
    be truncated to ``{"`` even though the HTTP request succeeded.  The Paper
    team contract needs a complete JSON object and already performs its own
    deterministic validation; disable the hidden reasoning stream for the
    structured Chat Completions call.  The check is limited to Xiaomi's
    official origin and never changes another OpenAI-compatible provider.
    """
    try:
        parsed = urlparse(base_url.strip())
    except (AttributeError, ValueError):
        return {}
    host = (parsed.hostname or "").casefold().rstrip(".")
    if protocol == "openai-chat-completions" and host == "api.xiaomimimo.com":
        return {"thinking": {"type": "disabled"}}
    return {}


def effective_request_options(
    base_url: str,
    protocol: str,
    request_options: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Compose provider-owned wire options with the user's route options.

    This is the single composition rule used before request hashing, provider
    dispatch, and durable route-journal validation.  The serialized route keeps
    only user options; endpoint-derived options remain reproducible from its
    exact endpoint identity and protocol.
    """
    derived = mimo_request_options(base_url, protocol)
    if request_options is None:
        user_options: dict[str, Any] = {}
    elif isinstance(request_options, Mapping):
        try:
            encoded = json.dumps(
                dict(request_options), ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
            user_options = json.loads(encoded)
        except (TypeError, ValueError) as exc:
            raise ValueError("request_options must be finite JSON") from exc
        if not isinstance(user_options, dict):
            raise ValueError("request_options must encode an object")
    else:
        raise ValueError("request_options must be a mapping")

    if protocol == ANTHROPIC_MESSAGES:
        return {
            name: user_options[name] for name in ("temperature", "top_p", "native_reasoning_effort")
            if name in user_options
        }
    if protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        allowed = {"temperature", "top_p", "seed", "frequency_penalty", "presence_penalty", "native_reasoning_effort"}
        return {name: value for name, value in user_options.items() if name in allowed}
    effort = user_options.pop("reasoning_effort", None)
    if effort is not None:
        if effort not in PROBED_REASONING_LEVELS:
            raise ValueError("reasoning_effort is invalid")
        if effort in REASONING_SWITCH_VALUES:
            thinking = {"type": effort}
            if "thinking" in user_options and user_options["thinking"] != thinking:
                raise ValueError("request options conflict with the reasoning switch")
            user_options["thinking"] = thinking
        elif protocol == "openai-responses" or base_url.rstrip("/") == "https://openrouter.ai/api/v1":
            user_options.setdefault("reasoning", {"effort": effort})
        else:
            user_options["reasoning_effort"] = effort
    for name, expected in derived.items():
        if name == "thinking" and name in user_options:
            val = user_options[name]
            if isinstance(val, dict) and set(val) == {"type"} and val.get("type") in REASONING_SWITCH_VALUES:
                continue
        if name in user_options and user_options[name] != expected:
            raise ValueError("request options conflict with provider-owned wire options")
    return {**derived, **user_options}


def chat_completion_token_limit(model: str) -> str:
    """Select the wire token-limit field for documented OpenAI reasoning families."""
    model = model.lower().removeprefix("openai/")
    if re.match(r"(?:o[134]|gpt-[56])(?:[.-]|$)", model):
        return "max_completion_tokens"
    return "max_tokens"


def extract_chat_tool_message(message: Mapping[str, Any]) -> dict[str, Any]:
    """Keep only Chat Completions fields needed to continue a tool turn."""
    content = message.get("content")
    calls = message.get("tool_calls")
    if content is not None and not isinstance(content, str):
        raise ValueError("invalid tool completion content")
    result = {"role": "assistant", "content": content}
    if calls is not None and (not isinstance(calls, list) or len(calls) > 16):
        raise ValueError("invalid tool completion calls")
    if calls:
        normalized = []
        seen = set()
        for call in calls:
            function = call.get("function") if isinstance(call, Mapping) else None
            if not isinstance(function, Mapping) or call.get("type") != "function":
                raise ValueError("invalid tool completion function")
            call_id, name, arguments = call.get("id"), function.get("name"), function.get("arguments")
            if (not isinstance(call_id, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", call_id)
                    or call_id in seen or not isinstance(name, str)
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name)
                    or not isinstance(arguments, str) or len(arguments) > 8192):
                raise ValueError("invalid tool completion arguments")
            seen.add(call_id)
            normalized.append({"id": call_id, "type": "function", "function": {
                "name": name, "arguments": arguments,
            }})
        result["tool_calls"] = normalized
    elif not content or not content.strip():
        raise ValueError("empty tool completion")
    for field in ("reasoning_content", "reasoning"):
        value = message.get(field)
        if isinstance(value, str):
            result[field] = value[:16_384]
    return result


class OpenAICompatibleProvider:
    """Small dependency-free OpenAI-compatible HTTP client.

    Secrets are accepted only as an in-memory argument. They are never included
    in exceptions, result messages, request logs, or serialized provider config.
    """

    def __init__(self, config: LLMProviderConfig | ModelDirectoryConfig, api_key: str | None = None, *, opener=None):
        self.config = config
        self._api_key = api_key or ""
        self._opener = _DEFAULT_OPENER if opener is None else opener
        self._last_model_details: tuple[dict[str, Any], ...] | None = None

    def _request(
        self, method: str, path: str, *, payload: Mapping[str, Any] | None = None,
        model: str | None = None, query: Mapping[str, str] | None = None,
        timeout_seconds: float | None = None,
        max_retries: int | None = None, local_metadata: bool = False,
    ) -> dict[str, Any]:
        if self.config.protocol in NATIVE_PROTOCOLS:
            headers = native_headers(self.config.protocol, self._api_key)
            try:
                endpoint = native_endpoint(
                    self.config.base_url, self.config.protocol,
                    "generateContent" if path == "generateContent" else path,
                    model=model, query=query,
                )
            except (AttributeError, ValueError) as exc:
                raise ProviderRequestError(
                    ConnectionStatus.UNREACHABLE, "Provider endpoint URL is invalid"
                ) from exc
        else:
            headers = {"Accept": "application/json"}
            if self._api_key:
                headers["Authorization"] = f"Bearer {self._api_key}"
            try:
                endpoint = _endpoint(self.config.base_url, path)
                if local_metadata and path in {"props", "api/ps", "api/v1/models"}:
                    endpoint = urljoin(endpoint, "/" + path)
            except (AttributeError, ValueError) as exc:
                raise ProviderRequestError(
                    ConnectionStatus.UNREACHABLE, "Provider endpoint URL is invalid"
                ) from exc
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = Request(endpoint, data=body, headers=headers, method=method)
        request_timeout = float(self.config.timeout) if timeout_seconds is None else min(
            float(self.config.timeout), float(timeout_seconds),
        )
        if request_timeout <= 0:
            raise ProviderRequestError(ConnectionStatus.TIMEOUT, "Provider request timed out")
        retries = self.config.max_retries if max_retries is None else max_retries
        if type(retries) is not int or retries < 0:
            raise ValueError("max_retries override must be a non-negative integer")
        attempts = retries + 1
        last_error: ProviderRequestError | None = None
        for attempt in range(attempts):
            try:
                with self._opener(request, timeout=request_timeout) as response:
                    response_url = response.geturl() if hasattr(response, "geturl") else request.full_url
                    if response_url != request.full_url:
                        raise ProviderRequestError(
                            ConnectionStatus.REDIRECT_REJECTED,
                            "Provider redirects are not allowed",
                        )
                    raw = response.read(_MAX_RESPONSE_BYTES + 1)
                    if len(raw) > _MAX_RESPONSE_BYTES:
                        raise ProviderRequestError(
                            ConnectionStatus.UNREACHABLE, "Provider response exceeded the size limit"
                        )
                decoded = json.loads(raw.decode("utf-8")) if raw else {}
                if not isinstance(decoded, Mapping):
                    raise ProviderRequestError(
                        ConnectionStatus.UNREACHABLE, "Provider response was not a JSON object"
                    )
                return dict(decoded)
            except HTTPError as exc:
                if 300 <= exc.code < 400:
                    raise ProviderRequestError(
                        ConnectionStatus.REDIRECT_REJECTED,
                        "Provider redirects are not allowed",
                    ) from exc
                if exc.code in (401, 403):
                    raise ProviderRequestError(ConnectionStatus.AUTH_FAILED, "Provider authentication failed") from exc
                if exc.code == 404:
                    raise ProviderRequestError(ConnectionStatus.MODEL_NOT_FOUND, "Provider endpoint or model was not found") from exc
                if exc.code in (408, 504):
                    last_error = ProviderRequestError(ConnectionStatus.TIMEOUT, "Provider request timed out")
                else:
                    last_error = ProviderRequestError(ConnectionStatus.UNREACHABLE, f"Provider returned HTTP {exc.code}")
            except (TimeoutError, socket.timeout) as exc:
                last_error = ProviderRequestError(ConnectionStatus.TIMEOUT, "Provider request timed out")
            except (URLError, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                last_error = ProviderRequestError(ConnectionStatus.UNREACHABLE, "Provider could not be reached")
            if attempt + 1 < attempts:
                continue
        raise last_error or ProviderRequestError(ConnectionStatus.UNREACHABLE, "Provider request failed")

    @staticmethod
    def _model_ids(payload: Mapping[str, Any], protocol: str = "openai-chat-completions") -> set[str]:
        if protocol in NATIVE_PROTOCOLS:
            return {item["id"] for item in native_model_details(protocol, payload)}
        values = payload.get("data", [])
        if not isinstance(values, list):
            return set()
        return {str(item.get("id")) for item in values if isinstance(item, Mapping) and item.get("id")}

    @staticmethod
    def _positive_token_limit(value: Any) -> int | None:
        if isinstance(value, bool):
            return None
        if isinstance(value, int):
            return value if value > 0 else None
        if isinstance(value, str) and value.isascii() and value.isdigit():
            parsed = int(value)
            return parsed if parsed > 0 else None
        return None

    @classmethod
    def _model_details(
        cls, payload: Mapping[str, Any], *, base_url: str = ""
    ) -> tuple[dict[str, Any], ...]:
        values = payload.get("data", [])
        if not isinstance(values, list):
            return ()
        loopback = _local_models_endpoint(base_url) is not None
        by_id: dict[str, dict[str, Any]] = {}
        for item in values:
            if not isinstance(item, Mapping) or not item.get("id"):
                continue
            model_id = str(item["id"])
            top_provider = item.get("top_provider")
            if not isinstance(top_provider, Mapping):
                top_provider = {}
            token_limits = item.get("token_limits")
            if not isinstance(token_limits, Mapping):
                token_limits = {}
            context_window = None
            context_source = "not_advertised"
            for source, value in (
                ("context_length", item.get("context_length")),
                ("context_window", item.get("context_window")),
                ("max_model_len", item.get("max_model_len")),
                ("top_provider.context_length", top_provider.get("context_length")),
                ("token_limits.context_length", token_limits.get("context_length")),
                ("token_limits.context_window", token_limits.get("context_window")),
                ("token_limits.max_model_len", token_limits.get("max_model_len")),
                ("max_context_length", item.get("max_context_length")),
                ("top_provider.max_context_length", top_provider.get("max_context_length")),
                ("token_limits.max_context_length", token_limits.get("max_context_length")),
            ):
                parsed = cls._positive_token_limit(value)
                if parsed is not None:
                    context_window, context_source = parsed, source
                    break
            max_output_tokens = None
            for value in (
                item.get("max_output_tokens"),
                item.get("max_completion_tokens"),
                top_provider.get("max_completion_tokens"),
                token_limits.get("max_output_tokens"),
                token_limits.get("max_completion_tokens"),
            ):
                parsed = cls._positive_token_limit(value)
                if parsed is not None:
                    max_output_tokens = parsed
                    break
            if (urlparse(base_url.strip()).hostname or "").casefold().rstrip(".") == "api.xiaomimimo.com":
                catalog = _XIAOMI_MIMO_CATALOG_2026_09_22.get(model_id)
                if catalog is not None:
                    if context_window is None:
                        context_window = catalog["context_window"]
                        context_source = _XIAOMI_MIMO_CATALOG_SOURCE
                    if max_output_tokens is None:
                        max_output_tokens = catalog["max_output_tokens"]
            llama_context = {}
            meta = item.get("meta")
            if loopback and item.get("owned_by") in _LLAMA_MODEL_OWNERS and isinstance(meta, Mapping):
                # llama.cpp b10970 advertises the running per-slot size separately
                # from the model's training size on this exact directory row.
                for key, field in (("n_ctx", "loaded_context_tokens"), ("n_ctx_train", "training_context_tokens")):
                    count = meta.get(key)
                    if type(count) is int and 0 < count <= _MAX_LOCAL_CONTEXT_TOKENS:
                        llama_context[field] = count
            reasoning_levels = _reported_reasoning_efforts(item)
            gateway = item.get("reasoning")
            if base_url.rstrip("/") == "https://openrouter.ai/api/v1" and isinstance(gateway, Mapping):
                if "supported_efforts" in gateway and gateway["supported_efforts"] is None:
                    reasoning_levels = ["none", "minimal", "low", "medium", "high", "xhigh", "max"]
                elif "supported_efforts" not in gateway and reasoning_levels is None:
                    reasoning_levels = []
                if reasoning_levels and gateway.get("mandatory") is True:
                    reasoning_levels = [level for level in reasoning_levels if level != "none"]
            by_id.setdefault(model_id, {
                "id": model_id,
                "context_window": context_window,
                "max_output_tokens": max_output_tokens,
                "context_source": context_source,
                **llama_context,
                **({"supported_reasoning_efforts": reasoning_levels} if reasoning_levels is not None else {}),
            })
        return tuple(by_id[key] for key in sorted(by_id))

    def _local_model_metadata(self, directory, loaded_models):
        """Read runtime metadata only on the selected local service origin."""
        parsed = _local_models_endpoint(self.config.base_url)
        if parsed is None:
            return {}
        entries = directory.get("data")
        if not isinstance(entries, list):
            return {}
        owners = {r.get("owned_by") for r in entries if isinstance(r, dict) and isinstance(r.get("owned_by"), str)}
        llama_ids = {r["id"] for r in entries if isinstance(r, dict)
                     and isinstance(r.get("id"), str) and r.get("owned_by") in _LLAMA_MODEL_OWNERS}
        if llama_ids:
            llama_ids -= loaded_models
            if not llama_ids:
                return {}
            path = "props"
        elif parsed.port == 11434 or "library" in owners:
            path = "api/ps"
        elif parsed.port == 1234 or owners.intersection({"organization_owner", "lmstudio", "lm-studio"}):
            path = "api/v1/models"
        else:
            return {}
        try:
            body = self._request("GET", path, timeout_seconds=1.5, max_retries=0, local_metadata=True)
            pairs = []
            if path == "props":
                size = body.get("default_generation_settings", {}).get("n_ctx")
                ids = body.get("model_aliases", [])
                pairs = [(m, size) for m in ids if isinstance(m, str)] if isinstance(ids, list) else []
                pairs.append((body.get("model_alias"), size))
                # Older single-model servers identify their loaded artifact by path.
                for row in entries:
                    if (isinstance(row, dict) and row.get("id") in llama_ids
                            and body.get("model_path") and body["model_path"] == row.get("meta", {}).get("path")):
                        pairs.append((row.get("id"), size))
            elif path == "api/ps":
                pairs = [(r.get("model") or r.get("name"), r.get("context_length")) for r in body["models"]]
            else:
                return self._lm_studio_metadata(body.get("models"))
            return {model: {"loaded_context_tokens": count} for model, count in pairs if isinstance(model, str)
                    and (path != "props" or model in llama_ids)
                    and type(count) is int and 0 < count <= _MAX_LOCAL_CONTEXT_TOKENS}
        except (ProviderRequestError, ValueError, TypeError, AttributeError, KeyError):
            return {}

    @classmethod
    def _lm_studio_metadata(cls, models):
        if not isinstance(models, list):
            return {}
        details = {}
        for model in models:
            if not isinstance(model, Mapping) or model.get("type") == "embedding":
                continue
            key = model.get("key")
            if not isinstance(key, str) or not key:
                continue
            detail = {}
            limit = cls._positive_token_limit(model.get("max_context_length"))
            if limit is not None and limit <= _MAX_LOCAL_CONTEXT_TOKENS:
                detail.update(context_window=limit, context_source="lm_studio.max_context_length",
                              maximum_context_tokens=limit)
            efforts = _reported_reasoning_efforts(model)
            capabilities = model.get("capabilities")
            if isinstance(capabilities, Mapping) and isinstance(capabilities.get("reasoning"), Mapping):
                options = capabilities["reasoning"].get("allowed_options")
                if isinstance(options, list) and options and all(value in ("on", "off") for value in options):
                    detail["reasoning_control"] = "switch"
            if efforts is None and isinstance(capabilities, Mapping) and capabilities.get("reasoning") is False:
                efforts = []
            if efforts is not None:
                detail["supported_reasoning_efforts"] = efforts
            details.setdefault(key, dict(detail))

            instances = model.get("loaded_instances")
            if not isinstance(instances, list):
                continue
            for instance in instances:
                if not isinstance(instance, Mapping):
                    continue
                instance_id = instance.get("id")
                if not isinstance(instance_id, str) or not instance_id:
                    continue
                instance_detail = dict(detail)
                config = instance.get("config")
                size = config.get("context_length") if isinstance(config, Mapping) else None
                if type(size) is int and 0 < size <= _MAX_LOCAL_CONTEXT_TOKENS:
                    instance_detail["loaded_context_tokens"] = size
                    if len(instances) == 1:
                        details[key]["loaded_context_tokens"] = size
                if instance_id != key:
                    details.setdefault(instance_id, instance_detail)
                elif "loaded_context_tokens" in instance_detail:
                    details[key]["loaded_context_tokens"] = instance_detail["loaded_context_tokens"]
        return details

    def test_connection(
        self, *, model: str | None = None,
        observe_model: Callable[[Mapping[str, Any]], None] | None = None,
    ) -> ProviderConnectionResult:
        if isinstance(self.config, ModelDirectoryConfig):
            raise ValueError("a model configuration is required")
        selected = model or self.config.quick_model
        started = monotonic()
        try:
            if self.config.protocol in NATIVE_PROTOCOLS or observe_model is not None:
                details = self.list_model_details()
                selected_details = next((item for item in details if item["id"] == selected), None)
                if (
                    self.config.protocol == GOOGLE_GEMINI_GENERATE_CONTENT
                    and selected_details is not None
                    and selected_details.get("generate_content") is False
                ):
                    return ProviderConnectionResult(
                        ConnectionStatus.MODEL_NOT_FOUND, selected,
                        "Model does not advertise GenerateContent support",
                        int((monotonic() - started) * 1000),
                    )
                if selected_details is not None and observe_model is not None:
                    observe_model(selected_details)
                models = {item["id"] for item in details}
            else:
                payload = self._request("GET", "models")
                models = self._model_ids(payload, self.config.protocol)
            if not models:
                return ProviderConnectionResult(
                    ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY,
                    selected,
                    "Endpoint returned no models; inference test is still required",
                    int((monotonic() - started) * 1000),
                )
            if selected not in models:
                return ProviderConnectionResult(ConnectionStatus.MODEL_NOT_FOUND, selected, "Model was not advertised by the provider", int((monotonic() - started) * 1000))
            return ProviderConnectionResult(ConnectionStatus.CONNECTED, selected, "Provider connection succeeded", int((monotonic() - started) * 1000))
        except ProviderRequestError as exc:
            if exc.status is ConnectionStatus.MODEL_NOT_FOUND:
                return ProviderConnectionResult(
                    ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY,
                    selected,
                    "Endpoint did not expose a model directory; inference test is still required",
                    int((monotonic() - started) * 1000),
                )
            return ProviderConnectionResult(exc.status, selected, str(exc), int((monotonic() - started) * 1000))

    def list_models(self) -> tuple[str, ...]:
        """Return advertised ids when the optional models directory exists."""
        if self.config.protocol in NATIVE_PROTOCOLS:
            details_by_id: dict[str, dict[str, Any]] = {}
            directory_deadline = monotonic() + float(self.config.timeout)
            query: dict[str, str] = (
                {"limit": "1000"}
                if self.config.protocol == ANTHROPIC_MESSAGES
                else {"pageSize": "1000"}
            )
            cursor_name = "after_id" if self.config.protocol == ANTHROPIC_MESSAGES else "pageToken"
            seen_cursors: set[str] = set()
            for page_index in range(_MAX_NATIVE_MODEL_DIRECTORY_PAGES):
                remaining = directory_deadline - monotonic()
                if remaining <= 0:
                    raise ProviderRequestError(ConnectionStatus.TIMEOUT, "Provider model directory lookup timed out")
                payload = self._request(
                    "GET", "models", query=query, timeout_seconds=remaining, max_retries=0,
                )
                if monotonic() >= directory_deadline:
                    raise ProviderRequestError(ConnectionStatus.TIMEOUT, "Provider model directory lookup timed out")
                for item in native_model_details(self.config.protocol, payload):
                    details_by_id.setdefault(item["id"], item)
                try:
                    next_page = native_model_next_page(self.config.protocol, payload)
                except ValueError as exc:
                    raise ProviderRequestError(
                        ConnectionStatus.UNREACHABLE, "Provider model directory pagination was invalid",
                    ) from exc
                if next_page is None:
                    break
                next_name, next_value = next_page
                if next_name != cursor_name or next_value in seen_cursors:
                    raise ProviderRequestError(
                        ConnectionStatus.UNREACHABLE, "Provider model directory pagination was invalid",
                    )
                if page_index + 1 == _MAX_NATIVE_MODEL_DIRECTORY_PAGES:
                    raise ProviderRequestError(
                        ConnectionStatus.UNREACHABLE, "Provider model directory exceeded the page limit",
                    )
                seen_cursors.add(next_value)
                query = ({"limit": "1000", next_name: next_value}
                         if self.config.protocol == ANTHROPIC_MESSAGES
                         else {"pageSize": "1000", next_name: next_value})
            else:
                raise ProviderRequestError(
                    ConnectionStatus.UNREACHABLE, "Provider model directory exceeded the page limit",
                )
            self._last_model_details = tuple(details_by_id[key] for key in sorted(details_by_id))
        else:
            payload = self._request("GET", "models")
            self._last_model_details = self._model_details(payload, base_url=self.config.base_url)
            loaded_models = {row["id"] for row in self._last_model_details if "loaded_context_tokens" in row}
            local_metadata = self._local_model_metadata(payload, loaded_models)
            for row in self._last_model_details:
                supplement = local_metadata.get(row["id"], {})
                if row["context_window"] is None and "context_window" in supplement:
                    row.update(context_window=supplement["context_window"], context_source=supplement["context_source"])
                for field in ("loaded_context_tokens", "maximum_context_tokens", "supported_reasoning_efforts", "reasoning_control"):
                    if field in supplement:
                        row.setdefault(field, supplement[field])
        return tuple(item["id"] for item in self._last_model_details)

    def list_model_details(self) -> tuple[dict[str, Any], ...]:
        """Return ids plus advertised or narrowly catalog-verified token limits."""
        from aq_next.providers.model_capability_catalog import apply_catalog_capabilities

        self._last_model_details = None
        models = self.list_models()
        details = self._last_model_details
        if details is None:
            # Compatibility for test doubles and integrations that override the
            # long-standing list_models() seam.
            details = tuple({
                "id": model_id,
                "context_window": None,
                "max_output_tokens": None,
                "context_source": "not_advertised",
            } for model_id in models)
        result = []
        for detail in details:
            row = apply_catalog_capabilities(detail, base_url=self.config.base_url, protocol=self.config.protocol)
            if (mimo_token_plan_thinking(self.config.base_url, self.config.protocol, row["id"])
                    and "supported_reasoning_efforts" not in detail):
                row.update(supported_reasoning_efforts=list(REASONING_SWITCH_VALUES),
                           reasoning_effort_source="model_catalog", reasoning_control="switch")
            result.append(row)
        return tuple(result)

    def complete(self, messages: Sequence[Mapping[str, str]], *, model: str | None = None) -> str:
        if isinstance(self.config, ModelDirectoryConfig):
            raise ValueError("a model configuration is required")
        selected = model or self.config.quick_model
        if self.config.protocol in NATIVE_PROTOCOLS:
            options = effective_request_options(
                self.config.base_url,
                self.config.protocol,
                {"reasoning_effort": self.config.reasoning_effort} if self.config.reasoning_effort else {},
            )
            try:
                request_payload = build_native_request_body(
                    self.config.protocol,
                    model=selected,
                    messages=messages,
                    max_output_tokens=self.config.max_output_tokens,
                    options=options,
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ProviderRequestError(
                    ConnectionStatus.UNREACHABLE, "Provider request was invalid",
                ) from exc
            action = "messages" if self.config.protocol == ANTHROPIC_MESSAGES else "generateContent"
            payload = self._request("POST", action, payload=request_payload, model=selected)
            try:
                content, _output_tokens, _input_tokens, _reported_model = parse_native_completion(
                    self.config.protocol, payload,
                )
            except (TypeError, ValueError) as exc:
                raise ProviderRequestError(
                    ConnectionStatus.UNREACHABLE, "Provider response did not contain valid completion data",
                ) from exc
            return content
        if self.config.protocol == "openai-chat-completions":
            request_payload: dict[str, Any] = {
                "model": selected,
                "messages": list(messages),
                chat_completion_token_limit(selected): self.config.max_output_tokens,
            }
            request_payload.update(effective_request_options(
                self.config.base_url,
                self.config.protocol,
                {"reasoning_effort": self.config.reasoning_effort} if self.config.reasoning_effort else {},
            ))
            payload = self._request("POST", "chat/completions", payload=request_payload)
            try:
                content = payload["choices"][0]["message"]["content"]
            except (KeyError, IndexError, TypeError) as exc:
                raise ProviderRequestError(ConnectionStatus.UNREACHABLE, "Provider response did not contain chat content") from exc
        else:
            request_payload = {
                "model": selected,
                "input": list(messages),
                "max_output_tokens": self.config.max_output_tokens,
            }
            request_payload.update(effective_request_options(
                self.config.base_url,
                self.config.protocol,
                {"reasoning_effort": self.config.reasoning_effort} if self.config.reasoning_effort else {},
            ))
            payload = self._request("POST", "responses", payload=request_payload)
            content = payload.get("output_text")
            if not isinstance(content, str):
                parts = []
                for item in payload.get("output", []):
                    if not isinstance(item, Mapping):
                        continue
                    for part in item.get("content", []):
                        if isinstance(part, Mapping) and isinstance(part.get("text"), str):
                            parts.append(part["text"])
                content = "\n".join(parts)
        if not isinstance(content, str) or not content.strip():
            raise ProviderRequestError(ConnectionStatus.UNREACHABLE, "Provider returned empty chat content")
        return content
