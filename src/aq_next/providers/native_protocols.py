"""Small, dependency-free adapters for the native Anthropic and Gemini APIs.

The adapters only translate the existing model request/receipt contract. They
do not own credentials, retries, routing, budgets, or persistence.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import quote, urlencode, urljoin, urlsplit


ANTHROPIC_MESSAGES = "anthropic-messages"
GOOGLE_GEMINI_GENERATE_CONTENT = "google-gemini-generate-content"
NATIVE_PROTOCOLS = frozenset({ANTHROPIC_MESSAGES, GOOGLE_GEMINI_GENERATE_CONTENT})
PROTOCOL_PROVIDER_TYPES = {
    ANTHROPIC_MESSAGES: "anthropic",
    GOOGLE_GEMINI_GENERATE_CONTENT: "google-gemini",
}
PROVIDER_PROTOCOLS = {value: key for key, value in PROTOCOL_PROVIDER_TYPES.items()}


class NativeProtocolError(ValueError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def provider_type_for_protocol(protocol: str) -> str | None:
    return PROTOCOL_PROVIDER_TYPES.get(protocol)


def _root_for_version(base_url: str, version: str) -> str:
    raw = base_url.strip().rstrip("/")
    parsed = urlsplit(raw)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("invalid provider endpoint")
    try:
        parsed.port
    except ValueError as exc:
        raise ValueError("invalid provider endpoint port") from exc
    path = parsed.path.rstrip("/")
    if path.endswith(f"/{version}") or path == f"/{version}":
        return raw + "/"
    return raw + f"/{version}/"


def native_endpoint(
    base_url: str,
    protocol: str,
    action: str,
    *,
    model: str | None = None,
    query: Mapping[str, str] | None = None,
) -> str:
    """Build an exact native API URL without moving keys into its query."""
    if protocol == ANTHROPIC_MESSAGES:
        if action not in {"models", "messages"}:
            raise ValueError("unsupported Anthropic action")
        endpoint = urljoin(_root_for_version(base_url, "v1"), action)
        allowed_query = {"limit", "after_id"}
    elif protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        root = _root_for_version(base_url, "v1beta")
        if action == "models":
            endpoint = urljoin(root, "models")
        elif action == "generateContent" and isinstance(model, str) and model:
            normalized = model[7:] if model.startswith("models/") else model
            endpoint = urljoin(root, f"models/{quote(normalized, safe='-._')}:generateContent")
        else:
            raise ValueError("unsupported Gemini action")
        allowed_query = {"pageSize", "pageToken"}
    else:
        raise ValueError("unsupported native protocol")
    if query:
        if set(query) - allowed_query or any(not isinstance(value, str) or not value for value in query.values()):
            raise ValueError("invalid native query parameters")
        return f"{endpoint}?{urlencode(query)}"
    return endpoint


def native_headers(protocol: str, api_key: str | None = None) -> dict[str, str]:
    """Return only the headers used by each provider's documented API."""
    headers = {"Accept": "application/json"}
    if protocol == ANTHROPIC_MESSAGES:
        headers["anthropic-version"] = "2023-06-01"
        if api_key:
            headers["x-api-key"] = api_key
    elif protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        if api_key:
            headers["x-goog-api-key"] = api_key
    else:
        raise ValueError("unsupported native protocol")
    return headers


def native_model_details(protocol: str, payload: Mapping[str, Any]) -> tuple[dict[str, Any], ...]:
    """Project only advertised model metadata; leave absent capability unknown."""
    if protocol == ANTHROPIC_MESSAGES:
        rows = payload.get("data")
        if not isinstance(rows, list):
            return ()
        result: dict[str, dict[str, Any]] = {}
        for item in rows:
            if not isinstance(item, Mapping) or not isinstance(item.get("id"), str) or not item["id"]:
                continue
            result.setdefault(item["id"], {
                "id": item["id"],
                "context_window": None,
                "max_output_tokens": _positive_int(item.get("max_tokens")),
                "context_source": "not_advertised",
                "input_token_limit": _positive_int(item.get("max_input_tokens")),
                **_anthropic_efforts(item.get("capabilities")),
                "thinking": _anthropic_thinking(item.get("capabilities")),
                "capabilities": _safe_capabilities(item.get("capabilities")),
                "pricing": None,
            })
        return tuple(result[key] for key in sorted(result))

    if protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        rows = payload.get("models")
        if not isinstance(rows, list):
            return ()
        result = {}
        for item in rows:
            if not isinstance(item, Mapping):
                continue
            raw_name = item.get("name")
            if not isinstance(raw_name, str) or not raw_name.startswith("models/"):
                continue
            model_id = raw_name[len("models/"):]
            if not model_id:
                continue
            methods = item.get("supportedGenerationMethods")
            methods = (
                sorted({value for value in methods if isinstance(value, str)})
                if isinstance(methods, list) else None
            )
            thinking = item.get("thinking") if type(item.get("thinking")) is bool else None
            reported = item.get("supportedThinkingLevels")
            result.setdefault(model_id, {
                "id": model_id,
                "context_window": None,
                "max_output_tokens": _positive_int(item.get("outputTokenLimit")),
                "context_source": "not_advertised",
                "input_token_limit": _positive_int(item.get("inputTokenLimit")),
                **({"supported_reasoning_efforts": [v.lower() for v in reported
                    if isinstance(v, str) and v.lower() in {"minimal", "low", "medium", "high", "xhigh"}]}
                   if isinstance(reported, list) else {"supported_reasoning_efforts": []} if thinking is False else {}),
                "thinking": thinking,
                "generate_content": ("generateContent" in methods) if methods is not None else None,
                "capabilities": {"supported_generation_methods": methods} if methods is not None else None,
                "pricing": None,
            })
        return tuple(result[key] for key in sorted(result))
    return ()


def _anthropic_efforts(capabilities: Any) -> dict[str, list[str]]:
    effort = capabilities.get("effort") if isinstance(capabilities, Mapping) else None
    if not isinstance(effort, Mapping):
        return {}
    if effort.get("supported") is False:
        return {"supported_reasoning_efforts": []}
    levels = ("low", "medium", "high", "xhigh", "max")
    if not any(isinstance(effort.get(level), Mapping) for level in levels):
        return {}
    return {"supported_reasoning_efforts": [level for level in levels
            if isinstance(effort.get(level), Mapping) and effort[level].get("supported") is True]}


def _safe_capabilities(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, Mapping):
        return None
    # Preserve only boolean leaves; do not forward arbitrary provider objects,
    # descriptions, or unknown fields into the settings DTO.
    def booleans_only(item: Any, depth: int = 0) -> Any:
        if type(item) is bool:
            return item
        if depth >= 5 or not isinstance(item, Mapping):
            return None
        nested = {
            key: safe_value
            for key, raw in item.items()
            if isinstance(key, str)
            for safe_value in (booleans_only(raw, depth + 1),)
            if safe_value is not None
        }
        return nested or None

    return booleans_only(value)


def _anthropic_thinking(value: Any) -> bool | None:
    if not isinstance(value, Mapping):
        return None
    thinking = value.get("thinking")
    if not isinstance(thinking, Mapping) or type(thinking.get("supported")) is not bool:
        return None
    return thinking["supported"]


def native_model_next_page(protocol: str, payload: Mapping[str, Any]) -> tuple[str, str] | None:
    """Return the documented cursor query parameter and value for the next page."""
    if protocol == ANTHROPIC_MESSAGES:
        if payload.get("has_more") is not True:
            return None
        cursor = payload.get("last_id")
        if not isinstance(cursor, str) or not cursor:
            raise NativeProtocolError("MODEL_DIRECTORY_PAGINATION_INVALID")
        return "after_id", cursor
    if protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        cursor = payload.get("nextPageToken")
        if cursor is None or cursor == "":
            return None
        if not isinstance(cursor, str):
            raise NativeProtocolError("MODEL_DIRECTORY_PAGINATION_INVALID")
        return "pageToken", cursor
    raise NativeProtocolError("PROTOCOL_UNSUPPORTED")


def _positive_int(value: Any) -> int | None:
    return value if type(value) is int and value > 0 else None


def _system_and_messages(messages: Sequence[Mapping[str, str]]) -> tuple[str | None, list[dict[str, str]]]:
    system = [item["content"] for item in messages if item["role"] == "system"]
    turns = [item for item in messages if item["role"] != "system"]
    if not turns:
        raise ValueError("native model requests require a user or assistant message")
    return ("\n\n".join(system) if system else None), turns


def _schema(response_format: Mapping[str, Any]) -> dict[str, Any]:
    if (
        set(response_format) - {"type", "json_schema"}
        or response_format.get("type") != "json_schema"
        or not isinstance(response_format.get("json_schema"), Mapping)
    ):
        raise ValueError("native structured output requires a JSON schema")
    value = response_format["json_schema"]
    if set(value) - {"name", "schema", "strict", "description"} or "schema" not in value:
        raise ValueError("native structured output schema is invalid")
    schema = value["schema"]
    if not isinstance(schema, Mapping):
        raise ValueError("native structured output schema is invalid")
    return dict(schema)


_GEMINI_SCHEMA_FIELDS = frozenset({
    "type", "format", "description", "nullable", "enum", "items", "properties", "required",
    "minItems", "maxItems", "minLength", "maxLength", "pattern", "minimum", "maximum", "const",
})


def _gemini_schema(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping) or set(value) - _GEMINI_SCHEMA_FIELDS:
        # A native wire projection must not discard required constraints,
        # including additionalProperties and uniqueItems.
        raise NativeProtocolError("GEMINI_RESPONSE_SCHEMA_UNSUPPORTED")
    result: dict[str, Any] = {}
    for name, item in value.items():
        if name == "const":
            # A typed string singleton enum expresses the same constraint.
            # Do not approximate values or combinations outside this subset.
            if (type(item) is not str or value.get("type", "string") != "string"
                    or value.get("nullable", False) is not False or "enum" in value):
                raise NativeProtocolError("GEMINI_RESPONSE_SCHEMA_UNSUPPORTED")
            result.update({"type": "string", "enum": [item]})
        elif name == "properties":
            if not isinstance(item, Mapping):
                raise ValueError("JSON schema properties are invalid")
            result[name] = {str(key): _gemini_schema(child) for key, child in item.items()}
        elif name == "items":
            result[name] = _gemini_schema(item)
        elif name == "required":
            if not isinstance(item, list) or any(not isinstance(entry, str) for entry in item):
                raise ValueError("JSON schema required fields are invalid")
            result[name] = list(item)
        else:
            result[name] = item
    return result


def build_native_request_body(
    protocol: str,
    *,
    model: str,
    messages: Sequence[Mapping[str, str]],
    max_output_tokens: int,
    options: Mapping[str, Any] | None = None,
    response_format: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Translate the shared role messages and output contract to native JSON."""
    system, turns = _system_and_messages(messages)
    options = options or {}
    if protocol == ANTHROPIC_MESSAGES:
        body: dict[str, Any] = {
            "model": model,
            "max_tokens": max_output_tokens,
            "messages": [{"role": item["role"], "content": item["content"]} for item in turns],
        }
        if system is not None:
            body["system"] = system
        for name in ("temperature", "top_p"):
            if name in options:
                body[name] = options[name]
        if response_format is not None:
            schema = _schema(response_format)
            body["output_config"] = {"format": {"type": "json_schema", "schema": schema}}
        if "native_reasoning_effort" in options:
            body.setdefault("output_config", {})["effort"] = options["native_reasoning_effort"]
        return body

    if protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        body = {
            "contents": [
                {
                    "role": "user" if item["role"] == "user" else "model",
                    "parts": [{"text": item["content"]}],
                }
                for item in turns
            ],
            "generationConfig": {"maxOutputTokens": max_output_tokens},
        }
        if system is not None:
            body["systemInstruction"] = {"parts": [{"text": system}]}
        option_names = {
            "temperature": "temperature", "top_p": "topP", "seed": "seed",
            "frequency_penalty": "frequencyPenalty", "presence_penalty": "presencePenalty",
        }
        generation = body["generationConfig"]
        if "native_reasoning_effort" in options:
            generation["thinkingConfig"] = {"thinkingLevel": options["native_reasoning_effort"].upper()}
        for source, target in option_names.items():
            if source in options:
                generation[target] = options[source]
        if response_format is not None:
            schema = _gemini_schema(_schema(response_format))
            generation["responseMimeType"] = "application/json"
            generation["responseSchema"] = schema
        return body
    raise ValueError("unsupported native protocol")


def parse_native_completion(protocol: str, payload: Mapping[str, Any]) -> tuple[str, int, int, str | None]:
    """Return text, output tokens, input tokens, and reported model.

    Both token counts are required evidence for these protocols. Missing or
    malformed metadata is an error to the caller, never a fabricated zero.
    """
    if not isinstance(payload, Mapping):
        raise NativeProtocolError("RESPONSE_INVALID")
    if protocol == ANTHROPIC_MESSAGES:
        blocks = payload.get("content")
        usage = payload.get("usage")
        if not isinstance(blocks, list) or not isinstance(usage, Mapping):
            raise NativeProtocolError("RESPONSE_INVALID")
        texts = [item["text"] for item in blocks if isinstance(item, Mapping)
                 and item.get("type") == "text" and isinstance(item.get("text"), str)]
        input_tokens = usage.get("input_tokens")
        output_tokens = usage.get("output_tokens")
        if type(input_tokens) is not int or input_tokens < 0:
            raise NativeProtocolError("INPUT_TOKENS_UNKNOWN")
        if type(output_tokens) is not int or output_tokens < 0:
            raise NativeProtocolError("OUTPUT_TOKENS_UNKNOWN")
        model = payload.get("model")
    elif protocol == GOOGLE_GEMINI_GENERATE_CONTENT:
        candidates = payload.get("candidates")
        usage = payload.get("usageMetadata")
        if not isinstance(candidates, list) or not candidates or not isinstance(usage, Mapping):
            raise NativeProtocolError("RESPONSE_INVALID")
        first = candidates[0]
        content = first.get("content") if isinstance(first, Mapping) else None
        parts = content.get("parts") if isinstance(content, Mapping) else None
        texts = [part["text"] for part in parts if isinstance(part, Mapping) and isinstance(part.get("text"), str)] if isinstance(parts, list) else []
        input_tokens = usage.get("promptTokenCount")
        total_tokens = usage.get("totalTokenCount")
        if type(input_tokens) is not int or input_tokens < 0:
            raise NativeProtocolError("INPUT_TOKENS_UNKNOWN")
        if type(total_tokens) is not int or total_tokens < input_tokens:
            raise NativeProtocolError("OUTPUT_TOKENS_UNKNOWN")
        output_tokens = total_tokens - input_tokens
        model = payload.get("modelVersion")
    else:
        raise NativeProtocolError("PROTOCOL_UNSUPPORTED")
    text = "\n".join(value for value in texts if value)
    if not text.strip():
        raise NativeProtocolError("RESPONSE_INVALID")
    reported_model = model if isinstance(model, str) and model.strip() else None
    return text, output_tokens, input_tokens, reported_model


__all__ = [
    "ANTHROPIC_MESSAGES", "GOOGLE_GEMINI_GENERATE_CONTENT", "NATIVE_PROTOCOLS",
    "NativeProtocolError", "PROTOCOL_PROVIDER_TYPES", "PROVIDER_PROTOCOLS", "build_native_request_body",
    "native_endpoint", "native_headers", "native_model_details", "native_model_next_page", "parse_native_completion",
    "provider_type_for_protocol",
]
