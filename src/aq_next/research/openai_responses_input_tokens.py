"""Fail-closed adapter for OpenAI's official Responses input-token endpoint.

This module does not perform HTTP itself and does not hold credentials.  It
accepts the exact serialized Responses request produced by the normal model
client, removes only ``max_output_tokens`` (which is not accepted by the
official input-token-count operation), and passes the remaining documented
fields to an injected transport.  The output reserve and the exact request
identity remain bound in the local transport envelope.

Instances implement ``Callable[[bytes], int]``, matching the existing
capacity owner's counter seam.  Creating an instance does not qualify or
register a production capacity source.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any, Callable, Mapping
from urllib.parse import urlsplit

from aq_next.contracts import digest


_PROTOCOL = "openai-responses"
_OPENAI_HOST = "api.openai.com"
_COUNT_PATH = "/v1/responses/input_tokens"
_COUNT_REQUEST_FIELDS = frozenset({
    "conversation",
    "input",
    "instructions",
    "model",
    "parallel_tool_calls",
    "personality",
    "previous_response_id",
    "reasoning",
    "text",
    "tool_choice",
    "tools",
    "truncation",
})
_WIRE_FIELDS = _COUNT_REQUEST_FIELDS | {"max_output_tokens"}
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class OpenAIResponsesInputTokenError(ValueError):
    """Stable fail-closed error codes without request or credential details."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class OpenAIResponsesInputTokenCountRequest:
    """Input sent to an injected transport; contains no auth material."""

    endpoint: str
    body: bytes
    model_id: str
    route_digest: str
    wire_body_digest: str
    count_body_digest: str
    output_reserve_tokens: int
    request_identity: str


CountTransport = Callable[[OpenAIResponsesInputTokenCountRequest], object]


def _canonical_json_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _reject_json_constant(_value: str) -> None:
    raise ValueError("non-finite JSON number")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _parse_strict_json_bytes(raw: bytes) -> object:
    return json.loads(
        raw.decode("utf-8", errors="strict"),
        object_pairs_hook=_unique_object,
        parse_constant=_reject_json_constant,
    )


def _official_endpoint(endpoint_identity: object) -> str:
    if (
        type(endpoint_identity) is not str
        or not endpoint_identity
        or len(endpoint_identity) > 2048
        or endpoint_identity.strip() != endpoint_identity
        or any(ord(char) < 0x20 for char in endpoint_identity)
    ):
        raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ENDPOINT_INVALID")
    try:
        parsed = urlsplit(endpoint_identity)
        port = parsed.port
    except (TypeError, ValueError):
        raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ENDPOINT_INVALID") from None
    if (
        parsed.scheme.casefold() != "https"
        or parsed.hostname is None
        or parsed.hostname.casefold() != _OPENAI_HOST
        or parsed.username is not None
        or parsed.password is not None
        or port not in (None, 443)
        or parsed.path not in {"/v1", "/v1/"}
        or parsed.query
        or parsed.fragment
        or "?" in endpoint_identity
        or "#" in endpoint_identity
    ):
        raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ENDPOINT_INVALID")
    return f"https://{_OPENAI_HOST}{_COUNT_PATH}"


class OpenAIResponsesInputTokenCounter:
    """Count exact ``openai-responses`` wire snapshots through injected I/O.

    Construct this only for one frozen route.  ``transport`` is deliberately
    injected: production credential resolution and HTTP dispatch belong to the
    authorized capacity/transport owners, while tests can use an offline fake.
    """

    def __init__(
        self,
        *,
        endpoint_identity: str,
        protocol: str,
        model_id: str,
        output_reserve_tokens: int,
        max_input_bytes: int,
        route_digest: str,
        transport: CountTransport,
    ) -> None:
        if protocol != _PROTOCOL:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_PROTOCOL_UNSUPPORTED")
        if (
            type(model_id) is not str
            or not model_id
            or model_id.strip() != model_id
            or len(model_id) > 512
            or any(char.isspace() for char in model_id)
        ):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_MODEL_INVALID")
        if type(output_reserve_tokens) is not int or output_reserve_tokens < 1:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_RESERVE_INVALID")
        if type(max_input_bytes) is not int or max_input_bytes < 1:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_INPUT_LIMIT_INVALID")
        if type(route_digest) is not str or not _SHA256.fullmatch(route_digest):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ROUTE_IDENTITY_INVALID")
        if not callable(transport):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_TRANSPORT_INVALID")
        self._endpoint = _official_endpoint(endpoint_identity)
        self._model_id = model_id
        self._output_reserve_tokens = output_reserve_tokens
        self._max_input_bytes = max_input_bytes
        self._route_digest = route_digest
        self._transport = transport

    @classmethod
    def for_route(
        cls,
        route: Mapping[str, Any],
        *,
        transport: CountTransport,
    ) -> "OpenAIResponsesInputTokenCounter":
        """Bind to one public frozen route without reading credential material."""
        if not isinstance(route, Mapping):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ROUTE_INVALID")
        capacity = route.get("capacity")
        if not isinstance(capacity, Mapping):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ROUTE_INVALID")
        try:
            route_hash = digest(dict(route))
            endpoint = route["endpoint_identity"]
            protocol = route["protocol"]
            model_id = route["requested_model_id"]
            output_reserve_tokens = capacity["output_tokens"]
            max_input_bytes = capacity["max_input_bytes"]
        except Exception:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_ROUTE_INVALID") from None
        return cls(
            endpoint_identity=endpoint,
            protocol=protocol,
            model_id=model_id,
            output_reserve_tokens=output_reserve_tokens,
            max_input_bytes=max_input_bytes,
            route_digest=route_hash,
            transport=transport,
        )

    def __call__(self, wire_bytes: bytes) -> int:
        """Return a verified count or fail closed with a stable error code."""
        if type(wire_bytes) is not bytes or not wire_bytes or len(wire_bytes) > self._max_input_bytes:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_WIRE_INVALID")
        try:
            wire = _parse_strict_json_bytes(wire_bytes)
            canonical_wire = _canonical_json_bytes(wire)
        except (UnicodeError, json.JSONDecodeError, TypeError, ValueError, RecursionError, OverflowError):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_WIRE_INVALID") from None
        if canonical_wire != wire_bytes or type(wire) is not dict:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_WIRE_INVALID")
        if set(wire) - _WIRE_FIELDS:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_WIRE_FIELD_UNSUPPORTED")
        if not {"model", "input", "max_output_tokens"}.issubset(wire):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_WIRE_FIELD_MISSING")
        if wire["model"] != self._model_id:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_MODEL_MISMATCH")
        if type(wire["max_output_tokens"]) is not int or wire["max_output_tokens"] != self._output_reserve_tokens:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_RESERVE_MISMATCH")
        if not (
            wire["input"] is None
            or type(wire["input"]) is str
            or type(wire["input"]) is list
        ):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_INPUT_INVALID")

        count_payload = {key: value for key, value in wire.items() if key != "max_output_tokens"}
        count_body = _canonical_json_bytes(count_payload)
        wire_body_digest = hashlib.sha256(wire_bytes).hexdigest()
        count_body_digest = hashlib.sha256(count_body).hexdigest()
        identity_payload = {
            "schema": "AQN-OPENAI-RESPONSES-INPUT-COUNT-REQUEST/1",
            "endpoint": self._endpoint,
            "model_id": self._model_id,
            "protocol": _PROTOCOL,
            "route_digest": self._route_digest,
            "wire_body_digest": wire_body_digest,
            "count_body_digest": count_body_digest,
            "output_reserve_tokens": self._output_reserve_tokens,
        }
        request_identity = hashlib.sha256(_canonical_json_bytes(identity_payload)).hexdigest()
        count_request = OpenAIResponsesInputTokenCountRequest(
            endpoint=self._endpoint,
            body=count_body,
            model_id=self._model_id,
            route_digest=self._route_digest,
            wire_body_digest=wire_body_digest,
            count_body_digest=count_body_digest,
            output_reserve_tokens=self._output_reserve_tokens,
            request_identity=request_identity,
        )
        try:
            response = self._transport(count_request)
        except Exception:
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_FAILED") from None
        try:
            if type(response) is bytes:
                response = _parse_strict_json_bytes(response)
            if (
                type(response) is not dict
                or set(response) != {"object", "input_tokens"}
                or response.get("object") != "response.input_tokens"
                or type(response.get("input_tokens")) is not int
                or response["input_tokens"] < 0
            ):
                raise ValueError("invalid count response")
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, RecursionError):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_RESPONSE_INVALID") from None
        return response["input_tokens"]

    @classmethod
    def for_budgeted_client(cls, route: Mapping[str, Any], *, client: Any,
                            request_id: str, pre_dispatch_guard: Callable[[], str | None],
                            replay_only: bool = False):
        """Use the original account client and MODEL ledger for this count send.

        The caller must supply its existing data-use/dispatch guard. This is a
        transport binding, not capacity-catalog registration or a qualification.
        A stable request id denotes one exact wire; unknown receipts never resend.
        """
        from aq_next.providers.budgeted import BudgetedModelClient
        from aq_next.research.team_capacity import TeamCapacityOwner
        if (type(client) is not BudgetedModelClient or not isinstance(route, Mapping)
                or type(request_id) is not str or not 1 <= len(request_id.strip()) <= 512
                or not callable(pre_dispatch_guard) or type(replay_only) is not bool):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_OWNER_INVALID")
        frozen = json.loads(_canonical_json_bytes(dict(route)))
        grant = client.usage_grant_identity

        def guard():
            if not TeamCapacityOwner._client_matches(client, frozen, grant):
                return "OPENAI_RESPONSES_COUNTER_OWNER_CHANGED"
            # The original client's send/read branch checks the captured Grant
            # and policy before and after use; do not duplicate its store reads.
            return pre_dispatch_guard()

        if not TeamCapacityOwner._client_matches(client, frozen, grant):
            raise OpenAIResponsesInputTokenError("OPENAI_RESPONSES_COUNTER_OWNER_INVALID")
        return cls.for_route(frozen, transport=lambda request: client.count_responses_input_tokens(
            request_id, request, pre_dispatch_guard=guard, replay_only=replay_only))


__all__ = [
    "OpenAIResponsesInputTokenCountRequest",
    "OpenAIResponsesInputTokenCounter",
    "OpenAIResponsesInputTokenError",
]
