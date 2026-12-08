"""The JSON encoder must handle every mapping the trusted layer returns.

Several PaperApplication methods return a ``MappingProxyType`` so callers cannot
mutate the result.  ``json.dumps`` cannot serialize one, so encoding a plain
``dict`` only was not enough: the manual order route answered 422 with
"Object of type mappingproxy is not JSON serializable" for every request, and
the same would have hit cancel and replace.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType

import json

from aq_next.persistence.repository import encode


def test_encode_serialises_a_read_only_mapping() -> None:
    payload = MappingProxyType({"status": "ACCEPTED", "order_id": "O-1"})

    assert encode(payload) == {"status": "ACCEPTED", "order_id": "O-1"}
    # The whole point is that the encoded value reaches json.dumps.
    assert json.loads(json.dumps(encode(payload))) == {"status": "ACCEPTED", "order_id": "O-1"}


def test_encode_handles_nested_read_only_mappings() -> None:
    payload = MappingProxyType(
        {"outer": MappingProxyType({"inner": MappingProxyType({"value": "1"})})}
    )

    assert encode(payload) == {"outer": {"inner": {"value": "1"}}}
    json.dumps(encode(payload))


def test_encode_keeps_existing_conversions() -> None:
    @dataclass(frozen=True)
    class Row:
        amount: Decimal

    encoded = encode({"row": Row(Decimal("10.20")), "items": (Decimal("1.00"),)})

    assert encoded == {"row": {"amount": "10.20"}, "items": ["1.00"]}
    json.dumps(encoded)


def test_encode_leaves_unknown_values_for_json_to_reject() -> None:
    # The encoder must not silently invent a representation for types JSON
    # cannot express; the caller should see the failure.
    marker = object()

    assert encode({"value": marker}) == {"value": marker}
