"""D18: counter references must resolve inside the intent's own instrument.

The synthesizer is shown one flat numbered list of counter items but the
contract asks it to cite the items that bear on the intent's instrument.  A
small local model reads that as "number within my instrument", and the previous
validator rejected the whole research round whenever it did so.
"""

from __future__ import annotations

import pytest

from aq_next.research.team import (
    COUNTER_EVIDENCE_REF_INVALID,
    ResearchTeamError,
    _resolve_counter_evidence,
)

ITEMS = [
    {"instrument_id": "CN.SZ.000001", "claim": "one-a"},
    {"instrument_id": "CN.SZ.000001", "claim": "one-b"},
    {"instrument_id": "CN.SZ.000002", "claim": "two-a"},
    {"instrument_id": "CN.SZ.000002", "claim": "two-b"},
]
FLAT = (1, 2, 3, 4)
COMPACT = (1, 3)


def _resolve(instrument: str, refs, *, indices=FLAT):
    return _resolve_counter_evidence(
        intent_instrument=instrument,
        refs=refs,
        counter_items=ITEMS,
        counter_source_indices=indices,
    )


def test_flat_indices_still_resolve_exactly_as_before() -> None:
    assert _resolve("CN.SZ.000001", [1]) == ["one-a"]
    assert _resolve("CN.SZ.000001", [2]) == ["one-b"]
    assert _resolve("CN.SZ.000002", [3]) == ["two-a"]
    assert _resolve("CN.SZ.000002", [4]) == ["two-b"]


def test_per_instrument_indices_resolve_to_that_instruments_claims() -> None:
    # The synthesizer counted inside its own instrument: 1 and 2 both mean
    # "my counter items", whichever slot they occupy in the flat list.
    assert _resolve("CN.SZ.000002", [1]) == ["two-a"]
    assert _resolve("CN.SZ.000002", [2]) == ["two-b"]


def test_compact_positions_resolve_within_the_instrument() -> None:
    # Compact synthesis only supplies one counter item per instrument, so the
    # synthesizer can only ever cite 1.
    assert _resolve("CN.SZ.000001", [1], indices=COMPACT) == ["one-a"]
    assert _resolve("CN.SZ.000002", [1], indices=COMPACT) == ["two-a"]


@pytest.mark.parametrize(
    "instrument,refs",
    [
        # 3 and 4 name 000002's items; 000001 has no third counter item to fall back on.
        ("CN.SZ.000001", [3]),
        ("CN.SZ.000002", [9]),
        # An instrument with no counter item at all can never resolve a citation.
        ("CN.SZ.000009", [1]),
    ],
)
def test_references_that_name_no_counter_item_of_this_instrument_fail_closed(
    instrument: str, refs: list[int]
) -> None:
    with pytest.raises(ResearchTeamError) as error:
        _resolve(instrument, refs)
    assert error.value.code == COUNTER_EVIDENCE_REF_INVALID
