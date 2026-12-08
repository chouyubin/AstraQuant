"""The daily-snapshot producer must satisfy the snapshot importer.

``SnapshotStore.import_json`` cross-checks each catalog entry: the ``symbol``
must be exactly ``<code>.<SH|SZ>`` derived from ``instrument_id``, and the
``exchange`` must be ``SSE``/``SZSE`` for that same identifier.  A disagreement
is a hard ``SUBJECT_MISMATCH`` rejection, so the producer has to get this right
for every input it accepts.

``snapshot_document`` used to append the exchange to ``DailyQuote.symbol``.
That is correct only while ``symbol`` holds a *bare* code -- the shape the
provider happens to populate -- so a caller passing the already-qualified
``600519.SH`` produced ``600519.SH.SH`` and the document was refused.  Nothing
caught it: ``tests/test_free_market_data.py`` drives the producer and
``tests/test_transaction_ledger.py``-adjacent suites drive the importer, but no
test ran one into the other.

These tests run the real producer into the real importer, so the pair is pinned
together rather than each half being asserted in isolation.  The symbol cases
below are the ones a caller can plausibly supply; all must produce the same,
importer-acceptable document.
"""

from __future__ import annotations

import json
import tempfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.free_market_data import (
    DailyQuote,
    EfinanceAshareProvider,
    FreeMarketDataError,
)
from aq_next.data.snapshots import SnapshotStore, SourceOrigin

SHANGHAI = timezone(timedelta(hours=8))
TRADE_DATE = date(2026, 9, 18)
SNAPSHOT_AT = datetime(2026, 9, 21, 10, 0, 0, tzinfo=SHANGHAI)
OBSERVED_AT = datetime(2026, 9, 21, 9, 55, 0, tzinfo=SHANGHAI)


def _quote(instrument_id: str, symbol: str, *, adjusted: bool = False) -> DailyQuote:
    return DailyQuote(
        instrument_id=instrument_id,
        symbol=symbol,
        name="贵州茅台",
        trade_date=TRADE_DATE,
        open=Decimal("1500.00"),
        high=Decimal("1510.00"),
        low=Decimal("1490.00"),
        close=Decimal("1500.00"),
        volume=1_000_000,
        adjustment="EFINANCE_FQT1" if adjusted else "RAW_EFINANCE_FQT0",
    )


def _document(instrument_id: str, symbol: str) -> bytes:
    """Run the real producer for one instrument under the given symbol shape."""
    raw = (_quote(instrument_id, symbol),)
    adjusted = (_quote(instrument_id, symbol, adjusted=True),)
    return EfinanceAshareProvider.snapshot_document(
        raw,
        adjusted,
        snapshot_id="PAPER-OBSERVED-TEST",
        revision_id="PAPER-REV-TEST",
        snapshot_at=SNAPSHOT_AT,
        observed_at=OBSERVED_AT,
    )


def _import(payload: bytes, *, isolated_profile_lease_factory):
    """Run the real importer in a throwaway store."""
    with tempfile.TemporaryDirectory(prefix="aqn-snapshot-seam-") as tmp:
        store = SnapshotStore(Path(tmp), profile_lease=isolated_profile_lease_factory(Path(tmp)))
        return store.import_json(
            payload,
            knowledge_cutoff=SNAPSHOT_AT,
            synthetic=False,
            source_origin=SourceOrigin.OBSERVED_FREE,
        )


def _catalog(payload: bytes) -> dict:
    return json.loads(payload)["instruments"][0]


# --- the seam: real producer, real importer ---------------------------------


@pytest.mark.parametrize(
    "symbol",
    ["600519", "600519.SH", "600519.sh", "600519.Sz"],
)
def test_every_accepted_symbol_spelling_imports(symbol: str, *, isolated_profile_lease_factory) -> None:
    """A caller's symbol shape must not decide whether the document is valid.

    All four spellings identify the same A-share, so all four must yield a
    document the importer accepts.  Before the fix only the first one did.
    """
    snapshot = _import(_document("CN.SH.600519", symbol), isolated_profile_lease_factory=isolated_profile_lease_factory)

    assert snapshot.snapshot_id == "PAPER-OBSERVED-TEST"
    assert len(snapshot.instruments) == 1
    assert snapshot.instruments[0].instrument_id == "CN.SH.600519"


def test_the_catalog_symbol_is_derived_from_the_instrument_id() -> None:
    """The importer's own rule, asserted on the producer's output."""
    catalog = _catalog(_document("CN.SH.600519", "600519"))

    assert catalog["symbol"] == "600519.SH"
    assert catalog["exchange"] == "SSE"


def test_a_shenzhen_instrument_maps_to_szse() -> None:
    """The exchange code is not Shanghai-specific."""
    catalog = _catalog(_document("CN.SZ.000001", "000001"))

    assert catalog["symbol"] == "000001.SZ"
    assert catalog["exchange"] == "SZSE"


def test_a_pre_qualified_symbol_is_not_double_suffixed() -> None:
    """The exact defect: ``600519.SH`` used to become ``600519.SH.SH``.

    This is the assertion that would have failed before the fix, and it fails
    on the artefact itself rather than on an exception, so the failure names
    the wrong value instead of an opaque rejection code.
    """
    catalog = _catalog(_document("CN.SH.600519", "600519.SH"))

    assert catalog["symbol"] == "600519.SH"
    assert catalog["symbol"].count(".") == 1


def test_the_symbol_agrees_with_the_identifier_and_exchange() -> None:
    """The importer's three-way check, evaluated here so a break is obvious."""
    catalog = _catalog(_document("CN.SH.600519", "600519.SH"))
    market, ticker = catalog["instrument_id"].split(".")[1:]

    assert catalog["symbol"] == f"{ticker}.{market}"
    assert catalog["exchange"] == ("SSE" if market == "SH" else "SZSE")


def test_an_unrecognised_identifier_fails_closed() -> None:
    """A malformed identifier must be refused, not silently coerced.

    Deriving the symbol from ``instrument_id`` means an identifier this module
    cannot parse has no correct symbol to derive.  Reporting that is better
    than emitting a document the importer will reject for a different-looking
    reason.
    """
    with pytest.raises(FreeMarketDataError) as caught:
        _document("600519", "600519")

    assert caught.value.code == "FREE_DATA_SNAPSHOT_CONTEXT_INVALID"


def test_the_document_survives_a_full_import_round_trip(*, isolated_profile_lease_factory) -> None:
    """Producer and importer agree on the whole document, not just the symbol."""
    payload = _document("CN.SH.600519", "600519.SH")
    snapshot = _import(payload, isolated_profile_lease_factory=isolated_profile_lease_factory)

    assert snapshot.source.origin == SourceOrigin.OBSERVED_FREE
    assert snapshot.knowledge_cutoff == SNAPSHOT_AT
    assert snapshot.content_hash  # the importer verified and stored the bytes
    assert snapshot.revision_id == "PAPER-REV-TEST"


# --- the sibling provider must not fork the rule ----------------------------


def _akshare_document(instrument_id: str, symbol: str) -> bytes:
    raw = (_quote(instrument_id, symbol),)
    adjusted = (_quote(instrument_id, symbol, adjusted=True),)
    return AkshareAshareProvider.snapshot_document(
        raw,
        adjusted,
        snapshot_id="PAPER-OBSERVED-TEST",
        revision_id="PAPER-REV-TEST",
        snapshot_at=SNAPSHOT_AT,
        observed_at=OBSERVED_AT,
    )


@pytest.mark.parametrize("symbol", ["600519", "600519.SH"])
def test_the_akshare_provider_produces_the_same_catalog_shape(symbol: str) -> None:
    """AKShare delegates to the efinance document builder and must keep doing so.

    The two providers differ only in the provenance labels they stamp
    (``provider_id``, ``locator``, ``adjusted_version``) -- the catalogue rules
    are shared.  If AKShare ever grows its own copy of the symbol logic it will
    drift out of step with the importer, which is exactly how the
    double-suffixed document appeared.  This pins the delegation by asserting
    the observable outcome, so a fork is caught even if it is written to look
    independent.
    """
    catalog = _catalog(_akshare_document("CN.SH.600519", symbol))

    assert catalog["symbol"] == "600519.SH"
    assert catalog["exchange"] == "SSE"


def test_the_akshare_provider_document_imports(*, isolated_profile_lease_factory) -> None:
    """Real sibling producer into the real importer, as the delegator intends."""
    snapshot = _import(_akshare_document("CN.SH.600519", "600519.SH"), isolated_profile_lease_factory=isolated_profile_lease_factory)

    assert snapshot.instruments[0].instrument_id == "CN.SH.600519"
