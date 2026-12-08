"""CONTROLLED offline checks for the independent D RAW-close reference.

These checks reuse the existing cold D013 fixture once per scenario.  They do
not acquire data, grant source/account/model rights, contact a network, or run
the legacy minute-reference suite.
"""
from copy import deepcopy
from datetime import datetime

import pytest

from aq_next.data.paper_daily_price_reference import (
    DailyPriceReferenceError,
    build_daily_price_reference,
    validate_daily_price_reference,
)
from aq_next.data.paper_daily_decision_valuation import build_daily_decision_marks
from aq_next.persistence.ledger import ClockReading
from test_paper_daily_decision_valuation import (
    ACCOUNT_ID,
    INSTRUMENT_ID,
    TRADING_DAYS,
    _args,
    _cold_snapshot,
    _policy,
    _reading,
)


PROVIDER_TYPE = "aq_next.data.free_market_data.EfinanceAshareProvider"
BINDING_DIGEST = "a" * 64


def _valuation_and_reference(tmp_path, lease, *, reading=None):
    cold = _cold_snapshot(tmp_path, lease)
    args = _args(reading=reading or _reading())
    valuation = build_daily_decision_marks(cold, **args)
    reference = build_daily_price_reference(
        valuation,
        instrument_id=INSTRUMENT_ID,
        provider_type=PROVIDER_TYPE,
        provider_binding_digest=BINDING_DIGEST,
        owner_generation=3,
        source_rights_generation=4,
        policy=args["policy"],
        trading_days=TRADING_DAYS,
        reading=reading or _reading(),
    )
    return valuation, reference, args


def test_cold_valuation_builds_d_raw_close_reference_and_later_preopen_revalidates(
    tmp_path, isolated_profile_lease_factory
):
    valuation, reference, args = _valuation_and_reference(
        tmp_path, isolated_profile_lease_factory
    )
    later = _reading(lower="16:10:00", upper="16:11:00")
    result = validate_daily_price_reference(
        reference,
        account_id=ACCOUNT_ID,
        ledger_version=7,
        policy=args["policy"],
        trading_days=TRADING_DAYS,
        reading=later,
    )

    assert reference["schema"] == "AQN-PAPER-DAILY-QUOTE-REFERENCE/1"
    assert reference["event_time"] == "2026-09-21T15:00:00+08:00"
    assert reference["target_date"] == "2026-09-22"
    assert reference["source"] == "EASTMONEY"
    assert reference["provider_id"] == valuation["provider_id"]
    assert reference["raw_payload_sha256"] == valuation["marks"][0]["raw_row_digest"]
    assert result["valuation"] == valuation
    assert result["price"] == valuation["marks"][0]["price"]


def test_build_preserves_original_valuation_body_and_raw_receipt(
    tmp_path, isolated_profile_lease_factory
):
    cold = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    args = _args()
    valuation = build_daily_decision_marks(cold, **args)
    original = deepcopy(valuation)
    raw_before = deepcopy(valuation["marks"][0]["daily_bar"])
    reference = build_daily_price_reference(
        valuation,
        instrument_id=INSTRUMENT_ID,
        provider_type=PROVIDER_TYPE,
        provider_binding_digest=BINDING_DIGEST,
        owner_generation=3,
        source_rights_generation=4,
        policy=args["policy"],
        trading_days=TRADING_DAYS,
        reading=args["reading"],
    )

    assert valuation == original
    assert reference["valuation"] == original
    assert reference["valuation"]["marks"][0]["daily_bar"] == raw_before
    assert reference["valuation"]["content_hash"] == original["content_hash"]


@pytest.mark.parametrize(
    ("mutate", "code"),
    [
        (lambda ref: ref.__setitem__("price", "10.6"), "DAILY_PRICE_REFERENCE_MISMATCH"),
        (lambda ref: ref.__setitem__("raw_payload_sha256", "b" * 64), "DAILY_PRICE_REFERENCE_MISMATCH"),
        (lambda ref: ref["valuation"]["marks"][0].__setitem__("price", "10.6"), "DAILY_PRICE_REFERENCE_VALUATION_INVALID"),
        (lambda ref: ref["valuation"].__setitem__("digest", "c" * 64), "DAILY_PRICE_REFERENCE_VALUATION_INVALID"),
    ],
)
def test_changed_price_raw_or_nested_valuation_is_rejected(
    tmp_path, isolated_profile_lease_factory, mutate, code
):
    _valuation, reference, args = _valuation_and_reference(
        tmp_path, isolated_profile_lease_factory
    )
    mutate(reference)
    with pytest.raises(DailyPriceReferenceError, match=code):
        validate_daily_price_reference(
            reference,
            account_id=ACCOUNT_ID,
            ledger_version=7,
            policy=args["policy"],
            trading_days=TRADING_DAYS,
            reading=_reading(),
        )


def test_open_arrival_clock_rollback_and_origin_change_are_rejected(
    tmp_path, isolated_profile_lease_factory
):
    _valuation, reference, args = _valuation_and_reference(
        tmp_path, isolated_profile_lease_factory
    )

    opened = ClockReading(
        datetime.fromisoformat("2026-09-22T09:29:00+08:00"),
        datetime.fromisoformat("2026-09-22T09:30:00+08:00"),
        "CONTROLLED_DECISION_CLOCK",
    )
    rolled_back = _reading(lower="16:00:00", upper="16:01:00")
    changed_origin = ClockReading(
        datetime.fromisoformat("2026-09-21T16:01:00+08:00"),
        datetime.fromisoformat("2026-09-21T16:02:00+08:00"),
        "OTHER_ORIGIN",
    )
    for reading, code in (
        (opened, "DAILY_PRICE_REFERENCE_EXPIRED"),
        (rolled_back, "DAILY_PRICE_REFERENCE_CLOCK_INVALID"),
        (changed_origin, "DAILY_PRICE_REFERENCE_CLOCK_INVALID"),
    ):
        with pytest.raises(DailyPriceReferenceError, match=code):
            validate_daily_price_reference(
                reference,
                account_id=ACCOUNT_ID,
                ledger_version=7,
                policy=args["policy"],
                trading_days=TRADING_DAYS,
                reading=reading,
            )


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"account_id": "other-account"}, "DAILY_PRICE_REFERENCE_ACCOUNT_MISMATCH"),
        ({"ledger_version": 8}, "DAILY_PRICE_REFERENCE_ACCOUNT_MISMATCH"),
        ({"policy": None}, "DAILY_PRICE_REFERENCE_VALUATION_INVALID"),
        ({"trading_days": ("2026-09-21",)}, "DAILY_PRICE_REFERENCE_VALUATION_INVALID"),
    ],
)
def test_external_account_policy_calendar_mismatch_is_rejected(
    tmp_path, isolated_profile_lease_factory, kwargs, code
):
    _valuation, reference, args = _valuation_and_reference(
        tmp_path, isolated_profile_lease_factory
    )
    parameters = dict(
        account_id=ACCOUNT_ID,
        ledger_version=7,
        policy=args["policy"],
        trading_days=TRADING_DAYS,
        reading=_reading(),
    )
    parameters.update(kwargs)
    if parameters["policy"] is None:
        parameters["policy"] = _policy()
        parameters["trading_days"] = ("2026-09-21",)
    with pytest.raises(DailyPriceReferenceError, match=code):
        validate_daily_price_reference(reference, **parameters)


def test_unknown_schema_or_field_and_wrong_scope_are_rejected(
    tmp_path, isolated_profile_lease_factory
):
    _valuation, reference, args = _valuation_and_reference(
        tmp_path, isolated_profile_lease_factory
    )

    non_daily = deepcopy(reference)
    non_daily["schema"] = "AQN-PAPER-OBSERVED-QUOTE-REFERENCE/1"
    unknown = deepcopy(reference)
    unknown["unexpected"] = True
    wrong_scope = deepcopy(reference)
    wrong_scope["instrument_id"] = "CN.SH.600001"
    for bad, code in (
        (non_daily, "DAILY_PRICE_REFERENCE_FIELDS_INVALID"),
        (unknown, "DAILY_PRICE_REFERENCE_FIELDS_INVALID"),
        (wrong_scope, "DAILY_PRICE_REFERENCE_SCOPE_INVALID"),
    ):
        with pytest.raises(DailyPriceReferenceError, match=code):
            validate_daily_price_reference(
                bad,
                account_id=ACCOUNT_ID,
                ledger_version=7,
                policy=args["policy"],
                trading_days=TRADING_DAYS,
                reading=_reading(),
            )
