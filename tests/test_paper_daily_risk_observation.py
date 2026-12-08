"""CONTROLLED offline D015 daily-risk observation checks; no grants or network."""
from __future__ import annotations

import ast
from copy import deepcopy
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path

import pytest

from aq_next.data.paper_daily_risk_observation import (
    DAILY_RISK_OBSERVATION_CONTRACT,
    DAILY_RISK_OBSERVATION_PURPOSE,
    PaperDailyRiskObservationError,
    build_daily_risk_observation_marks,
    validate_daily_risk_observation_marks,
)
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.paper_default_policy import (
    paper_default_daily_policy_from_config,
)
from aq_next.persistence.ledger import ClockReading, canonical
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from test_paper_daily_decision_valuation import _case_for_day


FRIDAY = "2026-09-18"
MONDAY = "2026-09-21"
TUESDAY = "2026-09-22"
WEDNESDAY = "2026-09-23"
SATURDAY = "2026-09-19"
INSTRUMENT_ID = "CN.SH.600000"
ACCOUNT_ID = "controlled-risk-observation"
CALENDAR_ID = "controlled-trading-calendar"


def _policy():
    return paper_default_daily_policy_from_config(
        policy_id="controlled-daily-risk-observation",
        known_at=f"{MONDAY}T15:05:00+08:00",
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )


def _cold(tmp_path, isolated_profile_lease_factory, document, cutoff, name):
    store = SnapshotStore(
        tmp_path / name,
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    saved = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=cutoff,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    return store.load_imported_snapshot(
        saved.content_hash,
        knowledge_cutoff=cutoff,
    )


def _reading(day, lower, upper=None):
    start = datetime.fromisoformat(f"{day}T{lower}+08:00")
    end = (
        datetime.fromisoformat(f"{day}T{upper}+08:00")
        if upper is not None
        else start
    )
    return ClockReading(start, end, "CONTROLLED_RISK_OBSERVATION_CLOCK")


def _args(*, reading, days, ids=(INSTRUMENT_ID,)):
    return dict(
        account_id=ACCOUNT_ID,
        ledger_version=11,
        instrument_ids=ids,
        calendar_id=CALENDAR_ID,
        trading_days=days,
        policy=_policy(),
        reading=reading,
    )


def _reseal(marks):
    body = {key: value for key, value in marks.items() if key != "digest"}
    body["digest"] = hashlib.sha256(
        canonical(body).encode("utf-8")
    ).hexdigest()
    return body


def _build(
    tmp_path,
    isolated_profile_lease_factory,
    *,
    source_day,
    reading,
    days,
    name,
):
    document, stamp = _case_for_day(source_day)
    cutoff = max(reading.lower, stamp)
    cold = _cold(
        tmp_path,
        isolated_profile_lease_factory,
        document,
        cutoff,
        name,
    )
    return build_daily_risk_observation_marks(
        cold,
        **_args(reading=reading, days=days),
    )


def test_same_day_close_binds_exact_d015_body_and_rows(
    tmp_path, isolated_profile_lease_factory
):
    reading = _reading(MONDAY, "16:01:00", "16:02:00")
    days = (MONDAY, TUESDAY)
    marks = _build(
        tmp_path,
        isolated_profile_lease_factory,
        source_day=MONDAY,
        reading=reading,
        days=days,
        name="same-day",
    )

    assert marks["schema"] == "AQN-PAPER-VALUATION-MARKS/1"
    assert marks["daily_observation_contract_id"] == (
        DAILY_RISK_OBSERVATION_CONTRACT
    )
    assert marks["valuation_purpose"] == DAILY_RISK_OBSERVATION_PURPOSE
    assert marks["target_date"] == MONDAY
    assert marks["market_input_day"] == MONDAY
    assert marks["policy_id"] == "controlled-daily-risk-observation"
    assert marks["calendar_id"] == CALENDAR_ID
    assert marks["clock_lower"] == reading.lower.isoformat()
    assert marks["clock_upper"] == reading.upper.isoformat()
    assert marks["reference_valid_until"] == (
        f"{TUESDAY}T15:35:00+08:00"
    )
    assert marks["provider_id"] == "efinance-eastmoney@0.5.9"
    assert marks["upstream"] == "EASTMONEY"
    assert "source_container_id" not in marks

    row = marks["marks"][0]
    assert row["instrument_id"] == INSTRUMENT_ID
    assert row["price"] == "10.5"
    assert row["event_time"] == f"{MONDAY}T15:00:00+08:00"
    assert row["bar_interval"] == "1d"
    assert row["daily_bar_complete"] is True
    assert row["daily_bar"]["amount_cny"] == "12600"
    assert row["daily_bar"]["trading_day"] == MONDAY

    rows = validate_daily_risk_observation_marks(
        marks,
        **_args(reading=reading, days=days),
    )
    assert tuple(rows) == (INSTRUMENT_ID,)


@pytest.mark.parametrize(
    "reading_day,reading_time,market_day,target_day",
    [
        (SATURDAY, "16:01:00", FRIDAY, SATURDAY),
        (MONDAY, "09:00:00", FRIDAY, MONDAY),
    ],
)
def test_weekend_and_preopen_keep_latest_complete_daily_reference(
    tmp_path,
    isolated_profile_lease_factory,
    reading_day,
    reading_time,
    market_day,
    target_day,
):
    reading = _reading(
        reading_day,
        reading_time,
        (datetime.fromisoformat(f"{reading_day}T{reading_time}+08:00")
         + timedelta(seconds=1)).time().isoformat(),
    )
    days = (FRIDAY, MONDAY)
    marks = _build(
        tmp_path,
        isolated_profile_lease_factory,
        source_day=market_day,
        reading=reading,
        days=days,
        name=f"reference-{target_day}",
    )
    assert marks["target_date"] == target_day
    assert marks["market_input_day"] == market_day
    assert marks["reference_valid_until"] == (
        f"{MONDAY}T15:35:00+08:00"
    )


@pytest.mark.parametrize(
    "lower,upper,rejected",
    [
        ("15:34:58", "15:34:59", False),
        ("15:35:00", "15:35:01", True),
    ],
)
def test_1535_boundary_requires_a_new_complete_day_not_day_plus_one(
    tmp_path,
    isolated_profile_lease_factory,
    lower,
    upper,
    rejected,
):
    reading = _reading(MONDAY, lower, upper)
    days = (FRIDAY, MONDAY, TUESDAY)
    if rejected:
        with pytest.raises(
            PaperDailyRiskObservationError,
            match="RAW_BAR_UNAVAILABLE",
        ):
            _build(
                tmp_path,
                isolated_profile_lease_factory,
                source_day=FRIDAY,
                reading=reading,
                days=days,
                name=f"boundary-{lower.replace(chr(58), chr(45))}",
            )
        return

    marks = _build(
        tmp_path,
        isolated_profile_lease_factory,
        source_day=FRIDAY,
        reading=reading,
        days=days,
        name="boundary-before",
    )
    assert marks["target_date"] == MONDAY
    assert marks["market_input_day"] == FRIDAY


def test_late_real_receipt_keeps_actual_capture_time(
    tmp_path, isolated_profile_lease_factory
):
    reading = _reading(MONDAY, "18:30:00", "18:31:00")
    days = (MONDAY, TUESDAY)
    marks = _build(
        tmp_path,
        isolated_profile_lease_factory,
        source_day=MONDAY,
        reading=reading,
        days=days,
        name="late-receipt",
    )
    row = marks["marks"][0]
    assert row["received_at"] == f"{MONDAY}T16:00:00+08:00"
    assert row["daily_bar"]["received_at"] == row["received_at"]
    assert row["received_at"] < reading.lower.isoformat()


@pytest.mark.parametrize(
    "lower,upper,accepted,error",
    [
        ("09:00:00", "09:01:00", True, None),
        ("15:34:00", "15:35:00", False, "REFERENCE_EXPIRED"),
        ("15:35:00", "15:36:00", False, "BODY_BINDING_INVALID"),
    ],
)
def test_validate_rechecks_current_day_and_reference_expiry(
    tmp_path,
    isolated_profile_lease_factory,
    lower,
    upper,
    accepted,
    error,
):
    days = (MONDAY, TUESDAY, WEDNESDAY)
    build_reading = _reading(MONDAY, "16:01:00", "16:02:00")
    marks = _build(
        tmp_path,
        isolated_profile_lease_factory,
        source_day=MONDAY,
        reading=build_reading,
        days=days,
        name="current-reference",
    )
    current = _reading(TUESDAY, lower, upper)
    if accepted:
        rows = validate_daily_risk_observation_marks(
            marks,
            **_args(reading=current, days=days),
        )
        assert tuple(rows) == (INSTRUMENT_ID,)
        return
    with pytest.raises(PaperDailyRiskObservationError) as caught:
        validate_daily_risk_observation_marks(
            marks,
            **_args(reading=current, days=days),
        )
    assert error in caught.value.code


def test_validate_rejects_missing_scope_tamper_mixed_source_and_tail(
    tmp_path, isolated_profile_lease_factory
):
    reading = _reading(MONDAY, "16:01:00", "16:02:00")
    days = (MONDAY, TUESDAY)
    marks = _build(
        tmp_path,
        isolated_profile_lease_factory,
        source_day=MONDAY,
        reading=reading,
        days=days,
        name="rejections",
    )

    missing = deepcopy(marks)
    missing["marks"] = []
    missing = _reseal(missing)
    with pytest.raises(
        PaperDailyRiskObservationError,
        match="SCOPE_INCOMPLETE",
    ):
        validate_daily_risk_observation_marks(
            missing,
            **_args(reading=reading, days=days),
        )

    tampered = deepcopy(marks)
    tampered["marks"][0]["price"] = "10.6"
    tampered = _reseal(tampered)
    with pytest.raises(
        PaperDailyRiskObservationError,
        match="ROW_BINDING_INVALID",
    ):
        validate_daily_risk_observation_marks(
            tampered,
            **_args(reading=reading, days=days),
        )

    mixed = deepcopy(marks)
    second = deepcopy(mixed["marks"][0])
    second["instrument_id"] = "CN.SZ.000001"
    second["provider_contract_id"] = (
        "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95"
    )
    second["provider_id"] = "akshare-tencent-sina@1.18.95"
    second["upstream"] = "TENCENT"
    second["daily_bar"] = dict(second["daily_bar"])
    second["daily_bar"]["instrument_id"] = "CN.SZ.000001"
    second["daily_bar"]["provider_contract_id"] = (
        second["provider_contract_id"]
    )
    mixed["marks"].append(second)
    mixed["instrument_ids"] = [INSTRUMENT_ID, "CN.SZ.000001"]
    mixed = _reseal(mixed)
    with pytest.raises(
        PaperDailyRiskObservationError,
        match="ROW_BINDING_INVALID",
    ):
        validate_daily_risk_observation_marks(
            mixed,
            **_args(
                reading=reading,
                days=days,
                ids=(INSTRUMENT_ID, "CN.SZ.000001"),
            ),
        )

    with pytest.raises(
        PaperDailyRiskObservationError,
        match="CALENDAR_TAIL_UNKNOWN",
    ):
        validate_daily_risk_observation_marks(
            marks,
            **_args(reading=reading, days=(MONDAY,)),
        )

    stale_digest = deepcopy(marks)
    stale_digest["digest"] = "0" * 64
    with pytest.raises(
        PaperDailyRiskObservationError,
        match="BODY_BINDING_INVALID",
    ):
        validate_daily_risk_observation_marks(
            stale_digest,
            **_args(reading=reading, days=days),
        )


def test_module_ast_is_fact_assembly_only_with_exact_public_surface():
    path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "aq_next"
        / "data"
        / "paper_daily_risk_observation.py"
    )
    tree = ast.parse(path.read_text(encoding="utf-8"))

    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    forbidden_fragments = (
        "provider_registry",
        "network",
        "socket",
        "httpx",
        "requests",
        "urllib",
        "sqlite3",
    )
    assert not [
        name
        for name in imported
        if any(fragment in name for fragment in forbidden_fragments)
    ]

    assignments = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id
        in {
            "DAILY_RISK_OBSERVATION_CONTRACT",
            "DAILY_RISK_OBSERVATION_PURPOSE",
            "DAILY_RISK_OBSERVATION_SCHEMA",
        }
    }
    assert assignments == {
        "DAILY_RISK_OBSERVATION_CONTRACT": (
            "AQN-PAPER-DAILY-RISK-OBSERVATION/1"
        ),
        "DAILY_RISK_OBSERVATION_PURPOSE": "DAILY_RISK_OBSERVATION",
        "DAILY_RISK_OBSERVATION_SCHEMA": "AQN-PAPER-VALUATION-MARKS/1",
    }

    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    build = functions["build_daily_risk_observation_marks"]
    validate = functions["validate_daily_risk_observation_marks"]
    assert [arg.arg for arg in build.args.args] == ["snapshot"]
    assert [
        arg.arg for arg in build.args.kwonlyargs
    ] == [
        "account_id",
        "ledger_version",
        "instrument_ids",
        "calendar_id",
        "trading_days",
        "policy",
        "reading",
    ]
    assert [arg.arg for arg in validate.args.args] == ["marks"]
    assert [
        arg.arg for arg in validate.args.kwonlyargs
    ] == [
        "account_id",
        "ledger_version",
        "instrument_ids",
        "calendar_id",
        "trading_days",
        "policy",
        "reading",
    ]
    classes = {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.ClassDef)
    }
    assert isinstance(
        classes["PaperDailyRiskObservationError"],
        ast.ClassDef,
    )
