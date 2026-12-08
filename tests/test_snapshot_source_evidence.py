"""Controlled offline checks; source material never grants model/Paper rights."""
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
import base64
import hashlib
import json

import pytest

from aq_next.data.free_market_data import DailyQuote, EfinanceAshareProvider, canonical_row_sha256
from aq_next.data.snapshot_source_evidence import (
    SourceResponseCapture, SnapshotSourceEvidenceError,
    attach_snapshot_source_evidence, validate_snapshot_source_evidence,
)
from aq_next.data.snapshots import SnapshotImportError, SnapshotStore, SourceOrigin


STAMP = "2026-09-21T16:00:00+08:00"
CUTOFF = datetime.fromisoformat(STAMP)


def _hash(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(",", ":")).encode()).hexdigest()


def _case(*, capture=True, legacy_hash=None):
    row = {"日期": "2026-09-21", "开盘": "10", "收盘": "10.5", "最高": "11", "最低": "9",
           "成交量": "12", "成交额": "12600", "振幅": "2", "涨跌幅": "3", "涨跌额": "4", "换手率": "5",
           "股票名称": "controlled", "股票代码": "600000"}
    body = json.dumps({"rc": 0, "data": {"code": "600000", "market": 1, "name": "controlled",
        "klines": [",".join(row[name] for name in ("日期", "开盘", "收盘", "最高", "最低", "成交量", "成交额", "振幅", "涨跌幅", "涨跌额", "换手率"))]}}, ensure_ascii=False).encode()
    response = SourceResponseCapture("efinance-eastmoney@0.5.9", "efinance-eastmoney@0.5.9", "EASTMONEY",
                                     "CN.SH.600000", "RAW", body, STAMP, STAMP, "LOCAL_SYSTEM_CLOCK")
    quote = DailyQuote("CN.SH.600000", "600000", "controlled", date(2026, 9, 21),
        Decimal("10"), Decimal("11"), Decimal("9"), Decimal("10.5"), 1200, "RAW_EFINANCE_FQT0",
        provider_id="efinance-eastmoney@0.5.9", provider_contract_id="efinance-eastmoney@0.5.9", upstream="EASTMONEY",
        raw_row_sha256=legacy_hash or canonical_row_sha256(row), amount_cny=Decimal("12600"), turnover_rate_pct=Decimal("5"),
        source_row_json=json.dumps(row, ensure_ascii=False), source_response=response if capture else None)
    adjusted = replace(quote, adjustment="EFINANCE_FQT1", source_response=replace(response, price_basis="RESEARCH_ADJUSTED") if capture else None)
    document = json.loads(EfinanceAshareProvider.snapshot_document((quote,), (adjusted,),
        snapshot_id="CONTROLLED-source-evidence", revision_id="CONTROLLED-r1", snapshot_at=CUTOFF, observed_at=CUTOFF))
    return document, quote, adjusted


def test_body_dedup_keeps_both_price_contexts_and_never_rights():
    document, _, _ = _case()
    evidence = document["source_evidence"]
    assert len(evidence["bodies"]) == 1 and len(evidence["captures"]) == 2
    assert {item["price_basis"] for item in evidence["captures"].values()} == {"RAW", "RESEARCH_ADJUSTED"}
    assert all(row["verification_status"] == "RAW_RESPONSE_RENORMALIZED" for row in evidence["rows"])
    assert evidence["rights_status"] == "RIGHTS_UNKNOWN"
    assert evidence["source_authenticity"] == "UNVERIFIED"
    assert all(row["availability"]["source_available_at"] is None for row in evidence["rows"])


def test_original_store_cold_read_retains_evidence_without_origin_upgrade(tmp_path, isolated_profile_lease_factory):
    document, _, _ = _case()
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    saved = store.import_json(json.dumps(document, ensure_ascii=False).encode(), knowledge_cutoff=CUTOFF,
                              source_origin=SourceOrigin.OBSERVED_FREE)
    cold = store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    assert cold.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert cold.source_evidence_json == saved.source_evidence_json
    assert json.loads(cold.source_evidence_json)["rights_status"] == "RIGHTS_UNKNOWN"


@pytest.mark.parametrize("field,value", [("close", "10.6"), ("volume", 12), ("available_at", "2026-09-21T14:00:00+08:00")])
def test_updated_self_declared_hash_cannot_hide_changed_normalized_row(field, value):
    document, _, _ = _case()
    saved = document["prices"]["raw"][0]
    saved[field] = value
    document["source_evidence"]["rows"][0]["normalized_row_sha256"] = _hash(saved)
    if field == "available_at":
        document["source_evidence"]["rows"][0]["availability"]["snapshot_available_at"] = value
    with pytest.raises(SnapshotSourceEvidenceError, match="MISMATCH"):
        validate_snapshot_source_evidence(document)


def test_cold_parse_rejects_tampered_source_bytes_even_with_valid_snapshot_hash(tmp_path, isolated_profile_lease_factory):
    document, _, _ = _case()
    body_hash = next(iter(document["source_evidence"]["bodies"]))
    document["source_evidence"]["bodies"][body_hash] = base64.b64encode(b'{"rc":1}').decode()
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    with pytest.raises(SnapshotImportError, match="SOURCE_EVIDENCE_BODY_HASH_MISMATCH"):
        store.import_json(json.dumps(document).encode(), knowledge_cutoff=CUTOFF)


def test_missing_body_is_row_only_and_legacy_whole_row_hash_is_only_a_declaration():
    document, _, _ = _case(capture=False, legacy_hash="f" * 64)
    entry = document["source_evidence"]["rows"][0]
    assert entry["capture_status"] == "ROW_ONLY" and entry["verification_status"] == "ROW_RENORMALIZED"
    assert entry["source_row_sha256"] != entry["declared_source_row_sha256"] == "f" * 64
    assert entry["missing_reason"] == "RAW_RESPONSE_UNAVAILABLE"


def test_legacy_missing_source_row_preserves_snapshot_with_explicit_gap():
    document, quote, adjusted = _case()
    document.pop("source_evidence")
    result = attach_snapshot_source_evidence(document,
        (replace(quote, source_row_json=None, source_response=None),),
        (replace(adjusted, source_row_json=None, source_response=None),))
    assert all(row["verification_status"] == "ROW_UNAVAILABLE" for row in result["source_evidence"]["rows"])


def test_unsupported_sdk_retains_row_without_claiming_renormalization():
    document, quote, adjusted = _case()
    document.pop("source_evidence")
    transform = lambda row: replace(row, provider_id="controlled-sdk", provider_contract_id="controlled-v1", source_response=None)
    result = attach_snapshot_source_evidence(document, (transform(quote),), (transform(adjusted),))
    assert all(row["verification_status"] == "NORMALIZER_UNAVAILABLE" for row in result["source_evidence"]["rows"])


def test_sensitive_raw_response_is_not_archived_and_cannot_be_imported():
    document, quote, adjusted = _case()
    document.pop("source_evidence")
    capture = replace(quote.source_response, body=b'{"metadata":{"access_token":"controlled-secret"}}')
    result = attach_snapshot_source_evidence(document, (replace(quote, source_response=capture),), ())
    assert not result["source_evidence"]["bodies"]
    assert result["source_evidence"]["rows"][0]["missing_reason"] == "SOURCE_EVIDENCE_SENSITIVE_FIELDS"
    body_hash = hashlib.sha256(capture.body).hexdigest()
    result["source_evidence"]["bodies"][body_hash] = base64.b64encode(capture.body).decode()
    with pytest.raises(SnapshotSourceEvidenceError, match="SENSITIVE_FIELDS"):
        validate_snapshot_source_evidence(result)


def test_source_evidence_cannot_be_rebound_to_another_snapshot_or_wrong_use():
    document, _, _ = _case()
    other = deepcopy(document)
    other["snapshot_id"] += "-other"
    with pytest.raises(SnapshotSourceEvidenceError, match="MANIFEST_INVALID"):
        validate_snapshot_source_evidence(other)
    document["source_evidence"]["rights_status"] = "LOCAL_MODEL_INPUT"
    with pytest.raises(SnapshotSourceEvidenceError, match="MANIFEST_INVALID"):
        validate_snapshot_source_evidence(document)


def test_field_units_and_lot_conversion_are_rechecked():
    document, _, _ = _case()
    document["source_evidence"]["rows"][0]["field_sources"]["volume"]["conversion"] = "IDENTITY"
    with pytest.raises(SnapshotSourceEvidenceError, match="FIELD_SOURCES_MISMATCH"):
        validate_snapshot_source_evidence(document)


def test_unknown_adjustment_version_is_a_local_evidence_gap():
    document, quote, adjusted = _case()
    document.pop("source_evidence")
    document["prices"]["research_adjusted"][0]["adjustment_version"] = "CONTROLLED-UNKNOWN-METHOD"
    result = attach_snapshot_source_evidence(document, (quote,), (adjusted,))
    rows = result["source_evidence"]["rows"]
    assert rows[0]["verification_status"] == "RAW_RESPONSE_RENORMALIZED"
    assert rows[1]["verification_status"] == "ADJUSTMENT_VERSION_UNVERIFIED"
    assert rows[1]["missing_reason"] == "ADJUSTMENT_VERSION_UNVERIFIED"
    validate_snapshot_source_evidence(result)


@pytest.mark.parametrize("slot", ["RAW", "RESEARCH_ADJUSTED"])
def test_ef_known_adjustment_in_wrong_slot_is_rejected_without_wire_bytes(slot):
    document, quote, adjusted = _case(capture=False)
    document.pop("source_evidence")
    if slot == "RAW":
        quote = replace(quote, adjustment="EFINANCE_FQT1")
    else:
        adjusted = replace(adjusted, adjustment="RAW_EFINANCE_FQT0")
    with pytest.raises(SnapshotSourceEvidenceError, match="SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH"):
        attach_snapshot_source_evidence(document, (quote,), (adjusted,))


def test_cold_validation_rejects_changed_source_adjustment():
    document, _, _ = _case(capture=False)
    document["source_evidence"]["rows"][0]["source_adjustment"] = "EFINANCE_FQT1"
    with pytest.raises(SnapshotSourceEvidenceError, match="SOURCE_EVIDENCE_ADJUSTMENT_BASIS_MISMATCH"):
        validate_snapshot_source_evidence(document)


def test_legacy_missing_adjustment_has_no_invented_normalization():
    document, quote, adjusted = _case(capture=False)
    document.pop("source_evidence")
    transform = lambda item: replace(item, adjustment=None, source_row_json=None, source_response=None)
    result = attach_snapshot_source_evidence(document, (transform(quote),), (transform(adjusted),))
    assert all(row["verification_status"] == "ROW_UNAVAILABLE" for row in result["source_evidence"]["rows"])
    assert all(row["source_adjustment"] is None for row in result["source_evidence"]["rows"])


def test_missing_adjustment_with_rows_is_an_explicit_scope_gap():
    document, quote, adjusted = _case(capture=False)
    document.pop("source_evidence")
    result = attach_snapshot_source_evidence(document, (replace(quote, adjustment=None),), (adjusted,))
    entry = result["source_evidence"]["rows"][0]
    assert entry["verification_status"] == "SOURCE_ADJUSTMENT_UNVERIFIED"
    assert "SOURCE_ADJUSTMENT_UNVERIFIED" in entry["limitations"]


def test_ef_sdk_close_alias_is_preserved_and_renormalized():
    document, quote, adjusted = _case(capture=False)
    document.pop("source_evidence")
    raw = json.loads(quote.source_row_json)
    raw[" 收盘"] = raw.pop("收盘")
    transform = lambda item: replace(item, source_row_json=json.dumps(raw, ensure_ascii=False))
    result = attach_snapshot_source_evidence(document, (transform(quote),), (transform(adjusted),))
    entry = result["source_evidence"]["rows"][0]
    assert entry["verification_status"] == "ROW_RENORMALIZED"
    assert entry["field_sources"]["close"]["upstream_field"] == " 收盘"


def test_cold_validation_decodes_one_body_once_for_both_contexts(monkeypatch):
    import aq_next.data.snapshot_source_evidence as source_module
    document, _, _ = _case()
    original, bodies = source_module._json, []
    def observe(raw):
        if type(raw) is bytes:
            bodies.append(raw)
        return original(raw)
    monkeypatch.setattr(source_module, "_json", observe)
    validate_snapshot_source_evidence(document)
    assert len(bodies) == 1


@pytest.mark.parametrize("unsafe", [False, True])
def test_attach_memoizes_exact_capture_and_failure_but_runs_final_validation(monkeypatch, unsafe):
    import aq_next.data.snapshot_source_evidence as source_module
    document, quote, _ = _case()
    document.pop("source_evidence")
    body = json.loads(quote.source_response.body)
    body["data"]["klines"].append(body["data"]["klines"][0].replace("2026-09-21", "2026-09-20"))
    if unsafe:
        body["auth"] = {"api_key": "controlled-secret"}
    capture = replace(quote.source_response, body=json.dumps(body, ensure_ascii=False).encode())
    quote = replace(quote, source_response=capture)
    raw = json.loads(quote.source_row_json)
    raw["日期"] = "2026-09-20"
    previous = replace(quote, trade_date=date(2026, 9, 20), source_row_json=json.dumps(raw, ensure_ascii=False))
    saved = deepcopy(document["prices"]["raw"][0])
    saved.update(trade_date="2026-09-20", available_at="2026-09-20T15:05:00+08:00")
    document["prices"]["raw"].append(saved)
    original, calls = source_module._json, []
    def observe(raw):
        if type(raw) is bytes:
            calls.append(raw)
        return original(raw)
    monkeypatch.setattr(source_module, "_json", observe)
    result = attach_snapshot_source_evidence(document, (quote, previous))
    # One producer check plus one independent final cold check, or one cached
    # failed producer check with no unsafe body left for the final checker.
    assert len(calls) == (1 if unsafe else 2)
    if unsafe:
        assert not result["source_evidence"]["bodies"]
    else:
        assert len(result["source_evidence"]["captures"]) == 1


def _financial_case(*, missing_first=False):
    from aq_next.data.observed_financials import ObservedFinancials
    from test_observed_financials import _Clock, _Transport, _response
    from datetime import timedelta
    batch = ObservedFinancials(clock=_Clock(CUTOFF), transport=_Transport(_response())).fetch(("600000.SH",))
    if missing_first:
        first = CUTOFF - timedelta(minutes=1)
        batch = replace(batch, records=(replace(batch.records[0], available_at=first),),
                        provenance=(replace(batch.provenance[0], first_observed_at=first),))
    document, _, _ = _case()
    document["financials"] = [dict(batch.records[0].as_snapshot_record(), provenance=batch.provenance[0].as_dict())]
    return attach_snapshot_source_evidence(document, financial_batch=batch)


def test_financial_source_is_reparsed_and_preserves_market_evidence():
    document = _financial_case()
    assert len(document["source_evidence"]["rows"]) == 3
    financial = document["source_evidence"]["rows"][-1]
    assert financial["verification_status"] == "RAW_RESPONSE_RENORMALIZED"
    assert financial["provider_id"] == "eastmoney-f10-main-financials@public-v1"
    assert financial["first_observation_response_id"] == financial["response_id"]
    validate_snapshot_source_evidence(document)


def test_financial_changed_value_cannot_be_hidden_by_new_normalized_hash():
    document = _financial_case()
    document["financials"][0]["fields"]["revenue"] = "1"
    document["source_evidence"]["rows"][-1]["normalized_row_sha256"] = _hash(document["financials"][0])
    with pytest.raises(SnapshotSourceEvidenceError, match="RENORMALIZATION_FAILED"):
        validate_snapshot_source_evidence(document)


def test_missing_first_financial_body_is_a_gap_without_rejecting_saved_values():
    document = _financial_case(missing_first=True)
    entry = document["source_evidence"]["rows"][-1]
    assert entry["verification_status"] == "CURRENT_RESPONSE_PIT_UNVERIFIED"
    assert entry["missing_reason"] == "FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE"
    assert document["financials"][0]["fields"]["revenue"] != "0"
    validate_snapshot_source_evidence(document)


def test_baostock_uppercase_source_code_matches_original_normalizer():
    document, quote, adjusted = _case()
    document.pop("source_evidence")
    def convert(item, is_adjusted):
        flag = "2" if is_adjusted else "3"
        row = {"date": "2026-09-21", "code": "SH.600000", "open": "10", "high": "11", "low": "9",
               "close": "10.5", "volume": "1200", "preclose": "10", "tradestatus": "1", "adjustflag": flag}
        upstream = {"provider": "baostock-python-sdk", "tradestatus": "1", "preclose": "10", "adjustflag": flag}
        return replace(item, provider_id="baostock-python-sdk", provider_contract_id="baostock-a-share-daily-history-v1",
                       upstream=json.dumps(upstream), source_row_json=json.dumps(row), source_response=None,
                       amount_cny=None, turnover_rate_pct=None,
                       adjustment="RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2" if is_adjusted else "RAW_BAOSTOCK_UNADJUSTED_3")
    for basis in ("raw", "research_adjusted"):
        document["prices"][basis][0].pop("amount_cny")
        document["prices"][basis][0].pop("turnover_rate_pct")
    document["prices"]["research_adjusted"][0]["adjustment_version"] = "RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2@baostock-a-share-daily-history-v1"
    result = attach_snapshot_source_evidence(document, (convert(quote, False),), (convert(adjusted, True),))
    assert all(row["verification_status"] == "ROW_RENORMALIZED" for row in result["source_evidence"]["rows"])
    validate_snapshot_source_evidence(json.loads(json.dumps(result)))


def test_financial_body_numeric_type_cannot_be_replaced_by_string_in_row_excerpt():
    from aq_next.data.snapshot_source_evidence import _canonical
    exact_number = Decimal("12345678901234567890.12345678901234567890")
    encoded = _canonical({"number": exact_number, "text": str(exact_number)})
    assert encoded == '{"number":12345678901234567890.12345678901234567890,"text":"12345678901234567890.12345678901234567890"}'
    assert json.loads(encoded, parse_float=Decimal) == {"number": exact_number, "text": str(exact_number)}
    document = _financial_case()
    entry = document["source_evidence"]["rows"][-1]
    raw = json.loads(entry["source_row_json"])
    assert type(raw["EPSJB"]) is float
    raw["EPSJB"] = str(raw["EPSJB"])
    entry["source_row_json"] = json.dumps(raw)
    entry["source_row_sha256"] = _hash(raw)
    with pytest.raises(SnapshotSourceEvidenceError, match="SOURCE_EVIDENCE_RAW_ROW_MISMATCH"):
        validate_snapshot_source_evidence(document)
