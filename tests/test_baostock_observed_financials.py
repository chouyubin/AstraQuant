"""Controlled SDK/store/worker boundaries. No network, user DATA root or model."""
from dataclasses import replace
from datetime import datetime, timedelta
import json
import time
from types import SimpleNamespace

import pytest

from aq_next.data import baostock_observed_financials as bs
from aq_next.data.observed_financials import FinancialDataError, ObservedFinancialBatch
from aq_next.data.snapshot_source_evidence import SourceResponseCapture, attach_snapshot_source_evidence
from aq_next.data.snapshots import SnapshotStore
from test_snapshot_source_evidence import _case, CUTOFF, STAMP


def _body(**changes):
    row = dict(zip(bs.SDK_FIELDS, ("sh.600000", "2026-08-30", "2026-06-30", "0.048994",
        "0.297749", "", "41129000000.000000", "1.554382", "", "33305838300.00", "33305838300.00")))
    row.update(changes)
    return {"schema": bs.SOURCE_RESPONSE_CONTRACT, "capture_kind": bs.CAPTURE_KIND,
            "request": {"code": "sh.600000", "year": 2026, "quarter": 2},
            "fields": list(bs.SDK_FIELDS), "rows": [row]}


def _capture(body=None):
    return SourceResponseCapture(bs.PROVIDER_ID, bs.SOURCE_RESPONSE_CONTRACT, bs.SOURCE_NAME,
        "CN.SH.600000", "FINANCIAL", bs._encode(body or _body()), STAMP, STAMP, bs.SOURCE_RESPONSE_CLOCK_BASIS)


def _batch(capture=None):
    capture = capture or _capture()
    record, provenance = bs.normalize_capture(capture)
    return ObservedFinancialBatch((record,), (provenance,), (), CUTOFF, CUTOFF, (), bs.PROVIDER_ID, (capture,))


def test_distinct_units_and_dates_roundtrip_original_store_and_research_selection(tmp_path, isolated_profile_lease_factory):
    from aq_next.data.snapshot_model_input import SnapshotModelInputSelection, _select_records
    from aq_next.data.snapshot_source_evidence import project_snapshot_model_input_evidence
    from aq_next.research.limited_sources import _domain_facts, _financial_fields
    from aq_next.runtime import _financial_provenance_value

    batch = _batch()
    document, _, _ = _case()
    document["financials"] = [dict(batch.financials[0], provenance=batch.provenance_records[0])]
    document = attach_snapshot_source_evidence(document, financial_batch=batch)
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    saved = store.import_json(json.dumps(document).encode(), knowledge_cutoff=CUTOFF)
    cold = store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    row, = cold.financials
    provenance = _financial_provenance_value(row)
    assert set(dict(row.fields)) == {"reported_net_profit", "eps_ttm"}
    assert provenance["unverified_units"]["roeAvg"] == "UNKNOWN"
    assert provenance["publisher_available_at"] is provenance["upstream_update_at"] is None
    assert provenance["pubDate"] == "2026-08-30" and row.available_at == CUTOFF
    assert _financial_fields(cold, row.instrument_id) == ("reported_net_profit", "eps_ttm")
    assert _domain_facts(cold, row.instrument_id, "FINANCIAL", CUTOFF)["missing_fields"] == []
    for field in ("reported_net_profit", "eps_ttm"):
        records, reason = _select_records(cold, SnapshotModelInputSelection(row.instrument_id, "FINANCIAL", (field,)), field, CUTOFF, 4)
        assert reason is None
        projection = project_snapshot_model_input_evidence(cold, instrument_id=row.instrument_id,
            domain="FINANCIAL", field=field, price_basis="RAW", records_json=json.dumps(records), knowledge_cutoff=STAMP)
        assert projection["records"][0]["source"]["provider_contract_id"] == bs.SOURCE_RESPONSE_CONTRACT
        assert projection["records"][0]["financial_provenance"]["capture_kind"] == bs.CAPTURE_KIND
    assert json.loads(cold.source_evidence_json)["rights_status"] == "RIGHTS_UNKNOWN"


def test_exact_baostock_adapter_requires_independent_local_reader_and_f10_stays_strict(tmp_path, isolated_profile_lease_factory):
    from aq_next.data.snapshot_model_input import (
        SnapshotModelInputSelection, _select_records, SnapshotModelInputRightsRequest,
        SnapshotModelInputRightsEvidence, SnapshotModelInputError,
        build_baostock_snapshot_model_input_registrations, build_eastmoney_snapshot_model_input_registrations,
    )

    batch = _batch()
    document, _, _ = _case()
    document["financials"] = [dict(batch.financials[0], provenance=batch.provenance_records[0])]
    document = attach_snapshot_source_evidence(document, financial_batch=batch)
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    saved = store.import_json(json.dumps(document).encode(), knowledge_cutoff=CUTOFF)
    cold = store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    selection = SnapshotModelInputSelection("CN.SH.600000", "FINANCIAL", ("eps_ttm",))
    records, reason = _select_records(cold, selection, "eps_ttm", CUTOFF, 4)
    assert reason is None
    request = SnapshotModelInputRightsRequest(snapshot_store=store, snapshot=cold,
        binding_digest="a" * 64, account_id="CONTROLLED-adapter-only", configuration_digest="b" * 64,
        knowledge_cutoff=STAMP, snapshot_knowledge_cutoff=STAMP,
        instrument_id="CN.SH.600000", domain="FINANCIAL", field="eps_ttm", price_basis="RAW",
        records_json=json.dumps(records), required_uses=("LOCAL_MODEL_INPUT",))
    with pytest.raises(SnapshotModelInputError, match="BAOSTOCK_FINANCIAL_RIGHTS_VERIFIER_REQUIRED"):
        build_baostock_snapshot_model_input_registrations()[0].verify(request)
    with pytest.raises(SnapshotModelInputError, match="SOURCE_CONTRACT_UNSUPPORTED"):
        build_eastmoney_snapshot_model_input_registrations()[0].verify(request)
    calls = []
    def controlled_reader(bound):
        # Adapter protocol only; this is deliberately not a SOURCE owner grant.
        calls.append(bound)
        assert bound.snapshot_store is store and bound.snapshot is cold
        projection = json.loads(bound.source_bindings_json)
        assert projection["records"][0]["source"]["provider_id"] == bs.PROVIDER_ID
        return SnapshotModelInputRightsEvidence(request_digest=bound.request_digest,
            allowed_uses=("LOCAL_MODEL_INPUT",), source_evidence_digest="c" * 64,
            rights_evidence_digest="d" * 64, rights_generation="1", revocation_generation="1")
    verifier = build_baostock_snapshot_model_input_registrations(financial_verify=controlled_reader)[0].verify
    result = verifier(request)
    assert result.request_digest == request.request_digest and result.allowed_uses == ("LOCAL_MODEL_INPUT",)
    for changed in (replace(request, field="basic_eps"), replace(request, required_uses=("REMOTE_MODEL_INPUT",))):
        with pytest.raises(SnapshotModelInputError, match="BAOSTOCK_REQUEST_INVALID"):
            verifier(changed)
    assert len(calls) == 1


@pytest.mark.parametrize("change", ["empty", "no_metrics", "wrong_code", "wrong_period", "future", "nan", "alias", "oversize"])
def test_invalid_or_empty_report_never_becomes_completed_financials(change):
    body = _body()
    if change == "empty": body["rows"] = []
    elif change == "no_metrics": body["rows"][0].update(netProfit="", epsTTM="")
    elif change == "wrong_code": body["rows"][0]["code"] = "sz.000001"
    elif change == "wrong_period": body["rows"][0]["statDate"] = "2026-03-31"
    elif change == "future": body["rows"][0]["pubDate"] = "2026-10-31"
    elif change == "nan": body["rows"][0]["roeAvg"] = "NaN"
    elif change == "alias": body["fields"][7] = "EPSJB"
    else: body["rows"][0]["netProfit"] = "1" * bs.MAX_RESPONSE_BYTES
    with pytest.raises(FinancialDataError):
        bs.normalize_capture(_capture(body))


def test_self_declared_provenance_or_value_cannot_replace_capture():
    batch = _batch()
    for altered in ("value", "unit", "availability", "row", "body"):
        record, provenance, capture = batch.financials[0], batch.provenance_records[0], batch.source_responses[0]
        if altered == "value": record["fields"]["eps_ttm"] = "2"
        elif altered == "unit": provenance["field_sources"]["eps_ttm"]["unit"] = "PERCENT"
        elif altered == "availability": record["available_at"] = record["published_at"]
        elif altered == "row": provenance["row_sha256"] = "f" * 64
        else: capture = replace(capture, body=capture.body + b" ")
        with pytest.raises(FinancialDataError, match="FINANCIAL_SOURCE_RECORD_MISMATCH"):
            bs.validate_financial_source_capture(capture, record=record, provenance=provenance)


@pytest.mark.parametrize("change", ["roe_unit", "alias", "bool", "publication_as_available"])
def test_new_metadata_version_is_strict_even_without_capture(tmp_path, isolated_profile_lease_factory, change):
    from aq_next.data.snapshots import SnapshotImportError

    batch = _batch()
    document, _, _ = _case()
    row = dict(batch.financials[0], provenance=batch.provenance_records[0])
    if change == "roe_unit": row["provenance"]["unverified_units"]["roeAvg"] = "PERCENT"
    elif change == "alias": row["fields"]["basic_eps"] = row["fields"].pop("eps_ttm")
    elif change == "bool": row["provenance"]["paper_confirmation"] = 0
    else: row["available_at"] = row["published_at"]
    document["financials"] = [row]
    document.pop("source_evidence")
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    with pytest.raises(SnapshotImportError, match="FINANCIAL_PROVENANCE"):
        store.import_json(json.dumps(document).encode(), knowledge_cutoff=CUTOFF)


def test_original_budget_settles_login_exception_and_preserves_charge(tmp_path):
    from aq_next.data.baostock_free_market_data import BaoStockAshareProvider, _PersistentRequestBudget
    from test_baostock_free_market_data import _FakeClock

    class Client:
        logout_count = 0
        def login(self): raise RuntimeError("CONTROLLED connection failure")
        def logout(self):
            self.logout_count += 1
            return SimpleNamespace(error_code="0")

    clock, client = _FakeClock(), Client()
    budget = _PersistentRequestBudget(path=tmp_path / "budget.json")
    provider = BaoStockAshareProvider(client=client, clock=clock.wall,
        monotonic=clock.monotonic, sleeper=clock.sleep, _request_budget=budget)
    with pytest.raises(RuntimeError, match="CONTROLLED connection failure"):
        bs._fetch_profit_sdk(_body()["request"], provider=provider)
    saved = json.loads((tmp_path / "budget.json").read_text().split("\n", 1)[1])
    assert saved["session_active"] is False and client.logout_count == 1
    assert saved["request_count"] == 3


@pytest.mark.parametrize("mode", ["success", "query_error", "logout_error"])
def test_sdk_exact_profit_columns_and_original_budget_cleanup(tmp_path, mode):
    from aq_next.data.baostock_free_market_data import BaoStockAshareProvider, _PersistentRequestBudget
    from test_baostock_free_market_data import _FakeClock, _Result

    calls = []
    class Client:
        def login(self):
            calls.append("login")
            return SimpleNamespace(error_code="0")
        def query_profit_data(self, **request):
            calls.append(request)
            return _Result([list(_body()["rows"][0].values())], fields=bs.SDK_FIELDS,
                           error_code="1" if mode == "query_error" else "0")
        def logout(self):
            calls.append("logout")
            return SimpleNamespace(error_code="1" if mode == "logout_error" else "0")
    clock = _FakeClock()
    provider = BaoStockAshareProvider(client=Client(), clock=clock.wall,
        monotonic=clock.monotonic, sleeper=clock.sleep,
        _request_budget=_PersistentRequestBudget(path=tmp_path / "budget.json"))
    if mode == "success":
        response = bs._fetch_profit_sdk(_body()["request"], provider=provider)
        assert response == _body()
    else:
        with pytest.raises(FinancialDataError, match="FINANCIAL_BAOSTOCK_.*_FAILED"):
            bs._fetch_profit_sdk(_body()["request"], provider=provider)
    assert calls == ["login", _body()["request"], "logout"]
    saved = json.loads((tmp_path / "budget.json").read_text().split("\n", 1)[1])
    assert saved["request_count"] == 3
    assert saved["session_active"] is (mode == "logout_error")


def _blocked_worker(connection, request):
    connection.send_bytes(b"READY")
    assert connection.recv_bytes(8) == b"SEND"
    time.sleep(30)


def _invalid_worker(connection, request):
    connection.send_bytes(b"READY")
    assert connection.recv_bytes(8) == b"SEND"
    connection.send_bytes(b"not JSON")
    connection.close()


def test_malformed_worker_message_remains_explicit_failure():
    with pytest.raises(FinancialDataError, match="FINANCIAL_WORKER_RESPONSE_INVALID"):
        bs._fetch_guarded(_body()["request"], deadline=time.monotonic() + 5,
                          before_send=lambda: None, _worker_target=_invalid_worker)


def test_spawn_timeout_reaps_child_without_network():
    import multiprocessing
    before = {p.pid for p in multiprocessing.active_children()}
    started = time.monotonic()
    with pytest.raises(FinancialDataError, match="FINANCIAL_ROUND_DEADLINE_EXCEEDED"):
        bs._fetch_guarded(_body()["request"], deadline=started + 1.5,
                          before_send=lambda: None, _worker_target=_blocked_worker)
    assert time.monotonic() - started < 4
    assert {p.pid for p in multiprocessing.active_children()} == before


def test_provider_single_deadline_real_observation_and_no_empty_fallback(monkeypatch):
    now = [CUTOFF]
    calls = []
    def fetch(request, *, deadline, before_send):
        calls.append((request, deadline))
        now[0] += timedelta(seconds=1)
        if len(calls) == 1:
            return bs._encode(_body())
        body = _body()
        body["request"] = request
        body["rows"] = []
        return bs._encode(body)
    monkeypatch.setattr(bs, "_fetch_guarded", fetch)
    result = bs.BaoStockObservedFinancialsProvider(clock=lambda: now[0]).fetch(("600000.SH", "000001.SZ"))
    assert len(calls) == 2 and calls[0][1] == calls[1][1]
    assert len(result.records) == 1 and result.records[0].available_at == CUTOFF + timedelta(seconds=1)
    assert result.issues[0].code == "FINANCIALS_MISSING"
    assert result.fetch_statuses[1].cache_status == "REFRESH_FAILED"
    assert result.provenance_records[0]["pubDate"] != result.records[0].available_at.date().isoformat()


def _provider_status_case(monkeypatch, *, empty=False):
    def fetch(request, *, deadline, before_send):
        body = _body()
        assert request == body["request"]
        if empty:
            body["rows"] = []
        return bs._encode(body)

    monkeypatch.setattr(bs, "_fetch_guarded", fetch)
    batch = bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(("600000.SH",))
    document, _, _ = _case()
    document["financials"] = [dict(record, provenance=provenance)
                             for record, provenance in zip(batch.financials, batch.provenance_records)]
    document["source"]["research_input_issues"] = list(dict.fromkeys(issue.code for issue in batch.issues))
    document["source"]["financial_fetch_status"] = list(batch.fetch_status_records)
    return batch, attach_snapshot_source_evidence(document, financial_batch=batch)


@pytest.mark.parametrize("empty", [False, True], ids=["observed", "empty"])
def test_provider_status_version_and_limits_survive_original_store(
    monkeypatch, tmp_path, isolated_profile_lease_factory, empty,
):
    from aq_next.runtime import _canonical_value

    batch, document = _provider_status_case(monkeypatch, empty=empty)
    status, = batch.fetch_status_records
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    saved = store.import_json(json.dumps(document).encode(), knowledge_cutoff=CUTOFF)
    cold = store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    parsed, = cold.source.financial_fetch_status
    assert parsed.schema == status["schema"] == bs.FETCH_STATUS_SCHEMA
    assert parsed.provider_id == bs.PROVIDER_ID and parsed.provider_contract_id == bs.SOURCE_RESPONSE_CONTRACT
    assert parsed.max_response_bytes == 65536 and parsed.max_rows_per_response == 1
    assert parsed.max_reports_per_symbol == parsed.max_observations_per_symbol == 1
    assert parsed.round_deadline_seconds == 90 and parsed.pit_history_scope == "CURRENT_OBSERVATION_ONLY"
    assert parsed.available_record_count == len(cold.financials) == (0 if empty else 1)
    assert parsed.failure_code == ("FINANCIALS_MISSING" if empty else None)
    # The original runtime projection's legacy default must not relabel /2.
    assert {"schema": "AQN-FINANCIAL-FETCH-STATUS/1", **_canonical_value(parsed)} == status


def test_status_parser_refuses_provider_version_limits_and_cache_mismatch(monkeypatch):
    from aq_next.data.observed_financials import FinancialFetchStatus
    from aq_next.data.snapshots import SnapshotImportError, _parse_financial_fetch_status

    batch, _ = _provider_status_case(monkeypatch)
    status, = batch.fetch_status_records
    changed_rows = [
        {**status, "schema": "AQN-FINANCIAL-FETCH-STATUS/1"},
        {key: value for key, value in status.items() if key != "provider_id"},
        {**status, "provider_id": "efinance-eastmoney@0.5.9"},
        {**status, "provider_contract_id": "AQN-EASTMONEY-F10-RESPONSE/1"},
        {**status, "max_reports_per_symbol": 4},
        {**status, "max_rows_per_response": 16},
        {**status, "max_response_bytes": 1048576},
        {**status, "round_deadline_seconds": 12},
        {**status, "max_observations_per_symbol": True},
        {**status, "cache_status": "CACHE_HIT"},
        {**status, "available_record_count": 0},
        {**status, "unknown": True},
    ]
    legacy = FinancialFetchStatus("600000.SH", "CN.SH.600000", "REFRESHED", CUTOFF, CUTOFF, None, 900, 1, 0, 1).as_dict()
    parsed, = _parse_financial_fetch_status([legacy], CUTOFF)
    assert parsed.max_reports_per_symbol == 4 and parsed.round_deadline_seconds == 12
    changed_rows.extend(({**legacy, "max_reports_per_symbol": 1}, {**legacy, "round_deadline_seconds": 20}))
    for changed in changed_rows:
        with pytest.raises(SnapshotImportError, match="FINANCIAL_FETCH_STATUS_INVALID"):
            _parse_financial_fetch_status([changed], CUTOFF)


def test_status_must_match_actual_financial_provenance(monkeypatch, tmp_path, isolated_profile_lease_factory):
    from copy import deepcopy
    from aq_next.data.observed_financials import FinancialFetchStatus
    from aq_next.data.snapshots import SnapshotImportError

    _batch, document = _provider_status_case(monkeypatch)
    for mismatch in ("legacy_status", "missing_provenance", "wrong_observation"):
        profile = tmp_path / mismatch
        store = SnapshotStore(profile / "imports", profile_lease=isolated_profile_lease_factory(profile))
        changed = deepcopy(document)
        if mismatch == "legacy_status":
            changed["source"]["financial_fetch_status"] = [FinancialFetchStatus(
                "600000.SH", "CN.SH.600000", "REFRESHED", CUTOFF, CUTOFF, None, 900, 1, 0, 1,
            ).as_dict()]
        elif mismatch == "missing_provenance":
            changed["financials"][0].pop("provenance")
        else:
            status = changed["source"]["financial_fetch_status"][0]
            status["last_success_at"] = status["last_attempt_at"] = (CUTOFF - timedelta(seconds=1)).isoformat()
        with pytest.raises(SnapshotImportError, match="financial source status mismatch"):
            store.import_json(json.dumps(changed).encode(), knowledge_cutoff=CUTOFF)
