"""Controlled transport -> original Paper producer -> store/cold-read seams."""
from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import json
from types import SimpleNamespace

import aq_next.data.free_market_data as daily
from aq_next.data.observed_financials import ObservedFinancialsProvider
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.data.snapshot_model_input import SnapshotModelInputRegistry, SnapshotModelInputSelection
from aq_next.paper_application import PaperApplication
from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.persistence.ledger import ClockReading
from aq_next.runtime import _ResearchRuntime
from test_observed_financials import _Transport, _response, _row


AT = datetime.fromisoformat("2026-10-24T11:00:00+08:00")


def _provider(monkeypatch):
    class ControlledDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return AT if tz is None else AT.astimezone(tz)
    monkeypatch.setattr(daily, "datetime", ControlledDateTime)
    calls, bodies = [], []

    def get(_url, *, params, **kwargs):
        assert kwargs["verify"] is True
        calls.append(dict(params))
        market, code = params["secid"].split(".")
        price = "10" if params["fqt"] == "0" else "9"
        body = json.dumps({"rc": 0, "data": {
            "code": code, "market": int(market), "name": "CONTROLLED " + code,
            "klines": [f"2026-10-23,{price},{price},{price},{price},12,12000,0,0,0,0.5"],
        }}, ensure_ascii=False).encode("utf-8")
        bodies.append(body)
        return SimpleNamespace(status_code=200, content=body, json=lambda: json.loads(body),
                               raise_for_status=lambda: None,
                               headers={"Authorization": "CONTROLLED-SECRET-NEVER-ARCHIVE"})
    provider = object.__new__(daily.EfinanceAshareProvider)
    provider._client = daily._VerifiedEastmoneyHistoryClient(get)
    return provider, calls, bodies


def _runtime(store, lease):
    runtime = object.__new__(_ResearchRuntime)
    runtime._snapshot_store = store
    runtime._snapshot_store_path = store.import_dir.resolve()
    runtime._profile_dir = lease.profile_root
    runtime.profile_lease = lease
    runtime._issued_snapshots = {}
    return runtime


def test_original_paper_producer_archives_market_and_financial_bodies_then_cold_validates(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    provider, calls, bodies = _provider(monkeypatch)
    financial_body = _response([_row(SECUCODE="600519.SH", SECURITY_CODE="600519")])
    financials = ObservedFinancialsProvider(clock=lambda: AT, transport=_Transport(financial_body))
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    runtime = _runtime(store, lease)
    market = ObservedPaperMarketData(("600519.SH",), lambda: ClockReading(AT, AT), financials_provider=financials)
    market.provider = provider
    market.bind_runtime(runtime)
    snapshot = market.snapshot(SimpleNamespace(task_key="CONTROLLED-SOURCE-PIPELINE"))
    assert len(calls) == 2
    assert id(snapshot) in runtime._issued_snapshots
    document = json.loads(snapshot.stored_path.read_bytes())
    manifest = document["source_evidence"]
    assert manifest["rights_status"] == "RIGHTS_UNKNOWN"
    assert manifest["source_authenticity"] == "UNVERIFIED"
    assert set(manifest["bodies"]) == {hashlib.sha256(body).hexdigest()
                                      for body in [*bodies, financial_body.body]}
    assert {row["verification_status"] for row in manifest["rows"]} == {"RAW_RESPONSE_RENORMALIZED"}
    assert "CONTROLLED-SECRET-NEVER-ARCHIVE" not in snapshot.stored_path.read_text("utf-8")
    cold = SnapshotStore(tmp_path / "imports", profile_lease=lease).load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=AT,
    )
    assert cold.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert cold.source_evidence_json == snapshot.source_evidence_json
    assert cold.financials[0].fields == snapshot.financials[0].fields

    # Archived raw evidence does not grant either model-input use.
    registry = SnapshotModelInputRegistry(snapshot_store=store, profile_lease=lease)
    resources = object.__new__(PaperRuntimeResources)
    resources.snapshot_store, resources.snapshot_model_input_registry = store, registry
    app = object.__new__(PaperApplication)
    app._runtime, app._profile_lease, app._runtime_qualification_resources = runtime, lease, resources
    app._spec = SimpleNamespace(account_id="CONTROLLED", account_configuration_digest="c" * 64)
    app._account_configuration_digest, app._closed, app._closing = "c" * 64, False, False
    resolution = registry.resolve(application=app, snapshot_id=snapshot.snapshot_id,
        content_hash=snapshot.content_hash, knowledge_cutoff=AT,
        selections=(SnapshotModelInputSelection("CN.SH.600519", "MARKET", ("close",)),
                    SnapshotModelInputSelection("CN.SH.600519", "FINANCIAL", ("net_profit",))))
    assert resolution.status == "NOT_READY" and resolution.capability is None
    assert all(row["records"] == [] for row in resolution.as_dict()["fields"])


def test_each_security_keeps_its_own_wire_response_and_fallback_identity(tmp_path, monkeypatch, isolated_profile_lease_factory):
    provider, calls, bodies = _provider(monkeypatch)
    symbols = ("600519.SH", "000001.SZ")
    raw = provider.fetch_daily(symbols, begin="2026-10-23", end="2026-10-23")
    adjusted = provider.fetch_daily(symbols, begin="2026-10-23", end="2026-10-23", adjusted=True)
    assert len(calls) == 4
    for quote in (*raw, *adjusted):
        assert json.loads(quote.source_response.body)["data"]["code"] == quote.symbol
    # A mixed collection must retain the actual fallback, never relabel it as
    # the configured top-level efinance primary or fabricate an HTTP response.
    fallback = dict(provider_id="CONTROLLED_FALLBACK", provider_contract_id="controlled-sdk-v1",
                    upstream="CONTROLLED_SDK", source_response=None)
    raw = (raw[0], replace(raw[1], **fallback))
    adjusted = (adjusted[0], replace(adjusted[1], **fallback, adjustment="SDK_QFQ"))
    document = provider.snapshot_document(raw, adjusted, snapshot_id="mixed", revision_id="mixed-r1",
                                          snapshot_at=AT, observed_at=AT)
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    saved = store.import_json(document, knowledge_cutoff=AT)
    cold = store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=AT)
    evidence = json.loads(cold.source_evidence_json)
    secondary = [row for row in evidence["rows"] if row["instrument_id"] == "CN.SZ.000001"]
    assert len(secondary) == 2
    assert {row["provider_id"] for row in secondary} == {"CONTROLLED_FALLBACK"}
    assert all(row["capture_status"] == "ROW_ONLY" and row["missing_reason"] == "RAW_RESPONSE_UNAVAILABLE"
               and row["verification_status"] == "NORMALIZER_UNAVAILABLE" for row in secondary)
    assert cold.research_prices[1].adjustment_version == "SDK_QFQ@controlled-sdk-v1"
