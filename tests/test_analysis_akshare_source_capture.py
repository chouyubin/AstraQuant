"""Controlled spawned pinned SDK -> original producer/runtime -> cold Store.

Only child HTTP and, for the partial-frame cases, the local IPC transport are
controlled. No source request, profile credential or model call leaves the test.
"""
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from functools import partial
import base64
import hashlib
import json
import multiprocessing
from multiprocessing.connection import Connection
from pathlib import Path
import pickle
import re
import socket
import struct
from threading import enumerate as enumerate_threads
import time
from types import SimpleNamespace

import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.analysis_akshare_worker import fetch_akshare_daily_guarded
from aq_next.data.analysis_snapshot_acquisition import (
    AnalysisSnapshotAcquisitionError, AnalysisSnapshotAttemptGuard,
)
from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SnapshotImportError, SnapshotStore, SourceOrigin
from aq_next.persistence.ledger import ClockReading
from aq_next.runtime import _ResearchRuntime
from test_analysis_snapshot_refresh import refresh_case  # noqa: F401
from test_configured_daily_paper import protected_settings, _build  # noqa: F401
from aq_next.data.personal_research_policy import (
    PERSONAL_TENCENT_DAILY, PersonalResearchPolicyError, research_policy_metadata,
    validate_personal_research_attempt,
)


AT = datetime.fromisoformat("2026-10-24T18:00:00+08:00")
DAYS = ("2026-10-22", "2026-10-23")
SECRET = "CONTROLLED_AK_RESPONSE_SECRET_7e91"


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


def _hash(value):
    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


def _prices(adjusted, index):
    if adjusted:
        return (("8.13", "9.23", "10.33", "7.03"),
                ("8.23", "9.33", "10.43", "7.13"))[index]
    return (("10.13", "11.23", "12.33", "9.03"),
            ("10.23", "11.33", "12.43", "9.13"))[index]


def _wire_body(url, params, *, fallback_day=False, sensitive=False):
    if "weekTrends" in url:
        return b'trend_qfq={"data":[["2026-01-01",1]]}'
    if "push2his.eastmoney.com" in url:
        market, code = params["secid"].split(".")
        adjusted = str(params["fqt"]) == "1"
        klines = []
        for index, day in enumerate(DAYS):
            op, close, high, low = _prices(adjusted, index)
            klines.append(",".join((day, op, close, high, low,
                                    ("23", "29")[index], ("25300.29", "34100.37")[index],
                                    "1", "1", "1", ("0.29", "0.37")[index])))
        body = {"rc": 0, "data": {"code": code, "market": int(market),
                                    "name": "CONTROLLED " + code, "klines": klines}}
        if sensitive:
            body["access_token"] = SECRET
        return (" \n" + _json(body) + "\n").encode("utf-8")
    ticker, _period, _begin, _end, _limit, adjust = params["param"].split(",")
    actual_adjusted = adjust == "qfq" and not fallback_day
    rows = []
    for index, day in enumerate(DAYS):
        op, close, high, low = _prices(actual_adjusted, index)
        rows.append([day, op, close, high, low, ("23", "29")[index], "unused",
                     ("0.29", "0.37")[index], ("2.53", "3.41")[index]])
    body = {"data": {ticker: {"qfqday" if actual_adjusted else "day": rows}}}
    if sensitive:
        body["access_token"] = SECRET
    # Preserve the actual SDK assignment wrapper and trailing newline bytes.
    return (params["_var"] + "=" + _json(body) + "\n").encode("utf-8")


def _controlled_capture_worker(connection, request, *, marker, fallback_day=False,
                               sensitive=False, partial_result=False):
    """Inject only this child's private HTTP session; run the original SDK."""
    import requests
    import aq_next.data.analysis_akshare_worker as worker

    original_proxy, original_send = worker._AttemptRequests, worker._send

    class Session:
        def __enter__(self): return self
        def __exit__(self, *_args): return False

        def request(self, method, url, **kwargs):
            assert method == "GET" and kwargs["allow_redirects"] is False
            assert kwargs["verify"] is True and kwargs["stream"] is True
            assert 0 < kwargs["timeout"] <= 5
            body = _wire_body(url, kwargs["params"], fallback_day=fallback_day,
                              sensitive=sensitive)
            role = ("TENCENT_START_DATE" if "weekTrends" in url else
                    "EASTMONEY_DAILY" if "push2his.eastmoney.com" in url else "TENCENT_DAILY")
            with Path(marker).open("a", encoding="utf-8") as stream:
                stream.write(_json({"role": role, "body": base64.b64encode(body).decode()}) + "\n")
            response = requests.Response()
            response.status_code = 200
            response._content = body
            response._content_consumed = True
            response.encoding = "utf-8"
            return response

    worker._AttemptRequests = lambda pipe, scope: original_proxy(pipe, scope, session_factory=Session)
    if partial_result:
        def send(pipe, value):
            if type(value) is tuple and value[0] == "RESULT":
                encoded = pickle.dumps(value, protocol=4)
                assert len(encoded) > 16 and hasattr(pipe, "_send")
                # Real stream frame: advertised length exceeds delivered bytes.
                pipe._send(struct.pack("!i", len(encoded)) + encoded[:16])
                Path(marker + ".partial").write_text("RESULT", encoding="ascii")
                time.sleep(30)
            else:
                original_send(pipe, value)
        worker._send = send
    worker._worker_entry(connection, request)


def _saved_bj_body():
    evidence = Path(__file__).resolve().parents[1] / "work/dev-integration-20261115/tencent-bj-daily-public-20261116.json"
    return json.loads(evidence.read_text(encoding="utf-8-sig"))["raw_text"]


def _controlled_saved_window_worker(connection, request, *, raw_text, marker):
    global _wire_body
    def only_window(url, params, **_):
        assert url == "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
        parts = params["param"].split(",")
        assert parts == ["bj920000", "day", request["begin"], request["end"], "640", ""]
        return raw_text.encode("utf-8")
    _wire_body = only_window
    _controlled_capture_worker(connection, request, marker=marker)


def test_d041_current_window_discovery_empty_list_counterexample_uses_saved_shape(monkeypatch):
    import akshare.index.index_stock_zh as discovery
    import akshare.stock_feature.stock_hist_tx as sdk
    body = json.loads(_saved_bj_body().split("=", 1)[1])
    # Derived counterexample, NOT the unretained failing live response.
    body["data"]["bj920000"]["day"] = []
    calls = []
    def get(url, **kwargs):
        calls.append((url, kwargs["params"]))
        text = 'trend_qfq={"data":[]}' if "weekTrends" in url else "kline_dayqfq=" + json.dumps(body)
        return SimpleNamespace(text=text)
    monkeypatch.setattr(discovery, "requests", SimpleNamespace(get=get))
    monkeypatch.setattr(sdk, "requests", SimpleNamespace(get=get))
    with pytest.raises(IndexError, match="list index out of range"):
        sdk.stock_zh_a_hist_tx("bj920000", start_date="20261113", end_date="20261113")
    assert len(calls) == 2
    assert calls[-1][1]["param"] == "bj920000,day,,,320,qfq"


def test_d041_current_window_original_factory_uses_saved_bj_without_discovery(
    protected_settings, monkeypatch, tmp_path,
):
    import aq_next.data.analysis_akshare_worker as worker
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    factory = _build(settings, lease, "AKSHARE")
    original_fetch = worker.fetch_akshare_daily_guarded
    marker = tmp_path / "bounded-bj-window.jsonl"
    raw_text = _saved_bj_body()
    def fetch(symbols, **kwargs):
        return original_fetch(symbols, **kwargs, timeout_seconds=20,
            _worker_target=partial(_controlled_saved_window_worker, raw_text=raw_text, marker=str(marker)))
    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", fetch)
    attempts = []
    @contextmanager
    def owner(identity):
        attempts.append(identity)
        yield factory.assert_current
    rows = factory(attempt_guard=owner).fetch_daily(("920000.BJ",), begin="2026-11-13", end="2026-11-13")
    assert len(rows) == 1
    assert rows[0].trade_date.isoformat() == "2026-11-13"
    assert rows[0].close == Decimal("10.90")
    assert rows[0].volume == 266200 and rows[0].amount_cny == Decimal("2927500")
    assert rows[0].source_available_at is None
    assert rows[0].source_response.body == raw_text.encode("utf-8")
    assert len(attempts) == 1 and attempts[0]["endpoint_role"] == "TENCENT_DAILY"
    assert attempts[0]["wire_begin"] == attempts[0]["wire_end"] == "2026-11-13"


class _Guard:
    def __init__(self, *, revoke_marker=None):
        self.attempts, self.closed = [], []
        self.revoke_marker = revoke_marker

    def check_wait_current(self):
        if self.revoke_marker is not None and self.revoke_marker.exists():
            raise FreeMarketDataError("CONTROLLED_SOURCE_REVOKED", "controlled cancellation")

    @contextmanager
    def __call__(self, identity):
        self.attempts.append(identity)
        def before_wire():
            self.check_wait_current()
        before_wire.check_current = self.check_wait_current
        before_wire.validate_result = self.check_wait_current
        try:
            yield before_wire
        finally:
            self.closed.append(identity["attempt"])


@pytest.mark.parametrize("adjusted", [False, True])
def test_d041_personal_original_spawned_sdk_uses_explicit_sh_sz_bj_tencent_only(tmp_path, adjusted):
    marker = tmp_path / "d041-child-http.jsonl"
    events = []
    @contextmanager
    def guard(identity):
        validate_personal_research_attempt(identity)
        events.append(identity)
        yield lambda: None
    rows = fetch_akshare_daily_guarded(
        ("600519.SH", "000001.SZ", "920000.BJ"), begin=DAYS[0], end=DAYS[-1], adjusted=adjusted,
        attempt_guard=guard, upstream_policy=PERSONAL_TENCENT_DAILY, timeout_seconds=20,
        _worker_target=partial(_controlled_capture_worker, marker=str(marker)),
    )
    assert len(rows) == 6
    assert {row.instrument_id for row in rows} == {"CN.SH.600519", "CN.SZ.000001", "CN.BJ.920000"}
    assert all(row.upstream == "TENCENT" and row.source_response is not None for row in rows)
    bj = [row for row in rows if row.instrument_id == "CN.BJ.920000"]
    assert [row.volume for row in bj] == [2300, 2900]  # SDK already converts raw hands to shares.
    # Keep the original SDK float-derived value; compare its yuan unit at cent
    # precision without changing the provider's data or its retained body.
    assert [row.amount_cny.quantize(Decimal("0.01")) for row in bj] == [Decimal("25300.00"), Decimal("34100.00")]
    assert all(row.adjustment == ("AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX") for row in rows)
    assert "BJ" in research_policy_metadata("PERSONAL_LOCAL_RESEARCH")["supported_exchanges"]
    assert events and all(row["endpoint_role"].startswith("TENCENT_") for row in events)
    recorded = [json.loads(line) for line in marker.read_text(encoding="utf-8").splitlines()]
    assert len(recorded) == len(events)
    assert all(row["role"].startswith("TENCENT_") for row in recorded)


@pytest.mark.parametrize("endpoint", [
    "https://proxy.finance.qq.com:8443/ifzqgtimg/appstock/app/newfqkline/get",
    "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get?redirect=1",
    "https://push2his.eastmoney.com/api/qt/stock/kline/get",
    "https://quotes.sina.cn/cn/api/jsonp.php",
])
def test_d041_exact_endpoint_rejection_precedes_begin_and_http(endpoint):
    from aq_next.data.analysis_akshare_worker import _AttemptRequests
    class Pipe:
        def send_bytes(self, _body):
            pytest.fail("excluded URL reached BEGIN")
    def session():
        pytest.fail("excluded URL reached HTTP")
    request = {"symbols": ("920000.BJ",), "begin": DAYS[0], "end": DAYS[-1],
               "timeout_seconds": 5, "upstream_policy": PERSONAL_TENCENT_DAILY}
    proxy = _AttemptRequests(Pipe(), request, session_factory=session)
    with pytest.raises(PersonalResearchPolicyError, match="PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED"):
        proxy.get(endpoint, params={"param": f"bj920000,day,{DAYS[0]},{DAYS[-1]},640,"})


def test_d041_parent_rejects_tampered_worker_endpoint_before_owner_admission(tmp_path):
    from aq_next.data.analysis_akshare_worker import _AttemptRequests
    request = {"symbols": ("920000.BJ",), "begin": DAYS[0], "end": DAYS[-1],
               "timeout_seconds": 5, "upstream_policy": PERSONAL_TENCENT_DAILY}
    proxy = _AttemptRequests(None, request)
    identity = proxy._identity("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
        {"param": f"bj920000,day,{DAYS[0]},{DAYS[-1]},640,"})
    validate_personal_research_attempt(identity)
    identity["endpoint_url"] = "https://proxy.finance.qq.com:8443/ifzqgtimg/appstock/app/newfqkline/get"
    with pytest.raises(PersonalResearchPolicyError, match="PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED"):
        validate_personal_research_attempt(identity)


@pytest.fixture
def capture_case(tmp_path, monkeypatch, isolated_profile_lease_factory):
    import aq_next.data.analysis_akshare_worker as worker
    original_fetch = worker.fetch_akshare_daily_guarded
    lease = isolated_profile_lease_factory(tmp_path)
    cases = []

    def acquire(symbols=("600519.SH",), *, fallback_day=False, sensitive=False):
        root = tmp_path / str(len(cases))
        root.mkdir()
        store = SnapshotStore(root / "imports", profile_lease=lease)
        runtime = object.__new__(_ResearchRuntime)
        runtime._snapshot_store, runtime._snapshot_store_path = store, store.import_dir.resolve()
        runtime._profile_dir, runtime.profile_lease = lease.profile_root, lease
        runtime._issued_snapshots = {}
        guard = _Guard()
        case = SimpleNamespace(root=root, store=store, lease=lease, runtime=runtime,
                               guard=guard, quotes={}, markers=[])
        cases.append(case)

        def controlled_fetch(scope, *, begin, end, adjusted, attempt_guard):
            marker = root / ("adjusted.jsonl" if adjusted else "raw.jsonl")
            case.markers.append(marker)
            result = original_fetch(
                scope, begin=begin, end=end, adjusted=adjusted,
                attempt_guard=attempt_guard, timeout_seconds=20,
                _worker_target=partial(_controlled_capture_worker, marker=str(marker),
                                       fallback_day=fallback_day, sensitive=sensitive),
            )
            case.quotes[adjusted] = result
            return result

        monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", controlled_fetch)
        provider = AkshareAshareProvider(attempt_guard=guard)
        market = ObservedPaperMarketData(tuple(symbols), lambda: ClockReading(AT, AT, "CONTROLLED"))
        market.bind_runtime(runtime)
        saved = market._snapshot_from_providers(
            SimpleNamespace(task_key="CONTROLLED_AK_CAPTURE_" + str(len(cases))),
            symbols=tuple(symbols), provider=provider, financials_provider=None,
        )
        runtime._verify_issued_snapshot(saved)
        case.saved = saved
        case.document = json.loads(saved.stored_path.read_bytes())
        case.cold = SnapshotStore(store.import_dir, profile_lease=lease).load_imported_snapshot(
            saved.content_hash, knowledge_cutoff=AT,
        )
        case.evidence = json.loads(case.cold.source_evidence_json)
        case.wires = [json.loads(line) for marker in case.markers
                      for line in marker.read_text(encoding="utf-8").splitlines()]
        return case

    return acquire


def _assert_reaped():
    assert not [child for child in multiprocessing.active_children() if child.name == "aq-analysis-akshare"]
    assert not [thread for thread in enumerate_threads() if thread.name == "aq-analysis-akshare-ipc"]


@pytest.mark.parametrize("symbols,upstream", [
    (("600519.SH", "688001.SH"), "TENCENT"),
    (("920001.BJ", "600519.SH"), "EASTMONEY"),
])
def test_spawned_sdk_raw_and_qfq_bodies_survive_original_producer_and_cold_store(capture_case, symbols, upstream):
    case = capture_case(symbols)
    evidence = case.evidence
    assert case.cold.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert evidence["rights_status"] == "RIGHTS_UNKNOWN" and evidence["source_authenticity"] == "UNVERIFIED"
    assert len(case.cold.raw_prices) == len(case.cold.research_prices) == 4
    assert len(evidence["rows"]) == 8
    assert {row["verification_status"] for row in evidence["rows"]} == {"RAW_RESPONSE_RENORMALIZED"}
    assert {row["capture_status"] for row in evidence["rows"]} == {"RAW_RESPONSE_AVAILABLE"}
    assert {row["upstream"] for row in evidence["rows"]} == {upstream}
    assert len(evidence["bodies"]) == len(evidence["captures"]) == 4
    archived = {base64.b64decode(value, validate=True) for value in evidence["bodies"].values()}
    assert archived == {base64.b64decode(item["body"]) for item in case.wires if item["role"].endswith("DAILY")}
    assert len(case.guard.attempts) == len(case.guard.closed) == len(case.wires)
    assert {item["endpoint_role"] for item in case.guard.attempts} == (
        {"TENCENT_START_DATE", "TENCENT_DAILY"} if upstream == "TENCENT" else {"EASTMONEY_DAILY"})
    for adjusted, quotes in case.quotes.items():
        basis = "RESEARCH_ADJUSTED" if adjusted else "RAW"
        for symbol in symbols:
            code = symbol[:6]
            pair = [quote for quote in quotes if quote.symbol == code]
            assert len(pair) == 2 and pair[0].source_response is pair[1].source_response
            capture = pair[0].source_response
            assert capture.instrument_id == pair[0].instrument_id and capture.price_basis == basis
            assert capture.upstream == upstream and capture.body in archived
            assert capture.clock_basis == "LOCAL_SYSTEM_CLOCK"
            assert datetime.fromisoformat(capture.acquired_at_start) <= datetime.fromisoformat(capture.acquired_at_end)
            first = pair[0]
            assert first.trade_date.isoformat() == DAYS[0]
            assert first.close == Decimal("9.23" if adjusted else "11.23")
            expected_volume = 23 if upstream == "TENCENT" and code == "688001" else 2300
            assert first.volume == expected_volume
            source_row = json.loads(first.source_row_json)
            if upstream == "TENCENT":
                # Deliberately preserve the pinned SDK's binary float results.
                assert first.amount_cny == Decimal(str(float("2.53") * 10000))
                assert first.turnover_rate_pct == Decimal(str(float("0.29") / 100)) * 100
                assert source_row["volume"] == expected_volume
            else:
                assert source_row["股票代码"] == code and source_row["成交量"] == 23
                assert first.amount_cny == Decimal("25300.29") and first.turnover_rate_pct == Decimal("0.29")
            entry = next(row for row in evidence["rows"] if row["instrument_id"] == first.instrument_id
                         and row["record_date"] == DAYS[0] and row["price_basis"] == basis)
            assert entry["field_sources"]["volume"]["conversion"] == ("IDENTITY" if upstream == "TENCENT" else "LOT_100_TO_SHARE")
            assert entry["availability"]["source_available_at"] is None
            assert "SOURCE_PUBLICATION_UNVERIFIED" in entry["limitations"]
    _assert_reaped()


def _cold_reject(case, document, *, code):
    # Rewrite all outer bytes/hash, so a content-address mismatch cannot be the
    # cause of rejection. A fresh original Store still has to re-normalize.
    raw = _json(document).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    directory = case.root / "tampered"
    directory.mkdir()
    # Initialize the copy through the original writer so this exercises cold
    # evidence validation rather than the legacy-store migration guard.
    baseline = SnapshotStore(directory, profile_lease=case.lease).import_json(
        case.saved.stored_path.read_bytes(), knowledge_cutoff=AT,
    )
    baseline.stored_path.write_bytes(raw)
    baseline.stored_path.rename(directory / (digest + ".json"))
    with pytest.raises(SnapshotImportError, match="IMMUTABLE_STORE_INVALID") as rejected:
        SnapshotStore(directory, profile_lease=case.lease).load_imported_snapshot(digest, knowledge_cutoff=AT)
    # The original revision scanner wraps the exact parser rejection. Verify
    # its cause so unrelated Store failures cannot satisfy this assertion.
    cause = rejected.value.__cause__
    assert isinstance(cause, SnapshotImportError)
    assert re.fullmatch(code, cause.code), cause.code


@pytest.mark.parametrize("tamper", ["body", "correlated-row"])
def test_cold_original_store_rejects_body_row_disagreement_after_rehash(capture_case, tamper):
    case = capture_case()
    document = case.document
    evidence = document["source_evidence"]
    entry = next(row for row in evidence["rows"] if row["price_basis"] == "RAW" and row["record_date"] == DAYS[0])
    if tamper == "body":
        old_id = entry["response_id"]
        meta = evidence["captures"].pop(old_id)
        old_body_hash = meta["body_sha256"]
        original = base64.b64decode(evidence["bodies"].pop(old_body_hash))
        changed = original.replace(b'"11.23"', b'"11.24"')
        assert changed != original
        meta["body_sha256"] = hashlib.sha256(changed).hexdigest()
        evidence["bodies"][meta["body_sha256"]] = base64.b64encode(changed).decode()
        new_id = _hash(meta)
        evidence["captures"][new_id] = meta
        for row in evidence["rows"]:
            if row["response_id"] == old_id:
                row["response_id"] = new_id
    else:
        source_row = json.loads(entry["source_row_json"])
        source_row["close"] = 11.24
        entry["source_row_json"] = _json(source_row)
        entry["source_row_sha256"] = entry["declared_source_row_sha256"] = _hash(source_row)
        saved = next(row for row in document["prices"]["raw"] if row["trade_date"] == DAYS[0])
        saved["close"] = "11.24"
        entry["normalized_row_sha256"] = _hash(saved)
    _cold_reject(case, document, code="SOURCE_EVIDENCE_.*(?:MISMATCH|RENORMALIZATION)")


def test_cold_original_store_rejects_capture_from_other_actual_upstream(capture_case):
    tx, em = capture_case(), capture_case(("920001.BJ",))
    document = tx.document
    foreign_id, foreign_meta = next(iter(em.evidence["captures"].items()))
    document["source_evidence"]["captures"][foreign_id] = foreign_meta
    body_hash = foreign_meta["body_sha256"]
    document["source_evidence"]["bodies"][body_hash] = em.evidence["bodies"][body_hash]
    target = next(row for row in document["source_evidence"]["rows"] if row["price_basis"] == foreign_meta["price_basis"])
    target["response_id"] = foreign_id
    _cold_reject(tx, document, code="SOURCE_EVIDENCE_CAPTURE_BINDING_MISMATCH")


def test_cold_original_store_rejects_conflicting_same_day_body_rows(capture_case):
    case = capture_case()
    document = case.document
    evidence = document["source_evidence"]
    entry = next(row for row in evidence["rows"] if row["price_basis"] == "RAW")
    old_id = entry["response_id"]
    meta = evidence["captures"].pop(old_id)
    original = base64.b64decode(evidence["bodies"].pop(meta["body_sha256"]))
    wrapper, encoded = original.split(b"=", 1)
    body = json.loads(encoded)
    rows = body["data"]["sh600519"]["day"]
    conflict = list(rows[0])
    conflict[2] = "11.24"
    rows.append(conflict)
    changed = wrapper + b"=" + _json(body).encode("utf-8")
    meta["body_sha256"] = hashlib.sha256(changed).hexdigest()
    evidence["bodies"][meta["body_sha256"]] = base64.b64encode(changed).decode()
    new_id = _hash(meta)
    evidence["captures"][new_id] = meta
    for row in evidence["rows"]:
        if row["response_id"] == old_id:
            row["response_id"] = new_id
    # The original SDK provider rejects conflicting dates even if one row
    # agrees exactly with the saved row. Cold validation must do the same.
    _cold_reject(case, document, code="SOURCE_EVIDENCE_RESPONSE_DUPLICATE_ROW")


def test_qfq_request_with_actual_day_branch_keeps_explicit_adjustment_gap(capture_case):
    case = capture_case(fallback_day=True)
    raw = [row for row in case.evidence["rows"] if row["price_basis"] == "RAW"]
    adjusted = [row for row in case.evidence["rows"] if row["price_basis"] == "RESEARCH_ADJUSTED"]
    assert {row["verification_status"] for row in raw} == {"RAW_RESPONSE_RENORMALIZED"}
    assert {row["verification_status"] for row in adjusted} == {"SOURCE_ADJUSTMENT_UNVERIFIED"}
    assert all(row["missing_reason"] == "SOURCE_ADJUSTMENT_UNVERIFIED" for row in adjusted)
    assert all("SOURCE_ADJUSTMENT_UNVERIFIED" in row["limitations"] for row in adjusted)
    assert all(row["capture_status"] == "RAW_RESPONSE_AVAILABLE" for row in adjusted)
    assert case.cold.research_prices[0].close == case.cold.raw_prices[0].close
    assert any(base64.b64decode(item["body"]).startswith(b"kline_dayqfq") for item in case.wires)
    assert case.evidence["rights_status"] == "RIGHTS_UNKNOWN"


def test_sensitive_daily_body_is_never_archived_or_promoted_by_real_consumer(capture_case):
    case = capture_case(sensitive=True)
    assert any(SECRET.encode() in base64.b64decode(item["body"]) for item in case.wires)
    assert all(quote.source_response is None for quotes in case.quotes.values() for quote in quotes)
    assert case.evidence["bodies"] == case.evidence["captures"] == {}
    assert {row["verification_status"] for row in case.evidence["rows"]} == {"ROW_RENORMALIZED"}
    assert all(row["missing_reason"] == "RAW_RESPONSE_UNAVAILABLE" for row in case.evidence["rows"])
    assert SECRET not in case.saved.stored_path.read_text(encoding="utf-8")
    assert SECRET not in case.cold.source_evidence_json
    assert case.evidence["rights_status"] == "RIGHTS_UNKNOWN" and case.evidence["source_authenticity"] == "UNVERIFIED"


def _stream_pipe(*, duplex):
    assert duplex is True
    left, right = socket.socketpair()
    # Windows' default Pipe uses message framing. Connection's real socket
    # framing makes an incomplete RESULT reproducible on Windows and POSIX.
    return Connection(left.detach()), Connection(right.detach())


@pytest.mark.parametrize("cancel", ["deadline", "host"])
def test_partial_result_frame_cannot_block_cancellation_or_leave_worker_receiver(monkeypatch, tmp_path, cancel):
    import aq_next.data.analysis_akshare_worker as worker
    context = multiprocessing.get_context("spawn")
    monkeypatch.setattr(worker, "multiprocessing", SimpleNamespace(
        get_context=lambda method: SimpleNamespace(Process=context.Process, Pipe=_stream_pipe),
    ))
    marker = tmp_path / "partial-wire.jsonl"
    partial_marker = Path(str(marker) + ".partial")
    guard = _Guard(revoke_marker=partial_marker if cancel == "host" else None)
    expected = "CONTROLLED_SOURCE_REVOKED" if cancel == "host" else "FREE_DATA_OPERATION_TIMEOUT"
    started = time.monotonic()
    with pytest.raises(FreeMarketDataError, match=expected):
        fetch_akshare_daily_guarded(
            ("600519.SH",), begin=DAYS[0], end=DAYS[1], adjusted=False,
            attempt_guard=guard, timeout_seconds=6 if cancel == "deadline" else 20,
            _worker_target=partial(_controlled_capture_worker, marker=str(marker), partial_result=True),
        )
    assert partial_marker.read_text(encoding="ascii") == "RESULT"
    assert len(guard.attempts) == len(guard.closed) == 2
    assert time.monotonic() - started < 9
    _assert_reaped()


def test_original_analysis_guard_idle_poll_uses_only_light_current_and_latches_stop(refresh_case, monkeypatch):
    case = refresh_case
    counters = {"wait": 0, "sample": 0}
    stopped = False

    def forbidden(*_args, **_kwargs):
        raise AssertionError("idle polling must not invoke full owner/rights/budget/clock I/O")

    class SampleOnlyClock:
        __call__ = forbidden

        def commit_reading(self):
            counters["sample"] += 1
            return ClockReading(AT, AT, "CONTROLLED_SAMPLE_ONLY")

    def light_current():
        counters["wait"] += 1
        if stopped:
            raise AnalysisSnapshotAcquisitionError("CONTROLLED_HOST_STOPPED")

    case.market._clock = SampleOnlyClock()
    guard = AnalysisSnapshotAttemptGuard(
        owner=case.market, instrument_ids=("CN.SH.600519",), request_id="CONTROLLED_IDLE_WAIT",
        assert_current=forbidden, preflight_data_usage=forbidden,
        data_usage_capability_factory=forbidden, verify_source_clock=forbidden,
        assert_wait_current=light_current,
    )
    # Scope the patch to polling so the fixture's original Lease teardown runs.
    with monkeypatch.context() as patch:
        patch.setattr(type(case.lease), "assert_owner", forbidden)
        for _ in range(100):
            guard.check_wait_current()
        assert counters == {"wait": 100, "sample": 100}
        stopped = True
        with pytest.raises(AnalysisSnapshotAcquisitionError, match="CONTROLLED_HOST_STOPPED"):
            guard.check_wait_current()
        stopped = False
        with pytest.raises(AnalysisSnapshotAcquisitionError, match="CONTROLLED_HOST_STOPPED"):
            guard.check_wait_current()
        assert counters == {"wait": 101, "sample": 100}
    assert guard.cancelled_code == "CONTROLLED_HOST_STOPPED"
    assert guard.attempts == 0 and guard.pending == [] and case.budget is None
