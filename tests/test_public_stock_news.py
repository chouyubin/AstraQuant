"""The stock search action uses the loopback product route and public inputs only."""
from datetime import datetime, timezone
from json import dumps, loads
from urllib.parse import parse_qs, urlsplit

import pytest

from aq_next.data import public_stock_news
from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicNoticeService
from aq_next.data.eastmoney_content_observation import PublicContentObservationAcquirer
from aq_next.desktop import start_backend
from aq_next.web import handler_for_bootstrap

from test_bootstrap_readonly_archive_routes import _bootstrap, _csrf_token, _post
from test_eastmoney_content_observation import _Response


def test_stock_news_http_searches_through_second_batch_and_reports_partial(tmp_path, monkeypatch):
    now = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    app, lease = _bootstrap(tmp_path / "stock-news")
    backend = start_backend(handler=handler_for_bootstrap(app))
    outbound = []

    def media_init(self, archive):
        original_init(self, archive, _opener=media_wire, _clock=lambda: now)

    def media_wire(request, *, timeout):
        assert request.get_header("Authorization") is request.get_header("Cookie") is None
        query = loads(parse_qs(urlsplit(request.full_url).query)["param"][0])
        code = query["keyword"]
        assert query["uid"] == "" and code in {"002023", "600519", "300750", "000001", "920001"}
        outbound.append(("media", code))
        title = f"<em>{code}</em>发行人运营业务进展相关报道"
        rows = [{
            "code": code + str(index), "date": "2026-11-29", "title": title,
            "content": "UPSTREAM_EXCERPT_MUST_NOT_LEAVE_TRANSPORT",
            "mediaName": "受控媒体", "image": "",
            "url": f"https://media{index}.example/{code}?utm_source=test",
        } for index in (1, 2)]
        payload = {"code": 0, "bizCode": "", "hitsTotal": 2, "result": {"cmsArticleWebOld": rows}}
        return _Response(dumps(payload, ensure_ascii=False).encode(), request.full_url)

    def notices(_self, request, *, deadline_monotonic, assert_current, assert_wait_current):
        assert_current()
        assert_wait_current()
        code = request["instrument_id"][-6:]
        outbound.append(("official", code))
        return {
            "observed_at": now.isoformat(), "receipt_ref": "controlled-notice:" + code,
            "data_status": "OBSERVED", "attempt_status": "RESPONSE_RECEIVED", "anomalies": [],
            "records": [{
                "source_security_code": code, "source_security_name": "受控发行人", "issues": [],
                "title": "文件标题", "document_url": f"https://static.cninfo.com.cn/finalpage/{code}.PDF",
                "published_date": None, "observed_at": now.isoformat(),
            }],
        }

    original_init = PublicContentObservationAcquirer.__init__
    monkeypatch.setattr(PublicContentObservationAcquirer, "__init__", media_init)
    monkeypatch.setattr(CNInfoPublicNoticeService, "query_notices", notices)
    monkeypatch.setattr(public_stock_news, "_now", lambda: now)
    monkeypatch.delenv("AQ_NEXT_SEARXNG_URL", raising=False)
    try:
        token = _csrf_token(backend.url)
        symbols = ["002023.SZ", "600519.SH", "300750.SZ", "000001.SZ"]
        for invalid in (
            {"symbols": symbols, "account_id": "private"},
            {"symbols": ["600519.SZ"]},
            {"symbols": ["300750.SZ", "300750.SZ"]},
            {"symbols": ["510300.SH"]},
            {"symbols": [f"600{number:03}.SH" for number in range(17)]},
        ):
            status, rejected = _post(backend.url, token, "public_stock_news", invalid)
            assert status == 422 and "STOCK_NEWS_QUERY_INVALID" in rejected["error"]
        assert outbound == []
        status, result = _post(backend.url, token, "public_stock_news", {"symbols": symbols})
        assert status == 200 and result["status"] == "PARTIAL"
        assert result["symbols"] == symbols and len(outbound) == 8
        assert len(result["sources"]) == 12 and len(result["items"]) == 8
        assert {row["status"] for row in result["sources"]} == {"OBSERVED", "NOT_CONFIGURED"}
        assert all(row["relevance"] == "TITLE_MATCH" for row in result["items"] if row["kind"] == "MEDIA")
        assert all(row["publication_date_status"] == "UNKNOWN" for row in result["items"]
                   if row["kind"] == "OFFICIAL_ANNOUNCEMENT")
        assert {row["instrument_id"] for row in result["items"]} == {
            "CN.SZ.002023", "CN.SH.600519", "CN.SZ.300750", "CN.SZ.000001",
        }
        assert "UPSTREAM_EXCERPT_MUST_NOT_LEAVE_TRANSPORT" not in dumps(result)
        assert result["rights_status"] == "UNKNOWN"
        assert result["model_input_authorized"] is result["execution_authorized"] is False
        assert app.paper_application is None and not list((lease.profile_root / "imports").rglob("*.json"))

        status, beijing = _post(backend.url, token, "public_stock_news", {"symbols": ["920001.BJ"]})
        assert status == 200 and beijing["status"] == "PARTIAL"
        assert beijing["symbols"] == ["920001.BJ"]
        assert beijing["items"][0]["instrument_id"] == "CN.BJ.920001"
        assert next(row for row in beijing["sources"] if row["search_provider"] == "CNINFO")["reason_code"] == (
            "CNINFO_SCOPE_UNSUPPORTED"
        )
        assert outbound[-1] == ("media", "920001") and len(outbound) == 9
    finally:
        backend.close()
        app.close()
        lease.close()


def test_searxng_requests_only_public_keywords_and_does_not_promote_index_dates(monkeypatch):
    from io import BytesIO
    from types import SimpleNamespace

    monkeypatch.setenv("AQ_NEXT_SEARXNG_URL", "http://127.0.0.1:8080/search")
    response = dumps({"results": [
        {"title": "<em>海特高新</em>发行人运营业务进展", "url": "https://publisher.example/story",
         "publishedDate": "2026-12-01T00:00:00+00:00", "content": "not evidence"},
        {"title": "链接不接受", "url": "javascript:alert(1)"},
    ]}).encode()

    def controlled(request, *, timeout):
        args = parse_qs(urlsplit(request.full_url).query)
        assert set(args) == {"q", "categories", "language", "time_range", "format"}
        assert args["q"] == ["002023"]
        assert args["format"] == ["json"] and args["time_range"] == ["week"]
        assert request.get_header("Authorization") is request.get_header("Cookie") is None
        return BytesIO(response)

    monkeypatch.setattr(public_stock_news, "build_opener", lambda _: SimpleNamespace(open=controlled))
    status, reason, items = public_stock_news._searxng("002023.SZ", 3, public_stock_news.monotonic() + 5)
    assert status == "OBSERVED" and reason is None and len(items) == 1
    assert items[0]["publication_date"] is None and items[0]["publication_date_status"] == "UNKNOWN"
    duplicate = public_stock_news._item(
        "002023.SZ", "EASTMONEY_MEDIA", items[0]["title"],
        "https://publisher.example/story?utm_source=em", items[0]["observed_at"],
    )
    assert len(public_stock_news._deduplicate(items + [duplicate])) == 1
    assert items[0]["found_via"] == ["SEARXNG", "EASTMONEY_MEDIA"]


def test_slow_notice_preserves_completed_items_and_bounds_return(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from time import monotonic

    first_notice, slow_notice, release = Event(), Event(), Event()
    symbols = ["002023.SZ", "600519.SH", "300750.SZ", "000001.SZ"]
    started = {symbol: Event() for symbol in symbols}
    now = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    monkeypatch.setattr(public_stock_news, "_now", lambda: now)
    monkeypatch.setattr(public_stock_news, "_NEWS_TIMEOUT_SECONDS", 0.6, raising=False)
    monkeypatch.delenv("AQ_NEXT_SEARXNG_URL", raising=False)

    def media(instrument, **_kwargs):
        code, exchange = instrument[-6:], instrument.split(".")[1]
        started[f"{code}.{exchange}"].set()
        return {
            "observed_at": now.isoformat(), "failure_code": None, "http_status": 200,
            "records": [{"date": "2026-11-29", "title": f"{code}媒体观察",
                         "mediaName": "受控媒体", "url": f"https://media.example/{code}"}],
        }

    def notices(request, **_kwargs):
        code = request["instrument_id"][-6:]
        if code == "600519":
            slow_notice.set()
            assert release.wait(5)
        elif code == "002023":
            first_notice.set()
        else:
            pytest.fail("expired notice lane sent another request")
        return {
            "observed_at": now.isoformat(), "receipt_ref": "controlled:" + code,
            "data_status": "OBSERVED", "attempt_status": "RESPONSE_RECEIVED", "anomalies": [],
            "records": [{
                "source_security_code": code, "source_security_name": "受控公告", "issues": [],
                "title": f"{code}公告", "document_url": f"https://static.cninfo.com.cn/{code}.PDF",
                "published_date": None, "observed_at": now.isoformat(),
            }],
        }

    with ThreadPoolExecutor(max_workers=1) as caller:
        before = monotonic()
        result = caller.submit(public_stock_news.observe_public_stock_news,
                               {"symbols": symbols}, notice_query=notices, media_query=media,
                               assert_current=lambda: None)
        try:
            assert first_notice.wait(1) and slow_notice.wait(1)
            assert all(event.wait(0.1) for event in started.values())
            report = result.result(timeout=1.5)
            elapsed = monotonic() - before
            print(f"controlled deadline=0.600s response={elapsed:.3f}s status={report['status']}")
            assert 0.5 <= elapsed < 1.5 and not release.is_set()
            assert report["status"] == "PARTIAL"
            assert [item["symbol"] for item in report["items"] if item["kind"] == "MEDIA"] == symbols
            assert [item["symbol"] for item in report["items"] if item["kind"] == "OFFICIAL_ANNOUNCEMENT"] == symbols[:1]
            timed_out = [source["symbol"] for source in report["sources"]
                         if source["reason_code"] == "NEWS_SEARCH_TIME_LIMIT"]
            assert timed_out == symbols[1:]
        finally:
            release.set()


def test_simultaneous_stock_news_requests_keep_notice_receipts_in_each_profile(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import timedelta
    from threading import Barrier
    from urllib.error import URLError

    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from test_cninfo_disclosure_adapter import _notice_query_row
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    source_day = datetime.now(timezone.utc) - timedelta(hours=2)
    headline = _notice_query_row(announcementTime=int(source_day.timestamp() * 1000))
    provider = _FakeCNInfoPublicSource({1: _public_page(1, [headline])})
    concurrent = Barrier(2, timeout=5)
    profiles = [_bootstrap(tmp_path / name) for name in ("first", "second")]
    workbenches = [bootstrap_workbench_for(app) for app, _ in profiles]

    def fake_notices(request, timeout):
        if request.method == "POST":
            # Both workers must have entered their own original host scope.
            concurrent.wait()
            assert all(app._close_admission.snapshot()["active_workbench_scopes"] >= 1 for app, _ in profiles)
        return provider(request, timeout)

    def no_media(*_args, **_kwargs):
        raise URLError("controlled unavailable media")

    original_init = PublicContentObservationAcquirer.__init__

    def media_init(self, archive):
        original_init(self, archive, _opener=no_media)

    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fake_notices))
    monkeypatch.setattr(PublicContentObservationAcquirer, "__init__", media_init)
    monkeypatch.delenv("AQ_NEXT_SEARXNG_URL", raising=False)
    try:
        with ThreadPoolExecutor(max_workers=2) as callers:
            requests = [callers.submit(workbench.execute, "public_stock_news", {"symbols": ["600519.SH"], "days": days})
                        for workbench, days in zip(workbenches, (2, 3))]
            responses = [request.result(timeout=10) for request in requests]
        assert len(provider.requests) == 4  # One landing and one page for each request.
        references = []
        for result in responses:
            assert result["status"] == "PARTIAL"
            assert len(result["items"]) == 1, result["sources"]
            references.append(result["items"][0]["notice_receipt_ref"])
        assert references[0] != references[1]
        for i, workbench in enumerate(workbenches):
            readback = workbench.execute("cninfo_public_read", {"receipt_ref": references[i]})
            assert readback["receipt_ref"] == references[i]
            with pytest.raises(ValueError, match="SOURCE_ATTEMPT_UNAVAILABLE"):
                workbench.execute("cninfo_public_read", {"receipt_ref": references[1 - i]})
    finally:
        for app, lease in profiles:
            app.close()
            lease.close()


def test_stock_news_http_persists_sanitized_source_faults(tmp_path, monkeypatch):
    from datetime import timedelta
    from io import BytesIO
    from types import SimpleNamespace

    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
    from aq_next.data.equity_disclosures import DisclosureCoverageError, SnapshotDisclosureEvidenceArchive
    from aq_next.persistence.profile_lease import ProfileLeaseError
    from test_account_review_http import _post
    from test_cninfo_disclosure_adapter import _notice_query_row
    from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page

    host = tmp_path / "runtime-data"
    host.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(host))
    monkeypatch.setenv("AQ_NEXT_SEARXNG_URL", "http://127.0.0.1:18189/search")
    symbols = ["600519.SH", "002023.SZ", "601899.SH", "603992.SH"]
    fault_symbol = symbols[2]
    private = r"C:\private\account.json https://example.invalid/?token=NEVER_RECORD raw-provider-body"
    received = datetime.now(timezone.utc) - timedelta(hours=2)
    providers = {}
    for symbol in symbols:
        code, exchange = symbol.split(".")
        org = "control-" + code
        row = _notice_query_row(code, secCode=code, orgId=org, announcementTime=int(received.timestamp() * 1000))
        provider = _FakeCNInfoPublicSource({1: _public_page(1, [row])})
        provider.landing = provider.landing.replace(b"600519", code.encode()).replace(
            ("gssh0" + code).encode(), org.encode(),
        ).replace(b'"sse"', b'"' + (b"sse" if exchange == "SH" else b"szse") + b'"')
        providers[code] = provider

    scenario = "timeout"
    committed = []
    write_attempt = SnapshotDisclosureEvidenceArchive.record_unqualified_source_attempt
    original_notices = CNInfoPublicNoticeService.query_notices

    def notice_wire(request, timeout):
        if request.method == "GET":
            code = parse_qs(urlsplit(request.full_url).query)["stockCode"][0]
        else:
            code = parse_qs(request.data.decode())["stock"][0].split(",")[0]
        return providers[code](request, timeout)

    def archive_attempt(archive, request, **kwargs):
        code = request.instrument_id[-6:]
        if code == fault_symbol[:6] and scenario == "archive":
            raise DisclosureCoverageError("SOURCE_ATTEMPT_INVALID", "archive.attempt", private)
        receipt = write_attempt(archive, request, **kwargs)
        committed.append((code, receipt.reference))
        return receipt

    def notices(owner, request, **kwargs):
        if request["instrument_id"].endswith(fault_symbol[:6]) and scenario == "lease":
            raise ProfileLeaseError("PROFILE_LEASE_CLOSE_BUSY", private)
        result = original_notices(owner, request, **kwargs)
        if request["instrument_id"].endswith(fault_symbol[:6]) and scenario == "serialize":
            result["anomalies"] = [object()]
        return result

    def media(_owner, _instrument, *, deadline_monotonic, assert_current):
        assert_current()
        return {"records": [], "failure_code": None, "http_status": 200, "observed_at": received.isoformat()}

    def search(request, **kwargs):
        code = parse_qs(urlsplit(request.full_url).query)["q"][0]
        if code == fault_symbol[:6] and scenario == "timeout":
            raise TimeoutError(private)
        return BytesIO(b'{"results":[]}')

    monkeypatch.setattr(public_stock_news, "build_opener", lambda _: SimpleNamespace(open=search))
    monkeypatch.setattr(PublicContentObservationAcquirer, "observe_news_metadata", media)
    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(notice_wire))
    monkeypatch.setattr(SnapshotDisclosureEvidenceArchive, "record_unqualified_source_attempt", archive_attempt)
    monkeypatch.setattr(CNInfoPublicNoticeService, "query_notices", notices)
    app, lease = _bootstrap(tmp_path / "profile")
    backend = start_backend(handler=handler_for_bootstrap(app))
    expected_events = {}
    try:
        token = _csrf_token(backend.url)
        http, partial = _post(backend.url, token, "public_stock_news", {"symbols": symbols})
        assert http == 200 and partial["status"] == "PARTIAL"
        failed = next(row for row in partial["sources"] if row["search_provider"] == "SEARXNG"
                      and row["symbol"] == fault_symbol)
        assert failed["reason_code"] == "WEB_SEARCH_NETWORK_FAILURE"
        assert {row["symbol"] for row in partial["items"]} == set(symbols)
        assert [code for code, _ in committed] == [symbol[:6] for symbol in symbols]
        expected_events[partial["diagnostic_id"]] = (
            "SOURCE_TRANSPORT", "SEARXNG", "WEB_SEARCH_NETWORK_FAILURE", "TimeoutError", False,
        )

        for scenario, expected in (
            ("archive", (503, "NEWS_SEARCH_ARCHIVE_INTEGRITY_REFUSED", "ARCHIVE_VALIDATION", "DisclosureCoverageError")),
            ("lease", (503, "NEWS_SEARCH_ADMISSION_REFUSED", "ADMISSION", "ProfileLeaseError")),
            ("serialize", (500, "NEWS_SEARCH_SERIALIZATION_FAILED", "SERIALIZE_RESPONSE", "TypeError")),
        ):
            committed.clear()
            status, body = _post(backend.url, token, "public_stock_news", {"symbols": symbols})
            http_status, code, stage, kind = expected
            assert status == http_status
            assert body == {"error": code, "code": code, "diagnostic_id": body["diagnostic_id"]}
            expected_events[body["diagnostic_id"]] = (stage, "CNINFO", code, kind, True)
            count = 3 if scenario == "serialize" else 2
            assert [code for code, _ in committed] == [symbol[:6] for symbol in symbols[:count]]
            for _, ref in committed:
                read_status, read = _post(backend.url, token, "cninfo_public_read", {"receipt_ref": ref})
                assert read_status == 200 and read["receipt_ref"] == ref

        log, = (host / "diagnostics").glob("public-stock-news-*.jsonl")
        raw = log.read_text(encoding="ascii")
        for secret in ("private", "NEVER_RECORD", "example.invalid", "raw-provider-body"):
            assert secret not in raw
        events = {entry["diagnostic_id"]: entry["events"] for entry in map(loads, raw.splitlines())}
        assert set(events) == set(expected_events)
        fields = ("stage", "provider", "code", "exception_type", "fatal")
        for identifier, expected in expected_events.items():
            event, = [row for row in events[identifier] if row["exception_type"] is not None]
            assert tuple(event[key] for key in fields) == expected
            assert event["symbol"] == fault_symbol and 0 < len(event["summary"]) <= 96
        print(f"CONTROLLED 200/PARTIAL, 503 archive, 503 lease, 500 serialization; diagnostics={log}")
    finally:
        backend.close()
        app.close()
        lease.close()


def test_after_close_news_keeps_other_sources_after_one_notice_refusal(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    from aq_next.data.equity_disclosures import DisclosureCoverageError
    from aq_next.paper_resource_close import PaperCloseAdmission
    from aq_next.research.after_close_research import _collect_news

    host = tmp_path / "runtime-data"
    host.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(host))
    monkeypatch.delenv("AQ_NEXT_SEARXNG_URL", raising=False)
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    gate = PaperCloseAdmission()
    stamp = datetime.now(timezone.utc)
    day = stamp.astimezone(public_stock_news._SHANGHAI).date().isoformat()
    symbols = ("600519.SH", "002023.SZ", "601899.SH")
    refused = symbols[1]
    called = []
    observations = []

    def notices(_owner, request, *, deadline_monotonic, assert_current, assert_wait_current):
        assert_current()
        code = request["instrument_id"][-6:]
        called.append(code)
        if code == refused[:6]:
            raise DisclosureCoverageError("SOURCE_ATTEMPT_INVALID", "archive.attempt", "UNCHECKED_PROVIDER_BODY")
        return {
            "observed_at": stamp.isoformat(), "receipt_ref": "controlled:" + code,
            "data_status": "OBSERVED", "attempt_status": "RESPONSE_RECEIVED", "anomalies": [],
            "records": [{
                "source_security_code": code, "source_security_name": "Controlled", "issues": [],
                "title": code + " controlled notice", "document_url": f"https://static.cninfo.com.cn/{code}.PDF",
                "published_date": day, "observed_at": stamp.isoformat(),
            }],
        }

    def media(_owner, instrument, *, deadline_monotonic, assert_current):
        assert_current()
        code = instrument[-6:]
        return {"observed_at": stamp.isoformat(), "failure_code": None, "http_status": 200,
                "records": [{"date": day, "title": code + " controlled media",
                             "mediaName": "Controlled", "url": f"https://media.example/{code}"}]}

    def reader(payload):
        observed = public_stock_news.observe_profile_stock_news(
            payload, profile_root=profile, profile_lease=lease, close_admission=gate,
        )
        observations.append(observed)
        return observed

    monkeypatch.setattr(CNInfoPublicNoticeService, "query_notices", notices)
    monkeypatch.setattr(PublicContentObservationAcquirer, "observe_news_metadata", media)
    with gate.enter("APPLICATION", "ACCOUNT_REVIEW_GENERATE"):
        report = _collect_news(reader, symbols, day, day)

    assert called == [symbol[:6] for symbol in symbols]
    observed, = observations
    assert observed["status"] == "PARTIAL"
    assert observed["model_input_authorized"] is observed["execution_authorized"] is False
    assert report[refused]["status"] == "PARTIAL"
    assert [row["kind"] for row in report[refused]["items"]] == ["MEDIA"]
    assert next(row for row in report[refused]["sources"] if row["search_provider"] == "CNINFO") == {
        "search_provider": "CNINFO", "status": "UNAVAILABLE", "reason_code": "SOURCE_ATTEMPT_INVALID",
    }
    for symbol in (symbols[0], symbols[2]):
        assert {row["kind"] for row in report[symbol]["items"]} == {"MEDIA", "OFFICIAL_ANNOUNCEMENT"}

    log, = (host / "diagnostics").glob("public-stock-news-*.jsonl")
    raw = log.read_text(encoding="ascii")
    assert "UNCHECKED_PROVIDER_BODY" not in raw
    diagnostic = loads(raw)
    failure, = diagnostic["events"]
    assert diagnostic["http_status"] is None
    assert failure == {"stage": "ARCHIVE_VALIDATION", "provider": "CNINFO", "symbol": refused,
                       "code": "SOURCE_ATTEMPT_INVALID", "exception_type": "DisclosureCoverageError",
                       "summary": "SOURCE_ATTEMPT_INVALID", "fatal": False}
    print(f"CONTROLLED daily news=PARTIAL; retained before/after; diagnostic={log}")
