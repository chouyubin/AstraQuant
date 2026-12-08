"""Cold product routes read original minute observations without opening Paper."""
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from copy import deepcopy
from datetime import datetime, timedelta
import hashlib
import json
import threading

from aq_next.account_catalog import AccountCatalog
from aq_next.data.ifind_history import _RequestsTransport
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore
from aq_next.web import handler_for_bootstrap
from aq_next.workbench import Workbench
from test_ifind_combined_minute_observation import START, END, collect


def test_saved_minute_http_pages_and_reads_original_without_recovery_or_provider(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "data"))
    catalog = AccountCatalog(tmp_path / "catalog")
    account = catalog.create_account(name="minute-reader", initial_cash="100000.00",
                                     command_key="minute-reader-test")
    profile = catalog.profile_path(account["account_id"])
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    records = {}
    def save_secret(store, value):
        records[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-envelope")
    monkeypatch.setattr(ProtectedSecretStore, "save", save_secret)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: records[str(store.path)])
    settings = DataSourceSettings(profile, profile_lease=lease)
    original, raw, calls = collect((settings, records, lease), monkeypatch)
    assert len(calls) == 1
    store = MinuteReplayImportStore(profile, profile_lease=lease)
    first_retrieval = datetime.fromisoformat(original["source"]["retrieved_at"].replace("Z", "+00:00"))
    for number in range(1, 21):
        source = deepcopy(original["source"])
        source["retrieved_at"] = (first_retrieval + timedelta(seconds=number)).isoformat()
        source["acquired_at_end"] = source["retrieved_at"]
        source["response_evidence"] = {"kind": "HTTP_RESPONSE_BYTES", "sha256": hashlib.sha256(raw).hexdigest()}
        store.store_ifind_minute_observation(source, raw, original["rows"])

    def forbidden(*_a, **_k):
        raise AssertionError("cold read must not construct Workbench or call a provider")
    monkeypatch.setattr(Workbench, "__init__", forbidden)
    monkeypatch.setattr(_RequestsTransport, "post", forbidden)
    monkeypatch.setattr(_RequestsTransport, "get", forbidden)
    handler = handler_for_bootstrap(bootstrap)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def post(action, payload):
        connection = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        try:
            connection.request("POST", "/api/workbench/" + action, body=json.dumps(payload),
                headers={"Host": f"127.0.0.1:{server.server_port}", "Content-Type": "application/json",
                         "X-AQN-CSRF": handler._aqn_csrf_token})
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    try:
        status, page = post("minute_observation_discovery_page", {
            "symbol": "600000.SH", "start": START, "end": END,
        })
        assert status == 200, page
        assert page["account_id"] == account["account_id"] and page["read_only"] is True
        assert page["schema_id"] == "AQN-IFIND-MINUTE-DISCOVERY-PAGE/1"
        assert page["observations"] and page["next_cursor"]
        selected = page["observations"][0]
        observation_id = selected["observation_id"]
        assert page["paper_data_eligible"] is False and page["model_input_authorized"] is False
        status, read = post("minute_observation_read_only", {"observation_id": observation_id})
        assert status == 200, read
        assert read["account_id"] == account["account_id"] and read["read_only"] is True
        assert read["observation"] == selected and read["rows"] == original["rows"]
        assert read["execution_authority"] is False and bootstrap.paper_application is None
        status, rejected = post("minute_observation_discovery_close", {"cursor": None})
        assert status == 422 and rejected["error"] == "MINUTE_OBSERVATION_READ_REQUEST_INVALID"
        status, closed = post("minute_observation_discovery_close", {"cursor": page["next_cursor"]})
        assert status == 200 and closed == {"account_id": account["account_id"], "read_only": True,
                                             "closed": 1, "pending": 0}
        status, rejected = post("minute_observation_discovery_page", {
            "symbol": "600000.SH", "start": START, "end": END, "cursor": page["next_cursor"],
        })
        assert status == 422 and rejected["error"] == "IFIND_MINUTE_DISCOVERY_CURSOR_INVALID"
        monkeypatch.setattr(MinuteReplayImportStore, "discover_ifind_minute_observation_page",
                            lambda *_a, **_k: {**page, "execution_authority": True})
        status, rejected = post("minute_observation_discovery_page", {
            "symbol": "600000.SH", "start": START, "end": END,
        })
        assert status == 422 and rejected["error"] == "MINUTE_OBSERVATION_RESULT_INVALID"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        bootstrap.close()
        lease.close()


def test_zzshare_collect_and_read_retained_versions_through_installed_workbench(tmp_path, monkeypatch):
    import sys
    from datetime import timezone
    from urllib.parse import parse_qs, urlsplit

    import requests

    data = tmp_path / "data"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data))
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("NO_PROXY", "")
    trade_date = "2026-11-27"
    symbol = "002023.SZ"
    another = "601899.SH"
    day_dir = data / "market-observations" / "zzshare" / "zzshare-minutes-20261127"
    day_dir.mkdir(parents=True)
    endpoint = "https://api.zizizaizai.com/v3/market/kline/minute/"
    params = {"trade_time": "20261127", "freq": "1min"}
    old_received = "2026-11-27T10:00:00+00:00"

    def body_for(code, close):
        return json.dumps({"data": [{"code": code, "trade_time": "202611271030", "open": 10,
                                     "high": 13, "low": 9, "close": close, "vol": 200,
                                     "amount": 2200}]}).encode()

    legacy_files = {}
    for code in (symbol, another):
        raw = body_for(code, 10)
        receipt = {
            "source": "ZZSHARE_STK_MINS", "endpoint": endpoint + code, "symbol": code,
            "requested_trade_date": trade_date, "params": params,
            "classification": "POST_CLOSE_OBSERVATION_ONLY", "http_status": 200,
            "outcome": "ROWS_RETURNED", "sha256": hashlib.sha256(raw).hexdigest(),
            "response_bytes": len(raw), "row_count": 1, "received_utc": old_received,
            "received_beijing": "2026-11-27T18:00:00+08:00",
        }
        legacy_files[day_dir / f"{code}.raw.json"] = raw
        legacy_files[day_dir / f"{code}.receipt.json"] = json.dumps(receipt).encode()
    for path, content in legacy_files.items():
        path.write_bytes(content)

    profile = data / "profile"
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    handler = handler_for_bootstrap(bootstrap)
    new_raw = body_for(symbol, 12)
    upstream_calls = []

    class FixtureHandler(handler):
        def do_GET(self):
            request = urlsplit(self.path)
            if request.path != "/provider-fixture":
                return super().do_GET()
            upstream_calls.append((parse_qs(request.query), self.headers.get("sdk-key")))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(new_raw)))
            self.end_headers()
            self.wfile.write(new_raw)

    server = ThreadingHTTPServer(("127.0.0.1", 0), FixtureHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    original_get = requests.Session.get

    def fixture_get(session, url, **kwargs):
        assert url == endpoint + symbol
        assert session.trust_env is False and kwargs["verify"] is True
        assert kwargs["allow_redirects"] is False
        assert not session.proxies
        return original_get(session, f"http://127.0.0.1:{server.server_port}/provider-fixture", **kwargs)

    monkeypatch.setattr(requests.Session, "get", fixture_get)

    def post(action, payload):
        connection = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        try:
            connection.request("POST", "/api/workbench/" + action, body=json.dumps(payload),
                               headers={"Content-Type": "application/json",
                                        "X-AQN-CSRF": handler._aqn_csrf_token})
            response = connection.getresponse()
            result = json.loads(response.read())
            assert response.status == 200, result
            return result
        finally:
            connection.close()

    query = {"provider_id": "ZZSHARE", "symbol": symbol, "trade_date": trade_date}
    read = "minute_observation_read_only"
    try:
        assert post(read, query)["rows"][0]["close"] == 10
        assert not upstream_calls

        started = datetime.now(timezone.utc)
        collected = post("configured_history_fetch", {**query, "operation": "minute_observation_collect"})
        assert collected["status"] == "MINUTE_OBSERVATION_RETAINED"
        assert collected["bar_count"] == 1 and collected["matching_authority"] is False
        received = datetime.fromisoformat(collected["retrieved_at"])
        assert started <= received <= datetime.now(timezone.utc)
        assert received == datetime.fromisoformat(collected["retrieved_at_beijing"])

        latest = post(read, query)
        assert latest["rows"][0]["close"] == 12
        assert latest["observation"]["retrieved_at"] == collected["retrieved_at"]
        assert latest["source"]["price_adjustment"] == "UNKNOWN"
        assert latest["source"]["source_usage_authorization"] == "UNKNOWN"
        assert latest["matching_authority"] is False and latest["paper_data_eligible"] is False
        historical = post(read, {**query, "knowledge_cutoff": old_received})
        assert historical["rows"][0]["close"] == 10
        assert historical["observation"]["retrieved_at"] == old_received
        assert post(read, {**query, "symbol": another})["rows"][0]["close"] == 10
        assert upstream_calls == [({"trade_time": ["20261127"], "freq": ["1min"]}, "")]
        assert bootstrap.paper_application is None
        assert all(path.read_bytes() == content for path, content in legacy_files.items())
        [saved] = (day_dir / symbol).glob(f"*/{symbol}.raw.json")
        assert saved.read_bytes() == new_raw
        receipt = json.loads(saved.with_name(f"{symbol}.receipt.json").read_text(encoding="utf-8"))
        assert receipt["received_utc"] == collected["retrieved_at"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        bootstrap.close()
        lease.close()
