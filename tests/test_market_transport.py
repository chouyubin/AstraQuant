"""Market transport isolation against a local application proxy."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.request import Request

import pytest
import requests

from aq_next.data import market_transport
from aq_next.data.akshare_free_market_data import _sina_session_factory
from aq_next.data.sina_minute_worker import _worker_environment


@contextmanager
def local_endpoint(status):
    paths = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            paths.append(self.path)
            self.send_response(status)
            self.end_headers()

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", paths
        finally:
            server.shutdown()
            thread.join()


def test_market_requests_skip_environment_and_system_proxy(monkeypatch):
    with local_endpoint(200) as (target, market_paths), local_endpoint(502) as (proxy, proxy_paths):
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            monkeypatch.delenv(name.lower(), raising=False)
            monkeypatch.setenv(name, "" if name == "NO_PROXY" else proxy)
        monkeypatch.setattr("urllib.request.getproxies", lambda: {"http": proxy})
        monkeypatch.setattr("requests.utils.getproxies", lambda: {"http": proxy})
        with _sina_session_factory() as session:
            assert session.get(target + "/quotes", timeout=2).status_code == 200
        with market_transport.open_market_url(Request(target + "/directory"), timeout=2) as response:
            assert response.status == 200
        assert market_paths == ["/quotes", "/directory"]
        assert proxy_paths == []

        # Air-gap the test to loopback and verify only the market transports'
        # proxy policy changed. An ordinary session retains ambient routing.
        import os
        assert os.environ["HTTP_PROXY"] == proxy
        assert not {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"} & {
            key.upper() for key in _worker_environment(frozen=False)
        }
        with requests.Session() as session:
            assert session.trust_env is True
            assert session.get(target + "/ordinary", timeout=2).status_code == 502
        assert proxy_paths == [target + "/ordinary"]


def test_pinned_akshare_market_scope_is_direct_and_restored(monkeypatch):
    module = pytest.importorskip("akshare.stock_feature.stock_hist_tx")
    discovery = pytest.importorskip("akshare.index.index_stock_zh")
    originals = module.requests, discovery.requests
    with local_endpoint(200) as (target, market_paths), local_endpoint(502) as (proxy, proxy_paths):
        monkeypatch.setenv("HTTP_PROXY", proxy)
        monkeypatch.setenv("NO_PROXY", "")
        monkeypatch.setattr("requests.utils.getproxies", lambda: {"http": proxy})

        def sdk_call():
            assert module.requests is discovery.requests
            assert module.requests is not requests
            return discovery.requests.get(target + "/sdk", timeout=2).status_code

        sdk_call.__module__ = module.__name__
        assert market_transport.call_akshare_market(sdk_call) == 200
        assert (module.requests, discovery.requests) == originals
        assert market_paths == ["/sdk"] and proxy_paths == []


def test_sdk_scope_retains_the_workers_original_admission_transport(monkeypatch):
    module = pytest.importorskip("akshare.stock_feature.stock_hist_tx")
    discovery = pytest.importorskip("akshare.index.index_stock_zh")
    guarded_transport = object()
    monkeypatch.setattr(module, "requests", guarded_transport)
    monkeypatch.setattr(discovery, "requests", guarded_transport)

    def sdk_call():
        return module.requests, discovery.requests

    sdk_call.__module__ = module.__name__
    assert market_transport.call_akshare_market(sdk_call) == (guarded_transport, guarded_transport)
