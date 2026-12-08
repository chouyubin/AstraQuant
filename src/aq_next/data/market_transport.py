"""Direct transports confined to market-data HTTP and the pinned AKShare SDK."""

import importlib
import os
from threading import RLock
from urllib.request import ProxyHandler, build_opener


def market_ca_bundle():
    """Retain requests' explicit CA-bundle settings without proxy discovery."""
    return os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("CURL_CA_BUNDLE") or True


def market_session(session_factory=None):
    if session_factory is None:
        from requests import Session

        session_factory = Session
    session = session_factory()
    session.trust_env = False
    session.verify = market_ca_bundle()
    return session


def market_opener(*handlers):
    return build_opener(ProxyHandler({}), *handlers)


def open_market_url(request, *, timeout):
    return market_opener().open(request, timeout=timeout)


class _AkshareMarketRequests:
    """The pinned market functions use requests.get, including date discovery."""

    @staticmethod
    def get(*args, **kwargs):
        with market_session() as session:
            return session.get(*args, **kwargs)


_AKSHARE_REQUEST_MODULES = {
    "akshare.stock_feature.stock_hist_em": ("akshare.stock_feature.stock_hist_em",),
    "akshare.stock_feature.stock_hist_tx": (
        "akshare.stock_feature.stock_hist_tx", "akshare.index.index_stock_zh",
    ),
    "akshare.tool.trade_date_hist": ("akshare.tool.trade_date_hist",),
}
_AKSHARE_MARKET_LOCK = RLock()
_AKSHARE_MARKET_REQUESTS = _AkshareMarketRequests()


def call_akshare_market(function, *args, **kwargs):
    """Replace the pinned market modules' references only during an SDK call."""
    names = _AKSHARE_REQUEST_MODULES.get(getattr(function, "__module__", None), ())
    if not names:
        return function(*args, **kwargs)  # Explicit adapter/test injection.
    import requests

    with _AKSHARE_MARKET_LOCK:
        modules = tuple(importlib.import_module(name) for name in names)
        # The existing guarded worker installs its own direct, admission-checked
        # transport. Only substitute the original ambient requests module.
        ambient = tuple(module for module in modules if module.requests is requests)
        try:
            for module in ambient:
                module.requests = _AKSHARE_MARKET_REQUESTS
            return function(*args, **kwargs)
        finally:
            for module in ambient:
                module.requests = requests
