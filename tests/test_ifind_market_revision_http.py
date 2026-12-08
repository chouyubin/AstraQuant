"""Account-bound chart source revisions survive the actual HTTP route."""
import json
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from aq_next.data import configured_history
from aq_next.data.source_settings import DataSourceSettings
from aq_next.desktop import start_backend
from aq_next.market_terminal import MarketTerminal
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_workbench
from aq_next.workbench import Workbench


TRACKED = {"source_revision": "dsr_" + "a" * 32, "source_revision_status": "TRACKED"}
OTHER = {"source_revision": "dsr_" + "b" * 32, "source_revision_status": "TRACKED"}
UNTRACKED = {"source_revision": None, "source_revision_status": "EXTERNAL_ENV_UNTRACKED"}


@pytest.mark.parametrize("observed,current,expected,error", [
    (TRACKED, TRACKED, TRACKED["source_revision"], None),
    (TRACKED, OTHER, TRACKED["source_revision"], "IFIND_SOURCE_REVISION_CHANGED"),
    (UNTRACKED, UNTRACKED, None, None),
    (UNTRACKED, TRACKED, None, "IFIND_SOURCE_REVISION_CHANGED"),
])
def test_ifind_chart_rechecks_source_after_transport(tmp_path, monkeypatch, observed, current, expected, error):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    seen = []

    def source(symbol, *, interval, start, end, profile_root, profile_lease, expected_source_revision):
        seen.append((profile_root, profile_lease, expected_source_revision))
        return {"data": dict(observed), "bars": [{"close": "10.5"}]}

    def terminal_read(_self, symbol, *, interval, limit, provider_id, ifind_history_reader):
        return ifind_history_reader(symbol, interval=interval, start="2026-10-30", end="2026-10-31")

    monkeypatch.setattr(configured_history, "read_ifind_chart_history", source)
    monkeypatch.setattr(MarketTerminal, "read", terminal_read)
    monkeypatch.setattr(DataSourceSettings, "revision", lambda _self, provider: dict(current))
    server = start_backend(handler=handler_for_workbench(Workbench(profile, profile_lease=lease)))
    try:
        suffix = f"&expected_source_revision={expected}" if expected else ""
        url = server.url + "api/market-data?symbol=600000.SH&provider_id=IFIND" + suffix
        if error:
            with pytest.raises(HTTPError) as exc:
                urlopen(url, timeout=3)
            assert exc.value.code == 503
            assert json.load(exc.value) == {"error": error}
        else:
            with urlopen(url, timeout=3) as reply:
                result = json.load(reply)
            assert result["data"] == observed
            assert result["bars"][0]["close"] == "10.5"
        assert seen == [(profile.resolve(), lease, expected)]
    finally:
        server.close()
        lease.close()


@pytest.mark.parametrize("suffix", [
    "&expected_source_revision=",
    "&expected_source_revision=bad",
    "&expected_source_revision=dsr_" + "a" * 32 + "&expected_source_revision=dsr_" + "a" * 32,
])
def test_invalid_expected_revision_is_rejected_before_provider(tmp_path, monkeypatch, suffix):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    called = []
    monkeypatch.setattr(MarketTerminal, "read", lambda *a, **kw: called.append(True))
    server = start_backend(handler=handler_for_workbench(Workbench(profile, profile_lease=lease)))
    try:
        with pytest.raises(HTTPError) as exc:
            urlopen(server.url + "api/market-data?provider_id=IFIND" + suffix, timeout=3)
        assert exc.value.code == 422
        assert json.load(exc.value) == {"error": "IFIND_SOURCE_REVISION_INVALID"}
        assert called == []
    finally:
        server.close()
        lease.close()


def test_real_chart_adapter_response_is_dropped_after_source_rotation(tmp_path, monkeypatch):
    from datetime import datetime
    from aq_next.data.ifind_history import _HttpReply, _RequestsTransport

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    original_init = MarketTerminal.__init__
    monkeypatch.setattr(MarketTerminal, "__init__", lambda self, *a, **kw: original_init(
        self, *a, wall_clock=lambda: datetime.fromisoformat("2026-10-30T14:00:00+08:00"), **kw))
    monkeypatch.setattr(configured_history, "_load_binding", lambda _provider, _settings: (
        {"provider_id": "IFIND", "auth_mode": "access_token", **TRACKED},
        {"access_token": "controlled-only"},
    ))
    monkeypatch.setattr(DataSourceSettings, "revision", lambda _self, _provider: dict(OTHER))
    body = {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 14:00:00"],
            "table": {"open": [10], "high": [11], "low": [9], "close": [10.5]}}]}
    seen = []
    def post(_self, url, **kwargs):
        seen.append(url)
        return _HttpReply(200, body, json.dumps(body).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    server = start_backend(handler=handler_for_workbench(Workbench(profile, profile_lease=lease)))
    try:
        url = (server.url + "api/market-data?symbol=600000.SH&interval=1m&provider_id=IFIND"
               + "&expected_source_revision=" + TRACKED["source_revision"])
        with pytest.raises(HTTPError) as exc:
            urlopen(url, timeout=3)
        assert exc.value.code == 503
        assert json.load(exc.value) == {"error": "IFIND_SOURCE_REVISION_CHANGED"}
        assert seen == ["https://quantapi.51ifind.com/api/v1/high_frequency"]
        assert not server.server.market_terminal.cached_marks()
    finally:
        server.close()
        lease.close()
