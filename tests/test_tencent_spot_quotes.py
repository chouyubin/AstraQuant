"""Controlled explicit Tencent observations; no source/model/account network."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
import json
import multiprocessing
from pathlib import Path
import re
from threading import enumerate as enumerate_threads
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from aq_next.data.tencent_spot_quotes import (
    PROVIDER_ID, TencentSpotQuoteProvider, TencentQuoteError, TencentQuoteSnapshot,
    inspect_tencent_quote_snapshot, validate_tencent_quote_snapshot, _fetch_page, _http_page_worker,
)
from aq_next.data.four_board_spot_quotes import (
    screen_four_board_authorized_quotes, screen_four_board_authorized_daily_close_quotes,
)
from aq_next.data.personal_research_policy import validate_personal_tencent_quote_endpoint
from test_configured_daily_paper import protected_settings, _build  # noqa: F401


SYMBOLS = ("600000.SH", "000001.SZ", "688256.SH", "920000.BJ")
REVISION = "dsr_" + "a" * 32
OBSERVED = datetime.fromisoformat("2026-11-16T00:13:45.525030+08:00")
ROOT = Path(__file__).resolve().parents[1]


def _body():
    evidence = json.loads((ROOT / "work/dev-integration-20261115/tencent-quote-four-board-public-20261116.json").read_text(encoding="utf-8-sig"))
    assert evidence["scope"] == "FOUR_SYMBOL_OBSERVATION_ONLY"
    return evidence["raw_text"].encode("gb18030")


def _provider(*, symbols=SYMBOLS, transport=None, guard=lambda: None, **kwargs):
    return TencentSpotQuoteProvider(symbols, source_revision=REVISION, assert_current=guard,
        clock=lambda: OBSERVED, _page_fetch=transport or (lambda *a, **k: (200, _body(), "gb18030", None)), **kwargs)


def _synthetic_body(url):
    template = re.search(r'v_sh600000="([^"]*)"', _body().decode("gb18030")).group(1).split("~")
    output = []
    for ticker in parse_qs(urlsplit(url).query)["q"][0].split(","):
        fields = list(template)
        fields[1], fields[2] = "CONTROLLED", ticker[2:]
        output.append(f'v_{ticker}="' + "~".join(fields) + '";\n')
    return "".join(output).encode("gb18030")


def test_saved_four_symbol_body_retains_source_time_bj_width_yuan_and_unknown():
    snapshot = _provider().fetch_directory()
    view = inspect_tencent_quote_snapshot(snapshot)
    assert type(snapshot) is TencentQuoteSnapshot
    assert view["provider_id"] == PROVIDER_ID and view["third_party_rights"] == "UNKNOWN"
    assert snapshot.complete and snapshot.reported_total is None
    assert snapshot.pages[0].raw_body == _body()
    assert view["pages"][0]["body_complete"] is True
    assert len(snapshot.rows) == 4
    rows = {row.symbol: row for row in snapshot.rows}
    assert rows["920000.BJ"].board == "BSE_MAIN"
    assert Decimal(rows["920000.BJ"].turnover) == Decimal("2927500")
    assert Decimal(rows["688256.SH"].turnover) == Decimal("16038320000")
    assert rows["920000.BJ"].source_as_of == "2026-11-13T07:32:04.000000Z"
    assert rows["600000.SH"].source_as_of == "2026-11-13T08:14:44.000000Z"
    assert all(row.source_as_of != snapshot.observed_at for row in snapshot.rows)
    current = screen_four_board_authorized_quotes(snapshot, SYMBOLS, "b" * 64, as_of=OBSERVED)
    assert current.stale_count == 4 and current.candidate_symbols == ()
    assert current.status == "OUTSIDE_SESSION"
    closed = screen_four_board_authorized_daily_close_quotes(
        snapshot, SYMBOLS, "b" * 64, market_input_day="2026-11-13", as_of=OBSERVED).record()
    assert closed["screen"]["quote_provider_id"] == PROVIDER_ID
    assert closed["screen"]["candidate_symbols"] == ["688256.SH", "000001.SZ", "600000.SH", "920000.BJ"]
    assert closed["complete_daily_bar"] is closed["paper_data_eligible"] is closed["execution_authority"] is False


def test_5419_explicit_symbols_are_url_bounded_and_each_partition_proves_only_its_request():
    symbols = tuple(f"{prefix}{n:03d}.SH" for prefix in ("600", "601", "603", "605", "688") for n in range(1000))
    symbols += tuple(f"000{n:03d}.SZ" for n in range(419))
    calls = []
    def fetch(url, **kwargs):
        calls.append(url)
        return 200, _synthetic_body(url), "gb18030", None
    snapshot = _provider(symbols=symbols, transport=fetch, batch_size=200).fetch_directory()
    assert snapshot.complete and snapshot.eligible_count == 5419
    assert all(len(url) <= 2083 for url in calls)
    assert all(50 <= len(page.requested_symbols) <= 200 for page in snapshot.pages[:-1])
    assert len(snapshot.pages[-1].requested_symbols) <= 200
    assert sum(p.eligible_count for p in snapshot.partitions) == 5419
    assert all(p.provider_id == PROVIDER_ID and p.reported_total is None for p in snapshot.partitions)
    validate_tencent_quote_snapshot(snapshot)


@pytest.mark.parametrize("tamper", ["missing", "duplicate", "unexpected", "malformed", "unknown_time"])
def test_missing_duplicate_unexpected_and_unknown_rows_cannot_claim_complete(tamper):
    lines = _body().decode("gb18030").splitlines()
    if tamper == "missing":
        lines.pop()
    elif tamper == "duplicate":
        lines.append(lines[0])
    elif tamper == "unexpected":
        lines.append(lines[0].replace("sh600000", "sh600001").replace("~600000~", "~600001~"))
    elif tamper == "malformed":
        lines.append("alert(1)")
    else:
        lines[-1] = lines[-1].replace("20261113153204", "UNKNOWN")
    body = "\n".join(lines).encode("gb18030")
    snapshot = _provider(transport=lambda *a, **k: (200, body, "gb18030", None)).fetch_directory()
    assert not snapshot.complete
    assert snapshot.partitions[0].coverage_basis != "SOURCE_COMPLETE"
    assert snapshot.pages[0].raw_body == body
    with pytest.raises(TencentQuoteError, match="TENCENT_QUOTE_SNAPSHOT_INVALID"):
        validate_tencent_quote_snapshot(replace(snapshot, complete=True))


def test_forged_rows_provider_or_partition_are_rejected_before_shared_screen():
    snapshot = _provider().fetch_directory()
    forged = [replace(snapshot, provider_id="EASTMONEY_FOUR_BOARD_SPOT_QUOTES"),
              replace(snapshot, rows=(replace(snapshot.rows[0], turnover="999999999"), *snapshot.rows[1:])),
              replace(snapshot, partitions=(replace(snapshot.partitions[0], eligible_count=999),))]
    for value in forged:
        with pytest.raises(TencentQuoteError, match="TENCENT_QUOTE_SNAPSHOT_INVALID"):
            screen_four_board_authorized_quotes(value, SYMBOLS, "b" * 64, as_of=OBSERVED)


@pytest.mark.parametrize("when", ["before", "after"])
def test_original_revision_or_lease_revocation_never_publishes_snapshot(protected_settings, when):
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE", "research_policy_mode": "PERSONAL_LOCAL_RESEARCH"})
    factory = _build(settings, lease, "AKSHARE")
    calls = []
    def fetch(*args, **kwargs):
        calls.append(True)
        settings.save({"provider_id": "AKSHARE", "research_policy_mode": "STRICT"})
        return 200, _body(), "gb18030", None
    provider = TencentSpotQuoteProvider(SYMBOLS, source_revision=factory.source_revision,
        assert_current=factory.assert_current, clock=lambda: OBSERVED, _page_fetch=fetch)
    if when == "before":
        lease.close()
    with pytest.raises(TencentQuoteError, match="TENCENT_QUOTE_POLICY_REVOKED"):
        provider.fetch_directory()
    assert len(calls) == (0 if when == "before" else 1)


@pytest.mark.parametrize("limit", ["deadline", "bytes"])
def test_task_deadline_and_total_response_limit_stop_later_pages(limit):
    symbols = tuple(f"600{n:03d}.SH" for n in range(101))
    now, calls = [0.0], []
    def fetch(url, **kwargs):
        calls.append(url)
        body = _synthetic_body(url)
        if limit == "deadline":
            now[0] = 46.0
        return 200, body, "gb18030", None
    first_size = len(_synthetic_body("https://qt.gtimg.cn/?q=" + ",".join(f"sh600{n:03d}" for n in range(50))))
    provider = _provider(symbols=symbols, transport=fetch, batch_size=50, _monotonic=lambda: now[0],
                         max_total_response_bytes=first_size if limit == "bytes" else 16777216)
    snapshot = provider.fetch_directory()
    assert len(calls) == 1
    assert not snapshot.complete and len(snapshot.pages) == 3
    assert snapshot.pages[1].raw_body == b""
    assert snapshot.pages[1].error_code == ("TENCENT_QUOTE_DEADLINE" if limit == "deadline" else "TENCENT_QUOTE_RESPONSE_LIMIT")


def _stalled_page(connection, url, timeout, maximum):
    from aq_next.data.analysis_akshare_worker import _send, _receive
    _send(connection, ("BEGIN", None))
    _receive(connection)
    time.sleep(30)


def test_blocked_page_is_killed_and_ipc_reader_does_not_survive_task_deadline():
    before = {p.pid for p in multiprocessing.active_children()}
    admitted = []
    start = time.monotonic()
    with pytest.raises(TencentQuoteError, match="TENCENT_QUOTE_(DEADLINE|PAGE_TIMEOUT)"):
        _fetch_page("https://qt.gtimg.cn/?q=bj920000", timeout_seconds=2,
            max_response_bytes=100, deadline_monotonic=start + 2,
            assert_current=lambda: admitted.append(True), _worker_target=_stalled_page)
    assert admitted == [True]
    assert time.monotonic() - start < 4
    assert {p.pid for p in multiprocessing.active_children()} == before
    assert not any(t.name == "aq-tencent-quote-ipc" for t in enumerate_threads())


def test_child_transport_disables_redirects_and_caps_raw_body(monkeypatch):
    import requests
    from aq_next.data.analysis_akshare_worker import _send, _receive
    import pickle
    emitted, calls = [], []
    class Pipe:
        def send_bytes(self, data): emitted.append(pickle.loads(data))
        def recv_bytes(self, _maximum): return pickle.dumps("BEGIN_ACK")
        def close(self): pass
    class Response:
        status_code = 302
        headers = {"Content-Type": "text/plain; charset=gbk"}
        raw = SimpleNamespace(stream=lambda size, decode_content: iter([b"abcdef"]))
        def __enter__(self): return self
        def __exit__(self, *args): return False
    class Session:
        trust_env = True
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def get(self, url, **kwargs):
            calls.append((url, kwargs, self.trust_env))
            return Response()
    monkeypatch.setattr(requests, "Session", Session)
    _http_page_worker(Pipe(), "https://qt.gtimg.cn/?q=bj920000", 1, 3)
    assert len(calls) == 1 and calls[0][1]["allow_redirects"] is False and calls[0][2] is False
    assert emitted[-1][1][1] == b"abc" and emitted[-1][1][3] == "TENCENT_QUOTE_RESPONSE_LIMIT"


@pytest.mark.parametrize("url", ["http://qt.gtimg.cn/", "https://qt.gtimg.cn:8443/", "https://web.sqt.gtimg.cn/utf8/", "https://qt.gtimg.cn/other"])
def test_only_observed_exact_quote_endpoint_is_admitted(url):
    with pytest.raises(ValueError, match="PERSONAL_RESEARCH_ENDPOINT_UNSUPPORTED"):
        validate_personal_tencent_quote_endpoint(url)
