"""CONTROLLED directory integration; no real source/model/Paper qualification."""
from datetime import datetime
import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import pytest

import _lease_support
import aq_next.data.eastmoney_bse_directory as bse_module
from aq_next.data.eastmoney_bse_directory import (
    EastmoneyBseDirectoryError, EastmoneyBseDirectoryProvider,
)
from aq_next.data.four_board_directory import (
    FREE_BSE_PROVIDER_ID, FREE_BSE_SOURCE_IDENTITY,
    OFFICIAL_BSE_PROVIDER_ID, OFFICIAL_BSE_SOURCE_IDENTITY,
    FourBoardDirectoryError, FourBoardDirectoryProvider,
)
from aq_next.data.official_ashare_directory import OfficialAshareDirectoryProvider
from aq_next.data.official_bse_directory import (
    OfficialBseDirectoryProvider, LISTING_DATE_NOTE,
    PROVIDER_ID as OFFICIAL_BSE_PARTITION_PROVIDER_ID,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_account_config import PaperAccountConfigError, _universe_fields
from test_four_board_listing_age_codec import _official_fixture, _payload
from test_official_bse_directory import _page as _official_page, _raw as _official_raw


NOW = datetime.fromisoformat("2026-11-05T08:00:00.123456+08:00")
MEMBERS = (("920992", "Controlled older member", 20221018),
           ("920985", "Controlled young member", 20261001))


def _raw(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def _bse(*, members=MEMBERS, now=NOW, monotonic=None):
    def page_fetcher(page, size, timeout):
        assert page == 1 and size == 2 and 0 < timeout <= 3
        return _raw({"rc": 0, "data": {"total": len(members), "diff": [
            {"f12": code, "f13": 0, "f14": name}
            for code, name, _date in members
        ]}})

    def metadata_fetcher(code, timeout):
        assert 0 < timeout <= 3
        selected = next(item for item in members if item[0] == code)
        return _raw({"rc": 0, "data": {
            "f57": code, "f58": selected[1], "f189": selected[2],
        }})

    return EastmoneyBseDirectoryProvider(
        page_fetcher=page_fetcher, metadata_fetcher=metadata_fetcher,
        clock=lambda: now, monotonic=monotonic or (lambda: 100.0), page_size=2,
    )


def _official_bse():
    page = _official_page(total=2, rows=[
        {"xxzqdm": code, "xxzqjc": name, "fxssrq": str(listed),
         "xxzqjb": "T", "xxfcbj": "2"}
        for code, name, listed in sorted(MEMBERS)
    ])

    def fetch(number, timeout):
        assert number == 0 and 0 < timeout <= 8
        return _official_raw(page)

    return OfficialBseDirectoryProvider(
        page_fetcher=fetch, clock=lambda: NOW, monotonic=lambda: 100.0,
    )


@pytest.fixture
def settings(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    try:
        yield DataSourceSettings(tmp_path, profile_lease=lease)
    finally:
        _lease_support.clear()


def _composite(settings, *, bse=None):
    official = OfficialAshareDirectoryProvider()
    # This exact original type is used with controlled data only, never SOURCE.
    official.fetch_directory = _official_fixture
    owner = FourBoardDirectoryProvider(
        settings=settings, official_provider=official, bse_provider=bse or _bse(),
        minimum_listing_calendar_months=12, clock=lambda: NOW,
    )
    owner._fetch_tushare_partitions = lambda *_: pytest.fail("Paid fallback used")
    return owner


def test_complete_free_composition_retains_captures_and_roundtrips_current_binding(settings):
    owner = _composite(settings)
    directory = owner.fetch_directory()
    assert directory.provider_id == FREE_BSE_PROVIDER_ID
    assert directory.source_identity == FREE_BSE_SOURCE_IDENTITY
    assert directory.retrieved_count == 5 and directory.eligible_count == 4
    assert {row.symbol for row in directory.rows} == {
        "000001.SZ", "600000.SH", "688000.SH", "920992.BJ",
    }
    bse = next(part for part in directory.partitions if part.partition_id == "BSE_A")
    assert bse.eligible_count == 1 and bse.excluded_count == 1
    assert bse.observed_at.endswith(".123456Z")
    assert len(owner._config6_bse_snapshot.captures) == 3
    payload, symbols = _payload(directory)
    assert _universe_fields(payload, symbols)["catalog_binding"] == payload["catalog_binding"]
    with owner._config6_read_scope() as observation:
        assert observation[3] is True and observation[4] is None


@pytest.mark.parametrize("change", ("callback", "owner"))
@pytest.mark.parametrize("source_factory", (_bse, _official_bse))
def test_source_replacement_invalidates_current_directory_before_any_refresh(settings, change, source_factory):
    source = source_factory()
    owner = _composite(settings, bse=source)
    owner.fetch_directory()
    if change == "callback":
        replacement = source_factory()
        assert source._page_fetcher.__qualname__ == replacement._page_fetcher.__qualname__
        before = source.binding_snapshot()
        source._page_fetcher = replacement._page_fetcher
        assert source.binding_snapshot() != before
    else:
        owner._bse_provider = None
    owner._official_provider.fetch_directory = lambda: pytest.fail("Stale source fetched")
    with owner._config6_read_scope() as observation:
        assert observation[3] is False and observation[4] == "DIRECTORY_BSE_OWNER_CHANGED"
    with pytest.raises(FourBoardDirectoryError) as refused:
        owner.fetch_directory()
    assert refused.value.code == "DIRECTORY_BSE_OWNER_CHANGED"


@pytest.mark.parametrize("change", ("source", "partition", "query"))
def test_free_binding_rejects_source_or_partition_relabeling(settings, change):
    payload, symbols = _payload(_composite(settings).fetch_directory())
    binding = payload["catalog_binding"]
    if change == "source":
        binding["source_identity"] = "COMPOSITE_OFFICIAL_SH_SZ_TUSHARE_BSE_DIRECTORY/1"
    else:
        bse = next(item for item in binding["partitions"] if item["partition_id"] == "BSE_A")
        bse["provider_id" if change == "partition" else "query_identity"] = "TUSHARE"
    with pytest.raises(PaperAccountConfigError) as refused:
        _universe_fields(payload, symbols)
    assert refused.value.code == "ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID"


def test_current_listing_date_uses_shanghai_date_and_publish_deadline_is_final(monkeypatch):
    source = _bse(
        members=(("920992", "Controlled current day", 20261105),),
        now=datetime.fromisoformat("2026-11-05T00:05:00+08:00"),
    )
    assert source.fetch_directory().rows[0].listing_date == "2026-11-05"
    monotonic_value = [100.0]
    source = _bse(monotonic=lambda: monotonic_value[0])
    original_digest = bse_module._snapshot_digest

    def slow_digest(*args):
        result = original_digest(*args)
        monotonic_value[0] = 300.0
        return result

    monkeypatch.setattr(bse_module, "_snapshot_digest", slow_digest)
    with pytest.raises(EastmoneyBseDirectoryError) as refused:
        source.fetch_directory()
    assert refused.value.code == "deadline_exceeded"


def test_default_transport_keeps_page_count_separate_from_response_byte_limit():
    source = EastmoneyBseDirectoryProvider()
    requests = []
    source._open_bytes = lambda url, timeout, limit: requests.append((url, timeout, limit)) or b"{}"
    source._default_page_fetcher(3, 2, 1.5)
    source._default_metadata_fetcher("920992", 1.5)
    assert parse_qs(urlsplit(requests[0][0]).query)["pz"] == ["2"]
    assert requests[0][2] == source._list_read_limit > 100
    assert requests[1][2] == source._metadata_read_limit


def test_missing_metadata_remains_a_specific_failed_directory(settings):
    source = _bse()
    source._metadata_fetcher = lambda code, _timeout: _raw({
        "rc": 0, "data": {"f57": code, "f58": next(x[1] for x in MEMBERS if x[0] == code)},
    })
    owner = _composite(settings, bse=source)
    with pytest.raises(FourBoardDirectoryError) as refused:
        owner.fetch_directory()
    assert refused.value.code == "DIRECTORY_BSE_METADATA_LISTING_MISSING"
    assert owner._config6_bse_snapshot is None
    with owner._config6_read_scope() as observation:
        assert observation[3] is False and observation[4] == refused.value.code


def test_bootstrap_without_tushare_constructs_lazy_official_bse_directory(settings, tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import BootstrapApplication
    from test_all_market_directory_binding import _open_bootstrap

    monkeypatch.setattr(BootstrapApplication, "_config6_tushare_authorization_configured", staticmethod(lambda _: False))
    monkeypatch.setattr(OfficialAshareDirectoryProvider, "fetch_directory", lambda _: pytest.fail("Constructor fetched"))
    monkeypatch.setattr(EastmoneyBseDirectoryProvider, "fetch_directory", lambda _: pytest.fail("Constructor fetched"))
    monkeypatch.setattr(OfficialBseDirectoryProvider, "fetch_directory", lambda _: pytest.fail("Constructor fetched"))
    bootstrap, _workbench, _lease = _open_bootstrap(tmp_path)
    try:
        calendar = bootstrap._config6_calendar_owner_instance(minimum_listing_calendar_months=6)
        owner = calendar._config6_directory_provider
        assert type(owner) is FourBoardDirectoryProvider
        assert type(owner._bse_provider) is OfficialBseDirectoryProvider
        assert owner._minimum_listing_calendar_months == 6
        assert owner._settings._profile_lease is _lease
    finally:
        bootstrap.close()


def test_official_bse_composition_roundtrips_age_policy_profile_and_runtime_identity(settings):
    from aq_next.paper_profile import catalog_binding_from_configuration
    from aq_next.paper_runtime_resources import _is_four_board_catalog_binding

    owner = _composite(settings, bse=_official_bse())
    directory = owner.fetch_directory()
    assert directory.provider_id == OFFICIAL_BSE_PROVIDER_ID
    assert directory.source_identity == OFFICIAL_BSE_SOURCE_IDENTITY
    assert directory.retrieved_count == 5 and directory.eligible_count == 4
    assert "920992.BJ" in {row.symbol for row in directory.rows}
    assert "920985.BJ" not in {row.symbol for row in directory.rows}
    partition = next(part for part in directory.partitions if part.partition_id == "BSE_A")
    assert partition.provider_id == OFFICIAL_BSE_PARTITION_PROVIDER_ID
    assert partition.eligible_count == partition.excluded_count == 1
    assert partition.observed_at.endswith(".123456Z")
    assert LISTING_DATE_NOTE in partition.coverage_basis
    assert LISTING_DATE_NOTE in directory.coverage_note
    assert len(owner._config6_bse_snapshot.captures) == 1
    payload, symbols = _payload(directory)
    assert _universe_fields(payload, symbols)["catalog_binding"] == payload["catalog_binding"]
    frozen = catalog_binding_from_configuration("ALL_MARKET", "LAYERED", payload["catalog_binding"], symbols)
    assert frozen.source_identity == OFFICIAL_BSE_SOURCE_IDENTITY
    assert frozen.coverage_note == directory.coverage_note
    assert _is_four_board_catalog_binding(payload["catalog_binding"]) is True
    for wrong_identity in (FREE_BSE_SOURCE_IDENTITY, "OFFICIAL_BSE_CURRENT_DIRECTORY/1", "UNKNOWN"):
        assert _is_four_board_catalog_binding({
            **payload["catalog_binding"], "source_identity": wrong_identity,
        }) is False
    with owner._config6_read_scope() as observation:
        assert observation[3] is True and observation[4] is None


@pytest.mark.parametrize("change", ("source", "partition", "query", "coverage_basis", "coverage_note"))
def test_official_binding_rejects_relabeling_or_lost_date_footnote(settings, change):
    payload, symbols = _payload(_composite(settings, bse=_official_bse()).fetch_directory())
    binding = payload["catalog_binding"]
    if change == "source":
        binding["source_identity"] = FREE_BSE_SOURCE_IDENTITY
    elif change == "coverage_note":
        binding[change] = binding[change].replace(LISTING_DATE_NOTE, "")
    else:
        part = next(item for item in binding["partitions"] if item["partition_id"] == "BSE_A")
        key = {"partition": "provider_id", "query": "query_identity"}.get(change, change)
        part[key] = "EASTMONEY_BSE_CURRENT_DIRECTORY"
    with pytest.raises(PaperAccountConfigError) as refused:
        _universe_fields(payload, symbols)
    assert refused.value.code == "ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID"


def test_official_bse_failure_clears_current_snapshot_without_paid_fallback(settings):
    failed = [False]

    def fetch(page, timeout):
        if failed[0]:
            raise TimeoutError("controlled timeout")
        return _official_raw(_official_page(total=1))

    source = OfficialBseDirectoryProvider(page_fetcher=fetch, clock=lambda: NOW)
    owner = _composite(settings, bse=source)
    owner.fetch_directory()
    failed[0] = True
    with pytest.raises(FourBoardDirectoryError) as refused:
        owner.fetch_directory()
    assert refused.value.code == "DIRECTORY_BSE_FETCH_FAILED"
    assert owner._config6_directory is None and owner._config6_bse_snapshot is None
    with owner._config6_read_scope() as observation:
        assert observation[3] is False and observation[4] == refused.value.code


def test_official_bse_original_calendar_admission_retains_four_partition_identity(settings, tmp_path):
    from aq_next.data.trading_calendar import TradingCalendarProducer
    from aq_next.paper_account_config import build_config6_prospective_subject
    from test_config6_calendar_generation import _calendar, _candidate

    owner = _composite(settings, bse=_official_bse())
    directory = owner.fetch_directory()
    producer = TradingCalendarProducer(
        tmp_path, profile_lease=settings._profile_lease, directory_provider=owner,
        fetch=lambda: pytest.fail("Admission fetched calendar"),
        clock=lambda: pytest.fail("Admission sampled clock"),
    )
    calendar = _calendar()
    producer._write_cache(calendar)
    candidate = _candidate(
        calendar_digest=hashlib.sha256(producer.cache_path.read_bytes()).hexdigest(),
        trading_days=calendar.days[:2],
    )
    subject = build_config6_prospective_subject(candidate)
    result = producer.admit_candidate(candidate, subject=subject)
    assert result["state"] == "ADMISSIBLE" and result["code"] is None
    universe = result["source_projection"]["market_universe"]
    assert universe["provider_id"] == OFFICIAL_BSE_PROVIDER_ID
    assert universe["source_identity"] == OFFICIAL_BSE_SOURCE_IDENTITY
    assert universe["point_in_time_claim"] is False
    assert universe["coverage_note"] == directory.coverage_note
    assert {part["partition_id"] for part in universe["partition_coverage"]} == {
        "BSE_A", "SH_MAIN_A", "SH_STAR_A", "SZ_A",
    }
    assert next(part for part in universe["partition_coverage"] if part["partition_id"] == "BSE_A")["provider_id"] == OFFICIAL_BSE_PARTITION_PROVIDER_ID
