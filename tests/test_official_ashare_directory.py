from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path

import pytest

from aq_next.data.official_ashare_directory import (
    COVERAGE_NOTE,
    PROVIDER_ID,
    OfficialAshareDirectoryProvider,
    OfficialDirectoryError,
)


NOW = datetime(2026, 9, 26, 3, 0, tzinfo=timezone.utc)


def _xlsx(rows: list[dict[str, object]], *, columns: list[str] | None = None) -> bytes:
    from openpyxl import Workbook

    headers = columns or ["板块", "A股代码", "A股简称", "A股上市日期", "产品状态", "退市日期"]
    workbook = Workbook()
    sheet = workbook.active
    sheet.append(headers)
    for row in rows:
        sheet.append([row.get(header) for header in headers])
    output = BytesIO()
    workbook.save(output)
    return output.getvalue()


def _shrow(code: str, name: str | None = None, **extra: object) -> dict[str, object]:
    return {
        "A_STOCK_CODE": code,
        "SEC_NAME_CN": name or f"Fixture {code}",
        "LIST_DATE": "1991-04-03",
        "PRODUCT_STATUS": "原始状态未知",
        **extra,
    }


def _szrow(
    code: str,
    *,
    board: str = "主板",
    listing: str = "1991-04-03",
    name: str | None = None,
    delist: str | None = None,
) -> dict[str, object]:
    return {
        "板块": board,
        "A股代码": code,
        "A股简称": name or f"Fixture {code}",
        "A股上市日期": listing,
        "产品状态": "未经解释的原始值",
        "退市日期": delist,
    }


def _provider(
    sh_groups: dict[str, list[dict[str, object]]],
    sz_rows: list[dict[str, object]],
    *,
    page_size: int = 2,
    sh_transform=None,
    xlsx: bytes | None = None,
) -> OfficialAshareDirectoryProvider:
    def fetch(partition_id: str, page: int, requested_size: int, timeout: float):
        assert requested_size == page_size
        assert 0 < timeout <= 4
        rows = sh_groups[partition_id]
        count = (len(rows) + page_size - 1) // page_size
        selected = rows[(page - 1) * page_size:page * page_size]
        payload = {
            "result": selected,
            "pageHelp": {
                "total": len(rows),
                "pageCount": count,
                "pageSize": page_size,
                "pageNo": page,
            },
        }
        return sh_transform(partition_id, page, payload) if sh_transform else payload

    return OfficialAshareDirectoryProvider(
        page_size=page_size,
        clock=lambda: NOW,
        monotonic=lambda: 10.0,
        sh_page_fetcher=fetch,
        sz_xlsx_fetcher=lambda timeout: xlsx if xlsx is not None else _xlsx(sz_rows),
    )


def _valid_inputs():
    return (
        {
            "SH_MAIN_A": [_shrow("600000"), _shrow("600001")],
            "SH_STAR_A": [_shrow("688001"), _shrow("689001")],
        },
        [
            _szrow("000001"),
            _szrow("302001", board="创业板"),
            _szrow("000002", delist="2026-09-26"),
            _szrow("000003", listing="2026-09-27"),
            _szrow("000１２３"),
            _szrow("430047"),
        ],
    )


def test_official_batch_freezes_exchange_membership_separately_from_quotes():
    sh_groups, sz_rows = _valid_inputs()
    directory = _provider(sh_groups, sz_rows, page_size=1).fetch_directory()

    assert directory.complete is True
    assert directory.provider_id == PROVIDER_ID
    assert directory.source_identity == "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY/1"
    assert directory.source_as_of is None
    assert directory.listing_effective_at is None
    assert directory.cross_source_reconciliation == "UNKNOWN"
    assert directory.coverage_note == COVERAGE_NOTE
    assert {row.symbol for row in directory.rows} == {
        "600000.SH", "600001.SH", "688001.SH", "000001.SZ", "302001.SZ"
    }
    assert all(row.last_price is None and row.turnover is None and row.source_as_of is None
               for row in directory.rows)
    assert {row.product_status for row in directory.rows} == {"原始状态未知", "未经解释的原始值"}
    assert [(part.partition_id, part.reported_total, part.retrieved_count)
            for part in directory.partitions] == [
        ("SZ_A", None, 6), ("SH_MAIN_A", 2, 2), ("SH_STAR_A", 2, 2)
    ]
    assert dict(directory.exclusion_reasons) == {
        "DELISTED_ON_OR_BEFORE_OBSERVED_AT": 1,
        "INSTRUMENT_ID_INVALID": 1,
        "NOT_YET_LISTED": 1,
        "SECURITY_TYPE_UNVERIFIED": 2,
    }
    assert sum(part.retrieved_count for part in directory.partitions) == (
        directory.eligible_count + sum(directory.exclusion_reasons and dict(directory.exclusion_reasons).values())
    )


@pytest.mark.parametrize(
    ("transform", "expected"),
    [
        (lambda _part, _page, payload: {**payload, "result": []}, "DIRECTORY_PAGE_COUNT_MISMATCH"),
        (
            lambda part, page, payload: (
                {**payload, "pageHelp": {**payload["pageHelp"], "total": 3,
                                           "pageCount": 3}}
                if part == "SH_MAIN_A" and page == 2 else payload
            ),
            "DIRECTORY_PAGINATION_CHANGED",
        ),
        (
            lambda _part, _page, payload: {**payload, "pageHelp": {
                **payload["pageHelp"], "pageSize": 1.5
            }},
            "DIRECTORY_PAGINATION_INVALID",
        ),
    ],
)
def test_sse_partial_or_unstable_pagination_never_signs_directory(transform, expected):
    sh_groups, sz_rows = _valid_inputs()
    provider = _provider(sh_groups, sz_rows, page_size=1, sh_transform=transform)
    with pytest.raises(OfficialDirectoryError) as failure:
        provider.fetch_directory()
    assert failure.value.code == expected


def test_sse_duplicate_member_and_cross_partition_type_conflict_are_detected():
    sh_groups, sz_rows = _valid_inputs()
    sh_groups["SH_MAIN_A"] = [_shrow("600000"), _shrow("600000")]
    with pytest.raises(OfficialDirectoryError, match="DIRECTORY_DUPLICATE_CONFLICT"):
        _provider(sh_groups, sz_rows, page_size=1).fetch_directory()

    sh_groups, sz_rows = _valid_inputs()
    sh_groups["SH_MAIN_A"] = [_shrow("688002")]
    directory = _provider(sh_groups, sz_rows).fetch_directory()
    main = next(part for part in directory.partitions if part.partition_id == "SH_MAIN_A")
    assert main.eligible_count == 0
    assert dict(main.exclusion_reasons) == {"SECURITY_TYPE_UNVERIFIED": 1}


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (b"not an xlsx", "DIRECTORY_XLSX_INVALID"),
        (_xlsx([_szrow("000001")], columns=["A股代码", "A股简称"]), "DIRECTORY_XLSX_COLUMNS_INVALID"),
    ],
)
def test_sz_export_must_be_a_complete_parseable_required_schema(content, expected):
    sh_groups, sz_rows = _valid_inputs()
    provider = _provider(sh_groups, sz_rows, xlsx=content)
    with pytest.raises(OfficialDirectoryError) as failure:
        provider.fetch_directory()
    assert failure.value.code == expected


def test_any_exchange_partition_failure_aborts_the_complete_batch():
    sh_groups, sz_rows = _valid_inputs()

    def fail_star(partition_id, page, payload):
        if partition_id == "SH_STAR_A":
            raise OfficialDirectoryError("DIRECTORY_SOURCE_UNAVAILABLE", "SH STAR")
        return payload

    with pytest.raises(OfficialDirectoryError) as failure:
        _provider(sh_groups, sz_rows, sh_transform=fail_star).fetch_directory()
    assert failure.value.code == "DIRECTORY_SOURCE_UNAVAILABLE"


def test_bounded_worker_route_preserves_limits_and_reports_exact_source_bytes(monkeypatch):
    import aq_next.data.official_ashare_directory as official

    sh_groups = {
        "SH_MAIN_A": [_shrow("600000"), _shrow("600001")],
        "SH_STAR_A": [_shrow("688001")],
    }
    xlsx_bytes = _xlsx([_szrow("000001")])
    fetch_counts: dict[str, int] = {}

    def fetch_sse(stock_type: str, page: int, page_size: int, timeout: float):
        assert page_size == 1
        assert 0 < timeout <= 0.5
        partition = "SH_MAIN_A" if stock_type == "1" else "SH_STAR_A"
        rows = sh_groups[partition]
        count = len(rows)
        payload = {
            "result": rows[page - 1:page],
            "pageHelp": {"total": count, "pageCount": count,
                         "pageSize": 1, "pageNo": page},
        }
        fetch_counts[partition] = fetch_counts.get(partition, 0) + 1
        official._TRANSPORT_BYTE_COUNTS[partition] = (
            official._TRANSPORT_BYTE_COUNTS.get(partition, 0) + 37
        )
        return payload

    def fetch_sz(timeout: float):
        assert 0 < timeout <= 0.5
        official._TRANSPORT_BYTE_COUNTS["SZ_A"] = len(xlsx_bytes)
        return xlsx_bytes

    monkeypatch.setattr(official, "_fetch_sse_page", fetch_sse)
    monkeypatch.setattr(official, "_fetch_sz_xlsx", fetch_sz)

    def run_worker(command, deadline, environment):
        del deadline, environment
        flag_index = command.index("--aqn-internal-official-ashare-directory-worker")
        return official.worker_main(command[flag_index + 1:])

    provider = OfficialAshareDirectoryProvider(
        page_size=1,
        page_timeout_seconds=0.5,
        deadline_seconds=10,
        clock=lambda: NOW,
        monotonic=lambda: 10.0,
        worker_process_runner=run_worker,
    )
    directory = provider.fetch_directory()
    assert directory.complete is True
    assert fetch_counts == {"SH_MAIN_A": 2, "SH_STAR_A": 1}
    assert provider.last_response_bytes == {
        "SZ_A": len(xlsx_bytes), "SH_MAIN_A": 74, "SH_STAR_A": 37
    }


def test_real_desktop_worker_subprocess_round_trips_four_required_sz_columns(tmp_path):
    import base64
    import json
    import os

    from aq_next.data.sina_minute_worker import _run_worker_process
    import aq_next.data.official_ashare_directory as official

    sh_groups = {
        "SH_MAIN_A": [_shrow("600000")],
        "SH_STAR_A": [_shrow("688001")],
    }
    xlsx_bytes = _xlsx(
        [_szrow("000001")],
        columns=["板块", "A股代码", "A股简称", "A股上市日期"],
    )
    fixture = {
        "sh_groups": sh_groups,
        "xlsx": base64.b64encode(xlsx_bytes).decode("ascii"),
    }
    (tmp_path / "official_fixture.json").write_text(
        json.dumps(fixture, ensure_ascii=False), encoding="utf-8"
    )
    (tmp_path / "sitecustomize.py").write_text(
        """import base64, json
from pathlib import Path
import aq_next.data.official_ashare_directory as directory
fixture = json.loads(Path(__file__).with_name('official_fixture.json').read_text(encoding='utf-8'))
groups = fixture['sh_groups']
def fetch(stock_type, page, page_size, timeout):
    partition = 'SH_MAIN_A' if stock_type == '1' else 'SH_STAR_A'
    rows = groups[partition]
    selected = rows[(page - 1) * page_size:page * page_size]
    payload = {'result': selected, 'pageHelp': {'total': len(rows), 'pageCount': 1, 'pageSize': page_size, 'pageNo': page}}
    raw = json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    directory._TRANSPORT_BYTE_COUNTS[partition] = directory._TRANSPORT_BYTE_COUNTS.get(partition, 0) + len(raw)
    return payload
def fetch_xlsx(timeout):
    raw = base64.b64decode(fixture['xlsx'])
    directory._TRANSPORT_BYTE_COUNTS['SZ_A'] = len(raw)
    return raw
directory._fetch_sse_page = fetch
directory._fetch_sz_xlsx = fetch_xlsx
""",
        encoding="utf-8",
    )

    def run_real_worker(command, deadline, environment):
        child_env = dict(environment)
        child_env["PYTHONPATH"] = str(tmp_path) + os.pathsep + child_env["PYTHONPATH"]
        return _run_worker_process(command, deadline=deadline, environment=child_env)

    provider = OfficialAshareDirectoryProvider(
        page_size=3,
        page_timeout_seconds=0.5,
        deadline_seconds=10,
        clock=lambda: NOW,
        worker_process_runner=run_real_worker,
    )
    directory = provider.fetch_directory()
    assert [row.symbol for row in directory.rows] == ["000001.SZ", "600000.SH", "688001.SH"]
    assert next(row for row in directory.rows if row.symbol == "000001.SZ").product_status is None
    assert provider.last_response_bytes == {
        "SZ_A": len(xlsx_bytes),
        "SH_MAIN_A": len(json.dumps(
            {"result": sh_groups["SH_MAIN_A"],
             "pageHelp": {"total": 1, "pageCount": 1, "pageSize": 3, "pageNo": 1}},
            ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")),
        "SH_STAR_A": len(json.dumps(
            {"result": sh_groups["SH_STAR_A"],
             "pageHelp": {"total": 1, "pageCount": 1, "pageSize": 3, "pageNo": 1}},
            ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")),
    }


def test_official_directory_is_server_issued_and_survives_same_profile_reopen(tmp_path):
    from test_all_market_directory_binding import (
        _initialize, _minimal, _open_bootstrap, _write_profile,
    )
    from aq_next.paper_application import spec_from_account_configuration
    from aq_next.paper_profile import load_paper_profile

    sh_groups, sz_rows = _valid_inputs()
    created = []

    def provider_factory():
        created.append(True)
        return _provider(sh_groups, sz_rows, page_size=1)

    profile = Path(tmp_path) / "official-profile"
    bootstrap, workbench, lease = _open_bootstrap(profile, provider_factory=provider_factory)
    try:
        _initialize(workbench)
        derived = workbench.execute("derive_account_configuration", {"minimal": _minimal()})
        configuration = derived["configuration"]
        assert configuration["catalog_binding"]["provider_id"] == PROVIDER_ID
        assert configuration["catalog_binding"]["source_identity"] == "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY/1"
        assert len(configuration["symbols"]) == 5
        assert len(configuration["catalog_binding"]["partitions"]) == 3
        workbench.execute("configure_account", {
            "command_key": "official-config-1", "configuration": configuration,
        })
        workbench.execute("assemble_account", {"command_key": "official-assemble-1"})
        saved = bootstrap.account_configuration()["configuration"]
        assert saved["symbols"] == configuration["symbols"]
        assert saved["catalog_binding"] == configuration["catalog_binding"]
        spec = spec_from_account_configuration(
            saved,
            model_grant_id=saved["model_grant_id"],
            model_grant_version=saved["model_grant_version"],
            model_account_id=saved["model_account_id"],
            model_name=saved["model_name"],
            model_provider_id=saved["model_provider_id"],
        )
        assert spec.catalog_binding.body() == saved["catalog_binding"]
        _write_profile(profile, spec)
        assert load_paper_profile(lease).catalog_binding.body() == saved["catalog_binding"]
        assert created == [True]
    finally:
        lease.close()

    reopened, reopened_workbench, reopened_lease = _open_bootstrap(
        profile, provider_factory=lambda: pytest.fail("saved account must not refetch directory")
    )
    try:
        reopened_binding = reopened.account_configuration()["configuration"]["catalog_binding"]
        assert reopened_binding == configuration["catalog_binding"]
        assert load_paper_profile(reopened_lease).catalog_binding.body() == reopened_binding
        assert created == [True]
    finally:
        reopened_lease.close()
