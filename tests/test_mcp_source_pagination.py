import hashlib
from pathlib import Path

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.mcp_workbench import McpDataWorkbench


FIXED_CREATED_AT = "2026-10-19T00:00:00Z"


def _source(index: int, *, created_at: str = FIXED_CREATED_AT) -> dict:
    source_id = f"mcp-src-{index:032x}"
    result = f"controlled-result-{index}"
    return {
        "schema": "AQN-MCP-RESEARCH-SOURCE/1",
        "source_id": source_id,
        "server_id": "fixture",
        "tool_name": "read_fixture",
        "arguments": {"index": index},
        "result": result,
        "result_digest": hashlib.sha256(result.encode("utf-8")).hexdigest(),
        "result_bytes": len(result.encode("utf-8")),
        "truncated": False,
        "created_at": created_at,
        "unverified": True,
        "paper_data_eligible": False,
        "execution_authority": False,
    }


@pytest.fixture
def leased_workbench(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    service = McpDataWorkbench(profile, lease)
    try:
        yield service, profile, lease
    finally:
        lease.close()


def test_keyset_pages_include_more_than_256_sources_and_keep_tied_order(leased_workbench):
    service, _profile, _lease = leased_workbench
    for index in range(257):
        service._source_store.put(_source(index))

    pages = []
    request = {"limit": 37}
    while True:
        response = service.execute("mcp_list_sources", request)
        assert response["paper_data_eligible"] is False
        pages.append(response["sources"])
        cursor = response["next_cursor"]
        if cursor is None:
            break
        request = {"limit": 37, "cursor": cursor}

    actual = [item["source_id"] for page in pages for item in page]
    expected = [f"mcp-src-{index:032x}" for index in reversed(range(257))]
    assert actual == expected
    assert len(actual) == len(set(actual)) == 257
    assert all(len(page) == 37 for page in pages[:-1])
    assert len(pages[-1]) == 35
    assert service._source_store.list(limit=37) == tuple(pages[0])

    first_id = actual[0]
    detail = service.execute("mcp_get_source", {"source_id": first_id})["source"]
    assert detail == _source(256)


@pytest.mark.parametrize("limit", [0, 257, True])
def test_page_limit_must_be_an_integer_within_the_page_bound(leased_workbench, limit):
    service, _profile, _lease = leased_workbench
    with pytest.raises(ValueError, match="MCP_SOURCE_LIMIT_INVALID"):
        service.execute("mcp_list_sources", {"limit": limit})


def test_cursor_is_profile_bound_and_malformed_cursors_fail_closed(leased_workbench, tmp_path):
    service, _profile, _lease = leased_workbench
    service._source_store.put(_source(1))
    first_page = service.execute("mcp_list_sources", {"limit": 1})
    cursor = first_page["next_cursor"]
    assert cursor is None  # One source has no continuation cursor.

    for index in range(2, 5):
        service._source_store.put(_source(index))
    cursor = service.execute("mcp_list_sources", {"limit": 2})["next_cursor"]
    assert isinstance(cursor, str)
    with pytest.raises(ValueError, match="MCP_SOURCE_CURSOR_INVALID"):
        service.execute("mcp_list_sources", {"limit": 2, "cursor": "%%%"})

    other_profile = tmp_path / "other-profile"
    other_profile.mkdir()
    other_lease = ProfileLease.acquire(other_profile)
    try:
        other = McpDataWorkbench(other_profile, other_lease)
        assert other.execute("mcp_list_sources", {"limit": 2})["sources"] == []
        with pytest.raises(ValueError, match="MCP_SOURCE_CURSOR_INVALID"):
            other.execute("mcp_list_sources", {"limit": 2, "cursor": cursor})
    finally:
        other_lease.close()


def test_list_sources_rejects_unrecognized_request_fields(leased_workbench):
    service, _profile, _lease = leased_workbench
    with pytest.raises(ValueError, match="MCP_REQUEST_INVALID"):
        service.execute("mcp_list_sources", {"limit": 10, "offset": 1})
