"""Free CNINFO announcements -> personal NEWS evidence, and honest failure states.

The fixture body is the verbatim, unmodified response of

    POST https://www.cninfo.com.cn/new/hisAnnouncement/query

captured at 2026-12-02T01:13:22+08:00 for 002023 (orgId ``gssz0002023``) over
2026-10-01~2026-11-30 (4082 bytes, six real announcements).  These tests prove
that this real payload becomes NEW evidence rows with title/date/id, that an
unreachable source is reported as a failure instead of an empty result, and
that "no announcement" and "source broken" never collapse into one state.
"""
import json
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import aq_next.data.cninfo_disclosure_adapter as cninfo
from aq_next.data.equity_disclosures import DisclosureCoverageError, DisclosureCoverageRequest
from test_disclosure_source_archive import _FakeCNInfoPublicSource
from test_personal_research_source import personal_source  # noqa: F401  (shared fixture)

CAPTURED_AT = "2026-12-02T01:13:22+08:00"
FIXTURE = (Path(__file__).parent / "fixtures"
           / "cninfo_notices_002023_20261001_20261130.json")
REAL_BODY = FIXTURE.read_bytes()
REAL_TITLES = (
    "第九届董事会第十次会议决议公告",
    "2026年三季度报告",
    "关于出售飞机资产的公告",
    "关于股份回购期限届满暨回购完成的公告",
    "关于回购股份比例达到1%暨回购进展情况的公告",
    "关于回购股份的进展公告",
)


class _ObservedAt(datetime):
    """Pin the acquirer's observation clock to the real capture moment."""

    @classmethod
    def now(cls, tz=None):
        value = datetime.fromisoformat(CAPTURED_AT)
        return value if tz is None else value.astimezone(tz)


def _same_instant(left: str, right: str) -> bool:
    """The aquirer records UTC; equality is about the instant, not the offset."""
    return datetime.fromisoformat(left) == datetime.fromisoformat(right)


def _request(*, start="2026-10-09T00:00:00+08:00",
             end="2026-10-31T00:00:00+08:00") -> DisclosureCoverageRequest:
    return DisclosureCoverageRequest(
        instrument_id="CN.SZ.002023",
        issuer_ref="gssz0002023",  # live orgId observed via topSearch for 002023
        knowledge_cutoff=CAPTURED_AT,
        scope_ref="scope:cninfo-public-observation:002023",
        start_at=start,
        end_at=end,
        document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
    )


def _source(body=None, *, failed_pages=()) -> _FakeCNInfoPublicSource:
    page = json.loads(REAL_BODY) if body is None else body
    source = _FakeCNInfoPublicSource({1: page}, failed_pages=failed_pages)
    # The fake landing page declares 600519/gssh0600519/sse; rewrite the issuer
    # id first (it embeds the code) so the rows and the landing page agree.
    source.landing = (
        source.landing.replace(b"gssh0600519", b"gssz0002023")
        .replace(b"600519", b"002023")
        .replace(b'"sse"', b'"szse"')
    )
    return source


def test_real_cninfo_response_becomes_evidence_rows_with_title_date_and_id(personal_source, monkeypatch):
    case = personal_source
    monkeypatch.setattr(cninfo, "datetime", _ObservedAt)
    service = case.resources.cninfo_public_notices
    result = cninfo.CNInfoPublicObservationAcquirer(
        service._archive, _opener=_source(),
    ).query_notices(_request())

    assert result["schema_id"] == "AQN-CNINFO-PUBLIC-NOTICE-QUERY/1"
    assert result["provider_id"] == "CNINFO"
    assert result["upstream"] == "https://www.cninfo.com.cn/new/hisAnnouncement/query"
    # The live source answers totalAnnouncement=6 with totalpages=0.  The
    # acquirer keeps that unavailable page count as an anomaly (adapter
    # comment at cninfo_disclosure_adapter.py:837-844) instead of pretending
    # the pagination was fully described, so the metadata is a partial, not a
    # clean, observation.  Rows are still complete and usable.
    assert result["data_status"] == "PARTIAL_OBSERVATION"
    assert "PAGINATION_TOTAL_PAGES_UNAVAILABLE" in result["anomalies"]
    assert result["page_errors"] == []
    assert result["attempt_status"] == "RESPONSE_RECEIVED"
    assert result["reported_total"] == 6 and result["row_count"] == 6
    assert _same_instant(result["observed_at"], CAPTURED_AT)
    assert result["clock_basis"] == "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
    # An observation never authorizes a model or an order by itself.
    assert result["model_input_authorized"] is False
    assert result["execution_authorized"] is False
    assert result["coverage_status"] == "UNKNOWN"

    rows = result["records"]
    assert tuple(row["title"] for row in rows) == REAL_TITLES
    assert {row["document_id"] for row in rows} == {
        "1225644469", "1225644467", "1225644466",
        "1225624467", "1225608661", "1225598790",
    }
    for row in rows:
        assert row["source_security_code"] == "002023"
        assert row["source_issuer_id"] == "gssz0002023"
        assert row["document_url"].startswith("https://static.cninfo.com.cn/finalpage/")
        assert row["published_at"] is not None
        published = datetime.fromisoformat(row["published_at"])
        assert published.tzinfo is not None
        assert published <= datetime.fromisoformat(CAPTURED_AT)
        assert _same_instant(row["observed_at"], CAPTURED_AT)
        assert row["issues"] == [] and row["missing_fields"] == []

    # Every real row keeps a durable trace back to the archived source bytes:
    # the receipt re-opens the raw response, and the row names that response.
    payload = service._archive.read_unqualified_source_attempt(result["receipt_ref"])
    captured = [capture for capture in payload["captures"]
                if capture["role"] == "ANNOUNCEMENT_PAGE"]
    assert len(captured) == 1
    assert {row["response_ref"] for row in rows} == {captured[0]["response_ref"]}
    assert all(len(row["response_sha256"]) == 64 for row in rows)
    assert rows[0]["response_sha256"] == captured[0]["response_sha256"]


def test_unreachable_source_is_a_failure_not_an_empty_result(personal_source, monkeypatch):
    case = personal_source
    monkeypatch.setattr(cninfo, "datetime", _ObservedAt)
    service = case.resources.cninfo_public_notices
    acquirer = cninfo.CNInfoPublicObservationAcquirer(
        service._archive, _opener=_source(failed_pages=(1,)),
    )
    result = acquirer.query_notices(_request())

    # A dead source is UNAVAILABLE with no rows and no total: it must never be
    # presented as "this stock had no announcement in the window".
    assert result["data_status"] == "UNAVAILABLE"
    assert result["data_status"] != "EMPTY_OBSERVATION"
    assert result["attempt_status"] != "RESPONSE_RECEIVED"
    assert result["row_count"] == 0 and result["records"] == []
    assert result["reported_total"] is None
    assert result["coverage_status"] == "UNKNOWN"
    assert "NETWORK_FAILURE" in result["anomalies"]
    assert result["page_errors"]
    # Even a failure keeps the capture moment and the source identity on record.
    assert _same_instant(result["observed_at"], CAPTURED_AT)
    assert result["upstream"] == "https://www.cninfo.com.cn/new/hisAnnouncement/query"
    assert result["model_input_authorized"] is False
    assert result["execution_authorized"] is False


def test_empty_observation_is_not_numbered_as_a_broken_source(personal_source, monkeypatch):
    case = personal_source
    monkeypatch.setattr(cninfo, "datetime", _ObservedAt)
    service = case.resources.cninfo_public_notices
    empty_page = {
        "totalAnnouncement": 0, "totalpages": 0, "hasMore": False,
        "announcements": [], "categoryList": [],
    }
    result = cninfo.CNInfoPublicObservationAcquirer(
        service._archive, _opener=_source(empty_page),
    ).query_notices(_request())

    assert result["data_status"] == "EMPTY_OBSERVATION"
    assert result["attempt_status"] == "RESPONSE_RECEIVED"
    assert result["pagination_observation"] == "CLOSED_AS_OBSERVED"
    assert result["reported_total"] == 0 and result["row_count"] == 0
    assert result["records"] == []
    # "No announcement in this window" is still not NO_EVENT coverage, and the
    # observation keeps the capture time so a reader can tell which day it used.
    assert result["coverage_status"] == "UNKNOWN"
    assert datetime.fromisoformat(result["observed_at"]) == datetime.fromisoformat(CAPTURED_AT)
    assert result["model_input_authorized"] is False

    broken = cninfo.CNInfoPublicObservationAcquirer(
        service._archive, _opener=_source(failed_pages=(1,)),
    ).query_notices(_request())
    assert broken["data_status"] == "UNAVAILABLE"
    assert broken["data_status"] != result["data_status"]
    assert broken["observed_at"] == result["observed_at"]


def test_sufficiency_stays_insufficient_until_documents_are_observed(personal_source, monkeypatch):
    import aq_next.data.cninfo_public_documents as documents

    case = personal_source
    monkeypatch.setattr(cninfo, "datetime", _ObservedAt)
    monkeypatch.setattr(documents, "datetime", _ObservedAt)
    service = case.resources.cninfo_public_notices
    request = _request()
    notice = cninfo.CNInfoPublicObservationAcquirer(
        service._archive, _opener=_source(),
    ).query_notices(request)
    rows = notice["records"]
    page_facts = ({
        "page_number": 1,
        "reported_total": notice["reported_total"],
        "total_pages": 0,
        "has_more": False,
        "document_ids": [row["document_id"] for row in rows],
    },)
    empty_documents = {
        "observations": [], "scanned_receipts": 0, "scan_limit_reached": False,
        "excluded_after_cutoff": 0, "selection": "NOT_AVAILABLE",
    }
    observation = documents.assess_personal_request_observation(
        notice, empty_documents, instrument_id=request.instrument_id,
        knowledge_cutoff=request.knowledge_cutoff, page_facts=page_facts,
    )
    assert observation["task_sufficiency"] == "INSUFFICIENT"
    assert observation["status"] != "EMPTY_OBSERVATION"
    reasons = set(observation.get("reason_codes") or ())
    # Metadata arrived, so the source itself is not blamed; the missing PDF
    # text is, and the label still says requests were observed.
    assert "DOCUMENT_ID_MISSING" in reasons or "REQUIRED_DOCUMENT_TEXT_MISSING" in reasons
    assert "METADATA_REQUEST_FAILED" not in reasons
