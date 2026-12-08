"""Controlled HTTP/archive checks only; no live source, account or model."""

from datetime import datetime, timezone
from http.client import IncompleteRead
import json
from urllib.error import URLError

import pytest

from aq_next.data.eastmoney_content_observation import (
    CONTRACT_ID, ContentObservationError, PublicContentObservationAcquirer,
)
from aq_next.data.equity_disclosures import DisclosureCoverageError, SnapshotDisclosureEvidenceArchive
from aq_next.data.snapshots import SnapshotStore


_NOW = datetime(2026, 11, 5, 3, 42, tzinfo=timezone.utc)


def _archive(profile, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(profile)
    return SnapshotDisclosureEvidenceArchive(
        SnapshotStore(profile / "imports", profile_lease=lease), provider_contract_id=CONTRACT_ID,
    )


class _Response:
    status = 200

    def __init__(self, raw, url, *, final_url=None, length=None):
        self.raw = raw
        self.url = final_url or url
        self.offset = 0
        self.headers = {"Content-Type": "text/javascript;charset=UTF-8",
                        "Content-Length": str(len(raw)) if length is None else length}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def geturl(self):
        return self.url

    def read(self, size):
        raw = self.raw[self.offset:self.offset + size]
        self.offset += len(raw)
        return raw


def _news():
    body = {"code": 0, "msg": "OK", "bizCode": "", "hitsTotal": 198,
            "result": {"cmsArticleWebOld": [{
                "date": "2026-11-01 18:40:00", "code": "202611010000000001",
                "title": "Synthetic <em>600000</em>", "content": "Synthetic excerpt only",
                "mediaName": "CONTROLLED", "image": "",
                "url": "http://finance.eastmoney.com/a/202611010000000001.html",
            }]}}
    return ("aqnPublic(" + json.dumps(body, ensure_ascii=False) + ");").encode()


def test_cold_observer_reuses_original_artifacts_and_preserves_unknown(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "controlled-public-content"
    archive = _archive(profile, isolated_profile_lease_factory)
    calls = []

    def wire(request, *, timeout):
        calls.append((request.full_url, timeout))
        assert request.get_header("Authorization") is None
        assert request.get_header("Cookie") is None
        return _Response(_news(), request.full_url)

    owner = PublicContentObservationAcquirer(archive, _opener=wire, _clock=lambda: _NOW)
    reference = owner.acquire_news("CN.SH.600000", page_size=1)
    envelope = owner.read_observation(reference)
    assert len(calls) == 1
    assert envelope["failure_code"] is None
    assert envelope["request_started_at"] == envelope["response_received_at"] == _NOW.isoformat()
    assert archive.read_artifact(envelope["response_ref"], envelope["response_sha256"]) == _news()
    parsed = envelope["parsed_observation"]
    assert parsed["reported_total"] == 198 and parsed["received_count"] == 1
    assert parsed["observed_at"] == _NOW.isoformat()
    assert parsed["qualification"] == envelope["qualification"] == "UNQUALIFIED_OBSERVATION"
    assert all(parsed[key] == envelope[key] == "UNKNOWN"
               for key in ("source_rights", "coverage", "historical_pit"))

    def forbidden_network(*_args, **_kwargs):
        raise AssertionError("cold artifact read must not fetch the source")

    cold = PublicContentObservationAcquirer(archive, _opener=forbidden_network)
    assert cold.read_observation(reference) == envelope
    assert not list((profile / "imports" / "disclosures" / "receipts").glob("*.json"))
    with pytest.raises(DisclosureCoverageError) as refused:
        archive.read_evidence(reference)
    assert refused.value.code == "SOURCE_EVIDENCE_UNAVAILABLE"


def test_parser_failure_and_network_failure_remain_distinct_observations(tmp_path, isolated_profile_lease_factory):
    archive = _archive(tmp_path / "controlled-failures", isolated_profile_lease_factory)
    calls = []
    raw = b"<html>controlled upstream failure</html>"

    def html(request, *, timeout):
        calls.append(request.full_url)
        return _Response(raw, request.full_url)

    owner = PublicContentObservationAcquirer(archive, _opener=html, _clock=lambda: _NOW)
    failed = owner.read_observation(owner.acquire_news("CN.BJ.920992"))
    assert failed["failure_code"] is not None and failed["parsed_observation"] is None
    assert archive.read_artifact(failed["response_ref"], failed["response_sha256"]) == raw
    assert len(calls) == 1

    def unavailable(request, *, timeout):
        calls.append(request.full_url)
        raise URLError("controlled private diagnostic must not be copied to observation")

    owner = PublicContentObservationAcquirer(archive, _opener=unavailable, _clock=lambda: _NOW)
    network = owner.read_observation(owner.acquire_news("CN.BJ.920992"))
    assert network["failure_code"] == "PUBLIC_CONTENT_NETWORK_FAILURE"
    assert network["response_ref"] is network["response_sha256"] is None
    assert network["parsed_observation"] is None
    assert "private diagnostic" not in json.dumps(network)
    assert len(calls) == 2


@pytest.mark.parametrize("variant,expected", [
    ("redirect", "PUBLIC_CONTENT_REQUEST_IDENTITY_CHANGED"),
    ("oversize", "PUBLIC_CONTENT_RESPONSE_TOO_LARGE"),
    ("short", "PUBLIC_CONTENT_INCOMPLETE_RESPONSE"),
])
def test_transport_refusals_are_archived_without_retry(tmp_path, isolated_profile_lease_factory, variant, expected):
    archive = _archive(tmp_path / variant, isolated_profile_lease_factory)
    calls = []

    def wire(request, *, timeout):
        calls.append(request.full_url)
        return _Response(_news(), request.full_url,
                         final_url="https://example.invalid/" if variant == "redirect" else None,
                         length="999999" if variant == "oversize" else
                         str(len(_news()) + 1) if variant == "short" else None)

    owner = PublicContentObservationAcquirer(archive, _opener=wire, _clock=lambda: _NOW)
    result = owner.read_observation(owner.acquire_news("CN.SH.600000"))
    assert result["failure_code"] == expected and result["parsed_observation"] is None
    assert result["qualification"] == "UNQUALIFIED_OBSERVATION"
    assert len(calls) == 1


def test_bad_query_is_refused_before_http_or_archive_write(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "controlled-input"
    archive = _archive(profile, isolated_profile_lease_factory)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("invalid input must not reach the network")

    owner = PublicContentObservationAcquirer(archive, _opener=forbidden)
    with pytest.raises(ContentObservationError, match="PUBLIC_CONTENT_PAGE_INVALID"):
        owner.acquire_news("CN.SH.600000", page_number=True)
    with pytest.raises(ContentObservationError, match="PUBLIC_CONTENT_WINDOW_INVALID"):
        owner.acquire_announcements("CN.SH.600000", start_day="2026-11-05", end_day="2026-10-01")
    assert not list((profile / "imports" / "disclosures" / "artifacts").glob("**/*"))


def test_http_chunk_truncation_is_retained_as_failure_without_retry(tmp_path, isolated_profile_lease_factory):
    archive = _archive(tmp_path / "controlled-chunk-failure", isolated_profile_lease_factory)
    calls = []

    class Truncated(_Response):
        def read(self, size):
            raise IncompleteRead(b"controlled incomplete prefix")

    def wire(request, *, timeout):
        calls.append(request.full_url)
        return Truncated(_news(), request.full_url)

    owner = PublicContentObservationAcquirer(archive, _opener=wire, _clock=lambda: _NOW)
    result = owner.read_observation(owner.acquire_news("CN.SH.600000"))
    assert len(calls) == 1 and result["http_status"] == 200
    assert result["failure_code"] == "PUBLIC_CONTENT_NETWORK_FAILURE"
    assert result["response_ref"] is None and result["parsed_observation"] is None
    assert result["coverage"] == result["source_rights"] == "UNKNOWN"
