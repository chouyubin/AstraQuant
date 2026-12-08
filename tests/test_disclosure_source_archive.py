from __future__ import annotations

import base64
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import parse_qsl
import urllib.error

import pytest

from aq_next.data.cninfo_disclosure_adapter import (
    CNInfoDisclosureAdapter,
    CNInfoPage,
    CNInfoPublicObservationAcquirer,
    CNInfoTransportBatch,
)
from aq_next.data.equity_disclosures import (
    REQUIRED_LOCAL_USES,
    DisclosureCoverageError,
    DisclosureCoverageRequest,
    DisclosureEvidenceReceipt,
    DisclosureProviderContract,
    EquityDisclosureProviderRegistry,
    SnapshotDisclosureEvidenceArchive,
    result_digest_for,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.persistence.import_views import ImportViewIndex
from aq_next.persistence.ledger import ClockReading


_CONTRACT_ID = "CNINFO-SYNTHETIC-ARCHIVE-TEST/1"
_CLOCK_ORIGIN = "SYNTHETIC_CONTROLLED_TEST_CLOCK"
_CUTOFF = "2026-10-04T09:00:00+08:00"
_SOURCE_AS_OF = "2026-10-04T08:59:59+08:00"
_BODY_TEXT = "Controlled fixture only; this is not CNINFO source content."

_REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_B64 = (
    "eyJjbGFzc2lmaWVkQW5ub3VuY2VtZW50cyI6bnVsbCwidG90YWxTZWN1cml0aWVzIjowLCJ0b3RhbEFubm91bmNlbWVudCI6"
    "NiwidG90YWxSZWNvcmROdW0iOjYsImFubm91bmNlbWVudHMiOlt7ImlkIjpudWxsLCJzZWNDb2RlIjoiNjAwNTE5Iiwic2Vj"
    "TmFtZSI6Iui0teW3nuiMheWPsCIsIm9yZ0lkIjoiZ3NzaDA2MDA1MTkiLCJhbm5vdW5jZW1lbnRJZCI6IjEyMjU0NzU4Njgi"
    "LCJhbm5vdW5jZW1lbnRUaXRsZSI6Iui0teW3nuiMheWPsDIwMjblubTljYrlubTluqbmiqXlkYoiLCJhbm5vdW5jZW1lbnRU"
    "aW1lIjoxNzg2NzIzMjAwMDAwLCJhZGp1bmN0VXJsIjoiZmluYWxwYWdlLzIwMjYtMDgtMTUvMTIyNTQ3NTg2OC5QREYiLCJh"
    "ZGp1bmN0U2l6ZSI6ODE0LCJhZGp1bmN0VHlwZSI6IlBERiIsInN0b3JhZ2VUaW1lIjpudWxsLCJjb2x1bW5JZCI6IjI1MDQw"
    "MXx8MjUxMzAyIiwicGFnZUNvbHVtbiI6IlNIWkIiLCJhbm5vdW5jZW1lbnRUeXBlIjoiMDEwMTA1MDN8fDAxMDExM3x8MDEw"
    "MzAzIiwiYXNzb2NpYXRlQW5ub3VuY2VtZW50IjpudWxsLCJpbXBvcnRhbnQiOm51bGwsImJhdGNoTnVtIjpudWxsLCJhbm5v"
    "dW5jZW1lbnRDb250ZW50IjoiIiwib3JnTmFtZSI6bnVsbCwidGlsZVNlY05hbWUiOiLotLXlt57ojIXlj7AiLCJzaG9ydFRp"
    "dGxlIjoi6LS15bee6IyF5Y+wMjAyNuW5tOWNiuW5tOW6puaKpeWRiiIsImFubm91bmNlbWVudFR5cGVOYW1lIjpudWxsLCJz"
    "ZWNOYW1lTGlzdCI6bnVsbH0seyJpZCI6bnVsbCwic2VjQ29kZSI6IjYwMDUxOSIsInNlY05hbWUiOiLotLXlt57ojIXlj7Ai"
    "LCJvcmdJZCI6Imdzc2gwNjAwNTE5IiwiYW5ub3VuY2VtZW50SWQiOiIxMjI1NDc1ODY0IiwiYW5ub3VuY2VtZW50VGl0bGUi"
    "OiLotLXlt57ojIXlj7DlhbPkuo7kvJrorqHmlL/nrZblj5jmm7TnmoTlhazlkYoiLCJhbm5vdW5jZW1lbnRUaW1lIjoxNzg2"
    "NzIzMjAwMDAwLCJhZGp1bmN0VXJsIjoiZmluYWxwYWdlLzIwMjYtMDgtMTUvMTIyNTQ3NTg2NC5QREYiLCJhZGp1bmN0U2l6"
    "ZSI6OTUsImFkanVuY3RUeXBlIjoiUERGIiwic3RvcmFnZVRpbWUiOm51bGwsImNvbHVtbklkIjoiMjUwNDAxfHwyNTEzMDIi"
    "LCJwYWdlQ29sdW1uIjoiU0haQiIsImFubm91bmNlbWVudFR5cGUiOiIwMTAxMDUwM3x8MDEwMTEzfHwwMTIzMDUiLCJhc3Nv"
    "Y2lhdGVBbm5vdW5jZW1lbnQiOm51bGwsImltcG9ydGFudCI6bnVsbCwiYmF0Y2hOdW0iOm51bGwsImFubm91bmNlbWVudENv"
    "bnRlbnQiOiIiLCJvcmdOYW1lIjpudWxsLCJ0aWxlU2VjTmFtZSI6Iui0teW3nuiMheWPsCIsInNob3J0VGl0bGUiOiLotLXl"
    "t57ojIXlj7DlhbPkuo7kvJrorqHmlL/nrZblj5jmm7TnmoTlhazlkYoiLCJhbm5vdW5jZW1lbnRUeXBlTmFtZSI6bnVsbCwi"
    "c2VjTmFtZUxpc3QiOm51bGx9LHsiaWQiOm51bGwsInNlY0NvZGUiOiI2MDA1MTkiLCJzZWNOYW1lIjoi6LS15bee6IyF5Y+w"
    "Iiwib3JnSWQiOiJnc3NoMDYwMDUxOSIsImFubm91bmNlbWVudElkIjoiMTIyNTQ3NTg2MyIsImFubm91bmNlbWVudFRpdGxl"
    "Ijoi6LS15bee6IyF5Y+w5YWz5LqO6LS15bee6IyF5Y+w6ZuG5Zui6LSi5Yqh5pyJ6ZmQ5YWs5Y+455qE6aOO6Zmp6K+E5Lyw"
    "5oql5ZGKIiwiYW5ub3VuY2VtZW50VGltZSI6MTc4NjcyMzIwMDAwMCwiYWRqdW5jdFVybCI6ImZpbmFscGFnZS8yMDI2LTA4"
    "LTE1LzEyMjU0NzU4NjMuUERGIiwiYWRqdW5jdFNpemUiOjEzNCwiYWRqdW5jdFR5cGUiOiJQREYiLCJzdG9yYWdlVGltZSI6"
    "bnVsbCwiY29sdW1uSWQiOiIyNTA0MDF8fDI1MTMwMiIsInBhZ2VDb2x1bW4iOiJTSFpCIiwiYW5ub3VuY2VtZW50VHlwZSI6"
    "IjAxMDEwNTAzfHwwMTAxMTN8fDAxMjM5OSIsImFzc29jaWF0ZUFubm91bmNlbWVudCI6bnVsbCwiaW1wb3J0YW50IjpudWxs"
    "LCJiYXRjaE51bSI6bnVsbCwiYW5ub3VuY2VtZW50Q29udGVudCI6IiIsIm9yZ05hbWUiOm51bGwsInRpbGVTZWNOYW1lIjoi"
    "6LS15bee6IyF5Y+wIiwic2hvcnRUaXRsZSI6Iui0teW3nuiMheWPsOWFs+S6jui0teW3nuiMheWPsOmbhuWboui0ouWKoeac"
    "iemZkOWFrOWPuOeahOmjjumZqeivhOS8sOaKpeWRiiIsImFubm91bmNlbWVudFR5cGVOYW1lIjpudWxsLCJzZWNOYW1lTGlz"
    "dCI6bnVsbH0seyJpZCI6bnVsbCwic2VjQ29kZSI6IjYwMDUxOSIsInNlY05hbWUiOiLotLXlt57ojIXlj7AiLCJvcmdJZCI6"
    "Imdzc2gwNjAwNTE5IiwiYW5ub3VuY2VtZW50SWQiOiIxMjI1NDc1ODYyIiwiYW5ub3VuY2VtZW50VGl0bGUiOiLotLXlt57o"
    "jIXlj7DnrKzkupTlsYrokaPkuovkvJoyMDI25bm05bqm56ys5LiJ5qyh5Lya6K6u5Yaz6K6u5YWs5ZGKIiwiYW5ub3VuY2Vt"
    "ZW50VGltZSI6MTc4NjcyMzIwMDAwMCwiYWRqdW5jdFVybCI6ImZpbmFscGFnZS8yMDI2LTA4LTE1LzEyMjU0NzU4NjIuUERG"
    "IiwiYWRqdW5jdFNpemUiOjExNCwiYWRqdW5jdFR5cGUiOiJQREYiLCJzdG9yYWdlVGltZSI6bnVsbCwiY29sdW1uSWQiOiIy"
    "NTA0MDF8fDI1MTMwMiIsInBhZ2VDb2x1bW4iOiJTSFpCIiwiYW5ub3VuY2VtZW50VHlwZSI6IjAxMDEwNTAzfHwwMTAxMTN8"
    "fDAxMjM5OTAxIiwiYXNzb2NpYXRlQW5ub3VuY2VtZW50IjpudWxsLCJpbXBvcnRhbnQiOm51bGwsImJhdGNoTnVtIjpudWxs"
    "LCJhbm5vdW5jZW1lbnRDb250ZW50IjoiIiwib3JnTmFtZSI6bnVsbCwidGlsZVNlY05hbWUiOiLotLXlt57ojIXlj7AiLCJz"
    "aG9ydFRpdGxlIjoi6LS15bee6IyF5Y+w56ys5LqU5bGK6JGj5LqL5LyaMjAyNuW5tOW6puesrOS4ieasoeS8muiuruWGs+iu"
    "ruWFrOWRiiIsImFubm91bmNlbWVudFR5cGVOYW1lIjpudWxsLCJzZWNOYW1lTGlzdCI6bnVsbH0seyJpZCI6bnVsbCwic2Vj"
    "Q29kZSI6IjYwMDUxOSIsInNlY05hbWUiOiLotLXlt57ojIXlj7AiLCJvcmdJZCI6Imdzc2gwNjAwNTE5IiwiYW5ub3VuY2Vt"
    "ZW50SWQiOiIxMjI1NDc1ODYwIiwiYW5ub3VuY2VtZW50VGl0bGUiOiLotLXlt57ojIXlj7AyMDI25bm05Y2K5bm05bqm5oql"
    "5ZGK5pGY6KaBIiwiYW5ub3VuY2VtZW50VGltZSI6MTc4NjcyMzIwMDAwMCwiYWRqdW5jdFVybCI6ImZpbmFscGFnZS8yMDI2"
    "LTA4LTE1LzEyMjU0NzU4NjAuUERGIiwiYWRqdW5jdFNpemUiOjE0NSwiYWRqdW5jdFR5cGUiOiJQREYiLCJzdG9yYWdlVGlt"
    "ZSI6bnVsbCwiY29sdW1uSWQiOiIyNTA0MDF8fDI1MTMwMiIsInBhZ2VDb2x1bW4iOiJTSFpCIiwiYW5ub3VuY2VtZW50VHlw"
    "ZSI6IjAxMDEwNTAzfHwwMTAxMTN8fDAxMDMwMyIsImFzc29jaWF0ZUFubm91bmNlbWVudCI6bnVsbCwiaW1wb3J0YW50Ijpu"
    "dWxsLCJiYXRjaE51bSI6bnVsbCwiYW5ub3VuY2VtZW50Q29udGVudCI6IiIsIm9yZ05hbWUiOm51bGwsInRpbGVTZWNOYW1l"
    "Ijoi6LS15bee6IyF5Y+wIiwic2hvcnRUaXRsZSI6Iui0teW3nuiMheWPsDIwMjblubTljYrlubTluqbmiqXlkYrmkZjopoEi"
    "LCJhbm5vdW5jZW1lbnRUeXBlTmFtZSI6bnVsbCwic2VjTmFtZUxpc3QiOm51bGx9LHsiaWQiOm51bGwsInNlY0NvZGUiOiI2"
    "MDA1MTkiLCJzZWNOYW1lIjoi6LS15bee6IyF5Y+wIiwib3JnSWQiOiJnc3NoMDYwMDUxOSIsImFubm91bmNlbWVudElkIjoi"
    "MTIyNTQ3NTg1NiIsImFubm91bmNlbWVudFRpdGxlIjoi6LS15bee6IyF5Y+w5YWz5LqO5Y+s5byAMjAyNuW5tOWNiuW5tOW6"
    "puS4mue7qeivtOaYjuS8mueahOWFrOWRiiIsImFubm91bmNlbWVudFRpbWUiOjE3ODY3MjMyMDAwMDAsImFkanVuY3RVcmwi"
    "OiJmaW5hbHBhZ2UvMjAyNi0wOC0xNS8xMjI1NDc1ODU2LlBERiIsImFkanVuY3RTaXplIjoxMTgsImFkanVuY3RUeXBlIjoi"
    "UERGIiwic3RvcmFnZVRpbWUiOm51bGwsImNvbHVtbklkIjoiMjUwNDAxfHwyNTEzMDIiLCJwYWdlQ29sdW1uIjoiU0haQiIs"
    "ImFubm91bmNlbWVudFR5cGUiOiIwMTAxMDUwM3x8MDEwMTEzfHwwMTIzOTkiLCJhc3NvY2lhdGVBbm5vdW5jZW1lbnQiOm51"
    "bGwsImltcG9ydGFudCI6bnVsbCwiYmF0Y2hOdW0iOm51bGwsImFubm91bmNlbWVudENvbnRlbnQiOiIiLCJvcmdOYW1lIjpu"
    "dWxsLCJ0aWxlU2VjTmFtZSI6Iui0teW3nuiMheWPsCIsInNob3J0VGl0bGUiOiLotLXlt57ojIXlj7DlhbPkuo7lj6zlvIAy"
    "MDI25bm05Y2K5bm05bqm5Lia57up6K+05piO5Lya55qE5YWs5ZGKIiwiYW5ub3VuY2VtZW50VHlwZU5hbWUiOm51bGwsInNl"
    "Y05hbWVMaXN0IjpudWxsfV0sImNhdGVnb3J5TGlzdCI6bnVsbCwiaGFzTW9yZSI6ZmFsc2UsInRvdGFscGFnZXMiOjB9"
)
_REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_SHA256 = "98c247933957c1bf24483e818b61e6674575ad75f48400299bdc4cf4a27571e6"


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _sha_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _cold_disclosure_inventory(profile):
    """Snapshot only the copied disclosure namespace and its declared sizes."""
    root = profile / "imports" / "disclosures"
    rows = {}
    for folder in ("artifacts", "receipts"):
        directory = root / folder
        for path in directory.iterdir():
            if path.is_file():
                relative = path.relative_to(profile).as_posix()
                rows[relative] = path.read_bytes()
    relative_paths = tuple(sorted(rows))
    declared_lengths = {relative: len(rows[relative]) for relative in relative_paths}
    return relative_paths, declared_lengths, rows


def _inspect_cold_profile(profile, *, relative_paths=None, declared_lengths=None, raw_rows=None):
    paths, lengths, rows = _cold_disclosure_inventory(profile)
    if relative_paths is not None:
        paths = relative_paths
    if declared_lengths is not None:
        lengths = declared_lengths
    if raw_rows is not None:
        rows = raw_rows
    return SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
        relative_paths=paths,
        declared_lengths=lengths,
        read_relative=rows.get,
    )


def _request() -> DisclosureCoverageRequest:
    return DisclosureCoverageRequest(
        instrument_id="CN.SH.600000",
        issuer_ref="issuer:controlled-test:600000",
        knowledge_cutoff=_CUTOFF,
        scope_ref="scope:controlled-test:202610",
        start_at="2026-10-01T00:00:00+08:00",
        end_at=_CUTOFF,
        document_types=("NOTICE",),
    )


def _public_request(*, cutoff: str = "2026-10-10T00:00:00+08:00") -> DisclosureCoverageRequest:
    return DisclosureCoverageRequest(
        instrument_id="CN.SH.600519",
        issuer_ref="issuer:unverified:CN.SH.600519",
        knowledge_cutoff=cutoff,
        scope_ref="scope:cninfo-public-observation:20261009",
        start_at="2026-10-09T00:00:00+08:00",
        end_at="2026-10-10T00:00:00+08:00",
        document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
    )


class _FakeCNInfoResponse:
    def __init__(self, body: bytes, *, url: str, status: int = 200, headers=None, on_read=None, chunks=None):
        self._body = body
        self._url = url
        self.status = status
        self.headers = {
            "Content-Type": "application/json; charset=utf-8",
            "Content-Length": str(len(body)),
            **(headers or {}),
        }
        self._on_read = on_read
        self._chunks = None if chunks is None else list(chunks)
        self._offset = 0
        self.read_calls = 0
        self.read1_calls = 0

    def _next_fragment(self, limit: int = -1) -> bytes:
        if self._on_read is not None:
            self._on_read()
        if self._chunks is None:
            fragment = self._body[self._offset:]
            self._offset = len(self._body)
        elif self._chunks:
            fragment = self._chunks.pop(0)
        else:
            return b""
        if limit >= 0 and len(fragment) > limit:
            remainder = fragment[limit:]
            fragment = fragment[:limit]
            if self._chunks is None:
                self._offset -= len(remainder)
            else:
                self._chunks.insert(0, remainder)
        return fragment

    def read1(self, limit: int = -1) -> bytes:
        self.read1_calls += 1
        return self._next_fragment(limit)

    def read(self, limit: int = -1) -> bytes:
        self.read_calls += 1
        if limit == 0:
            return b""
        output = bytearray()
        while limit < 0 or len(output) < limit:
            remaining = -1 if limit < 0 else limit - len(output)
            fragment = self._next_fragment(remaining)
            if not fragment:
                break
            output.extend(fragment)
        return bytes(output)

    def geturl(self) -> str:
        return self._url

    def close(self) -> None:
        return None


class _FakeCNInfoPublicSource:
    """Synthetic HTTP boundary. No response in this helper is CNINFO evidence."""

    def __init__(
        self, pages, *, failed_pages=(), oversized_pages=(),
        landing_response_url=None, read_callbacks=None, read_chunks_by_page=None,
        raw_pages=None,
    ):
        self.pages = pages
        self.raw_pages = raw_pages or {}
        self.failed_pages = set(failed_pages)
        self.oversized_pages = set(oversized_pages)
        self.landing_response_url = landing_response_url
        self.read_callbacks = read_callbacks or {}
        self.read_chunks_by_page = read_chunks_by_page or {}
        self.requests = []
        self.responses = {}
        self.landing = (
            '<html><script src="//static.cninfo.com.cn/new/js/app/data/person-stock-news.js?v=20260710082532"></script>'
            '<script>var stockCode = "600519"; var orgId = "gssh0600519"; var plate = "sse";</script></html>'
        ).encode("utf-8")

    def __call__(self, request, timeout):
        self.requests.append(request)
        if request.method == "GET":
            return _FakeCNInfoResponse(
                self.landing,
                url=self.landing_response_url or request.full_url,
                headers={"Content-Type": "text/html; charset=utf-8"},
            )
        form = dict(parse_qsl(request.data.decode("utf-8")))
        page_number = int(form["pageNum"])
        if page_number in self.failed_pages:
            raise urllib.error.URLError("synthetic network failure")
        if page_number in self.oversized_pages:
            return _FakeCNInfoResponse(
                b"",
                url=request.full_url,
                headers={"Content-Length": str(4 * 1024 * 1024 + 1)},
            )
        if page_number in self.raw_pages:
            body = self.raw_pages[page_number]
        else:
            page = self.pages[page_number]
            body = json.dumps(page, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        response = _FakeCNInfoResponse(
            body,
            url=request.full_url,
            on_read=self.read_callbacks.get(page_number),
            chunks=self.read_chunks_by_page.get(page_number),
        )
        self.responses[page_number] = response
        return response


def _public_row(document_id: str, published_at: str = "2026-10-09 10:00:00") -> dict[str, str]:
    return {"announcementId": document_id, "announcementTime": published_at, "announcementTitle": f"notice {document_id}"}


def _public_page(
    total: int,
    rows: list[dict[str, str]],
    *,
    page_number: int = 1,
    total_pages: int | None = None,
    has_more: bool | None = None,
) -> dict[str, object]:
    calculated_pages = (total + 29) // 30
    observed_pages = calculated_pages if total_pages is None else total_pages
    observed_more = page_number < observed_pages if has_more is None else has_more
    return {
        "totalAnnouncement": total,
        "totalpages": observed_pages,
        "hasMore": observed_more,
        "announcements": rows,
    }


class _ControlledTransport:
    def __init__(
        self,
        archive: SnapshotDisclosureEvidenceArchive,
        *,
        permitted_uses: list[str],
        empty_result: bool = False,
    ):
        self.archive = archive
        self.permitted_uses = permitted_uses
        self.empty_result = empty_result
        self.raw_document = b"synthetic controlled notice bytes"

    def fetch_pages(self, request: DisclosureCoverageRequest) -> CNInfoTransportBatch:
        query_digest = _sha_text(_canonical(request.query_identity()))
        row = None
        if not self.empty_result:
            content_ref = self.archive.put_artifact(self.raw_document)
            row = {
                "document_id": "controlled-doc-1",
                "revision_id": "controlled-doc-1:revision-1",
                "issuer_ref": request.issuer_ref,
                "instrument_id": request.instrument_id,
                "document_type": "NOTICE",
                "title": "Controlled fixture notice",
                "source_url": "https://example.invalid/controlled/notice-1",
                "published_at": "2026-10-02T10:00:00+08:00",
                "upstream_updated_at": None,
                "available_at": "2026-10-02T10:00:01+08:00",
                "time_precision": "EXACT",
                "supersedes_revision_id": None,
                "withdrawn_at": None,
                "content_ref": content_ref,
                "content_sha256": _sha(self.raw_document),
                "body_text": _BODY_TEXT,
                "body_text_sha256": _sha_text(_BODY_TEXT),
                "extractor_contract_id": "CONTROLLED-RAW-TEXT/1",
            }
        issuer = self.archive.put_evidence("ISSUER_MAPPING", {
            "query_digest": query_digest,
            "instrument_id": request.instrument_id,
            "issuer_ref": request.issuer_ref,
            "effective_from": "2020-01-01T00:00:00+08:00",
            "effective_until": None,
        })
        basis = self.archive.put_evidence("RIGHTS_BASIS", {
            "basis_id": "SYNTHETIC_FIXTURE_ONLY_NOT_A_LICENSE",
            "permitted_uses": self.permitted_uses,
            "limitations": ["CONTROLLED_SYNTHETIC_FIXTURE_NOT_SOURCE_PERMISSION"],
        })
        rights = self.archive.put_evidence("RIGHTS", {
            "query_digest": query_digest,
            "basis_refs": [basis.reference],
            "permitted_uses": self.permitted_uses,
            "limitations": ["CONTROLLED_SYNTHETIC_FIXTURE_NOT_SOURCE_PERMISSION"],
        })
        rows = [row] if row is not None else []
        page_payload = {
            "query_digest": query_digest,
            "page_number": 1,
            "page_count": 1,
            "record_ids": [item["document_id"] for item in rows],
            "record_count": len(rows),
            "reported_total": len(rows),
            "cursor_in": None,
            "cursor_out": "controlled-cursor:terminal",
            "stable_view_ref": "controlled-view:20261004",
            "terminal": True,
            "records_sha256": _sha_text(_canonical(rows)),
            "source_as_of": _SOURCE_AS_OF,
        }
        page_receipt = self.archive.put_evidence("QUERY_PAGE", page_payload)
        return CNInfoTransportBatch(
            pages=(CNInfoPage(
                page_number=1,
                page_count=1,
                records=tuple(rows),
                reported_total=len(rows),
                cursor_in=None,
                cursor_out="controlled-cursor:terminal",
                stable_view_ref="controlled-view:20261004",
                source_as_of=_SOURCE_AS_OF,
                terminal=True,
                receipt_ref=page_receipt.reference,
                raw_request_bytes=b"page=1&stockCode=600000&plate=sse",
                raw_response_bytes=b'{"fixture":"synthetic page response"}',
            ),),
            issuer_mapping_receipt_ref=issuer.reference,
            rights_receipt_ref=rights.reference,
            raw_query_bytes=b"stockCode=600000&plate=sse&startDate=2026-10-01&endDate=2026-10-04",
            document_artifacts=tuple((item["document_id"], self.raw_document) for item in rows),
        )


class _FailingTransport:
    def fetch_pages(self, request: DisclosureCoverageRequest) -> CNInfoTransportBatch:
        raise RuntimeError("controlled transport failure")


def _clock() -> ClockReading:
    upper = datetime.fromisoformat(_CUTOFF)
    return ClockReading(upper - timedelta(seconds=1), upper, _CLOCK_ORIGIN)


def _store_and_archive(profile, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(profile)
    store = SnapshotStore(profile / "imports", profile_lease=lease)
    archive = SnapshotDisclosureEvidenceArchive(store, provider_contract_id=_CONTRACT_ID)
    return store, archive


def _registry(archive: SnapshotDisclosureEvidenceArchive, *, transport=None) -> EquityDisclosureProviderRegistry:
    adapter = CNInfoDisclosureAdapter(transport, source_archive=archive)
    contract = DisclosureProviderContract(
        provider_contract_id=_CONTRACT_ID,
        adapter_type=CNInfoDisclosureAdapter,
        adapter=adapter,
        read_evidence=archive.read_evidence,
        read_artifact=archive.read_artifact,
        extract_text=lambda raw: _BODY_TEXT if raw == b"synthetic controlled notice bytes" else "",
        extractor_contract_id="CONTROLLED-RAW-TEXT/1",
        verify_trusted_clock=lambda reading: (
            type(reading) is ClockReading and reading.origin == _CLOCK_ORIGIN
        ),
        record_acquisition=archive.record_acquisition,
    )
    return EquityDisclosureProviderRegistry((contract,))


def _issue(tmp_path, isolated_profile_lease_factory, *, permitted_uses=None, empty_result=False):
    _, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    transport = _ControlledTransport(
        archive,
        permitted_uses=list(REQUIRED_LOCAL_USES if permitted_uses is None else permitted_uses),
        empty_result=empty_result,
    )
    registry = _registry(archive, transport=transport)
    request = _request()
    value = registry.issue_coverage(_CONTRACT_ID, request, source_clock=_clock)
    return value, request, transport


def test_snapshot_archive_reopens_and_revalidates_exact_source_capture(tmp_path, isolated_profile_lease_factory):
    value, request, _ = _issue(tmp_path, isolated_profile_lease_factory)

    assert value["status"] == "PRESENT"
    assert value["records"][0]["time_precision"] == "EXACT"
    source_ref = next(
        ref for ref in value["source_evidence_refs"]
        if ref.startswith("disclosure-evidence:sha256:")
        and (receipt := _read_receipt(tmp_path, isolated_profile_lease_factory, ref)).kind == "SOURCE_CAPTURE"
    )
    first_store, first_archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    source_payload = first_archive.read_evidence(source_ref).payload()
    # New disclosure objects stay outside SnapshotStore's original top-level
    # market snapshot/revision namespace.
    assert list(first_store.import_dir.glob("*.json")) == []
    assert source_payload["rights_status"] == "UNKNOWN"
    assert source_payload["revision_status"] == "UNKNOWN"
    assert source_payload["retraction_status"] == "UNKNOWN"
    assert first_archive.read_artifact(source_payload["request_ref"], source_payload["request_sha256"]) == (
        b"stockCode=600000&plate=sse&startDate=2026-10-01&endDate=2026-10-04"
    )

    # A new store/archive/registry instance simulates a cold re-read through
    # the same exact profile lease and original SnapshotStore namespace.
    reopened_store, reopened_archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    reopened_registry = _registry(reopened_archive)
    qualified = reopened_registry.validate_coverage(
        value,
        instrument_id=request.instrument_id,
        knowledge_cutoff=request.knowledge_cutoff,
        required_uses=REQUIRED_LOCAL_USES,
    )
    assert qualified.as_dict() == value
    assert reopened_store.import_dir == first_store.import_dir


def test_public_cninfo_observation_archives_exact_bytes_and_reopens_cold(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "public-observation-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [_public_row("notice-1")])})
    request = _public_request()

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(request)

    assert result.attempt_status == "RESPONSE_RECEIVED"
    assert result.pagination_observation == "CLOSED_AS_OBSERVED"
    assert result.anomalies == ()
    assert result.record_ids == ("notice-1",)
    receipt = archive.read_evidence(result.receipt_ref)
    assert type(receipt) is DisclosureEvidenceReceipt
    assert receipt.kind == "UNQUALIFIED_SOURCE_ATTEMPT"
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    assert payload["schema_id"] == "AQN-CNINFO-UNQUALIFIED-SOURCE-ATTEMPT/1"
    assert payload["qualification"] == "NOT_ESTABLISHED"
    assert payload["rights_status"] == "UNKNOWN"
    assert payload["stable_view_status"] == "UNKNOWN"
    assert payload["revision_status"] == "UNKNOWN"
    assert payload["retraction_status"] == "UNKNOWN"
    assert payload["frontend"]["api_contract_status"] == "UNPUBLISHED_FRONTEND_OBSERVATION"

    page_capture = next(item for item in payload["captures"] if item["role"] == "ANNOUNCEMENT_PAGE")
    page_request_bytes = archive.read_artifact(page_capture["request_ref"], page_capture["request_sha256"])
    page_response_bytes = archive.read_artifact(page_capture["response_ref"], page_capture["response_sha256"])
    assert page_request_bytes == source.requests[1].data
    assert page_response_bytes == json.dumps(
        _public_page(1, [_public_row("notice-1")]), ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    assert dict(parse_qsl(page_request_bytes.decode("utf-8")))["seDate"] == "2026-10-09~2026-10-09"

    # A fresh archive/store instance proves exact bytes can be read without
    # retaining the original acquirer or its in-memory HTTP responses.
    _, reopened_archive = _store_and_archive(tmp_path / "public-observation-profile", isolated_profile_lease_factory)
    reopened_payload = reopened_archive.read_unqualified_source_attempt(result.receipt_ref)
    assert reopened_payload is not None
    reopened_page = next(
        item for item in reopened_payload["captures"]
        if item["role"] == "ANNOUNCEMENT_PAGE"
    )
    assert reopened_archive.read_artifact(reopened_page["request_ref"], reopened_page["request_sha256"]) == page_request_bytes
    assert reopened_archive.read_artifact(reopened_page["response_ref"], reopened_page["response_sha256"]) == page_response_bytes


def test_public_cninfo_archived_positive_response_closes_with_totalpages_unavailable(tmp_path, isolated_profile_lease_factory):
    raw_response = base64.b64decode(_REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_B64)
    assert _sha(raw_response) == _REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_SHA256
    response = json.loads(raw_response)
    assert response["totalAnnouncement"] == 6
    assert response["totalpages"] == 0
    assert response["hasMore"] is False
    assert len(response["announcements"]) == 6
    assert response["announcements"][0]["announcementId"] == "1225475868"
    assert response["announcements"][0]["announcementTitle"] == "贵州茅台2026年半年度报告"

    request = DisclosureCoverageRequest(
        instrument_id="CN.SH.600519",
        issuer_ref="issuer:unverified:CN.SH.600519",
        knowledge_cutoff="2026-08-16T00:00:00+08:00",
        scope_ref="scope:cninfo-public-observation:20260815",
        start_at="2026-08-15T00:00:00+08:00",
        end_at="2026-08-16T00:00:00+08:00",
        document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
    )
    _, archive = _store_and_archive(tmp_path / "recorded-positive-observation-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({}, raw_pages={1: raw_response})

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(request)

    assert result.attempt_status == "RESPONSE_RECEIVED"
    assert result.pagination_observation == "CLOSED_AS_OBSERVED"
    assert result.anomalies == ("PAGINATION_TOTAL_PAGES_UNAVAILABLE",)
    assert result.reported_total == 6
    assert result.record_ids == (
        "1225475868", "1225475864", "1225475863",
        "1225475862", "1225475860", "1225475856",
    )
    form = dict(parse_qsl(source.requests[1].data.decode("utf-8")))
    assert form["pageSize"] == "30"
    assert form["pageNum"] == "1"
    assert form["seDate"] == "2026-08-15~2026-08-15"
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    assert payload["qualification"] == "NOT_ESTABLISHED"
    for field in ("rights_status", "stable_view_status", "revision_status", "retraction_status"):
        assert payload[field] == "UNKNOWN"
    capture = next(item for item in payload["captures"] if item["role"] == "ANNOUNCEMENT_PAGE")
    assert capture["response_sha256"] == _REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_SHA256
    assert archive.read_artifact(capture["response_ref"], capture["response_sha256"]) == raw_response


def test_stage14_imports_original_six_row_metadata_without_rewriting_acquisition_facts(
    tmp_path, isolated_profile_lease_factory,
):
    input_root_text = os.environ.get("AQN_STAGE14_INPUT_ROOT")
    if not input_root_text:
        pytest.skip("Stage14 preserved-source import is opt-in; set AQN_STAGE14_INPUT_ROOT")
    input_root = Path(input_root_text).expanduser().resolve(strict=True)
    receipt_path = input_root / "original-unqualified-attempt-receipt.json"
    receipt_bytes = receipt_path.read_bytes()
    assert _sha(receipt_bytes) == "d5c7dc72627022c500be5dd0e403250524615058bcdcc11cbf64db126b789636"
    envelope = json.loads(receipt_bytes)
    assert envelope["kind"] == "UNQUALIFIED_SOURCE_ATTEMPT"
    assert envelope["provider_contract_id"] == "CNINFO-PUBLIC-OBSERVATION/1"
    source_payload = json.loads(envelope["payload_json"])
    assert source_payload["observed_at"] == "2026-10-11T08:50:10.144070+00:00"
    assert source_payload["attempt_status"] == "RESPONSE_RECEIVED"
    assert source_payload["pagination_observation"] == "UNSTABLE"
    assert source_payload["anomalies"] == ["PAGINATION_INDICATOR_MISMATCH"]
    for field in ("rights_status", "stable_view_status", "revision_status", "retraction_status"):
        assert source_payload[field] == "UNKNOWN"

    profile = tmp_path / "preserved-cninfo-source-profile"
    lease = isolated_profile_lease_factory(profile)
    store = SnapshotStore(profile / "imports", profile_lease=lease)
    archive = SnapshotDisclosureEvidenceArchive(
        store, provider_contract_id=envelope["provider_contract_id"],
    )
    imported_artifact_hashes = set()
    for capture in source_payload["captures"]:
        for ref_field, hash_field in (("request_ref", "request_sha256"), ("response_ref", "response_sha256")):
            digest = capture[hash_field]
            if digest is None or digest in imported_artifact_hashes:
                continue
            raw = (input_root / digest).read_bytes()
            assert _sha(raw) == digest
            ref = archive.put_artifact(raw)
            assert ref == capture[ref_field]
            assert archive.read_artifact(ref, digest) == raw
            imported_artifact_hashes.add(digest)
    assert imported_artifact_hashes == {
        "f8cbbf669026755abc0561cb2e0e729c79c19090706c4c741f84ea6b3506f486",
        "61832b5f83a5e2df6f8f31edbaafceaa65e3b618d006ab244ba95456aa940148",
        "98c247933957c1bf24483e818b61e6674575ad75f48400299bdc4cf4a27571e6",
        "d3bc3a68d0a4b96995792df9f13000e30b3b7a8a17c0221eb7628a7766c8054f",
    }

    original_query = source_payload["query_identity"]
    request = DisclosureCoverageRequest(
        instrument_id=original_query["instrument_id"],
        issuer_ref=original_query["issuer_ref"],
        knowledge_cutoff=original_query["knowledge_cutoff"],
        scope_ref=original_query["scope_ref"],
        start_at=original_query["start_at"],
        end_at=original_query["end_at"],
        document_types=tuple(original_query["document_types"]),
    )
    captures = []
    for capture in source_payload["captures"]:
        captures.append({
            "role": capture["role"],
            "url": capture["url"],
            "method": capture["method"],
            "request_encoding": capture["request_encoding"],
            "request_bytes": (input_root / capture["request_sha256"]).read_bytes(),
            "response_bytes": (
                (input_root / capture["response_sha256"]).read_bytes()
                if capture["response_sha256"] is not None else None
            ),
            "http_status": capture["http_status"],
            "content_type": capture["content_type"],
            "page_number": capture["page_number"],
            "reported_total": capture["reported_total"],
            "record_ids": capture["record_ids"],
        })
    imported_receipt = archive.record_unqualified_source_attempt(
        request,
        observed_at=source_payload["observed_at"],
        captures=captures,
        attempt_status=source_payload["attempt_status"],
        anomalies=source_payload["anomalies"],
        frontend_reference_url=source_payload["frontend"]["reference_url"],
        frontend_bundle_version=source_payload["frontend"]["bundle_version"],
        pagination_observation=source_payload["pagination_observation"],
        reported_total=source_payload["reported_total"],
        record_ids=source_payload["record_ids"],
    )
    assert imported_receipt.reference == "disclosure-evidence:sha256:d5c7dc72627022c500be5dd0e403250524615058bcdcc11cbf64db126b789636"
    assert store.load_disclosure_receipt(imported_receipt.reference) == receipt_bytes
    cold_payload = archive.read_unqualified_source_attempt(imported_receipt.reference)
    assert cold_payload == source_payload

    announcement_capture = next(
        item for item in cold_payload["captures"] if item["role"] == "ANNOUNCEMENT_PAGE"
    )
    response_bytes = archive.read_artifact(
        announcement_capture["response_ref"], announcement_capture["response_sha256"],
    )
    assert response_bytes is not None
    response = json.loads(response_bytes)
    metadata_rows = [
        {
            key: row[key]
            for key in (
                "announcementId", "announcementTitle", "announcementTime",
                "adjunctUrl", "secCode", "orgId",
            )
        }
        for row in response["announcements"]
    ]
    expected_ids = [
        "1225475868", "1225475864", "1225475863",
        "1225475862", "1225475860", "1225475856",
    ]
    assert response["totalAnnouncement"] == cold_payload["reported_total"] == 6
    assert len(metadata_rows) == 6
    assert [row["announcementId"] for row in metadata_rows] == expected_ids == cold_payload["record_ids"]
    assert all(row["secCode"] == "600519" and row["orgId"] == "gssh0600519" for row in metadata_rows)
    assert all(row["announcementTime"] == 1786723200000 for row in metadata_rows)
    assert all("known_at" not in row for row in metadata_rows)

    import_view_index = ImportViewIndex(profile / "import_views.sqlite3", profile_lease=lease)
    assert import_view_index.read() == ()


def test_public_cninfo_zero_totalpages_does_not_hide_truncated_rows(tmp_path, isolated_profile_lease_factory):
    raw = base64.b64decode(_REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_B64)
    page = json.loads(raw)
    page["announcements"] = page["announcements"][:-1]
    _, archive = _store_and_archive(tmp_path / "truncated-positive-observation-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: page})
    request = DisclosureCoverageRequest(
        instrument_id="CN.SH.600519",
        issuer_ref="issuer:unverified:CN.SH.600519",
        knowledge_cutoff="2026-08-16T00:00:00+08:00",
        scope_ref="scope:cninfo-public-observation:20260815-truncated",
        start_at="2026-08-15T00:00:00+08:00",
        end_at="2026-08-16T00:00:00+08:00",
        document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
    )

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(request)

    assert result.pagination_observation == "INCOMPLETE"
    assert "MISSING_PAGE" in result.anomalies


def test_public_cninfo_zero_totalpages_with_has_more_conflict_stays_unstable(tmp_path, isolated_profile_lease_factory):
    raw = base64.b64decode(_REAL_PUBLIC_CNINFO_POSITIVE_RESPONSE_B64)
    page = json.loads(raw)
    page["hasMore"] = True
    _, archive = _store_and_archive(tmp_path / "has-more-conflict-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: page})
    request = DisclosureCoverageRequest(
        instrument_id="CN.SH.600519",
        issuer_ref="issuer:unverified:CN.SH.600519",
        knowledge_cutoff="2026-08-16T00:00:00+08:00",
        scope_ref="scope:cninfo-public-observation:20260815-has-more-conflict",
        start_at="2026-08-15T00:00:00+08:00",
        end_at="2026-08-16T00:00:00+08:00",
        document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
    )

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(request)

    assert result.pagination_observation == "UNSTABLE"
    assert "PAGINATION_INDICATOR_MISMATCH" in result.anomalies


def test_public_cninfo_zero_totalpages_still_rejects_a_duplicate_page(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "duplicate-positive-page-profile", isolated_profile_lease_factory)
    first_rows = [_public_row(f"notice-{index}") for index in range(30)]
    source = _FakeCNInfoPublicSource({
        1: _public_page(31, first_rows, total_pages=0, has_more=True),
        2: _public_page(31, [_public_row("notice-0")], page_number=2, total_pages=0, has_more=False),
    })
    request = DisclosureCoverageRequest(
        instrument_id="CN.SH.600519",
        issuer_ref="issuer:unverified:CN.SH.600519",
        knowledge_cutoff="2026-08-16T00:00:00+08:00",
        scope_ref="scope:cninfo-public-observation:20260815-duplicate-page",
        start_at="2026-08-15T00:00:00+08:00",
        end_at="2026-08-16T00:00:00+08:00",
        document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
    )

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(request)

    assert result.pagination_observation == "UNSTABLE"
    assert "PAGINATION_CHANGED" not in result.anomalies
    assert "DUPLICATE_RECORD_IDS" in result.anomalies
    assert result.received_page_count == 2


def test_public_cninfo_zero_total_with_null_announcements_is_only_an_observed_empty_page(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "empty-observation-profile", isolated_profile_lease_factory)
    empty_page = _public_page(0, [])
    empty_page["announcements"] = None
    source = _FakeCNInfoPublicSource({1: empty_page})

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.attempt_status == "RESPONSE_RECEIVED"
    assert result.pagination_observation == "CLOSED_AS_OBSERVED"
    assert result.reported_total == 0
    assert result.record_ids == ()
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    assert payload["qualification"] == "NOT_ESTABLISHED"
    assert payload["stable_view_status"] == "UNKNOWN"


def test_public_cninfo_rejects_same_path_redirect_that_changes_stock_query(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "redirect-observation-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource(
        {1: _public_page(1, [_public_row("wrong-query")])},
        landing_response_url="https://www.cninfo.com.cn/new/disclosure/stock?plate=sse&stockCode=000001",
    )

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.attempt_status == "SOURCE_RESPONSE_INVALID"
    assert result.pagination_observation == "NOT_REACHED"
    assert result.anomalies == ("REQUEST_IDENTITY_CHANGED",)
    assert len(source.requests) == 1
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    landing = payload["captures"][0]
    assert "stockCode=600519" in landing["url"]
    assert landing["http_status"] == 200
    assert landing["response_ref"] is None


def test_public_cninfo_late_complete_final_page_is_preserved_but_never_closed(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "deadline-observation-profile", isolated_profile_lease_factory)
    clock = {"now": 0.0}
    source = _FakeCNInfoPublicSource(
        {1: _public_page(0, [])},
        read_callbacks={1: lambda: clock.update(now=30.25)},
    )

    result = CNInfoPublicObservationAcquirer(
        archive, _opener=source, _monotonic=lambda: clock["now"]
    ).acquire(_public_request())

    assert result.attempt_status == "NETWORK_FAILURE"
    assert result.pagination_observation == "INCOMPLETE"
    assert "ACQUISITION_TIME_BOUND_EXCEEDED" in result.anomalies
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    page = payload["captures"][-1]
    raw = archive.read_artifact(page["response_ref"], page["response_sha256"])
    assert raw == json.dumps(_public_page(0, []), ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def test_public_cninfo_deadline_is_rechecked_between_one_shot_response_reads(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "slow-trickle-profile", isolated_profile_lease_factory)
    clock = {"now": 0.0}
    body = json.dumps(_public_page(0, []), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    chunk_size = (len(body) + 3) // 4
    chunks = tuple(body[index:index + chunk_size] for index in range(0, len(body), chunk_size))

    def advance_clock():
        clock["now"] += 10.1

    source = _FakeCNInfoPublicSource(
        {1: _public_page(0, [])},
        read_callbacks={1: advance_clock},
        read_chunks_by_page={1: chunks},
    )

    result = CNInfoPublicObservationAcquirer(
        archive, _opener=source, _monotonic=lambda: clock["now"]
    ).acquire(_public_request())

    assert result.attempt_status == "NETWORK_FAILURE"
    assert result.pagination_observation == "INCOMPLETE"
    assert "ACQUISITION_TIME_BOUND_EXCEEDED" in result.anomalies
    assert source.responses[1].read1_calls == 3
    assert source.responses[1].read_calls == 0
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    assert payload["captures"][-1]["response_ref"] is None


def test_public_cninfo_contradictory_totalpages_and_has_more_never_closes(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "pagination-indicator-profile", isolated_profile_lease_factory)
    contradictory = {
        "totalAnnouncement": 0,
        "totalpages": 1,
        "hasMore": True,
        "announcements": None,
    }
    source = _FakeCNInfoPublicSource({1: contradictory})

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.attempt_status == "RESPONSE_RECEIVED"
    assert result.pagination_observation == "UNSTABLE"
    assert "PAGINATION_INDICATOR_MISMATCH" in result.anomalies
    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    page = payload["captures"][-1]
    raw = archive.read_artifact(page["response_ref"], page["response_sha256"])
    assert json.loads(raw)["totalpages"] == 1
    assert json.loads(raw)["hasMore"] is True


def test_unqualified_public_attempt_is_rejected_if_injected_into_coverage_refs(tmp_path, isolated_profile_lease_factory):
    value, request, _ = _issue(tmp_path, isolated_profile_lease_factory)
    _, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({})
    unqualified = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(request)
    value["source_evidence_refs"].append(unqualified.receipt_ref)
    value["result_digest"] = result_digest_for(value)

    with pytest.raises(DisclosureCoverageError) as exc:
        _registry(archive).validate_coverage(
            value,
            instrument_id=request.instrument_id,
            knowledge_cutoff=request.knowledge_cutoff,
            required_uses=REQUIRED_LOCAL_USES,
        )

    assert exc.value.code == "UNQUALIFIED_SOURCE_ATTEMPT_NOT_QUALIFYING"


def test_public_cninfo_observation_records_missing_page_after_network_failure(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "missing-page-profile", isolated_profile_lease_factory)
    rows = [_public_row(f"notice-{index}") for index in range(30)]
    source = _FakeCNInfoPublicSource(
        {1: _public_page(31, rows)},
        failed_pages={2},
    )

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.attempt_status == "NETWORK_FAILURE"
    assert result.pagination_observation == "INCOMPLETE"
    assert "MISSING_PAGE" in result.anomalies
    payload = archive.read_evidence(result.receipt_ref).payload()
    failed = payload["captures"][-1]
    assert failed["page_number"] == 2
    assert failed["response_ref"] is None
    assert failed["request_ref"] is not None


def test_public_cninfo_observation_marks_changed_pagination_and_duplicate_ids(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "unstable-pages-profile", isolated_profile_lease_factory)
    first_rows = [_public_row("duplicate-id")] + [_public_row(f"notice-{index}") for index in range(29)]
    source = _FakeCNInfoPublicSource({
        1: _public_page(31, first_rows),
        2: _public_page(32, [_public_row("duplicate-id")], page_number=2),
    })

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.pagination_observation == "UNSTABLE"
    assert "PAGINATION_CHANGED" in result.anomalies
    assert "DUPLICATE_RECORD_IDS" in result.anomalies
    payload = archive.read_evidence(result.receipt_ref).payload()
    assert payload["stable_view_status"] == "UNKNOWN"


def test_public_cninfo_observation_rejects_future_knowledge_relative_to_cutoff(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "future-page-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({
        1: _public_page(1, [_public_row("future-notice", "2026-10-10 12:00:00")]),
    })

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert "FUTURE_KNOWLEDGE" in result.anomalies
    payload = archive.read_evidence(result.receipt_ref).payload()
    assert payload["qualification"] == "NOT_ESTABLISHED"


def test_public_cninfo_observation_rejects_oversized_response_without_persisting_truncation(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "oversized-page-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: _public_page(0, [])}, oversized_pages={1})

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.attempt_status == "RESPONSE_TOO_LARGE"
    assert "RESPONSE_TOO_LARGE" in result.anomalies
    payload = archive.read_evidence(result.receipt_ref).payload()
    response_capture = payload["captures"][-1]
    assert response_capture["response_ref"] is None
    assert response_capture["response_sha256"] is None


def test_public_cninfo_observation_archives_network_failure_request_without_claiming_coverage(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "network-failure-profile", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({}, failed_pages={1})

    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    assert result.attempt_status == "NETWORK_FAILURE"
    payload = archive.read_evidence(result.receipt_ref).payload()
    page_capture = payload["captures"][-1]
    assert page_capture["request_ref"] is not None
    assert page_capture["response_ref"] is None
    assert payload["qualification"] == "NOT_ESTABLISHED"


def test_empty_source_capture_requires_a_closed_terminal_page(tmp_path, isolated_profile_lease_factory):
    value, request, _ = _issue(tmp_path, isolated_profile_lease_factory, empty_result=True)

    assert value["status"] == "NO_EVENT"
    source_ref = next(
        ref for ref in value["source_evidence_refs"]
        if _read_receipt(tmp_path, isolated_profile_lease_factory, ref).kind == "SOURCE_CAPTURE"
    )
    _, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    capture = archive.read_evidence(source_ref).payload()
    assert capture["capture_status"] == "EMPTY_RESULT"
    assert len(capture["pages"]) == 1
    assert capture["pages"][0]["page_number"] == 1
    assert capture["documents"] == []
    qualified = _registry(archive).validate_coverage(
        value,
        instrument_id=request.instrument_id,
        knowledge_cutoff=request.knowledge_cutoff,
        required_uses=REQUIRED_LOCAL_USES,
    )
    assert qualified.status == "NO_EVENT"


def _read_receipt(tmp_path, isolated_profile_lease_factory, reference) -> DisclosureEvidenceReceipt:
    _, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    receipt = archive.read_evidence(reference)
    assert type(receipt) is DisclosureEvidenceReceipt
    return receipt


def test_cold_revalidation_rejects_changed_archived_page_bytes(tmp_path, isolated_profile_lease_factory):
    value, request, _ = _issue(tmp_path, isolated_profile_lease_factory)
    source_ref = next(
        ref for ref in value["source_evidence_refs"]
        if _read_receipt(tmp_path, isolated_profile_lease_factory, ref).kind == "SOURCE_CAPTURE"
    )
    store, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    capture = archive.read_evidence(source_ref).payload()
    response_ref = capture["pages"][0]["response_ref"]
    content_hash = response_ref.rsplit(":", 1)[1]
    artifact_path = store.import_dir / "disclosures" / "artifacts" / content_hash
    artifact_path.write_bytes(b"tampered controlled response")

    _, reopened_archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    with pytest.raises(DisclosureCoverageError) as exc:
        _registry(reopened_archive).validate_coverage(
            value,
            instrument_id=request.instrument_id,
            knowledge_cutoff=request.knowledge_cutoff,
            required_uses=REQUIRED_LOCAL_USES,
        )
    assert exc.value.code == "SOURCE_CAPTURE_ARTIFACT_DIGEST_INVALID"


def test_cold_revalidation_rejects_changed_archived_source_receipt(tmp_path, isolated_profile_lease_factory):
    value, request, _ = _issue(tmp_path, isolated_profile_lease_factory)
    source_ref = next(
        ref for ref in value["source_evidence_refs"]
        if _read_receipt(tmp_path, isolated_profile_lease_factory, ref).kind == "SOURCE_CAPTURE"
    )
    store, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    receipt_hash = source_ref.rsplit(":", 1)[1]
    receipt_path = store.import_dir / "disclosures" / "receipts" / f"{receipt_hash}.json"
    receipt_path.write_bytes(b"tampered controlled receipt")

    _, reopened_archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    with pytest.raises(DisclosureCoverageError) as exc:
        _registry(reopened_archive).validate_coverage(
            value,
            instrument_id=request.instrument_id,
            knowledge_cutoff=request.knowledge_cutoff,
            required_uses=REQUIRED_LOCAL_USES,
        )
    # The registry deliberately normalizes unreadable/corrupt durable receipts
    # to unavailable evidence at the qualification boundary.
    assert exc.value.code == "SOURCE_EVIDENCE_UNAVAILABLE"


def test_unknown_source_rights_do_not_qualify_even_with_durable_bytes(tmp_path, isolated_profile_lease_factory):
    with pytest.raises(DisclosureCoverageError) as exc:
        _issue(tmp_path, isolated_profile_lease_factory, permitted_uses=[])
    assert exc.value.code == "RIGHTS_NOT_GRANTED"


def test_transport_failure_exposes_only_a_durable_failure_receipt(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "profile", isolated_profile_lease_factory)
    registry = _registry(archive, transport=_FailingTransport())
    request = _request()

    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(_CONTRACT_ID, request, source_clock=_clock)

    assert exc.value.code == "CNINFO_TRANSPORT_FAILED"
    assert exc.value.source_capture_ref is not None
    receipt = archive.read_evidence(exc.value.source_capture_ref)
    assert type(receipt) is DisclosureEvidenceReceipt
    payload = receipt.payload()
    assert payload["capture_status"] == "NETWORK_FAILURE"
    assert payload["failure_code"] == "CNINFO_TRANSPORT_FAILED"
    assert payload["pages"] == []
    assert payload["documents"] == []
    assert payload["rights_status"] == "UNKNOWN"
    assert payload["revision_status"] == "UNKNOWN"
    assert payload["retraction_status"] == "UNKNOWN"


@pytest.mark.parametrize(
    ("scenario", "expected_status", "expected_pagination", "expected_response"),
    [
        ("success", "RESPONSE_RECEIVED", "CLOSED_AS_OBSERVED", True),
        ("failed", "NETWORK_FAILURE", "INCOMPLETE", False),
        ("late-complete", "NETWORK_FAILURE", "INCOMPLETE", True),
        ("partial-unarchived", "NETWORK_FAILURE", "INCOMPLETE", False),
        ("redirect-failed", "SOURCE_RESPONSE_INVALID", "NOT_REACHED", False),
    ],
)
def test_v8_cold_inspector_preserves_unqualified_attempt_outcomes(
    tmp_path, isolated_profile_lease_factory, scenario, expected_status,
    expected_pagination, expected_response,
):
    profile = tmp_path / f"v8-cold-{scenario}"
    _, archive = _store_and_archive(profile, isolated_profile_lease_factory)
    clock = {"now": 0.0}
    if scenario == "success":
        source = _FakeCNInfoPublicSource({1: _public_page(1, [_public_row("cold-success")])})
        result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())
    elif scenario == "failed":
        source = _FakeCNInfoPublicSource({}, failed_pages={1})
        result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())
    elif scenario == "late-complete":
        source = _FakeCNInfoPublicSource(
            {1: _public_page(0, [])},
            read_callbacks={1: lambda: clock.update(now=30.25)},
        )
        result = CNInfoPublicObservationAcquirer(
            archive, _opener=source, _monotonic=lambda: clock["now"]
        ).acquire(_public_request())
    elif scenario == "partial-unarchived":
        body = json.dumps(_public_page(0, []), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        chunk_size = (len(body) + 3) // 4
        chunks = tuple(body[index:index + chunk_size] for index in range(0, len(body), chunk_size))

        def advance_clock():
            clock["now"] += 10.1

        source = _FakeCNInfoPublicSource(
            {1: _public_page(0, [])},
            read_callbacks={1: advance_clock},
            read_chunks_by_page={1: chunks},
        )
        result = CNInfoPublicObservationAcquirer(
            archive, _opener=source, _monotonic=lambda: clock["now"]
        ).acquire(_public_request())
    else:
        source = _FakeCNInfoPublicSource(
            {1: _public_page(1, [_public_row("wrong-query")])},
            landing_response_url="https://www.cninfo.com.cn/new/disclosure/stock?plate=sse&stockCode=000001",
        )
        result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())

    payload = archive.read_unqualified_source_attempt(result.receipt_ref)
    assert result.attempt_status == expected_status
    assert result.pagination_observation == expected_pagination
    announcement = [row for row in payload["captures"] if row["role"] == "ANNOUNCEMENT_PAGE"]
    if scenario == "redirect-failed":
        assert payload["captures"][0]["response_ref"] is None
    else:
        assert announcement
        assert (announcement[-1]["response_ref"] is not None) is expected_response

    paths, lengths, raw_rows = _cold_disclosure_inventory(profile)
    reads = []

    def read_relative(relative):
        reads.append(relative)
        return raw_rows.get(relative)

    report = SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
        relative_paths=paths,
        declared_lengths=lengths,
        read_relative=read_relative,
    )
    assert report["result"] == "PASS"
    assert report["detail_code"] is None
    assert report["facts"]["artifact_count"] > 0
    assert report["facts"]["receipt_count"] == 1
    assert report["facts"]["declared_length_count"] == len(paths)
    assert report["facts"]["referenced_artifact_count"] == report["facts"]["artifact_count"]
    assert report["facts"]["missing_artifact_count"] == 0
    assert report["facts"]["unreferenced_artifact_count"] == 0
    assert report["facts"]["unqualified_source_attempt_count"] == 1
    assert set(reads) == set(paths)
    assert len(reads) == len(paths)
    assert report["facts"]["unqualified_source_attempts"] == [{
        "receipt_ref": result.receipt_ref,
        "attempt_status": expected_status,
        "pagination_observation": expected_pagination,
        "capture_count": len(payload["captures"]),
    }]
    assert report["facts"]["qualification"] == "NOT_GRANTED"
    assert report["facts"]["rights_status"] == "UNKNOWN"
    assert report["facts"]["stable_view_status"] == "UNKNOWN"
    assert report["facts"]["revision_status"] == "UNKNOWN"
    assert report["facts"]["retraction_status"] == "UNKNOWN"
    assert report["facts"]["structural_validation_only"] is True


def test_v8_cold_inspector_accepts_existing_v1_to_v7_receipt_kinds_without_qualifying(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "profile"
    value, _, _ = _issue(tmp_path, isolated_profile_lease_factory)
    _, archive = _store_and_archive(profile, isolated_profile_lease_factory)
    ledger_raw = b"controlled revision ledger bytes for cold closure"
    ledger_ref = archive.put_artifact(ledger_raw)
    archive.put_evidence("REVISION_LEDGER", {
        "query_digest": "a" * 64,
        "instrument_id": "CN.SH.600000",
        "issuer_ref": "issuer:controlled-test:600000",
        "ledger_ref": ledger_ref,
        "ledger_sha256": _sha(ledger_raw),
        "complete_through": _CUTOFF,
        "revisions_sha256": "b" * 64,
    })
    report = _inspect_cold_profile(profile)

    assert value["status"] == "PRESENT"
    assert report["result"] == "PASS"
    assert report["detail_code"] is None
    assert report["facts"]["receipt_count"] == 7
    assert set(report["facts"]["receipt_kind_counts"]) == {
        "ACQUISITION", "ISSUER_MAPPING", "RIGHTS", "RIGHTS_BASIS", "QUERY_PAGE",
        "REVISION_LEDGER", "SOURCE_CAPTURE",
    }
    assert report["facts"]["referenced_artifact_count"] == report["facts"]["artifact_count"]
    assert report["facts"]["missing_artifact_count"] == 0
    assert report["facts"]["unreferenced_artifact_count"] == 0
    assert report["facts"]["unqualified_source_attempt_count"] == 0
    assert report["facts"]["qualification"] == "NOT_GRANTED"
    assert report["facts"]["rights_status"] == "UNKNOWN"
    assert report["facts"]["revision_status"] == "UNKNOWN"
    assert report["facts"]["retraction_status"] == "UNKNOWN"


def test_v8_cold_inspector_rejects_incomplete_tampered_and_unreferenced_inventory(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "v8-cold-adversarial"
    _, archive = _store_and_archive(profile, isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [_public_row("cold-adversarial")])})
    CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())
    paths, lengths, rows = _cold_disclosure_inventory(profile)
    artifact_path = next(path for path in paths if "/artifacts/" in path)

    tampered = dict(rows)
    tampered[artifact_path] += b"tamper"
    tampered_lengths = dict(lengths)
    tampered_lengths[artifact_path] = len(tampered[artifact_path])
    tampered_report = _inspect_cold_profile(
        profile, declared_lengths=tampered_lengths, raw_rows=tampered,
    )
    assert tampered_report["result"] == "FAIL"
    assert tampered_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_HASH_MISMATCH"

    wrong_lengths = dict(lengths)
    wrong_lengths[artifact_path] += 1
    length_report = _inspect_cold_profile(profile, declared_lengths=wrong_lengths)
    assert length_report["result"] == "FAIL"
    assert length_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_DECLARED_LENGTH_MISMATCH"

    omitted_paths = tuple(path for path in paths if path != artifact_path)
    omitted_lengths = {path: lengths[path] for path in omitted_paths}
    missing_report = _inspect_cold_profile(
        profile, relative_paths=omitted_paths, declared_lengths=omitted_lengths,
    )
    assert missing_report["result"] == "FAIL"
    assert missing_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_ARTIFACT_MISSING"
    assert missing_report["facts"]["missing_artifact_count"] == 1

    orphan_bytes = b"unreferenced controlled artifact"
    orphan_digest = _sha(orphan_bytes)
    orphan_path = f"imports/disclosures/artifacts/{orphan_digest}"
    orphan_rows = dict(rows)
    orphan_rows[orphan_path] = orphan_bytes
    orphan_lengths = {**lengths, orphan_path: len(orphan_bytes)}
    orphan_report = _inspect_cold_profile(
        profile, relative_paths=tuple(sorted((*paths, orphan_path))),
        declared_lengths=orphan_lengths, raw_rows=orphan_rows,
    )
    assert orphan_report["result"] == "FAIL"
    assert orphan_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_ARTIFACT_UNREFERENCED"
    assert orphan_report["facts"]["unreferenced_artifact_count"] == 1

    duplicate_report = _inspect_cold_profile(profile, relative_paths=(*paths, paths[0]))
    assert duplicate_report["result"] == "FAIL"
    assert duplicate_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_NAMESPACE_INVALID"


def test_v8_cold_inspector_rejects_unknown_kinds_and_duplicate_json_keys(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "v8-cold-receipt-adversarial"
    _, archive = _store_and_archive(profile, isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [_public_row("cold-receipt-adversarial")])})
    result = CNInfoPublicObservationAcquirer(archive, _opener=source).acquire(_public_request())
    paths, lengths, rows = _cold_disclosure_inventory(profile)
    original_path = next(path for path in paths if path.endswith(result.receipt_ref.rsplit(":", 1)[1] + ".json"))
    envelope = json.loads(rows[original_path])

    def replace_receipt(
        *, new_kind=None, duplicate_payload_key=False, missing_envelope_key=None,
        mismatch_request_pair=False,
    ):
        changed = dict(envelope)
        if new_kind is not None:
            changed["kind"] = new_kind
        if missing_envelope_key is not None:
            del changed[missing_envelope_key]
        if mismatch_request_pair:
            payload = json.loads(changed["payload_json"])
            payload["captures"][0]["request_sha256"] = "0" * 64
            changed["payload_json"] = _canonical(payload)
            changed["payload_sha256"] = _sha_text(changed["payload_json"])
        if duplicate_payload_key:
            original_payload = changed["payload_json"]
            assert '"attempt_status":"RESPONSE_RECEIVED"' in original_payload
            changed["payload_json"] = original_payload.replace(
                '"attempt_status":"RESPONSE_RECEIVED"',
                '"attempt_status":"RESPONSE_RECEIVED","attempt_status":"RESPONSE_RECEIVED"',
                1,
            )
            changed["payload_sha256"] = _sha_text(changed["payload_json"])
        replacement = _canonical(changed).encode("utf-8")
        replacement_digest = _sha(replacement)
        replacement_path = f"imports/disclosures/receipts/{replacement_digest}.json"
        changed_rows = dict(rows)
        del changed_rows[original_path]
        changed_rows[replacement_path] = replacement
        changed_lengths = {path: len(raw) for path, raw in changed_rows.items()}
        return (
            tuple(sorted(changed_rows)), changed_lengths, changed_rows,
        )

    unknown_paths, unknown_lengths, unknown_rows = replace_receipt(new_kind="UNREGISTERED_KIND")
    unknown_report = SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
        relative_paths=unknown_paths, declared_lengths=unknown_lengths,
        read_relative=unknown_rows.get,
    )
    assert unknown_report["result"] == "FAIL"
    assert unknown_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_UNKNOWN_KIND"

    missing_paths, missing_lengths, missing_rows = replace_receipt(missing_envelope_key="payload_sha256")
    missing_report = SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
        relative_paths=missing_paths, declared_lengths=missing_lengths,
        read_relative=missing_rows.get,
    )
    assert missing_report["result"] == "FAIL"
    assert missing_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID"

    mismatched_paths, mismatched_lengths, mismatched_rows = replace_receipt(mismatch_request_pair=True)
    mismatched_report = SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
        relative_paths=mismatched_paths, declared_lengths=mismatched_lengths,
        read_relative=mismatched_rows.get,
    )
    assert mismatched_report["result"] == "FAIL"
    assert mismatched_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID"

    duplicate_paths, duplicate_lengths, duplicate_rows = replace_receipt(duplicate_payload_key=True)
    duplicate_report = SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
        relative_paths=duplicate_paths, declared_lengths=duplicate_lengths,
        read_relative=duplicate_rows.get,
    )
    assert duplicate_report["result"] == "FAIL"
    assert duplicate_report["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID"
