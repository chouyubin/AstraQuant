"""Account-bound storage for user-supplied local minute replay datasets.

This store reuses the configured minute replay parser for CSV inputs and
normalizes explicit XLSX worksheets to that same parser contract. It records
the original local input and parser provenance under the existing profile
Lease; it never grants market-data rights or paper eligibility.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import secrets
import time
import threading
from typing import Any, Callable, Mapping
from urllib.parse import urlsplit
from uuid import uuid4

from aq_next.data.configured_minute_replay import (
    ConfiguredMinuteReplayDataset,
    ConfiguredMinuteReplayError,
    load_configured_minute_replay_csv,
    load_configured_minute_replay_csv_bytes,
)
from aq_next.data.minute_replay_spreadsheet import (
    MAX_XLSX_BYTES,
    MinuteReplaySpreadsheetError,
    convert_xlsx_to_csv,
    decode_xlsx_base64,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


STORE_DIRECTORY = "minute-replay-datasets"
MANIFEST_NAME = "dataset.json"
STORE_SCHEMA_ID = "AQN-USER-MINUTE-REPLAY-IMPORT/1"
DATASET_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,160}$")
_GENERATED_DATASET_ID_PATTERN = re.compile(r"^mrd_[0-9a-f]{32}$")
_FILE_PATTERN = re.compile(r"^entry-[0-9]{4}\.csv$")
_WORKBOOK_FILE_PATTERN = re.compile(r"^workbook-[0-9]{4}\.xlsx$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_SYMBOL_PATTERN = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_SOURCE_ID_PATTERN = re.compile(r"^USER_[A-Z0-9][A-Z0-9_.-]{0,58}$")
_MAX_ENTRIES = 64
_MAX_REQUEST_CSV_BYTES = 512_000
_MAX_NORMALIZED_IMPORT_BYTES = 32_000_000
_MAX_MANIFEST_BYTES = 1_000_000
_EVIDENCE_CLASS = "USER_CONFIGURED_LOCAL_MINUTE_REPLAY"
_CUSTOM_HTTP_PROVENANCE_KEYS = {
    "source_kind", "source_id", "origin", "retrieved_at", "http_status",
    "response_sha256", "normalized_mapping", "timestamp_unit", "timezone_name",
    "price_unit", "source_volume_unit", "replay_volume_unit", "method",
    "timestamp_basis",
}


# Only enumeration handles live here: no records, credentials, financial state,
# or persistent index. A token is single-use and belongs to one original Lease.
_SECURITY_DISCOVERY_LOCK = threading.RLock()
_SECURITY_DISCOVERIES = {}
_SECURITY_DISCOVERY_TIMER = None
_SECURITY_DISCOVERY_TTL = 86_400.0
_SECURITY_DISCOVERY_SWEEP = 1.0
_SECURITY_DISCOVERY_LIMIT = 8
_SECURITY_QUERY_LIMIT = 6
_MINUTE_DISCOVERY_LIMIT = 2
_MINUTE_DISCOVERY_TTL = 600.0
_SECURITY_CURSOR = re.compile(r"^isq_([a-f0-9]{32})_([a-f0-9]{32})$")


class _SecurityDiscovery:
    def __init__(self, lease, scope, iterator, signature, *, purpose="SECURITY_QUERY", ttl=None):
        self.lease = lease
        self.lifecycle = lease.observe_lifecycle()
        self.scope = scope
        self.iterator = iterator
        self.signature = signature
        self.key = secrets.token_hex(16)
        self.token = secrets.token_hex(16)
        self.purpose = purpose
        self.ttl = _SECURITY_DISCOVERY_TTL if ttl is None else ttl
        self.expires = time.monotonic() + self.ttl
        self.lock = threading.Lock()
        self.cancelled = threading.Event()
        self.scanned = 0
        self.page = 0

    def close_if_idle(self):
        if not self.lock.acquire(blocking=False):
            return False
        try:
            self.iterator.close()
            return True
        finally:
            self.lock.release()


def _open_security_enumeration(root):
    return os.scandir(root)


def _security_directory_signature(root):
    value = root.stat(follow_symlinks=False)
    return (value.st_dev, value.st_ino, value.st_mtime_ns, value.st_ctime_ns)


def _sweep_security_discoveries():
    global _SECURITY_DISCOVERY_TIMER
    stale = []
    with _SECURITY_DISCOVERY_LOCK:
        _SECURITY_DISCOVERY_TIMER = None
        for key, session in list(_SECURITY_DISCOVERIES.items()):
            if (session.cancelled.is_set() or time.monotonic() >= session.expires
                    or session.lease.lifecycle_state != "ACTIVE"
                    or session.lease.lifecycle_generation != session.lifecycle.lifecycle_generation):
                session.cancelled.set()
                stale.append(session)
        if _SECURITY_DISCOVERIES:
            _schedule_security_discovery_sweep()
    # Never close an iterator while its page is advancing it. That worker
    # sees cancellation and closes it in its own finally before returning.
    for session in stale:
        if session.close_if_idle():
            with _SECURITY_DISCOVERY_LOCK:
                if _SECURITY_DISCOVERIES.get(session.key) is session:
                    del _SECURITY_DISCOVERIES[session.key]


def _schedule_security_discovery_sweep():
    global _SECURITY_DISCOVERY_TIMER
    if _SECURITY_DISCOVERY_TIMER is None:
        timer = threading.Timer(_SECURITY_DISCOVERY_SWEEP, _sweep_security_discoveries)
        timer.daemon = True
        _SECURITY_DISCOVERY_TIMER = timer
        timer.start()


def _close_discovery_sessions(*, profile_lease, cursor, purpose, invalid_code):
    """Cancel only this original Lease's handles, including during closing."""
    if type(profile_lease) is not ProfileLease:
        raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_REQUIRED")
    match = _SECURITY_CURSOR.fullmatch(cursor) if type(cursor) is str else None
    if cursor is not None and match is None:
        raise MinuteReplayImportError(invalid_code)
    selected = []
    with _SECURITY_DISCOVERY_LOCK:
        for key, session in list(_SECURITY_DISCOVERIES.items()):
            if session.lease is profile_lease and session.purpose == purpose and (match is None or key == match[1]):
                # A consumed token may still cancel its own original session;
                # it cannot read a page or cross the Lease owner boundary.
                session.cancelled.set()
                selected.append(session)
    closed = 0
    for session in selected:
        if session.close_if_idle():
            closed += 1
            with _SECURITY_DISCOVERY_LOCK:
                if _SECURITY_DISCOVERIES.get(session.key) is session:
                    del _SECURITY_DISCOVERIES[session.key]
    return {"closed": closed, "pending": len(selected)-closed}


def close_ifind_saved_security_discoveries(*, profile_lease, cursor=None):
    return _close_discovery_sessions(profile_lease=profile_lease,cursor=cursor,
        purpose="SECURITY_QUERY",invalid_code="IFIND_SAVED_SECURITY_CURSOR_INVALID")


def close_ifind_minute_observation_pages(*, profile_lease, cursor=None):
    """Release only this Lease's manual directory pages; never auto queries."""
    return _close_discovery_sessions(profile_lease=profile_lease,cursor=cursor,
        purpose="MINUTE_OBSERVATION_PAGE",invalid_code="IFIND_MINUTE_DISCOVERY_CURSOR_INVALID")


class MinuteReplayImportError(ValueError):
    """Stable import/list/read refusal without upload bytes or local paths."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class ResolvedMinuteReplayDataset:
    dataset_id: str
    content_digest: str
    dataset: ConfiguredMinuteReplayDataset
    summary: Mapping[str, Any]


class MinuteReplayImportStore:
    """Persist immutable datasets beneath one existing account profile."""

    def __init__(self, account_root: str | Path, *, profile_lease: ProfileLease) -> None:
        if type(profile_lease) is not ProfileLease:
            raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_REQUIRED")
        try:
            root = Path(account_root).expanduser().absolute()
            leased_root = Path(profile_lease.profile_root).expanduser().absolute()
            if root.resolve() != leased_root.resolve():
                raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_MISMATCH")
            profile_lease.assert_owner()
        except MinuteReplayImportError:
            raise
        except Exception as exc:
            raise MinuteReplayImportError("MINUTE_REPLAY_PROFILE_LEASE_REQUIRED") from exc
        self.account_root = root
        self.profile_lease = profile_lease
        self.root = root / STORE_DIRECTORY
        self._lock = threading.RLock()

    def import_dataset(
        self,
        payload: object,
        *,
        source_provenance: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        label, entries = self._validate_payload(payload)
        source_provenance = self._validate_source_provenance(source_provenance)
        with self._lock:
            staging = None
            try:
                with self.profile_lease.commit_operation():
                    root = self._ensure_root()
                    staging = root / (".import-" + uuid4().hex)
                    self.profile_lease.assert_store_path(staging)
                    staging.mkdir(exist_ok=False)
                    parsed = []
                    normalized_total_bytes = 0
                    for index, request_entry in enumerate(entries):
                        xlsx_provenance = None
                        if "xlsx_base64" in request_entry:
                            raw_workbook = request_entry["_xlsx_bytes"]
                            try:
                                raw_csv = convert_xlsx_to_csv(
                                    raw_workbook,
                                    sheet_name=request_entry["sheet_name"],
                                    fields=request_entry["fields"],
                                )
                            except MinuteReplaySpreadsheetError as exc:
                                raise MinuteReplayImportError(exc.code) from None
                            workbook_file = f"workbook-{index:04d}.xlsx"
                            workbook_path = staging / workbook_file
                            self.profile_lease.assert_store_path(workbook_path)
                            self._write_new_file(workbook_path, raw_workbook)
                            xlsx_provenance = {
                                "source_format": "XLSX",
                                "workbook_file": workbook_file,
                                "sheet_name": request_entry["sheet_name"],
                                "workbook_sha256": hashlib.sha256(raw_workbook).hexdigest(),
                                "normalized_csv_sha256": hashlib.sha256(raw_csv).hexdigest(),
                            }
                        else:
                            raw_csv = request_entry["csv_text"].encode("utf-8", errors="strict")
                        normalized_total_bytes += len(raw_csv)
                        if normalized_total_bytes > _MAX_NORMALIZED_IMPORT_BYTES:
                            raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_SIZE_INVALID")
                        file_name = f"entry-{index:04d}.csv"
                        csv_path = staging / file_name
                        self.profile_lease.assert_store_path(csv_path)
                        self._write_new_file(csv_path, raw_csv)
                        try:
                            source = load_configured_minute_replay_csv(
                                csv_path,
                                source_id=request_entry["source_id"],
                                symbol=request_entry["symbol"],
                                exchange=request_entry["exchange"],
                                trade_date=request_entry["trade_date"],
                                timezone_name=request_entry["timezone_name"],
                                timestamp_basis=request_entry["timestamp_basis"],
                                volume_unit=request_entry["volume_unit"],
                                fields=request_entry["fields"],
                            )
                        except ConfiguredMinuteReplayError as exc:
                            raise MinuteReplayImportError(exc.code) from None
                        parsed.append((source, request_entry, file_name, xlsx_provenance))

                    parsed.sort(key=lambda item: (item[0].trade_date, item[0].symbol))
                    ConfiguredMinuteReplayDataset(
                        tuple(item[0] for item in parsed)
                    )
                    manifest_entries = [
                        self._entry_record(
                            source, request_entry, file_name, xlsx_provenance,
                        )
                        for source, request_entry, file_name, xlsx_provenance in parsed
                    ]
                    self._validate_response_entries(source_provenance, manifest_entries)
                    content_digest = self._content_digest(
                        manifest_entries, source_provenance,
                    )
                    existing = self._find_by_content_digest(root, content_digest)
                    if existing is not None:
                        self._remove_owned_staging(staging)
                        return self._summary(existing)

                    # The stable, content-derived suffix makes identical
                    # simultaneous imports converge on the same directory
                    # even when their Workbench/store instances do not share
                    # an in-memory lock.
                    dataset_id = "mrd_" + content_digest[:32]
                    manifest = {
                        "schema_id": STORE_SCHEMA_ID,
                        "dataset_id": dataset_id,
                        "label": label,
                        "content_digest": content_digest,
                        "created_at": datetime.now(timezone.utc).isoformat(),
                        "entries": manifest_entries,
                    }
                    if source_provenance is not None:
                        manifest["source_provenance"] = source_provenance
                    manifest_path = staging / MANIFEST_NAME
                    self.profile_lease.assert_store_path(manifest_path)
                    manifest_bytes = json.dumps(
                        manifest, ensure_ascii=True, sort_keys=True,
                        separators=(",", ":"), allow_nan=False,
                    ).encode("utf-8")
                    if len(manifest_bytes) > _MAX_MANIFEST_BYTES:
                        raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_SIZE_INVALID")
                    self._write_new_file(manifest_path, manifest_bytes)
                    destination = root / dataset_id
                    self.profile_lease.assert_store_path(destination)
                    self.profile_lease.assert_store_path(staging)
                    try:
                        os.replace(staging, destination)
                    except OSError:
                        # A separate caller may have published the same
                        # content while this request was parsing it.
                        existing = self._find_by_content_digest(root, content_digest)
                        if existing is None:
                            raise MinuteReplayImportError(
                                "MINUTE_REPLAY_STORE_UNAVAILABLE"
                            ) from None
                        self._remove_owned_staging(staging)
                        return self._summary(existing)
                return self._summary(manifest)
            except MinuteReplayImportError:
                if staging is not None:
                    self._remove_owned_staging(staging)
                raise
            except ProfileLeaseError as exc:
                if staging is not None:
                    self._remove_owned_staging(staging)
                code = (
                    "MINUTE_REPLAY_PROFILE_LEASE_REQUIRED"
                    if exc.code.startswith("PROFILE_LEASE_")
                    else "MINUTE_REPLAY_STORE_UNAVAILABLE"
                )
                raise MinuteReplayImportError(code) from None
            except Exception as exc:
                if staging is not None:
                    self._remove_owned_staging(staging)
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from exc

    def store_ifind_price_observation(self, source: Mapping[str, Any], raw: bytes, expected_rows: list, *, security_raw=None) -> dict[str, Any]:
        """Atomically retain original minute prices, never a replay input."""
        from .ifind_minute_observations import build_manifest, RESPONSE_FILE, SECURITY_RESPONSE_FILE
        try:
            manifest = build_manifest(source, raw, expected_rows, security_raw=security_raw)
        except Exception:
            raise MinuteReplayImportError("MINUTE_REPLAY_PRICE_SOURCE_INVALID") from None
        with self._lock:
            staging = None
            try:
                with self.profile_lease.commit_operation():
                    root = self._ensure_root()
                    destination = self.profile_lease.assert_store_path(root / manifest["dataset_id"])
                    if destination.exists():
                        existing = self._read_ifind_observation(manifest["dataset_id"])
                        if (existing.get("observation") or existing.get("price_observation"))["content_digest"] != manifest["content_digest"]:
                            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
                        return existing.get("observation") or existing["price_observation"]
                    staging = self.profile_lease.assert_store_path(root / (".import-" + uuid4().hex))
                    staging.mkdir(exist_ok=False)
                    self._write_new_file(self.profile_lease.assert_store_path(staging / RESPONSE_FILE), raw)
                    if security_raw is not None:
                        self._write_new_file(self.profile_lease.assert_store_path(staging / SECURITY_RESPONSE_FILE), security_raw)
                    self._write_new_file(self.profile_lease.assert_store_path(staging / MANIFEST_NAME),
                        json.dumps(manifest, ensure_ascii=True, sort_keys=True,
                                   separators=(",", ":"), allow_nan=False).encode("utf-8"))
                    try:
                        os.rename(staging, destination)
                    except OSError:
                        if not destination.exists():
                            raise
                        existing = self._read_ifind_observation(manifest["dataset_id"])
                        if (existing.get("observation") or existing["price_observation"])["content_digest"] != manifest["content_digest"]:
                            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
                        self._remove_owned_staging(staging)
                        return existing.get("observation") or existing["price_observation"]
                    return self._summary(manifest)
            except MinuteReplayImportError:
                if staging is not None:
                    self._remove_owned_staging(staging)
                raise
            except Exception:
                if staging is not None:
                    self._remove_owned_staging(staging)
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from None

    def store_ifind_minute_observation(self, source, raw, expected_rows, *, security_raw=None):
        if not isinstance(source, Mapping) or source.get("provider_contract_id") != "ifind_minute_observation":
            raise MinuteReplayImportError("MINUTE_REPLAY_PRICE_SOURCE_INVALID")
        return self.store_ifind_price_observation(source, raw, expected_rows, security_raw=security_raw)

    def read_price_observation(self, observation_id: object) -> dict[str, Any]:
        result = self._read_ifind_observation(observation_id)
        if "price_observation" not in result:
            raise MinuteReplayImportError("MINUTE_REPLAY_PRICE_OBSERVATION_REQUIRED")
        return result

    def read_ifind_minute_observation(self, observation_id: object) -> dict[str, Any]:
        result = self._read_ifind_observation(observation_id)
        if "observation" not in result:
            raise MinuteReplayImportError("IFIND_MINUTE_COMBINED_OBSERVATION_REQUIRED")
        return result

    def _read_ifind_observation(self, observation_id: object) -> dict[str, Any]:
        from .ifind_minute_observations import OBSERVATION_SCHEMAS, RESPONSE_FILE, SECURITY_RESPONSE_FILE, COMBINED_SECURITY_SCHEMA, MAX_RESPONSE_BYTES, read_observation
        if type(observation_id) is not str or not _GENERATED_DATASET_ID_PATTERN.fullmatch(observation_id):
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_ID_INVALID")
        with self.profile_lease.operation(), self._lock:
            try:
                directory = self.profile_lease.assert_store_path(self.root / observation_id)
                manifest = self._read_manifest(directory)
                if manifest["schema_id"] not in OBSERVATION_SCHEMAS:
                    raise MinuteReplayImportError("MINUTE_REPLAY_PRICE_OBSERVATION_REQUIRED")
                response_path = self.profile_lease.assert_store_path(directory / RESPONSE_FILE)
                with response_path.open("rb") as stream:
                    raw = stream.read(MAX_RESPONSE_BYTES + 1)
                security_raw = None
                if manifest["schema_id"] == COMBINED_SECURITY_SCHEMA:
                    path = self.profile_lease.assert_store_path(directory / SECURITY_RESPONSE_FILE)
                    with path.open("rb") as stream:
                        security_raw = stream.read(MAX_RESPONSE_BYTES + 1)
                return read_observation(manifest, raw, security_raw=security_raw)
            except MinuteReplayImportError:
                raise
            except Exception:
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID") from None

    def discover_ifind_minute_observations(self, *, symbol, start, end, limit=20, scan_limit=256):
        """Bounded candidates, never a claim of complete or latest history."""
        from itertools import islice
        from .ifind_minute_observations import COMBINED_SCHEMAS
        from .ifind_history import _minute_time
        if (type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", symbol) is None
                or type(limit) is not int or not 1 <= limit <= 50
                or type(scan_limit) is not int or not limit <= scan_limit <= 256):
            raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_REQUEST_INVALID")
        try:
            begin, finish = _minute_time(start), _minute_time(end)
            if begin > finish:
                raise ValueError()
        except Exception:
            raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_REQUEST_INVALID") from None
        with self.profile_lease.operation(), self._lock:
            try:
                root = self.profile_lease.assert_store_path(self.root)
                entries = list(islice(root.iterdir(), scan_limit + 1)) if root.exists() else []
                truncated = len(entries) > scan_limit
                observations, unavailable = [], []
                for entry in entries[:scan_limit]:
                    if not _GENERATED_DATASET_ID_PATTERN.fullmatch(entry.name):
                        continue
                    try:
                        manifest = self._read_manifest(entry)
                        if manifest["schema_id"] not in COMBINED_SCHEMAS or manifest["symbol"] != symbol:
                            continue
                        if _minute_time(manifest["end"]) < begin or _minute_time(manifest["start"]) > finish:
                            continue
                        observations.append(self.read_ifind_minute_observation(entry.name)["observation"])
                    except MinuteReplayImportError as exc:
                        unavailable.append({"observation_id": entry.name, "code": exc.code})
                observations.sort(key=lambda row: (row["retrieved_at"], row["observation_id"]), reverse=True)
                omitted = max(0, len(observations) - limit)
                return {"schema_id": "AQN-IFIND-MINUTE-DISCOVERY/1", "symbol": symbol,
                    "requested_start": begin.isoformat(), "requested_end": finish.isoformat(),
                    "observations": observations[:limit], "unavailable": unavailable,
                    "scanned_count": min(len(entries), scan_limit), "scan_limit": scan_limit,
                    "truncated": truncated or bool(omitted), "omitted_matching_count": omitted,
                    "scope": "BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY", "read_only": True}
            except MinuteReplayImportError:
                raise
            except Exception:
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from None

    def discover_ifind_minute_observation_page(self, *, symbol, start, end, cursor=None):
        """Advance one local enumeration page; no fixed historical snapshot claim."""
        from .ifind_minute_observations import COMBINED_SCHEMAS
        from .ifind_history import _minute_time
        invalid = "IFIND_MINUTE_DISCOVERY_CURSOR_INVALID"
        if type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)",symbol) is None:
            raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_REQUEST_INVALID")
        try:
            begin, finish = _minute_time(start), _minute_time(end)
            if begin > finish:
                raise ValueError()
        except Exception:
            raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_REQUEST_INVALID") from None
        if cursor is not None and (type(cursor) is not str or _SECURITY_CURSOR.fullmatch(cursor) is None):
            raise MinuteReplayImportError(invalid)
        scope = ("MINUTE_OBSERVATION_PAGE",symbol,begin.isoformat(),finish.isoformat())
        observations, unavailable = [], []
        session = None
        locked = keep = exhausted = False
        scanned = 0
        with self.profile_lease.operation(), self._lock:
            try:
                root = self.profile_lease.assert_store_path(self.root)
                if cursor is None:
                    if root.exists():
                        signature = _security_directory_signature(root)
                        iterator = _open_security_enumeration(root)
                        try:
                            session = _SecurityDiscovery(self.profile_lease,scope,iterator,signature,
                                purpose="MINUTE_OBSERVATION_PAGE",ttl=_MINUTE_DISCOVERY_TTL)
                            session.lock.acquire()
                            locked = True
                            with _SECURITY_DISCOVERY_LOCK:
                                if (len(_SECURITY_DISCOVERIES) >= _SECURITY_DISCOVERY_LIMIT
                                        or sum(item.purpose == "MINUTE_OBSERVATION_PAGE" for item in _SECURITY_DISCOVERIES.values()) >= _MINUTE_DISCOVERY_LIMIT):
                                    raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_LIMIT")
                                _SECURITY_DISCOVERIES[session.key] = session
                                _schedule_security_discovery_sweep()
                        except Exception:
                            iterator.close()
                            raise
                    else:
                        exhausted = True
                else:
                    match = _SECURITY_CURSOR.fullmatch(cursor)
                    with _SECURITY_DISCOVERY_LOCK:
                        candidate = _SECURITY_DISCOVERIES.get(match[1])
                        if (candidate is None or candidate.lease is not self.profile_lease
                                or candidate.purpose != "MINUTE_OBSERVATION_PAGE" or candidate.scope != scope
                                or candidate.token != match[2] or candidate.cancelled.is_set()
                                or time.monotonic() >= candidate.expires or not candidate.lock.acquire(blocking=False)):
                            raise MinuteReplayImportError(invalid)
                        session = candidate
                        locked = True
                        session.token = secrets.token_hex(16)
                    self.profile_lease.revalidate_lifecycle(session.lifecycle)
                if session is not None and (not root.exists() or _security_directory_signature(root) != session.signature):
                    raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_CHANGED")
                page_started = time.monotonic()
                while (session is not None and scanned < 256 and len(observations) < 20
                        and (scanned == 0 or time.monotonic()-page_started < 0.25)):
                    if session.cancelled.is_set():
                        raise MinuteReplayImportError(invalid)
                    try:
                        entry = root / next(session.iterator).name
                    except StopIteration:
                        exhausted = True
                        break
                    scanned += 1
                    if not _GENERATED_DATASET_ID_PATTERN.fullmatch(entry.name):
                        continue
                    try:
                        manifest = self._read_manifest(entry)
                        if manifest["schema_id"] not in COMBINED_SCHEMAS or manifest["symbol"] != symbol:
                            continue
                        if _minute_time(manifest["end"]) < begin or _minute_time(manifest["start"]) > finish:
                            continue
                        observations.append(self.read_ifind_minute_observation(entry.name)["observation"])
                    except MinuteReplayImportError as exc:
                        unavailable.append({"observation_id":entry.name,"code":exc.code})
                if session is not None:
                    self.profile_lease.revalidate_lifecycle(session.lifecycle)
                    if session.cancelled.is_set():
                        raise MinuteReplayImportError(invalid)
                    if not root.exists() or _security_directory_signature(root) != session.signature:
                        raise MinuteReplayImportError("IFIND_MINUTE_DISCOVERY_CHANGED")
                    session.scanned += scanned
                    session.page += 1
                keep = session is not None and not exhausted
                next_cursor = None
                if keep:
                    with _SECURITY_DISCOVERY_LOCK:
                        if session.cancelled.is_set() or _SECURITY_DISCOVERIES.get(session.key) is not session:
                            raise MinuteReplayImportError(invalid)
                        session.expires = time.monotonic()+session.ttl
                        next_cursor = f"isq_{session.key}_{session.token}"
                return {"schema_id":"AQN-IFIND-MINUTE-DISCOVERY-PAGE/1","provider_id":"IFIND",
                    "symbol":symbol,"requested_start":begin.isoformat(),"requested_end":finish.isoformat(),
                    "observations":observations,"unavailable":unavailable,"next_cursor":next_cursor,
                    "scanned_count":scanned,"scan_limit":256,"page_number":session.page if session else 1,
                    "scanned_total":session.scanned if session else 0,"truncated":next_cursor is not None,
                    "discovery_id":f"isd_{session.key if session else secrets.token_hex(16)}",
                    "scope":"BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY","read_only":True,
                    "directory_consistency":"METADATA_CHECKED_NOT_SNAPSHOT",
                    "cursor_idle_timeout_seconds":int(_MINUTE_DISCOVERY_TTL),"page_time_budget_ms":250,
                    "model_input_authorized":False,"paper_data_eligible":False,"execution_authority":False}
            except MinuteReplayImportError:
                keep = False
                raise
            except ProfileLeaseError:
                keep = False
                raise MinuteReplayImportError(invalid) from None
            except Exception:
                keep = False
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from None
            finally:
                if session is not None and locked:
                    try:
                        if not keep or session.cancelled.is_set():
                            with _SECURITY_DISCOVERY_LOCK:
                                _SECURITY_DISCOVERIES.pop(session.key,None)
                            session.iterator.close()
                    finally:
                        session.lock.release()

    def find_ifind_saved_security_query(self, *, symbol, source_revision, knowledge_cutoff,
                                       not_before, scan_limit=256, cursor=None):
        """A bounded original query hint; every use must perform entity lookup again."""
        from .ifind_minute_observations import COMBINED_SECURITY_SCHEMA
        if (type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.BJ", symbol) is None
                or type(source_revision) is not str or re.fullmatch(r"dsr_[a-f0-9]{32}",source_revision) is None
                or type(scan_limit) is not int or not 1 <= scan_limit <= 256
                or not isinstance(knowledge_cutoff,datetime) or knowledge_cutoff.tzinfo is None
                or knowledge_cutoff.utcoffset() is None
                or not isinstance(not_before,datetime) or not_before.tzinfo is None or not_before.utcoffset() is None
                or not_before > knowledge_cutoff):
            raise MinuteReplayImportError("IFIND_SAVED_SECURITY_SCOPE_INVALID")
        if cursor is not None and (type(cursor) is not str or _SECURITY_CURSOR.fullmatch(cursor) is None):
            raise MinuteReplayImportError("IFIND_SAVED_SECURITY_CURSOR_INVALID")
        scope = (symbol,source_revision,knowledge_cutoff.isoformat(),not_before.isoformat())
        counts = {"outside_window_count":0,"future_count":0,"revision_mismatch_count":0}
        unavailable, selected, scanned = [], None, 0
        session = None
        page_locked = False
        keep = False
        exhausted = False
        with self.profile_lease.operation(), self._lock:
            try:
                root = self.profile_lease.assert_store_path(self.root)
                if cursor is None:
                    if root.exists():
                        signature = _security_directory_signature(root)
                        iterator = _open_security_enumeration(root)
                        try:
                            session = _SecurityDiscovery(self.profile_lease,scope,iterator,signature)
                            session.lock.acquire()
                            page_locked = True
                            with _SECURITY_DISCOVERY_LOCK:
                                if (len(_SECURITY_DISCOVERIES) >= _SECURITY_DISCOVERY_LIMIT
                                        or sum(item.purpose == "SECURITY_QUERY" for item in _SECURITY_DISCOVERIES.values()) >= _SECURITY_QUERY_LIMIT):
                                    raise MinuteReplayImportError("IFIND_SAVED_SECURITY_DISCOVERY_LIMIT")
                                _SECURITY_DISCOVERIES[session.key] = session
                                _schedule_security_discovery_sweep()
                        except Exception:
                            iterator.close()
                            raise
                    else:
                        exhausted = True
                else:
                    match = _SECURITY_CURSOR.fullmatch(cursor)
                    with _SECURITY_DISCOVERY_LOCK:
                        candidate = _SECURITY_DISCOVERIES.get(match[1])
                        if (candidate is None or candidate.lease is not self.profile_lease
                                or candidate.token != match[2] or candidate.scope != scope
                                or candidate.cancelled.is_set() or time.monotonic() >= candidate.expires
                                or not candidate.lock.acquire(blocking=False)):
                            raise MinuteReplayImportError("IFIND_SAVED_SECURITY_CURSOR_INVALID")
                        session = candidate
                        page_locked = True
                        session.token = secrets.token_hex(16)
                    self.profile_lease.revalidate_lifecycle(session.lifecycle)
                if session is not None and (not root.exists() or _security_directory_signature(root) != session.signature):
                    raise MinuteReplayImportError("IFIND_SAVED_SECURITY_DISCOVERY_CHANGED")
                page_started = time.monotonic()
                while (session is not None and scanned < scan_limit
                        and (scanned == 0 or time.monotonic()-page_started < 0.25)):
                    if session.cancelled.is_set():
                        raise MinuteReplayImportError("IFIND_SAVED_SECURITY_CURSOR_INVALID")
                    try:
                        entry = root / next(session.iterator).name
                    except StopIteration:
                        exhausted = True
                        break
                    scanned += 1
                    if not _GENERATED_DATASET_ID_PATTERN.fullmatch(entry.name):
                        continue
                    try:
                        manifest = self._read_manifest(entry)
                        if manifest["schema_id"] != COMBINED_SECURITY_SCHEMA or manifest["symbol"] != symbol:
                            continue
                        if manifest["source_revision_status"] != "TRACKED" or manifest["source_revision"] != source_revision:
                            counts["revision_mismatch_count"] += 1
                            continue
                        entity_time = datetime.fromisoformat(manifest["security"]["retrieved_at"].replace("Z","+00:00"))
                        stored_time = datetime.fromisoformat(manifest["created_at"].replace("Z","+00:00"))
                        if entity_time > knowledge_cutoff or stored_time > knowledge_cutoff:
                            counts["future_count"] += 1
                            continue
                        if entity_time < not_before:
                            counts["outside_window_count"] += 1
                            continue
                        observation = self.read_ifind_minute_observation(entry.name)["observation"]
                        security = observation["security"]
                        selected = {"symbol":symbol,"query":security["query"],"name":security["name"],
                            "observation_id":entry.name,"content_digest":observation["content_digest"],
                            "source_revision":source_revision,"security_response_sha256":security["response_sha256"],
                            "source_response_sha256":observation["response_sha256"],
                            "security_retrieved_at":security["retrieved_at"],
                            "observation_retrieved_at":observation["retrieved_at"]}
                        break
                    except MinuteReplayImportError as exc:
                        unavailable.append({"observation_id":entry.name,"code":exc.code})
                if session is not None:
                    self.profile_lease.revalidate_lifecycle(session.lifecycle)
                    if session.cancelled.is_set():
                        raise MinuteReplayImportError("IFIND_SAVED_SECURITY_CURSOR_INVALID")
                    if not root.exists() or _security_directory_signature(root) != session.signature:
                        raise MinuteReplayImportError("IFIND_SAVED_SECURITY_DISCOVERY_CHANGED")
                    session.scanned += scanned
                    session.page += 1
                truncated = not exhausted
                keep = session is not None and selected is None and not exhausted
                next_cursor = None
                if keep:
                    with _SECURITY_DISCOVERY_LOCK:
                        if session.cancelled.is_set() or _SECURITY_DISCOVERIES.get(session.key) is not session:
                            raise MinuteReplayImportError("IFIND_SAVED_SECURITY_CURSOR_INVALID")
                        session.expires = time.monotonic() + _SECURITY_DISCOVERY_TTL
                        next_cursor = f"isq_{session.key}_{session.token}"
                codes = []
                for count,code in ((counts["outside_window_count"],"IFIND_SAVED_SECURITY_OUTSIDE_WINDOW"),
                        (counts["future_count"],"IFIND_SAVED_SECURITY_AFTER_CUTOFF"),
                        (counts["revision_mismatch_count"],"IFIND_SAVED_SECURITY_REVISION_MISMATCH"),
                        (len(unavailable),"IFIND_SAVED_SECURITY_RECORD_UNAVAILABLE"),
                        (truncated,"IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED")):
                    if count: codes.append(code)
                if selected is None: codes.append("IFIND_SAVED_SECURITY_QUERY_NOT_FOUND")
                return {"schema_id":"AQN-IFIND-SAVED-SECURITY-QUERY/1","provider_id":"IFIND","symbol":symbol,
                    "status":"FOUND" if selected else "NOT_READY","selection":selected,
                    "reason_code":None if selected else "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND",
                    "source_revision":source_revision,"source_revision_status":"TRACKED",
                    "knowledge_cutoff":knowledge_cutoff.isoformat(),"not_before":not_before.isoformat(),
                    "scanned_count":scanned,"scan_limit":scan_limit,"truncated":truncated,
                    "unavailable":unavailable,"limitations":codes,**counts,
                    "next_cursor":next_cursor,"cursor_idle_timeout_seconds":int(_SECURITY_DISCOVERY_TTL),
                    "discovery_state":"FOUND" if selected else "EXHAUSTED" if exhausted else "IN_PROGRESS",
                    "page_time_budget_ms":250,
                    "page_number":session.page if session else 1,
                    "scanned_total":session.scanned if session else 0,
                    "coverage":"BOUNDED_LIVE_DIRECTORY_NOT_COMPLETE_HISTORY",
                    "directory_consistency":"METADATA_CHECKED_NOT_SNAPSHOT",
                    "selection_scope":"BOUNDED_SAVED_CANDIDATES_NOT_LATEST",
                    "requires_entity_recheck":True,"read_only":True,
                    "source_authenticity":"UNVERIFIED","rights_status":"UNKNOWN",
                    "paper_data_eligible":False,"model_input_authorized":False,"execution_authority":False}
            except MinuteReplayImportError:
                keep = False
                raise
            except ProfileLeaseError:
                keep = False
                raise MinuteReplayImportError("IFIND_SAVED_SECURITY_CURSOR_INVALID") from None
            except Exception:
                keep = False
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from None
            finally:
                if session is not None and page_locked:
                    if not keep or session.cancelled.is_set():
                        with _SECURITY_DISCOVERY_LOCK:
                            _SECURITY_DISCOVERIES.pop(session.key,None)
                        session.iterator.close()
                    session.lock.release()

    def list_price_observations(self) -> list[dict[str, Any]]:
        """Legacy strict projection; incomplete catalogs are never silently empty."""
        catalog = self.list_price_observation_catalog()
        if catalog["unavailable"]:
            raise MinuteReplayImportError(catalog["unavailable"][0]["code"])
        return catalog["observations"]

    def list_price_observation_catalog(self) -> dict[str, Any]:
        """Show verified observations alongside bounded, non-selectable failures."""
        from .ifind_minute_observations import SCHEMA, EVIDENCE_CLASS
        with self.profile_lease.operation(), self._lock:
            try:
                root = self.profile_lease.assert_store_path(self.root)
                if not root.exists():
                    return {"observations": [], "unavailable": [], "unavailable_count": 0,
                            "unavailable_truncated": False}
                observations, unavailable, unavailable_count = [], [], 0
                for directory in sorted(root.iterdir(), key=lambda item: item.name):
                    if not _GENERATED_DATASET_ID_PATTERN.fullmatch(directory.name):
                        continue
                    evidence_class = "UNKNOWN"
                    try:
                        manifest = self._read_manifest(directory)
                        if manifest["schema_id"] != SCHEMA:
                            continue
                        evidence_class = EVIDENCE_CLASS
                        observations.append(self.read_price_observation(directory.name)["price_observation"])
                    except MinuteReplayImportError as exc:
                        unavailable_count += 1
                        if len(unavailable) < 100:
                            unavailable.append({"dataset_id": directory.name, "code": exc.code,
                                                "evidence_class": evidence_class})
                return {"observations": sorted(observations,
                            key=lambda item: (item["retrieved_at"], item["observation_id"]), reverse=True),
                        "unavailable": unavailable, "unavailable_count": unavailable_count,
                        "unavailable_truncated": unavailable_count > len(unavailable)}
            except (MinuteReplayImportError, ProfileLeaseError):
                raise
            except Exception:
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from None

    def list_datasets(self) -> list[dict[str, Any]]:
        with self._lock:
            try:
                root = self.profile_lease.assert_store_path(self.root)
                if not root.exists():
                    return []
                if not root.is_dir():
                    raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE")
                manifests = []
                for directory in sorted(root.iterdir(), key=lambda item: item.name):
                    if not _GENERATED_DATASET_ID_PATTERN.fullmatch(directory.name):
                        continue
                    manifest = self._read_manifest(directory)
                    if manifest["schema_id"] != STORE_SCHEMA_ID:
                        continue
                    manifests.append(self._summary(manifest))
            except MinuteReplayImportError:
                raise
            except Exception as exc:
                raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE") from exc
            return sorted(
                manifests,
                key=lambda row: (
                    row["start_date"], row["end_date"], row["label"], row["dataset_id"],
                ),
            )

    def resolve(self, dataset_id: object) -> ResolvedMinuteReplayDataset:
        if (
            type(dataset_id) is not str
            or not DATASET_ID_PATTERN.fullmatch(dataset_id)
            or not _GENERATED_DATASET_ID_PATTERN.fullmatch(dataset_id)
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_ID_INVALID")
        with self._lock:
            try:
                root = self.profile_lease.assert_store_path(self.root)
                directory = self.profile_lease.assert_store_path(root / dataset_id)
                if not directory.is_dir():
                    raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_NOT_FOUND")
                manifest_path = self.profile_lease.assert_store_path(
                    directory / MANIFEST_NAME
                )
                with manifest_path.open("rb") as stream:
                    manifest_bytes = stream.read(_MAX_MANIFEST_BYTES + 1)

                def read_payload(name: str) -> bytes:
                    # The pure validator only requests validated, single-file
                    # names. Preserve the original Lease check at every read.
                    file_path = self.profile_lease.assert_store_path(directory / name)
                    limit = (
                        MAX_XLSX_BYTES if name.endswith(".xlsx")
                        else _MAX_NORMALIZED_IMPORT_BYTES
                    )
                    with file_path.open("rb") as stream:
                        return stream.read(limit + 1)

                manifest, dataset, _required_files = _validate_dataset_payloads(
                    dataset_id, manifest_bytes, read_payload,
                )
                return ResolvedMinuteReplayDataset(
                    dataset_id=dataset_id,
                    content_digest=manifest["content_digest"],
                    dataset=dataset,
                    summary=self._summary(manifest),
                )
            except MinuteReplayImportError:
                raise
            except ProfileLeaseError:
                raise MinuteReplayImportError(
                    "MINUTE_REPLAY_STORE_UNAVAILABLE"
                ) from None
            except ConfiguredMinuteReplayError:
                raise MinuteReplayImportError(
                    "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
                ) from None
            except Exception as exc:
                raise MinuteReplayImportError(
                    "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
                ) from exc

    def _validate_payload(self, payload: object) -> tuple[str, list[dict[str, Any]]]:
        if type(payload) is not dict or set(payload) != {"label", "entries"}:
            raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_REQUEST_INVALID")
        label = payload["label"]
        if type(label) is not str or not label.strip() or len(label.strip()) > 80:
            raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_LABEL_INVALID")
        entries = payload["entries"]
        if type(entries) is not list or not 1 <= len(entries) <= _MAX_ENTRIES:
            raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_ENTRIES_INVALID")
        common = {
            "source_id", "symbol", "exchange", "trade_date", "timezone_name",
            "timestamp_basis", "volume_unit", "fields",
        }
        csv_required = common | {"csv_text"}
        xlsx_required = common | {"xlsx_base64", "sheet_name"}
        normalized = []
        total_bytes = 0
        for entry in entries:
            if (
                type(entry) is not dict
                or set(entry) not in (csv_required, xlsx_required)
            ):
                raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_ENTRY_INVALID")
            if any(
                type(entry[key]) is not str
                for key in (
                    "source_id", "symbol", "exchange", "trade_date", "timezone_name",
                    "timestamp_basis", "volume_unit",
                )
            ):
                raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_ENTRY_INVALID")
            request_entry = dict(entry)
            if set(entry) == csv_required:
                try:
                    raw_input = entry["csv_text"].encode("utf-8", errors="strict")
                except (AttributeError, UnicodeEncodeError):
                    raise MinuteReplayImportError(
                        "MINUTE_REPLAY_IMPORT_ENTRY_INVALID"
                    ) from None
            else:
                if type(entry["xlsx_base64"]) is not str or type(entry["sheet_name"]) is not str:
                    raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_ENTRY_INVALID")
                try:
                    raw_input = decode_xlsx_base64(entry["xlsx_base64"])
                except MinuteReplaySpreadsheetError as exc:
                    raise MinuteReplayImportError(exc.code) from None
                if not entry["sheet_name"].strip():
                    raise MinuteReplayImportError("MINUTE_REPLAY_XLSX_SHEET_NAME_REQUIRED")
                request_entry["_xlsx_bytes"] = raw_input
            total_bytes += len(raw_input)
            if total_bytes > _MAX_REQUEST_CSV_BYTES:
                raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_SIZE_INVALID")
            if (
                type(entry["fields"]) is not dict
                or any(
                    type(key) is not str or type(value) is not str
                    for key, value in entry["fields"].items()
                )
            ):
                raise MinuteReplayImportError("MINUTE_REPLAY_IMPORT_ENTRY_INVALID")
            normalized.append(request_entry)
        return label.strip(), normalized

    def _ensure_root(self) -> Path:
        root = self.profile_lease.assert_store_path(self.root)
        if not root.exists():
            with self.profile_lease.commit_operation():
                self.profile_lease.assert_store_path(root)
                root.mkdir(parents=False, exist_ok=True)
        if not root.is_dir():
            raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE")
        return root

    @staticmethod
    def _write_new_file(path: Path, raw: bytes) -> None:
        with path.open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())

    def _remove_owned_staging(self, staging: Path) -> None:
        try:
            safe = self.profile_lease.assert_store_path(staging)
            if safe.name.startswith(".import-") and safe.is_dir():
                with self.profile_lease.commit_operation():
                    self.profile_lease.assert_store_path(safe)
                    shutil.rmtree(safe)
        except (FileNotFoundError, ProfileLeaseError, OSError):
            return

    @staticmethod
    def _entry_record(
        source, request_entry, file_name: str,
        xlsx_provenance: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        record = {
            "file": file_name,
            "source_id": source.source_id,
            "symbol_code": source.symbol.split(".", 1)[0],
            "symbol": source.symbol,
            "exchange": source.exchange,
            "trade_date": source.trade_date,
            "timezone_name": source.timezone_name,
            "timestamp_basis": source.timestamp_basis,
            "volume_unit": source.volume_unit,
            "fields": dict(request_entry["fields"]),
            "source_file_sha256": source.source_file_sha256,
            "bar_count": len(source.bars),
        }
        if xlsx_provenance is not None:
            record["xlsx_provenance"] = dict(xlsx_provenance)
        return record

    @staticmethod
    def _content_digest(
        entries: list[dict[str, Any]],
        source_provenance: Mapping[str, Any] | None = None,
    ) -> str:
        content_entries = []
        for entry in sorted(entries, key=lambda row: (row["trade_date"], row["symbol"])):
            content_entry = {
                key: entry[key]
                for key in (
                    "source_id", "symbol_code", "symbol", "exchange", "trade_date",
                    "timezone_name", "timestamp_basis", "volume_unit", "fields",
                    "source_file_sha256", "bar_count",
                )
            }
            if "xlsx_provenance" in entry:
                content_entry["xlsx_provenance"] = {
                    key: entry["xlsx_provenance"][key]
                    for key in (
                        "source_format", "sheet_name", "workbook_sha256",
                        "normalized_csv_sha256",
                    )
                }
            content_entries.append(content_entry)
        digest_payload = {"schema_id": STORE_SCHEMA_ID, "entries": content_entries}
        if source_provenance is not None:
            digest_payload["source_provenance"] = dict(source_provenance)
        raw = json.dumps(
            digest_payload,
            ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _find_by_content_digest(self, root: Path, content_digest: str):
        for directory in sorted(root.iterdir(), key=lambda item: item.name):
            if not _GENERATED_DATASET_ID_PATTERN.fullmatch(directory.name):
                continue
            manifest = self._read_manifest(directory)
            if manifest["content_digest"] == content_digest:
                return manifest
        return None

    def _read_manifest(self, directory: Path) -> dict[str, Any]:
        safe_directory = self.profile_lease.assert_store_path(directory)
        if (
            not _GENERATED_DATASET_ID_PATTERN.fullmatch(safe_directory.name)
            or not safe_directory.is_dir()
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_NOT_FOUND")
        path = self.profile_lease.assert_store_path(safe_directory / MANIFEST_NAME)
        try:
            with path.open("rb") as stream:
                raw = stream.read(_MAX_MANIFEST_BYTES + 1)
        except Exception as exc:
            raise MinuteReplayImportError(
                "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
            ) from exc
        return self._parse_manifest(safe_directory.name, raw)

    @classmethod
    def _parse_manifest(cls, dataset_id: str, raw: bytes) -> dict[str, Any]:
        """Parse the original manifest without opening a profile or file."""
        if (
            type(dataset_id) is not str
            or _GENERATED_DATASET_ID_PATTERN.fullmatch(dataset_id) is None
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_ID_INVALID")
        def unique_object(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate manifest key")
                result[key] = value
            return result

        def reject_constant(_value):
            raise ValueError("non-finite manifest value")

        try:
            if type(raw) is not bytes or not raw or len(raw) > _MAX_MANIFEST_BYTES:
                raise ValueError("manifest size")
            manifest = json.loads(
                raw.decode("utf-8", errors="strict"),
                object_pairs_hook=unique_object, parse_constant=reject_constant,
            )
        except Exception as exc:
            raise MinuteReplayImportError(
                "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
            ) from exc
        from .ifind_minute_observations import OBSERVATION_SCHEMAS, validate_manifest
        if type(manifest) is dict and manifest.get("schema_id") in OBSERVATION_SCHEMAS:
            try:
                return validate_manifest(manifest, dataset_id)
            except Exception:
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID") from None
        required_manifest_keys = {
            "schema_id", "dataset_id", "label", "content_digest", "created_at", "entries",
        }
        if (
            type(manifest) is not dict
            or set(manifest) not in (
                required_manifest_keys,
                required_manifest_keys | {"source_provenance"},
            )
            or (
                "source_provenance" in manifest
                and manifest["source_provenance"] is None
            )
            or manifest.get("schema_id") != STORE_SCHEMA_ID
            or manifest.get("dataset_id") != dataset_id
            or type(manifest.get("label")) is not str
            or not manifest["label"].strip()
            or len(manifest["label"]) > 80
            or type(manifest.get("content_digest")) is not str
            or _SHA256_PATTERN.fullmatch(manifest["content_digest"]) is None
            or type(manifest.get("created_at")) is not str
            or type(manifest.get("entries")) is not list
            or not 1 <= len(manifest["entries"]) <= _MAX_ENTRIES
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
        try:
            created_at = datetime.fromisoformat(manifest["created_at"])
        except ValueError:
            raise MinuteReplayImportError(
                "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
            ) from None
        if created_at.tzinfo is None or created_at.utcoffset() is None:
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
        source_provenance = cls._validate_source_provenance(
            manifest.get("source_provenance"),
        )
        expected_keys = {
            "file", "source_id", "symbol_code", "symbol", "exchange", "trade_date",
            "timezone_name", "timestamp_basis", "volume_unit", "fields",
            "source_file_sha256", "bar_count",
        }
        seen_symbol_days = set()
        stored_files = []
        for entry in manifest["entries"]:
            if (
                type(entry) is not dict
                or (
                    set(entry) != expected_keys
                    and set(entry) != expected_keys | {"xlsx_provenance"}
                )
                or type(entry.get("file")) is not str
                or _FILE_PATTERN.fullmatch(entry["file"]) is None
                or type(entry.get("source_id")) is not str
                or _SOURCE_ID_PATTERN.fullmatch(entry["source_id"]) is None
                or type(entry.get("symbol_code")) is not str
                or re.fullmatch(r"[0-9]{6}", entry["symbol_code"]) is None
                or type(entry.get("symbol")) is not str
                or _SYMBOL_PATTERN.fullmatch(entry["symbol"]) is None
                or entry["symbol"][:6] != entry["symbol_code"]
                or type(entry.get("exchange")) is not str
                or entry["exchange"] not in {"SSE", "SZSE", "BSE"}
                or entry["symbol"][7:] != {
                    "SSE": "SH", "SZSE": "SZ", "BSE": "BJ",
                }[entry["exchange"]]
                or type(entry.get("trade_date")) is not str
                or type(entry.get("timezone_name")) is not str
                or entry["timezone_name"] != "Asia/Shanghai"
                or type(entry.get("timestamp_basis")) is not str
                or entry["timestamp_basis"] not in {"START", "END"}
                or type(entry.get("volume_unit")) is not str
                or entry["volume_unit"] not in {"SHARE", "LOT_100"}
                or type(entry.get("source_file_sha256")) is not str
                or _SHA256_PATTERN.fullmatch(entry["source_file_sha256"]) is None
                or type(entry.get("bar_count")) is not int
                or entry["bar_count"] <= 0
                or type(entry.get("fields")) is not dict
                or any(
                    type(key) is not str or type(value) is not str or not value.strip()
                    for key, value in entry["fields"].items()
                )
                or not {
                    "timestamp", "open", "high", "low", "close", "volume",
                }.issubset(entry["fields"])
                or set(entry["fields"]) - {
                    "timestamp", "open", "high", "low", "close", "volume", "amount",
                }
            ):
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
            try:
                parsed_date = date.fromisoformat(entry["trade_date"])
            except ValueError:
                raise MinuteReplayImportError(
                    "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
                ) from None
            if parsed_date.isoformat() != entry["trade_date"]:
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
            stored_files.append(entry["file"])
            if "xlsx_provenance" in entry:
                provenance = entry["xlsx_provenance"]
                provenance_keys = {
                    "source_format", "workbook_file", "sheet_name",
                    "workbook_sha256", "normalized_csv_sha256",
                }
                if (
                    type(provenance) is not dict
                    or set(provenance) != provenance_keys
                    or provenance.get("source_format") != "XLSX"
                    or type(provenance.get("workbook_file")) is not str
                    or _WORKBOOK_FILE_PATTERN.fullmatch(provenance["workbook_file"]) is None
                    or type(provenance.get("sheet_name")) is not str
                    or not provenance["sheet_name"].strip()
                    or len(provenance["sheet_name"]) > 31
                    or type(provenance.get("workbook_sha256")) is not str
                    or _SHA256_PATTERN.fullmatch(provenance["workbook_sha256"]) is None
                    or type(provenance.get("normalized_csv_sha256")) is not str
                    or _SHA256_PATTERN.fullmatch(provenance["normalized_csv_sha256"]) is None
                    or provenance["normalized_csv_sha256"] != entry["source_file_sha256"]
                ):
                    raise MinuteReplayImportError(
                        "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
                    )
                stored_files.append(provenance["workbook_file"])
            symbol_day = (entry["symbol"], entry["trade_date"])
            if symbol_day in seen_symbol_days:
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
            seen_symbol_days.add(symbol_day)
        if len(set(stored_files)) != len(stored_files):
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
        if cls._content_digest(
            manifest["entries"], source_provenance,
        ) != manifest["content_digest"]:
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
        if dataset_id != "mrd_" + manifest["content_digest"][:32]:
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
        cls._validate_response_entries(source_provenance, manifest["entries"])
        return manifest

    @staticmethod
    def _summary(manifest: Mapping[str, Any]) -> dict[str, Any]:
        from .ifind_minute_observations import OBSERVATION_SCHEMAS, summary
        if manifest["schema_id"] in OBSERVATION_SCHEMAS:
            return summary(manifest)
        entries = manifest["entries"]
        dates = sorted({entry["trade_date"] for entry in entries})
        result = {
            "dataset_id": manifest["dataset_id"],
            "label": manifest["label"],
            "symbols": sorted({entry["symbol"] for entry in entries}),
            "start_date": dates[0],
            "end_date": dates[-1],
            "bar_count": sum(entry["bar_count"] for entry in entries),
            "evidence_class": _EVIDENCE_CLASS,
            "paper_data_eligible": False,
        }
        source_provenance = manifest.get("source_provenance")
        if source_provenance is not None:
            result["source_provenance"] = MinuteReplayImportStore._public_source_provenance(
                source_provenance,
            )
        return result

    @staticmethod
    def _validate_source_provenance(
        value: Mapping[str, Any] | None,
    ) -> dict[str, Any] | None:
        if value is None:
            return None
        if type(value) is not dict or set(value) not in (
            _CUSTOM_HTTP_PROVENANCE_KEYS,
            _CUSTOM_HTTP_PROVENANCE_KEYS | {"response_evidence"},
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_SOURCE_PROVENANCE_INVALID")
        mapping = value.get("normalized_mapping")
        source_volume_unit = value.get("source_volume_unit")
        replay_volume_unit = value.get("replay_volume_unit")
        timestamp_unit = value.get("timestamp_unit")
        method = value.get("method")
        timestamp_basis = value.get("timestamp_basis")
        if (
            value.get("source_kind") != "CUSTOM_HTTP"
            or type(value.get("source_id")) is not str
            or _SOURCE_ID_PATTERN.fullmatch(value["source_id"]) is None
            or not value["source_id"].startswith("USER_CUSTOM_HTTP_")
            or type(value.get("origin")) is not str
            or len(value["origin"]) > 512
            or type(value.get("retrieved_at")) is not str
            or type(value.get("http_status")) is not int
            or not 200 <= value["http_status"] < 300
            or type(value.get("response_sha256")) is not str
            or _SHA256_PATTERN.fullmatch(value["response_sha256"]) is None
            or type(mapping) is not dict
            or not {"symbol", "timestamp", "open", "high", "low", "close", "volume"}.issubset(mapping)
            or len(mapping) > 32
            or any(
                type(key) is not str or type(path) is not str
                or len(key) > 64 or len(path) > 512
                or any(ord(char) < 0x20 for char in key + path)
                for key, path in mapping.items()
            )
            or type(timestamp_unit) is not str
            or timestamp_unit not in {
                "ISO8601", "EPOCH_SECONDS", "EPOCH_MILLISECONDS",
            }
            or value.get("timezone_name") != "Asia/Shanghai"
            or value.get("price_unit") != "CNY_PER_SHARE"
            or type(source_volume_unit) is not str
            or source_volume_unit not in {"SHARES", "LOTS"}
            or type(replay_volume_unit) is not str
            or replay_volume_unit != {
                "SHARES": "SHARE", "LOTS": "LOT_100",
            }.get(source_volume_unit)
            or type(method) is not str
            or method not in {"GET", "POST"}
            or type(timestamp_basis) is not str
            or timestamp_basis not in {"START", "END"}
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_SOURCE_PROVENANCE_INVALID")
        try:
            parsed_origin = urlsplit(value["origin"])
            parsed_origin.port
            parsed_time = datetime.fromisoformat(
                value["retrieved_at"][:-1] + "+00:00"
                if value["retrieved_at"].endswith("Z") else value["retrieved_at"]
            )
            hostname = parsed_origin.hostname
            is_loopback = bool(hostname and hostname.lower() == "localhost")
            if hostname and not is_loopback:
                try:
                    is_loopback = ipaddress.ip_address(hostname).is_loopback
                except ValueError:
                    is_loopback = False
        except (ValueError, TypeError):
            raise MinuteReplayImportError("MINUTE_REPLAY_SOURCE_PROVENANCE_INVALID") from None
        if (
            parsed_origin.scheme not in {"https", "http"}
            or not parsed_origin.netloc or parsed_origin.username is not None
            or parsed_origin.password is not None or parsed_origin.path
            or parsed_origin.query or parsed_origin.fragment
            or value["origin"] != f"{parsed_origin.scheme}://{parsed_origin.netloc}"
            or (parsed_origin.scheme == "http" and not is_loopback)
            or parsed_time.tzinfo is None or parsed_time.utcoffset() != timedelta(0)
        ):
            raise MinuteReplayImportError("MINUTE_REPLAY_SOURCE_PROVENANCE_INVALID")
        # Import lazily: the preview producer also uses this original Store.
        from aq_next.data.custom_http_replay import (
            CustomHttpReplayError, CustomHttpReplayPreviewStore,
        )
        try:
            CustomHttpReplayPreviewStore.validate_response_evidence(value)
        except CustomHttpReplayError as exc:
            raise MinuteReplayImportError(exc.code) from None
        return deepcopy(value)

    @staticmethod
    def _validate_response_entries(source_provenance, entries) -> None:
        if source_provenance is None:
            return
        from aq_next.data.custom_http_replay import (
            CustomHttpReplayError, CustomHttpReplayPreviewStore,
        )
        try:
            CustomHttpReplayPreviewStore.validate_response_entries(source_provenance, entries)
        except CustomHttpReplayError as exc:
            raise MinuteReplayImportError(exc.code) from None

    @staticmethod
    def _public_source_provenance(source_provenance) -> dict[str, Any]:
        from aq_next.data.custom_http_replay import CustomHttpReplayPreviewStore
        return CustomHttpReplayPreviewStore.public_source_provenance(source_provenance)

    @staticmethod
    def _attach_source_provenance(
        dataset: ConfiguredMinuteReplayDataset,
        source_provenance: Mapping[str, Any] | None,
    ) -> None:
        if source_provenance is None:
            return
        public_provenance = MinuteReplayImportStore._public_source_provenance(
            source_provenance,
        )
        original_receipt = dataset.receipt

        def receipt_with_source_provenance() -> dict[str, Any]:
            receipt = original_receipt()
            receipt["source_provenance"] = deepcopy(public_provenance)
            return receipt

        object.__setattr__(dataset, "receipt", receipt_with_source_provenance)

    @staticmethod
    def _attach_xlsx_provenance(
        dataset: ConfiguredMinuteReplayDataset,
        provenance_by_input: Mapping[tuple[str, str], Mapping[str, str]],
    ) -> None:
        if not provenance_by_input:
            return
        original_receipt = dataset.receipt

        def receipt_with_xlsx_provenance() -> dict[str, Any]:
            receipt = original_receipt()
            for item in receipt["inputs"]:
                provenance = provenance_by_input.get(
                    (item["symbol"], item["trade_date"])
                )
                if provenance is not None:
                    item["xlsx_provenance"] = dict(provenance)
            return receipt

        # BacktestRunner requires the exact parser dataset type. The instance
        # receipt carries import metadata without altering the read-only parser
        # or changing the dataset's consumer-facing type and row interface.
        object.__setattr__(dataset, "receipt", receipt_with_xlsx_provenance)


def _validate_dataset_payloads(
    dataset_id: str,
    manifest_bytes: bytes,
    read_payload: Callable[[str], bytes],
) -> tuple[dict[str, Any], ConfiguredMinuteReplayDataset, tuple[str, ...]]:
    """Shared offline semantics for live resolve and captured backup bytes."""
    manifest = MinuteReplayImportStore._parse_manifest(dataset_id, manifest_bytes)
    if manifest["schema_id"] != STORE_SCHEMA_ID:
        raise MinuteReplayImportError("MINUTE_REPLAY_PRICE_ONLY_NOT_EXECUTABLE")
    if not callable(read_payload):
        raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
    required_files = {MANIFEST_NAME}
    inputs = []
    receipt_provenance = {}
    normalized_total_bytes = 0
    try:
        for record in manifest["entries"]:
            # Names have already passed the manifest's exact CSV/XLSX patterns.
            name = record["file"]
            required_files.add(name)
            raw_csv = read_payload(name)
            if type(raw_csv) is not bytes:
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
            normalized_total_bytes += len(raw_csv)
            if normalized_total_bytes > _MAX_NORMALIZED_IMPORT_BYTES:
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
            source = load_configured_minute_replay_csv_bytes(
                raw_csv,
                source_id=record["source_id"],
                symbol=record["symbol_code"],
                exchange=record["exchange"],
                trade_date=record["trade_date"],
                timezone_name=record["timezone_name"],
                timestamp_basis=record["timestamp_basis"],
                volume_unit=record["volume_unit"],
                fields=record["fields"],
            )
            if (
                source.symbol != record["symbol"]
                or source.exchange != record["exchange"]
                or source.source_file_sha256 != record["source_file_sha256"]
                or len(source.bars) != record["bar_count"]
            ):
                raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
            provenance = record.get("xlsx_provenance")
            if provenance is not None:
                workbook_file = provenance["workbook_file"]
                required_files.add(workbook_file)
                raw_workbook = read_payload(workbook_file)
                if (
                    type(raw_workbook) is not bytes or not raw_workbook
                    or len(raw_workbook) > MAX_XLSX_BYTES
                    or hashlib.sha256(raw_workbook).hexdigest()
                    != provenance["workbook_sha256"]
                ):
                    raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
                normalized_csv = convert_xlsx_to_csv(
                    raw_workbook,
                    sheet_name=provenance["sheet_name"],
                    fields=record["fields"],
                )
                normalized_hash = hashlib.sha256(normalized_csv).hexdigest()
                if (
                    normalized_hash != provenance["normalized_csv_sha256"]
                    or normalized_hash != source.source_file_sha256
                ):
                    raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID")
                receipt_provenance[(source.symbol, source.trade_date)] = {
                    key: provenance[key] for key in (
                        "source_format", "sheet_name", "workbook_sha256",
                        "normalized_csv_sha256",
                    )
                }
            inputs.append(source)
        dataset = ConfiguredMinuteReplayDataset(tuple(inputs))
    except MinuteReplayImportError:
        raise
    except Exception:
        raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID") from None
    MinuteReplayImportStore._attach_source_provenance(
        dataset, manifest.get("source_provenance"),
    )
    MinuteReplayImportStore._attach_xlsx_provenance(dataset, receipt_provenance)
    return manifest, dataset, tuple(sorted(required_files))


def validate_minute_replay_dataset(
    dataset_id: str,
    manifest_bytes: bytes,
    read_payload: Callable[[str], bytes],
) -> dict[str, Any]:
    """Validate only supplied dataset bytes and return non-authorizing facts.

    ``read_payload`` receives only exact, validated filenames relative to this
    dataset directory. The caller owns bundle membership and rejects extras;
    this function opens no Store/Lease, writes nothing and performs no network
    requests. ``required_files`` includes the supplied ``dataset.json``.
    """
    manifest = MinuteReplayImportStore._parse_manifest(dataset_id, manifest_bytes)
    if manifest["schema_id"] != STORE_SCHEMA_ID:
        from .ifind_minute_observations import RESPONSE_FILE, SECURITY_RESPONSE_FILE, COMBINED_SECURITY_SCHEMA, read_observation
        try:
            selected = manifest["schema_id"] == COMBINED_SECURITY_SCHEMA
            observation = read_observation(manifest, read_payload(RESPONSE_FILE),
                security_raw=read_payload(SECURITY_RESPONSE_FILE) if selected else None)
        except Exception:
            raise MinuteReplayImportError("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID") from None
        return {"required_files": (MANIFEST_NAME, RESPONSE_FILE) + ((SECURITY_RESPONSE_FILE,) if selected else ()),
                "facts": {**(observation.get("observation") or observation["price_observation"]), "entry_count": 1,
                          "trading_dates": [manifest["start"][:10]]}}
    manifest, dataset, required_files = _validate_dataset_payloads(
        dataset_id, manifest_bytes, read_payload,
    )
    facts = {
        **MinuteReplayImportStore._summary(manifest),
        "content_digest": manifest["content_digest"],
        "entry_count": len(dataset.inputs),
        "trading_dates": list(dataset.trading_dates),
        "rights_status": "UNKNOWN",
        "source_authenticity": "UNVERIFIED",
        "model_input_authorized": False,
    }
    return {"required_files": required_files, "facts": facts}


__all__ = [
    "MinuteReplayImportError",
    "MinuteReplayImportStore",
    "ResolvedMinuteReplayDataset",
    "validate_minute_replay_dataset",
]
