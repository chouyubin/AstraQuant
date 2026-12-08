"""Bounded, short-lived server-side exports of read-only account history views.

This is intentionally a small per-process lifecycle, not a general background
job system. Artifacts are streamed after verifying one fixed account and source
scope across bounded event or retained-discussion pages.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from collections.abc import Mapping
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import tempfile
from threading import Event, Lock, Thread, Timer, current_thread
import time
from typing import Any, Callable
import unicodedata


SCHEMA = "AQN-HISTORY-EXPORT/1"
PAGE_SIZE = 200
MAX_RECORDS = 100_000
MAX_BYTES = 64 * 1024 * 1024
MAX_PREPARE_SECONDS = 600
MAX_ACTIVE = 2
MAX_RETAINED = 4
READY_TTL_SECONDS = 900
TERMINAL_TTL_SECONDS = 60
EXPIRED_TOMBSTONE_SECONDS = 60
DOWNLOAD_CHUNK_BYTES = 64 * 1024

FILTER_KEYS = frozenset({
    "from_day", "to_day", "instrument_id", "event_type", "round_key",
    "role", "result", "severity",
})
EXPORT_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}\Z")


class HistoryExportError(RuntimeError):
    def __init__(self, code: str, status: int = 400):
        super().__init__(code)
        self.code = code
        self.status = status


def _utc_text(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat().replace("+00:00", "Z")


def _profile_scope(profile_root: str | Path) -> str:
    try:
        root = Path(profile_root).expanduser().absolute().resolve(strict=True)
    except (OSError, RuntimeError, TypeError, ValueError):
        raise HistoryExportError("PROFILE_LEASE_UNAVAILABLE", 503) from None
    return hashlib.sha256(os.fsencode(os.path.normcase(str(root)))).hexdigest()


@dataclass
class _ExportJob:
    export_id: str
    profile_scope: str
    account_id: str
    format: str
    filters: dict[str, str]
    generation: str
    through_event_id: int
    created_monotonic: float
    expires_monotonic: float
    expires_at: str
    part_path: Path
    final_path: Path
    export_kind: str = "events"
    through_sequence: int | None = None
    max_output_bytes: int | None = None
    archive_snapshot_id: str | None = None
    archive_snapshot_digest: str | None = None
    archive_snapshot_record_count: int | None = None
    close_archive_session_id: str | None = None
    close_archive_through: dict[str, Any] | None = None
    close_archive_reasons: list[str] = field(default_factory=list)
    status: str = "PREPARING"
    phase: str = "READING"
    pages_read: int = 0
    records_written: int = 0
    bytes_written: int = 0
    record_count: int | None = None
    sha256: str | None = None
    error_code: str | None = None
    cleanup_status: str | None = None
    cleanup_error_code: str | None = None
    cancel_event: Event = field(default_factory=Event)
    thread: Thread | None = None
    expire_timer: Timer | None = None
    active_downloads: int = 0
    tombstone_until: float | None = None


class _BoundedWriter:
    def __init__(self, file, *, max_bytes: int):
        self.file = file
        self.max_bytes = max_bytes
        self.byte_count = 0
        self.digest = hashlib.sha256()

    def write(self, text: str) -> None:
        self.write_bytes(text.encode("utf-8"))

    def write_bytes(self, data: bytes) -> None:
        if self.byte_count + len(data) > self.max_bytes:
            raise HistoryExportError("HISTORY_EXPORT_BYTE_LIMIT", 413)
        if self.file.write(data) != len(data):
            raise OSError("short history export write")
        self.digest.update(data)
        self.byte_count += len(data)


class HistoryExportManager:
    """Prepare bounded JSON/CSV files and serve them by random opaque ID."""

    def __init__(
        self,
        temp_root: str | Path | None = None,
        *,
        max_records: int = MAX_RECORDS,
        max_bytes: int = MAX_BYTES,
        prepare_timeout_seconds: int = MAX_PREPARE_SECONDS,
        ready_ttl_seconds: int = READY_TTL_SECONDS,
        page_size: int = PAGE_SIZE,
    ):
        if (type(max_records) is not int or max_records <= 0
                or type(max_bytes) is not int or max_bytes <= 0
                or type(prepare_timeout_seconds) is not int or prepare_timeout_seconds <= 0
                or type(ready_ttl_seconds) is not int or ready_ttl_seconds <= 0
                or type(page_size) is not int or not 1 <= page_size <= PAGE_SIZE):
            raise ValueError("HISTORY_EXPORT_CONFIGURATION_INVALID")
        self._temp_base = (
            Path(temp_root).expanduser().absolute()
            if temp_root is not None else Path(tempfile.gettempdir())
        )
        # Handler factories must not create directories. Allocate a private
        # subdirectory only after a valid export request is admitted.
        self.root: Path | None = None
        self.max_records = max_records
        self.max_bytes = max_bytes
        self.prepare_timeout_seconds = prepare_timeout_seconds
        self.ready_ttl_seconds = ready_ttl_seconds
        self.page_size = page_size
        self._lock = Lock()
        self._jobs: dict[str, _ExportJob] = {}
        self._closed = False

    def _ensure_root_locked(self) -> Path:
        if self.root is not None:
            return self.root
        try:
            base = self._temp_base
            base.mkdir(parents=True, exist_ok=True)
            if base.is_symlink() or not base.is_dir():
                raise OSError("unsafe export temporary root")
            resolved_base = base.resolve(strict=True)
            root = Path(tempfile.mkdtemp(prefix="aqn-history-export-", dir=resolved_base))
            if root.is_symlink() or root.resolve(strict=True).parent != resolved_base:
                raise OSError("invalid export temporary directory")
            if os.name != "nt":
                root.chmod(0o700)
        except (OSError, RuntimeError, ValueError):
            raise HistoryExportError("HISTORY_EXPORT_STORAGE_UNAVAILABLE", 503) from None
        self.root = root
        return root

    def _remove_root_if_closed_locked(self, *, excluding_thread=None) -> None:
        if self.root is None or not self._closed:
            return
        if any(job.active_downloads for job in self._jobs.values()):
            return
        if any(
            job.thread is not None and job.thread is not excluding_thread and job.thread.is_alive()
            for job in self._jobs.values()
        ):
            return
        try:
            self.root.rmdir()
        except OSError:
            return
        self.root = None

    @staticmethod
    def _validate_request(payload: Any, server_account_id: str | None) -> tuple[str, str, int, dict[str, str]]:
        expected = {"format", "account_id", "generation", "through_event_id", "filters"}
        if type(payload) is not dict or set(payload) != expected:
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        if type(payload["format"]) is not str or payload["format"] not in {"json", "csv"}:
            raise HistoryExportError("HISTORY_EXPORT_FORMAT_INVALID", 400)
        if (not isinstance(server_account_id, str) or not server_account_id
                or type(payload["account_id"]) is not str or payload["account_id"] != server_account_id):
            raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
        generation = payload["generation"]
        through = payload["through_event_id"]
        if (type(generation) is not str or not generation or len(generation) > 256
                or type(through) is not int or through < 0):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        raw_filters = payload["filters"]
        if type(raw_filters) is not dict or set(raw_filters) - FILTER_KEYS:
            raise HistoryExportError("EVENT_FILTER_INVALID", 400)
        filters: dict[str, str] = {}
        for key, value in raw_filters.items():
            if type(value) is not str or len(value) > 200:
                raise HistoryExportError("EVENT_FILTER_INVALID", 400)
            trimmed = value.strip()
            if trimmed:
                filters[key] = trimmed
        return payload["format"], generation, through, filters

    def _active_workers_locked(self) -> int:
        # Cancellation/timeout is a user-visible terminal result, not proof that
        # an in-flight source reader has returned and released its resources.
        return sum(
            job.status == "PREPARING"
            or (job.thread is not None and job.thread.is_alive())
            for job in self._jobs.values()
        )

    def _cleanup_locked(self, now: float) -> None:
        remove_ids = []
        for export_id, job in self._jobs.items():
            if job.status == "PREPARING" and now - job.created_monotonic >= self.prepare_timeout_seconds:
                job.status = "FAILED"
                job.phase = "FAILED"
                job.error_code = "HISTORY_EXPORT_TIMEOUT"
                job.cancel_event.set()
                job.cleanup_status = "PENDING"
                job.expires_monotonic = now + TERMINAL_TTL_SECONDS
                job.expires_at = _utc_text(time.time() + TERMINAL_TTL_SECONDS)
            if job.status == "READY" and now >= job.expires_monotonic:
                job.status = "EXPIRED"
                job.error_code = "HISTORY_EXPORT_EXPIRED"
                job.phase = "EXPIRED"
                job.cleanup_status = "PENDING"
                job.tombstone_until = now + EXPIRED_TOMBSTONE_SECONDS
                if job.expire_timer is not None:
                    job.expire_timer.cancel()
                    job.expire_timer = None
            elif job.status in {"FAILED", "CANCELLED"} and now >= job.expires_monotonic:
                job.status = "EXPIRED"
                job.error_code = "HISTORY_EXPORT_EXPIRED"
                job.phase = "EXPIRED"
                if job.cleanup_status is None:
                    job.cleanup_status = "PENDING"
                job.tombstone_until = now + EXPIRED_TOMBSTONE_SECONDS
            if job.status in {"FAILED", "CANCELLED", "EXPIRED"} and job.cleanup_status in {"PENDING", "FAILED"}:
                self._cleanup_artifacts_locked(job)
            if (job.status == "EXPIRED" and job.tombstone_until is not None
                    and now >= job.tombstone_until and job.cleanup_status == "COMPLETE"):
                thread_alive = job.thread is not None and job.thread.is_alive()
                if not thread_alive and job.active_downloads == 0:
                    remove_ids.append(export_id)
        for export_id in remove_ids:
            self._jobs.pop(export_id, None)

    @staticmethod
    def _unlink(path: Path) -> bool:
        try:
            path.unlink(missing_ok=True)
            return True
        except OSError:
            return False

    def _cleanup_artifacts_locked(self, job: _ExportJob, *, excluding_thread=None) -> None:
        if job.active_downloads:
            job.cleanup_status = "PENDING"
            return
        if (job.thread is not None and job.thread is not excluding_thread
                and job.thread.is_alive()):
            job.cleanup_status = "PENDING"
            return
        part_removed = self._unlink(job.part_path)
        final_removed = self._unlink(job.final_path)
        scratch_removed = self._unlink(job.part_path.with_suffix(".pages"))
        removed = part_removed and final_removed and scratch_removed
        if removed:
            job.cleanup_status = "COMPLETE"
            job.cleanup_error_code = None
        else:
            job.cleanup_status = "FAILED"
            job.cleanup_error_code = "HISTORY_EXPORT_CLEANUP_FAILED"

    def _expire_ready_job(self, export_id: str) -> None:
        with self._lock:
            job = self._jobs.get(export_id)
            if job is None or job.status != "READY":
                return
            now = time.monotonic()
            if now < job.expires_monotonic:
                timer = Timer(job.expires_monotonic - now, self._expire_ready_job, args=(export_id,))
                timer.daemon = True
                job.expire_timer = timer
                try:
                    timer.start()
                except RuntimeError:
                    job.expire_timer = None
                return
            job.status = "EXPIRED"
            job.error_code = "HISTORY_EXPORT_EXPIRED"
            job.phase = "EXPIRED"
            job.cleanup_status = "PENDING"
            job.tombstone_until = now + EXPIRED_TOMBSTONE_SECONDS
            job.expire_timer = None
            self._cleanup_artifacts_locked(job)
            self._remove_root_if_closed_locked(excluding_thread=current_thread())

    def _dto(self, job: _ExportJob) -> dict[str, Any]:
        progress = {
            "phase": job.phase,
            "pages_read": job.pages_read,
            "records_written": job.records_written,
            "bytes_written": job.bytes_written,
            "total_records": job.record_count if job.status == "READY" else None,
            "max_records": self.max_records,
            "max_bytes": job.max_output_bytes or self.max_bytes,
        }
        result: dict[str, Any] = {
            "schema": SCHEMA,
            "export_id": job.export_id,
            "status": job.status,
            "format": job.format,
            "account_id": job.account_id,
            "generation": job.generation,
            "through_event_id": job.through_event_id,
            "filters": dict(job.filters),
            "progress": progress,
            "status_url": f"/api/history/export/{job.export_id}",
            "cancel_url": f"/api/history/export/{job.export_id}/cancel",
            "download_url": (
                f"/api/history/export/{job.export_id}/download" if job.status == "READY" else None
            ),
            "expires_at": job.expires_at,
        }
        if job.export_kind in {"strategy_messages", "research_archives", "close_available_plans"}:
            result["export_kind"] = job.export_kind
            result.pop("generation", None)
            result.pop("through_event_id", None)
        if job.export_kind == "strategy_messages":
            result["through_sequence"] = job.through_sequence
        elif job.export_kind == "research_archives":
            if job.archive_snapshot_id is not None:
                result["snapshot_id"] = job.archive_snapshot_id
            if job.archive_snapshot_digest is not None:
                result["snapshot_digest"] = job.archive_snapshot_digest
            if job.archive_snapshot_record_count is not None:
                result["snapshot_record_count"] = job.archive_snapshot_record_count
        elif job.export_kind == "close_available_plans":
            result.update(_close_available_export_scope(job))
        if job.status == "READY":
            result.update(
                complete=True,
                record_count=job.record_count,
                byte_count=job.bytes_written,
                sha256=job.sha256,
            )
        elif job.status in {"FAILED", "CANCELLED"}:
            result["error_code"] = job.error_code or "HISTORY_EXPORT_FAILED"
        if job.status in {"FAILED", "CANCELLED", "EXPIRED"}:
            result["cleanup_status"] = job.cleanup_status or "PENDING"
            if job.cleanup_error_code is not None:
                result["cleanup_error_code"] = job.cleanup_error_code
        return result

    def _authorized_job_locked(
        self, export_id: str, profile_root: str | Path, account_id: str | None, now: float
    ) -> _ExportJob:
        if type(export_id) is not str or not EXPORT_ID_PATTERN.fullmatch(export_id):
            raise HistoryExportError("HISTORY_EXPORT_NOT_FOUND", 404)
        self._cleanup_locked(now)
        job = self._jobs.get(export_id)
        if job is None:
            raise HistoryExportError("HISTORY_EXPORT_NOT_FOUND", 404)
        current_scope = _profile_scope(profile_root)
        if job.profile_scope != current_scope or not isinstance(account_id, str) or job.account_id != account_id:
            raise HistoryExportError("HISTORY_EXPORT_NOT_FOUND", 404)
        if job.status == "EXPIRED":
            if job.cleanup_status == "FAILED":
                raise HistoryExportError("HISTORY_EXPORT_CLEANUP_FAILED", 503)
            raise HistoryExportError("HISTORY_EXPORT_EXPIRED", 410)
        return job

    def prepare(
        self,
        payload: Any,
        *,
        account_id: str | None,
        profile_root: str | Path,
        page_reader: Callable[..., dict[str, Any]],
    ) -> dict[str, Any]:
        fmt, generation, through, filters = self._validate_request(payload, account_id)
        profile_scope = _profile_scope(profile_root)
        now = time.monotonic()
        wall = time.time()
        with self._lock:
            if self._closed:
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503)
            self._cleanup_locked(now)
            active = self._active_workers_locked()
            if active >= MAX_ACTIVE or len(self._jobs) >= MAX_RETAINED:
                raise HistoryExportError("HISTORY_EXPORT_CAPACITY", 429)
            root = self._ensure_root_locked()
            export_id = secrets.token_urlsafe(32)
            job = _ExportJob(
                export_id=export_id,
                profile_scope=profile_scope,
                account_id=account_id,
                format=fmt,
                filters=filters,
                generation=generation,
                through_event_id=through,
                created_monotonic=now,
                expires_monotonic=now + self.prepare_timeout_seconds,
                expires_at=_utc_text(wall + self.prepare_timeout_seconds),
                part_path=root / f"{export_id}.part",
                final_path=root / f"{export_id}.{fmt}",
            )
            initial = self._dto(job)
            self._jobs[export_id] = job
            thread = Thread(
                target=self._run_job,
                args=(export_id, page_reader),
                name=f"history-export-{export_id[:8]}",
                daemon=True,
            )
            job.thread = thread
            try:
                thread.start()
            except RuntimeError:
                self._jobs.pop(export_id, None)
                self._remove_root_if_closed_locked()
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503) from None
        return initial

    @staticmethod
    def _validate_strategy_messages_request(
        payload: Any, server_account_id: str | None,
    ) -> tuple[str, str, dict[str, str]]:
        allowed = {"export_kind", "format", "account_id", "session_id", "channel"}
        if (type(payload) is not dict or set(payload) - allowed
                or not {"export_kind", "format", "account_id"}.issubset(payload)
                or payload.get("export_kind") != "strategy_messages"):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        if type(payload["format"]) is not str or payload["format"] not in {"json", "csv"}:
            raise HistoryExportError("HISTORY_EXPORT_FORMAT_INVALID", 400)
        if (not isinstance(server_account_id, str) or not server_account_id
                or type(payload["account_id"]) is not str
                or payload["account_id"] != server_account_id):
            raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
        session_id = payload.get("session_id", "default")
        if (type(session_id) is not str or not session_id.strip()
                or len(session_id.strip()) > 128
                or any(ord(char) < 0x20 for char in session_id)):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        session_id = session_id.strip()
        channel = payload.get("channel")
        if channel is not None:
            if (type(channel) is not str or not channel.strip()
                    or len(channel.strip()) > 64
                    or any(ord(char) < 0x20 for char in channel)):
                raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
            channel = channel.strip()
        filters = {"session_id": session_id}
        if channel is not None:
            filters["channel"] = channel
        return payload["format"], session_id, filters

    def prepare_strategy_messages(
        self,
        payload: Any,
        *,
        account_id: str | None,
        profile_root: str | Path,
        page_reader: Callable[..., dict[str, Any]],
    ) -> dict[str, Any]:
        fmt, _session_id, filters = self._validate_strategy_messages_request(payload, account_id)
        profile_scope = _profile_scope(profile_root)
        now = time.monotonic()
        wall = time.time()
        with self._lock:
            if self._closed:
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503)
            self._cleanup_locked(now)
            active = self._active_workers_locked()
            if active >= MAX_ACTIVE or len(self._jobs) >= MAX_RETAINED:
                raise HistoryExportError("HISTORY_EXPORT_CAPACITY", 429)
            root = self._ensure_root_locked()
            export_id = secrets.token_urlsafe(32)
            job = _ExportJob(
                export_id=export_id,
                profile_scope=profile_scope,
                account_id=account_id,
                format=fmt,
                filters=filters,
                generation="STRATEGY_MESSAGES/1",
                through_event_id=0,
                created_monotonic=now,
                expires_monotonic=now + self.prepare_timeout_seconds,
                expires_at=_utc_text(wall + self.prepare_timeout_seconds),
                part_path=root / f"{export_id}.part",
                final_path=root / f"{export_id}.{fmt}",
                export_kind="strategy_messages",
            )
            initial = self._dto(job)
            self._jobs[export_id] = job
            thread = Thread(
                target=self._run_strategy_messages_job,
                args=(export_id, page_reader),
                name=f"history-discussion-export-{export_id[:8]}",
                daemon=True,
            )
            job.thread = thread
            try:
                thread.start()
            except RuntimeError:
                self._jobs.pop(export_id, None)
                self._remove_root_if_closed_locked()
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503) from None
        return initial

    @staticmethod
    def _validate_research_archives_request(
        payload: Any, server_account_id: str | None,
    ) -> tuple[str, str]:
        allowed = {"export_kind", "format", "account_id", "archive_query"}
        if (type(payload) is not dict or set(payload) - allowed
                or not {"export_kind", "format", "account_id"}.issubset(payload)
                or payload.get("export_kind") != "research_archives"):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        if type(payload["format"]) is not str or payload["format"] not in {"json", "csv"}:
            raise HistoryExportError("HISTORY_EXPORT_FORMAT_INVALID", 400)
        if (not isinstance(server_account_id, str) or not server_account_id
                or type(payload["account_id"]) is not str
                or payload["account_id"] != server_account_id):
            raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
        raw_query = payload.get("archive_query", "")
        if type(raw_query) is not str or any(
            0 <= ord(char) <= 0x1F or 0x7F <= ord(char) <= 0x9F
            for char in raw_query
        ):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        archive_query = unicodedata.normalize("NFC", raw_query).strip()
        if len(archive_query) > 128:
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        return payload["format"], archive_query

    def prepare_research_archives(
        self,
        payload: Any,
        *,
        account_id: str | None,
        profile_root: str | Path,
        snapshot_preparer: Callable[..., dict[str, Any]],
        page_reader: Callable[..., dict[str, Any]],
    ) -> dict[str, Any]:
        fmt, archive_query = self._validate_research_archives_request(payload, account_id)
        profile_scope = _profile_scope(profile_root)
        now = time.monotonic()
        wall = time.time()
        with self._lock:
            if self._closed:
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503)
            self._cleanup_locked(now)
            active = self._active_workers_locked()
            if active >= MAX_ACTIVE or len(self._jobs) >= MAX_RETAINED:
                raise HistoryExportError("HISTORY_EXPORT_CAPACITY", 429)
            root = self._ensure_root_locked()
            export_id = secrets.token_urlsafe(32)
            job = _ExportJob(
                export_id=export_id,
                profile_scope=profile_scope,
                account_id=account_id,
                format=fmt,
                filters={"archive_query": archive_query},
                generation="RESEARCH_ARCHIVES/1",
                through_event_id=0,
                created_monotonic=now,
                expires_monotonic=now + self.prepare_timeout_seconds,
                expires_at=_utc_text(wall + self.prepare_timeout_seconds),
                part_path=root / f"{export_id}.part",
                final_path=root / f"{export_id}.{fmt}",
                export_kind="research_archives",
                max_output_bytes=(
                    self.max_bytes + self.max_records + 4096
                    if fmt == "json"
                    else 2 * self.max_bytes + 128 * self.max_records + 4096
                ),
            )
            initial = self._dto(job)
            self._jobs[export_id] = job
            thread = Thread(
                target=self._run_research_archives_job,
                args=(export_id, snapshot_preparer, page_reader),
                name=f"history-archive-export-{export_id[:8]}",
                daemon=True,
            )
            job.thread = thread
            try:
                thread.start()
            except RuntimeError:
                self._jobs.pop(export_id, None)
                self._remove_root_if_closed_locked()
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503) from None
        return initial

    def prepare_close_available_plans(
        self, payload: Any, *, account_id: str | None, profile_root: str | Path,
        page_reader: Callable[..., Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Prepare one archived Session's plans using its original opaque ref."""
        if (type(payload) is not dict
                or set(payload) != {"export_kind", "format", "account_id", "archive_ref"}
                or payload.get("export_kind") != "close_available_plans"):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        if type(payload["format"]) is not str or payload["format"] not in {"json", "csv"}:
            raise HistoryExportError("HISTORY_EXPORT_FORMAT_INVALID", 400)
        if (type(account_id) is not str or not account_id
                or type(payload["account_id"]) is not str or payload["account_id"] != account_id):
            raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
        if not _close_archive_token(payload["archive_ref"]):
            raise HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
        profile_scope = _profile_scope(profile_root)
        now, wall = time.monotonic(), time.time()
        with self._lock:
            if self._closed:
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503)
            self._cleanup_locked(now)
            if (self._active_workers_locked() >= MAX_ACTIVE
                    or len(self._jobs) >= MAX_RETAINED):
                raise HistoryExportError("HISTORY_EXPORT_CAPACITY", 429)
            root = self._ensure_root_locked()
            export_id = secrets.token_urlsafe(32)
            job = _ExportJob(
                export_id=export_id, profile_scope=profile_scope, account_id=account_id,
                format=payload["format"], filters={"archive_ref": payload["archive_ref"]},
                generation="CLOSE_AVAILABLE_PLANS/1", through_event_id=0,
                created_monotonic=now, expires_monotonic=now + self.prepare_timeout_seconds,
                expires_at=_utc_text(wall + self.prepare_timeout_seconds),
                part_path=root / f"{export_id}.part", final_path=root / f"{export_id}.{payload['format']}",
                export_kind="close_available_plans",
            )
            initial = self._dto(job)
            self._jobs[export_id] = job
            thread = Thread(target=self._run_close_available_plans_job, args=(export_id, page_reader),
                            name=f"history-close-plans-{export_id[:8]}", daemon=True)
            job.thread = thread
            try:
                thread.start()
            except RuntimeError:
                self._jobs.pop(export_id, None)
                self._remove_root_if_closed_locked()
                raise HistoryExportError("HISTORY_EXPORT_UNAVAILABLE", 503) from None
        return initial

    def status(self, export_id: str, *, profile_root: str | Path, account_id: str | None) -> dict[str, Any]:
        with self._lock:
            job = self._authorized_job_locked(export_id, profile_root, account_id, time.monotonic())
            return self._dto(job)

    def export_kind(
        self, export_id: str, *, profile_root: str | Path, account_id: str | None,
    ) -> str:
        with self._lock:
            job = self._authorized_job_locked(export_id, profile_root, account_id, time.monotonic())
            return job.export_kind

    def cancel(self, export_id: str, *, profile_root: str | Path, account_id: str | None) -> dict[str, Any]:
        with self._lock:
            job = self._authorized_job_locked(export_id, profile_root, account_id, time.monotonic())
            if job.status == "READY":
                raise HistoryExportError("HISTORY_EXPORT_ALREADY_COMPLETE", 409)
            if job.status == "PREPARING":
                job.cancel_event.set()
                job.status = "CANCELLED"
                job.phase = "CANCELLED"
                job.error_code = "HISTORY_EXPORT_CANCELLED"
                job.cleanup_status = "PENDING"
                job.expires_monotonic = time.monotonic() + TERMINAL_TTL_SECONDS
                job.expires_at = _utc_text(time.time() + TERMINAL_TTL_SECONDS)
            return self._dto(job)

    def open_download(
        self, export_id: str, *, profile_root: str | Path, account_id: str | None
    ) -> tuple[Any, dict[str, Any]]:
        with self._lock:
            job = self._authorized_job_locked(export_id, profile_root, account_id, time.monotonic())
            if job.status != "READY":
                if job.status in {"FAILED", "CANCELLED"}:
                    raise HistoryExportError(job.error_code or "HISTORY_EXPORT_NOT_READY", 409)
                raise HistoryExportError("HISTORY_EXPORT_NOT_READY", 409)
            try:
                file = job.final_path.open("rb")
            except OSError:
                raise HistoryExportError("HISTORY_EXPORT_FILE_UNAVAILABLE", 503) from None
            job.active_downloads += 1
            metadata = {
                "format": job.format,
                "through_event_id": job.through_event_id if job.export_kind == "events" else None,
                "through_sequence": job.through_sequence,
                "export_kind": job.export_kind,
                "byte_count": job.bytes_written,
                "record_count": job.record_count,
                "filename": (
                    f"aqn-strategy-discussion-{job.through_sequence}.{job.format}"
                    if job.export_kind == "strategy_messages"
                    else (
                        f"aqn-research-archives-{job.archive_snapshot_id}.{job.format}"
                        if job.export_kind == "research_archives"
                        else f"aqn-event-history-{job.through_event_id}.{job.format}"
                    )
                ),
                "content_type": (
                    "application/json; charset=utf-8" if job.format == "json"
                    else "text/csv; charset=utf-8"
                ),
            }
            if job.export_kind == "research_archives":
                metadata["snapshot_id"] = job.archive_snapshot_id
                metadata["snapshot_digest"] = job.archive_snapshot_digest
            elif job.export_kind == "close_available_plans":
                metadata.update(_close_available_export_scope(job))
                metadata["filename"] = f"aqn-close-available-plans-{job.export_id}.{job.format}"
            return file, metadata

    def close_download(self, export_id: str) -> None:
        with self._lock:
            job = self._jobs.get(export_id)
            if job is not None:
                job.active_downloads = max(0, job.active_downloads - 1)
                if job.status == "EXPIRED" and job.active_downloads == 0:
                    self._cleanup_artifacts_locked(job)
                self._remove_root_if_closed_locked()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            threads = []
            timers = []
            for job in self._jobs.values():
                if job.status == "PREPARING":
                    job.cancel_event.set()
                    job.status = "CANCELLED"
                    job.phase = "CANCELLED"
                    job.error_code = "HISTORY_EXPORT_CANCELLED"
                    job.cleanup_status = "PENDING"
                elif job.status == "READY":
                    job.status = "EXPIRED"
                    job.phase = "EXPIRED"
                    job.error_code = "HISTORY_EXPORT_EXPIRED"
                    job.cleanup_status = "PENDING"
                    job.tombstone_until = time.monotonic() + EXPIRED_TOMBSTONE_SECONDS
                if job.thread is not None:
                    threads.append(job.thread)
                if job.expire_timer is not None:
                    job.expire_timer.cancel()
                    timers.append(job.expire_timer)
                    job.expire_timer = None
        for thread in threads:
            thread.join()
        for timer in timers:
            if timer is not current_thread():
                timer.join()
        with self._lock:
            for job in self._jobs.values():
                if job.status in {"FAILED", "CANCELLED", "EXPIRED"}:
                    self._cleanup_artifacts_locked(job)
            self._remove_root_if_closed_locked(excluding_thread=current_thread())

    def _ensure_preparing(self, job: _ExportJob) -> None:
        if job.status == "CANCELLED":
            raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
        if job.status == "FAILED":
            raise HistoryExportError(job.error_code or "HISTORY_EXPORT_FAILED", 409)
        if job.cancel_event.is_set():
            raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
        if time.monotonic() - job.created_monotonic >= self.prepare_timeout_seconds:
            raise HistoryExportError("HISTORY_EXPORT_TIMEOUT", 408)

    def _write_page_records(
        self, job: _ExportJob, writer: _BoundedWriter, page: dict[str, Any], count: int, previous_id: int
    ) -> tuple[int, int]:
        events = page.get("events")
        if type(events) is not list or len(events) > self.page_size:
            raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
        for event in events:
            self._ensure_preparing(job)
            if type(event) is not dict:
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
            event_id = event.get("event_id")
            if (type(event_id) is not int or event_id <= previous_id
                    or event_id > job.through_event_id or event.get("account_id") != job.account_id):
                raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
            if count >= self.max_records:
                raise HistoryExportError("HISTORY_EXPORT_RECORD_LIMIT", 413)
            if job.format == "json":
                if count:
                    writer.write(",")
                writer.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")))
            else:
                writer.write(_csv_event_row(event) + "\r\n")
            count += 1
            previous_id = event_id
        return count, previous_id

    def _run_job(self, export_id: str, page_reader: Callable[..., dict[str, Any]]) -> None:
        with self._lock:
            job = self._jobs.get(export_id)
        if job is None:
            return
        file = None
        published = False
        try:
            self._ensure_preparing(job)
            fd = os.open(job.part_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            file = os.fdopen(fd, "wb")
            writer = _BoundedWriter(file, max_bytes=self.max_bytes)
            count = 0
            previous_id = 0
            since = 0
            projection = None
            queried_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            if job.format == "json":
                metadata = {
                    "schema": "AQN-PAPER-HISTORY-VIEW/1",
                    "account_id": job.account_id,
                    "execution_authority": False,
                    "scope": "SOURCE_EVENT_VIEW",
                    "queried_at": queried_at,
                    "filters": job.filters,
                    "through_event_id": job.through_event_id,
                    "generation": job.generation,
                }
                writer.write(json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))[:-1])
                writer.write(',"events":[')
            else:
                writer.write("\ufeff" + _csv_header() + "\r\n")

            while True:
                self._ensure_preparing(job)
                try:
                    page = page_reader(
                        since_event_id=since,
                        limit=self.page_size,
                        through_event_id=job.through_event_id,
                        generation=job.generation,
                        filters=dict(job.filters),
                    )
                except HistoryExportError:
                    raise
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    if code == "EVENT_CURSOR_INVALID":
                        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409) from None
                    if code == "EVENT_FILTER_INVALID":
                        raise HistoryExportError("EVENT_FILTER_INVALID", 400) from None
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503) from None
                self._ensure_preparing(job)
                if type(page) is not dict:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                state = page.get("projection")
                if (type(state) is not dict or state.get("code") is not None
                        or state.get("has_more") is not False):
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_NOT_READY", 409)
                if (page.get("account_id") != job.account_id
                        or page.get("generation") != job.generation
                        or page.get("through_event_id") != job.through_event_id
                        or type(page.get("latest_event_id")) is not int
                        or page["latest_event_id"] < job.through_event_id):
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                projection = state
                count, previous_id = self._write_page_records(job, writer, page, count, previous_id)
                pages_read = job.pages_read + 1
                with self._lock:
                    if job.status != "PREPARING" or job.cancel_event.is_set():
                        raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                    job.pages_read = pages_read
                    job.records_written = count
                    job.bytes_written = writer.byte_count
                    job.phase = "READING"
                has_more = page.get("has_more")
                next_since = page.get("next_since")
                events = page.get("events")
                if type(has_more) is not bool:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                if has_more:
                    if not events or type(next_since) is not int or next_since != previous_id or next_since <= since:
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                    since = next_since
                    continue
                if next_since is not None:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                break

            self._ensure_preparing(job)
            with self._lock:
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.phase = "FINALIZING"
                job.bytes_written = writer.byte_count
            if job.format == "json":
                # The count follows the streamed array, preserving the same
                # JSON fields without a preliminary full-history count pass.
                writer.write(f'],"source_projection":{json.dumps(projection, ensure_ascii=False, separators=(",", ":"))},"record_count":{count}}}')
            file.flush()
            os.fsync(file.fileno())
            file.close()
            file = None
            self._ensure_preparing(job)
            os.replace(job.part_path, job.final_path)
            published = True
            with self._lock:
                self._ensure_preparing(job)
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.status = "READY"
                job.phase = "READY"
                job.record_count = count
                job.bytes_written = writer.byte_count
                job.sha256 = writer.digest.hexdigest()
                job.expires_monotonic = time.monotonic() + self.ready_ttl_seconds
                job.expires_at = _utc_text(time.time() + self.ready_ttl_seconds)
                timer = Timer(self.ready_ttl_seconds, self._expire_ready_job, args=(export_id,))
                timer.daemon = True
                job.expire_timer = timer
                try:
                    timer.start()
                except RuntimeError:
                    job.expire_timer = None
        except HistoryExportError as exc:
            self._finish_error(job, exc.code)
        except OSError:
            self._finish_error(job, "HISTORY_EXPORT_WRITE_FAILED")
        except Exception:
            self._finish_error(job, "HISTORY_EXPORT_FAILED")
        finally:
            if file is not None:
                try:
                    file.close()
                except OSError:
                    pass
            with self._lock:
                if not published or job.status != "READY":
                    if job.cleanup_status is None:
                        job.cleanup_status = "PENDING"
                    self._cleanup_artifacts_locked(job, excluding_thread=current_thread())
                if self._closed:
                    self._remove_root_if_closed_locked(excluding_thread=current_thread())

    def _run_strategy_messages_job(
        self, export_id: str, page_reader: Callable[..., dict[str, Any]],
    ) -> None:
        """Stream bounded message pages to disk, then publish them oldest-first."""
        with self._lock:
            job = self._jobs.get(export_id)
        if job is None:
            return
        scratch_path = job.part_path.with_suffix(".pages")
        scratch = None
        output = None
        published = False
        spans: list[tuple[int, int]] = []
        try:
            self._ensure_preparing(job)
            scratch_fd = os.open(scratch_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            scratch = os.fdopen(scratch_fd, "wb")
            scratch_writer = _BoundedWriter(scratch, max_bytes=self.max_bytes)
            cursor = None
            through_sequence = None
            count = 0
            page_limit = min(self.page_size, 100)
            message_fields = {
                "message_id", "session_id", "channel", "sender_type", "sender_id",
                "sender_name", "content", "evidence", "status", "created_at",
            }
            queried_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

            while True:
                self._ensure_preparing(job)
                try:
                    page = page_reader(
                        limit=page_limit,
                        cursor=cursor,
                        session_id=job.filters["session_id"],
                        channel=job.filters.get("channel"),
                    )
                except HistoryExportError:
                    raise
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    if code in {
                        "STRATEGY_MESSAGES_CURSOR_SCOPE_CHANGED",
                        "PROFILE_LEASE_UNAVAILABLE",
                    }:
                        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409) from None
                    if code == "STRATEGY_MESSAGES_CURSOR_INVALID":
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503) from None
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503) from None
                self._ensure_preparing(job)
                if type(page) is not dict or page.get("account_id") != job.account_id:
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                page_through = page.get("through_sequence")
                items = page.get("items")
                next_cursor = page.get("next_cursor")
                if (type(page_through) is not int or page_through < 0
                        or type(items) is not list or len(items) > page_limit
                        or (next_cursor is not None and (
                            type(next_cursor) is not str or not next_cursor or len(next_cursor) > 2048
                        ))):
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                if through_sequence is None:
                    through_sequence = page_through
                    with self._lock:
                        if job.status != "PREPARING" or job.cancel_event.is_set():
                            raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                        job.through_sequence = through_sequence
                elif page_through != through_sequence:
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                if next_cursor is not None and (not items or next_cursor == cursor):
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)

                page_start = scratch_writer.byte_count
                page_count = 0
                for item in items:
                    self._ensure_preparing(job)
                    if type(item) is not dict or set(item) != message_fields:
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                    if (type(item.get("evidence")) is not dict
                            or any(type(item.get(field)) is not str for field in message_fields - {"evidence"})):
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                    if (job.filters["session_id"] != "*"
                            and item["session_id"] != job.filters["session_id"]):
                        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                    if ("channel" in job.filters and item["channel"] != job.filters["channel"]):
                        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                    if count >= self.max_records:
                        raise HistoryExportError("HISTORY_EXPORT_RECORD_LIMIT", 413)
                    if job.format == "json":
                        if page_count:
                            scratch_writer.write(",")
                        scratch_writer.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")))
                    else:
                        scratch_writer.write(_csv_strategy_message_row(item) + "\r\n")
                    count += 1
                    page_count += 1
                page_bytes = scratch_writer.byte_count - page_start
                if page_bytes:
                    spans.append((page_start, page_bytes))
                pages_read = job.pages_read + 1
                with self._lock:
                    if job.status != "PREPARING" or job.cancel_event.is_set():
                        raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                    job.pages_read = pages_read
                    job.records_written = count
                    job.bytes_written = scratch_writer.byte_count
                    job.phase = "READING"
                if next_cursor is None:
                    break
                cursor = next_cursor

            assert through_sequence is not None
            scratch.flush()
            os.fsync(scratch.fileno())
            scratch.close()
            scratch = None
            with self._lock:
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.phase = "FINALIZING"

            output_fd = os.open(job.part_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            output = os.fdopen(output_fd, "wb")
            writer = _BoundedWriter(output, max_bytes=self.max_bytes)
            if job.format == "json":
                metadata = {
                    "schema": "AQN-STRATEGY-DISCUSSION-EXPORT/1",
                    "export_kind": "strategy_messages",
                    "account_id": job.account_id,
                    "execution_authority": False,
                    "queried_at": queried_at,
                    "filters": job.filters,
                    "through_sequence": through_sequence,
                }
                writer.write(json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))[:-1])
                writer.write(',"messages":[')
            else:
                writer.write("\ufeff" + _csv_strategy_message_header() + "\r\n")

            with scratch_path.open("rb") as source:
                for span_index, (offset, length) in enumerate(reversed(spans)):
                    self._ensure_preparing(job)
                    if job.format == "json" and span_index:
                        writer.write(",")
                    source.seek(offset)
                    remaining = length
                    while remaining:
                        self._ensure_preparing(job)
                        chunk = source.read(min(DOWNLOAD_CHUNK_BYTES, remaining))
                        if not chunk:
                            raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                        writer.write_bytes(chunk)
                        remaining -= len(chunk)
            if job.format == "json":
                writer.write(f'],"record_count":{count}}}')
            output.flush()
            os.fsync(output.fileno())
            output.close()
            output = None
            self._ensure_preparing(job)
            try:
                scratch_path.unlink(missing_ok=True)
            except OSError:
                raise HistoryExportError("HISTORY_EXPORT_CLEANUP_FAILED", 503) from None
            os.replace(job.part_path, job.final_path)
            published = True
            with self._lock:
                self._ensure_preparing(job)
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.status = "READY"
                job.phase = "READY"
                job.record_count = count
                job.bytes_written = writer.byte_count
                job.sha256 = writer.digest.hexdigest()
                job.expires_monotonic = time.monotonic() + self.ready_ttl_seconds
                job.expires_at = _utc_text(time.time() + self.ready_ttl_seconds)
                timer = Timer(self.ready_ttl_seconds, self._expire_ready_job, args=(export_id,))
                timer.daemon = True
                job.expire_timer = timer
                try:
                    timer.start()
                except RuntimeError:
                    job.expire_timer = None
        except HistoryExportError as exc:
            self._finish_error(job, exc.code)
        except OSError:
            self._finish_error(job, "HISTORY_EXPORT_WRITE_FAILED")
        except Exception:
            self._finish_error(job, "HISTORY_EXPORT_FAILED")
        finally:
            if scratch is not None:
                try:
                    scratch.close()
                except OSError:
                    pass
            if output is not None:
                try:
                    output.close()
                except OSError:
                    pass
            try:
                scratch_path.unlink(missing_ok=True)
            except OSError:
                pass
            with self._lock:
                if not published or job.status != "READY":
                    if job.cleanup_status is None:
                        job.cleanup_status = "PENDING"
                    self._cleanup_artifacts_locked(job, excluding_thread=current_thread())
                if self._closed:
                    self._remove_root_if_closed_locked(excluding_thread=current_thread())

    def _run_research_archives_job(
        self,
        export_id: str,
        snapshot_preparer: Callable[..., dict[str, Any]],
        page_reader: Callable[..., dict[str, Any]],
    ) -> None:
        """Freeze and stream one exact Model-owned research archive snapshot."""
        with self._lock:
            job = self._jobs.get(export_id)
        if job is None:
            return
        output = None
        published = False
        try:
            self._ensure_preparing(job)
            with self._lock:
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.phase = "SNAPSHOTTING"
            try:
                # Snapshot preparation resolves every archived source, so it
                # belongs on this worker and must retain this exact reader.
                snapshot = snapshot_preparer(
                    archive_query=job.filters["archive_query"],
                    cancelled=job.cancel_event.is_set,
                )
            except HistoryExportError:
                raise
            except Exception as exc:
                raise _research_archive_export_error(exc) from None
            self._ensure_preparing(job)
            if type(snapshot) is not dict:
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
            if (snapshot.get("schema") != "AQN-RESEARCH-ARCHIVE-EXPORT-SNAPSHOT/1"
                    or snapshot.get("status") != "READY"):
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
            if snapshot.get("account_id") != job.account_id:
                raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
            snapshot_id = snapshot.get("snapshot_id")
            snapshot_digest = snapshot.get("snapshot_digest")
            archive_query = snapshot.get("archive_query")
            record_count = snapshot.get("record_count")
            snapshot_byte_count = snapshot.get("byte_count")
            first_cursor = snapshot.get("first_cursor")
            if (type(snapshot_id) is not str
                    or re.fullmatch(r"[A-Za-z0-9_-]{1,128}", snapshot_id) is None
                    or type(snapshot_digest) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", snapshot_digest) is None
                    or archive_query != job.filters["archive_query"]
                    or type(record_count) is not int or not 0 <= record_count <= self.max_records
                    or type(snapshot_byte_count) is not int
                    or not 1 <= snapshot_byte_count <= self.max_bytes
                    or type(first_cursor) is not str or not first_cursor or len(first_cursor) > 2048):
                if type(record_count) is int and record_count > self.max_records:
                    raise HistoryExportError("HISTORY_EXPORT_RECORD_LIMIT", 413)
                if type(snapshot_byte_count) is int and snapshot_byte_count > self.max_bytes:
                    raise HistoryExportError("HISTORY_EXPORT_BYTE_LIMIT", 413)
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
            with self._lock:
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.archive_snapshot_id = snapshot_id
                job.archive_snapshot_digest = snapshot_digest
                job.archive_snapshot_record_count = record_count
                job.max_output_bytes = (
                    snapshot_byte_count + record_count + 4096
                    if job.format == "json"
                    else 2 * snapshot_byte_count + 128 * record_count + 4096
                )
                job.phase = "SNAPSHOT_READY"

            self._ensure_preparing(job)
            fd = os.open(job.part_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            output = os.fdopen(fd, "wb")
            writer = _BoundedWriter(
                output, max_bytes=job.max_output_bytes or self.max_bytes,
            )
            queried_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            if job.format == "json":
                metadata = {
                    "schema": "AQN-RESEARCH-ARCHIVE-EXPORT/1",
                    "export_kind": "research_archives",
                    "account_id": job.account_id,
                    "execution_authority": False,
                    "queried_at": queried_at,
                    "snapshot_id": snapshot_id,
                    "snapshot_digest": snapshot_digest,
                    "archive_query": archive_query,
                    "snapshot_record_count": record_count,
                    "snapshot_byte_count": snapshot_byte_count,
                }
                writer.write(json.dumps(
                    metadata, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
                )[:-1])
                writer.write(',"items":[')
            else:
                writer.write("\ufeff" + _csv_research_archive_header() + "\r\n")
                writer.write(_csv_research_archive_metadata_row({
                    "schema": "AQN-RESEARCH-ARCHIVE-EXPORT/1",
                    "account_id": job.account_id,
                    "snapshot_id": snapshot_id,
                    "snapshot_digest": snapshot_digest,
                    "archive_query": archive_query,
                    "record_count": record_count,
                    "byte_count": snapshot_byte_count,
                    "queried_at": queried_at,
                }) + "\r\n")

            page_limit = min(self.page_size, 200)
            cursor = first_cursor
            seen_cursors = {cursor}
            count = 0
            while True:
                self._ensure_preparing(job)
                try:
                    page = page_reader(cursor=cursor, limit=page_limit)
                except HistoryExportError:
                    raise
                except Exception as exc:
                    raise _research_archive_export_error(exc) from None
                self._ensure_preparing(job)
                if type(page) is not dict:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                if (page.get("schema") != "AQN-RESEARCH-ARCHIVE-EXPORT-PAGE/1"
                        or page.get("status") != "AVAILABLE"
                        or page.get("account_id") != job.account_id
                        or page.get("snapshot_id") != snapshot_id
                        or page.get("snapshot_digest") != snapshot_digest
                        or page.get("archive_query") != archive_query
                        or type(page.get("record_count")) is not int
                        or page.get("record_count") != record_count
                        or type(page.get("byte_count")) is not int
                        or page.get("byte_count") != snapshot_byte_count):
                    raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
                items = page.get("items")
                next_cursor = page.get("next_cursor")
                if (type(items) is not list or len(items) > page_limit
                        or (next_cursor is not None and (
                            type(next_cursor) is not str or not next_cursor or len(next_cursor) > 2048
                        ))):
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                if next_cursor is not None and (not items or next_cursor in seen_cursors):
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                if count + len(items) > record_count or count + len(items) > self.max_records:
                    raise HistoryExportError("HISTORY_EXPORT_RECORD_LIMIT", 413)

                for item in items:
                    self._ensure_preparing(job)
                    if not _valid_research_archive_export_item(item):
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                    try:
                        encoded_item = json.dumps(
                            item, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
                        )
                    except (TypeError, ValueError, OverflowError):
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503) from None
                    if job.format == "json":
                        if count:
                            writer.write(",")
                        writer.write(encoded_item)
                    else:
                        writer.write(_csv_research_archive_row(item) + "\r\n")
                    count += 1

                with self._lock:
                    if job.status != "PREPARING" or job.cancel_event.is_set():
                        raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                    job.pages_read += 1
                    job.records_written = count
                    job.bytes_written = writer.byte_count
                    job.phase = "READING"
                if next_cursor is None:
                    break
                cursor = next_cursor
                seen_cursors.add(cursor)

            if count != record_count:
                raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
            with self._lock:
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.phase = "FINALIZING"
            if job.format == "json":
                writer.write("]}")
            output.flush()
            os.fsync(output.fileno())
            output.close()
            output = None
            self._ensure_preparing(job)
            os.replace(job.part_path, job.final_path)
            published = True
            with self._lock:
                self._ensure_preparing(job)
                if job.status != "PREPARING" or job.cancel_event.is_set():
                    raise HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
                job.status = "READY"
                job.phase = "READY"
                job.record_count = count
                job.bytes_written = writer.byte_count
                job.sha256 = writer.digest.hexdigest()
                job.expires_monotonic = time.monotonic() + self.ready_ttl_seconds
                job.expires_at = _utc_text(time.time() + self.ready_ttl_seconds)
                timer = Timer(self.ready_ttl_seconds, self._expire_ready_job, args=(export_id,))
                timer.daemon = True
                job.expire_timer = timer
                try:
                    timer.start()
                except RuntimeError:
                    job.expire_timer = None
        except HistoryExportError as exc:
            self._finish_error(job, exc.code)
        except OSError:
            self._finish_error(job, "HISTORY_EXPORT_WRITE_FAILED")
        except Exception:
            self._finish_error(job, "HISTORY_EXPORT_FAILED")
        finally:
            if output is not None:
                try:
                    output.close()
                except OSError:
                    pass
            with self._lock:
                if not published or job.status != "READY":
                    if job.cleanup_status is None:
                        job.cleanup_status = "PENDING"
                    self._cleanup_artifacts_locked(job, excluding_thread=current_thread())
                if self._closed:
                    self._remove_root_if_closed_locked(excluding_thread=current_thread())

    def _run_close_available_plans_job(self, export_id, page_reader) -> None:
        with self._lock:
            job = self._jobs.get(export_id)
        if job is None:
            return
        output, published = None, False
        try:
            self._ensure_preparing(job)
            cursor, count, previous_sequence, scanned = None, 0, None, 0
            seen_cursors = set()
            page_limit = min(self.page_size, 50)
            writer = None
            while True:
                self._ensure_preparing(job)
                # Empty scan segments are valid. Bound their cursor history as
                # well as rows, bytes and elapsed time; never silently truncate.
                if job.pages_read >= MAX_RECORDS:
                    raise HistoryExportError("HISTORY_EXPORT_PAGE_LIMIT", 413)
                try:
                    page = page_reader(archive_ref=job.filters["archive_ref"], cursor=cursor, limit=page_limit)
                except HistoryExportError:
                    raise
                except Exception as exc:
                    raise _close_available_export_error(exc) from None
                self._ensure_preparing(job)
                _validate_close_available_export_page(page, job, cursor, page_limit)
                if job.close_archive_session_id is None:
                    with self._lock:
                        self._ensure_preparing(job)
                        job.close_archive_session_id = page["session_id"]
                        job.close_archive_through = dict(page["through"])
                        job.close_archive_reasons = list(page["verification_reasons"])
                    previous_sequence = page["through"]["sequence"] + 1
                    fd = os.open(job.part_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                    output = os.fdopen(fd, "wb")
                    writer = _BoundedWriter(output, max_bytes=self.max_bytes)
                    metadata = {
                        "schema": "AQN-CLOSE-AVAILABLE-PLAN-EXPORT/1", "export_kind": job.export_kind,
                        "account_id": job.account_id, "execution_authority": False,
                        "queried_at": _utc_text(time.time()), **_close_available_export_scope(job),
                    }
                    if job.format == "json":
                        writer.write(json.dumps(metadata, ensure_ascii=False, separators=(",", ":"), allow_nan=False)[:-1])
                        writer.write(',"items":[')
                    else:
                        writer.write("\ufeff" + ",".join(_csv_cell(key) for key in _CLOSE_PLAN_CSV_COLUMNS) + "\r\n")
                        writer.write(_csv_close_plan_row({"row_type": "metadata", **metadata}) + "\r\n")
                scanned += page["scanned_count"]
                if scanned > job.close_archive_through["sequence"]:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                if count + len(page["items"]) > self.max_records:
                    raise HistoryExportError("HISTORY_EXPORT_RECORD_LIMIT", 413)
                for item in page["items"]:
                    self._ensure_preparing(job)
                    _validate_close_available_export_item(item, job, previous_sequence)
                    encoded = json.dumps(item, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                    if job.format == "json":
                        if count:
                            writer.write(",")
                        writer.write(encoded)
                    else:
                        writer.write(_csv_close_plan_row({
                            "row_type": "record", "account_id": job.account_id,
                            "archive_ref": job.filters["archive_ref"], "session_id": job.close_archive_session_id,
                            "source": "ARCHIVED_SESSION", "verification_status": "UNVERIFIED",
                            "sequence": item["sequence"], "command_key": item["command_key"], "record": item,
                        }) + "\r\n")
                    previous_sequence = item["sequence"]
                    count += 1
                with self._lock:
                    self._ensure_preparing(job)
                    job.pages_read += 1
                    job.records_written = count
                    job.bytes_written = writer.byte_count
                next_cursor = page["next_cursor"]
                if next_cursor is None:
                    if scanned != job.close_archive_through["sequence"]:
                        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                    break
                if scanned >= job.close_archive_through["sequence"]:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                cursor_digest = hashlib.sha256(next_cursor.encode("utf-8")).digest()
                if cursor_digest in seen_cursors:
                    raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
                seen_cursors.add(cursor_digest)
                cursor = next_cursor

            self._ensure_preparing(job)
            with self._lock:
                self._ensure_preparing(job)
                job.phase = "FINALIZING"
            if job.format == "json":
                writer.write(f'],"complete":true,"record_count":{count}}}')
            else:
                writer.write(_csv_close_plan_row({"row_type": "completion", "complete": True,
                                                  "record_count": count}) + "\r\n")
            output.flush()
            os.fsync(output.fileno())
            output.close()
            output = None
            self._ensure_preparing(job)
            os.replace(job.part_path, job.final_path)
            published = True
            with self._lock:
                self._ensure_preparing(job)
                job.status = "READY"
                job.phase = "READY"
                job.record_count = count
                job.bytes_written = writer.byte_count
                job.sha256 = writer.digest.hexdigest()
                job.expires_monotonic = time.monotonic() + self.ready_ttl_seconds
                job.expires_at = _utc_text(time.time() + self.ready_ttl_seconds)
                timer = Timer(self.ready_ttl_seconds, self._expire_ready_job, args=(export_id,))
                timer.daemon = True
                job.expire_timer = timer
                try:
                    timer.start()
                except RuntimeError:
                    job.expire_timer = None
        except HistoryExportError as exc:
            self._finish_error(job, exc.code)
        except OSError:
            self._finish_error(job, "HISTORY_EXPORT_WRITE_FAILED")
        except Exception:
            self._finish_error(job, "HISTORY_EXPORT_SOURCE_INVALID")
        finally:
            if output is not None:
                try:
                    output.close()
                except OSError:
                    pass
            with self._lock:
                if not published or job.status != "READY":
                    if job.cleanup_status is None:
                        job.cleanup_status = "PENDING"
                    self._cleanup_artifacts_locked(job, excluding_thread=current_thread())
                if self._closed:
                    self._remove_root_if_closed_locked(excluding_thread=current_thread())

    def _finish_error(self, job: _ExportJob, code: str) -> None:
        with self._lock:
            if job.status == "CANCELLED":
                job.status = "CANCELLED"
                job.phase = "CANCELLED"
                job.error_code = "HISTORY_EXPORT_CANCELLED"
            elif job.status == "PREPARING":
                job.status = "FAILED"
                job.phase = "FAILED"
                job.error_code = code
                job.cleanup_status = "PENDING"
                job.expires_monotonic = time.monotonic() + TERMINAL_TTL_SECONDS
                job.expires_at = _utc_text(time.time() + TERMINAL_TTL_SECONDS)


_CLOSE_PLAN_FINANCIAL_SCOPE = "ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN"
_CLOSE_PLAN_UNVERIFIED_REASONS = {"ARCHIVE_SESSION_HEAD_UNANCHORED", "ARCHIVE_JOBS_HISTORY_UNVERIFIED"}
_CLOSE_PLAN_PROGRESS = ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                        "terminal_without_fill_quantity", "residual_quantity")
_CLOSE_PLAN_CSV_COLUMNS = (
    "row_type", "schema", "export_kind", "account_id", "archive_ref", "session_id", "source",
    "verification_status", "verification_reasons", "financial_state_scope", "execution_authority",
    "queried_at", "through", "sequence", "command_key", "record", "complete", "record_count",
)


def _close_archive_token(value):
    return type(value) is str and 1 <= len(value) <= 4096


def _close_archive_code(value):
    return type(value) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", value) is not None


def _close_available_export_scope(job):
    return {
        "archive_ref": job.filters["archive_ref"], "source": "ARCHIVED_SESSION",
        "financial_state_scope": _CLOSE_PLAN_FINANCIAL_SCOPE, "verification_status": "UNVERIFIED",
        "session_id": job.close_archive_session_id,
        "through": dict(job.close_archive_through) if job.close_archive_through is not None else None,
        "verification_reasons": list(job.close_archive_reasons),
    }


def _validate_close_available_export_page(page, job, cursor, limit):
    if not isinstance(page, Mapping):
        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
    if (page.get("account_id") != job.account_id or page.get("archive_ref") != job.filters["archive_ref"]):
        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
    through, reasons = page.get("through"), page.get("verification_reasons")
    session_id, items, next_cursor = page.get("session_id"), page.get("items"), page.get("next_cursor")
    if (page.get("schema") != "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1"
            or page.get("source") != "ARCHIVED_SESSION" or page.get("read_only") is not True
            or page.get("order") != "SEQUENCE_DESC" or page.get("verification_status") != "UNVERIFIED"
            or page.get("financial_state_scope") != _CLOSE_PLAN_FINANCIAL_SCOPE
            or type(session_id) is not str or not 1 <= len(session_id) <= 256
            or not isinstance(through, Mapping) or set(through) != {"sequence", "digest"}
            or type(through.get("sequence")) is not int or through["sequence"] < 0
            or type(through.get("digest")) is not str
            or (through["digest"] != "GENESIS" if through["sequence"] == 0
                else re.fullmatch(r"[0-9a-f]{64}", through["digest"]) is None)
            or type(reasons) is not list or not all(_close_archive_code(code) for code in reasons)
            or not _CLOSE_PLAN_UNVERIFIED_REASONS <= set(reasons)
            or type(page.get("limit")) is not int or page["limit"] != limit
            or type(page.get("scan_limit")) is not int or page["scan_limit"] != 256
            or type(page.get("scanned_count")) is not int or not 0 <= page["scanned_count"] <= 256
            or type(items) is not list or len(items) > min(limit, page["scanned_count"])
            or "next_cursor" not in page
            or (next_cursor is not None and (not _close_archive_token(next_cursor)
                or next_cursor == cursor or page["scanned_count"] == 0))):
        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
    if job.close_archive_session_id is not None and (
        session_id != job.close_archive_session_id or dict(through) != job.close_archive_through
        or reasons != job.close_archive_reasons
    ):
        raise HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)


def _validate_close_available_export_item(item, job, previous_sequence):
    def invalid():
        raise HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)

    if not isinstance(item, dict):
        invalid()
    key = item.get("command_key")
    sequence, locator = item.get("sequence"), item.get("archive_locator")
    if (type(sequence) is not int or not 0 < sequence < previous_sequence
            or item.get("record_status") not in {"VALID", "CORRUPT"}
            or not ((type(key) is str and key) or (key is None and item["record_status"] == "CORRUPT"))
            or item.get("source") != "ARCHIVED_SESSION" or item.get("read_only") is not True
            or item.get("status") != "UNKNOWN" or item.get("current_result_available") is not False
            or any(name not in item or item[name] is not None for name in
                   ("completion_state", "ledger_version", "requires_new_preview", "result_locator"))
            or item.get("verification_status") != "UNVERIFIED"
            or item.get("verification_reasons") != job.close_archive_reasons
            or not _close_archive_code(item.get("error_code"))
            or any(type(item.get(name)) is not str or re.fullmatch(r"[0-9a-f]{64}", item[name]) is None
                   for name in ("state_digest", "attention_digest"))
            or not isinstance(locator, Mapping)
            or dict(locator) != {"archive_ref": job.filters["archive_ref"], "session_id": job.close_archive_session_id,
                                "sequence": sequence, "command_key": key}):
        invalid()
    plan = item.get("plan")
    if item["record_status"] == "VALID":
        if (type(plan) is not dict or plan.get("account_id") != job.account_id
                or plan.get("command_key") != key or type(plan.get("items")) is not list):
            invalid()
    elif "plan" not in item or plan is not None:
        invalid()
    summary = item.get("summary")
    if summary is None and item["record_status"] == "CORRUPT":
        return
    if (type(summary) is not dict
            or any(type(summary.get(name)) is not int or summary[name] < 0
                   for name in ("instrument_count", "initial_held_quantity", "planned_quantity"))
            or type(summary.get("instruments")) is not list
            or len(summary["instruments"]) > min(8, summary["instrument_count"])
            or any(type(instrument) is not str or not instrument for instrument in summary["instruments"])
            or type(summary.get("instruments_truncated")) is not bool
            or any(name not in summary or summary[name] is not None for name in (*_CLOSE_PLAN_PROGRESS, "estimated_fee_total"))):
        invalid()


def _close_available_export_error(exc):
    code = getattr(exc, "code", None)
    if code is None and len(getattr(exc, "args", ())) == 1:
        code = exc.args[0]
    if _close_archive_code(code) and code.startswith(("CLOSE_AVAILABLE_ARCHIVE_", "PAPER_SESSION_", "PROFILE_LEASE_")):
        return HistoryExportError(code, 409)
    return HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503)


def _csv_close_plan_row(row):
    return ",".join(_csv_cell(row.get(column)) for column in _CLOSE_PLAN_CSV_COLUMNS)


def _csv_cell(value: Any) -> str:
    if value is None:
        text = ""
    elif isinstance(value, (dict, list)):
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    else:
        text = str(value)
    if re.match(r"^[=+\-@\t\r\n]", text) or re.match(r"^[=+\-@]", text.lstrip()):
        text = "'" + text
    return '"' + text.replace('"', '""') + '"'


_CSV_COLUMNS = (
    "account_id", "event_id", "type", "trading_day", "occurred_at", "time_basis",
    "recorded_at", "symbol", "round_key", "task_key", "source", "source_seq", "digest",
    "order_id", "fill_id", "ledger_version", "quantity", "price", "fee", "payload", "references",
)

_STRATEGY_MESSAGE_CSV_COLUMNS = (
    "message_id", "session_id", "channel", "sender_type", "sender_id",
    "sender_name", "content", "evidence", "status", "created_at",
)


def _csv_header() -> str:
    return ",".join(_csv_cell(column) for column in _CSV_COLUMNS)


def _csv_event_row(event: dict[str, Any]) -> str:
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    references = event.get("references") if isinstance(event.get("references"), dict) else {}
    row = {
        **event,
        "order_id": references.get("order_id"),
        "fill_id": references.get("fill_id"),
        "ledger_version": references.get("ledger_version"),
        "quantity": payload.get("quantity"),
        "price": payload.get("price"),
        "fee": payload.get("fee"),
    }
    return ",".join(_csv_cell(row.get(column)) for column in _CSV_COLUMNS)


def _csv_strategy_message_header() -> str:
    return ",".join(_csv_cell(column) for column in _STRATEGY_MESSAGE_CSV_COLUMNS)


def _csv_strategy_message_row(message: dict[str, Any]) -> str:
    return ",".join(
        _csv_cell(message.get(column)) for column in _STRATEGY_MESSAGE_CSV_COLUMNS
    )


_RESEARCH_ARCHIVE_CSV_COLUMNS = (
    "row_type", "schema", "export_kind", "account_id", "execution_authority",
    "queried_at", "snapshot_id", "snapshot_digest", "archive_query",
    "snapshot_record_count", "snapshot_byte_count", "archive_id", "manifest",
    "manifest_digest", "visibility", "owner", "id", "record_digest", "record",
)


def _csv_research_archive_header() -> str:
    return ",".join(_csv_cell(column) for column in _RESEARCH_ARCHIVE_CSV_COLUMNS)


def _csv_research_archive_metadata_row(metadata: dict[str, Any]) -> str:
    row = {
        "row_type": "metadata",
        "schema": metadata["schema"],
        "export_kind": "research_archives",
        "account_id": metadata["account_id"],
        "execution_authority": False,
        "queried_at": metadata["queried_at"],
        "snapshot_id": metadata["snapshot_id"],
        "snapshot_digest": metadata["snapshot_digest"],
        "archive_query": metadata["archive_query"],
        "snapshot_record_count": metadata["record_count"],
        "snapshot_byte_count": metadata["byte_count"],
    }
    return ",".join(_csv_cell(row.get(column)) for column in _RESEARCH_ARCHIVE_CSV_COLUMNS)


def _csv_research_archive_row(item: dict[str, Any]) -> str:
    row = {
        "row_type": "record",
        "archive_id": item["archive_id"],
        "manifest": item["manifest"],
        "manifest_digest": item["manifest_digest"],
        "visibility": item["visibility"],
        "owner": item["owner"],
        "id": item["id"],
        "record_digest": item["record_digest"],
        "record": item["record"],
    }
    return ",".join(_csv_cell(row.get(column)) for column in _RESEARCH_ARCHIVE_CSV_COLUMNS)


def _valid_research_archive_export_item(item: Any) -> bool:
    if type(item) is not dict or set(item) != {
        "archive_id", "manifest", "manifest_digest", "visibility",
        "owner", "id", "record_digest", "record",
    }:
        return False
    if (type(item.get("archive_id")) is not str or not item["archive_id"]
            or type(item.get("manifest")) is not dict
            or type(item.get("manifest_digest")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", item["manifest_digest"]) is None
            or type(item.get("owner")) is not str or not item["owner"]
            or type(item.get("id")) is not str or not item["id"]
            or type(item.get("record_digest")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", item["record_digest"]) is None
            or type(item.get("record")) is not dict):
        return False
    visibility = item.get("visibility")
    return (
        type(visibility) is dict
        and set(visibility) == {"version", "digest", "visible"}
        and type(visibility.get("version")) is int
        and visibility["version"] >= 1
        and type(visibility.get("digest")) is str
        and re.fullmatch(r"[0-9a-f]{64}", visibility["digest"]) is not None
        and type(visibility.get("visible")) is bool
    )


def _research_archive_export_error(exc: Exception) -> HistoryExportError:
    code = getattr(exc, "code", None)
    if code == "RESEARCH_ARCHIVE_EXPORT_CANCELLED":
        return HistoryExportError("HISTORY_EXPORT_CANCELLED", 409)
    if code in {
        "RESEARCH_ARCHIVE_EXPORT_CURSOR_INVALID",
        "RESEARCH_ARCHIVE_EXPORT_SNAPSHOT_EXPIRED",
        "RESEARCH_ARCHIVE_ACCOUNT_BINDING_UNAVAILABLE",
        "RESEARCH_ARCHIVE_ACCOUNT_BINDING_INVALID",
        "PROFILE_LEASE_UNAVAILABLE",
    }:
        return HistoryExportError("HISTORY_EXPORT_SCOPE_CHANGED", 409)
    if code == "RESEARCH_ARCHIVE_EXPORT_CAPACITY":
        return HistoryExportError("HISTORY_EXPORT_CAPACITY", 429)
    if code == "RESEARCH_ARCHIVE_REQUEST_INVALID":
        return HistoryExportError("HISTORY_EXPORT_REQUEST_INVALID", 400)
    if code == "RESEARCH_ARCHIVE_EXPORT_LIMIT":
        return HistoryExportError("HISTORY_EXPORT_LIMIT", 413)
    if code in {
        "RESEARCH_ARCHIVE_SOURCE_INVALID",
        "LOCAL_STORAGE_INTEGRITY_ERROR",
        "GRAPH_RECORD_IMMUTABILITY_VIOLATION",
        "TEAM_RECORD_IMMUTABILITY_VIOLATION",
        "SOURCE_FACTS_INVALID",
    }:
        return HistoryExportError("HISTORY_EXPORT_SOURCE_INVALID", 503)
    return HistoryExportError("HISTORY_EXPORT_SOURCE_UNAVAILABLE", 503)

