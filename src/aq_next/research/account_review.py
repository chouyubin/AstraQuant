"""Read-only, profile-bound daily account review with an append-only journal.

Daily PnL and historical end-of-day positions are never inferred from current
ledger values. Optional model output is advisory text and has no write capability.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import base64
import hashlib
import json
from itertools import islice
from pathlib import Path
import re
import sqlite3
import threading
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
)
from aq_next.persistence.event_facts import verified_payload
from aq_next.research.fill_profit import LEDGER_REALIZED_PNL_FORMULA, sell_realized_pnl

_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SECRET_KEY_RE = re.compile(r"(?:secret|token|password|passwd|credential|api.?key|authorization|private.?key)", re.I)
_SECRET_VALUE_RE = re.compile(
    r"(?i)(?:bearer\s+\S+|sk-[A-Za-z0-9_-]{12,}|"
    r"(?:api[_-]?key|access[_-]?token|secret|password)\s*[:=]\s*\S+)"
)
_MODEL_USAGE_FIELDS = frozenset({
    "request_id", "budget_owner", "grant_id", "grant_version", "model_account_id",
    "provider_id", "model", "evidence_origin", "model_location", "output_tokens",
    "reserved_cost", "cached", "purpose",
})
_LOCKS: dict[tuple[str, str], threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


class AccountReviewError(ValueError):
    """Stable, non-sensitive service error."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _aware_iso(value: Any) -> str | None:
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(_SHANGHAI).isoformat()


def _local_day(value: Any) -> str | None:
    normalized = _aware_iso(value)
    return None if normalized is None else datetime.fromisoformat(normalized).date().isoformat()


def _safe(value: Any, *, depth: int = 0) -> Any:
    """Bound JSON output and remove secret-bearing fields before persistence."""
    if depth > 8:
        return "[TRUNCATED]"
    if value is None or type(value) in (bool, int):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if type(value) is float:
        return value if value == value and value not in (float("inf"), float("-inf")) else None
    if isinstance(value, str):
        return _SECRET_VALUE_RE.sub("[REDACTED]", value[:1000])
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 200:
                result["_truncated"] = True
                break
            if not isinstance(key, str) or _SECRET_KEY_RE.search(key):
                continue
            result[key[:120]] = _safe(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple)):
        return [_safe(item, depth=depth + 1) for item in value[:200]]
    return str(value)[:200]


def _owner_lease(owner: Any) -> Any:
    return getattr(owner, "_profile_lease", getattr(owner, "profile_lease", None))


def _path_of(owner: Any) -> Path | None:
    value = getattr(owner, "path", None)
    return Path(value) if isinstance(value, (str, Path)) else None


def _source_row(owner: str, status: str, *, count: int | None = None,
                digest: str | None = None, scope: str | None = None) -> dict[str, Any]:
    row: dict[str, Any] = {"owner": owner, "status": status}
    if count is not None:
        row["record_count"] = count
    if digest is not None:
        row["head_sha256"] = digest
    if scope is not None:
        row["scope"] = scope
    return row


def _pick(value: Mapping[str, Any] | None, keys: tuple[str, ...]) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        return {}
    return _safe({key: value[key] for key in keys if key in value})


class AccountReviewService:
    """Generate/query daily reports from owner-provided, read-only facts.

    The host supplies the existing profile owners; this service does not load
    credentials. Constructor example:

        service = AccountReviewService(
            profile_root=profile_root, profile_lease=profile_lease,
            account_id=account_id, ledger=paper_ledger,
            team_record_store=team_records, strategy_store=strategy_workspace,
            risk_event_stream=risk_events, risk_policy_store=risk_policy,
            risk_lock_store=risk_locks, daily_nav_store=daily_nav,
            control_profile_reader=read_account_configuration,
            model_explainer=explain_review_facts,  # optional, text-only
        )
        result = service.execute("generate", {"date": "2026-10-18"})
    """

    def __init__(
        self,
        profile_root: str | Path,
        profile_lease: ProfileLease,
        *,
        account_id: str,
        ledger: Any | None,
        team_record_store: Any | None = None,
        strategy_store: Any | None = None,
        risk_event_stream: Any | None = None,
        risk_policy_store: Any | None = None,
        risk_lock_store: Any | None = None,
        daily_nav_store: Any | None = None,
        control_profile_reader: Callable[[str], Mapping[str, Any]] | None = None,
        model_explainer: Callable[..., Any] | None = None,
        model_explainer_unavailable_reason: str | None = None,
        close_research_reader: Callable[..., Any] | None = None,
        clock: Callable[[], datetime] | None = None,
        max_records: int = 300,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise AccountReviewError("PROFILE_LEASE_REQUIRED")
        if type(account_id) is not str or not account_id.strip() or len(account_id) > 200:
            raise AccountReviewError("ACCOUNT_ID_INVALID")
        if ledger is not None and not callable(getattr(ledger, "snapshot", None)):
            raise AccountReviewError("LEDGER_OWNER_INVALID")
        if daily_nav_store is not None and (
            not callable(getattr(daily_nav_store, "read", None))
            or not callable(getattr(daily_nav_store, "qualified_facts", None))
        ):
            raise AccountReviewError("DAILY_NAV_OWNER_INVALID")
        if (model_explainer_unavailable_reason is not None
                and (type(model_explainer_unavailable_reason) is not str
                     or not model_explainer_unavailable_reason
                     or len(model_explainer_unavailable_reason) > 120)):
            raise AccountReviewError("MODEL_BLOCKER_INVALID")
        if type(max_records) is not int or isinstance(max_records, bool) or not 1 <= max_records <= 2000:
            raise AccountReviewError("RECORD_LIMIT_INVALID")
        self.profile_root = Path(profile_root).expanduser().absolute()
        self.profile_lease = profile_lease
        try:
            self.profile_lease.assert_owner()
            self.db_path = bind_profile_store_target(
                profile_lease, self.profile_root / "account-review.sqlite3", profile_root=self.profile_root
            )
        except (ProfileLeaseError, OSError, ValueError) as exc:
            raise AccountReviewError("PROFILE_BINDING_INVALID") from exc
        self.account_id = account_id
        self.ledger = ledger
        self.team_record_store = team_record_store
        self.strategy_store = strategy_store
        self.risk_event_stream = risk_event_stream
        self.risk_policy_store = risk_policy_store
        self.risk_lock_store = risk_lock_store
        self.daily_nav_store = daily_nav_store
        self.control_profile_reader = control_profile_reader
        self.model_explainer = model_explainer
        self.model_explainer_unavailable_reason = model_explainer_unavailable_reason
        self.close_research_reader = close_research_reader
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.max_records = max_records
        for owner in (ledger, team_record_store, strategy_store, risk_event_stream,
                      risk_policy_store, risk_lock_store, daily_nav_store):
            if owner is None:
                continue
            lease = _owner_lease(owner)
            if lease is not None and lease is not profile_lease:
                raise AccountReviewError("OWNER_PROFILE_LEASE_MISMATCH")
            path = _path_of(owner)
            if path is not None:
                try:
                    profile_lease.assert_store_path(path)
                except ProfileLeaseError as exc:
                    raise AccountReviewError("OWNER_PATH_OUTSIDE_PROFILE") from exc

    def execute(self, action: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Dispatch generate, get and list actions."""
        if type(action) is not str or not isinstance(payload, Mapping):
            raise AccountReviewError("REQUEST_INVALID")
        if action == "generate":
            if set(payload) not in ({"date"}, {"date", "refresh_if_changed"}):
                raise AccountReviewError("REQUEST_FIELDS_INVALID")
            return {"report": self.generate(
                payload["date"], refresh_if_changed=payload.get("refresh_if_changed", False),
            )}
        if action == "get":
            if set(payload) != {"review_id"} or type(payload.get("review_id")) is not str:
                raise AccountReviewError("REQUEST_FIELDS_INVALID")
            report = self.get(payload["review_id"])
            if report is None:
                raise AccountReviewError("REVIEW_NOT_FOUND")
            return {"report": report}
        if action == "list":
            if set(payload) - {"limit", "cursor"}:
                raise AccountReviewError("REQUEST_FIELDS_INVALID")
            return self.list_reports(limit=payload.get("limit", 20), cursor=payload.get("cursor"))
        raise AccountReviewError("ACTION_NOT_SUPPORTED")

    def generate(self, review_date: str, *, refresh_if_changed: bool = False,
                 retained_model_context: bool = False) -> dict[str, Any]:
        if type(refresh_if_changed) is not bool:
            raise AccountReviewError("REFRESH_IF_CHANGED_INVALID")
        if self.ledger is None:
            raise AccountReviewError("ACCOUNT_NOT_INITIALIZED")
        selected_date = self._validate_date(review_date)
        now = self._now()
        lock_key = (str(self.profile_root.resolve()), self.account_id)
        with _LOCKS_GUARD:
            lock = _LOCKS.setdefault(lock_key, threading.RLock())
        with lock:
            self.profile_lease.assert_owner()
            collected = self._collect(selected_date, now)
            source_guard = None
            close_research = None
            if self.close_research_reader is not None:
                try:
                    close_research, source_guard = self.close_research_reader(selected_date, observation_at=now)
                except Exception as exc:
                    from aq_next.data.analysis_snapshot_acquisition import public_error_code

                    close_research = {
                        "date": selected_date, "status": "PARTIAL", "symbols": [],
                        "execution_authority": False,
                        "reason": public_error_code(exc, "ACCOUNT_REVIEW_RESEARCH_UNAVAILABLE"),
                    }
                    source_guard = None
                close_research = _safe(close_research)
                collected["sections"]["close_research"] = close_research
                if close_research.get("clock_fallback_reason"):
                    collected["missing"].append({"source": "TrustedClock", "reason": close_research["clock_fallback_reason"]})
                if close_research["status"] != "COMPLETE":
                    collected["missing"].append({
                        "source": "CloseResearch", "reason": close_research.get("reason", "ACCOUNT_REVIEW_RESEARCH_PARTIAL"),
                    })
            stable_sections = _safe(collected["sections"])
            positions = stable_sections.get("positions")
            if isinstance(positions, dict):
                positions.pop("as_of", None)
            # An observation timestamp or freshly issued source receipt
            # alone does not make an unchanged headline a new report revision.
            stable_research = stable_sections.get("close_research", {})
            stable_research.pop("observed_at", None)
            for row in stable_research.get("symbols", ()):
                for item in row["news"].get("items", ()):
                    item.pop("observed_at", None)
                    item.pop("notice_receipt_ref", None)
            fingerprint = _digest({
                "account_id": self.account_id, "date": selected_date,
                "sections": stable_sections, "sources": collected["sources"],
                "missing": collected["missing"],
                "model_configured": self.model_explainer is not None,
                "model_blocker": self.model_explainer_unavailable_reason,
                **({"model_context": "RETAINED_RESEARCH"} if retained_model_context else {}),
            })
            self._ensure_database()
            previous = self._find_latest_for_facts(selected_date, fingerprint)
            attempt_digest = fingerprint
            if previous is not None:
                # Scheduled observations do not retry a model failure on the
                # same facts. Explicit/manual retries retain their contract.
                if refresh_if_changed:
                    return previous
                prior_judgment = (
                    previous.get("sections", {}).get("judgment_and_deviations", {})
                    if isinstance(previous.get("sections"), Mapping) else {}
                )
                retryable = (
                    isinstance(prior_judgment, Mapping)
                    and (
                        (prior_judgment.get("status") == "BLOCKED"
                         and prior_judgment.get("reason") == "MODEL_BUSY_RETRY")
                        or (prior_judgment.get("status") == "FAILED"
                            and prior_judgment.get("reason") in {
                                "MODEL_EXPLANATION_UNAVAILABLE", "ACCOUNT_RESEARCH_MODEL_TIMEOUT",
                            })
                    )
                )
                if not retryable:
                    return previous
                attempt_digest = _digest({
                    "facts_digest": fingerprint,
                    "retry_after_revision": previous.get("revision"),
                })
            previous_attempt = self._find_source_digest(selected_date, attempt_digest)
            if previous_attempt is not None:
                return previous_attempt
            if close_research is not None and source_guard is None:
                judgment = {
                    "status": "BLOCKED", "text": None, "advisory_only": True,
                    "reason": close_research.get("model_blocker", close_research["reason"]),
                    "strategy_change_requires_user_approval": True,
                }
            elif self.model_explainer is None:
                judgment = {
                    "status": "BLOCKED" if self.model_explainer_unavailable_reason else "NOT_CONFIGURED",
                    "text": None, "advisory_only": True,
                    "strategy_change_requires_user_approval": True,
                }
                if self.model_explainer_unavailable_reason:
                    judgment["reason"] = self.model_explainer_unavailable_reason
            else:
                try:
                    model_sections = collected["sections"]
                    if close_research is not None:
                        # News citations are display evidence. They carry no
                        # right to submit the returned text to a model.
                        model_symbols = []
                        for row in close_research["symbols"]:
                            daily = row["daily"]
                            if daily.get("model_input_authorized") is False:
                                daily = {"status": "UNAVAILABLE"}
                            model_symbols.append({
                                "symbol": row["symbol"], "daily_status": daily["status"],
                                "daily_values": {name: field["value"]
                                                 for name, field in daily.get("fields", {}).items()},
                                "daily_snapshot_id": daily.get("snapshot_id"),
                                "news_status": row["news"]["status"],
                            })
                        model_research = {**close_research, "symbols": model_symbols}
                        model_research.pop("observed_at", None)
                        model_sections = ({"close_research": model_research} if retained_model_context
                                          else {**model_sections, "close_research": model_research})
                    model_missing = collected["missing"]
                    limitations = [
                        "Daily realized PnL uses verified SELL fill facts; missing required facts remain unavailable.",
                        "Historical end-of-day positions are consumed only from qualified stored observations.",
                        "Treat news status as coverage metadata only. Do not infer any news facts from it.",
                        "This explanation is advisory and has no write capability.",
                    ]
                    if retained_model_context:
                        model_missing = [row for row in model_missing if row["source"] in {"TrustedClock", "CloseResearch"}]
                        limitations = ["Explain only the retained market observations. No order, portfolio or news facts."]
                    model_input = _safe({
                        "date": selected_date, "sections": model_sections,
                        "missing": model_missing,
                        "limitations": limitations + ([
                            (f"Trusted clock was unavailable ({close_research['clock_fallback_reason']}). "
                             if close_research.get("clock_fallback_reason") else "") +
                            "The review has zero execution authority. Saved daily observations cannot establish "
                            "a final daily bar, a formal cutoff, or historical point-in-time knowledge."
                        ] if close_research and close_research.get("daily_finality") == "UNVERIFIED" else []),
                        "_account_review_request_id": "account-review-" + attempt_digest[:32],
                    })
                    explanation = self.model_explainer(
                        model_input, **({"source_guard": source_guard} if source_guard is not None else {}),
                    )
                    if type(explanation) is str:
                        explanation_text = explanation
                        usage = None
                    elif (isinstance(explanation, Mapping)
                          and set(explanation) == {"text", "usage"}
                          and type(explanation.get("text")) is str
                          and isinstance(explanation.get("usage"), Mapping)):
                        explanation_text = explanation["text"]
                        usage = {
                            key: _safe(value)
                            for key, value in explanation["usage"].items()
                            if key in _MODEL_USAGE_FIELDS
                        }
                    else:
                        raise TypeError
                    if not explanation_text.strip():
                        raise TypeError
                    judgment = {
                        "status": "GENERATED", "text": _safe(explanation_text),
                        "advisory_only": True,
                        "strategy_change_requires_user_approval": True,
                    }
                    if usage is not None:
                        judgment["usage"] = usage
                    collected["sources"].append(_source_row(
                        "PaperApplication.strategy_model_client", "ADVISORY_TEXT_ONLY",
                        digest=_digest({"text": judgment["text"], "usage": usage}),
                        scope="BUDGETED_ACCOUNT_REVIEW_NO_LEDGER_RISK_OR_STRATEGY_WRITE",
                    ))
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    busy = code == "MODEL_BUSY_RETRY"
                    reason = "MODEL_BUSY_RETRY" if busy else "MODEL_EXPLANATION_UNAVAILABLE"
                    if retained_model_context and code in {"TIMEOUT", "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"}:
                        reason = "ACCOUNT_RESEARCH_MODEL_TIMEOUT"
                    judgment = {
                        "status": "BLOCKED" if busy else "FAILED",
                        "text": None, "advisory_only": True,
                        "strategy_change_requires_user_approval": True,
                        "reason": reason,
                    }
                    collected["sources"].append(_source_row(
                        "PaperApplication.strategy_model_client",
                        "BLOCKED" if busy else "FAILED",
                        scope="BUDGETED_ACCOUNT_REVIEW_ADVISORY",
                    ))
            if close_research is not None and judgment["status"] != "GENERATED":
                collected["missing"].append({
                    "source": "AccountReviewModel", "reason": judgment.get("reason", "MODEL_NOT_CONFIGURED"),
                })
            report = {
                "schema": "AQN-ACCOUNT-DAILY-REVIEW/1",
                "review_id": "AR-" + hashlib.sha256(
                    f"{self.account_id}|{selected_date}|{attempt_digest}".encode("utf-8")
                ).hexdigest()[:24],
                "account_id": self.account_id, "date": selected_date,
                "generated_at": now.astimezone(_SHANGHAI).isoformat(),
                "status": self._status(collected), "source_digest": attempt_digest,
                "facts_digest": fingerprint,
                "sources": collected["sources"], "missing": collected["missing"],
                "sections": {**collected["sections"], "judgment_and_deviations": judgment},
                "limitations": [
                    "No daily PnL is derived from cumulative ledger values.",
                    "Current positions are not presented as historical end-of-day positions.",
                    "Historical end-of-day positions are not reconstructed from current ledger values.",
                    "Model explanation, when present, is advisory text only.",
                ],
                "strategy_change_requires_user_approval": True,
            }
            if close_research is not None:
                report.update({
                    "clock_basis": close_research.get("clock_basis", "UNKNOWN"),
                    "clock_trust": close_research.get("clock_trust", "UNVERIFIED"),
                    "clock_degraded": bool(close_research.get("clock_fallback_reason")),
                    "market_input_day": close_research.get("market_input_day"),
                    "daily_finality": close_research.get("daily_finality", "UNVERIFIED"),
                    "point_in_time_qualified": close_research.get("point_in_time_qualified", False),
                    "research_only": True,
                    "execution_authority": False,
                })
            return self._append_report(report)

    def get(self, review_id: str) -> dict[str, Any] | None:
        if type(review_id) is not str or not 1 <= len(review_id) <= 120:
            raise AccountReviewError("REVIEW_ID_INVALID")
        with self._connect(write=False) as db:
            if db is None:
                return None
            row = db.execute(
                "SELECT payload_json FROM account_review_reports WHERE account_id=? AND review_id=?",
                (self.account_id, review_id),
            ).fetchone()
        return None if row is None else json.loads(row[0])

    def list_reports(self, *, limit: int = 20, cursor: str | None = None) -> dict[str, Any]:
        if type(limit) is not int or isinstance(limit, bool) or not 1 <= limit <= 100:
            raise AccountReviewError("PAGE_LIMIT_INVALID")
        boundary = self._decode_cursor(cursor) if cursor is not None else None
        with self._connect(write=False) as db:
            if db is None:
                return {"reports": [], "next_cursor": None}
            if boundary is None:
                rows = db.execute(
                    "SELECT review_id,generated_at,revision,payload_json FROM account_review_reports "
                    "WHERE account_id=? ORDER BY generated_at DESC,review_id DESC LIMIT ?",
                    (self.account_id, limit + 1),
                ).fetchall()
            else:
                generated_at, review_id = boundary
                rows = db.execute(
                    "SELECT review_id,generated_at,revision,payload_json FROM account_review_reports "
                    "WHERE account_id=? AND (generated_at < ? OR (generated_at = ? AND review_id < ?)) "
                    "ORDER BY generated_at DESC,review_id DESC LIMIT ?",
                    (self.account_id, generated_at, generated_at, review_id, limit + 1),
                ).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        reports = []
        for row in rows:
            report = json.loads(row[3])
            report["revision"] = int(row[2])
            reports.append(report)
        next_cursor = self._encode_cursor(rows[-1][1], rows[-1][0]) if has_more and rows else None
        return {"reports": reports, "next_cursor": next_cursor}

    def _validate_date(self, value: Any) -> str:
        if type(value) is not str or not _DATE_RE.fullmatch(value):
            raise AccountReviewError("REVIEW_DATE_INVALID")
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise AccountReviewError("REVIEW_DATE_INVALID") from exc
        if parsed.isoformat() != value:
            raise AccountReviewError("REVIEW_DATE_INVALID")
        if parsed > self._now().astimezone(_SHANGHAI).date():
            raise AccountReviewError("REVIEW_DATE_IN_FUTURE")
        return value

    def _now(self) -> datetime:
        try:
            value = self.clock()
        except Exception as exc:
            raise AccountReviewError("CLOCK_UNAVAILABLE") from exc
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise AccountReviewError("CLOCK_INVALID")
        return value

    @contextmanager
    def _connect(self, *, write: bool):
        self.profile_lease.assert_owner()
        operation = self.profile_lease.commit_operation() if write else self.profile_lease.operation()
        try:
            with operation:
                with self.profile_lease.store_path_scope(self.db_path, allow_leaf_replacement=write):
                    with self.profile_lease.sqlite_connection_scope(self.db_path):
                        assert_owned_directory(self.profile_root)
                        existing = assert_sqlite_owned_paths(self.db_path, allow_missing=True)
                        if existing is None and any(
                            Path(str(self.db_path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm")
                        ):
                            raise AccountReviewError("REPORT_STORE_UNAVAILABLE")
                        if not write and existing is None:
                            yield None
                            return
                        if write:
                            db = sqlite3.connect(self.db_path, timeout=5, isolation_level=None)
                            db.execute("PRAGMA foreign_keys=ON")
                        else:
                            db = sqlite3.connect(
                                self.db_path.as_uri() + "?mode=ro", uri=True, timeout=5, isolation_level=None
                            )
                            db.execute("PRAGMA query_only=ON")
                        db.row_factory = sqlite3.Row
                        try:
                            yield db
                        finally:
                            db.close()
        except (ProfileLeaseError, PathGuardError, sqlite3.Error) as exc:
            raise AccountReviewError("REPORT_STORE_UNAVAILABLE") from exc

    def _ensure_database(self) -> None:
        with self._connect(write=True) as db:
            assert db is not None
            db.execute(
                "CREATE TABLE IF NOT EXISTS account_review_reports ("
                "review_id TEXT PRIMARY KEY, account_id TEXT NOT NULL, review_date TEXT NOT NULL, "
                "generated_at TEXT NOT NULL, revision INTEGER NOT NULL, source_digest TEXT NOT NULL, "
                "status TEXT NOT NULL, payload_json TEXT NOT NULL, facts_digest TEXT, "
                "UNIQUE(account_id,review_date,source_digest), UNIQUE(account_id,review_date,revision))"
            )
            columns = {row[1] for row in db.execute("PRAGMA table_info(account_review_reports)")}
            if "facts_digest" not in columns:
                db.execute("ALTER TABLE account_review_reports ADD COLUMN facts_digest TEXT")
            db.execute(
                "CREATE INDEX IF NOT EXISTS ix_account_review_list "
                "ON account_review_reports(account_id,generated_at DESC,review_id DESC)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS ix_account_review_facts "
                "ON account_review_reports(account_id,review_date,facts_digest,revision DESC)"
            )
            db.execute(
                "CREATE TRIGGER IF NOT EXISTS account_review_no_update BEFORE UPDATE "
                "ON account_review_reports BEGIN SELECT RAISE(ABORT,'ACCOUNT_REVIEW_APPEND_ONLY'); END"
            )
            db.execute(
                "CREATE TRIGGER IF NOT EXISTS account_review_no_delete BEFORE DELETE "
                "ON account_review_reports BEGIN SELECT RAISE(ABORT,'ACCOUNT_REVIEW_APPEND_ONLY'); END"
            )
            db.commit()

    def _find_source_digest(self, review_date: str, source_digest: str) -> dict[str, Any] | None:
        with self._connect(write=False) as db:
            if db is None:
                return None
            row = db.execute(
                "SELECT payload_json,revision FROM account_review_reports "
                "WHERE account_id=? AND review_date=? AND source_digest=?",
                (self.account_id, review_date, source_digest),
            ).fetchone()
        if row is None:
            return None
        result = json.loads(row[0])
        result["revision"] = int(row[1])
        return result

    def _find_latest_for_facts(self, review_date: str, facts_digest: str) -> dict[str, Any] | None:
        with self._connect(write=False) as db:
            if db is None:
                return None
            row = db.execute(
                "SELECT payload_json,revision FROM account_review_reports "
                "WHERE account_id=? AND review_date=? "
                "AND (facts_digest=? OR (facts_digest IS NULL AND source_digest=?)) "
                "ORDER BY revision DESC LIMIT 1",
                (self.account_id, review_date, facts_digest, facts_digest),
            ).fetchone()
        if row is None:
            return None
        result = json.loads(row[0])
        result["revision"] = int(row[1])
        return result

    def _append_report(self, report: dict[str, Any]) -> dict[str, Any]:
        try:
            with self._connect(write=True) as db:
                assert db is not None
                db.execute("BEGIN IMMEDIATE")
                existing = db.execute(
                    "SELECT payload_json,revision FROM account_review_reports "
                    "WHERE account_id=? AND review_date=? AND source_digest=?",
                    (self.account_id, report["date"], report["source_digest"]),
                ).fetchone()
                if existing is not None:
                    db.rollback()
                    result = json.loads(existing[0])
                    result["revision"] = int(existing[1])
                    return result
                revision = int(db.execute(
                    "SELECT COALESCE(MAX(revision),0)+1 FROM account_review_reports "
                    "WHERE account_id=? AND review_date=?",
                    (self.account_id, report["date"]),
                ).fetchone()[0])
                report = {**report, "revision": revision}
                db.execute(
                    "INSERT INTO account_review_reports "
                    "(review_id,account_id,review_date,generated_at,revision,source_digest,status,payload_json,facts_digest) "
                    "VALUES(?,?,?,?,?,?,?,?,?)",
                    (report["review_id"], self.account_id, report["date"], report["generated_at"],
                     revision, report["source_digest"], report["status"], _canonical(report),
                     report.get("facts_digest")),
                )
                db.commit()
                return report
        except sqlite3.IntegrityError as exc:
            raise AccountReviewError("REPORT_APPEND_CONFLICT") from exc

    def _decode_cursor(self, cursor: Any) -> tuple[str, str]:
        if type(cursor) is not str or not 1 <= len(cursor) <= 1000:
            raise AccountReviewError("CURSOR_INVALID")
        try:
            raw = base64.urlsafe_b64decode(cursor.encode("ascii") + b"=" * (-len(cursor) % 4))
            account_digest, generated_at, review_id = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise AccountReviewError("CURSOR_INVALID") from exc
        if account_digest != _digest(self.account_id) or not _aware_iso(generated_at) or type(review_id) is not str:
            raise AccountReviewError("CURSOR_INVALID")
        return generated_at, review_id

    def _encode_cursor(self, generated_at: str, review_id: str) -> str:
        raw = _canonical([_digest(self.account_id), generated_at, review_id]).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    def _collect(self, review_date: str, now: datetime) -> dict[str, Any]:
        missing: list[dict[str, Any]] = []
        sources: list[dict[str, Any]] = []
        ledger_snapshot = None
        try:
            ledger_snapshot = self.ledger.snapshot()
            if not isinstance(ledger_snapshot, Mapping) or ledger_snapshot.get("account_id") != self.account_id:
                raise AccountReviewError("LEDGER_ACCOUNT_MISMATCH")
            sources.append(_source_row(
                "PaperLedgerStore", "AVAILABLE", digest=_digest(_safe(ledger_snapshot)), scope="ACCOUNT"
            ))
        except Exception:
            ledger_snapshot = None
            missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_UNAVAILABLE_OR_ACCOUNT_MISMATCH"})
            sources.append(_source_row("PaperLedgerStore", "UNAVAILABLE", scope="ACCOUNT"))

        daily_scan_complete = ledger_snapshot is not None
        fees_scan_complete = ledger_snapshot is not None
        daily_unknown_reasons: list[str] = []
        if ledger_snapshot is None:
            daily_unknown_reasons.append("LEDGER_UNAVAILABLE_OR_ACCOUNT_MISMATCH")

        orders: list[dict[str, Any]] = []
        fills: list[dict[str, Any]] = []
        ledger_orders = ledger_snapshot.get("orders") if isinstance(ledger_snapshot, Mapping) else None
        fill_scanned = 0
        if isinstance(ledger_orders, Mapping):
            if len(ledger_orders) > self.max_records:
                daily_scan_complete = False
                fees_scan_complete = False
                daily_unknown_reasons.append("LEDGER_ORDER_SCAN_TRUNCATED")
            for order_id, raw in islice(ledger_orders.items(), self.max_records):
                if not isinstance(raw, Mapping):
                    daily_scan_complete = False
                    fees_scan_complete = False
                    daily_unknown_reasons.append("ORDER_ROW_INVALID")
                    missing.append({
                        "source": "PaperLedgerStore", "reason": "ORDER_ROW_INVALID",
                        "record_id": str(order_id)[:200],
                    })
                    continue
                terms = raw.get("terms") if isinstance(raw.get("terms"), Mapping) else {}
                if terms.get("target_date") == review_date:
                    orders.append({
                        "order_id": str(order_id)[:200],
                        "instrument_id": _safe(terms.get("instrument_id")),
                        "side": _safe(terms.get("side")),
                        "quantity": _safe(terms.get("quantity")),
                        "state": _safe(raw.get("state")),
                        "target_date": review_date,
                        "accepted_at": _aware_iso(raw.get("accepted_at")),
                        "time_basis": "ORDER_TARGET_DATE",
                    })
                    if not _aware_iso(raw.get("accepted_at")):
                        missing.append({
                            "source": "PaperLedgerStore", "reason": "ORDER_ACCEPTANCE_TIME_UNKNOWN",
                            "record_id": str(order_id)[:200],
                        })
                progress = raw.get("fill_progress")
                raw_fills = progress.get("fills") if isinstance(progress, Mapping) else None
                if raw_fills is None:
                    state = raw.get("state")
                    side = terms.get("side")
                    if state in {"FILLED", "PARTIALLY_FILLED", "CANCELLED"}:
                        reason = (
                            "LEGACY_FULL_SELL_SPLIT_UNAVAILABLE"
                            if state == "FILLED" and side == "SELL"
                            else "FILL_RECEIPTS_UNAVAILABLE"
                        )
                        missing.append({
                            "source": "PaperLedgerStore", "reason": reason,
                            "record_id": str(order_id)[:200],
                        })
                        fees_scan_complete = False
                        if side != "BUY":
                            daily_scan_complete = False
                            daily_unknown_reasons.append(reason)
                elif not isinstance(raw_fills, list):
                    missing.append({
                        "source": "PaperLedgerStore", "reason": "FILL_PROJECTION_INVALID",
                        "record_id": str(order_id)[:200],
                    })
                    fees_scan_complete = False
                    if terms.get("side") != "BUY":
                        daily_scan_complete = False
                        daily_unknown_reasons.append("FILL_PROJECTION_INVALID")
                else:
                    if not raw_fills and raw.get("state") in {"FILLED", "PARTIALLY_FILLED"}:
                        reason = "FILL_RECEIPTS_UNAVAILABLE"
                        missing.append({
                            "source": "PaperLedgerStore", "reason": reason,
                            "record_id": str(order_id)[:200],
                        })
                        fees_scan_complete = False
                        if terms.get("side") != "BUY":
                            daily_scan_complete = False
                            daily_unknown_reasons.append(reason)
                    remaining = max(0, self.max_records - fill_scanned)
                    selected_fills = list(islice(raw_fills, remaining))
                    fill_scanned += len(selected_fills)
                    if len(raw_fills) > len(selected_fills):
                        missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_FILL_SCAN_TRUNCATED"})
                        daily_scan_complete = False
                        fees_scan_complete = False
                        daily_unknown_reasons.append("LEDGER_FILL_SCAN_TRUNCATED")
                    for fill in selected_fills:
                        if not isinstance(fill, Mapping):
                            daily_scan_complete = False
                            fees_scan_complete = False
                            daily_unknown_reasons.append("FILL_ROW_INVALID")
                            missing.append({
                                "source": "PaperLedgerStore", "reason": "FILL_ROW_INVALID",
                                "record_id": str(order_id)[:200],
                            })
                            continue
                        occurred_day = _local_day(fill.get("occurred_at"))
                        if occurred_day is None:
                            daily_scan_complete = False
                            fees_scan_complete = False
                            daily_unknown_reasons.append("FILL_TIME_UNKNOWN")
                            missing.append({
                                "source": "PaperLedgerStore", "reason": "FILL_TIME_UNKNOWN",
                                "record_id": str(order_id)[:200],
                            })
                            continue
                        if occurred_day == review_date:
                            side = terms.get("side")
                            if side not in {"BUY", "SELL"}:
                                daily_scan_complete = False
                                daily_unknown_reasons.append("FILL_SIDE_UNKNOWN")
                            elif side == "SELL":
                                _, pnl_reason = sell_realized_pnl(fill)
                                if pnl_reason is not None:
                                    daily_scan_complete = False
                                    daily_unknown_reasons.append(pnl_reason)
                            fills.append({
                                "order_id": str(order_id)[:200],
                                "instrument_id": _safe(terms.get("instrument_id")),
                                "side": _safe(terms.get("side")),
                                "quantity": _safe(fill.get("quantity")),
                                "price": _safe(fill.get("price")),
                                "gross": _safe(fill.get("gross")),
                                "fees": _safe(fill.get("fees")),
                                "cost_basis": _safe(fill.get("cost_basis")),
                                "occurred_at": _aware_iso(fill.get("occurred_at")),
                                "time_basis": "FILL_OCCURRENCE_TIME",
                                "evidence_sha256": fill.get("raw_facts_digest")
                                if isinstance(fill.get("raw_facts_digest"), str) else None,
                            })
        elif ledger_snapshot is not None:
            daily_scan_complete = False
            fees_scan_complete = False
            daily_unknown_reasons.append("LEDGER_ORDER_PROJECTION_INVALID")
            missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_ORDER_PROJECTION_INVALID"})

        fee_total = Decimal("0")
        fees_complete = fees_scan_complete
        for fill in fills:
            try:
                amount = Decimal(fill["fees"])
                if not amount.is_finite():
                    raise InvalidOperation
                fee_total += amount
            except (InvalidOperation, TypeError, KeyError):
                fees_complete = False
        if ledger_snapshot is not None and not fees_complete:
            missing.append({"source": "PaperLedgerStore", "reason": "FILL_FEE_FACT_UNKNOWN"})

        daily_contributions: list[dict[str, Any]] = []
        daily_value: Decimal | None = None
        if ledger_snapshot is not None:
            for fill in fills:
                if fill.get("side") != "SELL":
                    continue
                amount, pnl_reason = sell_realized_pnl(fill, evidence_key="evidence_sha256")
                if pnl_reason is not None:
                    daily_unknown_reasons.append(pnl_reason)
                    continue
                assert amount is not None
                contribution = {
                    "order_id": fill.get("order_id"),
                    "instrument_id": fill.get("instrument_id"),
                    "quantity": fill.get("quantity"),
                    "occurred_at": fill.get("occurred_at"),
                    "gross": fill.get("gross"),
                    "fees": fill.get("fees"),
                    "cost_basis": fill.get("cost_basis"),
                    "realized_pnl": format(amount.quantize(Decimal("0.01")), "f"),
                    "evidence_sha256": fill.get("evidence_sha256"),
                }
                daily_contributions.append(contribution)
                daily_value = (daily_value or Decimal("0")) + amount

        unique_daily_reasons = sorted(set(daily_unknown_reasons))
        if ledger_snapshot is None:
            daily_status = "UNAVAILABLE"
            daily_reason: str | None = "LEDGER_UNAVAILABLE_OR_ACCOUNT_MISMATCH"
        elif unique_daily_reasons or not daily_scan_complete:
            daily_status = "PARTIAL" if daily_contributions else "UNAVAILABLE"
            daily_value = None
            daily_reason = "DATE_SCOPED_SELL_PNL_INCOMPLETE"
        else:
            daily_status = "KNOWN"
            daily_reason = None
            if daily_value is None:
                daily_value = Decimal("0")

        sections: dict[str, Any] = {
            "orders_and_fills": {
                "orders": orders,
                "fills": fills,
                "order_count": len(orders) if ledger_snapshot is not None else None,
                "fill_count": len(fills) if ledger_snapshot is not None else None,
                "fees": {
                    "value": format(fee_total, "f") if fees_complete else None,
                    "status": "KNOWN" if fees_complete else "UNAVAILABLE",
                    "currency": "CNY",
                },
                "daily_realized_pnl": {
                    "value": (
                        format(daily_value.quantize(Decimal("0.01")), "f")
                        if daily_status == "KNOWN" else None
                    ),
                    "status": daily_status,
                    "reason": daily_reason,
                    "unknown_reasons": unique_daily_reasons if daily_status != "KNOWN" else [],
                    "currency": "CNY",
                    "time_basis": "LEDGER_FILL_OCCURRED_AT_ASIA_SHANGHAI",
                    "basis": LEDGER_REALIZED_PNL_FORMULA,
                    "source_fields": [
                        "Ledger.fill_progress.fills[].gross",
                        "Ledger.fill_progress.fills[].fees",
                        "Ledger.fill_progress.fills[].cost_basis",
                        "Ledger.fill_progress.fills[].occurred_at",
                        "Ledger.fill_progress.fills[].raw_facts_digest",
                    ],
                    "contributions": daily_contributions,
                },
            },
            "positions": {
                "as_of": now.astimezone(_SHANGHAI).isoformat(),
                "time_basis": "GENERATION_TIME_SNAPSHOT",
                "current": None,
                "historical_end_of_day": {
                    "status": "UNAVAILABLE",
                    "reason": "NO_HISTORICAL_POSITION_SNAPSHOT_OWNER",
                },
            },
            "strategy_and_research": {
                "strategy": None,
                "strategy_time_basis": "CURRENT_PROFILE_SNAPSHOT",
                "runs": [],
                "roles": [],
                "research_scope": "PROFILE_BOUND_RECORDS",
                "account_attribution": "NOT_ENCODED_IN_TEAM_RUN_RECORD",
            },
            "risk_and_control": {"events": [], "locks": [], "policy": None, "control_profile": None},
        }
        current_day = now.astimezone(_SHANGHAI).date().isoformat()
        if ledger_snapshot is not None and review_date == current_day:
            sections["positions"]["current"] = _safe(ledger_snapshot.get("lots", []))
            lots = ledger_snapshot.get("lots")
            if isinstance(lots, list) and len(lots) > 200:
                missing.append({"source": "PaperLedgerStore", "reason": "CURRENT_POSITION_PROJECTION_TRUNCATED"})
        historical, historical_source, historical_missing = self._read_historical_positions(review_date)
        sections["positions"]["historical_end_of_day"] = historical
        sources.append(historical_source)
        if historical_missing is not None:
            missing.append(historical_missing)
        self._read_research(review_date, sections, sources, missing)
        self._read_risk(review_date, sections, sources, missing)
        self._read_control(sections, sources, missing)
        sections["orders_and_fills"]["activity"] = (
            "UNKNOWN_SOURCE_UNAVAILABLE" if ledger_snapshot is None else
            "ACTIVITY_RECORDED" if orders or fills else "NO_LEDGER_ACTIVITY_OBSERVED"
        )
        if isinstance(ledger_orders, Mapping) and len(ledger_orders) > self.max_records:
            missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_ORDER_SCAN_TRUNCATED"})
        return {"sections": sections, "sources": sources, "missing": missing}

    def _read_historical_positions(self, review_date: str) -> tuple[
        dict[str, Any], dict[str, Any], dict[str, Any] | None
    ]:
        """Consume one stored closing observation through its original owner."""

        def projected(
            status: str, reason: str | None, *, source_status: str = "UNAVAILABLE",
            digest: str | None = None, row: Any = None,
        ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None]:
            observed = row if isinstance(row, Mapping) else {}
            observation = observed.get("observation")
            row_digest = (
                observation.get("digest")
                if isinstance(observation, Mapping) and isinstance(observation.get("digest"), str)
                else None
            )
            section = {
                "status": status,
                "reason": reason,
                "trading_day": _safe(observed.get("trading_day", review_date)),
                "as_of": _safe(observed.get("created_at")),
                "source": _safe(observed.get("source")),
                "ledger_version": None,
                "observation_digest": row_digest,
                "daily_close": None,
                "lots": None,
                "lot_count": None,
                "returned_lot_count": None,
                "truncated": False,
                "time_basis": "QUALIFIED_STORED_END_OF_DAY_OBSERVATION",
            }
            source = _source_row(
                "DailyNavSnapshotStore", source_status,
                digest=digest if digest is not None else row_digest,
                scope="ACCOUNT_END_OF_DAY",
            )
            missing = (
                None if status in {"KNOWN", "PARTIAL"} and reason in {None, "HISTORICAL_POSITION_PROJECTION_TRUNCATED"}
                else {"source": "DailyNavSnapshotStore", "reason": reason}
            )
            return section, source, missing

        owner = self.daily_nav_store
        if owner is None:
            return projected("UNKNOWN", "DAILY_NAV_OWNER_NOT_BOUND")
        path = _path_of(owner)
        if path is not None:
            try:
                if not path.is_file():
                    return projected("UNAVAILABLE", "DAILY_NAV_STORE_FILE_MISSING")
                if not self._tables_exist(owner, {"daily_nav_snapshot"}):
                    return projected("UNAVAILABLE", "DAILY_NAV_TABLE_MISSING")
            except Exception:
                return projected("UNAVAILABLE", "HISTORICAL_SNAPSHOT_READ_FAILED")
        try:
            row = owner.read(review_date)
        except Exception:
            return projected("UNAVAILABLE", "HISTORICAL_SNAPSHOT_READ_FAILED")
        if row is None:
            return projected("UNKNOWN", "HISTORICAL_SNAPSHOT_ROW_MISSING")
        if not isinstance(row, Mapping):
            return projected("UNKNOWN", "HISTORICAL_OBSERVATION_NOT_VERIFIED", row=row)

        try:
            facts = owner.qualified_facts(row, self.account_id)
        except Exception:
            facts = None
        if not isinstance(facts, Mapping):
            if row.get("source") != "QUALIFIED_LEDGER_VALUATION" or row.get("status") != "INDICATIVE":
                reason = "HISTORICAL_SNAPSHOT_DISPLAY_ONLY_OR_UNQUALIFIED"
            else:
                reason = "HISTORICAL_OBSERVATION_NOT_VERIFIED"
                try:
                    if isinstance(owner.qualified_facts(row), Mapping):
                        reason = "HISTORICAL_SNAPSHOT_ACCOUNT_MISMATCH"
                except Exception:
                    reason = "HISTORICAL_OBSERVATION_NOT_VERIFIED"
            return projected("UNKNOWN", reason, row=row)

        snapshot = facts.get("snapshot")
        lots = snapshot.get("lots") if isinstance(snapshot, Mapping) else None
        if not isinstance(lots, list):
            return projected("UNKNOWN", "HISTORICAL_OBSERVATION_NOT_VERIFIED", row=row)
        observation = row.get("observation")
        observation_digest = (
            observation.get("digest")
            if isinstance(observation, Mapping) and isinstance(observation.get("digest"), str)
            else None
        )
        limit = min(self.max_records, 200)
        truncated = len(lots) > limit
        selected = _safe(lots[:limit])
        status = "PARTIAL" if truncated else "KNOWN"
        reason = "HISTORICAL_POSITION_PROJECTION_TRUNCATED" if truncated else None
        section = {
            "status": status,
            "reason": reason,
            "trading_day": _safe(row.get("trading_day")),
            "as_of": _safe(facts.get("clock_upper")),
            "source": _safe(row.get("source")),
            "ledger_version": _safe(facts.get("ledger_version")),
            "observation_digest": observation_digest,
            "daily_close": _safe(facts.get("daily_close")) if isinstance(facts.get("daily_close"), Mapping) else None,
            "lots": selected,
            "lot_count": len(lots),
            "returned_lot_count": len(selected),
            "truncated": truncated,
            "time_basis": "QUALIFIED_STORED_END_OF_DAY_OBSERVATION",
        }
        source = _source_row(
            "DailyNavSnapshotStore", "AVAILABLE", count=len(lots),
            digest=observation_digest, scope="ACCOUNT_END_OF_DAY",
        )
        missing = (
            {"source": "DailyNavSnapshotStore", "reason": reason}
            if truncated else None
        )
        return section, source, missing

    def _read_research(self, review_date: str, sections: dict[str, Any],
                       sources: list[dict[str, Any]], missing: list[dict[str, Any]]) -> None:
        owner = self.team_record_store
        if owner is None:
            sources.append(_source_row("TeamRecordStore", "UNAVAILABLE", scope="PROFILE"))
            missing.append({"source": "TeamRecordStore", "reason": "OWNER_NOT_BOUND"})
        else:
            try:
                runs, runs_truncated, runs_unknown_time = self._team_rows(
                    owner, "team_run_records", "run_id", review_date
                )
                roles, roles_truncated, roles_unknown_time = self._team_rows(
                    owner, "team_role_records", "record_id", review_date
                )
                sections["strategy_and_research"]["runs"] = [
                    _pick(row, (
                        "run_id", "task_id", "snapshot_ref", "snapshot_hash", "strategy_version",
                        "data_origin", "mode", "status", "result_id", "limitations", "created_at",
                        "completed_at", "error",
                    )) for row in runs
                ]
                sections["strategy_and_research"]["roles"] = [
                    _pick(row, (
                        "record_id", "run_id", "task_id", "role_id", "role_kind", "status",
                        "conclusion", "evidence_refs", "counter_evidence", "limitations", "created_at",
                        "completed_at", "persisted_at", "error",
                    )) for row in roles
                ]
                sources.append(_source_row(
                    "TeamRecordStore", "AVAILABLE", count=len(runs) + len(roles),
                    digest=_digest({"runs": runs, "roles": roles}), scope="PROFILE",
                ))
                if runs_truncated or roles_truncated:
                    missing.append({"source": "TeamRecordStore", "reason": "RESEARCH_RECORDS_TRUNCATED"})
                if runs_unknown_time or roles_unknown_time:
                    missing.append({
                        "source": "TeamRecordStore", "reason": "RESEARCH_RECORD_TIME_UNKNOWN",
                        "record_count": runs_unknown_time + roles_unknown_time,
                    })
            except Exception:
                sources.append(_source_row("TeamRecordStore", "UNAVAILABLE", scope="PROFILE"))
                missing.append({"source": "TeamRecordStore", "reason": "OWNER_UNAVAILABLE_OR_INVALID"})

        owner = self.strategy_store
        if owner is None:
            sources.append(_source_row("StrategyWorkspaceStore", "UNAVAILABLE", scope="PROFILE"))
            missing.append({"source": "StrategyWorkspaceStore", "reason": "OWNER_NOT_BOUND"})
        else:
            try:
                path = _path_of(owner)
                if path is not None and not path.is_file():
                    raise FileNotFoundError
                snapshot = owner.snapshot(model_ready=False)
                strategy = snapshot.get("strategy") if isinstance(snapshot, Mapping) else None
                current = strategy.get("current") if isinstance(strategy, Mapping) else None
                versions = strategy.get("versions") if isinstance(strategy, Mapping) else None
                section = {
                    "current": _pick(current, (
                        "version_id", "strategy_id", "version", "title", "content_hash",
                        "parent_version", "author", "state", "created_at",
                    )) if isinstance(current, Mapping) else None,
                    "saved_versions": [
                        _pick(row, ("version_id", "version", "title", "content_hash", "state", "created_at"))
                        for row in versions[:20] if isinstance(row, Mapping)
                    ] if isinstance(versions, list) else [],
                    "is_saved": bool(isinstance(current, Mapping) and current.get("version", 0) > 0),
                }
                sections["strategy_and_research"]["strategy"] = section
                sources.append(_source_row(
                    "StrategyWorkspaceStore", "AVAILABLE", digest=_digest(section), scope="CURRENT_PROFILE"
                ))
            except Exception:
                sources.append(_source_row("StrategyWorkspaceStore", "UNAVAILABLE", scope="PROFILE"))
                missing.append({"source": "StrategyWorkspaceStore", "reason": "OWNER_UNAVAILABLE_OR_INVALID"})

    def _team_rows(
        self, owner: Any, table: str, identity_column: str, review_date: str
    ) -> tuple[list[Mapping[str, Any]], bool, int]:
        """Read only a bounded date window and verify each immutable payload."""
        if (table, identity_column) not in {
            ("team_run_records", "run_id"), ("team_role_records", "record_id")
        }:
            raise AccountReviewError("TEAM_QUERY_NOT_ALLOWED")
        path = _path_of(owner)
        if path is None:
            # Small injected host/test adapters may expose already-filterable records.
            method = owner.list_runs if table == "team_run_records" else owner.list_roles
            raw = method()
            if not isinstance(raw, (tuple, list)):
                raise ValueError("TEAM_RECORD_PROJECTION_INVALID")
            truncated = len(raw) > self.max_records
            rows = [row for row in raw[:self.max_records] if isinstance(row, Mapping)]
        else:
            if not path.is_file():
                raise FileNotFoundError
            target = date.fromisoformat(review_date)
            date_prefixes = tuple(
                (target + timedelta(days=offset)).isoformat() for offset in (-1, 0, 1)
            )
            self.profile_lease.assert_store_path(path)
            with self.profile_lease.operation():
                with self.profile_lease.store_path_scope(path):
                    with self.profile_lease.sqlite_connection_scope(path):
                        assert_sqlite_owned_paths(path, allow_missing=False)
                        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
                        try:
                            db.execute("PRAGMA query_only=ON")
                            rows_raw = db.execute(
                                f"SELECT payload,payload_hash FROM {table} "
                                "WHERE substr(created_at,1,10) IN (?,?,?) "
                                f"ORDER BY created_at,{identity_column} LIMIT ?",
                                (*date_prefixes, self.max_records + 1),
                            ).fetchall()
                        finally:
                            db.close()
            truncated = len(rows_raw) > self.max_records
            rows = [
                verified_payload(row[0], row[1], error="TEAM_RECORD_IMMUTABILITY_VIOLATION")
                for row in rows_raw[:self.max_records]
            ]
        selected: list[Mapping[str, Any]] = []
        unknown_time = 0
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            day = _local_day(row.get("created_at"))
            if day is None:
                unknown_time += 1
            elif day == review_date:
                selected.append(row)
        return selected, truncated, unknown_time

    def _read_risk(self, review_date: str, sections: dict[str, Any],
                   sources: list[dict[str, Any]], missing: list[dict[str, Any]]) -> None:
        owner = self.risk_event_stream
        if owner is None:
            sources.append(_source_row("RiskEventStream", "UNAVAILABLE", scope="ACCOUNT_FILTERED"))
            missing.append({"source": "RiskEventStream", "reason": "OWNER_NOT_BOUND"})
        else:
            try:
                path = _path_of(owner)
                if path is not None and (
                    not path.is_file() or not self._tables_exist(owner, {"risk_events"})
                ):
                    raise FileNotFoundError
                events: list[Mapping[str, Any]] = []
                since, generation, through = 0, None, None
                has_more = False
                for _ in range(max(1, (self.max_records + 199) // 200)):
                    page = owner.query(
                        since_event_id=since,
                        filters={"from_day": review_date, "to_day": review_date},
                        limit=min(200, self.max_records), through_event_id=through, generation=generation,
                    )
                    if not isinstance(page, Mapping) or not isinstance(page.get("events"), list):
                        raise ValueError
                    generation = page.get("generation", generation)
                    through = page.get("through_event_id", through)
                    events.extend(row for row in page["events"] if isinstance(row, Mapping))
                    has_more = bool(page.get("has_more"))
                    if not has_more:
                        break
                    next_since = page.get("next_since")
                    if type(next_since) is not int or next_since <= since:
                        raise ValueError
                    since = next_since
                selected = []
                for event in events[:self.max_records]:
                    refs = event.get("references") if isinstance(event.get("references"), Mapping) else {}
                    if event.get("account_id") != self.account_id and refs.get("account_id") != self.account_id:
                        continue
                    selected.append(_pick(event, (
                        "event_id", "type", "ts", "trading_day", "severity", "symbol",
                        "payload", "references", "time_basis", "digest",
                    )))
                sections["risk_and_control"]["events"] = selected
                sources.append(_source_row(
                    "RiskEventStream", "AVAILABLE", count=len(selected),
                    digest=_digest(selected), scope="ACCOUNT_FILTERED",
                ))
                if has_more:
                    missing.append({"source": "RiskEventStream", "reason": "RISK_EVENT_PAGE_LIMIT_REACHED"})
            except Exception:
                sources.append(_source_row("RiskEventStream", "UNAVAILABLE", scope="ACCOUNT_FILTERED"))
                missing.append({"source": "RiskEventStream", "reason": "OWNER_UNAVAILABLE_OR_INVALID"})
        self._read_risk_locks(sections, sources, missing)
        self._read_risk_policy(sections, sources, missing)

    def _read_risk_locks(self, sections: dict[str, Any],
                         sources: list[dict[str, Any]], missing: list[dict[str, Any]]) -> None:
        owner = self.risk_lock_store
        if owner is None:
            sources.append(_source_row("RiskLockStore", "UNAVAILABLE", scope="ACCOUNT_FILTERED"))
            missing.append({"source": "RiskLockStore", "reason": "OWNER_NOT_BOUND"})
            return
        try:
            path = _path_of(owner)
            if path is not None and (
                not path.is_file() or not self._tables_exist(owner, {"risk_lock"})
            ):
                raise FileNotFoundError
            raw = owner.history(limit=self.max_records + 1)
            rows = [row for row in raw[:self.max_records]
                    if isinstance(row, Mapping) and row.get("account_id") == self.account_id]
            selected = [_pick(row, (
                "lock_id", "rule", "mode", "metric_value", "threshold", "snapshot_ref",
                "risk_policy_version", "trading_day", "triggered_at", "recovery", "status", "released_at",
            )) for row in rows]
            sections["risk_and_control"]["locks"] = selected
            sources.append(_source_row(
                "RiskLockStore", "AVAILABLE", count=len(selected), digest=_digest(selected),
                scope="ACCOUNT_FILTERED",
            ))
            if len(raw) > self.max_records:
                missing.append({"source": "RiskLockStore", "reason": "RISK_LOCK_HISTORY_TRUNCATED"})
        except Exception:
            sources.append(_source_row("RiskLockStore", "UNAVAILABLE", scope="ACCOUNT_FILTERED"))
            missing.append({"source": "RiskLockStore", "reason": "OWNER_UNAVAILABLE_OR_INVALID"})

    def _read_risk_policy(self, sections: dict[str, Any],
                          sources: list[dict[str, Any]], missing: list[dict[str, Any]]) -> None:
        owner = self.risk_policy_store
        if owner is None:
            sources.append(_source_row("RiskPolicyStore", "UNAVAILABLE", scope="ACCOUNT"))
            missing.append({"source": "RiskPolicyStore", "reason": "OWNER_NOT_BOUND"})
            return
        try:
            if not self._tables_exist(owner, {"risk_policy_store", "risk_policy_audit"}):
                raise FileNotFoundError
            result = owner.read(self.account_id)
            if not isinstance(result, Mapping):
                raise ValueError
            policy = _safe({
                "risk_policy_version": result.get("risk_policy_version"), "policy": result.get("policy")
            })
            sections["risk_and_control"]["policy"] = policy
            sources.append(_source_row("RiskPolicyStore", "AVAILABLE", digest=_digest(policy), scope="ACCOUNT"))
        except Exception:
            sources.append(_source_row("RiskPolicyStore", "UNAVAILABLE", scope="ACCOUNT"))
            missing.append({"source": "RiskPolicyStore", "reason": "OWNER_UNAVAILABLE_OR_UNINITIALIZED"})

    def _read_control(self, sections: dict[str, Any],
                      sources: list[dict[str, Any]], missing: list[dict[str, Any]]) -> None:
        if self.control_profile_reader is None:
            sources.append(_source_row("AccountControlProfile", "UNAVAILABLE", scope="ACCOUNT"))
            missing.append({"source": "AccountControlProfile", "reason": "READER_NOT_BOUND"})
            return
        try:
            value = self.control_profile_reader(self.account_id)
            if not isinstance(value, Mapping) or value.get("account_id") not in (None, self.account_id):
                raise ValueError
            allowed = {
                key: value.get(key)
                for key in ("record_id", "version", "configuration_digest", "updated_at", "profile")
                if key in value
            }
            safe = _safe(allowed)
            sections["risk_and_control"]["control_profile"] = safe
            sources.append(_source_row(
                "AccountControlProfile", "AVAILABLE", digest=_digest(safe), scope="ACCOUNT_READ_ONLY"
            ))
        except Exception:
            sources.append(_source_row("AccountControlProfile", "UNAVAILABLE", scope="ACCOUNT"))
            missing.append({"source": "AccountControlProfile", "reason": "READER_UNAVAILABLE_OR_INVALID"})

    def _tables_exist(self, owner: Any, required: set[str]) -> bool:
        path = _path_of(owner)
        if path is None:
            # Injected test/host adapters without a SQLite path own their own
            # read-only contract; concrete stores are inspected below.
            return True
        if not path.is_file():
            return False
        allowed = {
            "risk_policy_store", "risk_policy_audit", "risk_lock", "risk_events",
            "daily_nav_snapshot",
        }
        if not required.issubset(allowed):
            raise AccountReviewError("TABLE_PROBE_NOT_ALLOWED")
        self.profile_lease.assert_store_path(path)
        with self.profile_lease.operation():
            with self.profile_lease.store_path_scope(path):
                with self.profile_lease.sqlite_connection_scope(path):
                    assert_sqlite_owned_paths(path, allow_missing=False)
                    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
                    try:
                        placeholders = ",".join("?" for _ in required)
                        rows = db.execute(
                            f"SELECT name FROM sqlite_master WHERE type='table' AND name IN ({placeholders})",
                            tuple(required),
                        ).fetchall()
                        return required.issubset({row[0] for row in rows})
                    finally:
                        db.close()

    @staticmethod
    def _status(collected: Mapping[str, Any]) -> str:
        sources, missing = collected["sources"], collected["missing"]
        available = {row["owner"] for row in sources if row["status"] == "AVAILABLE"}
        if "PaperLedgerStore" not in available:
            return "SOURCE_UNAVAILABLE"
        if missing or not {"PaperLedgerStore", "TeamRecordStore", "RiskEventStream"}.issubset(available):
            return "PARTIAL"
        sections = collected["sections"]
        activity = (
            sections["orders_and_fills"]["order_count"]
            or sections["orders_and_fills"]["fill_count"]
            or sections["strategy_and_research"]["runs"]
            or sections["strategy_and_research"]["roles"]
            or sections["risk_and_control"]["events"]
            or sections["risk_and_control"]["locks"]
            or sections.get("close_research", {}).get("symbols")
        )
        return "COMPLETE" if activity else "NO_ACTIVITY"


def service_for_bound_host(
    profile_root: str | Path,
    profile_lease: ProfileLease,
    account_id: str,
    *,
    paper_application: Any | None = None,
    control_profile_reader: Callable[[str], Mapping[str, Any]] | None = None,
    for_generation: bool = True,
    retained_only: bool = False,
) -> AccountReviewService:
    """Bind the review to existing profile owners without opening Paper or DDL.

    A live PaperApplication contributes its exact existing Ledger and already
    assembled risk owners, including its issued DailyNavSnapshotStore when
    present. The historical NAV reader otherwise binds the same profile's
    existing ``paper-risk.sqlite3`` path without opening it during assembly.
    A cold host gets a path-bound Ledger reader only when ``paper.sqlite3``
    already exists. All other concrete owners below have path-only
    constructors; their reads in ``AccountReviewService`` are guarded by
    table probes and read-only SQLite connections.
    """
    if type(profile_lease) is not ProfileLease:
        raise AccountReviewError("PROFILE_LEASE_REQUIRED")
    root = Path(profile_root).expanduser().absolute()
    try:
        profile_lease.assert_owner()
        if profile_lease.profile_root.resolve() != root.resolve():
            raise AccountReviewError("PROFILE_BINDING_INVALID")
    except ProfileLeaseError as exc:
        raise AccountReviewError("PROFILE_BINDING_INVALID") from exc

    from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
    from aq_next.execution.risk_event_stream import RiskEventStream
    from aq_next.execution.risk_lock_store import RiskLockStore
    from aq_next.execution.risk_policy_store import RiskPolicyStore
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.research.team_records import TeamRecordStore
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    ledger = None
    risk_components = None
    daily_nav_store = None
    model_explainer = None
    model_blocker = None
    close_research_reader = None
    if paper_application is not None:
        try:
            from aq_next.paper_application import require_issued_paper_application

            issued = require_issued_paper_application(paper_application)
        except Exception as exc:
            raise AccountReviewError("PAPER_APPLICATION_OWNER_INVALID") from exc
        if (
            getattr(issued, "_profile_lease", None) is not profile_lease
            or Path(getattr(issued, "_profile_dir", root)).resolve() != root.resolve()
            or getattr(getattr(issued, "spec", None), "account_id", None) != account_id
        ):
            raise AccountReviewError("PAPER_APPLICATION_OWNER_MISMATCH")
        runtime = getattr(issued, "_runtime", None)
        ledger = getattr(runtime, "_ledger", None)
        if not callable(getattr(ledger, "snapshot", None)):
            ledger = None
        components = getattr(issued, "_risk_components", None)
        if type(components) is dict:
            if components.get("account_id") != account_id:
                raise AccountReviewError("RISK_OWNER_ACCOUNT_MISMATCH")
            risk_components = components

        spec = getattr(issued, "spec", None)
        is_daily = spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
        if retained_only and not is_daily:
            raise AccountReviewError("ACCOUNT_RESEARCH_CONFIGURATION_REQUIRED")
        advisory_client = (
            issued._config7_advisory_model_client(allow_qualified=True) if is_daily and for_generation else None
        )
        if is_daily and for_generation:
            from aq_next.data.public_stock_news import observe_profile_stock_news
            from aq_next.research.after_close_research import (
                collect_after_close_research, read_retained_close_research,
            )

            def read_observed_news(payload: Mapping[str, Any]):
                return observe_profile_stock_news(
                    payload, profile_root=root, profile_lease=profile_lease,
                    close_admission=issued._close_admission,
                )

            def close_research_reader(day: str, *, observation_at=None):
                if retained_only:
                    return read_retained_close_research(
                        issued, day, model_client=advisory_client, observation_at=observation_at,
                    )
                return collect_after_close_research(
                    issued, day, model_client=advisory_client, news_reader=read_observed_news,
                    observation_at=observation_at,
                )

        if for_generation and (advisory_client is not None or (not is_daily and spec.model_ready)):
            if bool(getattr(issued, "_closed", False)) or bool(getattr(issued, "_closing", False)):
                model_blocker = "MODEL_RUNTIME_CLOSED"
            elif not callable(getattr(issued, "explain_account_review", None)):
                model_blocker = "MODEL_ADVISORY_OWNER_UNAVAILABLE"
            else:
                def explain_review_facts(model_input: Mapping[str, Any], *, source_guard=None) -> Mapping[str, Any]:
                    if not isinstance(model_input, Mapping):
                        raise AccountReviewError("MODEL_EXPLANATION_UNAVAILABLE")
                    request_id = model_input.get("_account_review_request_id")
                    facts = {key: value for key, value in model_input.items()
                             if key != "_account_review_request_id"}
                    return issued.explain_account_review(
                        request_id=request_id, facts=facts,
                        **({"source_guard": source_guard, "expected_client": advisory_client}
                           if source_guard is not None else {}),
                    )

                model_explainer = explain_review_facts
        elif is_daily:
            model_blocker = "MODEL_CAPABILITY_NOT_READY"
    else:
        model_blocker = "MODEL_RUNTIME_NOT_OPEN"
        ledger_path = root / "paper.sqlite3"
        if ledger_path.is_file():
            ledger = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=profile_lease,
            )

    risk_path = root / "paper-risk.sqlite3"
    if risk_components is not None:
        policy_store = risk_components.get("policy_store")
        lock_store = risk_components.get("lock_store")
        event_stream = risk_components.get("event_stream", risk_components.get("events"))
        component_snapshots = risk_components.get("snapshots")
        if (
            type(component_snapshots) is DailyNavSnapshotStore
            and Path(getattr(component_snapshots, "path", "")).resolve() == risk_path.resolve()
            and getattr(component_snapshots, "_profile_lease", None) is profile_lease
        ):
            daily_nav_store = component_snapshots
    if daily_nav_store is None:
        daily_nav_store = DailyNavSnapshotStore(risk_path, profile_lease=profile_lease)
    if risk_components is None:
        if risk_path.is_file():
            policy_store = RiskPolicyStore(risk_path, profile_lease=profile_lease)
            lock_store = RiskLockStore(risk_path, profile_lease=profile_lease)
            event_stream = RiskEventStream(risk_path, profile_lease=profile_lease)
        else:
            policy_store = lock_store = event_stream = None

    try:
        return AccountReviewService(
            root, profile_lease,
            account_id=account_id,
            ledger=ledger,
            team_record_store=TeamRecordStore(root, profile_lease=profile_lease),
            strategy_store=StrategyWorkspaceStore(root, profile_lease=profile_lease),
            risk_event_stream=event_stream,
            risk_policy_store=policy_store,
            risk_lock_store=lock_store,
            daily_nav_store=daily_nav_store,
            control_profile_reader=control_profile_reader,
            model_explainer=model_explainer,
            model_explainer_unavailable_reason=model_blocker,
            close_research_reader=close_research_reader,
        )
    except AccountReviewError:
        raise
    except Exception as exc:
        raise AccountReviewError("OWNER_BINDING_INVALID") from exc


def read_saved_research_default(settings_store, *, client=None):
    """Project the same protected default connection first-model setup saves."""
    from aq_next.providers.configured_model import ConfiguredModelError, configured_provider_id, validate_user_endpoint
    from aq_next.providers.secret_store import SecretStorageError

    unknown = {"service_id": None, "model": None, "location": "UNCONFIGURED"}
    try:
        config, credential = settings_store.connection_settings()
    except (ProfileLeaseError, SecretStorageError, OSError, ValueError):
        return unknown, "ACCOUNT_RESEARCH_MODEL_SETTINGS_UNAVAILABLE"
    if not config.enabled or not config.quick_model or not configured_provider_id(config.provider_type, config.protocol):
        return unknown, "ACCOUNT_RESEARCH_MODEL_NOT_CONFIGURED"
    try:
        validate_user_endpoint(config)
    except ConfiguredModelError:
        return unknown, "ACCOUNT_RESEARCH_MODEL_CONNECTION_INVALID"
    if config.deployment == "USER_CONFIGURED_REMOTE" and not credential:
        return unknown, "ACCOUNT_RESEARCH_MODEL_CREDENTIAL_REQUIRED"
    model = (client.model_id if client is not None and client.model_id in {config.quick_model, config.deep_model}
             else config.quick_model)
    return {"service_id": "default", "model": model,
            "location": "LOCAL" if config.deployment == "USER_CONFIGURED_LOCAL" else "REMOTE"}, None


def observe_bound_research_status(account_id, configuration, application, payload, *, settings_store):
    """Inspect saved model identity and retained evidence without probing a service."""
    if set(payload) - {"date"}:
        raise AccountReviewError("REQUEST_FIELDS_INVALID")
    selected = payload.get("date")
    if "date" in payload:
        if type(selected) is not str or not _DATE_RE.fullmatch(selected):
            raise AccountReviewError("REVIEW_DATE_INVALID")
        try:
            date.fromisoformat(selected)
        except ValueError as exc:
            raise AccountReviewError("REVIEW_DATE_INVALID") from exc
    configured = isinstance(configuration, Mapping) and configuration.get("schema") == "AQN-PAPER-ACCOUNT-CONFIG/7"
    client = application._config7_advisory_model_client(allow_qualified=True) if configured and application else None
    default, configuration_blocker = read_saved_research_default(settings_store, client=client)
    status = {
        "schema": "AQN-ACCOUNT-RESEARCH-STATUS/1",
        "account_id": account_id, "date": selected, "default_model": default,
        "can_start": False, "reason_code": configuration_blocker or "ACCOUNT_RESEARCH_DATA_OWNER_REQUIRED",
        "clock_degraded": False, "clock_basis": "UNKNOWN", "clock_trust": "UNKNOWN",
        "market_input_day": None, "daily_finality": "UNVERIFIED", "point_in_time_qualified": False,
        "research_only": True, "execution_authority": False,
    }
    if not configured or configuration_blocker is not None:
        return status
    if application is None:
        return {**status, "reason_code": "LOCAL_RESEARCH_HOST_NOT_PREPARED"}

    from aq_next.data.analysis_snapshot_acquisition import public_error_code
    from aq_next.paper_runtime_resources import retained_research_clock_reading
    from aq_next.research.after_close_research import (
        _LOCAL_CLOCK, _UNAVAILABLE_CLOCK_CODES, read_retained_close_research,
    )

    with retained_research_clock_reading(application._runtime._ledger.clock):
        try:
            application._research_observation_clock().validated(application.spec.schedule.max_clock_uncertainty_seconds)
        except Exception as exc:
            code = public_error_code(exc, "ACCOUNT_RESEARCH_CLOCK_UNAVAILABLE")
            if code not in _UNAVAILABLE_CLOCK_CODES:
                return {**status, "reason_code": code}
            status.update(clock_degraded=True, clock_basis=_LOCAL_CLOCK, clock_trust="UNVERIFIED",
                          clock_fallback_reason=code)
        else:
            status.update(clock_basis="TRUSTED_CLOCK", clock_trust="VERIFIED")
    if selected is None:
        resources = application._runtime_qualification_resources
        try:
            context = application._limited_analysis_snapshot_context(resources)
        except Exception as exc:
            return {**status, "reason_code": public_error_code(exc, "ACCOUNT_RESEARCH_RETAINED_DISCOVERY_FAILED")}
        candidates = {cutoff.astimezone(_SHANGHAI).date().isoformat()
                      for cutoff in context["snapshot_cutoffs"].values()}
        selected = max(candidates.intersection(application.spec.calendar_days), default=None)
        status["date"] = selected
    if selected is None:
        return {**status, "reason_code": "ACCOUNT_RESEARCH_RETAINED_TRADING_DAY_UNAVAILABLE"}
    try:
        section, guard = read_retained_close_research(
            application, selected, model_client=client, observation_at=datetime.now(_SHANGHAI),
        )
    except Exception as exc:
        return {**status, "reason_code": public_error_code(exc, "ACCOUNT_RESEARCH_RETAINED_INPUT_UNAVAILABLE")}
    return {
        **status,
        "can_start": guard is not None,
        "reason_code": None if guard is not None else section.get("model_blocker", section.get("reason")),
        "market_input_day": section["market_input_day"],
        **{name: section[name] for name in ("clock_basis", "clock_trust", "clock_fallback_reason") if name in section},
        "clock_degraded": bool(section.get("clock_fallback_reason")),
    }


def start_bound_research(service, payload):
    if set(payload) != {"date"}:
        raise AccountReviewError("REQUEST_FIELDS_INVALID")
    report = service.generate(payload["date"], retained_model_context=True)
    judgment = report["sections"]["judgment_and_deviations"]
    finished = judgment["status"] == "GENERATED"
    return {
        "schema": "AQN-ACCOUNT-RESEARCH-RESULT/1",
        "state": "COMPLETED" if finished else "PARTIAL",
        "reason_code": None if finished else judgment.get("reason"),
        "research_only": True, "execution_authority": False, "report": report,
    }


__all__ = ["AccountReviewError", "AccountReviewService", "service_for_bound_host"]
