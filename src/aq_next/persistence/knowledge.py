"""Cross-session research knowledge store (long-term memory).

Why this module exists
----------------------
The team/graph record stores are append-only *audit* logs: they are written and
then only ever read back for display.  Nothing in the decision path consumes
them, so the system never gets better at a decision it has already made.

This store is the opposite by construction.  A lesson is written *in order to be
recalled*: :meth:`KnowledgeStore.recall` returns prior lessons for the same
instruments, and the runtime injects them into the next research prompt.  A
lesson's original text is immutable even after its outcome is known -- the
outcome is appended as a separate row, so the record of "what we believed at the
time" is never rewritten by hindsight.

Discipline follows the sibling stores:
* payload and its content hash are written in one SQLite transaction;
* an existing lesson id can only be replayed byte-for-byte;
* records are never deleted (retention is a later, separate decision);
* nothing here can place an order, choose a quantity, or touch the ledger.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from contextlib import closing, contextmanager
from datetime import datetime
from decimal import Decimal, InvalidOperation
from functools import lru_cache
import json
import re
from pathlib import Path
import sqlite3
from threading import RLock, local
from typing import Any, Iterable, Mapping, Sequence

from aq_next.contracts import digest
from aq_next.persistence.path_guard import assert_owned_directory, assert_sqlite_owned_paths
from aq_next.persistence.profile_lease import (
    ProfileLease, ProfileLeaseError,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)


KNOWLEDGE_SCHEMA = "AQN-KNOWLEDGE/1"
IMMUTABILITY_VIOLATION = "KNOWLEDGE_IMMUTABILITY_VIOLATION"
OUTCOME_UNKNOWN = "UNKNOWN"

# A recalled lesson is injected as prompt context, so it must stay small: the
# pinned local model has a hard 4096-token context shared with the evidence.
MAX_RECALL_LESSONS = 5
MAX_RATIONALE_CHARS = 400
MAX_ITEM_CHARS = 240

_PNL_FACT = "FILL_REALIZED_PNL_V1"
_EDGE_FIELDS = (
    "edge_id", "account_id", "ledger_source", "decision_ref", "instrument_id",
    "outcome_type", "outcome_ref", "relation", "evidence_ref", "observed_at",
    "weight", "invalidated_at", "invalidated_by", "window_evidence", "decision_action",
    "trade_day", "segment_id", "content_hash",
)
_LEGACY_DDL = (
    "CREATE TABLE knowledge_lessons ("
    "lesson_id TEXT PRIMARY KEY, instrument_id TEXT NOT NULL, run_id TEXT NOT NULL, "
    "action TEXT NOT NULL, created_at TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL)",
    "CREATE INDEX idx_knowledge_instrument ON knowledge_lessons(instrument_id, created_at)",
    "CREATE TABLE knowledge_outcomes ("
    "outcome_id TEXT PRIMARY KEY, lesson_id TEXT NOT NULL, outcome TEXT NOT NULL, "
    "realized_pnl TEXT, resolved_at TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL)",
)
_EDGES_SQL = (
    "CREATE TABLE IF NOT EXISTS knowledge_edges ("
    "edge_id TEXT PRIMARY KEY, account_id TEXT NOT NULL, ledger_source TEXT NOT NULL, "
    "decision_ref TEXT NOT NULL, instrument_id TEXT NOT NULL, outcome_type TEXT NOT NULL, "
    "outcome_ref TEXT NOT NULL, relation TEXT NOT NULL, evidence_ref TEXT NOT NULL, "
    "observed_at TEXT NOT NULL, weight REAL NOT NULL, invalidated_at TEXT, invalidated_by TEXT, "
    "window_evidence TEXT, decision_action TEXT, trade_day TEXT, segment_id TEXT, content_hash TEXT NOT NULL)"
)


def _edge_id(edge):
    keys = ("account_id", "ledger_source", "decision_ref", "instrument_id", "outcome_type",
            "outcome_ref", "relation")
    if edge["trade_day"] is not None:
        keys += ("trade_day", "segment_id")
    return "KE-" + digest({k: edge[k] for k in keys})[:32]


def _checked_payload(raw, stored_hash):
    value = json.loads(raw)
    if type(value) is not dict or digest(value) != stored_hash:
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_OUTCOME_INVALID")
    return value


def _fact_id(parent):
    return "KO-" + digest({"schema": _PNL_FACT, "original_outcome_id": parent})[:24]


def _merge_pnl_fact(db, fact):
    detail = fact["detail"]
    if type(detail) is not dict or set(detail) != {"original_outcome_id", "base_hash", "updated_detail"}:
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_FACT_INVALID")
    parent = detail["original_outcome_id"]
    row = db.execute("SELECT payload,payload_hash FROM knowledge_outcomes WHERE outcome_id=?", (parent,)).fetchone()
    if not row or row[1] != detail["base_hash"]:
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_FACT_INVALID")
    original = _checked_payload(*row)
    updated = {**original, "realized_pnl": fact["realized_pnl"], "detail": detail["updated_detail"]}
    if (fact["lesson_id"] != original["lesson_id"] or fact["resolved_at"] != original["resolved_at"]
            or fact["outcome_id"] != _fact_id(parent) or not _pnl_enrichment(original, updated)):
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_FACT_INVALID")
    return updated


def _instant(value):
    if type(value) is not str:
        raise ValueError("KNOWLEDGE_EDGE_TIME_INVALID")
    instant = datetime.fromisoformat(value)
    if instant.tzinfo is None:
        raise ValueError("KNOWLEDGE_EDGE_TIME_INVALID")
    return instant


def _validate_window(proof, edge):
    error = "PROFILE_BACKUP_KNOWLEDGE_EDGE_WINDOW_INVALID"
    if type(proof) is not dict or set(proof) != {"start", "end", "coverage"}:
        raise ValueError(error)
    coverage = proof["coverage"]
    if (edge["ledger_source"] != "PAPER_DEFAULT" or type(coverage) is not dict
            or coverage.get("complete") is not True or type(coverage.get("page_count")) is not int
            or coverage["page_count"] < 1 or coverage.get("coverage_start") != proof["start"]
            or coverage.get("coverage_end") != proof["end"]
            or not re.fullmatch("[0-9a-f]{64}", str(coverage.get("cursor_chain_sha256", "")))):
        raise ValueError(error)
    start, end = _instant(proof["start"]), _instant(proof["end"])
    observed = _instant(edge["observed_at"])
    if (start >= end or not end <= _instant(coverage.get("revision_ledger_through")) <= observed
            or _instant(coverage.get("publisher_available_at")) > observed):
        raise ValueError(error)


def _lesson_action(db, edge):
    row = db.execute("SELECT payload,payload_hash FROM knowledge_lessons WHERE lesson_id=? AND instrument_id=?",
                     (edge["decision_ref"], edge["instrument_id"])).fetchone()
    if row is None:
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_EDGE_INVALID")
    lesson = _checked_payload(*row)
    if lesson["lesson_id"] != edge["decision_ref"] or lesson["instrument_id"] != edge["instrument_id"]:
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_EDGE_INVALID")
    return {"BUY": "BUY", "ADD": "BUY", "EXIT": "SELL", "REDUCE": "SELL",
            "SELL": "SELL", "HOLD": "HOLD"}.get(lesson["action"])


def _validate_edge(db, edge):
    error = "PROFILE_BACKUP_KNOWLEDGE_EDGE_INVALID"
    segment = (edge["trade_day"], edge["segment_id"])
    if segment != (None, None) and not all(isinstance(v, str) and v.strip() for v in segment):
        raise ValueError(error)
    if (any(not isinstance(edge[k], str) or not edge[k].strip() for k in _EDGE_FIELDS[:10])
            or edge["ledger_source"] not in {"PAPER_DEFAULT", "LOCAL_SANDBOX"}
            or edge["relation"] not in {"caused", "enabled", "prevented", "no_effect"}
            or edge["decision_action"] not in (None, "BUY", "SELL", "HOLD")
            or type(edge["weight"]) not in (int, float) or not 0 <= edge["weight"] <= 1
            or edge["edge_id"] != _edge_id(edge)
            or edge["content_hash"] != digest({k: edge[k] for k in _EDGE_FIELDS[:-1]})):
        raise ValueError(error)
    observed = _instant(edge["observed_at"])
    if edge["invalidated_at"] is not None:
        if (not isinstance(edge["invalidated_by"], str) or not edge["invalidated_by"].strip()
                or _instant(edge["invalidated_at"]) < observed):
            raise ValueError(error)
    elif edge["invalidated_by"] is not None:
        raise ValueError(error)
    relation = edge["relation"]
    if relation == "no_effect":
        if edge["outcome_type"] != "NO_EVENT" or not edge["window_evidence"]:
            raise ValueError(error)
        _validate_window(json.loads(edge["window_evidence"]), edge)
        if edge["decision_action"] != _lesson_action(db, edge):
            raise ValueError(error)
    elif edge["window_evidence"] is not None:
        raise ValueError(error)
    if relation == "prevented":
        if edge["outcome_type"] != "RISK_REJECTED":
            raise ValueError(error)
        if edge["ledger_source"] == "LOCAL_SANDBOX" and (
            edge["evidence_ref"] != edge["outcome_ref"] or edge["outcome_ref"] != "RISK-" + edge["decision_ref"]
        ):
            raise ValueError(error)
    if relation == "caused":
        if edge["outcome_type"] != "FILL_CONFIRMED":
            raise ValueError(error)
        if edge["ledger_source"] == "PAPER_DEFAULT":
            row = db.execute(
                "SELECT payload,payload_hash FROM knowledge_outcomes "
                "WHERE outcome_id=? AND lesson_id=? AND outcome=?",
                (edge["outcome_ref"], edge["decision_ref"], edge["outcome_type"]),
            ).fetchone()
            if not row:
                raise ValueError(error)
            outcome = _checked_payload(*row)
            detail = outcome["detail"]
            if (detail.get("account_id") != edge["account_id"]
                    or detail.get("instrument_id") != edge["instrument_id"]
                    or detail.get("ledger_origin") != edge["ledger_source"]
                    or detail.get("receipt_digest") != edge["evidence_ref"]):
                raise ValueError(error)
        elif (edge["outcome_ref"] != edge["evidence_ref"]
              or not edge["outcome_ref"].startswith("SBX-F-")):
            raise ValueError(error)


def _pnl_enrichment(base, updated):
    if (base["outcome"] != "FILL_CONFIRMED" or base["realized_pnl"] is not None
            or updated["realized_pnl"] is None):
        return False
    old_detail = base["detail"]
    new_detail = updated["detail"]
    if not isinstance(old_detail, dict) or not isinstance(new_detail, dict):
        return False
    if old_detail.get("side") != "SELL":
        return False
    try:
        pnl = Decimal(updated["realized_pnl"])
        gross, fees, cost = (Decimal(old_detail[k]) for k in ("gross", "fees", "cost_basis"))
        if not all(v.is_finite() for v in (pnl, gross, fees, cost)) or pnl != gross - fees - cost:
            return False
    except (InvalidOperation, KeyError, TypeError):
        return False
    allowed = {"realized_pnl", "unknown_fields"}
    return (
        {k: v for k, v in base.items() if k not in {"realized_pnl", "detail"}}
        == {k: v for k, v in updated.items() if k not in {"realized_pnl", "detail"}}
        and {k: v for k, v in old_detail.items() if k not in allowed}
        == {k: v for k, v in new_detail.items() if k not in allowed}
        and old_detail.get("realized_pnl") is None
        and new_detail.get("realized_pnl") == updated["realized_pnl"]
        and new_detail.get("unknown_fields", []) == [
            k for k in old_detail.get("unknown_fields", []) if k != "realized_pnl"
        ]
    )


@dataclass(frozen=True)
class KnowledgeLesson:
    """One immutable lesson: what the team decided, and on what basis."""

    lesson_id: str
    instrument_id: str
    run_id: str
    snapshot_hash: str
    strategy_version: str
    action: str
    rationale: str
    counter_evidence: tuple[str, ...]
    invalidation_conditions: tuple[str, ...]
    limitations: tuple[str, ...]
    created_at: str


def _clip(text: Any, limit: int) -> str:
    value = str(text if text is not None else "").strip()
    if len(value) <= limit:
        return value
    return value[: limit - 1].rstrip() + "…"


def _clip_all(values: Iterable[Any], limit: int = MAX_ITEM_CHARS) -> tuple[str, ...]:
    out: list[str] = []
    for value in values:
        clipped = _clip(value, limit)
        if clipped and clipped not in out:
            out.append(clipped)
    return tuple(out)


class KnowledgeStore:
    """Profile-owned append-only store of recalled research lessons."""

    def __init__(self, profile: Path, *, profile_lease: ProfileLease) -> None:
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease,
            Path(profile) / "research-knowledge.sqlite3",
            profile_root=profile,
        )
        self.path = self._profile_store_target
        self._schema_file = self._schema_version = None

    @contextmanager
    def try_feedback_projection(self):
        """Defer optional feedback immediately when another profile operation owns the gate."""
        gate = self._profile_lease._store_scope_order_lock
        if not gate.acquire(blocking=False):
            raise ProfileLeaseError("KNOWLEDGE_FEEDBACK_BUSY", "profile store is busy")
        try:
            yield
        finally:
            gate.release()

    @profile_store_sqlite_commit
    def _ensure(self):
        with self._write_connection():
            pass

    @contextmanager
    def _write_connection(self):
        """Inspect the full schema only on first use or after a schema or file change."""
        with closing(self._connect()) as db:
            stat = self.path.stat()
            file_key = (stat.st_dev, stat.st_ino)
            if file_key != self._schema_file:
                db.execute("PRAGMA journal_mode=WAL")
            db.execute("BEGIN IMMEDIATE")
            version = db.execute("PRAGMA schema_version").fetchone()[0]
            if file_key != self._schema_file or version != self._schema_version:
                schema = _schema_rows(db)
                legacy, current = _known_schemas()
                if schema != current:
                    if not schema:
                        for statement in _LEGACY_DDL:
                            db.execute(statement)
                    elif schema != legacy or db.execute(
                        "SELECT 1 FROM knowledge_outcomes WHERE outcome=? LIMIT 1", (_PNL_FACT,)
                    ).fetchone():
                        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_SCHEMA_INVALID")
                    db.execute(_EDGES_SQL)
                    db.commit()
                    db.execute("BEGIN IMMEDIATE")
                    if _schema_rows(db) != current:
                        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_SCHEMA_INVALID")
                    version = db.execute("PRAGMA schema_version").fetchone()[0]
                self._schema_file = file_key
                self._schema_version = version
            yield db

    def _connect(self, *, read_only: bool = False) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        assert_owned_directory(self.path.parent)
        assert_sqlite_owned_paths(self.path, allow_missing=not read_only)
        target = self.path.as_uri() + "?mode=ro" if read_only else self.path
        db = sqlite3.connect(target, uri=read_only, timeout=0)
        try:
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            if read_only:
                db.execute("PRAGMA query_only=ON")
        except BaseException:
            db.close()
            raise
        return db

    @staticmethod
    def lesson_id_for(run_id: str, instrument_id: str, response_hash: str) -> str:
        """Identity of a lesson.

        ``response_hash`` is part of the identity on purpose.  Deriving the id
        from ``(run_id, instrument_id)`` alone would make a *retry* of the same
        task collide with its first attempt: the same run id, a different model
        answer, and therefore an immutability violation that aborts a research
        run that had otherwise succeeded.  Two different decisions are two
        different lessons and must both be kept.
        """
        return "KL-" + digest(
            {"run_id": run_id, "instrument_id": instrument_id, "response_hash": response_hash}
        )[:24]

    @profile_store_sqlite_commit
    def record_lesson(
        self,
        *,
        run_id: str,
        instrument_id: str,
        response_hash: str,
        snapshot_hash: str,
        strategy_version: str,
        action: str,
        rationale: str,
        counter_evidence: Sequence[Any] = (),
        invalidation_conditions: Sequence[Any] = (),
        limitations: Sequence[Any] = (),
        created_at: str,
    ) -> KnowledgeLesson:
        """Persist one lesson.  Replaying the identical decision is a no-op."""
        lesson = KnowledgeLesson(
            lesson_id=self.lesson_id_for(run_id, instrument_id, response_hash),
            instrument_id=str(instrument_id),
            run_id=str(run_id),
            snapshot_hash=str(snapshot_hash),
            strategy_version=str(strategy_version),
            action=str(action),
            rationale=_clip(rationale, MAX_RATIONALE_CHARS),
            counter_evidence=_clip_all(counter_evidence),
            invalidation_conditions=_clip_all(invalidation_conditions),
            limitations=_clip_all(limitations),
            created_at=str(created_at),
        )
        payload = json.dumps(asdict(lesson), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        payload_hash = digest(asdict(lesson))
        with self._write_connection() as db:
            row = db.execute(
                "SELECT payload_hash, payload FROM knowledge_lessons WHERE lesson_id=?",
                (lesson.lesson_id,),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return lesson
            db.execute(
                "INSERT INTO knowledge_lessons"
                "(lesson_id,instrument_id,run_id,action,created_at,payload,payload_hash)"
                " VALUES(?,?,?,?,?,?,?)",
                (
                    lesson.lesson_id, lesson.instrument_id, lesson.run_id, lesson.action,
                    lesson.created_at, payload, payload_hash,
                ),
            )
            db.commit()
        return lesson

    @profile_store_sqlite_commit
    def record_outcome(
        self,
        *,
        lesson_id: str,
        outcome: str,
        resolved_at: str,
        realized_pnl: str | None = None,
        detail: Mapping[str, Any] | None = None,
        outcome_key: str | None = None,
    ) -> dict[str, Any]:
        """Append an outcome; an exact source key survives retries and restarts.

        Legacy callers retain their time-based identity. A producer with an
        original fill identity must use that identity, never the retry clock.
        """
        if outcome == _PNL_FACT:
            raise ValueError("KNOWLEDGE_OUTCOME_KIND_RESERVED")
        if outcome_key is not None and (type(outcome_key) is not str or not outcome_key):
            raise ValueError("KNOWLEDGE_OUTCOME_KEY_INVALID")
        record = {
            "outcome_id": "KO-" + digest(
                {"lesson_id": lesson_id, "outcome_key": outcome_key}
                if outcome_key is not None else
                {"lesson_id": lesson_id, "outcome": outcome, "resolved_at": resolved_at}
            )[:24],
            "lesson_id": str(lesson_id),
            "outcome": str(outcome),
            "realized_pnl": None if realized_pnl is None else str(realized_pnl),
            "resolved_at": str(resolved_at),
            "detail": dict(detail or {}),
        }
        payload = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        payload_hash = digest(record)
        with self._write_connection() as db:
            if db.execute(
                "SELECT 1 FROM knowledge_lessons WHERE lesson_id=?", (lesson_id,),
            ).fetchone() is None:
                raise ValueError("KNOWLEDGE_LESSON_NOT_FOUND")
            row = db.execute(
                "SELECT payload_hash, payload FROM knowledge_outcomes WHERE outcome_id=?",
                (record["outcome_id"],),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    base = json.loads(row[1])
                    if (outcome_key is None or digest(base) != row[0]
                            or not _pnl_enrichment(base, record)):
                        raise ValueError(IMMUTABILITY_VIOLATION)
                    stored = {**record, "outcome_id": _fact_id(record["outcome_id"]), "outcome": _PNL_FACT,
                              "detail": {"original_outcome_id": record["outcome_id"], "base_hash": row[0],
                                         "updated_detail": record["detail"]}}
                    payload = json.dumps(stored, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                    payload_hash = digest(stored)
                    existing = db.execute("SELECT payload_hash,payload FROM knowledge_outcomes WHERE outcome_id=?",
                                          (stored["outcome_id"],)).fetchone()
                    if existing:
                        if existing != (payload_hash, payload):
                            raise ValueError(IMMUTABILITY_VIOLATION)
                        return record
                else:
                    return record
            else:
                stored = record
            db.execute(
                "INSERT INTO knowledge_outcomes"
                "(outcome_id,lesson_id,outcome,realized_pnl,resolved_at,payload,payload_hash)"
                " VALUES(?,?,?,?,?,?,?)",
                (
                    stored["outcome_id"], stored["lesson_id"], stored["outcome"],
                    stored["realized_pnl"], stored["resolved_at"], payload, payload_hash,
                ),
            )
            db.commit()
        return record

    @profile_store_sqlite_operation
    def lesson_for(
        self, *, run_id: str, instrument_id: str, response_hash: str,
    ) -> dict[str, Any] | None:
        """Read one exact immutable decision, never the latest similar lesson."""
        if not self.path.is_file():
            return None
        lesson_id = self.lesson_id_for(run_id, instrument_id, response_hash)
        with closing(self._connect(read_only=True)) as db:
            row = db.execute(
                "SELECT payload,payload_hash FROM knowledge_lessons WHERE lesson_id=?",
                (lesson_id,),
            ).fetchone()
        if row is None:
            return None
        value = json.loads(row[0])
        if (type(value) is not dict or digest(value) != row[1]
                or value.get("lesson_id") != lesson_id or value.get("run_id") != run_id
                or value.get("instrument_id") != instrument_id):
            raise ValueError("KNOWLEDGE_LESSON_INVALID")
        return value

    @profile_store_sqlite_operation
    def summary(self) -> dict[str, Any]:
        """Cheap, honest counts for status display.

        Reports the real row counts, never an inferred value.  A missing file is
        an empty store, not an error.
        """
        if not self.path.is_file():
            return {"lessons": 0, "outcomes": 0, "latest_lesson_at": None}
        with closing(self._connect(read_only=True)) as db:
            lessons = db.execute("SELECT COUNT(*) FROM knowledge_lessons").fetchone()[0]
            outcomes = db.execute("SELECT COUNT(*) FROM knowledge_outcomes").fetchone()[0]
            latest = db.execute("SELECT MAX(created_at) FROM knowledge_lessons").fetchone()[0]
        return {"lessons": int(lessons), "outcomes": int(outcomes), "latest_lesson_at": latest}

    @profile_store_sqlite_operation
    def outcomes_for(self, lesson_id: str) -> tuple[dict[str, Any], ...]:
        if not self.path.is_file():
            return ()
        with closing(self._connect(read_only=True)) as db:
            rows = [_checked_payload(*row) for row in db.execute(
                "SELECT payload,payload_hash FROM knowledge_outcomes WHERE lesson_id=? ORDER BY resolved_at,outcome_id",
                (lesson_id,),
            )]
            upgrades = {}
            for row in rows:
                if row["outcome"] == _PNL_FACT:
                    updated = _merge_pnl_fact(db, row)
                    upgrades[updated["outcome_id"]] = updated
            return tuple(upgrades.get(row["outcome_id"], row) for row in rows if row["outcome"] != _PNL_FACT)

    @profile_store_sqlite_operation
    def recall(
        self,
        instrument_ids: Sequence[str],
        *,
        limit: int = MAX_RECALL_LESSONS,
        exclude_run_id: str | None = None,
    ) -> tuple[dict[str, Any], ...]:
        """Return the most recent lessons for ``instrument_ids`` (newest first).

        Lessons are returned with their known outcomes attached so the next
        research prompt can see whether the earlier call actually worked.
        """
        if not self.path.is_file() or not instrument_ids or limit <= 0:
            return ()
        wanted = [str(item) for item in instrument_ids]
        placeholders = ",".join("?" for _ in wanted)
        sql = (
            "SELECT payload FROM knowledge_lessons "
            f"WHERE instrument_id IN ({placeholders}) "
        )
        params: list[Any] = list(wanted)
        if exclude_run_id:
            sql += "AND run_id != ? "
            params.append(str(exclude_run_id))
        sql += "ORDER BY created_at DESC, lesson_id DESC LIMIT ?"
        params.append(int(limit))
        with closing(self._connect(read_only=True)) as db:
            rows = db.execute(sql, params).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            lesson = json.loads(row[0])
            outcomes = self.outcomes_for(str(lesson.get("lesson_id", "")))
            lesson["outcomes"] = [dict(item) for item in outcomes]
            out.append(lesson)
        return tuple(out)

    def _record_verified_no_effect(
        self, *, account_id, ledger_source, decision_ref, instrument_id, outcome_ref, evidence_ref,
        observed_at, weight, window_start, window_end, coverage,
    ):
        """Persist the completed phase observation supplied by the verified Paper receipt path."""
        proof = {"start": window_start, "end": window_end, "coverage": coverage}
        return self._append_edge(dict(
            account_id=account_id, ledger_source=ledger_source, decision_ref=decision_ref,
            instrument_id=instrument_id, outcome_type="NO_EVENT", outcome_ref=outcome_ref,
            relation="no_effect", evidence_ref=evidence_ref, observed_at=observed_at,
            weight=weight, decision_action=None, trade_day=None, segment_id=None,
            window_evidence=json.dumps(proof, sort_keys=True, separators=(",", ":")),
        ))

    def _record_verified_edge(
        self, *, account_id, ledger_source, decision_ref, instrument_id, outcome_type,
        outcome_ref, relation, evidence_ref, observed_at, weight, decision_action=None,
        trade_day=None, segment_id=None,
    ):
        """Called by the ledger owner after walking its persisted receipt references."""
        return self._append_edge(dict(
            account_id=account_id, ledger_source=ledger_source, decision_ref=decision_ref,
            instrument_id=instrument_id, outcome_type=outcome_type, outcome_ref=outcome_ref,
            relation=relation, evidence_ref=evidence_ref, observed_at=observed_at,
            weight=weight, decision_action=decision_action, trade_day=trade_day, segment_id=segment_id,
            window_evidence=None,
        ))

    @profile_store_sqlite_commit
    def _append_edge(self, edge):
        edge.update(edge_id=_edge_id(edge), invalidated_at=None, invalidated_by=None)
        if type(edge["weight"]) not in (float, int):
            raise ValueError("KNOWLEDGE_EDGE_WEIGHT_INVALID")
        edge["weight"] = float(edge["weight"])
        with self._write_connection() as db:
            if edge["relation"] == "no_effect":
                edge["decision_action"] = _lesson_action(db, edge)
            edge["content_hash"] = digest(edge)
            _validate_edge(db, edge)
            prior = db.execute("SELECT * FROM knowledge_edges WHERE edge_id=?", (edge["edge_id"],)).fetchone()
            if prior:
                stored = dict(zip(_EDGE_FIELDS, prior))
                _validate_edge(db, stored)
                if any(stored[k] != edge[k] for k in _EDGE_FIELDS
                       if k not in {"invalidated_at", "invalidated_by", "content_hash"}):
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return stored
            db.execute("INSERT INTO knowledge_edges VALUES(" + ",".join("?" for _ in _EDGE_FIELDS) + ")",
                       tuple(edge[k] for k in _EDGE_FIELDS))
            db.commit()
        return edge

    @profile_store_sqlite_commit
    def invalidate_edge(self, *, account_id, edge_id, invalidated_at, invalidated_by):
        with self._write_connection() as db:
            row = db.execute("SELECT * FROM knowledge_edges WHERE edge_id=? AND account_id=?",
                             (edge_id, account_id)).fetchone()
            if row is None:
                raise ValueError("KNOWLEDGE_EDGE_NOT_FOUND")
            edge = dict(zip(_EDGE_FIELDS, row))
            _validate_edge(db, edge)
            if edge["invalidated_at"] is not None:
                if (edge["invalidated_at"], edge["invalidated_by"]) != (invalidated_at, invalidated_by):
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return edge
            if not invalidated_at:
                raise ValueError("KNOWLEDGE_EDGE_TIME_INVALID")
            edge.update(invalidated_at=invalidated_at, invalidated_by=invalidated_by)
            edge["content_hash"] = digest({k: edge[k] for k in _EDGE_FIELDS[:-1]})
            _validate_edge(db, edge)
            db.execute("UPDATE knowledge_edges SET invalidated_at=?,invalidated_by=?,content_hash=? WHERE edge_id=?",
                       (invalidated_at, invalidated_by, edge["content_hash"], edge_id))
            db.commit()
            return edge

    @profile_store_sqlite_operation
    def causal_graph(self, account_id, instrument_ids=(), include_invalidated=False):
        edges = []
        nodes = {}
        if self.path.is_file():
            with closing(self._connect(read_only=True)) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE name='knowledge_edges'").fetchone():
                    query = "SELECT * FROM knowledge_edges WHERE account_id=?"
                    params = [account_id]
                    if instrument_ids:
                        query += " AND instrument_id IN (" + ",".join("?" for _ in instrument_ids) + ")"
                        params.extend(instrument_ids)
                    if not include_invalidated:
                        query += " AND invalidated_at IS NULL"
                    for row in db.execute(query + " ORDER BY observed_at DESC, edge_id", params):
                        edge = dict(zip(_EDGE_FIELDS, row))
                        _validate_edge(db, edge)
                        for key, kind, end in (("decision_ref", "decision", "source"), ("outcome_ref", "outcome", "target")):
                            node_id = "KN-" + digest([account_id, edge["ledger_source"], kind, edge[key],
                                                       edge["instrument_id"]])[:32]
                            nodes[node_id] = {"id": node_id, "ref": edge[key], "type": kind,
                                              "ledger_source": edge["ledger_source"], "instrument_id": edge["instrument_id"]}
                            edge[end] = node_id
                        edges.append(edge)
        return {"nodes": list(nodes.values()), "edges": edges}

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        if type(self) is not KnowledgeStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            if (
                result.get("result") != "PASS"
                or type(facts) is not dict
                or facts.get("schema_result") != "PASS"
                or facts.get("payload_chain_result") != "PASS"
            ):
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _capture_profile_backup_v8_owner_row(
            owner_id="KnowledgeStore",
            schema_id=KNOWLEDGE_SCHEMA,
            schema_version=1,
            owned_path="research-knowledge.sqlite3",
            expected_account_id=expected_account_id,
            profile_lease=self._profile_lease,
            snapshot_cut=snapshot_cut,
            validator=validate,
        )

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, object]:
        if cls is not KnowledgeStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _recompute_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            if (
                result.get("result") != "PASS"
                or type(facts) is not dict
                or facts.get("schema_result") != "PASS"
                or facts.get("payload_chain_result") != "PASS"
            ):
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _recompute_profile_backup_v8_owner_row(
            owner_id="KnowledgeStore",
            schema_id=KNOWLEDGE_SCHEMA,
            schema_version=1,
            owned_path="research-knowledge.sqlite3",
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            validator=validate,
        )

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id: str, target_snapshot_cut: object,
    ) -> dict[str, Any]:
        if type(self) is not KnowledgeStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        owner_row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        projection = owner_semantic_projection(
            owner_id="KnowledgeStore",
            owner_path="research-knowledge.sqlite3",
            path=self.path,
            owner_row=owner_row,
            immutable=False,
            error_cls=ValueError,
        )
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, Any]:
        if cls is not KnowledgeStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        owner_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        return owner_semantic_projection(
            owner_id="KnowledgeStore",
            owner_path="research-knowledge.sqlite3",
            path=cold_owned_path,
            owner_row=owner_row,
            immutable=True,
            error_cls=ValueError,
        )

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls, *, authority_verified_cut_evidence, authority_verified_owner_row,
        restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
    ):
        if cls is not KnowledgeStore:
            raise ValueError("KNOWLEDGE_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            issued_row_snapshot,
            prepare_owner_successor,
        )

        material = prepare_owner_successor(
            owner_cls=cls,
            owner_id="KnowledgeStore",
            owner_path="research-knowledge.sqlite3",
            error_cls=ValueError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_knowledge_successor_target_store_factory,
        )
        context, grant = material["context"], restore_target_grant
        receipt, root = context["receipt"], context["target_root_identity"]
        row = ProfileBackupOwnerSuccessorRow(
            checkpoint_row=material["checkpoint_row"],
            stable_target_semantic_head=material["stable_target_semantic_head"],
            current_target_proof_head=material["current_target_proof_head"],
            target_profile_id=grant.profile_id,
            target_account_id=grant.account_id,
            target_profile_binding=root.profile_binding_sha256,
            target_root_identity=root,
            source_cut_id=receipt.cut_id,
            source_cut_receipt_sha256=context["receipt_sha256"],
            source_manifest_sha256=context["evidence"].manifest_sha256,
            grant_id=grant.grant_id,
            grant_sha256=context["grant_sha256"],
            stopped_marker_sha256=grant.marker_sha256,
            target_lease_generation=context["target_lease_generation"],
            owner_seal=_PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_SEAL,
            _target_profile_lease=target_profile_lease,
            _target_snapshot_cut=target_snapshot_cut,
        )
        facts = {
            "material": material,
            "authority_verified_cut_evidence": context["revalidation"],
            "restore_target_grant": grant,
            "bundle_dir": context["bundle_root"],
            "target_profile_lease": target_profile_lease,
            "target_snapshot_cut": target_snapshot_cut,
            "issued_row_snapshot": issued_row_snapshot(row),
        }
        with _PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_LOCK:
            _knowledge_owner_successor_registry()[id(row)] = (row, facts)
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls, value, *, authority_verified_cut_evidence, restore_target_grant,
        target_profile_lease, target_snapshot_cut,
    ) -> None:
        if cls is not KnowledgeStore:
            raise ValueError("KNOWLEDGE_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            assert_owner_successor_material_current,
            issued_row_snapshot,
            prepare_owner_successor,
        )
        from aq_next.persistence.profile_cut_authority import _assert_profile_cut_revalidation_issued

        try:
            if (
                type(value) is not ProfileBackupOwnerSuccessorRow
                or value.owner_id != "KnowledgeStore"
                or value.owner_seal is not _PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise ValueError("KNOWLEDGE_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_LOCK:
                issued = _knowledge_owner_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise ValueError("KNOWLEDGE_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise ValueError("KNOWLEDGE_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(authority_verified_cut_evidence)
            evidence = revalidation.source_evidence
            source_rows = [row for row in evidence.owners if row.owner_id == "KnowledgeStore"]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise ValueError("KNOWLEDGE_OWNER_SUCCESSOR_STALE")
            fresh = prepare_owner_successor(
                owner_cls=cls,
                owner_id="KnowledgeStore",
                owner_path="research-knowledge.sqlite3",
                error_cls=ValueError,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                target_store_factory=_knowledge_successor_target_store_factory,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="KnowledgeStore",
                error_cls=ValueError,
                material=facts["material"],
                fresh_material=fresh,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise ValueError("KNOWLEDGE_OWNER_SUCCESSOR_STALE")
        except Exception as exc:
            if isinstance(exc, ValueError) and str(exc).startswith("KNOWLEDGE_OWNER_SUCCESSOR"):
                raise
            raise ValueError("KNOWLEDGE_OWNER_SUCCESSOR_STALE") from exc


_PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_ISSUED = local()


def _knowledge_owner_successor_registry() -> dict[int, tuple[object, dict[str, Any]]]:
    """Only inspect and prune Knowledge proofs on their issuing thread."""
    registry = getattr(_PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_V8_KNOWLEDGE_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _knowledge_successor_target_store_factory(profile_lease: ProfileLease, target_path: Path):
    return KnowledgeStore(Path(profile_lease.profile_root), profile_lease=profile_lease)


def format_knowledge_context(lessons: Sequence[Mapping[str, Any]]) -> str:
    """Render recalled lessons as a compact, prompt-ready block.

    Returns an empty string when there is nothing to recall, so callers can
    treat "no history" and "history present" identically.
    """
    if not lessons:
        return ""
    lines: list[str] = []
    for index, lesson in enumerate(lessons, start=1):
        parts = [
            f"[{index}] {lesson.get('created_at', '')} {lesson.get('instrument_id', '')} "
            f"action={lesson.get('action', '')} rationale={lesson.get('rationale', '')}"
        ]
        counter = lesson.get("counter_evidence") or []
        if counter:
            parts.append("counter: " + " | ".join(str(item) for item in counter))
        invalidations = lesson.get("invalidation_conditions") or []
        if invalidations:
            parts.append("invalidated_if: " + " | ".join(str(item) for item in invalidations))
        for outcome in lesson.get("outcomes") or []:
            realized = outcome.get("realized_pnl")
            suffix = f" realized_pnl={realized}" if realized not in (None, "") else ""
            parts.append(f"outcome: {outcome.get('outcome', '')}{suffix}")
        lines.append("; ".join(parts))
    return "\n".join(lines)


__all__ = [
    "KNOWLEDGE_SCHEMA",
    "IMMUTABILITY_VIOLATION",
    "OUTCOME_UNKNOWN",
    "MAX_RECALL_LESSONS",
    "KnowledgeLesson",
    "KnowledgeStore",
    "format_knowledge_context",
    "verify_profile_backup_connection",
]


def _schema_rows(db):
    return tuple(tuple(row) for row in db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name"
    ))


@lru_cache(maxsize=1)
def _known_schemas():
    with closing(sqlite3.connect(":memory:")) as expected_db:
        for statement in _LEGACY_DDL:
            expected_db.execute(statement)
        legacy = _schema_rows(expected_db)
        expected_db.execute(_EDGES_SQL)
        return legacy, _schema_rows(expected_db)


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Validate an exact old or current immutable knowledge store without upgrading it."""
    schema = _schema_rows(db)
    if not schema:
        return {"validator_id": "KnowledgeStore.immutable_rows/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"lesson_count": 0, "outcome_count": 0}}
    legacy, current = _known_schemas()
    if schema not in (legacy, current):
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_SCHEMA_INVALID")
    lessons: set[str] = set()
    for lesson_id, instrument_id, run_id, action, created_at, raw, stored_hash in db.execute(
        "SELECT lesson_id,instrument_id,run_id,action,created_at,payload,payload_hash FROM knowledge_lessons"
    ):
        try:
            payload = json.loads(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError("PROFILE_BACKUP_KNOWLEDGE_PAYLOAD_INVALID") from exc
        if (
            type(payload) is not dict or digest(payload) != stored_hash
            or payload.get("lesson_id") != lesson_id or payload.get("instrument_id") != instrument_id
            or payload.get("run_id") != run_id or payload.get("action") != action
            or payload.get("created_at") != created_at
        ):
            raise ValueError("PROFILE_BACKUP_KNOWLEDGE_PAYLOAD_INVALID")
        lessons.add(lesson_id)
    outcome_count = 0
    for outcome_id, lesson_id, outcome, realized_pnl, resolved_at, raw, stored_hash in db.execute(
        "SELECT outcome_id,lesson_id,outcome,realized_pnl,resolved_at,payload,payload_hash "
        "FROM knowledge_outcomes"
    ):
        try:
            payload = json.loads(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError("PROFILE_BACKUP_KNOWLEDGE_OUTCOME_INVALID") from exc
        if (
            type(payload) is not dict
            or set(payload) != {
                "outcome_id", "lesson_id", "outcome", "realized_pnl", "resolved_at", "detail",
            }
            or digest(payload) != stored_hash
            or payload.get("outcome_id") != outcome_id or payload.get("lesson_id") != lesson_id
            or payload.get("outcome") != outcome
            or payload.get("realized_pnl") != realized_pnl
            or payload.get("resolved_at") != resolved_at
            or lesson_id not in lessons
        ):
            raise ValueError("PROFILE_BACKUP_KNOWLEDGE_OUTCOME_INVALID")
        if outcome == _PNL_FACT:
            if schema != current:
                raise ValueError("PROFILE_BACKUP_KNOWLEDGE_FACT_INVALID")
            _merge_pnl_fact(db, payload)
        outcome_count += 1
    if schema == current:
        for row in db.execute("SELECT * FROM knowledge_edges"):
            _validate_edge(db, dict(zip(_EDGE_FIELDS, row)))
    return {"validator_id": "KnowledgeStore.immutable_rows/1", "result": "PASS",
            "detail_code": None,
            "facts": {"lesson_count": len(lessons), "outcome_count": outcome_count,
                      "payload_chain_result": "PASS", "schema_result": "PASS"}}
