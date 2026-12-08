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
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from threading import RLock, local
from typing import Any, Iterable, Mapping, Sequence

from aq_next.contracts import digest
from aq_next.persistence.path_guard import assert_owned_directory, assert_sqlite_owned_paths
from aq_next.persistence.profile_lease import (
    ProfileLease,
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

    @profile_store_sqlite_commit
    def _ensure(self) -> None:
        self._profile_lease.assert_store_path(self.path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS knowledge_lessons ("
                "lesson_id TEXT PRIMARY KEY, instrument_id TEXT NOT NULL, run_id TEXT NOT NULL, "
                "action TEXT NOT NULL, created_at TEXT NOT NULL, "
                "payload TEXT NOT NULL, payload_hash TEXT NOT NULL)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_knowledge_instrument "
                "ON knowledge_lessons(instrument_id, created_at)"
            )
            # Outcomes are appended, never updated onto the lesson row: the
            # lesson text must stay exactly what the team believed at the time.
            db.execute(
                "CREATE TABLE IF NOT EXISTS knowledge_outcomes ("
                "outcome_id TEXT PRIMARY KEY, lesson_id TEXT NOT NULL, outcome TEXT NOT NULL, "
                "realized_pnl TEXT, resolved_at TEXT NOT NULL, "
                "payload TEXT NOT NULL, payload_hash TEXT NOT NULL)"
            )
            db.commit()

    def _connect(self, *, read_only: bool = False) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        assert_owned_directory(self.path.parent)
        assert_sqlite_owned_paths(self.path, allow_missing=not read_only)
        target = self.path.as_uri() + "?mode=ro" if read_only else self.path
        db = sqlite3.connect(target, uri=read_only)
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
        self._ensure()
        payload = json.dumps(asdict(lesson), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        payload_hash = digest(asdict(lesson))
        with closing(self._connect()) as db:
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
        if outcome_key is not None and (type(outcome_key) is not str or not outcome_key):
            raise ValueError("KNOWLEDGE_OUTCOME_KEY_INVALID")
        self._ensure()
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
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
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
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return record
            db.execute(
                "INSERT INTO knowledge_outcomes"
                "(outcome_id,lesson_id,outcome,realized_pnl,resolved_at,payload,payload_hash)"
                " VALUES(?,?,?,?,?,?,?)",
                (
                    record["outcome_id"], record["lesson_id"], record["outcome"],
                    record["realized_pnl"], record["resolved_at"], payload, payload_hash,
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
            rows = db.execute(
                "SELECT payload FROM knowledge_outcomes WHERE lesson_id=? ORDER BY resolved_at, outcome_id",
                (lesson_id,),
            ).fetchall()
        return tuple(json.loads(row[0]) for row in rows)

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


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Validate immutable knowledge rows without calling ``_ensure``."""
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    required = {"knowledge_lessons", "knowledge_outcomes"}
    if not tables & required:
        return {"validator_id": "KnowledgeStore.immutable_rows/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"lesson_count": 0, "outcome_count": 0}}
    if not required <= tables:
        raise ValueError("PROFILE_BACKUP_KNOWLEDGE_SCHEMA_INVALID")
    actual_schema = tuple(tuple(row) for row in db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ))
    with closing(sqlite3.connect(":memory:")) as expected_db:
        expected_db.execute(
            "CREATE TABLE knowledge_lessons ("
            "lesson_id TEXT PRIMARY KEY, instrument_id TEXT NOT NULL, run_id TEXT NOT NULL, "
            "action TEXT NOT NULL, created_at TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL)"
        )
        expected_db.execute(
            "CREATE INDEX idx_knowledge_instrument ON knowledge_lessons(instrument_id, created_at)"
        )
        expected_db.execute(
            "CREATE TABLE knowledge_outcomes ("
            "outcome_id TEXT PRIMARY KEY, lesson_id TEXT NOT NULL, outcome TEXT NOT NULL, "
            "realized_pnl TEXT, resolved_at TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL)"
        )
        expected_schema = tuple(tuple(row) for row in expected_db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
        ))
    if actual_schema != expected_schema:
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
        outcome_count += 1
    return {"validator_id": "KnowledgeStore.immutable_rows/1", "result": "PASS",
            "detail_code": None,
            "facts": {"lesson_count": len(lessons), "outcome_count": outcome_count,
                      "payload_chain_result": "PASS", "schema_result": "PASS"}}
