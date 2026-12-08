"""触发锁持久化存储 RiskLockStore（T03）。

风控规则（R1–R14）触发后的锁落在独立 SQLite 库 paper-risk.sqlite3 的
risk_lock 表（DDL 以 PLAN v2 冻结版逐字为准，唯一写入者=本组件）：

- lock_id = "risk-lock-" + sha256(rule + trading_day + 指标摘要)[:32]，
  同规则同交易日重复触发时在摘要后追加触发序号 "-<seq>"（seq 按
  (rule, trading_day) 在独立标量表 risk_lock_trigger_seq 内单调递增），
  避免主键冲突吞掉「第二次触发」审计（fix SEC-4）。
- ACTIVE 唯一性由应用层保证：触发前先查同 (rule, trading_day) 是否已有
  ACTIVE 行，已有则返回既有锁（幂等，不重复建行、不重复报事件依据）。
- 重启恢复：本组件不做任何自动解锁；新开实例（即重启后）直接把全表
  ACTIVE 行原样读出并生效（A2：刷新/重启/切策略/新轮次不解锁）。
- recovery 默认 NEXT_TRADING_DAY_RECHECK（R2/R11 触发缺省；沉默裁定 8），
  R1/R12 由调用方显式传 USER_ACKNOWLEDGE 或 EXPLICIT_RELEASE_RECHECK。
- acknowledge/release 幂等：重复调用无副作用、不产生重复事件行；
  状态迁移只允许 ACTIVE→RELEASED（快照只增不改，释放写 release_evidence）。
- effective_restriction(mode, locks) 为纯函数：账户 mode 与 ACTIVE 锁并存
  时取最严格（沉默裁定 9），供 gate 直接调用，不触碰任何 IO。

约定：金额/指标值一律 Decimal 字符串；数量=整数股；时间=ISO8601 UTC；
错误码=英文常量（对外词表见 PLAN 错误码表）；注释=中文。
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from threading import RLock, local
from typing import Any, Iterator, Mapping, Sequence

from aq_next.execution.risk_safety_contract import (
    CONTRACT_ID as SAFE15_CONTRACT_ID,
    SAFE_LOCK_PREFIX,
    SafetyContractError,
    canonical_json as _safety_canonical_json,
    parse_instant as _safety_parse_instant,
    qualifies_streak as _safety_qualifies_streak,
    same_streak as _safety_same_streak,
    sha256_json as _safety_sha256_json,
    transition_is_contiguous as _safety_transition_is_contiguous,
    validate_reset_observation as _validate_safety_reset,
    validate_safe_observation as _validate_safe_observation,
    validate_safety_contract as _validate_safety_contract,
    require_decimal as _safety_require_decimal,
)
from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)


class RiskLockStoreError(RuntimeError):
    """组件级错误：code 为错误码英文常量，message 仅本地日志。"""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


_PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_ISSUED = local()


def _risk_lock_owner_successor_registry() -> dict[int, tuple[object, dict[str, Any]]]:
    """Only inspect and prune RiskLock proofs on their issuing thread."""
    registry = getattr(_PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


# ---------------------------------------------------------------------------
# 常量（枚举值逐字对齐 PLAN DDL 与词表）
# ---------------------------------------------------------------------------

MODE_NORMAL = "NORMAL"
MODE_RESEARCH_ONLY = "RESEARCH_ONLY"
MODE_REDUCE_ONLY = "REDUCE_ONLY"

RECOVERY_USER_ACKNOWLEDGE = "USER_ACKNOWLEDGE"
RECOVERY_NEXT_TRADING_DAY_RECHECK = "NEXT_TRADING_DAY_RECHECK"
RECOVERY_EXPLICIT_RELEASE_RECHECK = "EXPLICIT_RELEASE_RECHECK"
_RECOVERIES = frozenset(
    {
        RECOVERY_USER_ACKNOWLEDGE,
        RECOVERY_NEXT_TRADING_DAY_RECHECK,
        RECOVERY_EXPLICIT_RELEASE_RECHECK,
    }
)

STATUS_ACTIVE = "ACTIVE"
STATUS_RELEASED = "RELEASED"

# 锁级别：值越大越严格（与 effective_restriction 的排序一致）。
# NORMAL：账户模式无限制；REDUCE_ONLY：仅允许不超过既有持仓可卖部分的卖出；
# RESEARCH_ONLY：新买+新卖均拒。RESEARCH_ONLY 最严格。
# 账户 mode 取三值枚举（GET /api/risk-policy 的 mode 字段）；
# risk_lock.mode 列受 DDL CHECK 约束只允许后两值。
_RESTRICTION_LEVEL = {
    MODE_NORMAL: 0,
    MODE_REDUCE_ONLY: 1,
    MODE_RESEARCH_ONLY: 2,
}

_RULE_PREFIX = "R"
_RULE_MAX = 14
_LOCK_ID_DIGEST_LEN = 32
_DATE_LEN = 10


def _utc_now_iso() -> str:
    """可信时钟由装配层注入的 clock 提供；内部格式统一 ISO8601 UTC。"""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _check_trading_day(value: str) -> str:
    if not isinstance(value, str) or len(value) != _DATE_LEN:
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "trading_day")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "trading_day") from None
    return value


def _check_rule(rule: str) -> str:
    """规则键校验：R1..R14（与 PLAN rules 子字段表键一致）。"""
    if not isinstance(rule, str) or not rule.startswith(_RULE_PREFIX):
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "rule")
    tail = rule[len(_RULE_PREFIX):]
    if not tail.isdigit():
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "rule")
    if not 1 <= int(tail) <= _RULE_MAX:
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "rule")
    return rule


def _check_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise RiskLockStoreError("LOCK_FIELD_INVALID", field)
    return value


def _as_iso_stamp(value: Any) -> Any:
    """注入时钟若返回 datetime 对象，统一转 ISO8601 字符串（UTC 偏移随对象）。"""
    return value.isoformat(timespec="seconds") if isinstance(value, datetime) else value


def _check_mode(value: Any) -> str:
    """锁行 mode 校验：DDL CHECK 只允许 RESEARCH_ONLY / REDUCE_ONLY。"""
    if value not in (MODE_RESEARCH_ONLY, MODE_REDUCE_ONLY):
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "mode")
    return value


def _check_account_mode(value: Any) -> str:
    """账户模式校验：NORMAL / RESEARCH_ONLY / REDUCE_ONLY 三值枚举。"""
    if value not in _RESTRICTION_LEVEL:
        raise RiskLockStoreError("LOCK_FIELD_INVALID", "mode")
    return value


def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "lock_id": row["lock_id"],
        "rule": row["rule"],
        "mode": row["mode"],
        "metric_value": row["metric_value"],
        "threshold": row["threshold"],
        "snapshot_ref": row["snapshot_ref"],
        "risk_policy_version": row["risk_policy_version"],
        "trading_day": row["trading_day"],
        "triggered_at": row["triggered_at"],
        "recovery": row["recovery"],
        "status": row["status"],
        "released_at": row["released_at"],
        "release_evidence": row["release_evidence"],
    }


# risk_lock 视图列名（=RiskLockStore 表列，GET /api/risk-policy 的
# active_locks 数组元素字段，逐字对齐 PLAN「字段=RiskLockStore 表列」）。
LOCK_VIEW_FIELDS: tuple[str, ...] = (
    "lock_id",
    "rule",
    "mode",
    "metric_value",
    "threshold",
    "snapshot_ref",
    "risk_policy_version",
    "trading_day",
    "triggered_at",
    "recovery",
    "status",
    "released_at",
    "release_evidence",
)


def effective_restriction(
    mode: str, locks: Sequence[Mapping[str, Any]]
) -> str:
    """纯函数：账户 mode 与 ACTIVE 锁并存时取最严格（沉默裁定 9）。

    mode=NORMAL 无锁 → NORMAL；任一 RESEARCH_ONLY 锁（或 mode 本身）→
    RESEARCH_ONLY（新买+新卖均拒，最严）；否则存在 REDUCE_ONLY 锁或
    mode=REDUCE_ONLY → REDUCE_ONLY。锁定动作语义：
    - RESEARCH_ONLY：新买+新卖均 403 RISK_LOCK_ACTIVE，replace 一律拒（B9）；
    - REDUCE_ONLY：仅允许不超过既有持仓可卖部分的卖出，仍受 R4/R5 约束。
    本函数无 IO、可重入，gate 每次评估直接调用。
    """
    checked_mode = _check_account_mode(mode)
    level = _RESTRICTION_LEVEL[checked_mode]
    for lock in locks:
        if lock.get("status") != STATUS_ACTIVE:
            continue  # 仅 ACTIVE 锁参与最严格判定
        lock_mode = _check_mode(lock.get("mode"))
        level = max(level, _RESTRICTION_LEVEL[lock_mode])
    for name, value in _RESTRICTION_LEVEL.items():
        if value == level:
            return name
    raise RiskLockStoreError("LOCK_FIELD_INVALID", "mode")  # 不可达，防御分支


class RiskLockStore:
    """risk_lock 表唯一写入者（paper-risk.sqlite3）。

    线程安全：实例级 RLock 覆盖全部写路径（调度 runner 线程、HTTP handler
    线程、装配/恢复路径共用同一实例，fix SEC-5 同向）。每个方法独立短
    事务（BEGIN IMMEDIATE / commit / rollback），不与其他组件共享事务。
    """

    def __init__(self, path: str | Path, *, profile_lease: ProfileLease, clock=None) -> None:
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, path)
        self.path = self._profile_store_target
        # 可信时钟（DEC-018）由装配层注入；缺省系统 UTC 时钟（测试可直接传可控时钟）。
        self._clock = clock if clock is not None else _utc_now_iso
        self._lock = RLock()

    # ------------------------------------------------------------------
    # 连接与 schema
    # ------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        try:
            # 行按列名访问（_row_to_dict 依赖 sqlite3.Row 语义）。
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            return db
        except BaseException:
            db.close()
            raise

    @profile_store_sqlite_commit
    def _ensure_schema(self) -> None:
        self._profile_lease.assert_store_path(self.path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db:
            # DDL 逐字对齐 PLAN v2（RiskLockStore 节）；本组件只写这两张表。
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS risk_lock (
                  lock_id             TEXT PRIMARY KEY,   -- risk-lock- + sha256(rule+trading_day+指标快照摘要)[:32]
                  rule                TEXT NOT NULL,      -- R1..R14
                  mode                TEXT NOT NULL CHECK (mode IN ('RESEARCH_ONLY','REDUCE_ONLY')),
                  metric_value        TEXT,               -- 触发时指标值（Decimal 字符串/JSON）
                  threshold           TEXT,
                  snapshot_ref        TEXT,               -- 行情/账户快照引用
                  risk_policy_version INTEGER NOT NULL,
                  trading_day         TEXT NOT NULL,
                  triggered_at        TEXT NOT NULL,
                  recovery            TEXT NOT NULL CHECK (recovery IN ('USER_ACKNOWLEDGE','NEXT_TRADING_DAY_RECHECK','EXPLICIT_RELEASE_RECHECK')),
                  status              TEXT NOT NULL CHECK (status IN ('ACTIVE','RELEASED')),
                  released_at         TEXT,
                  release_evidence    TEXT
                );
                CREATE INDEX IF NOT EXISTS ix_risk_lock_status ON risk_lock(status, triggered_at);
                CREATE TABLE IF NOT EXISTS risk_lock_trigger_seq (
                  rule        TEXT NOT NULL,
                  trading_day TEXT NOT NULL,
                  last_seq    INTEGER NOT NULL,
                  PRIMARY KEY (rule, trading_day)
                );
                CREATE TABLE IF NOT EXISTS risk_lock_events (
                  seq INTEGER PRIMARY KEY AUTOINCREMENT,
                  lock_id TEXT NOT NULL,
                  phase TEXT NOT NULL CHECK(phase IN ('TRIGGER','RELEASE')),
                  payload TEXT NOT NULL,
                  digest TEXT NOT NULL,
                  UNIQUE(lock_id,phase)
                );
                CREATE TRIGGER IF NOT EXISTS trg_risk_lock_events_no_update BEFORE UPDATE ON risk_lock_events
                BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END;
                CREATE TRIGGER IF NOT EXISTS trg_risk_lock_events_no_delete BEFORE DELETE ON risk_lock_events
                BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END;
                """
            )
            # Preserve historical lock fields. These rows have source occurrence
            # strings but no recorded clock attestation; migration never upgrades
            # them to a trusted transition or a historical global time order.
            db.execute("BEGIN IMMEDIATE")
            for row in db.execute("SELECT * FROM risk_lock ORDER BY triggered_at,lock_id").fetchall():
                self._append_phase(db, "TRIGGER", _row_to_dict(row), "LEGACY_TIME_UNCLASSIFIED")
                if row["status"] == STATUS_RELEASED:
                    self._append_phase(db, "RELEASE", _row_to_dict(row), "LEGACY_TIME_UNCLASSIFIED")
            db.commit()

    @staticmethod
    def _append_phase(db, phase, record, time_basis):
        from aq_next.contracts import digest
        from aq_next.persistence.event_facts import verified_payload
        body = dict(record)
        if phase == "TRIGGER":
            body.update(status=STATUS_ACTIVE, released_at=None, release_evidence=None)
        body.update(phase=phase, time_basis=time_basis)
        existing = db.execute("SELECT payload,digest FROM risk_lock_events WHERE lock_id=? AND phase=?", (record["lock_id"], phase)).fetchone()
        if existing is not None:
            original = verified_payload(existing[0], existing[1])
            if {k: v for k, v in original.items() if k != "time_basis"} != {k: v for k, v in body.items() if k != "time_basis"}:
                raise ValueError("SOURCE_FACTS_INVALID")
            return
        db.execute("INSERT INTO risk_lock_events(lock_id,phase,payload,digest) VALUES(?,?,?,?)",
                   (record["lock_id"], phase, json.dumps(body, sort_keys=True, separators=(",", ":")), digest(body)))

    @profile_store_sqlite_operation
    def event_facts(self, *, cursor=None, limit=100):
        from aq_next.persistence.event_facts import source_page, verified_payload
        if not self._has_table("risk_lock_events"):
            return {"rows": [], "cursor": {"seq": 0, "digest": None},
                    "head_seq": 0, "has_more": False}
        with self._lock, closing(self._connect_readonly()) as db:
            db.execute("BEGIN")
            maximum, count = db.execute("SELECT COALESCE(MAX(seq),0),COUNT(*) FROM risk_lock_events").fetchone()
            head = db.execute("SELECT seq FROM sqlite_sequence WHERE name='risk_lock_events'").fetchone()
            if maximum != count or (head and head[0] != maximum):
                raise ValueError("SOURCE_FACTS_INVALID")
            return source_page(db, "SELECT seq,digest,payload AS body FROM risk_lock_events", cursor=cursor, limit=limit,
                decode=lambda row: dict(seq=row[0], digest=row[1], body=verified_payload(row[2], row[1])))

    def _has_table(self, name: str) -> bool:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return False
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
            ).fetchone() is not None

    def _connect_readonly(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True,
                             timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """单写者短事务：写路径全部经实例 RLock + BEGIN IMMEDIATE。"""
        with self._profile_lease.commit_operation():
            self._profile_lease.assert_store_path(self.path)
            self._ensure_schema()
            with self._lock:
                db = self._connect()
                try:
                    db.execute("BEGIN IMMEDIATE")
                    yield db
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
                finally:
                    db.close()

    # ------------------------------------------------------------------
    # Opt-in safe15 sidecar.  These tables are created only by the explicit
    # trigger_with_safety_contract write path; ordinary construction/read never
    # upgrades an existing risk database.
    # ------------------------------------------------------------------

    @staticmethod
    def _ensure_safety_schema(db: sqlite3.Connection) -> None:
        db.execute(
            "CREATE TABLE IF NOT EXISTS risk_lock_safety_contracts ("
            "lock_id TEXT PRIMARY KEY REFERENCES risk_lock(lock_id),"
            "payload TEXT NOT NULL,digest TEXT NOT NULL)"
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS risk_lock_safety_observations ("
            "lock_id TEXT NOT NULL REFERENCES risk_lock(lock_id),ordinal INTEGER NOT NULL,"
            "previous_digest TEXT,payload TEXT NOT NULL,digest TEXT NOT NULL,"
            "PRIMARY KEY(lock_id,ordinal))"
        )
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS trg_risk_lock_safety_contracts_no_update "
            "BEFORE UPDATE ON risk_lock_safety_contracts "
            "BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END"
        )
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS trg_risk_lock_safety_contracts_no_delete "
            "BEFORE DELETE ON risk_lock_safety_contracts "
            "BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END"
        )
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS trg_risk_lock_safety_observations_no_update "
            "BEFORE UPDATE ON risk_lock_safety_observations "
            "BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END"
        )
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS trg_risk_lock_safety_observations_no_delete "
            "BEFORE DELETE ON risk_lock_safety_observations "
            "BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END"
        )
        expected = {
            "risk_lock_safety_contracts": ["lock_id", "payload", "digest"],
            "risk_lock_safety_observations": [
                "lock_id", "ordinal", "previous_digest", "payload", "digest"
            ],
        }
        for table, columns in expected.items():
            actual = [row[1] for row in db.execute(f"PRAGMA table_info({table})").fetchall()]
            if actual != columns:
                raise RiskLockStoreError("SAFETY_SCHEMA_INVALID", table)
        if not RiskLockStore._safety_tables_present(db):
            raise RiskLockStoreError("SAFETY_SCHEMA_INVALID")

    @staticmethod
    def _safety_tables_present(db: sqlite3.Connection) -> bool:
        tables = {
            row[0]
            for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        trigger_rows = db.execute(
            "SELECT name,sql FROM sqlite_master WHERE type='trigger'"
        ).fetchall()
        triggers = {row[0] for row in trigger_rows}
        required_tables = {
            "risk_lock_safety_contracts",
            "risk_lock_safety_observations",
        }
        required_triggers = {
            "trg_risk_lock_safety_contracts_no_update",
            "trg_risk_lock_safety_contracts_no_delete",
            "trg_risk_lock_safety_observations_no_update",
            "trg_risk_lock_safety_observations_no_delete",
        }
        if not required_tables.issubset(tables) or not required_triggers.issubset(triggers):
            return False
        trigger_sql = {row[0]: "".join((row[1] or "").upper().split()) for row in trigger_rows}
        protected = {
            'trg_risk_lock_safety_contracts_no_update': ('BEFOREUPDATEONRISK_LOCK_SAFETY_CONTRACTS',),
            'trg_risk_lock_safety_contracts_no_delete': ('BEFOREDELETEONRISK_LOCK_SAFETY_CONTRACTS',),
            'trg_risk_lock_safety_observations_no_update': ('BEFOREUPDATEONRISK_LOCK_SAFETY_OBSERVATIONS',),
            'trg_risk_lock_safety_observations_no_delete': ('BEFOREDELETEONRISK_LOCK_SAFETY_OBSERVATIONS',),
        }
        for name, markers in protected.items():
            sql = trigger_sql.get(name, '')
            if any(marker not in sql for marker in markers) or "RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY')" not in sql:
                return False
        expected_columns = {
            "risk_lock_safety_contracts": ["lock_id", "payload", "digest"],
            "risk_lock_safety_observations": [
                "lock_id", "ordinal", "previous_digest", "payload", "digest"
            ],
        }
        return all(
            [row[1] for row in db.execute(f"PRAGMA table_info({table})").fetchall()] == columns
            for table, columns in expected_columns.items()
        )

    @staticmethod
    def _verified_safety_contract(
        db: sqlite3.Connection, lock_id: str
    ) -> tuple[dict[str, Any], str]:
        if not RiskLockStore._safety_tables_present(db):
            raise RiskLockStoreError("SAFETY_CONTRACT_MISSING", lock_id)
        row = db.execute(
            "SELECT payload,digest FROM risk_lock_safety_contracts WHERE lock_id=?",
            (lock_id,),
        ).fetchone()
        if row is None:
            raise RiskLockStoreError("SAFETY_CONTRACT_MISSING", lock_id)
        try:
            value = json.loads(row[0])
            if (
                not isinstance(value, dict)
                or _safety_canonical_json(value) != row[0]
                or _safety_sha256_json(value) != row[1]
            ):
                raise SafetyContractError("SAFETY_CONTRACT_INVALID")
            checked = _validate_safety_contract(value)
        except (ValueError, TypeError, KeyError, SafetyContractError, json.JSONDecodeError):
            raise RiskLockStoreError("SAFETY_CONTRACT_INVALID", lock_id) from None
        return checked, row[1]

    @staticmethod
    def _verify_safe_lock_trigger(
        db: sqlite3.Connection,
        row: sqlite3.Row,
        contract: Mapping[str, Any],
    ) -> None:
        record = _row_to_dict(row)
        if (
            not record["lock_id"].startswith(SAFE_LOCK_PREFIX)
            or record["mode"] != MODE_REDUCE_ONLY
            or record["recovery"] != RECOVERY_EXPLICIT_RELEASE_RECHECK
            or record["risk_policy_version"] != contract["risk_policy_version"]
            or record["snapshot_ref"] != contract["trigger_input_digest"]
            or record["rule"] not in {"R1", "R2", "R11", "R12"}
        ):
            raise RiskLockStoreError("SAFETY_TRIGGER_EVENT_INVALID", record["lock_id"])
        from aq_next.execution.risk_safety_contract import threshold_specs

        try:
            spec = threshold_specs(contract["policy_snapshot"]).get(record["rule"])
        except SafetyContractError:
            raise RiskLockStoreError("SAFETY_TRIGGER_EVENT_INVALID", record["lock_id"]) from None
        if spec is None or record["threshold"] != spec["threshold"]:
            raise RiskLockStoreError("SAFETY_TRIGGER_EVENT_INVALID", record["lock_id"])
        event = db.execute(
            "SELECT payload,digest FROM risk_lock_events WHERE lock_id=? AND phase='TRIGGER'",
            (record["lock_id"],),
        ).fetchone()
        if event is None:
            raise RiskLockStoreError("SAFETY_TRIGGER_EVENT_INVALID", record["lock_id"])
        try:
            from aq_next.persistence.event_facts import verified_payload

            payload = verified_payload(event[0], event[1])
        except (ValueError, TypeError):
            raise RiskLockStoreError("SAFETY_TRIGGER_EVENT_INVALID", record["lock_id"]) from None
        expected = dict(record)
        expected.update(
            status=STATUS_ACTIVE,
            released_at=None,
            release_evidence=None,
            phase="TRIGGER",
            time_basis="TRUSTED_OBSERVATION",
        )
        if payload != expected:
            raise RiskLockStoreError("SAFETY_TRIGGER_EVENT_INVALID", record["lock_id"])

    @staticmethod
    def _verified_safe_trigger_time(
        db: sqlite3.Connection,
        row: sqlite3.Row,
        contract: Mapping[str, Any],
    ) -> datetime:
        """Return the trigger lower bound only after verifying the immutable event."""
        RiskLockStore._verify_safe_lock_trigger(db, row, contract)
        try:
            return _safety_parse_instant(
                row["triggered_at"], "SAFETY_TRIGGER_EVENT_INVALID"
            )
        except SafetyContractError:
            raise RiskLockStoreError(
                "SAFETY_TRIGGER_EVENT_INVALID", row["lock_id"]
            ) from None

    @staticmethod
    def _verified_safety_observations(
        db: sqlite3.Connection, lock_id: str
    ) -> tuple[list[dict[str, Any]], str | None]:
        if not RiskLockStore._safety_tables_present(db):
            raise RiskLockStoreError("SAFETY_CONTRACT_MISSING", lock_id)
        rows = db.execute(
            "SELECT ordinal,previous_digest,payload,digest "
            "FROM risk_lock_safety_observations WHERE lock_id=? ORDER BY ordinal",
            (lock_id,),
        ).fetchall()
        expected_ordinal = 1
        previous: str | None = None
        observations: list[dict[str, Any]] = []
        for row in rows:
            ordinal, previous_digest, payload, stored_digest = row
            if ordinal != expected_ordinal or previous_digest != previous:
                raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id)
            try:
                body = json.loads(payload)
                if not isinstance(body, dict) or _safety_canonical_json(body) != payload:
                    raise SafetyContractError("SAFETY_CHAIN_INVALID")
                calculated = _safety_sha256_json(
                    {
                        "lock_id": lock_id,
                        "ordinal": ordinal,
                        "previous_digest": previous_digest,
                        "observation": body,
                    }
                )
            except (ValueError, TypeError, KeyError, SafetyContractError, json.JSONDecodeError):
                raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id) from None
            if calculated != stored_digest:
                raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id)
            observations.append(body)
            previous = stored_digest
            expected_ordinal += 1
        return observations, previous

    @staticmethod
    def _current_policy_locked(
        db: sqlite3.Connection, account_id: str
    ) -> tuple[dict[str, Any], int]:
        from aq_next.execution.risk_policy_store import (
            _IMPLICIT_INITIAL_VERSION,
            _view_of,
        )
        from aq_next.execution.risk_safety_contract import validate_policy_snapshot

        row = db.execute(
            "SELECT policy_json,risk_policy_version FROM risk_policy_store WHERE account_id=?",
            (account_id,),
        ).fetchone()
        if row is None:
            return _view_of({}), _IMPLICIT_INITIAL_VERSION
        try:
            stored = json.loads(row[0])
        except (ValueError, TypeError):
            raise RiskLockStoreError("SAFETY_POLICY_INVALID", account_id) from None
        if not isinstance(stored, dict):
            raise RiskLockStoreError("SAFETY_POLICY_INVALID", account_id)
        if type(row[1]) is not int or row[1] < 1:
            raise RiskLockStoreError("SAFETY_POLICY_INVALID", account_id)
        try:
            policy = validate_policy_snapshot(_view_of(stored))
        except SafetyContractError:
            raise RiskLockStoreError("SAFETY_POLICY_INVALID", account_id) from None
        return policy, row[1]

    @staticmethod
    def _verified_safe_history(
        db: sqlite3.Connection,
        lock_id: str,
        contract: Mapping[str, Any],
        triggered_at: datetime,
    ) -> tuple[list[dict[str, Any]], str | None]:
        observations, head = RiskLockStore._verified_safety_observations(db, lock_id)
        validated: list[dict[str, Any]] = []
        prior_safe: dict[str, Any] | None = None
        for observation in observations:
            if observation.get("kind") == "RESET":
                try:
                    _validate_safety_reset(observation, contract, lock_id)
                except SafetyContractError:
                    raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id) from None
                validated.append({"kind": "RESET", "observation": observation})
                continue
            try:
                # Historical rows are independently rechecked against the full
                # snapshot they recorded.  Current-policy binding is enforced at
                # append/release time; later user edits never rewrite this history.
                snapshot = observation.get("policy_snapshot")
                version = observation.get("risk_policy_version")
                checked = _validate_safe_observation(
                    observation,
                    contract,
                    current_policy=snapshot,
                    current_policy_version=version,
                )
            except (SafetyContractError, TypeError, ValueError, KeyError):
                raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id) from None
            if checked["lower"] < triggered_at:
                raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id)
            if prior_safe is not None:
                prev = prior_safe
                curr = checked
                if Decimal(curr["observation"]["high_water_mark"]) < Decimal(
                    prev["observation"]["high_water_mark"]
                ):
                    raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id)
                same_epoch_origin = (
                    prev["fingerprint"]["boot_epoch"] == curr["fingerprint"]["boot_epoch"]
                    and prev["origin"] == curr["origin"]
                )
                if same_epoch_origin and (
                    curr["lower"] < prev["lower"] or curr["upper"] < prev["upper"]
                ):
                    raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id)
            validated.append(checked)
            prior_safe = checked
        return validated, head

    @staticmethod
    def _streak_from_history(
        validated: Sequence[Mapping[str, Any]],
    ) -> list[dict[str, Any]]:
        streak: list[dict[str, Any]] = []
        for item in validated:
            if item.get("kind") == "RESET":
                streak = []
                continue
            current = dict(item)
            if not streak:
                streak = [current]
                continue
            previous = streak[-1]
            if (
                not _safety_same_streak(previous, current)
                or not _safety_transition_is_contiguous(previous, current)
            ):
                streak = [current]
            else:
                streak.append(current)
        return streak

    # ------------------------------------------------------------------
    # 触发与查询
    # ------------------------------------------------------------------

    @profile_store_sqlite_commit
    def trigger_with_safety_contract(
        self,
        *,
        safety_contract: Mapping[str, Any],
        rule: str,
        trading_day: str,
        mode: str = MODE_REDUCE_ONLY,
        risk_policy_version: int,
        metric_value: str | None = None,
        threshold: str | None = None,
        snapshot_ref: str | None = None,
        metric_digest_material: str | None = None,
        triggered_at: str | None = None,
        recovery: str = RECOVERY_EXPLICIT_RELEASE_RECHECK,
        time_basis: str = "TRUSTED_OBSERVATION",
    ) -> dict[str, Any]:
        """Atomically create the opt-in safe15 REDUCE_ONLY lock and sidecar."""
        _check_rule(rule)
        _check_trading_day(trading_day)
        if rule not in {"R1", "R2", "R11", "R12"}:
            raise RiskLockStoreError("SAFETY_TRIGGER_RULE_INVALID", rule)
        if mode != MODE_REDUCE_ONLY or recovery != RECOVERY_EXPLICIT_RELEASE_RECHECK:
            raise RiskLockStoreError("SAFETY_TRIGGER_INVALID")
        if type(risk_policy_version) is not int or risk_policy_version < 1:
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "risk_policy_version")
        try:
            contract = _validate_safety_contract(dict(safety_contract))
        except (SafetyContractError, TypeError, ValueError):
            raise RiskLockStoreError("SAFETY_CONTRACT_INVALID") from None
        if contract["risk_policy_version"] != risk_policy_version:
            raise RiskLockStoreError("SAFETY_CONTRACT_INVALID")
        if contract["trigger_input_digest"] != snapshot_ref:
            raise RiskLockStoreError("SAFETY_TRIGGER_INPUT_MISMATCH")
        if not isinstance(metric_value, str) or not isinstance(threshold, str):
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "metric_value")
        stamp = _as_iso_stamp(triggered_at if triggered_at is not None else self._clock())
        try:
            _safety_require_decimal(metric_value, "SAFETY_TRIGGER_INVALID")
            _safety_parse_instant(stamp, "SAFETY_TRIGGER_INVALID")
        except SafetyContractError:
            raise RiskLockStoreError("SAFETY_TRIGGER_INVALID") from None
        if time_basis != "TRUSTED_OBSERVATION":
            raise RiskLockStoreError("SAFETY_TRIGGER_INVALID", "time_basis")
        if metric_digest_material is not None and not isinstance(metric_digest_material, str):
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "metric_digest_material")
        _check_text(stamp, "triggered_at")
        with self._transaction() as db:
            # The contract must describe the current durable RiskPolicyStore row,
            # not a caller-selected policy snapshot or an implicit default.
            current_policy, current_version = self._current_policy_locked(db, contract["account_id"])
            if (
                current_version != risk_policy_version
                or _safety_canonical_json(current_policy) != _safety_canonical_json(contract["policy_snapshot"])
                or _safety_sha256_json(current_policy) != contract["risk_policy_digest"]
            ):
                raise RiskLockStoreError("SAFETY_POLICY_STALE")
            from aq_next.execution.risk_safety_contract import threshold_specs

            try:
                spec = threshold_specs(contract["policy_snapshot"]).get(rule)
            except SafetyContractError:
                raise RiskLockStoreError("SAFETY_CONTRACT_INVALID") from None
            if spec is None or threshold != spec["threshold"]:
                raise RiskLockStoreError("SAFETY_TRIGGER_THRESHOLD_INVALID")

            existing = db.execute(
                "SELECT * FROM risk_lock WHERE rule=? AND trading_day=? AND status=?",
                (rule, trading_day, STATUS_ACTIVE),
            ).fetchone()
            if existing is not None:
                existing_row = _row_to_dict(existing)
                if existing_row["lock_id"].startswith(SAFE_LOCK_PREFIX):
                    stored_contract, _ = self._verified_safety_contract(db, existing_row["lock_id"])
                    self._verify_safe_lock_trigger(db, existing, stored_contract)
                    if _safety_canonical_json(stored_contract) != _safety_canonical_json(contract):
                        raise RiskLockStoreError("SAFETY_TRIGGER_CONFLICT", existing_row["lock_id"])
                return {"created": False, **existing_row}

            # DDL is intentionally part of this explicit transaction only.
            self._ensure_safety_schema(db)
            contract_digest = _safety_sha256_json(contract)
            extra = "|".join(
                part for part in (metric_digest_material or "", contract_digest) if part
            )
            material_digest = self._lock_digest(
                rule=rule,
                trading_day=trading_day,
                metric_value=metric_value,
                threshold=threshold,
                snapshot_ref=snapshot_ref,
                extra=extra,
            )
            base_lock_id = f"{SAFE_LOCK_PREFIX}{material_digest[:_LOCK_ID_DIGEST_LEN]}"
            seq = db.execute(
                "SELECT last_seq FROM risk_lock_trigger_seq WHERE rule=? AND trading_day=?",
                (rule, trading_day),
            ).fetchone()
            next_seq = (seq[0] if seq is not None else 0) + 1
            lock_id = base_lock_id
            if seq is not None or self._lock_id_exists(db, base_lock_id):
                lock_id = f"{base_lock_id}-{next_seq}"
            db.execute(
                "INSERT INTO risk_lock_trigger_seq(rule,trading_day,last_seq) VALUES(?,?,?) "
                "ON CONFLICT(rule,trading_day) DO UPDATE SET last_seq=excluded.last_seq",
                (rule, trading_day, next_seq),
            )
            db.execute(
                "INSERT INTO risk_lock(lock_id,rule,mode,metric_value,threshold,snapshot_ref,"
                "risk_policy_version,trading_day,triggered_at,recovery,status,released_at,release_evidence) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    lock_id,
                    rule,
                    MODE_REDUCE_ONLY,
                    metric_value,
                    threshold,
                    snapshot_ref,
                    risk_policy_version,
                    trading_day,
                    stamp,
                    RECOVERY_EXPLICIT_RELEASE_RECHECK,
                    STATUS_ACTIVE,
                    None,
                    None,
                ),
            )
            db.execute(
                "INSERT INTO risk_lock_safety_contracts(lock_id,payload,digest) VALUES(?,?,?)",
                (lock_id, _safety_canonical_json(contract), contract_digest),
            )
            self._append_phase(
                db,
                "TRIGGER",
                _row_to_dict(db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()),
                time_basis,
            )
            created_row = _row_to_dict(
                db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()
            )
        return {"created": True, **created_row}

    @profile_store_sqlite_commit
    def record_safety_observation(
        self,
        lock_id: str,
        observation: Mapping[str, Any],
        expected_head: str | None,
    ) -> dict[str, Any]:
        """Append a typed SAFE/RESET fact with compare-and-swap proof head."""
        if not isinstance(lock_id, str) or not lock_id.startswith(SAFE_LOCK_PREFIX):
            raise RiskLockStoreError("SAFETY_LOCK_REQUIRED")
        if expected_head is not None and (not isinstance(expected_head, str) or len(expected_head) != 64 or any(ch not in "0123456789abcdef" for ch in expected_head)):
            raise RiskLockStoreError("SAFETY_HEAD_INVALID")
        with self._transaction() as db:
            lock = db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()
            if lock is None:
                raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
            contract, contract_digest = self._verified_safety_contract(db, lock_id)
            triggered_at = self._verified_safe_trigger_time(db, lock, contract)
            if lock["mode"] != MODE_REDUCE_ONLY or lock["recovery"] != RECOVERY_EXPLICIT_RELEASE_RECHECK:
                raise RiskLockStoreError("SAFETY_LOCK_INVALID", lock_id)
            if lock["status"] != STATUS_ACTIVE:
                raise RiskLockStoreError("SAFETY_LOCK_NOT_ACTIVE", lock_id)
            observations, head = self._verified_safety_observations(db, lock_id)
            if head != expected_head:
                raise RiskLockStoreError("SAFETY_HEAD_CONFLICT", lock_id)
            if not isinstance(observation, Mapping):
                raise RiskLockStoreError("SAFETY_OBSERVATION_INVALID")
            body = dict(observation)
            if body.get("kind") == "RESET":
                try:
                    _validate_safety_reset(body, contract, lock_id)
                except SafetyContractError:
                    raise RiskLockStoreError("SAFETY_RESET_INVALID", lock_id) from None
            elif body.get("kind") == "SAFE_OBSERVATION":
                current_policy, current_version = self._current_policy_locked(db, contract["account_id"])
                try:
                    checked = _validate_safe_observation(
                        body,
                        contract,
                        current_policy=current_policy,
                        current_policy_version=current_version,
                    )
                except SafetyContractError as exc:
                    raise RiskLockStoreError(exc.code, lock_id) from None
                # A same-origin/same-boot timestamp rollback cannot be made a new
                # safe streak.  Record RESET first, then collect a fresh interval.
                last_safe = next(
                    (row for row in reversed(observations) if row.get("kind") == "SAFE_OBSERVATION"),
                    None,
                )
                if last_safe is not None and Decimal(body["high_water_mark"]) < Decimal(last_safe["high_water_mark"]):
                    raise RiskLockStoreError("SAFETY_HIGH_WATER_MARK_REGRESSION", lock_id)
                if last_safe is not None:
                    prev_checked = _validate_safe_observation(
                        last_safe,
                        contract,
                        current_policy=last_safe["policy_snapshot"],
                        current_policy_version=last_safe["risk_policy_version"],
                    )
                    same_clock = (
                        last_safe["boot_epoch"] == body["boot_epoch"]
                        and last_safe["clock"]["origin"] == body["clock"]["origin"]
                    )
                    if same_clock and (
                        checked["lower"] < prev_checked["lower"]
                        or checked["upper"] < prev_checked["upper"]
                    ):
                        raise RiskLockStoreError("SAFETY_CLOCK_REGRESSION", lock_id)
                if checked["lower"] < triggered_at:
                    raise RiskLockStoreError("SAFETY_OBSERVATION_PRE_TRIGGER", lock_id)
            else:
                raise RiskLockStoreError("SAFETY_OBSERVATION_INVALID", lock_id)
            ordinal = len(observations) + 1
            payload = _safety_canonical_json(body)
            digest = _safety_sha256_json(
                {
                    "lock_id": lock_id,
                    "ordinal": ordinal,
                    "previous_digest": head,
                    "observation": body,
                }
            )
            db.execute(
                "INSERT INTO risk_lock_safety_observations(lock_id,ordinal,previous_digest,payload,digest) "
                "VALUES(?,?,?,?,?)",
                (lock_id, ordinal, head, payload, digest),
            )
        return {
            "recorded": True,
            "lock_id": lock_id,
            "ordinal": ordinal,
            "head": digest,
            "contract_digest": contract_digest,
        }

    @profile_store_sqlite_operation
    def safety_recovery_status(self, lock_id: str) -> dict[str, Any]:
        """Read-only validation and conservative qualification of the current streak."""
        if not isinstance(lock_id, str) or not lock_id.startswith(SAFE_LOCK_PREFIX):
            raise RiskLockStoreError("SAFETY_LOCK_REQUIRED")
        if not self._has_table("risk_lock"):
            raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            lock = db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()
            if lock is None:
                raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
            contract, contract_digest = self._verified_safety_contract(db, lock_id)
            triggered_at = self._verified_safe_trigger_time(db, lock, contract)
            if lock["mode"] != MODE_REDUCE_ONLY or lock["recovery"] != RECOVERY_EXPLICIT_RELEASE_RECHECK:
                raise RiskLockStoreError("SAFETY_LOCK_INVALID", lock_id)
            if lock["status"] == STATUS_RELEASED:
                try:
                    receipt = json.loads(lock["release_evidence"])
                    self._verify_safety_release_receipt(db, lock_id, contract, contract_digest, receipt)
                except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                    raise RiskLockStoreError("SAFETY_RELEASE_RECEIPT_INVALID", lock_id) from None
            current_policy, current_version = self._current_policy_locked(db, contract["account_id"])
            validated, head = self._verified_safe_history(
                db, lock_id, contract, triggered_at
            )
            streak = self._streak_from_history(validated)
            latest_matches_current = bool(
                streak
                and streak[-1]["observation"]["risk_policy_version"] == current_version
                and streak[-1]["observation"]["risk_policy_digest"] == _safety_sha256_json(current_policy)
                and (current_policy.get("recovery_contract") or {}).get("enabled") is True
            )
            if not latest_matches_current:
                streak = []
            if lock["status"] == STATUS_RELEASED and not streak:
                # Release remains an immutable historical fact even if the
                # current policy later changes; callers still get proof metadata.
                pass
            first = streak[0] if streak else None
            last = streak[-1] if streak else None
            elapsed = (
                (last["lower"] - first["upper"]).total_seconds()
                if first is not None and last is not None
                else 0.0
            )
            qualified = bool(first is not None and last is not None and _safety_qualifies_streak(first, last))
            return {
                "lock_id": lock_id,
                "contract_id": SAFE15_CONTRACT_ID,
                "contract_digest": contract_digest,
                "status": lock["status"],
                "proof_head": head,
                "sample_count": len(streak),
                "first_upper": first["observation"]["clock"]["upper"] if first else None,
                "last_lower": last["observation"]["clock"]["lower"] if last else None,
                "elapsed_seconds": max(0.0, elapsed),
                "qualified": qualified,
            }

    @profile_store_sqlite_commit
    def release_after_safety_window(
        self,
        lock_id: str,
        expected_head: str | None,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Atomically recheck a fresh commit observation and release once."""
        if not isinstance(lock_id, str) or not lock_id.startswith(SAFE_LOCK_PREFIX):
            raise RiskLockStoreError("SAFETY_LOCK_REQUIRED")
        if expected_head is not None and (not isinstance(expected_head, str) or len(expected_head) != 64 or any(ch not in "0123456789abcdef" for ch in expected_head)):
            raise RiskLockStoreError("SAFETY_HEAD_INVALID")
        if not isinstance(evidence, Mapping) or set(evidence) != {
            "kind", "proof_head", "observation", "input_digest", "risk_policy_version",
            "risk_policy_digest", "configuration_digest", "ledger_version",
        }:
            raise RiskLockStoreError("SAFETY_RELEASE_EVIDENCE_INVALID")
        body = dict(evidence)
        if body.get("kind") != "SAFE_RELEASE" or body.get("proof_head") != expected_head:
            raise RiskLockStoreError("SAFETY_RELEASE_EVIDENCE_INVALID")
        with self._transaction() as db:
            lock = db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()
            if lock is None:
                raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
            contract, contract_digest = self._verified_safety_contract(db, lock_id)
            triggered_at = self._verified_safe_trigger_time(db, lock, contract)
            if lock["mode"] != MODE_REDUCE_ONLY or lock["recovery"] != RECOVERY_EXPLICIT_RELEASE_RECHECK:
                raise RiskLockStoreError("SAFETY_LOCK_INVALID", lock_id)
            if lock["status"] == STATUS_RELEASED:
                # A response-lost replay returns the original, fully verified
                # receipt and never adds a second RELEASE event.
                prior = lock["release_evidence"]
                try:
                    prior_body = json.loads(prior)
                    if not isinstance(prior_body, dict) or _safety_canonical_json(prior_body) != prior:
                        raise ValueError
                    self._verify_safety_release_receipt(db, lock_id, contract, contract_digest, prior_body)
                except (ValueError, TypeError, KeyError):
                    raise RiskLockStoreError("SAFETY_RELEASE_RECEIPT_INVALID", lock_id) from None
                return {"released": False, **_row_to_dict(lock), "safety_release": prior_body}
            if lock["status"] != STATUS_ACTIVE:
                raise RiskLockStoreError("SAFETY_LOCK_NOT_ACTIVE", lock_id)
            observations, head = self._verified_safety_observations(db, lock_id)
            if head != expected_head:
                raise RiskLockStoreError("SAFETY_HEAD_CONFLICT", lock_id)
            current_policy, current_version = self._current_policy_locked(db, contract["account_id"])
            validated, checked_head = self._verified_safe_history(
                db, lock_id, contract, triggered_at
            )
            if checked_head != head:
                raise RiskLockStoreError("SAFETY_CHAIN_INVALID", lock_id)
            streak = self._streak_from_history(validated)
            if not streak or not _safety_qualifies_streak(streak[0], streak[-1]):
                raise RiskLockStoreError("SAFETY_WINDOW_NOT_QUALIFIED", lock_id)
            commit_observation = body["observation"]
            try:
                commit = _validate_safe_observation(
                    commit_observation,
                    contract,
                    current_policy=current_policy,
                    current_policy_version=current_version,
                )
            except SafetyContractError as exc:
                raise RiskLockStoreError(exc.code, lock_id) from None
            if commit["lower"] < triggered_at:
                raise RiskLockStoreError(
                    "SAFETY_COMMIT_OBSERVATION_PRE_TRIGGER", lock_id
                )
            last = streak[-1]
            if (
                not _safety_same_streak(last, commit)
                or not _safety_transition_is_contiguous(last, commit)
                or commit["lower"] < last["lower"]
                or commit["upper"] < last["upper"]
                or not _safety_qualifies_streak(streak[0], commit)
            ):
                raise RiskLockStoreError("SAFETY_COMMIT_OBSERVATION_INVALID", lock_id)
            if (
                body.get("input_digest") != commit_observation["input_digest"]
                or body.get("risk_policy_version") != commit_observation["risk_policy_version"]
                or body.get("risk_policy_digest") != commit_observation["risk_policy_digest"]
                or body.get("configuration_digest") != commit_observation["configuration_digest"]
                or body.get("ledger_version") != commit_observation["ledger_version"]
            ):
                raise RiskLockStoreError("SAFETY_RELEASE_EVIDENCE_INVALID", lock_id)
            if body["risk_policy_version"] != current_version or body["risk_policy_digest"] != _safety_sha256_json(current_policy):
                raise RiskLockStoreError("SAFETY_POLICY_STALE", lock_id)
            release_stamp = commit_observation["clock"]["upper"]
            try:
                if _safety_parse_instant(
                    release_stamp, "SAFETY_COMMIT_OBSERVATION_INVALID"
                ) < triggered_at:
                    raise RiskLockStoreError(
                        "SAFETY_COMMIT_OBSERVATION_PRE_TRIGGER", lock_id
                    )
            except SafetyContractError:
                raise RiskLockStoreError(
                    "SAFETY_COMMIT_OBSERVATION_INVALID", lock_id
                ) from None
            receipt = {
                "contract_id": SAFE15_CONTRACT_ID,
                "contract_digest": contract_digest,
                "lock_id": lock_id,
                "proof_head": head,
                "started_at": streak[0]["observation"]["clock"]["upper"],
                "qualified_through": streak[-1]["observation"]["clock"]["lower"],
                "released_at": release_stamp,
                "sample_count": len(streak),
                "commit_observation": commit_observation,
                "commit_observation_digest": _safety_sha256_json(commit_observation),
                "input_digest": commit_observation["input_digest"],
                "risk_policy_version": current_version,
                "risk_policy_digest": _safety_sha256_json(current_policy),
                "configuration_digest": commit_observation["configuration_digest"],
                "ledger_version": commit_observation["ledger_version"],
                "released_by": "SYSTEM_RECOVERY",
            }
            release_json = _safety_canonical_json(receipt)
            db.execute(
                "UPDATE risk_lock SET status=?,released_at=?,release_evidence=? WHERE lock_id=? AND status=?",
                (STATUS_RELEASED, release_stamp, release_json, lock_id, STATUS_ACTIVE),
            )
            current = {
                **_row_to_dict(lock),
                "status": STATUS_RELEASED,
                "released_at": release_stamp,
                "release_evidence": release_json,
            }
            self._append_phase(db, "RELEASE", current, "TRUSTED_OBSERVATION")
        return {"released": True, **current, "safety_release": receipt}

    @staticmethod
    def _verify_safety_release_receipt(
        db: sqlite3.Connection,
        lock_id: str,
        contract: Mapping[str, Any],
        contract_digest: str,
        receipt: Mapping[str, Any],
    ) -> None:
        required = {
            "contract_id", "contract_digest", "lock_id", "proof_head", "started_at",
            "qualified_through", "released_at", "sample_count", "commit_observation",
            "commit_observation_digest",
            "input_digest", "risk_policy_version", "risk_policy_digest", "configuration_digest",
            "ledger_version", "released_by",
        }
        if (
            set(receipt) != required
            or receipt.get("contract_id") != SAFE15_CONTRACT_ID
            or receipt.get("contract_digest") != contract_digest
            or receipt.get("lock_id") != lock_id
            or receipt.get("released_by") != "SYSTEM_RECOVERY"
        ):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        lock_row = db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()
        if lock_row is None:
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        lock_record = _row_to_dict(lock_row)
        try:
            triggered_at = RiskLockStore._verified_safe_trigger_time(
                db, lock_row, contract
            )
            receipt_released_at = _safety_parse_instant(
                receipt.get("released_at"), "SAFETY_RELEASE_RECEIPT_INVALID"
            )
        except (RiskLockStoreError, SafetyContractError):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID") from None
        if receipt_released_at < triggered_at:
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        if (
            lock_record["status"] != STATUS_RELEASED
            or lock_record["released_at"] != receipt.get("released_at")
            or lock_record["release_evidence"] != _safety_canonical_json(dict(receipt))
        ):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        event = db.execute(
            "SELECT payload,digest FROM risk_lock_events WHERE lock_id=? AND phase='RELEASE'",
            (lock_id,),
        ).fetchone()
        if event is None:
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        try:
            from aq_next.persistence.event_facts import verified_payload

            event_payload = verified_payload(event[0], event[1])
        except (ValueError, TypeError):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID") from None
        expected_event = dict(lock_record)
        expected_event.update(phase="RELEASE", time_basis="TRUSTED_OBSERVATION")
        if event_payload != expected_event:
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        validated, head = RiskLockStore._verified_safe_history(
            db, lock_id, contract, triggered_at
        )
        streak = RiskLockStore._streak_from_history(validated)
        if (
            head != receipt.get("proof_head")
            or not streak
            or not _safety_qualifies_streak(streak[0], streak[-1])
            or receipt.get("sample_count") != len(streak)
            or receipt.get("started_at") != streak[0]["observation"]["clock"]["upper"]
            or receipt.get("qualified_through") != streak[-1]["observation"]["clock"]["lower"]
        ):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        commit_observation = receipt.get("commit_observation")
        try:
            commit = _validate_safe_observation(
                commit_observation,
                contract,
                current_policy=commit_observation.get("policy_snapshot"),
                current_policy_version=commit_observation.get("risk_policy_version"),
            )
        except (AttributeError, SafetyContractError):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID") from None
        if commit["lower"] < triggered_at:
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        latest = streak[-1]
        if (
            not _safety_same_streak(latest, commit)
            or not _safety_transition_is_contiguous(latest, commit)
            or commit["lower"] < latest["lower"]
            or commit["upper"] < latest["upper"]
            or not _safety_qualifies_streak(streak[0], commit)
            or receipt.get("commit_observation_digest") != _safety_sha256_json(commit_observation)
            or receipt.get("released_at") != commit_observation["clock"]["upper"]
            or receipt.get("input_digest") != commit_observation["input_digest"]
            or receipt.get("risk_policy_version") != commit_observation["risk_policy_version"]
            or receipt.get("risk_policy_digest") != commit_observation["risk_policy_digest"]
            or receipt.get("configuration_digest") != commit_observation["configuration_digest"]
            or receipt.get("ledger_version") != commit_observation["ledger_version"]
        ):
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        for key in ("commit_observation_digest", "input_digest", "risk_policy_digest", "configuration_digest"):
            if not isinstance(receipt.get(key), str) or len(receipt[key]) != 64 or any(ch not in "0123456789abcdef" for ch in receipt[key]):
                raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")
        if type(receipt.get("risk_policy_version")) is not int or type(receipt.get("ledger_version")) is not int:
            raise ValueError("SAFETY_RELEASE_RECEIPT_INVALID")

    @profile_store_sqlite_commit
    def trigger(
        self,
        *,
        rule: str,
        trading_day: str,
        mode: str,
        risk_policy_version: int,
        metric_value: str | None = None,
        threshold: str | None = None,
        snapshot_ref: str | None = None,
        recovery: str = RECOVERY_NEXT_TRADING_DAY_RECHECK,
        metric_digest_material: str | None = None,
        triggered_at: str | None = None,
        time_basis: str = "PROCESS_RECORD",
    ) -> dict[str, Any]:
        """记录一次锁触发；同 (rule, trading_day) 已有 ACTIVE → 返回既有行。

        幂等语义（gate 并发重入安全）：两个线程同时触发同规则同日时，
        只有其一 INSERT 成功，另一线程捕获完整性错误后回读既有 ACTIVE 行，
        不产生重复行、不重复报事件依据（RISK_LOCK_TRIGGERED 只在新建行时
        由调用方发布，本方法用 created 标志表达）。
        recovery 缺省 NEXT_TRADING_DAY_RECHECK（沉默裁定 8：R2/R11 用户未
        选择恢复方式时的触发时取值）。
        """
        _check_rule(rule)
        _check_trading_day(trading_day)
        _check_mode(mode)
        if not isinstance(risk_policy_version, int) or isinstance(
            risk_policy_version, bool
        ) or risk_policy_version < 1:
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "risk_policy_version")
        if recovery not in _RECOVERIES:
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "recovery")
        for name, value in (
            ("metric_value", metric_value),
            ("threshold", threshold),
            ("snapshot_ref", snapshot_ref),
        ):
            if value is not None and not isinstance(value, str):
                raise RiskLockStoreError("LOCK_FIELD_INVALID", name)
        stamp = _as_iso_stamp(
            triggered_at if triggered_at is not None else self._clock()
        )
        _check_text(stamp, "triggered_at")

        digest = self._lock_digest(
            rule=rule,
            trading_day=trading_day,
            metric_value=metric_value,
            threshold=threshold,
            snapshot_ref=snapshot_ref,
            extra=metric_digest_material,
        )

        with self._transaction() as db:
            # ACTIVE 唯一性（应用层保证）：触发前先查同 (rule, trading_day)。
            existing = db.execute(
                "SELECT * FROM risk_lock"
                " WHERE rule=? AND trading_day=? AND status=?",
                (rule, trading_day, STATUS_ACTIVE),
            ).fetchone()
            if existing is not None:
                return {"created": False, **_row_to_dict(existing)}

            # 触发序号：同 digest 撞已有 lock_id（同规则同日重复触发）时
            # 追加 -<seq>（(rule, trading_day) 单调递增），防主键冲突吞掉
            # 「第二次触发」审计（fix SEC-4）。
            base_lock_id = f"risk-lock-{digest[:_LOCK_ID_DIGEST_LEN]}"
            seq = db.execute(
                "SELECT last_seq FROM risk_lock_trigger_seq WHERE rule=? AND trading_day=?",
                (rule, trading_day),
            ).fetchone()
            next_seq = (seq[0] if seq is not None else 0) + 1
            lock_id = base_lock_id
            if seq is not None or self._lock_id_exists(db, base_lock_id):
                lock_id = f"{base_lock_id}-{next_seq}"
            db.execute(
                "INSERT INTO risk_lock_trigger_seq(rule, trading_day, last_seq)"
                " VALUES(?, ?, ?)"
                " ON CONFLICT(rule, trading_day)"
                " DO UPDATE SET last_seq=excluded.last_seq",
                (rule, trading_day, next_seq),
            )
            db.execute(
                "INSERT INTO risk_lock("
                " lock_id, rule, mode, metric_value, threshold, snapshot_ref,"
                " risk_policy_version, trading_day, triggered_at, recovery,"
                " status, released_at, release_evidence)"
                " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)",
                (
                    lock_id,
                    rule,
                    mode,
                    metric_value,
                    threshold,
                    snapshot_ref,
                    risk_policy_version,
                    trading_day,
                    stamp,
                    recovery,
                    STATUS_ACTIVE,
                ),
            )
            self._append_phase(db, "TRIGGER", _row_to_dict(db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()), time_basis)
        row = self.get(lock_id)
        assert row is not None  # 刚插入的行必然可读
        return {"created": True, **row}

    @staticmethod
    def _lock_id_exists(db: sqlite3.Connection, lock_id: str) -> bool:
        return (
            db.execute(
                "SELECT 1 FROM risk_lock WHERE lock_id=?", (lock_id,)
            ).fetchone()
            is not None
        )

    @staticmethod
    def _lock_digest(
        *,
        rule: str,
        trading_day: str,
        metric_value: str | None,
        threshold: str | None,
        snapshot_ref: str | None,
        extra: str | None,
    ) -> str:
        """确定性摘要 = sha256(rule + trading_day + 指标快照摘要)。

        指标快照摘要由 metric_value/threshold/snapshot_ref 与可选
        extra（调用方提供的补充材料，如净值明细 JSON）稳定序列化而成。
        """
        parts = [rule, trading_day, metric_value or "", threshold or "",
                 snapshot_ref or "", extra or ""]
        material = "|".join(parts)
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    @profile_store_sqlite_operation
    def active(self) -> list[dict[str, Any]]:
        """当前 ACTIVE 锁数组（按触发时间升序）；重启后由装配层调用即
        「全表 ACTIVE 行原样生效」（A2），本方法不做任何状态迁移。"""
        if not self._has_table("risk_lock"):
            return []
        with closing(self._connect_readonly()) as db:
            rows = db.execute(
                "SELECT * FROM risk_lock WHERE status=? ORDER BY triggered_at, lock_id",
                (STATUS_ACTIVE,),
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    @profile_store_sqlite_operation
    def get(self, lock_id: str) -> dict[str, Any] | None:
        """按 lock_id 读取单条锁记录；不存在返回 None。"""
        if not isinstance(lock_id, str) or not lock_id:
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "lock_id")
        if not self._has_table("risk_lock"):
            return None
        with closing(self._connect_readonly()) as db:
            row = db.execute(
                "SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)
            ).fetchone()
        return None if row is None else _row_to_dict(row)

    @profile_store_sqlite_operation
    def history(self, *, limit: int = 50) -> list[dict[str, Any]]:
        """触发历史（含已释放），按触发时间倒序；B15 既有承诺提示与 UI
        三层状态展示的数据源之一。"""
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "limit")
        if not self._has_table("risk_lock"):
            return []
        with closing(self._connect_readonly()) as db:
            rows = db.execute(
                "SELECT * FROM risk_lock ORDER BY triggered_at DESC, lock_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [_row_to_dict(row) for row in rows]

    # ------------------------------------------------------------------
    # 幂等恢复动作（acknowledge / release）
    # ------------------------------------------------------------------

    @profile_store_sqlite_operation
    def acknowledge(
        self, *, lock_id: str, note: str | None = None, acknowledged_at: str | None = None
    ) -> dict[str, Any]:
        """确认知晓（不解除任何限制），幂等：重复 acknowledge 同一锁返回
        首次结果，不产生重复事件依据（事件发布由调用方按 returned
        acknowledged 标志决定，重复调用返回 acknowledged=False）。

        注意：acknowledge 不修改锁状态行（不解除任何限制），提示素材
        （note）不落 risk_lock 表——ack 语义是用户已知悉，非状态迁移；
        重复 ack 与首次 ack 对门禁完全等价，故无副作用。
        """
        if note is not None and not isinstance(note, str):
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "note")
        record = self.get(lock_id)  # 校验存在性与 lock_id 形状
        if record is None:
            raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
        # acknowledge 本身无持久化副作用（不解除任何限制、不新增行），
        # 因此首次与重复调用的返回完全一致——即「返回首次结果」的幂等
        # 形状；重复调用不会也不应产生任何事件依据。
        return {"acknowledged": True, **record}

    @profile_store_sqlite_commit
    def release(
        self,
        *,
        lock_id: str,
        released_by: str,
        evidence: str | None = None,
        released_at: str | None = None,
        time_basis: str = "PROCESS_RECORD",
    ) -> dict[str, Any]:
        """显式解锁（用户走 release 端点 → EXPLICIT_RELEASE_RECHECK 语义）。

        幂等：仅 ACTIVE→RELEASED 一次迁移；对已 RELEASED 锁再次 release
        返回首现行并置 released=False（无副作用、无重复事件依据）。
        released_by 为审计责任方（USER_SESSION / SYSTEM_RECOVERY）。
        重查（recheck）由调用方在释放前完成——本方法只负责状态迁移的
        原子性与幂等，任何恢复动作先重查全部规则的纪律在 gate/装配层。
        """
        if isinstance(lock_id, str) and lock_id.startswith(SAFE_LOCK_PREFIX):
            # The prefix remains a deny marker even when a sidecar table was
            # removed or corrupted; never let the legacy endpoint bypass proof.
            raise RiskLockStoreError("SAFETY_PROOF_REQUIRED", lock_id)
        _check_text(released_by, "released_by")
        if evidence is not None and not isinstance(evidence, str):
            raise RiskLockStoreError("LOCK_FIELD_INVALID", "evidence")
        stamp = _as_iso_stamp(
            released_at if released_at is not None else self._clock()
        )
        _check_text(stamp, "released_at")
        created_evidence = self._release_evidence(
            lock_id=lock_id, released_by=released_by, evidence=evidence, released_at=stamp
        )
        with self._transaction() as db:
            row = db.execute(
                "SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)
            ).fetchone()
            if row is None:
                raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
            if row["status"] == STATUS_RELEASED:
                # 幂等重放：返回首现行，不重复迁移、不重复报事件。
                return {"released": False, **_row_to_dict(row)}
            db.execute(
                "UPDATE risk_lock SET status=?, released_at=?, release_evidence=?"
                " WHERE lock_id=? AND status=?",
                (STATUS_RELEASED, stamp, created_evidence, lock_id, STATUS_ACTIVE),
            )
            # 状态迁移只发生一次：在提交前于同一行数据上构造返回视图，
            # 不在事务内重开第二条连接读库。
            current = {
                **_row_to_dict(row),
                "status": STATUS_RELEASED,
                "released_at": stamp,
                "release_evidence": created_evidence,
            }
            self._append_phase(db, "RELEASE", current, time_basis)
        return {"released": True, **current}

    @staticmethod
    def _release_evidence(
        *, lock_id: str, released_by: str, evidence: str | None, released_at: str
    ) -> str:
        """release_evidence 列的稳定 JSON 形状（审计可追溯，含重查凭据引用）。"""
        payload = {
            "lock_id": lock_id,
            "released_by": released_by,
            "released_at": released_at,
            "evidence": evidence,
        }
        return json.dumps(payload, ensure_ascii=False, sort_keys=True)

    @profile_store_sqlite_operation
    def unlock_conditions_met(self, lock_id: str, *, trading_day: str) -> bool:
        """重查前置判定（存储维度）：NEXT_TRADING_DAY_RECHECK 锁要求当前
        交易日严格晚于触发日（交易日历 D1 由装配层先行校验当天是否交易
        日，本方法只做日序比较）；其余 recovery 不因日序自动满足。"""
        _check_trading_day(trading_day)
        record = self.get(lock_id)
        if record is None:
            raise RiskLockStoreError("LOCK_NOT_FOUND", lock_id)
        if record["status"] != STATUS_ACTIVE:
            return False
        if record["recovery"] != RECOVERY_NEXT_TRADING_DAY_RECHECK:
            return False
        return trading_day > record["trading_day"]

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        if type(self) is not RiskLockStore:
            raise RiskLockStoreError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

            if _v8_risk_owner_namespace_state(db) != "PRESENT":
                return {"result": "UNVERIFIED"}
            core = verify_registered_owner_schema(
                db, "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
            )
            if core.get("result") != "PASS":
                return {"result": "UNVERIFIED"}
            safety = {"risk_lock_safety_contracts", "risk_lock_safety_observations"}
            present = {
                row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            } & safety
            if present and present != safety:
                return {"result": "UNVERIFIED"}
            if present:
                safe15 = verify_registered_owner_schema(
                    db, "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/SAFE15-ADDITIVE/1",
                )
                if safe15.get("result") != "PASS":
                    return {"result": "UNVERIFIED"}
            owner_facts = verify_profile_backup_connection(db)
            if owner_facts.get("result") != "PASS":
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _capture_profile_backup_v8_owner_row(
            owner_id="RiskLockStore",
            schema_id="AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
            schema_version=1,
            owned_path="paper-risk.sqlite3",
            expected_account_id=expected_account_id,
            profile_lease=self._profile_lease,
            snapshot_cut=snapshot_cut,
            validator=validate,
            table_names=(
                "risk_lock", "risk_lock_events", "risk_lock_trigger_seq",
                "risk_lock_safety_contracts", "risk_lock_safety_observations",
            ),
            sequence_table_names=("risk_lock_events",),
            shared_namespace_absent=lambda db: (
                _v8_risk_owner_namespace_state(db) == "SHARED_NAMESPACE_ABSENT"
            ),
        )

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, object]:
        if cls is not RiskLockStore:
            raise RiskLockStoreError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _recompute_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

            if _v8_risk_owner_namespace_state(db) != "PRESENT":
                return {"result": "UNVERIFIED"}
            core = verify_registered_owner_schema(
                db, "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
            )
            if core.get("result") != "PASS":
                return {"result": "UNVERIFIED"}
            safety = {"risk_lock_safety_contracts", "risk_lock_safety_observations"}
            present = {
                row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            } & safety
            if present and present != safety:
                return {"result": "UNVERIFIED"}
            if present:
                safe15 = verify_registered_owner_schema(
                    db, "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/SAFE15-ADDITIVE/1",
                )
                if safe15.get("result") != "PASS":
                    return {"result": "UNVERIFIED"}
            owner_facts = verify_profile_backup_connection(db)
            if owner_facts.get("result") != "PASS":
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _recompute_profile_backup_v8_owner_row(
            owner_id="RiskLockStore",
            schema_id="AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
            schema_version=1,
            owned_path="paper-risk.sqlite3",
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            validator=validate,
            table_names=(
                "risk_lock", "risk_lock_events", "risk_lock_trigger_seq",
                "risk_lock_safety_contracts", "risk_lock_safety_observations",
            ),
            sequence_table_names=("risk_lock_events",),
            shared_namespace_absent=lambda db: (
                _v8_risk_owner_namespace_state(db) == "SHARED_NAMESPACE_ABSENT"
            ),
        )

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id: str, target_snapshot_cut: object,
    ) -> dict[str, Any]:
        if type(self) is not RiskLockStore:
            raise RiskLockStoreError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        owner_row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        projection = owner_semantic_projection(
            owner_id="RiskLockStore",
            owner_path="paper-risk.sqlite3",
            path=self.path,
            owner_row=owner_row,
            immutable=False,
            error_cls=RiskLockStoreError,
            table_names=(
                "risk_lock", "risk_lock_events", "risk_lock_trigger_seq",
                "risk_lock_safety_contracts", "risk_lock_safety_observations",
            ),
            sequence_table_names=("risk_lock_events",),
            allow_shared_namespace_absence=True,
        )
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, Any]:
        if cls is not RiskLockStore:
            raise RiskLockStoreError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        owner_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        return owner_semantic_projection(
            owner_id="RiskLockStore",
            owner_path="paper-risk.sqlite3",
            path=cold_owned_path,
            owner_row=owner_row,
            immutable=True,
            error_cls=RiskLockStoreError,
            table_names=(
                "risk_lock", "risk_lock_events", "risk_lock_trigger_seq",
                "risk_lock_safety_contracts", "risk_lock_safety_observations",
            ),
            sequence_table_names=("risk_lock_events",),
            allow_shared_namespace_absence=True,
        )

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls, *, authority_verified_cut_evidence, authority_verified_owner_row,
        restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
    ):
        if cls is not RiskLockStore:
            raise RiskLockStoreError("RISK_LOCK_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            issued_row_snapshot,
            prepare_owner_successor,
        )

        material = prepare_owner_successor(
            owner_cls=cls,
            owner_id="RiskLockStore",
            owner_path="paper-risk.sqlite3",
            error_cls=RiskLockStoreError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_risk_lock_successor_target_store_factory,
            allow_shared_namespace_absence=True,
        )
        context = material["context"]
        grant = restore_target_grant
        receipt = context["receipt"]
        target_root = context["target_root_identity"]
        row = ProfileBackupOwnerSuccessorRow(
            checkpoint_row=material["checkpoint_row"],
            stable_target_semantic_head=material["stable_target_semantic_head"],
            current_target_proof_head=material["current_target_proof_head"],
            target_profile_id=grant.profile_id,
            target_account_id=grant.account_id,
            target_profile_binding=target_root.profile_binding_sha256,
            target_root_identity=target_root,
            source_cut_id=receipt.cut_id,
            source_cut_receipt_sha256=context["receipt_sha256"],
            source_manifest_sha256=context["evidence"].manifest_sha256,
            grant_id=grant.grant_id,
            grant_sha256=context["grant_sha256"],
            stopped_marker_sha256=grant.marker_sha256,
            target_lease_generation=context["target_lease_generation"],
            owner_seal=_PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_SEAL,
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
        with _PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_LOCK:
            _risk_lock_owner_successor_registry()[id(row)] = (row, facts)
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls, value, *, authority_verified_cut_evidence, restore_target_grant,
        target_profile_lease, target_snapshot_cut,
    ) -> None:
        if cls is not RiskLockStore:
            raise RiskLockStoreError("RISK_LOCK_ORIGINAL_OWNER_REQUIRED")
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
                or value.owner_id != "RiskLockStore"
                or value.owner_seal is not _PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise RiskLockStoreError("RISK_LOCK_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_V8_RISK_LOCK_SUCCESSOR_LOCK:
                issued = _risk_lock_owner_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise RiskLockStoreError("RISK_LOCK_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RiskLockStoreError("RISK_LOCK_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            source_rows = [row for row in evidence.owners if row.owner_id == "RiskLockStore"]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise RiskLockStoreError("RISK_LOCK_OWNER_SUCCESSOR_STALE")
            fresh_material = prepare_owner_successor(
                owner_cls=cls,
                owner_id="RiskLockStore",
                owner_path="paper-risk.sqlite3",
                error_cls=RiskLockStoreError,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                target_store_factory=_risk_lock_successor_target_store_factory,
                allow_shared_namespace_absence=True,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="RiskLockStore",
                error_cls=RiskLockStoreError,
                material=facts["material"],
                fresh_material=fresh_material,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RiskLockStoreError("RISK_LOCK_OWNER_SUCCESSOR_STALE")
        except RiskLockStoreError:
            raise
        except Exception as exc:
            raise RiskLockStoreError("RISK_LOCK_OWNER_SUCCESSOR_STALE") from exc


def _risk_lock_successor_target_store_factory(
    profile_lease: ProfileLease, target_path: Path,
) -> RiskLockStore:
    return RiskLockStore(target_path, profile_lease=profile_lease)


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Verify lock snapshots/events without constructing a store or issuing DDL."""
    from aq_next.contracts import digest
    from aq_next.persistence.event_facts import verified_payload

    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    core = {"risk_lock", "risk_lock_trigger_seq", "risk_lock_events"}
    if not tables & core:
        return {"validator_id": "RiskLockStore.event_facts/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"lock_count": 0, "event_count": 0}}
    if not core <= tables:
        raise ValueError("PROFILE_BACKUP_RISK_LOCK_SCHEMA_INVALID")
    def normalized(sql: str | None) -> str:
        parts = re.split(r"('(?:''|[^'])*')", sql or "")
        return "".join(
            part if part.startswith("'") else "".join(re.sub(r"--[^\r\n]*", "", part).casefold().split())
            for part in parts
        ).rstrip(";")

    expected_columns = {
        "risk_lock": [
            (0, "lock_id", "TEXT", 0, None, 1),
            (1, "rule", "TEXT", 1, None, 0),
            (2, "mode", "TEXT", 1, None, 0),
            (3, "metric_value", "TEXT", 0, None, 0),
            (4, "threshold", "TEXT", 0, None, 0),
            (5, "snapshot_ref", "TEXT", 0, None, 0),
            (6, "risk_policy_version", "INTEGER", 1, None, 0),
            (7, "trading_day", "TEXT", 1, None, 0),
            (8, "triggered_at", "TEXT", 1, None, 0),
            (9, "recovery", "TEXT", 1, None, 0),
            (10, "status", "TEXT", 1, None, 0),
            (11, "released_at", "TEXT", 0, None, 0),
            (12, "release_evidence", "TEXT", 0, None, 0),
        ],
        "risk_lock_trigger_seq": [
            (0, "rule", "TEXT", 1, None, 1),
            (1, "trading_day", "TEXT", 1, None, 2),
            (2, "last_seq", "INTEGER", 1, None, 0),
        ],
        "risk_lock_events": [
            (0, "seq", "INTEGER", 0, None, 1),
            (1, "lock_id", "TEXT", 1, None, 0),
            (2, "phase", "TEXT", 1, None, 0),
            (3, "payload", "TEXT", 1, None, 0),
            (4, "digest", "TEXT", 1, None, 0),
        ],
    }
    for table, columns_expected in expected_columns.items():
        actual_info = [tuple(row) for row in db.execute(f"PRAGMA table_info({table})")]
        actual_columns = [row[1] for row in actual_info]
        if actual_info != columns_expected:
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_SCHEMA_INVALID")
        schema_row = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        sql = normalized(schema_row[0] if schema_row else None)
        if table == "risk_lock":
            required_ddl = (
                "check(modein('RESEARCH_ONLY','REDUCE_ONLY'))",
                "check(recoveryin('USER_ACKNOWLEDGE','NEXT_TRADING_DAY_RECHECK','EXPLICIT_RELEASE_RECHECK'))",
                "check(statusin('ACTIVE','RELEASED'))",
            )
        elif table == "risk_lock_events":
            required_ddl = (
                "check(phasein('TRIGGER','RELEASE'))", "unique(lock_id,phase)",
            )
        else:
            required_ddl = ("primarykey(rule,trading_day)",)
        if schema_row is None or any(fragment not in sql for fragment in required_ddl):
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_SCHEMA_INVALID")
    expected_triggers = {
        "trg_risk_lock_events_no_update": (
            "createtriggertrg_risk_lock_events_no_updatebeforeupdateonrisk_lock_events"
            "beginselectraise(abort,'SOURCE_FACTS_APPEND_ONLY');end"
        ),
        "trg_risk_lock_events_no_delete": (
            "createtriggertrg_risk_lock_events_no_deletebeforedeleteonrisk_lock_events"
            "beginselectraise(abort,'SOURCE_FACTS_APPEND_ONLY');end"
        ),
    }
    actual_triggers = {
        name: normalized(sql) for name, sql in db.execute(
            "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name='risk_lock_events'"
        )
    }
    if actual_triggers != expected_triggers:
        raise ValueError("PROFILE_BACKUP_RISK_LOCK_GUARD_INVALID")
    index_row = db.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name='ix_risk_lock_status'"
    ).fetchone()
    if normalized(index_row[0] if index_row else None) != "createindexix_risk_lock_statusonrisk_lock(status,triggered_at)":
        raise ValueError("PROFILE_BACKUP_RISK_LOCK_SCHEMA_INVALID")
    columns = [row[1] for row in db.execute("PRAGMA table_info(risk_lock)")]
    locks = {}
    for row in db.execute("SELECT * FROM risk_lock"):
        lock = dict(zip(columns, row))
        if lock["status"] not in {"ACTIVE", "RELEASED"} or lock["mode"] not in {"RESEARCH_ONLY", "REDUCE_ONLY"}:
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_STATE_INVALID")
        if (lock["status"] == "ACTIVE") != (lock["released_at"] is None):
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_STATE_INVALID")
        locks[lock["lock_id"]] = lock
    event_rows = db.execute("SELECT seq,lock_id,phase,payload,digest FROM risk_lock_events ORDER BY seq").fetchall()
    maximum, count = db.execute("SELECT COALESCE(MAX(seq),0),COUNT(*) FROM risk_lock_events").fetchone()
    sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='risk_lock_events'").fetchone()
    if maximum != count or (sequence is not None and sequence[0] != maximum):
        raise ValueError("PROFILE_BACKUP_RISK_LOCK_EVENT_SEQUENCE_INVALID")
    phases: set[tuple[str, str]] = set()
    for seq, lock_id, phase, raw, stored_digest in event_rows:
        payload = verified_payload(raw, stored_digest, error="PROFILE_BACKUP_RISK_LOCK_EVENT_INVALID")
        if seq < 1 or lock_id not in locks or phase not in {"TRIGGER", "RELEASE"} or payload.get("lock_id") != lock_id or payload.get("phase") != phase:
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_EVENT_INVALID")
        key = (lock_id, phase)
        if key in phases:
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_EVENT_INVALID")
        phases.add(key)
        current = locks[lock_id]
        for name, value in current.items():
            if name in {"status", "released_at", "release_evidence"} and phase == "TRIGGER":
                expected = {"status": "ACTIVE", "released_at": None, "release_evidence": None}[name]
            else:
                expected = value
            if payload.get(name) != expected:
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_EVENT_INVALID")
    for lock_id, lock in locks.items():
        if (lock_id, "TRIGGER") not in phases or ((lock["status"] == "RELEASED") != ((lock_id, "RELEASE") in phases)):
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_EVENT_MISSING")
    optional_safety = {"risk_lock_safety_contracts", "risk_lock_safety_observations"}
    safety_present = tables & optional_safety
    if safety_present and safety_present != optional_safety:
        raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_SCHEMA_INVALID")
    if safety_present:
        safety_columns = {
            "risk_lock_safety_contracts": ["lock_id", "payload", "digest"],
            "risk_lock_safety_observations": ["lock_id", "ordinal", "previous_digest", "payload", "digest"],
        }
        for table, columns_expected in safety_columns.items():
            actual_info = [tuple(row) for row in db.execute(f"PRAGMA table_info({table})")]
            actual_columns = [row[1] for row in actual_info]
            if actual_columns != columns_expected:
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_SCHEMA_INVALID")
            schema_row = db.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()
            ddl = normalized(schema_row[0] if schema_row else None)
            required_fragments = (
                ("primarykeyreferencesrisk_lock(lock_id)",)
                if table == "risk_lock_safety_contracts"
                else ("referencesrisk_lock(lock_id)", "primarykey(lock_id,ordinal)")
            )
            if schema_row is None or any(fragment not in ddl for fragment in required_fragments):
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_SCHEMA_INVALID")
        expected_safety_triggers = {}
        for table in safety_columns:
            for action in ("update", "delete"):
                name = f"trg_{table}_no_{action}"
                expected_safety_triggers[name] = (
                    f"createtrigger{name}before{action}on{table}"
                    "beginselectraise(abort,'SOURCE_FACTS_APPEND_ONLY');end"
                )
        actual_safety_triggers = {
            name: normalized(sql) for name, sql in db.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' "
                "AND tbl_name IN ('risk_lock_safety_contracts','risk_lock_safety_observations')"
            )
        }
        if actual_safety_triggers != expected_safety_triggers:
            raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_GUARD_INVALID")
        for raw, stored_digest in db.execute("SELECT payload,digest FROM risk_lock_safety_contracts"):
            try:
                body = json.loads(raw)
            except (TypeError, ValueError) as exc:
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_INVALID") from exc
            if digest(body) != stored_digest:
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_INVALID")
        for lock_id, ordinal, prior, raw, stored_digest in db.execute(
            "SELECT lock_id,ordinal,previous_digest,payload,digest FROM risk_lock_safety_observations ORDER BY lock_id,ordinal"
        ):
            try:
                body = json.loads(raw)
            except (TypeError, ValueError) as exc:
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_INVALID") from exc
            if digest(body) != stored_digest or body.get("lock_id") != lock_id or body.get("ordinal") != ordinal:
                raise ValueError("PROFILE_BACKUP_RISK_LOCK_SAFETY_INVALID")
    return {"validator_id": "RiskLockStore.event_facts/1", "result": "PASS",
            "facts": {"lock_count": len(locks), "event_count": count,
                      "safety_contract_count": db.execute("SELECT COUNT(*) FROM risk_lock_safety_contracts").fetchone()[0] if "risk_lock_safety_contracts" in tables else 0}}


def _v8_risk_owner_namespace_state(db: sqlite3.Connection) -> str | None:
    """Return one C29 owner state only after the complete V8 result passes."""
    from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

    schema_id = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
    owner_ids = {
        "RiskLockStore", "RiskPolicyStore", "RiskEventStream",
        "DailyNavSnapshotStore", "RoundQuotaLedger",
    }
    result = verify_registered_owner_schema(db, schema_id)
    if (
        type(result) is not dict
        or set(result) != {"validator_id", "schema_id", "result", "detail_code", "facts"}
        or result.get("validator_id") != "SQLiteOwnerSchema/2"
        or result.get("schema_id") != schema_id
        or result.get("result") != "PASS"
        or result.get("detail_code") != "SQLITE_SCHEMA_MATCH"
    ):
        return None
    facts = result.get("facts")
    if (
        type(facts) is not dict
        or facts.get("owner_scope") != "CLOSED_V8_OWNER_NAMESPACE_SET"
        or facts.get("database_scope_result") != "PASS"
        or facts.get("database_scope_detail_code") != "SQLITE_SCHEMA_MATCH"
    ):
        return None
    states = facts.get("owner_namespace_states")
    if (
        type(states) is not dict
        or set(states) != owner_ids
        or any(
            type(state) is not str
            or state not in {"PRESENT", "SHARED_NAMESPACE_ABSENT"}
            for state in states.values()
        )
        or states.get("RiskPolicyStore") != "PRESENT"
    ):
        return None
    return states["RiskLockStore"]


def verify_profile_backup_connection_v2(db: sqlite3.Connection) -> dict[str, Any]:
    """Check exact RiskLock-owned schema before delegating to the /1 facts parser."""
    from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

    schema = verify_registered_owner_schema(
        db, "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1"
    )
    database_scope_result = schema["facts"]["database_scope_result"]
    database_scope_detail_code = schema["facts"]["database_scope_detail_code"]
    if schema["result"] != "PASS":
        gated_code = (
            "OWNER_ROW_FACTS_NOT_RUN_SCHEMA_FAILED"
            if schema["result"] == "FAIL"
            else "OWNER_ROW_FACTS_NOT_RUN_SCHEMA_UNVERIFIED"
        )
        return {
            "validator_id": "RiskLockStore.backup/2",
            "result": schema["result"],
            "detail_code": schema["detail_code"],
            "facts": {
                "schema": schema,
                "row_facts": {"result": "NOT_RUN", "detail_code": gated_code, "facts": {}},
                "database_scope_result": database_scope_result,
                "database_scope_detail_code": database_scope_detail_code,
            },
        }

    try:
        owner_facts = verify_profile_backup_connection(db)
    except ValueError:
        row_facts = {
            "result": "FAIL",
            "detail_code": "SQLITE_SCHEMA_OWNER_FACTS_INVALID",
            "facts": {},
        }
    except sqlite3.Error:
        row_facts = {
            "result": "UNVERIFIED",
            "detail_code": "SQLITE_SCHEMA_READ_FAILED",
            "facts": {},
        }
    except Exception:
        row_facts = {
            "result": "UNVERIFIED",
            "detail_code": "SQLITE_SCHEMA_READ_FAILED",
            "facts": {},
        }
    else:
        if owner_facts.get("result") == "PASS":
            row_facts = {
                "result": "PASS",
                "detail_code": "SQLITE_SCHEMA_MATCH",
                "facts": owner_facts.get("facts", {}),
            }
        elif owner_facts.get("result") == "FAIL":
            row_facts = {
                "result": "FAIL",
                "detail_code": "SQLITE_SCHEMA_OWNER_FACTS_INVALID",
                "facts": {},
            }
        else:
            row_facts = {
                "result": "UNVERIFIED",
                "detail_code": "SQLITE_SCHEMA_READ_FAILED",
                "facts": {},
            }

    if row_facts["result"] == "FAIL":
        result = "FAIL"
        detail_code = "SQLITE_SCHEMA_OWNER_FACTS_INVALID"
    elif row_facts["result"] == "UNVERIFIED":
        result = "UNVERIFIED"
        detail_code = "SQLITE_SCHEMA_READ_FAILED"
    else:
        # This component's schema and event facts are checked, but the wider
        # shared Risk database namespace has no closed peer-owner catalog yet.
        result = "UNVERIFIED"
        detail_code = "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"
    return {
        "validator_id": "RiskLockStore.backup/2",
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "schema": schema,
            "row_facts": row_facts,
            "database_scope_result": database_scope_result,
            "database_scope_detail_code": database_scope_detail_code,
        },
    }
