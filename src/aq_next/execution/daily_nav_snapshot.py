"""日终净值快照（DailyNavSnapshot）——当日盈亏的权威基准（T05）。

为什么存在
----------
D4 拍板：当日净盈亏 = 当前权威净值 − 上一交易日快照 nav；上一交易日无快照
或 status != INDICATIVE 时，当日盈亏是**缺失态**（MISSING_BASELINE），不是 0。
R2/R11 对「基准缺失」一律 fail-closed——绝不拿初始本金冒充昨日净值，绝不
把「算不出来」折叠成「没亏没赚」。

纪律边界
--------
* 只读派生 + 独立表：本组件是 daily_nav_snapshot / nav_snapshot_recovery /
  high_water_mark 三张表的唯一写入者；不读改账本 schema，不产生平行账本。
* Decimal 一律字符串存储（金额），时间一律 ISO8601 UTC 字符串。
* 快照只增不改：主键 upsert 仅限「当日结算」，同日重复 store_snapshot 保留
  首行（幂等），历史行永不改写。
* 两态裁定（沉默裁定 7）：账户未初始化（UNAVAILABLE）不落行——不伪造基准；
  空仓账户照常落 INDICATIVE 快照（净值=现金，属有效估值）。
* INCOMPLETE 行不带估值金额（空串）或仅带账本只读派生值，绝不冒充完整估值。
* 交易日以注入的交易日历（D1 锚）判定，绝不做「减一天」的自然日算术。
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import date, datetime, time, timedelta, timezone
import threading
import hashlib
import json
from decimal import Decimal, InvalidOperation
import sqlite3
from pathlib import Path
import re
import time as _monotonic
from typing import Any, Iterator, Mapping

from aq_next.data.trading_calendar import TradingCalendar
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)


def _profile_backup_v8_canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)

#: 本组件拥有的三张表，DDL 逐字对齐 PLAN §DailyNavSnapshot（paper-risk.sqlite3）。
_DAILY_NAV_SNAPSHOT_DDL = """
CREATE TABLE IF NOT EXISTS daily_nav_snapshot (
  trading_day   TEXT PRIMARY KEY,     -- YYYY-MM-DD，交易日历锚（D1）
  nav           TEXT NOT NULL,        -- Decimal 字符串，元（CNY）
  cash          TEXT NOT NULL,
  market_value  TEXT NOT NULL,
  status        TEXT NOT NULL CHECK (status IN ('INDICATIVE','INCOMPLETE','UNAVAILABLE')),
  marks_digest  TEXT,
  source        TEXT NOT NULL DEFAULT 'PORTFOLIO_VIEW',
  created_at    TEXT NOT NULL
)
"""

#: 启动恢复缺口登记（ERROR_RECOVERABLE 的持久化承接；事件由装配层转发）。
_RECOVERY_DDL = """
CREATE TABLE IF NOT EXISTS nav_snapshot_recovery (
  trading_day   TEXT PRIMARY KEY,     -- 缺口交易日（YYYY-MM-DD）
  reason        TEXT NOT NULL,
  created_at    TEXT NOT NULL
)
"""

#: R12 锚：持久化 high_water_mark（含初始净值），重启后按原点续算（A6）。
_HIGH_WATER_MARK_DDL = """
CREATE TABLE IF NOT EXISTS high_water_mark (
  account_key   TEXT PRIMARY KEY,
  value         TEXT NOT NULL,        -- Decimal 字符串，元（CNY）
  updated_at    TEXT NOT NULL
)
"""

#: 快照状态词表（DDL CHECK 约束同源）。
STATUS_INDICATIVE = "INDICATIVE"
STATUS_INCOMPLETE = "INCOMPLETE"
STATUS_UNAVAILABLE = "UNAVAILABLE"
_VALID_STATUSES = frozenset({STATUS_INDICATIVE, STATUS_INCOMPLETE, STATUS_UNAVAILABLE})

#: 快照来源词表（source 列；收盘结算=PORTFOLIO_VIEW，启动回填=RECOVERY_DERIVED）。
SOURCE_PORTFOLIO_VIEW = "PORTFOLIO_VIEW"
SOURCE_RECOVERY_DERIVED = "RECOVERY_DERIVED"
SOURCE_QUALIFIED_LEDGER_VALUATION = "QUALIFIED_LEDGER_VALUATION"
_VALID_SOURCES = frozenset({SOURCE_PORTFOLIO_VIEW, SOURCE_RECOVERY_DERIVED, SOURCE_QUALIFIED_LEDGER_VALUATION})

#: 当日盈亏判定结果（纯函数返回值；上层对 MISSING_BASELINE 显示「—」不填 0）。
PNL_MISSING_BASELINE = "MISSING_BASELINE"

_ROW_COLUMNS = (
    "trading_day, nav, cash, market_value, status, marks_digest, source, created_at, observation"
)
_SELECT = f"SELECT {_ROW_COLUMNS} FROM daily_nav_snapshot"
_UTC = timezone.utc
_DAY = timedelta(days=1)
_CENT = Decimal("0.01")


class DailyNavSnapshotError(RuntimeError):
    """快照组件的稳定错误码异常（错误码英文常量，文案中文）。"""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message


def _utc_now_text(now: datetime | None) -> str:
    moment = now or datetime.now(_UTC)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise DailyNavSnapshotError("SNAPSHOT_TIME_UNZONED", "时间必须带时区")
    return moment.astimezone(_UTC).isoformat()


def _trading_day_text(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str) and len(value) == 10:
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError as exc:
            raise DailyNavSnapshotError("SNAPSHOT_DAY_INVALID", value) from exc
    raise DailyNavSnapshotError("SNAPSHOT_DAY_INVALID", type(value).__name__)


def _decimal_text(value: Any, *, field: str) -> str:
    """金额入库唯一通道：Decimal/str/number → 定点字符串（两位小数）。"""
    if isinstance(value, bool) or value is None:
        raise DailyNavSnapshotError("SNAPSHOT_VALUE_INVALID", field)
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise DailyNavSnapshotError("SNAPSHOT_VALUE_INVALID", field) from exc
    if not number.is_finite():
        raise DailyNavSnapshotError("SNAPSHOT_VALUE_INVALID", field)
    return format(number.quantize(_CENT), ".2f")


def _optional_amount(value: Any, *, field: str) -> str:
    """INCOMPLETE 行的金额通道：空值存空串（缺估值），有值则必须合法。"""
    if value is None or (isinstance(value, str) and value == ""):
        return ""
    return _decimal_text(value, field=field)


_PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_LOCK = threading.RLock()
_PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_ISSUED = threading.local()


def _daily_nav_successor_registry() -> dict[int, tuple[object, dict[str, object]]]:
    """Return and prune only this thread's issued DailyNav successor rows."""
    registry = getattr(_PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry
class DailyNavSnapshotStore:
    """daily_nav_snapshot 的唯一写入者（paper-risk.sqlite3）。

    每操作短连接（timeout=5、isolation_level=None，与 ledger/scheduler 同款
    写法）；写路径 WAL + busy_timeout + BEGIN IMMEDIATE 事务，跨进程由
    SQLite 锁仲裁，表级唯一写入者纪律由组件边界保证。
    """

    _PROFILE_BACKUP_V8_OWNER_SCHEMA = "DailyNavSnapshotStore.semantic-nav/1"
    _PROFILE_BACKUP_V8_OWNER_VERSION = 1

    def __init__(self, path: str | Path, *, profile_lease: ProfileLease) -> None:
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, path)
        self.path = self._profile_store_target
        # 实例级互斥：调度 runner 线程与 HTTP handler 线程并发进入写路径时
        # 先进程内串行，跨进程再由 BEGIN IMMEDIATE + busy_timeout 兜底。
        self._lock = threading.Lock()

    # -- 连接与事务 -----------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.execute("PRAGMA busy_timeout = 5000")
        db.execute("PRAGMA journal_mode = WAL")
        return db

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        """BEGIN IMMEDIATE 串行化写事务：幂等检查与插入原子，退出必关连接。"""
        with self._profile_lease.commit_operation():
            self._profile_lease.assert_store_path(self.path)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self._profile_lease.sqlite_connection_scope():
                with self._lock, closing(self._connect()) as db:
                    db.execute("BEGIN IMMEDIATE")
                    try:
                        db.execute(_DAILY_NAV_SNAPSHOT_DDL)
                        db.execute(_RECOVERY_DDL)
                        db.execute(_HIGH_WATER_MARK_DDL)
                        columns = {row[1] for row in db.execute("PRAGMA table_info(daily_nav_snapshot)")}
                        if "observation" not in columns:
                            # Nullable evidence is additive; historical rows and amounts stay intact.
                            db.execute("ALTER TABLE daily_nav_snapshot ADD COLUMN observation TEXT")
                        yield db
                    except BaseException:
                        db.execute("ROLLBACK")
                        raise
                    db.execute("COMMIT")

    def _ensure_schema_initialized(self) -> None:
        """Initialize the ordinary NAV owner tables without recording a row.

        V8 capture and cold recomputation bypass this normal-operation helper;
        their source and staged-copy reads remain strictly read-only.
        """
        with self._write():
            pass

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection]:
        with self._profile_lease.operation():
            self._profile_lease.assert_store_path(self.path)
            if not self.path.is_file():
                raise FileNotFoundError(self.path)
            with self._profile_lease.sqlite_connection_scope():
                db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True,
                                     timeout=5, isolation_level=None)
                db.execute("PRAGMA busy_timeout=5000")
                try:
                    yield db
                finally:
                    db.close()

    def _has_table(self, name: str) -> bool:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return False
        with self._profile_lease.sqlite_connection_scope():
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
                return db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
                ).fetchone() is not None

    @staticmethod
    def _profile_backup_v8_root_identity(profile_lease):
        try:
            profile_lease.assert_owner()
            device_id, file_id = profile_lease._root_identity
            from aq_next.paper_profile import profile_binding

            binding = profile_binding(profile_lease.profile_root)
        except Exception as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_ROOT_INVALID") from exc
        if (type(device_id) is not int or type(file_id) is not int
                or type(binding) is not str or re.fullmatch(r"[0-9a-f]{64}", binding) is None):
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_ROOT_INVALID")
        return {"profile_binding_sha256": binding, "volume_id": str(device_id), "file_id": str(file_id)}

    @classmethod
    def _profile_backup_v8_namespace_witness(cls, db):
        """Validate and bind the exact shared Risk namespace inventory."""
        from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

        schema_id = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
        try:
            result = verify_registered_owner_schema(db, schema_id)
            facts = result.get("facts") if type(result) is dict else None
            states = facts.get("owner_namespace_states") if type(facts) is dict else None
            expected_states = {
                "RiskLockStore", "RiskPolicyStore", "RiskEventStream",
                "DailyNavSnapshotStore", "RoundQuotaLedger",
            }
            if (
                type(result) is not dict
                or result.get("schema_id") != schema_id
                or result.get("validator_id") != "SQLiteOwnerSchema/2"
                or type(facts) is not dict
                or type(states) is not dict
                or set(states) != expected_states
                or any(value not in {"PRESENT", "SHARED_NAMESPACE_ABSENT"}
                       for value in states.values())
            ):
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SCHEMA_INVALID")
            owner_state = states["DailyNavSnapshotStore"]
            if result.get("result") != "PASS":
                if owner_state == "SHARED_NAMESPACE_ABSENT":
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SCHEMA_INVALID")
                return owner_state, None
            witness = {
                "schema_id": schema_id,
                "validator_id": result["validator_id"],
                "detail_code": result["detail_code"],
                "sqlite_version": facts.get("sqlite_version"),
                "schema_objects_checked": list(facts.get("schema_objects_checked", ())),
                "owner_namespace_states": dict(states),
                "schema_validation_sha256": hashlib.sha256(
                    _profile_backup_v8_canonical(result).encode("utf-8")
                ).hexdigest(),
            }
            return owner_state, witness
        except DailyNavSnapshotError:
            raise
        except Exception as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SCHEMA_INVALID") from exc

    @classmethod
    def _profile_backup_v8_shared_namespace_absent_owner_row(
        cls, *, expected_account_id, source_root_identity,
        profile_lease_generation, namespace_witness,
    ):
        if type(namespace_witness) is not dict:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SCHEMA_INVALID")
        states = namespace_witness.get("owner_namespace_states")
        if (
            set(namespace_witness) != {
                "schema_id", "validator_id", "detail_code", "sqlite_version",
                "schema_objects_checked", "owner_namespace_states",
                "schema_validation_sha256",
            }
            or namespace_witness.get("schema_id")
            != "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
            or namespace_witness.get("validator_id") != "SQLiteOwnerSchema/2"
            or type(namespace_witness.get("schema_validation_sha256")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", namespace_witness["schema_validation_sha256"]) is None
            or type(namespace_witness.get("schema_objects_checked")) is not list
            or any(type(item) is not str for item in namespace_witness["schema_objects_checked"])
            or type(states) is not dict
            or set(states) != {
                "RiskLockStore", "RiskPolicyStore", "RiskEventStream",
                "DailyNavSnapshotStore", "RoundQuotaLedger",
            }
            or states.get("DailyNavSnapshotStore") != "SHARED_NAMESPACE_ABSENT"
        ):
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SCHEMA_INVALID")
        base = cls._profile_backup_v8_file_absent_owner_row(
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "DailyNavSnapshotStore",
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "SHARED_NAMESPACE_ABSENT",
            "owned_path": "paper-risk.sqlite3",
            "account_id": expected_account_id,
            "source_root_identity": dict(source_root_identity),
            "profile_lease_generation": profile_lease_generation,
            "namespace_witness": namespace_witness,
        }
        return {
            **base,
            "owned_paths": ["paper-risk.sqlite3"],
            "head_sha256": hashlib.sha256(
                _profile_backup_v8_canonical(record).encode("utf-8")
            ).hexdigest(),
        }

    @classmethod
    def _profile_backup_v8_cut_owner_row_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        try:
            source_root_identity = (
                dict(source_root_identity) if isinstance(source_root_identity, Mapping) else None
            )
        except Exception:
            source_root_identity = None
        if (type(expected_account_id) is not str or not expected_account_id
                or type(profile_lease_generation) is not int or profile_lease_generation < 1
                or type(source_root_identity) is not dict
                or set(source_root_identity) != {"profile_binding_sha256", "volume_id", "file_id"}
                or type(source_root_identity.get("profile_binding_sha256")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", source_root_identity["profile_binding_sha256"]) is None
                or any(type(source_root_identity.get(key)) is not str or not source_root_identity[key]
                       for key in ("volume_id", "file_id"))):
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_BINDING_INVALID")
        try:
            namespace_state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
            if namespace_state == "SHARED_NAMESPACE_ABSENT":
                return cls._profile_backup_v8_shared_namespace_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                    namespace_witness=namespace_witness,
                )
            result = verify_profile_backup_connection_v2(
                db, deadline_monotonic=_monotonic.monotonic() + 30.0,
                batch_size=128, max_rows=100000,
            )
            facts = result.get("facts") if type(result) is dict else None
            if type(facts) is not dict or facts.get("row_validation_result") != "PASS":
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_ROWS_UNVERIFIED")
            expected_columns = {
                "daily_nav_snapshot": (
                    "trading_day", "nav", "cash", "market_value", "status", "marks_digest",
                    "source", "created_at", "observation",
                ),
                "nav_snapshot_recovery": ("trading_day", "reason", "created_at"),
                "high_water_mark": ("account_key", "value", "updated_at"),
            }
            for table, expected in expected_columns.items():
                columns = tuple(row[1] for row in db.execute(f"PRAGMA table_info({table})"))
                if columns != expected:
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SCHEMA_INVALID")
            old_row_factory = db.row_factory
            db.row_factory = sqlite3.Row
            try:
                snapshots = [dict(row) for row in db.execute(
                    "SELECT trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation "
                    "FROM daily_nav_snapshot ORDER BY trading_day"
                )]
                recovery = [dict(row) for row in db.execute(
                    "SELECT trading_day,reason,created_at FROM nav_snapshot_recovery ORDER BY trading_day"
                )]
                watermarks = [dict(row) for row in db.execute(
                    "SELECT account_key,value,updated_at FROM high_water_mark ORDER BY account_key"
                )]
            finally:
                db.row_factory = old_row_factory
            if any(row["account_key"] != expected_account_id for row in watermarks):
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_ACCOUNT_MISMATCH")
        except DailyNavSnapshotError:
            raise
        except Exception as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_HEAD_INVALID") from exc
        state_digest = hashlib.sha256(_profile_backup_v8_canonical({
            "daily_nav_snapshot": snapshots,
            "nav_snapshot_recovery": recovery,
            "high_water_mark": watermarks,
        }).encode("utf-8")).hexdigest()
        financial_digest = hashlib.sha256(_profile_backup_v8_canonical({
            "snapshots": [{key: row[key] for key in (
                "trading_day", "nav", "cash", "market_value", "status", "marks_digest", "source",
                "observation",
            )} for row in snapshots],
            "high_water_marks": [{"account_key": row["account_key"], "value": row["value"]}
                                  for row in watermarks],
        }).encode("utf-8")).hexdigest()
        # Daily NAV tables are current projections/anchors, not an append-only
        # audit chain. Preserve that fact while binding their full current values.
        owner_head = {
            "owner_id": "DailyNavSnapshotStore",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": expected_account_id,
            "state_sha256": state_digest,
            "financial_state_sha256": financial_digest,
            "audit_sequence": None,
            "audit_digest": None,
            "source_root_identity": source_root_identity,
            "profile_lease_generation": profile_lease_generation,
            "schema_validation_sha256": (
                namespace_witness["schema_validation_sha256"]
                if type(namespace_witness) is dict else None
            ),
        }
        return {
            "owner_id": "DailyNavSnapshotStore",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": ["paper-risk.sqlite3"],
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(_profile_backup_v8_canonical(owner_head).encode("utf-8")).hexdigest(),
            "validation_result": "PASS",
        }

    @classmethod
    def _profile_backup_v8_semantic_projection_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Return complete NAV/recovery/watermark rows plus the V8 cut row.

        The projection is inspection data, not a sealed owner proof. Source
        root and lease-generation values validate the cut row but are not
        included in the semantic payload.
        """
        owner_row = cls._profile_backup_v8_cut_owner_row_from_connection(
            db, expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        if owner_row["disposition"] == "NOT_INITIALIZED":
            _state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
            return {
                "owner_id": "DailyNavSnapshotStore",
                "owner_row": owner_row,
                "disposition": "NOT_INITIALIZED",
                "absence_kind": "SHARED_NAMESPACE_ABSENT",
                "semantic_payload": {
                    "account_id": expected_account_id,
                    "namespace_witness": namespace_witness,
                },
            }
        old_row_factory = db.row_factory
        db.row_factory = sqlite3.Row
        try:
            snapshots = [dict(row) for row in db.execute(
                "SELECT trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation "
                "FROM daily_nav_snapshot ORDER BY trading_day"
            )]
            recovery = [dict(row) for row in db.execute(
                "SELECT trading_day,reason,created_at FROM nav_snapshot_recovery ORDER BY trading_day"
            )]
            watermarks = [dict(row) for row in db.execute(
                "SELECT account_key,value,updated_at FROM high_water_mark ORDER BY account_key"
            )]
        finally:
            db.row_factory = old_row_factory
        return {
            "owner_id": "DailyNavSnapshotStore",
            "owner_row": owner_row,
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {
                "account_id": expected_account_id,
                "namespace_witness": cls._profile_backup_v8_namespace_witness(db)[1],
                "daily_nav_snapshot": snapshots,
                "nav_snapshot_recovery": recovery,
                "high_water_mark": watermarks,
            },
        }

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id, target_snapshot_cut,
    ):
        """Read complete NAV semantics under the exact shared target cut."""
        if type(self) is not DailyNavSnapshotStore:
            raise DailyNavSnapshotError("DAILY_NAV_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(target_snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "paper-risk.sqlite3":
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PARTIAL_STORE")
                owner_row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(target_snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PARTIAL_STORE")
                return {
                    "owner_id": "DailyNavSnapshotStore",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(bound_path, allow_missing=False)
            with closing(sqlite3.connect(
                bound_path.as_uri() + "?mode=ro", uri=True, timeout=5,
                isolation_level=None,
            )) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                projection = self._profile_backup_v8_semantic_projection_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                )
                db.commit()
            lease.assert_snapshot_cut(target_snapshot_cut)
            return projection
        except ProfileLeaseError as exc:
            raise DailyNavSnapshotError(exc.code) from exc
        except PathGuardError as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PATH_UNTRUSTED") from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute complete NAV semantics from the immutable source copy."""
        if cls is not DailyNavSnapshotStore:
            raise DailyNavSnapshotError("DAILY_NAV_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper-risk.sqlite3":
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
                owner_row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
                return {
                    "owner_id": "DailyNavSnapshotStore",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
            from aq_next.persistence.profile_backup import _Deadline, _readonly_database
            with closing(_readonly_database(path, _Deadline(30.0), immutable=True)) as db:
                db.execute("BEGIN")
                projection = cls._profile_backup_v8_semantic_projection_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                db.commit()
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
            return projection
        except DailyNavSnapshotError:
            raise
        except Exception as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_RECOMPUTE_FAILED") from exc

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls,
        *,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir,
        target_profile_lease,
        target_snapshot_cut,
    ) -> "ProfileBackupOwnerSuccessorRow":
        if cls is not DailyNavSnapshotStore:
            raise DailyNavSnapshotError("DAILY_NAV_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            issued_row_snapshot,
            prepare_owner_successor,
        )
        _target_store_factory = lambda lease, path: cls(
            path, profile_lease=lease,
        )
        material = prepare_owner_successor(
            owner_cls=cls,
            owner_id="DailyNavSnapshotStore",
            owner_path="paper-risk.sqlite3",
            error_cls=DailyNavSnapshotError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_target_store_factory,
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
            owner_seal=_PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_SEAL,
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
        with _PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_LOCK:
            _daily_nav_successor_registry()[id(row)] = (row, facts)
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls,
        value,
        *,
        authority_verified_cut_evidence,
        restore_target_grant,
        target_profile_lease,
        target_snapshot_cut,
    ) -> None:
        if cls is not DailyNavSnapshotStore:
            raise DailyNavSnapshotError("DAILY_NAV_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            assert_owner_successor_material_current,
            issued_row_snapshot,
            prepare_owner_successor,
        )
        from aq_next.persistence.profile_cut_authority import (
            _assert_profile_cut_revalidation_issued,
        )

        _target_store_factory = lambda lease, path: cls(
            path, profile_lease=lease,
        )

        try:
            if (
                type(value) is not ProfileBackupOwnerSuccessorRow
                or value.owner_id != "DailyNavSnapshotStore"
                or value.owner_seal is not _PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise DailyNavSnapshotError("DAILY_NAV_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_DAILY_NAV_SUCCESSOR_LOCK:
                issued = _daily_nav_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise DailyNavSnapshotError("DAILY_NAV_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise DailyNavSnapshotError("DAILY_NAV_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            source_rows = [
                row for row in evidence.owners if row.owner_id == "DailyNavSnapshotStore"
            ]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise DailyNavSnapshotError("DAILY_NAV_OWNER_SUCCESSOR_STALE")
            fresh_material = prepare_owner_successor(
                owner_cls=cls,
                owner_id="DailyNavSnapshotStore",
                owner_path="paper-risk.sqlite3",
                error_cls=DailyNavSnapshotError,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                target_store_factory=_target_store_factory,
                allow_shared_namespace_absence=True,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="DailyNavSnapshotStore",
                error_cls=DailyNavSnapshotError,
                material=facts["material"],
                fresh_material=fresh_material,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise DailyNavSnapshotError("DAILY_NAV_OWNER_SUCCESSOR_STALE")
        except DailyNavSnapshotError:
            raise
        except Exception as exc:
            raise DailyNavSnapshotError("DAILY_NAV_OWNER_SUCCESSOR_STALE") from exc

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut, expected_account_id,
    ):
        """Capture current NAV, recovery-gap, and high-water values inside the source cut."""
        if type(self) is not DailyNavSnapshotStore:
            raise DailyNavSnapshotError("DAILY_NAV_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "paper-risk.sqlite3":
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PARTIAL_STORE")
                row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PARTIAL_STORE")
                return row
            with self._lock, closing(sqlite3.connect(
                bound_path.as_uri() + "?mode=ro", uri=True, timeout=5, isolation_level=None,
            )) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                row = self._profile_backup_v8_cut_owner_row_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                )
                db.commit()
            lease.assert_snapshot_cut(snapshot_cut)
            return row
        except ProfileLeaseError as exc:
            raise DailyNavSnapshotError(exc.code) from exc
        except PathGuardError as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_PATH_UNTRUSTED") from exc

    @classmethod
    def _profile_backup_v8_file_absent_owner_row(
        cls, *, expected_account_id, source_root_identity, profile_lease_generation,
    ):
        try:
            root = dict(source_root_identity) if isinstance(source_root_identity, Mapping) else None
        except Exception:
            root = None
        if (
            type(expected_account_id) is not str or not expected_account_id
            or type(profile_lease_generation) is not int or profile_lease_generation < 1
            or type(root) is not dict
            or set(root) != {"profile_binding_sha256", "volume_id", "file_id"}
            or type(root.get("profile_binding_sha256")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", root["profile_binding_sha256"]) is None
            or any(type(root.get(key)) is not str or not root[key] for key in ("volume_id", "file_id"))
        ):
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_BINDING_INVALID")
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "DailyNavSnapshotStore",
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
            "owned_path": "paper-risk.sqlite3",
            "account_id": expected_account_id,
            "source_root_identity": root,
            "profile_lease_generation": profile_lease_generation,
        }
        head_sha256 = hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        return {
            "owner_id": "DailyNavSnapshotStore",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [],
            "disposition": "NOT_INITIALIZED",
            "head_sha256": head_sha256,
            "validation_result": "PASS",
        }

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute only the NAV owner's row from its staged immutable risk DB."""
        if cls is not DailyNavSnapshotStore:
            raise DailyNavSnapshotError("DAILY_NAV_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper-risk.sqlite3":
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
                row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
                return row
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
            from aq_next.persistence.profile_backup import _Deadline, _readonly_database
            with closing(_readonly_database(path, _Deadline(30.0), immutable=True)) as db:
                db.execute("BEGIN")
                row = cls._profile_backup_v8_cut_owner_row_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                db.commit()
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED")
            return row
        except DailyNavSnapshotError:
            raise
        except Exception as exc:
            raise DailyNavSnapshotError("PROFILE_BACKUP_NAV_RECOMPUTE_FAILED") from exc

    # -- 写入（幂等） --------------------------------------------------------

    @profile_store_sqlite_commit
    def store_snapshot(
        self,
        trading_day: str | date,
        *,
        nav: str,
        cash: str,
        market_value: str,
        status: str,
        marks_digest: str | None = None,
        source: str = SOURCE_PORTFOLIO_VIEW,
        now: datetime | None = None,
        observation: dict | None = None,
    ) -> dict[str, Any] | None:
        """落/读当日快照（幂等）：同日已有行→保留首个并原样返回；UNAVAILABLE→不落返回 None。

        INDICATIVE 行金额必填（合法 Decimal）；INCOMPLETE 行金额可空（缺估值
        不伪造）或带账本只读派生值。
        """
        day = _trading_day_text(trading_day)
        if status not in _VALID_STATUSES:
            raise DailyNavSnapshotError("SNAPSHOT_STATUS_INVALID", str(status))
        if source not in _VALID_SOURCES:
            raise DailyNavSnapshotError("SNAPSHOT_SOURCE_INVALID", str(source))
        if status == STATUS_UNAVAILABLE:
            # 两态裁定 7：未初始化账户不落行——不伪造基准。
            self._ensure_schema_initialized()
            return None
        if status == STATUS_INDICATIVE:
            nav_text = _decimal_text(nav, field="nav")
            cash_text = _decimal_text(cash, field="cash")
            mv_text = _decimal_text(market_value, field="market_value")
        else:
            nav_text = _optional_amount(nav, field="nav")
            cash_text = _optional_amount(cash, field="cash")
            mv_text = _optional_amount(market_value, field="market_value")
        created_at = _utc_now_text(now)
        observation_text = None
        if observation is not None:
            self._observation_facts(observation)
            observation_text = json.dumps(observation, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        if source == SOURCE_QUALIFIED_LEDGER_VALUATION:
            candidate = dict(trading_day=day, nav=nav_text, cash=cash_text, market_value=mv_text,
                             status=status, source=source, created_at=created_at, observation=observation,
                             marks_digest=marks_digest)
            if self.qualified_facts(candidate) is None:
                raise DailyNavSnapshotError("SNAPSHOT_OBSERVATION_INVALID")
        with self._write() as db:
            row = db.execute(
                f"{_SELECT} WHERE trading_day = ?", (day,),
            ).fetchone()
            if row is not None:
                return self._row_view(row)
            db.execute(
                "INSERT INTO daily_nav_snapshot"
                " (trading_day, nav, cash, market_value, status, marks_digest,"
                "  source, created_at, observation) VALUES (?,?,?,?,?,?,?,?,?)",
                (day, nav_text, cash_text, mv_text, status,
                 None if marks_digest is None else str(marks_digest),
                 source, created_at, observation_text),
            )
        result = {
            "trading_day": day, "nav": nav_text, "cash": cash_text,
            "market_value": mv_text, "status": status,
            "marks_digest": None if marks_digest is None else str(marks_digest),
            "source": source, "created_at": created_at,
        }
        if observation is not None:
            result["observation"] = observation
        return result

    @staticmethod
    def _observation_facts(observation):
        if (type(observation) is not dict or set(observation) != {"schema", "digest", "inputs"}
                or observation["schema"] != "AQN-PAPER-RISK-OBSERVATION/1"
                or type(observation["inputs"]) is not str
                or hashlib.sha256(observation["inputs"].encode()).hexdigest() != observation["digest"]):
            raise DailyNavSnapshotError("SNAPSHOT_OBSERVATION_INVALID")
        try:
            facts = json.loads(observation["inputs"])
            if type(facts) is not dict:
                raise ValueError("observation object required")
            return facts
        except (TypeError, ValueError) as exc:
            raise DailyNavSnapshotError("SNAPSHOT_OBSERVATION_INVALID") from exc

    @staticmethod
    def qualified_facts(row, account_id=None):
        """Return a source-bound closing baseline, or its real missing state.

        Legacy display snapshots remain readable but cannot certify daily risk.
        Revalidate amounts and RAW valuation against the recorded Ledger/clock,
        so an observation label or a matching hash alone is not sufficient.
        """
        if not isinstance(row, Mapping) or row.get("source") != SOURCE_QUALIFIED_LEDGER_VALUATION or row.get("status") != STATUS_INDICATIVE:
            return None
        try:
            from aq_next.execution.paper_risk_gate import RiskOrderContext
            from aq_next.persistence.ledger import ClockReading, SHANGHAI
            facts = DailyNavSnapshotStore._observation_facts(row.get("observation"))
            lower, upper = (datetime.fromisoformat(facts[key]) for key in ("clock_lower", "clock_upper"))
            if (lower.tzinfo is None or upper.tzinfo is None or lower > upper
                    or lower.astimezone(SHANGHAI).date() != upper.astimezone(SHANGHAI).date()
                    or "daily_close" not in facts and (
                        lower.astimezone(SHANGHAI).date().isoformat() != row["trading_day"]
                        or (lower.astimezone(SHANGHAI).hour, lower.astimezone(SHANGHAI).minute) < (15, 0))
                    or row["created_at"] != upper.astimezone(_UTC).isoformat()
                    or facts["snapshot"].get("hard_lock") or facts["snapshot"].get("timing_pending")
                    or facts["snapshot"]["account_id"] != facts["account_id"]
                    or facts["snapshot"]["version"] != facts["ledger_version"]
                    or account_id is not None and facts["account_id"] != account_id):
                return None
            if "daily_close" in facts:
                if (facts["daily_close"].get("trading_day") != row["trading_day"]
                        or facts.get("trading_day") != row["trading_day"]):
                    return None
                checked = RiskOrderContext.capture_daily_close(
                    facts["snapshot"], ClockReading(lower, upper, facts["clock_origin"]),
                    policy_version=facts["risk_policy_version"], valuation=facts["valuation"],
                    trading_day=row["trading_day"],
                ).facts()
                if checked.get("daily_close") != facts["daily_close"]:
                    return None
            else:
                checked = RiskOrderContext.capture(facts["snapshot"], ClockReading(lower, upper, facts["clock_origin"]),
                                                  policy_version=facts["risk_policy_version"], valuation=facts["valuation"]).facts()
            if "daily_close" not in facts and any(lot["quantity"] > 0 for lot in facts["snapshot"]["lots"]):
                if (facts["valuation"].get("valuation_purpose") != "CLOSING_NAV"
                        or (upper.astimezone(SHANGHAI).hour, upper.astimezone(SHANGHAI).minute) >= (15, 5)):
                    return None
                if any(datetime.fromisoformat(mark["event_time"]).astimezone(SHANGHAI).time().replace(tzinfo=None) > time(15, 0)
                       for mark in facts["valuation"]["marks"]):
                    return None
            nav, cash, mv = (Decimal(row[key]) for key in ("nav", "cash", "market_value"))
            realized = Decimal(facts["snapshot"]["realized_pnl"])
            if (not all(x.is_finite() for x in (nav, cash, mv, realized))
                    or nav != cash + mv or cash != Decimal(facts["snapshot"]["cash"])
                    or checked["nav"]["nav"] is None or nav != Decimal(checked["nav"]["nav"])
                    or row.get("marks_digest") != (facts.get("valuation") or {}).get("digest")):
                return None
            return facts
        except (KeyError, TypeError, ValueError, ArithmeticError, DailyNavSnapshotError):
            return None

    @profile_store_sqlite_commit
    def store_risk_snapshot(self, inputs):
        """Persist a qualified observation after close; no invented prior-day baseline."""
        from aq_next.persistence.ledger import SHANGHAI
        facts = inputs.facts()
        lower = datetime.fromisoformat(facts["clock_lower"]).astimezone(SHANGHAI)
        upper = datetime.fromisoformat(facts["clock_upper"]).astimezone(SHANGHAI)
        if lower.date() != upper.date() or (
                facts.get("daily_close") is None and (lower.hour, lower.minute) < (15, 0)):
            return None
        nav = facts["nav"]["nav"]
        if nav is None:
            return None
        cash = facts["snapshot"]["cash"]
        observation = dict(schema="AQN-PAPER-RISK-OBSERVATION/1", digest=inputs.digest, inputs=inputs.body)
        day = facts["daily_close"]["trading_day"] if facts.get("daily_close") is not None else lower.date()
        return self.store_snapshot(day, nav=nav, cash=cash,
                                   market_value=str(Decimal(nav)-Decimal(cash)), status=STATUS_INDICATIVE,
                                   marks_digest=(facts.get("valuation") or {}).get("digest"),
                                   source=SOURCE_QUALIFIED_LEDGER_VALUATION, now=upper, observation=observation)

    @profile_store_sqlite_commit
    def capture_from_portfolio_view(
        self,
        trading_day: str | date,
        portfolio: Mapping[str, Any],
        *,
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        """从 indicative_portfolio() 结果落快照（收盘结算/收尾钩子的指定入口）。

        UNAVAILABLE 不落（沉默裁定 7）；INDICATIVE 落金额行（净值=现金+持仓
        市值）；INCOMPLETE 落行但不带金额（缺行情不伪造估值，读取侧判缺失）。
        """
        if not isinstance(portfolio, Mapping):
            raise DailyNavSnapshotError("SNAPSHOT_PORTFOLIO_INVALID", "not a mapping")
        status = portfolio.get("status")
        if status == STATUS_UNAVAILABLE:
            return self.store_snapshot(
                trading_day, nav="", cash="", market_value="",
                status=STATUS_UNAVAILABLE, source=SOURCE_PORTFOLIO_VIEW, now=now,
            )
        if status not in _VALID_STATUSES:
            raise DailyNavSnapshotError("SNAPSHOT_PORTFOLIO_INVALID", str(status))
        net = portfolio.get("net_asset_estimate")
        mv = portfolio.get("market_value_estimate")
        if status == STATUS_INDICATIVE:
            if net is None or mv is None:
                raise DailyNavSnapshotError("SNAPSHOT_PORTFOLIO_INVALID", "amounts missing")
            # 先量化 nav/mv 到分，再推 cash：恒等式 nav == cash + market_value 精确成立。
            nav_text = _decimal_text(net, field="nav")
            mv_text = _decimal_text(mv, field="market_value")
            cash_text = _decimal_text(
                Decimal(nav_text) - Decimal(mv_text), field="cash",
            )
        else:
            nav_text, cash_text, mv_text = "", "", ""
        return self.store_snapshot(
            trading_day,
            nav=nav_text, cash=cash_text, market_value=mv_text, status=status,
            marks_digest=(
                None if portfolio.get("marks_digest") is None
                else str(portfolio["marks_digest"])
            ),
            source=SOURCE_PORTFOLIO_VIEW, now=now,
        )

    # -- 读取 ----------------------------------------------------------------

    @staticmethod
    def _row_view(row: tuple) -> dict[str, Any]:
        result = {
            "trading_day": row[0], "nav": row[1], "cash": row[2],
            "market_value": row[3], "status": row[4], "marks_digest": row[5],
            "source": row[6], "created_at": row[7],
        }
        if row[8] is not None:
            observation = json.loads(row[8])
            DailyNavSnapshotStore._observation_facts(observation)
            result["observation"] = observation
        return result

    @profile_store_sqlite_operation
    def read(self, trading_day: str | date) -> dict[str, Any] | None:
        """按交易日取快照（无行→None）。"""
        day = _trading_day_text(trading_day)
        if not self._has_table("daily_nav_snapshot"):
            return None
        with self._read() as db:
            row = db.execute(f"{_SELECT} WHERE trading_day = ?", (day,)).fetchone()
        return None if row is None else self._row_view(row)

    @profile_store_sqlite_operation
    def read_prior_trading_day(
        self, account_id: str, trading_day: str | date, calendar: TradingCalendar,
    ) -> dict[str, Any] | None:
        """上一**交易日**快照；无行→None（None=基准缺失，调用方 fail-closed）。

        account_id 保留账户维度签名（将来按账户分库时的兼容锚点；当前快照表
        按 profile 单库单账户，键=trading_day，PLAN DDL 无 account_id 列）。
        回看用注入 calendar 在已验证覆盖范围内逐日回溯：只认 is_trading_day
        为 True 的日子，假期/周末/覆盖范围外一律不猜、继续回溯或返回 None。
        """
        del account_id  # 见 docstring：DDL 键=trading_day，签名保留账户维度
        day = _trading_day_text(trading_day)
        prior = date.fromisoformat(day) - _DAY
        while calendar.covers(prior):
            if calendar.is_trading_day(prior) is True:
                return self.read(prior)
            prior -= _DAY
        return None

    @profile_store_sqlite_operation
    def latest(self, *, before: str | date | None = None) -> dict[str, Any] | None:
        """最近一条快照（可选 before 上界，含）；展示兜底用。"""
        if not self._has_table("daily_nav_snapshot"):
            return None
        with self._read() as db:
            if before is None:
                row = db.execute(f"{_SELECT} ORDER BY trading_day DESC LIMIT 1").fetchone()
            else:
                row = db.execute(
                    f"{_SELECT} WHERE trading_day <= ? ORDER BY trading_day DESC LIMIT 1",
                    (_trading_day_text(before),),
                ).fetchone()
        return None if row is None else self._row_view(row)

    # -- 启动恢复回填 ----------------------------------------------------------

    @profile_store_sqlite_commit
    def backfill_missing_days(
        self,
        calendar: TradingCalendar,
        *,
        today: str | date,
        now: datetime | None = None,
        derived: Mapping[str, tuple[str, str, str]] | None = None,
    ) -> list[str]:
        """启动恢复：对「已过结算时点但缺快照」的历史交易日回填 INCOMPLETE 行。

        derived: trading_day -> (nav, cash, market_value)，为账本只读派生值；
        无派生值的日期落 INCOMPLETE 且不带金额（绝不冒充估值）。返回本次回填
        的交易日列表；每个缺口登记 nav_snapshot_recovery，供装配层转发
        ERROR_RECOVERABLE 事件（R11/R12 可见，绝不静默跳过）。
        """
        end = _trading_day_text(today)
        filled: list[str] = []
        created_at = _utc_now_text(now)
        for day in calendar.days:
            if day >= end:
                continue
            amounts = (derived or {}).get(day)
            with self._write() as db:
                exists = db.execute(
                    "SELECT 1 FROM daily_nav_snapshot WHERE trading_day = ?", (day,),
                ).fetchone()
                if exists is not None:
                    continue
                if amounts is None:
                    nav_text, cash_text, mv_text = "", "", ""
                else:
                    nav_text = _decimal_text(amounts[0], field="nav")
                    cash_text = _decimal_text(amounts[1], field="cash")
                    mv_text = _decimal_text(amounts[2], field="market_value")
                db.execute(
                    "INSERT INTO daily_nav_snapshot"
                    " (trading_day, nav, cash, market_value, status, marks_digest,"
                    "  source, created_at) VALUES (?,?,?,?,?,?,?,?)",
                    (day, nav_text, cash_text, mv_text, STATUS_INCOMPLETE, None,
                     SOURCE_RECOVERY_DERIVED, created_at),
                )
                db.execute(
                    "INSERT OR IGNORE INTO nav_snapshot_recovery"
                    " (trading_day, reason, created_at) VALUES (?,?,?)",
                    (day, "MISSING_SNAPSHOT_BACKFILLED", created_at),
                )
            filled.append(day)
        return filled

    @profile_store_sqlite_operation
    def recovery_gaps(self) -> list[dict[str, Any]]:
        """缺口清单（诊断/R11/R12 可见性）。"""
        if not self._has_table("nav_snapshot_recovery"):
            return []
        with self._read() as db:
            rows = db.execute(
                "SELECT trading_day, reason, created_at FROM nav_snapshot_recovery"
                " ORDER BY trading_day"
            ).fetchall()
        return [{"trading_day": r[0], "reason": r[1], "created_at": r[2]} for r in rows]

    # -- R12 high_water_mark --------------------------------------------------

    @profile_store_sqlite_operation
    def read_high_water_mark(self, account_id: str = "default") -> str | None:
        if not self._has_table("high_water_mark"):
            return None
        with self._read() as db:
            row = db.execute(
                "SELECT value FROM high_water_mark WHERE account_key = ?", (account_id,),
            ).fetchone()
        return None if row is None else str(row[0])

    @profile_store_sqlite_commit
    def update_high_water_mark(
        self, account_id: str, nav: str, *, now: datetime | None = None,
    ) -> str:
        """只升不降；返回生效值。锚含初始净值（首次以当前净值立锚）。"""
        key = str(account_id)
        value_text = _decimal_text(nav, field="high_water_mark")
        updated_at = _utc_now_text(now)
        with self._write() as db:
            row = db.execute(
                "SELECT value FROM high_water_mark WHERE account_key = ?", (key,),
            ).fetchone()
            if row is None:
                db.execute(
                    "INSERT INTO high_water_mark (account_key, value, updated_at)"
                    " VALUES (?,?,?)", (key, value_text, updated_at),
                )
                return value_text
            if Decimal(value_text) > Decimal(str(row[0])):
                db.execute(
                    "UPDATE high_water_mark SET value = ?, updated_at = ?"
                    " WHERE account_key = ?", (value_text, updated_at, key),
                )
                return value_text
            return str(row[0])


def daily_pnl(current_nav: str, prior_snapshot: Mapping[str, Any] | None) -> Decimal | str:
    """当日净盈亏 = 当前权威净值 − 上一交易日快照 nav（纯函数）。

    返回 Decimal（元，两位小数）或 PNL_MISSING_BASELINE（基准缺失：无快照 /
    status != INDICATIVE / nav 非法——缺失态上层显示「—（基准缺失）」，R2/R11
    当日判定 fail-closed，Q4① 与 D4 同向）。
    """
    if not isinstance(prior_snapshot, Mapping):
        return PNL_MISSING_BASELINE
    if prior_snapshot.get("status") != STATUS_INDICATIVE:
        return PNL_MISSING_BASELINE
    try:
        prior_nav = Decimal(str(prior_snapshot["nav"]))
        current = Decimal(str(current_nav))
    except (InvalidOperation, ValueError, KeyError):
        return PNL_MISSING_BASELINE
    if not prior_nav.is_finite() or not current.is_finite():
        return PNL_MISSING_BASELINE
    return (current - prior_nav).quantize(_CENT)


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Check NAV rows with the source owner's parser and no constructor/DDL."""
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    required = {"daily_nav_snapshot", "nav_snapshot_recovery", "high_water_mark"}
    if not tables & required:
        return {"validator_id": "DailyNavSnapshotStore.readonly_rows/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"snapshot_count": 0}}
    if not required <= tables:
        return {"validator_id": "DailyNavSnapshotStore.readonly_rows/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_NAV_SCHEMA_VERSION_UNVERIFIED", "facts": {}}
    columns = {row[1] for row in db.execute("PRAGMA table_info(daily_nav_snapshot)")}
    required_columns = set(_ROW_COLUMNS.split(", "))
    if not required_columns <= columns:
        return {"validator_id": "DailyNavSnapshotStore.readonly_rows/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_NAV_SCHEMA_VERSION_UNVERIFIED", "facts": {}}
    count = 0
    for row in db.execute(_SELECT + " ORDER BY trading_day"):
        value = dict(zip(_ROW_COLUMNS.split(", "), row))
        if value["status"] not in _VALID_STATUSES or value["source"] not in _VALID_SOURCES:
            raise ValueError("PROFILE_BACKUP_NAV_ROW_INVALID")
        for name in ("nav", "cash", "market_value"):
            amount = value[name]
            if amount not in (None, ""):
                try:
                    parsed = Decimal(amount)
                except (InvalidOperation, TypeError) as exc:
                    raise ValueError("PROFILE_BACKUP_NAV_AMOUNT_INVALID") from exc
                if not parsed.is_finite():
                    raise ValueError("PROFILE_BACKUP_NAV_AMOUNT_INVALID")
        if value["observation"] is not None:
            try:
                DailyNavSnapshotStore._observation_facts(json.loads(value["observation"]))
            except Exception as exc:
                raise ValueError("PROFILE_BACKUP_NAV_OBSERVATION_INVALID") from exc
        count += 1
    watermark_count = 0
    for account_key, value, _updated_at in db.execute("SELECT account_key,value,updated_at FROM high_water_mark"):
        try:
            parsed = Decimal(value)
        except (InvalidOperation, TypeError) as exc:
            raise ValueError("PROFILE_BACKUP_NAV_WATERMARK_INVALID") from exc
        if not account_key or not parsed.is_finite():
            raise ValueError("PROFILE_BACKUP_NAV_WATERMARK_INVALID")
        watermark_count += 1
    recovery_count = db.execute("SELECT COUNT(*) FROM nav_snapshot_recovery").fetchone()[0]
    outcome = "UNVERIFIED"
    return {"validator_id": "DailyNavSnapshotStore.readonly_rows/1", "result": outcome,
            "detail_code": "PROFILE_BACKUP_NAV_SCHEMA_NOT_EXACT",
            "facts": {"snapshot_count": count, "recovery_count": recovery_count,
                      "high_water_mark_count": watermark_count, "row_validation_result": "PASS"}}


def verify_profile_backup_connection_v2(
    db: sqlite3.Connection, *, deadline_monotonic: float, batch_size: int = 128,
    max_rows: int = 100000,
) -> dict[str, Any]:
    """Bounded /4 row audit. It uses only the supplied read-only transaction."""
    validator_id = "DailyNavSnapshotStore.readonly_rows/2"
    schema_id = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
    counts = {"daily_nav_snapshot": 0, "nav_snapshot_recovery": 0, "high_water_mark": 0}

    def result(outcome: str, detail: str | None, facts: dict[str, Any]) -> dict[str, Any]:
        return {"validator_id": validator_id, "result": outcome, "detail_code": detail, "facts": facts}

    def unknown() -> dict[str, Any]:
        return result("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", {})

    class _Unknown(Exception):
        pass

    class _KnownFailure(Exception):
        def __init__(self, code: str):
            self.code = code

    try:
        if (type(db) is not sqlite3.Connection or type(deadline_monotonic) not in (int, float)
                or type(batch_size) is not int or not 1 <= batch_size <= 128
                or type(max_rows) is not int or not 1 <= max_rows <= 100000):
            return unknown()
        import math as _backup_math
        import time as _backup_time
        deadline = float(deadline_monotonic)
        if not _backup_math.isfinite(deadline) or not db.in_transaction:
            return unknown()
        query_only = db.execute("PRAGMA query_only").fetchone()
        if query_only is None or type(query_only[0]) is not int or query_only[0] != 1:
            return unknown()
        old_row_factory = db.row_factory
        db.row_factory = sqlite3.Row
        total_rows = [0]

        def scan(sql: str):
            if _backup_time.monotonic() >= deadline:
                raise _Unknown
            cursor = db.execute(sql)
            while True:
                if _backup_time.monotonic() >= deadline:
                    raise _Unknown
                batch = cursor.fetchmany(batch_size)
                if _backup_time.monotonic() >= deadline:
                    raise _Unknown
                if not batch:
                    return
                total_rows[0] += len(batch)
                if total_rows[0] > max_rows:
                    raise _Unknown
                for row in batch:
                    if any(type(cell) is str and len(cell.encode("utf-8")) > 1024 * 1024 for cell in row):
                        raise _Unknown
                    yield row

        def aware(value: Any) -> bool:
            if type(value) is not str:
                return False
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                return parsed.tzinfo is not None and parsed.utcoffset() is not None
            except (TypeError, ValueError, OverflowError):
                return False

        def amount(value: Any, *, allow_empty: bool) -> Decimal | None:
            if type(value) is not str:
                raise _KnownFailure("PROFILE_BACKUP_NAV_AMOUNT_INVALID")
            if value == "" and allow_empty:
                return None
            try:
                parsed = Decimal(value)
            except (InvalidOperation, TypeError, ValueError, ArithmeticError) as exc:
                raise _KnownFailure("PROFILE_BACKUP_NAV_AMOUNT_INVALID") from exc
            if not parsed.is_finite():
                raise _KnownFailure("PROFILE_BACKUP_NAV_AMOUNT_INVALID")
            return parsed

        snapshots: dict[str, dict[str, Any]] = {}
        source_unverified = False
        account_unverified = False
        row_result = "PASS"
        for row in scan(_SELECT + " ORDER BY trading_day"):
            counts["daily_nav_snapshot"] += 1
            value = dict(row)
            day = value.get("trading_day")
            if type(day) is not str:
                raise _KnownFailure("PROFILE_BACKUP_NAV_ROW_INVALID")
            try:
                if date.fromisoformat(day).isoformat() != day:
                    raise ValueError
            except (TypeError, ValueError, OverflowError) as exc:
                raise _KnownFailure("PROFILE_BACKUP_NAV_ROW_INVALID") from exc
            status, source = value.get("status"), value.get("source")
            if type(status) is not str or status not in _VALID_STATUSES or type(source) is not str or source not in _VALID_SOURCES:
                raise _KnownFailure("PROFILE_BACKUP_NAV_ROW_INVALID")
            if status == STATUS_UNAVAILABLE:
                raise _KnownFailure("PROFILE_BACKUP_NAV_ROW_INVALID")
            for key in ("nav", "cash", "market_value"):
                value[key] = amount(value.get(key), allow_empty=status == STATUS_INCOMPLETE)
                if status == STATUS_INDICATIVE and value[key] is None:
                    raise _KnownFailure("PROFILE_BACKUP_NAV_AMOUNT_INVALID")
            if value.get("marks_digest") is not None and type(value["marks_digest"]) is not str:
                raise _KnownFailure("PROFILE_BACKUP_NAV_ROW_INVALID")
            if not aware(value.get("created_at")):
                raise _KnownFailure("PROFILE_BACKUP_NAV_ROW_INVALID")
            observation_text = value.get("observation")
            if observation_text is not None:
                if type(observation_text) is not str:
                    raise _KnownFailure("PROFILE_BACKUP_NAV_OBSERVATION_INVALID")
                try:
                    observation = json.loads(observation_text, parse_constant=lambda _v: (_ for _ in ()).throw(ValueError()))
                except (ValueError, json.JSONDecodeError) as exc:
                    raise _KnownFailure("PROFILE_BACKUP_NAV_OBSERVATION_INVALID") from exc
                try:
                    DailyNavSnapshotStore._observation_facts(observation)
                except DailyNavSnapshotError as exc:
                    raise _KnownFailure("PROFILE_BACKUP_NAV_OBSERVATION_INVALID") from exc
                value["observation"] = observation
            if source == SOURCE_QUALIFIED_LEDGER_VALUATION:
                if DailyNavSnapshotStore.qualified_facts(value) is None:
                    raise _KnownFailure("PROFILE_BACKUP_NAV_OBSERVATION_INVALID")
            if source != SOURCE_QUALIFIED_LEDGER_VALUATION:
                source_unverified = True
            # No account key is stored on daily snapshots; embedded account claims
            # are not an independent profile/ledger join.
            account_unverified = True
            snapshots[day] = value

        for row in scan("SELECT trading_day,reason,created_at FROM nav_snapshot_recovery ORDER BY trading_day"):
            counts["nav_snapshot_recovery"] += 1
            day, reason, created_at = row
            if type(day) is not str or type(reason) is not str or not aware(created_at):
                raise _KnownFailure("PROFILE_BACKUP_NAV_RECOVERY_INVALID")
            try:
                if date.fromisoformat(day).isoformat() != day:
                    raise ValueError
            except (TypeError, ValueError, OverflowError) as exc:
                raise _KnownFailure("PROFILE_BACKUP_NAV_RECOVERY_INVALID") from exc
            snapshot = snapshots.get(day)
            if (reason != "MISSING_SNAPSHOT_BACKFILLED" or snapshot is None
                    or snapshot["status"] != STATUS_INCOMPLETE
                    or snapshot["source"] != SOURCE_RECOVERY_DERIVED
                    or snapshot["created_at"] != created_at):
                raise _KnownFailure("PROFILE_BACKUP_NAV_RECOVERY_INVALID")

        for row in scan("SELECT account_key,value,updated_at FROM high_water_mark ORDER BY account_key"):
            counts["high_water_mark"] += 1
            account_key, value_text, updated_at = row
            if type(account_key) is not str or type(value_text) is not str or not aware(updated_at):
                raise _KnownFailure("PROFILE_BACKUP_NAV_WATERMARK_INVALID")
            try:
                parsed = Decimal(value_text)
            except (InvalidOperation, ValueError, ArithmeticError) as exc:
                raise _KnownFailure("PROFILE_BACKUP_NAV_WATERMARK_INVALID") from exc
            if not parsed.is_finite():
                raise _KnownFailure("PROFILE_BACKUP_NAV_WATERMARK_INVALID")
            account_unverified = True

        codes: set[str] = set()
        if source_unverified:
            codes.add("PROFILE_BACKUP_NAV_SOURCE_ANCHOR_UNVERIFIED")
        if account_unverified:
            codes.add("PROFILE_BACKUP_NAV_ACCOUNT_REFERENCE_UNVERIFIED")
        if codes:
            row_result = "PASS"
        anchor_result = "UNVERIFIED" if codes else "PASS"
        facts = {"schema_id": schema_id, "row_counts": counts, "row_validation_result": row_result,
                 "anchor_result": anchor_result, "anchor_codes": sorted(codes)}
        detail = sorted(codes)[0] if codes else None
        outcome = "PASS" if row_result == "PASS" and anchor_result == "PASS" else "UNVERIFIED"
        return result(outcome, detail, facts)
    except _KnownFailure as exc:
        return result("FAIL", exc.code, {})
    except Exception:
        return unknown()
    finally:
        if type(db) is sqlite3.Connection:
            try:
                db.row_factory = old_row_factory
            except UnboundLocalError:
                pass
