"""每轮额度账（RoundQuotaLedger，T04）。

方案 B（DEC-020）：产品实例绑定 PaperLedgerStore，只读投影已审计订单，
额度准入与订单/命令回执由 Ledger 同事务提交。这里复用纯 caps/preflight。
无 ledger 的旧接口仅供遗留格式核查与受控组件测试，不能作为产品提交者。

并发边界（fix SEC-5/C5）：
- 实例级 threading.RLock 在初始化时创建，覆盖三类调用线程（调度 runner、
  HTTP handler 每请求一线程、装配/恢复路径）的全部写路径与读快照；
- reservation_key 即既有命令幂等键（自动链 intent-<sha256>，手动链
  manual-<sha256>，replace 链 replace-<旧键>）：同键重试返回首次结果不双扣，
  与实例锁互补、都不可省。

数量一律整数股（1 手=100 股仅 UI 对照，H7）；金额一律字符串 Decimal（元，
CNY）；时间为 ISO8601 UTC。错误码全部取自 PLAN v2 错误码词表英文常量。
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import threading
import time as _time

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

__all__ = ["RoundQuotaLedger", "RoundQuotaLedgerError"]

_VALID_STATES = ("ACTIVE", "SETTLED", "RELEASED", "UNKNOWN")


def _profile_backup_v8_canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


@dataclass(frozen=True)
class RoundQuotaAdmission:
    """Trusted, immutable admission carried by the existing Ledger command.

    Caps are a tuple so a caller cannot change them between evaluation and commit.
    Historical commands without this field keep their original canonical bytes.
    """

    account_id: str
    ledger_version: int
    round_key: str
    trading_day: str
    risk_policy_version: int
    caps: tuple[tuple[str, object], ...] = ()
    input_digest: str = ""

    def persisted(self) -> dict:
        return dict(account_id=self.account_id, ledger_version=self.ledger_version,
                    round_key=self.round_key, trading_day=self.trading_day,
                    risk_policy_version=self.risk_policy_version, caps=dict(self.caps),
                    input_digest=self.input_digest)

    @classmethod
    def from_payload(cls, value: dict) -> RoundQuotaAdmission:
        if type(value) is not dict or set(value) != {
            "account_id", "ledger_version", "round_key", "trading_day",
            "risk_policy_version", "caps", "input_digest",
        }:
            raise RoundQuotaLedgerError("RISK_ADMISSION_INVALID")
        for name in ("account_id", "round_key"):
            RoundQuotaLedger._validate_key(value[name], name)
        for name, minimum in (("ledger_version", 0), ("risk_policy_version", 1)):
            if type(value[name]) is not int or value[name] < minimum:
                raise RoundQuotaLedgerError("RISK_ADMISSION_INVALID", name)
        from datetime import date
        if not isinstance(value["trading_day"], str) or date.fromisoformat(value["trading_day"]).isoformat() != value["trading_day"]:
            raise RoundQuotaLedgerError("RISK_ADMISSION_INVALID", "trading_day")
        digest = value["input_digest"]
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise RoundQuotaLedgerError("RISK_ADMISSION_INVALID", "input_digest")
        normalized = RoundQuotaLedger._normalize_caps(value["caps"])
        caps = tuple(sorted((k, str(v) if isinstance(v, Decimal) else v) for k, v in normalized.items()))
        return cls(value["account_id"], value["ledger_version"], value["round_key"],
                   value["trading_day"], value["risk_policy_version"], caps, digest)


def order_round_binding(order):
    """Only a Ledger-verified admission or historical SOURCE_ONLY attribution."""
    return order.get("risk_admission") or order.get("historical_round_attribution")


def ledger_quota_usage(state: dict, round_key: str, *, exclude_order_id: str | None = None) -> dict:
    """Project audited accepted orders; pending outcomes retain conservative occupancy.

    Accepted count includes cancelled/replaced/expired orders. Only quantities and
    money are released by a certain non-fill terminal outcome. No parallel counters.
    """
    released_states = {
        "CANCELLED", "REPLACED", "NO_FILL", "NO_EVENT", "EXPIRED_UNFILLED",
        "EXPIRED_PARTIAL",
    }
    partial_release_states = {"CANCELLED", "REPLACED", "EXPIRED_PARTIAL", "NO_EVENT", "EXPIRED_UNFILLED"}
    orders = dict(state["orders"])
    pending = state.get("pending_commit")
    if pending:
        # A pending cancel/replace may not release its pre-command occupation.
        for key, order in pending["before_state"]["orders"].items():
            if key not in orders or (order["state"] not in released_states
                                     and orders[key]["state"] in released_states):
                orders[key] = order
    used = dict(bought_qty=0, sold_qty=0, total_qty=0, orders_used=0, buy_amount="0", unknown=False)
    amount = Decimal(0)
    for key, order in orders.items():
        admission = order_round_binding(order)
        if not admission or admission["round_key"] != round_key:
            continue
        used["orders_used"] += 1
        used["unknown"] |= bool(pending)
        if key == exclude_order_id:
            continue
        terms = order["terms"]
        progress = order.get("fill_progress")
        if order["state"] in released_states:
            if order["state"] not in partial_release_states or type(progress) is not dict:
                continue
            qty = progress.get("filled_quantity")
            if type(qty) is not int or qty <= 0:
                continue
        else:
            # A live partial order still occupies its full accepted quota until
            # the unfilled remainder is explicitly released.
            qty = terms["quantity"]
        used["total_qty"] += qty
        if terms["side"] == "BUY":
            used["bought_qty"] += qty
            full_amount = (Decimal(order["quota_amount"]) if "risk_admission" in order
                           else Decimal(terms["limit_price"]) * terms["quantity"])
            amount += full_amount * qty / terms["quantity"]
        else:
            used["sold_qty"] += qty
    used["buy_amount"] = str(amount)
    return used


class RoundQuotaLedgerError(ValueError):
    """额度账稳定错误：code 为错误码词表英文常量，message 浏览器安全。"""

    def __init__(self, code: str, message: str = "", details: dict | None = None) -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.details = details or {}


def _now() -> str:
    """ISO8601 UTC 时间戳（秒级；可信时钟来源由装配层保证）。"""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _decimal_text(value: object) -> str:
    """金额入参校验：接受 int/float/str，归一为字符串 Decimal（元）。"""
    if isinstance(value, bool) or value is None:
        raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "amount")
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError, ArithmeticError) as exc:
        raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "amount") from exc
    if not amount.is_finite() or amount < 0:
        # 负金额=格式非法（两码分工：数值越界归 FIELD_INVALID 入参面）
        raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "amount")
    return str(amount)


def _int_qty(value: object) -> int:
    """数量入参校验：整数股；负数/非法类型拒绝（0 合法，代表无数量占用）。"""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "quantity")
    return int(value)


def _int_cap(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "cap")
    return int(value)


_PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_LOCK = threading.RLock()
_PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_ISSUED = threading.local()


def _round_quota_successor_registry() -> dict[int, tuple[object, dict[str, object]]]:
    """Return and prune only this thread's issued RoundQuota successor rows."""
    registry = getattr(_PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry
class RoundQuotaLedger:
    """每轮额度账：预留/结算/释放/未知挂起/原子替换/启动对账。"""

    _PROFILE_BACKUP_V8_OWNER_SCHEMA = "RoundQuotaLedger.semantic-projection/2"
    _PROFILE_BACKUP_V8_OWNER_VERSION = 2

    def __init__(self, path: str | Path, *, profile_lease: ProfileLease, ledger=None):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, path)
        self.path = self._profile_store_target
        assert_sqlite_owned_paths(self.path, allow_missing=True)
        # 实例级互斥（fix SEC-5/C5）：初始化时创建，非方法内懒加载
        self._lock = threading.RLock()
        self._ledger = ledger
        if ledger is not None:
            # Do not accept a caller object that merely advertises a matching
            # lease. Product binding is the exact original PaperLedgerStore
            # instance and its exact owner object.
            from aq_next.persistence.ledger import PaperLedgerStore

            if type(ledger) is not PaperLedgerStore:
                raise RoundQuotaLedgerError("LEDGER_BINDING_INVALID")
            if ledger.profile_lease is not profile_lease:
                raise RoundQuotaLedgerError("PROFILE_LEASE_MISMATCH")
            self.assert_legacy_clear()

    @profile_store_sqlite_operation
    def assert_legacy_clear(self):
        """Never delete or guess associations for pre-B occupation or accepted counts."""
        if not self.path.exists():
            return
        assert_sqlite_owned_paths(self.path, allow_missing=False)
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
            names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "round_quota_reservation" in names:
                columns = {row[1] for row in db.execute("PRAGMA table_info(round_quota_reservation)")}
                if "state" not in columns:
                    raise RoundQuotaLedgerError("QUOTA_MIGRATION_REQUIRED")
                if db.execute("SELECT 1 FROM round_quota_reservation WHERE state <> 'RELEASED' LIMIT 1").fetchone():
                    raise RoundQuotaLedgerError("QUOTA_MIGRATION_REQUIRED")
            if "round_quota" in names and db.execute("SELECT 1 FROM round_quota WHERE orders_used <> 0 LIMIT 1").fetchone():
                raise RoundQuotaLedgerError("QUOTA_MIGRATION_REQUIRED")

    def _require_legacy_writer(self):
        if self._ledger is not None:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_COMMAND_REQUIRED")

    # ------------------------------------------------------------------ 基础

    def _connect(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        return db

    def _has_table(self, name: str) -> bool:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return False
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
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_ROOT_INVALID") from exc
        if (type(device_id) is not int or type(file_id) is not int
                or type(binding) is not str or re.fullmatch(r"[0-9a-f]{64}", binding) is None):
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_ROOT_INVALID")
        return {"profile_binding_sha256": binding, "volume_id": str(device_id), "file_id": str(file_id)}

    @classmethod
    def _profile_backup_v8_namespace_witness(cls, db):
        """Validate and bind the exact shared Risk namespace inventory."""
        from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

        schema_id = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
        try:
            quota_objects = db.execute(
                "SELECT 1 FROM main.sqlite_master WHERE "
                "lower(tbl_name) IN ('round_quota','round_quota_reservation') "
                "OR lower(name)='ix_quota_reservation_round' LIMIT 1"
            ).fetchone()
            if quota_objects is not None:
                # A present Quota namespace is proved by the original owner's
                # bounded /2 row validator below. V8's shared schema contract
                # is required to prove absence, where peer context matters.
                return "PRESENT", None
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
                or result.get("result") != "PASS"
                or type(facts) is not dict
                or type(states) is not dict
                or set(states) != expected_states
                or any(value not in {"PRESENT", "SHARED_NAMESPACE_ABSENT"}
                       for value in states.values())
            ):
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SHARED_SCHEMA_UNVERIFIED")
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
            return states["RoundQuotaLedger"], witness
        except RoundQuotaLedgerError:
            raise
        except Exception as exc:
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SHARED_SCHEMA_UNVERIFIED") from exc

    @classmethod
    def _profile_backup_v8_semantic_projection_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Return all quota values plus the ordinary V8 cut row.

        The dictionary is complete semantic inspection data, not a sealed
        owner proof. Shared-namespace absence is accepted only after the
        existing global Risk verifier succeeds.
        """
        namespace_state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
        if namespace_state == "SHARED_NAMESPACE_ABSENT":
            owner_row = cls._profile_backup_v8_file_absent_owner_row(
                expected_account_id=expected_account_id,
                source_root_identity=source_root_identity,
                profile_lease_generation=profile_lease_generation,
                absence_kind="SHARED_NAMESPACE_ABSENT",
                namespace_witness=namespace_witness,
            )
            return {
                "owner_id": "RoundQuotaLedger",
                "owner_row": owner_row,
                "disposition": "NOT_INITIALIZED",
                "absence_kind": "SHARED_NAMESPACE_ABSENT",
                "semantic_payload": {
                    "account_id": expected_account_id,
                    "namespace_witness": namespace_witness,
                },
            }
        owner_row = cls._profile_backup_v8_cut_owner_row_from_connection(
            db, expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            namespace_witness=namespace_witness,
        )
        old_row_factory = db.row_factory
        db.row_factory = sqlite3.Row
        try:
            rounds = [dict(row) for row in db.execute(
                "SELECT round_key,trading_day,risk_policy_version,bought_qty,sold_qty,total_qty,"
                "orders_used,buy_amount,updated_at FROM round_quota ORDER BY round_key"
            )]
            reservations = [dict(row) for row in db.execute(
                "SELECT reservation_key,round_key,symbol,side,qty,amount,state,created_at,updated_at "
                "FROM round_quota_reservation ORDER BY reservation_key"
            )]
        finally:
            db.row_factory = old_row_factory
        return {
            "owner_id": "RoundQuotaLedger",
            "owner_row": owner_row,
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {
                "account_id": expected_account_id,
                "namespace_witness": namespace_witness,
                "round_quota": rounds,
                "round_quota_reservation": reservations,
            },
        }

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id, target_snapshot_cut,
    ):
        """Read complete quota semantics under the shared target snapshot cut."""
        if type(self) is not RoundQuotaLedger:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(target_snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "paper-risk.sqlite3":
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PARTIAL_STORE")
                owner_row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(target_snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PARTIAL_STORE")
                return {
                    "owner_id": "RoundQuotaLedger",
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
            raise RoundQuotaLedgerError(exc.code) from exc
        except PathGuardError as exc:
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PATH_UNTRUSTED") from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute complete quota semantics from the immutable source copy."""
        if cls is not RoundQuotaLedger:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper-risk.sqlite3":
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
                owner_row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
                return {
                    "owner_id": "RoundQuotaLedger",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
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
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
            return projection
        except RoundQuotaLedgerError:
            raise
        except Exception as exc:
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_RECOMPUTE_FAILED") from exc

    @classmethod
    def _profile_backup_v8_cut_owner_row_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation, namespace_witness=None,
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
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_BINDING_INVALID")
        try:
            namespace_state, current_witness = cls._profile_backup_v8_namespace_witness(db)
            if namespace_witness is not None and namespace_witness != current_witness:
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SHARED_SCHEMA_UNVERIFIED")
            namespace_witness = current_witness
            if namespace_state == "SHARED_NAMESPACE_ABSENT":
                return cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                    absence_kind="SHARED_NAMESPACE_ABSENT",
                    namespace_witness=namespace_witness,
                )
            if namespace_state != "PRESENT":
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SHARED_SCHEMA_UNVERIFIED")
            result = verify_profile_backup_connection_v2(
                db, deadline_monotonic=_time.monotonic() + 30.0,
                batch_size=128, max_rows=100000,
            )
            facts = result.get("facts") if type(result) is dict else None
            if type(facts) is not dict or facts.get("row_validation_result") != "PASS":
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_ROWS_UNVERIFIED")
            expected_columns = {
                "round_quota": (
                    "round_key", "trading_day", "risk_policy_version", "bought_qty",
                    "sold_qty", "total_qty", "orders_used", "buy_amount", "updated_at",
                ),
                "round_quota_reservation": (
                    "reservation_key", "round_key", "symbol", "side", "qty", "amount",
                    "state", "created_at", "updated_at",
                ),
            }
            for table, expected in expected_columns.items():
                columns = tuple(row[1] for row in db.execute(f"PRAGMA table_info({table})"))
                if columns != expected:
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SCHEMA_INVALID")
            old_row_factory = db.row_factory
            db.row_factory = sqlite3.Row
            try:
                rounds = [dict(row) for row in db.execute(
                    "SELECT round_key,trading_day,risk_policy_version,bought_qty,sold_qty,total_qty,"
                    "orders_used,buy_amount,updated_at FROM round_quota ORDER BY round_key"
                )]
                reservations = [dict(row) for row in db.execute(
                    "SELECT reservation_key,round_key,symbol,side,qty,amount,state,created_at,updated_at "
                    "FROM round_quota_reservation ORDER BY reservation_key"
                )]
            finally:
                db.row_factory = old_row_factory
        except RoundQuotaLedgerError:
            raise
        except Exception as exc:
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_HEAD_INVALID") from exc
        state_digest = hashlib.sha256(_profile_backup_v8_canonical({
            "round_quota": rounds, "round_quota_reservation": reservations,
        }).encode("utf-8")).hexdigest()
        financial_digest = hashlib.sha256(_profile_backup_v8_canonical({
            "round_quota": [{key: row[key] for key in (
                "round_key", "risk_policy_version", "bought_qty", "sold_qty", "total_qty",
                "orders_used", "buy_amount",
            )} for row in rounds],
            "reservations": [{key: row[key] for key in (
                "reservation_key", "round_key", "symbol", "side", "qty", "amount", "state",
            )} for row in reservations],
        }).encode("utf-8")).hexdigest()
        # This owner has no native append-only audit table. The exact table
        # state digests above bind every reservation and round value; do not
        # invent an audit sequence or a legal event chain.
        owner_head = {
            "owner_id": "RoundQuotaLedger",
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
            "owner_id": "RoundQuotaLedger",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": ["paper-risk.sqlite3"],
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(
                _profile_backup_v8_canonical(owner_head).encode("utf-8")
            ).hexdigest(),
            "validation_result": "PASS",
        }

    @classmethod
    def _profile_backup_v8_shared_namespace_present(cls, db) -> bool:
        """Compatibility wrapper; V8 schema/2 owns shared namespace proof."""
        return cls._profile_backup_v8_namespace_witness(db)[0] == "PRESENT"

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
        if cls is not RoundQuotaLedger:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_ORIGINAL_OWNER_REQUIRED")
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
            owner_id="RoundQuotaLedger",
            owner_path="paper-risk.sqlite3",
            error_cls=RoundQuotaLedgerError,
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
            owner_seal=_PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_SEAL,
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
        with _PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_LOCK:
            _round_quota_successor_registry()[id(row)] = (row, facts)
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
        if cls is not RoundQuotaLedger:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_ORIGINAL_OWNER_REQUIRED")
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
                or value.owner_id != "RoundQuotaLedger"
                or value.owner_seal is not _PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise RoundQuotaLedgerError("QUOTA_LEDGER_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_ROUND_QUOTA_SUCCESSOR_LOCK:
                issued = _round_quota_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise RoundQuotaLedgerError("QUOTA_LEDGER_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RoundQuotaLedgerError("QUOTA_LEDGER_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            source_rows = [
                row for row in evidence.owners if row.owner_id == "RoundQuotaLedger"
            ]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise RoundQuotaLedgerError("QUOTA_LEDGER_OWNER_SUCCESSOR_STALE")
            fresh_material = prepare_owner_successor(
                owner_cls=cls,
                owner_id="RoundQuotaLedger",
                owner_path="paper-risk.sqlite3",
                error_cls=RoundQuotaLedgerError,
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
                owner_id="RoundQuotaLedger",
                error_cls=RoundQuotaLedgerError,
                material=facts["material"],
                fresh_material=fresh_material,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RoundQuotaLedgerError("QUOTA_LEDGER_OWNER_SUCCESSOR_STALE")
        except RoundQuotaLedgerError:
            raise
        except Exception as exc:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_OWNER_SUCCESSOR_STALE") from exc

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut, expected_account_id,
    ):
        """Capture quota rows inside the exact source ProfileLease cut."""
        if type(self) is not RoundQuotaLedger:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "paper-risk.sqlite3":
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PARTIAL_STORE")
                row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PARTIAL_STORE")
                return row
            with self._lock, closing(sqlite3.connect(
                bound_path.as_uri() + "?mode=ro", uri=True, timeout=5, isolation_level=None,
            )) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                namespace_state, namespace_witness = self._profile_backup_v8_namespace_witness(db)
                if namespace_state == "PRESENT":
                    row = self._profile_backup_v8_cut_owner_row_from_connection(
                        db, expected_account_id=expected_account_id,
                        source_root_identity=root_identity,
                        profile_lease_generation=snapshot_cut.generation,
                        namespace_witness=namespace_witness,
                    )
                else:
                    row = self._profile_backup_v8_file_absent_owner_row(
                        expected_account_id=expected_account_id,
                        source_root_identity=root_identity,
                        profile_lease_generation=snapshot_cut.generation,
                        absence_kind="SHARED_NAMESPACE_ABSENT",
                        namespace_witness=namespace_witness,
                    )
                db.commit()
            lease.assert_snapshot_cut(snapshot_cut)
            return row
        except ProfileLeaseError as exc:
            raise RoundQuotaLedgerError(exc.code) from exc
        except PathGuardError as exc:
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_PATH_UNTRUSTED") from exc

    @classmethod
    def _profile_backup_v8_file_absent_owner_row(
        cls, *, expected_account_id, source_root_identity, profile_lease_generation,
        absence_kind="FILE_ABSENT", namespace_witness=None,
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
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_BINDING_INVALID")
        if absence_kind not in ("FILE_ABSENT", "SHARED_NAMESPACE_ABSENT"):
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_ABSENCE_KIND_INVALID")
        if absence_kind == "SHARED_NAMESPACE_ABSENT":
            states = (
                namespace_witness.get("owner_namespace_states")
                if type(namespace_witness) is dict else None
            )
            if (
                type(namespace_witness) is not dict
                or set(namespace_witness) != {
                    "schema_id", "validator_id", "detail_code", "sqlite_version",
                    "schema_objects_checked", "owner_namespace_states",
                    "schema_validation_sha256",
                }
                or namespace_witness.get("schema_id")
                != "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
                or namespace_witness.get("validator_id") != "SQLiteOwnerSchema/2"
                or type(namespace_witness.get("schema_validation_sha256")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", namespace_witness["schema_validation_sha256"]) is None
                or type(states) is not dict
                or set(states) != {
                    "RiskLockStore", "RiskPolicyStore", "RiskEventStream",
                    "DailyNavSnapshotStore", "RoundQuotaLedger",
                }
                or states.get("RoundQuotaLedger") != "SHARED_NAMESPACE_ABSENT"
            ):
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SHARED_SCHEMA_UNVERIFIED")
        owned_paths = [] if absence_kind == "FILE_ABSENT" else ["paper-risk.sqlite3"]
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "RoundQuotaLedger",
            "disposition": "NOT_INITIALIZED",
            "absence_kind": absence_kind,
            "owned_path": "paper-risk.sqlite3",
            "account_id": expected_account_id,
            "source_root_identity": root,
            "profile_lease_generation": profile_lease_generation,
        }
        if namespace_witness is not None:
            record["namespace_witness"] = namespace_witness
        head_sha256 = hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        return {
            "owner_id": "RoundQuotaLedger",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": owned_paths,
            "disposition": "NOT_INITIALIZED",
            "head_sha256": head_sha256,
            "validation_result": "PASS",
        }

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute only the quota owner row from its staged immutable DB."""
        if cls is not RoundQuotaLedger:
            raise RoundQuotaLedgerError("QUOTA_LEDGER_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper-risk.sqlite3":
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
                row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
                return row
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
            from aq_next.persistence.profile_backup import _Deadline, _readonly_database
            with closing(_readonly_database(path, _Deadline(30.0), immutable=True)) as db:
                db.execute("BEGIN")
                namespace_state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
                if namespace_state == "PRESENT":
                    row = cls._profile_backup_v8_cut_owner_row_from_connection(
                        db, expected_account_id=expected_account_id,
                        source_root_identity=source_root_identity,
                        profile_lease_generation=profile_lease_generation,
                        namespace_witness=namespace_witness,
                    )
                else:
                    row = cls._profile_backup_v8_file_absent_owner_row(
                        expected_account_id=expected_account_id,
                        source_root_identity=source_root_identity,
                        profile_lease_generation=profile_lease_generation,
                        absence_kind="SHARED_NAMESPACE_ABSENT",
                        namespace_witness=namespace_witness,
                    )
                db.commit()
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED")
            return row
        except RoundQuotaLedgerError:
            raise
        except Exception as exc:
            raise RoundQuotaLedgerError("PROFILE_BACKUP_QUOTA_RECOMPUTE_FAILED") from exc

    @profile_store_sqlite_commit
    def _ensure(self) -> None:
        """建表与迁移（幂等）。DDL 与 PLAN v2 契约逐字一致。"""
        parent = self.path.parent
        if str(parent):
            self._profile_lease.assert_store_path(self.path)
            parent.mkdir(parents=True, exist_ok=True)
            assert_owned_directory(parent, allow_missing=False)
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            # 迁移：契约冻结前的试落实现曾用 status 列命名，按 PLAN v2
            # 逐字收敛为 state（ACTIVE/SETTLED/RELEASED/UNKNOWN）。
            existing = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='round_quota_reservation'"
            ).fetchone()
            if existing is not None:
                columns = {row[1] for row in db.execute("PRAGMA table_info(round_quota_reservation)")}
                if "state" not in columns:
                    raise RoundQuotaLedgerError("QUOTA_MIGRATION_REQUIRED")
            db.execute(
                "CREATE TABLE IF NOT EXISTS round_quota ("
                "  round_key           TEXT PRIMARY KEY,"
                "  trading_day         TEXT NOT NULL,"
                "  risk_policy_version INTEGER NOT NULL,"
                "  bought_qty          INTEGER NOT NULL DEFAULT 0,"
                "  sold_qty            INTEGER NOT NULL DEFAULT 0,"
                "  total_qty           INTEGER NOT NULL DEFAULT 0,"
                "  orders_used         INTEGER NOT NULL DEFAULT 0,"
                "  buy_amount          TEXT NOT NULL DEFAULT '0',"
                "  updated_at          TEXT NOT NULL"
                ")"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS round_quota_reservation ("
                "  reservation_key TEXT PRIMARY KEY,"
                "  round_key       TEXT NOT NULL,"
                "  symbol          TEXT NOT NULL,"
                "  side            TEXT NOT NULL CHECK (side IN ('BUY','SELL')),"
                "  qty             INTEGER NOT NULL,"
                "  amount          TEXT NOT NULL DEFAULT '0',"
                "  state           TEXT NOT NULL CHECK (state IN ('ACTIVE','SETTLED','RELEASED','UNKNOWN')),"
                "  created_at      TEXT NOT NULL,"
                "  updated_at      TEXT NOT NULL"
                ")"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS ix_quota_reservation_round "
                "ON round_quota_reservation(round_key, state)"
            )

    # ------------------------------------------------------------ 预占与释放

    @profile_store_sqlite_commit
    def reserve(
        self,
        round_key: str,
        side: str,
        quantity: int,
        amount: object,
        reservation_key: str,
        *,
        symbol: str = "",
        trading_day: str = "",
        risk_policy_version: int = 1,
        caps: dict | None = None,
    ) -> dict:
        """额度预占：实例锁内原子预检+预占（锁+幂等键，fix SEC-5/C5）。

        trading_day / risk_policy_version 仅在「新建轮」时生效并强校验
        （fail-closed：无交易日历锚不建轮）；既有轮复用锚、不回写。
        

        caps 键（全可选，缺省=该维度不限）：round_max_buy_qty / round_max_sell_qty /
        round_max_total_qty / per_order_max_qty / round_max_orders（整数股/笔）、
        round_max_amount（字符串 Decimal 元）。上限收缩低于已用 → 剩余按 0、
        禁新增（QUOTA_POLICY_SHRUNK，B16），任何维度不出现负数。
        同 reservation_key 重试返回首次结果（幂等，不双扣）。
        一次评估返回全部阻断原因（details.codes），最严格动作在首位。
        """
        self._require_legacy_writer()
        round_key, reservation_key = self._validate_keys(round_key, reservation_key)
        side = self._validate_side(side)
        quantity = _int_qty(quantity)
        amount_text = _decimal_text(amount)
        limit_map = self._normalize_caps(caps or {})
        self._ensure()
        with self._lock:
            replayed = self._reservation_by_key(reservation_key)
            if replayed is not None:
                return self._result(replayed, replayed=True)
            self._ensure_round(round_key, trading_day, risk_policy_version)
            used = self._used_snapshot(round_key)
            codes = self._preflight(side, quantity, Decimal(amount_text), used, limit_map)
            if codes:
                raise RoundQuotaLedgerError(codes[0], details={"codes": codes})
            self._insert_reservation(
                round_key, reservation_key, symbol, side, quantity, amount_text
            )
            return self._result(self._reservation_by_key(reservation_key), replayed=False)

    @profile_store_sqlite_commit
    def settle(self, reservation_key: str) -> dict:
        """结果落定：ACTIVE/UNKNOWN → SETTLED；已成交持续占用额度。"""
        self._require_legacy_writer()
        self._validate_key(reservation_key, "reservation_key")
        self._ensure()
        with self._lock:
            row = self._require_reservation(reservation_key)
            if row["state"] == "SETTLED":
                return self._result(row, replayed=True)
            if row["state"] == "RELEASED":
                raise RoundQuotaLedgerError(
                    "QUOTA_RESERVATION_NOT_FOUND", "reservation RELEASED"
                )
            self._transition(reservation_key, row["state"], "SETTLED")
            return self._result(self._reservation_by_key(reservation_key), replayed=False)

    @profile_store_sqlite_commit
    def release(self, reservation_key: str) -> dict:
        """撤单确认/对账释放：占用回退。结果未知（UNKNOWN）不释放。"""
        self._require_legacy_writer()
        self._validate_key(reservation_key, "reservation_key")
        self._ensure()
        with self._lock:
            row = self._require_reservation(reservation_key)
            if row["state"] == "RELEASED":
                return self._result(row, replayed=True)
            if row["state"] == "UNKNOWN":
                # 结果未知不释放（SPEC 占用语义）；须经 reconcile(reservations) 处置
                raise RoundQuotaLedgerError(
                    "QUOTA_RESERVATION_NOT_FOUND", "reservation UNKNOWN"
                )
            self._transition(reservation_key, row["state"], "RELEASED")
            return self._result(self._reservation_by_key(reservation_key), replayed=False)

    @profile_store_sqlite_commit
    def mark_unknown(self, reservation_key: str) -> dict:
        """结果未知/超时：UNKNOWN 持续占用不释放，等待启动对账处置。"""
        self._require_legacy_writer()
        self._validate_key(reservation_key, "reservation_key")
        self._ensure()
        with self._lock:
            row = self._require_reservation(reservation_key)
            if row["state"] == "UNKNOWN":
                return self._result(row, replayed=True)
            if row["state"] in ("RELEASED", "SETTLED"):
                raise RoundQuotaLedgerError(
                    "QUOTA_RESERVATION_NOT_FOUND", f"reservation {row['state']}"
                )
            self._transition(reservation_key, row["state"], "UNKNOWN")
            return self._result(self._reservation_by_key(reservation_key), replayed=False)

    @profile_store_sqlite_commit
    def replace(
        self, old_reservation_key: str, new_reservation_key: str, quantity: int, amount: object
    ) -> dict:
        """原子替换（H1/沉默裁定 10）：旧 reservation 释放 + 新 reservation 预占
        在同一 IMMEDIATE 事务内完成，无窗口重复占用；额度随原轮不换轮。

        幂等：同新键的重复 replace 返回首次结果；旧键不存在 → 拒绝。
        新单上限合规性由 gate 在下单前评估（本层只保证转移原子）。
        """
        self._require_legacy_writer()
        old_reservation_key, new_reservation_key = self._validate_keys(
            old_reservation_key, new_reservation_key
        )
        quantity = _int_qty(quantity)
        amount_text = _decimal_text(amount)
        self._ensure()
        with self._lock:
            old_row = self._require_reservation(old_reservation_key)
            new_row = self._reservation_by_key(new_reservation_key)
            if new_row is not None:
                return {
                    "replayed": True,
                    "old": self._view(old_row),
                    "new": self._view(new_row),
                }
            if old_row["state"] == "UNKNOWN":
                raise RoundQuotaLedgerError(
                    "QUOTA_RESERVATION_NOT_FOUND", "reservation UNKNOWN"
                )
            if old_row["state"] == "RELEASED":
                raise RoundQuotaLedgerError(
                    "QUOTA_RESERVATION_NOT_FOUND", "reservation RELEASED"
                )
            prior_state = old_row["state"]  # ACTIVE 或 SETTLED（均持续占用）
            with closing(self._connect()) as db:
                try:
                    db.execute("BEGIN IMMEDIATE")
                    now = _now()
                    cursor = db.execute(
                        "UPDATE round_quota_reservation SET state='RELEASED', updated_at=? "
                        "WHERE reservation_key=? AND state=?",
                        (now, old_reservation_key, prior_state),
                    )
                    if cursor.rowcount != 1:
                        raise RoundQuotaLedgerError(
                            "QUOTA_RESERVATION_NOT_FOUND", "state changed"
                        )
                    self._apply_round_delta(
                        db,
                        old_row["round_key"],
                        old_row["side"],
                        -int(old_row["qty"]),
                        -Decimal(str(old_row["amount"])),
                    )
                    db.execute(
                        "INSERT INTO round_quota_reservation "
                        "(reservation_key, round_key, symbol, side, qty, amount, state, created_at, updated_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?)",
                        (
                            new_reservation_key,
                            old_row["round_key"],
                            old_row["symbol"],
                            old_row["side"],
                            quantity,
                            amount_text,
                            "ACTIVE",
                            now,
                            now,
                        ),
                    )
                    self._apply_round_delta(
                        db, old_row["round_key"], old_row["side"], quantity, Decimal(amount_text)
                    )
                    db.execute("COMMIT")
                except RoundQuotaLedgerError:
                    db.execute("ROLLBACK")
                    raise
                except Exception:
                    db.execute("ROLLBACK")
                    raise
            return {
                "replayed": False,
                "old": self._view(self._reservation_by_key(old_reservation_key)),
                "new": self._view(self._reservation_by_key(new_reservation_key)),
            }

    # ------------------------------------------------------------------ 对账

    @profile_store_sqlite_commit
    def reconcile(self, resolutions: list[dict]) -> dict:
        """启动对账（A4/沉默裁定 5）：UNKNOWN 逐条按对账结论处置。

        resolutions 元素：{reservation_key, outcome: SETTLED|RELEASED}；
        outcome=RELEASED 才回退占用，SETTLED 保持持续占用。
        非 UNKNOWN 的键跳过记入 skipped（不重复处置、不覆盖既有结论）。
        """
        self._require_legacy_writer()
        if not isinstance(resolutions, list):
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "resolutions")
        self._ensure()
        processed: list[str] = []
        skipped: list[dict] = []
        with self._lock:
            for item in resolutions:
                if not isinstance(item, dict):
                    raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "resolution item")
                key = item.get("reservation_key")
                outcome = item.get("outcome")
                self._validate_key(key, "reservation_key")
                if outcome not in ("SETTLED", "RELEASED"):
                    raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "outcome")
                row = self._reservation_by_key(key)
                if row is None:
                    skipped.append({"reservation_key": key, "reason": "NOT_FOUND"})
                    continue
                if row["state"] != "UNKNOWN":
                    skipped.append({"reservation_key": key, "reason": f"STATE_{row['state']}"})
                    continue
                self._transition(key, "UNKNOWN", outcome)
                processed.append(key)
        return {"processed": processed, "skipped": skipped}

    # ------------------------------------------------------------------ 视图

    @profile_store_sqlite_operation
    def quota_view(self, round_key: str, caps: dict | None = None) -> dict | None:
        """对外额度汇总（GET /api/risk-policy quota 字段素材）。

        remaining=min(数量维度剩余)，remaining_amount=金额维度剩余（字符串
        Decimal）；上限收缩低于已用 → 剩余按 0，不出现负数（B16）。
        无该轮返回 None。
        """
        self._validate_key(round_key, "round_key")
        if self._ledger is not None:
            return self._ledger.quota_view(round_key, caps=caps)
        if not self._has_table("round_quota"):
            return None
        limit_map = self._normalize_caps(caps or {})
        with self._lock:
            quota = self._quota_row(round_key)
            if quota is None:
                return None
            used = self._used_snapshot(round_key)
            view: dict = {
                "round_key": quota["round_key"],
                "trading_day": quota["trading_day"],
                "risk_policy_version": int(quota["risk_policy_version"]),
                "bought_qty": used["bought_qty"],
                "sold_qty": used["sold_qty"],
                "total_qty": used["total_qty"],
                "orders_used": used["orders_used"],
                "buy_amount_used": str(Decimal(used["buy_amount"])),
                # caps 回显 JSON 安全：金额 Decimal 序列化为字符串（Decimal=字符串）
                "caps": {
                    key: str(value) if isinstance(value, Decimal) else value
                    for key, value in limit_map.items()
                },
                "remaining": None,
                "remaining_amount": None,
            }
            # remaining 只聚合轮级数量维度（股）；per_order 是单笔上限、
            # round_max_orders 单位是笔，与「数量（股）」单位不同，不并入 min。
            quantities: list[int] = []
            if "round_max_buy_qty" in limit_map:
                quantities.append(self._remaining(used["bought_qty"], _int_cap(limit_map["round_max_buy_qty"])))
            if "round_max_sell_qty" in limit_map:
                quantities.append(self._remaining(used["sold_qty"], _int_cap(limit_map["round_max_sell_qty"])))
            if "round_max_total_qty" in limit_map:
                quantities.append(self._remaining(used["total_qty"], _int_cap(limit_map["round_max_total_qty"])))
            amounts: list[Decimal] = []
            if "round_max_amount" in limit_map:
                cap_amount = self._decimal_cap(limit_map["round_max_amount"])
                amounts.append(max(Decimal("0"), cap_amount - Decimal(used["buy_amount"])))
            view["remaining"] = min(quantities) if quantities else None
            view["remaining_amount"] = str(min(amounts)) if amounts else None
            return view

    @profile_store_sqlite_operation
    def reservation(self, reservation_key: str) -> dict | None:
        """单条预留视图（命令键直查，幂等重放判定素材）。"""
        self._validate_key(reservation_key, "reservation_key")
        if not self._has_table("round_quota_reservation"):
            return None
        with self._lock:
            row = self._reservation_by_key(reservation_key)
            return self._view(row) if row is not None else None

    @profile_store_sqlite_operation
    def round_reservations(self, round_key: str, state: str | None = None) -> list[dict]:
        """轮内预留清单（恢复对账、B15 既有委托收尾素材）。"""
        self._validate_key(round_key, "round_key")
        if state is not None and state not in _VALID_STATES:
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "state")
        if not self._has_table("round_quota_reservation"):
            return []
        with self._lock:
            with closing(self._connect()) as db:
                if state is None:
                    rows = db.execute(
                        "SELECT * FROM round_quota_reservation WHERE round_key=? "
                        "ORDER BY created_at, reservation_key",
                        (round_key,),
                    ).fetchall()
                else:
                    rows = db.execute(
                        "SELECT * FROM round_quota_reservation WHERE round_key=? AND state=? "
                        "ORDER BY created_at, reservation_key",
                        (round_key, state),
                    ).fetchall()
            return [self._view(row) for row in rows]

    # ------------------------------------------------------------------ 内部

    @staticmethod
    def _validate_key(value: object, name: str) -> str:
        if not isinstance(value, str) or not value.strip() or len(value) > 256:
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", name)
        return value

    @classmethod
    def _validate_keys(cls, *values: object) -> tuple[str, ...]:
        return tuple(cls._validate_key(value, f"key[{index}]") for index, value in enumerate(values))

    @staticmethod
    def _validate_side(side: object) -> str:
        if side not in ("BUY", "SELL"):
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "side")
        return str(side)

    _CAP_INT_KEYS = (
        "round_max_buy_qty",
        "round_max_sell_qty",
        "round_max_total_qty",
        "per_order_max_qty",
        "round_max_orders",
    )

    @classmethod
    def _normalize_caps(cls, limit_map: dict) -> dict:
        """caps 预校验与归一：数量类收敛 int、金额类收敛 Decimal；未知键拒绝
        （防拼写错键被静默当成「该维度不限」）。"""
        if not isinstance(limit_map, dict):
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "caps")
        normalized: dict = {}
        for key, value in limit_map.items():
            if key in cls._CAP_INT_KEYS:
                normalized[key] = _int_cap(value)
            elif key == "round_max_amount":
                normalized[key] = cls._decimal_cap(value)
            else:
                raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", f"caps.{key}")
        return normalized

    @staticmethod
    def _decimal_cap(value: object) -> Decimal:
        if isinstance(value, bool):
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "round_max_amount")
        try:
            cap = Decimal(str(value))
        except (InvalidOperation, ValueError, ArithmeticError) as exc:
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "round_max_amount") from exc
        if not cap.is_finite():
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "round_max_amount")
        return cap

    def _reservation_by_key(self, reservation_key: str) -> sqlite3.Row | None:
        with closing(self._connect()) as db:
            return db.execute(
                "SELECT * FROM round_quota_reservation WHERE reservation_key=?",
                (reservation_key,),
            ).fetchone()

    def _require_reservation(self, reservation_key: str) -> sqlite3.Row:
        row = self._reservation_by_key(reservation_key)
        if row is None:
            raise RoundQuotaLedgerError("QUOTA_RESERVATION_NOT_FOUND")
        return row

    def _quota_row(self, round_key: str) -> sqlite3.Row | None:
        with closing(self._connect()) as db:
            return db.execute(
                "SELECT * FROM round_quota WHERE round_key=?", (round_key,)
            ).fetchone()

    def _ensure_round(self, round_key: str, trading_day: str, risk_policy_version: int) -> None:
        """调度 tick 创建 task → 创建 round_quota 行；已存在则复用（不回写）。"""
        if self._quota_row(round_key) is not None:
            return
        if not isinstance(trading_day, str) or not trading_day.strip():
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "trading_day")
        if (
            isinstance(risk_policy_version, bool)
            or not isinstance(risk_policy_version, int)
            or risk_policy_version < 1
        ):
            raise RoundQuotaLedgerError("RISK_POLICY_FIELD_INVALID", "risk_policy_version")
        with closing(self._connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                db.execute(
                    "INSERT OR IGNORE INTO round_quota "
                    "(round_key, trading_day, risk_policy_version, updated_at) VALUES (?,?,?,?)",
                    (round_key, trading_day, risk_policy_version, _now()),
                )
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise

    def _used_snapshot(self, round_key: str) -> dict:
        """锁内已用快照（B16 判定 + 预检输入）。

        数量/金额占用以持续占用 reservation（ACTIVE/SETTLED/UNKNOWN）复核：
        UNKNOWN 结果未定不释放，按原方向保守占用（SPEC 占用语义）。委托名额
        取轮累计行 orders_used——只增不减（释放/替换不返还名额，防刷单），
        含已释放订单与 UNKNOWN 占用名额。
        """
        quota = self._quota_row(round_key)
        if quota is None:
            raise RoundQuotaLedgerError("QUOTA_RESERVATION_NOT_FOUND", "round")
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT side, qty, amount FROM round_quota_reservation "
                "WHERE round_key=? AND state IN ('ACTIVE','SETTLED','UNKNOWN')",
                (round_key,),
            ).fetchall()
        bought = sold = total = 0
        buy_amount = Decimal("0")
        for row in rows:
            qty = int(row["qty"])
            amount = Decimal(str(row["amount"]))
            if row["side"] == "BUY":
                bought += qty
                buy_amount += amount
            else:
                sold += qty
            total += qty
        return {
            "bought_qty": bought,
            "sold_qty": sold,
            "total_qty": total,
            "orders_used": int(quota["orders_used"]),
            "buy_amount": str(buy_amount),
        }

    @classmethod
    def _preflight(
        cls, side: str, quantity: int, amount: Decimal, used: dict, limit_map: dict
    ) -> list[str]:
        """原子预检：返回全部阻断原因（空=通过）；首位即最严格动作。"""
        codes: list[str] = []
        # B16：任一上限严格低于已用 → 剩余按 0、禁新增（不出现负数）；
        # cap==used 属正常耗尽，走常规 QUOTA_EXCEEDED_* 码
        shrunk = False
        if "round_max_buy_qty" in limit_map and _int_cap(limit_map["round_max_buy_qty"]) < used["bought_qty"]:
            shrunk = True
        if "round_max_sell_qty" in limit_map and _int_cap(limit_map["round_max_sell_qty"]) < used["sold_qty"]:
            shrunk = True
        if "round_max_total_qty" in limit_map and _int_cap(limit_map["round_max_total_qty"]) < used["total_qty"]:
            shrunk = True
        if "round_max_orders" in limit_map and _int_cap(limit_map["round_max_orders"]) < used["orders_used"]:
            shrunk = True
        if "round_max_amount" in limit_map and cls._decimal_cap(limit_map["round_max_amount"]) < Decimal(used["buy_amount"]):
            shrunk = True
        if shrunk:
            return ["QUOTA_POLICY_SHRUNK"]
        if side == "BUY":
            if "round_max_buy_qty" in limit_map and cls._remaining(used["bought_qty"], _int_cap(limit_map["round_max_buy_qty"])) < quantity:
                codes.append("QUOTA_EXCEEDED_ROUND_BUY")
        else:
            if "round_max_sell_qty" in limit_map and cls._remaining(used["sold_qty"], _int_cap(limit_map["round_max_sell_qty"])) < quantity:
                codes.append("QUOTA_EXCEEDED_ROUND_SELL")
        if "round_max_total_qty" in limit_map and cls._remaining(used["total_qty"], _int_cap(limit_map["round_max_total_qty"])) < quantity:
            codes.append("QUOTA_EXCEEDED_ROUND_TOTAL")
        if "per_order_max_qty" in limit_map and quantity > _int_cap(limit_map["per_order_max_qty"]):
            codes.append("QUOTA_EXCEEDED_PER_ORDER")
        if side == "BUY" and "round_max_amount" in limit_map:
            cap_amount = cls._decimal_cap(limit_map["round_max_amount"])
            if cap_amount - Decimal(used["buy_amount"]) < amount:
                codes.append("QUOTA_EXCEEDED_AMOUNT")
        if "round_max_orders" in limit_map and used["orders_used"] >= _int_cap(limit_map["round_max_orders"]):
            codes.append("QUOTA_EXCEEDED_ORDER_COUNT")
        return codes

    @staticmethod
    def _remaining(used: int, cap: int) -> int:
        """剩余=max(0, cap-used)：收缩低于已用按 0，不出现负数（B16）。"""
        return max(0, cap - used)

    def _insert_reservation(
        self,
        round_key: str,
        reservation_key: str,
        symbol: str,
        side: str,
        quantity: int,
        amount_text: str,
    ) -> None:
        """预占写入：reservation 行 + 轮累计行同一 IMMEDIATE 事务（原子预占）。"""
        with closing(self._connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                now = _now()
                db.execute(
                    "INSERT INTO round_quota_reservation "
                    "(reservation_key, round_key, symbol, side, qty, amount, state, created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (reservation_key, round_key, symbol, side, quantity, amount_text, "ACTIVE", now, now),
                )
                self._apply_round_delta(db, round_key, side, quantity, Decimal(amount_text))
                db.execute("COMMIT")
            except sqlite3.IntegrityError:
                db.execute("ROLLBACK")
                # 主键冲突=并发同键重试：按幂等重放处理（不双扣）
                if self._reservation_by_key(reservation_key) is not None:
                    return
                raise RoundQuotaLedgerError(
                    "RISK_POLICY_FIELD_INVALID", "reservation insert"
                ) from None
            except Exception:
                db.execute("ROLLBACK")
                raise

    def _transition(self, reservation_key: str, from_state: str, to_state: str) -> None:
        """状态迁移 + 轮累计回退（RELEASED 才回退；SETTLED/UNKNOWN 持续占用）。"""
        row = self._reservation_by_key(reservation_key)
        if row is None:
            raise RoundQuotaLedgerError("QUOTA_RESERVATION_NOT_FOUND")
        with closing(self._connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                cursor = db.execute(
                    "UPDATE round_quota_reservation SET state=?, updated_at=? "
                    "WHERE reservation_key=? AND state=?",
                    (to_state, _now(), reservation_key, from_state),
                )
                if cursor.rowcount != 1:
                    raise RoundQuotaLedgerError("QUOTA_RESERVATION_NOT_FOUND", "state changed")
                if to_state == "RELEASED":
                    self._apply_round_delta(
                        db,
                        row["round_key"],
                        row["side"],
                        -int(row["qty"]),
                        -Decimal(str(row["amount"])),
                    )
                db.execute("COMMIT")
            except RoundQuotaLedgerError:
                db.execute("ROLLBACK")
                raise
            except Exception:
                db.execute("ROLLBACK")
                raise

    def _apply_round_delta(
        self, db: sqlite3.Connection, round_key: str, side: str, qty_delta: int, amount_delta: Decimal
    ) -> None:
        """轮累计行增减（qty 整数股精确加减；金额 Decimal 读改写，不用浮点）。

        orders_used 记「占用过的委托名额」：正向占用 +1，释放/替换回退不返还
        名额（orders 只增不减，防反复 reserve/release 刷名额）。
        """
        now = _now()
        if side == "BUY":
            row = db.execute(
                "SELECT buy_amount FROM round_quota WHERE round_key=?", (round_key,)
            ).fetchone()
            current = Decimal(str(row["buy_amount"])) if row is not None else Decimal("0")
            new_amount = current + amount_delta
            db.execute(
                "UPDATE round_quota SET bought_qty=bought_qty+?, total_qty=total_qty+?, "
                "buy_amount=?, orders_used=orders_used+?, updated_at=? WHERE round_key=?",
                (qty_delta, qty_delta, str(new_amount), 1 if qty_delta > 0 else 0, now, round_key),
            )
        else:
            db.execute(
                "UPDATE round_quota SET sold_qty=sold_qty+?, total_qty=total_qty+?, "
                "orders_used=orders_used+?, updated_at=? WHERE round_key=?",
                (qty_delta, qty_delta, 1 if qty_delta > 0 else 0, now, round_key),
            )

    @staticmethod
    def _view(row: sqlite3.Row) -> dict:
        return {
            "reservation_key": row["reservation_key"],
            "round_key": row["round_key"],
            "symbol": row["symbol"],
            "side": row["side"],
            "qty": int(row["qty"]),
            "amount": str(Decimal(str(row["amount"]))),
            "state": row["state"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _result(self, row: sqlite3.Row, *, replayed: bool) -> dict:
        view = self._view(row)
        view["replayed"] = replayed
        return view


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Validate the legacy quota projection using only the supplied readonly connection."""
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    required = {"round_quota", "round_quota_reservation"}
    if not tables & required:
        return {"validator_id": "RoundQuotaLedger.readonly_projection/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"round_count": 0, "reservation_count": 0}}
    if not required <= tables:
        return {"validator_id": "RoundQuotaLedger.readonly_projection/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_QUOTA_SCHEMA_VERSION_UNVERIFIED", "facts": {}}
    round_columns = {row[1] for row in db.execute("PRAGMA table_info(round_quota)")}
    reservation_columns = {row[1] for row in db.execute("PRAGMA table_info(round_quota_reservation)")}
    if not {"round_key", "trading_day", "risk_policy_version", "bought_qty", "sold_qty", "total_qty", "orders_used", "buy_amount", "updated_at"} <= round_columns:
        raise ValueError("PROFILE_BACKUP_QUOTA_SCHEMA_INVALID")
    if not {"reservation_key", "round_key", "symbol", "side", "qty", "amount", "state", "created_at", "updated_at"} <= reservation_columns:
        raise ValueError("PROFILE_BACKUP_QUOTA_SCHEMA_INVALID")
    rounds = {}
    for row in db.execute("SELECT round_key,trading_day,risk_policy_version,bought_qty,sold_qty,total_qty,orders_used,buy_amount FROM round_quota"):
        key, day, policy, bought, sold, total, orders, amount = row
        if not key or type(policy) is not int or policy < 1 or any(type(value) is not int or value < 0 for value in (bought, sold, total, orders)) or bought + sold != total:
            raise ValueError("PROFILE_BACKUP_QUOTA_ROUND_INVALID")
        try:
            numeric = Decimal(amount)
        except (InvalidOperation, TypeError) as exc:
            raise ValueError("PROFILE_BACKUP_QUOTA_AMOUNT_INVALID") from exc
        if not numeric.is_finite() or numeric < 0:
            raise ValueError("PROFILE_BACKUP_QUOTA_AMOUNT_INVALID")
        rounds[key] = day
    reservation_count = 0
    for reservation_key, round_key, symbol, side, qty, amount, state in db.execute(
        "SELECT reservation_key,round_key,symbol,side,qty,amount,state FROM round_quota_reservation"
    ):
        try:
            numeric = Decimal(amount)
        except (InvalidOperation, TypeError) as exc:
            raise ValueError("PROFILE_BACKUP_QUOTA_AMOUNT_INVALID") from exc
        if (
            not reservation_key or round_key not in rounds or not symbol
            or side not in {"BUY", "SELL"} or type(qty) is not int or qty <= 0
            or state not in _VALID_STATES or not numeric.is_finite() or numeric < 0
        ):
            raise ValueError("PROFILE_BACKUP_QUOTA_RESERVATION_INVALID")
        reservation_count += 1
    return {"validator_id": "RoundQuotaLedger.readonly_projection/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_QUOTA_SCHEMA_NOT_EXACT",
            "facts": {"round_count": len(rounds), "reservation_count": reservation_count,
                      "row_projection_result": "PASS"}}


def verify_profile_backup_connection_v2(
    db: sqlite3.Connection, *, deadline_monotonic: float, batch_size: int = 128,
    max_rows: int = 100000,
) -> dict[str, Any]:
    """Bounded quota row/projection audit on the caller's readonly snapshot only."""
    validator_id = "RoundQuotaLedger.readonly_projection/2"
    schema_id = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
    counts = {
        "round_quota": 0, "round_quota_reservation": 0, "active_reservation_rows": 0,
        "settled_reservation_rows": 0, "unknown_reservation_rows": 0,
        "released_reservation_rows": 0, "zero_quantity_rows": 0, "blank_symbol_rows": 0,
    }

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

        def scan(sql: str, params: tuple = ()):
            if _backup_time.monotonic() >= deadline:
                raise _Unknown
            cursor = db.execute(sql, params)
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

        def decimal(value: Any, code: str) -> Decimal:
            if type(value) is not str:
                raise _KnownFailure(code)
            try:
                parsed = Decimal(value)
            except (InvalidOperation, TypeError, ValueError, ArithmeticError) as exc:
                raise _KnownFailure(code) from exc
            if not parsed.is_finite() or parsed < 0:
                raise _KnownFailure(code)
            return parsed

        def aware(value: Any) -> bool:
            if type(value) is not str:
                return False
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                return parsed.tzinfo is not None and parsed.utcoffset() is not None
            except (TypeError, ValueError, OverflowError):
                return False

        present = {row[0] for row in scan(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN (?,?) ORDER BY name",
            ("round_quota", "round_quota_reservation"),
        )}
        if not present:
            lazy_counts = dict(counts)
            facts = {"schema_id": schema_id, "row_counts": lazy_counts,
                     "row_validation_result": "NOT_RUN", "anchor_result": "NOT_RUN",
                     "anchor_codes": ["PROFILE_BACKUP_LAZY_STORE_UNPROVEN"]}
            return result("UNVERIFIED", "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", facts)
        if present != {"round_quota", "round_quota_reservation"}:
            raise _KnownFailure("PROFILE_BACKUP_QUOTA_SCHEMA_INVALID")

        rounds: dict[str, dict[str, Any]] = {}
        projection: dict[str, dict[str, Any]] = {}
        day_anchor_unknown = False
        for row in scan(
            "SELECT round_key,trading_day,risk_policy_version,bought_qty,sold_qty,total_qty,orders_used,buy_amount,updated_at "
            "FROM round_quota ORDER BY round_key"
        ):
            counts["round_quota"] += 1
            (key, day, policy, bought, sold, total, orders, amount_text, updated_at) = row
            if (type(key) is not str or not key.strip() or len(key) > 256
                    or type(day) is not str or not day.strip()
                    or type(policy) is not int or policy < 1
                    or any(type(value) is not int or value < 0 for value in (bought, sold, total, orders))
                    or bought + sold != total or not aware(updated_at)):
                raise _KnownFailure("PROFILE_BACKUP_QUOTA_ROUND_INVALID")
            amount_value = decimal(amount_text, "PROFILE_BACKUP_QUOTA_AMOUNT_INVALID")
            if key in rounds:
                raise _KnownFailure("PROFILE_BACKUP_QUOTA_ROUND_INVALID")
            rounds[key] = {"day": day, "bought": bought, "sold": sold, "total": total,
                           "orders": orders, "amount": amount_value}
            projection[key] = {"bought": 0, "sold": 0, "total": 0,
                               "orders": 0, "amount": Decimal(0)}
            # This component accepts arbitrary nonempty day strings; no calendar
            # is available to authenticate even a syntactically valid date.
            day_anchor_unknown = True

        for row in scan(
            "SELECT reservation_key,round_key,symbol,side,qty,amount,state,created_at,updated_at "
            "FROM round_quota_reservation ORDER BY reservation_key"
        ):
            counts["round_quota_reservation"] += 1
            key, round_key, symbol, side, qty, amount_text, state, created_at, updated_at = row
            if (type(key) is not str or not key.strip() or len(key) > 256
                    or type(round_key) is not str or round_key not in rounds
                    or type(symbol) is not str or side not in ("BUY", "SELL")
                    or type(qty) is not int or qty < 0 or state not in _VALID_STATES
                    or not aware(created_at) or not aware(updated_at)):
                raise _KnownFailure("PROFILE_BACKUP_QUOTA_RESERVATION_INVALID")
            amount_value = decimal(amount_text, "PROFILE_BACKUP_QUOTA_AMOUNT_INVALID")
            if state == "ACTIVE":
                counts["active_reservation_rows"] += 1
            elif state == "SETTLED":
                counts["settled_reservation_rows"] += 1
            elif state == "UNKNOWN":
                counts["unknown_reservation_rows"] += 1
            else:
                counts["released_reservation_rows"] += 1
            if qty == 0:
                counts["zero_quantity_rows"] += 1
            if not symbol.strip():
                counts["blank_symbol_rows"] += 1
            current = projection[round_key]
            if state != "RELEASED":
                current["total"] += qty
                current["bought" if side == "BUY" else "sold"] += qty
                if side == "BUY":
                    current["amount"] += amount_value
            if qty > 0:
                current["orders"] += 1

        for key, stored in rounds.items():
            computed = projection[key]
            if (computed["bought"] != stored["bought"] or computed["sold"] != stored["sold"]
                    or computed["total"] != stored["total"] or computed["orders"] != stored["orders"]
                    or computed["amount"] != stored["amount"]):
                raise _KnownFailure("PROFILE_BACKUP_QUOTA_COUNTER_PROJECTION_INVALID")

        codes: set[str] = set()
        if rounds or counts["round_quota_reservation"]:
            codes.add("PROFILE_BACKUP_QUOTA_LEDGER_REFERENCE_UNVERIFIED")
        if day_anchor_unknown:
            codes.add("PROFILE_BACKUP_QUOTA_DAY_ANCHOR_UNVERIFIED")
        if counts["blank_symbol_rows"]:
            codes.add("PROFILE_BACKUP_QUOTA_SYMBOL_ANCHOR_UNVERIFIED")
        facts = {"schema_id": schema_id, "row_counts": counts,
                 "row_validation_result": "PASS", "anchor_result": "UNVERIFIED" if codes else "PASS",
                 "anchor_codes": sorted(codes)}
        detail = sorted(codes)[0] if codes else None
        outcome = "UNVERIFIED" if codes else "PASS"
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
