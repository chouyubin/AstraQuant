"""RiskEventStream：风控事件流写入与增量查询存储（PLAN v2 T06）。

职责边界：
- 本组件只承载事件流存储（risk_events 表）与 /api/events 背后的事件视图查询，
  不做任何账本写入、不产生交易事实、不修改风控状态（组件边界，B11 同向）。
- 事件写入走 append_event(source, source_seq, ...)：(source, source_seq) 部分唯一
  索引承载调度器事件重放/重复上报去重；event_id（AUTOINCREMENT）全局单调即断线
  补拉游标（H5：2s 级受控轮询，复用既有 HTTP 服务，无 WebSocket）。
- payload 白名单收口于 PAYLOAD_WHITELIST（覆盖 PLAN 事件类型词表全集 26 型，
  fix FIND-4）；白名单外键写入前剥除并计数；脱敏语义=HTML 转义 + 剥除控制字符 +
  超长截断（模型输出等文本 ≤512 字符，fix SEC/D3 渲染面）；API Key/凭据/系统提示词
  类键名禁入，疑似密钥值整体改写为 [REDACTED]。
- 并发边界（fix SEC-5 同向）：实例级 RLock（初始化时创建）覆盖调度 runner 线程、
  ThreadingHTTPServer 每请求一线程与装配/恢复路径三类调用线程。
- 金额=字符串 Decimal、数量=整数股、时间=ISO8601 UTC（可信时钟注入）、
  错误码=英文常量（中文注释），与 SPEC 通用规则一致。
"""
from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing
from datetime import date as _date, datetime, timezone
from html import escape
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import threading
import time as _time
import uuid
from threading import RLock
from typing import Any, Callable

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

# ---------------------------------------------------------------------------
# 错误与常量
# ---------------------------------------------------------------------------


class RiskEventStreamError(RuntimeError):
    """组件级错误；code 为英文常量，不携带路径/SQL/异常类名细节（SEC-7 同向）。"""

    def __init__(self, code: str, detail: str = ""):
        super().__init__(code if not detail else code + ": " + detail)
        self.code = code


# 事件类型词表（PLAN /api/events type 枚举全集，逐字，26 型；fix FIND-4）
EVENT_TYPES: frozenset[str] = frozenset({
    "SCHEDULE_TICK_SKIPPED",
    "SCHEDULE_TASK_STARTED",
    "SCHEDULE_TASK_FINISHED",
    "RESEARCH_SNAPSHOT_CAPTURED",
    "RESEARCH_ROLE_VIEW",
    "RESEARCH_TEAM_CONCLUSION",
    "DECISION_PRODUCED",
    "DECISION_SUMMARY",
    "RISK_PROMPT_INJECTION_BLOCKED",
    "RISK_EVALUATED",
    "RISK_BLOCKED",
    "RISK_LOCK_TRIGGERED",
    "RISK_LOCK_RELEASED",
    "RISK_POLICY_UPDATED",
    "QUOTA_RESERVATION_ACCEPTED",
    "QUOTA_RESERVATION_REJECTED",
    "QUOTA_RESERVATION_RELEASED",
    "ORDER_SUBMITTED",
    "ORDER_REJECTED",
    "ORDER_ACCEPTED",
    "ORDER_REPLACED",
    "ORDER_CANCELED",
    "FILL_RECORDED",
    "LEDGER_TRANSACTION_COMMITTED",
    "SETTLEMENT_COMPLETED",
    "ERROR_RECOVERABLE",
})

# severity 词表（PLAN EventView 契约）
SEVERITIES: frozenset[str] = frozenset({"INFO", "WARN", "BLOCK"})
TIME_BASES = frozenset({"TRUSTED_OBSERVATION", "TRUSTED_RECEIPT", "RESEARCH_RECORD", "PROCESS_RECORD", "SOURCE_TIME_UNKNOWN", "LEGACY_TIME_UNCLASSIFIED"})
REFERENCE_KEYS = frozenset({"account_id", "research_snapshot_id", "research_snapshot_ref", "strategy_version",
    "risk_policy_version", "decision_id", "order_id", "fill_id", "ledger_transaction_id", "ledger_version",
    "correlation_id", "risk_input_digest", "command_origin_digest"})

# result 筛选枚举（PLAN /api/events result 参数，逐字）
RESULT_FILTERS: frozenset[str] = frozenset({"PASS", "REJECT", "HOLD", "SETTLED", "FAILED"})

# payload 白名单（每 type 的键收口，禁止自由字段；fix FIND-4；逐字对齐 PLAN payload 白名单表）
PAYLOAD_WHITELIST: dict[str, frozenset[str]] = {
    "SCHEDULE_TICK_SKIPPED": frozenset({"reason", "next_eligible_at"}),
    "SCHEDULE_TASK_STARTED": frozenset({"task_key", "trading_day", "strategy_version"}),
    "SCHEDULE_TASK_FINISHED": frozenset({"task_key", "status", "hold", "hold_reason"}),
    "RESEARCH_SNAPSHOT_CAPTURED": frozenset({"snapshot_id", "symbols_count", "captured_at"}),
    "RESEARCH_ROLE_VIEW": frozenset({"snapshot_id", "role", "stance", "summary"}),
    "RESEARCH_TEAM_CONCLUSION": frozenset({"snapshot_id", "strategy_version", "conclusion", "roles"}),
    "DECISION_PRODUCED": frozenset({
        "decision_id", "snapshot_id", "strategy_version", "decision",
        "symbol", "roles", "conclusion",
    }),
    "DECISION_SUMMARY": frozenset({
        "decision_id", "round_key", "symbol", "quantity",
        "dissent_summary", "impact_note", "review_note",
    }),
    "RISK_PROMPT_INJECTION_BLOCKED": frozenset({
        "source_kind", "directive_preview", "action_taken", "queue_ref",
    }),
    "RISK_EVALUATED": frozenset({
        "decision_id", "order_key", "risk_policy_version", "outcome", "codes", "evaluation_phase",
    }),
    "RISK_BLOCKED": frozenset({
        "rules", "metrics", "thresholds", "lock_id",
        "research_continues", "existing_orders_note",
    }),
    "RISK_LOCK_TRIGGERED": frozenset({
        "lock_id", "rule", "metric_value", "threshold",
        "snapshot_ref", "risk_policy_version", "recovery",
    }),
    "RISK_LOCK_RELEASED": frozenset({
        "lock_id", "rule", "released_at", "recheck_evidence",
    }),
    "RISK_POLICY_UPDATED": frozenset({
        "policy_version", "base_version", "actor", "changed_fields",
    }),
    # QUOTA_* 三型共用同一键集；REJECTED 另带 codes[]，RELEASED 另带 reason
    "QUOTA_RESERVATION_ACCEPTED": frozenset({
        "round_key", "reservation_key", "symbol", "side", "qty", "amount",
        "used_buy", "used_sell", "used_total", "orders_used", "caps",
    }),
    "QUOTA_RESERVATION_REJECTED": frozenset({
        "round_key", "reservation_key", "symbol", "side", "qty", "amount",
        "used_buy", "used_sell", "used_total", "orders_used", "caps", "codes",
    }),
    "QUOTA_RESERVATION_RELEASED": frozenset({
        "round_key", "reservation_key", "symbol", "side", "qty", "amount",
        "used_buy", "used_sell", "used_total", "orders_used", "caps", "reason",
    }),
    # ORDER_* 五型共用键集；REJECTED 另带 codes[]，REPLACED 另带 replaced_order_key
    "ORDER_SUBMITTED": frozenset({
        "order_key", "reservation_key", "instrument_id", "side",
        "quantity", "limit_price", "decision_key",
    }),
    "ORDER_REJECTED": frozenset({
        "order_key", "reservation_key", "instrument_id", "side",
        "quantity", "limit_price", "decision_key", "codes",
    }),
    "ORDER_ACCEPTED": frozenset({
        "order_key", "reservation_key", "instrument_id", "side",
        "quantity", "limit_price", "decision_key",
    }),
    "ORDER_REPLACED": frozenset({
        "order_key", "reservation_key", "instrument_id", "side",
        "quantity", "limit_price", "decision_key", "replaced_order_key",
        "replaced_order_filled_quantity", "replaced_order_remaining_quantity",
        "replaced_order_cancelled_quantity", "replaced_order_cumulative_fees",
        "replaced_order_cumulative_fee_lines", "terminal_order_state",
        "terminal_as_of_seq", "terminal_as_of_digest",
    }),
    "ORDER_CANCELED": frozenset({
        "order_key", "reservation_key", "instrument_id", "side",
        "quantity", "limit_price", "decision_key", "filled_quantity",
        "remaining_quantity", "cancelled_quantity", "cumulative_fees",
        "cumulative_fee_lines", "terminal_order_state", "terminal_as_of_seq",
        "terminal_as_of_digest",
    }),
    "FILL_RECORDED": frozenset({
        "fill_key", "order_key", "reservation_key", "quantity", "price", "fee",
        "order_state", "filled_quantity", "remaining_quantity", "cumulative_gross",
        "cumulative_fees", "fee_lines", "cumulative_fee_lines",
    }),
    "LEDGER_TRANSACTION_COMMITTED": frozenset({
        "ledger_transaction_id", "command_key", "durability_status", "receipt_state",
        "durability_observation_seq",
    }),
    "SETTLEMENT_COMPLETED": frozenset({"round_key", "decision_id", "review_note", "nav_ref"}),
    "ERROR_RECOVERABLE": frozenset({"component", "recoverable_code", "note"}),
}

# correlation_id 落点：payload.reservation_key 即全局 correlation_id（命令幂等键）。
# QUOTA_* / ORDER_* / FILL_RECORDED / LEDGER_TRANSACTION_COMMITTED 白名单均含
# reservation_key（LEDGER_TRANSACTION_COMMITTED 为 command_key=reservation_key）。

# 模型原始输出等文本统一截断上限（PLAN：模型原始输出截断 ≤512 字符）
MAX_TEXT_LENGTH = 512
_TRUNCATION_MARK = "\u2026"  # 单字符省略号，截断后总长仍 ≤ 512

# 凭据类键名：整键剥除（API Key/凭据/系统提示词禁入，PLAN 脱敏条款）
_SECRET_KEY_PATTERN = re.compile(
    r"(api[_-]?key|apikey|secret|token|password|passwd|credential|authorization"
    r"|private[_-]?key|access[_-]?key|session[_-]?cookie|cookie|system[_-]?prompt"
    r"|prompt[_-]?template)",
    re.IGNORECASE,
)
# 疑似密钥值：整体改写为 [REDACTED]（不回显原文）
_SECRET_VALUE_PATTERN = re.compile(
    r"(sk-[A-Za-z0-9]{16,}|AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{30,}"
    r"|Bearer\s+[A-Za-z0-9._\-]{20,}|-----BEGIN [A-Z ]*PRIVATE KEY-----)"
)
_REDACTED = "[REDACTED]"

# result → (事件类型, payload 落点) 匹配表（PLAN：result 按 payload.outcome 映射后端过滤）。
# PLAN 未逐型给定映射，此处取各 result 的语义落点：
# PASS/REJECT ← RISK_EVALUATED.outcome；HOLD ← SCHEDULE_TASK_FINISHED.hold=true；
# SETTLED ← SETTLEMENT_COMPLETED（结算完成整型匹配）；FAILED ← ERROR_RECOVERABLE。
_RESULT_OUTCOME_PAIRS: dict[str, tuple[tuple[str, str], ...]] = {
    "PASS": (("RISK_EVALUATED", "PASS"),),
    "REJECT": (("RISK_EVALUATED", "REJECT"),),
    "HOLD": (("SCHEDULE_TASK_FINISHED", "HOLD"),),
    "SETTLED": (("SETTLEMENT_COMPLETED", "SETTLED"),),
    "FAILED": (("ERROR_RECOVERABLE", "FAILED"),),
}

_DEFAULT_LIMIT = 200   # 默认 limit（任务书：默认 limit 上限 200）
_MAX_LIMIT = 200       # 服务层封顶（HTTP 层 1-500 由 web 层另行收口）

# PLAN DDL 逐字（paper-risk.sqlite3；本组件只建 risk_events 及其索引）
_RISK_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS risk_events (
  event_id      INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_utc        TEXT NOT NULL,
  trading_day   TEXT NOT NULL,
  type          TEXT NOT NULL,
  severity      TEXT NOT NULL CHECK (severity IN ('INFO','WARN','BLOCK')),
  round_key     TEXT,
  task_key      TEXT,
  symbol        TEXT,
  payload_json  TEXT NOT NULL,
  source        TEXT NOT NULL,
  source_seq    INTEGER,
  digest        TEXT,
  created_at    TEXT NOT NULL
)
"""
# 索引逐字（PLAN）
_RISK_EVENTS_INDEXES = (
    "CREATE UNIQUE INDEX IF NOT EXISTS ux_risk_events_source ON risk_events(source, source_seq) WHERE source_seq IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS ix_risk_events_round ON risk_events(round_key, event_id)",
    "CREATE INDEX IF NOT EXISTS ix_risk_events_type ON risk_events(type, event_id)",
)

_TRADING_DAY_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# 允许的 query filters 键（未知键拒绝，fail-closed）
_FILTER_KEYS: frozenset[str] = frozenset({
    "event_type", "instrument_id", "symbol", "round_key", "task_key",
    "role", "result", "severity", "from_day", "to_day",
})


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _event_identity(row):
    return tuple(row[key] for key in ("trading_day", "type", "severity", "round_key", "task_key", "symbol",
        "payload_json", "digest", "account_id", "time_basis", "occurred_at", "references_json"))


def _cache_hash(identity, ts, recorded_at):
    return hashlib.sha256(_canonical([identity, ts, recorded_at]).encode("utf-8")).hexdigest()


def _utc_iso(now: datetime) -> str:
    """ISO8601 UTC（秒精度，Z 后缀）。"""
    return now.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# 脱敏（sanitize：HTML 转义 + 剥除控制字符 + 超长截断；fix SEC/D3 渲染面）
# ---------------------------------------------------------------------------

# 剥除 C0 全部与 DEL 及 C1（0x7F-0x9F）
_CONTROL_MAP = {code: None for code in (*range(0x00, 0x20), *range(0x7F, 0xA0))}


def _sanitize_text(text: str, stats: dict[str, int]) -> str:
    cleaned = text.translate(_CONTROL_MAP)
    if _SECRET_VALUE_PATTERN.search(cleaned):
        # 疑似密钥值不回显原文，也不做部分保留
        stats["redacted_values"] += 1
        return _REDACTED
    truncated = False
    if len(cleaned) > MAX_TEXT_LENGTH:
        cleaned = cleaned[: MAX_TEXT_LENGTH - 1] + _TRUNCATION_MARK
        truncated = True
    escaped = escape(cleaned, quote=True)
    if truncated:
        stats["truncated_values"] += 1
    return escaped


def _sanitize_value(value: Any, stats: dict[str, int]) -> Any:
    if isinstance(value, str):
        return _sanitize_text(value, stats)
    if isinstance(value, bool) or value is None or isinstance(value, int):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None  # 非有限数不进入事件流
        return value
    if isinstance(value, dict):
        result = {}
        for key, nested in value.items():
            if _SECRET_KEY_PATTERN.search(str(key)):
                stats["dropped_keys"] += 1
                continue
            result[_sanitize_text(str(key), stats)] = _sanitize_value(nested, stats)
        return result
    if isinstance(value, (list, tuple)):
        return [_sanitize_value(v, stats) for v in value]
    # 其他类型（对象/字节等）不进入事件流，以脱敏字符串兜底
    stats["coerced_values"] += 1
    return _sanitize_text(str(value), stats)


def _sanitize_payload(event_type: str, payload: Any) -> tuple[dict[str, Any], list[str], dict[str, int]]:
    """白名单过滤 + 脱敏。返回 (清洗后 payload, 丢弃键名列表, 计数器)。"""
    if not isinstance(payload, dict):
        raise RiskEventStreamError("EVENT_PAYLOAD_INVALID")
    stats = {"dropped_keys": 0, "redacted_values": 0, "truncated_values": 0, "coerced_values": 0}
    allowed = PAYLOAD_WHITELIST[event_type]
    cleaned: dict[str, Any] = {}
    dropped: list[str] = []
    for key, value in payload.items():
        key_text = str(key)
        if key_text not in allowed:
            dropped.append(key_text)  # 白名单外键剥除并计数（fix FIND-4）
            continue
        if _SECRET_KEY_PATTERN.search(key_text):
            dropped.append(key_text)  # 凭据类键整键剥除
            continue
        cleaned[key_text] = _sanitize_value(value, stats)
    stats["dropped_keys"] += len(dropped)
    return cleaned, dropped, stats


# ---------------------------------------------------------------------------
# 存储实现
# ---------------------------------------------------------------------------


_PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_ISSUED = threading.local()


def _risk_event_successor_registry() -> dict[int, tuple[object, dict[str, object]]]:
    """Return and prune only this thread's issued RiskEvent successor rows."""
    registry = getattr(_PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry
class RiskEventStream:
    """risk_events 表唯一写入者（本组件内）；查询按 event_id 升序增量返回。"""

    SCHEMA = "AQN-RISK-EVENTS/1"
    FILE_NAME = "paper-risk.sqlite3"
    _PROFILE_BACKUP_V8_OWNER_SCHEMA = "RiskEventStream.semantic-events/1"
    _PROFILE_BACKUP_V8_OWNER_VERSION = 1

    def __init__(self, db_path: Path | str, *, profile_lease: ProfileLease,
                 clock: Callable[[], datetime] | None = None):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, db_path)
        self.path = self._profile_store_target
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        # 并发边界：实例级 RLock（fix SEC-5 同向），三类调用线程共用本实例
        self._lock = RLock()
        # 累计计数（白名单外键丢弃 / 密钥改写 / 超长截断 / 重放去重 / 成功写入）
        self.dropped_key_count = 0
        self.redacted_value_count = 0
        self.truncated_value_count = 0
        self.deduplicated_count = 0
        self.appended_count = 0

    # -- schema ------------------------------------------------------------

    def _connect(self):
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA busy_timeout=5000")
        return db

    def _connect_readonly(self):
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True,
                             timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=5000")
        return db

    @staticmethod
    def _profile_backup_v8_root_identity(profile_lease):
        try:
            profile_lease.assert_owner()
            device_id, file_id = profile_lease._root_identity
            from aq_next.paper_profile import profile_binding

            binding = profile_binding(profile_lease.profile_root)
        except Exception as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_ROOT_INVALID") from exc
        if (type(device_id) is not int or type(file_id) is not int
                or type(binding) is not str or re.fullmatch(r"[0-9a-f]{64}", binding) is None):
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_ROOT_INVALID")
        return {"profile_binding_sha256": binding, "volume_id": str(device_id), "file_id": str(file_id)}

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
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_BINDING_INVALID")
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "RiskEventStream",
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
            "owned_path": cls.FILE_NAME,
            "account_id": expected_account_id,
            "source_root_identity": root,
            "profile_lease_generation": profile_lease_generation,
        }
        head_sha256 = hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        return {
            "owner_id": "RiskEventStream",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [],
            "disposition": "NOT_INITIALIZED",
            "head_sha256": head_sha256,
            "validation_result": "PASS",
        }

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
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
            owner_state = states["RiskEventStream"]
            if result.get("result") != "PASS":
                if owner_state == "SHARED_NAMESPACE_ABSENT":
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
                return owner_state, None
            witness = {
                "schema_id": schema_id,
                "validator_id": result["validator_id"],
                "detail_code": result["detail_code"],
                "sqlite_version": facts.get("sqlite_version"),
                "schema_objects_checked": list(facts.get("schema_objects_checked", ())),
                "owner_namespace_states": dict(states),
                "schema_validation_sha256": hashlib.sha256(
                    _canonical(result).encode("utf-8")
                ).hexdigest(),
            }
            return owner_state, witness
        except RiskEventStreamError:
            raise
        except Exception as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID") from exc

    @classmethod
    def _profile_backup_v8_shared_namespace_absent_owner_row(
        cls, *, expected_account_id, source_root_identity,
        profile_lease_generation, namespace_witness,
    ):
        if type(namespace_witness) is not dict:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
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
            or states.get("RiskEventStream") != "SHARED_NAMESPACE_ABSENT"
        ):
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
        base = cls._profile_backup_v8_file_absent_owner_row(
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "RiskEventStream",
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "SHARED_NAMESPACE_ABSENT",
            "owned_path": cls.FILE_NAME,
            "account_id": expected_account_id,
            "source_root_identity": dict(source_root_identity),
            "profile_lease_generation": profile_lease_generation,
            "namespace_witness": namespace_witness,
        }
        return {
            **base,
            "owned_paths": [cls.FILE_NAME],
            "head_sha256": hashlib.sha256(
                _canonical(record).encode("utf-8")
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
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_BINDING_INVALID")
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
                db, deadline_monotonic=_time.monotonic() + 30.0,
                batch_size=128, max_rows=100000,
            )
            facts = result.get("facts") if type(result) is dict else None
            if type(facts) is not dict or facts.get("row_validation_result") != "PASS":
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_ROWS_UNVERIFIED")
            expected_columns = {
                "risk_events": (
                    "event_id", "ts_utc", "trading_day", "type", "severity", "round_key",
                    "task_key", "symbol", "payload_json", "source", "source_seq", "digest",
                    "created_at", "account_id", "time_basis", "occurred_at", "references_json",
                    "projection_hash",
                ),
                "event_projection_cursors": ("source", "seq", "digest"),
                "event_projection_meta": ("id", "generation", "last_id"),
            }
            for table, expected in expected_columns.items():
                columns = tuple(row[1] for row in db.execute(f"PRAGMA table_info({table})"))
                if columns != expected:
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
            old_row_factory = db.row_factory
            db.row_factory = sqlite3.Row
            try:
                events = [dict(row) for row in db.execute("SELECT * FROM risk_events ORDER BY event_id")]
                cursors = [dict(row) for row in db.execute(
                    "SELECT source,seq,digest FROM event_projection_cursors ORDER BY source"
                )]
                meta_rows = [dict(row) for row in db.execute(
                    "SELECT id,generation,last_id FROM event_projection_meta ORDER BY id"
                )]
                sequence_rows = [dict(row) for row in db.execute(
                    "SELECT name,seq FROM sqlite_sequence WHERE name='risk_events'"
                )]
            finally:
                db.row_factory = old_row_factory
        except RiskEventStreamError:
            raise
        except Exception as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID") from exc
        if any(row["account_id"] != expected_account_id for row in events):
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_ACCOUNT_MISMATCH")
        audit_sequence = meta_rows[0]["last_id"] if len(meta_rows) == 1 else -1
        audit_digest = hashlib.sha256(_canonical({
            "risk_events": events,
            "event_projection_cursors": cursors,
            "event_projection_meta": meta_rows,
            "sqlite_sequence": sequence_rows,
        }).encode("utf-8")).hexdigest()
        state_digest = audit_digest
        financial_state_digest = hashlib.sha256(_canonical([
            {key: row[key] for key in (
                "event_id", "account_id", "type", "severity", "round_key", "task_key",
                "symbol", "payload_json", "source", "source_seq", "digest",
            )} for row in events
        ]).encode("utf-8")).hexdigest()
        owner_head = {
            "owner_id": "RiskEventStream",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": expected_account_id,
            "state_sha256": state_digest,
            "financial_state_sha256": financial_state_digest,
            "audit_sequence": audit_sequence,
            "audit_digest": audit_digest,
            "source_root_identity": source_root_identity,
            "profile_lease_generation": profile_lease_generation,
            "schema_validation_sha256": (
                namespace_witness["schema_validation_sha256"]
                if type(namespace_witness) is dict else None
            ),
        }
        return {
            "owner_id": "RiskEventStream",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": ["paper-risk.sqlite3"],
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(_canonical(owner_head).encode("utf-8")).hexdigest(),
            "validation_result": "PASS",
        }

    @classmethod
    def _profile_backup_v8_semantic_projection_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Return every event/projection value plus the ordinary V8 cut row.

        The dictionary is complete semantic data, not a sealed proof.
        Root/lease-generation facts validate the V8 row and remain envelope
        bindings outside the semantic payload.
        """
        owner_row = cls._profile_backup_v8_cut_owner_row_from_connection(
            db, expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        if owner_row["disposition"] == "NOT_INITIALIZED":
            _state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
            return {
                "owner_id": "RiskEventStream",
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
            events = [dict(row) for row in db.execute(
                "SELECT * FROM risk_events ORDER BY event_id"
            )]
            cursors = [dict(row) for row in db.execute(
                "SELECT source,seq,digest FROM event_projection_cursors ORDER BY source"
            )]
            meta_rows = [dict(row) for row in db.execute(
                "SELECT id,generation,last_id FROM event_projection_meta ORDER BY id"
            )]
            sequence_rows = [dict(row) for row in db.execute(
                "SELECT name,seq FROM sqlite_sequence WHERE name='risk_events'"
            )]
        finally:
            db.row_factory = old_row_factory
        return {
            "owner_id": "RiskEventStream",
            "owner_row": owner_row,
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {
                "account_id": expected_account_id,
                "namespace_witness": cls._profile_backup_v8_namespace_witness(db)[1],
                "risk_events": events,
                "event_projection_cursors": cursors,
                "event_projection_meta": meta_rows,
                "sqlite_sequence": sequence_rows,
            },
        }

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id, target_snapshot_cut,
    ):
        """Read complete RiskEvent semantics under the shared target cut."""
        if type(self) is not RiskEventStream:
            raise RiskEventStreamError("RISK_EVENT_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(target_snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != self.FILE_NAME:
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PARTIAL_STORE")
                owner_row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(target_snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PARTIAL_STORE")
                return {
                    "owner_id": "RiskEventStream",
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
            raise RiskEventStreamError(exc.code) from exc
        except PathGuardError as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PATH_UNTRUSTED") from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute complete RiskEvent semantics from the immutable cut copy."""
        if cls is not RiskEventStream:
            raise RiskEventStreamError("RISK_EVENT_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != cls.FILE_NAME:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
                owner_row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
                return {
                    "owner_id": "RiskEventStream",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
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
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
            return projection
        except RiskEventStreamError:
            raise
        except Exception as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_RECOMPUTE_FAILED") from exc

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
        if cls is not RiskEventStream:
            raise RiskEventStreamError("RISK_EVENT_ORIGINAL_OWNER_REQUIRED")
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
            owner_id="RiskEventStream",
            owner_path="paper-risk.sqlite3",
            error_cls=RiskEventStreamError,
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
            owner_seal=_PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_SEAL,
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
        with _PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_LOCK:
            _risk_event_successor_registry()[id(row)] = (row, facts)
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
        if cls is not RiskEventStream:
            raise RiskEventStreamError("RISK_EVENT_ORIGINAL_OWNER_REQUIRED")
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
                or value.owner_id != "RiskEventStream"
                or value.owner_seal is not _PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise RiskEventStreamError("RISK_EVENT_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_RISK_EVENT_SUCCESSOR_LOCK:
                issued = _risk_event_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise RiskEventStreamError("RISK_EVENT_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RiskEventStreamError("RISK_EVENT_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            source_rows = [
                row for row in evidence.owners if row.owner_id == "RiskEventStream"
            ]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise RiskEventStreamError("RISK_EVENT_OWNER_SUCCESSOR_STALE")
            fresh_material = prepare_owner_successor(
                owner_cls=cls,
                owner_id="RiskEventStream",
                owner_path="paper-risk.sqlite3",
                error_cls=RiskEventStreamError,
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
                owner_id="RiskEventStream",
                error_cls=RiskEventStreamError,
                material=facts["material"],
                fresh_material=fresh_material,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RiskEventStreamError("RISK_EVENT_OWNER_SUCCESSOR_STALE")
        except RiskEventStreamError:
            raise
        except Exception as exc:
            raise RiskEventStreamError("RISK_EVENT_OWNER_SUCCESSOR_STALE") from exc

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut, expected_account_id,
    ):
        """Capture the original event owner's rows while its exact Lease cut is frozen."""
        if type(self) is not RiskEventStream:
            raise RiskEventStreamError("RISK_EVENT_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != self.FILE_NAME:
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PARTIAL_STORE")
                row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PARTIAL_STORE")
                return row
            with self._lock, closing(self._connect_readonly()) as db:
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
            raise RiskEventStreamError(exc.code) from exc
        except PathGuardError as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_PATH_UNTRUSTED") from exc

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute only the event owner row from its staged immutable DB."""
        if cls is not RiskEventStream:
            raise RiskEventStreamError("RISK_EVENT_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != cls.FILE_NAME:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
                row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
                return row
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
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
                raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_SIDECAR_UNVERIFIED")
            return row
        except RiskEventStreamError:
            raise
        except Exception as exc:
            raise RiskEventStreamError("PROFILE_BACKUP_RISK_EVENT_RECOMPUTE_FAILED") from exc

    def _has_table(self, name: str) -> bool:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return False
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
            ).fetchone() is not None

    @profile_store_sqlite_commit
    def _init_schema(self) -> None:
        self._profile_lease.assert_store_path(self.path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock, closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            cache_existed = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='risk_events'").fetchone() is not None
            db.execute(_RISK_EVENTS_DDL)
            for statement in _RISK_EVENTS_INDEXES:
                db.execute(statement)
            # T06 任务列清单要求 account_id（PLAN risk_events DDL 未列；最小偏离，
            # 见交付报告），以增量列方式补齐，不动 PLAN 逐字 DDL。
            columns = {row[1] for row in db.execute("PRAGMA table_info(risk_events)")}
            if "account_id" not in columns:
                db.execute("ALTER TABLE risk_events ADD COLUMN account_id TEXT NOT NULL DEFAULT ''")
            for name, definition in (("time_basis", "TEXT NOT NULL DEFAULT 'LEGACY_TIME_UNCLASSIFIED'"),
                                     ("occurred_at", "TEXT"), ("references_json", "TEXT NOT NULL DEFAULT '{}'"), ("projection_hash", "TEXT")):
                if name not in columns:
                    db.execute(f"ALTER TABLE risk_events ADD COLUMN {name} {definition}")
            db.execute("CREATE TABLE IF NOT EXISTS event_projection_cursors(source TEXT PRIMARY KEY,seq INTEGER NOT NULL,digest TEXT)")
            db.execute("CREATE TABLE IF NOT EXISTS event_projection_meta(id INTEGER PRIMARY KEY CHECK(id=1),generation TEXT NOT NULL,last_id INTEGER NOT NULL)")
            maximum = db.execute("SELECT COALESCE(MAX(event_id),0) FROM risk_events").fetchone()[0]
            if not cache_existed:
                # Only the view cache was absent; original risk policy/lock
                # tables in this shared database are preserved.
                db.execute("DELETE FROM event_projection_cursors")
                db.execute("INSERT INTO event_projection_meta VALUES(1,?,0) ON CONFLICT(id) DO UPDATE SET generation=excluded.generation,last_id=0", (str(uuid.uuid4()),))
            else:
                db.execute("INSERT OR IGNORE INTO event_projection_meta VALUES(1,?,?)", (str(uuid.uuid4()), maximum))
            self._cache_head(db)
            db.commit()

    @staticmethod
    def _cache_head(db):
        maximum, count = db.execute("SELECT COALESCE(MAX(event_id),0),COUNT(*) FROM risk_events").fetchone()
        meta = db.execute("SELECT generation,last_id FROM event_projection_meta WHERE id=1").fetchone()
        sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='risk_events'").fetchone()
        if meta is None or meta[1] != maximum or maximum != count or (sequence and sequence[0] != maximum):
            raise RiskEventStreamError("EVENT_CACHE_INVALID")
        return maximum, meta[0]

    @profile_store_sqlite_operation
    def projection_cursor(self, source):
        # A missing view cache means the next owner will rebuild it from zero and
        # clear every cursor (_init_schema). Reporting a cursor left over from the
        # dropped generation would make the first rebuild pass read from a stale
        # sequence and then fail advance_projection with EVENT_SOURCE_CONFLICT.
        if not self._has_table("risk_events"):
            return {"seq": 0, "digest": None}
        if not self._has_table("event_projection_cursors"):
            return {"seq": 0, "digest": None}
        with self._lock, closing(self._connect_readonly()) as db:
            row = db.execute("SELECT seq,digest FROM event_projection_cursors WHERE source=?", (source,)).fetchone()
            return {"seq": row[0], "digest": row[1]} if row else {"seq": 0, "digest": None}

    @profile_store_sqlite_commit
    def advance_projection(self, source, expected, cursor):
        """Cache progress only, after all page events have been appended."""
        self._init_schema()
        with self._lock, closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT seq,digest FROM event_projection_cursors WHERE source=?", (source,)).fetchone()
            actual = {"seq": row[0], "digest": row[1]} if row else {"seq": 0, "digest": None}
            if actual != expected or cursor["seq"] < expected["seq"]:
                raise RiskEventStreamError("EVENT_SOURCE_CONFLICT")
            db.execute("INSERT INTO event_projection_cursors VALUES(?,?,?) ON CONFLICT(source) DO UPDATE SET seq=excluded.seq,digest=excluded.digest",
                       (source, cursor["seq"], cursor["digest"]))
            db.commit()

    # -- 写入 --------------------------------------------------------------

    @profile_store_sqlite_commit
    def append_event(
        self,
        source: str,
        source_seq: int | None,
        event_type: str,
        *,
        trading_day: str | None,
        account_id: str,
        payload: dict[str, Any],
        round_key: str | None = None,
        task_key: str | None = None,
        symbol: str | None = None,
        severity: str = "INFO",
        digest: str | None = None,
        now: datetime | None = None,
        time_basis: str = "PROCESS_RECORD",
        occurred_at: str | None = None,
        references: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """写入一条事件（PLAN：写入经 append_event(source, source_seq, ...)）。

        返回 {"event_id", "deduplicated", "dropped_keys", "redacted_values",
        "truncated_values"}；重复 (source, source_seq) 返回首次结果不重复入库。
        """
        if not isinstance(source, str) or not source:
            raise RiskEventStreamError("EVENT_SOURCE_INVALID")
        if source_seq is not None and (type(source_seq) is not int or source_seq < 0):
            raise RiskEventStreamError("EVENT_SOURCE_SEQ_INVALID")
        if event_type not in EVENT_TYPES:
            raise RiskEventStreamError("EVENT_TYPE_INVALID")
        if severity not in SEVERITIES:
            raise RiskEventStreamError("EVENT_SEVERITY_INVALID")
        if trading_day is not None:
            if not isinstance(trading_day, str) or not _TRADING_DAY_PATTERN.match(trading_day):
                raise RiskEventStreamError("EVENT_TRADING_DAY_INVALID")
            try:
                _date.fromisoformat(trading_day)
            except ValueError as exc:
                raise RiskEventStreamError("EVENT_TRADING_DAY_INVALID") from exc
        if not isinstance(account_id, str) or not account_id:
            raise RiskEventStreamError("EVENT_ACCOUNT_INVALID")
        if time_basis not in TIME_BASES or (time_basis == "SOURCE_TIME_UNKNOWN" and occurred_at is not None):
            raise RiskEventStreamError("EVENT_TIME_INVALID")
        if occurred_at is not None:
            try:
                source_time = datetime.fromisoformat(occurred_at.replace("Z", "+00:00"))
                if source_time.tzinfo is None or source_time.utcoffset() is None:
                    raise ValueError
            except (AttributeError, TypeError, ValueError):
                raise RiskEventStreamError("EVENT_TIME_INVALID") from None
        if references is not None and (not isinstance(references, dict) or set(references) - REFERENCE_KEYS
                or any(v is not None and type(v) not in (str, int) for v in references.values())):
            raise RiskEventStreamError("EVENT_REFERENCES_INVALID")

        self._init_schema()

        cleaned, dropped, stats = _sanitize_payload(event_type, payload)
        ts = _utc_iso(now if now is not None else self._clock())
        created_at = _utc_iso(self._clock())
        payload_json = _canonical(cleaned)
        references_json = _canonical(_sanitize_value(references or {}, stats))
        identity = (trading_day or "", event_type, severity, round_key, task_key, symbol, payload_json,
                    digest, account_id, time_basis, occurred_at, references_json)

        with self._lock:
            self.dropped_key_count += stats["dropped_keys"]
            self.redacted_value_count += stats["redacted_values"]
            self.truncated_value_count += stats["truncated_values"]
            with closing(self._connect()) as db:
                db.execute("BEGIN IMMEDIATE")
                self._cache_head(db)
                if source_seq is not None:
                    existing = db.execute(
                        "SELECT * FROM risk_events WHERE source = ? AND source_seq = ?",
                        (source, source_seq),
                    ).fetchone()
                    if existing is not None:
                        original = _event_identity(existing)
                        if original != identity:
                            raise RiskEventStreamError("EVENT_SOURCE_CONFLICT")
                        self._view(existing)
                        self.deduplicated_count += 1
                        return {
                            "event_id": int(existing["event_id"]),
                            "deduplicated": True,
                            "dropped_keys": dropped,
                            "redacted_values": stats["redacted_values"],
                            "truncated_values": stats["truncated_values"],
                        }
                cursor = db.execute(
                        "INSERT INTO risk_events (ts_utc, trading_day, type, severity,"
                        " round_key, task_key, symbol, payload_json, source, source_seq,"
                        " digest, created_at, account_id,time_basis,occurred_at,references_json,projection_hash)"
                        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (ts, trading_day or "", event_type, severity, round_key, task_key,
                         symbol, payload_json, source, source_seq, digest, created_at,
                         account_id,time_basis,occurred_at,references_json,_cache_hash(identity,ts,created_at)),
                    )
                db.execute("UPDATE event_projection_meta SET last_id=? WHERE id=1", (cursor.lastrowid,))
                db.commit()
                self.appended_count += 1
                return {
                    "event_id": int(cursor.lastrowid),
                    "deduplicated": False,
                    "dropped_keys": dropped,
                    "redacted_values": stats["redacted_values"],
                    "truncated_values": stats["truncated_values"],
                }

    # -- 查询 --------------------------------------------------------------

    @profile_store_sqlite_operation
    def query(
        self,
        since_event_id: int = 0,
        filters: dict[str, Any] | None = None,
        limit: int | None = None,
        through_event_id: int | None = None,
        generation: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """增量 + 筛选查询（PLAN /api/events 背表语义）。

        返回 {"events": EventView[]（event_id 升序）, "next_since": int|None,
        "has_more": bool, "latest_event_id": int}。默认 limit=200，服务层封顶 200。

        筛选主路径=filters 字典（键见 _FILTER_KEYS）；额外 kwargs 为调用便捷层，
        同键覆盖 filters 值后走同一校验，语义与 filters 字典完全一致。
        """
        if type(since_event_id) is not int or since_event_id < 0:
            raise RiskEventStreamError("EVENT_CURSOR_INVALID")
        if (through_event_id is not None and (type(through_event_id) is not int
                or through_event_id < since_event_id)
                or generation is not None and (type(generation) is not str or not generation)):
            raise RiskEventStreamError("EVENT_CURSOR_INVALID")
        if filters is not None and not isinstance(filters, dict):
            raise RiskEventStreamError("EVENT_FILTER_INVALID")
        if limit is None:
            limit = _DEFAULT_LIMIT
        if type(limit) is not int or limit <= 0:
            raise RiskEventStreamError("EVENT_FILTER_INVALID")
        limit = min(limit, _MAX_LIMIT)

        clauses: list[str] = ["event_id > ?"]
        params: list[Any] = [since_event_id]
        valid_json = "(CASE WHEN json_valid(payload_json) THEN payload_json ELSE 'null' END)"

        merged: dict[str, Any] = dict(filters) if filters else {}
        if kwargs:
            merged.update(kwargs)  # kwargs 便捷层覆盖同键 filters 值
        for key, value in merged.items():
            if key not in _FILTER_KEYS:
                raise RiskEventStreamError("EVENT_FILTER_INVALID")
            if key in {"from_day", "to_day"}:
                try:
                    if type(value) is not str or not _TRADING_DAY_PATTERN.fullmatch(value):
                        raise ValueError
                    _date.fromisoformat(value)
                except ValueError:
                    raise RiskEventStreamError("EVENT_FILTER_INVALID") from None
                clauses.append("trading_day " + (">=" if key == "from_day" else "<=") + " ?")
                if key == "to_day":
                    clauses.append("trading_day != ''")
                params.append(value)
            elif key == "event_type":
                if value not in EVENT_TYPES:
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                clauses.append("type = ?")
                params.append(value)
            elif key in ("symbol", "instrument_id"):
                # instrument_id 与 symbol 同列（PLAN EventView 仅 symbol 字段；
                # 首版两者同一标识，见交付报告偏离点）
                if not isinstance(value, str):
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                clauses.append("symbol = ?")
                params.append(value)
            elif key == "round_key":
                if not isinstance(value, str):
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                clauses.append("round_key = ?")
                params.append(value)
            elif key == "task_key":
                if not isinstance(value, str):
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                clauses.append("task_key = ?")
                params.append(value)
            elif key == "severity":
                if value not in SEVERITIES:
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                clauses.append("severity = ?")
                params.append(value)
            elif key == "role":
                if not isinstance(value, str):
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                # role 取自 RESEARCH_ROLE_VIEW payload.role / DECISION_PRODUCED
                # payload.roles 数组（fix FIND-5，后端过滤）
                clauses.append(
                    "(json_extract(" + valid_json + ", '$.role') = ?"
                    " OR EXISTS (SELECT 1 FROM json_each("
                    " CASE WHEN json_type(" + valid_json + ", '$.roles') = 'array'"
                    " THEN payload_json ELSE '[]' END, '$.roles') jr WHERE jr.value = ?))"
                )
                params.extend([value, value])
            elif key == "result":
                if value not in RESULT_FILTERS:
                    raise RiskEventStreamError("EVENT_FILTER_INVALID")
                pair_clauses: list[str] = []
                for event_type, outcome in _RESULT_OUTCOME_PAIRS[value]:
                    if value == "HOLD":
                        # hold(bool) → json_extract 解析为 1
                        pair_clauses.append(
                            "(type = 'SCHEDULE_TASK_FINISHED' AND"
                            " json_extract(" + valid_json + ", '$.hold') = 1)"
                        )
                    elif event_type in ("SETTLEMENT_COMPLETED", "ERROR_RECOVERABLE"):
                        # 整型匹配（payload 无 outcome 键，按事件类型落点）
                        pair_clauses.append("type = '" + event_type + "'")
                    else:
                        pair_clauses.append(
                            "(type = '" + event_type + "' AND"
                            " json_extract(" + valid_json + ", '$.outcome') = '" + outcome + "')"
                        )
                clauses.append("(" + " OR ".join(pair_clauses) + ")")

        if merged.get("from_day") and merged.get("to_day") and merged["from_day"] > merged["to_day"]:
            raise RiskEventStreamError("EVENT_FILTER_INVALID")
        if not self._has_table("risk_events"):
            # Filters are validated above, before this shortcut, so a malformed
            # query still fails closed on an empty or rebuilt cache instead of
            # silently returning an empty page.
            return {"events": [], "next_since": None, "has_more": False,
                    "latest_event_id": 0, "generation": None,
                    "through_event_id": 0}
        where = " AND ".join(clauses) + " AND event_id <= ?"
        with closing(self._connect_readonly()) as db:
            db.execute("BEGIN")
            latest, current_generation = self._cache_head(db)
            if (generation is not None and generation != current_generation
                    or through_event_id is not None and through_event_id > latest):
                raise RiskEventStreamError("EVENT_CURSOR_INVALID")
            boundary = latest if through_event_id is None else through_event_id
            rows = db.execute(
                "SELECT * FROM risk_events WHERE " + where + " ORDER BY event_id ASC LIMIT ?",
                (*params, boundary, limit + 1),
            ).fetchall()
        has_more = len(rows) > limit
        if has_more:
            rows = rows[:limit]
        events = [self._view(row) for row in rows]
        next_since = events[-1]["event_id"] if has_more and events else None
        return {
            "events": events,
            "next_since": next_since,
            "has_more": has_more,
            "latest_event_id": int(latest),
            "generation": current_generation,
            "through_event_id": int(boundary),
        }

    def _view(self, row: sqlite3.Row) -> dict[str, Any]:
        try:
            payload = json.loads(row["payload_json"])
            references = json.loads(row["references_json"])
            if not isinstance(payload, dict) or not isinstance(references, dict):
                raise ValueError
        except (TypeError, ValueError):
            raise RiskEventStreamError("EVENT_CACHE_INVALID") from None
        if row["projection_hash"] is not None and row["projection_hash"] != _cache_hash(_event_identity(row),row["ts_utc"],row["created_at"]):
            raise RiskEventStreamError("EVENT_CACHE_INVALID")
        return {
            "event_id": int(row["event_id"]),
            "type": row["type"],
            "ts": row["ts_utc"],
            "round_key": row["round_key"],
            "task_key": row["task_key"],
            "trading_day": row["trading_day"] or None,
            "symbol": row["symbol"],
            "severity": row["severity"],
            "payload": payload,
            "digest": row["digest"],
            "source": row["source"],
            "source_seq": row["source_seq"],
            "account_id": row["account_id"],
            "time_basis": row["time_basis"],
            "occurred_at": row["occurred_at"],
            "recorded_at": row["created_at"],
            "references": references,
            "cache_integrity": "VERIFIED" if row["projection_hash"] else "LEGACY_UNVERIFIED",
        }

    # -- 归档（预留） -------------------------------------------------------

    def archive_before(self, trading_day: str) -> int:
        """预留接口签名：归档/清理 trading_day 之前的旧行。首版不清理（任务书）。"""
        raise NotImplementedError("ARCHIVE_NOT_IMPLEMENTED_FIRST_VERSION")


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Verify persisted event-view rows without constructing a writer or migrating columns."""
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "risk_events" not in tables:
        return {"validator_id": "RiskEventStream._view+_cache_head/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"event_count": 0}}
    columns = {row[1] for row in db.execute("PRAGMA table_info(risk_events)")}
    if not {
        "event_id", "ts_utc", "trading_day", "type", "severity", "round_key", "task_key", "symbol",
        "payload_json", "source", "source_seq", "digest", "created_at", "account_id", "time_basis",
        "occurred_at", "references_json", "projection_hash",
    } <= columns:
        raise ValueError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
    if not {"event_projection_meta", "event_projection_cursors"} <= tables:
        raise ValueError("PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID")
    maximum, count = db.execute("SELECT COALESCE(MAX(event_id),0),COUNT(*) FROM risk_events").fetchone()
    sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='risk_events'").fetchone()
    meta = db.execute("SELECT generation,last_id FROM event_projection_meta WHERE id=1").fetchone()
    if maximum != count or (sequence is not None and sequence[0] != maximum) or meta is None or meta[1] != maximum:
        raise ValueError("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID")
    unverified_legacy = False
    db.row_factory = sqlite3.Row
    for row in db.execute("SELECT * FROM risk_events ORDER BY event_id"):
        try:
            payload = json.loads(row["payload_json"])
            references = json.loads(row["references_json"])
        except (TypeError, ValueError) as exc:
            raise ValueError("PROFILE_BACKUP_RISK_EVENT_PAYLOAD_INVALID") from exc
        if type(payload) is not dict or type(references) is not dict:
            raise ValueError("PROFILE_BACKUP_RISK_EVENT_PAYLOAD_INVALID")
        if row["projection_hash"] is None:
            unverified_legacy = True
        elif row["projection_hash"] != _cache_hash(_event_identity(row), row["ts_utc"], row["created_at"]):
            raise ValueError("PROFILE_BACKUP_RISK_EVENT_PROJECTION_INVALID")
    return {"validator_id": "RiskEventStream._view+_cache_head/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION" if unverified_legacy
            else "PROFILE_BACKUP_RISK_EVENT_SCHEMA_NOT_EXACT",
            "facts": {"event_count": count, "generation": meta[0], "head": maximum,
                      "row_projection_result": "UNVERIFIED" if unverified_legacy else "PASS"}}


def verify_profile_backup_connection_v2(
    db: sqlite3.Connection, *, deadline_monotonic: float, batch_size: int = 128,
    max_rows: int = 100000,
) -> dict[str, Any]:
    """Bounded, readonly local row audit for the /4 backup dispatcher."""
    validator_id = "RiskEventStream.backup_rows/2"
    schema_id = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
    event_counts = {
        "risk_events": 0, "event_projection_meta": 0, "event_projection_cursors": 0,
        "legacy_projection_rows": 0, "legacy_time_basis_rows": 0,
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
                or type(deadline_monotonic) is bool or type(batch_size) is not int
                or not 1 <= batch_size <= 128 or type(max_rows) is not int
                or not 1 <= max_rows <= 100000):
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

        def scan(sql: str, parameters: tuple = ()):
            if _backup_time.monotonic() >= deadline:
                raise _Unknown
            cursor = db.execute(sql, parameters)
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
                for item in batch:
                    row = item
                    for cell in row:
                        if type(cell) is str and len(cell.encode("utf-8")) > 1024 * 1024:
                            raise _Unknown
                    yield row

        def aware_instant(value: Any) -> bool:
            if type(value) is not str:
                return False
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except (TypeError, ValueError):
                return False
            return parsed.tzinfo is not None and parsed.utcoffset() is not None

        def reject_constant(_value: str):
            raise ValueError("non-finite JSON constant")

        seen_source_sequences: set[tuple[str, int]] = set()
        maximum = 0
        meta_rows = []
        for row in scan("SELECT id,generation,last_id FROM event_projection_meta ORDER BY id"):
            event_counts["event_projection_meta"] += 1
            meta_rows.append(row)
        if (len(meta_rows) != 1 or type(meta_rows[0][0]) is not int or meta_rows[0][0] != 1
                or type(meta_rows[0][1]) is not str or not meta_rows[0][1]
                or type(meta_rows[0][2]) is not int or meta_rows[0][2] < 0):
            raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID")

        sequence_rows = list(scan("SELECT seq FROM sqlite_sequence WHERE name='risk_events'"))
        if len(sequence_rows) > 1 or any(type(row[0]) is not int or row[0] < 0 for row in sequence_rows):
            raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID")

        for row in scan("SELECT * FROM risk_events ORDER BY event_id"):
            event_counts["risk_events"] += 1
            keys = set(row.keys()) if isinstance(row, sqlite3.Row) else set()
            required = {
                "event_id", "ts_utc", "trading_day", "type", "severity", "round_key", "task_key", "symbol",
                "payload_json", "source", "source_seq", "digest", "created_at", "account_id", "time_basis",
                "occurred_at", "references_json", "projection_hash",
            }
            if not required <= keys:
                raise _Unknown
            if type(row["event_id"]) is not int or row["event_id"] != event_counts["risk_events"]:
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID")
            maximum = row["event_id"]
            for name in ("ts_utc", "trading_day", "type", "severity", "payload_json", "source",
                         "created_at", "account_id", "time_basis", "references_json"):
                if type(row[name]) is not str:
                    raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
            for name in ("round_key", "task_key", "symbol", "digest", "occurred_at", "projection_hash"):
                if row[name] is not None and type(row[name]) is not str:
                    raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
            source_seq = row["source_seq"]
            if source_seq is not None and (type(source_seq) is not int or source_seq < 0):
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
            if (not row["source"] or row["type"] not in EVENT_TYPES or row["severity"] not in SEVERITIES
                    or row["time_basis"] not in TIME_BASES
                    or (row["time_basis"] == "SOURCE_TIME_UNKNOWN" and row["occurred_at"] is not None)
                    or not aware_instant(row["ts_utc"]) or not aware_instant(row["created_at"])):
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
            if row["trading_day"]:
                try:
                    parsed_day = _date.fromisoformat(row["trading_day"])
                except ValueError as exc:
                    raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID") from exc
                if parsed_day.isoformat() != row["trading_day"]:
                    raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
            if row["occurred_at"] is not None and not aware_instant(row["occurred_at"]):
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
            if source_seq is not None:
                pair = (row["source"], source_seq)
                if pair in seen_source_sequences:
                    raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_ROW_INVALID")
                seen_source_sequences.add(pair)
            try:
                payload = json.loads(row["payload_json"], parse_constant=reject_constant)
                references = json.loads(row["references_json"], parse_constant=reject_constant)
                if (type(payload) is not dict or set(payload) - PAYLOAD_WHITELIST[row["type"]]
                        or _canonical(payload) != row["payload_json"]):
                    raise ValueError
                cleaned, dropped, _stats = _sanitize_payload(row["type"], payload)
                if dropped or cleaned != payload:
                    raise ValueError
                if (type(references) is not dict or set(references) - REFERENCE_KEYS
                        or any(item is not None and type(item) not in (str, int) for item in references.values())
                        or _canonical(references) != row["references_json"]):
                    raise ValueError
            except (TypeError, ValueError, KeyError) as exc:
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_PAYLOAD_INVALID") from exc
            projection_hash = row["projection_hash"]
            if projection_hash is None:
                event_counts["legacy_projection_rows"] += 1
            elif (type(projection_hash) is not str or re.fullmatch(r"[0-9a-f]{64}", projection_hash) is None
                    or projection_hash != _cache_hash(_event_identity(row), row["ts_utc"], row["created_at"])):
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_PROJECTION_INVALID")
            if row["time_basis"] == "LEGACY_TIME_UNCLASSIFIED" or not row["account_id"]:
                event_counts["legacy_time_basis_rows"] += 1

        if maximum != event_counts["risk_events"] or meta_rows[0][2] != maximum:
            raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID")
        if (maximum == 0 and sequence_rows and sequence_rows[0][0] != 0
                or maximum > 0 and (not sequence_rows or sequence_rows[0][0] != maximum)):
            raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID")

        for row in scan("SELECT source,seq,digest FROM event_projection_cursors ORDER BY source"):
            event_counts["event_projection_cursors"] += 1
            source, seq, digest = row
            if (type(source) is not str or not source or type(seq) is not int or seq < 0
                    or digest is not None and type(digest) is not str):
                raise _KnownFailure("PROFILE_BACKUP_RISK_EVENT_CURSOR_INVALID")

        codes: set[str] = set()
        row_result = "PASS"
        if event_counts["legacy_projection_rows"] or event_counts["legacy_time_basis_rows"]:
            row_result = "UNVERIFIED"
            codes.add("PROFILE_BACKUP_LEGACY_EVENT_PROJECTION")
        if event_counts["risk_events"] or event_counts["event_projection_cursors"]:
            codes.add("PROFILE_BACKUP_EVENT_REFERENCE_UNVERIFIED")
        anchor_result = "UNVERIFIED" if codes else "PASS"
        facts = {
            "schema_id": schema_id,
            "row_counts": event_counts,
            "row_validation_result": row_result,
            "anchor_result": anchor_result,
            "anchor_codes": sorted(codes),
        }
        detail = ("PROFILE_BACKUP_LEGACY_EVENT_PROJECTION"
                  if event_counts["legacy_projection_rows"] or event_counts["legacy_time_basis_rows"]
                  else sorted(codes)[0] if codes else None)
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
