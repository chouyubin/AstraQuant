"""RiskPolicyStore -- 风控策略存储（版本化配置 + 乐观锁，任务 T01）。

职责与边界
----------
- 独立 SQLite 库 paper-risk.sqlite3（路径由装配层注入的数据目录决定，
  与 paper.sqlite3 / paper-scheduler.sqlite3 同级，不在账户账本同库）。
- 表（唯一写入者 = 本组件）：
  - risk_policy_store：每账户一行最新策略 + 版本（乐观锁基准）。
  - risk_policy_audit：append-only 审计链（触发器禁止 UPDATE/DELETE，
    版本与审计全保留，B11 审计取证依赖此链）。

纪律（逐条对应 PLAN v2 契约）
----------------------------
- **omitted stays omitted**（paper_account_config.py L83-100 同款）：可选规则
  缺省 = 关闭（评估期 enabled 默认 False），存储不物化任何默认值；
  既有账户无记录时 RiskPolicyStore.read 返回 v1 全关配置但绝不落库。
  版本语义：无记录账户的隐式 v1 即「全关配置」，首次保存 base_version=1、
  产出 v2（PUT 契约「risk_policy_version=旧+1」的必然结果），此后每次保存 +1。
- **两码分工**（SPEC-R2）：类型/枚举/格式非法 = RISK_POLICY_FIELD_INVALID；
  数值越界（0/负数/超范围）= RISK_POLICY_VALUE_INVALID。0 既不是「关闭」
  也不是「无限制」，关闭唯一合法途径 = enabled 开关（沉默裁定 2）。
- **FORBIDDEN_RISK_WRITE 可判定定义**（fix SEC-3/C6）：用户写必须携带
  confirmation="USER_INTENT"（(b) 项人工操作证明；HTTP 门禁序列 (a) 项由
  web 层承载）。脚本/服务/模型默认不带 -> 直接抛本码。内部组件（调度器/gate/
  恢复逻辑）专用通道 save_system_recovery 要求 actor 以 SYSTEM_ 开头，
  只产生 actor=SYSTEM_RECOVERY 审计行。
- **append-only + 两写同事务**（fix SEC-4/C3）：每次保存先写审计、再提交
  新版本，同一事务；审计行不可改删（触发器硬约束）。
- **幂等重放**（fix SEC-8）：同 base_version + 同 patch 的重复保存返回首次
  结果，不自增版本、不产生重复审计行。
- 数据口径：数量 = 整数股（1 手 = 100 股仅为 UI 对照，H7）；金额/百分比 =
  字符串 Decimal（元 CNY）；时间 = ISO8601 UTC。
- 基础设施故障（路径形状不可信）抛内部码
  RISK_POLICY_STORE_PATH_UNTRUSTED（ledger.py LEDGER_PATH_UNTRUSTED 同款
  先例，属内部 500 通道，不进 44 码 HTTP 词表）；SQLite IO 故障原样上抛。

并发模型
--------
实例级 threading.RLock（初始化时创建）串行化进程内写路径，覆盖
HTTP handler 线程 / 调度 runner 线程 / 装配恢复路径三类线程；跨进程由
BEGIN IMMEDIATE 兜底；最终一致性裁决 = base_version 乐观锁比对。
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import threading
from typing import Any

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
from aq_next.execution.risk_safety_contract import (
    RECOVERY_CONTRACT_KEY,
    SafetyContractError,
    canonical_json as _safety_canonical_json,
    sha256_json as _safety_sha256_json,
    validate_recovery_contract as _validate_recovery_contract,
    validate_safety_contract as _validate_safety_contract,
)

__all__ = ["RiskPolicyStore", "RiskPolicyStoreError", "verify_profile_backup_connection"]


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Check the existing policy/audit projection using only the supplied connection."""
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    required = {"risk_policy_store", "risk_policy_audit"}
    if not tables & required:
        return {"validator_id": "RiskPolicyStore.read+recent_audit/1", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"account_count": 0, "audit_count": 0}}
    if not required <= tables:
        raise ValueError("PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID")
    def normalized(sql: str | None) -> str:
        parts = re.split(r"('(?:''|[^'])*')", sql or "")
        return "".join(
            part if part.startswith("'") else "".join(part.casefold().split())
            for part in parts
        ).rstrip(";")

    expected_tables = {
        "risk_policy_store": (
            "createtablerisk_policy_store(account_idtextprimarykey,"
            "policy_jsontextnotnull,risk_policy_versionintegernotnull,updated_attextnotnull)"
        ),
        "risk_policy_audit": (
            "createtablerisk_policy_audit(audit_idintegerprimarykeyautoincrement,"
            "account_idtextnotnull,versionintegernotnull,"
            "actortextnotnullcheck(actorin('USER_SESSION','SYSTEM_RECOVERY')),"
            "patch_digesttextnotnull,created_attextnotnull,"
            "confirmationtextcheck(confirmationisnullorconfirmation='USER_INTENT'))"
        ),
    }
    for table, expected_sql in expected_tables.items():
        row = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        if row is None or normalized(row[0]) != expected_sql:
            raise ValueError("PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID")
    expected_triggers = {
        "trg_risk_policy_audit_no_update": (
            "createtriggertrg_risk_policy_audit_no_updatebeforeupdateon"
            "risk_policy_auditbeginselectraise(abort,'RISK_POLICY_AUDIT_APPEND_ONLY');end"
        ),
        "trg_risk_policy_audit_no_delete": (
            "createtriggertrg_risk_policy_audit_no_deletebeforedeleteon"
            "risk_policy_auditbeginselectraise(abort,'RISK_POLICY_AUDIT_APPEND_ONLY');end"
        ),
    }
    trigger_rows = db.execute(
        "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name='risk_policy_audit'"
    ).fetchall()
    if {name: normalized(sql) for name, sql in trigger_rows} != expected_triggers:
        raise ValueError("PROFILE_BACKUP_RISK_POLICY_AUDIT_GUARD_INVALID")
    maximum, count = db.execute("SELECT COALESCE(MAX(audit_id),0),COUNT(*) FROM risk_policy_audit").fetchone()
    sequence = db.execute("SELECT seq FROM sqlite_sequence WHERE name='risk_policy_audit'").fetchone()
    if maximum != count or (sequence is not None and sequence[0] != maximum):
        raise ValueError("PROFILE_BACKUP_RISK_POLICY_AUDIT_INVALID")
    versions: dict[str, list[int]] = {}
    for audit_id, account_id, version, actor, patch_digest, created_at, confirmation in db.execute(
        "SELECT audit_id,account_id,version,actor,patch_digest,created_at,confirmation FROM risk_policy_audit ORDER BY audit_id"
    ):
        if (
            type(audit_id) is not int or type(account_id) is not str or not account_id
            or type(version) is not int or version < 2 or actor not in {"USER_SESSION", "SYSTEM_RECOVERY"}
            or type(patch_digest) is not str or len(patch_digest) != 64
            or confirmation not in {None, "USER_INTENT"}
        ):
            raise ValueError("PROFILE_BACKUP_RISK_POLICY_AUDIT_INVALID")
        versions.setdefault(account_id, []).append(version)
    accounts = 0
    for account_id, raw_policy, version, _updated in db.execute(
        "SELECT account_id,policy_json,risk_policy_version,updated_at FROM risk_policy_store"
    ):
        try:
            policy = json.loads(raw_policy)
            _view_of(policy)
            _lifecycle_projection(policy, expected_account_id=account_id)
        except Exception as exc:
            raise ValueError("PROFILE_BACKUP_RISK_POLICY_PAYLOAD_INVALID") from exc
        history = versions.pop(account_id, [])
        if history != list(range(2, version + 1)) or (not history and version != 1):
            raise ValueError("PROFILE_BACKUP_RISK_POLICY_VERSION_INVALID")
        accounts += 1
    if versions:
        raise ValueError("PROFILE_BACKUP_RISK_POLICY_AUDIT_ORPHANED")
    return {"validator_id": "RiskPolicyStore.read+recent_audit/1", "result": "PASS",
            "facts": {"account_count": accounts, "audit_count": count}}

# ---------------------------------------------------------------------------
# 错误码常量（逐字取 PLAN v2 错误码词表，已 grep 核对拼写）
# ---------------------------------------------------------------------------
RISK_POLICY_VERSION_CONFLICT = "RISK_POLICY_VERSION_CONFLICT"
RISK_POLICY_FIELD_INVALID = "RISK_POLICY_FIELD_INVALID"
RISK_POLICY_VALUE_INVALID = "RISK_POLICY_VALUE_INVALID"
FORBIDDEN_RISK_WRITE = "FORBIDDEN_RISK_WRITE"
# 内部码（不进 HTTP 44 码词表；ledger.py LEDGER_PATH_UNTRUSTED 同款先例）。
RISK_POLICY_STORE_PATH_UNTRUSTED = "RISK_POLICY_STORE_PATH_UNTRUSTED"

USER_INTENT_CONFIRMATION = "USER_INTENT"
SYSTEM_AUDIT_ACTOR = "SYSTEM_RECOVERY"

_MODES = ("NORMAL", "RESEARCH_ONLY", "REDUCE_ONLY")
# 无记录账户的隐式 v1（全关配置视图）；首次保存 base=1 -> 产出 v2。
_IMPLICIT_INITIAL_VERSION = 1

# 参照 paper_account_config.py _IDENTIFIER 同款账户名形状。
_ACCOUNT_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}$")
# R13 交易窗 HH:MM 严格格式（本地 Asia/Shanghai，可信时钟）。
_HHMM = re.compile(r"^([01][0-9]|2[0-3]):([0-5][0-9])$")

_R2_BASIS_VALUES = frozenset({"DAILY_NET", "DAILY_REALIZED", "CUMULATIVE_NET"})
_R9_POSITION_BASIS_VALUES = frozenset({"PCT", "LOTS"})


class RiskPolicyStoreError(ValueError):
    """风控策略存储契约错误。

    code 为英文错误码常量（逐字取 PLAN v2 词表）；field 指明
    FIELD_INVALID / VALUE_INVALID 的具体字段路径（如 rules.round_max_buy_qty，
    对应 PUT 契约「details.field 指明字段」）；details 只携带受控词表值，
    不得包含绝对路径/文件名/SQL/异常类名（fix SEC-7/C7 防泄漏）。
    """

    def __init__(
        self,
        code: str,
        *,
        field: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.code = code
        self.field = field
        self.details: dict[str, Any] = dict(details or {})
        if field is not None:
            self.details.setdefault("field", field)
        super().__init__(code)


# ---------------------------------------------------------------------------
# 字段校验器（类型/枚举/格式 -> FIELD_INVALID；数值越界 -> VALUE_INVALID）
# ---------------------------------------------------------------------------
def _field_invalid(field: str) -> RiskPolicyStoreError:
    return RiskPolicyStoreError(RISK_POLICY_FIELD_INVALID, field=field)


def _value_invalid(field: str) -> RiskPolicyStoreError:
    return RiskPolicyStoreError(RISK_POLICY_VALUE_INVALID, field=field)


def _check_bool(value: Any, field: str) -> None:
    if not isinstance(value, bool):
        raise _field_invalid(field)


def _check_positive_int(value: Any, field: str) -> None:
    # 数量/笔数/分钟/秒一律正整数；bool 是 int 子类必须先排除（true 不能当 1）。
    if isinstance(value, bool) or type(value) is not int:
        raise _field_invalid(field)
    if value <= 0:
        # 0 既不是「关闭」也不是「无限制」（沉默裁定 2），负数同理。
        raise _value_invalid(field)


def _parse_decimal(value: Any, field: str) -> Decimal:
    if not isinstance(value, str):
        raise _field_invalid(field)  # 金额/百分比必须是字符串 Decimal
    try:
        number = Decimal(value)
    except (InvalidOperation, ValueError):
        raise _field_invalid(field) from None  # 不可解析 = 格式非法
    if not number.is_finite():
        raise _field_invalid(field)  # NaN/Infinity = 格式非法（paper_account_config 同款）
    return number


def _check_amount(value: Any, field: str) -> None:
    number = _parse_decimal(value, field)
    if number <= 0:
        raise _value_invalid(field)  # 金额上限 0/负数 -> VALUE_INVALID


def _check_pct(value: Any, field: str) -> None:
    number = _parse_decimal(value, field)
    if number <= 0 or number > 1:
        raise _value_invalid(field)  # 百分比域 (0, 1]，越界 -> VALUE_INVALID


def _check_enum(value: Any, field: str, allowed: frozenset[str]) -> None:
    if not isinstance(value, str) or value not in allowed:
        raise _field_invalid(field)


def _check_hhmm(value: Any, field: str) -> None:
    if not isinstance(value, str) or not _HHMM.match(value):
        raise _field_invalid(field)


def _check_trading_window(value: Any, field: str) -> None:
    # R13 trading_window：start/end 必须成对出现（半窗 = 必要参数缺失，fail-closed），
    # 键集合精确相等（未知键拒绝），各值 HH:MM 严格格式。
    if not isinstance(value, dict) or set(value.keys()) != {"start", "end"}:
        raise _field_invalid(field)
    _check_hhmm(value["start"], field + ".start")
    _check_hhmm(value["end"], field + ".end")


# rules 键 -> 校验器表（与契约 rules 子字段表 A-N 逐字对齐；数量=整数股、
# 金额/百分比=字符串 Decimal）。
_RULE_SPECS: dict[str, Any] = {
    # R1
    "net_worth_floor": {"enabled": _check_bool, "threshold": _check_amount},
    # R2（basis 默认 CUMULATIVE_NET 属评估期语义，存储不物化）
    "profit_target": {
        "enabled": _check_bool,
        "target": _check_amount,
        "basis": lambda v, f: _check_enum(v, f, _R2_BASIS_VALUES),
    },
    # R3-R6：整数股
    "round_max_buy_qty": _check_positive_int,
    "round_max_sell_qty": _check_positive_int,
    "round_max_total_qty": _check_positive_int,
    "per_order_max_qty": _check_positive_int,
    # R7：金额上限（元，字符串 Decimal）
    "max_order_amount": _check_amount,
    "round_max_amount": _check_amount,
    # R8：笔数
    "round_max_orders": _check_positive_int,
    # R9：LOTS 模式沿用既有手数字段，后端一律换算整数股评估（fix FIND-11）
    "max_position_basis": lambda v, f: _check_enum(v, f, _R9_POSITION_BASIS_VALUES),
    "max_position_pct": _check_pct,
    "max_position_lots": _check_positive_int,
    # R10
    "max_total_position_pct": _check_pct,
    "min_cash": _check_amount,
    # R11
    "max_daily_loss": {"enabled": _check_bool, "max_daily_loss": _check_amount},
    # R12（锚 = 持久化 high_water_mark，本组件只存阈值）
    "max_drawdown_pct": {"enabled": _check_bool, "max_drawdown_pct": _check_pct},
    # R15：按不同证券代码计数；缺省字段保持既有账户语义。
    "max_holdings": {"enabled": _check_bool, "limit": _check_positive_int},
    # R13
    "trading_window": _check_trading_window,
    "research_interval_minutes": _check_positive_int,
    "order_cooldown_seconds": _check_positive_int,
    # R14
    "max_quote_age_s": _check_positive_int,
    "max_snapshot_age_s": _check_positive_int,
    "max_conclusion_age_s": _check_positive_int,
}


def _validate_account_id(account_id: Any) -> None:
    if not isinstance(account_id, str) or not _ACCOUNT_ID.match(account_id):
        raise _field_invalid("account_id")


def _validate_patch(patch: Any) -> dict[str, Any]:
    """校验补丁并返回规范化补丁（只含出现的键；任何字段传 null 拒绝）。"""
    if not isinstance(patch, dict):
        raise _field_invalid("patch")
    unknown_top = sorted(set(patch.keys()) - {"mode", "rules", RECOVERY_CONTRACT_KEY})
    if unknown_top:
        raise _field_invalid(",".join(unknown_top))
    normalized: dict[str, Any] = {}
    if "mode" in patch:
        mode = patch["mode"]
        if not isinstance(mode, str) or mode not in _MODES:
            raise _field_invalid("mode")
        normalized["mode"] = mode
    if "rules" in patch:
        rules_in = patch["rules"]
        if not isinstance(rules_in, dict):
            raise _field_invalid("rules")
        rules_out: dict[str, Any] = {}
        for key, value in rules_in.items():
            field = "rules." + key
            spec = _RULE_SPECS.get(key)
            if spec is None:
                raise _field_invalid(field)  # 未知规则键
            if value is None:
                raise _field_invalid(field)  # null 一律拒绝
            if isinstance(spec, dict):
                if not isinstance(value, dict):
                    raise _field_invalid(field)
                sub_out: dict[str, Any] = {}
                for sub_key, sub_value in value.items():
                    sub_field = field + "." + sub_key
                    checker = spec.get(sub_key)
                    if checker is None:
                        raise _field_invalid(sub_field)  # 未知子字段
                    if sub_value is None:
                        raise _field_invalid(sub_field)  # null 一律拒绝
                    checker(sub_value, sub_field)
                    sub_out[sub_key] = sub_value
                if sub_out:
                    rules_out[key] = sub_out  # 空子对象 = 无操作，跳过
            else:
                spec(value, field)
                rules_out[key] = value
        if rules_out:
            normalized["rules"] = rules_out
    if RECOVERY_CONTRACT_KEY in patch:
        try:
            normalized[RECOVERY_CONTRACT_KEY] = _validate_recovery_contract(patch[RECOVERY_CONTRACT_KEY])
        except SafetyContractError:
            raise _field_invalid(RECOVERY_CONTRACT_KEY) from None
    return normalized


# ---------------------------------------------------------------------------
# 合并与视图（omitted stays omitted 的落地点）
# ---------------------------------------------------------------------------
def _merge_policy(stored: dict[str, Any], normalized: dict[str, Any]) -> dict[str, Any]:
    """把规范化补丁合并进已存策略体。

    - mode：出现即替换。
    - 标量规则键：出现即替换。
    - 字典规则键：子字段级合并（只更新出现的子字段，不丢已有参数）。
    - trading_window 例外：整窗原子替换——半新半旧窗口（start 新 end 旧）
      会造出倒挂时间窗，fail-closed 纪律下不允许部分更新。
    """
    body = dict(stored)
    if "mode" in normalized:
        body["mode"] = normalized["mode"]
    if "rules" in normalized:
        rules = dict(body.get("rules") or {})
        for key, incoming in normalized["rules"].items():
            existing = rules.get(key)
            if (
                key != "trading_window"
                and isinstance(incoming, dict)
                and isinstance(existing, dict)
            ):
                merged_rule = dict(existing)
                merged_rule.update(incoming)
                rules[key] = merged_rule
            else:
                rules[key] = incoming
        _validate_max_holdings_rule(rules)
        body["rules"] = rules
    if RECOVERY_CONTRACT_KEY in normalized:
        body[RECOVERY_CONTRACT_KEY] = dict(normalized[RECOVERY_CONTRACT_KEY])
    return body


def _validate_max_holdings_rule(rules: Mapping[str, Any]) -> None:
    """Validate the optional R15 shape after merging its partial patch."""
    if "max_holdings" not in rules:
        return
    setting = rules["max_holdings"]
    field = "rules.max_holdings"
    if (not isinstance(setting, dict) or set(setting) - {"enabled", "limit"}
            or type(setting.get("enabled")) is not bool):
        raise _field_invalid(field + ".enabled")
    if "limit" in setting:
        _check_positive_int(setting["limit"], field + ".limit")
    if setting["enabled"] and "limit" not in setting:
        raise _field_invalid(field + ".limit")


def _view_of(policy: dict[str, Any]) -> dict[str, Any]:
    """读取视图：mode 缺省回填 NORMAL、rules 缺省视为全关——仅视图层默认，
    绝不写回存储（omitted stays omitted，paper_account_config.py L83-100 同款）。"""
    rules: dict[str, Any] = {}
    for key, value in (policy.get("rules") or {}).items():
        rules[key] = dict(value) if isinstance(value, dict) else value
    _validate_max_holdings_rule(rules)
    view = {"mode": policy.get("mode", "NORMAL"), "rules": rules}
    if RECOVERY_CONTRACT_KEY in policy:
        view[RECOVERY_CONTRACT_KEY] = dict(policy[RECOVERY_CONTRACT_KEY])
    return view


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _confirmation_cutoff(value: str) -> str:
    if type(value) is not str:
        raise _field_invalid("confirmation_cutoff_at")
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        parsed = None
    if parsed is None or parsed.tzinfo is None or parsed.utcoffset() is None:
        raise _field_invalid("confirmation_cutoff_at")
    return parsed.astimezone(timezone.utc).isoformat()


# User approvals and round-boundary applications live inside the original
# RiskPolicyStore owner row.  The complete policy_json value is already part
# of the V8 owner projection, so cold-copy verification covers these records
# without adding a second database or an unregistered SQLite namespace.
_RISK_POLICY_LIFECYCLE_KEY = "_risk_policy_activation_v1"
_ZERO_SHA256 = "0" * 64


def _lifecycle_event(events: list[dict[str, Any]], kind: str, **values: Any) -> dict[str, Any]:
    previous = events[-1]["event_sha256"] if events else _ZERO_SHA256
    body = {
        "seq": len(events) + 1,
        "kind": kind,
        **values,
        "previous_sha256": previous,
    }
    body["event_sha256"] = hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()
    return body


def _lifecycle_projection(
    stored: Mapping[str, Any], *, expected_account_id: str | None = None,
) -> dict[str, Any]:
    """Validate and project the immutable user-approval/activation event chain."""
    raw = stored.get(_RISK_POLICY_LIFECYCLE_KEY)
    if raw is None:
        return {"events": [], "pending": None, "approvals": {}, "applications": [],
                "checked_rounds": {}}
    if type(raw) is not dict or set(raw) != {"events"} or type(raw["events"]) is not list:
        raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
    events = raw["events"]
    pending = None
    approvals: dict[str, dict[str, Any]] = {}
    applications: list[dict[str, Any]] = []
    checked_rounds: dict[str, dict[str, Any]] = {}
    used_rounds: set[str] = set()
    expected_next_approval = None
    previous_sha256 = _ZERO_SHA256
    for index, event in enumerate(events, 1):
        if type(event) is not dict or event.get("seq") != index:
            raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
        kind = event.get("kind")
        if kind == "CONFIRMED":
            required = {
                "seq", "kind", "account_id", "approval_id", "command_digest",
                "base_version", "base_policy", "base_policy_digest", "patch", "candidate_policy",
                "candidate_digest", "confirmed_at", "confirmation", "actor",
                "previous_sha256", "event_sha256",
            }
            if set(event) != required or pending is not None:
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            account_id = event.get("account_id")
            approval_id = event.get("approval_id")
            base_version = event.get("base_version")
            base_policy = event.get("base_policy")
            patch = event.get("patch")
            candidate = event.get("candidate_policy")
            if (type(account_id) is not str or not _ACCOUNT_ID.fullmatch(account_id)
                    or (expected_account_id is not None and account_id != expected_account_id)
                    or type(approval_id) is not str or not approval_id.strip()
                    or len(approval_id) > 256 or any(ord(char) < 0x20 for char in approval_id)
                    or approval_id in approvals
                    or type(base_version) is not int or base_version < 1
                    or type(event.get("command_digest")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", event["command_digest"]) is None
                    or type(event.get("base_policy_digest")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", event["base_policy_digest"]) is None
                    or type(base_policy) is not dict
                    or type(event.get("candidate_digest")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", event["candidate_digest"]) is None
                    or type(candidate) is not dict
                    or event.get("confirmation") != USER_INTENT_CONFIRMATION
                    or event.get("actor") != "USER_SESSION"
                    or expected_next_approval not in (None, approval_id)):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            normalized = _validate_patch(patch)
            if _canonical(normalized) != _canonical(patch):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            base_normalized = _validate_patch(base_policy)
            if _canonical(_view_of(base_normalized)) != _canonical(base_policy):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            if hashlib.sha256(_canonical(base_policy).encode("utf-8")).hexdigest() != event["base_policy_digest"]:
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            candidate_normalized = _validate_patch(candidate)
            if _canonical(_view_of(candidate_normalized)) != _canonical(candidate):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            expected_command_digest = hashlib.sha256(_canonical({
                "account_id": account_id,
                "base_risk_policy_version": base_version,
                "patch": normalized,
                "candidate_digest": event["candidate_digest"],
            }).encode("utf-8")).hexdigest()
            expected_candidate = _view_of(_merge_policy(base_policy, normalized))
            if (event["command_digest"] != expected_command_digest
                    or _canonical(expected_candidate) != _canonical(candidate)):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            if hashlib.sha256(_canonical(candidate).encode("utf-8")).hexdigest() != event["candidate_digest"]:
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            try:
                confirmed_at = datetime.fromisoformat(event.get("confirmed_at"))
            except (TypeError, ValueError):
                confirmed_at = None
            if (confirmed_at is None or confirmed_at.tzinfo is None
                    or confirmed_at.utcoffset() is None or confirmed_at.utcoffset().total_seconds() != 0):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            approvals[approval_id] = event
            pending = event
            expected_next_approval = None
        elif kind == "SUPERSEDED":
            required = {
                "seq", "kind", "approval_id", "by_approval_id", "superseded_at",
                "previous_sha256", "event_sha256",
            }
            try:
                superseded_at = datetime.fromisoformat(event.get("superseded_at"))
            except (TypeError, ValueError):
                superseded_at = None
            if (set(event) != required or pending is None
                    or event.get("approval_id") != pending.get("approval_id")
                    or type(event.get("by_approval_id")) is not str
                    or not event["by_approval_id"].strip()
                    or superseded_at is None or superseded_at.tzinfo is None
                    or superseded_at.utcoffset() is None or superseded_at.utcoffset().total_seconds() != 0):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            pending = None
            expected_next_approval = event["by_approval_id"]
        elif kind == "APPLIED":
            required = {
                "seq", "kind", "approval_id", "round_key", "applied_version",
                "policy_digest", "applied_at", "previous_sha256", "event_sha256",
            }
            round_key = event.get("round_key")
            try:
                applied_at = datetime.fromisoformat(event.get("applied_at"))
            except (TypeError, ValueError):
                applied_at = None
            if (set(event) != required or pending is None
                    or event.get("approval_id") != pending.get("approval_id")
                    or type(round_key) is not str or not round_key.strip()
                    or len(round_key) > 256 or any(ord(char) < 0x20 for char in round_key)
                    or round_key in used_rounds or round_key not in checked_rounds
                    or pending.get("seq", 0) >= checked_rounds.get(round_key, {}).get("seq", 0)
                    or event.get("applied_version") != pending.get("base_version", 0) + 1
                    or event.get("policy_digest") != pending.get("candidate_digest")
                    or applied_at is None or applied_at.tzinfo is None
                    or applied_at.utcoffset() is None or applied_at.utcoffset().total_seconds() != 0):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            checked = checked_rounds.get(round_key, {})
            if "pending_approval_id" in checked and (
                checked.get("pending_approval_id") != event.get("approval_id")
                or checked.get("pending_eligible") is not True
            ):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            used_rounds.add(round_key)
            applications.append(event)
            pending = None
        elif kind == "ROUND_CHECKED":
            required = {
                "seq", "kind", "round_key", "observed_at", "previous_sha256", "event_sha256",
            }
            boundary_fields = {
                "confirmation_cutoff_at", "pending_approval_id", "pending_eligible",
            }
            round_key = event.get("round_key")
            try:
                observed_at = datetime.fromisoformat(event.get("observed_at"))
            except (TypeError, ValueError):
                observed_at = None
            if (frozenset(event) not in {frozenset(required), frozenset(required | boundary_fields)}
                    or type(round_key) is not str
                    or not round_key.strip() or len(round_key) > 256
                    or any(ord(char) < 0x20 for char in round_key)
                    or round_key in checked_rounds
                    or observed_at is None or observed_at.tzinfo is None
                    or observed_at.utcoffset() is None or observed_at.utcoffset().total_seconds() != 0):
                raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            if boundary_fields.issubset(event):
                cutoff = event.get("confirmation_cutoff_at")
                pending_id = event.get("pending_approval_id")
                eligible = event.get("pending_eligible")
                if cutoff is not None:
                    try:
                        parsed_cutoff = datetime.fromisoformat(cutoff)
                    except (TypeError, ValueError):
                        parsed_cutoff = None
                    if (parsed_cutoff is None or parsed_cutoff.tzinfo is None
                            or parsed_cutoff.utcoffset() is None
                            or parsed_cutoff.utcoffset().total_seconds() != 0
                            or parsed_cutoff.astimezone(timezone.utc).isoformat() != cutoff):
                        raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
                if pending_id is None:
                    if eligible is not False:
                        raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
                else:
                    approval = approvals.get(pending_id)
                    if (type(pending_id) is not str or approval is None
                            or pending is None or pending.get("approval_id") != pending_id
                            or type(eligible) is not bool):
                        raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
                    expected_eligible = (
                        cutoff is None or approval["confirmed_at"] <= cutoff
                    )
                    if eligible is not expected_eligible:
                        raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
            checked_rounds[round_key] = event
        else:
            raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
        if (event.get("previous_sha256") != previous_sha256
                or type(event.get("event_sha256")) is not str
                or hashlib.sha256(_canonical({key: value for key, value in event.items()
                                              if key != "event_sha256"}).encode("utf-8")).hexdigest()
                != event["event_sha256"]):
            raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
        previous_sha256 = event["event_sha256"]
    if expected_next_approval is not None:
        raise ValueError("RISK_POLICY_APPROVAL_STATE_INVALID")
    return {"events": events, "pending": pending, "approvals": approvals,
            "applications": applications, "checked_rounds": checked_rounds}


def _policy_diff(before: Mapping[str, Any], after: Mapping[str, Any]) -> list[dict[str, Any]]:
    changes: list[dict[str, Any]] = []

    def visit(left: Any, right: Any, path: str) -> None:
        if isinstance(left, Mapping) and isinstance(right, Mapping):
            for key in sorted(set(left) | set(right)):
                child = f"{path}.{key}" if path else str(key)
                visit(left.get(key), right.get(key), child)
        elif left != right:
            changes.append({"path": path, "before": left, "after": right})

    visit(before, after, "")
    return changes


# ---------------------------------------------------------------------------
# DDL（任务版列名逐字；actor CHECK 取 PLAN v2 fix SEC-4/C3 的 SYSTEM_RECOVERY 档；
# append-only 由触发器硬约束，audit 行不可改删）
# ---------------------------------------------------------------------------
_DDL = """
CREATE TABLE IF NOT EXISTS risk_policy_store (
  account_id          TEXT PRIMARY KEY,
  policy_json         TEXT NOT NULL,
  risk_policy_version INTEGER NOT NULL,
  updated_at          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS risk_policy_audit (
  audit_id     INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id   TEXT NOT NULL,
  version      INTEGER NOT NULL,
  actor        TEXT NOT NULL CHECK (actor IN ('USER_SESSION','SYSTEM_RECOVERY')),
  patch_digest TEXT NOT NULL,
  created_at   TEXT NOT NULL,
  confirmation TEXT CHECK (confirmation IS NULL OR confirmation = 'USER_INTENT')
);
CREATE TRIGGER IF NOT EXISTS trg_risk_policy_audit_no_update
BEFORE UPDATE ON risk_policy_audit
BEGIN
  SELECT RAISE(ABORT, 'RISK_POLICY_AUDIT_APPEND_ONLY');
END;
CREATE TRIGGER IF NOT EXISTS trg_risk_policy_audit_no_delete
BEFORE DELETE ON risk_policy_audit
BEGIN
  SELECT RAISE(ABORT, 'RISK_POLICY_AUDIT_APPEND_ONLY');
END;
"""

_AUDIT_ROW_KEYS = (
    "audit_id",
    "account_id",
    "version",
    "actor",
    "patch_digest",
    "created_at",
    "confirmation",
)


_PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_LOCK = threading.RLock()
_PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_ISSUED = threading.local()


def _risk_policy_successor_registry() -> dict[int, tuple[object, dict[str, object]]]:
    """Return and prune only this thread's issued RiskPolicy successor rows."""
    registry = getattr(_PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _profile_backup_risk_policy_successor_digest(value: object) -> str:
    from aq_next.persistence.profile_backup import _canonical, _sha256_bytes

    return _sha256_bytes(_canonical(value))


def _profile_backup_risk_policy_owner_evidence_payload(value: object) -> dict[str, object]:
    from aq_next.persistence.profile_backup import ProfileBackupOwnerEvidence

    if type(value) is not ProfileBackupOwnerEvidence or value.owner_id != "RiskPolicyStore":
        raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_SOURCE_ROW_INVALID")
    return {
        "owner_id": value.owner_id,
        "schema_id": value.schema_id,
        "schema_version": value.schema_version,
        "owned_paths": list(value.owned_paths),
        "disposition": value.disposition,
        "head_sha256": value.head_sha256,
        "validation_result": value.validation_result,
    }


def _register_profile_backup_risk_policy_successor_row(
    row: object, facts: dict[str, object],
) -> None:
    with _PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_LOCK:
        _risk_policy_successor_registry()[id(row)] = (row, facts)


class RiskPolicyStore:
    """版本化风控策略存储：read / save / save_system_recovery / recent_audit。

    存储体只保存调用者实际携带的键（omitted stays omitted）；读取视图按需
    回填 mode=NORMAL 等缺省，但绝不把默认值写进存储。
    """

    _PROFILE_BACKUP_V8_OWNER_SCHEMA = "RiskPolicyStore.audit-projection/2"
    _PROFILE_BACKUP_V8_OWNER_VERSION = 2

    def __init__(self, db_path: str | Path, *, profile_lease: ProfileLease) -> None:
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, db_path)
        self.path = self._profile_store_target
        self._lock = threading.RLock()  # 实例级互斥：初始化时创建（fix SEC-5 同款纪律）

    # -- 连接与事务 ---------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        try:
            self._profile_lease.assert_store_path(self.path)
            assert_owned_directory(self.path.parent, allow_missing=True)
            assert_sqlite_owned_paths(self.path, allow_missing=True)
        except PathGuardError as exc:
            raise RiskPolicyStoreError(RISK_POLICY_STORE_PATH_UNTRUSTED) from exc
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        try:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            self._profile_lease.assert_store_path(self.path)
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            return db
        except PathGuardError as exc:
            db.close()
            raise RiskPolicyStoreError(RISK_POLICY_STORE_PATH_UNTRUSTED) from exc
        except BaseException:
            db.close()
            raise

    @contextmanager
    def _transaction(self):
        with self._profile_lease.commit_operation():
            self._profile_lease.assert_store_path(self.path)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with closing(self._connect()) as setup:
                setup.executescript(_DDL)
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

    def _ensure_schema_initialized(self) -> None:
        """Initialize this owner's ordinary tables without inserting rows.

        V8 capture and cold recomputation bypass this normal-operation helper;
        their source and staged-copy reads remain strictly read-only.
        """
        if self._has_table("risk_policy_store") and self._has_table("risk_policy_audit"):
            return
        with self._lock:
            if self._has_table("risk_policy_store") and self._has_table("risk_policy_audit"):
                return
            with self._transaction():
                pass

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
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_ROOT_INVALID") from exc
        if (type(device_id) is not int or type(file_id) is not int
                or type(binding) is not str or re.fullmatch(r"[0-9a-f]{64}", binding) is None):
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_ROOT_INVALID")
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
                or result.get("result") != "PASS"
                or type(facts) is not dict
                or type(states) is not dict
                or set(states) != expected_states
                or any(value not in {"PRESENT", "SHARED_NAMESPACE_ABSENT"}
                       for value in states.values())
            ):
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID")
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
            return states["RiskPolicyStore"], witness
        except RiskPolicyStoreError:
            raise
        except Exception as exc:
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID") from exc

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
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_BINDING_INVALID")
        try:
            namespace_state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
            if namespace_state != "PRESENT":
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID")
            result = verify_profile_backup_connection(db)
            if type(result) is not dict or result.get("result") != "PASS":
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_ROWS_UNVERIFIED")
            expected_columns = {
                "risk_policy_store": ("account_id", "policy_json", "risk_policy_version", "updated_at"),
                "risk_policy_audit": (
                    "audit_id", "account_id", "version", "actor", "patch_digest", "created_at",
                    "confirmation",
                ),
            }
            for table, expected in expected_columns.items():
                columns = tuple(row[1] for row in db.execute(f"PRAGMA table_info({table})"))
                if columns != expected:
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID")
            old_row_factory = db.row_factory
            db.row_factory = sqlite3.Row
            try:
                policies = [dict(row) for row in db.execute(
                    "SELECT account_id,policy_json,risk_policy_version,updated_at "
                    "FROM risk_policy_store ORDER BY account_id"
                )]
                audits = [dict(row) for row in db.execute(
                    "SELECT audit_id,account_id,version,actor,patch_digest,created_at,confirmation "
                    "FROM risk_policy_audit ORDER BY audit_id"
                )]
                sequence_rows = [dict(row) for row in db.execute(
                    "SELECT name,seq FROM sqlite_sequence WHERE name='risk_policy_audit'"
                )]
            finally:
                db.row_factory = old_row_factory
            if (any(row["account_id"] != expected_account_id for row in policies)
                    or any(row["account_id"] != expected_account_id for row in audits)):
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_ACCOUNT_MISMATCH")
        except RiskPolicyStoreError:
            raise
        except Exception as exc:
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_HEAD_INVALID") from exc
        state_digest = hashlib.sha256(_canonical({
            "risk_policy_store": policies,
            "risk_policy_audit": audits,
            "sqlite_sequence": sequence_rows,
        }).encode("utf-8")).hexdigest()
        financial_digest = hashlib.sha256(_canonical([
            {"account_id": row["account_id"], "policy_json": row["policy_json"],
             "risk_policy_version": row["risk_policy_version"]}
            for row in policies
        ]).encode("utf-8")).hexdigest()
        audit_sequence = audits[-1]["audit_id"] if audits else 0
        audit_digest = hashlib.sha256(_canonical(audits).encode("utf-8")).hexdigest()
        owner_head = {
            "owner_id": "RiskPolicyStore",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": expected_account_id,
            "state_sha256": state_digest,
            "financial_state_sha256": financial_digest,
            "audit_sequence": audit_sequence,
            "audit_digest": audit_digest,
            "source_root_identity": source_root_identity,
            "profile_lease_generation": profile_lease_generation,
            "schema_validation_sha256": namespace_witness["schema_validation_sha256"],
        }
        return {
            "owner_id": "RiskPolicyStore",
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
        """Return every policy/audit value and its ordinary V8 cut row.

        This materialized projection is inspection data, not a sealed owner
        proof. Root and lease-generation facts validate the cut row and stay
        outside the semantic payload.
        """
        owner_row = cls._profile_backup_v8_cut_owner_row_from_connection(
            db, expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        _namespace_state, namespace_witness = cls._profile_backup_v8_namespace_witness(db)
        old_row_factory = db.row_factory
        db.row_factory = sqlite3.Row
        try:
            policies = [dict(row) for row in db.execute(
                "SELECT account_id,policy_json,risk_policy_version,updated_at "
                "FROM risk_policy_store ORDER BY account_id"
            )]
            audits = [dict(row) for row in db.execute(
                "SELECT audit_id,account_id,version,actor,patch_digest,created_at,confirmation "
                "FROM risk_policy_audit ORDER BY audit_id"
            )]
            sequence_rows = [dict(row) for row in db.execute(
                "SELECT name,seq FROM sqlite_sequence WHERE name='risk_policy_audit'"
            )]
        finally:
            db.row_factory = old_row_factory
        return {
            "owner_id": "RiskPolicyStore",
            "owner_row": owner_row,
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {
                "account_id": expected_account_id,
                "namespace_witness": namespace_witness,
                "risk_policy_store": policies,
                "risk_policy_audit": audits,
                "sqlite_sequence": sequence_rows,
            },
        }

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id, target_snapshot_cut,
    ):
        """Read complete policy semantics inside the exact target snapshot cut."""
        if type(self) is not RiskPolicyStore:
            raise RiskPolicyStoreError("RISK_POLICY_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(target_snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "paper-risk.sqlite3":
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PARTIAL_STORE")
                owner_row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(target_snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PARTIAL_STORE")
                return {
                    "owner_id": "RiskPolicyStore",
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
            raise RiskPolicyStoreError(exc.code) from exc
        except PathGuardError as exc:
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PATH_UNTRUSTED") from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute complete policy semantics from the immutable source copy."""
        if cls is not RiskPolicyStore:
            raise RiskPolicyStoreError("RISK_POLICY_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper-risk.sqlite3":
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
                owner_row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
                return {
                    "owner_id": "RiskPolicyStore",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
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
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
            return projection
        except RiskPolicyStoreError:
            raise
        except Exception as exc:
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_RECOMPUTE_FAILED") from exc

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
        if cls is not RiskPolicyStore:
            raise RiskPolicyStoreError("RISK_POLICY_ORIGINAL_OWNER_REQUIRED")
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
            owner_id="RiskPolicyStore",
            owner_path="paper-risk.sqlite3",
            error_cls=RiskPolicyStoreError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_target_store_factory,
            allow_shared_namespace_absence=False,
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
            owner_seal=_PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_SEAL,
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
        with _PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_LOCK:
            _risk_policy_successor_registry()[id(row)] = (row, facts)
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
        if cls is not RiskPolicyStore:
            raise RiskPolicyStoreError("RISK_POLICY_ORIGINAL_OWNER_REQUIRED")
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
                or value.owner_id != "RiskPolicyStore"
                or value.owner_seal is not _PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_RISK_POLICY_SUCCESSOR_LOCK:
                issued = _risk_policy_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            source_rows = [
                row for row in evidence.owners if row.owner_id == "RiskPolicyStore"
            ]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_STALE")
            fresh_material = prepare_owner_successor(
                owner_cls=cls,
                owner_id="RiskPolicyStore",
                owner_path="paper-risk.sqlite3",
                error_cls=RiskPolicyStoreError,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                target_store_factory=_target_store_factory,
                allow_shared_namespace_absence=False,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="RiskPolicyStore",
                error_cls=RiskPolicyStoreError,
                material=facts["material"],
                fresh_material=fresh_material,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_STALE")
        except RiskPolicyStoreError:
            raise
        except Exception as exc:
            raise RiskPolicyStoreError("RISK_POLICY_OWNER_SUCCESSOR_STALE") from exc

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut, expected_account_id,
    ):
        """Capture policy state and the actual append-only audit rows inside the source cut."""
        if type(self) is not RiskPolicyStore:
            raise RiskPolicyStoreError("RISK_POLICY_ORIGINAL_OWNER_REQUIRED")
        lease = self._profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            bound_path = lease.assert_store_path(self.path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "paper-risk.sqlite3":
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PARTIAL_STORE")
                row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PARTIAL_STORE")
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
            raise RiskPolicyStoreError(exc.code) from exc
        except PathGuardError as exc:
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_PATH_UNTRUSTED") from exc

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
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_BINDING_INVALID")
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "RiskPolicyStore",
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
            "owner_id": "RiskPolicyStore",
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
        """Recompute only this owner's row from the staged immutable risk DB."""
        if cls is not RiskPolicyStore:
            raise RiskPolicyStoreError("RISK_POLICY_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "paper-risk.sqlite3":
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
                row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
                return row
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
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
                raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED")
            return row
        except RiskPolicyStoreError:
            raise
        except Exception as exc:
            raise RiskPolicyStoreError("PROFILE_BACKUP_RISK_POLICY_RECOMPUTE_FAILED") from exc

    # -- 读 -----------------------------------------------------------------
    @profile_store_sqlite_operation
    def read(self, account_id: str) -> dict[str, Any]:
        """读账户当前策略与版本。

        无记录时返回 v1 全关配置（mode=NORMAL、rules 空），**不写任何行**
        （既有账户默认值不落库，omitted stays omitted）。
        """
        _validate_account_id(account_id)
        self._ensure_schema_initialized()
        if not self._has_table("risk_policy_store"):
            return {
                "policy": _view_of({}),
                "risk_policy_version": _IMPLICIT_INITIAL_VERSION,
            }
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT policy_json, risk_policy_version FROM risk_policy_store"
                " WHERE account_id = ?",
                (account_id,),
            ).fetchone()
        if row is None:
            return {
                "policy": _view_of({}),
                "risk_policy_version": _IMPLICIT_INITIAL_VERSION,
            }
        stored = json.loads(row[0])
        try:
            _lifecycle_projection(stored, expected_account_id=account_id)
        except (ValueError, RiskPolicyStoreError) as exc:
            raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID") from exc
        if RECOVERY_CONTRACT_KEY in stored:
            try:
                _validate_recovery_contract(stored[RECOVERY_CONTRACT_KEY])
            except SafetyContractError:
                raise _field_invalid(RECOVERY_CONTRACT_KEY) from None
        return {"policy": _view_of(stored), "risk_policy_version": row[1]}

    @profile_store_sqlite_operation
    def preview_next_round(
        self, account_id: str, base_version: int, patch: dict[str, Any],
    ) -> dict[str, Any]:
        """Return the exact current/candidate diff without creating a round or writing."""
        _validate_account_id(account_id)
        if isinstance(base_version, bool) or type(base_version) is not int or base_version < 1:
            raise _field_invalid("base_risk_policy_version")
        normalized = _validate_patch(patch)
        if not normalized:
            raise _field_invalid("patch")
        self._ensure_schema_initialized()
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT policy_json,risk_policy_version FROM risk_policy_store WHERE account_id=?",
                (account_id,),
            ).fetchone()
        stored = json.loads(row[0]) if row is not None else {}
        try:
            _lifecycle_projection(stored, expected_account_id=account_id)
        except (ValueError, RiskPolicyStoreError) as exc:
            raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID") from exc
        current_version = row[1] if row is not None else _IMPLICIT_INITIAL_VERSION
        if current_version != base_version:
            raise RiskPolicyStoreError(
                RISK_POLICY_VERSION_CONFLICT,
                details={"current": current_version, "base": base_version},
            )
        active = {key: value for key, value in stored.items()
                  if key != _RISK_POLICY_LIFECYCLE_KEY}
        before = _view_of(active)
        candidate = _view_of(_merge_policy(active, normalized))
        return {
            "base_risk_policy_version": current_version,
            "candidate_risk_policy_version": current_version + 1,
            "policy": before,
            "candidate_policy": candidate,
            "changes": _policy_diff(before, candidate),
            "candidate_digest": hashlib.sha256(_canonical(candidate).encode("utf-8")).hexdigest(),
        }

    @profile_store_sqlite_commit
    def confirm_next_round(
        self,
        account_id: str,
        base_version: int,
        patch: dict[str, Any],
        *,
        approval_id: str,
        candidate_digest: str,
        confirmation: str | None = None,
    ) -> dict[str, Any]:
        """Persist a user-confirmed policy version for a later legal round."""
        if confirmation != USER_INTENT_CONFIRMATION:
            raise RiskPolicyStoreError(FORBIDDEN_RISK_WRITE)
        _validate_account_id(account_id)
        if isinstance(base_version, bool) or type(base_version) is not int or base_version < 1:
            raise _field_invalid("base_risk_policy_version")
        if (type(approval_id) is not str or not approval_id.strip()
                or len(approval_id) > 256 or any(ord(char) < 0x20 for char in approval_id)):
            raise _field_invalid("approval_id")
        if (type(candidate_digest) is not str
                or re.fullmatch(r"[0-9a-f]{64}", candidate_digest) is None):
            raise _field_invalid("candidate_digest")
        normalized = _validate_patch(patch)
        if not normalized:
            raise _field_invalid("patch")
        command_digest = hashlib.sha256(_canonical({
            "account_id": account_id,
            "base_risk_policy_version": base_version,
            "patch": normalized,
            "candidate_digest": candidate_digest,
        }).encode("utf-8")).hexdigest()
        with self._lock:
            with self._transaction() as db:
                row = db.execute(
                    "SELECT policy_json,risk_policy_version,updated_at "
                    "FROM risk_policy_store WHERE account_id=?",
                    (account_id,),
                ).fetchone()
                stored = json.loads(row[0]) if row is not None else {}
                try:
                    lifecycle = _lifecycle_projection(stored, expected_account_id=account_id)
                except (ValueError, RiskPolicyStoreError) as exc:
                    raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID") from exc
                prior = lifecycle["approvals"].get(approval_id)
                if prior is not None:
                    if prior["command_digest"] != command_digest:
                        raise RiskPolicyStoreError("IDEMPOTENCY_CONFLICT")
                    return self._approval_result(
                        prior, lifecycle, row[1] if row is not None else _IMPLICIT_INITIAL_VERSION,
                        row[2] if row is not None else None,
                    )
                current_version = row[1] if row is not None else _IMPLICIT_INITIAL_VERSION
                if current_version != base_version:
                    raise RiskPolicyStoreError(
                        RISK_POLICY_VERSION_CONFLICT,
                        details={"current": current_version, "base": base_version},
                    )
                active = {key: value for key, value in stored.items()
                          if key != _RISK_POLICY_LIFECYCLE_KEY}
                before = _view_of(active)
                candidate_raw = _merge_policy(active, normalized)
                candidate = _view_of(candidate_raw)
                changes = _policy_diff(before, candidate)
                computed_candidate_digest = hashlib.sha256(_canonical(candidate).encode("utf-8")).hexdigest()
                if computed_candidate_digest != candidate_digest:
                    raise RiskPolicyStoreError("RISK_POLICY_PREVIEW_MISMATCH")
                if not changes:
                    return {
                        "status": "UNCHANGED",
                        "policy": before,
                        "risk_policy_version": current_version,
                        "pending_activation": None,
                    }
                self._assert_active_safety_thresholds_maintained(
                    db, account_id=account_id, candidate=candidate,
                )
                events = list(lifecycle["events"])
                prior_pending = lifecycle["pending"]
                now = _utc_now_iso()
                if prior_pending is not None:
                    events.append(_lifecycle_event(
                        events, "SUPERSEDED",
                        approval_id=prior_pending["approval_id"],
                        by_approval_id=approval_id,
                        superseded_at=now,
                    ))
                approval = _lifecycle_event(
                    events, "CONFIRMED",
                    account_id=account_id,
                    approval_id=approval_id,
                    command_digest=command_digest,
                    base_version=base_version,
                    base_policy=before,
                    base_policy_digest=hashlib.sha256(_canonical(before).encode("utf-8")).hexdigest(),
                    patch=normalized,
                    candidate_policy=candidate,
                    candidate_digest=computed_candidate_digest,
                    confirmed_at=now,
                    confirmation=USER_INTENT_CONFIRMATION,
                    actor="USER_SESSION",
                )
                events.append(approval)
                persisted = dict(active)
                persisted[_RISK_POLICY_LIFECYCLE_KEY] = {"events": events}
                updated_at = row[2] if row is not None else now
                db.execute(
                    "INSERT INTO risk_policy_store"
                    " (account_id,policy_json,risk_policy_version,updated_at) VALUES (?,?,?,?)"
                    " ON CONFLICT(account_id) DO UPDATE SET policy_json=excluded.policy_json",
                    (account_id, json.dumps(persisted, ensure_ascii=False, separators=(",", ":")),
                     current_version, updated_at),
                )
                lifecycle = _lifecycle_projection(persisted, expected_account_id=account_id)
        return self._approval_result(approval, lifecycle, current_version, updated_at)

    @staticmethod
    def _approval_result(approval, lifecycle, active_version, updated_at):
        if lifecycle["pending"] is not None and lifecycle["pending"]["approval_id"] == approval["approval_id"]:
            status = "PENDING"
        elif any(item["approval_id"] == approval["approval_id"] for item in lifecycle["applications"]):
            status = "APPLIED"
        else:
            status = "SUPERSEDED"
        return {
            "status": status,
            "candidate_policy": approval["candidate_policy"],
            "risk_policy_version": active_version,
            "updated_at": updated_at,
            "pending_activation": RiskPolicyStore._pending_summary(approval, status, active_version),
        }

    @staticmethod
    def _pending_summary(approval, status, active_version):
        effective_status = (
            "VERSION_CONFLICT"
            if status == "PENDING" and approval["base_version"] != active_version
            else status
        )
        return {
            "approval_id": approval["approval_id"],
            "status": effective_status,
            "base_risk_policy_version": approval["base_version"],
            "candidate_risk_policy_version": approval["base_version"] + 1,
            "policy": approval["candidate_policy"],
            "candidate_digest": approval["candidate_digest"],
            "confirmed_at": approval["confirmed_at"],
        }

    @profile_store_sqlite_operation
    def activation_status(self, account_id: str) -> dict[str, Any]:
        """Read the durable pending version and latest application receipt."""
        _validate_account_id(account_id)
        self._ensure_schema_initialized()
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT policy_json,risk_policy_version FROM risk_policy_store WHERE account_id=?",
                (account_id,),
            ).fetchone()
        stored = json.loads(row[0]) if row is not None else {}
        active_version = row[1] if row is not None else _IMPLICIT_INITIAL_VERSION
        try:
            lifecycle = _lifecycle_projection(stored, expected_account_id=account_id)
        except (ValueError, RiskPolicyStoreError) as exc:
            raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID") from exc
        pending = lifecycle["pending"]
        latest = lifecycle["applications"][-1] if lifecycle["applications"] else None
        return {
            "pending": self._pending_summary(pending, "PENDING", active_version) if pending else None,
            "latest_application": ({
                "approval_id": latest["approval_id"],
                "round_key": latest["round_key"],
                "risk_policy_version": latest["applied_version"],
                "policy_digest": latest["policy_digest"],
                "applied_at": latest["applied_at"],
            } if latest else None),
        }

    @profile_store_sqlite_commit
    def apply_pending_for_round(
        self, account_id: str, round_key: str, *, confirmation_cutoff_at: str,
    ) -> dict[str, Any] | None:
        """Apply one approved version atomically at an owner-supplied round boundary."""
        _validate_account_id(account_id)
        if (type(round_key) is not str or not round_key.strip()
                or len(round_key) > 256 or any(ord(char) < 0x20 for char in round_key)):
            raise _field_invalid("round_key")
        cutoff = _confirmation_cutoff(confirmation_cutoff_at)
        deferred_error = None
        result = None
        with self._lock:
            with self._transaction() as db:
                row = db.execute(
                    "SELECT policy_json,risk_policy_version,updated_at "
                    "FROM risk_policy_store WHERE account_id=?",
                    (account_id,),
                ).fetchone()
                stored = json.loads(row[0]) if row is not None else {}
                try:
                    lifecycle = _lifecycle_projection(stored, expected_account_id=account_id)
                except (ValueError, RiskPolicyStoreError) as exc:
                    raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID") from exc
                prior_check = lifecycle["checked_rounds"].get(round_key)
                prior_application = next((event for event in lifecycle["applications"]
                                          if event["round_key"] == round_key), None)
                if prior_check is not None:
                    if prior_application is not None:
                        approval = lifecycle["approvals"][prior_application["approval_id"]]
                        return {
                            "status": "APPLIED",
                            "policy": approval["candidate_policy"],
                            "risk_policy_version": prior_application["applied_version"],
                            "updated_at": prior_application["applied_at"],
                            "application_receipt": {
                                "approval_id": prior_application["approval_id"],
                                "round_key": prior_application["round_key"],
                                "risk_policy_version": prior_application["applied_version"],
                                "policy_digest": prior_application["policy_digest"],
                                "applied_at": prior_application["applied_at"],
                                "replayed": True,
                            },
                        }
                    checked_approval_id = prior_check.get("pending_approval_id")
                    if checked_approval_id is not None:
                        approval = lifecycle["approvals"].get(checked_approval_id)
                        return {
                            "status": "PENDING_FOR_NEXT_ROUND",
                            "round_key": round_key,
                            "approval_id": checked_approval_id,
                            "confirmed_at": approval.get("confirmed_at") if approval else None,
                            "replayed": True,
                        }
                    return {"status": "NO_PENDING", "round_key": round_key, "replayed": True}

                events = list(lifecycle["events"])
                now = _utc_now_iso()
                pending = lifecycle["pending"]
                pending_id = pending["approval_id"] if pending is not None else None
                pending_eligible = bool(
                    pending is not None and pending["confirmed_at"] <= cutoff
                )
                events.append(_lifecycle_event(
                    events, "ROUND_CHECKED", round_key=round_key, observed_at=now,
                    confirmation_cutoff_at=cutoff,
                    pending_approval_id=pending_id,
                    pending_eligible=pending_eligible,
                ))
                current_version = row[1] if row is not None else _IMPLICIT_INITIAL_VERSION
                updated_at = row[2] if row is not None else now
                active = {key: value for key, value in stored.items()
                          if key != _RISK_POLICY_LIFECYCLE_KEY}
                if pending is not None and not pending_eligible:
                    result = {
                        "status": "PENDING_FOR_NEXT_ROUND",
                        "round_key": round_key,
                        "approval_id": pending["approval_id"],
                        "confirmed_at": pending["confirmed_at"],
                        "replayed": False,
                    }
                elif pending is not None:
                    if current_version != pending["base_version"]:
                        deferred_error = RiskPolicyStoreError(
                            RISK_POLICY_VERSION_CONFLICT,
                            details={"current": current_version, "base": pending["base_version"]},
                        )
                    else:
                        current_policy = _view_of(active)
                        current_digest = hashlib.sha256(_canonical(current_policy).encode("utf-8")).hexdigest()
                        if current_digest != pending["base_policy_digest"]:
                            deferred_error = RiskPolicyStoreError(RISK_POLICY_VERSION_CONFLICT)
                        else:
                            candidate_raw = _merge_policy(active, pending["patch"])
                            candidate = _view_of(candidate_raw)
                            candidate_digest = hashlib.sha256(_canonical(candidate).encode("utf-8")).hexdigest()
                            if candidate_digest != pending["candidate_digest"]:
                                raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID")
                            try:
                                self._assert_active_safety_thresholds_maintained(
                                    db, account_id=account_id, candidate=candidate,
                                )
                            except RiskPolicyStoreError as exc:
                                deferred_error = exc
                            if deferred_error is None:
                                new_version = current_version + 1
                                patch_digest = hashlib.sha256(_canonical(pending["patch"]).encode("utf-8")).hexdigest()
                                db.execute(
                                    "INSERT INTO risk_policy_audit"
                                    " (account_id,version,actor,patch_digest,created_at,confirmation)"
                                    " VALUES (?,?,?,?,?,?)",
                                    (account_id, new_version, "USER_SESSION", patch_digest, now,
                                     USER_INTENT_CONFIRMATION),
                                )
                                events.append(_lifecycle_event(
                                    events, "APPLIED",
                                    approval_id=pending["approval_id"],
                                    round_key=round_key,
                                    applied_version=new_version,
                                    policy_digest=candidate_digest,
                                    applied_at=now,
                                ))
                                persisted = dict(candidate_raw)
                                persisted[_RISK_POLICY_LIFECYCLE_KEY] = {"events": events}
                                db.execute(
                                    "UPDATE risk_policy_store SET policy_json=?,risk_policy_version=?,updated_at=? "
                                    "WHERE account_id=?",
                                    (json.dumps(persisted, ensure_ascii=False, separators=(",", ":")),
                                     new_version, now, account_id),
                                )
                                result = {
                                    "status": "APPLIED",
                                    "policy": candidate,
                                    "risk_policy_version": new_version,
                                    "updated_at": now,
                                    "application_receipt": {
                                        "approval_id": pending["approval_id"],
                                        "round_key": round_key,
                                        "risk_policy_version": new_version,
                                        "policy_digest": candidate_digest,
                                        "applied_at": now,
                                        "replayed": False,
                                    },
                                }
                if deferred_error is not None or pending is None or not pending_eligible:
                    persisted = dict(active)
                    persisted[_RISK_POLICY_LIFECYCLE_KEY] = {"events": events}
                    db.execute(
                        "INSERT INTO risk_policy_store"
                        " (account_id,policy_json,risk_policy_version,updated_at) VALUES (?,?,?,?)"
                        " ON CONFLICT(account_id) DO UPDATE SET policy_json=excluded.policy_json",
                        (account_id, json.dumps(persisted, ensure_ascii=False, separators=(",", ":")),
                         current_version, updated_at),
                    )
                    if pending is None:
                        result = {"status": "NO_PENDING", "round_key": round_key, "replayed": False}
        if deferred_error is not None:
            raise deferred_error
        return result

    # -- 写（用户会话链） ----------------------------------------------------
    @profile_store_sqlite_commit
    def save(
        self,
        account_id: str,
        base_version: int,
        patch: dict[str, Any],
        *,
        confirmation: str | None = None,
    ) -> dict[str, Any]:
        """用户会话保存（web 层经完整门禁序列后调用），生成新版本。

        confirmation 必须等于 "USER_INTENT"（fix SEC-3/C6 人工操作证明 (b) 项；
        (a) 项 HTTP 门禁序列由 web.py 承载）。脚本/服务/模型默认不带 -> 抛
        FORBIDDEN_RISK_WRITE。返回 {policy, risk_policy_version, updated_at}
        （GET 形状核心字段，配置序列化快照可导出，A9）。
        """
        if confirmation != USER_INTENT_CONFIRMATION:
            raise RiskPolicyStoreError(FORBIDDEN_RISK_WRITE)
        return self._commit(
            account_id,
            base_version,
            patch,
            actor="USER_SESSION",
            confirmation=USER_INTENT_CONFIRMATION,
        )

    # -- 写（内部组件链） ----------------------------------------------------
    @profile_store_sqlite_commit
    def save_system_recovery(
        self,
        account_id: str,
        base_version: int,
        patch: dict[str, Any],
        *,
        actor: str,
    ) -> dict[str, Any]:
        """内部组件（调度器/gate/恢复逻辑）专用写通道。

        必须携带 actor 以 SYSTEM_ 开头的上下文；只产生 actor=SYSTEM_RECOVERY
        审计行（confirmation 恒空——内部组件不得伪造人工证明）。
        base_version 乐观锁同样适用。
        """
        self._ensure_schema_initialized()
        if (
            not isinstance(actor, str)
            or not actor.startswith("SYSTEM_")
            or len(actor) <= len("SYSTEM_")
        ):
            raise RiskPolicyStoreError(FORBIDDEN_RISK_WRITE)
        if isinstance(patch, dict) and RECOVERY_CONTRACT_KEY in patch:
            # A background recovery path can never opt an account into, out of,
            # or between the explicit user-selected D3 contracts.
            raise RiskPolicyStoreError(FORBIDDEN_RISK_WRITE)
        return self._commit(
            account_id,
            base_version,
            patch,
            actor=SYSTEM_AUDIT_ACTOR,
            confirmation=None,
        )

    # -- 审计摘要（GET /api/risk-policy audit 摘要落点，最近 10 条变更） ------
    @profile_store_sqlite_operation
    def recent_audit(self, account_id: str, *, limit: int = 10) -> list[dict[str, Any]]:
        _validate_account_id(account_id)
        if isinstance(limit, bool) or type(limit) is not int or limit < 1:
            raise _field_invalid("limit")
        if not self._has_table("risk_policy_audit"):
            return []
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT audit_id, account_id, version, actor, patch_digest,"
                " created_at, confirmation FROM risk_policy_audit"
                " WHERE account_id = ? ORDER BY audit_id DESC LIMIT ?",
                (account_id, limit),
            ).fetchall()
        return [dict(zip(_AUDIT_ROW_KEYS, row)) for row in rows]

    @profile_store_sqlite_operation
    def event_facts(self, account_id, *, cursor=None, limit=100):
        """Bounded original audit facts, including their process-recorded time."""
        from aq_next.contracts import digest
        from aq_next.persistence.event_facts import source_page
        _validate_account_id(account_id)
        if not self._has_table("risk_policy_audit"):
            return {"items": [], "next_cursor": None, "head_seq": 0}
        with self._lock, closing(self._connect()) as db:
            db.execute("BEGIN")
            maximum, count = db.execute("SELECT COALESCE(MAX(audit_id),0),COUNT(*) FROM risk_policy_audit").fetchone()
            head = db.execute("SELECT seq FROM sqlite_sequence WHERE name='risk_policy_audit'").fetchone()
            if maximum != count or (head and head[0] != maximum):
                raise ValueError("SOURCE_FACTS_INVALID")
            def decode(row):
                body = dict(zip(_AUDIT_ROW_KEYS, row))
                return dict(seq=row[0], digest=digest(body), body=body)
            # The db may contain multiple accounts; the adapter selects its own
            # account after reading the verified global audit sequence.
            return source_page(db, "SELECT audit_id AS seq,account_id,version,actor,patch_digest,created_at,confirmation FROM risk_policy_audit",
                               cursor=cursor, limit=limit, decode=decode)

    # -- 内部：合并 + 乐观锁 + 两写同事务 -------------------------------------
    @profile_store_sqlite_commit
    def _commit(
        self,
        account_id: str,
        base_version: int,
        patch: Any,
        *,
        actor: str,
        confirmation: str | None,
    ) -> dict[str, Any]:
        _validate_account_id(account_id)
        if isinstance(base_version, bool) or type(base_version) is not int or base_version < 1:
            raise _field_invalid("base_risk_policy_version")
        # 校验在锁外完成：非法补丁绝不触碰存储。
        normalized = _validate_patch(patch)
        digest = hashlib.sha256(_canonical(normalized).encode("utf-8")).hexdigest()
        with self._lock:
            with self._transaction() as db:
                row = db.execute(
                    "SELECT policy_json, risk_policy_version, updated_at"
                    " FROM risk_policy_store WHERE account_id = ?",
                    (account_id,),
                ).fetchone()
                current_version = row[1] if row is not None else _IMPLICIT_INITIAL_VERSION
                if base_version != current_version:
                    # 并发双开页保存：base 不等于当前版本 -> 版本冲突。
                    raise RiskPolicyStoreError(
                        RISK_POLICY_VERSION_CONFLICT,
                        details={"current": current_version, "base": base_version},
                    )
                stored = json.loads(row[0]) if row is not None else {}
                try:
                    _lifecycle_projection(stored, expected_account_id=account_id)
                except (ValueError, RiskPolicyStoreError) as exc:
                    raise RiskPolicyStoreError("RISK_POLICY_APPROVAL_STATE_INVALID") from exc
                if RECOVERY_CONTRACT_KEY in stored:
                    try:
                        _validate_recovery_contract(stored[RECOVERY_CONTRACT_KEY])
                    except SafetyContractError:
                        raise _field_invalid(RECOVERY_CONTRACT_KEY) from None
                merged = _merge_policy(stored, normalized)
                self._assert_active_safety_thresholds_maintained(
                    db, account_id=account_id, candidate=_view_of(merged)
                )
                if _canonical(merged) == _canonical(stored):
                    # 幂等重放（fix SEC-8）：同 base+同 patch 返回首次结果，
                    # 不自增版本、不产生重复审计行。
                    return {
                        "policy": _view_of(merged),
                        "risk_policy_version": current_version,
                        "updated_at": row[2] if row is not None else None,
                    }
                new_version = current_version + 1
                now = _utc_now_iso()
                # 先写审计（append-only），再提交新版本；两写同事务（fix SEC-4/C3）。
                db.execute(
                    "INSERT INTO risk_policy_audit"
                    " (account_id, version, actor, patch_digest, created_at, confirmation)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (account_id, new_version, actor, digest, now, confirmation),
                )
                db.execute(
                    "INSERT INTO risk_policy_store"
                    " (account_id, policy_json, risk_policy_version, updated_at)"
                    " VALUES (?, ?, ?, ?)"
                    " ON CONFLICT(account_id) DO UPDATE SET"
                    " policy_json = excluded.policy_json,"
                    " risk_policy_version = excluded.risk_policy_version,"
                    " updated_at = excluded.updated_at",
                    (
                        account_id,
                        json.dumps(merged, ensure_ascii=False, separators=(",", ":")),
                        new_version,
                        now,
                    ),
                )
        return {
            "policy": _view_of(merged),
            "risk_policy_version": new_version,
            "updated_at": now,
        }

    @staticmethod
    def _assert_active_safety_thresholds_maintained(
        db: sqlite3.Connection, *, account_id: str, candidate: dict[str, Any]
    ) -> None:
        """Prevent policy edits from relaxing an active safe15 lock's trigger.

        The lock prefix is a durable marker.  If its immutable sidecar is absent
        or unverifiable, policy writes fail closed instead of silently treating
        that lock as a legacy lock.
        """
        tables = {
            row[0]
            for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if "risk_lock" not in tables:
            return
        active = db.execute(
            "SELECT lock_id FROM risk_lock WHERE status='ACTIVE' AND lock_id LIKE 'risk-lock-safe15-%'"
        ).fetchall()
        if not active:
            return
        if "risk_lock_safety_contracts" not in tables:
            raise RiskPolicyStoreError("RISK_POLICY_SAFETY_CONTRACT_INVALID")
        from aq_next.execution.risk_safety_contract import (
            SafetyContractError,
            threshold_specs,
            validate_safety_contract,
        )

        try:
            candidate_specs = threshold_specs(candidate)
        except SafetyContractError:
            raise RiskPolicyStoreError("RISK_POLICY_SAFETY_THRESHOLD_RELAXED") from None
        for lock_row in active:
            row = db.execute(
                "SELECT payload,digest FROM risk_lock_safety_contracts WHERE lock_id=?",
                (lock_row[0],),
            ).fetchone()
            if row is None:
                raise RiskPolicyStoreError("RISK_POLICY_SAFETY_CONTRACT_INVALID")
            try:
                parsed = json.loads(row[0])
                if not isinstance(parsed, dict) or _safety_canonical_json(parsed) != row[0] or _safety_sha256_json(parsed) != row[1]:
                    raise SafetyContractError("SAFETY_CONTRACT_INVALID")
                original = validate_safety_contract(parsed)
                if original["account_id"] != account_id:
                    continue
                original_specs = threshold_specs(original["policy_snapshot"])
                for rule_id, before in original_specs.items():
                    after = candidate_specs.get(rule_id)
                    if after is None or after["basis"] != before["basis"]:
                        raise SafetyContractError("SAFETY_THRESHOLD_RELAXED")
                    before_value = Decimal(before["threshold"])
                    after_value = Decimal(after["threshold"])
                    if rule_id == "R1":
                        relaxed = after_value < before_value
                    elif rule_id in {"R2", "R11", "R12"}:
                        relaxed = after_value > before_value
                    else:  # threshold_specs is closed over R1/R2/R11/R12
                        relaxed = True
                    if relaxed:
                        raise SafetyContractError("SAFETY_THRESHOLD_RELAXED")
            except (ValueError, TypeError, KeyError, SafetyContractError, json.JSONDecodeError):
                raise RiskPolicyStoreError("RISK_POLICY_SAFETY_THRESHOLD_RELAXED") from None
