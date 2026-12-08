"""Persistent, account-isolated notifications for the existing Paper host."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import threading
from typing import Any, Mapping

from aq_next.persistence.path_guard import (
    assert_owned_directory,
    assert_regular_owned_file,
)
from aq_next.persistence.profile_lease import ProfileLease


_SCHEMA = "AQN-ACCOUNT-NOTIFICATION-CENTER/4"
_RESEARCH_SCHEMA = "AQN-ACCOUNT-NOTIFICATION-CENTER/3"
_ARCHIVED_SCHEMA = "AQN-ACCOUNT-NOTIFICATION-CENTER/2"
_LEGACY_SCHEMA = "AQN-ACCOUNT-NOTIFICATION-CENTER/1"
_ARCHIVE_SCHEMA = "AQN-ACCOUNT-NOTIFICATION-ARCHIVE-PAGE/1"
_ARCHIVE_ID_SCHEMA = "AQN-ACCOUNT-NOTIFICATION-ARCHIVE-ID/1"
_STORAGE_DIRECTORY = ".aqn-account-notification-centers"
_MAX_STATE_BYTES = 4 * 1024 * 1024
_MAX_ARCHIVE_PAGE_BYTES = 1024 * 1024
_MAX_ITEMS = 1000
_ARCHIVE_PAGE_SIZE = 128
_MAX_PENDING_FILLS = 2000
_MAX_ORDERS = 1000
_MAX_PAGE_SIZE = 100
_MAX_ACK_IDS = 100
_MAX_GENERATION_LENGTH = 128
_MAX_EVENT_TYPE_LENGTH = 96
_MAX_TEXT_LENGTH = 2048
_CODE = re.compile(r"^[A-Z0-9_]{1,96}$")
_ID = re.compile(r"^[a-z][a-z0-9-]{8,159}$")
_PAGE_CURSOR = re.compile(r"^[1-9][0-9]{0,9}$")
_NUMBER = re.compile(r"^[0-9]{1,18}(?:\.[0-9]{1,8})?$")
_SOURCE_CURSOR_NAMES = {"strategy_optimization", "close_available"}
_RESEARCH_KINDS = {"SOURCE_REFRESH", "ANALYSIS_ONLY"}
_RESEARCH_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_MAX_RESEARCH_SCOPES = 256
_MAX_RESEARCH_REASONS = 32
_MAX_SOURCE_CURSOR_LENGTH = 1024
_MAX_CLOSE_CURSOR_LENGTH = 4096
_CLOSE_ATTENTION_STATUSES = {"PARTIAL", "RECOVERY_REQUIRED", "UNKNOWN"}
_CLOSE_STATUSES = _CLOSE_ATTENTION_STATUSES | {"SUBMITTED", "NO_AVAILABLE"}
_CLOSE_COMPLETION_STATES = {
    "AWAITING_FILLS", "ORDERS_TERMINAL", "NO_ORDERS_SUBMITTED", "RECOVERY_REQUIRED",
}
_SOURCE_NOTIFICATION_TYPES = {
    "STRATEGY_CANDIDATE_PENDING",
    "RISK_POLICY_APPROVAL_PENDING",
    "TEAM_RECOVERY_RESUMED",
    "TEAM_RECOVERY_ATTEMPT_FAILED",
    "SANDBOX_FILL",
    "SANDBOX_RULE_TRIGGERED",
    "SANDBOX_PROPOSAL_PENDING",
    "SANDBOX_TASK_COMPLETED",
    "SANDBOX_TASK_FAILED",
    "SANDBOX_TASK_MISSED",
    "SANDBOX_CIRCUIT_BREAKER",
}
_STORE_LOCKS_GUARD = threading.Lock()
_STORE_LOCKS: dict[str, threading.RLock] = {}

_ALERT_MESSAGES = {
    "RISK_BLOCKED": "A Paper risk control blocked an action. Review the local status page.",
    "RISK_LOCK_TRIGGERED": "A Paper risk lock was triggered. Review the local status page.",
    "RISK_PROMPT_INJECTION_BLOCKED": "A research instruction was blocked by a safety control.",
    "ORDER_REJECTED": "A Paper order was rejected. Review the local status page.",
    "QUOTA_RESERVATION_REJECTED": "A Paper capacity check rejected an action. Review the local status page.",
    "ERROR_RECOVERABLE": "The Paper host recorded a recoverable error. Review the local status page.",
}

_SOURCE_NOTIFICATION_COPY = {
    "SANDBOX_FILL": ("沙盒模拟成交", "本地沙盒已记录一笔模拟成交。请查看沙盒账户记录。"),
    "SANDBOX_RULE_TRIGGERED": ("沙盒价格规则触发", "请到盯盘与风控查看价格规则回执。"),
    "SANDBOX_PROPOSAL_PENDING": ("沙盒提案待确认", "请到盯盘与风控核对团队提案。"),
    "SANDBOX_TASK_COMPLETED": ("定时研判已完成", "请到定时自动化任务查看完整运行结果。"),
    "SANDBOX_TASK_FAILED": ("定时研判未完成", "请到定时自动化任务查看运行错误和历史。"),
    "SANDBOX_TASK_MISSED": ("定时研判漏跑", "请到定时自动化任务补跑或忽略本次计划。"),
    "SANDBOX_CIRCUIT_BREAKER": ("沙盒日内熔断", "请到盯盘与风控查看触发记录。"),
    "STRATEGY_CANDIDATE_PENDING": (
        "Strategy approval is pending",
        "A completed strategy optimization is waiting for your review.",
    ),
    "RISK_POLICY_APPROVAL_PENDING": (
        "Risk policy approval is pending",
        "A risk policy change is waiting for your review.",
    ),
    "TEAM_RECOVERY_RESUMED": (
        "Team recovery completed",
        "The recorded team recovery completed and Paper resumed.",
    ),
    "TEAM_RECOVERY_ATTEMPT_FAILED": (
        "Team recovery attempt failed",
        "The recorded team recovery attempt failed. Paper remains stopped.",
    ),
}


class NotificationCenterError(RuntimeError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _research_notification_copy(kind: str, code: str, recovered: bool) -> tuple[str, str]:
    label = "数据来源更新" if kind == "SOURCE_REFRESH" else "有限分析"
    if recovered:
        history_boundary = "不改变历史调用结果或费用记录。" if kind == "ANALYSIS_ONLY" else ""
        return (
            f"{label}的已记录故障已解除",
            f"该故障（{code}）已有后续同类任务成功结果。仅该项当前恢复，"
            "不代表完整研究、数据授权或交易已就绪。"
            f"{history_boundary}请返回研究页查看当前范围。",
        )
    # Minute source reasons may accompany a successful saved observation.
    # Keep their original episodes; copy must not reclassify saving as failure.
    minute_copy = {
        "IFIND_MINUTE_SOURCE_AUTHENTICITY_UNVERIFIED": ("分钟来源证明待核验", "分钟原始观察的来源真实性尚未核验。已保存的记录不因此变成保存失败，也不能作为来源已获证明的结论；请在研究页定位原观察及其证据。"),
        "IFIND_MINUTE_MODEL_RIGHTS_UNVERIFIED": ("分钟数据模型用途待核验", "分钟数据供模型使用的许可尚未核验；保存原始观察不等于获准送入模型。请核对来源的模型用途许可及原校验缺口，不要将其当作模型服务故障。"),
        "IFIND_MINUTE_PARTIAL_SECURITY_SCOPE": ("分钟来源覆盖范围有限", "本批仅处理部分证券，轮转中尚未检查的证券不是已失败或没有数据。请在研究页查看本批范围与逐证券原因，已保存记录仍按各自回执保留。"),
        "SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE": ("分钟来源存在逐证券缺口", "本批证券未全部取得可核对的来源记录；部分已保存不代表全部覆盖。请查看缺失证券及各自原因，不据此否定其他已保存观察。"),
        "HELD_SECURITY_OUTSIDE_CONFIGURED_SOURCE_SCOPE": ("部分持仓未纳入来源范围", "部分持仓证券在当前来源配置范围之外，本批不能代表这些证券已有来源覆盖。请核对研究页的配置范围；本提醒不自动扩充范围或改变策略批准。"),
        "IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED": ("北交所历史查询发现范围有限", "本次只检查有界的已保存证券查询，可能因达到扫描上限或取得候选而提前结束。截断不证明历史不存在，也不证明候选最新；原候选仍须本次重新向提供方检索核对。请查看研究页的范围与逐证券结果。"),
        "IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED": ("分钟自动采集用途尚未获准", "当前缺少可核验的同花顺自动采集用途授权，相关证券的自动请求未获准。请核对原来源权限检查与 DATA 用量条件；手动保存或模型用途许可不能代替自动采集授权。"),
        "IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED": ("北交所证券缺少原检索绑定", "该北交所证券缺少可用于本次重新检索的原名称查询绑定。可在数据设置中手动检索名称、明确选中提供方代码并保存同次分钟观察；不手填验证标记或猜测代码映射。保存仍不授予自动采集或成交权限。"),
        "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND": ("未发现可用的北交所原查询", "本账户当前来源修订及指定历史窗口内的有界检查未发现可用原查询，不证明本地历史不存在。请查看研究页发现范围与缺口，必要时在数据设置中重新明确选股并保存原观察；原查询只供本次再次检索。"),
        "IFIND_SAVED_SECURITY_DISCOVERY_CHANGED": ("北交所原查询目录已变化", "本次续查期间保存目录发生变化，不能将该次扫描视为完整结果。后续按当前目录重新发现；原记录保持不变，候选仍需重新向来源核对。"),
        "IFIND_SAVED_SECURITY_CURSOR_INVALID": ("北交所原查询续查已失效", "本次内存续查已过期、被取消或不属于当前来源范围；后续须从当前范围重新发现，不代表历史记录不存在。"),
        "IFIND_SAVED_SECURITY_DISCOVERY_LIMIT": ("北交所原查询续查达到并发上限", "当前有其他证券的有界续查正在进行，本证券本批未完成检查；等待后续轮次释放名额，不代表历史记录不存在。"),
        "IFIND_SAVED_SECURITY_QUERY_INVALID": ("北交所原查询身份待核对", "已保存查询的证券或来源修订身份未通过核对，不能沿用该候选。请核对原观察或重新明确选择提供方证券；不会凭手填代码替代原检索证据。"),
        "IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED": ("自动采集来源修订无法核验", "当前同花顺来源配置没有可追踪修订，自动采集不能可靠绑定同一配置。请在数据设置中核对受保护的已保存配置；外部环境变量变化不能被当作已追踪。"),
        "IFIND_SOURCE_REVISION_CHANGED": ("同花顺来源配置已变化", "本次处理期间来源配置修订发生变化，旧请求结果不作为当前结果采用。请核对当前账户已保存的来源设置及后续采集状态；不据此判断历史观察已损坏或不存在。"),
        "IFIND_ANALYSIS_OBSERVATION_INVALID": ("分钟观察保存回执待核对", "本次分钟观察回执的身份或摘要未通过校验，不能确认该证券的保存结果。请查看研究页逐证券原因和原本地记录，不把未知当作已保存或已丢失。"),
        "IFIND_ANALYSIS_OBSERVATION_FAILED": ("分钟来源处理未完成", "该证券本次分钟来源处理未完成，是否已有可用记录须由原回执核对。请查看研究页具体原因及原数据记录，不以此次缺口否定其他已保存观察。"),
        "IFIND_ANALYSIS_NO_OBSERVATION": ("本批没有可确认的分钟观察", "本批没有可确认的分钟观察回执；这不证明本地历史不存在。请在研究页查看逐证券缺口及来源条件。"),
        "IFIND_MINUTE_NO_DATA": ("本次分钟窗口未返回数据", "提供方本次分钟窗口未返回可保存数据，不代表其他时段或本地历史没有记录。请核对证券与请求窗口，并查看研究页的原缺失原因。"),
    }
    if kind == "SOURCE_REFRESH" and code in minute_copy:
        title, explanation = minute_copy[code]
        return title, (f"{explanation} 原因：{code}。"
                       "此提醒不授予模型或交易资格，不改变账户的暂停、停止或交易权限。")
    explanations = {
        "SOURCE_REFRESH_CONFIG6_REQUIRED": "当前账户的数据来源配置尚未完成，请核对已保存的来源设置。",
        "SOURCE_REFRESH_OWNER_UNAVAILABLE": "当前账户的数据更新组件尚未就绪，请在研究页查看缺失配置。",
        "SOURCE_REFRESH_SECURITY_SCOPE_EMPTY": "当前没有可更新的证券范围，请核对账户策略中的证券设置。",
        "SOURCE_REFRESH_RESULT_INVALID": "本次数据更新结果未通过校验，依赖该结果的研究暂不可继续。",
        "ANALYSIS_SOURCE_CONFIGURED_PROVIDER_REQUIRED": "尚未配置可用的数据来源，请核对来源选择和服务配置。",
        "ANALYSIS_SOURCE_PROVIDER_UNAVAILABLE": "配置的数据来源当前不可用，请检查服务状态和连接配置。",
        "ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED": "当前缺少数据用途授权记录，请核对来源的使用许可配置。",
        "ANALYSIS_SOURCE_DATA_USAGE_NOT_READY": "数据用途授权尚未就绪，相关数据暂不能作为模型输入。",
        "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED": "尚未完成数据来源的权限检查，请在研究页查看所需许可。",
        "ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY": "数据来源权限检查未通过，相关数据暂不能作为模型输入。",
        "ANALYSIS_SOURCE_ENTITLEMENT_CHANGED": "数据来源的权限条件已变化，请重新核对当前使用许可。",
        "ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED": "尚无可核验的采集时间，相关数据暂不能进入本次研究。",
        "ANALYSIS_SOURCE_CLOCK_INVALID": "采集时间未通过校验，相关数据暂不能进入本次研究。",
        "ANALYSIS_SOURCE_REFRESH_FAILED": "数据更新失败，后台会按退避间隔重试；请检查来源服务与连接配置。",
        "ANALYSIS_SOURCE_REFRESH_UNAVAILABLE": "数据更新服务暂不可用，后台会按退避间隔重试；请检查来源服务状态。",
        "FREE_DATA_OPERATION_TIMEOUT": "数据来源响应超时，后台会按退避间隔重试；请检查网络与来源服务状态。",
        "FREE_DATA_UPSTREAM_UNAVAILABLE": "上游数据来源暂不可用，后台会按退避间隔重试；请在研究页查看来源状态。",
        "SOURCE_AUTHENTICITY_UNVERIFIED": "数据来源证明尚未核验，保存了原始数据也不代表模型可使用它。",
        "MODEL_INPUT_RIGHTS_UNVERIFIED": "尚未核验数据供模型使用的许可，请核对来源授权及用途范围。",
        "MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED": "行情数据供模型使用的许可尚未核验，请核对来源授权。",
        "FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED": "财务数据供模型使用的许可尚未核验，请核对来源授权。",
        "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED": "该快照缺少模型输入来源登记，请核对原始来源及登记记录。",
        "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_INVALID": "该快照的使用许可证据未通过校验，相关模型输入仍不可用。",
        "SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE": "该快照缺少可核验的使用许可证据，相关模型输入仍不可用。",
        "SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED": "现有许可未涵盖本次模型用途，请核对授权范围。",
        "LIMITED_ANALYSIS_ROLE_FAILED": "有限分析中的模型角色未完成，请检查模型服务、额度和连接状态。",
        "LIMITED_ANALYSIS_OUTPUT_INVALID": "有限分析的模型输出未通过校验，请在研究页查看失败角色和原因。",
    }
    explanation = explanations.get(code)
    if explanation is None:
        if "MODEL" in code or "PROVIDER" in code or "ROLE" in code:
            explanation = "研究所需的服务或模型角色暂不可用，请检查对应服务配置、额度和连接状态。"
        else:
            explanation = "本次研究任务仍未完成，请在研究页查看缺失项和后台重试状态。"
    return (
        f"{label}需要处理",
        f"{explanation} 请返回研究页查看当前账户的详细原因。原因：{code}。"
        "此提醒不改变账户的暂停、停止或交易权限。",
    )


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _store_lock(path: Path) -> threading.RLock:
    key = os.path.normcase(os.path.normpath(str(path)))
    with _STORE_LOCKS_GUARD:
        return _STORE_LOCKS.setdefault(key, threading.RLock())


def _aware_iso(value: object) -> str | None:
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc).isoformat()


def _now_iso(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise NotificationCenterError("NOTIFICATION_CLOCK_INVALID")
    return value.astimezone(timezone.utc).isoformat()


def _display_text(value: object, *, maximum: int = 96) -> str | None:
    if type(value) is not str:
        return None
    cleaned = " ".join(value.split())
    if not cleaned:
        return None
    return cleaned[:maximum]


def _numeric_text(value: object) -> str | None:
    if type(value) is int and value > 0:
        return str(value)
    if type(value) is str and _NUMBER.fullmatch(value) and any(ch != "0" for ch in value):
        return value
    return None


def _valid_generation(value: object) -> bool:
    return (
        type(value) is str
        and 1 <= len(value) <= _MAX_GENERATION_LENGTH
        and not any(ord(char) < 32 for char in value)
    )


class AccountNotificationCenter:
    """Store traceable inbox items and pending fill digests outside Paper DBs."""

    def __init__(
        self,
        profile_root: str | os.PathLike[str],
        profile_lease: ProfileLease,
        account_id: str,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise NotificationCenterError("NOTIFICATION_CENTER_LEASE_REQUIRED")
        if type(account_id) is not str or not account_id.strip() or len(account_id) > 200:
            raise NotificationCenterError("NOTIFICATION_CENTER_ACCOUNT_INVALID")
        try:
            profile_lease.assert_owner()
            root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            lease_root = profile_lease.profile_root.expanduser().absolute().resolve(strict=True)
        except (OSError, ValueError, RuntimeError) as exc:
            raise NotificationCenterError("NOTIFICATION_CENTER_BINDING_INVALID") from exc
        if root != lease_root:
            raise NotificationCenterError("NOTIFICATION_CENTER_BINDING_INVALID")

        self._root = root
        self._lease = profile_lease
        self._account_id = account_id
        canonical = os.path.normcase(os.path.normpath(str(root)))
        self._profile_digest = _digest(canonical)
        self._account_digest = _digest(account_id)
        self._storage_root = root.parent / _STORAGE_DIRECTORY
        self.path = self._storage_root / (
            f"{self._profile_digest}-{self._account_digest}.json"
        )
        self._archive_root = self._storage_root / f"{self.path.stem}.archive"
        self._archive_pages = self._archive_root / "pages"
        self._archive_ids = self._archive_root / "ids"
        self._lock = _store_lock(self.path)

    @staticmethod
    def _empty_state(profile_digest: str, account_digest: str) -> dict[str, Any]:
        return {
            "schema": _SCHEMA,
            "profile_digest": profile_digest,
            "account_digest": account_digest,
            "cursor": {"generation": None, "event_id": 0},
            "cursor_initialized": False,
            "next_sequence": 1,
            "items": [],
            "source_cursors": {name: None for name in _SOURCE_CURSOR_NAMES},
            "research_followups": {},
            "history_gap_count": 0,
            "archive_item_count": 0,
            "archive_first_sequence": None,
            "archive_last_sequence": None,
            "archive_dispatch_page": None,
            "pending_fills": [],
            "orders": {},
            "updated_at": None,
        }

    def cursor(self) -> dict[str, Any]:
        with self._lock, self._lease.operation():
            return dict(self._read_locked()["cursor"])

    def cursor_initialized(self) -> bool:
        with self._lock, self._lease.operation():
            return self._read_locked()["cursor_initialized"]

    def source_cursor(self, name: str) -> str | None:
        if type(name) is not str or name not in _SOURCE_CURSOR_NAMES:
            raise NotificationCenterError("NOTIFICATION_SOURCE_CURSOR_INVALID")
        with self._lock, self._lease.operation():
            return self._read_locked()["source_cursors"][name]

    def ingest_source_notifications(
        self,
        events: object,
        *,
        now: datetime,
        windows_enabled: bool,
        source_cursor_name: str | None = None,
        source_cursor: str | None = None,
    ) -> dict[str, int]:
        """Persist notifications from bounded, read-only auxiliary owner reads."""
        if type(events) is not list or len(events) > 100:
            raise NotificationCenterError("NOTIFICATION_SOURCE_EVENTS_INVALID")
        if type(windows_enabled) is not bool:
            raise NotificationCenterError("NOTIFICATION_CONFIG_INVALID")
        if source_cursor_name is None:
            if source_cursor is not None:
                raise NotificationCenterError("NOTIFICATION_SOURCE_CURSOR_INVALID")
        elif (
            type(source_cursor_name) is not str
            or source_cursor_name not in _SOURCE_CURSOR_NAMES
            or (source_cursor is not None and (
                type(source_cursor) is not str
                or not source_cursor
                or len(source_cursor) > _MAX_SOURCE_CURSOR_LENGTH
            ))
        ):
            raise NotificationCenterError("NOTIFICATION_SOURCE_CURSOR_INVALID")
        now_text = _now_iso(now)
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            ingested = 0
            for event in events:
                if type(event) is not dict or set(event) != {"generation", "event_id", "type"}:
                    raise NotificationCenterError("NOTIFICATION_SOURCE_EVENT_INVALID")
                generation = event.get("generation")
                event_id = event.get("event_id")
                event_type = event.get("type")
                if (
                    not _valid_generation(generation)
                    or type(event_id) is not int or event_id <= 0
                    or type(event_type) is not str
                    or event_type not in _SOURCE_NOTIFICATION_TYPES
                ):
                    raise NotificationCenterError("NOTIFICATION_SOURCE_EVENT_INVALID")
                title, message = _SOURCE_NOTIFICATION_COPY[event_type]
                source_event = {
                    "generation": generation,
                    "event_id": event_id,
                    "type": event_type,
                }
                item = self._new_item(
                    state,
                    kind="IMPORTANT",
                    importance="HIGH",
                    title=title,
                    message=message,
                    created_at=now_text,
                    source_events=[source_event],
                    source_completeness="COMPLETE",
                    windows_enabled=windows_enabled,
                )
                if self._notification_exists_locked(item["notification_id"], state):
                    continue
                self._append_item(state, item)
                ingested += 1
            if source_cursor_name is not None:
                state["source_cursors"][source_cursor_name] = source_cursor
            state["updated_at"] = now_text
            self._write_locked(state)
            return {"ingested_count": ingested}

    def ingest_close_available_notifications(
        self, events: object, *, now: datetime, windows_enabled: bool,
        source_cursor: str | None,
    ) -> dict[str, int]:
        """Alert once per distinct actionable batch state via original ID history.

        The directory's attention digest excludes ordinary fill progress. Its
        stable ID remains deduplicated after inbox archival and Lease restart;
        no finite recent-batch map or unbounded directory scan is required.
        Quiet/missing observations never publish a recovered or filled claim.
        """
        fields = {"account_id", "session_id", "sequence", "command_key", "status",
                  "completion_state", "attention_digest"}
        if (type(events) is not list or len(events) > 40 or type(windows_enabled) is not bool
                or (source_cursor is not None and (type(source_cursor) is not str
                    or not 1 <= len(source_cursor) <= _MAX_CLOSE_CURSOR_LENGTH))):
            raise NotificationCenterError("NOTIFICATION_CLOSE_AVAILABLE_EVENTS_INVALID")
        seen = set()
        for event in events:
            if (type(event) is not dict or set(event) != fields
                    or event.get("account_id") != self._account_id
                    or type(event.get("session_id")) is not str
                    or not 1 <= len(event["session_id"]) <= 256
                    or any(ord(char) < 32 for char in event["session_id"])
                    or type(event.get("sequence")) is not int or event["sequence"] <= 0
                    or type(event.get("status")) is not str or event["status"] not in _CLOSE_STATUSES
                    or (event.get("completion_state") is not None and (
                        type(event["completion_state"]) is not str
                        or event["completion_state"] not in _CLOSE_COMPLETION_STATES))
                    or type(event.get("attention_digest")) is not str
                    or _RESEARCH_DIGEST.fullmatch(event["attention_digest"]) is None):
                raise NotificationCenterError("NOTIFICATION_CLOSE_AVAILABLE_EVENT_INVALID")
            key = event.get("command_key")
            if ((key is None and event["status"] != "UNKNOWN")
                    or (key is not None and (type(key) is not str or not key))):
                raise NotificationCenterError("NOTIFICATION_CLOSE_AVAILABLE_EVENT_INVALID")
            identity = (event["session_id"], event["sequence"])
            if identity in seen:
                raise NotificationCenterError("NOTIFICATION_CLOSE_AVAILABLE_EVENT_INVALID")
            seen.add(identity)
        now_text = _now_iso(now)
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            ingested = 0
            for event in events:
                status = event["status"]
                if status not in _CLOSE_ATTENTION_STATUSES:
                    continue
                material = json.dumps(
                    [event["session_id"], event["sequence"], event["command_key"], status,
                     event["attention_digest"]],
                    ensure_ascii=True, separators=(",", ":"),
                )
                generation = "close-available:" + _digest(material)
                explanation = {
                    "PARTIAL": "本批清仓仅部分提交，仍有未提交或受限数量。",
                    "RECOVERY_REQUIRED": "本批清仓存在需要核对的执行结果，请查看逐证券状态和原因。",
                    "UNKNOWN": "本批清仓的结果或记录尚未确认，请查看历史页中的具体错误。",
                }[status]
                # Legacy Session identifiers remain discoverable; they are not
                # validated as new execution input. Escape controls and bound
                # display text while retaining the exact key in the locator.
                display_key = (json.dumps(event["command_key"], ensure_ascii=False)[:256]
                               if event["command_key"] is not None else None)
                batch = (f"批次：{display_key}。" if display_key is not None
                         else f"批次目录序号：{event['sequence']}，原命令标识不可读。")
                item = self._new_item(
                    state, kind="IMPORTANT", importance="HIGH", title="清仓批次需要处理",
                    message=explanation + batch + "已接受不等于成交；未知数量或费用不按零处理。"
                    "请查看原批次详情；此提醒不提交、重试或恢复任何订单。",
                    created_at=now_text,
                    source_events=[{"generation": generation, "event_id": 1,
                                    "type": "CLOSE_AVAILABLE_" + status}],
                    source_completeness="INCOMPLETE" if status == "UNKNOWN" else "COMPLETE",
                    windows_enabled=windows_enabled,
                )
                if self._notification_exists_locked(item["notification_id"], state):
                    continue
                item["close_available_locator"] = {
                    "account_id": self._account_id, "session_id": event["session_id"],
                    "sequence": event["sequence"], "command_key": event["command_key"],
                }
                self._append_item(state, item)
                ingested += 1
            cursor_changed = state["source_cursors"]["close_available"] != source_cursor
            if ingested or cursor_changed:
                state["source_cursors"]["close_available"] = source_cursor
                state["updated_at"] = now_text
                self._write_locked(state)
            return {"ingested": ingested}

    def ingest_research_followup_notifications(
        self, events: object, *, now: datetime, windows_enabled: bool,
    ) -> dict[str, int]:
        """Persist scoped fault episodes from original read-only checkpoints.

        A different attempt/due time does not create a new alert. Only an
        explicit successful observation resolves this kind/configuration's
        known faults; silence or a changed failure never implies recovery.
        """
        fields = {"kind", "account_id", "configuration_digest", "state",
                  "reason_codes", "checkpoint_digest"}
        if type(events) is not list or len(events) > 2 or type(windows_enabled) is not bool:
            raise NotificationCenterError("NOTIFICATION_RESEARCH_EVENTS_INVALID")
        normalized = []
        seen = set()
        for event in events:
            if (type(event) is not dict or not fields <= set(event)
                    or not set(event) <= fields | {"resolved_reason_codes"}
                    or type(event.get("kind")) is not str
                    or event.get("kind") not in _RESEARCH_KINDS
                    or event.get("account_id") != self._account_id
                    or type(event.get("configuration_digest")) is not str
                    or _RESEARCH_DIGEST.fullmatch(event["configuration_digest"]) is None
                    or type(event.get("checkpoint_digest")) is not str
                    or _RESEARCH_DIGEST.fullmatch(event["checkpoint_digest"]) is None
                    or type(event.get("state")) is not str
                    or event.get("state") not in {"BLOCKED", "RECOVERED"}
                    or type(event.get("reason_codes")) is not list
                    or len(event["reason_codes"]) > _MAX_RESEARCH_REASONS
                    or any(type(code) is not str or _CODE.fullmatch(code) is None
                           for code in event["reason_codes"])
                    or (event["state"] == "BLOCKED") != bool(event["reason_codes"])):
                raise NotificationCenterError("NOTIFICATION_RESEARCH_EVENT_INVALID")
            resolved = event.get("resolved_reason_codes", [])
            # This is the bounded domain proven by the successful task, not
            # the active fault count. Only existing matching reasons are cleared.
            if (type(resolved) is not list or len(resolved) > 64
                    or any(type(code) is not str or _CODE.fullmatch(code) is None for code in resolved)
                    or set(resolved) & set(event["reason_codes"])
                    or (resolved and event["state"] != "BLOCKED")):
                raise NotificationCenterError("NOTIFICATION_RESEARCH_EVENT_INVALID")
            scope = self._research_scope(event["kind"], event["configuration_digest"])
            if scope in seen:
                raise NotificationCenterError("NOTIFICATION_RESEARCH_EVENT_INVALID")
            seen.add(scope)
            normalized.append((scope, event, sorted(set(event["reason_codes"])), set(resolved)))
        now_text = _now_iso(now)
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            ingested = 0
            changed = False
            for scope, event, reasons, resolved in normalized:
                saved = state["research_followups"].get(scope)
                if saved is None:
                    if event["state"] == "RECOVERED":
                        continue
                    if len(state["research_followups"]) >= _MAX_RESEARCH_SCOPES:
                        raise NotificationCenterError("NOTIFICATION_RESEARCH_SCOPE_LIMIT")
                    saved = {"kind": event["kind"],
                             "configuration_digest": event["configuration_digest"],
                             "active_reasons": [], "active_episodes": {}, "episode": 0,
                             "checkpoint_digest": event["checkpoint_digest"]}
                    state["research_followups"][scope] = saved
                active = saved["active_reasons"]
                all_recovered = event["state"] == "RECOVERED"
                cleared = list(active) if all_recovered else [code for code in active if code in resolved]
                added = [] if all_recovered else [code for code in reasons if code not in active]
                notices = [(code, True) for code in cleared] + [(code, False) for code in added]
                if not notices:
                    continue
                merged = [] if all_recovered else sorted((set(active) - set(cleared)) | set(reasons))
                if len(merged) > _MAX_RESEARCH_REASONS:
                    raise NotificationCenterError("NOTIFICATION_RESEARCH_REASON_LIMIT")
                family = "SOURCE" if event["kind"] == "SOURCE_REFRESH" else "ANALYSIS"
                for code, recovered in notices:
                    if recovered:
                        episode = saved["active_episodes"].pop(code)
                    else:
                        saved["episode"] += 1
                        episode = saved["episode"]
                        saved["active_episodes"][code] = episode
                    event_type = f"RESEARCH_{family}_{'RECOVERED' if recovered else 'BLOCKED'}"
                    generation = "research-followup:" + _digest(
                        scope + "\0" + code + "\0" + str(episode)
                    )
                    title, message = _research_notification_copy(event["kind"], code, recovered)
                    item = self._new_item(
                        state, kind="IMPORTANT", importance="NORMAL" if recovered else "HIGH",
                        title=title, message=message, created_at=now_text,
                        source_events=[{"generation": generation,
                                        "event_id": 2 if recovered else 1, "type": event_type}],
                        source_completeness="COMPLETE", windows_enabled=windows_enabled,
                    )
                    if not self._notification_exists_locked(item["notification_id"], state):
                        self._append_item(state, item)
                        ingested += 1
                saved.update(active_reasons=merged, checkpoint_digest=event["checkpoint_digest"])
                changed = True
            if changed:
                state["updated_at"] = now_text
                self._write_locked(state)
            return {"ingested": ingested}

    def _research_scope(self, kind: str, configuration_digest: str) -> str:
        return _digest(self._account_digest + "\0" + kind + "\0" + configuration_digest)

    def set_cursor(
        self, generation: str | None, event_id: int, *, reset: bool = False,
    ) -> dict[str, Any]:
        cursor = self._validate_cursor({"generation": generation, "event_id": event_id})
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            previous = state["cursor"]
            if (
                not reset and previous["generation"] == generation
                and event_id < previous["event_id"]
            ):
                raise NotificationCenterError("NOTIFICATION_CURSOR_REGRESSION")
            state["cursor"] = cursor
            state["cursor_initialized"] = True
            self._write_locked(state)
        return dict(cursor)

    def flush_due(
        self,
        *,
        now: datetime,
        digest_interval_minutes: int,
        windows_enabled: bool,
    ) -> None:
        if type(digest_interval_minutes) is not int or not 1 <= digest_interval_minutes <= 1440:
            raise NotificationCenterError("NOTIFICATION_CONFIG_INVALID")
        if type(windows_enabled) is not bool:
            raise NotificationCenterError("NOTIFICATION_CONFIG_INVALID")
        now_text = _now_iso(now)
        now_utc = datetime.fromisoformat(now_text)
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            pending_before = len(state["pending_fills"])
            self._flush_due_locked(
                state, now_utc, digest_interval_minutes, windows_enabled,
            )
            if len(state["pending_fills"]) != pending_before:
                state["updated_at"] = now_text
                self._write_locked(state)

    def ingest_events(
        self,
        generation: str,
        events: object,
        *,
        now: datetime,
        digest_interval_minutes: int,
        windows_enabled: bool,
    ) -> dict[str, Any]:
        if not _valid_generation(generation):
            raise NotificationCenterError("NOTIFICATION_GENERATION_INVALID")
        if type(events) is not list or len(events) > 100:
            raise NotificationCenterError("NOTIFICATION_EVENTS_INVALID")
        if type(digest_interval_minutes) is not int or not 1 <= digest_interval_minutes <= 1440:
            raise NotificationCenterError("NOTIFICATION_CONFIG_INVALID")
        if type(windows_enabled) is not bool:
            raise NotificationCenterError("NOTIFICATION_CONFIG_INVALID")
        now_text = _now_iso(now)
        now_utc = datetime.fromisoformat(now_text)

        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            cursor = state["cursor"]
            if cursor["generation"] not in (None, generation):
                raise NotificationCenterError("NOTIFICATION_GENERATION_CHANGED")
            if cursor["generation"] is None:
                cursor = {"generation": generation, "event_id": 0}
                state["cursor"] = cursor
            state["cursor_initialized"] = True

            previous_event_id = cursor["event_id"]
            for event in events:
                if type(event) is not dict:
                    raise NotificationCenterError("NOTIFICATION_EVENT_INVALID")
                event_id = event.get("event_id")
                event_type = event.get("type")
                if (
                    type(event_id) is not int or event_id <= 0
                    or type(event_type) is not str
                    or len(event_type) > _MAX_EVENT_TYPE_LENGTH
                ):
                    raise NotificationCenterError("NOTIFICATION_EVENT_INVALID")
                if event_id <= previous_event_id:
                    continue
                self._flush_due_locked(
                    state, now_utc, digest_interval_minutes, windows_enabled,
                )
                if event.get("account_id") == self._account_id:
                    self._consume_event_locked(
                        state, event, generation, now_text, windows_enabled,
                    )
                previous_event_id = event_id
            state["cursor"] = {"generation": generation, "event_id": previous_event_id}
            self._flush_due_locked(
                state, now_utc, digest_interval_minutes, windows_enabled,
            )
            state["updated_at"] = now_text
            self._write_locked(state)
            return dict(state["cursor"])

    def list_notifications(
        self,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        if type(limit) is not int or not 1 <= limit <= _MAX_PAGE_SIZE:
            raise NotificationCenterError("NOTIFICATION_LIST_REQUEST_INVALID")
        if cursor is not None and (
            type(cursor) is not str or not _PAGE_CURSOR.fullmatch(cursor)
        ):
            raise NotificationCenterError("NOTIFICATION_LIST_CURSOR_INVALID")
        before = None if cursor is None else int(cursor)
        with self._lock, self._lease.operation():
            state = self._read_locked()
            items = [
                item for item in state["items"]
                if before is None or item["sequence"] < before
            ]
            items.sort(key=lambda item: item["sequence"], reverse=True)
            if len(items) <= limit:
                boundary = (
                    min((item["sequence"] for item in items), default=before)
                )
                if boundary is None:
                    boundary = state["next_sequence"]
                archive_items = self._read_archive_before_locked(
                    state, boundary=boundary, limit=limit + 1 - len(items),
                )
                hot_sequences = {item["sequence"] for item in items}
                items.extend(
                    item for item in archive_items
                    if item["sequence"] not in hot_sequences
                )
                items.sort(key=lambda item: item["sequence"], reverse=True)
            has_more = len(items) > limit
            page = items[:limit]
            next_cursor = str(page[-1]["sequence"]) if has_more and page else None
            return {
                "items": [dict(item) for item in page],
                "next_cursor": next_cursor,
            }

    def ack(self, notification_ids: object) -> dict[str, Any]:
        if (
            type(notification_ids) is not list
            or not 1 <= len(notification_ids) <= _MAX_ACK_IDS
            or any(type(item) is not str or not _ID.fullmatch(item) for item in notification_ids)
            or len(set(notification_ids)) != len(notification_ids)
        ):
            raise NotificationCenterError("NOTIFICATION_ACK_REQUEST_INVALID")
        requested = set(notification_ids)
        acknowledged: list[str] = []
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            changed = False
            for item in state["items"]:
                if item["notification_id"] in requested:
                    acknowledged.append(item["notification_id"])
                    if not item["read"]:
                        item["read"] = True
                        changed = True
            archived_updates: dict[int, list[dict[str, Any]]] = {}
            for notification_id in notification_ids:
                if notification_id in acknowledged:
                    continue
                marker = self._read_archive_id_locked(notification_id)
                if marker is None:
                    continue
                page_index = marker["page_index"]
                if page_index not in archived_updates:
                    archived_page = self._read_archive_page_locked(page_index)
                    if archived_page is None:
                        raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_MISSING")
                    archived_updates[page_index] = archived_page
                archived_items = archived_updates[page_index]
                for item in archived_items:
                    if item["notification_id"] == notification_id:
                        acknowledged.append(notification_id)
                        if not item["read"]:
                            item["read"] = True
                        break
            if changed:
                self._write_locked(state)
            for page_index, archived_items in archived_updates.items():
                self._write_archive_page_locked(page_index, archived_items)
        return {"acknowledged": acknowledged, "acknowledged_count": len(acknowledged)}

    def suppress_pending_windows(self) -> None:
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            changed = False
            for item in state["items"]:
                if item["windows_delivery"] == "PENDING":
                    item["windows_delivery"] = "SUPPRESSED"
                    changed = True
            page_index = self._archive_scan_page(state)
            archived_items = self._read_archive_page_locked(page_index) if page_index is not None else None
            if page_index is not None and archived_items is None:
                raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_MISSING")
            if archived_items is not None:
                for item in archived_items:
                    if item["windows_delivery"] == "PENDING":
                        item["windows_delivery"] = "SUPPRESSED"
                        changed = True
                self._write_archive_page_locked(page_index, archived_items)
                state["archive_dispatch_page"] = page_index + 1
                changed = True
            if changed:
                self._write_locked(state)

    def claim_windows_dispatches(self, *, limit: int = 20) -> list[dict[str, Any]]:
        if type(limit) is not int or not 1 <= limit <= 100:
            raise NotificationCenterError("NOTIFICATION_DISPATCH_LIMIT_INVALID")
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            changed = False
            for item in state["items"]:
                if item["windows_delivery"] == "DISPATCHING":
                    item["windows_delivery"] = "UNKNOWN"
                    changed = True
            pending = [
                item for item in state["items"]
                if item["windows_delivery"] == "PENDING"
            ]
            pending.sort(key=lambda item: item["sequence"])
            claimed = pending[:limit]
            for item in claimed:
                item["windows_delivery"] = "DISPATCHING"
                changed = True
            if len(claimed) < limit:
                page_index = self._archive_scan_page(state)
                archived_items = (
                    self._read_archive_page_locked(page_index)
                    if page_index is not None else None
                )
                if page_index is not None and archived_items is None:
                    raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_MISSING")
                if archived_items is not None:
                    for item in archived_items:
                        if item["windows_delivery"] == "DISPATCHING":
                            item["windows_delivery"] = "UNKNOWN"
                            changed = True
                    pending_archived = [
                        item for item in archived_items
                        if item["windows_delivery"] == "PENDING"
                    ]
                    pending_archived.sort(key=lambda item: item["sequence"])
                    archive_claimed = pending_archived[:limit - len(claimed)]
                    for item in archive_claimed:
                        item["windows_delivery"] = "DISPATCHING"
                        changed = True
                    claimed.extend(archive_claimed)
                    if len(archive_claimed) < len(pending_archived):
                        state["archive_dispatch_page"] = page_index
                    else:
                        state["archive_dispatch_page"] = page_index + 1
                    changed = True
                    self._write_archive_page_locked(page_index, archived_items)
            if changed:
                self._write_locked(state)
            return [dict(item) for item in claimed]

    def complete_windows_dispatch(
        self,
        notification_id: str,
        state_name: str,
        error: str | None = None,
    ) -> None:
        allowed = {"SENT", "UNSUPPORTED", "SUPPRESSED", "ERROR"}
        if (
            type(notification_id) is not str or not _ID.fullmatch(notification_id)
            or state_name not in allowed
            or (error is not None and (type(error) is not str or len(error) > 300))
        ):
            raise NotificationCenterError("NOTIFICATION_DISPATCH_RESULT_INVALID")
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            state = self._read_locked()
            for item in state["items"]:
                if item["notification_id"] == notification_id:
                    if item["windows_delivery"] != "DISPATCHING":
                        raise NotificationCenterError("NOTIFICATION_DISPATCH_STATE_INVALID")
                    item["windows_delivery"] = state_name
                    item["windows_error"] = error
                    self._write_locked(state)
                    return
            marker = self._read_archive_id_locked(notification_id)
            if marker is not None:
                page_index = marker["page_index"]
                archived_items = self._read_archive_page_locked(page_index)
                if archived_items is None:
                    raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_MISSING")
                for item in archived_items:
                    if item["notification_id"] != notification_id:
                        continue
                    if item["windows_delivery"] != "DISPATCHING":
                        raise NotificationCenterError("NOTIFICATION_DISPATCH_STATE_INVALID")
                    item["windows_delivery"] = state_name
                    item["windows_error"] = error
                    self._write_archive_page_locked(page_index, archived_items)
                    return
            raise NotificationCenterError("NOTIFICATION_ID_NOT_FOUND")

    def status(self, *, digest_interval_minutes: int) -> dict[str, Any]:
        with self._lock, self._lease.operation():
            state = self._read_locked()
        items = state["items"]
        cursor = state["cursor"]
        return {
            "state": "READY",
            "account_digest": self._account_digest[:16],
            "digest_interval_minutes": digest_interval_minutes,
            "unread_count": sum(1 for item in items if not item["read"]),
            "item_count": len(items),
            "pending_trade_count": len(state["pending_fills"]),
            "windows_pending_count": sum(
                1 for item in items if item["windows_delivery"] == "PENDING"
            ),
            "archived_item_count": state["archive_item_count"],
            "history_gap_count": state["history_gap_count"],
            "cursor": dict(cursor),
            "updated_at": state["updated_at"],
        }

    def _consume_event_locked(
        self,
        state: dict[str, Any],
        event: dict[str, Any],
        generation: str,
        now_text: str,
        windows_enabled: bool,
    ) -> None:
        event_type = event["type"]
        payload = event.get("payload")
        payload = payload if isinstance(payload, Mapping) else {}
        if event_type in {"ORDER_ACCEPTED", "ORDER_REPLACED"}:
            order_key = _display_text(payload.get("order_key"), maximum=200)
            side = payload.get("side")
            symbol = _display_text(event.get("symbol"), maximum=64) or _display_text(
                payload.get("instrument_id"), maximum=64,
            )
            if order_key is not None:
                state["orders"][order_key] = {
                    "side": side if type(side) is str and side in {"BUY", "SELL"} else None,
                    "symbol": symbol,
                }
                while len(state["orders"]) > _MAX_ORDERS:
                    state["orders"].pop(next(iter(state["orders"])))

        should_alert = (
            event_type in _ALERT_MESSAGES
            and (
                event_type == "ERROR_RECOVERABLE"
                or event.get("severity") == "BLOCK"
            )
        )
        if should_alert:
            complete = event.get("cache_integrity") == "VERIFIED"
            message = _ALERT_MESSAGES[event_type]
            if not complete:
                message += " Source record is incomplete or unverified."
            item = self._new_item(
                state,
                kind="IMPORTANT",
                importance="HIGH",
                title="AstraQuant Next Paper alert",
                message=message,
                created_at=now_text,
                source_events=[{
                    "generation": generation,
                    "event_id": event["event_id"],
                    "type": event_type,
                }],
                source_completeness="COMPLETE" if complete else "INCOMPLETE",
                windows_enabled=windows_enabled,
            )
            self._append_item(state, item)
        elif event_type == "FILL_RECORDED":
            order_key = _display_text(payload.get("order_key"), maximum=200)
            order = state["orders"].get(order_key, {}) if order_key is not None else {}
            symbol = _display_text(event.get("symbol"), maximum=64) or order.get("symbol")
            order_side = order.get("side")
            side = (
                order_side
                if type(order_side) is str and order_side in {"BUY", "SELL"}
                else None
            )
            quantity = _numeric_text(payload.get("quantity"))
            price = _numeric_text(payload.get("price"))
            complete = (
                event.get("cache_integrity") == "VERIFIED"
                and symbol is not None and side is not None
                and quantity is not None and price is not None
            )
            fill = {
                "source": {
                    "generation": generation,
                    "event_id": event["event_id"],
                    "type": event_type,
                },
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "price": price,
                "complete": complete,
                "windows_enabled": windows_enabled,
                "seen_at": now_text,
            }
            state["pending_fills"].append(fill)

    def _flush_due_locked(
        self,
        state: dict[str, Any],
        now: datetime,
        interval_minutes: int,
        windows_enabled: bool,
        *,
        force: bool = False,
    ) -> None:
        fills = state["pending_fills"]
        if not fills:
            return
        first_seen = _aware_iso(fills[0].get("seen_at"))
        if first_seen is None:
            first_seen = state.get("updated_at") or now.isoformat()
        due_at = datetime.fromisoformat(first_seen) + timedelta(minutes=interval_minutes)
        if not force and now < due_at and len(fills) < _MAX_PENDING_FILLS:
            return

        source_events = [dict(fill["source"]) for fill in fills]
        complete = all(fill["complete"] for fill in fills)
        send_windows = windows_enabled and all(fill["windows_enabled"] for fill in fills)
        lines = [f"本周期记录 {len(fills)} 笔成交。"]
        for fill in fills[:10]:
            side = "买入" if fill["side"] == "BUY" else "卖出" if fill["side"] == "SELL" else "方向未知"
            symbol = fill["symbol"] or "代码未知"
            quantity = fill["quantity"] or "数量未提供"
            price = fill["price"] or "价格未提供"
            lines.append(f"{side} {symbol} {quantity} 股 @ {price}")
        if len(fills) > 10:
            lines.append(f"另有 {len(fills) - 10} 笔成交，可在应用内查看来源事件。")
        if not complete:
            lines.append("来源数据不完整，缺失字段未作推断。")
        message = " ".join(lines)[:_MAX_TEXT_LENGTH]
        item = self._new_item(
            state,
            kind="TRADE_DIGEST",
            importance="NORMAL",
            title=f"Paper 成交汇总（{len(fills)} 笔）",
            message=message,
            created_at=now.isoformat(),
            source_events=source_events,
            source_completeness="COMPLETE" if complete else "INCOMPLETE",
            windows_enabled=send_windows,
        )
        self._append_item(state, item)
        state["pending_fills"] = []

    def _new_item(
        self,
        state: dict[str, Any],
        *,
        kind: str,
        importance: str,
        title: str,
        message: str,
        created_at: str,
        source_events: list[dict[str, Any]],
        source_completeness: str,
        windows_enabled: bool,
    ) -> dict[str, Any]:
        material = json.dumps(
            [self._account_digest, kind, source_events],
            ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        )
        prefix = "risk-" if importance == "HIGH" else "digest-"
        notification_id = prefix + hashlib.sha256(material.encode("utf-8")).hexdigest()[:40]
        return {
            "notification_id": notification_id,
            "sequence": state["next_sequence"],
            "kind": kind,
            "importance": importance,
            "title": title[:128],
            "message": message[:_MAX_TEXT_LENGTH],
            "created_at": created_at,
            "read": False,
            "source_events": source_events,
            "source_completeness": source_completeness,
            "windows_delivery": "PENDING" if windows_enabled else "SUPPRESSED",
            "windows_error": None,
        }

    def _append_item(self, state: dict[str, Any], item: dict[str, Any]) -> None:
        state["items"].append(item)
        state["next_sequence"] += 1
        if len(state["items"]) > _MAX_ITEMS:
            evicted = state["items"][:-_MAX_ITEMS]
            for archived in evicted:
                self._archive_item_locked(state, archived)
            state["items"] = state["items"][-_MAX_ITEMS:]

    def _notification_exists_locked(self, notification_id: str, state: dict[str, Any]) -> bool:
        if any(item["notification_id"] == notification_id for item in state["items"]):
            return True
        return self._read_archive_id_locked(notification_id) is not None

    def _archive_item_locked(self, state: dict[str, Any], item: dict[str, Any]) -> None:
        sequence = item["sequence"]
        page_index = (sequence - 1) // _ARCHIVE_PAGE_SIZE
        page = self._read_archive_page_locked(page_index) or []
        existing = next((row for row in page if row["sequence"] == sequence), None)
        if existing is None:
            page.append(dict(item))
            page.sort(key=lambda row: row["sequence"])
            self._write_archive_page_locked(page_index, page)
        elif existing["notification_id"] != item["notification_id"]:
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_SEQUENCE_CONFLICT")
        marker = self._read_archive_id_locked(item["notification_id"])
        if marker is None:
            self._write_archive_id_locked(item["notification_id"], sequence, page_index)
        elif marker != {"sequence": sequence, "page_index": page_index}:
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_ID_CONFLICT")
        first = state["archive_first_sequence"]
        last = state["archive_last_sequence"]
        if first is None:
            state["archive_first_sequence"] = sequence
            state["archive_last_sequence"] = sequence
            state["archive_item_count"] = 1
        elif sequence > last:
            if sequence != last + 1:
                raise NotificationCenterError("NOTIFICATION_ARCHIVE_SEQUENCE_GAP")
            state["archive_last_sequence"] = sequence
            state["archive_item_count"] += 1
        dispatch_page = state["archive_dispatch_page"]
        if dispatch_page is None or dispatch_page > page_index:
            state["archive_dispatch_page"] = page_index

    def _archive_paths(self) -> None:
        assert_owned_directory(self._storage_root, allow_missing=True)
        assert_owned_directory(self._archive_root, allow_missing=True)
        assert_owned_directory(self._archive_pages, allow_missing=True)
        assert_owned_directory(self._archive_ids, allow_missing=True)

    def _ensure_archive_directories(self) -> None:
        self._archive_paths()
        self._storage_root.mkdir(parents=True, exist_ok=True)
        self._archive_pages.mkdir(parents=True, exist_ok=True)
        self._archive_ids.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(self._storage_root)
        assert_owned_directory(self._archive_root)
        assert_owned_directory(self._archive_pages)
        assert_owned_directory(self._archive_ids)

    def _archive_page_path(self, page_index: int) -> Path:
        return self._archive_pages / f"{page_index:08d}.json"

    def _archive_id_path(self, notification_id: str) -> Path:
        return self._archive_ids / f"{notification_id}.json"

    def _read_archive_page_locked(self, page_index: int) -> list[dict[str, Any]] | None:
        self._archive_paths()
        path = self._archive_page_path(page_index)
        file = assert_regular_owned_file(path, allow_missing=True)
        if file is None:
            return None
        try:
            if file.st_size > _MAX_ARCHIVE_PAGE_BYTES:
                raise ValueError("archive page too large")
            with path.open("rb") as stream:
                raw = stream.read(_MAX_ARCHIVE_PAGE_BYTES + 1)
            value = json.loads(raw)
            expected = {
                "schema", "profile_digest", "account_digest", "page_index", "items",
            }
            if (
                len(raw) > _MAX_ARCHIVE_PAGE_BYTES
                or type(value) is not dict or set(value) != expected
                or value.get("schema") != _ARCHIVE_SCHEMA
                or value.get("profile_digest") != self._profile_digest
                or value.get("account_digest") != self._account_digest
                or value.get("page_index") != page_index
                or type(value.get("items")) is not list
                or len(value["items"]) > _ARCHIVE_PAGE_SIZE
            ):
                raise ValueError("archive page invalid")
            self._validate_items(value["items"])
            lower = page_index * _ARCHIVE_PAGE_SIZE + 1
            upper = lower + _ARCHIVE_PAGE_SIZE
            sequences = [item["sequence"] for item in value["items"]]
            if (
                sequences != sorted(sequences)
                or any(not lower <= sequence < upper for sequence in sequences)
            ):
                raise ValueError("archive page sequence invalid")
            return value["items"]
        except NotificationCenterError:
            raise
        except (OSError, ValueError, UnicodeDecodeError, TypeError) as exc:
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_INVALID") from exc

    def _write_archive_page_locked(
        self, page_index: int, items: list[dict[str, Any]],
    ) -> None:
        if type(page_index) is not int or page_index < 0 or type(items) is not list:
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_INVALID")
        self._validate_items(items)
        lower = page_index * _ARCHIVE_PAGE_SIZE + 1
        upper = lower + _ARCHIVE_PAGE_SIZE
        if (
            len(items) > _ARCHIVE_PAGE_SIZE
            or any(not lower <= item["sequence"] < upper for item in items)
            or [item["sequence"] for item in items]
            != sorted(item["sequence"] for item in items)
        ):
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_INVALID")
        value = {
            "schema": _ARCHIVE_SCHEMA,
            "profile_digest": self._profile_digest,
            "account_digest": self._account_digest,
            "page_index": page_index,
            "items": items,
        }
        self._write_archive_json(self._archive_page_path(page_index), value)

    def _write_archive_id_locked(
        self, notification_id: str, sequence: int, page_index: int,
    ) -> None:
        if not _ID.fullmatch(notification_id):
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_ID_INVALID")
        value = {
            "schema": _ARCHIVE_ID_SCHEMA,
            "profile_digest": self._profile_digest,
            "account_digest": self._account_digest,
            "notification_id": notification_id,
            "sequence": sequence,
            "page_index": page_index,
        }
        self._write_archive_json(self._archive_id_path(notification_id), value)

    def _read_archive_id_locked(self, notification_id: str) -> dict[str, int] | None:
        if not _ID.fullmatch(notification_id):
            return None
        self._archive_paths()
        path = self._archive_id_path(notification_id)
        file = assert_regular_owned_file(path, allow_missing=True)
        if file is None:
            return None
        try:
            if file.st_size > 4096:
                raise ValueError("archive id too large")
            with path.open("rb") as stream:
                value = json.loads(stream.read(4097))
            expected = {
                "schema", "profile_digest", "account_digest", "notification_id",
                "sequence", "page_index",
            }
            if (
                type(value) is not dict or set(value) != expected
                or value.get("schema") != _ARCHIVE_ID_SCHEMA
                or value.get("profile_digest") != self._profile_digest
                or value.get("account_digest") != self._account_digest
                or value.get("notification_id") != notification_id
                or type(value.get("sequence")) is not int or value["sequence"] < 1
                or type(value.get("page_index")) is not int or value["page_index"] < 0
                or (value["sequence"] - 1) // _ARCHIVE_PAGE_SIZE != value["page_index"]
            ):
                raise ValueError("archive id invalid")
            return {"sequence": value["sequence"], "page_index": value["page_index"]}
        except (OSError, ValueError, UnicodeDecodeError, TypeError) as exc:
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_ID_INVALID") from exc

    def _write_archive_json(self, path: Path, value: dict[str, Any]) -> None:
        raw = json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        if len(raw) > _MAX_ARCHIVE_PAGE_BYTES:
            raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_TOO_LARGE")
        self._ensure_archive_directories()
        assert_regular_owned_file(path, allow_missing=True)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".tmp", dir=path.parent,
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            assert_regular_owned_file(temporary)
            self._archive_paths()
            os.replace(temporary, path)
            assert_regular_owned_file(path)
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass

    def _read_archive_before_locked(
        self, state: dict[str, Any], *, boundary: int, limit: int,
    ) -> list[dict[str, Any]]:
        first = state["archive_first_sequence"]
        if limit <= 0 or first is None or state["archive_item_count"] <= 0 or boundary <= 1:
            return []
        latest = state["archive_last_sequence"]
        if latest is None:
            return []
        if latest < first:
            return []
        first_page = (first - 1) // _ARCHIVE_PAGE_SIZE
        page_index = min(
            (boundary - 2) // _ARCHIVE_PAGE_SIZE,
            (latest - 1) // _ARCHIVE_PAGE_SIZE,
        )
        result: list[dict[str, Any]] = []
        while page_index >= first_page and len(result) < limit:
            page = self._read_archive_page_locked(page_index)
            if page is None:
                raise NotificationCenterError("NOTIFICATION_ARCHIVE_PAGE_MISSING")
            result.extend(
                dict(item) for item in page
                if item["sequence"] < boundary
            )
            page_index -= 1
        result.sort(key=lambda item: item["sequence"], reverse=True)
        return result[:limit]

    def _archive_scan_page(self, state: dict[str, Any]) -> int | None:
        first = state["archive_first_sequence"]
        if first is None or state["archive_item_count"] <= 0:
            return None
        latest = state["archive_last_sequence"]
        if latest is None:
            return None
        if latest < first:
            return None
        first_page = (first - 1) // _ARCHIVE_PAGE_SIZE
        last_page = (latest - 1) // _ARCHIVE_PAGE_SIZE
        page = state["archive_dispatch_page"]
        if page is None or page < first_page:
            return first_page
        if page > last_page:
            return None
        return page

    @staticmethod
    def _validate_cursor(value: object) -> dict[str, Any]:
        if type(value) is not dict or set(value) != {"generation", "event_id"}:
            raise NotificationCenterError("NOTIFICATION_CURSOR_INVALID")
        generation = value.get("generation")
        event_id = value.get("event_id")
        if (
            (generation is not None and not _valid_generation(generation))
            or type(event_id) is not int or event_id < 0
        ):
            raise NotificationCenterError("NOTIFICATION_CURSOR_INVALID")
        return {"generation": generation, "event_id": event_id}

    def _check_path(self):
        assert_owned_directory(self._root)
        assert_owned_directory(self._storage_root, allow_missing=True)
        return assert_regular_owned_file(self.path, allow_missing=True)

    def _read_locked(self) -> dict[str, Any]:
        file = self._check_path()
        if file is None:
            return self._empty_state(self._profile_digest, self._account_digest)
        try:
            if file.st_size > _MAX_STATE_BYTES:
                raise ValueError("notification state too large")
            with self.path.open("rb") as stream:
                raw = stream.read(_MAX_STATE_BYTES + 1)
            if len(raw) > _MAX_STATE_BYTES:
                raise ValueError("notification state too large")
            value = json.loads(raw)
            legacy_expected = {
                "schema", "profile_digest", "account_digest", "cursor",
                "cursor_initialized", "next_sequence", "items", "pending_fills",
                "orders", "updated_at",
            }
            current_expected = legacy_expected | {
                "source_cursors", "history_gap_count", "archive_item_count",
                "archive_first_sequence", "archive_last_sequence",
                "archive_dispatch_page",
            }
            if type(value) is not dict:
                raise ValueError("notification state invalid")
            schema = value.get("schema")
            expected = (legacy_expected if schema == _LEGACY_SCHEMA else
                        current_expected if schema == _ARCHIVED_SCHEMA else
                        current_expected | {"research_followups"})
            if (
                set(value) != expected
                or schema not in {_LEGACY_SCHEMA, _ARCHIVED_SCHEMA, _RESEARCH_SCHEMA, _SCHEMA}
                or value.get("profile_digest") != self._profile_digest
                or value.get("account_digest") != self._account_digest
                or type(value.get("next_sequence")) is not int
                or value["next_sequence"] < 1
                or type(value.get("cursor_initialized")) is not bool
                or type(value.get("items")) is not list
                or len(value["items"]) > _MAX_ITEMS
                or type(value.get("pending_fills")) is not list
                or len(value["pending_fills"]) > _MAX_PENDING_FILLS
                or type(value.get("orders")) is not dict
                or len(value["orders"]) > _MAX_ORDERS
                or (value.get("updated_at") is not None and _aware_iso(value["updated_at"]) is None)
            ):
                raise ValueError("notification state invalid")
            state = self._empty_state(self._profile_digest, self._account_digest)
            state.update(value)
            if schema == _LEGACY_SCHEMA:
                oldest = min(
                    (item.get("sequence") for item in value["items"]
                     if type(item) is dict and type(item.get("sequence")) is int),
                    default=value["next_sequence"],
                )
                state.update({
                    "schema": _SCHEMA,
                    "source_cursors": {name: None for name in _SOURCE_CURSOR_NAMES},
                    "history_gap_count": max(0, oldest - 1),
                    "archive_item_count": 0,
                    "archive_first_sequence": None,
                    "archive_last_sequence": None,
                    "archive_dispatch_page": None,
                })
            else:
                cursors = value.get("source_cursors")
                if (
                    type(cursors) is not dict
                    or set(cursors) != (_SOURCE_CURSOR_NAMES if schema == _SCHEMA else {"strategy_optimization"})
                    or any(cursor is not None and (
                        type(cursor) is not str or not cursor
                        or len(cursor) > (_MAX_CLOSE_CURSOR_LENGTH if name == "close_available"
                                          else _MAX_SOURCE_CURSOR_LENGTH)
                    ) for name, cursor in cursors.items())
                    or type(value.get("history_gap_count")) is not int
                    or value["history_gap_count"] < 0
                    or type(value.get("archive_item_count")) is not int
                    or value["archive_item_count"] < 0
                    or (value.get("archive_first_sequence") is not None and (
                        type(value["archive_first_sequence"]) is not int
                        or value["archive_first_sequence"] < 1
                    ))
                    or (value.get("archive_last_sequence") is not None and (
                        type(value["archive_last_sequence"]) is not int
                        or value["archive_last_sequence"] < 1
                    ))
                    or (value.get("archive_dispatch_page") is not None and (
                        type(value["archive_dispatch_page"]) is not int
                        or value["archive_dispatch_page"] < 0
                    ))
                    or (value["archive_item_count"] == 0) != (
                        value["archive_first_sequence"] is None
                    )
                    or (value["archive_item_count"] == 0) != (
                        value["archive_last_sequence"] is None
                    )
                    or (value["archive_item_count"] > 0 and (
                        value["archive_last_sequence"] < value["archive_first_sequence"]
                        or value["archive_item_count"] != (
                            value["archive_last_sequence"] - value["archive_first_sequence"] + 1
                        )
                    ))
                ):
                    raise ValueError("notification archive metadata invalid")
                state["source_cursors"] = {name: cursors.get(name) for name in _SOURCE_CURSOR_NAMES}
            self._validate_research_followups(state["research_followups"])
            state["cursor"] = self._validate_cursor(value.get("cursor"))
            self._validate_items(state["items"])
            sequences = [item["sequence"] for item in state["items"]]
            if (
                sequences != sorted(sequences)
                or any(sequence >= state["next_sequence"] for sequence in sequences)
            ):
                raise ValueError("notification sequence invalid")
            self._validate_pending(state["pending_fills"])
            self._validate_orders(state["orders"])
            return state
        except (OSError, ValueError, UnicodeDecodeError, TypeError) as exc:
            raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID") from exc

    def _validate_research_followups(self, value: object) -> None:
        if type(value) is not dict or len(value) > _MAX_RESEARCH_SCOPES:
            raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")
        for scope, row in value.items():
            if (type(row) is not dict or set(row) not in ({
                    "kind", "configuration_digest", "active_reasons", "episode", "checkpoint_digest"}, {
                    "kind", "configuration_digest", "active_reasons", "active_episodes", "episode", "checkpoint_digest"})
                    or row.get("kind") not in _RESEARCH_KINDS
                    or type(row.get("configuration_digest")) is not str
                    or _RESEARCH_DIGEST.fullmatch(row["configuration_digest"]) is None
                    or scope != self._research_scope(row["kind"], row["configuration_digest"])
                    or type(row.get("checkpoint_digest")) is not str
                    or _RESEARCH_DIGEST.fullmatch(row["checkpoint_digest"]) is None
                    or type(row.get("episode")) is not int or row["episode"] < 1
                    or type(row.get("active_reasons")) is not list
                    or len(row["active_reasons"]) > _MAX_RESEARCH_REASONS
                    or any(type(code) is not str or _CODE.fullmatch(code) is None
                           for code in row["active_reasons"])
                    or row["active_reasons"] != sorted(set(row["active_reasons"]))):
                raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")
            episodes = row.setdefault("active_episodes", {
                code: row["episode"] for code in row["active_reasons"]
            })
            if (type(episodes) is not dict or set(episodes) != set(row["active_reasons"])
                    or any(type(number) is not int or not 1 <= number <= row["episode"]
                           for number in episodes.values())):
                raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")

    def _validate_items(self, items: list[Any]) -> None:
        required = {
            "notification_id", "sequence", "kind", "importance", "title", "message",
            "created_at", "read", "source_events", "source_completeness",
            "windows_delivery", "windows_error",
        }
        seen_ids: set[str] = set()
        seen_sequences: set[int] = set()
        for item in items:
            if (
                type(item) is not dict or set(item) not in (required, required | {"close_available_locator"})
                or type(item.get("notification_id")) is not str
                or not _ID.fullmatch(item["notification_id"])
                or item["notification_id"] in seen_ids
                or type(item.get("sequence")) is not int or item["sequence"] < 1
                or item["sequence"] in seen_sequences
                or item.get("kind") not in {"IMPORTANT", "TRADE_DIGEST"}
                or item.get("importance") not in {"HIGH", "NORMAL"}
                or type(item.get("title")) is not str or len(item["title"]) > 128
                or type(item.get("message")) is not str or len(item["message"]) > _MAX_TEXT_LENGTH
                or _aware_iso(item.get("created_at")) is None
                or type(item.get("read")) is not bool
                or type(item.get("source_events")) is not list
                or not item["source_events"]
                or item.get("source_completeness") not in {"COMPLETE", "INCOMPLETE"}
                or item.get("windows_delivery") not in {
                    "PENDING", "DISPATCHING", "SENT", "SUPPRESSED", "UNSUPPORTED", "ERROR", "UNKNOWN",
                }
                or (item.get("windows_error") is not None and type(item["windows_error"]) is not str)
            ):
                raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")
            for source in item["source_events"]:
                if (
                    type(source) is not dict
                    or set(source) != {"generation", "event_id", "type"}
                    or not _valid_generation(source.get("generation"))
                    or type(source.get("event_id")) is not int or source["event_id"] <= 0
                    or type(source.get("type")) is not str or not _CODE.fullmatch(source["type"])
                ):
                    raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")
            if "close_available_locator" in item:
                locator = item["close_available_locator"]
                key = locator.get("command_key") if type(locator) is dict else None
                if (type(locator) is not dict
                        or set(locator) != {"account_id", "session_id", "sequence", "command_key"}
                        or any(type(locator.get(name)) is not str or not 1 <= len(locator[name]) <= maximum
                               or any(ord(char) < 32 for char in locator[name])
                               for name, maximum in (("account_id", 200), ("session_id", 256)))
                        # Cold owner validation binds by the original account
                        # digest without loading a live account identifier.
                        or _digest(locator["account_id"]) != self._account_digest
                        or type(locator.get("sequence")) is not int or locator["sequence"] <= 0
                        or (key is not None and (type(key) is not str or not key))
                        or item["kind"] != "IMPORTANT"
                        or len(item["source_events"]) != 1
                        or item["source_events"][0]["type"] not in {
                            "CLOSE_AVAILABLE_PARTIAL", "CLOSE_AVAILABLE_RECOVERY_REQUIRED", "CLOSE_AVAILABLE_UNKNOWN",
                        }
                        or (key is None and item["source_events"][0]["type"] != "CLOSE_AVAILABLE_UNKNOWN")):
                    raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")
            seen_ids.add(item["notification_id"])
            seen_sequences.add(item["sequence"])

    @staticmethod
    def _validate_pending(fills: list[Any]) -> None:
        required = {
            "source", "symbol", "side", "quantity", "price", "complete",
            "windows_enabled", "seen_at",
        }
        for fill in fills:
            if (
                type(fill) is not dict or set(fill) != required
                or type(fill.get("source")) is not dict
                or set(fill["source"]) != {"generation", "event_id", "type"}
                or not _valid_generation(fill["source"].get("generation"))
                or type(fill["source"].get("event_id")) is not int
                or fill["source"]["event_id"] <= 0
                or fill["source"].get("type") != "FILL_RECORDED"
                or (fill.get("symbol") is not None and type(fill["symbol"]) is not str)
                or fill.get("side") not in {None, "BUY", "SELL"}
                or (fill.get("quantity") is not None and type(fill["quantity"]) is not str)
                or (fill.get("price") is not None and type(fill["price"]) is not str)
                or type(fill.get("complete")) is not bool
                or type(fill.get("windows_enabled")) is not bool
                or _aware_iso(fill.get("seen_at")) is None
            ):
                raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")

    @staticmethod
    def _validate_orders(orders: dict[str, Any]) -> None:
        for order_key, value in orders.items():
            if (
                type(order_key) is not str or not 1 <= len(order_key) <= 200
                or type(value) is not dict or set(value) != {"side", "symbol"}
                or value.get("side") not in {None, "BUY", "SELL"}
                or (value.get("symbol") is not None and type(value["symbol"]) is not str)
            ):
                raise NotificationCenterError("NOTIFICATION_CENTER_STATE_INVALID")

    def _write_locked(self, state: dict[str, Any]) -> None:
        state["schema"] = _SCHEMA
        state["profile_digest"] = self._profile_digest
        state["account_digest"] = self._account_digest
        expected = {
            "strategy_optimization": None,
            "close_available": None,
        }
        expected.update(state.get("source_cursors", {}))
        state["source_cursors"] = expected
        raw = json.dumps(
            state, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        if len(raw) > _MAX_STATE_BYTES:
            raise NotificationCenterError("NOTIFICATION_CENTER_STATE_TOO_LARGE")
        self._check_path()
        self._storage_root.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(self._storage_root)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{self.path.name}.", suffix=".tmp", dir=self._storage_root,
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            assert_regular_owned_file(temporary)
            self._check_path()
            os.replace(temporary, self.path)
            self._check_path()
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


__all__ = ["AccountNotificationCenter", "NotificationCenterError"]
