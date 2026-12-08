from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from pathlib import Path
from urllib.parse import urlparse

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.providers.secret_store import atomic_write

@dataclass(frozen=True)
class ProviderConfig:
    provider_id: str
    display_name: str
    kind: str
    base_url: str
    auth_env: str | None
    enabled: bool
    authority: str
    capabilities: tuple[str, ...]
    notes: str = ""


PINGAN_SKILL_PROVIDER = ProviderConfig(
    "PINGAN_SKILL", "平安证券 AI Skill（行情/主力资金/研报/资讯/热股）", "http",
    "https://ai.stock.pingan.com", "PINGAN_SKILL_APIKEY", False,
    "RESEARCH_INPUT_ONLY", (
        "realtime_quotes", "sector_quotes", "capital_flow", "daily_kline",
        "news", "research_reports", "hot_stocks", "etf_filter", "guyouquan", "mutual_fund_filter",
    ),
    "请在平安 AI Skill 开放平台获取 PINGAN_SKILL_APIKEY 并在此填写。"
    "仅用于行情展示、多 Agent 投研与只读查询，不含买卖五档、撮合或交易下单。",
)


BUILTIN_PROVIDERS = (
    ProviderConfig(
        "LOCAL_REPLAY", "Local Replay", "local-replay", "local://replay", None, True,
        "PAPER_SHADOW_REPLAY", ("daily_ohlcv", "dataset_revision", "paper_shadow"),
        "默认离线演示源；所有执行模拟都必须先映射为 DatasetRevision。",
    ),
    ProviderConfig(
        "HITHINK_FINANCE_API", "同花顺 HiThink Financial-API", "rest-api",
        "https://fuyao.aicubes.cn", "HITHINK_FINANCE_API_KEY", False,
        "RESEARCH_INPUT_ONLY", ("snapshot", "daily_ohlcv", "financials", "calendar", "valuation"),
        "候选研究源；未配置 API Key 前不会发起外部请求。",
    ),
    PINGAN_SKILL_PROVIDER,
)


def _validate_base_url(value: str) -> str:
    parsed = urlparse(value.strip())
    if parsed.scheme not in {"http", "https", "local"} or (parsed.scheme != "local" and not parsed.netloc):
        raise ValueError("base_url must be an http(s) URL or local:// URL")
    if parsed.username or parsed.password:
        raise ValueError("credentials must not be embedded in base_url")
    return value.strip().rstrip("/")


class ProviderRegistry:
    def __init__(
        self,
        path: str | Path = "data/profile/providers.json",
        *,
        profile_lease: ProfileLease,
    ):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, path)
        self.path = self._profile_store_target

    @profile_store_operation
    def list(self) -> list[ProviderConfig]:
        stored: list[ProviderConfig] = []
        if self.path.exists():
            for raw in json.loads(self.path.read_text(encoding="utf-8")):
                stored.append(ProviderConfig(**raw))
        stored_by_id = {item.provider_id: item for item in stored}
        result: list[ProviderConfig] = []
        # The PingAn preset is fixed even if a legacy registry file has that ID.
        stored_by_id.pop(PINGAN_SKILL_PROVIDER.provider_id, None)
        for builtin in BUILTIN_PROVIDERS:
            result.append(stored_by_id.get(builtin.provider_id, builtin))
        result.extend(item for item in stored if item.provider_id not in {x.provider_id for x in BUILTIN_PROVIDERS})
        return result

    @profile_store_commit
    def update(self, provider_id: str, *, base_url: str | None = None, auth_env: str | None = None, enabled: bool | None = None, notes: str | None = None) -> ProviderConfig:
        current = next((item for item in self.list() if item.provider_id == provider_id), None)
        if current is None: raise ValueError(f"provider not found: {provider_id}")
        if current is PINGAN_SKILL_PROVIDER:
            raise ValueError("PINGAN_SKILL_BINDING_FIXED")
        updated = ProviderConfig(
            current.provider_id, current.display_name, current.kind,
            _validate_base_url(base_url) if base_url is not None else current.base_url,
            auth_env.strip() if auth_env is not None and auth_env.strip() else current.auth_env,
            bool(enabled) if enabled is not None else current.enabled,
            current.authority, current.capabilities, notes if notes is not None else current.notes,
        )
        all_items = [updated if item.provider_id == provider_id else item for item in self.list()]
        atomic_write(
            self.path,
            json.dumps([asdict(item) for item in all_items], ensure_ascii=False, indent=2).encode("utf-8"),
            profile_lease=self._profile_lease,
        )
        return updated

    @profile_store_commit
    def add_custom(self, *, display_name: str, kind: str, base_url: str, auth_env: str | None, capabilities: list[str]) -> ProviderConfig:
        display_name = display_name.strip()
        if not display_name: raise ValueError("display_name is required")
        base_url = _validate_base_url(base_url)
        normalized_kind = kind.strip().lower() or "rest-api"
        provider_id = "CUSTOM_" + "_".join(c for c in display_name.upper().replace("-", " ").split() if c.isalnum())[:32]
        if any(p.provider_id == provider_id for p in self.list()): raise ValueError(f"provider already exists: {provider_id}")
        record = ProviderConfig(provider_id, display_name, normalized_kind, base_url, auth_env.strip() if auth_env else None, False, "RESEARCH_INPUT_ONLY", tuple(x.strip() for x in capabilities if x.strip()), "自定义数据源配置；接入执行数据前需要完成适配器。")
        existing = [asdict(p) for p in self.list()]
        existing.append(asdict(record))
        atomic_write(
            self.path,
            json.dumps(existing, ensure_ascii=False, indent=2).encode("utf-8"),
            profile_lease=self._profile_lease,
        )
        return record
