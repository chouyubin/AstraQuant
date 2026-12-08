from aq_next.data.provider_registry import ProviderRegistry
from aq_next.persistence.profile_lease import ProfileLease


def test_builtin_sources_and_custom_config_are_non_secret(tmp_path, request):
    lease = ProfileLease.acquire(tmp_path)
    request.addfinalizer(lease.close)
    registry = ProviderRegistry(tmp_path / "providers.json", profile_lease=lease)
    assert {item.provider_id for item in registry.list()} == {"LOCAL_REPLAY", "HITHINK_FINANCE_API", "PINGAN_SKILL"}
    custom = registry.add_custom(
        display_name="Desk Feed",
        kind="rest-api",
        base_url="https://example.com/api",
        auth_env="DESK_FEED_API_KEY",
        capabilities=["snapshot", "daily_ohlcv"],
    )
    assert custom.enabled is False
    assert custom.authority == "RESEARCH_INPUT_ONLY"
    assert "DESK_FEED_API_KEY" in (tmp_path / "providers.json").read_text(encoding="utf-8")
    assert "secret" not in (tmp_path / "providers.json").read_text(encoding="utf-8")
