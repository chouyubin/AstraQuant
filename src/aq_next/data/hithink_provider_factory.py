"""Build the HiThink daily adapter from the original protected data-source store.

This is a research-only bridge. It never resolves environment credentials,
returns credential material, or changes the provider's Paper eligibility.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable

from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.hithink_contract import BASE_URL, CONTRACT_ID, PROVIDER_ID
from aq_next.data.hithink_free_market_data import HithinkAshareProvider
from aq_next.data.hithink_transport import HithinkTransport
from aq_next.data.source_settings import DataSourceSettings, _validate_config


_AUTH_HEADER = "X-api-key"
_SUPPORTED_AUTH_MODE = "api_key_header"
_SUPPORTED_CONNECTION_MODE = "http"


def create_hithink_daily_provider(
    settings: DataSourceSettings,
    *,
    selected_provider_id: str,
    clock: Callable[[], datetime] | None = None,
    max_attempts: int = 3,
) -> HithinkAshareProvider:
    """Create the existing adapter using only its protected HiThink API key.

    The caller must select the exact HiThink provider. The key is read through
    DataSourceSettings' existing protected-store path and remains in the
    existing HithinkTransport instance; it is never returned or logged.
    """
    if selected_provider_id != PROVIDER_ID:
        raise FreeMarketDataError(
            "HITHINK_PROVIDER_NOT_SELECTED",
            "the selected data source is not the HiThink Finance API",
        )
    if not isinstance(settings, DataSourceSettings):
        raise FreeMarketDataError(
            "HITHINK_SETTINGS_REQUIRED",
            "the original protected data-source settings are required",
        )
    if type(max_attempts) is not int or not 1 <= max_attempts <= 5:
        raise FreeMarketDataError(
            "HITHINK_RETRY_POLICY_INVALID",
            "max_attempts must be between 1 and 5",
        )
    if clock is not None and not callable(clock):
        raise FreeMarketDataError(
            "HITHINK_CLOCK_INVALID",
            "clock must be callable",
        )

    try:
        catalog = settings._catalog()
        baseline = catalog.get(PROVIDER_ID)
        saved = settings._read()
    except Exception:
        raise FreeMarketDataError(
            "HITHINK_SETTINGS_UNAVAILABLE",
            "protected data-source settings could not be read",
        ) from None

    if type(baseline) is not dict or baseline.get("provider_id") != PROVIDER_ID:
        raise FreeMarketDataError(
            "HITHINK_PROVIDER_UNAVAILABLE",
            "the HiThink provider is absent from the source catalog",
        )
    if (
        baseline.get("adapter_provider_id") != PROVIDER_ID
        or baseline.get("provider_contract_id") != CONTRACT_ID
        or baseline.get("paper_data_eligible") is not False
    ):
        raise FreeMarketDataError(
            "HITHINK_PROVIDER_CONTRACT_INVALID",
            "the catalog does not match the non-authorizing HiThink contract",
        )

    binding = saved.get(PROVIDER_ID) if type(saved) is dict else None
    if type(binding) is not dict:
        raise FreeMarketDataError(
            "HITHINK_CREDENTIAL_REQUIRED",
            "save a HiThink API key in protected data-source settings",
        )
    credentials = binding.get("credentials")
    api_key = credentials.get("api_key") if type(credentials) is dict else None
    if type(api_key) is not str or not api_key.strip():
        raise FreeMarketDataError(
            "HITHINK_CREDENTIAL_REQUIRED",
            "save a HiThink API key in protected data-source settings",
        )

    config = {**baseline, **binding.get("config", {})}
    try:
        _validate_config(config, baseline)
    except Exception:
        raise FreeMarketDataError(
            "HITHINK_CONFIGURATION_INVALID",
            "the protected HiThink connection configuration is invalid",
        ) from None

    if (
        config.get("provider_id") != PROVIDER_ID
        or config.get("base_url") != BASE_URL
        or config.get("connection_mode") != _SUPPORTED_CONNECTION_MODE
        or config.get("auth_mode") != _SUPPORTED_AUTH_MODE
        or config.get("auth_header", "").casefold() != _AUTH_HEADER.casefold()
    ):
        raise FreeMarketDataError(
            "HITHINK_CONFIGURATION_UNSUPPORTED",
            "the configured source does not match the pinned HiThink endpoint",
        )

    try:
        transport = HithinkTransport(
            api_key=api_key,
            clock=clock or (lambda: datetime.now(timezone.utc)),
            timeout=float(config["timeout"]),
        )
        return HithinkAshareProvider(
            transport,
            max_attempts=max_attempts,
        )
    except Exception:
        raise FreeMarketDataError(
            "HITHINK_PROVIDER_NOT_READY",
            "the protected HiThink provider could not be initialized",
        ) from None


__all__ = ["create_hithink_daily_provider"]