"""Inspect saved configuration; never creates or starts an account.

Network checks require explicit flags. Model probes use one directory attempt
and at most one inference, with retries disabled. Credentials stay in memory.
The report contains stable codes and metadata only, never a readiness grant.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.settings import LLMSettingsStore, _ModelRouteProjectionUnavailable
from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint
from aq_next.providers.openai_compatible import (
    ConnectionStatus, OpenAICompatibleProvider, ProviderRequestError,
)
from aq_next.providers.secret_store import SecretStorageError


def error_code(exc, *, fallback):
    """Only known owner codes cross the report boundary, never exception text."""
    if isinstance(exc, ProfileLeaseError):
        return "PROFILE_IN_USE" if exc.code == "PROFILE_IN_USE" else "PROFILE_LEASE_UNAVAILABLE"
    if isinstance(exc, _ModelRouteProjectionUnavailable):
        return "MODEL_PUBLIC_CONFIGURATION_UNAVAILABLE"
    if isinstance(exc, ConfiguredModelError) and exc.code in {
        "MODEL_ENDPOINT_INVALID", "MODEL_REMOTE_TLS_REQUIRED",
        "MODEL_LOCAL_ENDPOINT_NOT_ALLOWED", "MODEL_DEPLOYMENT_NOT_ENABLED",
        "MODEL_EMPTY_RESPONSE", "MODEL_DIRECTORY_RESULT_INVALID",
    }:
        return exc.code
    if isinstance(exc, SecretStorageError):
        code = str(exc)
        return code if code in {
            "LEGACY_SECRET_REENTRY_REQUIRED", "SECRET_STORAGE_CORRUPT",
            "SECRET_DECRYPTION_FAILED", "CONNECTION_STORAGE_INVALID",
            "WINDOWS_SECRET_STORAGE_REQUIRED",
        } else "MODEL_CREDENTIAL_UNAVAILABLE"
    if isinstance(exc, ProviderRequestError) and isinstance(exc.status, ConnectionStatus):
        return exc.status.value
    return fallback


def _model_metadata(config):
    return {
        "model_id_sha256": hashlib.sha256(config.quick_model.encode("utf-8")).hexdigest(),
        "protocol": config.protocol, "deployment": config.deployment, "enabled": config.enabled,
    }


def _check_model(args, model):
    # acquire() can provision a directory; this diagnostic only accepts an existing one.
    profile = args.settings_profile.expanduser().absolute()
    if not profile.is_dir():
        model["status"] = "SETTINGS_PROFILE_NOT_FOUND"
        return
    lease = ProfileLease.acquire(profile)
    try:
        store = LLMSettingsStore(profile, profile_lease=lease)
        if not (args.probe_directory or args.probe_model):
            # Reuse the owner's public parser/fence without reading or decrypting
            # its protected envelope, or claiming CONFIG6/Paper qualification.
            with store._model_route_store_fence():
                projection, _digest = store._public_model_route_projection_locked()
            config = store._config(projection["connection"])
            model.update(_model_metadata(config), status="SAVED_CONFIGURATION_ONLY",
                         configuration_status="SAVED_PUBLIC_CONFIGURATION")
            return
        with lease.operation(), lease.store_path_scope(store.secrets_path):
            if not store.secrets_path.is_file():
                model["status"] = "MODEL_PROTECTED_CONFIGURATION_MISSING"
                return
        # Only explicitly authorized probes use the original atomic settings/key pair.
        config, key = store.connection_settings()
        model.update(_model_metadata(config), configuration_status="PROTECTED_CONFIGURATION_LOADED",
                     credential_status="LOADED_FOR_EXPLICIT_PROBE")
        validate_user_endpoint(config)
        bounded = replace(config, max_retries=0, timeout=min(config.timeout, 30),
                          max_output_tokens=min(config.max_output_tokens, 128))
        provider = OpenAICompatibleProvider(bounded, key)
        model["max_output_tokens"] = bounded.max_output_tokens
        # --probe-model retains its original directory + one-inference behavior.
        model["directory_attempts"] = 1
        result = provider.test_connection()
        if not isinstance(result.status, ConnectionStatus):
            raise ConfiguredModelError("MODEL_DIRECTORY_RESULT_INVALID")
        model["directory_status"] = result.status.value
        model["status"] = (
            "INFERENCE_NOT_CHECKED" if result.status in {
                ConnectionStatus.CONNECTED, ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY,
            } else result.status.value
        )
        # A missing directory does not establish that an explicit inference will fail.
        if args.probe_model and config.enabled:
            model["inference_attempts"] = 1
            content = provider.complete([{"role": "user", "content": "Reply with the single word READY."}])
            if not isinstance(content, str) or not content.strip():
                raise ConfiguredModelError("MODEL_EMPTY_RESPONSE")
            model.update(status="INFERENCE_COMPLETED", inference_status="INFERENCE_COMPLETED",
                         response_nonempty=True,
                         response_sha256=hashlib.sha256(content.encode("utf-8")).hexdigest())
        elif args.probe_model:
            model.update(status="MODEL_NOT_ENABLED", inference_status="MODEL_NOT_ENABLED")
    finally:
        lease.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--settings-profile", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--probe-directory", action="store_true", help="Permit a model-directory check only")
    parser.add_argument("--probe-model", action="store_true", help="Permit a directory check and one bounded inference")
    parser.add_argument("--probe-market", action="store_true", help="Read one real market chart")
    parser.add_argument("--probe-clock", action="store_true", help="Permit the original Windows clock probe")
    args = parser.parse_args(argv)
    report = {"checked_at": datetime.now(timezone.utc).isoformat(),
              "scope": "RESOURCE_PROBES_ONLY", "paper_uat": "NOT_VERIFIED",
              "live_enabled": False,
              "model": {"status": "NOT_CHECKED", "configuration_status": "NOT_CHECKED",
                        "credential_status": "NOT_CHECKED", "directory_status": "NOT_CHECKED",
                        "inference_status": "NOT_CHECKED", "directory_attempts": 0, "inference_attempts": 0},
              "clock": {"status": "NOT_CHECKED"}, "market": {"status": "NOT_CHECKED"}}
    if not any((args.probe_directory, args.probe_model, args.probe_market, args.probe_clock)):
        report["scope"] = "SAVED_CONFIGURATION_ONLY"
    # A report must not overwrite configuration or an active profile's files,
    # including when acquiring its original Lease is refused.
    if args.output.resolve().is_relative_to(args.settings_profile.expanduser().resolve()):
        report["report_status"] = "OUTPUT_PATH_IN_PROFILE"
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1
    try:
        _check_model(args, report["model"])
    except Exception as exc:
        model = report["model"]
        code = error_code(exc, fallback="MODEL_PROBE_FAILED")
        model["status"] = code
        for phase in ("inference", "directory"):
            if model[f"{phase}_attempts"] and model[f"{phase}_status"] == "NOT_CHECKED":
                model[f"{phase}_status"] = code
                break
    if args.probe_clock:
        try:
            from aq_next.paper_runtime_resources import WindowsNtpClock
            reading = WindowsNtpClock()()
            report["clock"] = {"status": "PROBE_COMPLETED", "lower": reading.lower.isoformat(),
                               "upper": reading.upper.isoformat()}
        except Exception as exc:
            report["clock"] = {"status": error_code(exc, fallback="CLOCK_PROBE_FAILED")}
    if args.probe_market:
        try:
            from aq_next.market_terminal import MarketTerminal
            market = MarketTerminal().read("600519.SH", interval="1d", limit=20)
            report["market"] = {"status": "OBSERVED", "provider": market["data"]["provider"],
                                "as_of": market["quote"]["as_of"], "bar_count": len(market["bars"]),
                                "execution_evidence": False}
        except Exception as exc:
            report["market"] = {"status": error_code(exc, fallback="MARKET_PROBE_FAILED")}
    serialized = json.dumps(report, ensure_ascii=False, indent=2)
    try:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(serialized, encoding="utf-8")
    except OSError:
        report["report_status"] = "REPORT_WRITE_FAILED"
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1
    print(serialized)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
