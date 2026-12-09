"""Readiness CLI checks use real isolated Leases and controlled probe clients."""

from dataclasses import asdict, replace
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import socket
import sys
from types import SimpleNamespace

import pytest

from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.openai_compatible import (
    ConnectionStatus, LLMProviderConfig, ProviderRequestError,
)
from aq_next.providers.secret_store import ProtectedSecretStore
from aq_next.providers.settings import LLMSettingsStore


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "verify_runtime_readiness.py"
TEST_KEY = "controlled-test-credential"
TEST_ENDPOINT = "http://127.0.0.1:9/v1"
_SETUP_SECRET_READ = ProtectedSecretStore.read


@pytest.fixture
def cli(monkeypatch):
    spec = importlib.util.spec_from_file_location("verify_runtime_readiness_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    calls = []

    def forbidden(*_args, **_kwargs):
        calls.append("unexpected_io")
        raise AssertionError("An unrequested resource or credential must not be read")

    from aq_next import market_terminal, paper_runtime_resources
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(paper_runtime_resources, "WindowsNtpClock", forbidden)
    monkeypatch.setattr(market_terminal, "MarketTerminal", forbidden)
    monkeypatch.setattr(ProtectedSecretStore, "read", forbidden)
    monkeypatch.setattr(module, "OpenAICompatibleProvider", forbidden)
    return module, calls


@pytest.fixture
def saved_profile(tmp_path, monkeypatch):
    profile = tmp_path / "settings-profile"
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url=TEST_ENDPOINT,
        quick_model="controlled-model", deep_model="controlled-model",
        deployment="USER_CONFIGURED_LOCAL", enabled=True,
        timeout=90.0, max_retries=3, max_output_tokens=1536,
    )
    from aq_next.providers import secret_store
    # Use the real save contract; substitute only the Windows encryption primitive.
    with monkeypatch.context() as controlled:
        controlled.setattr(ProtectedSecretStore, "read", _SETUP_SECRET_READ)
        controlled.setattr(secret_store, "_crypt", lambda raw, *, decrypt: bytes(b ^ 0xAA for b in raw))
        with ProfileLease.acquire(profile) as lease:
            LLMSettingsStore(profile, profile_lease=lease).save(asdict(config))
    return profile, config


def _run(module, profile, output, monkeypatch, capsys, *flags):
    monkeypatch.setattr(sys, "argv", [
        str(SCRIPT), "--settings-profile", str(profile), "--output", str(output), *flags,
    ])
    result = module.main()
    text = capsys.readouterr().out
    report = json.loads(text)
    assert TEST_KEY not in text
    assert TEST_ENDPOINT not in text
    if output.is_file():
        assert json.loads(output.read_text(encoding="utf-8")) == report
    return result, report


def _assert_released(profile):
    with ProfileLease.acquire(profile):
        pass


def _controlled_connection(monkeypatch, profile, config, calls):
    def connection(store):
        assert type(store) is LLMSettingsStore
        store._profile_lease.assert_owner()
        with pytest.raises(ProfileLeaseError) as conflict:
            ProfileLease.acquire(profile)
        assert conflict.value.code == "PROFILE_IN_USE"
        calls.append("connection")
        return config, TEST_KEY

    monkeypatch.setattr(LLMSettingsStore, "connection_settings", connection)


def test_configuration_only_uses_original_lease_without_network(cli, saved_profile, tmp_path, monkeypatch, capsys):
    module, calls = cli
    profile, _config = saved_profile
    before = {name: (profile / name).read_bytes() for name in ("settings.json", "secrets.dpapi")}
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys)
    assert report["model"]["status"] == "SAVED_CONFIGURATION_ONLY", report["model"]
    assert report["model"]["configuration_status"] == "SAVED_PUBLIC_CONFIGURATION"
    assert report["model"]["credential_status"] == "NOT_CHECKED"
    assert report["model"]["directory_status"] == "NOT_CHECKED"
    assert report["model"]["inference_status"] == "NOT_CHECKED"
    assert report["model"]["directory_attempts"] == report["model"]["inference_attempts"] == 0
    assert report["clock"]["status"] == report["market"]["status"] == "NOT_CHECKED"
    assert report["paper_uat"] == "NOT_VERIFIED" and report["live_enabled"] is False
    assert calls == []
    assert before == {name: (profile / name).read_bytes() for name in before}
    assert not (profile / "accounts.json").exists()
    _assert_released(profile)


def test_active_profile_is_not_bypassed_or_closed(cli, saved_profile, tmp_path, monkeypatch, capsys):
    module, calls = cli
    profile, _config = saved_profile
    owner = ProfileLease.acquire(profile)
    try:
        _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys, "--probe-model")
        assert report["model"]["status"] == "PROFILE_IN_USE"
        owner.assert_owner()
        assert calls == []
    finally:
        owner.close()
    _assert_released(profile)


@pytest.mark.parametrize("flags", [
    ("--probe-directory",), ("--probe-model",), ("--probe-directory", "--probe-model"),
])
def test_explicit_model_flags_use_bounded_client_under_original_lease(cli, saved_profile, tmp_path, monkeypatch, capsys, flags):
    module, calls = cli
    profile, config = saved_profile
    _controlled_connection(monkeypatch, profile, config, calls)

    class Client:
        def __init__(self, bounded, key):
            assert key == TEST_KEY
            assert bounded.max_retries == 0 and bounded.timeout == 30
            assert bounded.max_output_tokens == 128

        def test_connection(self):
            with pytest.raises(ProfileLeaseError) as conflict:
                ProfileLease.acquire(profile)
            assert conflict.value.code == "PROFILE_IN_USE"
            calls.append("directory")
            return SimpleNamespace(status=ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY)

        def complete(self, messages):
            assert messages == [{"role": "user", "content": "Reply with the single word READY."}]
            calls.append("inference")
            return "READY"

    monkeypatch.setattr(module, "OpenAICompatibleProvider", Client)
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys, *flags)
    model = report["model"]
    assert model["directory_status"] == "CONNECTED_NO_MODEL_DIRECTORY"
    assert model["directory_attempts"] == 1
    if "--probe-model" in flags:
        assert model["status"] == model["inference_status"] == "INFERENCE_COMPLETED"
        assert model["inference_attempts"] == 1 and model["response_nonempty"] is True
        assert calls == ["connection", "directory", "inference"]
    else:
        assert model["status"] == "INFERENCE_NOT_CHECKED"
        assert model["inference_status"] == "NOT_CHECKED" and model["inference_attempts"] == 0
        assert calls == ["connection", "directory"]
    _assert_released(profile)


@pytest.mark.parametrize("failure", ["connection", "directory", "inference", "empty"])
def test_failed_probes_release_lease_and_report_only_stable_codes(cli, saved_profile, tmp_path, monkeypatch, capsys, failure):
    module, calls = cli
    profile, config = saved_profile
    _controlled_connection(monkeypatch, profile, config, calls)
    private_error = RuntimeError(f"{TEST_ENDPOINT}?api_key={TEST_KEY}")
    private_error.code = str(private_error)
    if failure == "connection":
        def broken_connection(_store):
            raise private_error
        monkeypatch.setattr(LLMSettingsStore, "connection_settings", broken_connection)

    class Client:
        def __init__(self, *_args):
            pass

        def test_connection(self):
            if failure == "directory":
                raise private_error
            return SimpleNamespace(status=ConnectionStatus.CONNECTED)

        def complete(self, _messages):
            if failure == "inference":
                raise ProviderRequestError(ConnectionStatus.AUTH_FAILED, str(private_error))
            return " "

    monkeypatch.setattr(module, "OpenAICompatibleProvider", Client)
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys, "--probe-model")
    expected = {"connection": "MODEL_PROBE_FAILED", "directory": "MODEL_PROBE_FAILED",
                "inference": "AUTH_FAILED", "empty": "MODEL_EMPTY_RESPONSE"}
    assert report["model"]["status"] == expected[failure]
    assert report["model"]["inference_status"] != "INFERENCE_COMPLETED"
    assert "response_sha256" not in report["model"]
    _assert_released(profile)


def test_missing_profile_is_not_created(cli, tmp_path, monkeypatch, capsys):
    module, calls = cli
    profile = tmp_path / "absent-profile"
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys)
    assert report["model"]["status"] == "SETTINGS_PROFILE_NOT_FOUND"
    assert not profile.exists() and calls == []


@pytest.mark.parametrize("bad_settings", ["{", '{"api_key":"controlled-test-credential"}'])
def test_invalid_public_configuration_is_not_reported_as_saved(cli, saved_profile, tmp_path, monkeypatch, capsys, bad_settings):
    module, calls = cli
    profile, _config = saved_profile
    with ProfileLease.acquire(profile) as owner:
        with owner.commit_operation():
            owner.assert_store_path(profile / "settings.json").write_text(bad_settings, encoding="utf-8")
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys)
    assert report["model"]["status"] == "MODEL_PUBLIC_CONFIGURATION_UNAVAILABLE"
    assert report["model"]["configuration_status"] == "NOT_CHECKED"
    assert calls == []
    _assert_released(profile)


def test_disabled_model_does_not_infer_after_explicit_directory_check(cli, saved_profile, tmp_path, monkeypatch, capsys):
    module, calls = cli
    profile, config = saved_profile
    _controlled_connection(monkeypatch, profile, replace(config, enabled=False), calls)

    class Client:
        def __init__(self, *_args):
            pass

        def test_connection(self):
            calls.append("directory")
            return SimpleNamespace(status=ConnectionStatus.CONNECTED)

        def complete(self, _messages):
            pytest.fail("a disabled model cannot perform inference")

    monkeypatch.setattr(module, "OpenAICompatibleProvider", Client)
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys, "--probe-model")
    assert report["model"]["status"] == report["model"]["inference_status"] == "MODEL_NOT_ENABLED"
    assert report["model"]["inference_attempts"] == 0
    assert calls == ["connection", "directory"]
    _assert_released(profile)


def test_report_cannot_overwrite_even_a_locked_profile(cli, saved_profile, monkeypatch, capsys):
    module, calls = cli
    profile, _config = saved_profile
    output = profile / "settings.json"
    before = output.read_bytes()
    with ProfileLease.acquire(profile) as owner:
        result = module.main(["--settings-profile", str(profile), "--output", str(output)])
        assert result == 1
        assert json.loads(capsys.readouterr().out)["report_status"] == "OUTPUT_PATH_IN_PROFILE"
        owner.assert_owner()
        assert output.read_bytes() == before and calls == []


def test_explicit_clock_and_market_flags_do_not_probe_model(cli, saved_profile, tmp_path, monkeypatch, capsys):
    from aq_next import market_terminal, paper_runtime_resources
    module, calls = cli
    profile, _config = saved_profile
    now = datetime(2026, 11, 15, tzinfo=timezone.utc)

    def clock():
        calls.append("clock")
        return lambda: SimpleNamespace(lower=now, upper=now)

    class Market:
        def read(self, symbol, **options):
            calls.append("market")
            assert symbol == "600519.SH" and options == {"interval": "1d", "limit": 20}
            return {"data": {"provider": "CONTROLLED"}, "quote": {"as_of": now.isoformat()}, "bars": []}

    monkeypatch.setattr(paper_runtime_resources, "WindowsNtpClock", clock)
    monkeypatch.setattr(market_terminal, "MarketTerminal", Market)
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys,
                     "--probe-clock", "--probe-market")
    assert calls == ["clock", "market"]
    assert report["model"]["status"] == "SAVED_CONFIGURATION_ONLY"
    assert report["clock"]["status"] == "PROBE_COMPLETED"
    assert report["market"]["status"] == "OBSERVED"
    assert report["market"]["execution_evidence"] is False


def test_explicit_nonmodel_failures_do_not_expose_exception_fields(cli, saved_profile, tmp_path, monkeypatch, capsys):
    from aq_next import market_terminal, paper_runtime_resources
    module, calls = cli
    profile, _config = saved_profile
    private_error = RuntimeError(f"{TEST_ENDPOINT}?api_key={TEST_KEY}")
    private_error.code = TEST_KEY

    def broken_probe():
        calls.append("bounded_failure")
        raise private_error

    monkeypatch.setattr(paper_runtime_resources, "WindowsNtpClock", broken_probe)
    monkeypatch.setattr(market_terminal, "MarketTerminal", broken_probe)
    _, report = _run(module, profile, tmp_path / "report.json", monkeypatch, capsys,
                     "--probe-clock", "--probe-market")
    assert report["clock"]["status"] == "CLOCK_PROBE_FAILED"
    assert report["market"]["status"] == "MARKET_PROBE_FAILED"
    assert calls == ["bounded_failure", "bounded_failure"]

