from __future__ import annotations

import json

import pytest

from aq_next.data.source_settings import DataSourceSettings, _probe
from aq_next.providers.secret_store import ProtectedSecretStore, SecretStorageError
from aq_next.workbench import Workbench


@pytest.fixture
def memory_store(tmp_path, monkeypatch, isolated_profile_lease_factory):
    monkeypatch.delenv("HITHINK_FINANCE_API_KEY", raising=False)
    records: dict[str, str] = {}

    def save(secret, value):
        records[str(secret.path)] = value
        secret.path.parent.mkdir(parents=True, exist_ok=True)
        secret.path.write_bytes(b"encrypted-test-placeholder")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(
        ProtectedSecretStore, "read", lambda secret: records[str(secret.path)]
    )
    return DataSourceSettings(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )


def test_historical_http_binding_is_rejected_before_probe(memory_store, monkeypatch):
    baseline = memory_store._catalog()["HITHINK_FINANCE_API"]
    historical = {
        "config": {**baseline, "base_url": "http://legacy.example"},
        "credentials": {"api_key": "must-not-leave-process"},
    }
    monkeypatch.setattr(
        memory_store,
        "_read",
        lambda: {"HITHINK_FINANCE_API": historical},
    )
    monkeypatch.setattr(
        "aq_next.data.source_settings._probe",
        lambda *_args: pytest.fail("invalid effective config reached the transport"),
    )

    with pytest.raises(ValueError, match="DATA_SOURCE_HTTPS_REQUIRED"):
        memory_store.test("HITHINK_FINANCE_API")


def test_probe_itself_rejects_http_before_constructing_a_session(
    tmp_path, monkeypatch, isolated_profile_lease_factory
):
    baseline = DataSourceSettings(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )._catalog()["HITHINK_FINANCE_API"]
    config = baseline
    config = {**config, "base_url": "http://legacy.example"}

    import requests

    monkeypatch.setattr(
        requests,
        "Session",
        lambda: pytest.fail("invalid effective config reached the transport"),
    )
    with pytest.raises(ValueError, match="DATA_SOURCE_HTTPS_REQUIRED"):
        _probe(config, {"api_key": "must-not-leave-process"}, baseline)


def test_header_change_clears_old_secret_and_environment_reference(
    memory_store, monkeypatch
):
    monkeypatch.setenv("TEST_SOURCE_KEY", "environment-secret")
    memory_store.save(
        {
            "provider_id": "HITHINK_FINANCE_API",
            "auth_env": "TEST_SOURCE_KEY",
            "credentials": {"api_key": "stored-secret"},
        }
    )

    changed = memory_store.save(
        {
            "provider_id": "HITHINK_FINANCE_API",
            "auth_header": "Authorization",
        }
    )

    assert changed["auth_env"] == ""
    assert changed["credential_configured"] == {"api_key": False}


def test_corrupt_store_degrades_status_but_save_and_test_remain_fail_closed(
    tmp_path,
    isolated_profile_lease_factory,
):
    profile = tmp_path / "profile"
    lease = isolated_profile_lease_factory(profile)
    store = DataSourceSettings(profile, profile_lease=lease)
    store.secret_store.path.parent.mkdir(parents=True, exist_ok=True)
    store.secret_store.path.write_bytes(b"invalid-dpapi-envelope")

    public = store.list()
    assert public
    assert all(item["configuration_error"] == "DATA_SOURCE_STORAGE_INVALID" for item in public)
    assert all("enabled" not in item for item in public)
    assert Workbench(profile, profile_lease=lease).status()["data_sources"] == public

    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )

    bootstrap = create_bootstrap_application(profile, lease)
    try:
        assert bootstrap_workbench_for(bootstrap).status()["data_sources"] == public
    finally:
        bootstrap.close()

    with pytest.raises(SecretStorageError):
        store.save({"provider_id": "HITHINK_FINANCE_API"})
    with pytest.raises(SecretStorageError):
        store.test("HITHINK_FINANCE_API")


@pytest.mark.parametrize(
    "binding",
    (
        [],
        {"config": [], "credentials": {}},
        {"config": {}, "credentials": []},
        {"config": {}, "credentials": {"access_token": 123}},
        {
            "config": {"auth_mode": "historical-invalid-mode"},
            "credentials": {},
        },
        {"config": {"provider_id": "TUSHARE"}, "credentials": {}},
    ),
)
def test_structurally_corrupt_connection_also_degrades_public_status(
    tmp_path, monkeypatch, binding, isolated_profile_lease_factory
):
    profile = tmp_path / "profile"
    lease = isolated_profile_lease_factory(profile)
    store = DataSourceSettings(profile, profile_lease=lease)
    store.secret_store.path.parent.mkdir(parents=True, exist_ok=True)
    store.secret_store.path.write_bytes(b"encrypted-test-placeholder")
    malformed = {
        "schema": "AQN-DATA-CONNECTIONS/1",
        "connections": {"IFIND": binding},
    }
    original_read = ProtectedSecretStore.read

    def read(secret):
        if secret.path.name == "data-sources.dpapi":
            return json.dumps(malformed)
        return original_read(secret)

    monkeypatch.setattr(ProtectedSecretStore, "read", read)

    public = store.list()

    assert public
    assert all(item["configuration_error"] == "DATA_SOURCE_STORAGE_INVALID" for item in public)
    assert Workbench(profile, profile_lease=lease).status()["data_sources"] == public
    with pytest.raises(SecretStorageError):
        store.save({"provider_id": "IFIND"})
    with pytest.raises(SecretStorageError):
        store.test("IFIND")


class _Response:
    status_code = 200

    def __init__(self, payload):
        self.payload = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_content(self, _size):
        yield self.payload


class _Session:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.trust_env = True

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def request(self, *_args, **_kwargs):
        return _Response(next(self.responses))


@pytest.mark.parametrize(
    ("provider_id", "auth_mode", "credentials", "responses"),
    (
        (
            "HITHINK_FINANCE_API",
            "api_key_header",
            {"api_key": "test-only"},
            ({"code": 2003, "message": "missing key", "data": None},),
        ),
        (
            "TUSHARE",
            "token",
            {"token": "test-only"},
            ({"code": 2002, "msg": "permission denied", "data": None},),
        ),
        (
            "IFIND",
            "access_token",
            {"access_token": "test-only"},
            ({"errorcode": -1010, "errmsg": "invalid token", "tables": []},),
        ),
        (
            "IFIND",
            "refresh_token",
            {"refresh_token": "test-only"},
            ({"errorcode": -1010, "errmsg": "invalid token", "data": None},),
        ),
    ),
)
def test_http_200_nonzero_provider_code_is_provider_error(
    tmp_path, monkeypatch, provider_id, auth_mode, credentials, responses,
    isolated_profile_lease_factory,
):
    baseline = DataSourceSettings(
        tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)
    )._catalog()[provider_id]
    config = baseline
    config = {**config, "auth_mode": auth_mode}

    import requests

    monkeypatch.setattr(requests, "Session", lambda: _Session(responses))
    result = _probe(config, credentials, baseline)

    assert result["status"] == "PROVIDER_ERROR"
