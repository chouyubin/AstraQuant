from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, time, timedelta, timezone
import hashlib
import json
import os
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen
from zoneinfo import ZoneInfo

import pytest

from aq_next.data.free_market_data import HITHINK_FINANCE_PROVIDER_ID
from aq_next.data.hithink_contract import (
    BASE_URL,
    HISTORICAL_PRICE_PATH,
    PROVIDER_ID,
)
from aq_next.data.hithink_transport import HithinkTransport, HttpResponse
from aq_next.data.source_settings import DataSourceSettings
from aq_next.market_terminal import MarketTerminal
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore
from aq_next.web import Handler, handler_for_bootstrap, handler_for_profile


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_KEY_A = "stage18-controlled-profile-a-key"
_KEY_B = "stage18-controlled-profile-b-key"
_ENV_KEY = "stage18-controlled-environment-key"


@pytest.fixture
def controlled_secret_store(monkeypatch):
    """Keep test-only credentials in memory; profile files contain a marker."""
    monkeypatch.delenv("HITHINK_FINANCE_API_KEY", raising=False)
    records = {}

    def save(secret_store, value):
        records[str(secret_store.path)] = value
        secret_store.path.parent.mkdir(parents=True, exist_ok=True)
        secret_store.path.write_bytes(b"stage18-controlled-protected-store")

    def read(secret_store):
        return records.get(str(secret_store.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    return records


class _ProfileBinding:
    def __init__(self, profile_root, *, key=None, base_url=None, auth_env=None, bootstrap=True):
        self.profile_root = Path(profile_root)
        self.profile_root.mkdir(parents=True, exist_ok=True)
        self.lease = ProfileLease.acquire(self.profile_root)
        self._lease_closed = False
        self.settings = DataSourceSettings(self.profile_root, profile_lease=self.lease)
        payload = {"provider_id": PROVIDER_ID}
        if key is not None:
            payload["credentials"] = {"api_key": key}
        if base_url is not None:
            payload["base_url"] = base_url
        if auth_env is not None:
            payload["auth_env"] = auth_env
        self.settings.save(payload)
        self.application = None
        if bootstrap:
            self.application = create_bootstrap_application(self.profile_root, self.lease)
            self.handler = handler_for_bootstrap(self.application)
        else:
            self.handler = handler_for_profile(
                self.profile_root,
                profile_lease=self.lease,
            )

    def close_lease(self):
        if not self._lease_closed:
            self.lease.close()
            self._lease_closed = True

    def close(self):
        if self.application is not None:
            self.application.close()
        self.close_lease()


@contextmanager
def _binding(profile_root, **kwargs):
    binding = _ProfileBinding(profile_root, **kwargs)
    try:
        yield binding
    finally:
        binding.close()


@contextmanager
def _loopback_server(handler_class):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_class)
    server.daemon_threads = False
    server.block_on_close = True
    server.market_terminal = MarketTerminal(
        wall_clock=lambda: datetime(2026, 10, 13, 10, 0, tzinfo=_SHANGHAI)
    )
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def _get_market_data(server, provider_id=HITHINK_FINANCE_PROVIDER_ID):
    url = (
        f"http://127.0.0.1:{server.server_port}/api/market-data"
        f"?symbol=600519.SH&interval=1d&limit=20&provider_id={provider_id}"
    )
    try:
        with urlopen(url, timeout=3) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def _response_body(symbol, interval, adjustment, end_ms):
    end_day = datetime.fromtimestamp(
        end_ms / 1000,
        timezone.utc,
    ).astimezone(_SHANGHAI).date()
    trade_day = end_day - timedelta(days=1)
    trade_midnight = datetime.combine(trade_day, time.min, tzinfo=_SHANGHAI)
    latest_time = datetime.combine(trade_day, time(15, 0), tzinfo=_SHANGHAI)
    document = {
        "code": 0,
        "message": "ok",
        "request_id": "stage18-controlled-request",
        "data": {
            "timestamp": int(latest_time.timestamp() * 1000),
            "thscode": symbol,
            "interval": interval,
            "adjust": adjustment,
            "item": [
                {
                    "date_ms": int(trade_midnight.timestamp() * 1000),
                    "open_price": 10,
                    "high_price": 12,
                    "low_price": 9,
                    "close_price": 11,
                    "volume": 100,
                    "turnover": 1100,
                }
            ],
        },
    }
    return json.dumps(document, separators=(",", ":")).encode("utf-8")


def _install_controlled_transport(monkeypatch, *, profile_keys=(), environment_key=None):
    observations = []
    profile_keys = tuple(profile_keys)
    original_init = HithinkTransport.__init__

    def transport(*, url, headers, timeout, max_bytes):
        parsed = urlsplit(url)
        query = parse_qs(parsed.query, strict_parsing=True)
        symbol = query["thscode"][0]
        interval = query["interval"][0]
        adjustment = query["adjust"][0]
        end_ms = int(query["end"][0])
        observations.append(
            {
                "scheme": parsed.scheme,
                "host": parsed.hostname,
                "path": parsed.path,
                "pinned_endpoint": (
                    parsed.scheme == "https"
                    and parsed.hostname == "fuyao.aicubes.cn"
                    and parsed.path == HISTORICAL_PRICE_PATH
                ),
                "header_names": sorted(headers),
                "profile_a_key_match": bool(profile_keys) and headers.get("X-api-key") == profile_keys[0],
                "profile_b_key_match": len(profile_keys) > 1 and headers.get("X-api-key") == profile_keys[1],
                "environment_key_match": (
                    environment_key is not None
                    and headers.get("X-api-key") == environment_key
                ),
                "request_echoes_match": {
                    "thscode": symbol == "600519.SH",
                    "interval": interval == "1d",
                    "adjust": adjustment == "none",
                },
            }
        )
        return HttpResponse(
            status=200,
            headers={"Content-Type": "application/json"},
            body=_response_body(symbol, interval, adjustment, end_ms),
        )

    def init_with_controlled_transport(self, *, api_key, clock, **kwargs):
        original_init(
            self,
            api_key=api_key,
            clock=clock,
            transport=transport,
            **kwargs,
        )

    monkeypatch.setattr(HithinkTransport, "__init__", init_with_controlled_transport)
    return observations


def _run_evidence_root():
    data_root = os.environ.get("AQ_NEXT_DATA_DIR")
    if not data_root:
        return None
    return Path(data_root).resolve().parent


def _write_positive_receipt(receipt):
    run_root = _run_evidence_root()
    if run_root is None:
        return
    path = run_root / "stage18-controlled-http-evidence.json"
    if path.exists():
        raise AssertionError("refusing to overwrite the controlled HTTP receipt")
    path.write_text(
        json.dumps(receipt, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def _record_negative_control(name, status, body, dispatch_count):
    run_root = _run_evidence_root()
    if run_root is None:
        return
    path = run_root / "stage18-negative-controls.jsonl"
    record = {
        "control": name,
        "http_status": status,
        "error_code": body.get("error"),
        "transport_dispatch_count": dispatch_count,
        "assertion_result": "PASS",
        "secret_material_exported": False,
    }
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")


def _profile_store_sha256(profile_root):
    store_path = Path(profile_root) / "data-sources.dpapi"
    return hashlib.sha256(store_path.read_bytes()).hexdigest()


def test_bootstrap_market_route_binds_two_hosts_to_their_own_protected_profiles(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(
        monkeypatch,
        profile_keys=(_KEY_A, _KEY_B),
        environment_key=_ENV_KEY,
    )
    monkeypatch.setenv("HITHINK_FINANCE_API_KEY", _ENV_KEY)
    with _binding(tmp_path / "profile-a", key=_KEY_A) as profile_a, _binding(
        tmp_path / "profile-b",
        key=_KEY_B,
    ) as profile_b:
        assert profile_a.profile_root != profile_b.profile_root
        assert profile_a.handler._aqn_bootstrap._profile_lease is profile_a.lease
        assert profile_b.handler._aqn_bootstrap._profile_lease is profile_b.lease
        before_a = _profile_store_sha256(profile_a.profile_root)
        before_b = _profile_store_sha256(profile_b.profile_root)
        with _loopback_server(profile_a.handler) as server_a, _loopback_server(
            profile_b.handler
        ) as server_b:
            status_a, body_a = _get_market_data(server_a)
            status_b, body_b = _get_market_data(server_b)
            assert status_a == 200
            assert status_b == 200
            assert body_a["data"]["provider"] == PROVIDER_ID
            assert body_b["data"]["provider"] == PROVIDER_ID
            for body in (body_a, body_b):
                assert body["data"]["display_only"] is True
                assert body["data"]["execution_evidence"] is False
                assert body["data"]["paper_data_eligible"] is False
                assert len(body["bars"]) == 1
                assert "key_ref" not in repr(body)
                assert _KEY_A not in repr(body)
                assert _KEY_B not in repr(body)
                assert _ENV_KEY not in repr(body)
            assert profile_a.application._paper_application is None
            assert profile_b.application._paper_application is None
            assert profile_a.handler._aqn_bootstrap.profile_dir == profile_a.profile_root
            assert profile_b.handler._aqn_bootstrap.profile_dir == profile_b.profile_root
            assert server_a.market_terminal._provider is None
            assert server_b.market_terminal._provider is None
            assert server_a.market_terminal._cache == {}
            assert server_b.market_terminal._cache == {}

        after_a = _profile_store_sha256(profile_a.profile_root)
        after_b = _profile_store_sha256(profile_b.profile_root)
        assert before_a == after_a
        assert before_b == after_b
        assert not list(profile_a.profile_root.glob("*ledger*"))
        assert not list(profile_b.profile_root.glob("*ledger*"))
        assert len(observations) == 2
        assert observations[0]["pinned_endpoint"] is True
        assert observations[1]["pinned_endpoint"] is True
        assert observations[0]["profile_a_key_match"] is True
        assert observations[0]["profile_b_key_match"] is False
        assert observations[1]["profile_a_key_match"] is False
        assert observations[1]["profile_b_key_match"] is True
        assert all(item["environment_key_match"] is False for item in observations)
        assert all(all(item["request_echoes_match"].values()) for item in observations)
        assert all(item["header_names"] == ["Accept", "User-Agent", "X-api-key"] for item in observations)

        _write_positive_receipt(
            {
                "schema": "AQN-STAGE18-CONTROLLED-HTTP/1",
                "evidence_class": "CONTROLLED/SYNTHETIC",
                "route": "GET /api/market-data",
                "loopback_only": True,
                "external_network_dispatch": False,
                "adapter_and_transport": "Original HiThink adapter and transport with test-controlled transport callable",
                "http_statuses": [status_a, status_b],
                "transport_dispatch_count": len(observations),
                "provider_endpoint_pinned": all(item["pinned_endpoint"] for item in observations),
                "request_echoes_match": all(
                    all(item["request_echoes_match"].values()) for item in observations
                ),
                "profile_routing": [
                    {
                        "host_label": "A",
                        "bound_to_its_bootstrap_profile": True,
                        "matched_its_protected_credential": observations[0]["profile_a_key_match"],
                        "matched_other_profile_credential": observations[0]["profile_b_key_match"],
                        "matched_environment_credential": observations[0]["environment_key_match"],
                        "source_store_unchanged": before_a == after_a,
                    },
                    {
                        "host_label": "B",
                        "bound_to_its_bootstrap_profile": True,
                        "matched_its_protected_credential": observations[1]["profile_b_key_match"],
                        "matched_other_profile_credential": observations[1]["profile_a_key_match"],
                        "matched_environment_credential": observations[1]["environment_key_match"],
                        "source_store_unchanged": before_b == after_b,
                    },
                ],
                "paper_data_eligible": False,
                "execution_evidence": False,
                "ledger_created": False,
                "secret_or_ciphertext_exported": False,
                "header_values_or_secret_hashes_exported": False,
                "raw_response_content_retained": False,
            }
        )


def test_bare_handler_rejects_hithink_without_a_profile_binding_owner(
    monkeypatch,
):
    observations = _install_controlled_transport(monkeypatch)
    with _loopback_server(Handler) as server:
        status, body = _get_market_data(server)

    assert status == 503
    assert body == {"error": "HITHINK_PROFILE_BINDING_REQUIRED"}
    assert observations == []
    _record_negative_control("missing-binding-owner", status, body, len(observations))


def test_wrong_profile_bound_to_existing_lease_is_rejected_before_dispatch(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(monkeypatch, profile_keys=(_KEY_A,))
    with _binding(tmp_path / "profile-a", key=_KEY_A) as profile:
        wrong_root = tmp_path / "profile-b"
        wrong_root.mkdir()
        profile.handler._aqn_bootstrap = None
        profile.handler._aqn_profile_root = wrong_root
        profile.handler._aqn_profile_lease = profile.lease
        with _loopback_server(profile.handler) as server:
            status, body = _get_market_data(server)

    assert status == 503
    assert body == {"error": "HITHINK_PROFILE_BINDING_MISMATCH"}
    assert observations == []
    _record_negative_control("wrong-profile", status, body, len(observations))


def test_stale_profile_lease_is_rejected_before_dispatch(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(monkeypatch, profile_keys=(_KEY_A,))
    with _binding(
        tmp_path / "profile-a",
        key=_KEY_A,
        bootstrap=False,
    ) as profile:
        profile.close_lease()
        with _loopback_server(profile.handler) as server:
            status, body = _get_market_data(server)

    # The existing profile-handler restore gate rejects a stale lease before
    # the market-data route executes; preserve that earlier fail-closed response.
    assert status == 409
    assert body == {
        "error": "PROFILE_RESTORE_MARKER_INVALID",
        "code": "PROFILE_RESTORE_MARKER_INVALID",
    }
    assert observations == []
    _record_negative_control("stale-profile-lease", status, body, len(observations))


def test_missing_protected_key_does_not_fall_back_to_environment(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(monkeypatch, environment_key=_ENV_KEY)
    with _binding(
        tmp_path / "profile-a",
        auth_env="HITHINK_FINANCE_API_KEY",
    ) as profile:
        monkeypatch.setenv("HITHINK_FINANCE_API_KEY", _ENV_KEY)
        with _loopback_server(profile.handler) as server:
            status, body = _get_market_data(server)

    assert status == 503
    assert body == {"error": "HITHINK_CREDENTIAL_REQUIRED"}
    assert observations == []
    assert _ENV_KEY not in repr(body)
    _record_negative_control("missing-protected-key-with-environment-present", status, body, len(observations))


def test_wrong_endpoint_is_rejected_before_transport_dispatch(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(monkeypatch, profile_keys=(_KEY_A,))
    with _binding(
        tmp_path / "profile-a",
        key=_KEY_A,
        base_url="https://example.invalid",
    ) as profile:
        with _loopback_server(profile.handler) as server:
            status, body = _get_market_data(server)

    assert status == 503
    assert body == {"error": "HITHINK_CONFIGURATION_UNSUPPORTED"}
    assert observations == []
    _record_negative_control("wrong-endpoint", status, body, len(observations))


def test_wrong_factory_provider_identity_is_rejected_before_fetch(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(monkeypatch, profile_keys=(_KEY_A,))

    class WrongProvider:
        provider_id = "NOT_HITHINK"

        def fetch_daily(self, *_args, **_kwargs):
            pytest.fail("a mismatched provider must not be called")

    monkeypatch.setattr(
        "aq_next.data.hithink_provider_factory.create_hithink_daily_provider",
        lambda *_args, **_kwargs: WrongProvider(),
    )
    with _binding(tmp_path / "profile-a", key=_KEY_A) as profile:
        with _loopback_server(profile.handler) as server:
            status, body = _get_market_data(server)

    assert status == 503
    assert body == {"error": "HITHINK_PROVIDER_ID_MISMATCH"}
    assert observations == []
    _record_negative_control("wrong-provider-identity", status, body, len(observations))


def test_key_rotation_is_read_per_request_and_revocation_blocks_old_cache(
    tmp_path,
    monkeypatch,
    controlled_secret_store,
):
    observations = _install_controlled_transport(
        monkeypatch,
        profile_keys=(_KEY_A, _KEY_B),
    )
    with _binding(tmp_path / "profile-a", key=_KEY_A) as profile:
        with _loopback_server(profile.handler) as server:
            first_status, first_body = _get_market_data(server)
            assert first_status == 200
            rotated = profile.settings.save(
                {"provider_id": PROVIDER_ID, "credentials": {"api_key": _KEY_B}}
            )
            assert rotated["credential_configured"]["api_key"] is True
            second_status, second_body = _get_market_data(server)
            assert second_status == 200
            revoked = profile.settings.save(
                {"provider_id": PROVIDER_ID, "clear_credentials": True}
            )
            assert revoked["credential_configured"]["api_key"] is False
            third_status, third_body = _get_market_data(server)
            assert third_status == 503
            assert server.market_terminal._cache == {}
            assert server.market_terminal._provider is None

    assert second_status == 200
    assert third_body == {"error": "HITHINK_CREDENTIAL_REQUIRED"}
    assert len(observations) == 2
    assert observations[0]["profile_a_key_match"] is True
    assert observations[0]["profile_b_key_match"] is False
    assert observations[1]["profile_a_key_match"] is False
    assert observations[1]["profile_b_key_match"] is True
    assert _KEY_A not in repr((first_body, second_body, third_body))
    assert _KEY_B not in repr((first_body, second_body, third_body))
    _record_negative_control(
        "revoked-key-does-not-serve-prior-display-cache",
        third_status,
        third_body,
        len(observations),
    )
