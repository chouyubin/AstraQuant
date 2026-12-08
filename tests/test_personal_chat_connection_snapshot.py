"""Exercise passive chat discovery through the shipped Workbench HTTP handler."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
import json
import socket
from threading import Event
from time import monotonic

from aq_next.providers import chat_connection_snapshot as snapshots
from aq_next.providers.openai_compatible import OpenAICompatibleProvider
from aq_next.providers.settings import LLMSettingsStore
from test_home_conversation_flow import _HttpFlow
from test_model_directory_listing import FakeLLMHandler, fake_llm_url
from test_paper_bootstrap import _bootstrap


@contextmanager
def _open_host(profile):
    with ExitStack() as stack:
        bootstrap, lease = _bootstrap(profile)
        stack.callback(lease.close)
        stack.callback(bootstrap.close)
        http = _HttpFlow(bootstrap, bootstrap=True)
        stack.callback(http.close)
        yield http, LLMSettingsStore(profile, profile_lease=lease)


def test_http_chat_options_stay_available_during_slow_check_and_isolate_connections(
    tmp_path, fake_llm_url, monkeypatch, record_property,
):
    profile = tmp_path / "profile"
    model = "same-model"
    second = "svc-" + "f" * 24
    remote = "svc-" + "a" * 24
    entered, release, recovered = Event(), Event(), Event()
    paths = []
    real_request = OpenAICompatibleProvider._request

    def local_request(provider, *args, **kwargs):
        assert provider.config.base_url.startswith(fake_llm_url)
        return real_request(provider, *args, **kwargs)

    def directory(handler):
        paths.append(handler.path)
        if handler.path.endswith("/second/models") and not recovered.is_set():
            return handler._reply(503, {})
        entered.set()
        assert release.wait(8)
        handler._reply(200, {"data": [{"id": model, "supported_reasoning_efforts": ["low", "high"]}]})

    monkeypatch.setattr(FakeLLMHandler, "do_GET", directory)
    monkeypatch.setattr(OpenAICompatibleProvider, "_request", local_request)

    def options(http, service="default"):
        before = len(paths)
        code, body = http.post("home_personal_chat_options", {"service_id": service})
        assert code == 200 and body["blocker"] is None
        assert [row["model"] for row in body["models"]] == [model] * 3
        rows = {row["service_id"]: row for row in body["models"]}
        assert {k: v["remote"] for k, v in rows.items()} == {"default": False, second: False, remote: True}
        assert len(paths) == before
        return rows

    def check(http, service, key):
        code, body = http.post("test_model_settings", {"command_key": key, "model": model, "service_id": service})
        assert code == 200
        return body["status"]

    with _open_host(profile) as (http, store):
        config = dict(provider_type="openai-compatible", deployment="USER_CONFIGURED_LOCAL",
                      base_url=fake_llm_url, quick_model=model, deep_model=model, enabled=True)
        store.save({**config, "max_retries": 0})
        store.save_named_chat_service(second, {**config, "base_url": fake_llm_url + "/second",
                                               "display_name": "Second"}, create=True)
        store.save_named_chat_service(remote, {**config, "base_url": "https://example.invalid/v1",
                                              "deployment": "USER_CONFIGURED_REMOTE", "display_name": "Remote",
                                              "api_key": "fixture-only"}, create=True)
        cold = options(http)
        assert paths == []
        assert all(row["connection_status"] == row["connection_freshness"] == "UNVERIFIED"
                   and row["connection_checked_at"] is None for row in cold.values())
        assert options(http, remote)[remote]["reasoning_levels"] == []
        with ThreadPoolExecutor(1) as pool:
            checking = pool.submit(check, http, "default", "check-slow")
            try:
                assert entered.wait(5)
                start = monotonic()
                assert options(http) == cold
                elapsed = monotonic() - start
                assert not checking.done() and paths == ["/v1/models"]
            finally:
                release.set()
            assert checking.result(5) == "CONNECTED"

        after = options(http)
        assert after["default"]["connection_status"] == "CONNECTED"
        assert after["default"]["connection_freshness"] == "RECENT"
        assert after["default"]["reasoning_levels"] == ["low", "high"]
        stamp = datetime.fromisoformat(after["default"]["connection_checked_at"])
        assert after[second]["connection_status"] == "UNVERIFIED"
        assert check(http, second, "check-offline") == "UNREACHABLE"
        offline = options(http, second)
        assert offline[second]["connection_status"] == "UNREACHABLE"
        assert offline["default"]["connection_checked_at"] == stamp.isoformat()
        retries = store.named_chat_service(second)[0].max_retries
        assert paths == ["/v1/models"] + ["/v1/second/models"] * (retries + 1)

    before_reopen = list(paths)
    with _open_host(profile) as (http, store):
        assert options(http, second) == offline
        assert paths == before_reopen
        recovered.set()
        assert check(http, second, "check-recovered") == "CONNECTED"
        online = options(http, second)
        assert online[second]["connection_status"] == "CONNECTED"
        assert online[second]["connection_checked_at"] > offline[second]["connection_checked_at"]
        assert online["default"]["connection_checked_at"] == stamp.isoformat()

        class Later(datetime):
            @classmethod
            def now(cls, tz=None):
                return (stamp + timedelta(minutes=10)).astimezone(tz or timezone.utc)

        monkeypatch.setattr(snapshots, "datetime", Later)
        stale = options(http)
        assert all(stale[k]["connection_freshness"] == "STALE" for k in ("default", second))
        assert stale["default"]["reasoning_effort_status"] == "UNKNOWN"
        assert stale["default"]["connection_checked_at"] == stamp.isoformat()
        store.save_named_chat_service(second, {"base_url": fake_llm_url + "/replacement"}, create=False)
        changed = options(http)
        assert changed[second]["connection_status"] == "UNVERIFIED"
        assert changed["default"]["connection_status"] == "CONNECTED"
        assert paths == before_reopen + ["/v1/second/models"]

    receipt = {"slow_check_enum_seconds": round(elapsed, 3), "passive_provider_requests": 0,
                      "explicit_probe_paths": paths, "cold_default": cold["default"],
                      "checked_default": after["default"], "offline_second": offline[second],
                      "reopened_same": True, "recovered_second": online[second],
                      "stale_default": stale["default"], "changed_second": changed[second]}
    record_property("http_receipt", json.dumps(receipt))


def test_http_offline_loopback_option_stays_selectable(tmp_path, monkeypatch, record_property):
    # Reserve a dedicated loopback port without listening on it.
    with socket.socket() as inactive, _open_host(tmp_path / "profile") as (http, store):
        inactive.bind(("127.0.0.1", 0))
        endpoint = f"http://127.0.0.1:{inactive.getsockname()[1]}/v1"
        store.save(dict(provider_type="openai-compatible", deployment="USER_CONFIGURED_LOCAL",
                        base_url=endpoint, quick_model="offline-local", deep_model="offline-local",
                        enabled=True, max_retries=0))
        status, checked = http.post("test_model_settings", {"command_key": "offline", "model": "offline-local"})
        assert status == 200 and checked["status"] == "UNREACHABLE"

        def unexpected_request(*args, **kwargs):
            raise AssertionError("Passive enumeration contacted the offline endpoint")

        monkeypatch.setattr(OpenAICompatibleProvider, "_request", unexpected_request)
        start = monotonic()
        status, body = http.post("home_personal_chat_options", {})
        elapsed = monotonic() - start
        assert status == 200 and body["blocker"] is None
        row, = body["models"]
        assert (row["model"], row["remote"], row["connection_status"], row["connection_freshness"]) == (
            "offline-local", False, "UNREACHABLE", "RECENT",
        )
        record_property("http_receipt", json.dumps({"explicit_check": checked, "http_status": status,
                                                    "elapsed_seconds": round(elapsed, 3), "response": body}))
