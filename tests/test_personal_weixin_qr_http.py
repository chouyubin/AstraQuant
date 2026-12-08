import json
import os
from pathlib import Path
import secrets

from aq_next import personal_weixin_login
from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.workbench import Workbench
from test_personal_weixin import http_sandbox, post


class FakeQrLogin:
    def __init__(self, *, prepare=None, on_connected=None):
        self.prepare = prepare
        self.on_connected = on_connected
        self.closed = False
        self.session_id = secrets.token_urlsafe(24)
        self.state = "IDLE"
        self.codes = []

    def start(self):
        self.state = "WAITING_SCAN"
        return self.status()

    def status(self):
        return {"state": self.state, "session_id": self.session_id}

    def verify(self, session_id, code):
        assert session_id == self.session_id
        self.codes.append(code)
        return self.status()

    def cancel(self, session_id):
        assert session_id == self.session_id
        self.state = "CANCELLED"
        return self.status()

    def close(self, timeout=5):
        self.closed = True
        return True


def test_desktop_weixin_qr_routes_authorization_revocation_and_reopen(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    prefix = "/api/personal-weixin/"
    account = "first-account"
    runners = []

    def factory(**kwargs):
        login = FakeQrLogin(**kwargs)
        runners.append(login)
        return login

    monkeypatch.setattr(personal_weixin_login, "WeixinQrLogin", factory)
    monkeypatch.setattr(Workbench, "_local_sandbox_store", lambda self: LocalSandboxStore(self.root, account))

    with http_sandbox(profile) as (_workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}

        def manage(action, body=None, **headers):
            return post(base, prefix + action, body, **{**admin, **headers})

        assert post(base, prefix + "qr-start", Authorization="Bearer unused")[0] == 403
        assert manage("qr-start", Origin="http://example.invalid") == (403, {"error": "ORIGIN_REJECTED"})
        assert manage("qr-start", Host="example.invalid") == (403, {"error": "HOST_REJECTED"})
        assert manage("qr-status")[1]["error"] == "PERSONAL_WEIXIN_DISABLED"
        assert not runners

        enabled = manage("enable", {"notifications_enabled": False})[1]
        assert enabled["enabled"] and not enabled["bound"]
        assert manage("qr-status") == (200, {"state": "IDLE", "session_id": None})
        status, started = manage("qr-start")
        assert status == 200 and started["state"] == "WAITING_SCAN"
        assert manage("qr-start") == (200, started)
        assert len(runners) == 1
        session = {"session_id": started["session_id"]}
        assert manage("qr-verify", {**session, "code": "abc"})[0] == 400
        assert manage("qr-verify", {**session, "code": "01234", "account_id": account})[0] == 400
        assert manage("qr-verify", {**session, "code": "01234"}) == (200, started)
        assert runners[0].codes == ["01234"]
        assert manage("qr-cancel", session)[1]["state"] == "CANCELLED"
        assert manage("status")[1]["bound"] is False
        assert not (profile / "local-sandbox-paper").exists()

        account = "second-account"
        assert manage("qr-start")[1]["error"] == "PERSONAL_WEIXIN_SANDBOX_ACCOUNT_CHANGED"
        assert runners[0].closed
        assert manage("enable", {"notifications_enabled": False})[1]["enabled"]
        assert manage("qr-start")[1]["session_id"] != started["session_id"]
        assert manage("disable")[1]["enabled"] is False
        assert runners[1].closed
        assert manage("qr-status")[1]["error"] == "PERSONAL_WEIXIN_DISABLED"
        assert manage("enable", {"notifications_enabled": False})[0] == 200
        assert manage("qr-start")[0] == 200

    assert runners[2].closed
    with http_sandbox(profile) as (_workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        assert post(base, prefix + "qr-status", **admin) == (200, {"state": "IDLE", "session_id": None})
        status, body = post(base, prefix + "qr-cancel", {"session_id": runners[2].session_id}, **admin)
        assert (status, body["error"]) == (409, "PERSONAL_WEIXIN_QR_SESSION_NOT_FOUND")
        assert len(runners) == 3


def test_weixin_qr_bootstrap_service_belongs_to_desktop_http_server(tmp_path, monkeypatch):
    from http.server import ThreadingHTTPServer
    from threading import Thread

    from aq_next.desktop import start_host_exit_backend
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_bootstrap

    profile = tmp_path / "bootstrap"
    profile.mkdir()
    login = FakeQrLogin()
    original_close = login.close
    worker_drained = False

    def close_login(timeout=5):
        original_close(timeout)
        return worker_drained

    monkeypatch.setattr(login, "close", close_login)
    monkeypatch.setattr(personal_weixin_login, "WeixinQrLogin", lambda **_kwargs: login)
    prefix = "/api/personal-weixin/"
    with ProfileLease.acquire(profile) as lease:
        bootstrap = create_bootstrap_application(profile, lease)
        generation_started = False
        try:
            handler = handler_for_bootstrap(bootstrap)
            with ThreadingHTTPServer(("127.0.0.1", 0), handler) as browser_server:
                thread = Thread(target=browser_server.serve_forever)
                thread.start()
                try:
                    base = f"http://127.0.0.1:{browser_server.server_address[1]}"
                    csrf = handler.csrf_token.fget(None)
                    assert post(base, prefix + "qr-start", **{"X-AQN-CSRF": csrf}) == (
                        503, {"error": "PERSONAL_WEIXIN_UNAVAILABLE"},
                    )
                    assert login.state == "IDLE"
                finally:
                    browser_server.shutdown()
                    thread.join(timeout=5)

            backend, owner = start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
            try:
                csrf = backend.server.RequestHandlerClass.csrf_token.fget(None)
                admin = {"X-AQN-CSRF": csrf}
                assert post(backend.url, prefix + "qr-start", **admin)[1]["state"] == "WAITING_SCAN"
                assert post(backend.url, prefix + "status", **admin)[1]["enabled"]
                service = backend.server.RequestHandlerClass._aqn_personal_weixin
                workbench = bootstrap_workbench_for(bootstrap)._workbench_for_current_state()
                assert service is not workbench.personal_weixin
                attempt = owner.request_host_exit(timeout_seconds=5)
                generation_started = bool((attempt.get("bootstrap") or {}).get("generation"))
                assert attempt["reason_code"] == "PAPER_HOST_WEIXIN_DRAIN_BUSY"
                assert login.closed
                lease.assert_owner()
                worker_drained = True
                resumed = owner.retry_host_exit(close_id=attempt["close_id"], timeout_seconds=5)
                assert resumed["state"] == "READY_FOR_HOST_EXIT"
                assert post(backend.url, "/api/host-exit/confirm", {
                    "close_id": attempt["close_id"], "timeout_seconds": 5,
                }, **admin)[0] == 202
                backend.thread.join(timeout=5)
                assert not backend.thread.is_alive()
                owner._http_worker.join(timeout=5)
                assert owner.host_exit_status()["state"] == "CLOSED"
            finally:
                worker_drained = True
                backend.server.shutdown()
                backend.thread.join(timeout=5)
                backend.server.server_close()
            assert login.closed
        finally:
            if not generation_started:
                bootstrap.close()


def test_private_runtime_one_click_binding_and_cold_gateway(tmp_path, monkeypatch):
    from threading import Event, Thread

    from aq_next import personal_weixin_gateway, personal_weixin_install

    profile = tmp_path / "managed"
    prefix = "/api/personal-weixin/"
    runners = []
    gateways = []
    installer_roots = []
    pause_start = Event()
    waiting_for_gateway = Event()
    gateway_released = Event()
    sender = "fixture-user@im.wechat"
    account_id = "fixture-im-bot"

    class Gateway:
        def __init__(self, *, prepare):
            self.prepare = prepare
            self.started = False
            self.closed = False
            gateways.append(self)

        def ensure_running(self):
            self.started = True

        def wait_ready(self, *, timeout):
            assert timeout >= 90
            if pause_start.is_set():
                waiting_for_gateway.set()
                gateway_released.wait(timeout=5)
            return self.started and not self.closed

        def status(self):
            return {"state": "READY" if self.started else "IDLE"}

        def close(self, timeout=5):
            self.closed = True
            if pause_start.is_set():
                gateway_released.set()
            return True

    def create_login(**kwargs):
        login = FakeQrLogin(**kwargs)
        runners.append(login)
        return login

    def ensure_tools(cache_root, cancel):
        assert not cancel.is_set()
        installer_roots.append(cache_root)
        return cache_root / "node" / "node.exe", cache_root / "openclaw" / "openclaw.mjs", cache_root / "weixin"

    monkeypatch.setenv("OPENCLAW_HOME", str(tmp_path / "unmanaged"))
    monkeypatch.setenv("OPENCLAW_GATEWAY_PORT", "1")
    monkeypatch.setenv("NODE_OPTIONS", "--fixture-global-option")
    monkeypatch.setenv("OPENAI_API_KEY", "fixture-global-provider-key")
    monkeypatch.setattr(personal_weixin_login, "WeixinQrLogin", create_login)
    monkeypatch.setattr(personal_weixin_gateway, "WeixinGateway", Gateway)
    monkeypatch.setattr(personal_weixin_install, "ensure_weixin_tools", ensure_tools)

    with http_sandbox(profile) as (_workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        assert post(base, prefix + "qr-start", **admin)[0] == 200
        assert not installer_roots
        assert not gateways[0].started
        runner, = runners
        command, env = runner.prepare(Event())
        state_dir = Path(env["OPENCLAW_STATE_DIR"])
        assert profile in state_dir.parents
        assert installer_roots == [profile / "personal-weixin" / "runtime-tools"]
        assert Path(command[0]).parent == Path(env["PATH"].split(os.pathsep)[0])
        assert "NODE_OPTIONS" not in env and "OPENAI_API_KEY" not in env
        config_path = Path(env["OPENCLAW_CONFIG_PATH"])
        config = json.loads(config_path.read_text())
        assert config["gateway"]["bind"] == "loopback"
        assert config["gateway"]["port"] == int(env["OPENCLAW_GATEWAY_PORT"]) > 1
        assert config["gateway"]["auth"]["mode"] == "token"
        assert config["plugins"]["allow"] == ["openclaw-weixin", "quantvista-weixin"]
        connector = Path(config["plugins"]["load"]["paths"][1])
        assert sorted(path.name for path in connector.iterdir()) == [
            "README.txt", "index.js", "openclaw.plugin.json", "package.json",
        ]

        # OpenClaw's login command atomically replaces its private config.
        updated_config = config_path.with_name("openclaw.test-next.json")
        updated_config.write_text(json.dumps({**config, "meta": {"lastTouchedVersion": "2026.12.3"}}))
        os.replace(updated_config, config_path)
        assert gateways[0].prepare(Event()) == (command, env)
        assert json.loads(config_path.read_text())["meta"]["lastTouchedVersion"] == "2026.12.3"
        assert len(installer_roots) == 1

        # Reproduce the authenticated receipt Tencent 2.4.10 writes after scan.
        weixin = state_dir / "openclaw-weixin"
        accounts = weixin / "accounts"
        accounts.mkdir(parents=True)
        (weixin / "accounts.json").write_text(json.dumps([account_id]), encoding="utf-8")
        credential = accounts / f"{account_id}.json"
        record = {"token": "fixture-private-token", "userId": sender, "savedAt": "2026-12-05T01:02:03.456Z"}
        credential.write_text(json.dumps(record), encoding="utf-8")
        runner.state = "SCANNED"
        assert runner.on_connected()
        runner.state = "CONNECTED"
        status, result = post(base, prefix + "qr-status", **admin)
        assert status == 200 and result["bound"] and result["enabled"]
        assert "pairing_code" not in result and "fixture-private-token" not in json.dumps(result)
        assert gateways[0].started
        connection = json.loads(Path(result["connection_file"]).read_text())
        status, result = post(base, prefix + "bridge/message", {
            "account_id": account_id, "sender_id": "other-person@im.wechat",
            "message_id": "wrong-recipient", "text": "/qv 帮我买入",
        }, Authorization=f"Bearer {connection['token']}")
        assert (status, result["error"]) == (403, "PERSONAL_WEIXIN_SENDER_REJECTED")
    assert gateways[0].closed and runners[0].closed

    with http_sandbox(profile) as (_workbench, base, csrf):
        assert len(gateways) == 2 and gateways[1].started
        admin = {"X-AQN-CSRF": csrf}
        assert post(base, prefix + "status", **admin)[1]["bound"]
        assert post(base, prefix + "disable", **admin)[1]["enabled"] is False
        assert gateways[1].closed
        # A pre-existing receipt cannot auto-bind a freshly enabled connection.
        assert post(base, prefix + "qr-start", **admin)[0] == 200
        runner = runners[1]
        runner.prepare(Event())
        runner.state = "SCANNED"
        assert runner.on_connected()
        runner.state = "CONNECTED"
        fallback = post(base, prefix + "qr-status", **admin)[1]
        assert not fallback["bound"] and len(fallback["pairing_code"]) == 8

        assert post(base, prefix + "disable", **admin)[1]["enabled"] is False
        assert post(base, prefix + "qr-start", **admin)[0] == 200
        runner = runners[2]
        runner.prepare(Event())
        record["savedAt"] = "2026-12-05T01:02:04.456Z"
        replacement = credential.with_name("credential.test-next.json")
        replacement.write_text(json.dumps(record), encoding="utf-8")
        os.replace(replacement, credential)
        index = weixin / "accounts.json"
        next_index = weixin / "accounts.test-next.json"
        next_index.write_text(json.dumps([account_id]), encoding="utf-8")
        os.replace(next_index, index)
        runner.state = "SCANNED"
        pause_start.set()
        connection_results = []
        callback = Thread(target=lambda: connection_results.append(runner.on_connected()))
        callback.start()
        try:
            assert waiting_for_gateway.wait(timeout=5)
            status, cancelled = post(base, prefix + "qr-cancel", {"session_id": runner.session_id}, **admin)
            assert status == 200 and cancelled["state"] == "CANCELLED"
        finally:
            gateway_released.set()
            callback.join(timeout=5)
        assert connection_results == [False]
        assert post(base, prefix + "status", **admin)[1]["bound"] is False
