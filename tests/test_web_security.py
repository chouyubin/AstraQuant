from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from pathlib import Path
import hashlib
import json
import pytest


def _profile_tree(root, *, lease_paths=()):
    active_lease_paths = {Path(path).absolute() for path in lease_paths}
    entries = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if path.absolute() in active_lease_paths:
            entries.append((relative, "lease-marker", None))
        elif path.is_dir():
            entries.append((relative, "directory", None))
        else:
            entries.append((relative, "file", hashlib.sha256(path.read_bytes()).hexdigest()))
    return tuple(entries)


def test_cross_site_posts_dns_rebinding_and_invalid_json_are_rejected(tmp_path, monkeypatch):
    import aq_next.web as web
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.service import AstraQuantNextService
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    monkeypatch.setattr(
        web, "SERVICE", AstraQuantNextService(profile, profile_lease=lease)
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), web.Handler)
    thread = Thread(target=server.serve_forever, daemon=True); thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    def denied(headers, code, body=b'{}', path='/api/llm/config'):
        with pytest.raises(HTTPError) as failure:
            urlopen(Request(root + path, data=body, headers=headers), timeout=2)
        assert failure.value.code == code
    try:
        denied({"Content-Type": "application/json"}, 403)
        denied({"Content-Type": "application/json", "X-AQN-CSRF": web._CSRF_TOKEN, "Origin": "https://attacker.example"}, 403)
        denied({"Content-Type": "application/json", "X-AQN-CSRF": web._CSRF_TOKEN, "Host": "attacker.example"}, 403)
        denied({"Content-Type": "application/json", "X-AQN-CSRF": web._CSRF_TOKEN}, 400, b'[')
        denied({"Content-Type": "text/plain", "X-AQN-CSRF": web._CSRF_TOKEN}, 415)
        # The retired offline entry now redirects to the same protected desktop.
        for entry in ("/", "/?mode=offline"):
            with urlopen(root + entry, timeout=2) as response:
                assert response.geturl() == root + "/app/?mode=paper"
                policy = response.headers["Content-Security-Policy"]
                assert "connect-src 'self'" in policy and "frame-ancestors 'none'" in policy
                assert "script-src 'self'" in policy and "base-uri 'none'" in policy
        assert web.SERVICE.llm_settings.config().provider_type == "offline-demo"
    finally:
        server.shutdown(); server.server_close(); thread.join()
        lease.close()


def test_account_configuration_post_uses_codec_bound_without_widening_other_routes(monkeypatch):
    import aq_next.web as web
    from aq_next.paper_account_config import MAX_BYTES

    class CaptureWorkbench:
        def __init__(self):
            self.actions = []

        def execute(self, action, payload):
            self.actions.append(action)
            return {"action": action, "configuration_type": type(payload.get("configuration")).__name__}

    captured = CaptureWorkbench()
    monkeypatch.setattr(web, "WORKBENCH", captured)
    server = ThreadingHTTPServer(("127.0.0.1", 0), web.Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    headers = {
        "Content-Type": "application/json",
        "X-AQN-CSRF": web._CSRF_TOKEN,
    }

    def post(path, payload):
        request = Request(
            root + path,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
        )
        try:
            return urlopen(request, timeout=10)
        except HTTPError as exc:
            return exc

    try:
        # Larger than the ordinary request cap, but inside the account codec
        # body limit plus the fixed outer command/configuration envelope.
        accepted = post(
            "/api/workbench/configure_account",
            {"command_key": "large-config", "configuration": {"payload": "x" * 600_000}},
        )
        assert accepted.code == 200
        assert json.load(accepted) == {
            "action": "configure_account", "configuration_type": "dict"
        }
        assert captured.actions == ["configure_account"]

        # A non-configuration Workbench POST retains the ordinary 500 KiB cap.
        rejected = post("/api/workbench/research", {"payload": "x" * 600_000})
        assert rejected.code == 413
        assert rejected.headers.get("Connection") == "close"
        assert json.load(rejected)["error"] == "REQUEST_SIZE_INVALID"
        assert captured.actions == ["configure_account"]

        # The configuration endpoint is still bounded: a configuration object
        # already beyond its own codec limit cannot use the HTTP envelope room.
        rejected_config = post(
            "/api/workbench/configure_account",
            {"command_key": "too-large", "configuration": {"payload": "x" * (MAX_BYTES + 4_097)}},
        )
        assert rejected_config.code == 413
        assert rejected_config.headers.get("Connection") == "close"
        assert json.load(rejected_config)["error"] == "REQUEST_SIZE_INVALID"
        assert captured.actions == ["configure_account"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_no_console_packaged_host_can_serve_health_and_workbench(tmp_path, monkeypatch):
    import aq_next.web as web
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.workbench import Workbench
    profile = tmp_path / "unused"
    lease = ProfileLease.acquire(profile)
    bench = Workbench(profile, profile_lease=lease)
    assert lease.lock_path.is_file()
    baseline = _profile_tree(profile, lease_paths=(lease.lock_path,))
    monkeypatch.setattr(web, "WORKBENCH", bench)
    server = ThreadingHTTPServer(("127.0.0.1", 0), web.Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with monkeypatch.context() as patch:
            patch.setattr(web.sys, "stderr", None)
            for path in ("/health", "/", "/workbench.js", "/api/workbench"):
                with urlopen(f"http://127.0.0.1:{server.server_port}{path}", timeout=2) as response:
                    assert response.status == 200
                    assert response.read()
        assert lease.lock_path.is_file()
        assert _profile_tree(profile, lease_paths=(lease.lock_path,)) == baseline
    finally:
        server.shutdown(); server.server_close(); thread.join()
        lease.close()


def test_profile_handler_binds_resources_to_explicit_root_not_later_environment(tmp_path, monkeypatch):
    import aq_next.web as web

    from aq_next.persistence.profile_lease import ProfileLease

    explicit = tmp_path / "explicit-profile"
    decoy = tmp_path / "changed-environment"
    lease = ProfileLease.acquire(explicit)
    handler = web.handler_for_profile(explicit, profile_lease=lease)
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(decoy))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        root = f"http://127.0.0.1:{server.server_port}"
        with urlopen(root + "/api/workbench", timeout=2) as response:
            assert response.status == 200
        with urlopen(root + "/app.js", timeout=2) as response:
            first_line = response.read().decode("utf-8").splitlines()[0]
        token = json.loads(first_line.split("=", 1)[1].removesuffix(";"))
        payload = json.dumps({
            "display_name": "Explicit Root",
            "kind": "rest-api",
            "base_url": "http://127.0.0.1:9998",
            "capabilities": [],
        }).encode("utf-8")
        request = Request(
            root + "/api/providers",
            data=payload,
            headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        )
        with urlopen(request, timeout=2) as response:
            assert response.status == 201
        assert (explicit / "providers.json").is_file()
        assert not decoy.exists()
    finally:
        server.shutdown(); server.server_close(); thread.join()
        lease.close()


@pytest.mark.parametrize(
    ("marker_raw", "expected_code"),
    [
        (
            b'{"schema_id":"AQN-PROFILE-RESTORE-PENDING/1",'
            b'"state":"RESTORE_PENDING","runtime_state":"STOPPED",'
            b'"activation_authorized":false,"source_manifest_sha256":"'
            + b"a" * 64 + b'"}',
            "PROFILE_RESTORE_PENDING",
        ),
        (b"{}", "PROFILE_RESTORE_MARKER_INVALID"),
    ],
)
def test_direct_profile_handler_blocks_pending_and_invalid_restore_markers(
    tmp_path, marker_raw, expected_code,
):
    import aq_next.web as web

    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "direct-profile"
    lease = ProfileLease.acquire(profile)
    (profile / "restore_pending.json").write_bytes(marker_raw)
    handler = web.handler_for_profile(profile, profile_lease=lease)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        root = f"http://127.0.0.1:{server.server_port}"
        with urlopen(root + "/health", timeout=2) as response:
            assert response.status == 200
        with pytest.raises(HTTPError) as rejected:
            urlopen(root + "/api/providers", timeout=2)
        assert rejected.value.code == 409
        assert json.load(rejected.value) == {
            "error": expected_code,
            "code": expected_code,
        }
    finally:
        server.shutdown(); server.server_close(); thread.join()
        lease.close()


def test_profile_bound_http_restore_routes_defer_safety_actions_to_original_owners(
    tmp_path,
):
    import aq_next.web as web
    from test_paper_application_manual_preview import (
        INSTRUMENT,
        _confirm_request,
        _create_paper_default_application,
        _paper_preview_request,
    )

    app, profile, lease, _clock = _create_paper_default_application(
        tmp_path / "profile-bound-restore-http"
    )
    handler = web.handler_for_profile(
        profile, application=app, profile_lease=lease,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def post_json(root, token, path, payload):
        request = Request(
            root + path,
            data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "X-AQN-CSRF": token,
            },
        )
        try:
            with urlopen(request, timeout=10) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except HTTPError as error:
            return error.code, json.loads(error.read().decode("utf-8"))

    try:
        root = f"http://127.0.0.1:{server.server_port}"
        with urlopen(root + "/app.js", timeout=2) as response:
            first_line = response.read().decode("utf-8").splitlines()[0]
        token = json.loads(first_line.split("=", 1)[1].removesuffix(";"))

        seed_request = _paper_preview_request(
            app,
            "http-restore-seed",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
            phase_id="CONTINUOUS",
        )
        seed_preview = dict(app.preview_manual_order(request=seed_request))
        assert seed_preview["status"] == "PREVIEW_READY", seed_preview
        seeded = dict(app.confirm_manual_order_preview(
            request=_confirm_request(seed_preview, seed_request["command_key"]),
        ))
        assert seeded["status"] == "ACCEPTED", seeded
        order_id = seeded["operation_receipt"]["order_id"]

        cancel_request = _paper_preview_request(
            app, "http-restore-cancel", "CANCEL", order_id=order_id,
        )
        cancel_preview = dict(app.preview_manual_order(request=cancel_request))
        cancel_confirmation = _confirm_request(
            cancel_preview, cancel_request["command_key"],
        )
        submit_request = _paper_preview_request(
            app,
            "http-restore-new-submit",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
            phase_id="CONTINUOUS",
        )
        replace_request = _paper_preview_request(
            app,
            "http-restore-new-replace",
            "REPLACE",
            order_id=order_id,
            quantity=100,
            limit_price="9.10",
        )
        replace_preview = dict(app.preview_manual_order(request=replace_request))
        assert replace_preview["status"] == "PREVIEW_READY", replace_preview
        replace_confirmation = _confirm_request(
            replace_preview,
            replace_request["command_key"],
        )

        before_invalid = app._runtime._ledger.snapshot()
        (profile / "restore_pending.json").write_bytes(b"{}")
        invalid_status, invalid_cancel = post_json(
            root, token, "/api/workbench/manual_order/confirm",
            cancel_confirmation,
        )
        assert invalid_status in {200, 409, 422}
        assert invalid_cancel.get("status") == "REJECTED", invalid_cancel
        assert invalid_cancel.get("error_code") == "PROFILE_RESTORE_MARKER_INVALID"
        assert app._runtime._ledger.snapshot() == before_invalid

        (profile / "restore_pending.json").write_bytes(
            b'{"schema_id":"AQN-PROFILE-RESTORE-PENDING/1",'
            b'"state":"RESTORE_PENDING","runtime_state":"STOPPED",'
            b'"activation_authorized":false,"source_manifest_sha256":"'
            + b"a" * 64 + b'"}'
        )
        before_pending_actions = app._runtime._ledger.snapshot()

        forged_cancel = {
            **cancel_confirmation,
            "action": "CANCEL",
            "preview_id": "not-owner-issued",
            "preview_digest": "0" * 64,
        }
        _forged_status, forged_result = post_json(
            root, token, "/api/workbench/manual_order/confirm", forged_cancel,
        )
        assert forged_result.get("status") != "CANCELLED", forged_result

        submit_status, blocked_submit = post_json(
            root, token, "/api/workbench/manual_order/preview", submit_request,
        )
        assert submit_status == 409
        assert blocked_submit.get("code") == "PROFILE_RESTORE_PENDING"
        _replace_status, blocked_replace = post_json(
            root, token, "/api/workbench/manual_order/confirm",
            replace_confirmation,
        )
        assert blocked_replace.get("status") == "REJECTED", blocked_replace
        assert blocked_replace.get("error_code") == "PROFILE_RESTORE_PENDING"
        assert app._runtime._ledger.snapshot() == before_pending_actions

        cancel_status, cancelled = post_json(
            root, token, "/api/workbench/manual_order/confirm",
            cancel_confirmation,
        )
        assert cancel_status == 200 and cancelled.get("status") == "CANCELLED", cancelled
        replay_status, replayed_cancel = post_json(
            root, token, "/api/workbench/manual_order/confirm",
            cancel_confirmation,
        )
        assert replay_status == cancel_status and replayed_cancel == cancelled

        for action in ("pause", "stop"):
            command = {"command_key": f"http-restore-{action}"}
            first_status, first_result = post_json(
                root, token, f"/api/workbench/{action}", command,
            )
            replay_status, replay_result = post_json(
                root, token, f"/api/workbench/{action}", command,
            )
            assert first_status == 200, first_result
            assert replay_status == first_status and replay_result == first_result

        resume_status, resume_result = post_json(
            root, token, "/api/workbench/resume",
            {"command_key": "http-restore-resume"},
        )
        assert resume_status == 409
        assert resume_result["code"] == "PROFILE_RESTORE_PENDING"
        config_status, config_result = post_json(
            root, token, "/api/providers", {"display_name": "blocked"},
        )
        assert config_status == 409
        assert config_result["code"] == "PROFILE_RESTORE_PENDING"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
        app.close()
        lease.close()


@pytest.mark.parametrize(("failure_kind", "expected_status", "code"), [
    ("business", 409, "SANDBOX_NOT_ENABLED"),
    ("validation", 400, "SANDBOX_CHAT_MESSAGE_INVALID"),
    ("unexpected", 503, "SANDBOX_CHAT_STREAM_FAILED"),
    ("success", 200, None),
])
def test_sandbox_stream_and_post_share_safe_terminal_contract(monkeypatch, failure_kind, expected_status, code):
    from aq_next import web
    from aq_next.local_sandbox_paper import LocalSandboxError
    from aq_next.desktop import start_backend

    calls = []
    payload = {"thread_id": "thread-fixture", "command_key": "command-fixture", "message": "查询持仓"}
    success = {"thread_id": payload["thread_id"], "command_key": payload["command_key"],
               "kind": "STATUS", "summary": "隔离结果"}
    marker = r"C:\Users\private\model key=fixture"

    class Controlled:
        def execute(self, action, body):
            assert action == "local_sandbox_dispatch" and body == payload
            calls.append(action)
            if failure_kind == "business":
                raise LocalSandboxError(code, marker)
            if failure_kind == "validation":
                raise ValueError(code)
            if failure_kind == "unexpected":
                raise RuntimeError(marker)
            return success

    monkeypatch.setattr(web, "WORKBENCH", Controlled())
    backend = start_backend(handler=web.Handler)
    try:
        def post(path):
            try:
                return urlopen(Request(backend.url.rstrip("/") + path, data=json.dumps(payload).encode(), headers={
                    "Content-Type": "application/json", "X-AQN-CSRF": web._CSRF_TOKEN,
                }), timeout=4)
            except HTTPError as error:
                return error

        with post("/api/local-sandbox/chat/dispatch") as response:
            assert response.status == expected_status
            body = json.load(response)
        with post("/api/local-sandbox/chat/stream") as response:
            assert response.status == 200 and response.headers["Content-Type"].startswith("text/event-stream")
            frames = [json.loads(line.removeprefix("data: ")) for line in response.read().decode().splitlines()
                      if line.startswith("data: ")]
        [final] = [frame for frame in frames if frame["type"] == "final"]
        assert final["result"] == body
        if code:
            assert body == {"error_code": code, "error": code, "code": code}
            assert marker not in repr(frames)
        else:
            assert body == success
        assert calls == ["local_sandbox_dispatch"] * 2
    finally:
        backend.close()
