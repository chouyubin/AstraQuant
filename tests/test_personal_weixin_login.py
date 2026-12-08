from __future__ import annotations

import base64
from pathlib import Path
import subprocess
import sys
import textwrap
import time

import pytest

from aq_next import personal_weixin_login as login


def _fixture_command(monkeypatch, script):
    command = [sys.executable, "-I", "-u", "-X", "utf8", "-c", textwrap.dedent(script)]
    monkeypatch.setattr(login, "_openclaw_command", lambda: command)


def _wait(service, state):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        snapshot = service.status()
        if snapshot["state"] == state:
            return snapshot
        if snapshot["state"] == "FAILED" and state != "FAILED":
            pytest.fail(str(snapshot))
        time.sleep(0.01)
    pytest.fail(f"Wanted {state}, got {service.status()}")


def test_official_qr_refresh_and_verification(monkeypatch, tmp_path):
    resume = tmp_path / "scan"
    _fixture_command(monkeypatch, f"""
        import pathlib, sys, time
        def wait_for(name):
            path = pathlib.Path({str(tmp_path)!r}) / name
            while not path.exists():
                time.sleep(0.01)

        print("https://example.invalid/ignored")
        print({login._LINK_LABEL!r})
        print("https://example.invalid/first")
        wait_for("scan")
        print("🔄 二维码已更新，请重新扫描。")
        print({login._LINK_LABEL!r})
        print("https://example.invalid/second")
        wait_for("challenge")
        sys.stdout.write({login._CHALLENGE[:9]!r})
        time.sleep(0.1)
        sys.stdout.write({login._CHALLENGE[9:]!r})
        assert input() == "0001"
        sys.stdout.write("❌ " + {login._RETRY!r})
        assert input() == "0002"
        print("正在验证")
        print("已将此 OpenClaw 连接到微信。")
    """)
    service = login.WeixinQrLogin()
    try:
        initial = service.start()
        assert initial["state"] == "STARTING"
        assert service.start()["session_id"] == initial["session_id"]
        first = _wait(service, "QR_READY")
        prefix, encoded = first["qr_data_url"].split(",", 1)
        assert prefix == "data:image/png;base64"
        assert base64.b64decode(encoded).startswith(b"\x89PNG")
        assert first["qr_data_url"] == login._qr_data_url("https://example.invalid/first")
        resume.touch()
        deadline = time.monotonic() + 8
        while service.status().get("qr_data_url") != login._qr_data_url("https://example.invalid/second"):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        (tmp_path / "challenge").touch()
        challenge = _wait(service, "VERIFY_CODE")
        assert "qr_data_url" not in challenge
        assert service.verify("stale", "0001")["error"] == "PERSONAL_WEIXIN_QR_SESSION_MISMATCH"
        session = initial["session_id"]
        assert service.verify(session, "a\n1")["error"] == "PERSONAL_WEIXIN_QR_INVALID_CODE"
        assert service.verify(session, "0001")["state"] == "SCANNED"
        assert _wait(service, "VERIFY_CODE")["error"] == "PERSONAL_WEIXIN_QR_INVALID_CODE"
        assert service.verify(session, "0002")["state"] == "SCANNED"
        assert _wait(service, "CONNECTED") == {"state": "CONNECTED", "session_id": session}
    finally:
        service.close()


@pytest.mark.parametrize(("output", "exit_code", "state", "error"), [
    ('Unsupported channel "openclaw-weixin".', 1, "FAILED", "CHANNEL_MISSING"),
    ("⚠️  保存账号数据失败: hidden credential detail", 0, "FAILED", "QR_SAVE_FAILED"),
    ("✅ 已连接过此 OpenClaw，无需重复连接。", 0, "CONNECTED", None),
    ("https://example.invalid/unlabelled", 0, "FAILED", "QR_FAILED"),
    ("登录超时，请重试。", 1, "FAILED", "QR_TIMEOUT"),
])
def test_cli_outcomes(monkeypatch, output, exit_code, state, error):
    _fixture_command(monkeypatch, f"print({output!r}); raise SystemExit({exit_code})")
    service = login.WeixinQrLogin()
    try:
        service.start()
        result = _wait(service, state)
        assert result.get("error") == (f"PERSONAL_WEIXIN_{error}" if error else None)
        assert "qr_data_url" not in result
        assert output not in repr(result)
    finally:
        service.close()


def test_missing_cli(monkeypatch):
    monkeypatch.setattr(login, "_openclaw_command", lambda: None)
    service = login.WeixinQrLogin()
    try:
        service.start()
        assert _wait(service, "FAILED")["error"] == "PERSONAL_WEIXIN_OPENCLAW_MISSING"
    finally:
        service.close()


@pytest.mark.parametrize("operation", ["cancel", "timeout", "close"])
def test_stops_entire_process_tree(monkeypatch, tmp_path, operation):
    marker = tmp_path / "child-survived"
    grandchild = f"import pathlib,time; time.sleep(2); pathlib.Path({str(marker)!r}).touch()"
    _fixture_command(monkeypatch, f"""
        import subprocess, sys, time
        process = subprocess.Popen([sys.executable, "-I", "-c", {grandchild!r}])
        print({login._LINK_LABEL!r})
        print("https://example.invalid/fixture")
        time.sleep(60)
    """)
    service = login.WeixinQrLogin(timeout=0.8 if operation == "timeout" else 30)
    try:
        initial = service.start()
        _wait(service, "QR_READY")
        if operation == "cancel":
            assert service.cancel("stale")["error"] == "PERSONAL_WEIXIN_QR_SESSION_MISMATCH"
            assert service.cancel(initial["session_id"])["state"] == "CANCELLED"
        elif operation == "timeout":
            assert _wait(service, "FAILED")["error"] == "PERSONAL_WEIXIN_QR_TIMEOUT"
        else:
            service.close()
            assert service.status()["state"] == "CANCELLED"
    finally:
        service.close()
    time.sleep(2.1)
    assert not marker.exists()


def test_find_installed_openclaw_without_running_shims(monkeypatch, tmp_path):
    appdata = tmp_path / "appdata"
    npm = appdata / "npm"
    entry = npm / "node_modules" / "openclaw" / "openclaw.mjs"
    entry.parent.mkdir(parents=True)
    entry.touch()
    node_dir = tmp_path / "node"
    node_dir.mkdir()
    node = node_dir / ("node.exe" if login.os.name == "nt" else "node")
    node.touch()
    monkeypatch.setenv("APPDATA", str(appdata))
    monkeypatch.delenv("npm_config_prefix", raising=False)
    monkeypatch.setenv("PATH", str(node_dir))
    assert login._openclaw_command() == [str(node), str(entry), *login._LOGIN_ARGS]


def test_managed_prepare_uses_own_deadline_and_environment(tmp_path):
    import os
    import threading

    ready = threading.Event()
    release = threading.Event()
    observed = threading.Event()
    script = textwrap.dedent(f"""
        import os, sys
        assert sys.argv[1:] == {list(login._LOGIN_ARGS)!r}
        assert os.environ["OPENCLAW_STATE_DIR"] == os.getcwd()
        assert os.environ["OPENCLAW_LOG_LEVEL"] == "fatal"
        print("已将此 OpenClaw 连接到微信。")
    """)

    def prepare(cancel):
        ready.set()
        assert release.wait(timeout=5) and not cancel.is_set()
        return [sys.executable, "-I", "-u", "-X", "utf8", "-c", script], dict(
            os.environ, OPENCLAW_STATE_DIR=str(tmp_path),
        )

    service = login.WeixinQrLogin(timeout=0.4, prepare=prepare, on_connected=observed.set)
    try:
        started = service.start()
        assert started["state"] == "PREPARING"
        assert ready.wait(timeout=5)
        time.sleep(0.5)
        assert service.status() == started
        release.set()
        _wait(service, "CONNECTED")
        assert observed.wait(timeout=5)
    finally:
        release.set()
        service.close()


@pytest.mark.parametrize("operation", ["cancel", "timeout", "close"])
def test_managed_preparation_cancellation(monkeypatch, operation):
    import threading

    entered = threading.Event()
    stopped = threading.Event()

    def prepare(cancel):
        entered.set()
        assert cancel.wait(timeout=5)
        stopped.set()
        raise RuntimeError("sensitive preparation details")

    def launch(*args, **kwargs):
        pytest.fail("Aborted preparation must never launch the CLI")

    monkeypatch.setattr(login, "_launch", launch)
    service = login.WeixinQrLogin(prepare=prepare, prepare_timeout=0.1 if operation == "timeout" else 30)
    try:
        session = service.start()["session_id"]
        assert entered.wait(timeout=5)
        if operation == "cancel":
            assert service.cancel(session)["state"] == "CANCELLED"
        elif operation == "close":
            service.close()
            assert service.status()["state"] == "CANCELLED"
        else:
            assert _wait(service, "FAILED")["error"] == "PERSONAL_WEIXIN_QR_PREPARE_TIMEOUT"
        assert stopped.wait(timeout=5)
    finally:
        service.close()


@pytest.mark.parametrize(("script", "state"), [
    ('import time; print("已将此 OpenClaw 连接到微信。"); time.sleep(60)', "CONNECTED"),
    ('print("已将此 OpenClaw 连接到微信。"); raise SystemExit(4)', "FAILED"),
    ('import time; print("已将此 OpenClaw 连接到微信。"); print("保存账号数据失败: detail"); time.sleep(60)', "FAILED"),
])
def test_success_marker_requires_no_cli_failure(monkeypatch, script, state):
    _fixture_command(monkeypatch, script)
    monkeypatch.setattr(login, "_AUTH_EXIT_GRACE", 0.5)
    service = login.WeixinQrLogin(timeout=6)
    try:
        service.start()
        _wait(service, state)
    finally:
        service.close()


@pytest.mark.parametrize(("reason", "error"), [
    ("DOWNLOAD_FAILED", "SETUP_DOWNLOAD_FAILED"),
    ("INTEGRITY_FAILED", "SETUP_INTEGRITY_FAILED"),
    ("INSTALL_FAILED", "SETUP_INSTALL_FAILED"),
    ("PRIVATE_DETAIL", "QR_PREPARE_FAILED"),
])
def test_managed_prepare_failure_codes(reason, error):
    from aq_next.personal_weixin_install import WeixinSetupError

    def prepare(cancel):
        raise WeixinSetupError(reason)

    service = login.WeixinQrLogin(prepare=prepare)
    try:
        service.start()
        assert _wait(service, "FAILED")["error"] == f"PERSONAL_WEIXIN_{error}"
    finally:
        service.close()


@pytest.mark.parametrize(("outcome", "expected"), [
    (True, None),
    (False, "PERSONAL_WEIXIN_QR_CREDENTIALS_UNAVAILABLE"),
    ("PERSONAL_WEIXIN_GATEWAY_START_FAILED", "PERSONAL_WEIXIN_GATEWAY_START_FAILED"),
])
def test_connected_status_requires_callback(monkeypatch, outcome, expected):
    import threading

    entered = threading.Event()
    done = threading.Event()
    _fixture_command(monkeypatch, 'print("已将此 OpenClaw 连接到微信。")')

    def connected():
        entered.set()
        assert done.wait(timeout=5)
        return outcome

    service = login.WeixinQrLogin(on_connected=connected)
    try:
        initial = service.start()
        assert entered.wait(timeout=5)
        assert service.status()["state"] == "SCANNED"
        assert service.start()["session_id"] == initial["session_id"]
        done.set()
        result = _wait(service, "FAILED" if expected else "CONNECTED")
        assert result.get("error") == expected
    finally:
        done.set()
        service.close()
