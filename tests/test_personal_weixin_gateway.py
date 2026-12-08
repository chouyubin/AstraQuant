from __future__ import annotations

import os
import sys
import threading
import time

from aq_next.personal_weixin_gateway import WeixinGateway
from aq_next.personal_weixin_login import WeixinQrLogin


def test_gateway_runs_in_the_profile_and_closes(monkeypatch, tmp_path):
    from aq_next import personal_weixin_gateway as gateway_module

    marker = tmp_path / "running"
    captured = []
    launch = gateway_module._launch

    def tracked_launch(*args, **kwargs):
        process, job = launch(*args, **kwargs)
        captured.append(process)
        return process, job

    monkeypatch.setattr(gateway_module, "_launch", tracked_launch)
    monkeypatch.setattr(gateway_module, "_is_ready", lambda port: port == 12345 and marker.exists())
    script = (
        "import pathlib,sys,time;"
        "assert sys.argv[1:]==['gateway','run','--bind','loopback'];"
        "pathlib.Path('running').touch();time.sleep(60)"
    )

    def prepare(cancel):
        return [sys.executable, "-I", "-c", script], dict(
            os.environ, OPENCLAW_STATE_DIR=str(tmp_path), OPENCLAW_GATEWAY_PORT="12345",
        )

    gateway = WeixinGateway(prepare=prepare)
    try:
        gateway.ensure_running()
        gateway.ensure_running()
        deadline = time.monotonic() + 5
        while not marker.exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert gateway.wait_ready(timeout=5)
        assert gateway.status() == {"state": "READY"}
        assert len(captured) == 1
        assert captured[0].poll() is None
    finally:
        gateway.close()
    assert captured[0].poll() is not None


def test_gateway_close_cancels_pending_preparation():
    entered = threading.Event()
    cancelled = threading.Event()

    def prepare(cancel):
        entered.set()
        assert cancel.wait(timeout=5)
        cancelled.set()
        raise RuntimeError("cancelled")

    gateway = WeixinGateway(prepare=prepare)
    gateway.ensure_running()
    assert entered.wait(timeout=5)
    gateway.close()
    assert cancelled.is_set()


def test_gateway_unready_returns_sanitized_diagnostic(monkeypatch):
    from aq_next import personal_weixin_gateway as gateway_module

    monkeypatch.setattr(gateway_module, "_is_ready", lambda port: False)

    def prepare(cancel):
        return [sys.executable, "-I", "-c", "import time; time.sleep(60)"], dict(
            os.environ, OPENCLAW_GATEWAY_PORT="12345",
        )

    gateway = WeixinGateway(prepare=prepare, startup_timeout=0.1)
    try:
        gateway.ensure_running()
        assert not gateway.wait_ready(timeout=5)
        assert gateway.status() == {"state": "FAILED", "error": "PERSONAL_WEIXIN_GATEWAY_NOT_READY"}
    finally:
        gateway.close()


def test_bounded_close_reports_background_worker_still_running():
    entered = threading.Event()
    release = threading.Event()

    def prepare(cancel):
        entered.set()
        assert release.wait(timeout=5)
        assert cancel.is_set()
        raise RuntimeError("cancelled")

    qr = WeixinQrLogin(prepare=prepare)
    gateway = WeixinGateway(prepare=prepare)
    for runner, start in [(qr, qr.start), (gateway, gateway.ensure_running)]:
        entered.clear()
        release.clear()
        start()
        try:
            assert entered.wait(timeout=5)
            assert runner.close(timeout=0) is False
            assert runner.close(timeout=0) is False
        finally:
            release.set()
            assert runner.close(timeout=5) is True
