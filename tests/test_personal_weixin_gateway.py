from __future__ import annotations

import os
import sys
import threading
import time

# Gateway lifecycle tests never generate a QR code. On the minimal Linux
# runner substitute only that unavailable dependency, and fail if used.
try:
    from aq_next.personal_weixin_gateway import WeixinGateway
    from aq_next.personal_weixin_login import WeixinQrLogin
except ModuleNotFoundError as exc:
    if exc.name != "segno":
        raise
    from types import ModuleType
    qr_fixture = ModuleType("segno")

    def _no_qr(*_args, **_kwargs):
        raise AssertionError("gateway lifecycle tests must not generate login QR codes")

    qr_fixture.make_qr = _no_qr
    qr_fixture.DataOverflowError = type("DataOverflowError", (ValueError,), {})
    sys.modules["segno"] = qr_fixture
    try:
        from aq_next.personal_weixin_gateway import WeixinGateway
        from aq_next.personal_weixin_login import WeixinQrLogin
    finally:
        del sys.modules["segno"]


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


def test_gateway_reconnects_without_a_second_child_then_fences_repeated_start(monkeypatch, tmp_path):
    from aq_next import personal_weixin_gateway as gateway_module

    ready = threading.Event()
    ready.set()
    launches = []

    class ControlledProcess:
        def __init__(self):
            self.ended = False

        def poll(self):
            return 0 if self.ended else None

        def wait(self):
            assert self.ended

    def launch(*_args, **_kwargs):
        launches.append(ControlledProcess())
        return launches[-1], None

    monkeypatch.setattr(gateway_module, "_launch", launch)
    monkeypatch.setattr(gateway_module, "_stop", lambda child, _: setattr(child, "ended", True))
    monkeypatch.setattr(gateway_module, "_is_ready", lambda _port: ready.is_set())
    gateway = WeixinGateway(prepare=lambda _: (["controlled"], {"OPENCLAW_GATEWAY_PORT": "12345"}),
                            reconnect_timeout=.35, restart_cooldown=30)

    def wait_state(state):
        deadline = time.monotonic() + 3
        while gateway.status()["state"] != state:
            assert time.monotonic() < deadline, gateway.status()
            time.sleep(.01)

    try:
        gateway.ensure_running()
        assert gateway.wait_ready(2)
        ready.clear()
        wait_state("RECONNECTING")
        ready.set()
        assert gateway.wait_ready(2)
        assert len(launches) == 1
        ready.clear()
        wait_state("RECONNECTING")
        wait_state("FAILED")
        assert gateway.status()["error"] == "PERSONAL_WEIXIN_GATEWAY_RECONNECT_TIMEOUT"
        for _ in range(15):
            gateway.ensure_running()
        assert len(launches) == 1 and launches[0].ended
    finally:
        assert gateway.close()


def test_bridge_poll_and_terminal_delivery_are_independent():
    from aq_next.weixin_durable_queue import can_send, expire_claims, fail_delivery
    from aq_next.weixin_watchdog import bridge_heartbeat, record_bridge_poll

    run_id = "TASKRUN-DEADBEEFDEADBEEF"
    row = {"send_claimed_at": 1}
    state = {"enabled": True, "notifications_enabled": True, "deliveries": {run_id: row}}
    assert record_bridge_poll(state, 1) and bridge_heartbeat(state, 1) == "RECENT"
    assert not can_send(row, 119)
    assert expire_claims(state, 121)
    assert state["last_delivery"]["error"] == "WEIXIN_DELIVERY_UNKNOWN"
    assert fail_delivery(row, 122, ambiguous=False) == (None, "WEIXIN_DELIVERY_UNKNOWN")
    assert not can_send(row, 10000) and bridge_heartbeat(state, 123) == "STALE"
