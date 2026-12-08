from __future__ import annotations

import json
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from aq_next.paper_background_host import (
    BackgroundHostRegistry,
    loopback_open,
    request_safe_host_exit,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


_BACKGROUND_PROCESS = r"""
import os
from pathlib import Path
import signal
import threading
from aq_next import desktop

# The test runner may use Ctrl+C to bound an interactive command.  Model a
# detached Windows owner process, which must survive cancellation of either
# foreground pytest command.
signal.signal(signal.SIGINT, signal.SIG_IGN)

class MenuAction:
    def __init__(self, title, function):
        self.title, self.function = title, function

class Menu:
    def __init__(self, title, items):
        self.title, self.items = title, items

class Event:
    def __init__(self):
        self.callbacks = []
    def __iadd__(self, callback):
        self.callbacks.append(callback)
        return self
    def fire(self):
        cancelled = False
        for callback in self.callbacks:
            cancelled = callback() is False or cancelled
        return cancelled

class Window:
    def __init__(self):
        self.events = type('Events', (), {'closing': Event()})()
        self.closed = threading.Event()
        self.hidden = False
        self.tray_available = True
    def hide(self):
        self.hidden = True
    def destroy(self):
        if not self.events.closing.fire():
            self.closed.set()
    def evaluate_js(self, _script):
        if os.environ['AQN_TEST_BACKGROUND_MODE'] == 'menu-exit':
            raise AssertionError('native owner exit must not call the renderer')
        return 'isolated-test-csrf'
    def show(self):
        self.hidden = False

class FakeWebview:
    Menu = Menu
    MenuAction = MenuAction
    def __init__(self):
        self.settings = {}
        self.window = Window()
        self.created = None
    def create_window(self, title, url, **kwargs):
        self.created = (title, url, kwargs)
        return self.window
    def start(self):
        mode = os.environ['AQN_TEST_BACKGROUND_MODE']
        if mode == 'menu-exit':
            self.created[2]['menu'][0].items[0].function()
            assert self.window.closed.wait(12), 'native menu did not close original host'
        elif mode == 'close-no-tray':
            self.window.tray_available = False
            assert self.window.events.closing.fire() is True
            assert self.window.hidden is False
            assert self.window.closed.wait(12), 'title-bar close did not drain original host'
            assert self.window.hidden is False
        elif mode == 'owner':
            # Model a native X: the closing callback must hide and cancel it.
            assert self.window.events.closing.fire() is True
            assert self.window.hidden is True
            while not self.window.closed.wait(0.05):
                pass
        else:
            Path(os.environ['AQN_TEST_ATTACH_URL']).write_text(
                self.created[1], encoding='utf-8'
            )

desktop._load_webview = lambda: FakeWebview()
if os.environ['AQN_TEST_BACKGROUND_MODE'] in {'menu-exit', 'close-no-tray'}:
    desktop._native_confirm_host_exit = lambda: True
if os.environ['AQN_TEST_BACKGROUND_MODE'] == 'attach':
    from aq_next.persistence.profile_lease import ProfileLease
    def must_not_acquire(_root):
        raise AssertionError('foreground reattach attempted a second ProfileLease')
    ProfileLease.acquire = staticmethod(must_not_acquire)

if __name__ == '__main__':
    desktop.run_desktop(profile_root=Path(os.environ['AQN_TEST_PROFILE_ROOT']))
"""


def _child_environment(tmp_path: Path, *, mode: str) -> dict[str, str]:
    environment = os.environ.copy()
    source = str(Path(__file__).parents[1] / "src")
    environment["PYTHONPATH"] = source + os.pathsep + environment.get("PYTHONPATH", "")
    environment["AQN_TEST_PROFILE_ROOT"] = str(tmp_path / "profile")
    environment["AQ_NEXT_DATA_DIR"] = str(tmp_path / "application-data")
    environment["AQN_TEST_BACKGROUND_MODE"] = mode
    return environment


def _start_background_process(tmp_path: Path, *, mode: str = "owner", attach_path: Path | None = None):
    environment = _child_environment(tmp_path, mode=mode)
    if attach_path is not None:
        environment["AQN_TEST_ATTACH_URL"] = str(attach_path)
    script = tmp_path / "background_host_runner.py"
    if not script.exists():
        script.write_text(_BACKGROUND_PROCESS, encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, str(script)],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _wait_for_host(profile_root: Path, process: subprocess.Popen, timeout: float = 8.0):
    registry = BackgroundHostRegistry(profile_root)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise AssertionError(f"background process exited early: {process.returncode}\n{stdout}\n{stderr}")
        record = registry.lookup()
        if record is not None:
            return registry, record
        time.sleep(0.05)
    raise AssertionError("background host did not publish a verified identity")


def _read_csrf_token(base_url: str) -> str:
    with loopback_open(base_url.rstrip("/") + "/js/terminal.js", timeout=2) as response:
        first_line = response.read(512).splitlines()[0]
    prefix = b"window.__AQN_TOKEN="
    assert first_line.startswith(prefix)
    return json.loads(first_line[len(prefix):].rstrip(b";"))


def _seed_stopped_or_paused_original_account(profile_root: Path, intent: str) -> tuple[str, dict[str, str]]:
    """Create an isolated, persisted PAUSE/STOP using the original owners."""
    from datetime import datetime, timedelta, timezone

    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.paper_runtime_resources import build_product_runtime_resources
    from aq_next.persistence.ledger import ClockReading

    point = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

    class ControlledClock:
        def __call__(self):
            return ClockReading(point, point, "CONTROLLED_BACKGROUND_LIFECYCLE")

    def resource_factory(profile, configuration, *, profile_lease):
        return build_product_runtime_resources(
            profile,
            configuration,
            profile_lease=profile_lease,
            clock_override=ControlledClock(),
            trusted_clock_ready_override=False,
        )

    lease = ProfileLease.acquire(profile_root)
    bootstrap = create_bootstrap_application(
        profile_root, lease, resource_factory=resource_factory,
    )
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        workbench.execute(
            "initialize_account",
            {"command_key": f"background-{intent}-initialize", "initial_cash": "100000.00"},
        )
        minimal = {
            "symbols": ["600519.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "controlled-unavailable-model",
            "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
            "trading_days": [
                (point.date() + timedelta(days=1)).isoformat(),
                (point.date() + timedelta(days=2)).isoformat(),
            ],
            "data_binding_id": "CONTROLLED_BACKGROUND_LIFECYCLE",
            "clock_binding_id": "system-clock",
        }
        derived = workbench.execute(
            "derive_account_configuration", {"minimal": minimal},
        )["configuration"]
        workbench.execute(
            "configure_account",
            {"command_key": f"background-{intent}-configure", "configuration": derived},
        )
        workbench.execute(
            "assemble_account", {"command_key": f"background-{intent}-assemble"},
        )
        opened = workbench.execute(
            "open_paper_application", {"command_key": f"background-{intent}-open"},
        )
        assert opened["host_origin"] == "OPENED_NOW"
        controlled = workbench.execute(
            intent.lower(), {"command_key": f"background-user-{intent.lower()}"},
        )
        assert controlled["runtime"]["new_enabled"] is False

        application = bootstrap.paper_application
        assert application is not None
        ledger_state = application._runtime.read_ledger()
        scheduler_state = application._scheduler.status()
        expected = "PAUSED" if intent == "PAUSE" else "STOPPED"
        assert ledger_state["new_enabled"] is False
        assert scheduler_state["plan_state"] == expected
    finally:
        bootstrap.close()
        lease.close()

    control_files = (
        "paper.sqlite3", "paper-scheduler.sqlite3", "paper-scheduler.anchor",
    )
    digests = {
        name: hashlib.sha256((profile_root / name).read_bytes()).hexdigest()
        for name in control_files if (profile_root / name).is_file()
    }
    assert "paper.sqlite3" in digests
    assert "paper-scheduler.sqlite3" in digests
    return expected, digests


def test_background_process_hides_reconnects_and_safely_exits_unopened_owner(tmp_path):
    profile_root = tmp_path / "profile"
    owner_process = _start_background_process(tmp_path)
    attached_process = None
    try:
        registry, original = _wait_for_host(profile_root, owner_process)
        with loopback_open(original.url.rstrip("/") + "/health", timeout=2) as response:
            assert response.status == 200

        attach_output = tmp_path / "attached-url.txt"
        attached_process = _start_background_process(tmp_path, mode="attach", attach_path=attach_output)
        stdout, stderr = attached_process.communicate(timeout=8)
        assert attached_process.returncode == 0, f"{stdout}\n{stderr}"
        assert attach_output.read_text(encoding="utf-8") == original.url

        with pytest.raises(ProfileLeaseError) as conflict:
            ProfileLease.acquire(profile_root)
        assert conflict.value.code == "PROFILE_IN_USE"

        token = _read_csrf_token(original.url)
        status = request_safe_host_exit(original.url, token, timeout_seconds=10.0)
        # No Paper runtime was opened. The original close owner can now prove
        # absence, drain the original backend, and release the same profile.
        assert status["state"] in {"HTTP_DRAINING", "CLOSED"}, status
        stdout, stderr = owner_process.communicate(timeout=8)
        assert owner_process.returncode == 0, f"{stdout}\n{stderr}"
        assert registry.lookup() is None
        assert not registry.path.exists()
        replacement_lease = ProfileLease.acquire(profile_root)
        replacement_lease.close()
    finally:
        if attached_process is not None and attached_process.poll() is None:
            attached_process.kill()
            attached_process.wait(timeout=3)
        if owner_process.poll() is None:
            owner_process.kill()
            owner_process.wait(timeout=3)


def test_forced_process_termination_rejects_stale_host_and_restart_rebinds(tmp_path):
    profile_root = tmp_path / "profile"
    first = _start_background_process(tmp_path)
    restarted = None
    try:
        registry, old_record = _wait_for_host(profile_root, first)
        first.kill()
        first.wait(timeout=5)
        assert registry.lookup() is None

        restarted = _start_background_process(tmp_path)
        registry, new_record = _wait_for_host(profile_root, restarted)
        assert new_record.instance_id != old_record.instance_id
        assert registry.lookup(opener=loopback_open) == new_record
        with pytest.raises(ProfileLeaseError) as conflict:
            ProfileLease.acquire(profile_root)
        assert conflict.value.code == "PROFILE_IN_USE"
    finally:
        if restarted is not None and restarted.poll() is None:
            restarted.kill()
            restarted.wait(timeout=3)


@pytest.mark.parametrize("intent", ["PAUSE", "STOP"])
def test_hidden_and_second_run_preserve_original_pause_stop_intent(tmp_path, intent):
    profile_root = tmp_path / "profile"
    expected_plan, before_digests = _seed_stopped_or_paused_original_account(profile_root, intent)
    owner = _start_background_process(tmp_path)
    attached = None
    try:
        registry, original = _wait_for_host(profile_root, owner)
        # The second normal desktop invocation resolves the exact original URL;
        # it must not acquire another owner or issue an implicit RESUME.
        attached_url = tmp_path / "attached-url.txt"
        attached = _start_background_process(tmp_path, mode="attach", attach_path=attached_url)
        stdout, stderr = attached.communicate(timeout=8)
        assert attached.returncode == 0, f"{stdout}\n{stderr}"
        assert attached_url.read_text(encoding="utf-8") == original.url
        assert owner.poll() is None

        # End only this disposable CONTROLLED_PROCESS fixture. Reading these
        # exact original-owner stores after the OS closes the child handles
        # proves hidden/reattach did not alter the persisted user intent.
        owner.kill()
        owner.wait(timeout=5)
        after_digests = {
            name: hashlib.sha256((profile_root / name).read_bytes()).hexdigest()
            for name in before_digests
        }
        assert after_digests == before_digests
        assert registry.lookup() is None
        assert expected_plan == {"PAUSE": "PAUSED", "STOP": "STOPPED"}[intent]
    finally:
        if attached is not None and attached.poll() is None:
            attached.kill()
            attached.wait(timeout=3)
        if owner.poll() is None:
            owner.kill()
            owner.wait(timeout=3)



@pytest.mark.parametrize("mode", ["menu-exit", "close-no-tray"])
def test_native_owner_menu_exits_unopened_host_without_renderer(tmp_path, mode):
    """A broken renderer must not strand the original host or its profile lease."""
    profile_root = tmp_path / "profile"
    process = _start_background_process(tmp_path, mode=mode)
    try:
        stdout, stderr = process.communicate(timeout=20)
        assert process.returncode == 0, f"{stdout}\n{stderr}"
        registry = BackgroundHostRegistry(profile_root)
        assert registry.lookup() is None
        assert not registry.path.exists()
        lease = ProfileLease.acquire(profile_root)
        lease.close()
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)
