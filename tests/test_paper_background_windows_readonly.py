"""Independent Windows liveness review. No active Paper profile is opened."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

import pytest

import aq_next.paper_background_host as background


@pytest.mark.skipif(os.name != 'nt', reason='requires actual Windows process-query semantics')
def test_windows_live_pid_query_never_calls_os_kill(monkeypatch):
    calls = []

    def forbidden(pid, sig):
        calls.append((pid, sig))
        raise AssertionError('Windows read-only PID check attempted a signal')

    monkeypatch.setattr(background.os, 'kill', forbidden)
    assert background._process_is_alive(os.getpid()) is True
    assert calls == []


@pytest.mark.skipif(os.name != 'nt', reason='requires actual Windows subprocess')
def test_windows_repeated_pid_queries_preserve_unmodified_child_signal_handler(monkeypatch, tmp_path):
    def forbidden(pid, sig):
        raise AssertionError('Windows liveness check attempted os.kill')

    monkeypatch.setattr(background.os, 'kill', forbidden)
    # Use the base interpreter directly; Windows venv launcher PID may differ
    # from the actual Python process, so require the child-reported identity.
    child = subprocess.Popen(
        [sys._base_executable, '-u', '-c',
         "import os,signal,sys,json; print(json.dumps({'pid':os.getpid(),'sigint_ignored':signal.getsignal(signal.SIGINT)==signal.SIG_IGN}),flush=True); sys.stdin.readline(); print('released',flush=True)"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, cwd=tmp_path, creationflags=subprocess.CREATE_NO_WINDOW,
    )
    try:
        observed = json.loads(child.stdout.readline())
        assert observed['pid'] == child.pid
        assert observed['sigint_ignored'] is False
        for _ in range(5):
            assert background._process_is_alive(observed['pid']) is True
            assert child.poll() is None
        stdout, stderr = child.communicate(input='finish\n', timeout=3)
        assert child.returncode == 0, stderr
        assert 'released' in stdout
        assert background._process_is_alive(observed['pid']) is False
    finally:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=3)


@pytest.mark.skipif(os.name != 'nt', reason='requires actual Windows process handles')
def test_windows_invalid_pid_does_not_send_a_signal(monkeypatch):
    monkeypatch.setattr(background.os, 'kill', lambda *args: pytest.fail('invalid PID sent a signal'))
    assert background._process_is_alive(1_073_741_824) is False
