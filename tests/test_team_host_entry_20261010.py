from __future__ import annotations

from http.client import HTTPConnection
import json

import pytest

from aq_next import desktop
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_host_lifecycle import HostExitError, HostExitOwner
from aq_next.persistence.profile_lease import ProfileLease


def _bootstrap_at(profile_root):
    profile_root.mkdir(parents=True)
    lease = ProfileLease.acquire(profile_root)
    try:
        bootstrap = create_bootstrap_application(profile_root, lease)
    except BaseException:
        lease.close()
        raise
    return lease, bootstrap


def test_default_desktop_entry_uses_background_host_path(monkeypatch, tmp_path):
    calls = []

    def run_background(**kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(desktop, "_run_background_desktop", run_background)
    desktop.run_desktop(profile_root=tmp_path / "isolated-profile")

    assert calls == [{
        "profile_root": tmp_path / "isolated-profile",
        "opener": desktop.urlopen,
        "sleeper": desktop.time.sleep,
    }]


def test_host_backend_bind_failure_closes_unstarted_listener(monkeypatch, tmp_path):
    lease, bootstrap = _bootstrap_at(tmp_path / "isolated-profile")
    observed = {}

    def fail_binding(owner, backend, *, _binder):
        observed["server"] = backend.server
        observed["thread"] = backend.thread
        assert backend.thread.ident is None
        assert backend.server.socket.fileno() >= 0
        raise HostExitError("PAPER_HOST_EXIT_BACKEND_BINDING_INVALID")

    monkeypatch.setattr(HostExitOwner, "_bind_backend", fail_binding)
    try:
        with pytest.raises(HostExitError) as failure:
            desktop.start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
        assert failure.value.code == "PAPER_HOST_EXIT_BACKEND_BINDING_INVALID"
        assert observed["thread"].ident is None
        assert observed["server"].socket.fileno() == -1
    finally:
        bootstrap.close()
        lease.close()


def test_started_backend_keeps_exact_owner_binding_and_status_route(tmp_path):
    profile_root = tmp_path / "isolated-profile"
    lease, bootstrap = _bootstrap_at(profile_root)
    backend = None
    try:
        backend, owner = desktop.start_host_exit_backend(
            bootstrap=bootstrap, profile_lease=lease,
        )

        handler = backend.server.RequestHandlerClass
        assert backend._host_exit_owner is owner
        assert handler._aqn_host_exit_owner is owner
        assert handler._aqn_bootstrap is bootstrap
        assert owner.matches_bootstrap(bootstrap, lease)

        connection = HTTPConnection(
            "127.0.0.1", backend.server.server_address[1], timeout=3.0,
        )
        try:
            connection.request(
                "GET", "/api/host-exit/status",
                headers={"Host": f"127.0.0.1:{backend.server.server_address[1]}"},
            )
            response = connection.getresponse()
            body = response.read()
            assert response.status == 200
        finally:
            connection.close()

        status = json.loads(body)
        assert status["state"] == "OPEN"
        assert status["bootstrap"] is None
        rendered = body.decode("utf-8").lower()
        assert str(profile_root).lower() not in rendered
        assert "api_key" not in rendered
        assert "credential" not in rendered

        with pytest.raises(HostExitError) as failure:
            backend.close()
        assert failure.value.code == "PAPER_HOST_EXIT_CONFIRM_REQUIRED"
        assert backend.thread.is_alive()
    finally:
        if backend is not None:
            backend.server.shutdown()
            backend.thread.join(timeout=3.0)
            backend.server.server_close()
        bootstrap.close()
        lease.close()
