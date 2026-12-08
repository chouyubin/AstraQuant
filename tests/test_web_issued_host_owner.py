from __future__ import annotations

from http.client import HTTPConnection
import json
from pathlib import Path

import pytest

from aq_next.desktop import start_host_exit_backend
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap


def _post(port, path, payload, csrf):
    connection = HTTPConnection("127.0.0.1", port, timeout=3.0)
    try:
        raw = json.dumps(payload).encode()
        connection.request(
            "POST", path, body=raw,
            headers={
                "Host": f"127.0.0.1:{port}",
                "Origin": f"http://127.0.0.1:{port}",
                "X-AQN-CSRF": csrf,
                "Content-Type": "application/json",
                "Content-Length": str(len(raw)),
            },
        )
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def test_optional_owner_protects_new_routes_and_keeps_unbound_handler_legacy_shape(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    backend = None
    try:
        # The default Bootstrap handler remains unbound and has no Host-exit
        # authority even when asked for the new path.
        unbound = handler_for_bootstrap(bootstrap)
        assert unbound._aqn_host_exit_owner is None

        backend, owner = start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
        from aq_next.paper_host_lifecycle import HostExitError
        with pytest.raises(HostExitError) as failure:
            backend.close()
        assert failure.value.code == "PAPER_HOST_EXIT_CONFIRM_REQUIRED"
        assert backend.thread.is_alive()
        port = backend.server.server_address[1]
        csrf = backend.server.RequestHandlerClass._aqn_csrf_token
        connection = HTTPConnection("127.0.0.1", port, timeout=3.0)
        try:
            connection.request("GET", "/api/host-exit/status", headers={"Host": f"127.0.0.1:{port}"})
            response = connection.getresponse()
            assert response.status == 200
            status = json.loads(response.read())
            assert status["state"] == "OPEN"
            assert status["bootstrap"] is None
        finally:
            connection.close()

        status, body = _post(port, "/api/host-exit/request", {"timeout_seconds": 1.0, "extra": 1}, csrf)
        assert status == 400
        assert json.loads(body)["code"] == "PAPER_HOST_EXIT_REQUEST_INVALID"
        status, body = _post(port, "/api/host-exit/request", {"timeout_seconds": 1.0}, "bad-token")
        assert status == 403
        assert json.loads(body)["error"] == "CSRF_REJECTED"
        assert owner.host_exit_status()["close_id"] is None
    finally:
        if backend is not None:
            backend.server.shutdown()
            backend.thread.join(timeout=2.0)
            backend.server.server_close()
        bootstrap.close()
        lease.close()

