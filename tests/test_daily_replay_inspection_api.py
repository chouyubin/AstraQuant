from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.desktop import start_backend
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    BootstrapApplication,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap


def _profile_tree(profile: Path) -> tuple[tuple[str, str, str | None], ...]:
    rows = []
    for path in sorted(profile.rglob("*")):
        relative = path.relative_to(profile).as_posix()
        if path.is_dir():
            rows.append((relative, "directory", None))
        elif path.name == ".aq-next-profile.lock":
            rows.append((relative, "lease-marker", None))
        else:
            rows.append((relative, "file", sha256(path.read_bytes()).hexdigest()))
    return tuple(rows)


def _token(url: str) -> str:
    with urlopen(url + "workbench.js", timeout=3) as response:
        source = response.read().decode("utf-8")
    prefix = "window.__AQN_TOKEN="
    start = source.index(prefix) + len(prefix)
    end = source.index(";", start)
    return json.loads(source[start:end])


def _post(url: str, csrf: str, payload: dict[str, object]) -> tuple[int, dict[str, object]]:
    request = Request(
        url + "api/workbench/inspect_historical_replay_qualification",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-AQN-CSRF": csrf},
    )
    try:
        with urlopen(request, timeout=3) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def test_fresh_bootstrap_inspection_is_not_ready_and_does_not_open_or_change_profile(tmp_path):
    profile = tmp_path / "fresh-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    factory_calls = []

    def forbidden_factory(*_args, **_kwargs):
        factory_calls.append("resource_factory")
        raise AssertionError("inspection attempted to build runtime resources")

    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=forbidden_factory,
    )
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        before = _profile_tree(profile)
        status, body = _post(backend.url, _token(backend.url), {})

        assert status == 200
        assert body["schema"] == "AQN-PAPER-REPLAY-INSPECTION/1"
        assert body["diagnostic_only"] is True
        assert body["paper_execution_admitted"] is False
        assert body["broker_capability"] is False
        assert body["live_capability"] is False
        assert body["qualification"]["schema"] == "AQN-PAPER-REPLAY-TIMELINE-ADMISSION/1"
        assert body["qualification"]["state"] == "NOT_READY"
        assert body["qualification"]["reason_codes"] == ["PAPER_REPLAY_RUNTIME_NOT_OPEN"]
        assert bootstrap.paper_application is None
        assert bootstrap._paper_resources is None
        assert factory_calls == []
        assert _profile_tree(profile) == before
    finally:
        backend.close()
        bootstrap.close()
        lease.close()


def test_foreign_account_and_unknown_fields_are_rejected_before_inspector(tmp_path, monkeypatch):
    profile = tmp_path / "fresh-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    calls = []

    def forbidden_inspection(self):
        calls.append(self)
        raise AssertionError("invalid request reached the inspection owner")

    monkeypatch.setattr(
        BootstrapApplication,
        "inspect_historical_replay_qualification",
        forbidden_inspection,
    )
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        with pytest.raises(BootstrapApplicationError) as rejected:
            workbench.execute(
                "inspect_historical_replay_qualification",
                {"account_id": "foreign-account"},
            )
        assert rejected.value.code == "PAPER_REPLAY_INSPECTION_REQUEST_INVALID"

        csrf = _token(backend.url)
        for payload in (
            {"account_id": "foreign-account"},
            {"provider_id": "caller-source"},
            {"model": "caller-model"},
        ):
            status, body = _post(backend.url, csrf, payload)
            assert status == 400
            assert body == {
                "error": "PAPER_REPLAY_INSPECTION_REQUEST_INVALID",
                "code": "PAPER_REPLAY_INSPECTION_REQUEST_INVALID",
            }
        assert calls == []
        assert bootstrap.paper_application is None
    finally:
        backend.close()
        bootstrap.close()
        lease.close()
