"""Shared, synthetic-only setup for profile-backup tests."""

from dataclasses import asdict
import json

import pytest

from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.paper_profile import FILE_NAME, profile_binding
from aq_next.persistence import profile_backup
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.mcp_config import McpServerConfig, McpServerConfigStore
from aq_next.providers.secret_store import ProtectedSecretStore
from aq_next.providers.settings import DEFAULT_LLM_SETTINGS
from aq_next.providers.team_model_config import default_team_model_config
from test_paper_profile import _body as _paper_profile_body


@pytest.fixture
def _isolated_test_lease(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path))
    with ProfileLease.acquire(tmp_path / "profile") as lease:
        yield lease


def _capture(tmp_path, lease):
    root = tmp_path / "profile"
    app = create_bootstrap_application(root, lease)
    try:
        workbench = bootstrap_workbench_for(app)
        initialized = workbench.execute(
            "initialize_account", {"command_key": "fixture-init", "initial_cash": "100000.00"},
        )
    finally:
        app.close()
    # The rejection cases need an actual profile object in the captured bundle,
    # not an initialized ledger alone. Use the parser fixture with real local bindings.
    body = _paper_profile_body()
    body.update(profile_binding=profile_binding(root), account_id=initialized["account_id"],
                initial_cash=initialized["initial_cash"])
    with lease.commit_operation(), lease.assert_store_path(root / FILE_NAME).open("x", encoding="utf-8") as out:
        json.dump(body, out, sort_keys=True, separators=(",", ":"))
    parent = tmp_path / "bundles"
    parent.mkdir()
    return root, lease, profile_backup.capture_profile_backup(profile_lease=lease, destination_parent=parent)


def _save_public_model_and_mcp_settings(root, lease):
    sentinels = ("fixture-model-secret-not-for-backup", "fixture-mcp-secret-not-for-backup")
    public = dict(asdict(DEFAULT_LLM_SETTINGS), team_model_config=default_team_model_config())
    with lease.commit_operation():
        lease.assert_store_path(root / "settings.json").write_text(json.dumps(public), encoding="utf-8")
        # Marker bytes, not credentials, to catch an accidental read or copy.
        for name, marker in zip(("secrets.dpapi", "mcp-secrets.dpapi"), sentinels):
            lease.assert_store_path(root / name).write_bytes(marker.encode())
    McpServerConfigStore(root, profile_lease=lease).save(McpServerConfig(
        server_id="controlled-data", display_name="Controlled fixture", transport="http",
        enabled=False, base_url="http://127.0.0.1:9/mcp", network="PRIVATE", allowed_tools=("quote",),
    ))
    return {name: (root / name).read_bytes() for name in ("settings.json", "mcp-servers.json")}, sentinels


def _forbid_backup_secret_reads(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("backup read protected credentials")

    monkeypatch.setattr(ProtectedSecretStore, "read", forbidden)
