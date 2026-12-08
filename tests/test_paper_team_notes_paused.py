"""Test the note route's role graph and operator-intervention boundary without inference."""
from types import SimpleNamespace

import pytest

from aq_next import paper_bootstrap
from aq_next.research.team import V2_ROLE_SPECS


@pytest.mark.parametrize("intervene", [False, True])
def test_paused_team_uses_role_contracts_and_drops_late_answer(monkeypatch, intervene):
    epoch = [7]
    host = SimpleNamespace(
        _intervention_gate=SimpleNamespace(observation_epoch=lambda: epoch[0],
                                          observation_is_current=lambda value: value == epoch[0]),
        _scheduler=SimpleNamespace(status=lambda: {"plan_state": "PAUSED"}),
        _spec=SimpleNamespace(account_configuration_digest="saved-config"),
        _auto_tick=False, _closing=False, _closed=False,
    )
    app = SimpleNamespace(paper_application=host)
    monkeypatch.setattr(paper_bootstrap, "require_issued_bootstrap_application", lambda _: app)
    calls = []

    def ask(request, *, team_scope, deadline, check_paused_host):
        check_paused_host()
        spec = next(s for s in V2_ROLE_SPECS if s.role_id == request["role_id"])
        assert spec.responsibility in request["message"]
        assert all(kind in request["message"] for kind in spec.evidence_kinds)
        assert team_scope == ("test-account", "saved-config")
        calls.append(spec.role_id)
        if intervene:
            epoch[0] += 1
        return {"status": "COMPLETED", "assistant_message": {"content": spec.label}}

    workbench = SimpleNamespace(application=app, _paper_role_ask_before_paper=ask)
    result = paper_bootstrap.BootstrapWorkbench._paper_team_ask(workbench, {
        "command_key": "controlled-team-note", "account_id": "test-account",
        "configuration_digest": "saved-config", "material": "为什么要清仓",
    })
    if intervene:
        assert result["status"] == "INCOMPLETE"
        assert result["reason"] == "PAPER_TEAM_NOTE_PAUSED_HOST_REQUIRED"
        assert calls == ["market_analyst"]
        assert result["stages"] == []
    else:
        assert result["status"] == "COMPLETED"
        assert calls == [s.role_id for s in V2_ROLE_SPECS if s.required_for_synthesis]
        assert result["stages"][3]["depends_on"] == calls[:3]
        assert result["stages"][4]["depends_on"] == calls[:4]

@pytest.mark.parametrize(("deployment", "selected", "blocker"), [
    ("USER_CONFIGURED_LOCAL", "custom-model", None),
    # A cloud role route is a supported choice, not a blocker; only an unknown
    # deployment label and a model/route mismatch still block the saved role.
    ("USER_CONFIGURED_REMOTE", "custom-model", None),
    ("USER_CONFIGURED_LOCAL", "another-model", "ROLE_ROUTE_BINDING_MISMATCH"),
    ("MANAGED_LOCAL", "custom-model", "ROLE_ROUTE_BINDING_MISMATCH"),
])
def test_saved_role_scope_before_credential_access(deployment, selected, blocker):
    routes = [{"role_id": "market_analyst", "primary": {
        "deployment": deployment, "requested_model_id": "custom-model",
    }}]
    assert paper_bootstrap._saved_role_blocker(routes, "market_analyst", selected) == blocker
