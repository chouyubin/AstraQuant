from __future__ import annotations

from pathlib import Path

import test_team_role_router as router_fixtures
from aq_next.data.equity_disclosures import REMOTE_MODEL_INPUT, REQUIRED_LOCAL_USES
from aq_next.research.team import ROLE_SPEC_VERSION
from aq_next.research.team_factory import PaperTeamRunnerFactory
from aq_next.research.team_router import TrustedCapacityRegistry


def test_test_server_local_marker_still_requires_remote_news_rights(
    tmp_path, *, isolated_profile_lease_factory
):
    binding, store, _budget, router, clients, _openers = router_fixtures._make_router(
        tmp_path,
        persist_binding=False,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    roles = [{
        "role_id": row["role_id"],
        "primary": row["primary"],
        "fallbacks": list(row["fallbacks"]),
    } for row in binding["roles"]]
    configuration = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/4",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "team_role_routes": roles,
    }
    factory = PaperTeamRunnerFactory(
        profile_dir=tmp_path / "team-profile",
        configuration=configuration,
        record_store=store,
        route_clients=clients,
        capacity_registry=router._capacity_registry,
        clock=router_fixtures._trusted_clock if hasattr(router_fixtures, "_trusted_clock") else (
            lambda: router_fixtures.ClockReading(
                router_fixtures._POINT, router_fixtures._POINT, "CONTROLLED_TEST_CLOCK",
            )
        ),
        clock_ready=lambda: True,
    )

    uses = factory._effective_disclosure_uses(REQUIRED_LOCAL_USES)

    assert REMOTE_MODEL_INPUT in uses
    assert all(client.model_location.value == "LOCAL" for client in clients.values())
    assert all(client.evidence_origin.value == "TEST_SERVER" for client in clients.values())

