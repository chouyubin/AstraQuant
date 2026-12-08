from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench


def test_workbench_status_exposes_non_qualifying_model_data_projection(tmp_path):
    root = tmp_path / "uninitialized-profile"
    with ProfileLease.acquire(root) as profile_lease:
        status = Workbench(root, profile_lease=profile_lease).status()

    projection = status["model_data_status"]
    assert projection["scope"] == "LOCAL_CONFIGURATION_SNAPSHOT"
    assert projection["model"]["connection_status"] == "NOT_CHECKED"
    assert projection["model"]["qualification_status"] == "NOT_ASSESSED"
    assert projection["model"]["ready"] is False
    assert projection["data"]["qualification_status"] == "NOT_ASSESSED"
    assert projection["data"]["ready"] is False
    # Built-in source defaults describe local metadata only, never readiness.
    assert all(source["ready"] is False for source in projection["data"]["sources"])
    assert root.exists()
