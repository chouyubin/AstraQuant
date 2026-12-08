"""Uninitialized profile exposes configuration-only capacity gaps without IO."""
from aq_next.workbench import Workbench


def test_missing_profile_has_team_capacity_diagnostics_without_creating_it(tmp_path):
    workbench = Workbench.__new__(Workbench)
    workbench.root = tmp_path / 'not-created'
    result = workbench.model_settings()
    assert result['api_key_set'] is False
    diagnostics = result['capacity_diagnostics']
    assert diagnostics['schema'] == 'AQN-TEAM-CAPACITY-DIAGNOSTICS/1'
    assert diagnostics['scope'] == 'CONFIGURATION_ONLY'
    assert diagnostics['runtime_qualification'] == 'NOT_CHECKED'
    assert len(diagnostics['rows']) == 5
    assert all(row['full_team_readiness'] == 'NOT_ESTABLISHED' for row in diagnostics['rows'])
    assert not workbench.root.exists()
