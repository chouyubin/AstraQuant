"""Controlled Bootstrap-to-original-Workbench routing; no model/data calls."""
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_optimization import StrategyOptimizationError
from aq_next.workbench import Workbench
from test_paper_start_application import _assembled_profile, _ready_resource_factory


def test_open_bootstrap_routes_optimization_and_preserves_errors(tmp_path, monkeypatch):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    app = create_bootstrap_application(profile, lease, resource_factory=_ready_resource_factory())
    calls = []
    class Service:
        def create_batch(self, request):
            calls.append(('create', request))
            return {'batch_id': 'OPT-routing', 'status': 'RUNNING'}
        def status(self, batch_id):
            calls.append(('status', batch_id))
            return {'batch_id': batch_id, 'status': 'WAITING_FOR_APPROVAL'}
        def list_batches_page(self, request):
            calls.append(('list', request))
            return {'schema': 'AQN-STRATEGY-OPTIMIZATION-DIRECTORY/1', 'items': [], 'next_cursor': None, 'has_more': False}
        def resume_batch(self, batch_id):
            calls.append(('resume', batch_id))
            raise StrategyOptimizationError('OPTIMIZATION_BATCH_NOT_FOUND')
        def approve_candidate(self, request):
            calls.append(('approve', request))
            return {'status': 'APPROVED_PENDING_ACTIVATION'}
    def service(workbench):
        assert workbench.application is app.paper_application
        return Service()
    monkeypatch.setattr(Workbench, '_strategy_optimization_service', service)
    try:
        app.open_paper_application(command_key='optimization-route-open')
        workbench = bootstrap_workbench_for(app)
        assert workbench.execute('create_strategy_optimization_batch', {'command_key': 'create'})['status'] == 'RUNNING'
        assert workbench.execute('strategy_optimization_status', {'batch_id': 'OPT-routing'})['status'] == 'WAITING_FOR_APPROVAL'
        page_request = {'cursor': None, 'limit': 20}
        assert workbench.execute('strategy_optimization_batches_page', page_request)['items'] == []
        import pytest
        with pytest.raises(ValueError, match='OPTIMIZATION_BATCH_NOT_FOUND'):
            workbench.execute('resume_strategy_optimization_batch', {'batch_id': 'OPT-missing'})
        assert workbench.execute('approve_strategy_optimization_candidate', {'command_key': 'approve'})['status'] == 'APPROVED_PENDING_ACTIVATION'
        assert [row[0] for row in calls] == ['create', 'status', 'list', 'resume', 'approve']
        assert calls[2] == ('list', page_request)
        assert app.paper_application._runtime.read_ledger()['new_enabled'] is False
    finally:
        app.close()
        lease.close()
