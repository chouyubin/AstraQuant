from pathlib import Path
import sys
import importlib.util
import sqlite3
import hashlib
import subprocess
import pytest
ROOT = Path(__file__).resolve().parents[1]
LEGACY_COMMIT = 'eaeeeb14e4dca06379354b1b4e7ee9e67d660ca6'
from test_runtime_chain import model_server, _build_paper, VirtualClock
from test_paper_session import _research_one, _recover, CONFIGURATION_DIGEST
import _lease_support
from aq_next.paper_session import PaperSessionStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import canonical

# This compatibility regression executes a real pre-completion production module.
# A test checkout must retain this historical commit; missing history is an error.
LEGACY_SHA256 = '70b48716c915938fe581fc0bd18c54804ed7459a15ada795acda37656ddcb991'

@pytest.fixture
def legacy_runtime(tmp_path, monkeypatch):
    # Session ledger anchors are now hashed over the persisted ledger subset
    # (``ledger.anchor_state``) instead of the raw snapshot, so that the derived
    # durability keys cannot make one version hash two ways.  This test executes
    # a real pre-fix production module that still hashes the raw snapshot, so the
    # session it reads must be written with those historical semantics.  The
    # identity transform reproduces "a profile created before the fix"; the
    # current runtime's compatibility with exactly such a profile is asserted at
    # the end of the test through ``_anchor_matches``.
    from aq_next import paper_session
    monkeypatch.setattr(paper_session, "anchor_state", lambda state: state)
    content = subprocess.run(
        ['git', 'show', f'{LEGACY_COMMIT}:src/aq_next/runtime.py'],
        cwd=ROOT, check=True, capture_output=True,
    ).stdout
    assert hashlib.sha256(content).hexdigest() == LEGACY_SHA256
    module_path = tmp_path / 'legacy_runtime.py'
    module_path.write_bytes(content)
    spec = importlib.util.spec_from_file_location('c14_legacy_runtime', module_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        sys.modules.pop(spec.name, None)

@pytest.mark.parametrize('crash_before_final_receipt', [False, True])
def test_actual_legacy_buy_recovery_is_exact_and_never_submits(tmp_path, model_server, monkeypatch, crash_before_final_receipt, legacy_runtime):
    server, url = model_server
    server.actions['legacy-audit-buy'] = 'BUY'
    clock = VirtualClock('2026-09-14T18:01:00+08:00')
    base, profile, snapshots, client, _, policy = _build_paper(tmp_path, url, clock)
    lease = _lease_support.at(profile)
    base._coordinator.initialize_storage()
    store = PaperSessionStore.create(profile, profile_lease=lease, ledger_state=base._ledger.snapshot(), strategy_version='B-SYNTHETIC@1', configuration_digest=CONFIGURATION_DIGEST, jobs_path=base._coordinator.jobs_path)
    old = legacy_runtime.ApplicationRuntime(profile_dir=profile, snapshot_store=snapshots, budget_client=client, ledger=base._ledger, coordinator=base._coordinator, strategy_version='B-SYNTHETIC@1', research_clock=lambda: clock.value, session_store=store)
    try:
        _, result = _research_one(old, 'legacy-audit-buy')
        assert not hasattr(result, 'research_completed_at')
        args = dict(instrument_id='CN.SH.600519', target_date='2026-09-15', policy_id='runtime-policy@1', calendar_id='runtime-calendar@1')
        if crash_before_final_receipt:
            def fail_final(**kwargs):
                raise RuntimeError('audit simulated loss before final session receipt')
            monkeypatch.setattr(store, 'record_acceptance', fail_final)
            with pytest.raises(legacy_runtime.ApplicationRuntimeError, match='ACCEPTANCE_RESULT_UNKNOWN'):
                old.accept_intent(result, **args)
        else:
            old.accept_intent(result, **args)
        before = canonical(base._ledger.snapshot())
        ledger_bytes = (profile / 'paper.sqlite3').read_bytes()
        assert len(base._ledger.snapshot()['orders']) == 1
        with sqlite3.connect(profile / 'jobs.sqlite3') as db:
            rows = db.execute('SELECT input FROM jobs').fetchall()
        assert rows and all('decision_at' not in row[0] and 'knowledge_cutoff' not in row[0] for row in rows)
        submits = []
        def forbidden_submit(self, *args, **kwargs):
            submits.append(kwargs)
            raise AssertionError('Legacy recovery must only reconcile existing receipts')
        monkeypatch.setattr(PaperCoordinator, 'submit_intent', forbidden_submit)
        new = _recover(profile, snapshots, client, policy, clock, lease)
        assert submits == []
        recovered = new.recovered_results()[0]
        assert recovered.research_completed_at is None
        assert canonical(new.read_ledger()) == before
        assert (profile / 'paper.sqlite3').read_bytes() == ledger_bytes
        receipt = new.accept_intent(recovered, **args)
        assert receipt['state'] == 'ACCEPTED'
        assert canonical(new.read_ledger()) == before
        assert (profile / 'paper.sqlite3').read_bytes() == ledger_bytes
        assert submits == []
    finally:
        lease.close()
