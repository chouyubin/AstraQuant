"""Controlled actual SDK + LangGraph/SQLite + product runner recovery seams."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, TypedDict

import pytest
from langchain_core.messages import HumanMessage
from aq_next.research.graph_checkpoints import CompatibleSqliteSaver as SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages

from aq_next.providers import budgeted
from aq_next.providers.budgeted import (
    BudgetKind, BudgetStore, ConsumptionPolicy, ReservationStatus,
    _MODEL_USAGE_POLICY_OWNER_ID,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.controlled_graph import (
    ControlledGraphError, ControlledTradingAgentsGraphRunner, _GraphCallBudget,
    _GraphUsageStore,
    _graph_error_code, _graph_llm_scope,
)
from aq_next.research.graph_receipts import GraphCallReceipts
from aq_next.runtime_paths import resource_root
from test_budgeted_provider import FakeResponse, _grant
from test_workbench import issued_application  # noqa: F401


def usage_store(tmp_path, *, profile_lease):
    store = BudgetStore(tmp_path / 'usage.sqlite3', profile_lease=profile_lease)
    grant = _grant(total='1', calls=1, tokens=128, currency='USER_MODEL_CALL_UNITS')
    store.register_grant(grant)
    model_config = LLMProviderConfig(
        provider_type='openai-compatible', base_url='http://127.0.0.1:9999/v1',
        quick_model='local-test-model', deep_model='local-test-model',
        deployment='USER_CONFIGURED_LOCAL', enabled=True,
        max_output_tokens=128, max_input_bytes=64_000,
    )
    store.ensure_model_usage_grant(
        grant.grant_id, grant.grant_version, grant.account_id,
        source_config=model_config, max_output_tokens=128, max_input_bytes=64_000,
    )
    return store


def receipts(store, run='controlled-execution'):
    policy = store.effective_policy('model-main-v1')

    def revalidate():
        current = store.effective_policy('model-main-v1')
        return {
            'policy_hash': current.event_hash,
            'max_input_bytes': current.max_input_bytes,
            'max_output_tokens': current.max_output_tokens,
            'enforce_budget': False,
        }

    usage_store = _GraphUsageStore(
        store, expected_policy_hash=policy.event_hash, revalidate=revalidate,
    )
    return GraphCallReceipts(store=usage_store, grant_id='model-main-v1', run_id=run,
        worst_case_cost='1', output_token_limit=128, enforce_budget=False,
        error_code=_graph_error_code)


def install_reply(monkeypatch, *, tool=False, failure=False):
    sent = []
    def opener(request, *, timeout):
        sent.append(request)
        if failure:
            raise TimeoutError('controlled transport uncertainty')
        message = {'role': 'assistant', 'content': 'Rating: Hold\nControlled research only.'}
        body = json.loads(request.data)
        schemas = {
            'ResearchPlan': {'recommendation': 'Hold', 'rationale': 'Controlled', 'strategic_actions': 'Hold'},
            'TraderProposal': {'action': 'Hold', 'reasoning': 'Controlled'},
            'PortfolioDecision': {'rating': 'Hold', 'executive_summary': 'Controlled', 'investment_thesis': 'Controlled'},
        }
        for entry in body.get('tools', []):
            name = entry.get('function', {}).get('name')
            if name in schemas:
                message = {'role': 'assistant', 'content': None, 'tool_calls': [{
                    'id': 'controlled-schema-id', 'type': 'function', 'function': {
                        'name': name, 'arguments': json.dumps(schemas[name])}}]}
        if tool:
            message = {'role': 'assistant', 'content': None, 'tool_calls': [{
                'id': 'original-tool-id', 'type': 'function',
                'function': {'name': 'lookup', 'arguments': '{"symbol":"600519.SH"}'}}]}
        response = FakeResponse({'id': 'original-reply-id', 'object': 'chat.completion',
            'created': 0, 'model': 'local-test-model', 'choices': [{'index': 0,
                'finish_reason': 'tool_calls' if 'tool_calls' in message else 'stop', 'message': message}],
            'usage': {'prompt_tokens': 3, 'completion_tokens': 4, 'total_tokens': 7}})
        response.headers = {'Content-Type': 'application/json', 'X-Private-Header': 'never-persist-header'}
        response.close = lambda: setattr(response, 'closed', True)
        return response
    monkeypatch.setattr(budgeted, '_default_opener', opener)
    return sent


@contextmanager
def sdk(monkeypatch, journal):
    monkeypatch.syspath_prepend(str(resource_root() / 'vendor'))
    from tradingagents.llm_clients import create_llm_client
    module = SimpleNamespace(create_llm_client=create_llm_client)
    with _graph_llm_scope(module, base_url='http://127.0.0.1:9999/v1',
        api_key='controlled-unused-key', max_input_bytes=64_000,
        timeout_seconds=2.0, receipts=journal):
        llm = module.create_llm_client(provider='openai_compatible', model='local-test-model',
            base_url='http://127.0.0.1:9999/v1', max_retries=0, max_tokens=128,
            callbacks=[journal]).get_llm()
        assert llm.cache is False
        yield llm


def request_id(sent, run='controlled-execution'):
    request = sent[0]
    identity = json.dumps(['POST', request.full_url, hashlib.sha256(request.data).hexdigest()],
                          separators=(',', ':'))
    return run + ':http:' + hashlib.sha256(identity.encode()).hexdigest()


def test_complete_sdk_tool_reply_reopens_without_new_dispatch_or_usage(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch, tool=True)
    tools = [{'type': 'function', 'function': {'name': 'lookup', 'description': 'read frozen snapshot',
        'parameters': {'type': 'object', 'properties': {'symbol': {'type': 'string'}}, 'required': ['symbol']}}}]
    with sdk(monkeypatch, receipts(store)) as llm:
        first = llm.bind_tools(tools).invoke('frozen prompt')
    reopened = BudgetStore(store.path, profile_lease=profile_lease)
    restored = receipts(reopened)
    with sdk(monkeypatch, restored) as llm:
        second = llm.bind_tools(tools).invoke('frozen prompt')
    assert len(sent) == 1
    assert first.tool_calls == second.tool_calls == [{'name': 'lookup', 'args': {'symbol': '600519.SH'},
        'id': 'original-tool-id', 'type': 'tool_call'}]
    assert first.usage_metadata == second.usage_metadata
    assert second.usage_metadata['output_tokens'] == 4
    assert restored.replayed_calls == 1 and restored.network_calls == 0
    saved = reopened.reservation('model-main-v1', request_id(sent))
    assert saved.status is ReservationStatus.SUCCEEDED and saved.output_tokens == 4
    assert 'original-tool-id' in saved.output
    assert 'never-persist-header' not in saved.output and 'controlled-unused-key' not in saved.output
    assert reopened.state('model-main-v1').used_calls == 1


class Messages(TypedDict):
    messages: Annotated[list, add_messages]


def checkpoint_graph(llm, path, visits, *, crash_after_reply=False):
    builder = StateGraph(Messages)
    def node(state):
        visits.append('node')
        reply = llm.invoke(state['messages'])
        if crash_after_reply:
            raise RuntimeError('controlled crash after durable model reply, before node checkpoint')
        return {'messages': [reply]}
    builder.add_node('research', node)
    builder.add_edge(START, 'research')
    builder.add_edge('research', END)
    return builder


def test_model_receipt_to_node_checkpoint_crash_resumes_with_same_actual_reply(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    checkpoint = str(tmp_path / 'graph-checkpoints' / 'graph.sqlite3')
    config = {'configurable': {'thread_id': 'same-execution'}}
    visits = []
    with sdk(monkeypatch, receipts(store)) as llm, SqliteSaver.from_conn_string(checkpoint, profile_lease=profile_lease) as saver:
        graph = checkpoint_graph(llm, checkpoint, visits, crash_after_reply=True).compile(checkpointer=saver)
        with pytest.raises(RuntimeError, match='controlled crash'):
            graph.invoke({'messages': [HumanMessage(content='original snapshot prompt')]}, config)
    restored = receipts(BudgetStore(store.path, profile_lease=profile_lease))
    with sdk(monkeypatch, restored) as llm, SqliteSaver.from_conn_string(checkpoint, profile_lease=profile_lease) as saver:
        graph = checkpoint_graph(llm, checkpoint, visits).compile(checkpointer=saver)
        state = graph.invoke(None, config)
        assert state['messages'][-1].content == 'Rating: Hold\nControlled research only.'
        assert graph.get_state(config).next == ()
    assert len(sent) == 1 and len(visits) == 2
    assert restored.network_calls == 0 and restored.replayed_calls == 1
    assert store.state('model-main-v1').used_calls == 1


def test_completed_checkpoint_reopen_does_not_run_a_node_or_model(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    checkpoint = str(tmp_path / 'graph-checkpoints' / 'complete.sqlite3')
    config = {'configurable': {'thread_id': 'complete-before-product-record'}}
    visits = []
    with sdk(monkeypatch, receipts(store)) as llm, SqliteSaver.from_conn_string(checkpoint, profile_lease=profile_lease) as saver:
        first = checkpoint_graph(llm, checkpoint, visits).compile(checkpointer=saver).invoke(
            {'messages': [HumanMessage(content='original snapshot prompt')]}, config)
    restored = receipts(BudgetStore(store.path, profile_lease=profile_lease))
    with sdk(monkeypatch, restored) as llm, SqliteSaver.from_conn_string(checkpoint, profile_lease=profile_lease) as saver:
        second = checkpoint_graph(llm, checkpoint, visits).compile(checkpointer=saver).invoke(None, config)
    assert second == first and visits == ['node'] and len(sent) == 1
    assert restored.network_calls == restored.replayed_calls == 0


def test_uncertain_dispatch_cannot_be_sent_again(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch, failure=True)
    with sdk(monkeypatch, receipts(store)) as llm:
        with pytest.raises(Exception) as failure:
            llm.invoke('original snapshot prompt')
        assert _graph_error_code(failure.value) == 'GRAPH_MODEL_TIMEOUT'
    assert store.reservation('model-main-v1', request_id(sent)).status is ReservationStatus.INDETERMINATE
    leaked = install_reply(monkeypatch)  # If dispatch leaked this would return a successful answer.
    with sdk(monkeypatch, receipts(BudgetStore(store.path, profile_lease=profile_lease))) as llm:
        with pytest.raises(Exception) as repeated:
            llm.invoke('original snapshot prompt')
        assert _graph_error_code(repeated.value) == 'GRAPH_MODEL_REQUEST_ALREADY_RECORDED'
        with pytest.raises(Exception) as fallback:
            llm.invoke('changed fallback prompt after uncertainty')
        assert _graph_error_code(fallback.value) == 'GRAPH_MODEL_REQUEST_ALREADY_RECORDED'
    assert leaked == []
    assert len(sent) == 1 and store.state('model-main-v1').used_calls == 1


def test_revoke_also_denies_http_receipt_replay_and_distinct_commands_have_distinct_usage(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    for run in ('execution-a', 'execution-b'):
        with sdk(monkeypatch, receipts(store, run)) as llm:
            llm.invoke('same actual prompt')
    assert len(sent) == 2 and store.state('model-main-v1').used_calls == 2
    store.revoke_grant('model-main-v1')
    with sdk(monkeypatch, receipts(store, 'execution-a')) as llm:
        with pytest.raises(Exception) as refused:
            llm.invoke('same actual prompt')
        assert _graph_error_code(refused.value) == 'GRAPH_MODEL_BUDGET_GRANT_REVOKED'
    assert len(sent) == 2


def observed_snapshot(tmp_path, *, profile_lease):
    from aq_next.data.snapshots import SnapshotStore, SourceOrigin
    from test_free_market_data import _provider
    # The parser reads the turnover columns unconditionally, so a row without
    # them fails closed as FREE_DATA_SCHEMA_CHANGED rather than importing a bar
    # with an unknown turnover.
    provider = _provider([{'股票名称': '受控测试', '股票代码': '600519', '日期': '2026-09-16',
        '开盘': 10, ' 收盘': 10, '最高': 11, '最低': 9, '成交量': 1000,
        '成交额': 10000, '换手率': 0.01}])
    raw = provider.fetch_daily(('600519.SH',), begin='20260916', end='20260917', adjusted=False)
    adjusted = provider.fetch_daily(('600519.SH',), begin='20260916', end='20260917', adjusted=True)
    document = provider.snapshot_document(raw, adjusted, snapshot_id='controlled-graph', revision_id='r1',
        snapshot_at=datetime.fromisoformat('2026-09-16T18:00:00+08:00'),
        observed_at=datetime.fromisoformat('2026-09-16T17:00:00+08:00'))
    return SnapshotStore(tmp_path / 'imports', profile_lease=profile_lease).import_json(document,
        knowledge_cutoff=datetime.fromisoformat('2026-09-16T18:00:00+08:00'), source_origin=SourceOrigin.OBSERVED_FREE)


def runner(tmp_path, store, *, profile_lease, model='local-test-model', provider_id='CONTROLLED_MODEL',
           model_location='LOCAL', grant_id='model-main-v1'):
    capability = SimpleNamespace(provider_id=provider_id, protocol='openai-chat-completions',
        model_location=model_location, config=SimpleNamespace(timeout=2.0, max_input_bytes=64_000),
        graph_connection=lambda: ('http://127.0.0.1:9999/v1', model, 'controlled-unused-key'))
    return ControlledTradingAgentsGraphRunner(resource_root() / 'vendor' / 'tradingagents',
        capability=capability, profile=tmp_path, budget_store=store, budget_grant_id=grant_id,
        budget_request_cost='2', budget_output_tokens=128, enforce_budget=False,
        profile_lease=profile_lease)


def bind_controlled_graph_usage_owner(monkeypatch):
    """Issue a controlled current-policy context for graph recovery tests only."""
    def context(self):
        grant = self._budget_store.grant(self._budget_grant_id)
        policy = self._budget_store.effective_policy(self._budget_grant_id)
        if (
            grant.kind is not BudgetKind.MODEL
            or grant.currency != 'USER_MODEL_CALL_UNITS'
            or policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
            or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
        ):
            raise ControlledGraphError('GRAPH_MODEL_POLICY_OWNER_REQUIRED')
        return {
            'policy_hash': policy.event_hash,
            'grant_version': grant.grant_version,
            'account_id': grant.account_id,
            'max_input_bytes': policy.max_input_bytes,
            'max_output_tokens': policy.max_output_tokens,
            'timeout_seconds': 2.0,
            'max_response_bytes': 2_000_000,
            'enforce_budget': False,
        }

    monkeypatch.setattr(ControlledTradingAgentsGraphRunner, '_graph_usage_context', context)


def test_graph_runner_requires_the_account_and_credential_owner_before_dispatch(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    snapshot = observed_snapshot(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    with pytest.raises(ControlledGraphError, match='GRAPH_MODEL_ACCOUNT_OWNER_REQUIRED'):
        runner(tmp_path, store, profile_lease=profile_lease).run(
            snapshot=snapshot, symbol='600519.SH', execution_id='unbound-account',
        )
    assert sent == []
    assert store.state('model-main-v1').used_calls == 0


def test_real_vendor_runner_keeps_complete_checkpoint_and_binds_current_model(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = usage_store(tmp_path, profile_lease=profile_lease)
    bind_controlled_graph_usage_owner(monkeypatch)
    snapshot = observed_snapshot(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    first, evidence = runner(tmp_path, store, profile_lease=profile_lease).run(snapshot=snapshot, symbol='600519.SH', execution_id='same-command')
    assert evidence['recovery'] == 'LANGGRAPH_SQLITE_WITH_MODEL_HTTP_RECEIPTS'
    count = len(sent)
    assert count > 0 and evidence['model_network_calls'] == count
    second, replay = runner(tmp_path, BudgetStore(store.path, profile_lease=profile_lease), profile_lease=profile_lease).run(
        snapshot=snapshot, symbol='600519.SH', execution_id='same-command')
    assert second == first
    assert second.model_manifest['scope_status'] == 'EXPLICIT_BOUNDED_RESEARCH'
    assert second.model_manifest['omitted_report_fields'] == ['sentiment_report', 'news_report', 'fundamentals_report']
    assert len(sent) == count and replay['model_network_calls'] == replay['model_receipt_replays'] == 0
    assert store.state('model-main-v1').used_calls == count
    assert list((tmp_path / 'research-graph' / 'executions').rglob('*.db'))
    with pytest.raises(ControlledGraphError, match='GRAPH_RECOVERY_BINDING_CONFLICT'):
        runner(tmp_path, store, profile_lease=profile_lease, model='changed-model').run(
            snapshot=snapshot, symbol='600519.SH', execution_id='same-command')
    assert len(sent) == count


@pytest.mark.parametrize('changed', [dict(provider_id='different-provider'),
    dict(model_location='REMOTE'), dict(grant_id='different-model-grant')])
def test_incomplete_product_record_cannot_relabel_completed_checkpoint(tmp_path, monkeypatch, changed, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    bind_controlled_graph_usage_owner(monkeypatch)
    from dataclasses import replace
    store = usage_store(tmp_path, profile_lease=profile_lease)
    if 'grant_id' in changed:
        changed_grant = replace(_grant(total='1', calls=1, tokens=16,
            currency='USER_MODEL_CALL_UNITS'), grant_id=changed['grant_id'],
            account_id='different-model-account')
        store.register_grant(changed_grant)
        # Give the attempted replacement its own current owner-issued policy,
        # so this case reaches the graph recovery binding check instead of
        # stopping at the earlier model-policy owner gate.
        model_config = LLMProviderConfig(
            provider_type='openai-compatible', base_url='http://127.0.0.1:9999/v1',
            quick_model='local-test-model', deep_model='local-test-model',
            deployment='USER_CONFIGURED_LOCAL', enabled=True,
            max_output_tokens=128, max_input_bytes=64_000,
        )
        store.ensure_model_usage_grant(
            changed_grant.grant_id, changed_grant.grant_version,
            changed_grant.account_id, source_config=model_config,
            max_output_tokens=128, max_input_bytes=64_000,
        )
    snapshot = observed_snapshot(tmp_path, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    runner(tmp_path, store, profile_lease=profile_lease).run(snapshot=snapshot, symbol='600519.SH', execution_id='same-command')
    count = len(sent)
    with pytest.raises(ControlledGraphError, match='GRAPH_RECOVERY_BINDING_CONFLICT'):
        runner(tmp_path, BudgetStore(store.path, profile_lease=profile_lease), profile_lease=profile_lease, **changed).run(
            snapshot=snapshot, symbol='600519.SH', execution_id='same-command')
    assert len(sent) == count and store.state('model-main-v1').used_calls == count
    if 'grant_id' in changed:
        assert store.state(changed['grant_id']).used_calls == 0


def test_legacy_text_graph_receipt_remains_unrecoverable_and_never_resends(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    from langchain_core.callbacks import CallbackManager
    from langchain_core.outputs import Generation, LLMResult
    store = usage_store(tmp_path, profile_lease=profile_lease)
    snapshot = observed_snapshot(tmp_path, profile_lease=profile_lease)
    bind_controlled_graph_usage_owner(monkeypatch)
    old_id = hashlib.sha256(b'old-command').hexdigest() + ':' + snapshot.content_hash + ':600519.SH:2026-09-16'
    policy_hash = store.effective_policy('model-main-v1').event_hash
    budget = _GraphCallBudget(store=store, grant_id='model-main-v1', worst_case_cost='2',
        output_token_limit=128, run_id=old_id, enforce_budget=False,
        expected_policy_hash=policy_hash)
    call = CallbackManager([budget]).on_llm_start({}, ['old prompt'])[0]
    call.on_llm_end(LLMResult(generations=[[Generation(text='old text-only result')]]))
    sent = install_reply(monkeypatch)
    with pytest.raises(ControlledGraphError, match='GRAPH_MODEL_REQUEST_ALREADY_RECORDED'):
        runner(tmp_path, store, profile_lease=profile_lease).run(snapshot=snapshot, symbol='600519.SH', execution_id='old-command')
    assert sent == [] and store.state('model-main-v1').used_calls == 1


def test_default_full_graph_validation_is_kept_and_bounded_scope_cannot_hide_selected_report():
    from aq_next.research.engine import TradingAgentsResearchAdapter
    from test_confidence_source import GRAPH_STATE
    adapter = TradingAgentsResearchAdapter()
    state = {**GRAPH_STATE, 'sentiment_report': '', 'news_report': '', 'fundamentals_report': ''}
    args = dict(instrument_id='CN.SH.600519', dataset_revision_id='r1', as_of_time='2026-09-16T18:00:00+08:00')
    with pytest.raises(ValueError, match='MISSING fields'):
        adapter.from_graph_state(state, **args)
    scoped = adapter.from_graph_state(state, **args, analyst_scope=('market',))
    assert scoped.news_view == scoped.sentiment_view == scoped.fundamental_view == '未运行此分析角色；此维度没有模型报告。'
    assert scoped.analyst_reports['fundamental'] == scoped.analyst_reports['news'] == scoped.analyst_reports['sentiment'] == ''
    with pytest.raises(ValueError, match='MISSING fields: market_report'):
        adapter.from_graph_state({**state, 'market_report': ''}, **args, analyst_scope=('market',))
    with pytest.raises(ValueError, match='MISSING debate evidence'):
        adapter.from_graph_state({**state, 'investment_debate_state': {'bull_history': 'bull', 'bear_history': ''}},
            **args, analyst_scope=('market',))


def test_checkpoint_serializer_blocks_unlisted_constructors_and_pickle(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    import ormsgpack
    from langgraph.checkpoint.serde import jsonplus
    attempted_imports = []
    def refuse_import(module):
        attempted_imports.append(module)
        pytest.fail('unlisted checkpoint constructor must not be imported')
    monkeypatch.setattr(jsonplus, 'importlib', SimpleNamespace(import_module=refuse_import))
    with SqliteSaver.from_conn_string(
        tmp_path / 'graph-checkpoints' / 'checkpoint.db', profile_lease=profile_lease,
    ) as saver:
        unsafe_json = {'lc': 2, 'type': 'constructor', 'id': ['builtins', 'eval'], 'args': ['1 + 1']}
        assert saver.serde.loads_typed(('json', json.dumps(unsafe_json).encode())) == unsafe_json
        payload = ormsgpack.packb(ormsgpack.Ext(jsonplus.EXT_CONSTRUCTOR_POS_ARGS,
            ormsgpack.packb(('builtins', 'eval', ('1 + 1',)))))
        assert saver.serde.loads_typed(('msgpack', payload)) in (('1 + 1',), ['1 + 1'])
        with pytest.raises(NotImplementedError):
            saver.serde.loads_typed(('pickle', b'controlled-not-a-pickle'))
    assert attempted_imports == []


def graph_bench(application, snapshot):
    from aq_next.workbench import Workbench
    bench = Workbench(application.profile_dir, application=application)
    bench.snapshots[snapshot.snapshot_id] = snapshot
    return bench


def graph_payload(snapshot):
    return {'command_key': 'product-command', 'snapshot_id': snapshot.snapshot_id,
            'task_id': 'controlled-task', 'expires_at': '2026-09-16T18:01:00+08:00',
            'symbols': ['600519.SH']}


def test_actual_product_reopen_after_completed_graph_before_record(monkeypatch, issued_application):
    profile_lease = issued_application._profile_lease
    store = usage_store(issued_application.profile_dir, profile_lease=profile_lease)
    bind_controlled_graph_usage_owner(monkeypatch)
    snapshot = observed_snapshot(issued_application.profile_dir, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    issued_application._graph_runner = runner(
        issued_application.profile_dir, store, profile_lease=profile_lease
    )
    bench = graph_bench(issued_application, snapshot)
    def crash_before_record(_record):
        raise RuntimeError('controlled crash before product record commit')
    monkeypatch.setattr(bench.graph_record_store, 'put', crash_before_record)
    with pytest.raises(RuntimeError, match='before product record commit'):
        bench._research_with_graph(graph_payload(snapshot))
    assert bench.graph_record_store.list() == ()
    count = len(sent)
    assert count > 0
    reopened = graph_bench(issued_application, snapshot)
    result = reopened._research_with_graph(graph_payload(snapshot))
    assert result['status'] == 'COMPLETED' and len(result['graph_records']) == 1
    assert result['graph_records'][0]['graph_evidence']['model_network_calls'] == 0
    assert len(sent) == count and store.state('model-main-v1').used_calls == count
    issued_application._graph_runner = None
    assert graph_bench(issued_application, snapshot)._research_with_graph(graph_payload(snapshot)) == result


def test_two_product_callers_return_same_authoritative_graph_record(tmp_path, monkeypatch, issued_application):
    profile_lease = issued_application._profile_lease
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    store = usage_store(issued_application.profile_dir, profile_lease=profile_lease)
    bind_controlled_graph_usage_owner(monkeypatch)
    snapshot = observed_snapshot(issued_application.profile_dir, profile_lease=profile_lease)
    sent = install_reply(monkeypatch)
    actual = runner(issued_application.profile_dir, store, profile_lease=profile_lease)
    barrier = Barrier(2)
    class BothCompletedGraphs:
        def run(self, **kwargs):
            result = actual.run(**kwargs)
            barrier.wait(timeout=10)
            return result
    issued_application._graph_runner = BothCompletedGraphs()
    benches = [graph_bench(issued_application, snapshot) for _ in range(2)]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(bench._research_with_graph, graph_payload(snapshot)) for bench in benches]
        results = [future.result(timeout=15) for future in futures]
    assert results[0] == results[1]
    assert len(benches[0].graph_record_store.list()) == 1
    assert results[0]['graph_records'][0] == benches[1].graph_record_store.list()[0]
    assert len(sent) > 0 and store.state('model-main-v1').used_calls == len(sent)
