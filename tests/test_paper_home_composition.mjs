// The actual Paper composition is exercised with local DTOs only. Fetch is
// replaced entirely; no profile, account, provider, or real funds are used.
import assert from 'node:assert/strict';
import test from 'node:test';

const windowListeners = new Map();
globalThis.window = {
  location:{search:'?mode=paper',hash:'#/home'},
  addEventListener(type, listener) {
    const items = windowListeners.get(type) || [];
    items.push(listener);
    windowListeners.set(type, items);
  },
  __AQN_TOKEN:'',
};
globalThis.crypto ??= {randomUUID: () => 'paper-home-fixture'};
const listeners = new Map();
let marketPanel = null;
let researchPanel = null;
globalThis.document = {
  visibilityState:'visible',
  getElementById: () => null,
  querySelector: selector => selector === '[data-home-market-panel]' ? marketPanel
    : selector === '[data-paper-home-research]' ? researchPanel
      : selector === '[data-paper-home-discussion]' ? researchPanel?.dialogue ?? null : null,
  querySelectorAll: () => [],
  addEventListener(type, listener) {
    const previous = listeners.get(type);
    listeners.set(type, previous ? event => Promise.all([previous(event), listener(event)]) : listener);
  },
  removeEventListener() {},
};

const calls = [];
const marketCalls = () => calls.filter(({url}) => url.startsWith('/api/market-data'));
let fixture;
let localChatResponder = () => response({error:'UNEXPECTED_CHAT_REQUEST'}, 500);
let localWatchlist = [];
let marketResponder = () => response({error:'UNEXPECTED_MARKET_REQUEST'}, 500);
let paperRoleResponder = () => response({
  status:'COMPLETED',assistant_message:{content:'只回答方法问题。'},
});
function response(body, status = 200) {
  return {ok: status >= 200 && status < 300,status,async json() { return body; }};
}
globalThis.fetch = async (url, init = {}) => {
  calls.push({url:String(url),init});
  if (url === '/api/workbench') return response(fixture);
  if (url === '/api/workbench/paper_role_ask') return paperRoleResponder(String(url), init);
  if (['/api/workbench/home_personal_chat', '/api/workbench/home_personal_chat_options',
    '/api/workbench/home_thread_create', '/api/workbench/home_thread_open'].includes(url)) {
    return localChatResponder(String(url), init);
  }
  if (url === '/api/display-preferences') {
    const request = JSON.parse(init.body);
    if (request.candidate_symbols) {
      assert.deepEqual(request.expected_candidate_symbols, []);
      assert.deepEqual(request.candidate_symbols, ['600519.SH']);
      return response({chart_watchlist:localWatchlist, candidate_symbols:request.candidate_symbols});
    }
    const {watchlist_symbol, watchlist_present, expected_watchlist} = request;
    if (expected_watchlist && JSON.stringify(expected_watchlist) !== JSON.stringify(localWatchlist)) {
      return response({error:'DISPLAY_WATCHLIST_CHANGED'}, 409);
    }
    localWatchlist = watchlist_present ? [...new Set([...localWatchlist, watchlist_symbol])]
      : localWatchlist.filter(symbol => symbol !== watchlist_symbol);
    return response({chart_watchlist:localWatchlist});
  }
  if (String(url).startsWith('/api/market-data')) return marketResponder(String(url), init);
  return response({error:'UNEXPECTED_REQUEST'}, 500);
};

const {
  renderHome, selectHomeMarketProvider, selectHomeInterval, selectHomeSymbol, setPaperChartWatchlistSymbol, initHomeRuntimePolicies,
  homeConversationActions, __resetHomeRuntimeForTest,
} = await import('../src/aq_next/static/js/views/home.js');
const {refresh} = await import('../src/aq_next/static/js/terminal/store.js');
const {captureDraft, restoreDraft} = await import('../src/aq_next/static/js/terminal/draft.js');
const {renderFirstModelSetupCard, firstModelSetupActions, paperHomeChartSymbols} = await import('../src/aq_next/static/js/views/home.js');
const {renderStrategyEditor, renderSandboxWatchlistCapsule} = await import('../src/aq_next/static/js/views/local-sandbox.js');

test('first setup offers cloud shortcuts and the watchlist accepts Chinese names before enabling the sandbox', () => {
  firstModelSetupActions.reset();
  const deepseek = renderFirstModelSetupCard({});
  assert.match(deepseek, /第 1 步：连接 AI 模型/);
  assert.match(deepseek, /data-first-model-mode="remote" aria-pressed="true"/);
  assert.match(deepseek, /data-first-model-choice="deepseek-chat"/);
  assert.match(deepseek, /data-first-model-choice="deepseek-reasoner"/);
  firstModelSetupActions.setPreset('mimo');
  assert.match(renderFirstModelSetupCard({}), /data-first-model-choice="mimo-v2.6-flash"/);
  firstModelSetupActions.reset();
  const watch = paperHomeChartSymbols({local_sandbox:{enabled:false}}, '');
  assert.match(watch, /中文名或沪深代码/);
  assert.match(watch, /data-sandbox-chart-candidates/);
});

test('strategy editor expresses batches in Chinese and retains separate price or percentage choices', () => {
  const html = renderStrategyEditor({symbol:'600519.SH', batch_plan:[{quantity:100, note:'<低吸>'}, '第二批'],
    stop_loss_pct:5, take_profit_price:10});
  assert.match(html, /股数：100，说明：&lt;低吸&gt;\n第二批/);
  assert.match(html, /name="threshold-600519.SH-stop_loss" value="pct" checked/);
  assert.match(html, /name="threshold-600519.SH-take_profit" value="price" checked/);
  assert.match(renderSandboxWatchlistCapsule('600519.SH'), /title="开启此股盯盘"/);
});
const accountId = 'paper-home-fixture';
const configDigest = 'a'.repeat(64);
const yahoo = {
  provider_id:'YAHOO_FINANCE', adapter_provider_id:'yfinance-yahoo-finance@1.4.1',
  provider_contract_id:'yahoo-finance-ashare-daily-research-v1',
  display:true, adapter_status:'RESEARCH_ADAPTER_READY', connection_mode:'http', auth_mode:'none',
};
const efinance = {
  provider_id:'EFINANCE', adapter_provider_id:'efinance-eastmoney@0.5.9',
  provider_contract_id:'efinance-eastmoney@0.5.9',
  display:true, adapter_status:'RESEARCH_ADAPTER_READY', connection_mode:'http', auth_mode:'none',
};
const setup = {status:'INITIALIZED',can_initialize:false,account:{account_id:accountId,initial_cash:'100000.00'}};
const configuration = {status:'CONFIGURED',configuration:{
  account_id:accountId,digest:configDigest,strategy_version:'paper-single@1',symbols:['600000.SH','000001.SZ'],
}};
const assembly = {status:'ASSEMBLED',assembly:{account_id:accountId,configuration_digest:configDigest}};
const baseLedger = {
  account_id:accountId, version:8, initial_cash:'100000.00', available_cash:'66000.00',
  cash:'66000.00', realized_pnl:'123.00', new_enabled:true, paused:false,
  lots:[
    {instrument_id:'CN.SH.600000',quantity:100,cost:'1000.00'},
    {instrument_id:'600000.SH',quantity:200,cost:'2400.00'},
    {instrument_id:'CN.SZ.000001',quantity:100,cost:'1000.00'},
    {instrument_id:'CN.SH.600001',quantity:0,cost:'0.00'},
  ],
  orders:{},
};
const portfolio = {
  schema:'AQN-INDICATIVE-PORTFOLIO/1',status:'INDICATIVE',ledger_version:8,
  display_only:true,execution_authority:false,net_asset_estimate:'102420.17',
  unrealized_pnl_estimate:'451.92',positions:[],
};
const ready = {model:true,data:true,clock:true,fill:true,policy:true};
const unready = {model:false,data:false,clock:false,fill:false,policy:false};
const base = {
  stage:'ENGINEERING_VALIDATION',user_paper_uat:'NOT_READY',broker_enabled:false,live_enabled:false,
  snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:ready,validation:null,
  application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false,
    scheduler_worker:{enabled:true,running:true}},
  runtime:{ledger_capability:true,strategy_version:'runtime-paper@1',ledger:baseLedger},
  scheduler:{plan_state:'ACTIVE',process_state:'RUNNING'},
  account_setup:setup,account_configuration:configuration,account_assembly:assembly,
  model_settings:{enabled:true},data_sources:[yahoo,efinance],
  research_team:{status:'NO_TEAM_RUN_YET',latest_run:null,roles_latest:[]},
  portfolio,
};

async function setState(fields, {reset = true} = {}) {
  if (reset) {
    __resetHomeRuntimeForTest();
    selectHomeInterval('1d');
    calls.length = 0;
    marketPanel = null;
    researchPanel = null;
    marketResponder = () => response({error:'UNEXPECTED_MARKET_REQUEST'}, 500);
    paperRoleResponder = () => response({
      status:'COMPLETED',assistant_message:{content:'只回答方法问题。'},
    });
  }
  fixture = structuredClone({...base,...fields});
  const workbench = await refresh();
  assert.deepEqual(workbench, fixture, 'fixture must satisfy the Workbench DTO guard');
  return workbench;
}

function metric(html, key, label, value) {
  const match = html.match(new RegExp(`data-pnl="${key}"[^>]*>([\\s\\S]*?)</div>`));
  assert.ok(match, key);
  assert.ok(match[1].includes(`<span>${label}</span>`), key);
  assert.ok(match[1].includes(`>${value}</strong>`), key);
  return match[1];
}

function pricePayload(source = yahoo, symbol = '600000.SH', interval = '1d') {
  const [number, exchange] = symbol.split('.');
  const bar = {time:'2026-11-20',open:'10.20',high:'12.20',low:'9.80',close:'11.80',volume:2400};
  return {
    symbol,instrument_id:`CN.${exchange}.${number}`,interval,bars:[bar],
    quote:{last:bar.close,as_of:bar.time,change:'1.60',change_pct:'15.69'},
    data:{
      provider:source.adapter_provider_id,provider_id:source.adapter_provider_id,source_key:source.provider_id,
      provider_contract_id:source.provider_contract_id,display:true,display_only:true,execution_evidence:false,
      paper_data_eligible:false,paper_eligibility:'NOT_QUALIFIED',delay_label:'DELAYED_30M',
      fresh_at:'2026-11-20T09:00:00Z',
    },
  };
}

function mountHistoryFixture(root, threadId, activeAccount = accountId) {
  const previousStorage = window.localStorage;
  window.localStorage = {getItem: key => key === 'aqn:home-thread:' + activeAccount ? threadId : null,
    setItem() {}, removeItem() {}};
  const fields = new Map();
  const sessions = {
    dataset:{homeSessions:activeAccount}, classList:{add() {}}, addEventListener() {},
    querySelector(selector) {
      if (!fields.has(selector)) fields.set(selector, {addEventListener() {}});
      return fields.get(selector);
    },
  };
  const query = root.querySelector;
  root.querySelector = selector => selector === '[data-home-sessions]' ? sessions : query(selector);
  return () => { window.localStorage = previousStorage; };
}

function simulatePanel() {
  const attributes = new Map();
  const elements = new Map(['[data-market-source-status]','[data-market-evidence]','[data-market-body]']
    .map(key => [key,{textContent:'previous read'}]));
  return {
    elements,attributes,outerHTML:'',
    querySelector: selector => elements.get(selector),
    setAttribute: (key, value) => attributes.set(key,value),
  };
}

test('actual Paper shows a disabled first-setup control and makes no unverified account or history requests', async () => {
  const state = await setState({
    stage:'ACCOUNT_SETUP_NOT_READY',readiness:unready,
    application:{...base.application,status:'NOT_READY',scheduler_worker:{enabled:false,running:false}},
    runtime:null,scheduler:null,portfolio:null,
    account_setup:{status:'NOT_INITIALIZED',can_initialize:true,account:null},
    account_configuration:{status:'UNCONFIGURED',configuration:null},
    account_assembly:{status:'NOT_ASSEMBLED',assembly:null},
    strategy_workspace:{strategy:{account_id:'another-paper-account'},messages:[{
      sender_type:'AGENT',content:'另一账户的历史不得显示。',request_id:'HOME-other-account:assistant',
      evidence:{home_conversation:{origin:'MODEL'}},
    }]},
  });
  assert.equal(selectHomeMarketProvider('EFINANCE'), false);
  const requestsBeforePage = calls.length;
  const html = await renderHome(state);
  await initHomeRuntimePolicies({root:{querySelector: () => null}});
  assert.equal(calls.length,requestsBeforePage,'the disabled gate adds no account, chat, or history request');
  assert.deepEqual(calls.map(call => call.url), ['/api/workbench']);
  assert.doesNotMatch(html, /data-home-chat-scroll|首页团队对话|一键启动模拟盘/);
  assert.equal((html.match(/<textarea[^>]+data-home-chat-input="message"/g) || []).length, 1);
  assert.match(html, /home-control-disabled/);
  assert.match(html, /请先完成首次模拟账户设置/);
  assert.match(html, /前往完成首次账户设置/);
  const controlGate = html.match(/<section\b[^>]*home-control-disabled[^>]*>[\s\S]*?<\/section>/)?.[0];
  assert.ok(controlGate, 'the no-ledger setup control is present');
  assert.doesNotMatch(controlGate, /aria-disabled/, 'the setup route is not disabled by its section');
  const setupRoute = html.match(/<button\b[^>]*data-act="nav"[^>]*data-view="setup"[^>]*>前往完成首次账户设置<\/button>/)?.[0];
  assert.ok(setupRoute, 'the first-setup destination remains a button in the normal route');
  assert.match(setupRoute, /data-act="nav"[^>]*data-view="setup"/);
  assert.doesNotMatch(setupRoute, /\sdisabled(?:\s|=|>)/,
    'the first-setup route remains enabled');
  const runtimeControls = [...html.matchAll(/<button\b[^>]*data-act="(?:pause|resume|stop|research-now)"[^>]*>/g)];
  assert.ok(runtimeControls.every(([button]) => /\sdisabled(?:\s|=|>)/.test(button)),
    'an unverified account cannot expose an enabled Paper runtime action');
  assert.match(html, /data-view="setup"/);
  assert.match(html, /href="\/settings\.html#model-config-title"/);
  assert.doesNotMatch(html, /另一账户的历史不得显示/);
  assert.match(html, /请选择行情来源/);
  assert.match(html, /暂无自选/);
  assert.match(html, /添加自选后查看日 K/);
  assert.match(html, /尚无研究回执/);
  assert.match(html, /data-view="setup"/);
  assert.match(html, /data-market-provider[^>]* disabled/);
  assert.equal((html.match(/data-paper-home-role=/g) || []).length, 5);
  metric(html, 'net-assets', '账户净资产', '暂不可用');
  metric(html, 'positions', '当前持仓', '暂不可用');

  const unledgeredInitialized = await setState({
    stage:'ACCOUNT_SETUP_NOT_READY',readiness:unready,
    application:{...base.application,status:'NOT_READY',scheduler_worker:{enabled:false,running:false}},
    runtime:null,scheduler:null,portfolio:null,
    account_setup:{status:'INITIALIZED',can_initialize:false,account:{account_id:accountId,initial_cash:'100000.00'}},
    account_configuration:{status:'UNCONFIGURED',configuration:null},
    account_assembly:{status:'NOT_ASSEMBLED',assembly:null},
    strategy_workspace:{strategy:{account_id:'another-paper-account'},messages:[]},
  });
  const callsBeforeAttempt = calls.length;
  const input = {value:'请解释另一账户的历史'};
  const root = {querySelector: selector => selector === '[data-home-chat-input="message"]' ? input : null};
  await homeConversationActions['send-message'](root);
  assert.equal(calls.length,callsBeforeAttempt,
    'an initialized profile without a matching current ledger cannot send chat or request account/history data');
  assert.equal(unledgeredInitialized.runtime,null);
});

test('real Paper home exposes and wires the account-scoped conversation control', async () => {
  const savedTeamReferences = {
    status:'SAVED_RESEARCH',account_id:accountId,research_time:'2026-11-20T07:00:00Z',
    run_id:'stored-team-receipt',data_origin:'OBSERVED_FREE',limitations:['覆盖仍有限'],
    roles:[{role_id:'market_analyst',status:'COMPLETED',evidence_refs:['saved-evidence-01']}],
  };
  const state = await setState({runtime:{...base.runtime,strategy_version:'runtime-paper@2'},strategy_workspace:{
    strategy:{account_id:accountId,bound_execution_version:'stale-application-spec-paper@1'},
    executable_presets:{
      account_id:accountId,configuration_digest:configDigest,status:'AVAILABLE',blockers:[],
      versions:[{account_id:accountId,preset_digest:'preset-home-1',preset_version:1,title:'首页预设'}],
      activation:{active_reference:{preset_digest:'preset-home-1'}},
    },
    messages:[{
    sender_type:'AGENT',content:'基于当前账户上下文的模型答复。',request_id:'HOME-test-model-turn:assistant',
    evidence:{home_conversation:{account_id:accountId,origin:'MODEL',response:{team_research_references:savedTeamReferences}}},
  }]}});
  const html = await renderHome(state);
  assert.match(html, /data-home-conversation[^>]*aria-label="Paper 首页主控对话"/);
  assert.match(html, /模拟盘主控入口/);
  assert.match(html, /data-view="team">查看研究记录/);
  assert.match(html, /首页共用一个输入框/);
  assert.match(html, /策略版本：服务器差异预览与本人批准/);
  assert.match(html, /data-preset-action="preview"/);
  assert.match(html, /选择未来轮次的策略版本不会启动模拟/);
  assert.match(html, /风险建议草稿/);
  assert.match(html, /data-home-risk-details/);
  assert.equal((html.match(/data-home-risk-details/g) || []).length,1,
    'the existing risk preview and confirmation form appears once in the main control');
  assert.ok(html.indexOf('data-home-risk-details') < html.indexOf('data-paper-home-diagnostics'));
  assert.match(html, /href="\/settings\.html#data-source-title">行情来源设置/);
  assert.match(html, /href="\/settings\.html#model-config-title">模型服务与凭据设置/);
  assert.match(html, /data-act="pause"[^>]*>暂停新增/);
  assert.match(html, /当前账户与运行状态证据/);
  assert.match(html, /配置保存的策略版本/);
  assert.match(html, /paper-single@1/);
  assert.match(html, /运行时有效绑定版本/);
  assert.match(html, /runtime-paper@2/);
  assert.doesNotMatch(html, /stale-application-spec-paper@1/);
  assert.doesNotMatch(html, /saved-evidence-01/, 'unopened thread history is not rendered from a workspace projection');

  const rootListeners = new Map();
  const focusTarget = {focused:false,focus() { this.focused = true; }};
  const runtimeEvidence = {open:false,querySelector:selector => selector === 'summary' ? focusTarget : null};
  const history = {scrollTop:0,scrollHeight:0,clientHeight:0};
  const conversationHost = {outerHTML:html,contains:() => false};
  const root = {
    isConnected:true,
    addEventListener(type, listener) {
      const rows = rootListeners.get(type) || [];
      rows.push(listener);
      rootListeners.set(type, rows);
    },
    contains:() => true,
    querySelector(selector) {
      if (selector === '[data-home-conversation]') return conversationHost;
      if (selector === '[data-home-chat-scroll]') return history;
      if (selector === '[data-home-runtime-evidence]') return runtimeEvidence;
      return null;
    },
  };
  const threadId = 'HOME-THREAD-' + 'b'.repeat(32);
  const thread = {thread_id:threadId,account_id:accountId,title:'已保存研究会话',instrument_id:null};
  const savedTurn = {...state.strategy_workspace.messages[0],message_id:'saved-role-summary',session_id:threadId};
  const previousResponder = localChatResponder;
  localChatResponder = (url, init) => {
    if (url.endsWith('/home_thread_open')) {
      assert.equal(JSON.parse(init.body).thread_id, threadId);
      return response({status:'READY',thread,items:[savedTurn],next_cursor:null});
    }
    return previousResponder(url, init);
  };
  const detach = mountHistoryFixture(root, threadId);
  try {
    await initHomeRuntimePolicies({root});
    await new Promise(resolve => setImmediate(resolve));
    assert.match(conversationHost.outerHTML, /已保存模型回复/);
    assert.match(conversationHost.outerHTML, /只是读取历史，没有为显示它重新派发模型或团队研究/);
    assert.doesNotMatch(conversationHost.outerHTML, /本次新派发的单条模型回复/);
    assert.match(conversationHost.outerHTML, /引用已保存团队研究/);
    assert.match(conversationHost.outerHTML, /本条助手回复没有启动五角色推理/);
    assert.match(conversationHost.outerHTML, /saved-evidence-01/);
  } finally {
    detach();
    localChatResponder = previousResponder;
  }
  assert.ok(rootListeners.has('click'), 'the actual Paper home mount wires conversation actions');
  const runtimeTrigger = {disabled:false,getAttribute:name => name === 'data-home-act' ? 'show-runtime-evidence' : null};
  const target = {closest:selector => selector === '[data-home-act]' ? runtimeTrigger : null};
  for (const listener of rootListeners.get('click')) {
    listener({target,preventDefault() {}});
  }
  assert.equal(runtimeEvidence.open,true);
  assert.equal(focusTarget.focused,true);
  assert.equal(calls.some(call => call.url === '/api/workbench/home_chat'),false,
    'opening current runtime evidence is local and does not dispatch a model call');
});

test('saved configuration strategy selection is not presented as the runtime binding', async () => {
  const state = await setState({runtime:{...base.runtime,strategy_version:null},strategy_workspace:{
    strategy:{account_id:accountId,bound_execution_version:'stale-application-spec-paper@1'},messages:[],
  }});
  const html = await renderHome(state);
  assert.match(html, /配置保存的策略版本/);
  assert.match(html, /paper-single@1/);
  assert.match(html, /运行时有效绑定版本/);
  assert.match(html, /未知\/未绑定/);
  assert.doesNotMatch(html, /stale-application-spec-paper@1/);
  assert.doesNotMatch(html, /运行时有效绑定版本[\s\S]{0,100}paper-single@1/);
});

test('home offers independent one-role local Q&A without requiring a saved research run', async () => {
  const state = await setState({
    research_team:{status:'NO_TEAM_RUN_YET',latest_run:null,roles_latest:[]},
  });
  const html = await renderHome(state);
  assert.match(html, /data-paper-role-ask-form/);
  assert.match(html, /data-home-recipient/);
  assert.match(html, /<option value="market_analyst"/);
  assert.equal((html.match(/<textarea[^>]+data-home-chat-input="message"/g) || []).length, 1);
  assert.doesNotMatch(html, /data-paper-role-ask-question/);
  assert.match(html, /不调用模型，不启动研究，也不能下单或改策略/);
  assert.match(html, /data-paper-home-discussion/,
    'existing saved-receipt discussion remains present');
  const draftScope = html.match(/data-paper-role-ask-form data-paper-role-ask-scope="([^"]+)"\s+data-draft-scope="([^"]+)"/);
  assert.ok(draftScope);

  const draftElement = (id, value, ownerForm) => ({
    id,value,checked:false,readOnly:false,disabled:false,type:'text',
    closest: selector => selector === '[data-draft-scope]' ? ownerForm : null,
    hasAttribute: () => false,
  });
  const draftForm = scope => ({getAttribute: name => name === 'data-draft-scope' ? scope : null});
  const oldForm = draftForm(draftScope[2]);
  const oldSelect = draftElement('home-recipient', 'market_analyst', oldForm);
  const draft = captureDraft({
    querySelectorAll: selector => selector === 'input[id], select[id], textarea[id]'
      ? [oldSelect] : [],
  }, {activeElement:oldSelect});
  const newSelect = draftElement('home-recipient', '', draftForm(draftScope[2]));
  restoreDraft({querySelector: selector => selector === '#home-recipient' ? newSelect : null},
    draft, value => value);
  assert.equal(newSelect.value, 'market_analyst');

  const controls = {
    question:{value:'怎样区分证据和假设？',focus() {}},
    submit:{disabled:false},
    status:{textContent:''},
    answer:{textContent:''},
  };
  let formScope = JSON.stringify([
    state.account_setup.account.account_id,
    state.account_configuration.configuration.digest,
  ]);
  const form = {
    isConnected:true,
    closest: selector => selector === '[data-paper-role-ask-form]' ? form
      : selector === '[data-home-conversation]' ? {
        querySelector: field => field === '[data-home-chat-input=message]' ? controls.question
          : field === '[data-home-act=send-message]' ? controls.submit : null,
      } : null,
    getAttribute: name => name === 'data-paper-role-ask-scope' ? formScope : null,
    querySelector(selector) {
      if (selector === '[data-paper-role-ask-status]') return controls.status;
      if (selector === '[data-paper-role-ask-answer]') return controls.answer;
      return null;
    },
    setAttribute() {},
  };
  const root = {querySelector: selector => selector === '[data-paper-role-ask-form]' ? form
    : selector === '[data-home-chat-input="message"]' ? controls.question : null};
  const chooseRole = () => listeners.get('change')({target:{value:'market_analyst',
    matches: selector => selector === '[data-home-recipient]', closest: () => null}});
  const before = calls.length;
  paperRoleResponder = (_url, init) => {
    assert.equal(JSON.parse(init.body).role_id, 'market_analyst');
    return response({status:'COMPLETED',assistant_message:{content:'只回答方法问题。'}});
  };
  await chooseRole();
  await homeConversationActions['send-message'](root);
  const askCalls = calls.slice(before).filter(call => call.url === '/api/workbench/paper_role_ask');
  assert.equal(askCalls.length, 1);
  const payload = JSON.parse(askCalls[0].init.body);
  assert.deepEqual(Object.keys(payload).sort(), ['command_key','message','role_id']);
  assert.match(payload.command_key, /paper-role-ask/);
  assert.equal(payload.message, '怎样区分证据和假设？');
  assert.equal(controls.answer.textContent, '只回答方法问题。');
  assert.match(controls.status.textContent, /本次单角色问答已完成/);
  assert.equal(controls.submit.disabled, false);
  assert.match(await renderHome(state), /只回答方法问题。/,
    'same-account status refresh keeps the answer in page state');

  const nextAccount = structuredClone(state);
  nextAccount.account_setup.account.account_id = 'paper-home-other-account';
  nextAccount.account_configuration.configuration.account_id = 'paper-home-other-account';
  nextAccount.account_configuration.configuration.digest = 'b'.repeat(64);
  nextAccount.account_assembly.assembly.account_id = 'paper-home-other-account';
  nextAccount.account_assembly.assembly.configuration_digest = 'b'.repeat(64);
  nextAccount.runtime.ledger.account_id = 'paper-home-other-account';
  const nextState = await setState(nextAccount, {reset:false});
  assert.doesNotMatch(await renderHome(nextState), /只回答方法问题。/,
    'account change clears the previous page answer');

  let releaseLateResponse;
  formScope = JSON.stringify([
    nextAccount.account_setup.account.account_id,
    nextAccount.account_configuration.configuration.digest,
  ]);
  paperRoleResponder = () => new Promise(resolve => { releaseLateResponse = resolve; });
  controls.question.value = '延迟返回的第二个问题';
  await chooseRole();
  const pending = homeConversationActions['send-message'](root);
  window.location.hash = '#/team';
  for (const listener of windowListeners.get('hashchange') || []) listener();
  releaseLateResponse(response({
    status:'COMPLETED',assistant_message:{content:'不能显示的迟到答案。'},
  }));
  await pending;
  window.location.hash = '#/home';
  for (const listener of windowListeners.get('hashchange') || []) listener();
  assert.doesNotMatch(await renderHome(nextState), /不能显示的迟到答案。/,
    'answer arriving after leaving the page is discarded');
});

test('configured Paper before Start exposes the read-only Home controller', async () => {
  const state = await setState({
    scheduler:{plan_state:'STOPPED',process_state:'STOPPED'},
    application:{...base.application,scheduler_worker:{enabled:true,running:false}},
  });
  const html = await renderHome(state);
  await initHomeRuntimePolicies({root:{querySelector: () => null}});
  assert.match(html, /data-home-conversation[^>]*aria-label="Paper 首页主控对话"/);
  assert.match(html, /data-home-chat-input="message"/);
  assert.doesNotMatch(html, /data-home-chat-input="message"[^>]*disabled/,
    'the verified account can ask read-only questions before its first Start');
  assert.match(html, /data-home-act="send-message"[^>]*>发送消息/,
    'the conversation action remains available while the scheduler is STOPPED');
  assert.doesNotMatch(html, /主控对话等待首次启动确认/);
  assert.equal(state.scheduler.plan_state,'STOPPED');
  assert.deepEqual(calls.map(call => call.url).sort(), [
    '/api/workbench', '/api/workbench/account_research_status', '/api/workbench/home_personal_chat_options',
  ], 'before Start the verified account only hydrates the read-only controller and model options');
});

test('daily Paper explains scheduled execution without offering immediate trading', async () => {
  const state = await setState({
    account_configuration:{...configuration,configuration:{
      ...configuration.configuration,schema:'AQN-PAPER-ACCOUNT-CONFIG/7',schedule:{run_times:['16:00:00']},
    }},
    scheduler:{...base.scheduler,next_run_at:'2026-11-30T16:00:00+08:00'},
  });
  const html = await renderHome(state);
  assert.match(html, /下次计划/);
  assert.match(html, /data-act="research-now">检查计划任务<\/button>/);
  assert.match(html, /使用完整日线按计划运行，不是盘中模拟/);
  assert.doesNotMatch(html, /立即运行/);
  assert.deepEqual(calls.map(call => call.url), ['/api/workbench']);
});

test('approved composition keeps positive estimates, unknown daily P&L and distinct securities above chart and research', async () => {
  const state = await setState({});
  const html = await renderHome(state);
  assert.equal(marketCalls().length, 0, 'a catalog entry does not implicitly approve a vendor call');
  assert.match(html, /href="\/design-system\/paper-home\.css"/);
  assert.match(html, /未选择标的 · 添加自选后查看日 K/);
  assert.doesNotMatch(html, /data-chart-bars=|data-home-ifind-quote/);
  assert.match(html, /data-home-conversation[^>]*aria-label="Paper 首页主控对话"/);
  metric(html, 'net-assets', '账户净资产', '¥102,420.17');
  const daily = metric(html, 'daily', '预计当日盈亏', '暂无对比');
  assert.match(daily, /上一交易日净资产基准/);
  assert.doesNotMatch(daily, /451\.92|123\.00/);
  metric(html, 'cumulative', '累计盈亏', '+¥2,420.17');
  metric(html, 'available', '可用资金', '¥66,000.00');
  assert.match(metric(html, 'positions', '当前持仓', '2 只'), /data-view="ledger"[^>]*>查看持仓/);
  assert.match(html, /data-act="emergency-stop"[^>]*>紧急停止/);
  assert.match(html, /data-view="ledger"[^>]*>查看订单/);
  assert.match(html, /data-market-symbol="600000\.SH"/);
  assert.ok(html.indexOf('账户净资产') < html.indexOf('日频模拟盘'));
  assert.ok(html.indexOf('日频模拟盘') < html.indexOf('专业 K 线'));
  assert.ok(html.indexOf('专业 K 线') < html.indexOf('<aside class="paper-home-agent"'));
  assert.match(html, /<aside class="paper-home-agent"[^>]*>[\s\S]*?data-home-conversation[\s\S]*?id="paper-home-research-title"[\s\S]*?<\/aside>/);
  assert.ok(html.indexOf('专业 K 线') < html.indexOf('id="paper-home-research-title"'));
  assert.match(html, /<details[^>]+data-paper-home-diagnostics><summary>技术详情与手动工具/);
});

test('previous verified close gives signed change in account equity', async () => {
  const state = await setState({portfolio: {...portfolio, previous_session_nav: '103000.00', previous_session_day: '2026-11-26'}});
  const html = await renderHome(state);
  assert.match(metric(html, 'daily', '预计当日盈亏', '−¥579.83'), /2026-11-26/);
});

test('null or stale valuation never turns into a zero; verified zero cash and an empty book stay zero', async () => {
  let state = await setState({
    portfolio:{...portfolio,net_asset_estimate:null},
    runtime:{ledger_capability:true,ledger:{...baseLedger,lots:[],available_cash:'0.00'}},
  });
  let html = await renderHome(state);
  metric(html, 'net-assets', '账户净资产', '暂不可用');
  metric(html, 'cumulative', '累计盈亏', '暂不可用');
  metric(html, 'available', '可用资金', '¥0.00');
  metric(html, 'positions', '当前持仓', '0 只');
  state = await setState({portfolio:{...portfolio,ledger_version:7}});
  html = await renderHome(state);
  metric(html, 'net-assets', '账户净资产', '暂不可用');
  state = await setState({portfolio:{...portfolio,net_asset_estimate:'99730.58'}});
  html = await renderHome(state);
  assert.match(metric(html, 'cumulative', '累计盈亏', '−¥269.42'), /class="neg"/);
  assert.equal(marketCalls().length, 0);
});

test('selection requires the same opened account, current configuration and source readiness', async () => {
  const cases = [
    {readiness:{...ready,data:false}},
    {account_assembly:{...assembly,assembly:{...assembly.assembly,configuration_digest:'old'}}},
    {account_configuration:{...configuration,configuration:{...configuration.configuration,account_id:'foreign'}}},
    {runtime:{ledger_capability:true,ledger:{...baseLedger,account_id:'foreign'}}},
    {data_sources:[{...yahoo,adapter_status:'RESEARCH_ADAPTER_PENDING'}]},
    {data_sources:[yahoo,yahoo]},
  ];
  for (const fields of cases) {
    const state = await setState(fields);
    assert.equal(selectHomeMarketProvider('YAHOO_FINANCE'), false);
    const html = await renderHome(state);
    assert.equal(marketCalls().length, 0);
    assert.doesNotMatch(html, /data-chart-bars=/);
    if (fields.runtime) {
      metric(html, 'net-assets', '账户净资产', '暂不可用');
      metric(html, 'positions', '当前持仓', '暂不可用');
      assert.doesNotMatch(html, /data-market-symbol=/);
    }
  }
});

test('scoped provider control paints real K-line and crosshair only for the exact requested source', async () => {
  const state = await setState({});
  await renderHome(state);
  assert.equal(selectHomeMarketProvider('HIJACKED'), false);
  selectHomeSymbol('600000.SH');
  marketPanel = simulatePanel();
  const sourceControl = {
    value:'YAHOO_FINANCE',
    closest(selector) { return selector === '[data-market-provider]' ? this : selector === '[data-home-market-panel]' ? marketPanel : null; },
  };
  marketResponder = () => response(pricePayload());
  listeners.get('change')({target:sourceControl});
  assert.equal(marketPanel.attributes.get('aria-busy'), 'true');
  assert.match(marketPanel.elements.get('[data-market-body]').textContent, /旧图表已隐藏/);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(marketCalls().length, 1);
  const url = new URL(marketCalls()[0].url, 'http://fixture.local');
  assert.equal(url.searchParams.get('provider_id'), 'YAHOO_FINANCE');
  assert.equal(url.searchParams.get('symbol'), '600000.SH');
  assert.equal(url.searchParams.get('interval'), '1d');
  assert.match(marketPanel.outerHTML, /aria-busy="false"/);
  assert.match(marketPanel.outerHTML, /data-chart-bars="1"/);
  assert.match(marketPanel.outerHTML, /data-role="ch-x"/);
  assert.match(marketPanel.outerHTML, /data-role="chart-tooltip"/);
  assert.match(marketPanel.outerHTML, /行情时间.*返回来源 .*yfinance-yahoo-finance/);

  marketResponder = () => response(pricePayload(efinance));
  const wrong = await renderHome(fixture);
  assert.match(wrong, /标的、周期或来源不一致/);
  assert.doesNotMatch(wrong, /data-chart-bars=|实际适配器 efinance-eastmoney/);
  marketResponder = () => response({error:'MARKET_DATA_EMPTY'}, 503);
  const failed = await renderHome(fixture);
  assert.doesNotMatch(failed, /data-chart-bars=|暂显上次成功数据/);
  assert.ok(marketCalls().every(({url}) => url.includes('provider_id=YAHOO_FINANCE')), 'no silent fallback');
});

test('dropping readiness aborts in-flight read and requires a fresh source selection when recovered', async () => {
  const current = await setState({});
  selectHomeSymbol('600000.SH');
  marketPanel = simulatePanel();
  assert.equal(selectHomeMarketProvider('YAHOO_FINANCE'), true);
  let settle, signal;
  marketResponder = (_, init) => {
    signal = init.signal;
    return new Promise(resolve => { settle = resolve; });
  };
  const painting = renderHome(current);
  let lost;
  try {
    assert.equal(marketCalls().length, 1);
    assert.equal(marketPanel.attributes.get('aria-busy'), 'true');
    const same = await setState({}, {reset:false});
    assert.equal(signal.aborted, false, 'an ordinary status poll preserves a valid in-flight chart');
    void renderHome(same);
    assert.equal(marketCalls().length, 1, 'same current-key renders coalesce');
    lost = await setState({readiness:{...ready,data:false}}, {reset:false});
    assert.equal(signal.aborted, true);
  } finally {
    settle?.(response(pricePayload()));
  }
  assert.equal(await painting, '', 'a slow prior owner response must not replace the current chart');
  assert.equal(marketPanel.attributes.get('aria-busy'), 'false');
  assert.match(await renderHome(lost), /数据尚未就绪/);
  const recovered = await setState({}, {reset:false});
  assert.match(await renderHome(recovered), /当前账户未确认这项行情来源/);
  assert.equal(marketCalls().length, 1, 'recovery does not restore expired approval');
});


test('chart pointer and keyboard read existing candles, clear on exit, and never fetch data', async () => {
  const state = await setState({});
  await renderHome(state);
  selectHomeSymbol('600000.SH');
  assert.equal(selectHomeMarketProvider('YAHOO_FINANCE'), true);
  marketResponder = () => {
    const value = pricePayload();
    value.bars.unshift({...value.bars[0],time:'2026-11-19',close:'10.20'});
    return response(value);
  };
  const loaded = await renderHome(state);
  assert.match(loaded, /tabindex="0" aria-label="K 线图[^"]*" data-paper-home-chart/);
  assert.match(loaded, /data-paper-chart-readout="2026-11-20 · 开 10\.20[^"]+收 11\.80 · 量 2,400/);

  function attributes(initial = {}) {
    const values = new Map(Object.entries(initial));
    return {getAttribute: key => values.get(key) ?? null,setAttribute:(key,value) => values.set(key,value),
      removeAttribute: key => values.delete(key)};
  }
  const vertical = attributes(), horizontal = attributes();
  const tooltip = {hidden:true, textContent:''};
  const candles = [
    attributes({x1:'289','data-close-y':'180','data-paper-chart-readout':'2026-11-19 · 收 10.20'}),
    attributes({x1:'739','data-close-y':'160','data-paper-chart-readout':'2026-11-20 · 收 11.80'}),
  ];
  const svg = {
    ...attributes({'data-plot-width':'980','data-plot-start':'64','data-plot-end':'964','data-chart-bars':'2'}),
    parentElement:{querySelector: () => tooltip},
    getBoundingClientRect: () => ({width:490,left:20}),
    contains: () => false,
    querySelector(selector) {
      if (selector === '[data-role="ch-x"]') return vertical;
      if (selector === '[data-role="ch-y"]') return horizontal;
      return candles[Number(selector.match(/data-idx="(\d+)"/)?.[1])];
    },
  };
  const target = {closest: selector => selector === '.paper-home [data-paper-home-chart]' ? svg : null};
  const networkBefore = calls.length;
  listeners.get('pointermove')({target,clientX:165});
  assert.equal(tooltip.hidden, false);
  assert.equal(tooltip.textContent, '2026-11-19 · 收 10.20');
  assert.equal(vertical.getAttribute('x1'), '289');
  assert.equal(horizontal.getAttribute('y1'), '180');
  let prevented = false;
  listeners.get('keydown')({target,key:'ArrowRight',preventDefault() { prevented = true; }});
  assert.equal(prevented, true);
  assert.equal(tooltip.textContent, '2026-11-20 · 收 11.80');
  assert.equal(vertical.getAttribute('visibility'), 'visible');
  listeners.get('pointerout')({target,relatedTarget:null});
  assert.equal(tooltip.hidden, true);
  assert.equal(vertical.getAttribute('visibility'), 'hidden');
  assert.equal(calls.length, networkBefore, 'crosshair handlers read rendered bars only');

  // Same verified receipt and same scope should not wipe a mounted chart
  // before the shell sees that the markup is unchanged.
  marketPanel = simulatePanel();
  assert.equal(await renderHome(await setState({}, {reset:false})), loaded);
  assert.equal(marketPanel.attributes.has('aria-busy'), false);
});

test('only latest real Paper receipts populate role sections; no chat/pseudo orders are invented', async () => {
  const market = {
    role_id:'market_analyst',role_kind:'MODEL',status:'COMPLETED',
    conclusion:{analyses:[
      {instrument_id:'CN.SZ.000001',rationale:'其他证券，不作为当前标的结论'},
      {instrument_id:'CN.SH.600000',rationale:'明确的研究结论 <img src=x onerror=alert(1)>'},
    ]},
    evidence_refs:['E-01','E-01','E-02'],
  };
  const news = {
    role_id:'news_announcement_analyst',role_kind:'MODEL',status:'DATA_UNAVAILABLE',
    limitations:['公告覆盖待核对'],
  };
  const real = {status:'LIMITED_ANALYSIS',latest_run:{
    run_id:'run-confirmed',mode:'PAPER',status:'LIMITED_ANALYSIS',task_id:'task-1',
    completed_at:'2026-11-20T07:00:00Z',
  },roles_latest:[market,news,{role_id:'evidence_service',role_kind:'PROGRAM_SERVICE',status:'COMPLETED'}]};
  const state = await setState({research_team:real, readiness:{...ready,data:false},
    scheduler:{plan_state:'STOPPED',process_state:'STOPPED',emergency_stop:{reason:'confirmed'}}});
  selectHomeSymbol('600000.SH');
  const html = await renderHome(state);
  assert.match(html, /最近保存的研究：有限观察/);
  assert.match(html, /data-paper-home-role="market_analyst"[^>]*><details>/);
  assert.match(html, /明确的研究结论 &lt;img/);
  assert.doesNotMatch(html, /<img src=x|其他证券，不作为当前标的结论|PROGRAM_SERVICE/);
  assert.match(html, /已记录 2 条证据引用/);
  assert.match(html, /公告覆盖待核对/);
  assert.match(html, /尚无回执/);
  assert.match(html, /账户暂无订单/);
  assert.match(html, /本人解除紧急停止/);
  const foreign = await setState({research_team:{...real,latest_run:{...real.latest_run,mode:'SYNTHETIC'}}});
  const inactive = await renderHome(foreign);
  assert.match(inactive, /尚无研究回执/);
  assert.doesNotMatch(inactive, /明确的研究结论|公告覆盖待核对/);
  assert.equal(marketCalls().length, 0);
  assert.equal(calls.some(({url}) => /home_chat|manual_confirmation_directory/.test(url)), false);
});


function mountDiscussion(html) {
  const part = html.match(/<section class="card paper-home-research"[^>]*>[\s\S]*?<\/section>/)?.[0];
  assert.ok(part, 'research discussion is present alongside the chart');
  const revision = part.match(/data-paper-discussion-revision="([^"]*)"/)[1];
  const entries = [...part.matchAll(/<article class="paper-home-discussion-exchange"[\s\S]*?<\/article>/g)].map(match => match[0]);
  let empty = !entries.length;
  const log = {
    entries,scrollTop:0,scrollHeight:60,
    insertAdjacentHTML(position, markup) { assert.equal(position, 'beforeend'); entries.push(markup); },
    querySelector(selector) {
      if (selector === '[data-paper-discussion-empty]') return empty ? {remove() { empty = false; }} : null;
      if (selector === '[data-paper-discussion-exchange]') return entries.length ? {remove() { entries.shift(); }} : null;
      return null;
    },
  };
  const role = {value:'team'};
  const dialogue = {
    isConnected:true,
    getAttribute: key => key === 'data-paper-discussion-revision' ? revision : null,
    querySelector(selector) { return selector === '[data-paper-discussion-role]' ? role : selector === '[data-paper-discussion-log]' ? log : null; },
  };
  const panel = {
    dialogue, role, log, revision, part, contains: () => false,
    set outerHTML(next) { dialogue.isConnected = false; mountDiscussion(next); },
    async ask(topic, chosenRole = 'team') {
      role.value = chosenRole;
      const control = {
        disabled: !revision,
        closest(selector) { return selector === '[data-paper-discussion-topic]' ? this
          : selector === '[data-paper-home-discussion]' ? dialogue : null; },
        getAttribute: key => key === 'data-paper-discussion-topic' ? topic : null,
      };
      await listeners.get('click')({target:control});
      return entries.at(-1) || '';
    },
  };
  researchPanel = panel;
  return panel;
}

const newsId = 'news_announcement_analyst';
const fundId = 'fundamental_analyst';
const newsInstrument = 'CN.SH.600000';
const newsCutoff = '2026-11-20T07:00:00Z';
const newsProvider = 'cninfo-fixture';
const selectedNewsRef = 'CNINFO:fixture-announcement-accepted';
const otherNewsRef = 'CNINFO:other-instrument-not-visible';
const missingFundText = '假定的财务猜测，不应显示';
const expectedNewsText = '回执记录了依法披露事项，未把它当作价格预测。';
const savedNewsRole = {
  role_id:newsId,role_kind:'MODEL',status:'LIMITED_ANALYSIS',
  conclusion:{analyses:[
    {instrument_id:newsInstrument,rationale:expectedNewsText,analysis_status:'LIMITED_ANALYSIS',
      execution_eligible:false,evidence_refs:[selectedNewsRef],invalidation_conditions:['如果公告被更正，需要重新核对。']},
    {instrument_id:'CN.SZ.000001',rationale:'另一只证券的公告说明',evidence_refs:[otherNewsRef]},
  ]},
  evidence_refs:[selectedNewsRef,otherNewsRef,'CNINFO:unscoped-aggregate'],
};
const missingFundRole = {
  role_id:fundId,role_kind:'MODEL',status:'LIMITED_ANALYSIS',conclusion:{analyses:[
    {instrument_id:newsInstrument,analysis_status:'DATA_UNAVAILABLE',missing_evidence:['FINANCIAL'],
      rationale:missingFundText,evidence_refs:['UNPROVEN_FINANCIAL_REF']},
  ]},
  evidence_refs:['UNPROVEN_FINANCIAL_REF'],
};
const researchRun = {
  run_id:'only-current-paper-run',mode:'PAPER',status:'LIMITED_ANALYSIS',task_id:'paper-task',
  completed_at:newsCutoff,limitations:[newsInstrument + ': 行情数据仍待核验。'],
};
function recordedAnnouncement(status = 'PRESENT', records) {
  const qualified = status === 'PRESENT' || status === 'NO_EVENT';
  return {
    role_id:'evidence_service',role_kind:'PROGRAM_SERVICE',status:'LIMITED_ANALYSIS',conclusion:{news_resolutions:{
      [newsInstrument]:{
        schema_id:'AQN-ISSUER-DISCLOSURE-RESOLUTION/1',status,instrument_id:newsInstrument,
        knowledge_cutoff:newsCutoff,provider_contract_id:newsProvider,
        error_code:qualified ? null : 'FIXTURE_COVERAGE_NOT_PROVEN',
        coverage:qualified ? {
          schema_id:'AQN-EQUITY-DISCLOSURE-COVERAGE/1',status,instrument_id:newsInstrument,
          knowledge_cutoff:newsCutoff,provider_contract_id:newsProvider,result_digest:'b'.repeat(64),
          records:records ?? (status === 'PRESENT' ? [{document_id:'saved-fixture-doc'}] : []),
        } : null,
      },
    }},
  };
}
function teamWith(roles, fields = {}) {
  const latest_run = {...researchRun, ...fields};
  return {status:latest_run.status,latest_run,roles_latest:roles};
}

test('discussion is an explicit local read of saved news-only evidence and not the writable conversation', async () => {
  const justConfigured = await setState({});
  let html = await renderHome(justConfigured);
  let panel = mountDiscussion(html);
  assert.match(panel.part, /只读研究对话记录/);
  assert.match(panel.part, /data-paper-discussion-topic="evidence" disabled/);
  assert.equal(await panel.ask('evidence', newsId), '');
  assert.deepEqual(calls.map(call => call.url), ['/api/workbench']);

  const state = await setState({research_team:teamWith([recordedAnnouncement(),savedNewsRole]),
    readiness:{...ready,data:false}});
  selectHomeSymbol('600000.SH');
  html = await renderHome(state);
  panel = mountDiscussion(html);
  const networkBefore = calls.length;
  assert.match(panel.part, /role="log" aria-live="polite"/);
  assert.match(panel.part, /不调用模型，不启动研究，也不能下单或改策略/);
  assert.match(panel.part, /for="paper-home-discussion-role"/);
  const discussionStart = panel.part.indexOf('<div class="paper-home-discussion"');
  const receiptsStart = panel.part.indexOf('<details class="paper-home-role-receipts"');
  const savedReceiptDiscussion = panel.part.slice(discussionStart, receiptsStart);
  assert.doesNotMatch(savedReceiptDiscussion, /home_chat|data-home-act|data-act="start|<form\b|<input\b|<textarea\b/);
  assert.doesNotMatch(panel.part, /data-paper-role-ask-form/,
    'saved receipt discussion never owns the model request controls');
  assert.match(html, /data-home-conversation[\s\S]+data-paper-role-ask-form/);
  assert.match(await panel.ask('status'), /本轮保存状态：有限观察/);
  assert.match(await panel.ask('conclusion'), /尚无可核对的综合回执/);
  const evidence = await panel.ask('evidence', newsId);
  assert.match(evidence, /CNINFO:fixture-announcement-accepted/);
  assert.match(evidence, /本轮保存的公告核对：在已核验范围内有公告记录/);
  assert.doesNotMatch(evidence, /other-instrument-not-visible|unscoped-aggregate|当前市场没有/);
  assert.match(await panel.ask('conclusion', newsId), new RegExp(expectedNewsText));
  assert.match(await panel.ask('limits', newsId), /已记录的失效条件：如果公告被更正，需要重新核对/);
  assert.equal(await panel.ask('start', newsId), panel.log.entries.at(-1));
  assert.equal(await panel.ask('conclusion', 'unverified_agent'), panel.log.entries.at(-1));
  assert.equal(panel.log.entries.length, 5);
  assert.equal(panel.log.scrollTop, 60);
  assert.equal(calls.length, networkBefore, 'all discussion topics used the existing state only');
});

test('incomplete roles and unqualified announcements are never presented as zero evidence or a conclusion', async () => {
  const state = await setState({research_team:teamWith([recordedAnnouncement('COVERAGE_GAP'),missingFundRole,savedNewsRole]),
    readiness:{...ready,data:false}});
  selectHomeSymbol('600000.SH');
  const panel = mountDiscussion(await renderHome(state));
  const missing = await panel.ask('conclusion', fundId);
  assert.match(missing, /没有当前标的的可核对结论/);
  assert.doesNotMatch(missing, new RegExp(missingFundText));
  assert.match(await panel.ask('limits', fundId), /记录缺少：财务/);
  assert.doesNotMatch(await panel.ask('evidence', fundId), /UNPROVEN_FINANCIAL_REF/);
  const gap = await panel.ask('evidence', newsId);
  assert.match(gap, /公告覆盖不足，不能判断有无公告/);
  assert.doesNotMatch(gap, /无匹配公告/);

  const noEvent = await setState({research_team:teamWith([recordedAnnouncement('NO_EVENT'),savedNewsRole]),
    readiness:{...ready,data:false}}, {reset:false});
  const checked = mountDiscussion(await renderHome(noEvent));
  assert.match(await checked.ask('evidence', newsId), /已核验范围内无匹配公告.*不能外推为市场无新闻/);
  const unproven = await setState({
    research_team:teamWith([recordedAnnouncement('NO_EVENT',[{document_id:'contradiction'}]),savedNewsRole]),
    readiness:{...ready,data:false},
  }, {reset:false});
  const unconfirmed = mountDiscussion(await renderHome(unproven));
  assert.match(await unconfirmed.ask('evidence', newsId), /没有可核对的公告覆盖结论，不能判断有无公告/);
  assert.equal(marketCalls().length, 0);
});

test('saved content is escaped, a stable scope keeps recent turns, and receipt revision invalidates immediately', async () => {
  const script = '文本 <img src=x onerror=alert(1)> ' + '甲'.repeat(350);
  const newsRole = {
    ...savedNewsRole,conclusion:{analyses:[{
      ...savedNewsRole.conclusion.analyses[0],rationale:script,
      evidence_refs:['<a href="javascript:alert(1)">文字</a>'],
    }]},
  };
  let state = await setState({research_team:teamWith([newsRole])});
  const panel = mountDiscussion(await renderHome(state));
  assert.match(await panel.ask('conclusion', newsId), /&lt;img src=x onerror=alert\(1\)&gt;/);
  const escaped = await panel.ask('evidence', newsId);
  assert.match(escaped, /&lt;a href=&quot;javascript:/);
  assert.doesNotMatch(escaped, /<a[^>]*href="javascript:/);
  for (let i = 0; i < 8; i += 1) await panel.ask('status', newsId);
  assert.equal(panel.log.entries.length, 6);
  assert.ok(panel.log.entries.every(item => item.includes('本轮进行到哪了？')));

  state = await setState({research_team:teamWith([{status:newsRole.status,...newsRole}])}, {reset:false});
  assert.equal(researchPanel, panel, 'same exact record values leave dialog and focus targets mounted');
  assert.equal((await renderHome(state)).match(/data-paper-discussion-exchange/g)?.length, 6);
  const edited = {
    ...newsRole,conclusion:{analyses:[{...newsRole.conclusion.analyses[0],rationale:script + '修改在预览截断之后'}]},
  };
  const revised = await setState({research_team:teamWith([edited])}, {reset:false});
  assert.notEqual(researchPanel.revision, panel.revision);
  assert.equal(panel.dialogue.isConnected, false);
  assert.equal(researchPanel.log.entries.length, 0);
  await panel.ask('conclusion', newsId);
  assert.equal(researchPanel.log.entries.length, 0, 'stale queued action did not enter the new revision');
  assert.match(await researchPanel.ask('conclusion', newsId), /&lt;img src=x/);
  assert.doesNotMatch(await renderHome(revised), /<img src=x|<a[^>]*href="javascript:/);
  assert.equal(calls.some(call => call.url !== '/api/workbench'), false);
});

test('symbol, configuration, run and account boundaries all invalidate old discussion and controls', async () => {
  const team = teamWith([recordedAnnouncement(),savedNewsRole]);
  const state = await setState({research_team:team});
  let old = mountDiscussion(await renderHome(state));
  assert.match(await old.ask('evidence', newsId), /fixture-announcement-accepted/);
  selectHomeSymbol('000001.SZ');
  assert.notEqual(researchPanel.revision, old.revision);
  assert.equal(researchPanel.log.entries.length, 0);
  await old.ask('evidence', newsId);
  assert.equal(researchPanel.log.entries.length, 0);
  const second = await researchPanel.ask('evidence', newsId);
  assert.match(second, /保存记录 · 000001\.SZ/);
  assert.match(second, /other-instrument-not-visible/);
  assert.doesNotMatch(second, /fixture-announcement-accepted/);

  old = researchPanel;
  const newDigest = 'c'.repeat(64);
  const nextConfiguration = {...configuration,configuration:{...configuration.configuration,digest:newDigest}};
  const nextAssembly = {...assembly,assembly:{...assembly.assembly,configuration_digest:newDigest}};
  await setState({research_team:team,account_configuration:nextConfiguration,account_assembly:nextAssembly}, {reset:false});
  assert.notEqual(researchPanel.revision, old.revision);
  assert.equal(researchPanel.log.entries.length, 0);
  await old.ask('evidence', newsId);
  assert.equal(researchPanel.log.entries.length, 0);

  old = researchPanel;
  const nextRun = teamWith([savedNewsRole], {run_id:'different-paper-receipt'});
  await setState({research_team:nextRun,account_configuration:nextConfiguration,account_assembly:nextAssembly}, {reset:false});
  assert.notEqual(researchPanel.revision, old.revision);
  assert.equal(researchPanel.log.entries.length, 0);

  old = researchPanel;
  const nextAccountId = 'separate-paper-profile';
  const nextAccount = await setState({
    account_setup:{...setup,account:{...setup.account,account_id:nextAccountId}},
    account_configuration:{...configuration,configuration:{...configuration.configuration,account_id:nextAccountId}},
    account_assembly:{...assembly,assembly:{...assembly.assembly,account_id:nextAccountId}},
    runtime:{ledger_capability:true,ledger:{...baseLedger,account_id:nextAccountId}},
    research_team:teamWith([missingFundRole], {run_id:'different-paper-receipt'}),
  }, {reset:false});
  assert.equal(old.dialogue.isConnected, false);
  assert.equal(researchPanel.log.entries.length, 0);
  await old.ask('evidence', newsId);
  assert.equal(researchPanel.log.entries.length, 0);
  assert.doesNotMatch(await renderHome(nextAccount), /fixture-announcement-accepted|预计.*价格/);
  assert.equal(calls.some(call => call.url !== '/api/workbench'), false);
});

test('a prior render waiting for a chart cannot overwrite a newer research revision', async () => {
  const team = teamWith([savedNewsRole]);
  const state = await setState({research_team:team});
  selectHomeSymbol('600000.SH');
  const previous = mountDiscussion(await renderHome(state));
  const previousReads = marketCalls().length;
  assert.equal(selectHomeMarketProvider('YAHOO_FINANCE'), true);
  let settle;
  marketResponder = () => new Promise(resolve => { settle = resolve; });
  const delayed = renderHome(state);
  let current;
  try {
    assert.equal(marketCalls().length, previousReads + 1);
    current = await setState({research_team:teamWith([missingFundRole],{run_id:'replacement'})}, {reset:false});
    assert.equal(previous.dialogue.isConnected, false);
    assert.match(await researchPanel.ask('conclusion', newsId), /新闻与公告尚无回执/);
    assert.equal(marketCalls().length, previousReads + 1);
  } finally {
    settle?.(response(pricePayload()));
  }
  assert.equal(await delayed, '');
  assert.ok(current);
  assert.equal(marketCalls().length, previousReads + 1, 'after mounting, only the deliberate chart call was on the wire');
  assert.ok(marketCalls().at(-1).url.includes('provider_id=YAHOO_FINANCE'));
});

test('normal Paper route reads its bootstrap ledger without enabling an unbound account', async () => {
  const oldHash = window.location.hash;
  try {
    window.location.hash = '#/home';
    window.__AQN_PAPER_HOME = 'chart-team';
    const snapshot = {
      stage:'ACCOUNT_SETUP_NOT_READY', readiness:unready, runtime:null, scheduler:null, portfolio:null,
      account_setup:{...setup,account:{...baseLedger}}, account_configuration:configuration,
      application:{...base.application,status:'NOT_READY',scheduler_worker:{enabled:false,running:false}},
    };
    const own = await renderHome(await setState(snapshot));
    assert.match(own, /paper-home-pro/);
    assert.doesNotMatch(own, /class="pro-sample"/);
    assert.match(own, /data-pnl="available"[\s\S]*?66,000/);
    assert.match(own, /data-home-chat-input="message"/);
    const foreign = await renderHome(await setState({...snapshot,account_configuration:{
      ...configuration,configuration:{...configuration.configuration,account_id:'other-account'},
    }}));
    assert.doesNotMatch(foreign, /data-home-chat-scroll|66,000/);
    assert.equal(marketCalls().length, 0);
  } finally { window.location.hash = oldHash; delete window.__AQN_PAPER_HOME; }
});

test('a fresh Paper watchlist only reads its explicitly selected AKShare display symbols', async () => {
  window.__AQN_PAPER_HOME = 'chart-team';
  const adapter = 'akshare-tencent-sina@1.18.95';
  const contract = 'akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95';
  const source = {...efinance, provider_id:'AKSHARE', connection_mode:'sdk', auth_mode:'none',
    adapter_provider_id:adapter, provider_contract_id:adapter};
  const state = await setState({
    stage:'ACCOUNT_SETUP_NOT_READY', readiness:unready, runtime:null, scheduler:null, portfolio:null,
    account_configuration:{status:'UNCONFIGURED',configuration:null},
    account_assembly:{status:'NOT_ASSEMBLED',assembly:null},
    account_setup:{status:'NOT_INITIALIZED',can_initialize:true,account:null},
    application:{...base.application,status:'NOT_READY',scheduler_worker:{enabled:false,running:false}},
    data_sources:[source, efinance],
  });
  try {
    const before = marketCalls().length;
    const blank = await renderHome(state);
    assert.match(blank, /data-chart-watchlist-add/);
    assert.doesNotMatch(blank, /data-tickflow-daily-panel|002023\.SZ|601899\.SH|603992\.SH/);
    assert.equal(marketCalls().length, before);
    assert.equal(selectHomeMarketProvider('EFINANCE'), false);
    const symbols = ['002023.SZ', '601899.SH', '603992.SH'];
    window.__AQN_DISPLAY_PREFERENCES = {chart_watchlist:symbols};
    marketResponder = (url) => {
      const query = new URL(url, 'http://127.0.0.1').searchParams;
      assert.equal(query.get('provider_id'), 'AKSHARE');
      const payload = pricePayload(source, query.get('symbol'));
      Object.assign(payload.data, {provider_contract_id:contract, upstream:'TENCENT'});
      Object.assign(payload.bars[0], {provider_id:adapter, provider_contract_id:contract, upstream:'TENCENT'});
      return response(payload);
    };
    for (const symbol of symbols) {
      selectHomeSymbol(symbol);
      assert.equal(selectHomeMarketProvider('AKSHARE'), true);
      const html = await renderHome(state);
      assert.match(html, /data-chart-bars="1"/);
      assert.ok(marketCalls().at(-1).url.includes('symbol=' + symbol));
      assert.ok(html.includes('data-chart-watchlist-remove="' + symbol + '"'));
    }
    assert.equal(marketCalls().length, before + 3);
    window.__AQN_DISPLAY_PREFERENCES = {chart_watchlist:[]};
    assert.doesNotMatch(await renderHome(state), /data-chart-bars=/);
    assert.equal(marketCalls().length, before + 3);
  } finally {
    delete window.__AQN_DISPLAY_PREFERENCES;
    delete window.__AQN_PAPER_HOME;
  }
});

test('AKShare daily chart matches the Tencent bar contract and rejects mixed upstream evidence', async () => {
  const adapter = 'akshare-tencent-sina@1.18.95';
  const contract = 'akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95';
  const source = {...efinance, provider_id:'AKSHARE', adapter_provider_id:adapter, provider_contract_id:adapter};
  const state = await setState({data_sources:[source]});
  await renderHome(state);
  selectHomeSymbol('600000.SH');
  assert.equal(selectHomeMarketProvider('AKSHARE'), true);
  const payload = pricePayload(source);
  Object.assign(payload.data, {provider_contract_id:contract, upstream:'TENCENT'});
  Object.assign(payload.bars[0], {provider_id:adapter, provider_contract_id:contract, upstream:'TENCENT'});
  marketResponder = () => response(payload);
  assert.match(await renderHome(state), /data-chart-bars="1"/);
  payload.bars[0].upstream = 'EASTMONEY';
  assert.doesNotMatch(await renderHome(state), /data-chart-bars=/);
});

test('cold Paper home reads only owner-bound saved threads before the runtime strategy is loaded', async () => {
  const previousResponder = localChatResponder;
  window.__AQN_PAPER_HOME = 'chart-team';
  const threadId = 'HOME-THREAD-' + 'c'.repeat(32);
  const thread = {thread_id:threadId,account_id:accountId,title:'冷重开隔离会话',instrument_id:null};
  const row = (owner, text) => ({
    sender_type:'AGENT',content:text,request_id:'HOME-' + text + ':assistant',message_id:text,session_id:threadId,
    evidence:{home_conversation:{account_id:owner,origin:'MODEL'}},
  });
  const messages = [row(accountId,'verified-cold-answer'),row('other','foreign-answer'),row(null,'unbound-answer')];
  const fields = {
    stage:'ACCOUNT_SETUP_NOT_READY',readiness:unready,runtime:null,scheduler:null,portfolio:null,
    account_setup:{...setup,account:{...baseLedger}},account_configuration:configuration,
    application:{...base.application,status:'NOT_READY',scheduler_worker:{enabled:false,running:false}},
  };
  async function restore(items, workspaceOwner, activeAccount = accountId) {
    const state = await setState({...fields,
      account_setup:{...fields.account_setup,account:{...fields.account_setup.account,account_id:activeAccount}},
      account_configuration:{...configuration,configuration:{...configuration.configuration,account_id:activeAccount}},
      strategy_workspace:{strategy:{account_id:workspaceOwner},messages},
    });
    const host = {outerHTML:await renderHome(state),contains:() => false};
    assert.doesNotMatch(host.outerHTML,/verified-cold-answer|foreign-answer|unbound-answer/,
      'cold bootstrap does not render an unopened workspace transcript');
    const root = {querySelector: selector => selector === '[data-home-conversation]' ? host : null};
    localChatResponder = (url, init) => {
      if (url.endsWith('/home_thread_open')) {
        assert.equal(JSON.parse(init.body).thread_id, threadId);
        return response({status:'READY',thread:{...thread,account_id:activeAccount},items,next_cursor:null});
      }
      return previousResponder(url, init);
    };
    const detach = mountHistoryFixture(root, threadId, activeAccount);
    try {
      await initHomeRuntimePolicies({root});
      await new Promise(resolve => setImmediate(resolve));
      assert.equal(calls.filter(({url}) => url === '/api/workbench/home_thread_open').length, 1);
      assert.equal(calls.some(({url}) => url === '/api/workbench/home_personal_chat' || url === '/api/workbench/home_chat'), false);
      return host.outerHTML;
    } finally {
      detach();
    }
  }
  try {
    const own = await restore([messages[0]],undefined);
    assert.match(own,/verified-cold-answer/);
    assert.doesNotMatch(own,/foreign-answer|unbound-answer/);
    const conflict = await restore(messages,'other',accountId + '-second');
    assert.doesNotMatch(conflict,/verified-cold-answer|foreign-answer|unbound-answer/);
    assert.match(conflict,/未能恢复上次会话/);
  } finally {
    localChatResponder = previousResponder;
    delete window.__AQN_PAPER_HOME;
  }
});


test('dual-column home binds run evidence by task, account, snapshot, and selected instrument', async () => {
  window.__AQN_PAPER_HOME = 'chart-team';
  const taskKey = 'schedule-run-27';
  const snapshotHash = 'a'.repeat(64);
  const task = {
    task_key:taskKey, schedule_id:'schedule-one', manifest_version:2, status:'FAILED',
    outcome:{
      status:'FAILED', code:'TEAM_RUNTIME_RESEARCH_FAILED', task_id:taskKey, team_run_id:'team-run-27',
      snapshot_id:'snapshot-27', snapshot_hash:snapshotHash, runner_reason:'ACTUAL_ROLE_REJECTED',
    },
  };
  const scheduler = {...base.scheduler,last_task_key:taskKey,schedule_id:task.schedule_id,
    manifest_version:task.manifest_version,last_task:task,team_reference_validation:{status:'VERIFIED'}};
  const team = {...base.research_team, status:'FAILED',
    latest_run:{mode:'PAPER',run_id:'team-run-27',task_id:taskKey,snapshot_hash:snapshotHash,status:'FAILED'},
    roles_latest:[{role_kind:'MODEL',role_id:'market_analyst',status:'COMPLETED'}]};
  const snapshot = {snapshot_id:'snapshot-27',content_hash:snapshotHash,source_provider_id:'AKSHARE',
    instruments:[{instrument_id:'CN.SH.600000'}],cutoff:'2026-11-30T08:00:00Z',research_eligible:true};
  const evidence = html => html.match(/data-paper-bound-round[\s\S]*?<\/section>/)?.[0] || '';
  const read = async patch => {
    const state = await setState({scheduler, snapshots:[snapshot],research_team:team,...patch});
    selectHomeSymbol('600000.SH');
    return evidence(await renderHome(state));
  };
  try {
    const positive = await read();
    assert.match(positive, /schedule-run-27/);
    assert.match(positive, /snapshot-27/);
    assert.match(positive, /AKSHARE/);
    assert.match(positive, /1\/5 已完成/);
    assert.match(positive, /ACTUAL_ROLE_REJECTED/);
    assert.match(positive, /未进入意图[\s\S]*未进入风控[\s\S]*未进入订单/);
    assert.doesNotMatch(await read({snapshots:[{...snapshot,instruments:[{instrument_id:'CN.SZ.000001'}]}]}),
      /schedule-run-27|ACTUAL_ROLE_REJECTED|AKSHARE/);
    assert.doesNotMatch(await read({scheduler:{...scheduler,last_task:{...task,account_id:'some-other-account'}}}),
      /schedule-run-27|ACTUAL_ROLE_REJECTED|AKSHARE/);
    const prepared = await read({results:[], scheduler:{...scheduler,last_task_key:null,last_task:null}});
    assert.match(prepared, /尚无能与当前账户及所选标的核对的同轮回执/);
    assert.doesNotMatch(prepared, /team-run-27|ACTUAL_ROLE_REJECTED|HOLD/);
    assert.doesNotMatch(await read({research_team:{...team,latest_run:{...team.latest_run,run_id:'other-run'}}}),
      /1\/5 已完成|ACTUAL_ROLE_REJECTED|未进入风控/);
    const binding = {task_key:taskKey,schedule_id:task.schedule_id,manifest_version:task.manifest_version};
    const completed = {task_id:taskKey,snapshot_id:snapshot.snapshot_id,acceptance_binding:binding,
      intent_summaries:[{instrument_id:'CN.SH.600000',action:'HOLD'}],
      automatic_acceptances:[{instrument_id:'CN.SH.600000',action:'HOLD',status:'HOLD',receipt:{reason_code:'RESEARCH_HOLD'}},
        {instrument_id:'CN.SZ.000001',action:'BUY',status:'ACCEPTED',receipt:{order_id:'FOREIGN_ORDER'}}]};
    const hold = await read({scheduler:{...scheduler,last_task:{...task,status:'SUCCEEDED',outcome:completed}}});
    assert.match(hold, /HOLD[\s\S]*RESEARCH_HOLD[\s\S]*未生成订单/);
    assert.doesNotMatch(hold, /FOREIGN_ORDER/);
  } finally { delete window.__AQN_PAPER_HOME; }
});

test('one composer writes only display favorites with stale selection checks without an account', async () => {
  const originalPreferences = window.__AQN_DISPLAY_PREFERENCES;
  const originalWatchlist = localWatchlist;
  window.__AQN_DISPLAY_PREFERENCES = {chart_watchlist:[],candidate_symbols:[]};
  localWatchlist = [];
  try {
    const state = await setState({
      stage:'ACCOUNT_SETUP_NOT_READY', readiness:unready, runtime:null, scheduler:null, portfolio:null,
      application:{...base.application,status:'NOT_READY',scheduler_worker:{enabled:false,running:false}},
      account_setup:{status:'NOT_INITIALIZED', can_initialize:true, account:null},
      account_configuration:{status:'UNCONFIGURED', configuration:null},
      account_assembly:{status:'NOT_ASSEMBLED',assembly:null},
    });
    const host = {outerHTML:await renderHome(state)};
    const field = {value:''};
    const root = {querySelector:selector => selector === '[data-home-conversation]' ? host
      : selector === '[data-home-chat-input="message"]' ? field : null};
    const send = async text => {
      field.value = text;
      await homeConversationActions['send-message'](root);
      await new Promise(resolve => setImmediate(resolve));
    };
    const writes = () => calls.filter(call => call.url === '/api/display-preferences')
      .map(call => JSON.parse(call.init.body));

    await send('添加自选 600519.SH');
    assert.deepEqual(localWatchlist, ['600519.SH']);
    assert.deepEqual(writes()[0].expected_watchlist, []);
    assert.match(host.outerHTML, /已保存看盘自选/);

    localWatchlist = ['600519.SH', '000001.SZ'];
    await send('移除自选 600519.SH');
    assert.deepEqual(localWatchlist, ['600519.SH', '000001.SZ']);
    assert.deepEqual(writes()[1].expected_watchlist, ['600519.SH']);
    assert.match(host.outerHTML, /自选已变更，请刷新后重试/);

    await send('指定待采用股票池 600519.SH');
    assert.deepEqual(writes()[2].candidate_symbols, ['600519.SH']);
    assert.match(host.outerHTML, /已保存待采用股票池/);
    assert.equal(calls.some(call => call.url === '/api/workbench/home_chat'), false);
  } finally {
    localWatchlist = originalWatchlist;
    await setPaperChartWatchlistSymbol('600519.SH', originalWatchlist.includes('600519.SH'));
    window.__AQN_DISPLAY_PREFERENCES = originalPreferences;
  }
});

test('local personal model selection reuses the same composer without account context or tools', async () => {
  const state = await setState({});
  const host = {outerHTML:await renderHome(state)};
  const field = {value:'A plain local question'};
  const root = {querySelector:selector => selector === '[data-home-conversation]' ? host
    : selector === '[data-home-chat-input="message"]' ? field : null};
  const threadId = 'HOME-THREAD-' + 'a'.repeat(32);
  const thread = {thread_id:threadId, account_id:accountId, title:'隔离会话', instrument_id:null};
  const turns = [];
  localChatResponder = (url, init) => {
    if (url.endsWith('/home_thread_create')) return response({status:'CREATED',thread});
    if (url.endsWith('/home_thread_open')) {
      assert.equal(JSON.parse(init.body).thread_id, threadId);
      return response({status:'READY',thread,items:turns,next_cursor:null});
    }
    if (url.endsWith('_options')) {
      return response({models:[
        {model:'saved-local-one',provider:'Ollama',protocol:'openai-chat-completions',reasoning_levels:[]},
        {model:'saved-local-two',provider:'Ollama',protocol:'openai-chat-completions',reasoning_levels:[]},
      ], context_scopes:['message-only']});
    }
    const body = JSON.parse(init.body);
    assert.deepEqual(Object.keys(body).sort(), [
      'command_key','context_scope','message','model','reasoning_effort','service_id','thread_id',
    ]);
    assert.equal(body.thread_id, threadId);
    assert.equal(body.model, 'saved-local-two');
    assert.equal(body.context_scope, 'recent-personal');
    assert.equal(body.reasoning_effort, null);
    assert.equal(body.message, field.value);
    if (body.message === '买入100股') {
      return response({command_key:body.command_key,paper_action:{
        reply:'请补充明确的证券代码和限价。', action_proposal:null, blockers:['ORDER_INSTRUMENT_ID_REQUIRED'],
      }});
    }
    turns.push({
      message_id:'local-reply', session_id:threadId, sender_type:'AGENT', content:'Actual fixture response',
      evidence:{home_conversation:{account_id:accountId,origin:'MODEL'},personal_chat_result:{model:body.model}},
    });
    return response({...body,reply:'Actual fixture response',execution_authority:false});
  };
  await homeConversationActions['load-personal-models'](root);
  assert.match(host.outerHTML, /saved-local-one/);
  assert.match(host.outerHTML, /saved-local-two/);
  await listeners.get('change')({target:{
    value:JSON.stringify(['default','saved-local-two']),
    matches:selector => selector === '[data-home-personal-model]',
    closest:selector => selector === '[data-home-conversation]' ? {parentElement:root} : null,
  }});
  await homeConversationActions['send-message'](root);
  assert.match(host.outerHTML, /Actual fixture response/);
  assert.equal(calls.filter(call => call.url === '/api/workbench/home_personal_chat').length, 1);
  field.value = '买入100股';
  await homeConversationActions['send-message'](root);
  assert.match(host.outerHTML, /模拟委托 · 系统回复/);
  assert.match(host.outerHTML, /请补充明确的证券代码和限价/);
  assert.equal(calls.filter(call => call.url === '/api/workbench/home_personal_chat').length, 2);
  assert.equal(calls.some(call => call.url === '/api/workbench/home_chat' || call.url.includes('/manual_order/')), false);
});

test('the saved Tencent daily disclosure reads only the selected archive and displays the original receipt time', async () => {
  const adapter = 'akshare-tencent-sina@1.18.95';
  const source = {...efinance, provider_id:'AKSHARE', adapter_provider_id:adapter, provider_contract_id:adapter};
  const workbench = await setState({
    data_sources:[source,efinance],
    account_configuration:{...configuration,configuration:{...configuration.configuration,data_binding_id:'AKSHARE',symbols:['002023.SZ']}},
  });
  const originalPreferences = window.__AQN_DISPLAY_PREFERENCES;
  const originalQuery = document.querySelector;
  window.__AQN_DISPLAY_PREFERENCES = {chart_watchlist:['002023.SZ']};
  selectHomeSymbol('002023.SZ');
  const result = {innerHTML:'',replaceChildren() { this.innerHTML = ''; }};
  const dates = {'time':'2026-11-27','open':'7.18','high':'7.72','low':'7.18','close':'7.71','volume':14332800};
  const localReads = [];
  let missing = false;
  marketResponder = (url) => {
    const path = new URL(url,'http://fixture');
    if (path.searchParams.get('history_mode') !== 'LOCAL_HISTORY') return response(pricePayload(source, '002023.SZ'));
    localReads.push(Object.fromEntries(path.searchParams));
    return missing ? response({error:'MARKET_TENCENT_HISTORY_NOT_RETAINED'},503) : response({
      symbol:'002023.SZ', instrument_id:'CN.SZ.002023', interval:'1d', source_mode:'LOCAL_HISTORY', bars:[dates],
      quote:{last:'7.71',as_of:'2026-11-27'},
      data:{source_key:'AKSHARE',provider_id:adapter,upstream:'TENCENT',origin:'LOCAL_TENCENT_DAILY_HISTORY',
        provider_contract_id:'akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95',
        transport:'LOCAL_RECEIPT',cache_status:'STORED',freshness_status:'HISTORICAL',price_basis:'RAW',fresh_at:null,
        retrieved_at:'2026-11-29T19:14:02.081290+00:00',display_only:true,paper_data_eligible:false,
        model_input_authorized:false,execution_authority:false},
    });
  };
  try {
    const html = await renderHome(workbench);
    const key = html.match(/data-market-saved-daily="([^"]+)"/)?.[1].replaceAll('&quot;', '"');
    assert.ok(key, 'the AKShare daily chart offers the disclosure');
    assert.equal(localReads.length, 0);
    const details = {isConnected:true,open:false,dataset:{marketSavedDaily:key},querySelector:() => result};
    document.querySelector = selector => selector === '[data-market-saved-daily][open]' ? details : originalQuery(selector);
    const summary = {parentElement:details};
    const click = () => listeners.get('click')({preventDefault() {},target:{
      closest: selector => selector === '[data-market-saved-daily-toggle]' ? summary : null,
    }});
    await click();
    assert.deepEqual(localReads,[{symbol:'002023.SZ',interval:'1d',provider_id:'AKSHARE',history_mode:'LOCAL_HISTORY'}]);
    assert.match(result.innerHTML,/历史留存.*腾讯日线/);
    assert.match(result.innerHTML,/7\.71/);
    assert.match(result.innerHTML,/2026-11-27 留存收盘/);
    assert.match(result.innerHTML,/2026\/11\/30 03:14（北京时间）/);
    assert.match(await renderHome(workbench), /data-market-saved-daily="[^"]+" open/);
    await click();
    missing = true;
    await click();
    assert.equal(localReads.length, 2);
    assert.match(result.innerHTML,/当前账户尚未留存此标的/);
    assert.doesNotMatch(result.innerHTML,/7\.71/);
    selectHomeInterval('1w');
    assert.doesNotMatch(await renderHome(workbench), /data-market-saved-daily-toggle/);
  } finally {
    document.querySelector = originalQuery;
    window.__AQN_DISPLAY_PREFERENCES = originalPreferences;
  }
});
