// Actual-data Home and production API serialization with a synthetic DTO,
// minimal native <details> fixture and intercepted transport. No hosted account,
// browser, real vendor call or live Paper start is exercised here.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {registerHooks} from 'node:module';
import test from 'node:test';

const js = new URL('../src/aq_next/static/js/', import.meta.url);
const WORKBENCH = '/api/workbench';
const START = `${WORKBENCH}/start_paper_application`;
const PREPARE = `${WORKBENCH}/prepare_paper_application`;
const listeners = new Map();
const notices = [];
let dto;
let panel;
let replies = new Map();
let calls = [];
let unexpected = [];

globalThis.reviewedStartNotices = notices;
registerHooks({
  load(url, context, nextLoad) {
    if (url !== new URL('components.js', js).href) return nextLoad(url, context);
    return {format:'module', shortCircuit:true, source:`
      export function notice(title, body) { globalThis.reviewedStartNotices.push({title, body}); }
      export function pill() { return ''; }
      export function emptyState() { return ''; }
    `};
  },
});

globalThis.window = {
  __AQN_TOKEN: 'fixture-csrf',
  location: {search:'?mode=paper', hash:'#/home'},
  addEventListener(type, listener) { listeners.set(type, listener); },
};
globalThis.document = {
  getElementById() { return null; },
  querySelector(selector) { return selector === '[data-paper-start-review]' ? panel : null; },
  querySelectorAll() { return []; },
  addEventListener() {},
};

function response(value) {
  return {ok:true, status:200, async json() { return structuredClone(value); }};
}
function started(resumeStatus = 'ACTIVE') {
  return {status:'STARTED', reasons:[], broker_capability:false, live_capability:false,
    steps:{review:{status:'VERIFIED'}, resume:{status:resumeStatus}}};
}
function refused(reason) {
  return {status:'NOT_READY', reasons:[reason], broker_capability:false, live_capability:false, steps:{}};
}
globalThis.fetch = async (path, options = {}) => {
  if (path === WORKBENCH && options.method === undefined) {
    calls.push({path});
    if (!dto) throw new TypeError('controlled temporary Workbench outage');
    return response(dto);
  }
  const call = {path, method:options.method, body:options.body, headers:options.headers};
  calls.push(call);
  const reply = replies.get(path);
  if (options.method !== 'POST' || !reply) {
    unexpected.push(call);
    throw new Error(`Unexpected fixture request: ${options.method} ${path}`);
  }
  return response(await reply(call));
};

const {homeActions, renderHome} = await import(new URL('views/home.js', js));
const {getState, refresh} = await import(new URL('terminal/store.js', js));
const {paperStartReviewIdentity, startPaperApplication} = await import(new URL('api.js', js));

function seed(accountPart, configurationPart = 'a', assemblyPart = 'b') {
  const identity = {
    schema:'AQN-PAPER-CURRENT-PROFILE-IDENTITY/1',
    profile_binding_sha256:'e'.repeat(64),
    configuration_digest:configurationPart.repeat(64),
    assembly_digest:assemblyPart.repeat(64),
    account_id:'paper-account-' + accountPart.repeat(32),
  };
  const saved = {account_id:identity.account_id, initial_cash:'124520.00'};
  return {
    stage:'ACCOUNT_SETUP_NOT_READY', user_paper_uat:'NOT_READY', broker_enabled:false, live_enabled:false,
    runtime:null, scheduler:null, validation:null,
    readiness:{model:false,data:false,clock:false,policy:false,fill:false},
    application:{status:'NOT_READY', mode:'PAPER', broker_capability:false, live_capability:false,
      reasons: ['MODEL_CAPABILITY_NOT_READY']},
    snapshots:[], results:[], resource_gaps:[], recovery_errors:[], data_sources:[],
    model_settings:{enabled:true, api_key:'not-for-the-review', base_url:'https://not-for-the-review.invalid'},
    account_setup:{status:'INITIALIZED', can_initialize:false,
      account:{...saved, name:'日线验收账户', available_cash:saved.initial_cash, cash:saved.initial_cash,
        version:0, new_enabled:false, paused:false, lots:[], orders:{}}},
    account_configuration:{status:'CONFIGURED',configuration:{
      ...saved, digest:identity.configuration_digest, schema:'AQN-PAPER-ACCOUNT-CONFIG/7',
      data_binding_id:'AKSHARE', model_name:'fixture-research-model', strategy_version:'fixture-daily-v7',
      schedule:{timezone:'Asia/Shanghai',run_times:['16:00:00'],trading_days:['2026-11-23']},
      max_cash_fraction:'0.20', max_position_lots:12, minimum_listing_calendar_months:9,
    }},
    account_assembly:{status:'ASSEMBLED',assembly:{
      ...saved, digest:identity.assembly_digest, configuration_digest:identity.configuration_digest,
    }},
    paper_preparation:{status:'NOT_PREPARED',policy_calendar_bound:false,
      workers_started:false,new_orders_enabled:false},
    paper_start_review:identity,
  };
}

function openPaused(state, activationRecorded) {
  const next = structuredClone(state);
  next.stage = 'ENGINEERING_VALIDATION';
  next.application.status = 'READY';
  next.application.reasons = [];
  next.runtime = {mode:'PAPER', ledger_capability:true, broker_capability:false, live_capability:false,
    ledger:{...next.account_setup.account, paused:true, version:7, hard_lock:false, timing_pending:[]}};
  next.scheduler = {plan_state:'PAUSED', process_state:'RUNNING', activation_recorded:activationRecorded,
    emergency_stop:null, last_task:null, last_task_key:null};
  next.scheduler_worker = {enabled:activationRecorded,running:activationRecorded,last_error:null};
  next.paper_preparation = {status:'PREPARED',policy_calendar_bound:true,
    workers_started:activationRecorded,new_orders_enabled:false};
  return next;
}

function setRoute(hash) {
  window.location.hash = hash;
  listeners.get('hashchange')?.();
}

function mount(markup) {
  const match = markup.match(/<details id="paper-start-review"[^>]*data-paper-start-review="(\d+)"[^>]*>[\s\S]*?<\/details>/);
  if (!match) { panel = null; return null; }
  const ackHtml = match[0].match(/<input id="paper-start-ack"[^>]*>/)?.[0];
  const submitHtml = match[0].match(/<button[^>]*data-paper-start-submit[^>]*>/)?.[0];
  assert.ok(ackHtml && submitHtml, 'fixture contract: correct review controls');
  const status = {textContent: match[0].match(/data-paper-start-status[^>]*>([^<]*)</)?.[1] || ''};
  const ack = {checked:/\bchecked\b/.test(ackHtml), disabled:/\bdisabled\b/.test(ackHtml),
    focus() { this.focused = true; }};
  const next = {
    markup:match[0], open:/\bopen\b/.test(match[0].split('>')[0]), ack, status,
    getAttribute(name) { return name === 'data-paper-start-review' ? match[1] : null; },
    querySelector(name) { return {'#paper-start-ack':ack, '[data-paper-start-status]':status,
      '[data-paper-start-submit]':button}[name] || null; },
    set outerHTML(value) { mount(value); },
  };
  const button = {
    disabled:/\bdisabled\b/.test(submitHtml),
    closest(name) { return name === '[data-paper-start-review]' ? next : null; },
    hasAttribute(name) { return name === 'data-paper-start-submit'; },
  };
  // Keep actual panel identity for closest()/root.contains() and mutations.
  next.button = button;
  panel = next;
  return panel;
}

const root = {contains(candidate) { return candidate === panel; }};
const action = (name, selected = panel?.button) => homeActions[name](root, selected);
const posts = (path = null) => calls.filter((call) => call.method === 'POST' && (!path || call.path === path));
const buttonTag = (html, name) => html.match(new RegExp(`<button[^>]*data-act="${name}"[^>]*>`))?.[0] || '';

async function render() {
  const state = getState();
  assert.ok(state, 'fixture Workbench should be valid');
  const html = await renderHome(state);
  assert.ok(html);
  mount(html);
  return html;
}

async function begin(state, pathReplies = {}, search = '?mode=paper') {
  panel = null;
  calls = [];
  notices.length = 0;
  unexpected = [];
  replies = new Map(Object.entries(pathReplies));
  window.location.search = search;
  setRoute('#/home');
  dto = state;
  assert.deepEqual(await refresh(), state);
  return render();
}

function confirmReview() {
  assert.ok(panel && !panel.ack.disabled && !panel.button.disabled);
  panel.open = true;
  panel.ack.checked = true;
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return {promise, resolve};
}

function assertExactReviewedRequest(call, identity) {
  const body = JSON.parse(call.body);
  const canonical = Object.fromEntries(Object.entries(identity).sort(([left],[right]) => left.localeCompare(right)));
  const digest = createHash('sha256').update(JSON.stringify(canonical)).digest('hex');
  assert.deepEqual(Object.keys(body), ['command_key', 'reviewed_identity']);
  assert.deepEqual(body.reviewed_identity, identity);
  assert.match(body.command_key, new RegExp(`^terminal:start:reviewed:${digest}:[a-f0-9]{32}$`));
  assert.deepEqual(call.headers, {'Content-Type':'application/json','X-AQN-CSRF':'fixture-csrf'});
}

test('Home discloses saved review facts and only explicit confirmation submits the held identity once', async () => {
  const state = openPaused(seed('1'), false);
  const entered = deferred(), returnResult = deferred();
  const html = await begin(state, {[START]:() => { entered.resolve(); return returnResult.promise; }});
  assert.match(html, /核对并启动模拟盘/);
  assert.match(panel.markup, /真实行情，资金和成交均为模拟/);
  for (const fact of ['日线验收账户 · 11111111', '124,520.00 CNY', 'AKShare',
    'fixture-research-model', 'fixture-daily-v7', '16:00:00（北京时间）',
    '0.20 × 初始本金', '12 个板块交易单位', '9 个自然月']) {
    assert.ok(panel.markup.includes(fact), fact);
  }
  assert.doesNotMatch(panel.markup, /not-for-the-review|paper-account-|[a-f0-9]{64}/);
  assert.equal(panel.open, false);
  panel.ack.checked = true;
  await action('start-app');
  assert.equal(posts().length, 0, 'closed review cannot send');
  panel.open = true;
  panel.ack.checked = false;
  await action('start-app');
  assert.match(panel.status.textContent, /勾选/);
  assert.equal(posts().length, 0);

  confirmReview();
  const first = action('start-app');
  await entered.promise;
  await action('start-app');
  assert.equal(posts().length, 1, 'second click must not send another request');
  assertExactReviewedRequest(posts(START)[0], state.paper_start_review);
  returnResult.resolve(started());
  assert.equal((await first).status, 'STARTED');
  assert.match(panel.status.textContent, /已收到启动回执/);
  assert.equal(panel.button.disabled, true);
  await action('start-app');
  assert.equal(posts().length, 1, 'confirmed final result cannot re-arm');
  assert.deepEqual(unexpected, []);
});

test('Home prepares a configured inactive account before offering reviewed Start', async () => {
  const initial = seed('f');
  const prepared = openPaused(initial, false);
  const html = await begin(initial, {[PREPARE]: () => {
    dto = prepared;
    return {status:'PREPARED_NOT_READY',reasons:['DAILY_SOURCE_RIGHTS_REQUIRED'],
      broker_capability:false,live_capability:false};
  }});
  assert.match(html, /data-act="prepare-app"/);
  assert.doesNotMatch(html, /data-paper-start-review=/);
  const {bindActions} = await import(new URL('terminal/wiring.js', js));
  const events = new Map();
  const button = {
    getAttribute: () => html.match(/data-act="(prepare-app)"/)[1],
    closest: () => button, textContent: '准备模拟环境', isConnected: true,
  };
  bindActions({
    contains: node => node === button,
    addEventListener: (name, fn) => events.set(name, fn),
  });
  events.get('click')({target: button, preventDefault() {}});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(posts(PREPARE).length, 1);
  assert.equal(posts(START).length, 0);
  const after = await render();
  assert.doesNotMatch(after, /data-act="prepare-app"/);
  assert.match(after, /data-paper-start-review=/);
  assert.equal(posts(`${WORKBENCH}/resume`).length, 0);
  assert.deepEqual(unexpected, []);
});

test('missing saved risk or mismatched proof cannot manufacture a review', async () => {
  const missing = seed('2');
  delete missing.account_configuration.configuration.max_position_lots;
  await begin(openPaused(missing, false));
  assert.match(panel.markup, /单标的持仓上限<\/dt><dd>未知/);
  assert.equal(panel.ack.disabled, true);
  assert.equal(panel.button.disabled, true);
  await action('start-app');
  const mismatched = seed('3');
  mismatched.account_assembly.assembly.digest = 'f'.repeat(64);
  const html = await begin(openPaused(mismatched, false));
  assert.match(html, /当前账户的已保存配置无法核对/);
  assert.equal(panel, null);
  await action('start-app');
  assert.equal(posts().length, 0);
  assert.deepEqual(unexpected, []);
});

test('an observed changed or reappearing proof cannot submit the old reviewed panel', async () => {
  const old = openPaused(seed('4'), false);
  await begin(old);
  confirmReview();
  const stale = panel;
  dto = seed('4', 'c', 'd');
  await refresh();
  assert.equal(stale.ack.checked, false);
  assert.equal(stale.ack.disabled, true);
  assert.equal(stale.button.disabled, true);
  await action('start-app', stale.button);
  dto = old;
  await refresh();
  await action('start-app', stale.button);
  await render();
  assert.notEqual(panel.getAttribute('data-paper-start-review'), stale.getAttribute('data-paper-start-review'));
  assert.equal(panel.ack.checked, false);
  assert.equal(panel.open, false);
  assert.equal(posts().length, 0);
  assert.deepEqual(unexpected, []);
});

test('after a transport outage and unreadable state, retry is explicit and byte-for-byte identical', async () => {
  const state = openPaused(seed('5'), false);
  let n = 0;
  await begin(state, {[START]:() => {
    if (++n === 1) throw new TypeError('controlled uncertain transport');
    return started('ALREADY_ACTIVE');
  }});
  confirmReview();
  assert.equal(await action('start-app'), null);
  assert.equal(posts(START).length, 1);
  assert.match(panel.markup, /重试同一启动请求/);
  dto = null;
  assert.equal(await refresh(), null);
  assert.equal(panel.ack.checked, false);
  dto = state;
  await refresh();
  await render();
  assert.match(panel.markup, /重试同一启动请求/);
  assert.equal(panel.open, false);
  assert.equal(panel.ack.checked, false);
  assert.equal(posts(START).length, 1);
  confirmReview();
  assert.equal((await action('start-app')).steps.resume.status, 'ALREADY_ACTIVE');
  assert.equal(posts(START).length, 2);
  assert.equal(posts(START)[1].body, posts(START)[0].body);
  assertExactReviewedRequest(posts(START)[1], state.paper_start_review);
  assert.match(panel.status.textContent, /未重复启动/);
  assert.deepEqual(unexpected, []);
});

test('a delayed previous account receipt cannot present success on the newer account', async () => {
  const entered = deferred(), returnResult = deferred();
  await begin(openPaused(seed('6'), false), {[START]:() => { entered.resolve(); return returnResult.promise; }});
  confirmReview();
  const old = action('start-app');
  await entered.promise;
  dto = openPaused(seed('7'), false);
  await refresh();
  await render();
  returnResult.resolve(started());
  assert.equal(await old, null);
  assert.match(panel.markup, /77777777/);
  assert.doesNotMatch(panel.status.textContent, /已收到|已确认/);
  assert.equal(panel.ack.checked, false);
  assert.equal(posts().length, 1);
  assert.deepEqual(notices, []);
  assert.deepEqual(unexpected, []);
});

test('a stale server refusal requires a new disclosure and acknowledgement', async () => {
  const state = openPaused(seed('8'), false);
  await begin(state, {[START]:() => refused('PAPER_START_REVIEW_STALE')});
  confirmReview();
  const previous = panel.getAttribute('data-paper-start-review');
  assert.equal((await action('start-app')).status, 'NOT_READY');
  assert.match(panel.status.textContent, /重新核对/);
  assert.notEqual(panel.getAttribute('data-paper-start-review'), previous);
  assert.equal(panel.open, false);
  assert.equal(panel.ack.checked, false);
  await action('start-app');
  assert.equal(posts().length, 1);
  assert.deepEqual(unexpected, []);
});

test('leaving Home during an issued command hides its late result without creating a retry key', async () => {
  const state = openPaused(seed('9'), false);
  const entered = deferred(), returnResult = deferred();
  let n = 0;
  await begin(state, {[START]:() => {
    if (++n === 1) { entered.resolve(); return returnResult.promise; }
    return started();
  }});
  confirmReview();
  const old = action('start-app');
  await entered.promise;
  setRoute('#/setup');
  panel = null;
  setRoute('#/home');
  await render();
  returnResult.resolve(started());
  assert.equal(await old, null);
  assert.equal(panel.ack.checked, false);
  assert.deepEqual(notices, []);
  assert.match(panel.markup, /重试同一启动请求/);
  confirmReview();
  assert.equal((await action('start-app')).status, 'STARTED');
  assert.equal(posts(START).length, 2);
  assert.equal(posts(START)[1].body, posts(START)[0].body);
  assert.deepEqual(unexpected, []);
});

test('prepared paused actual Home requires reviewed Start both before and after a prior activation', async () => {
  const base = seed('a');
  const routes = {[`${WORKBENCH}/resume`]:()=>({status:'READY'})};
  let html = await begin(openPaused(base, false), routes);
  assert.match(html, /运行详情/);
  assert.match(html, /待确认首次启动/);
  assert.match(html, /核对并启动模拟盘/);
  assert.doesNotMatch(html, /data-act="(?:open-app|bind-policy)"/);
  assert.match(buttonTag(html,'resume'), /disabled/);
  assert.doesNotMatch(buttonTag(html,'stop'), /disabled/);
  assert.doesNotMatch(buttonTag(html,'emergency-stop'), /disabled/);
  await action('open-app');
  await action('bind-policy');
  await action('resume');
  assert.equal(posts().length, 0, 'stale affordances cannot send an initial write');

  html = await begin(openPaused(base, true), routes);
  assert.match(html, /已暂停/);
  assert.match(html, /data-paper-start-review=/);
  assert.match(buttonTag(html,'resume'), /disabled/);
  assert.equal(await action('resume'), null);
  assert.equal(posts(`${WORKBENCH}/resume`).length, 0);
  assert.deepEqual(unexpected, []);
});

test('legacy preparation and one-key Start contracts do not acquire a reviewed payload', async () => {
  const state = seed('b');
  const html = await begin(state, {[START]:()=>started()}, '');
  assert.match(html, /一键启动模拟盘/);
  assert.match(html, /data-act="open-app"/);
  assert.match(html, /data-act="bind-policy"/);
  assert.equal(panel, null);
  await action('start-app');
  assert.deepEqual(Object.keys(JSON.parse(posts()[0].body)), ['command_key']);
  assert.doesNotMatch(JSON.parse(posts()[0].body).command_key, /reviewed/);
  assert.deepEqual(unexpected, []);
});

test('API refuses extra identity fields without serializing or POSTing them', async () => {
  const identity = {...seed('c').paper_start_review, api_key:'injected-fixture'};
  await begin(seed('c'));
  assert.equal(paperStartReviewIdentity(identity), null);
  await assert.rejects(startPaperApplication(`terminal:start:reviewed:${'a'.repeat(64)}:${'a'.repeat(32)}`, identity),
    /PAPER_START_REVIEW_REQUEST_INVALID/);
  assert.equal(posts().length, 0);
  assert.deepEqual(unexpected, []);
});

test('configuration changed during key derivation is never substituted into the issued action', async () => {
  const initial = openPaused(seed('d'), false);
  const hashEntered = deferred(), completeHash = deferred();
  const realCrypto = Object.getOwnPropertyDescriptor(globalThis, 'crypto');
  const digest = globalThis.crypto.subtle.digest.bind(globalThis.crypto.subtle);
  const random = globalThis.crypto.getRandomValues.bind(globalThis.crypto);
  await begin(initial, {[START]:()=>started()});
  Object.defineProperty(globalThis, 'crypto', {configurable:true, value:{
    subtle:{async digest(...args) {
      hashEntered.resolve();
      await completeHash.promise;
      return digest(...args);
    }},
    getRandomValues:random,
  }});
  try {
    confirmReview();
    const pending = action('start-app');
    await hashEntered.promise;
    dto = openPaused(seed('d', 'c', 'f'), false);
    await refresh();
    completeHash.resolve();
    assert.equal(await pending, null);
    assert.equal(posts().length, 0);
    await render();
    assert.equal(panel.ack.checked, false);
    assert.equal(panel.open, false);
  } finally {
    Object.defineProperty(globalThis, 'crypto', realCrypto);
  }
  confirmReview();
  assert.equal((await action('start-app')).status, 'STARTED');
  assertExactReviewedRequest(posts(START)[0], dto.paper_start_review);
  assert.deepEqual(unexpected, []);
});

test('a final unready response is shown without rewriting readiness or rearming the reviewed command', async () => {
  const state = openPaused(seed('e'), false);
  await begin(state, {[START]:() => {
    dto = structuredClone(state);
    dto.application.status = 'NOT_READY';
    dto.application.reasons = ['MODEL_CAPABILITY_NOT_READY'];
    return refused('MODEL_CAPABILITY_NOT_READY');
  }});
  confirmReview();
  assert.equal((await action('start-app')).status, 'NOT_READY');
  assert.match(panel.status.textContent, /服务端未确认启动.*模型未就绪/);
  assert.equal(panel.button.disabled, true);
  assert.equal(getState().application.status, 'NOT_READY');
  assert.deepEqual(getState().readiness, state.readiness);
  await action('start-app');
  assert.equal(posts().length, 1);
  assert.deepEqual(unexpected, []);
});
