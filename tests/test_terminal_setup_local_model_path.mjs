import assert from 'node:assert/strict';
import fs from 'node:fs';

const listeners = new Map();
globalThis.window = {
  location: {hash: '#/setup', search: ''},
  addEventListener() {},
};
globalThis.document = {
  addEventListener(type, handler) {
    const handlers = listeners.get(type) || [];
    handlers.push(handler);
    listeners.set(type, handlers);
  },
  getElementById() { return null; },
};

const {renderSetup, readDailySetupChoices} = await import(
  new URL('../src/aq_next/static/js/views/setup.js', import.meta.url)
);

function attribute(tag, name) {
  return tag.match(new RegExp('(?:^|\\s)' + name + '="([^"]*)"'))?.[1] ?? '';
}

function controlsFromRenderedSetup(html) {
  const controls = new Map();
  for (const match of html.matchAll(/<(input|select|textarea)\b[^>]*>/g)) {
    const tag = match[0];
    const id = attribute(tag, 'id');
    if (!id) continue;
    let value = attribute(tag, 'value');
    if (match[1] === 'select') {
      const end = html.indexOf('</select>', match.index + tag.length);
      const body = html.slice(match.index + tag.length, end);
      const selected = body.match(/<option\b[^>]*\bselected\b[^>]*>/);
      value = selected ? attribute(selected[0], 'value') : '';
    }
    controls.set(id, {id, value});
  }

  const localFieldTag = html.match(/<div\b[^>]*\bid="config-local-model-resource-field"[^>]*>/)?.[0] || '';
  controls.set('config-local-model-resource-field', {
    hidden: /(?:^|\s)hidden(?:\s|>)/.test(localFieldTag),
  });
  const scope = html.match(/data-draft-scope="([^"]+)"/)?.[1] || '';
  const section = {
    getAttribute(name) {
      return name === 'data-draft-scope' ? scope : null;
    },
    querySelector(selector) {
      return controls.get(selector.startsWith('#') ? selector.slice(1) : selector) || null;
    },
  };
  for (const control of controls.values()) {
    if (!control.id) continue;
    control.closest = (selector) => selector === '[data-daily-stage="choices"]' ? section : null;
  }
  return {controls, section};
}

const state = {
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_setup: {
    status: 'INITIALIZED',
    can_initialize: false,
    account: {account_id: 'setup-form-test', initial_cash: '100000.00'},
  },
  account_configuration: {status: 'UNCONFIGURED', configuration: null},
  account_assembly: {status: 'NOT_ASSEMBLED', assembly: null},
  model_settings: {
    enabled: true,
    provider_type: 'openai-compatible',
    protocol: 'openai',
    quick_model: 'remote-research-model',
  },
  data_sources: [{
    provider_id: 'EFINANCE',
    display_name: '已保存的日线源',
    connection_mode: 'http',
    auth_mode: 'none',
  }],
  readiness: {},
  resource_gaps: [],
};

const terminalHtml = fs.readFileSync(
  new URL('../src/aq_next/static/ui/terminal.html', import.meta.url),
  'utf8',
);
assert.match(terminalHtml, /data-nav="quick"[^>]*>设置<\/a>/,
  'the real terminal exposes account settings as a primary navigation entry');
const terminalRouter = fs.readFileSync(
  new URL('../src/aq_next/static/js/terminal.js', import.meta.url),
  'utf8',
);
assert.match(terminalRouter, /setup:\s*renderSetup/,
  'the original Setup hash still routes to the wizard rendered below');

const html = await renderSetup(state);
assert.match(html, /id="config-model-source"/,
  'the rendered default daily Setup form has an explicit model source selector');
assert.doesNotMatch(html, /id="config-local-model-resource-dir"/);

const {controls, section} = controlsFromRenderedSetup(html);
assert.equal(controls.get('config-model-source')?.value, 'SAVED_QUICK',
  'the actual default form starts with the protected saved quick model');
assert.equal(controls.get('config-model-name')?.value, 'remote-research-model');
assert.doesNotMatch(html, /PINNED_LOCAL_QWEN|config-local-model-resource-dir/);

controls.get('config-data-binding-id').value = 'EFINANCE';
const root = {
  querySelector(selector) {
    if (selector === '[data-daily-stage="choices"]') return section;
    return section.querySelector(selector);
  },
};

assert.deepEqual(readDailySetupChoices(root, state).symbols, []);
controls.get('config-symbol-scope').value = '002023.sz，601899.SH,603992.SH';
const remoteChoices = readDailySetupChoices(root, state);
assert.deepEqual(remoteChoices.symbols, ['002023.SZ', '601899.SH', '603992.SH']);
assert.equal(Object.hasOwn(remoteChoices, 'universe_mode'), false);
assert.equal(Object.hasOwn(remoteChoices, 'research_mode'), false);
controls.get('config-symbol-scope').value = 'ALL_MARKET';
assert.equal(readDailySetupChoices(root, state).universe_mode, 'ALL_MARKET');
controls.get('config-symbol-scope').value = remoteChoices.symbols.join(',');
assert.equal(remoteChoices.model_name, 'remote-research-model');
assert.equal(Object.hasOwn(remoteChoices, 'model_provider_id'), false,
  'the browser never claims a provider identity');
assert.equal(Object.hasOwn(remoteChoices, 'model_source'), false,
  'the UI-only source selector is not sent to the backend allowlist');
assert.equal(Object.hasOwn(remoteChoices, 'local_model_resource_dir'), false,
  'the saved remote path does not acquire a local directory');

controls.get('config-model-source').value = 'PINNED_LOCAL_QWEN';
assert.throws(() => readDailySetupChoices(root, state), /ACCOUNT_CONFIG_DAILY_MODEL_SOURCE_INVALID/);
controls.get('config-model-source').value = 'SAVED_QUICK';

const savedLocalPath = 'D:\\AstraQuant-models\\qwen3-4b';
const staleLocalState = {
  ...state,
  account_configuration: {
    status: 'STALE_DIGEST_REQUIRES_RECONFIGURE',
    configuration: null,
    reason: 'ACCOUNT_CONFIG_DIGEST_MISMATCH',
    saved_model_selection: {
      schema: 'AQN-PAPER-ACCOUNT-CONFIG/7',
      model_provider_id: 'llama-cpp',
      model_name: 'aqn-qwen3-4b-pinned-candidate',
      local_model_resource_dir: savedLocalPath,
      data_binding_id: 'EFINANCE',
      max_cash_fraction: '0.20',
      max_position_lots: 1,
      minimum_listing_calendar_months: 6,
    },
  },
};
const staleLocalHtml = await renderSetup(staleLocalState);
const {controls: staleLocalControls} = controlsFromRenderedSetup(staleLocalHtml);
assert.equal(staleLocalControls.get('config-model-source')?.value, 'PINNED_LOCAL_QWEN',
  'the stale Setup form restores the explicit local selection from its safe saved-choice projection');
assert.doesNotMatch(staleLocalHtml, /id="config-local-model-resource-dir"/);
assert.equal(staleLocalHtml.includes(savedLocalPath), false, 'old machine path remains out of the rendered form');
const restored = readDailySetupChoices({
  querySelector: selector => staleLocalControls.get(selector.slice(1)) || null,
}, staleLocalState);
assert.equal(restored.local_model_resource_dir, savedLocalPath);
assert.equal(restored.model_name, 'aqn-qwen3-4b-pinned-candidate');

console.log('PASS terminal Setup default local model selection and serialization');
const assembledState = {
  ...state,
  account_configuration: {status: 'CONFIGURED', configuration: {
    schema: 'AQN-PAPER-ACCOUNT-CONFIG/7', data_binding_id: 'AKSHARE',
  }},
  account_assembly: {status: 'ASSEMBLED'},
  application: {status: 'NOT_READY'},
  scheduler: {plan_state: 'PAUSED'},
  data_sources: [{provider_id: 'AKSHARE', authority: 'RESEARCH_INPUT_ONLY',
    paper_eligibility: 'NOT_QUALIFIED', paper_data_eligible: false}],
  readiness: {data: false, clock: false, policy: false, model: false},
};
const preparedView = await renderSetup(assembledState);
assert.match(preparedView, /暂不能启动模拟盘/);
for (const [key, label] of Object.entries({
  data: '行情与模拟成交', clock: '可信时钟', policy: '执行策略与风控', model: '团队模型',
})) {
  assert.ok(preparedView.includes(`data-setup-blocker="${key}"><strong>${label}</strong>`));
}
assert.match(preparedView, /AKSHARE 仅供研究观察/);
const readyView = await renderSetup({...assembledState, application: {status: 'READY'},
  readiness: {data: true, clock: true, policy: true, model: true},
  data_sources: [{provider_id: 'AKSHARE', paper_data_eligible: true}]});
assert.doesNotMatch(readyView, /暂不能启动模拟盘|仅供研究观察/);


const savedQuick = renderSetup({
  ...assembledState, model_settings: {quick_model: 'offline-demo'},
  account_configuration: {status: 'CONFIGURED', configuration: {
    ...assembledState.account_configuration.configuration,
    model_provider_id: 'llama-cpp', model_name: 'aqn-qwen3-4b-pinned-candidate',
  }},
}, {quick: true});
assert.match(savedQuick, /id="saved-account-model" disabled><option selected>本地 Qwen3-4B/);
assert.match(savedQuick, /id="saved-account-source" disabled><option selected>AKSHARE/);
assert.doesNotMatch(savedQuick, /data-daily-action="confirm"/);
const newQuick = renderSetup(state, {quick: true});
assert.deepEqual([...newQuick.matchAll(/data-quick-section="([^"]+)"/g)].map(match => match[1]),
  ['market', 'model', 'paper']);
assert.match(newQuick, /href="\/settings.html#data-source-title">编辑行情来源/);
assert.match(newQuick, /href="\/settings.html#model-config-title">编辑模型服务/);
assert.ok(newQuick.includes('href="/app/?mode=paper#/sandbox-roles">配置本地沙盒五角色模型'));
assert.match(newQuick, /<details class="advanced-config" id="quick-paper-binding">/);

assert.match(newQuick, /id="config-data-binding-id"/);
assert.match(newQuick, /id="config-model-source"/);
assert.match(newQuick, /data-daily-action="derive"/);
console.log('PASS account quick settings use the bound pair and the original first-save form');
