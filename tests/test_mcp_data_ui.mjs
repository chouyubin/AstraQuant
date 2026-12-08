import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const html = fs.readFileSync('src/aq_next/static/settings.html', 'utf8');
const settingsSource = fs.readFileSync('src/aq_next/static/js/pages/settings.js', 'utf8');
const source = fs.readFileSync('src/aq_next/static/js/mcp-data.js', 'utf8')
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '')
  .replace(/^export\s+/gm, '')
  + '\n;globalThis.bindMcpData = bindMcpData;';

class Element {
  constructor(tag = '') {
    this.tag = tag;
    this.children = [];
    this.events = {};
    this.dataset = {};
    this.textContent = '';
    this.className = '';
    this.disabled = false;
    this.hidden = false;
    this.checked = false;
    this._value = undefined;
  }
  set id(value) { this._id = value; this._owner.set(value, this); }
  get id() { return this._id; }
  set value(value) { this._value = String(value); }
  get value() {
    if (this._value !== undefined) return this._value;
    return this.tag === 'select' ? (this.children[0]?.value || '') : '';
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; this._value = undefined; }
  addEventListener(type, fn) { (this.events[type] ||= []).push(fn); }
  setAttribute(name, value) { (this.attributes ||= {})[name] = String(value); }
  getAttribute(name) { return this.attributes?.[name] ?? null; }
  async fire(type) {
    if (this.disabled) return;
    const event = { preventDefault() {}, target: this, currentTarget: this };
    for (const fn of this.events[type] || []) await fn(event);
  }
}

function config(transport = 'http') {
  return {
    server_id: transport === 'stdio' ? 'local-reader' : 'quotes',
    display_name: transport === 'stdio' ? 'Local reader' : 'Quote service',
    transport,
    enabled: true,
    classification: 'READ_ONLY',
    allowed_tools: [],
    command: transport === 'stdio' ? 'C:\\Fixture\\reader.exe' : '',
    args: transport === 'stdio' ? ['--stdio'] : [],
    cwd: transport === 'stdio' ? 'C:\\Fixture' : '',
    scope_root: transport === 'stdio' ? 'C:\\Fixture' : '',
    env_keys: [],
    base_url: transport === 'http' ? 'https://quotes.example/mcp' : '',
    network: transport === 'http' ? 'REMOTE' : 'NONE',
    timeout_seconds: 10,
    max_output_bytes: 65536,
    tool_result_max_bytes: 8192,
    max_calls_per_run: 6,
  };
}

const tool = {
  name: 'get_quote',
  tool_id: 'quotes:get_quote',
  description: '读取公开报价',
  input_schema: { type: 'object', properties: { symbol: { type: 'string' } } },
  allowed_by_name_policy: true,
};

function harness({ saveError = null } = {}) {
  const elements = new Map();
  const calls = [];
  const configs = new Map();
  let savedSource = null;
  let approved = false;
  for (const [, id] of html.matchAll(/id="([^"]+)"/g)) {
    const element = new Element();
    element._owner = elements;
    element.id = id;
  }
  const context = {
    AbortController,
    document: {
      getElementById: (id) => elements.get(id) || null,
      createElement(tag) {
        const element = new Element(tag);
        element._owner = elements;
        return element;
      },
    },
    post: async (path, payload) => {
      const action = path.split('/').pop();
      calls.push({ action, payload });
      if (action === 'mcp_list') return { servers: [...configs.values()] };
      if (action === 'mcp_save') {
        if (saveError) throw saveError;
        configs.set(payload.config.server_id, { ...payload.config, allowed_tools: [] });
        return { state: 'saved', server: configs.get(payload.config.server_id) };
      }
      if (action === 'mcp_disable') {
        const item = configs.get(payload.server_id);
        configs.set(payload.server_id, { ...item, enabled: false });
        return { state: 'disabled', server: configs.get(payload.server_id) };
      }
      if (action === 'mcp_stdio_approval_preview') return {
        state: 'approval_required', approval_token: 'one-time-token',
        command: 'C:\\Fixture\\reader.exe', args: ['--stdio'], cwd: 'C:\\Fixture',
        resolved_executable_path: 'C:\\Fixture\\reader.exe',
        scope_root: 'C:\\Fixture', executable_sha256: 'a'.repeat(64), executable_bytes: 20,
        environment_keys: [],
      };
      if (action === 'mcp_stdio_approve') { approved = true; return { state: 'approved_for_this_session' }; }
      if (action === 'mcp_discover') return { state: 'discovered_unverified', tools: [tool], paper_data_eligible: false };
      if (action === 'mcp_save_allowed_tools') {
        const item = configs.get(payload.server_id);
        configs.set(payload.server_id, { ...item, allowed_tools: payload.tools });
        return { state: 'allowlist_saved', server: configs.get(payload.server_id) };
      }
      if (action === 'mcp_run') return {
        state: 'success_unverified', result: '600000:12.34', result_digest: 'b'.repeat(64),
        result_bytes: 13, truncated: false, paper_data_eligible: false, source_save_token: 'save-once',
      };
      if (action === 'mcp_save_source') {
        savedSource = { source_id: 'mcp-src-12345678901234567890123456789012',
          schema: 'AQN-MCP-RESEARCH-SOURCE/1', server_id: 'quotes', tool_name: 'get_quote',
          arguments: { symbol: '600000' }, result: '600000:12.34', result_digest: 'b'.repeat(64),
          result_bytes: 13, created_at: '2026-11-16T01:00:00Z', truncated: false,
          unverified: true, paper_data_eligible: false };
        return { state: 'saved_unverified', ...savedSource, paper_data_eligible: false };
      }
      if (action === 'mcp_list_sources') return { sources: savedSource ? [savedSource] : [], next_cursor: null, paper_data_eligible: false };
      if (action === 'mcp_get_source') return { source: savedSource, paper_data_eligible: false };
      throw new Error(`UNEXPECTED_ACTION:${action}`);
    },
  };
  vm.createContext(context);
  vm.runInContext(source, context);
  return { bind: context.bindMcpData, node: (id) => elements.get(id), calls, approved };
}

test('Settings mounts MCP controls without triggering a service action', () => {
  assert.match(settingsSource, /import\s+\{\s*bindMcpData\s*\}\s+from\s+'\.\.\/mcp-data\.js';/);
  assert.match(settingsSource, /if\s*\(typeof bindMcpData === 'function'\) bindMcpData\(\);/);
  assert.match(html, /id="mcp-data-settings"|class="card mcp-data-settings"/);
  const start = settingsSource.indexOf('onWorkbenchRefresh((state, error) =>');
  const end = settingsSource.indexOf('\n});', start);
  assert.ok(start >= 0 && end > start);
  assert.doesNotMatch(settingsSource.slice(start, end), /mcp_(list|discover|run|save)/);
  const h = harness();
  h.bind();
  assert.deepEqual(h.calls, []);
});

test('HTTP MCP service requires explicit read, discovery, allow-list, call, and source-save clicks', async () => {
  const h = harness();
  h.bind();
  assert.equal(h.calls.length, 0);

  await h.node('mcp-refresh').fire('click');
  assert.deepEqual(h.calls.map((item) => item.action), ['mcp_list']);
  await h.node('mcp-add-server').fire('click');
  h.node('mcp-server-id').value = 'quotes';
  h.node('mcp-display-name').value = 'Quote service';
  h.node('mcp-transport').value = 'http';
  h.node('mcp-base-url').value = 'https://quotes.example/mcp';
  await h.node('mcp-config-form').fire('submit');
  assert.equal(h.calls.filter((item) => item.action === 'mcp_save').length, 1);
  assert.equal(h.calls.filter((item) => item.action === 'mcp_discover').length, 0);
  assert.equal(h.node('mcp-secret-values').value, '');

  await h.node('mcp-discover').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_discover');
  assert.equal(h.node('mcp-tool-list').children.length, 1);
  assert.equal(h.node('mcp-tool-list').children[0].children[1].textContent, '读取公开报价');
  assert.match(h.node('mcp-tool-list').children[0].children[2].textContent, /properties/);
  const checkbox = h.node('mcp-tool-list').children[0].children[0].children[0];
  checkbox.checked = true;
  await h.node('mcp-save-allowed').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_save_allowed_tools');
  assert.deepEqual(Array.from(h.calls.at(-1).payload.tools), ['get_quote']);

  h.node('mcp-tool-select').value = 'get_quote';
  h.node('mcp-tool-arguments').value = '{"symbol":"600000"}';
  await h.node('mcp-run').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_run');
  assert.match(h.node('mcp-result').textContent, /结果未验证/);
  await h.node('mcp-save-source').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_save_source');
  await h.node('mcp-source-refresh').fire('click');
  await new Promise(setImmediate);
  assert.equal(h.calls.at(-1).action, 'mcp_list_sources');
  await h.node('mcp-source-list').children[0].children[0].fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_get_source');
  assert.match(h.node('mcp-source-detail').textContent, /paper_data_eligible/);

  const serverCard = h.node('mcp-server-list').children[0];
  await serverCard.children.at(-1).children[1].fire('click');
  assert.equal(h.calls.some((item) => item.action === 'mcp_disable'), true);
  assert.equal(h.calls.at(-1).action, 'mcp_list');
});

test('stdio Settings flow previews exact launch scope and waits for explicit approval', async () => {
  const h = harness();
  h.bind();
  await h.node('mcp-add-server').fire('click');
  h.node('mcp-server-id').value = 'local-reader';
  h.node('mcp-display-name').value = 'Local reader';
  h.node('mcp-transport').value = 'stdio';
  await h.node('mcp-transport').fire('change');
  h.node('mcp-command').value = 'C:\\Fixture\\reader.exe';
  h.node('mcp-args').value = '["--stdio"]';
  h.node('mcp-cwd').value = 'C:\\Fixture';
  h.node('mcp-scope-root').value = 'C:\\Fixture';
  await h.node('mcp-config-form').fire('submit');
  assert.equal(h.calls.some((item) => item.action === 'mcp_discover'), false);
  assert.equal(h.node('mcp-stdio-approval').hidden, false);

  await h.node('mcp-stdio-preview').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_stdio_approval_preview');
  assert.match(h.node('mcp-stdio-preview-text').textContent, /SHA-256/);
  await h.node('mcp-stdio-approve').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_stdio_approve');
  await h.node('mcp-discover').fire('click');
  assert.equal(h.calls.at(-1).action, 'mcp_discover');
});

test('HTTP credentials save without echo, blank edits retain, and explicit clear is separate', async () => {
  const h = harness();
  const fixtureSecret = 'fixture-ui-bearer-secret';
  h.bind();
  await h.node('mcp-add-server').fire('click');
  h.node('mcp-server-id').value = 'quotes';
  h.node('mcp-display-name').value = 'Quote service';
  h.node('mcp-transport').value = 'http';
  h.node('mcp-base-url').value = 'https://quotes.example/mcp';
  h.node('mcp-http-auth-mode').value = 'BEARER';
  await h.node('mcp-http-auth-mode').fire('change');
  h.node('mcp-http-auth-secret').value = fixtureSecret;
  await h.node('mcp-config-form').fire('submit');

  const firstSave = h.calls.find((item) => item.action === 'mcp_save');
  assert.equal(firstSave.payload.config.http_auth_mode, 'BEARER');
  assert.equal(firstSave.payload.config.http_auth_header, 'Authorization');
  assert.equal(JSON.stringify(firstSave.payload.secret_values), JSON.stringify({ 'mcp-http-auth-quotes': fixtureSecret }));
  assert.equal(firstSave.payload.clear_secret, false);
  assert.equal(h.node('mcp-http-auth-secret').value, '');
  assert.equal(h.node('mcp-server-list').children[0].textContent.includes(fixtureSecret), false);

  const card = h.node('mcp-server-list').children[0];
  await card.children.at(-1).children[0].fire('click');
  assert.equal(h.node('mcp-http-auth-secret').value, '');
  await h.node('mcp-config-form').fire('submit');
  const secondSave = h.calls.filter((item) => item.action === 'mcp_save').at(-1);
  assert.equal(JSON.stringify(secondSave.payload.secret_values), '{}');
  assert.equal(secondSave.payload.clear_secret, false);

  await h.node('mcp-add-server').fire('click');
  h.node('mcp-server-id').value = 'quotes';
  h.node('mcp-display-name').value = 'Quote service';
  h.node('mcp-transport').value = 'http';
  h.node('mcp-base-url').value = 'https://quotes.example/mcp';
  h.node('mcp-http-auth-mode').value = 'NONE';
  await h.node('mcp-http-auth-mode').fire('change');
  assert.equal(h.node('mcp-http-clear-secret-field').hidden, false);
  h.node('mcp-http-clear-secret').checked = true;
  await h.node('mcp-config-form').fire('submit');
  const thirdSave = h.calls.filter((item) => item.action === 'mcp_save').at(-1);
  assert.equal(JSON.stringify(thirdSave.payload.secret_values), '{}');
  assert.equal(thirdSave.payload.clear_secret, true);
});

test('PERSIST-PRODUCT3 stdio secret is masked, can be revealed, and clears on cancel or transport change', async () => {
  assert.match(html, /<input[^>]*id="mcp-secret-values"[^>]*type="password"/);
  assert.doesNotMatch(html, /<textarea[^>]*id="mcp-secret-values"/);
  const h = harness();
  h.bind();
  await h.node('mcp-add-server').fire('click');
  const field = h.node('mcp-secret-values');
  const toggle = h.node('mcp-toggle-secret-values');
  assert.equal(field.type, 'password');
  field.value = '{"DATA_TOKEN":"synthetic-stdio-secret"}';
  await toggle.fire('click');
  assert.equal(field.type, 'text');
  assert.equal(toggle.getAttribute('aria-pressed'), 'true');
  await toggle.fire('click');
  assert.equal(field.type, 'password');
  assert.equal(field.value, '{"DATA_TOKEN":"synthetic-stdio-secret"}');
  await toggle.fire('click');
  h.node('mcp-http-auth-secret').value = 'synthetic-http-secret';
  await h.node('mcp-cancel-config').fire('click');
  assert.equal(field.value, '');
  assert.equal(field.type, 'password');
  assert.equal(toggle.getAttribute('aria-pressed'), 'false');
  assert.equal(h.node('mcp-http-auth-secret').value, '');
  assert.equal(h.node('mcp-config-form').hidden, true);
  await h.node('mcp-add-server').fire('click');
  field.value = '{"DATA_TOKEN":"synthetic-stdio-secret"}';
  await h.node('mcp-transport').fire('change');
  assert.equal(field.value, '');
  assert.deepEqual(h.calls, [], 'visibility and cancellation never contact a service');
});

test('PERSIST-PRODUCT3 stdio secret clears after validation and request failures without reflecting secret text', async () => {
  for (const failure of ['json', 'shape', 'args', 'server', 'transport']) {
    const secret = 'synthetic-error-secret';
    const saveError = failure === 'server' ? { body: { error_code: secret } }
      : failure === 'transport' ? new Error(secret) : null;
    const h = harness({ saveError });
    h.bind();
    await h.node('mcp-add-server').fire('click');
    h.node('mcp-transport').value = 'stdio';
    await h.node('mcp-transport').fire('change');
    h.node('mcp-server-id').value = 'local-reader';
    h.node('mcp-env-keys').value = 'DATA_TOKEN';
    h.node('mcp-args').value = failure === 'args' ? '{}' : '[]';
    h.node('mcp-secret-values').value = failure === 'json' ? `{"DATA_TOKEN":"${secret}`
      : failure === 'shape' ? `["${secret}"]` : JSON.stringify({ DATA_TOKEN: secret });
    await h.node('mcp-toggle-secret-values').fire('click');
    await h.node('mcp-config-form').fire('submit');
    assert.equal(h.node('mcp-secret-values').value, '', failure);
    assert.equal(h.node('mcp-secret-values').type, 'password', failure);
    assert.equal(h.node('mcp-http-auth-secret').value, '', failure);
    assert.equal(h.node('mcp-config-form').hidden, false, 'error remains reviewable');
    assert.doesNotMatch(h.node('mcp-status').textContent, /synthetic-error-secret/);
    assert.match(h.node('mcp-status').textContent, /密钥输入已清空/);
    assert.equal(h.calls.filter(call => call.action === 'mcp_save').length,
      ['server', 'transport'].includes(failure) ? 1 : 0);
  }
});

test('PERSIST-PRODUCT3 stdio secret save sends exact values once and never repopulates saved secrets', async () => {
  const h = harness();
  h.bind();
  await h.node('mcp-add-server').fire('click');
  h.node('mcp-transport').value = 'stdio';
  await h.node('mcp-transport').fire('change');
  h.node('mcp-server-id').value = 'local-reader';
  h.node('mcp-env-keys').value = 'DATA_TOKEN';
  h.node('mcp-args').value = '[]';
  h.node('mcp-secret-values').value = '{"DATA_TOKEN":"synthetic-saved-secret"}';
  await h.node('mcp-config-form').fire('submit');
  const saved = h.calls.filter(call => call.action === 'mcp_save');
  assert.equal(saved.length, 1);
  assert.equal(JSON.stringify(saved[0].payload.secret_values), '{"DATA_TOKEN":"synthetic-saved-secret"}');
  assert.equal(h.node('mcp-secret-values').value, '');
  assert.equal(h.node('mcp-secret-values').type, 'password');
  await h.node('mcp-server-list').children[0].children.at(-1).children[0].fire('click');
  assert.equal(h.node('mcp-secret-values').value, '');
  await h.node('mcp-config-form').fire('submit');
  assert.equal(JSON.stringify(h.calls.filter(call => call.action === 'mcp_save')[1].payload.secret_values), '{}');
  assert.equal(h.calls.some(call => ['mcp_discover', 'mcp_run', 'mcp_stdio_approve'].includes(call.action)), false);
});
