import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';

const html = fs.readFileSync('src/aq_next/static/settings.html', 'utf8');
const settingsSource = fs.readFileSync('src/aq_next/static/js/pages/settings.js', 'utf8');
const source = fs.readFileSync('src/aq_next/static/js/data-plugins.js', 'utf8')
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '')
  .replace(/^export\s+/gm, '')
  + '\n;globalThis.bindDataPlugins = bindDataPlugins;';

class Element {
  constructor(tag = '') {
    this.tag = tag;
    this.children = [];
    this.events = {};
    this.textContent = '';
    this.className = '';
    this.disabled = false;
    this.hidden = false;
    this.files = [];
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
  async fire(type) {
    if (this.disabled) return;
    for (const fn of this.events[type] || []) await fn({ preventDefault() {}, target: this });
  }
}

function harness({ plugins = [] } = {}) {
  const elements = new Map();
  const jsonCalls = [];
  const rawCalls = [];
  for (const [, id] of html.matchAll(/id="([^"]+)"/g)) {
    const element = new Element();
    element._owner = elements;
    element.id = id;
  }
  const context = {
    document: {
      getElementById: (id) => elements.get(id) || null,
      createElement(tag) {
        const element = new Element(tag);
        element._owner = elements;
        return element;
      },
    },
    window: { __AQN_TOKEN: 'fixture-csrf' },
    fetch: async (path, options) => {
      rawCalls.push({ path, options });
      const body = path.endsWith('preview') ? {
        preview_token: 'fixture-approval',
        archive_sha256: 'a'.repeat(64),
        archive_bytes: 20,
        plugin_id: 'fixture.reader',
        version: '1.0.0',
        license: 'MIT',
        entrypoint: 'reader:read',
        capabilities: ['data.read'],
        dependencies: [],
        files: [{ path: 'reader.py', sha256: 'b'.repeat(64) }],
        files_total: 1,
        expanded_bytes: 40,
        lifecycle_action: 'install',
        source_state: 'UNVERIFIED_LOCAL_PLUGIN',
        paper_data_eligible: false,
        execution_authority: false,
      } : { operation: 'install', plugin: { active_version: '1.0.0' } };
      return { ok: true, status: 200, json: async () => body };
    },
    post: async (path, payload) => {
      jsonCalls.push({ path, payload });
      if (path.endsWith('data_plugin_list')) return { plugins };
      if (path.endsWith('data_plugin_run_readonly')) return {
        state: 'unsupported', error_code: 'OS_ISOLATION_UNAVAILABLE',
        source_state: 'UNVERIFIED_LOCAL_PLUGIN', paper_data_eligible: false,
      };
      return { ok: true };
    },
  };
  vm.createContext(context);
  vm.runInContext(source, context);
  return {
    bind: context.bindDataPlugins,
    node: (id) => elements.get(id),
    jsonCalls,
    rawCalls,
  };
}

const installedFixture = {
  plugin_id: 'fixture.reader',
  active_version: '1.0.0',
  installed_versions: [
    { version: '1.0.0' },
    { version: '0.9.0' },
  ],
  declared_capabilities: ['data.read'],
  runtime_isolation: 'unavailable',
  paper_data_eligible: false,
  execution_authority: false,
};

test('settings mounts the plugin panel without wiring plugin actions to workbench refresh', () => {
  assert.match(settingsSource, /import\s+\{\s*bindDataPlugins\s*\}\s+from\s+'\.\.\/data-plugins\.js';/);
  assert.match(settingsSource, /if\s*\(typeof bindDataPlugins === 'function'\) bindDataPlugins\(\);/);
  assert.match(html, /id="data-plugin-settings"|class="card data-plugin-settings"/);
  const refreshStart = settingsSource.indexOf('onWorkbenchRefresh((state, error) =>');
  const refreshEnd = settingsSource.indexOf('\n});', refreshStart);
  assert.ok(refreshStart >= 0 && refreshEnd > refreshStart);
  assert.doesNotMatch(settingsSource.slice(refreshStart, refreshEnd), /data_plugin_|data-plugin-run|data-plugin-confirm/);
});

test('binding and workbench refresh do not trigger plugin actions; installed list is user-triggered', async () => {
  const h = harness();
  h.bind();
  assert.equal(h.jsonCalls.length, 0);
  assert.equal(h.rawCalls.length, 0);

  await h.node('refresh-workbench').fire('click');
  assert.equal(h.jsonCalls.length, 0);
  await h.node('data-plugin-refresh').fire('click');
  assert.deepEqual(h.jsonCalls.map((call) => call.path), ['/api/workbench/data_plugin_list']);
  assert.equal(h.rawCalls.length, 0);
});

test('package preview is separate from install confirmation and confirmation resends bytes with token', async () => {
  const h = harness();
  h.bind();
  const bytes = new Uint8Array([1, 2, 3, 4]);
  h.node('data-plugin-package').files = [{
    size: bytes.byteLength,
    arrayBuffer: async () => bytes.buffer,
  }];

  await h.node('data-plugin-preview').fire('click');
  assert.equal(h.rawCalls.length, 1);
  assert.match(h.rawCalls[0].path, /data_plugin_preview$/);
  assert.equal(h.node('data-plugin-confirm').hidden, false);
  assert.equal(h.node('data-plugin-confirm').disabled, false);
  assert.equal(h.rawCalls[0].options.headers['X-AQN-CSRF'], 'fixture-csrf');

  await h.node('data-plugin-confirm').fire('click');
  assert.equal(h.rawCalls.length, 2);
  assert.match(h.rawCalls[1].path, /data_plugin_install$/);
  assert.equal(h.rawCalls[1].options.headers['X-AQN-PLUGIN-APPROVAL'], 'fixture-approval');
  assert.deepEqual(Array.from(new Uint8Array(h.rawCalls[1].options.body)), [1, 2, 3, 4]);
  assert.equal(h.jsonCalls.some((call) => call.path.endsWith('data_plugin_run_readonly')), false);
});

test('read-only execution and uninstall each require their explicit user action', async () => {
  const h = harness({ plugins: [installedFixture] });
  h.bind();
  await h.node('data-plugin-refresh').fire('click');
  const readId = h.node('data-plugin-read-id');
  readId.value = 'fixture.reader';
  await h.node('data-plugin-run').fire('click');
  const readCall = h.jsonCalls.find((call) => call.path.endsWith('data_plugin_run_readonly'));
  assert.equal(JSON.stringify(readCall.payload), JSON.stringify({ plugin_id: 'fixture.reader', parameters: {} }));
  assert.match(h.node('data-plugin-read-result').textContent, /OS_ISOLATION_UNAVAILABLE/);
  assert.match(h.node('data-plugin-read-result').textContent, /paper_data_eligible/);

  const card = h.node('data-plugin-installed-list').children[0];
  const versionSelect = card.children[2].children[1];
  const rollback = card.children[3].children[0];
  assert.equal(rollback.disabled, true);
  versionSelect.value = '0.9.0';
  await versionSelect.fire('change');
  assert.equal(rollback.disabled, false);
  await rollback.fire('click');
  const rollbackCall = h.jsonCalls.find((call) => call.path.endsWith('data_plugin_rollback'));
  assert.equal(JSON.stringify(rollbackCall.payload), JSON.stringify({
    plugin_id: 'fixture.reader', version: '0.9.0', confirm: true,
  }));

  const refreshedCard = h.node('data-plugin-installed-list').children[0];
  const uninstall = refreshedCard.children[3].children[1];
  const before = h.jsonCalls.filter((call) => call.path.endsWith('data_plugin_uninstall')).length;
  await uninstall.fire('click');
  assert.equal(h.jsonCalls.filter((call) => call.path.endsWith('data_plugin_uninstall')).length, before);
  assert.match(uninstall.textContent, /再次点击确认/);
  await uninstall.fire('click');
  const uninstallCall = h.jsonCalls.find((call) => call.path.endsWith('data_plugin_uninstall'));
  assert.equal(JSON.stringify(uninstallCall.payload), JSON.stringify({ plugin_id: 'fixture.reader', confirm: true }));
});
