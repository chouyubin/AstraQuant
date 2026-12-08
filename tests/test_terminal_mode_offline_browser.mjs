// Browser integration: real routing/headers and JS, synthetic loopback server.
// AQ_MODE_PYTHON and AQ_MODE_CHROMIUM can point at existing local executables.
// AQ_MODE_PLAYWRIGHT can point at an existing Playwright module; no downloads.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { runInNewContext } from 'node:vm';

const require = createRequire(import.meta.url);
const repo = fileURLToPath(new URL('../', import.meta.url));
const offlineAssets = new Set(['/js/offline-workbench.js', '/design-system/offline-workbench.css']);

function stubElement(overrides = {}) {
  const attributes = new Map();
  const handlers = new Map();
  return {
    dataset: {}, children: [], textContent: '',
    setAttribute: (name, value) => attributes.set(name, value),
    getAttribute: (name) => attributes.get(name),
    removeAttribute: (name) => attributes.delete(name),
    addEventListener: (type, handler) => handlers.set(type, handler),
    dispatch(type, fields) {
      const event = { currentTarget: this, ...fields, preventDefault() { this.defaultPrevented = true; } };
      handlers.get(type)(event);
      return event.defaultPrevented;
    },
    querySelector() { return null; },
    append(...children) { this.children.push(...children); },
    get childElementCount() { return this.children.length; },
    ...overrides,
  };
}

test('offline JS interaction using a DOM/canvas stub, not a browser or visual pass', () => {
  const script = readFileSync(new URL('../src/aq_next/static/js/offline-workbench.js', import.meta.url), 'utf8');
  const denied = () => { throw new Error('Offline code attempted to use external state'); };
  const bindings = { fetch: denied, WebSocket: denied, XMLHttpRequest: denied };
  for (const name of ['localStorage', 'sessionStorage', 'indexedDB']) {
    Object.defineProperty(bindings, name, { get: denied });
  }
  const elements = {};
  const create = (id, overrides) => (elements[id] = stubElement({ id, ...overrides }));
  const document = {
    body: { dataset: {} },
    getElementById: (id) => elements[id] ?? create(id),
    createElement: (tag) => stubElement({ tag }),
  };
  Object.defineProperty(document, 'cookie', { get: denied, set: denied });
  const paperLink = create('offline-enter-paper');
  const location = { hash: '', search: '?account=demo&start=yes' };
  for (const [hash, expected] of [['#/setup', '?mode=paper#/setup'], ['#/setup?account=demo', '?mode=paper']]) {
    paperLink.setAttribute('href', '?mode=paper');
    location.hash = hash;
    document.body.dataset.offlinePage = 'chooser';
    runInNewContext(script, { ...bindings, document, location });
    assert.equal(paperLink.getAttribute('href'), expected);
  }

  let candles = 0;
  const noop = () => {};
  const canvas = create('offline-candles', {
    clientWidth: 480, clientHeight: 240,
    getContext: () => ({ setTransform: noop, moveTo: noop, lineTo: noop, stroke: noop,
      beginPath: noop, setLineDash: noop, fillText: noop, fillRect: () => { candles++; } }),
  });
  const quote = create('offline-quote');
  const scenario = create('offline-scenario', { value: 'waiting' });
  const round = create('offline-round-status');
  const pause = create('offline-pause');
  const dialogue = create('offline-dialogue');
  const input = stubElement();
  const form = create('offline-chat', { querySelector: () => input });
  create('offline-role', { value: 'news', selectedOptions: [{ textContent: '公告角色' }] });
  const panelEvents = new Map();
  const headings = {};
  const panels = ['overview', 'research', 'positions'].map((id) => stubElement({
    id, querySelector: () => ({ focus: () => { headings[id] = true; } }),
  }));
  const links = panels.map(({ id }) => stubElement({ dataset: { offlineView: id } }));
  const periods = ['day', 'week'].map((period) => stubElement({ dataset: { offlinePeriod: period } }));
  const ask = stubElement({ dataset: { offlineQuestion: '解释本轮结论和证据' } });
  const groups = { '[data-offline-panel]': panels, '[data-offline-view]': links,
    '[data-offline-period]': periods, '[data-offline-question]': [ask] };
  document.querySelectorAll = (selector) => groups[selector];
  document.body.dataset.offlinePage = 'demo';
  location.hash = '';
  const window = { scrollTo: noop };
  Object.defineProperties(window, Object.getOwnPropertyDescriptors(bindings));
  Object.assign(bindings, { document, location, window, requestAnimationFrame: (draw) => draw(),
    addEventListener: (type, handler) => panelEvents.set(type, handler) });
  runInNewContext(script, bindings);
  assert.equal(round.textContent, '等待行情');
  assert.match(quote.textContent, /^日 K.*收 36\.42/);
  assert.ok(candles > 50);
  periods[1].dispatch('click');
  assert.match(quote.textContent, /^周 K.*收 36\.42/);
  const last = quote.textContent;
  assert.equal(canvas.dispatch('keydown', { key: 'ArrowLeft' }), true);
  assert.notEqual(quote.textContent, last);
  pause.dispatch('click');
  assert.equal(round.textContent, '已暂停');
  scenario.value = 'done';
  scenario.dispatch('change');
  assert.equal(round.textContent, '研究已完成');
  ask.dispatch('click');
  assert.match(dialogue.children[0].children[1].textContent, /覆盖未知/);
  input.value = '<b>测试</b>';
  assert.equal(form.dispatch('submit'), true);
  assert.equal(dialogue.children[1].children[0].textContent, '公告角色 · <b>测试</b>');
  assert.equal(input.value, '');
  location.hash = '#positions';
  panelEvents.get('hashchange')();
  assert.equal(panels[0].hidden, true);
  assert.equal(panels[2].hidden, false);
  assert.equal(links[2].getAttribute('aria-current'), 'page');
  assert.equal(headings.positions, true);
});

async function fixture(t) {
  const replies = [];
  const child = spawn(process.env.AQ_MODE_PYTHON || 'python', ['tests/test_terminal_mode_offline_http.py'], {
    cwd: repo,
    env: { ...process.env, PYTHONPATH: join(repo, 'src'), PYTHONDONTWRITEBYTECODE: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', (data) => { stderr += String(data); });
  const lines = createInterface({ input: child.stdout });
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      const ended = once(child, 'exit');
      child.kill();
      await ended;
    }
    lines.close();
  });
  const origin = await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error(`Test server did not start: ${stderr}`)), 10000);
    child.once('error', (error) => { clearTimeout(timeout); reject(error); });
    child.once('exit', (code) => { clearTimeout(timeout); reject(new Error(`Test server exited (${code}): ${stderr}`)); });
    lines.on('line', (line) => {
      const message = JSON.parse(line);
      if (message.url) { clearTimeout(timeout); resolve(message.url); }
      if (message.request) replies.push(message.request);
    });
  });
  return { origin, replies };
}

async function fencedContext(browser, origin, viewport, outbound) {
  const context = await browser.newContext({ viewport, serviceWorkers: 'block' });
  await context.route('**/*', (route) => {
    if (new URL(route.request().url()).origin === origin) return route.continue();
    outbound.push(route.request().url());
    return route.abort('blockedbyclient');
  });
  return context;
}

async function capture(page, file) {
  if (process.env.AQ_MODE_SCREENSHOTS) {
    await page.screenshot({ path: join(process.env.AQ_MODE_SCREENSHOTS, file), fullPage: true });
  }
}

test('Chromium: old mode bookmark opens Paper setup without mutations', {
  timeout: 35000,
  skip: !(process.env.AQ_MODE_BROWSER === '1' || process.env.AQ_MODE_CHROMIUM)
    && 'Set AQ_MODE_BROWSER=1 or AQ_MODE_CHROMIUM to run the opt-in Chromium test',
}, async (t) => {
  const { chromium } = require(process.env.AQ_MODE_PLAYWRIGHT || 'playwright');
  const { origin, replies } = await fixture(t);
  const browser = await chromium.launch({
    executablePath: process.env.AQ_MODE_CHROMIUM,
    args: ['--disable-background-networking', '--disable-dev-shm-usage'],
  });
  t.after(() => browser.close());
  const outbound = [];
  const errors = [];
  const requests = [];
  const desktop = await fencedContext(browser, origin, { width: 1440, height: 960 }, outbound);
  const page = await desktop.newPage();
  page.on('request', r => requests.push(r.method()));
  page.on('pageerror', e => errors.push(String(e)));
  const response = page.waitForResponse(r => r.url() === origin + '/api/workbench');
  await page.goto(origin + '/app?mode=offline#/setup');
  await page.waitForURL(origin + '/app/?mode=paper#/setup');
  await page.locator('[data-page=terminal]').waitFor();
  assert.equal(await page.getByText('离线体验', {exact:true}).count(), 0);
  assert.equal((await response).status(), 200);
  assert.ok(requests.every(method => method === 'GET'));
  assert.ok(replies.every(([method]) => method === 'GET'));
  assert.deepEqual(outbound, []);
  assert.deepEqual(errors, []);
});
