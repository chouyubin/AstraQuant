// Targeted shell behavior only: actual shell/draft functions, controlled reads,
// and a small DOM adapter. This is not browser or Windows acceptance evidence.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
import { captureDraft, restoreDraft, shouldDeferBackgroundRender } from '../src/aq_next/static/js/terminal/draft.js';
import { mountProductShell, primarySection, renderProductNavigation } from '../src/aq_next/static/js/shell.js';

const staticRoot = new URL('../src/aq_next/static/js/', import.meta.url);

function runShell(filename, bindings) {
  // Substitute imported collaborators while retaining every production
  // function body and bootstrap call. No production branches are reproduced.
  const source = readFileSync(new URL(filename, staticRoot), 'utf8')
    .replace(/^import .* from ['"].*['"];\r?\n/gm, '')
    .replace(/^export /gm, '')
    .replace(/\bimport\(/g, '__import(');
  const context = vm.createContext(bindings);
  new vm.Script(source, { filename }).runInContext(context);
  return context;
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

const settle = () => new Promise((resolve) => setImmediate(resolve));

function appHarness() {
  const reads = [];
  const publications = [];
  const warnings = [];
  const intervals = [];
  const notices = [];
  const mounts = [];
  const window = {};
  runShell('app.js', {
    window,
    document: {
      body: { dataset: { page: 'home' } },
      createElement() { return { setAttribute() {} }; },
      querySelector() { return null; },
    },
    initTheme() {}, initSidebar() {},
    mountProductShell(page) { mounts.push(page); },
    setWorkbench(state, error) { publications.push({ state, error }); },
    fetchWorkbench() {
      const request = deferred();
      reads.push(request);
      return request.promise;
    },
    normalizeState: (raw) => raw,
    notice: (...args) => notices.push(args),
    console: { warn: (...args) => warnings.push(args) },
    setInterval(fn) { intervals.push(fn); },
  });
  return {
    reads, publications, warnings, intervals, notices, mounts,
    refresh: window.aqnRefreshWorkbench,
    subscribe: window.aqnOnWorkbenchRefresh,
  };
}

test('public shell coalesces reads and isolates a failing refresh listener', async () => {
  const h = appHarness();
  const observed = [];
  h.subscribe(() => { throw new Error('broken page renderer'); });
  const unsubscribe = h.subscribe((state, error) => observed.push({ state, error }));
  const first = h.refresh();
  const second = h.intervals[0]();
  assert.equal(h.reads.length, 1, 'bootstrap, explicit refresh and poll share the pending read');
  const state = { revision: 1 };
  h.reads[0].resolve(state);
  assert.equal(await first, state);
  assert.equal(await second, state);
  assert.deepEqual(h.publications, [{ state, error: null }]);
  assert.deepEqual(observed, [{ state, error: null }]);
  assert.equal(h.warnings.length, 1);

  unsubscribe();
  const next = h.refresh();
  h.reads[1].resolve({ revision: 2 });
  await next;
  assert.equal(observed.length, 1, 'unsubscribe removes only that listener');
  assert.equal(h.publications.length, 2, 'listener exceptions never publish a false read failure');
});

test('post-mutation refresh waits for the old poll then shares a fresh read', async () => {
  const h = appHarness();
  const oldPoll = h.refresh();
  const afterFirstWrite = h.refresh({ afterMutation: true });
  const afterSecondWrite = h.refresh({ afterMutation: true });
  assert.equal(h.reads.length, 1, 'no overlapping read is issued before the old poll settles');
  const oldState = { revision: 'before write' };
  h.reads[0].resolve(oldState);
  assert.equal(await oldPoll, oldState);
  await settle();
  assert.equal(h.reads.length, 2, 'a read beginning after the write is required');
  const freshState = { revision: 'after write' };
  h.reads[1].resolve(freshState);
  assert.equal(await afterFirstWrite, freshState);
  assert.equal(await afterSecondWrite, freshState);
  assert.deepEqual(h.publications.map(({ state }) => state), [oldState, freshState]);
});

test('failed old poll still permits the post-mutation authoritative read', async () => {
  const h = appHarness();
  const observed = [];
  h.subscribe(() => { throw new Error('broken page renderer'); });
  h.subscribe((state, error) => observed.push({ state, error }));
  const fresh = h.refresh({ afterMutation: true });
  const readError = new Error('local service disconnected');
  h.reads[0].reject(readError);
  await settle();
  assert.equal(h.reads.length, 2);
  assert.deepEqual(observed, [{ state: null, error: readError }]);
  const state = { revision: 'reconnected' };
  h.reads[1].resolve(state);
  assert.equal(await fresh, state);
  assert.deepEqual(observed[1], { state, error: null });
});

function control(id, value, options = {}, documentRoot = { activeElement: null }) {
  return {
    id, value, type: 'text', checked: false, readOnly: false, disabled: false,
    selectionStart: 1, selectionEnd: 3, ...options,
    closest() { return null; },
    focus() { documentRoot.activeElement = this; },
    setSelectionRange(start, end) { this.selectionStart = start; this.selectionEnd = end; },
  };
}

function controlRoot(elements) {
  return {
    querySelectorAll() { return elements; },
    querySelector(selector) { return elements.find((element) => `#${element.id}` === selector) || null; },
  };
}

function stateFor(account = 'account-a', revision = 1, initialCash = '100000.00') {
  return {
    revision, defaultValue: 'server default',
    account_setup: { account: { account_id: account, initial_cash: initialCash } },
  };
}

async function terminalHarness(initialState = stateFor()) {
  let state = initialState;
  let error = null;
  let disconnectedStatus = null;
  const subscribers = [];
  const events = new Map();
  const navEvents = new Map();
  const nav = { innerHTML: '', addEventListener(name, fn) { navEvents.set(name, fn); } };
  const documentRoot = {
    activeElement: null,
    getElementById(id) { return id === 'view-root' ? root : id === 'nav' ? nav : null; },
    querySelectorAll() { return []; }, querySelector() { return null; },
    createElement() { return { setAttribute() {}, remove() { disconnectedStatus = null; } }; },
    addEventListener() {},
  };
  const root = {
    replacements: 0, controls: [], attrs: {}, markup: '',
    addEventListener() {},
    hasAttribute(name) { return Object.hasOwn(this.attrs, name); },
    setAttribute(name, value) { this.attrs[name] = value; },
    removeAttribute(name) { delete this.attrs[name]; },
    prepend(status) { disconnectedStatus = status; },
    querySelectorAll(selector) { return selector.startsWith('button') ? [] : this.controls; },
    querySelector(selector) {
      if (selector === '[data-workbench-disconnected]') return disconnectedStatus;
      return this.controls.find((element) => `#${element.id}` === selector) || null;
    },
    get innerHTML() { return this.markup; },
    set innerHTML(html) {
      if (this.controls.includes(documentRoot.activeElement)) documentRoot.activeElement = null;
      this.markup = html;
      this.replacements += 1;
      const input = /<input id="([^"]+)" value="([^"]*)">/.exec(html);
      this.controls = input ? [control(input[1], input[2], {}, documentRoot)] : [];
    },
  };
  const window = {
    location: { hash: '#/home' },
    addEventListener(name, callback) { events.set(name, callback); },
    scrollTo() {},
  };
  const view = (name) => (current) => current.delayedMarkup ||
    `<section data-view="${name}" data-revision="${current.revision}"><input id="shared-field" value="${current.defaultValue}"></section>`;
  runShell('terminal.js', {
    document: documentRoot, window,
    getState: () => state, getError: () => error, getRefreshedAt: () => 1,
    isWorkbenchDisconnected: failure => Boolean(failure && (!failure.status || failure.status >= 500)),
    refresh: async () => state,
    subscribe(fn) { subscribers.push(fn); },
    subscribeActivity() {}, getActivity: () => ({}), refreshActivity() {},
    renderRuntimeStatus: () => '', esc: (value) => value,
    primarySection, renderProductNavigation,
    notice() {}, bindActions() {}, selectHomeSymbol() {}, selectHomeInterval() {},
    renderHome: view('home'), renderStrategy: view('strategy'),
    renderTeam: view('team'), renderLedger: view('ledger'), renderSetup: view('setup'),
    captureDraft: (target) => captureDraft(target, documentRoot),
    restoreDraft: (target, draft) => restoreDraft(target, draft, (id) => id),
    shouldDeferBackgroundRender: (target, options) => shouldDeferBackgroundRender(target, { ...options, documentRoot }),
    __import: async (specifier) => {
      assert.equal(specifier, './state.js');
      return { initTheme() {}, setTheme() {} };
    },
    setInterval() {}, console,
  });
  await settle();
  assert.ok(root.querySelector('#shared-field'), 'production bootstrap must render the initial view');
  return {
    root, document: documentRoot, nav,
    async clickNav(view) {
      navEvents.get('click')({ target: { closest: () => ({ getAttribute: () => view }) } });
      events.get('hashchange')();
      await settle();
    },
    field: () => root.querySelector('#shared-field'),
    async publish(nextState, nextError = null) {
      state = nextState;
      error = nextError;
      await Promise.all(subscribers.map((fn) => fn()));
    },
    async navigate(name) {
      window.aqnTerminal.go(name);
      events.get('hashchange')();
      await settle();
    },
  };
}

test('product navigation mounts once from the original app and keeps terminal hash routing and account isolation', async () => {
  const app = appHarness();
  assert.deepEqual(app.mounts, ['home']);
  assert.equal(app.reads.length, 1, 'navigation adds no extra workbench request');
  app.reads[0].resolve({ revision: 1 });
  await settle();
  const h = await terminalHarness();
  assert.match(h.nav.innerHTML, /data-nav="home"/);
  assert.deepEqual([...h.nav.innerHTML.matchAll(/data-nav="([^"]+)"/g)].map(match => match[1]), ['home', 'ledger', 'quick']);
  h.field().value = 'home draft';
  await h.navigate('strategy');
  assert.match(h.root.innerHTML, /data-view="strategy"/);
  assert.equal(h.field().value, 'server default', 'original view boundary still clears unrelated drafts');
  h.field().value = 'private account-a strategy';
  await h.publish(stateFor('account-b'));
  assert.equal(h.field().value, 'server default', 'new navigation does not weaken the original account boundary');
});

test('product navigation replaces only the legacy sidebar and preserves content and active section', () => {
  class Node {
    constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.classes = new Set();
      this.classList = { add: value => this.classes.add(value) }; }
    append(...nodes) {
      for (const node of nodes) {
        if (node.parent) node.parent.children = node.parent.children.filter(item => item !== node);
        node.parent = this; this.children.push(node);
      }
    }
    replaceWith(node) { const index = this.parent.children.indexOf(this); node.parent = this.parent;
      this.parent.children[index] = node; this.parent = null; }
    setAttribute(key, value) { this.attrs[key] = value; }
    set innerHTML(html) { this.html = html; }
    querySelector(selector) {
      if (selector === '#current-account-label') return this.accountLabel ?? null;
      if (selector === 'small' && this.html?.includes('<small>')) {
        this.badge ??= { append: (_, accountLabel) => { this.accountLabel = accountLabel; } };
        return this.badge;
      }
      return null;
    }
  }
  for (const page of ['research', 'history', 'settings', 'data', 'simulation']) {
    const layout = new Node('div'), sidebar = new Node('aside'), main = new Node('main');
    const brand = new Node('div'); brand.className = 'brand'; sidebar.append(brand);
    const accountLabel = { textContent: 'original account identity' };
    if (page === 'history') sidebar.accountLabel = accountLabel;
    else main.accountLabel = accountLabel;
    const oldControls = { value: 'unsubmitted draft', listener: () => 'original callback' };
    main.controls = oldControls;
    layout.append(sidebar, main);
    const doc = {
      querySelector(selector) { return selector === '.shell' ? layout
        : selector === '.shell > .sidebar' && layout.children.includes(sidebar) ? sidebar
          : selector === 'main' ? main : null; },
      createElement: tag => new Node(tag),
    };
    assert.equal(mountProductShell(page, doc), true);
    assert.equal(layout.classes.has('product-page-shell'), true);
    assert.deepEqual(layout.children.map(child => child.tag), ['header', 'main']);
    const inner = layout.children[0].children[0];
    assert.match(inner.children[0].html, /QuantVista/);
    const nav = inner.children[1];
    assert.equal(nav.attrs['aria-label'], '主导航');
    assert.doesNotMatch(nav.html, /<iframe|data-nav=|backtest/);
    const destinations = [...nav.html.matchAll(/href="([^"]+)"/g)].map(match => match[1]);
    assert.deepEqual(destinations, ['/app/?mode=paper#/home', '/app/?mode=paper#/ledger', '/history.html', '/app/?mode=paper#/quick']);
    const activeHref = { history: '/history.html', settings: '/app/?mode=paper#/quick', data: '/app/?mode=paper#/quick', simulation: '/app/?mode=paper#/ledger' }[page] || '/app/?mode=paper#/home';
    assert.ok(nav.html.includes(`href="${activeHref}" aria-current="page"`));
    assert.equal(main.controls, oldControls);
    assert.equal(page === 'history' ? inner.children[0].accountLabel : main.accountLabel, accountLabel);
    assert.equal(main.controls.listener(), 'original callback');
    assert.equal(mountProductShell(page, doc), false, 'repeated initialization cannot nest a second navigation');
  }
  const terminal = renderProductNavigation('team', { terminal: true });
  assert.match(terminal, /data-nav="home" aria-current="page"/);
  assert.doesNotMatch(terminal, /data-nav="team"|<details/);
  const staticHtml = readFileSync(new URL('../src/aq_next/static/ui/terminal.html', import.meta.url), 'utf8');
  const fallback = staticHtml.match(/<nav class="pillnav"[\s\S]*?<\/nav>/)[0];
  const ids = html => [...html.matchAll(/data-nav="([^"]+)"/g)].map(match => match[1]);
  assert.deepEqual(ids(terminal), ids(fallback), 'initial HTML and shared renderer have the same primary destinations');
  assert.ok(staticHtml.indexOf('class="skip-link"') < staticHtml.indexOf('<header'), 'skip link remains the first control');
  const researchHtml = readFileSync(new URL('../src/aq_next/static/research.html', import.meta.url), 'utf8');
  assert.match(researchHtml, /讨论人格（非执行）/);
  assert.match(researchHtml, /href="\/app\/\?mode=paper#\/team">查看正式五角色研究与运行记录/);
  assert.match(researchHtml, /id="strategy-channel-tabs"/);
  assert.match(researchHtml, /id="agent-roster"/);
});

test('same-account repaint preserves exact draft and focus; unchanged markup stays mounted', async () => {
  const h = await terminalHarness();
  const field = h.field();
  field.value = '';
  field.selectionStart = field.selectionEnd = 0;
  field.focus();
  const replacements = h.root.replacements;
  await h.publish(stateFor());
  assert.equal(h.root.replacements, replacements);
  assert.equal(h.field(), field);
  await h.publish(stateFor('account-a', 2));
  assert.notEqual(h.field(), field);
  assert.equal(h.field().value, '', 'an intentional empty draft is not replaced with a server default');
  assert.equal(h.document.activeElement, h.field());
  assert.deepEqual([h.field().selectionStart, h.field().selectionEnd], [0, 0]);
});

test('account change with identical markup cannot restore the previous account draft', async () => {
  const h = await terminalHarness();
  h.field().value = 'private account-a draft';
  h.field().focus();
  const replacements = h.root.replacements;
  await h.publish(stateFor('account-b'));
  assert.equal(h.root.replacements, replacements + 1, 'account identity invalidates otherwise identical markup');
  assert.equal(h.field().value, 'server default');
  assert.equal(h.document.activeElement, null);
});

test('recreated account with a different initial balance cannot inherit an earlier draft', async () => {
  const h = await terminalHarness();
  h.field().value = 'old account draft';
  await h.publish(stateFor('account-a', 1, '200000.00'));
  assert.equal(h.field().value, 'server default');
});

test('view navigation cannot transfer a draft to a same-ID control', async () => {
  const h = await terminalHarness();
  h.field().value = 'home-only draft';
  await h.navigate('strategy');
  assert.match(h.root.innerHTML, /data-view="strategy"/);
  assert.equal(h.field().value, 'server default');
});

test('repeated read errors preserve mounted draft for same-account same-view recovery', async () => {
  const h = await terminalHarness();
  const field = h.field();
  field.value = 'unsent text';
  field.focus();
  await h.publish(null, new Error('disconnected'));
  assert.equal(h.field(), field);
  assert.equal(h.document.activeElement, field);
  assert.match(h.root.querySelector('[data-workbench-disconnected]').textContent, /工作台失联.*disconnected/);
  await h.publish(null, new Error('still disconnected'));
  assert.equal(h.field(), field);
  assert.match(h.root.querySelector('[data-workbench-disconnected]').textContent, /still disconnected/);
  await h.publish(stateFor());
  assert.equal(h.field(), field);
  assert.equal(h.field().value, 'unsent text');
  assert.equal(h.document.activeElement, h.field());
  assert.deepEqual([h.field().selectionStart, h.field().selectionEnd], [1, 3]);
  assert.equal(h.root.attrs['aria-busy'], 'false');
});

test('read recovery into a different account discards the disconnected account draft', async () => {
  const h = await terminalHarness();
  h.field().value = 'private disconnected draft';
  await h.publish(null, new Error('disconnected'));
  await h.publish(stateFor('account-b'));
  assert.equal(h.field().value, 'server default');
});

test('read recovery into a different view discards the disconnected view draft', async () => {
  const h = await terminalHarness();
  h.field().value = 'home-only disconnected draft';
  await h.publish(null, new Error('disconnected'));
  await h.navigate('setup');
  await h.publish(stateFor());
  assert.match(h.root.innerHTML, /data-view="setup"/);
  assert.equal(h.field().value, 'server default');
});

test('a slow previous-account renderer cannot replace the latest account DOM', async () => {
  const h = await terminalHarness();
  const slow = deferred();
  const pendingRender = h.publish({ ...stateFor(), delayedMarkup: slow.promise });
  await h.publish({ ...stateFor('account-b', 2), defaultValue: 'account-b default' });
  slow.resolve('<input id="shared-field" value="stale account-a default">');
  await pendingRender;
  assert.equal(h.field().value, 'account-b default');
});

test('readonly, disabled and file controls are excluded from captured values and focus', () => {
  for (const options of [{ readOnly: true }, { disabled: true }, { type: 'file' }]) {
    const excluded = control('blocked', 'do not preserve', options);
    const editable = control('editable', 'preserve this');
    const draft = captureDraft(controlRoot([excluded, editable]), { activeElement: excluded });
    assert.deepEqual([...draft.values.keys()], ['editable']);
    assert.equal(draft.values.get('editable').value, 'preserve this');
    assert.equal(draft.focus, null);
  }
});

test('a previously editable control that becomes readonly, disabled or file is not restored or focused', () => {
  const original = control('shared-field', 'previous editable draft', { checked: true });
  const draft = captureDraft(controlRoot([original]), { activeElement: original });
  for (const options of [{ readOnly: true }, { disabled: true }, { type: 'file' }]) {
    const documentRoot = { activeElement: null };
    const current = control('shared-field', 'authoritative value', options, documentRoot);
    if (options.type === 'file') {
      Object.defineProperty(current, 'value', {
        get: () => '',
        set() { throw new Error('browser forbids assigning a file input'); },
      });
    }
    restoreDraft(controlRoot([current]), draft, (id) => id);
    assert.equal(current.value, options.type === 'file' ? '' : 'authoritative value');
    assert.equal(current.checked, false);
    assert.equal(documentRoot.activeElement, null);
  }
});

test('pending archive export permits cancel and pause without releasing the pause command lock', async () => {
  const exportJob = deferred();
  const cancelJob = deferred();
  const pauseCommand = deferred();
  const calls = [];
  const notices = [];
  const buttons = new Map();
  let clickListener;
  const root = {
    contains(button) { return [...buttons.values()].includes(button); },
    addEventListener(name, listener) {
      assert.equal(name, 'click');
      clickListener = listener;
    },
  };
  for (const name of ['archive-export', 'archive-export-cancel', 'pause', 'resume']) {
    buttons.set(name, {
      disabled: false, isConnected: true, textContent: name,
      getAttribute(attribute) { return attribute === 'data-act' ? name : null; },
      closest(selector) { return selector === '[data-act]' ? this : null; },
    });
  }
  const context = runShell('terminal/wiring.js', {
    archiveActions: {
      'archive-export': () => { calls.push('export'); return exportJob.promise; },
      'archive-export-cancel': () => { calls.push('cancel'); return cancelJob.promise; },
    },
    homeActions: {
      pause: () => { calls.push('pause'); return pauseCommand.promise; },
      resume: () => { calls.push('resume'); },
    },
    bindArchiveSelections() {}, optimizationActions: {}, homeConversationActions: {}, localSandboxActions: {},
    setupActions: {}, ledgerActions: {}, strategyActions: {}, teamActions: {},
    getState: () => ({ account_setup: { account: { account_id: 'controlled-account' } } }), subscribe() {},
    submitCloseBatch() {}, notice: (...args) => notices.push(args),
  });
  context.bindActions(root);
  function click(name) {
    const event = { target: buttons.get(name), preventDefault() { this.defaultPrevented = true; } };
    clickListener(event);
    assert.equal(event.defaultPrevented, true, 'the production delegated handler owns the action');
  }

  click('archive-export');
  click('pause');
  click('archive-export-cancel');
  assert.deepEqual(calls, ['export', 'pause', 'cancel']);
  assert.equal(buttons.get('archive-export').disabled, true);
  assert.equal(buttons.get('pause').disabled, true);

  cancelJob.resolve();
  await settle();
  assert.equal(buttons.get('archive-export-cancel').disabled, false);
  click('resume');
  assert.deepEqual(calls, ['export', 'pause', 'cancel'], 'finishing cancellation must not unlock the pending pause');

  exportJob.resolve();
  await settle();
  assert.equal(buttons.get('archive-export').disabled, false);
  click('resume');
  assert.deepEqual(calls, ['export', 'pause', 'cancel'], 'finishing export must not unlock the pending pause');

  pauseCommand.resolve();
  await settle();
  assert.equal(buttons.get('pause').disabled, false);
  click('resume');
  await settle();
  assert.deepEqual(calls, ['export', 'pause', 'cancel', 'resume']);
  assert.deepEqual(notices, []);
});
