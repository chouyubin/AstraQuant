import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// Exercise the one-click start button gate in the simulation page.  The page
// module registers its listeners at import time, so only the function
// definitions are evaluated; the wiring itself is not under test here.  The
// vm-loading pattern mirrors tests/test_simulation_order_controls.mjs.
class Element {
  constructor(tag = 'div') {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.listeners = {};
    this.textContent = '';
    this.className = '';
    this.value = '';
    this.disabled = false;
    this.type = '';
  }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute(name, value) { this.attrs[name] = value; }
  addEventListener(type, fn) { this.listeners[type] = fn; }
}

const elements = new Map();
const context = {
  console,
  document: {
    getElementById: (id) => {
      if (!elements.has(id)) elements.set(id, new Element());
      return elements.get(id);
    },
    createElement: (tag) => new Element(tag),
    // renderControls disables every [data-control] button; none are under test.
    querySelectorAll: () => [],
  },
  window: { confirm: () => true, aqnRefreshWorkbench: async () => {} },
  setTimeout,
  JSON,
  Number,
  String,
  Boolean,
  Object,
  Array,
  Set,
  Map,
  Math,
  Date,
  Promise,
  Error,
  // Imported helper referenced by renderControls.  Its value is irrelevant to
  // the start-button gate under test, but the identifier must resolve.
  canControlRuntime: () => false,
  isCreditAccount: (ledger) => ledger?.account_type === 'PAPER_CREDIT',
  visibleLedger: (state) => state?.runtime?.ledger || state?.account_setup?.account || null,
};
vm.createContext(context);

const source = fs.readFileSync(
  new URL('../src/aq_next/static/js/pages/simulation.js', import.meta.url),
  'utf8',
);
// Keep the declarations; drop the import statements (including multi-line ones)
// and the top-level listener registrations.
const sliceEnd = source.indexOf("$('account-setup-form').addEventListener(");
assert.ok(sliceEnd > 0, 'the page wiring marker must still exist');
const declarations = source
  .slice(0, sliceEnd)
  .replace(/^import[\s\S]*?from\s+'[^']*';\s*$/gm, '');
assert.ok(!/^\s*import\b/m.test(declarations), 'all import statements must be removed');
vm.runInContext(
  `${declarations}\nglobalThis.renderControls = renderControls;`,
  context,
);

const startButton = () => elements.get('start-paper');
const openButton = () => elements.get('open-paper');
const bindButton = () => elements.get('bind-policy');

// C1: the account is not assembled yet.  status() still returns a non-null
// NOT_READY application placeholder in this stage, so the gate must rely on the
// real "opened"/"canOpen" signals, not merely on application being present.
// start must be disabled while open is also disabled (never the contradictory
// "start enabled, open disabled" state).
context.renderControls({
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_assembly: { status: 'NOT_ASSEMBLED' },
  application: { status: 'NOT_READY', mode: 'PAPER', runtime: null },
  runtime: null,
});
assert.equal(startButton().disabled, true, 'C1: start is disabled before assembly');
assert.equal(openButton().disabled, true, 'C1: open is disabled before assembly');
assert.equal(bindButton().disabled, true, 'C1: bind is disabled before the host is open');

// C2: assembled but the host is not open yet -> one-click start is offered.
context.renderControls({
  stage: 'ACCOUNT_SETUP_NOT_READY',
  account_assembly: { status: 'ASSEMBLED' },
  application: { status: 'NOT_READY', mode: 'PAPER', runtime: null },
  runtime: null,
});
assert.equal(startButton().disabled, false, 'C2: start is enabled once assembled');
assert.equal(openButton().disabled, false, 'C2: open is enabled once assembled');

// C3: the host is open but new commitments are not resumed -> start offered.
context.renderControls({
  stage: 'ENGINEERING_VALIDATION',
  account_assembly: { status: 'ASSEMBLED' },
  application: { status: 'READY', mode: 'PAPER' },
  runtime: { ledger: { new_enabled: false } },
});
assert.equal(startButton().disabled, false, 'C3: start is enabled when open but not resumed');

// C4: the host is open and new commitments are resumed -> start disabled.
context.renderControls({
  stage: 'ENGINEERING_VALIDATION',
  account_assembly: { status: 'ASSEMBLED' },
  application: { status: 'READY', mode: 'PAPER' },
  runtime: { ledger: { new_enabled: true } },
});
assert.equal(startButton().disabled, true, 'C4: start is disabled once resumed');

// C5: even a stale READY runtime/capability cannot start a credit account
// through the spot Paper controls while its own execution path is unconnected.
context.renderControls({
  stage: 'ENGINEERING_VALIDATION',
  account_assembly: { status: 'ASSEMBLED' },
  application: { status: 'READY', mode: 'PAPER' },
  runtime: { ledger_capability: true, ledger: { account_type: 'PAPER_CREDIT', new_enabled: false } },
});
assert.equal(startButton().disabled, true, 'C5: a credit account cannot start via the spot path');
assert.match(elements.get('paper-runtime-action-summary').textContent, /信用账户交易控制未接通/);

console.log('simulation start button gating behaves correctly');
