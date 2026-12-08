import test from 'node:test';
import assert from 'node:assert/strict';

globalThis.window = { __AQN_TOKEN: '', confirm: () => false };
const api = await import('../src/aq_next/static/js/api.js');

const TIMING_POLICY = 'NEXT_TRADING_DAY_DAILY_OPEN@1';
const REFERENCE_DAY = '2026-11-06';
const TARGET_DAY = '2026-11-09';

function dailyScope(overrides = {}) {
  return {
    schema: 'AQN-PAPER-MANUAL-DAILY-SCOPE-BINDING/1',
    account_id: 'account-a',
    ledger_version: 17,
    scope_id: 'private-scope-id',
    reference_trading_day: REFERENCE_DAY,
    observation_trading_day: REFERENCE_DAY,
    calendar_id: 'private-calendar-id',
    closing: false,
    policy_id: 'BASE_DAILY_POLICY',
    ...overrides,
  };
}

function preview(operation = 'SUBMIT', overrides = {}) {
  return {
    schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW/1',
    status: 'PREVIEW_READY',
    preview_id: 'private-preview-id',
    preview_digest: 'private-preview-digest',
    account_id: 'account-a',
    ledger_version: 17,
    operation,
    original_terms: null,
    proposed_terms: {
      instrument_id: 'CN.SH.600000',
      instrument_name: '浦发银行',
      side: 'BUY',
      quantity: 100,
      limit_price: '10.00',
      target_date: TARGET_DAY,
      timing_policy_id: TIMING_POLICY,
      execution_phase: 'DAILY_OPEN_SIMULATION',
      policy_id: 'APPROVED_EXECUTION_POLICY',
      market_session_start: `${REFERENCE_DAY}T15:35:00+08:00`,
      market_session_end: `${TARGET_DAY}T09:30:00+08:00`,
    },
    impact: { impact_contract_id: 'AQN-PAPER-MANUAL-ORDER-IMPACT/1', estimated_fee_total: '5.00', items: [] },
    evidence: {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1',
      daily_scope: dailyScope(),
    },
    expires_at: '2026-11-06T16:02:00+08:00',
    confirmable: true,
    ...overrides,
  };
}

function assertDailyDates(text, { reference = REFERENCE_DAY, observation = REFERENCE_DAY, target = TARGET_DAY } = {}) {
  assert.ok(text.includes(`日线行情参考交易日：${reference}`));
  assert.ok(text.includes(`本次预览范围交易日：${observation}`));
  assert.ok(text.includes(`冻结目标交易日：${target}`));
  assert.match(text, /日线模拟方式：次交易日开盘价保守模拟：限价允许时按目标日开盘价近似；确认流程等待目标日完整日线数据。/);
}

test('daily SUBMIT, REPLACE, and CLOSE_AVAILABLE previews separate the bound reference date from the frozen target date', () => {
  for (const operation of ['SUBMIT', 'REPLACE']) {
    const value = preview(operation);
    const text = api.manualOrderPreviewSummaryText(value);
    assertDailyDates(text);
    assert.ok(text.includes(`目标开盘时间：${TARGET_DAY}T09:30:00+08:00`));
    assert.doesNotMatch(text, /private-scope-id|private-calendar-id|BASE_DAILY_POLICY|APPROVED_EXECUTION_POLICY|NEXT_TRADING_DAY_DAILY_OPEN@1|DAILY_OPEN_SIMULATION|SOURCE|合格|已确认/);
  }

  const close = preview('CLOSE_AVAILABLE', {
    proposed_terms: {
      action: 'CLOSE_AVAILABLE',
      target_date: TARGET_DAY,
      timing_policy_id: TIMING_POLICY,
      policy_id: 'APPROVED_EXECUTION_POLICY',
      items: [],
    },
  });
  const closeText = api.manualOrderPreviewSummaryText(close);
  assertDailyDates(closeText);
  assert.doesNotMatch(closeText, /目标开盘时间：/);
  assert.doesNotMatch(closeText, /private-scope-id|private-calendar-id|BASE_DAILY_POLICY|APPROVED_EXECUTION_POLICY|NEXT_TRADING_DAY_DAILY_OPEN@1|DAILY_OPEN_SIMULATION|SOURCE|合格|已确认/);
});

test('legacy, missing, mismatched, and malicious metadata stays bounded and confirmation behavior is unchanged', async () => {
  const missingScope = preview('SUBMIT', { evidence: { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1' } });
  const missingText = api.manualOrderPreviewSummaryText(missingScope);
  assert.ok(missingText.includes(`冻结目标交易日：${TARGET_DAY}`));
  assert.match(missingText, /日线行情参考交易日：未提供可核对的本次日线范围/);
  assert.match(missingText, /本次预览范围交易日：未提供可核对的本次日线范围/);
  assert.doesNotMatch(missingText, /日线行情参考交易日：2026-11-06|本次预览范围交易日：2026-11-06/);

  const malicious = '<img src=x onerror=alert(1)>';
  const mismatched = preview('SUBMIT', {
    proposed_terms: {
      ...preview().proposed_terms,
      instrument_name: malicious,
      market_session_end: `${TARGET_DAY}T09:30:00+08:00<script>`,
    },
    evidence: {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1',
      daily_scope: dailyScope({ account_id: 'account-b', reference_trading_day: malicious }),
    },
  });
  const mismatchedText = api.manualOrderPreviewSummaryText(mismatched);
  assert.ok(mismatchedText.includes(`冻结目标交易日：${TARGET_DAY}`));
  assert.match(mismatchedText, /日线行情参考交易日：未提供可核对的本次日线范围/);
  assert.doesNotMatch(mismatchedText, /日线行情参考交易日：.*(?:account-b|<img)|本次预览范围交易日：.*(?:account-b|<img)|目标开盘时间：/);
  assert.ok(mismatchedText.includes(`证券：${malicious}`), 'the text summary keeps text literal for its escaping renderer');

  const wrongOpening = preview('SUBMIT', {
    proposed_terms: {
      ...preview().proposed_terms,
      market_session_start: `${TARGET_DAY}T09:30:00+08:00`,
      market_session_end: `${TARGET_DAY}T15:00:00+08:00`,
    },
  });
  assert.doesNotMatch(api.manualOrderPreviewSummaryText(wrongOpening), /目标开盘时间：/);

  const wrongLedger = preview('SUBMIT', {
    evidence: {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1',
      daily_scope: dailyScope({ ledger_version: 16 }),
    },
  });
  assert.match(api.manualOrderPreviewSummaryText(wrongLedger), /日线行情参考交易日：未提供可核对的本次日线范围/);

  const wrongEvidenceSchema = preview('SUBMIT', {
    evidence: { schema: 'UNRECOGNIZED-EVIDENCE/1', daily_scope: dailyScope() },
  });
  assert.match(api.manualOrderPreviewSummaryText(wrongEvidenceSchema), /日线行情参考交易日：未提供可核对的本次日线范围/);

  const malformedScope = preview('SUBMIT', {
    evidence: {
      schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1',
      daily_scope: dailyScope({ reference_trading_day: '2026-02-30' }),
    },
  });
  assert.match(api.manualOrderPreviewSummaryText(malformedScope), /日线行情参考交易日：未提供可核对的本次日线范围/);

  const legacyMinute = preview('SUBMIT', {
    proposed_terms: { instrument_id: 'CN.SH.600000', target_date: TARGET_DAY },
  });
  const legacyText = api.manualOrderPreviewSummaryText(legacyMinute);
  assert.doesNotMatch(legacyText, /日线行情参考交易日|本次预览范围交易日|冻结目标交易日|日线模拟方式/);
  const cancel = preview('CANCEL', {
    original_terms: { instrument_id: 'CN.SH.600000', target_date: TARGET_DAY, timing_policy_id: TIMING_POLICY },
  });
  assert.doesNotMatch(api.manualOrderPreviewSummaryText(cancel), /日线行情参考交易日|冻结目标交易日|日线模拟方式/);

  const before = structuredClone(mismatched);
  const elements = [];
  class Element {
    constructor(tag) {
      this.tag = tag;
      this.children = [];
      this.listeners = new Map();
      this.style = {};
      this.isConnected = true;
      this.open = false;
      this._textContent = '';
      elements.push(this);
    }
    set textContent(value) { this._textContent = String(value ?? ''); }
    get textContent() { return this._textContent; }
    set innerHTML(_value) { throw new Error('preview renderer must use textContent'); }
    append(...children) { this.children.push(...children); }
    appendChild(child) { this.children.push(child); return child; }
    setAttribute() {}
    addEventListener(name, listener) { this.listeners.set(name, listener); }
    focus() {}
    remove() { this.isConnected = false; }
    showModal() { this.open = true; }
    close(value) {
      this.open = false;
      this.returnValue = value;
      this.listeners.get('close')?.();
    }
  }
  const originalDocument = globalThis.document;
  globalThis.document = {
    body: new Element('body'),
    activeElement: null,
    createElement: tag => new Element(tag),
  };
  try {
    const confirmation = api.requestManualOrderPreviewConfirmation(mismatched, 'private-command-key');
    const dialog = globalThis.document.body.children[0];
    const walk = node => [node, ...node.children.flatMap(walk)];
    const nodes = walk(dialog);
    assert.ok(nodes.some(node => node.tag === 'dd' && node.textContent === malicious));
    assert.ok(nodes.some(node => node.tag === 'pre' && node.textContent.includes(malicious)));
    assert.equal(elements.some(node => node.tag === 'img'), false);
    nodes.find(node => node.tag === 'button' && node.textContent === '返回修改').listeners.get('click')();
    assert.equal(await confirmation, false);
  } finally {
    globalThis.document = originalDocument;
  }
  assert.deepEqual(mismatched, before);

  let fallbackText = '';
  const originalConfirm = window.confirm;
  window.confirm = value => { fallbackText = value; return false; };
  try {
    assert.equal(await api.requestManualOrderPreviewConfirmation(missingScope, 'fallback-key'), false);
  } finally {
    window.confirm = originalConfirm;
  }
  assert.ok(fallbackText.endsWith('\n确认后才会提交；预览失效时需要重新查看并确认。'));
  assert.deepEqual(missingScope.evidence, { schema: 'AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1' });
});
