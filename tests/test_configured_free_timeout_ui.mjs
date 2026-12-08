import assert from 'node:assert/strict';

class Element {
  constructor() { this.children = []; this.textContent = ''; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
}
globalThis.document = { createElement: () => new Element() };
const { renderResult } = await import('../src/aq_next/static/js/configured-history.js');
const content = (node) => typeof node === 'string' ? node
  : [node?.textContent || '', ...(node?.children || []).map(content)].join(' ');
const request = { provider_id: 'EFINANCE', symbol: '600000.SH', start: '2026-11-03', end: '2026-11-04', adjust: 'raw' };
const response = {
  provider_id: 'EFINANCE', symbol: '600000.SH', adjust: 'raw',
  rows: [{ date: '2026-11-03', provider_id: 'EFINANCE',
    open: 10, high: 11, low: 9, close: 10, volume: 1000, amount: 10000 }],
  missing: [], paper_data_eligible: false, execution_authority: false,
  model_input_authorized: false, cache_written: false,
  cache: { written: 0, duplicates: 0 }, cache_status: 'NOT_STORED',
  cache_reason_code: 'FREE_MANUAL_READ_NOT_CACHED', source_receipts: [],
  source: {
    provider_id: 'EFINANCE', read_mode: 'MANUAL_FREE', interval: '1d',
    adjust: 'raw', coverage: 'UNKNOWN', publication_status: 'UNKNOWN', source_available_at: null,
    configured_timeout_seconds: 20, effective_timeout_seconds: 10,
  },
};
for (const [configured, effective] of [[20, 10], [20, 5], [2, 2], [20, null]]) {
  const container = new Element();
  renderResult(container, { ...response, source: { ...response.source,
    configured_timeout_seconds: configured, effective_timeout_seconds: effective } }, request);
  const rendered = content(container);
  assert.ok(rendered.includes(`设置 ${configured} 秒`));
  assert.ok(rendered.includes(`当前来源实际参数 ${effective === null ? '未知' : `${effective} 秒`}`));
  assert.equal(rendered.includes('受安全上限限制'), effective !== null && effective < configured);
  assert.ok(rendered.includes('整个批次耗时不由此值保证'));
}
console.log('configured free timeout display contracts passed');
