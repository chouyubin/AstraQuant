import assert from 'node:assert/strict';
import test from 'node:test';
import { buildMinuteImportPayload, validateMinuteDataset, mountMinuteReplayPanel, minuteReplayReportHtml } from '../src/aq_next/static/js/minute-replay-import.js';

const entry = () => ({ csv_text: 'time,o,h,l,c,v\n2026-10-12 09:31,10,10,10,10,100\n',
  source_id: 'USER_CSV', symbol: '430047', exchange: 'BSE', trade_date: '2026-10-12',
  timezone_name: 'Asia/Shanghai', timestamp_basis: 'END', volume_unit: 'SHARE',
  fields: { timestamp: 'time', open: 'o', high: 'h', low: 'l', close: 'c', volume: 'v' } });
const summary = () => ({ dataset_id: 'minute-abc123', label: '北交所两日', symbols: ['430047.BJ'],
  start_date: '2026-10-12', end_date: '2026-10-13', bar_count: 480,
  evidence_class: 'USER_CONFIGURED_LOCAL_MINUTE_REPLAY', paper_data_eligible: false });

test('XLSX payload preserves explicit sheet name and original encoded bytes', () => {
  const spreadsheet = entry(); delete spreadsheet.csv_text;
  spreadsheet.xlsx_base64 = 'UEsDBAoAAAA='; spreadsheet.sheet_name = '行情 1';
  const payload = buildMinuteImportPayload('Excel数据', [spreadsheet]);
  assert.equal(payload.entries[0].xlsx_base64, spreadsheet.xlsx_base64);
  assert.equal(payload.entries[0].sheet_name, '行情 1');
  assert.equal(Object.hasOwn(payload.entries[0], 'csv_text'), false);
  assert.throws(() => buildMinuteImportPayload('Excel', [{ ...spreadsheet, sheet_name: '' }]), /工作表/);
  assert.throws(() => buildMinuteImportPayload('Excel', [{ ...spreadsheet, csv_text: 'ambiguous' }]), /不能同时/);
  assert.throws(() => buildMinuteImportPayload('Excel', [{ ...spreadsheet, xlsx_base64: '%%%' }]), /内容无效/);
});

test('report preserves actual file lineage, unknowns and escaping without changing ordinary reports', () => {
  assert.equal(minuteReplayReportHtml({}), '');
  const html = minuteReplayReportHtml({ minute_dataset_id: 'mrd_abc', minute_dataset_digest: 'abc123',
    minute_replay_input: { rights_status: 'UNKNOWN', publisher_available_at_status: 'UNKNOWN',
      inputs: [{ symbol: '430047.BJ', trade_date: '2026-10-12', source_id: '<img onerror=x>',
        bar_count: 240, source_file_sha256: 'original-file-digest' }] } });
  assert.match(html, /original-file-digest/);
  assert.match(html, /来源授权：未知；发布时间：未知/);
  assert.match(html, /430047.BJ/);
  assert.match(html, /&lt;img onerror=x&gt;/);
  assert.doesNotMatch(html, /<img/);
});

test('XLSX report distinguishes workbook bytes from normalized CSV and escapes sheet names', () => {
  const html = minuteReplayReportHtml({ minute_dataset_id: 'mrd_excel', minute_dataset_digest: 'dataset-hash',
    minute_replay_input: { inputs: [{ symbol: '430047.BJ', source_file_sha256: 'csv-hash',
      xlsx_provenance: { source_format: 'XLSX', sheet_name: '<sheet>', workbook_sha256: 'workbook-hash',
        normalized_csv_sha256: 'csv-hash' } }] } });
  assert.match(html, /工作表：&lt;sheet&gt;/);
  assert.match(html, /原工作簿：workbook-hash/);
  assert.match(html, /转换后 CSV：csv-hash/);
  assert.doesNotMatch(html, /原工作簿：csv-hash|<sheet>/);
});

test('BSE multi-day upload retains explicit per-file scope and exact CSV content', () => {
  const first = entry(); const second = { ...entry(), trade_date: '2026-10-13' };
  const payload = buildMinuteImportPayload('  两日  ', [first, second]);
  assert.equal(payload.label, '两日');
  assert.equal(payload.entries[0].csv_text, first.csv_text);
  assert.equal(payload.entries[1].trade_date, '2026-10-13');
  assert.equal(payload.entries[0].volume_unit, 'SHARE');
  assert.equal(payload.entries[0].exchange, 'BSE');
});

test('ambiguous units, duplicate scope, invalid date and column collisions refuse before upload', () => {
  for (const patch of [{ timestamp_basis: '' }, { volume_unit: '' }, { trade_date: '2026-02-30' },
    { fields: { ...entry().fields, volume: 'c' } }]) {
    assert.throws(() => buildMinuteImportPayload('数据', [{ ...entry(), ...patch }]));
  }
  assert.throws(() => buildMinuteImportPayload('数据', [entry(), entry()]), /同一交易日/);
});

test('JSON-encoded UTF8 size is bounded, including escaped upload content', () => {
  assert.throws(() => buildMinuteImportPayload('数据', [{ ...entry(), csv_text: '中'.repeat(150000) }]), /450 KB/);
  assert.throws(() => buildMinuteImportPayload('数据', [{ ...entry(), csv_text: '"'.repeat(230000) }]), /450 KB/);
});

test('dataset summaries support BJ while rejecting unsafe identity and natural Paper promotion', () => {
  assert.equal(validateMinuteDataset(summary()).symbols[0], '430047.BJ');
  for (const patch of [{ dataset_id: '../another-account' }, { paper_data_eligible: true }, { bar_count: 0 }]) {
    assert.throws(() => validateMinuteDataset({ ...summary(), ...patch }));
  }
});

test('listing and importing select only server-confirmed dataset and never submit a backtest', async () => {
  const elements = new Map();
  class Element {
    constructor() { this.value = ''; this.listeners = {}; this.textContent = ''; this.children = []; }
    addEventListener(name, fn) { this.listeners[name] = fn; }
    replaceChildren(...children) { this.children = children; this.value = children[0]?.value || ''; }
    add(option) { this.children.push(option); }
    append(...children) { this.children.push(...children); }
  }
  const get = id => { if (!elements.has(id)) elements.set(id, new Element()); return elements.get(id); };
  const host = { isConnected: true, querySelector: selector => get(selector.slice(1)),
    querySelectorAll: () => [...elements.values()] };
  const oldDocument = globalThis.document; const oldOption = globalThis.Option;
  globalThis.document = { createElement: () => new Element() };
  globalThis.Option = class { constructor(text, value) { this.textContent = text; this.value = value; } };
  const calls = []; const selected = [];
  try {
    mountMinuteReplayPanel(host, { post: async (path, payload) => {
      calls.push({ path, payload });
      return path.endsWith('_list') ? { datasets: [] } : { dataset: summary() };
    }, onSelect: value => selected.push(value) });
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(calls.map(call => call.path), ['/api/workbench/minute_replay_list']);
    assert.equal(selected.length, 0);
    const sample = entry();
    get('bt-minute-files').listeners.change({ target: { files: [{ name: '<b>raw.csv</b>', size: sample.csv_text.length,
      arrayBuffer: async () => new TextEncoder().encode(sample.csv_text).buffer }] } });
    get('bt-minute-label').value = '数据'; get('bt-minute-source').value = sample.source_id;
    get('bt-minute-symbol-0').value = sample.symbol; get('bt-minute-exchange-0').value = sample.exchange;
    get('bt-minute-date-0').value = sample.trade_date;
    get('bt-minute-basis').value = sample.timestamp_basis; get('bt-minute-volume').value = sample.volume_unit;
    for (const [key, value] of Object.entries(sample.fields)) get('bt-minute-col-' + key).value = value;
    await get('bt-minute-import').listeners.click();
    assert.deepEqual(calls.map(call => call.path), ['/api/workbench/minute_replay_list', '/api/workbench/minute_replay_import']);
    assert.equal(calls[1].payload.entries[0].csv_text, sample.csv_text);
    assert.equal(get('bt-minute-dataset').value, summary().dataset_id);
    assert.equal(selected[0].dataset_id, summary().dataset_id);
    assert.match(get('bt-minute-message').textContent, /导入成功/);
  } finally { globalThis.document = oldDocument; globalThis.Option = oldOption; }
});
