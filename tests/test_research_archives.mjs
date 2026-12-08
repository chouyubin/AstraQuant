import assert from 'node:assert/strict';
import fs from 'node:fs';
import { test } from 'node:test';

globalThis.window = { __AQN_TOKEN: 'CONTROLLED_CSRF', dispatchEvent() {} };
const view = await import('../src/aq_next/static/js/research-archives.js');
// Production callers bind the selected account before reading archive data.
view.setResearchArchiveAccountId('controlled-archive-account');
const commands = await import('../src/aq_next/static/js/terminal/command.js');
const api = await import('../src/aq_next/static/js/api.js');
let calls = [];
let state = { schema: 'AQN-RESEARCH-ARCHIVES/1', archives: [], source_candidates: [], trace: [], execution_authority: false };
globalThis.fetch = async (path, options) => {
  calls.push({ path, body: JSON.parse(options.body), headers: options.headers });
  return { ok: true, json: async () => state };
};

test('retry identity is stable across response loss and different for edited bodies', () => {
  const body = { channel: 'room', message: '研究问题' };
  const first = commands.retryCommandKey('chat-test', body);
  assert.equal(commands.retryCommandKey('chat-test', body), first);
  assert.notEqual(commands.retryCommandKey('chat-test', { ...body, message: '修改后的问题' }), first);
  commands.completeCommandIntent('chat-test', body);
  // Completing an older response must not clear a newer, changed intent.
  const newer = commands.retryCommandKey('chat-test', { ...body, message: '修改后的问题' });
  commands.completeCommandIntent('chat-test', body);
  assert.equal(commands.retryCommandKey('chat-test', { ...body, message: '修改后的问题' }), newer);
});

test('pause and role filter stay local; refreshing never calls a financial action', async () => {
  state.trace = [{ role_id: 'market_analyst', source_kind: 'TEAM', content: '<script>不可信研究</script>', status: 'COMPLETED', evidence: {} }];
  await view.refreshArchiveView();
  calls = [];
  view.archiveActions['trace-pause']();
  view.archiveActions['trace-filter']({ querySelector: () => ({ value: 'market_analyst' }) });
  assert.equal(calls.length, 0);
  state.trace = [{ role_id: 'fundamental_analyst', content: '第二轮', status: 'DATA_UNAVAILABLE' }];
  await view.refreshArchiveView();
  let html = view.renderArchiveView();
  assert.match(html, /展示已暂停/);
  assert.match(html, /&lt;script&gt;/);
  assert.doesNotMatch(html, /<script>/);
  view.archiveActions['trace-pause']();
  assert.equal(view.selectTrace(state.trace, 'market_analyst').length, 0);
  assert.match(view.renderArchiveView(), /value="market_analyst" selected>market_analyst（当前窗口无记录）/);
  assert.deepEqual(calls.map(c => c.path), ['/api/workbench/research_archives']);
  assert.equal(calls[0].headers['X-AQN-CSRF'], 'CONTROLLED_CSRF');
});

test('failed reads clear source, cached report and frozen trace rather than display stale success', async () => {
  globalThis.fetch = async () => ({ ok: false, status: 503, json: async () => ({ error: 'RESEARCH_ARCHIVE_SOURCE_UNAVAILABLE' }) });
  await assert.rejects(view.refreshArchiveView(), /RESEARCH_ARCHIVE_SOURCE_UNAVAILABLE/);
  const html = view.renderArchiveView();
  assert.match(html, /档案读取失败/);
  assert.doesNotMatch(html, /第二轮|不可信研究/);
});

test('actual original bootstrap HTTP payload reaches archive report copy, save and close consumers', { skip: !process.env.AQN_ARCHIVE_FIXTURE }, async () => {
  const fixture = JSON.parse(fs.readFileSync(process.env.AQN_ARCHIVE_FIXTURE, 'utf8'));
  calls = [];
  globalThis.fetch = async (path, options) => {
    calls.push({ path, body: JSON.parse(options.body) });
    return { ok: true, json: async () => path.endsWith('load_research_archive') ? fixture.report : fixture.catalogue };
  };
  await view.refreshArchiveView();
  const archive = fixture.report.archive;
  await view.archiveActions['archive-load'](null, { getAttribute: () => archive.archive_id });
  assert.match(view.renderArchiveView(), /原 HTTP 用户问题/);
  assert.match(view.renderArchiveView(), /SOURCE_ONLY/);
  let copied;
  Object.defineProperty(globalThis, 'navigator', { configurable: true, value: { clipboard: { writeText: async value => { copied = value; } } } });
  await view.archiveActions['archive-report-copy']();
  assert.deepEqual(JSON.parse(copied), fixture.report);
  assert.match(view.renderArchiveView(), /报告已复制/);
  let exported, clicked;
  const originalCreate = URL.createObjectURL;
  URL.createObjectURL = (blob) => { exported = blob; return 'blob:CONTROLLED'; };
  globalThis.document = { createElement: () => ({ click() { clicked = true; } }) };
  const originalRevoke = URL.revokeObjectURL;
  URL.revokeObjectURL = () => {};
  try {
    view.archiveActions['archive-report-export']();
    assert.equal(clicked, true);
    assert.deepEqual(JSON.parse(await exported.text()), fixture.report);
  } finally { URL.createObjectURL = originalCreate; URL.revokeObjectURL = originalRevoke; }
  view.archiveActions['archive-report-close']();
  assert.doesNotMatch(view.renderArchiveView(), /role="dialog"/);
  assert.deepEqual(calls.map(c => c.path), ['/api/workbench/research_archives', '/api/workbench/load_research_archive']);
});

test('RUNNING and unknown chat outcomes retain the original intent until a durable terminal outcome', () => {
  const body = { channel: 'room', message: '等待原请求' };
  const key = commands.retryCommandKey('pending-model', body);
  assert.equal(commands.settleChatIntent('pending-model', body, { status: 'REPLAYED', outcome_status: 'RUNNING' }), false);
  assert.equal(commands.retryCommandKey('pending-model', body), key);
  assert.equal(commands.settleChatIntent('pending-model', body, { status: 'REPLAYED', outcome_status: 'LEGACY_RECORDED' }), false);
  assert.equal(commands.retryCommandKey('pending-model', body), key);
  assert.equal(commands.settleChatIntent('pending-model', body, { status: 'REPLAYED', outcome_status: 'FAILED' }), true);
  assert.notEqual(commands.retryCommandKey('pending-model', body), key);
});

test('stable selections survive repaint and reordered source pages, while stale digests cannot save another source', async () => {
  const listeners = {};
  view.bindArchiveSelections({ addEventListener(type, listener) { listeners[type] = listener; } });
  const source = (id, hash) => ({ source_kind: 'TEAM', source_id: id, source_digest: hash.repeat(64), title: id });
  const first = source('CONTROLLED-FIRST', 'a'), second = source('CONTROLLED-SECOND', 'b');
  state = { trace: [], source_candidates: [first, second], archives: [], source_status: {}, source_page_size: 66,
    source_has_more: true, archive_count: 201, archive_limit: 200, archive_has_more: true };
  calls = [];
  globalThis.fetch = async (path, options) => {
    const body = JSON.parse(options.body);
    calls.push({ path, body });
    return { ok: true, json: async () => path.endsWith('save_research_archive')
      ? { status: 'SAVED', archive_id: `ARCH-${body.source_digest}`, version: 1, visible: true,
          manifest_digest: 'c'.repeat(64), execution_authority: false, idempotent: false } : state };
  };
  await view.refreshArchiveView();
  listeners.change({ target: { matches: selector => selector === '[data-archive-source]', value: second.source_digest } });
  let html = view.renderArchiveView();
  assert.match(html, /id="archive-source-choice"/);
  assert.match(html, /id="archive-trace-role"/);
  assert.match(html, new RegExp(`value="${second.source_digest}" selected`));
  state.source_candidates = [second, first];
  await view.refreshArchiveView();
  await view.archiveActions['archive-save']({ querySelector: () => ({ value: second.source_digest }) });
  const saved = calls.find(call => call.path.endsWith('save_research_archive')).body;
  assert.equal(saved.source_id, second.source_id);
  assert.equal(saved.source_digest, second.source_digest);
  state.source_candidates = [first];
  await view.refreshArchiveView();
  assert.match(view.renderArchiveView(), /先前来源已离开当前页/);
  const before = calls.length;
  await assert.rejects(view.archiveActions['archive-save']({ querySelector: () => ({ value: second.source_digest }) }), /所选来源已变化/);
  assert.equal(calls.length, before);
  await view.archiveActions['archive-source-older']();
  assert.equal(calls.at(-1).body.source_offset, 66);
  await view.archiveActions['archive-older']();
  assert.equal(calls.at(-1).body.archive_offset, 200);
  await view.archiveActions['archive-source-newer']();
  await view.archiveActions['archive-newer']();
  assert.deepEqual(calls.at(-1).body, { source_offset: 0, archive_offset: 0, archive_query: '' });
});

test('an unavailable owner is visibly unknown and clears its previously loaded report', { skip: !process.env.AQN_ARCHIVE_FIXTURE }, async () => {
  const fixture = JSON.parse(fs.readFileSync(process.env.AQN_ARCHIVE_FIXTURE, 'utf8'));
  state = fixture.catalogue;
  globalThis.fetch = async path => ({ ok: true, json: async () => path.endsWith('load_research_archive') ? fixture.report : state });
  await view.refreshArchiveView();
  await view.archiveActions['archive-load'](null, { getAttribute: () => fixture.report.archive.archive_id });
  assert.match(view.renderArchiveView(), /role="dialog"/);
  state = { ...state, status: 'PARTIAL', source_count: null, source_candidates: [], trace: [],
    source_status: { DISCUSSION: { status: 'UNAVAILABLE', count: null, error: 'STRATEGY_STORE_CORRUPT' } } };
  await view.refreshArchiveView();
  const html = view.renderArchiveView();
  assert.match(html, /来源不可用：STRATEGY_STORE_CORRUPT/);
  assert.match(html, /数量未知/);
  assert.doesNotMatch(html, /role="dialog"/);
});
test('archive query is bounded by Unicode character count and blank query is unfiltered', async () => {
  calls = [];
  globalThis.fetch = async (path, options) => {
    calls.push({ path, body: JSON.parse(options.body) });
    return { ok: true, json: async () => ({}) };
  };

  const tooLong = `${'a'.repeat(127)}😀tail`;
  await api.fetchResearchArchives({ source_offset: 66, archive_offset: 200, archive_query: tooLong });
  assert.deepEqual(calls[0].body, {
    source_offset: 66, archive_offset: 200, archive_query: `${'a'.repeat(127)}😀`,
  });
  assert.equal(Array.from(calls[0].body.archive_query).length, 128);

  await api.fetchResearchArchives({ source_offset: 0, archive_offset: 0, archive_query: '  \t  ' });
  assert.deepEqual(calls[1].body, { source_offset: 0, archive_offset: 0, archive_query: '' });
  await api.fetchResearchArchives({ archive_query: '  needle  ' });
  assert.equal(calls[2].body.archive_query, '  needle  ', 'nonblank text remains a literal substring query');
});

test('archive search resets to newest matches, includes hidden rows, and retains an open report across paging', async () => {
  const openedReport = {
    archive: {
      archive_id: 'ARCHIVE-OPEN-STABLE',
      manifest: { source_kind: 'TEAM', title: 'opened report', saved_at: '2026-10-08T11:00:00Z' },
    },
    source_record: { content: 'original report data' },
  };
  const hiddenNewest = {
    archive_id: 'ARCH-HIDDEN-NEWEST',
    manifest: { title: 'needle newest hidden', saved_at: '2026-10-08T12:00:00Z', source_kind: 'TEAM' },
    visible: false, version: 3,
  };
  const olderMatch = {
    archive_id: 'ARCH-OLDER-MATCH',
    manifest: { title: 'needle older visible', saved_at: '2026-10-07T12:00:00Z', source_kind: 'TEAM' },
    visible: true, version: 1,
  };
  state = {
    schema: 'AQN-RESEARCH-ARCHIVES/1', archive_query: '', archive_count: 9, archive_total_count: 9,
    archives: [{ ...openedReport.archive, visible: true, version: 1 }], source_candidates: [], trace: [], source_status: { TEAM: { status: 'AVAILABLE' } },
    archive_limit: 2, archive_has_more: true, execution_authority: false,
  };
  const callsForSearch = [];
  const laterPage = { ...state, archive_query: 'needle', archive_count: 5, archive_total_count: 9,
    archives: [], archive_has_more: false };
  globalThis.fetch = async (path, options) => {
    const body = JSON.parse(options.body);
    callsForSearch.push({ path, body });
    if (path.endsWith('load_research_archive')) return { ok: true, json: async () => openedReport };
    if (body.archive_query === 'needle' && body.archive_offset === 2) return { ok: true, json: async () => laterPage };
    return { ok: true, json: async () => state };
  };

  await view.refreshArchiveView();
  await view.archiveActions['archive-load'](null, { getAttribute: () => 'ARCHIVE-OPEN-STABLE' });
  await view.archiveActions['archive-older']();
  assert.ok(callsForSearch.at(-1).body.archive_offset > 0, 'test begins on an older archive page');

  state = {
    ...state, archive_query: 'needle', archive_count: 5, archive_total_count: 9,
    archives: [hiddenNewest, olderMatch], archive_has_more: true,
  };
  const root = { querySelector: selector => selector === '[data-archive-query]' ? { value: 'needle' } : null };
  await view.archiveActions['archive-search'](root);
  const searched = callsForSearch.at(-1);
  assert.equal(searched.path, '/api/workbench/research_archives');
  assert.equal(searched.body.archive_query, 'needle');
  assert.equal(searched.body.archive_offset, 0, 'a changed query starts at the newest page');

  let html = view.renderArchiveView();
  assert.match(html, /id="archive-query" class="input" type="search" maxlength="128" data-archive-query value="needle"/);
  assert.match(html, /也包括已隐藏档案/);
  assert.match(html, /匹配 5 \/ 已核验总计 9 项/);
  assert.ok(html.indexOf('ARCH-HIDDEN-NEWEST') < html.indexOf('ARCH-OLDER-MATCH'), 'the backend newest-first order is preserved');
  assert.match(html, /已隐藏 · v3/);
  assert.match(html, /data-act="archive-load" data-archive-id="ARCH-HIDDEN-NEWEST" disabled>加载报告<\/button>/);
  assert.match(html, /data-act="archive-visibility" data-archive-id="ARCH-HIDDEN-NEWEST">恢复显示<\/button>/);
  assert.match(html, /ARCHIVE-OPEN-STABLE/);
  assert.match(html, /role="dialog"/);

  await view.archiveActions['archive-older']();
  assert.equal(callsForSearch.at(-1).body.archive_query, 'needle', 'paging preserves the active query');
  assert.equal(callsForSearch.at(-1).body.archive_offset, 2);
  html = view.renderArchiveView();
  assert.match(html, /ARCHIVE-OPEN-STABLE/);
  assert.match(html, /role="dialog"/);
  await view.archiveActions['archive-newer']();
  assert.equal(callsForSearch.at(-1).body.archive_query, 'needle');
  assert.equal(callsForSearch.at(-1).body.archive_offset, 0);
  assert.match(view.renderArchiveView(), /ARCHIVE-OPEN-STABLE/);

  assert.equal(callsForSearch.filter(call => call.path.endsWith('load_research_archive')).length, 1,
    'search and paging do not implicitly load another report');
  assert.equal(callsForSearch.some(call => call.path.endsWith('save_research_archive')
    || call.path.endsWith('research_archive_visibility')), false,
  'search and paging do not save or change visibility');
});
