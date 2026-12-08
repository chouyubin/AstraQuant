import assert from 'node:assert/strict';
import test from 'node:test';
import { homeObservationsMarkup, latestAccountReviewMarkup, mountHomeObservations, publicNewsBatchDisplay, publicNewsDisplay } from '../src/aq_next/static/js/home-observations.js';

const symbol = '002023.SZ';
const news = {
  schema_id: 'AQN-PUBLIC-STOCK-NEWS/1', symbols: [symbol], status: 'PARTIAL',
  items: [
    { symbol, kind: 'OFFICIAL_ANNOUNCEMENT', title: '受控公告 <内容>', publication_date: '2026-12-02',
      source_url: 'https://example.invalid/announcement', reported_publisher: '测试发行人' },
    { symbol, kind: 'MEDIA', title: '受控媒体', publication_date: null,
      source_url: 'https://media.example.invalid/story', reported_publisher: '测试媒体' },
  ],
  sources: [{ symbol, search_provider: 'SEARXNG', status: 'NOT_CONFIGURED' }],
  model_input_authorized: false, execution_authorized: false,
};

test('news uses the real watchlist and does not treat media or partial coverage as announcements', () => {
  const markup = homeObservationsMarkup({ accountId: 'fixture', symbols: [symbol, '600519.SH'], symbol });
  assert.match(markup, /002023\.SZ.*600519\.SH/);
  assert.doesNotMatch(markup, /601899\.SH|603992\.SH/);
  assert.doesNotMatch(homeObservationsMarkup({ accountId: 'fixture', symbols: [] }), /联网刷新新闻/);
  const display = publicNewsDisplay(news, symbol);
  assert.match(display.status, /部分来源不可用.*网络搜索：未配置.*覆盖范围尚未核实/);
  assert.match(display.markup, /公告 · 受控公告 &lt;内容&gt;/);
  assert.match(display.markup, /测试发行人 · example\.invalid · 2026-12-02/);
  assert.match(display.markup, /媒体 · 受控媒体/);
  assert.match(display.markup, /测试媒体 · media\.example\.invalid · 日期未知/);
  assert.match(display.markup, /href="https:\/\/media\.example\.invalid\/story" target="_blank" rel="noopener noreferrer"/);
});

test('cross-symbol receipts, authority-bearing receipts, and unsafe original links stay closed', () => {
  assert.throws(() => publicNewsDisplay(news, '600519.SH'), /NEWS_RECEIPT_UNAVAILABLE/);
  assert.throws(() => publicNewsDisplay({ ...news, execution_authorized: true }, symbol), /NEWS_RECEIPT_UNAVAILABLE/);
  const result = publicNewsDisplay({ ...news, items: [{ ...news.items[0], source_url: 'javascript:alert(1)' }] }, symbol);
  assert.match(result.markup, /原文链接不可用/);
  assert.doesNotMatch(result.markup, /href=|javascript:/);
});

test('latest review is current-account only and preserves incomplete or empty records', () => {
  const report = { account_id: 'current', review_id: 'review-1', date: '2026-12-02', status: 'PARTIAL',
    generated_at: '2026-12-02T16:03:00+08:00', missing: [{ source: 'controlled' }] };
  assert.match(latestAccountReviewMarkup({ reports: [report] }, 'current'), /2026-12-02.*部分来源缺失.*1 项资料缺失/);
  assert.match(latestAccountReviewMarkup({ reports: [] }, 'current'), /尚无已保存/);
  assert.throws(() => latestAccountReviewMarkup({ reports: [report] }, 'another'), /ACCOUNT_REVIEW_LIST_UNVERIFIED/);
  assert.match(homeObservationsMarkup({ accountId: 'current', symbols: [] }), /href="\/history\.html#account-review-block"/);
});

test('news separates announcements from media, shows relevance and source gap reasons, and supports batch refresh button', () => {
  const rich = {
    ...news,
    items: [
      { ...news.items[0], relevance: 'ISSUER_CODE_MATCH' },
      { ...news.items[1], relevance: 'SEARCH_QUERY_MATCH_ONLY' },
    ],
    sources: [
      { symbol, search_provider: 'CNINFO', status: 'OBSERVED', reason_code: null },
      { symbol, search_provider: 'EASTMONEY_MEDIA', status: 'UNAVAILABLE', reason_code: 'NEWS_SEARCH_TIME_LIMIT' },
      { symbol, search_provider: 'SEARXNG', status: 'NOT_CONFIGURED', reason_code: null },
    ],
  };
  const display = publicNewsDisplay(rich, symbol);
  assert.match(display.markup, /data-news-group="announcements"[\s\S]*官方公告（1 条）[\s\S]*发行人代码匹配/);
  assert.match(display.markup, /data-news-group="media"[\s\S]*媒体与公开报道（1 条）[\s\S]*仅搜索词命中/);
  assert.match(display.status, /东方财富：不可用（等待超时）/);
  assert.match(display.markup, /来源缺项：.*东方财富：不可用（等待超时）/);
  const multiMarkup = homeObservationsMarkup({
    accountId: 'fixture',
    symbols: ['002023.SZ', '601899.SH', '603992.SH', '600519.SH'],
    symbol: '002023.SZ',
  });
  assert.match(multiMarkup, /data-observation-news-all[^>]*>刷新全部自选（4 只）/);
  const unverifiedReport = {
    account_id: 'current', review_id: 'review-2', date: '2026-12-03', status: 'PARTIAL',
    generated_at: '2026-12-03T16:16:00+08:00',
    sections: { close_research: { clock_basis: 'LOCAL_SYSTEM_CLOCK_UNVERIFIED', clock_trust: 'UNVERIFIED' } },
  };
  assert.match(latestAccountReviewMarkup({ reports: [unverifiedReport] }, 'current'), /本机未验证时间（仅供参考）/);
});

test('mountHomeObservations batch refreshes >3 watchlist symbols in one bounded 1950d27 request and slices per-symbol outcomes', async () => {
  const symbols = ['002023.SZ', '601899.SH', '603992.SH', '600519.SH'];
  const statusEl = { textContent: '' };
  const listEl = { innerHTML: '' };
  const scheduleEl = { textContent: '' };
  const reportEl = { innerHTML: '' };
  const selectEl = {
    value: symbols[0],
    disabled: false,
    options: symbols.map(value => ({ value })),
    handlers: {},
    addEventListener(name, fn) { this.handlers[name] = fn; },
  };
  const newsBtn = { disabled: false, handlers: {}, addEventListener(name, fn) { this.handlers[name] = fn; } };
  const newsAllBtn = { disabled: false, handlers: {}, addEventListener(name, fn) { this.handlers[name] = fn; } };
  const reviewBtn = { disabled: false, handlers: {}, addEventListener(name, fn) { this.handlers[name] = fn; } };
  const host = {
    isConnected: true,
    open: false,
    dataset: { owner: 'acc-1' },
    handlers: {},
    addEventListener(name, fn) { this.handlers[name] = fn; },
    querySelector(sel) {
      return ({
        '[data-observation-symbol]': selectEl,
        '[data-observation-news]': newsBtn,
        '[data-observation-news-all]': newsAllBtn,
        '[data-observation-review]': reviewBtn,
        '[data-observation-news-status]': statusEl,
        '[data-observation-news-list]': listEl,
        '[data-observation-schedule]': scheduleEl,
        '[data-observation-report]': reportEl,
      })[sel] || null;
    },
  };
  const root = { querySelector: sel => sel === '[data-home-observations]' ? host : null };
  const originalWindow = globalThis.window;
  const originalFetch = globalThis.fetch;
  globalThis.window = { __AQN_TOKEN: 'csrf-news' };
  const batches = [];
  globalThis.fetch = async (_url, init = {}) => {
    const body = JSON.parse(init.body);
    batches.push(body.symbols);
    return {
      ok: true,
      status: 200,
      json: async () => ({
        schema_id: 'AQN-PUBLIC-STOCK-NEWS/1',
        symbols: body.symbols,
        status: 'PARTIAL',
        items: body.symbols.filter(s => s !== '603992.SH').map(sym => ({
          symbol: sym, kind: 'OFFICIAL_ANNOUNCEMENT', title: `${sym} 公告`,
          publication_date: '2026-12-03', source_url: `https://cninfo.com.cn/${sym}`, relevance: 'ISSUER_CODE_MATCH',
        })),
        sources: body.symbols.flatMap(sym => sym === '603992.SH'
          ? [{ symbol: sym, search_provider: 'CNINFO', status: 'UNAVAILABLE', reason_code: 'NEWS_SEARCH_TIME_LIMIT' }]
          : [{ symbol: sym, search_provider: 'CNINFO', status: 'OBSERVED', reason_code: null }]),
        model_input_authorized: false,
        execution_authorized: false,
      }),
    };
  };
  try {
    mountHomeObservations(root, { accountId: 'acc-1', epoch: 1 }, () => true);
    await newsAllBtn.handlers.click();
    assert.deepEqual(batches, [symbols], 'all 4 symbols are sent in one bounded request matching 1950d27');
    assert.match(statusEl.textContent, /全部自选（4 只）刷新完成：完整 3、部分 0、未取回 1/);
    assert.match(listEl.innerHTML, /002023\.SZ 公告/);
    // Switching to the timed-out stock shows its specific reason without wiping others
    selectEl.value = '603992.SH';
    selectEl.handlers.change();
    assert.match(statusEl.textContent, /等待超时/);
    // Switching to the 4th stock (>3!) shows its cached announcement immediately
    selectEl.value = '600519.SH';
    selectEl.handlers.change();
    assert.match(listEl.innerHTML, /600519\.SH 公告/);
    assert.throws(() => publicNewsBatchDisplay({ schema_id: 'AQN-PUBLIC-STOCK-NEWS/1', symbols: ['002023.SZ'], status: 'OBSERVED', items: [], sources: [], model_input_authorized: false, execution_authorized: false }, ['600519.SH']), /NEWS_RECEIPT_UNAVAILABLE/);
  } finally {
    if (originalWindow === undefined) delete globalThis.window;
    else globalThis.window = originalWindow;
    if (originalFetch === undefined) delete globalThis.fetch;
    else globalThis.fetch = originalFetch;
  }
});
