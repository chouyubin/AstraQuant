// CONTROLLED financial-producer/HTTP/renderer seam, not a native window test.
import assert from 'node:assert/strict';
import test from 'node:test';

const base = process.env.AQN_PORTFOLIO_HTTP_ROOT;
test('original Ledger projection renders one position, paid fees, availability and calendar bars',
  { skip: !base && 'requires the original local HTTP fixture from test_portfolio_terminal.py' }, async () => {
    const nativeFetch = globalThis.fetch;
    const methods = [];
    globalThis.fetch = (url, init = {}) => {
      methods.push(init.method || 'GET');
      return nativeFetch(new URL(url, base), init);
    };
    globalThis.window = { location: { hash: '#/home' }, addEventListener() {}, scrollTo() {} };
    globalThis.document = { getElementById: () => null, querySelectorAll: () => [], addEventListener() {} };
    // This test calls the renderer directly; its deferred host mount would
    // start background polling and supersede later controlled render reads.
    const nativeSetTimeout = globalThis.setTimeout;
    globalThis.setTimeout = (callback, ...args) => String(callback).includes('initHomeRuntimePolicies')
      ? nativeSetTimeout(() => {}, 0)
      : nativeSetTimeout(callback, ...args);
    const { renderHome, selectHomeInterval } = await import('../src/aq_next/static/js/views/home.js');
    await (await fetch('/api/market-data?symbol=600519.SH&interval=1d&limit=120')).json();
    const state = await (await fetch('/api/workbench')).json();
    const rendered = await renderHome(state);
    assert.equal((rendered.match(/data-position-instrument="CN.SH.600519"/g) || []).length, 1);
    assert.match(rendered, /累计费用 10\.00 CNY/);
    assert.doesNotMatch(rendered, /累计费用 109\.00 CNY/);
    const row = rendered.match(/<tr data-position-instrument="CN.SH.600519">([\s\S]*?)<details>/)?.[1];
    assert.ok(row);
    assert.match(row, />100<\/td>/);
    assert.match(row, />60<\/td>/);
    assert.match(row, />40<\/td>/);
    assert.match(row, /1,010\.00/);
    assert.match(row, /1,012\.00/);
    assert.match(rendered, /买入批次（2 笔）/);
    assert.match(rendered, /data-market-interval="1w"/);
    assert.match(rendered, /data-market-interval="1mo"/);
    for (const [phase_id, price_kind, reference_date, event_time] of [
      ['OPEN_AUCTION', 'PREVIOUS_CLOSE', '2026-09-21', '2026-09-21T15:00:00+08:00'],
      ['FIXED_PRICE_MATCH', 'OFFICIAL_CLOSE', '2026-09-22', '2026-09-22T15:00:00+08:00'],
    ]) {
      const verified_at = '2026-09-22T15:07:00+08:00';
      const valid_until = '2026-09-22T15:09:00+08:00';
      const phaseState = {
        ...state,
        portfolio: {
          ...state.portfolio,
          status: 'INDICATIVE',
          positions: state.portfolio.positions.map((position) => ({
            ...position,
            mark: {
              price: '10.12', price_kind, reference_date, event_time,
              verified_at, valid_until, status: 'TRADABLE',
              provider: 'controlled-phase-source', display_only: true,
              execution_evidence: false,
            },
          })),
          valuation_reference: {
            phase_id, price_kind, status: 'CURRENT', reference_dates: [reference_date],
            verified_at, valid_until, provider: 'controlled-phase-source',
          },
        },
      };
      const phaseRendered = await renderHome(phaseState);
      const phaseRow = phaseRendered.match(/<tr data-position-instrument="CN.SH.600519">([\s\S]*?)<details>/)?.[1];
      assert.ok(phaseRow);
      assert.match(phaseRow, new RegExp(price_kind));
      assert.match(phaseRow, new RegExp(event_time.replaceAll('+', '\\+')));
      assert.match(phaseRow, new RegExp(reference_date));
      assert.match(phaseRow, new RegExp(verified_at.replaceAll('+', '\\+')));
      assert.match(phaseRow, new RegExp(valid_until.replaceAll('+', '\\+')));
      assert.match(phaseRow, /TRADABLE/);
      assert.doesNotMatch(phaseRow, /cache_age_seconds|as_of/);
    }
    for (const interval of ['1w', '1mo']) {
      selectHomeInterval(interval);
      const html = await renderHome(state);
      assert.match(html, /由 RAW 日线聚合/);
      assert.match(html, /不承诺完整周期/);
      assert.match(html, /data-chart-bars="1"/);
    }
    const stale = await renderHome({ ...state, portfolio: { ...state.portfolio, ledger_version: -1 } });
    assert.doesNotMatch(stale, /data-position-instrument=/);
    assert.doesNotMatch(stale, /累计费用 10\.00 CNY/);
    assert.match(stale, /当前估值视图未核验/);
    const incomplete = await renderHome({ ...state, portfolio: { ...state.portfolio, paid_fees: { status: 'INCOMPLETE', total: null } } });
    assert.match(incomplete, /已成交费用记录未完整核验/);
    assert.ok(methods.every((method) => method === 'GET'));
    globalThis.fetch = nativeFetch;
  });
