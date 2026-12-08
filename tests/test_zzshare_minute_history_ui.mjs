import assert from 'node:assert/strict';
import test from 'node:test';
import { readMinuteObservation } from '../src/aq_next/static/js/minute-observation.js';

const request = {provider_id:'ZZSHARE', symbol:'000001.SZ', trade_date:'2026-12-02'};
const identity = {provider_id:request.provider_id, symbol:request.symbol, interval:'1m'};
const first = '202612020931';
const last = '202612021500';

function receipt() {
  return {
    schema_id:'AQN-ZZSHARE-MINUTE-OBSERVATION/1', ...identity,
    read_only:true, paper_data_eligible:false, model_input_authorized:false,
    execution_authority:false, matching_authority:false, cache_status:'STORED_RAW_OBSERVATION',
    observation:{
      ...identity, trade_date:request.trade_date, observation_kind:'POST_CLOSE_OBSERVATION_ONLY',
      bar_count:2, first_source_label:first, last_source_label:last,
      retrieved_at:'2026-12-02T10:51:23+00:00', retrieved_at_beijing:'2026-12-02T18:51:23+08:00',
    },
    source:{...identity, status:'AVAILABLE', source_id:'ZZSHARE_STK_MINS'},
    rows:[last, first].map(trade_time => ({trade_time, open:10, high:11, low:9, close:10, vol:0, amount:null})),
  };
}

test('read-only minute observation preserves labels, receive time, and missing amounts', () => {
  const report = receipt();
  const result = readMinuteObservation(report, request);
  assert.deepEqual(result.rows.map(row => row.trade_time), [first, last]);
  assert.equal(report.rows[0].trade_time, last);
  assert.equal(result.rows[0].vol, 0);
  assert.equal(result.rows[0].amount, null);
  assert.equal(result.observation.retrieved_at_beijing, '2026-12-02T18:51:23+08:00');
});

test('minute observations reject mismatched stock, timing, count or permissions', () => {
  for (const change of [
    report => { report.source.symbol = '600000.SH'; },
    report => { report.observation.retrieved_at_beijing = '2026-12-02T18:51:24+08:00'; },
    report => { report.observation.bar_count += 1; },
    report => { report.rows[0].trade_time = '202612031500'; },
    report => { report.matching_authority = true; },
    report => { report.model_input_authorized = true; },
  ]) {
    const report = receipt();
    change(report);
    assert.throws(() => readMinuteObservation(report, request), /ZZSHARE_MINUTE_OBSERVATION_INVALID/);
  }
});
