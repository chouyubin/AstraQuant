import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
// Controlled HTTP responses exercise real home actions, API and command retry handling.
globalThis.crypto ??= { randomUUID };
const storage = new Map();
globalThis.sessionStorage = { getItem: k => storage.get(k) ?? null, setItem: (k,v) => storage.set(k,v), removeItem: k => storage.delete(k) };
let confirmed = false;
let confirmations = 0;
let paperUserUatCardMarkup = '';
const paperUserUatCard = {
  get outerHTML() { return paperUserUatCardMarkup; },
  set outerHTML(value) { paperUserUatCardMarkup = value; },
  querySelector(selector) {
    if (selector.startsWith('[data-task-outcome=')) return { value: 'COMPLETED' };
    if (selector.startsWith('[data-task-note=')) return { value: '' };
    return null;
  },
};
globalThis.window = { __AQN_TOKEN:'test-csrf', location: { hash: '#/home' }, addEventListener() {}, scrollTo() {},
  confirm(message) { confirmations++; assert.match(message, /本人解除/); return confirmed; } };
const documentListeners = new Map();
globalThis.document = { getElementById: id => id === 'paper-user-uat-card' ? paperUserUatCard : null,
  querySelectorAll: () => [], addEventListener(type, fn) { documentListeners.set(type, fn); } };
const requests = [];
let failNext = false;
let workbenchResponse = {
  stage:'ENGINEERING_VALIDATION', status:'NOT_READY', user_paper_uat:'NOT_READY',
  broker_enabled:false, live_enabled:false, snapshots:[], results:[],
  resource_gaps:[], recovery_errors:[], readiness:null, runtime:null,
  application:null, scheduler:null, validation:null,
  account_setup:{status:'INITIALIZED',can_initialize:false,account:{account_id:'account-A',initial_cash:'100000.00'}},
  account_configuration:{status:'CONFIGURED',configuration:{digest:'a'.repeat(64)}},
  account_assembly:{status:'ASSEMBLED'}, profile:{profile_id:'profile-A'},
};
let deferUatOptions = false;
const deferredUatOptions = [];
let deferUatReadRecords = false;
const deferredUatReadRecords = [];
globalThis.fetch = async (url, init = {}) => {
  if (init.method === 'POST') {
    requests.push({ url, body: JSON.parse(init.body) });
    if (failNext) { failNext = false; throw new Error('connection lost after submission'); }
  }
  if (String(url).endsWith('user_uat_evidence_options') && deferUatOptions) {
    return new Promise(resolve => deferredUatOptions.push(body => resolve({
      ok:true,status:200,json:async()=>body,
    })));
  }
  if (String(url).endsWith('user_uat_read_records') && deferUatReadRecords) {
    return new Promise(resolve => deferredUatReadRecords.push(body => resolve({
      ok:true,status:200,json:async()=>body,
    })));
  }
  return { ok: true, status: 200, json: async () => {
    if (url === '/api/workbench') return workbenchResponse;
    if (url.endsWith('user_uat_candidate_inspect')) return {
      schema:'AQN-PAPER-USER-UAT-CANDIDATE-INSPECTION/1', status:'IDENTITY_VERIFIED_ONLY',
      candidate_fingerprint_sha256:'a'.repeat(64), installation_instance_fingerprint_sha256:'b'.repeat(64),
      current_context:'BOUND', blockers:[], technical_acceptance:'NOT_ESTABLISHED',
    };
    if (url.endsWith('user_uat_evidence_options')) return {
      schema:'AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS/1', task_id:'VIEW_ORDERS', status:'READY',
      options:[{selection_token:'selection-token-123456789012',source_ref:'ledger-snapshot:4',label:'当前订单版本 4'}], blockers:[],
    };
    if (url.endsWith('user_uat_confirm_task')) return {
      schema:'AQN-PAPER-USER-UAT-TASK-CONFIRMATION/1', status:'USER_REPORTED', task_id:'VIEW_ORDERS',
      attempt_id:'attempt-1', assessment:'USER_REPORTED_ONLY',
    };
    if (url.endsWith('user_uat_read_records')) return {
      schema:'AQN-PAPER-USER-UAT-READ-RESPONSE/1', assessment:'USER_REPORTED_ONLY',
      current:{task_confirmations:[],final_acceptances:[]},history:{task_confirmations:[],final_acceptances:[]},
      technical_acceptance:'NOT_ESTABLISHED',
      natural_day_observation:{
        schema:'AQN-PAPER-NATURAL-DAY-OBSERVATION/1', status:'INCOMPLETE',
        identity_context_sha256:'f'.repeat(64),
        candidate:{candidate_fingerprint_sha256:'e'.repeat(64),installation_instance_fingerprint_sha256:'d'.repeat(64)},
        calendar_source:{cache_sha256:'c'.repeat(64)},
        complete_natural_trading_days:3, required_natural_trading_days:5,
        reasons:[], observation_days:[{
          trading_day:'2026-11-16', status:'INCOMPLETE',
          reasons:['DAY_END_MISSING_OR_DUPLICATED'],
        }],
      },
      readiness:{
        schema:'AQN-PAPER-USER-UAT-READINESS/1', status:'BLOCKED',
        technical_acceptance:'NOT_ESTABLISHED', eligible_days:'NOT_ESTABLISHED',
        blockers:[
          'SAME_CANDIDATE_TECHNICAL_ACCEPTANCE_NOT_ESTABLISHED',
          'NATURAL_DAY_OBSERVATION_NOT_ESTABLISHED',
          'DAY_END_MISSING_OR_DUPLICATED',
          'FORMAL_FIVE_DAY_ACCEPTANCE_WINDOW_NOT_ESTABLISHED',
        ],
      },
    };
    if (url.endsWith('user_uat_final_acceptance')) return {
      schema:'AQN-PAPER-USER-UAT-FINAL-RESPONSE/1', status:'BLOCKED', records_written:false,
      blockers:['SAME_CANDIDATE_TECHNICAL_ACCEPTANCE_NOT_ESTABLISHED','FIVE_COMPLETE_NATURAL_TRADING_DAYS_NOT_ESTABLISHED'],
    };
    return { status: 'ACCEPTED' };
  } };
};
const { homeActions, handlePaperUserUatClick } = await import('../src/aq_next/static/js/views/home.js');
const { refresh } = await import('../src/aq_next/static/js/terminal/store.js');
await homeActions['release-emergency-stop']();
assert.equal(requests.length, 0, 'cancel must not send a release');
confirmed = true;
await homeActions['release-emergency-stop']();
assert.equal(confirmations, 2);
assert.equal(requests[0].url, '/api/workbench/release_emergency_stop');
assert.deepEqual(Object.keys(requests[0].body), ['command_key']);
assert.equal(requests.length, 1, 'release must not automatically send resume or start');
failNext = true;
await assert.rejects(homeActions['emergency-stop'](), /connection lost/);
await homeActions['emergency-stop']();
assert.equal(requests[1].url, '/api/workbench/emergency_stop');
assert.deepEqual(requests[1], requests[2], 'uncertain emergency submission retries exactly the same command');
assert.match(requests[2].body.reason, /用户/);
await homeActions['emergency-stop']();
assert.notEqual(requests[3].body.command_key, requests[2].body.command_key, 'a completed stop must not consume the next stop intent');

assert.equal(typeof documentListeners.get('click'), 'function', 'the UAT card listens for deliberate clicks');
const clickUat = async (action, taskId = null, optionIndex = null) => {
  const attrs = {
    'data-paper-user-uat':action,
    'data-task-id':taskId,
    'data-option-index':optionIndex === null ? null : String(optionIndex),
  };
  const trigger = {getAttribute:name => attrs[name] ?? null};
  return handlePaperUserUatClick({target:{closest:selector => selector === '[data-paper-user-uat]' ? trigger : null},preventDefault(){}});
};
const idleUatReads = requests.filter(item => item.url.endsWith('user_uat_read_records')).length;
await refresh();
assert.equal(requests.filter(item => item.url.endsWith('user_uat_read_records')).length, idleUatReads,
  'ordinary Workbench refresh must not read Session observations');
const beforeUat = requests.length;
await clickUat('inspect');
assert.equal(requests[beforeUat].url, '/api/workbench/user_uat_candidate_inspect');
assert.deepEqual(requests[beforeUat].body, {schema:'AQN-PAPER-USER-UAT-CANDIDATE-INSPECT-REQUEST/1'});
await clickUat('options', 'VIEW_ORDERS');
assert.deepEqual(requests[beforeUat + 1].body, {
  schema:'AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS-REQUEST/1', task_id:'VIEW_ORDERS',
});
await clickUat('select', 'VIEW_ORDERS', 0);
await clickUat('confirm', 'VIEW_ORDERS');
assert.deepEqual(requests[beforeUat + 2].body, {
  schema:'AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1', task_id:'VIEW_ORDERS',
  outcome:'COMPLETED', user_note:'', evidence_token:'selection-token-123456789012',
});
assert.equal(requests[beforeUat + 3].url, '/api/workbench/user_uat_read_records');
await clickUat('final');
assert.deepEqual(requests.at(-1).body, {schema:'AQN-PAPER-USER-UAT-READ-REQUEST/1'});
assert.equal(requests.at(-1).url, '/api/workbench/user_uat_read_records');
assert.equal(requests.some(item => item.url.endsWith('user_uat_final_acceptance')), false,
  'checking readiness must never submit a final ACCEPT request');
assert.match(paperUserUatCardMarkup, /已记录完整观察日：3\/5/);
assert.match(paperUserUatCardMarkup, /2026-11-16/);
assert.match(paperUserUatCardMarkup, /缺少唯一的交易日结束边界/);
assert.match(paperUserUatCardMarkup, /正式五日计入：尚未建立/);
assert.match(paperUserUatCardMarkup, /当前版本的技术验收尚未完成/);
assert.doesNotMatch(paperUserUatCardMarkup, /f{64}|e{64}|d{64}|c{64}/,
  'candidate, identity and calendar hashes stay out of the rendered UAT card');

deferUatOptions = true;
const staleOptionsRequest = clickUat('options', 'VIEW_ORDERS');
await new Promise(resolve => setTimeout(resolve, 0));
assert.equal(deferredUatOptions.length, 1);
workbenchResponse = {
  ...workbenchResponse,
  account_setup:{status:'INITIALIZED',can_initialize:false,account:{account_id:'account-B',initial_cash:'100000.00'}},
  account_configuration:{status:'CONFIGURED',configuration:{digest:'b'.repeat(64)}},
  profile:{profile_id:'profile-B'},
};
await refresh();
const currentOptionsRequest = clickUat('options', 'VIEW_ORDERS');
await new Promise(resolve => setTimeout(resolve, 0));
assert.equal(deferredUatOptions.length, 2);
deferredUatOptions[0]({options:[{
  selection_token:'stale-selection-token-123456',source_ref:'ledger-snapshot:old',label:'旧账户记录',
}]});
await staleOptionsRequest;
assert.equal(await clickUat('select', 'VIEW_ORDERS', 0), false,
  'the stale response must not clear the new request busy state or repopulate old evidence');
deferredUatOptions[1]({options:[{
  selection_token:'current-selection-token-123456',source_ref:'ledger-snapshot:new',label:'当前账户记录',
}]});
await currentOptionsRequest;
assert.equal(await clickUat('select', 'VIEW_ORDERS', 0), true);
deferUatReadRecords = true;
const staleConfirmReadback = clickUat('confirm', 'VIEW_ORDERS');
await new Promise(resolve => setTimeout(resolve, 0));
assert.equal(deferredUatReadRecords.length, 1,
  'confirmation proceeds to the follow-up record read while still in the original scope');
workbenchResponse = {
  ...workbenchResponse,
  account_setup:{status:'INITIALIZED',can_initialize:false,account:{account_id:'account-C',initial_cash:'100000.00'}},
  account_configuration:{status:'CONFIGURED',configuration:{digest:'c'.repeat(64)}},
  profile:{profile_id:'profile-C'},
};
await refresh();
const newestOptionsRequest = clickUat('options', 'VIEW_ORDERS');
await new Promise(resolve => setTimeout(resolve, 0));
assert.equal(deferredUatOptions.length, 3);
deferredUatReadRecords[0]({
  schema:'AQN-PAPER-USER-UAT-READ-RESPONSE/1',assessment:'USER_REPORTED_ONLY',
  current:{task_confirmations:[{task_id:'VIEW_ORDERS',outcome:'COMPLETED',user_note:'STALE_ACCOUNT_MARKER'}],final_acceptances:[]},
  history:{task_confirmations:[],final_acceptances:[]},
});
await staleConfirmReadback;
assert.doesNotMatch(paperUserUatCardMarkup, /STALE_ACCOUNT_MARKER/,
  'a delayed old-account record read cannot repopulate the current card');
assert.match(paperUserUatCardMarkup, /data-paper-user-uat="options"[^>]*disabled/,
  'an old finally block cannot clear the new account request busy state');
assert.equal(await clickUat('select', 'VIEW_ORDERS', 0), false);
deferUatReadRecords = false;
deferredUatOptions[2]({options:[{
  selection_token:'newest-selection-token-123456',source_ref:'ledger-snapshot:newest',label:'最新账户记录',
}]});
await newestOptionsRequest;
assert.equal(await clickUat('select', 'VIEW_ORDERS', 0), true);
await clickUat('confirm', 'VIEW_ORDERS');
assert.equal(requests.at(-2).url, '/api/workbench/user_uat_confirm_task');
assert.equal(requests.at(-2).body.evidence_token, 'newest-selection-token-123456',
  'only the response belonging to the current account scope can be selected and confirmed');
assert.doesNotMatch(paperUserUatCardMarkup, /STALE_ACCOUNT_MARKER/);
assert.equal(requests.some(item => Object.keys(item.body).some(key => /account|candidate|identity|digest|receipt|attempt/i.test(key))), false,
  'browser requests never self-report owner identities or receipt references');
console.log('Emergency UI actions: cancellation, explicit release, no auto-resume, stable retry passed (CONTROLLED).');
