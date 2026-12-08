import test from 'node:test';
import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';

class Events {
  listeners = new Map();
  addEventListener(type, fn, options) { const list = this.listeners.get(type) || []; list.push({ fn, once: options?.once }); this.listeners.set(type, list); }
  removeEventListener(type, fn) { this.listeners.set(type, (this.listeners.get(type) || []).filter(x => x.fn !== fn)); }
  fire(type, event = {}) { for (const row of [...(this.listeners.get(type) || [])]) { if (row.once) this.removeEventListener(type, row.fn); row.fn({ preventDefault() {}, stopPropagation() {}, ...event }); } }
  count(type) { return (this.listeners.get(type) || []).length; }
}
const win = new Events();
win.location = { hash: '#/home' };
win.__AQN_TOKEN = '';
globalThis.window = win;
globalThis.crypto ??= webcrypto;
globalThis.sessionStorage = { values: new Map(), getItem(k) { return this.values.get(k) ?? null; }, setItem(k,v) { this.values.set(k,String(v)); }, removeItem(k) { this.values.delete(k); } };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.document = { activeElement: null, getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {}, removeEventListener() {} };
const data = account => ({ stage:'ENGINEERING_VALIDATION', user_paper_uat:'NOT_READY', broker_enabled:false, live_enabled:false,
  snapshots:[],results:[],resource_gaps:[],recovery_errors:[],readiness:null,validation:null,scheduler:null,
  runtime:{ledger_capability:true,ledger:{account_id:account,account_type:'PAPER_CASH',version:1,cash:'1000.00',available_cash:'1000.00',initial_cash:'1000.00',lots:[],orders:{}}},
  application:{status:'READY',mode:'PAPER',broker_capability:false,live_capability:false},
  account_setup:{status:'INITIALIZED',account:{account_id:account,initial_cash:'1000.00'}},
  strategy_workspace:{messages:[]}, account_configuration:{status:'CONFIGURED',configuration:{digest:'cfg',symbols:[]}} });
let state = data('float-A');
const requests = [];
const pending = [];
let notifyNextRequest;
const response = body => ({ok:true,status:200,json:async()=>body});
globalThis.fetch = async (url, init = {}) => {
  if (url === '/api/workbench') return response(state);
  if (url === '/api/workbench/account_review_list') return response({reports:[],next_cursor:null});
  if (url === '/api/workbench/strategy_summary_list') return response({summaries:[],next_cursor:null});
  if (url === '/api/workbench/home_chat') {
    requests.push({ body:JSON.parse(init.body), signal:init.signal });
    notifyNextRequest?.();
    notifyNextRequest = undefined;
    return await new Promise(resolve => pending.push(reply => resolve(response({reply,action_proposal:null,blockers:[]}))));
  }
  throw Error('unexpected endpoint: '+url);
};
const { refresh, getState } = await import('../src/aq_next/static/js/terminal/store.js');
const { renderHomeConversationPanel, initHomeRuntimePolicies, homeConversationActions, stopHomeRuntimePolicies } = await import('../src/aq_next/static/js/views/home.js');
const root = new Events();
root.isConnected = true;
root.contains = () => true;
root.querySelectorAll = () => [];
const node = (id, attr = {}) => ({ id, ...attr, setAttribute(k,v) { this[k]=v; }, focus() { document.activeElement=this; }, setSelectionRange(a,b) { this.selectionStart=a;this.selectionEnd=b; } });
const launcher = node('launcher'); const drawer = node('drawer'); const heading = node('home-conversation-title');
const scroll = node('scroll', {scrollTop:0,scrollHeight:1000,matches:s=>s==='[data-home-chat-scroll]'});
const input = node('home-chat-message', {value:'',disabled:false,matches:s=>s==='[data-home-chat-input="message"]',closest:s=>s==='[data-home-conversation]'?host:null,getAttribute:()=>null});
const host = { contains:()=>true, get outerHTML(){return this.html||'';},set outerHTML(html){this.html=html;drawer.hidden=/id="home-conversation-drawer"[^>]* hidden/.test(html);launcher.hidden=/data-home-float="open"[^>]* hidden/.test(html);} };
root.querySelector = s => ({'[data-home-conversation]':host,'#home-conversation-drawer':drawer,'[data-home-float="open"]':launcher,'#home-conversation-title':heading,'[data-home-chat-scroll]':scroll,'#home-chat-message':input}[s] || null);
function click(action) { const trigger={getAttribute:()=>action,closest:s=>s==='[data-home-float]'?trigger:null};root.fire('click',{target:trigger}); }
function type(text) { input.value=text;root.fire('input',{target:input}); }
async function settle() { for(let i=0;i<8;i++) await new Promise(setImmediate); }
async function mount() { host.outerHTML=renderHomeConversationPanel(getState());await initHomeRuntimePolicies({root,document}); }
await refresh(); await mount();

test('inline Home discussion is visible by default and retains draft and reading position', async()=>{
  assert.equal(drawer.hidden,false);
  assert.equal(launcher.hidden,true);
  assert.match(host.outerHTML,/home-conversation-inline/);
  type('未发送的账户 A 草稿');scroll.scrollTop=170;root.fire('scroll',{target:scroll});
  root.fire('keydown',{target:input,key:'Escape'});assert.equal(drawer.hidden,true);assert.equal(document.activeElement,launcher);
  await mount();assert.match(host.outerHTML,/未发送的账户 A 草稿/);assert.equal(scroll.scrollTop,170);
  click('open');click('latest');assert.equal(scroll.scrollTop,1000);assert.equal(requests.length,0);
});
test('Enter sends, Shift+Enter keeps editing, and cancelling wait retries the exact request',async()=>{
  type('解释原研究');root.fire('keydown',{target:input,key:'Enter'});await settle();
  assert.equal(requests.length,1);assert.match(host.outerHTML,/等待回复/);
  root.fire('keydown',{target:input,key:'Enter',shiftKey:true});
  root.fire('keydown',{target:input,key:'Enter',isComposing:true});await settle();assert.equal(requests.length,1);
  const original = requests[0];
  homeConversationActions['cancel-wait'](root);
  await settle();
  assert.equal(original.signal.aborted,true);
  assert.match(host.outerHTML,/已停止本地等待/);
  pending.shift()('取消后迟到的回复不可显示');
  const retry = homeConversationActions['send-message'](root);
  await settle();assert.equal(requests.length,2);
  assert.deepEqual(requests[1].body,original.body);
  pending.shift()('原接口返回的回复 <script>');await settle();await retry;
  assert.match(host.outerHTML,/原接口返回的回复 &lt;script&gt;/);assert.doesNotMatch(host.outerHTML,/<script>/);
});
test('A to B to A isolates expanded state, drafts and late replies immediately',async()=>{
  const before=requests.length;type('A 的新消息');const sending=homeConversationActions['send-message'](root);await settle();assert.equal(requests.length,before+1);
  state=data('float-B');await refresh();assert.doesNotMatch(host.outerHTML,/A 的新消息|原接口返回的回复/);assert.equal(drawer.hidden,false);
  type('B 的草稿');
  state=data('float-A');await refresh();assert.match(host.outerHTML,/A 的新消息/);assert.doesNotMatch(host.outerHTML,/B 的草稿/);
  pending.shift()('迟到的 A 回复不可注入');await sending;assert.doesNotMatch(host.outerHTML,/迟到的 A 回复不可注入/);assert.match(host.outerHTML,/结果尚未确认/);
  state=data('float-B');await refresh();assert.match(host.outerHTML,/B 的草稿/);assert.equal(drawer.hidden,false);
});
test('navigation unbinds handlers and preserves unknown original request without automatic replay',{timeout:3000},async()=>{
  type('离页之前的消息');const sending=homeConversationActions['send-message'](root);await settle();const request=requests.at(-1);const count=requests.length;
  const mountedHashHandlers=win.count('hashchange');
  win.location.hash='#/strategy';win.fire('hashchange');assert.equal(root.count('click'),0);assert.equal(root.count('keydown'),0);assert.equal(win.count('hashchange'),mountedHashHandlers-1);assert.equal(request.signal.aborted,true);
  pending.shift()('离页后迟到');await sending;
  win.location.hash='#/home';await mount();await settle();assert.equal(root.count('click'),1);assert.match(host.outerHTML,/离开首页中断了等待/);assert.doesNotMatch(host.outerHTML,/离页后迟到/);assert.equal(requests.length,count);
  const retryPosted=new Promise(resolve=>{notifyNextRequest=resolve;});
  const retry=homeConversationActions['send-message'](root);await retryPosted;
  assert.equal(requests.length,count+1);assert.deepEqual(requests.at(-1).body,request.body);
  pending.shift()('原请求确认回复');await retry;
});
test('repeated mount has one handler and cached-page restore remounts without submitting',async()=>{
  await mount();await mount();assert.equal(root.count('click'),1);const count=requests.length;
  win.fire('pagehide',{persisted:true});assert.equal(root.count('click'),0);
  win.fire('pageshow',{persisted:true});await settle();assert.equal(root.count('click'),1);assert.equal(requests.length,count);
  stopHomeRuntimePolicies();assert.equal(root.count('click'),0);assert.equal(win.count('pagehide'),0);
});
test('saved team references show actual role records and Home embeds the paper-feedback mode',async()=>{
  const roleIds=['market_analyst','fundamental_analyst','news_announcement_analyst','counter_reviewer','synthesizer'];
  const reference={schema:'AQN-HOME-TEAM-RESEARCH-REFERENCES/1',status:'SAVED_RESEARCH',reason_code:null,
    account_id:'float-B',run_id:'TEAMRUN2-home-ui',research_time:'2026-11-16T15:30:00+08:00',
    data_origin:'CONTROLLED_TEST_SOURCE',current_strategy_match:true,
    roles:roleIds.map(role_id=>({role_id,status:'COMPLETED',completed_at:'2026-11-16T15:30:00+08:00',
      evidence_refs:[`TEAM_EVIDENCE:${role_id}`],limitations:[`${role_id} 数据限制`]})),
    limitations:['源数据只覆盖受控样本']};
  state={...state,strategy_workspace:{...state.strategy_workspace,messages:[{
    sender_type:'AGENT',content:'基于最近已保存研究的受控回复。',
    evidence:{home_conversation:{response:{reply:'基于最近已保存研究的受控回复。',action_proposal:null,
      blockers:[],team_research_references:reference}}},
  }]}};
  await refresh();
  let html=renderHomeConversationPanel(getState());
  assert.match(html,/本条助手回复没有启动五角色推理（0 次）/);
  assert.match(html,/已保存角色记录 5\/5，其中 5\/5 为已完成/);
  assert.match(html,/datetime="2026-11-16T15:30:00\+08:00"/);
  assert.match(html,/TEAM_EVIDENCE:market_analyst/);
  assert.match(html,/源数据只覆盖受控样本/);
  assert.doesNotMatch(html,/binding_hash|team_binding_hash/);

  await homeConversationActions['open-paper-feedback'](root);
  html=host.outerHTML;
  assert.match(html,/调整研究方向与策略/);
  assert.match(html,/提交时会重新核验账户与证据/);
  assert.match(html,/先确认创建候选，再查看变更差异/);
  assert.doesNotMatch(html,/原 owner/);
  assert.match(html,/读取已保存复盘与总结/);
  assert.match(html,/本人确认所选证据/);
  assert.match(html,/生成待本人审阅的候选/);
  assert.doesNotMatch(html,/开始本批回测/);
});
