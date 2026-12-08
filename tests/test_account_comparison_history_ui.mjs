import assert from 'node:assert/strict';
import {test} from 'node:test';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
import {webcrypto} from 'node:crypto';
const source=readFileSync('src/aq_next/static/js/pages/accounts.js','utf8');
const html=readFileSync('src/aq_next/static/accounts.html','utf8');
const storageKey='aqn-account-comparison-pending-v1';
const flush=()=>new Promise(resolve=>setImmediate(resolve));
const clone=value=>JSON.parse(JSON.stringify(value));
const account=(letter)=>({account_id:'paper-account-'+letter.repeat(32),profile_name:'profile-'+letter.repeat(32),name:'账户 '+letter,initial_cash:'100000.00',status:'ACTIVE'});
const response=(command,extra={})=>({schema:'AQN-ACCOUNT-COMPARISON-CHAT/1',command_key:command.command_key,account_ids:command.account_ids,outcome_status:'completed',reply:'比较原回答 <script>只按文字显示</script>',limitations:['读取时间不一致','离线账户数据缺失'],execution_authority:false,...extra});
const allText=el=>[el.textContent,...el.children.map(allText)].join(' ');
const descendants=el=>[el,...el.children.flatMap(descendants)];
function page(storage=new Map()) {
  class Element {
    constructor(tag='') {this.tag=tag;this.value='';this.checked=false;this.disabled=false;this.hidden=false;this.textContent='';this.children=[];this.listeners={};}
    appendChild(child) {this.children.push(child);return child;}
    replaceChildren(...children) {this.children=children;}
    addEventListener(name,fn) {this.listeners[name]=fn;}
    setAttribute() {}
    fire(name,event={}) {return this.listeners[name]?.({preventDefault(){},...event});}
    click() {if(!this.disabled)return this.fire('click');}
  }
  const elements=new Map([...html.matchAll(/id="([^"]+)"/g)].map(match=>[match[1],new Element()]));
  const get=id=>elements.get(id);const c=name=>get('accounts-comparison-chat-'+name);
  let uuid=0;const events={};
  const p={get,c,storage,accounts:[account('a'),account('b'),account('c')],calls:[],chats:[],storageFails:false,events,failDirectory:false,current:{status:'MANAGED',account:account('a')},history:[],currentReads:0};
  p.h=name=>get('accounts-comparison-history-'+name);
  p.choose=(index,checked=true)=>{const choice=get('accounts-comparison-list').children[index].children[0].children[0];choice.checked=checked;choice.fire('change');};
  p.draft=message=>{c('message').value=message;c('message').fire('input');};
  p.submit=()=>c('form').fire('submit');
  p.pending=()=>JSON.parse(storage.get(storageKey)||'[]');
  p.retry=()=>descendants(c('pending')).find(el=>el.tag==='button')?.click();
  p.refresh=async()=>{get('accounts-refresh').click();await flush();};
  vm.runInNewContext(source,{
    document:{getElementById:get,createElement:tag=>new Element(tag)},
    sessionStorage:{getItem:key=>storage.get(key)??null,setItem:(key,value)=>{if(p.storageFails)throw new Error('blocked');storage.set(key,value);},removeItem:key=>storage.delete(key)},
    window:{__AQN_TOKEN:'CONTROLLED',confirm:()=>true,addEventListener:(name,fn)=>events[name]=fn},
    crypto:{randomUUID:()=>`controlled-${++uuid}`,subtle:webcrypto.subtle},TextEncoder,URL,AbortController,setTimeout,clearTimeout,
    fetch:async(path,options={})=>{
      const body=options.body?JSON.parse(options.body):undefined;p.calls.push({path,body,options});
      if(path==='/api/accounts') {
        if(p.failDirectory)throw new Error('Failed to fetch');
        return {ok:true,json:async()=>({accounts:clone(p.accounts),comparison:{schema:'AQN-ACCOUNT-COMPARISON/1',rows:p.accounts.map(a=>({account_id:a.account_id,host_status:'OFFLINE',identity_verified:true,values:{net_asset_estimate:'ORIGINAL_VALUE'},field_reasons:{}}))}})};
      }
      if(path==='/api/accounts/current') {p.currentReads+=1;if(p.failCurrent)throw new Error('IDENTITY_UNAVAILABLE');return {ok:true,json:async()=>clone(p.current)};}
      if(path==='/api/workbench/account_comparison_chat_history')return new Promise((resolve,reject)=>p.history.push({body,options,resolve:dto=>resolve({ok:true,json:async()=>dto}),reject}));
      if(path==='/api/accounts/comparison-chat')return new Promise((resolve,reject)=>p.chats.push({command:body,options,resolve:dto=>resolve({ok:true,json:async()=>dto}),reject}));
      if(path==='/api/accounts/status')return {ok:true,json:async()=>({account_id:body.account_id,status:'OFFLINE'})};
      if(path==='/api/accounts/create')return {ok:true,json:async()=>({account:{...account('d'),name:body.name,initial_cash:body.initial_cash}})};
      throw new Error('UNEXPECTED_'+path);
    },
  });
  return p;
}

const item=(sequence=9,extra={})=>({sequence,command_ref:'COMPARE-'+'a'.repeat(64),question:'原问题 <img src=x onerror=alert(1)>',
  account_ids:[account('b').account_id,account('a').account_id],created_at:'2026-10-31T04:00:00+00:00',status:'completed',recorded_status:'COMPLETED',
  answer:{reply:'原回答 <script>不执行</script>',limitations:['各账户时点不同']},reason:null,...extra});
const historyDto=(extra={})=>({schema:'AQN-ACCOUNT-COMPARISON-HISTORY/1',account_id:account('a').account_id,
  items:[item()],next_cursor:null,read_only:true,execution_authority:false,status:'AVAILABLE',reason:null,
  scope:'BOUNDED_SAVED_COMPARISON_TURNS',history_complete:false,scanned_count:1,scan_limit:200,through_sequence:10,messages_through_sequence:20,...extra});
async function start(p,next=false){const done=p.h(next?'next':'load').click();await flush();return {done,request:p.history.at(-1)};}

test('history is explicit read only, safely renders original strings and can rediscover after reload',async()=>{
  const storage=new Map(),p=page(storage);await flush();assert.equal(p.history.length,0);assert.equal(p.currentReads,0);
  const {done,request}=await start(p);assert.deepEqual(request.body,{limit:20});assert.equal(p.currentReads,1);
  await p.h('load').click();assert.equal(p.history.length,1);
  request.resolve(historyDto());await done;assert.equal(p.currentReads,2);
  assert.match(allText(p.h('items')),/<script>不执行<\/script>/);assert.match(allText(p.h('items')),/原问题 <img/);
  assert.match(allText(p.h('items')),/各账户时点不同/);assert.equal(descendants(p.h('items')).some(e=>e.tag==='script'||e.tag==='img'),false);
  assert.equal(p.chats.length,0);assert.equal(storage.size,0);assert.equal(p.calls.some(c=>c.path.includes('/open')||c.path.includes('/order')),false);
  const reloaded=page(storage);await flush();assert.equal(reloaded.history.length,0);const again=await start(reloaded);again.request.resolve(historyDto());await again.done;
  assert.match(allText(reloaded.h('items')),/原回答/);
});

test('empty scanned page retains cursor, fixed-cut next page and expired cursor require manual rediscovery',async()=>{
  const p=page();await flush();const first=await start(p);first.request.resolve(historyDto({items:[],scanned_count:200,next_cursor:'opaque-1'}));await first.done;
  assert.equal(p.h('next').disabled,false);assert.match(allText(p.h('items')),/不代表没有历史/);
  const next=await start(p,true);assert.deepEqual(next.request.body,{limit:20,cursor:'opaque-1'});
  next.request.resolve(historyDto({items:[item(5)],next_cursor:'opaque-2'}));await next.done;
  assert.match(allText(p.h('items')),/记录 5/);
  const expired=await start(p,true);expired.request.reject(new Error('ACCOUNT_COMPARISON_HISTORY_CURSOR_INVALID'));await expired.done;
  assert.equal(p.h('next').disabled,true);assert.equal(allText(p.h('items')),'');assert.match(p.h('status').textContent,/CURSOR_INVALID/);
  assert.equal(p.history.length,3);const restart=await start(p);assert.deepEqual(restart.request.body,{limit:20});restart.request.resolve(historyDto());await restart.done;
});

test('pending failed blocked and unverified records retain original reasons without inventing an answer',async()=>{
  const p=page();await flush();const reading=await start(p);
  const values=[['pending','RUNNING'],['failed','FAILED'],['blocked','NOT_READY'],['unverified',null]];
  reading.request.resolve(historyDto({scanned_count:4,items:values.map(([status,recorded_status],i)=>item(9-i,{status,recorded_status,answer:null,
    reason:'ORIGINAL_REASON_'+i,...(status==='unverified'?{question:null,account_ids:null,created_at:null,command_ref:null}:{})}))}));await reading.done;
  const text=allText(p.h('items'));for(const expected of ['原记录仍在处理','原记录失败','原记录被阻止','原记录无法核验','原问题无法核验','ORIGINAL_REASON_3'])assert.ok(text.includes(expected));
  assert.equal(p.chats.length,0);assert.equal(descendants(p.h('items')).some(e=>e.tag==='button'),false);
});

test('unknown host identity prevents POST and missing original store shows original unavailable reason',async()=>{
  for(const current of [{status:'UNBOUND',account:null},{status:'LEGACY',account:null},{status:'MANAGED',account:{...account('a'),profile_name:null}}]) {
    const p=page();await flush();p.current=current;const reading=await start(p);await reading.done;
    assert.equal(p.history.length,0);assert.match(p.h('status').textContent,/IDENTITY_UNKNOWN/);
  }
  const p=page();await flush();const reading=await start(p);reading.request.resolve(historyDto({status:'UNAVAILABLE',reason:'ACCOUNT_COMPARISON_HISTORY_STORE_MISSING',items:[],scanned_count:0,through_sequence:null,messages_through_sequence:null}));await reading.done;
  assert.match(p.h('status').textContent,/STORE_MISSING/);assert.equal(p.h('next').disabled,true);
});

test('A to B to A events discard late reply and its finally cannot unlock the new request',async()=>{
  const p=page();await flush();const old=await start(p);
  for(const letter of ['b','a']) {p.current={status:'MANAGED',account:account(letter)};p.events['aqn:workbench']({detail:{state:{account_setup:{account:account(letter)}}}});}
  assert.equal(old.request.options.signal.aborted,true);assert.equal(allText(p.h('items')),'');
  const newer=await start(p);old.request.resolve(historyDto());await old.done;
  assert.equal(allText(p.h('items')),'');assert.equal(p.h('load').disabled,true);
  newer.request.resolve(historyDto({items:[item(7,{question:'新范围问答'})]}));await newer.done;
  assert.match(allText(p.h('items')),/新范围问答/);assert.equal(p.h('load').disabled,false);
});

test('post-response host change and malformed owner/cut/status/authority never display history',async()=>{
  const p=page();await flush();const reading=await start(p);p.current={status:'MANAGED',account:account('b')};reading.request.resolve(historyDto());await reading.done;
  assert.equal(allText(p.h('items')),'');assert.match(p.h('status').textContent,/IDENTITY_CHANGED/);
  for(const mutate of [d=>d.account_id=account('b').account_id,d=>d.execution_authority=true,d=>d.read_only=false,d=>d.history_complete=true,
    d=>d.items[0].status='success',d=>d.items[0].answer=null,d=>d.items.push(clone(d.items[0])),d=>d.items[0].recorded_status='completed']) {
    const x=page();await flush();const call=await start(x),dto=historyDto();mutate(dto);call.request.resolve(dto);await call.done;
    assert.equal(allText(x.h('items')),'');assert.match(x.h('status').textContent,/UNVERIFIED/);
  }
  const x=page();await flush();const first=await start(x);first.request.resolve(historyDto({next_cursor:'next'}));await first.done;
  const next=await start(x,true);next.request.resolve(historyDto({through_sequence:11,items:[item(7)]}));await next.done;
  assert.equal(allText(x.h('items')),'');assert.match(x.h('status').textContent,/UNVERIFIED/);
});

test('refresh navigation focus and connection loss invalidate requests without touching unknown questions',async()=>{
  for(const invalidate of [p=>p.refresh(),p=>{p.events.pagehide();p.events.pageshow();},p=>p.events.focus(),p=>p.events.offline()]) {
    const p=page();await flush();p.choose(0);p.choose(1);p.draft('未确认的原问题');const sending=p.submit();p.chats[0].reject(new Error('Failed to fetch'));await sending;
    const pending=clone(p.pending()),reading=await start(p);await invalidate(p);reading.request.reject(new Error('OLD_ERROR'));await reading.done;
    assert.equal(allText(p.h('items')),'');assert.equal(p.h('status').textContent.includes('OLD_ERROR'),false);assert.deepEqual(p.pending(),pending);
    assert.equal(p.history.length,1);assert.equal(p.chats.length,1);
  }
});

