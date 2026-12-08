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
  const p={get,c,storage,accounts:[account('a'),account('b'),account('c')],calls:[],chats:[],storageFails:false,events,failDirectory:false};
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
      if(path==='/api/accounts/comparison-chat')return new Promise((resolve,reject)=>p.chats.push({command:body,options,resolve:dto=>resolve({ok:true,json:async()=>dto}),reject}));
      if(path==='/api/accounts/status')return {ok:true,json:async()=>({account_id:body.account_id,status:'OFFLINE'})};
      if(path==='/api/accounts/create')return {ok:true,json:async()=>({account:{...account('d'),name:body.name,initial_cash:body.initial_cash}})};
      throw new Error('UNEXPECTED_'+path);
    },
  });
  return p;
}

async function ready(){const p=page();await flush();p.choose(1);p.choose(0);p.draft('比较这两个账户的数据缺口。');return p;}

test('explicit ordered account selection calls only comparison endpoint and renders original answer safely',async()=>{
  const p=await ready();assert.equal(p.chats.length,0);const pending=p.submit();await p.submit();assert.equal(p.chats.length,1);
  const c=p.chats[0];assert.deepEqual(c.command.account_ids,[account('b').account_id,account('a').account_id]);assert.equal(c.command.message,'比较这两个账户的数据缺口。');
  assert.deepEqual(Object.keys(c.command).sort(),['account_ids','command_key','message']);assert.equal(p.pending().length,1);
  c.resolve(response(c.command));await pending;assert.equal(p.pending().length,0);assert.match(allText(p.c('result')),/比较原回答 <script>/);
  assert.match(allText(p.c('result')),/读取时间不一致/);assert.match(p.c('status').textContent,/已收到比较回答/);
  assert.equal(p.calls.some(c=>c.path==='/api/accounts/open'),false);assert.equal(p.calls.some(c=>c.path.includes('order')),false);
});

test('requires 2–8 registered accounts and at most 2000 Unicode characters',async()=>{
  const p=page();await flush();p.draft('问题');p.choose(0);await p.submit();assert.equal(p.chats.length,0);
  p.accounts=Array.from('abcdef012',account);await p.refresh();for(let i=1;i<9;i++)p.choose(i);
  await p.submit();assert.equal(p.chats.length,0);assert.equal(p.c('send').disabled,true);
  p.get('accounts-comparison-chat-clear').click();p.choose(0);p.choose(1);p.draft('😀'.repeat(2001));await p.submit();assert.equal(p.chats.length,0);
  p.draft('😀'.repeat(2000));const sent=p.submit();assert.equal(p.chats.length,1);p.chats[0].resolve(response(p.chats[0].command));await sent;
  assert.match(allText(p.get('accounts-comparison-list')),/ORIGINAL_VALUE/,'clearing checkboxes preserves original comparison fields');
});

test('unknown request keeps original key/question/order across edits, new question, and reload',async()=>{
  const p=await ready();const first=p.submit();p.chats[0].reject(new Error('Failed to fetch'));await first;const original=p.chats[0].command;
  p.draft('另一个问题');p.choose(2);const newer=p.submit();p.chats[1].reject(new Error('Failed to fetch'));await newer;
  assert.equal(p.pending().length,2);assert.notEqual(p.pending()[0].command.command_key,p.pending()[1].command.command_key);
  const reload=page(p.storage);await flush();assert.equal(reload.chats.length,0);assert.equal(reload.pending().length,2);
  const retry=reload.retry();assert.deepEqual(reload.chats[0].command,original);reload.chats[0].resolve(response(original));await retry;
  assert.equal(reload.pending().length,1);assert.equal(reload.pending()[0].command.message,'另一个问题');
});

test('pending is not completion and explicit retry keeps identity; failed/blocked reflect original state',async()=>{
  const p=await ready();const sent=p.submit(),cmd=p.chats[0].command;p.chats[0].resolve(response(cmd,{outcome_status:'pending',reply:''}));await sent;
  assert.equal(p.pending().length,1);assert.match(p.c('status').textContent,/仍在处理，尚未完成/);
  const retried=p.retry();assert.deepEqual(p.chats[1].command,cmd);p.chats[1].resolve(response(cmd,{outcome_status:'blocked',reply:'',limitations:['当前模型未就绪']}));await retried;
  assert.equal(p.pending().length,0);assert.match(allText(p.c('result')),/当前模型未就绪/);assert.match(p.c('status').textContent,/被阻止/);
  p.draft('新的独立比较');const failed=p.submit();p.chats[2].resolve(response(p.chats[2].command,{outcome_status:'failed',reply:''}));await failed;
  assert.match(p.c('status').textContent,/请求失败/);
});

test('wrong key/order/schema/authority or unknown outcome preserves unknown reference',async()=>{
  for(const mutate of [d=>d.command_key='foreign',d=>d.account_ids.reverse(),d=>d.schema='OTHER',d=>d.execution_authority=true,d=>d.outcome_status='success',d=>d.reply='',d=>d.limitations=[null]]) {
    const p=await ready(),sent=p.submit(),dto=response(clone(p.chats[0].command));mutate(dto);p.chats[0].resolve(dto);await sent;
    assert.equal(p.pending().length,1);assert.equal(allText(p.c('result')),'');assert.match(p.c('status').textContent,/尚未确认/);
  }
});

test('directory refresh invalidates old response; changed profile binding never replays original request',async()=>{
  const p=await ready(),sent=p.submit(),original=p.chats[0].command;
  await p.refresh();assert.equal(p.chats[0].options.signal.aborted,true);p.chats[0].resolve(response(original));await sent;
  assert.equal(allText(p.c('result')),'');assert.equal(p.pending().length,1);
  p.accounts[0].profile_name='profile-'+'f'.repeat(32);await p.refresh();assert.equal(descendants(p.c('pending')).find(el=>el.tag==='button').disabled,true);
  await p.retry();assert.equal(p.chats.length,1);assert.match(allText(p.c('pending')),/资料绑定当前无法确认/);
});

test('editing while in flight rejects old reply and does not unlock a new request',async()=>{
  const p=await ready(),old=p.submit();p.draft('修改后的新问题');const current=p.submit();
  assert.equal(p.chats.length,2);p.chats[0].resolve(response(p.chats[0].command));await old;
  assert.equal(allText(p.c('result')),'');assert.equal(p.c('send').disabled,true);assert.equal(p.pending().length,2);
  p.chats[1].resolve(response(p.chats[1].command));await current;assert.equal(p.pending().length,1);assert.match(allText(p.c('result')),/修改后的新问题/);
});

test('navigation and unavailable directory suppress replies, no auto replay on return',async()=>{
  const p=await ready(),sent=p.submit();p.events.pagehide();p.chats[0].resolve(response(p.chats[0].command));await sent;
  assert.equal(allText(p.c('result')),'');p.events.pageshow();assert.equal(p.c('send').disabled,true);assert.equal(p.chats.length,1);
  p.failDirectory=true;await p.refresh();assert.equal(p.c('send').disabled,true);await p.retry();assert.equal(p.chats.length,1);
});

test('blocked browser storage keeps memory identity, corrupt references are not overwritten, creation stays available',async()=>{
  const p=await ready();p.storageFails=true;const sent=p.submit();p.chats[0].reject(new Error('Failed to fetch'));await sent;
  assert.match(allText(p.c('pending')),/仅在当前页面内存中/);const original=p.chats[0].command;
  const retry=p.retry();assert.deepEqual(p.chats[1].command,original);p.chats[1].resolve(response(original));await retry;
  const storage=new Map([[storageKey,'broken']]),q=page(storage);await flush();q.choose(0);q.choose(1);q.draft('问题');await q.submit();
  assert.equal(q.chats.length,0);assert.equal(q.storage.get(storageKey),'broken');assert.match(allText(q.c('pending')),/无法读取/);
  q.get('account-name').value='新的模拟账户';q.get('account-cash').value='100000';await q.get('account-create-form').fire('submit');
  assert.equal(q.calls.filter(call=>call.path==='/api/accounts/create').length,1);assert.equal(q.storage.get(storageKey),'broken');
});
