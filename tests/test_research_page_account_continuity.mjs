import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import {test} from 'node:test';
const source=fs.readFileSync(new URL('../src/aq_next/static/js/pages/research.js',import.meta.url),'utf8').replace(/^import .*$/gm,'');
class Element {
  constructor(tag='div'){this.tag=tag;this.value='';this.textContent='';this.children=[];this.events={};this.style={};this.dataset={};this.disabled=false;this.checked=false;}
  append(...items){this.children.push(...items);} prepend(...items){this.children.unshift(...items);}
  replaceChildren(...items){this.children=items;this.textContent='';}
  addEventListener(name,fn){(this.events[name]??=[]).push(fn);}setAttribute(){}focus(){}
  async fire(name){for(const fn of this.events[name]||[])await fn({preventDefault(){}});}
}
const walk=node=>[node,...node.children.flatMap(child=>child instanceof Element?walk(child):[])];
function state(account='a',digest='d'.repeat(64)){
  return {account_setup:{account:{account_id:account}},account_configuration:{configuration:{digest}},
    runtime:{},snapshots:[{id:`snapshot-${account}`,research_eligible:true,instruments:[{instrument_id:`symbol-${account}`}]}],
    strategy_workspace:{messages:[],channels:[{id:'room',name:'总聊天室'}],agents:[],chat_capability:{status:'READY'},
      strategy:{current:{title:`title-${account}`,content:`draft-${account}`,version:1},versions:[]}}};
}
function harness(storage=new Map(),realCommands=false){
  const elements=new Map(),calls=[],notices=[],completions=[],observers=[];let current=null,error=null,refreshCallback,keys=0,refreshes=0;
  const el=id=>{if(!elements.has(id))elements.set(id,new Element());return elements.get(id);};
  const context={console,document:{getElementById:el,createElement:tag=>new Element(tag),createTextNode:text=>({textContent:text}),
    querySelector:()=>el('main'),querySelectorAll:selector=>selector==='input[name="symbols"]:checked'?walk(el('symbol-options')).filter(node=>node.name==='symbols'&&node.checked):[]},
    sessionStorage:{getItem:key=>storage.get(key)||null,setItem:(key,value)=>storage.set(key,value),removeItem:key=>storage.delete(key)},
    getWorkbench:()=>current,store:{get:key=>key==='workbenchError'?error:current,subscribe:fn=>observers.push(fn)},
    onWorkbenchRefresh:fn=>refreshCallback=fn,newCommandKey:()=>`key-${++keys}`,retryCommandKey:()=>`command-${++keys}`,
    completeCommandIntent:(...args)=>completions.push(args),settleChatIntent:(intent,body,response)=>['COMPLETED','FAILED','NOT_READY'].includes(response.status),
    canSubmitResearch:s=>Boolean(s?.runtime),isProductionPaper:()=>false,isSyntheticSession:()=>false,escapeHtml:String,
    notice:(...args)=>notices.push(args),renderResearchTeam(){},describeConfidence:()=>'',archiveActions:{},mountArchiveView(){},
    setResearchArchiveAccountId(){},failedResearchReference:()=>null,hasFailedResearchOutcome:()=>false,
    renderResearchFollowup:()=>'',renderAllMarketResearchOutcome:()=>'',
    window:{confirm:()=>true,aqnRefreshWorkbench:async()=>{refreshes++;publish(current,error);return current;}},
  };
  if(realCommands){
    const commands={sessionStorage:context.sessionStorage,crypto:{randomUUID:()=>`uuid-${storage.size}-${++keys}`}};
    vm.createContext(commands);
    const commandSource=fs.readFileSync(new URL('../src/aq_next/static/js/terminal/command.js',import.meta.url),'utf8').replace(/^export /gm,'');
    vm.runInContext(commandSource,commands);
    for(const name of ['retryCommandKey','completeCommandIntent','settleChatIntent'])context[name]=commands[name];
  }
  for(const [kind,name] of [['chat','strategyChat'],['save','saveStrategy'],['research','research']]) context[name]=(...args)=>new Promise((resolve,reject)=>calls.push({kind,args,resolve,reject}));
  vm.createContext(context);vm.runInContext(source,context);
  function publish(next,failure=null){current=next;error=failure;for(const listener of observers)listener({workbench:next,workbenchError:failure});refreshCallback(next,failure);}
  const prepare=async kind=>{
    if(kind==='chat'){el('strategy-chat-input').value='original-question';await el('strategy-chat-input').fire('input');}
    if(kind==='save'){el('strategy-draft').value='original-draft';await el('strategy-draft').fire('input');}
    if(kind==='research'){el('research-snapshot').value=`snapshot-${current.account_setup.account.account_id}`;await el('research-snapshot').fire('change');
      walk(el('symbol-options')).find(node=>node.name==='symbols').checked=true;await el('symbol-options').fire('change');}
  };
  const fire=kind=>el({chat:'strategy-chat-form',save:'strategy-save',research:'research-form'}[kind]).fire(kind==='save'?'click':'submit');
  const button=kind=>el({chat:'strategy-chat-send',save:'strategy-save',research:'research-submit'}[kind]);
  return {el,calls,notices,completions,storage,publish,prepare,fire,button,context,refreshes:()=>refreshes,
    pending:kind=>vm.runInContext(`accountDraft(pageAccountId).pending.${kind}`,context),workspace:()=>vm.runInContext('workspace',context)};
}
function response(call){
  if(call.kind==='chat')return {status:'COMPLETED',messages:[{message_id:'old',content:'old-answer'}]};
  if(call.kind==='save')return {status:'SAVED',strategy:{...call.args[0],version:call.args[0].baseVersion+1}};
  return {status:'COMPLETED'};
}
for(const kind of ['chat','save','research'])for(const scope of ['account','configuration'])for(const outcome of ['success','error'])
test(`${kind}: ${scope} A-B-A late ${outcome} cannot touch current request`,async()=>{
  const h=harness();h.publish(state());await h.prepare(kind);const old=h.fire(kind);assert.equal(h.calls.length,1);
  h.publish(scope==='account'?state('b'):state('a','e'.repeat(64)));h.publish(state());
  const retry=h.fire(kind);assert.equal(h.calls.length,2);
  assert.deepEqual(JSON.parse(JSON.stringify(h.calls[1].args)),JSON.parse(JSON.stringify(h.calls[0].args)),'explicit retry uses exact original body/key');
  const baseline=h.notices.length;
  if(outcome==='success')h.calls[0].resolve(response(h.calls[0]));else h.calls[0].reject(new Error('old failure'));
  await old;assert.equal(h.notices.length,baseline);assert.equal(h.button(kind).disabled,true);assert.ok(h.pending(kind));
  assert.equal(h.refreshes(),0);assert.deepEqual(h.workspace().messages,[]);
  h.calls[1].resolve(response(h.calls[1]));await retry;assert.equal(h.pending(kind),undefined);
});
test('unavailable state hides workspace and preserves each account draft and CAS basis',async()=>{
  const h=harness();h.publish(state());await h.prepare('save');h.el('strategy-chat-input').value='unsent-a';
  await h.el('strategy-chat-input').fire('input');h.publish(state('b'));
  assert.equal(h.el('strategy-draft').value,'draft-b');assert.equal(h.el('strategy-chat-input').value,'');
  h.el('strategy-draft').value='unsent-b';await h.el('strategy-draft').fire('input');
  h.publish(null,new Error('state unavailable'));assert.equal(h.workspace(),null);assert.equal(h.el('strategy-draft').value,'');
  for(const kind of ['save','chat','research'])assert.equal(h.button(kind).disabled,true);
  await h.fire('save');assert.equal(h.calls.length,0);
  h.publish(state());assert.equal(h.el('strategy-draft').value,'original-draft');assert.equal(h.el('strategy-chat-input').value,'unsent-a');
  h.publish(state('b'));assert.equal(h.el('strategy-draft').value,'unsent-b');
});
test('unknown save survives reload, refuses changed config and retries frozen original despite edits',async()=>{
  const h=harness();h.publish(state());await h.prepare('save');const saving=h.fire('save');h.calls[0].reject(new Error('lost response'));await saving;
  const next=harness(h.storage);next.publish(state('a','e'.repeat(64)));await next.fire('save');assert.equal(next.calls.length,0);
  next.publish(state());next.el('strategy-draft').value='later-local-edit';await next.el('strategy-draft').fire('input');
  const retry=next.fire('save');assert.deepEqual(JSON.parse(JSON.stringify(next.calls[0].args)),JSON.parse(JSON.stringify(h.calls[0].args)));
  next.calls[0].resolve(response(next.calls[0]));await retry;
  assert.equal(next.el('strategy-draft').value,'later-local-edit');assert.match(next.el('strategy-status').textContent,/当前编辑尚未保存/);
});
test('RUNNING chat preserves original request; only explicit retry and known outcome settle it',async()=>{
  const h=harness();h.publish(state());await h.prepare('chat');const first=h.fire('chat');h.calls[0].resolve({status:'RUNNING',messages:[]});await first;
  assert.ok(h.pending('chat'));h.el('strategy-chat-input').value='new-unsent-question';
  const retry=h.fire('chat');assert.deepEqual(h.calls[1].args,h.calls[0].args);h.calls[1].resolve(response(h.calls[1]));await retry;
  assert.equal(h.el('strategy-chat-input').value,'new-unsent-question');assert.equal(h.calls.length,2);
});
test('save owner conflict unlocks editing; malformed success does not complete unknown command',async()=>{
  const h=harness();h.publish(state());await h.prepare('save');const first=h.fire('save');
  h.calls[0].reject(Object.assign(new Error('STRATEGY_VERSION_CONFLICT'),{code:'STRATEGY_VERSION_CONFLICT',status:422}));await first;
  assert.equal(h.pending('save'),undefined);assert.match(h.el('strategy-status').textContent,/原保存被拒绝/);
  const second=h.fire('save');h.calls[1].resolve({status:'SAVED',strategy:{version:2}});await second;assert.ok(h.pending('save'));
});
test('same-scope workbench polling retains checked symbols and cannot enable pending research',async()=>{
  const h=harness();h.publish(state());await h.prepare('research');const request=h.fire('research');
  h.publish(state());assert.equal(h.button('research').disabled,true);assert.equal(walk(h.el('symbol-options')).filter(node=>node.checked).length,1);
  h.calls[0].resolve({status:'COMPLETED'});await request;
});
test('missing same-account workspace invalidates a pending chat and hides old text until explicit refresh',async()=>{
  const h=harness();h.publish(state());await h.prepare('chat');const request=h.fire('chat');
  h.publish({...state(),strategy_workspace:null});
  assert.equal(h.el('strategy-chat-messages').hidden,true);assert.equal(h.el('strategy-draft').hidden,true);
  assert.equal(h.button('chat').disabled,true);
  h.calls[0].resolve(response(h.calls[0]));await request;assert.equal(h.notices.length,0);assert.equal(h.completions.length,0);
  h.publish(state());assert.equal(h.el('strategy-chat-input').value,'original-question');assert.ok(h.pending('chat'));
  assert.equal(h.el('strategy-draft').hidden,false);
});
test('malformed saved pending identity cannot create a new request on reload',async()=>{
  const storage=new Map([['aqn:research-page:pending:a',JSON.stringify({account_id:'b',pending:{}})]]);
  const h=harness(storage);h.publish(state());await h.prepare('chat');await h.fire('chat');
  assert.equal(h.calls.length,0);assert.ok(h.pending('chat').invalid);
});
test('legacy unknown reference requires explicit local acknowledgement, preserves original, never replays it',async()=>{
  const old=JSON.stringify({mode:'retry',key:'unscoped-old-key',fingerprint:'unscoped-fingerprint'});
  const storage=new Map([['aqn:pending-command:strategy-chat',old]]),h=harness(storage);
  h.publish(state());await h.prepare('chat');await h.fire('chat');assert.equal(h.calls.length,0);
  assert.equal(h.button('chat').disabled,true);
  const recovery=walk(h.el('main')).find(item=>item.id==='research-legacy-request-recovery');
  await recovery.children.find(item=>item.tag==='button').fire('click');
  assert.equal(h.calls.length,0);assert.equal(h.button('chat').disabled,false);
  assert.equal(storage.get('aqn:pending-command:strategy-chat'),old);
  assert.equal(JSON.parse(storage.get('aqn:research-page:legacy-review:a')).references[0].reference,old);
  const fresh=h.fire('chat');assert.notEqual(h.calls[0].args[2],'unscoped-old-key');h.calls[0].resolve(response(h.calls[0]));await fresh;
  h.publish(state('b'));assert.equal(h.button('chat').disabled,true,'local acknowledgement does not attribute old request to another account');
});
test('unknown research retry ignores later form edits and still checks original snapshot eligibility',async()=>{
  const h=harness();h.publish(state());await h.prepare('research');const sent=h.fire('research');
  h.calls[0].reject(new Error('response lost'));await sent;
  h.el('research-snapshot').value='';await h.el('research-snapshot').fire('change');h.el('research-task').value='new-unsent-task';
  assert.equal(h.button('research').disabled,false);
  const retry=h.fire('research');assert.deepEqual(JSON.parse(JSON.stringify(h.calls[1].args)),JSON.parse(JSON.stringify(h.calls[0].args)));
  h.calls[1].reject(new Error('still unknown'));await retry;
  const blocked=state();blocked.snapshots[0].research_eligible=false;h.publish(blocked);
  await h.fire('research');assert.equal(h.calls.length,2);assert.equal(h.button('research').disabled,true);
});
test('confirmed restored chat retires only its exact original command so a later explicit same question is new',async()=>{
  const h=harness(new Map(),true);h.publish(state());await h.prepare('chat');const sent=h.fire('chat');
  h.calls[0].reject(new Error('response lost'));await sent;
  const restored=harness(h.storage,true);restored.publish(state());await restored.prepare('chat');const retry=restored.fire('chat');
  assert.equal(restored.calls[0].args[2],h.calls[0].args[2]);restored.calls[0].resolve(response(restored.calls[0]));await retry;
  await restored.prepare('chat');const next=restored.fire('chat');assert.notEqual(restored.calls[1].args[2],restored.calls[0].args[2]);
  restored.calls[1].resolve(response(restored.calls[1]));await next;
});
