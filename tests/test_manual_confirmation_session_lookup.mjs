import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import {webcrypto} from 'node:crypto';
globalThis.crypto??=webcrypto;globalThis.window={__AQN_TOKEN:''};
const storage=new Map();let denyWrite=false;const accessed=[];
globalThis.sessionStorage={getItem:key=>{accessed.push(key);return storage.get(key)??null;},setItem:(key,value)=>{if(denyWrite)throw Error('storage unavailable');storage.set(key,value);},removeItem:key=>storage.delete(key)};
const api=await import('../src/aq_next/static/js/api.js');let sequence=0;const reads=[];let respond;
globalThis.fetch=async(url,init={})=>{assert.equal(url,'/api/workbench/manual_order_confirmation_read');const request=JSON.parse(init.body);reads.push(request);return respond(request);};
const json=(value,status=200)=>({ok:status<400,status,json:async()=>value});
const lookup=(request,status='UNKNOWN')=>({schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM-LOOKUP/1',status,account_id:request.expected_account_id,command_key:request.command_key,preview_id:request.preview_id,preview_digest:request.preview_digest,expected_ledger_version:request.expected_ledger_version,read_only:true,error_code:status==='UNKNOWN'?'MANUAL_CONFIRMATION_NOT_PROVEN':null,result:status==='UNKNOWN'?null:{schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM/1',status:'ACCEPTED',preview_id:request.preview_id,account_id:request.expected_account_id,ledger_version:request.expected_ledger_version+1,operation:'SUBMIT',operation_receipt:{order_id:'original-order',state:'ACCEPTED'}}});
const storageKey=id=>'aqn:pending-command:manual-confirmation:'+encodeURIComponent(id);
const commands=()=>import('../src/aq_next/static/js/terminal/command.js?session_lookup='+ ++sequence);
async function harness(kind,account='A'){
 const command=await commands();let state={ledger:{account_id:account,version:1},account_setup:{account:{account_id:account}}};
 const confirms=[],notices=[],elements=new Map();
 const context={console,Map,Set,WeakSet,Error,...command,sessionAdvisor:()=>({}),notes:()=>'',window:{confirm:()=>true},
  document:{getElementById:id=>{if(!elements.has(id))elements.set(id,{value:''});return elements.get(id);},querySelector:()=>null,querySelectorAll:()=>[]},
  getState:()=>state,getWorkbench:()=>state,visibleLedger:s=>s?.ledger,isCreditAccount:()=>false,canControlRuntime:()=>false,esc:value=>String(value??''),
  createManualOrderPreviewRequest:(ledger,operation,terms)=>({account_id:ledger.account_id,expected_ledger_version:ledger.version,operation,...terms}),
  createManualOrderConfirmRequest:api.createManualOrderConfirmRequest,
  previewManualOrder:async request=>({status:'PREVIEW_READY',preview_id:'preview-original',preview_digest:'a'.repeat(64),account_id:request.account_id,ledger_version:request.expected_ledger_version,operation:request.operation}),
  confirmManualOrderPreview:async request=>{confirms.push(request);assert.equal(command.readPendingManualConfirmation(account)?.confirm_request.command_key,request.command_key);throw Error('response lost after dispatch');},
  readManualOrderConfirmation:api.readManualOrderConfirmation,validateManualOrderConfirmationLookup:api.validateManualOrderConfirmationLookup,
  validateManualOrderPreview:x=>x,validateManualOrderConfirm:api.validateManualOrderConfirm,
  requestManualOrderPreviewConfirmation:async()=>true,MANUAL_ORDER_UNKNOWN_MESSAGE:api.MANUAL_CONFIRM_LOOKUP_UNKNOWN_MESSAGE,
  notice:(...args)=>notices.push(args),refresh:async()=>state,newCommandKey:()=> 'unused-key'};
 const path=kind==='ledger'?'src/aq_next/static/js/views/ledger.js':'src/aq_next/static/js/pages/simulation.js';const full=fs.readFileSync(path,'utf8');
 let source=full.slice(0,full.indexOf(kind==='ledger'?'function statusPill(':'function normalizeMoneyInput(')).replace(/^import[\s\S]*?;\r?\n/gm,'').replace(/^export /gm,'');
 if(kind==='ledger'){source+='\n'+full.slice(full.indexOf('function directoryConfirmationIdentity('),full.indexOf('export function renderLedger(')).replace(/^export /gm,'');source+='\n'+full.slice(full.indexOf('export const ledgerActions ='),full.indexOf('subscribe(state =>')).replace(/^export /gm,'');}
 vm.createContext(context);vm.runInContext(source+'\nthis.ui={previewAndConfirmManualOrder,retryPendingManualConfirm,syncManualOrderAccount,preserveUnknownAndContinue,queryRetainedManualConfirmation,pending:()=>pendingManualConfirm'+(kind==='ledger'?',ticket:()=>orderTicket(getState()),action:ledgerActions["submit-order"]':'')+'};',context,{filename:path});
 const ui=context.ui;ui.syncManualOrderAccount();
 return {ui,command,confirms,notices,context,start:()=>ui.previewAndConfirmManualOrder('SUBMIT',{instrument_id:'CN.SH.600000',side:'BUY',quantity:100},'controlled-order'),switch(id){state=id?{ledger:{account_id:id,version:1},account_setup:{account:{account_id:id}}}:null;ui.syncManualOrderAccount(state);}};
}
function reset(){storage.clear();accessed.length=0;reads.length=0;denyWrite=false;respond=request=>json(lookup(request));}

for(const kind of ['ledger','simulation']){
 test(`${kind}: reload restores exact identity only, explicit lookup never repeats confirmation`,async()=>{
  reset();const first=await harness(kind);await assert.rejects(first.start(),/原确认结果仍未知/);const original=JSON.parse(JSON.stringify(first.confirms[0]));
  const saved=JSON.parse(storage.get(storageKey('A')));assert.deepEqual(Object.keys(saved).sort(),['account_id','confirm_request','operation','schema']);assert.deepEqual(saved.confirm_request,original);assert.equal(Object.hasOwn(saved,'previewBody'),false);
  const reloaded=await harness(kind);assert.equal(reloaded.ui.pending().restored,true);assert.equal(reads.length,0);assert.equal(reloaded.confirms.length,0);
  if(kind==='ledger'){assert.match(reloaded.ui.ticket(),/查询原确认结果/);assert.match(reloaded.ui.ticket(),/关闭浏览器或重启应用后可能丢失/);assert.doesNotMatch(reloaded.ui.ticket(),/t-order-quantity/);}
  reloaded.switch('B');assert.equal(reloaded.ui.pending(),null);await assert.rejects(reloaded.ui.retryPendingManualConfirm(),/当前账户没有/);assert.equal(reads.length,0);
  reloaded.switch('A');await assert.rejects(reloaded.ui.retryPendingManualConfirm(),/原确认结果仍未知/);assert.deepEqual(reads[0],original);assert.ok(storage.has(storageKey('A')));
  respond=request=>json(lookup(request,'RESOLVED'));const result=await reloaded.ui.retryPendingManualConfirm();assert.equal(result.order_id,'original-order');assert.equal(reloaded.confirms.length,0);assert.equal(storage.has(storageKey('A')),false);
 });
 test(`${kind}: late read-only resolution after A-B-A does not settle the new page scope`,async()=>{
  reset();const first=await harness(kind);await assert.rejects(first.start());const reloaded=await harness(kind);
  let finish;respond=request=>new Promise(resolve=>{finish=()=>resolve(json(lookup(request,'RESOLVED')));});const work=reloaded.ui.retryPendingManualConfirm();await new Promise(setImmediate);
  reloaded.switch('B');reloaded.switch('A');finish();assert.equal(await work,null);assert.ok(reloaded.ui.pending());assert.ok(storage.has(storageKey('A')));assert.equal(reloaded.notices.length,0);assert.equal(reloaded.confirms.length,0);
 });
}

test('incomplete stored identity blocks lookup without guessing and never exposes another account record',async()=>{
 reset();storage.set(storageKey('A'),JSON.stringify({schema:'AQN-MANUAL-CONFIRM-RECOVERY/1',account_id:'A',operation:'SUBMIT',confirm_request:{command_key:'partial'}}));storage.set(storageKey('B'),'private B marker');
 const h=await harness('ledger');assert.equal(h.ui.pending().recoveryInvalid,true);assert.match(h.ui.ticket(),/身份不完整/);await assert.rejects(h.ui.retryPendingManualConfirm(),/身份不完整/);assert.equal(reads.length,0);assert.equal(h.confirms.length,0);assert.equal(accessed.includes(storageKey('B')),false);
});

test('lookup validator binds every original identity field and rejects authority/result contradictions',async()=>{
 const request={schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',command_key:'original',preview_id:'preview',preview_digest:'a'.repeat(64),expected_account_id:'A',expected_ledger_version:1};
 for(const [field,value] of [['account_id','B'],['command_key','other'],['preview_id','other'],['preview_digest','other'],['expected_ledger_version',2],['read_only',false]]){
  const response=lookup(request,'RESOLVED');response[field]=value;assert.throws(()=>api.validateManualOrderConfirmationLookup(response,request,'SUBMIT'),/IDENTITY_UNVERIFIED/);
 }
 const unknown=lookup(request);unknown.result={status:'ACCEPTED'};assert.throws(()=>api.validateManualOrderConfirmationLookup(unknown,request,'SUBMIT'),/IDENTITY_UNVERIFIED/);
 const falseResolved=lookup(request,'RESOLVED');falseResolved.result.status='UNKNOWN';assert.throws(()=>api.validateManualOrderConfirmationLookup(falseResolved,request,'SUBMIT'),/IDENTITY_UNVERIFIED/);
});

test('storage failure is memory-only and closed-session storage loss does not manufacture a recovery identity',async()=>{
 reset();denyWrite=true;const h=await harness('ledger');await assert.rejects(h.start());assert.equal(h.ui.pending().persistence,'MEMORY_ONLY');assert.equal(storage.has(storageKey('A')),false);
 const next=await harness('ledger');assert.equal(next.ui.pending(),null);assert.equal(reads.length,0);
 denyWrite=false;const saved=await harness('ledger');await assert.rejects(saved.start());assert.ok(storage.has(storageKey('A')));storage.clear();const closedSession=await harness('ledger');assert.equal(closedSession.ui.pending(),null);
});

test('closed application lookup retains identity and asks for original open flow without starting or resending',async()=>{
 reset();const first=await harness('ledger');await assert.rejects(first.start());const next=await harness('ledger');respond=()=>json({error_code:'PAPER_APPLICATION_REQUIRED'},409);
 await assert.rejects(next.ui.retryPendingManualConfirm(),/通过原流程打开/);assert.equal(next.confirms.length,0);assert.equal(reads.length,1);assert.ok(storage.has(storageKey('A')));
});

for(const kind of ['ledger','simulation']){
 test(`${kind}: retain UNKNOWN requires owner acknowledgement, keeps multiple exact identities and never resends them`,async()=>{
  reset();const initial=await harness(kind);await assert.rejects(initial.start());const original=JSON.parse(JSON.stringify(initial.confirms[0]));
  const h=await harness(kind);h.context.window.confirm=()=>false;
  assert.equal(h.ui.preserveUnknownAndContinue(),false);assert.ok(h.ui.pending());assert.equal(h.command.readRetainedManualConfirmations('A').records.length,0);
  h.context.window.confirm=()=>true;
  assert.equal(h.ui.preserveUnknownAndContinue(),true);assert.equal(h.ui.pending(),null);assert.equal(reads.length,0);assert.equal(h.confirms.length,0);
  assert.deepEqual(h.command.readRetainedManualConfirmations('A').records[0].confirm_request,original);
  await assert.rejects(h.start());const second=JSON.parse(JSON.stringify(h.confirms[0]));assert.notEqual(second.command_key,original.command_key);
  assert.equal(h.ui.preserveUnknownAndContinue(),true);assert.equal(h.command.readRetainedManualConfirmations('A').records.length,2);
  const reload=await harness(kind);assert.equal(reload.ui.pending(),null);assert.equal(reads.length,0);
  const unknown=await reload.ui.queryRetainedManualConfirmation(original.command_key);assert.equal(unknown.status,'UNKNOWN');assert.equal(reload.command.readRetainedManualConfirmations('A').records.length,2);
  await assert.rejects(reload.start());const active=JSON.parse(JSON.stringify(reload.confirms[0]));assert.notEqual(active.command_key,second.command_key);
  respond=request=>json(lookup(request,'RESOLVED'));await reload.ui.queryRetainedManualConfirmation(original.command_key);
  assert.deepEqual(reload.command.readRetainedManualConfirmations('A').records.map(row=>row.confirm_request.command_key),[second.command_key]);
  assert.equal(reload.ui.pending().confirmRequest.command_key,active.command_key);assert.equal(reload.confirms.length,1);
  reload.switch('B');await assert.rejects(reload.ui.queryRetainedManualConfirmation(second.command_key),/身份不可用/);assert.equal(reads.length,2);
 });
 test(`${kind}: retain dialogue A-B-A and failed durable preservation do not unlock or erase the unknown identity`,async()=>{
  reset();const h=await harness(kind);await assert.rejects(h.start());const original=JSON.parse(JSON.stringify(h.confirms[0]));
  h.context.window.confirm=()=>{h.switch('B');h.switch('A');return true;};assert.equal(h.ui.preserveUnknownAndContinue(),false);assert.ok(h.ui.pending());
  h.context.window.confirm=()=>true;denyWrite=true;assert.throws(()=>h.ui.preserveUnknownAndContinue(),/未解除本页阻塞/);assert.ok(h.ui.pending());assert.equal(reads.length,0);
  assert.deepEqual(JSON.parse(storage.get(storageKey('A'))).confirm_request,original);
 });
}

test('retained lookup A-B-A late response keeps reference and does not consume any active identity',async()=>{
 reset();const h=await harness('ledger');await assert.rejects(h.start());const key=h.confirms[0].command_key;h.ui.preserveUnknownAndContinue();
 let finish;respond=request=>new Promise(resolve=>{finish=()=>resolve(json(lookup(request,'RESOLVED')));});const work=h.ui.queryRetainedManualConfirmation(key);await new Promise(setImmediate);
 h.switch('B');h.switch('A');finish();assert.equal(await work,null);assert.equal(h.command.readRetainedManualConfirmations('A').records.length,1);assert.equal(h.notices.length,0);
});

test('ledger retained renderer keeps unknown references visible, scopes account and states restart limits',async()=>{
 reset();const h=await harness('ledger');await assert.rejects(h.start());const key=h.confirms[0].command_key;h.ui.preserveUnknownAndContinue();
 const markup=h.ui.ticket();assert.match(markup,/已保留的待核对记录/);assert.match(markup,/UNKNOWN/);assert.match(markup,/data-manual-recovery="lookup"/);assert.ok(markup.includes(key));assert.match(markup,/可能已执行或仍在处理/);assert.match(markup,/重启应用可能丢失/);
 h.switch('B');assert.equal(h.ui.ticket().includes(key),false);
});

test('retained identity bound refuses overflow or corrupted collection and keeps current confirmation',async()=>{
 reset();const h=await harness('ledger');await assert.rejects(h.start());const current=JSON.parse(storage.get(storageKey('A')));
 const rows=Array.from({length:32},(_,index)=>({...current,confirm_request:{...current.confirm_request,command_key:`prior-${index}`}}));
 const key='aqn:pending-command:manual-retained:A';storage.set(key,JSON.stringify(rows));
 assert.throws(()=>h.ui.preserveUnknownAndContinue(),/32 条/);assert.ok(h.ui.pending());assert.equal(JSON.parse(storage.get(key)).length,32);assert.equal(reads.length,0);
 storage.set(key,'[invalid');assert.throws(()=>h.ui.preserveUnknownAndContinue(),/无法可靠读取/);assert.ok(h.ui.pending());assert.ok(storage.has(storageKey('A')));
});

test('ledger actual recovery action keeps stale buttons inert and explicit preserve performs only local repaint',async()=>{
 reset();const h=await harness('ledger');await assert.rejects(h.start());const key=h.confirms[0].command_key;
 const ticket={outerHTML:''};const root={querySelectorAll:()=>[ticket]};
 await h.ui.action(root,{getAttribute:name=>name==='data-manual-recovery'?'retain':'older-command'});assert.ok(h.ui.pending());assert.equal(ticket.outerHTML,'');
 await h.ui.action(root,{getAttribute:name=>name==='data-manual-recovery'?'retain':key});assert.equal(h.ui.pending(),null);assert.match(ticket.outerHTML,/已保留的待核对记录/);assert.equal(h.confirms.length,1);assert.equal(reads.length,0);
});
