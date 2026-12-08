import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

// Exercise the actual changed lifecycle functions in both existing UI entries.
// Protocol validation/HTTP and owner-dialog rendering remain controlled doubles;
// these checks do not submit orders or exercise real accounts.
const deferred=()=>{let resolve,reject;const promise=new Promise((a,b)=>{resolve=a;reject=b;});return {promise,resolve,reject};};
const tick=()=>new Promise(setImmediate);
function harness(kind){
 let state={ledger:{account_id:'A',version:1},account_setup:{account:{account_id:'A'}}};
 const previews=[],confirms=[],lookups=[],notices=[],completed=[],refreshes=[],drafts=new Map();let counter=0,dialog=null;
 const gates={preview:null,confirm:null,owner:null};let closed=0;
 const ticket={textContent:'A private pending terms',getAttribute:()=> 'A'};
 const context={console,Map,Set,WeakSet,Error,document:{getElementById:id=>{if(!drafts.has(id))drafts.set(id,{value:''});return drafts.get(id);},querySelector:()=>dialog,querySelectorAll:()=>[ticket]},
  getState:()=>state,getWorkbench:()=>state,visibleLedger:s=>s?.ledger,
  createManualOrderPreviewRequest:(ledger,operation,terms)=>({account_id:ledger.account_id,expected_ledger_version:ledger.version,operation,...terms}),
  createManualOrderConfirmRequest:(preview,command_key)=>({expected_account_id:preview.account_id,expected_ledger_version:preview.ledger_version,command_key,preview_id:preview.preview_id}),
  previewManualOrder:async request=>{previews.push(request);if(gates.preview)return gates.preview.promise;return {status:'PREVIEW_READY',preview_id:'p'+previews.length,account_id:request.account_id,ledger_version:request.expected_ledger_version,operation:request.operation};},
  confirmManualOrderPreview:async request=>{confirms.push(request);if(gates.confirm)return gates.confirm.promise;return {status:'ACCEPTED',operation_receipt:{order_id:'order',state:'ACCEPTED'}};},
  readRetainedManualConfirmations:()=>({status:'AVAILABLE',records:[]}),readPendingManualConfirmation:()=>null,rememberPendingManualConfirmation:()=>({persistence:'MEMORY_ONLY'}),forgetPendingManualConfirmation(){},
  readManualOrderConfirmation:async request=>{lookups.push(request);return {status:'RESOLVED',result:{status:'ACCEPTED',operation_receipt:{order_id:'original',state:'ACCEPTED'}}};},
  validateManualOrderConfirmationLookup:x=>x,
  validateManualOrderPreview:x=>x,validateManualOrderConfirm:x=>x,
  requestManualOrderPreviewConfirmation:()=>{if(!gates.owner)return Promise.resolve(true);dialog={close(){closed++;gates.owner.resolve(false);dialog=null;}};return gates.owner.promise;},
  retryCommandKey:()=>`command-${++counter}`,newCommandKey:()=>`command-${++counter}`,
  completeCommandIntent:(...args)=>completed.push(args),notice:(...args)=>notices.push(args),refresh:async()=>{refreshes.push(state?.ledger?.account_id);return state;},
  MANUAL_ORDER_UNKNOWN_MESSAGE:'UNKNOWN_CONFIRM',};
 const path=kind==='ledger'?'src/aq_next/static/js/views/ledger.js':'src/aq_next/static/js/pages/simulation.js';
 let source=fs.readFileSync(path,'utf8');source=source.slice(0,source.indexOf(kind==='ledger'?'function statusPill(':'function normalizeMoneyInput('));
 source=source.replace(/^import[\s\S]*?;\r?\n/gm,'').replace(/^export /gm,'');
 vm.createContext(context);vm.runInContext(source+'\nthis.ui={previewAndConfirmManualOrder,retryPendingManualConfirm,syncManualOrderAccount,pending:()=>pendingManualConfirm};',context,{filename:path});
 const ui=context.ui;ui.syncManualOrderAccount();
 return {ui,gates,previews,confirms,lookups,notices,completed,refreshes,ticket,drafts,get closed(){return closed;},
  switch(account,version=1){state=account?{ledger:{account_id:account,version},account_setup:{account:{account_id:account}}}:null;ui.syncManualOrderAccount(state);},
  start(){return ui.previewAndConfirmManualOrder('SUBMIT',{instrument_id:'CN.SH.600000',quantity:100},'controlled-order');}};
}

for(const kind of ['ledger','simulation']){
 test(`${kind}: A-B-A before preview return cannot open the stale owner dialog or send confirm`,async()=>{
  const h=harness(kind);h.gates.preview=deferred();const work=h.start();h.switch('B');h.switch('A');
  h.gates.preview.resolve({status:'PREVIEW_READY',preview_id:'old',account_id:'A',ledger_version:1,operation:'SUBMIT'});
  assert.equal(await work,null);assert.equal(h.confirms.length,0);assert.match(h.ticket.textContent,/旧订单确认内容已隐藏/);
 });
 test(`${kind}: account change closes original async owner dialog and A-B-A never submits its approval`,async()=>{
  const h=harness(kind);h.gates.owner=deferred();const work=h.start();await tick();h.switch('B');h.switch('A');
  h.gates.owner.resolve(true);assert.equal(await work,null);assert.equal(h.closed,1);assert.equal(h.confirms.length,0);
 });
 test(`${kind}: changed ledger after owner preview requires a new preview and sends no confirmation`,async()=>{
  const h=harness(kind);h.gates.owner=deferred();const work=h.start();await tick();h.switch('A',2);h.gates.owner.resolve(true);
  await assert.rejects(work,/账本版本已变化/);assert.equal(h.confirms.length,0);
 });
 test(`${kind}: unknown confirmation is private to original account and exact retry cannot create new intent`,async()=>{
  const h=harness(kind);h.gates.confirm=deferred();const work=h.start();await tick();const original=JSON.stringify(h.confirms[0]);
  h.gates.confirm.reject(new Error('transport lost'));await assert.rejects(work,/UNKNOWN_CONFIRM/);assert.ok(h.ui.pending());
  h.switch('B');assert.equal(h.ui.pending(),null);await assert.rejects(h.ui.retryPendingManualConfirm(),/当前账户没有/);assert.equal(h.confirms.length,1);
  h.gates.confirm=null;await h.start();assert.equal(h.confirms[1].expected_account_id,'B');assert.equal(h.ui.pending(),null);
  h.switch('A');assert.ok(h.ui.pending());await h.ui.retryPendingManualConfirm();assert.equal(JSON.stringify(h.lookups[0]),original);assert.equal(h.previews.length,2);assert.equal(h.ui.pending(),null);
 });
 test(`${kind}: sent late receipt stays unresolved for A and cannot clear B pending confirmation`,async()=>{
  const h=harness(kind);const a=deferred();h.gates.confirm=a;const old=h.start();await tick();const original=JSON.stringify(h.confirms[0]);
  h.switch('B');const b=deferred();h.gates.confirm=b;const newer=h.start();await tick();
  a.resolve({status:'ACCEPTED',operation_receipt:{order_id:'A-private',state:'ACCEPTED'}});assert.equal(await old,null);assert.equal(h.notices.length,0);assert.equal(h.ui.pending().accountId,'B');
  b.reject(new Error('lost B'));await assert.rejects(newer,/UNKNOWN_CONFIRM/);h.switch('A');assert.ok(h.ui.pending());
  h.gates.confirm=null;await h.ui.retryPendingManualConfirm();assert.equal(JSON.stringify(h.lookups.at(-1)),original);
  h.switch('B');assert.equal(h.ui.pending().accountId,'B');
 });
 test(`${kind}: repeated preview/confirm actions are serialized and identity loss never resends`,async()=>{
  const h=harness(kind);h.gates.owner=deferred();const work=h.start();await tick();assert.equal(await h.start(),null);assert.equal(h.previews.length,1);
  h.gates.confirm=deferred();h.gates.owner.resolve(true);await tick();assert.equal(await h.ui.retryPendingManualConfirm(),null);assert.equal(h.confirms.length,1);
  h.switch(null);await assert.rejects(h.ui.retryPendingManualConfirm(),/当前账户没有/);h.gates.confirm.resolve({status:'ACCEPTED',operation_receipt:{order_id:'A',state:'ACCEPTED'}});assert.equal(await work,null);
  h.switch('A');assert.ok(h.ui.pending());assert.equal(h.confirms.length,1);
 });
}


test('ledger: ambiguous confirm refreshes its account read model while keeping the original retry identity',async()=>{
 const h=harness('ledger');h.gates.confirm=deferred();const work=h.start();await tick();
 h.gates.confirm.reject(new Error('lost response'));await assert.rejects(work,/UNKNOWN_CONFIRM/);
 assert.deepEqual(h.refreshes,['A']);assert.equal(h.confirms.length,1);assert.ok(h.ui.pending());assert.equal(h.notices.length,0);
});


test('simulation: account switch isolates form drafts without discarding the original account input',()=>{
 const h=harness('simulation');h.drafts.get('manual-symbol').value='600000.SH';h.drafts.get('manual-quantity').value='200';
 h.switch('B');assert.equal(h.drafts.get('manual-symbol').value,'');assert.equal(h.drafts.get('manual-quantity').value,'');
 h.drafts.get('manual-symbol').value='000001.SZ';h.switch('A');assert.equal(h.drafts.get('manual-symbol').value,'600000.SH');assert.equal(h.drafts.get('manual-quantity').value,'200');
 h.switch('B');assert.equal(h.drafts.get('manual-symbol').value,'000001.SZ');assert.equal(h.confirms.length,0);
});
