import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

globalThis.window={__AQN_TOKEN:''};
const api=await import('../src/aq_next/static/js/api.js');
const requests=[];let respond;
globalThis.fetch=async(url,init)=>{assert.ok(['/api/workbench/manual_order_confirmation_list','/api/workbench/manual_order_confirmation_read'].includes(url),`unexpected mutation ${url}`);const body=JSON.parse(init.body);requests.push({url,body});return respond(url,body);};
const json=(value,status=200)=>({ok:status<400,status,json:async()=>value});
const identity=(account='A',key='original')=>({schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1',command_key:key,preview_id:'preview-'+key,preview_digest:'b'.repeat(64),expected_account_id:account,expected_ledger_version:1});
const row=(sequence=8,operation='SUBMIT')=>({sequence,record_status:'VALID',record_kind:'CONFIRMATION_PLAN',status:'UNKNOWN',error_code:'MANUAL_ORDER_CONFIRMATION_NOT_QUERIED',operation,target_date:'2026-10-31',preview_expires_at:'2026-10-31T10:00:00+08:00',command_key:'original',request:identity(),read_only:true,summary:{instrument_id:operation==='CLOSE_AVAILABLE'?null:'CN.SH.600000',side:null,quantity:null,order_id:null}});
const page=(items=[row()],next_cursor=null)=>({schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1',account_id:'A',session_id:'original-session',read_only:true,order:'SEQUENCE_DESC',through:{sequence:8,digest:'a'.repeat(64)},items,next_cursor,limit:20,scanned_count:items.length,scan_limit:256,coverage_operations:['SUBMIT','CANCEL','REPLACE','CLOSE_AVAILABLE'],include_saved_previews:true,evidence_scope:'PERSISTED_CONFIRMATION_AND_PREVIEW_PLANS_ONLY',undiscoverable_scope:'REQUEST_WITHOUT_PERSISTED_PREVIEW',absence_meaning:'NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION',integrity_scope:'BOUNDED_REVERSE_JOB_CHAIN_NOT_FULL_HISTORY_AUDIT',record_status_meaning:'VALID_IS_LOCATOR_NOT_EXECUTION_PROOF'});
const lookup=(request,resolved=false)=>({schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM-LOOKUP/1',status:resolved?'RESOLVED':'UNKNOWN',account_id:request.expected_account_id,command_key:request.command_key,preview_id:request.preview_id,preview_digest:request.preview_digest,expected_ledger_version:request.expected_ledger_version,read_only:true,error_code:resolved?null:'MANUAL_ORDER_CONFIRMATION_NOT_PROVEN',result:resolved?{schema:'AQN-PAPER-MANUAL-ORDER-CONFIRM/1',status:'ACCEPTED',preview_id:request.preview_id,account_id:request.expected_account_id,ledger_version:2,operation:'SUBMIT',operation_receipt:{order_id:'original-order',state:'ACCEPTED'}}:null});
function harness(kind){
 let state={ledger:{account_id:'A',version:1},account_setup:{account:{account_id:'A'}}};const session=identity('A','session-unresolved');let forgets=0;
 const context={console,Map,Set,WeakSet,Error,document:{getElementById:()=>({value:''}),querySelector:()=>null,querySelectorAll:()=>[]},
  getState:()=>state,getWorkbench:()=>state,visibleLedger:value=>value?.ledger,
  readPendingManualConfirmation:id=>id==='A'?{status:'RECOVERED',operation:'SUBMIT',confirm_request:session,persistence:'BROWSER_SESSION'}:null,
  readRetainedManualConfirmations:()=>({status:'AVAILABLE',records:[]}),forgetPendingManualConfirmation(){forgets++;throw Error('directory must not clear session unknown');},
  createManualConfirmationDirectoryRequest:api.createManualConfirmationDirectoryRequest,readManualConfirmationDirectory:api.readManualConfirmationDirectory,validateManualConfirmationDirectory:api.validateManualConfirmationDirectory,
  readManualOrderConfirmation:api.readManualOrderConfirmation,validateManualOrderConfirmationLookup:api.validateManualOrderConfirmationLookup,
  MANUAL_ORDER_UNKNOWN_MESSAGE:api.MANUAL_CONFIRM_LOOKUP_UNKNOWN_MESSAGE,esc:value=>String(value??'').replaceAll('<','&lt;'),
 };
 const path=kind==='ledger'?'src/aq_next/static/js/views/ledger.js':'src/aq_next/static/js/pages/simulation.js';const full=fs.readFileSync(path,'utf8');
 let source=full.slice(0,full.indexOf(kind==='ledger'?'function statusPill(':'function normalizeMoneyInput(')).replace(/^import[\s\S]*?;\r?\n/gm,'').replace(/^export /gm,'');
 const ledger=fs.readFileSync('src/aq_next/static/js/views/ledger.js','utf8');source+='\n'+ledger.slice(ledger.indexOf('function directoryConfirmationIdentity('),ledger.indexOf('function retainedManualPanel(')).replace(/^export /gm,'');
 if(kind==='ledger')source+='\n'+ledger.slice(ledger.indexOf('export const ledgerActions ='),ledger.indexOf('subscribe(state =>')).replace(/^export /gm,'');
 vm.createContext(context);vm.runInContext(source+'\nthis.ui={syncManualOrderAccount,discoverManualConfirmationDirectory,queryDiscoveredManualConfirmation,directory:()=>manualConfirmationDirectory,generation:()=>manualDirectoryGeneration,pending:()=>pendingManualConfirm,markup:()=>manualConfirmationDirectoryMarkup(manualAccountId,manualConfirmationDirectory,manualDirectoryGeneration)'+(kind==='ledger'?',action:ledgerActions["submit-order"]':'')+'};',context,{filename:path});
 const ui=context.ui;ui.syncManualOrderAccount();return {ui,session,get forgets(){return forgets;},switch(id){state=id?{ledger:{account_id:id,version:1},account_setup:{account:{account_id:id}}}:null;ui.syncManualOrderAccount(state);}};
}
const reset=()=>{requests.length=0;respond=(url,request)=>json(url.endsWith('_list')?page():lookup(request));};

for(const kind of ['ledger','simulation']){
 test(`${kind}: directory is explicit, bounded and query-only; original session unknown remains untouched`,async()=>{
  reset();const h=harness(kind);assert.equal(requests.length,0);assert.match(h.ui.markup(),/不能证明其他请求未执行/);
  await h.ui.discoverManualConfirmationDirectory();assert.deepEqual(requests[0].body,{expected_account_id:'A',limit:20,include_saved_previews:true});assert.equal(h.ui.directory().page.items[0].status,'UNKNOWN');assert.equal(requests.length,1);
  const generation=h.ui.generation();const result=await h.ui.queryDiscoveredManualConfirmation(8,generation);assert.equal(result.status,'UNKNOWN');assert.deepEqual(requests[1].body,identity());assert.equal(h.ui.pending().confirmRequest.command_key,'session-unresolved');
  respond=(_url,request)=>json(lookup(request,true));await h.ui.queryDiscoveredManualConfirmation(8,generation);assert.match(h.ui.markup(),/已找到原确认回执：ACCEPTED/);assert.match(h.ui.markup(),/不是当前成交状态/);assert.equal(h.forgets,0);assert.equal(h.ui.pending().confirmRequest.command_key,'session-unresolved');
 });
 test(`${kind}: empty bounded pages continue with exact cursor; corrupt records cannot query and no final page clears unknown`,async()=>{
  reset();const h=harness(kind);const empty=page([],'opaque-cut-page-2');empty.scanned_count=256;respond=()=>json(empty);
  await h.ui.discoverManualConfirmationDirectory();assert.match(h.ui.markup(),/本页为空也可继续/);assert.equal(h.ui.pending().confirmRequest.command_key,'session-unresolved');
  const bad={...row(3),record_status:'CORRUPT',operation:null,error_code:'MANUAL_ORDER_CONFIRMATION_PLAN_CORRUPT',request:null,command_key:null,summary:{instrument_id:null,side:null,quantity:null,order_id:null}};
  respond=()=>json(page([bad]));await h.ui.discoverManualConfirmationDirectory(true);assert.equal(requests[1].body.cursor,'opaque-cut-page-2');assert.match(h.ui.markup(),/损坏 \/ 无法核对/);assert.doesNotMatch(h.ui.markup(),/data-manual-recovery="directory-query"/);assert.match(h.ui.markup(),/不证明不存在其他未知请求/);
  await h.ui.queryDiscoveredManualConfirmation(3,h.ui.generation());assert.equal(requests.length,2);assert.equal(h.forgets,0);
 });
 test(`${kind}: A-B-A rejects old discovery and refreshed page rejects old row replies and buttons`,async()=>{
  reset();const h=harness(kind);let finish;respond=()=>new Promise(resolve=>{finish=()=>resolve(json(page()));});const old=h.ui.discoverManualConfirmationDirectory();await new Promise(setImmediate);
  assert.equal(await h.ui.discoverManualConfirmationDirectory(),null);assert.equal(requests.length,1);h.switch('B');h.switch('A');finish();assert.equal(await old,null);assert.equal(h.ui.directory(),null);
  respond=()=>json(page());await h.ui.discoverManualConfirmationDirectory();const generation=h.ui.generation();
  respond=(_url,request)=>new Promise(resolve=>{finish=()=>resolve(json(lookup(request,true)));});const query=h.ui.queryDiscoveredManualConfirmation(8,generation);await new Promise(setImmediate);
  respond=()=>json(page([]));await h.ui.discoverManualConfirmationDirectory();finish();assert.equal(await query,null);assert.equal(await h.ui.queryDiscoveredManualConfirmation(8,generation),null);assert.equal(h.ui.directory().results.size,0);assert.equal(h.forgets,0);
 });
}

test('directory errors require explicit rediscovery, no automatic account open or cursor fallback',async()=>{
 reset();const h=harness('ledger');respond=()=>json({error_code:'PAPER_APPLICATION_REQUIRED'},409);await h.ui.discoverManualConfirmationDirectory();assert.match(h.ui.markup(),/原流程打开当前模拟账户/);assert.equal(requests.length,1);
 respond=()=>json(page([],'old-cursor'));await h.ui.discoverManualConfirmationDirectory();respond=()=>json({error_code:'MANUAL_ORDER_CONFIRMATION_CURSOR_INVALID'},409);await h.ui.discoverManualConfirmationDirectory(true);
 assert.match(h.ui.markup(),/原目录游标已失效/);assert.equal(requests.length,3);assert.equal(h.ui.directory().page,null);assert.equal(h.forgets,0);
});

test('directory validator binds fixed cut, account, absence semantics, exact identity and corruption boundaries',()=>{
 const request={expected_account_id:'A',limit:20,include_saved_previews:true};
 for(const mutate of [value=>value.account_id='B',value=>value.read_only=false,value=>value.absence_meaning='NOT_EXECUTED',value=>value.items[0].request.expected_account_id='B',value=>value.items[0].request.extra='inferred',value=>value.items[0].status='EXECUTED',value=>value.items[0].summary.quantity={},value=>value.items[0].record_status='CORRUPT']){
  const value=page();mutate(value);assert.throws(()=>api.validateManualConfirmationDirectory(value,request),/IDENTITY_UNVERIFIED/);
 }
 const previous=page([row(8)],'cursor');const next=page([row(7)]);next.through.digest='c'.repeat(64);assert.throws(()=>api.validateManualConfirmationDirectory(next,{...request,cursor:'cursor'},previous),/IDENTITY_UNVERIFIED/);
 const genesis=page([]);genesis.through={sequence:0,digest:'GENESIS'};assert.equal(api.validateManualConfirmationDirectory(genesis,request),genesis);
 assert.equal(api.validateManualConfirmationDirectory(page([row(8,'CLOSE_AVAILABLE')]),request).items[0].operation,'CLOSE_AVAILABLE');
});

test('actual ledger directory buttons dispatch only list/lookup and stale page controls cannot replay',async()=>{
 reset();const h=harness('ledger');const root={querySelectorAll:()=>[]};const generation=h.ui.generation();
 const trigger=(action,gen,sequence=8)=>({getAttribute:key=>({'data-manual-recovery':action,'data-directory-generation':String(gen),'data-directory-sequence':String(sequence)})[key]??null});
 await h.ui.action(root,trigger('directory-discover',generation));assert.equal(requests.length,1);assert.match(requests[0].url,/_list$/);
 await h.ui.action(root,trigger('directory-discover',generation));assert.equal(requests.length,1);
 await h.ui.action(root,trigger('directory-query',h.ui.generation()));assert.equal(requests.length,2);assert.match(requests[1].url,/_read$/);assert.deepEqual(requests[1].body,identity());assert.equal(h.forgets,0);
});

test('directory final integrity metadata is mandatory and never upgrades locator validity to execution proof',()=>{
 const request={expected_account_id:'A',limit:20,include_saved_previews:true};assert.equal(api.validateManualConfirmationDirectory(page(),request).record_status_meaning,'VALID_IS_LOCATOR_NOT_EXECUTION_PROOF');
 for(const field of ['integrity_scope','record_status_meaning']){const value=page();delete value[field];assert.throws(()=>api.validateManualConfirmationDirectory(value,request),/IDENTITY_UNVERIFIED/);}
});
