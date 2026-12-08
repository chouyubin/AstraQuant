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


const savedPreview=(sequence=7)=>({...row(sequence),record_kind:'SAVED_PREVIEW',error_code:'MANUAL_ORDER_PREVIEW_SAVED_CONFIRMATION_UNKNOWN'});

for(const kind of ['ledger','simulation']){
 test(`${kind}: persisted preview discovery remains unknown and explicit lookup uses only the bound original identity`,async()=>{
  reset();const h=harness(kind);respond=()=>json(page([savedPreview(8)]));await h.ui.discoverManualConfirmationDirectory();
  assert.equal(requests[0].body.include_saved_previews,true);assert.match(h.ui.markup(),/预览已保存，是否确认未知/);assert.match(h.ui.markup(),/不代表用户已确认或已下单/);assert.equal(requests.length,1);
  respond=(_url,request)=>json(lookup(request));await h.ui.queryDiscoveredManualConfirmation(8,h.ui.generation());assert.deepEqual(requests[1].body,identity());assert.match(h.ui.markup(),/查询结果仍未知/);assert.equal(h.forgets,0);assert.equal(h.ui.pending().confirmRequest.command_key,'session-unresolved');
 });
 test(`${kind}: preview and confirmation across pages preserve their distinct records and original query identity`,async()=>{
  reset();const h=harness(kind);const confirmation=page([row(8)],'preview-page');respond=()=>json(confirmation);await h.ui.discoverManualConfirmationDirectory();const oldGeneration=h.ui.generation();
  assert.match(h.ui.markup(),/确认计划已保存，结果尚未查询/);respond=(_url,request)=>json(lookup(request,true));await h.ui.queryDiscoveredManualConfirmation(8,oldGeneration);assert.match(h.ui.markup(),/已取得原确认回执/);
  const preview=page([savedPreview(7)]);respond=()=>json(preview);await h.ui.discoverManualConfirmationDirectory(true);
  assert.deepEqual(requests[2].body,{expected_account_id:'A',limit:20,include_saved_previews:true,cursor:'preview-page'});assert.equal(confirmation.items[0].sequence,8);assert.equal(h.ui.directory().page.items[0].sequence,7);
  assert.match(h.ui.markup(),/预览已保存，是否确认未知/);assert.match(h.ui.markup(),/不能当作两笔订单/);assert.match(h.ui.markup(),/记录条数不是订单笔数/);
  assert.equal(await h.ui.queryDiscoveredManualConfirmation(8,oldGeneration),null);respond=(_url,request)=>json(lookup(request));await h.ui.queryDiscoveredManualConfirmation(7,h.ui.generation());
  assert.deepEqual(requests[3].body,requests[1].body);assert.equal(h.forgets,0);assert.equal(h.ui.pending().confirmRequest.command_key,'session-unresolved');
 });
}

test('expanded directory validates source kind and unknown code while keeping the original confirmation-only contract compatible',()=>{
 const request={expected_account_id:'A',limit:20,include_saved_previews:true};const value=page([savedPreview(8)]);assert.equal(api.validateManualConfirmationDirectory(value,request),value);
 for(const change of [x=>delete x.items[0].record_kind,x=>x.items[0].record_kind='EXECUTED',x=>x.items[0].error_code='MANUAL_ORDER_CONFIRMATION_NOT_QUERIED',x=>delete x.undiscoverable_scope,x=>x.include_saved_previews=false]){
  const invalid=page([savedPreview(8)]);change(invalid);assert.throws(()=>api.validateManualConfirmationDirectory(invalid,request),/IDENTITY_UNVERIFIED/);
 }
 const legacy=page();delete legacy.include_saved_previews;delete legacy.undiscoverable_scope;delete legacy.items[0].record_kind;legacy.evidence_scope='PERSISTED_CONFIRMATION_PLANS_ONLY';
 assert.equal(api.validateManualConfirmationDirectory(legacy,{expected_account_id:'A',limit:20}),legacy);
 assert.throws(()=>api.validateManualConfirmationDirectory(legacy,request),/IDENTITY_UNVERIFIED/);
 assert.throws(()=>api.validateManualConfirmationDirectory(page([savedPreview(7)]),{...request,cursor:'mode-bound'},legacy),/IDENTITY_UNVERIFIED/);
});

test('same command with distinct complete identities is never merged and same identity records do not overwrite lookup results',async()=>{
 reset();const h=harness('ledger');const duplicate=savedPreview(7),other=savedPreview(6);other.request={...other.request,preview_id:'other-preview',preview_digest:'c'.repeat(64)};
 respond=()=>json(page([row(8),duplicate,other]));await h.ui.discoverManualConfirmationDirectory();const generation=h.ui.generation();
 assert.equal(h.ui.directory().page.items.length,3);assert.match(h.ui.markup(),/同一原确认身份的不同来源记录/);assert.match(h.ui.markup(),/other-preview/);
 respond=(_url,request)=>json(lookup(request,true));await h.ui.queryDiscoveredManualConfirmation(8,generation);assert.equal(h.ui.directory().results.get(8).status,'RESOLVED');assert.equal(h.ui.directory().results.has(7),false);
 respond=(_url,request)=>json(lookup(request));await h.ui.queryDiscoveredManualConfirmation(6,generation);assert.equal(requests.at(-1).body.preview_id,'other-preview');assert.equal(requests.at(-1).body.preview_digest,'c'.repeat(64));assert.equal(h.ui.directory().results.get(8).status,'RESOLVED');assert.equal(h.ui.directory().results.get(6).status,'UNKNOWN');
});

test('corrupt saved preview remains visible but cannot generate a lookup identity',async()=>{
 reset();const h=harness('simulation');const corrupt={...savedPreview(8),record_status:'CORRUPT',error_code:'MANUAL_ORDER_PREVIEW_RECORD_INVALID',command_key:null,request:null,operation:null,target_date:null,preview_expires_at:null,summary:{instrument_id:null,side:null,quantity:null,order_id:null}};
 respond=()=>json(page([corrupt]));await h.ui.discoverManualConfirmationDirectory();assert.match(h.ui.markup(),/预览记录损坏/);assert.doesNotMatch(h.ui.markup(),/data-manual-recovery="directory-query"/);assert.equal(await h.ui.queryDiscoveredManualConfirmation(8,h.ui.generation()),null);assert.equal(requests.length,1);assert.equal(h.forgets,0);
});

test('old-mode service reply is explicit directory failure and never clears a session unknown reference',async()=>{
 reset();const h=harness('ledger');const legacy=page([]);delete legacy.include_saved_previews;delete legacy.undiscoverable_scope;legacy.evidence_scope='PERSISTED_CONFIRMATION_PLANS_ONLY';respond=()=>json(legacy);
 await h.ui.discoverManualConfirmationDirectory();assert.equal(h.ui.directory().status,'ERROR');assert.match(h.ui.markup(),/目录未能可靠读取/);assert.equal(h.forgets,0);assert.equal(requests.length,1);assert.equal(h.ui.pending().confirmRequest.command_key,'session-unresolved');
});
