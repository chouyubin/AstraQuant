'use strict';
const $=id=>document.getElementById(id),pendingControls=new Map(),inFlightButtons=new WeakSet();
let state,refreshing=false,controlInFlight=false;
const key=()=>crypto.randomUUID?.()||`aqn-${Date.now()}-${Math.random()}`;
function syncControls(){
  document.querySelectorAll('[data-control]').forEach(b=>b.disabled=!state?.runtime?.ledger_capability||controlInFlight||inFlightButtons.has(b))
}
function notice(v){
  $('notice').textContent=v;
  $('notice').style.display='block'
}
function line(p,k,v){
  const x=document.createElement('p'),b=document.createElement('strong');
  b.textContent=`${k}：`;
  x.append(b,document.createTextNode(v==null?'未提供':String(v)));
  p.append(x)
}
function items(p,k,values){
  const x=document.createElement('div');
  x.className='detail-list';
  const b=document.createElement('strong');
  b.textContent=`${k}：`;
  x.append(b);
  const a=Array.isArray(values)?values:[];
  if(!a.length)x.append('未提供');
  else{
    const u=document.createElement('ul');
    a.forEach(v=>{
      const l=document.createElement('li');
      l.textContent=typeof v==='string'?v:JSON.stringify(v);
      u.append(l)
    });
    x.append(u)
  }
  p.append(x)
}
async function api(path,payload){
  const r=await fetch(path,payload===undefined?{
  }
  :{
    method:'POST',headers:{
      'Content-Type':'application/json','X-AQN-CSRF':window.__AQN_TOKEN
    },body:JSON.stringify(payload)
  });
  let body;
  try{
    body=await r.json()
  }
  catch{
    throw Error(`HTTP ${r.status}：服务返回不可读取响应`)
  }
  if(!r.ok)throw Error(body.error||`HTTP ${r.status}`);
  return body
}
function normalizeState(raw){
  const invalid=field=>{throw Error(`工作台状态无效：${field}`)};
  if(!raw||typeof raw!=='object'||Array.isArray(raw))invalid('响应不是对象');
  if(!['ACCOUNT_SETUP_NOT_READY','BOOTSTRAP_NOT_READY','ENGINEERING_VALIDATION'].includes(raw.stage))invalid('stage');
  if(raw.user_paper_uat!=='NOT_READY')invalid('user_paper_uat');
  if(raw.broker_enabled!==false||raw.live_enabled!==false)invalid('真实交易锁');
  for(const field of ['snapshots','results','resource_gaps','recovery_errors']){
    if(!Array.isArray(raw[field]))invalid(field)
  }
  for(const field of ['runtime','application','scheduler','readiness','validation']){
    const value=raw[field];
    if(value!==null&&(!value||typeof value!=='object'||Array.isArray(value)))invalid(field)
  }
  if(raw.resource_gaps.some(value=>typeof value!=='string'))invalid('resource_gaps');
  if(raw.recovery_errors.some(value=>typeof value!=='string'))invalid('recovery_errors');
  if(raw.stage==='BOOTSTRAP_NOT_READY'){
    if(raw.runtime!==null||raw.scheduler!==null||raw.validation!==null)invalid('只读启动能力');
    if(raw.snapshots.length||raw.results.length)invalid('只读启动数据');
    if(raw.application?.status!=='NOT_READY'||raw.application?.broker_capability!==false||raw.application?.live_capability!==false)invalid('只读启动应用');
    const checks=raw.readiness;
    if(!checks||checks.model!==false||checks.data!==false||checks.clock!==false||checks.policy!==false)invalid('只读启动就绪状态')
  }
  if(raw.stage==='ACCOUNT_SETUP_NOT_READY'){
    if(raw.runtime!==null||raw.scheduler!==null||raw.validation!==null)invalid('账户初始化运行能力');
    if(raw.snapshots.length||raw.results.length)invalid('账户初始化研究数据');
    if(raw.application!==null&&(raw.application.status!=='NOT_READY'||raw.application.mode!=='PAPER'||raw.application.broker_capability!==false||raw.application.live_capability!==false))invalid('账户初始化应用权限');
    const checks=raw.readiness,setup=raw.account_setup,config=raw.account_configuration,assembly=raw.account_assembly;
    if(!checks||checks.model!==false||checks.data!==false||checks.clock!==false||checks.policy!==false)invalid('账户初始化就绪状态');
    if(!setup||typeof setup!=='object'||Array.isArray(setup)||!['NOT_INITIALIZED','INITIALIZED'].includes(setup.status)||typeof setup.can_initialize!=='boolean')invalid('account_setup');
    if(setup.status==='NOT_INITIALIZED'&&setup.account!==null)invalid('账户初始化状态');
    if(setup.status==='INITIALIZED'){
      if(setup.can_initialize!==false||!setup.account||typeof setup.account!=='object'||Array.isArray(setup.account))invalid('账户初始化状态');
      if(typeof setup.account.account_id!=='string'||!setup.account.account_id.trim()||setup.account.account_id.length>256||initialCashCents(setup.account.initial_cash)===null)invalid('账户摘要');
      const account=setup.account,emptyObject=value=>!!value&&typeof value==='object'&&!Array.isArray(value)&&Object.keys(value).length===0;
      if(account.cash!==account.initial_cash||account.available_cash!==account.initial_cash||account.realized_pnl!=='0.00'||account.version!==0||account.origin!=='PAPER_DEFAULT'||account.new_enabled!==false||account.read_enabled!==true||account.tail_enabled!==true||account.hard_lock!==false||account.ledger_capability!==undefined||!Array.isArray(account.lots)||account.lots.length||!emptyObject(account.orders)||!Array.isArray(account.timing_pending)||account.timing_pending.length||!emptyObject(account.policy_bindings)||!emptyObject(account.calendar_bindings))invalid('账户初始化空账本')
    }
    if(!config||typeof config!=='object'||Array.isArray(config)||!['UNCONFIGURED','CONFIGURED','NOT_CONNECTED','LEGACY_SCHEMA_REQUIRES_UPGRADE','POLICY_BINDING_SUPERSEDED','STALE_DIGEST_REQUIRES_RECONFIGURE'].includes(config.status))invalid('account_configuration');
    if(config.status==='UNCONFIGURED'&&config.configuration!==null)invalid('账户配置状态');
    if(config.status==='CONFIGURED'){
      if(!config.configuration||typeof config.configuration!=='object'||Array.isArray(config.configuration))invalid('账户配置状态');
      const body=config.configuration;
      if(typeof body.command_key!=='string'||!body.command_key||typeof body.account_id!=='string'||body.account_id!==setup.account?.account_id||body.initial_cash!==setup.account?.initial_cash||typeof body.policy_id!=='string'||typeof body.schedule_id!=='string'||!Array.isArray(body.symbols)||!body.symbols.length)invalid('账户配置摘要');
    }
    if(!assembly||typeof assembly!=='object'||Array.isArray(assembly)||!['NOT_ASSEMBLED','ASSEMBLED','NEEDS_REASSEMBLY'].includes(assembly.status))invalid('account_assembly');
    if(assembly.status==='NOT_ASSEMBLED'&&assembly.assembly!==null)invalid('账户装配状态');
    if(assembly.status==='NEEDS_REASSEMBLY'&&typeof assembly.reason!=='string')invalid('账户装配恢复能力');
    if(assembly.status==='ASSEMBLED'&&(!assembly.assembly||typeof assembly.assembly!=='object'||assembly.assembly.account_id!==setup.account?.account_id))invalid('账户装配状态');
  }
  return raw
}
async function run(k,b,fn){
  if(b.disabled)return;
  if(k.startsWith('control:')&&controlInFlight)return notice('另一个运行控制正在处理，请等待实际状态刷新。');
  let pending=pendingControls.get(k);
  if(!pending){
    pending={
      key:key(),fn,acknowledged:false
    };
    pendingControls.set(k,pending)
  }
  b.disabled=true;
  inFlightButtons.add(b);
  if(k.startsWith('control:'))controlInFlight=true;
  try{
    if(!pending.acknowledged){
      await pending.fn(pending.key);
      pending.acknowledged=true;
      notice('操作已提交，正在刷新实际状态。')
    }
    const refreshed=await refresh();
    if(refreshed){
      pendingControls.delete(k);
      if(!state?.recovery_errors?.length)notice('实际状态已更新。')
    }
    else notice('操作已被服务接受，但状态刷新失败；再次点击只会重试读取状态，不会重复提交。')
  }
  catch(e){
    notice(`${e.message}\n再次点击相同操作会复用原请求。`);
    await refresh()
  }
  finally{
    if(k.startsWith('control:'))controlInFlight=false;
    inFlightButtons.delete(b);
    syncControls();
    if(k.startsWith('initialize-account:'))b.disabled=!canInitializeAccount();
    else if(!b.matches('[data-control]'))b.disabled=false
  }
}
function snapshotCard(s){
  const d=document.createElement('div');
  d.className='snapshot';
  line(d,'快照',`${s.snapshot_id} / ${s.revision_id} · ${s.status}`);
  line(d,'来源',`${s.origin} · 原始行情 ${s.raw_price_count} 条 · 财务 ${s.financial_count} 条`);
  line(d,'知识截止',s.cutoff);
  line(d,'原始内容 SHA-256',s.content_hash||s.id);
  line(d,'研究视图编号',s.id);
  items(d,'检查项',s.issues);
  return d
}
function symbols(){
  const fs=$('symbol-options'),box=fs.querySelector('div'),s=state?.snapshots?.find(x=>x.id===$('research-snapshot').value);
  box.replaceChildren();
  fs.disabled=!s;
  if(!s){
    box.className='symbols-empty';
    box.textContent='先选择快照。';
    $('research-submit').disabled=true;
    return
  }
  box.className='symbols';
  (s.instruments||[]).forEach(i=>{
    const l=document.createElement('label'),c=document.createElement('input');
    c.type='checkbox';
    c.name='symbols';
    c.value=i.symbol||i.instrument_id;
    c.checked=true;
    l.append(c,document.createTextNode(`${i.symbol||i.instrument_id}${i.name?` · ${
      i.name
    }
    `:''}`));
    box.append(l)
  });
  $('research-submit').disabled=!state.runtime||!(s.instruments||[]).length
}
function snapshots(a){
  const sel=$('research-snapshot'),old=sel.value;
  sel.replaceChildren();
  const blank=document.createElement('option');
  blank.value='';
  blank.textContent=a.length?'请选择快照':'先导入或配置快照';
  sel.append(blank);
  a.forEach(s=>{
    const o=document.createElement('option');
    o.value=s.id;
    o.textContent=`${s.snapshot_id} / ${s.revision_id} · ${s.status}`;
    sel.append(o)
  });
  sel.disabled=!a.length;
  sel.value=a.some(s=>s.id===old)?old:'';
  symbols()
}
function accept(resultId,instrument){
  const f=document.createElement('form');
  f.className='accept-form';
  const h=document.createElement('h4');
  h.textContent='接受为模拟订单';
  f.append(h);
  [['target_date','目标交易日','YYYY-MM-DD'],['policy_id','运行政策 ID','由已配置运行层提供'],['calendar_id','运行日历 ID','由已配置运行层提供']].forEach(([n,l,p])=>{
    const label=document.createElement('label'),i=document.createElement('input');
    label.append(l,i);
    i.name=n;
    i.placeholder=p;
    i.required=true;
    f.append(label)
  });
  const b=document.createElement('button');
  b.type='submit';
  b.textContent='提交接受检查';
  f.append(b);
  f.addEventListener('submit',e=>{
    e.preventDefault();
    const v=new FormData(f);
    const payload={
      result_id:resultId,instrument_id:instrument,target_date:v.get('target_date'),policy_id:v.get('policy_id'),calendar_id:v.get('calendar_id')
    };
    const binding=JSON.stringify([payload.target_date,payload.policy_id,payload.calendar_id]);
    run(`accept:${resultId}:${instrument}:${binding}`,b,k=>api('/api/workbench/accept',payload))
  });
  return f
}
function result(r,validation){
  const c=document.createElement('article');
  c.className='research-result';
  const h=document.createElement('h3');
  h.textContent=validation?'合成验证研究结果':'研究结果';
  c.append(h);
  line(c,'结果编号',r.result_id);
  line(c,'模式',r.mode);
  const p=r.provenance||{
  };
  line(c,'数据来源',p.data_origin||r.data_origin);
  line(c,'模型来源',p.evidence_origin||p.model_origin||r.evidence_origin);
  line(c,'模型位置',p.model_location);
  line(c,'模型',p.model);
  line(c,'真实 AI 已验证',p.model_real_ai_verified??r.real_ai_verified);
  line(c,'可接受到模拟盘',r.acceptable_for_paper);
  items(c,'证据引用',p.evidence_refs||r.evidence_refs);
  (r.intents||[]).forEach(i=>{
    const d=document.createElement('div');
    d.className='intent';
    const h=document.createElement('h4');
    h.textContent=`${i.instrument_id} · ${i.action}`;
    d.append(h);
    line(d,'判断依据',i.rationale);
    items(d,'证据',i.evidence_refs);
    items(d,'反证',i.counter_evidence);
    items(d,'失效条件',i.invalidation_conditions);
    if(!validation&&!isProductionPaper()&&r.acceptable_for_paper&&state.runtime?.ledger_capability)d.append(accept(r.result_id,i.instrument_id));
    c.append(d)
  });
  return c
}
function isProductionPaper(){
  return state?.application?.mode==='PAPER'
}
function statusText(value){
  if(value===null||value===undefined||value==='')return '未提供';
  return typeof value==='string'||typeof value==='number'||typeof value==='boolean'?String(value):'字段格式无效'
}
function receiptSummary(receipt){
  if(!receipt||typeof receipt!=='object'||Array.isArray(receipt))return '回执未提供';
  if(receipt.state==='HOLD')return `HOLD（${statusText(receipt.reason_code||'未提供原因')}；未创建订单）`;
  if(receipt.state==='ACCEPTED')return `已接受（订单 ${statusText(receipt.order_id)}；这不是成交）`;
  return `回执状态 ${statusText(receipt.state)}`
}
function schedulerSummary(scheduler,application){
  const host=$('scheduler-state');
  host.replaceChildren();
  if(!scheduler||typeof scheduler!=='object'||Array.isArray(scheduler)){
    host.className='scheduler-state empty';
    host.textContent=['BOOTSTRAP_NOT_READY','ACCOUNT_SETUP_NOT_READY'].includes(state?.stage)&&scheduler===null?'自动调度未接入；当前尚未装配运行资源。':'自动调度状态未知；后端未提供可读取的调度记录。';
    return
  }
  host.className='scheduler-state';
  const cards=document.createElement('div');
  cards.className='scheduler-summary';
  const plan=statusText(scheduler.plan_state);
  const schedulerCell=value=>({text:value,unknown:value==='未提供'||value==='字段格式无效'||value.startsWith('未知')});
  const nextKey=scheduler.next_task_key,nextTime=scheduler.next_run_at;
  const next=nextKey===null&&nextTime===null?'当前无后续研究':
    typeof nextKey==='string'&&nextKey.trim()&&typeof nextTime==='string'&&nextTime.trim()?`${nextKey} · ${nextTime}`:'未知（后续研究字段缺失或无效）';
  cards.append(
    summaryCell('计划状态',schedulerCell(plan==='PAUSED'?'已暂停':plan==='STOPPED'?'已停止':plan)),
    summaryCell('进程状态',schedulerCell(statusText(scheduler.process_state))),
    summaryCell('下一研究',schedulerCell(next)),
    summaryCell('版本',schedulerCell(`${statusText(scheduler.schedule_id)} · v${statusText(scheduler.manifest_version)}`))
  );
  host.append(cards);
  const task=scheduler.last_task;
  if(!task||typeof task!=='object'||Array.isArray(task)){
    const empty=document.createElement('div');
    empty.className='empty';
    empty.textContent=task===null?'尚无最新自动研究任务。':'最新自动研究任务未知（字段缺失或无效）。';
    host.append(empty);
    return
  }
  const detail=document.createElement('div');
  detail.className='scheduler-task';
  const title=document.createElement('h3');
  title.textContent='最新自动研究任务';
  detail.append(title);
  line(detail,'任务',task.task_key);
  line(detail,'任务状态',task.status);
  line(detail,'计划时间',task.scheduled_for);
  line(detail,'开始时间',task.started_at);
  line(detail,'结束时间',task.finished_at);
  const outcome=task.outcome;
  if(!outcome||typeof outcome!=='object'||Array.isArray(outcome))line(detail,'结果','未提供');
  else{
    line(detail,'结果代码',outcome.code);
    line(detail,'自动接受汇总',outcome.automatic_acceptance);
    const receipts=Array.isArray(outcome.automatic_acceptances)?outcome.automatic_acceptances:null;
    if(receipts){
      const heading=document.createElement('h4');
      heading.textContent='逐意图处理';
      detail.append(heading);
      const rows=document.createElement('div');
      rows.className='scheduler-receipts';
      receipts.forEach(row=>{
        const item=document.createElement('div');
        item.className='scheduler-receipt';
        if(!row||typeof row!=='object'||Array.isArray(row))item.textContent='意图记录格式无效';
        else{
          line(item,'意图',`${statusText(row.instrument_id)} · ${statusText(row.action)}`);
          if(row.status==='ERROR')line(item,'处理结果',`处理失败（${statusText(row.error?.code)}）`);
          else if(row.status==='HOLD'||row.status==='ACCEPTED')line(item,'处理结果',row.receipt?.state===row.status?receiptSummary(row.receipt):'未知（处理状态与回执不一致）');
          else line(item,'处理结果',statusText(row.status));
        }
        rows.append(item)
      });
      detail.append(rows)
    }
  }
  if(application&&typeof application==='object')line(detail,'应用状态',application.status);
  host.append(detail)
}
function validation(v){
  const host=$('validation-state');
  host.replaceChildren();
  if(!v)return;
  const d=document.createElement('div');
  d.className='validation-banner';
  const h=document.createElement('h3');
  h.textContent='合成验证会话';
  d.append(h);
  line(d,'会话',v.session_id);
  line(d,'协议','固定合成响应 · 非真实 AI');
  line(d,'证据来源',v.evidence_origin);
  line(d,'数据来源',v.data_origin);
  line(d,'真实 AI 已验证',v.real_ai_verified);
  line(d,'步骤',v.step);
  line(d,'尝试',v.attempt);
  line(d,'阶段',v.phase);
  line(d,'动作',v.action);
  line(d,'目标日期',v.target_date);
  line(d,'完成',v.complete);
  let path,payload,label;
  if(!v.complete&&v.phase==='RESEARCH'){
    path='validation_research';
    payload={
      step:v.step,attempt:v.attempt
    };
    label='运行合成研究'
  }
  else if(v.phase==='ACCEPT'&&v.result?.result_id){
    const i=(v.result.intents||[]).find(x=>x.action!=='HOLD')||v.result.intents?.[0];
    if(i){
      path='validation_accept';
      payload={
        result_id:v.result.result_id,instrument_id:i.instrument_id
      };
      label='接受合成结果'
    }
  }
  else if(v.phase==='CONFIRM'&&v.acceptance?.order_id){
    path='validation_advance';
    payload={
      order_id:v.acceptance.order_id
    };
    label='推进合成订单'
  }
  if(path){
    const b=document.createElement('button');
    b.type='button';
    b.textContent=label;
    b.addEventListener('click',()=>run(`validation:${path}:${v.step}:${v.attempt}`,b,k=>api(`/api/workbench/${path}`,payload)));
    d.append(b)
  }
  host.append(d)
}
function ledgerValue(ledger,key){
  if(!ledger||!Object.prototype.hasOwnProperty.call(ledger,key))return {text:'未知（字段缺失）',unknown:true};
  if(ledger[key]===null)return {text:'未知（值为 null）',unknown:true};
  if(ledger[key]===undefined)return {text:'未知（值不可用）',unknown:true};
  return {text:typeof ledger[key]==='string'?ledger[key]:JSON.stringify(ledger[key]),unknown:false}
}
function permissionValue(ledger,key){
  const value=ledgerValue(ledger,key);
  if(value.unknown)return value;
  if(typeof ledger[key]!=='boolean')return {text:'未知（类型不可用）',unknown:true};
  return {text:ledger[key]?'已启用':'已停用',unknown:false}
}
function moneyValue(ledger,key){
  const value=ledgerValue(ledger,key);
  if(value.unknown)return value;
  if(typeof ledger[key]!=='string'||ledger[key].length>64||!/^\d+(?:\.\d{1,2})?$/.test(ledger[key]))return {text:'未知（金额格式无效）',unknown:true};
  return value
}
function decimalCents(raw,{signed=false}={}){
  if(typeof raw!=='string'||raw.length>64||!(signed?/^-?\d+(?:\.\d{1,2})?$/:/^\d+(?:\.\d{1,2})?$/).test(raw))return null;
  const negative=raw.startsWith('-'),unsigned=negative?raw.slice(1):raw,[whole,fraction='']=unsigned.split('.');
  try{
    const cents=BigInt(whole)*100n+BigInt((fraction+'00').slice(0,2));
    return negative?-cents:cents
  }catch{return null}
}
function centsText(cents){
  const negative=cents<0n,absolute=negative?-cents:cents;
  return `${negative?'-':''}${absolute/100n}.${String(absolute%100n).padStart(2,'0')}`
}
function signedMoneyValue(ledger,key){
  const value=ledgerValue(ledger,key);
  if(value.unknown)return value;
  return decimalCents(ledger[key],{signed:true})===null?{text:'未知（金额格式无效）',unknown:true}:value
}
function pendingValue(ledger){
  const value=ledgerValue(ledger,'timing_pending');
  if(value.unknown)return value;
  const pending=ledger.timing_pending;
  if(!Array.isArray(pending)||pending.some(id=>typeof id!=='string'||!id.trim()))return {text:'未知（待核验记录无效）',unknown:true};
  return {text:pending.length?pending.join('；'):'无待核验命令',unknown:false}
}
const gapLabels={
  READINESS_CHECKS_UNAVAILABLE:'运行就绪检查不完整',
  MODEL_CAPABILITY_NOT_READY:'模型服务尚未就绪',
  MODEL_SERVICE_AND_BUDGET:'模型服务尚未就绪',
  REAL_AI_UNVERIFIED:'真实 AI 服务证据尚未通过',
  REAL_DATA_NOT_READY:'可信市场数据尚未就绪',
  VERIFIED_MARKET_SOURCE:'可信市场数据来源尚未通过',
  TRUSTED_CLOCK_NOT_READY:'可信时间尚未就绪',
  PAPER_FILL_NOT_READY:'Paper 模拟成交能力尚未就绪',
  PAPER_POLICY_NOT_READY:'模拟盘策略尚未就绪',
  TRUSTED_TIME_AND_POLICY:'可信时间与模拟盘策略尚未通过'
};
const readinessChecks=['model','data','clock','fill','policy'];
const readinessCodes={model:'MODEL_CAPABILITY_NOT_READY',data:'REAL_DATA_NOT_READY',clock:'TRUSTED_CLOCK_NOT_READY',fill:'PAPER_FILL_NOT_READY',policy:'PAPER_POLICY_NOT_READY'};
function paperResourcesReady(current){
  const checks=current?.readiness,app=current?.application;
  return app?.status==='READY'
    && !!checks&&readinessChecks.every(field=>checks[field]===true)
    && app.broker_capability===false&&app.live_capability===false
    && app.paper_order_capability?.submit===true&&app.paper_order_capability?.fill===true
}
function readinessIssues(current){
  const checks=current?.readiness;
  if(checks&&readinessChecks.some(field=>checks[field]===false)){
    return readinessChecks.filter(field=>checks[field]===false).map(field=>readinessCodes[field]);
  }
  if(paperResourcesReady(current))return [];
  const reasons=current?.application?.reasons;
  if(Array.isArray(reasons)&&reasons.length)return reasons.filter(value=>typeof value==='string');
  const reported=Array.isArray(current?.resource_gaps)?current.resource_gaps:[];
  if(reported.length)return reported;
  if(current?.application?.status==='READY')return ['READINESS_CHECKS_UNAVAILABLE'];
  return []
}
function readinessGates(current){
  const raw=readinessIssues(current),resourcesReady=paperResourcesReady(current);
  const host=$('gate-list');
  host.replaceChildren();
  if(!raw.length){
    const item=document.createElement('li');
    item.textContent=resourcesReady
      ? '运行资源已就绪；仍需自然买入、Paper 成交、T+1 卖出与重启恢复的用户级验收。'
      : current?.user_paper_uat==='READY'?'后端未报告待解决项':'后端未提供完整就绪检查';
    host.append(item)
  }
  else raw.forEach(code=>{
    const item=document.createElement('li');
    item.textContent=gapLabels[code]||`未识别的阻塞项：${String(code)}`;
    host.append(item)
  });
  $('gate-count').textContent=raw.length?`${raw.length} 项未完成`:resourcesReady&&current?.user_paper_uat!=='READY'?'1 项用户验收待通过':'等待最终验收';
  const automatic=resourcesReady&&current?.scheduler?.plan_state==='ACTIVE'&&current?.scheduler?.process_state==='RUNNING';
  $('stage-tag').textContent=automatic?'自动运行中':resourcesReady?'Paper 资源已就绪':current?.stage==='ACCOUNT_SETUP_NOT_READY'?(current.account_setup?.status==='INITIALIZED'?'账户已初始化 · 运行未就绪':'账户初始化待完成'):current?.stage==='BOOTSTRAP_NOT_READY'?'只读启动':current?.validation?'合成验证':current?.runtime?'模拟运行已接入':'工程验证中'
}
function positionValue(ledger){
  const value=ledgerValue(ledger,'lots');
  if(value.unknown)return value;
  if(!Array.isArray(ledger.lots))return {text:'未知（类型不可用）',unknown:true};
  const holdings=new Map();
  for(const lot of ledger.lots){
    if(typeof lot?.instrument_id!=='string'||!lot.instrument_id.trim()||!Number.isSafeInteger(lot.quantity)||lot.quantity<0)return {text:'未知（持仓记录无效）',unknown:true};
    if(lot.quantity===0)continue;
    const total=(holdings.get(lot.instrument_id)||0)+lot.quantity;
    if(!Number.isSafeInteger(total))return {text:'未知（持仓数量超出显示范围）',unknown:true};
    holdings.set(lot.instrument_id,total)
  }
  return {text:holdings.size?[...holdings].map(([id,quantity])=>`${id} × ${quantity}`).join('；'):'无持仓',unknown:false}
}
function summaryCell(label,value){
  const card=document.createElement('article'),small=document.createElement('small'),strong=document.createElement('strong');
  small.textContent=label;
  strong.textContent=value.text;
  if(value.unknown)strong.className='unknown';
  card.append(small,strong);
  return card
}
function ledgerSummary(runtime){
  const host=$('ledger-summary'),ledger=runtime?.ledger||null;
  host.replaceChildren(
    summaryCell('现金',moneyValue(ledger,'cash')),
    summaryCell('可用现金',moneyValue(ledger,'available_cash')),
    summaryCell('已实现损益',signedMoneyValue(ledger,'realized_pnl')),
    summaryCell('已成交实付费用',filledFeeValue(ledger)),
    summaryCell('持仓',positionValue(ledger)),
    summaryCell('新增权限',permissionValue(ledger,'new_enabled')),
    summaryCell('后续处理权限',permissionValue(ledger,'tail_enabled')),
    summaryCell('硬锁',permissionValue(ledger,'hard_lock')),
    summaryCell('时间待核验',pendingValue(ledger))
  )
}
function orderCell(label,value){
  const cell=document.createElement('div'),caption=document.createElement('small'),content=document.createElement('strong');
  cell.className='order-cell';
  caption.textContent=label;
  content.textContent=value.text;
  if(value.unknown)content.className='unknown';
  cell.append(caption,content);
  return cell
}
function objectValue(object,key){
  const value=ledgerValue(object,key);
  if(value.unknown)return value;
  const raw=object[key];
  let valid;
  if(key==='quantity')valid=Number.isSafeInteger(raw)&&raw>0;
  else if(key==='limit_price')return moneyValue(object,key);
  else if(key==='side')valid=['BUY','SELL'].includes(raw);
  else if(key==='state')valid=['ACCEPTED','AWAITING_EVIDENCE','UNRESOLVED','FILLED','NO_FILL','NO_EVENT','CANCELLED','REPLACED','TIMING_UNVERIFIED'].includes(raw);
  else if(key==='target_date'){
    const parsed=typeof raw==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(raw)?new Date(`${raw}T00:00:00Z`):null;
    valid=parsed&&!Number.isNaN(parsed.getTime())&&parsed.toISOString().slice(0,10)===raw
  }
  else valid=typeof raw==='string'&&!!raw.trim();
  return valid?value:{text:'未知（订单字段无效）',unknown:true}
}
function orderEntries(ledger){
  const value=ledgerValue(ledger,'orders'),orders=ledger?.orders;
  if(value.unknown||!orders||typeof orders!=='object'||Array.isArray(orders)&&orders.some(order=>!order||typeof order!=='object'||Array.isArray(order)))return null;
  const entries=Array.isArray(orders)?orders:Object.values(orders);
  return entries.some(order=>!order||typeof order!=='object'||Array.isArray(order))?null:entries
}
function filledFeeValue(ledger){
  const entries=orderEntries(ledger);
  if(!entries)return {text:'未知（订单记录不可用）',unknown:true};
  let total=0n;
  for(const order of entries){
    if(order.state==='TIMING_UNVERIFIED')return {text:'未知（订单时序待核验）',unknown:true};
    if(!['ACCEPTED','AWAITING_EVIDENCE','UNRESOLVED','FILLED','NO_FILL','NO_EVENT','CANCELLED','REPLACED','TIMING_UNVERIFIED'].includes(order.state))return {text:'未知（订单状态无效）',unknown:true};
    if(order.state!=='FILLED')continue;
    const fee=decimalCents(order.result?.fees);
    if(fee===null)return {text:'未知（已成交费用缺失或无效）',unknown:true};
    total+=fee
  }
  return {text:centsText(total),unknown:false}
}
function fillValue(order,key,label){
  if(!['ACCEPTED','AWAITING_EVIDENCE','UNRESOLVED','FILLED','NO_FILL','NO_EVENT','CANCELLED','REPLACED','TIMING_UNVERIFIED'].includes(order.state))return {text:'未知（订单状态无效）',unknown:true};
  if(order.state!=='FILLED')return {text:order.state==='NO_FILL'?'未成交':'未确认成交',unknown:false};
  const cents=decimalCents(order.result?.[key]);
  return cents===null?{text:`未知（${label}缺失或无效）`,unknown:true}:{text:centsText(cents),unknown:false}
}
function orders(runtime){
  const host=$('orders');
  host.replaceChildren();
  const ledger=runtime?.ledger||null,value=ledgerValue(ledger,'orders'),o=ledger?.orders;
  if(value.unknown||typeof o!=='object'){
    host.className='empty unknown';
    host.textContent=`订单状态未知：${value.unknown?value.text:'类型不可用'}`;
    return
  }
  const a=Array.isArray(o)?o:Object.values(o);
  if(a.some(order=>!order||typeof order!=='object'||Array.isArray(order))){
    host.className='empty unknown';
    host.textContent='订单状态未知：记录无效';
    return
  }
  if(!a.length){
    host.className='empty';
    host.textContent='当前没有可显示的订单。';
    return
  }
  host.className='orders';
  a.forEach(o=>{
    const d=document.createElement('article'),t=o.terms||{
    };
    d.className='order';
    d.append(
      orderCell('订单',Object.prototype.hasOwnProperty.call(o,'order_id')?objectValue(o,'order_id'):objectValue(o,'id')),
      orderCell('状态',objectValue(o,'state')),
      orderCell('证券',objectValue(t,'instrument_id')),
      orderCell('方向',objectValue(t,'side')),
      orderCell('数量',objectValue(t,'quantity')),
      orderCell('目标日',objectValue(t,'target_date')),
      orderCell('限价',objectValue(t,'limit_price')),
      orderCell('成交价',fillValue(o,'price','成交价')),
      orderCell('实付费用',fillValue(o,'fees','实付费用'))
    );
    host.append(d)
  })
}
async function submitImport(file,cutoff,button){
  if(!file||file.size>450000)return notice('请选择不超过 450 KB 的 JSON 快照。');
  const payload={document:await file.text(),cutoff};
  return run(`import:${JSON.stringify(payload)}`,button,()=>api('/api/workbench/import',payload));
}
function submitResearch(input,button){
  const payload=JSON.parse(JSON.stringify(input));
  return run(`research:${JSON.stringify(payload)}`,button,()=>api('/api/workbench/research',payload));
}
function initialCashCents(value){
  if(typeof value!=='string'||!/^(?:0|[1-9]\d{0,17})\.\d{2}$/.test(value))return null;
  try{
    const cents=BigInt(value.slice(0,-3))*100n+BigInt(value.slice(-2));
    return cents>0n?cents:null
  }catch{return null}
}
function isCreditAccountState(current=state){
  return current?.account_setup?.account?.account_type==='PAPER_CREDIT'
    || current?.runtime?.ledger?.account_type==='PAPER_CREDIT'
}
function canInitializeAccount(current=state){
  return current?.stage==='ACCOUNT_SETUP_NOT_READY'&&current.account_setup?.status==='NOT_INITIALIZED'&&current.account_setup?.can_initialize===true
}
function canConfigureAccount(current=state){
  return current?.stage==='ACCOUNT_SETUP_NOT_READY'&&current.account_setup?.status==='INITIALIZED'&&['UNCONFIGURED','STALE_DIGEST_REQUIRES_RECONFIGURE'].includes(current.account_configuration?.status)
}
function redirectLegacySimulationSetup(current=state){
  if(isCreditAccountState(current)||(!canInitializeAccount(current)&&!canConfigureAccount(current)))return false;
  notice('新现货账户配置已统一到全市场设置，正在打开设置页。');
  window.location.replace('/app#/setup');
  return true
}
function canAssembleAccount(current=state){
  return current?.stage==='ACCOUNT_SETUP_NOT_READY'&&current.account_setup?.status==='INITIALIZED'&&current.account_configuration?.status==='CONFIGURED'&&['NOT_ASSEMBLED','NEEDS_REASSEMBLY'].includes(current.account_assembly?.status)
}
function canOpenPaper(current=state){
  return current?.stage==='ACCOUNT_SETUP_NOT_READY'&&current.account_assembly?.status==='ASSEMBLED'&&!current.runtime
}
function canBindExecutionPolicy(current=state){
  return current?.stage==='ENGINEERING_VALIDATION'&&!!current.runtime&&!!current.application
    && !current.runtime?.ledger?.policy_bindings?.PAPER_DEFAULT_POLICY
}
async function submitAccountInitialization(initialCash,button){
  if(!canInitializeAccount())return notice('账户初始化当前不可用；请刷新后以服务端状态为准。');
  if(initialCashCents(initialCash)===null)return notice('请输入正数本金，格式为最多 18 位整数加两位小数，例如 100000.00。');
  const payload={initial_cash:initialCash};
  return run(`initialize-account:${initialCash}`,button,k=>api('/api/workbench/initialize_account',{command_key:k,...payload}))
}
function readAccountConfigurationForm(){
  const symbols=$('config-symbols').value.split(',').map(s=>s.trim()).filter(Boolean);
  const tradingDays=$('config-trading-days').value.split(',').map(s=>s.trim()).filter(Boolean);
  const runTimes=$('config-run-times').value.split(',').map(s=>s.trim()).filter(Boolean);
  const scheduleId=$('config-schedule-id').value.trim();
  const scheduleVersion=Number($('config-schedule-version').value);
  const calendarId=$('config-calendar-id').value.trim();
  return {
    strategy_version:$('config-strategy-version').value.trim(),
    policy_id:$('config-policy-id').value.trim(),
    policy_digest:$('config-policy-digest').value.trim(),
    calendar_id:calendarId,
    calendar_digest:$('config-calendar-digest').value.trim(),
    schedule_id:scheduleId,
    schedule_version:scheduleVersion,
    schedule:{
      schedule_id:scheduleId,
      version:scheduleVersion,
      calendar_id:calendarId,
      trading_days:tradingDays,
      run_times:runTimes,
      window_start:$('config-window-start').value.trim(),
      window_end:$('config-window-end').value.trim(),
      freeze_time:$('config-freeze-time').value.trim(),
      max_lateness_seconds:60,
      max_clock_uncertainty_seconds:1,
      timezone:'Asia/Shanghai',
      schema:'AQN-PAPER-SCHEDULE/1'
    },
    symbols,
    model_grant_id:$('config-model-grant-id').value.trim(),
    model_grant_version:Number($('config-model-grant-version').value),
    model_account_id:$('config-model-account-id').value.trim(),
    model_name:$('config-model-name').value.trim(),
    model_provider_id:$('config-model-provider-id').value.trim(),
    data_binding_id:'PAPER-DEFAULT-DATA',
    clock_binding_id:$('config-clock-binding-id').value.trim()
  }
}
// The small selection the derivation action needs.  Blank advanced fields are
// omitted so the backend paper defaults apply instead of an empty value it
// would reject.
function readMinimalAccountConfiguration(){
  const schedule={};
  const scheduleId=$('config-schedule-id').value.trim();
  if(scheduleId)schedule.schedule_id=scheduleId;
  const scheduleVersion=$('config-schedule-version').value.trim();
  if(scheduleVersion&&Number.isFinite(Number(scheduleVersion)))schedule.version=Number(scheduleVersion);
  const calendarId=$('config-calendar-id').value.trim();
  if(calendarId)schedule.calendar_id=calendarId;
  const runTimes=$('config-run-times').value.split(',').map(s=>s.trim()).filter(Boolean);
  if(runTimes.length)schedule.run_times=runTimes;
  [['window_start','config-window-start'],['window_end','config-window-end'],['freeze_time','config-freeze-time']].forEach(([field,id])=>{
    const value=$(id).value.trim();
    if(value)schedule[field]=value
  });
  const minimal={
    symbols:$('config-symbols').value.split(',').map(s=>s.trim()).filter(Boolean),
    strategy_version:$('config-strategy-version').value.trim(),
    model_name:$('config-model-name').value.trim(),
    model_provider_id:$('config-model-provider-id').value.trim(),
    trading_days:$('config-trading-days').value.split(',').map(s=>s.trim()).filter(Boolean)
  };
  if(Object.keys(schedule).length)minimal.schedule=schedule;
  return minimal
}
// The derivation action takes exactly {"minimal": {...}} and no command_key:
// it is read-only, so it carries no command identity, and it must compute the
// digests from the real policy/calendar objects rather than trust a
// browser-supplied placeholder.  Nothing is saved until configure_account.
async function deriveAccountConfiguration(minimal){
  try{
    return await api('/api/workbench/derive_account_configuration',{minimal})
  }catch(e){
    throw Error(`配置派生失败（${e.message}）`)
  }
}
async function submitAccountConfiguration(button){
  if(!canConfigureAccount())return notice('同账户配置当前不可用；请先完成空仓账户初始化。');
  if($('config-mode').value==='manual'){
    const configuration=readAccountConfigurationForm();
    if(!configuration.symbols.length)return notice('请至少填写一个标的。');
    return run(`configure-account:${JSON.stringify(configuration)}`,button,k=>api('/api/workbench/configure_account',{command_key:k,configuration}))
  }
  const minimal=readMinimalAccountConfiguration();
  if(!minimal.symbols.length)return notice('请至少填写一个标的。');
  if(!minimal.trading_days.length)return notice('仓库没有真实交易所日历源，请至少填写一个交易日。');
  if(!minimal.strategy_version||!minimal.model_name||!minimal.model_provider_id)return notice('策略版本、模型名与模型 Provider 必须填写。');
  return run(`derive-account:${JSON.stringify(minimal)}`,button,async k=>{
    const receipt=await deriveAccountConfiguration(minimal);
    const configuration=receipt?.configuration;
    if(!configuration||typeof configuration!=='object'||Array.isArray(configuration))throw Error('配置派生失败（DERIVED_CONFIGURATION_MISSING）');
    // Echo the digests the backend actually computed.
    $('config-policy-digest').value=configuration.policy_digest||'';
    $('config-calendar-digest').value=configuration.calendar_digest||'';
    return api('/api/workbench/configure_account',{command_key:k,configuration})
  })
}
async function submitAccountAssembly(button){
  if(!canAssembleAccount())return notice('同账户装配当前不可用；请先完成初始化并保存配置。');
  const reassembling=state?.account_assembly?.status==='NEEDS_REASSEMBLY';
  const action=reassembling?'reassemble_account':'assemble_account';
  return run(reassembling?'reassemble-account':'assemble-account',button,k=>api(`/api/workbench/${action}`,{command_key:k}))
}
async function submitOpenPaper(button){
  if(!canOpenPaper())return notice('Paper 宿主当前不可打开；请先完成同账户装配并刷新实际状态。');
  return run('open-paper-application',button,k=>api('/api/workbench/open_paper_application',{command_key:k}))
}
async function submitBindExecutionPolicy(button){
  if(!canBindExecutionPolicy())return notice('执行政策当前不可绑定；请先打开同账户 Paper 宿主并刷新实际状态。');
  return run('bind-execution-policy',button,k=>api('/api/workbench/bind_execution_policy',{command_key:k}))
}
function paperRuntimeActions(current){
  const open=$('open-paper-application'),bind=$('bind-execution-policy'),summary=$('paper-runtime-summary');
  const opened=current?.stage==='ENGINEERING_VALIDATION'&&!!current.runtime&&!!current.application;
  const canOpen=canOpenPaper(current),canBind=canBindExecutionPolicy(current);
  open.disabled=!canOpen||inFlightButtons.has(open);
  bind.disabled=!canBind||inFlightButtons.has(bind);
  if(opened){
    summary.textContent=canBind
      ? '同账户 Paper 宿主已打开；请绑定 PAPER_DEFAULT 政策。绑定不授予模型、数据、时钟或用户验收就绪。'
      : '同账户 Paper 宿主与 PAPER_DEFAULT 政策状态已由后端返回；模型、数据、时钟和用户验收仍单独核验。';
  }else if(canOpen)summary.textContent='同账户已装配；点击打开 Paper 宿主，后端将复用同一账户和余额。';
  else summary.textContent='完成同账户装配后，先打开 Paper 宿主，再绑定执行政策。';
}
function historyView(current){
  const host=$('history-list');
  const rows=[];
  if(Array.isArray(current.results)){
    current.results.forEach((item,index)=>{
      rows.push(`研究结果 #${index+1}: ${(item.intents||[]).map(i=>`${i.instrument_id}/${i.action}`).join(', ')||'无意图'}`);
    });
  }
  const ledger=current.runtime?.ledger||current.account_setup?.account;
  if(ledger?.orders&&Object.keys(ledger.orders).length){
    Object.entries(ledger.orders).forEach(([id,order])=>{
      rows.push(`订单 ${id}: ${order.state||'UNKNOWN'} ${order.terms?.side||''} ${order.terms?.instrument_id||''}`);
    });
  }
  if(!rows.length){
    host.className='empty';
    host.textContent='尚无可联合查询的历史事件。';
    return
  }
  host.className='history-list';
  host.replaceChildren(...rows.map(text=>{
    const item=document.createElement('div');
    item.className='history-item';
    item.textContent=text;
    return item
  }))
}
function settingsView(current){
  const config=current.account_configuration;
  const bindings=$('settings-bindings');
  if(config?.status==='CONFIGURED'){
    const body=config.configuration;
    bindings.className='hint';
    bindings.textContent=`策略 ${body.policy_id} · 数据 ${body.data_binding_id} · 时钟 ${body.clock_binding_id} · 模型 ${body.model_name}@${body.model_provider_id} · 标的 ${body.symbols.join(', ')}`;
  }else if(config?.status==='UNCONFIGURED'){
    bindings.className='hint';
    bindings.textContent='尚未保存同账户运行配置；模型/数据/时钟绑定为空。';
  }else{
    bindings.className='hint unknown';
    bindings.textContent='配置状态未知；不会假定已绑定。';
  }
  const gaps=readinessIssues(current),resourcesReady=paperResourcesReady(current);
  $('settings-gap-count').textContent=String(gaps.length);
  const list=$('settings-gap-list');
  const itemsToShow=gaps.length?gaps:[resourcesReady?'运行资源当前无缺口；用户级交易闭环验收仍待通过。':'未能确认运行资源状态；保留未就绪。'];
  list.replaceChildren(...itemsToShow.map(gap=>{
    const li=document.createElement('li');
    li.textContent=gap;
    return li
  }))
}
function simulationView(current){
  const form=$('manual-order-form');
  const help=$('simulation-help');
  form.hidden=true;
  help.textContent='本工程工作台不提供辅助下单接口。买卖与一键平仓请使用交易首页的 Paper 面板；此处展示后端权威运行和账本状态。';
}
function accountSetup(current){
  const form=$('account-setup-form'),summary=$('account-setup-summary'),setup=current.account_setup;
  const configForm=$('account-config-form'),configSummary=$('account-config-summary'),config=current.account_configuration;
  const assemblyForm=$('account-assembly-form'),assemblySummary=$('account-assembly-summary'),assembly=current.account_assembly;
  $('account-setup-panel').hidden=false;
  $('account-setup-nav').hidden=false;
  form.hidden=!canInitializeAccount(current);
  configForm.hidden=!canConfigureAccount(current);
  assemblyForm.hidden=!(canAssembleAccount(current)||assembly?.status==='ASSEMBLED');
  const input=$('initial-cash'),button=$('initialize-account'),configButton=$('save-account-config'),assemblyButton=$('assemble-account');
  button.disabled=!canInitializeAccount(current)||inFlightButtons.has(button);
  configButton.disabled=!canConfigureAccount(current)||inFlightButtons.has(configButton);
  assemblyButton.disabled=!canAssembleAccount(current)||inFlightButtons.has(assemblyButton);
  if(setup.status==='INITIALIZED'){
    input.disabled=true;
    summary.className='account-setup-summary';
    summary.textContent=`账户 ${setup.account.account_id} 已初始化；初始本金 ${setup.account.initial_cash}。运行资源仍未就绪，研究、调度和交易控制保持关闭。`;
    if(config?.status==='CONFIGURED'){
      configSummary.className='account-config-summary';
      configSummary.textContent=`已保存同账户配置（策略 ${config.configuration.policy_id} / 调度 ${config.configuration.schedule_id}@${config.configuration.schedule_version}）。配置不授予真实数据、时钟或模型就绪。`;
    }else if(config?.status==='UNCONFIGURED'){
      configSummary.className='account-config-summary';
      configSummary.textContent='在当前同一账户上保存策略/日历/调度/模型/数据/时钟绑定。不会重建账户或复制余额。';
    }else{
      configSummary.className='account-config-summary unknown';
      configSummary.textContent='配置状态未知；不会假定可用。';
    }
    if(assembly?.status==='ASSEMBLED'){
      assemblySummary.className='account-assembly-summary';
      const gaps=Array.isArray(current.assembled_runtime?.gaps)?current.assembled_runtime.gaps:[];
      const gapText=gaps.length?`仍缺：${gaps.join('、')}。`:'';
      assemblySummary.textContent=`同账户已装配 jobs/session/scheduler（命令 ${assembly.assembly.command_key}）。${gapText}不会自动研究或下单。`;
    }else if(assembly?.status==='NOT_ASSEMBLED'){
      assemblySummary.className='account-assembly-summary';
      assemblySummary.textContent='在当前同一账户上创建 jobs 与 session 文件。不重建账本，不授予运行权限。';
    }else{
      assemblySummary.className='account-assembly-summary unknown';
      assemblySummary.textContent='装配状态未知；不会假定可用。';
    }
  }else if(setup.can_initialize===true){
    input.disabled=false;
    summary.className='account-setup-summary';
    summary.textContent='仅创建空仓 Paper 账本。初始化不会启动研究、自动调度或交易。';
    configSummary.textContent='';
    assemblySummary.textContent='';
  }else{
    input.disabled=true;
    summary.className='account-setup-summary unknown';
    summary.textContent='账户初始化权限未知或未授予；不会假定可用。'
  }
}
async function refresh({announce=false}={}){
  if(refreshing)return false;
  refreshing=true;
  $('refresh').disabled=true;
  try{
    const nextState=normalizeState(await api('/api/workbench'));
    state=nextState;
    if(redirectLegacySimulationSetup(state))return false;
    const synthetic=!!state.validation;
    const productionPaper=isProductionPaper();
    const bootstrap=state.stage==='BOOTSTRAP_NOT_READY';
    const accountSetupPending=state.stage==='ACCOUNT_SETUP_NOT_READY';
    readinessGates(state);
    const resourcesReady=paperResourcesReady(state);
    $('uat').textContent=state.user_paper_uat==='READY'?'已通过':'尚未就绪';
    $('readiness').textContent=accountSetupPending?'账户初始化与运行资源就绪分开：初始化只创建空仓账本，不会启动研究、调度或交易。':resourcesReady?'Paper 运行资源已就绪；自动计划与后台状态见下方。用户级交易闭环仍须单独验收。':state.runtime?'运行层已接入；下方展示实际状态，用户验收仍需独立完成。':'离线核心验证已推进，真实服务、来源证据与可信时间接入仍待完成。';
    if(state.recovery_errors?.length)notice(`部分导入记录无法恢复：\n${state.recovery_errors.join('\n')}`);
    $('model').textContent=synthetic?'合成验证中 · 非真实 AI':state.readiness?.model===true?'已就绪':'查看运行证据';
    $('source').textContent=synthetic?'合成数据 · 不可当作真实来源':state.readiness?.data===true?'运行数据已就绪 · K线仅展示':state.snapshots.length?'已导入 · 未核验':'待核验';
    $('import-form').hidden=synthetic||productionPaper||bootstrap||accountSetupPending;
    const graphResearch=state.graph_research?.enabled===true;
    $('research-form').hidden=synthetic||bootstrap||accountSetupPending||(productionPaper&&!graphResearch);
    $('research-help').textContent=accountSetupPending?'请先查看账户初始化状态；运行资源尚未就绪，数据导入和研究保持关闭。':bootstrap?'当前为只读启动，数据导入和研究尚未开放；请查看上方资源缺口。':synthetic?'此会话使用后端固定合成协议；普通导入与研究表单在此会话中不可用。':productionPaper&&graphResearch?'Paper 主调度仍按就绪条件运行；当前入口可提交受控快照研究，结果只进入研究记录，不直接改变账户、数量或账本。':productionPaper?'Paper 自动主流程由后端计划触发研究、风控与接受；当前资源未提供 Graph 研究入口。':'运行层未接入时不会提交研究。重试会复用同一研究任务编号。';
    const sh=$('snapshots');
    sh.replaceChildren(...state.snapshots.map(snapshotCard));
    if(!state.snapshots.length)sh.textContent='尚无本次会话导入的快照。';
    snapshots(state.snapshots);
    validation(state.validation);
    schedulerSummary(state.scheduler,state.application);
    const rh=$('research-state');
    rh.replaceChildren();
    if(state.validation?.result)rh.append(result(state.validation.result,true));
    else if(Array.isArray(state.graph_records)&&state.graph_records.length)state.graph_records.forEach(r=>{
      const d=document.createElement('article'); d.className='research-result';
      const decision=r.decision||{};
      const evidence=r.graph_evidence||{};
      const h=document.createElement('h3'); h.textContent='TradingAgents Graph 研究记录'; d.append(h);
      line(d,'记录编号',r.record_id); line(d,'标的',r.instrument_id); line(d,'结论',decision.action_bias||'未提供');
      line(d,'置信度',decision.confidence); line(d,'模型来源',`${evidence.execution||'未知'} · ${evidence.model_location||'未知'} · ${evidence.model||'未知'}`);
      line(d,'不可变快照',`${r.snapshot_id} / ${r.revision_id} · ${r.snapshot_hash}`);
      items(d,'数据缺口',evidence.missing_domains||[]); rh.append(d)
    });
    else if(Array.isArray(state.results)&&state.results.length)state.results.forEach(r=>rh.append(result(r,false)));
    else{
      rh.className='empty';
      rh.textContent=accountSetupPending?'账户初始化不会启动研究；模型、数据、时钟和策略资源仍待就绪。':bootstrap?'当前未装配自动研究，尚无研究结果。':synthetic?'使用上方按钮推进合成验证。':productionPaper?'尚无后端自动研究结果；是否运行请查看计划状态和资源缺口。':state.runtime?'请选择快照与标的后提交研究。':'等待模型服务与数据证据接入。'
    }
    if(accountSetupPending)accountSetup(state);
    else { $('account-setup-panel').hidden=true; $('account-setup-nav').hidden=true; }
    paperRuntimeActions(state);
    historyView(state);
    settingsView(state);
    simulationView(state);
    const visibleLedger=state.runtime||accountSetupPending?{ledger:state.runtime?.ledger||state.account_setup?.account}:null;
    orders(visibleLedger);
    ledgerSummary(visibleLedger);
    $('ledger-state').textContent=visibleLedger?.ledger?JSON.stringify(visibleLedger.ledger,null,2):'当前没有接入可操作的账本。';
    syncControls();
    if(announce&&!state.recovery_errors?.length)notice('状态已更新。');
    return true
  }
  catch(e){
    notice(e.message);
    return false
  }
  finally{
    refreshing=false;
    $('refresh').disabled=false
  }
}
$('refresh').addEventListener('click',()=>refresh({announce:true}));
$('research-snapshot').addEventListener('change',symbols);
$('import-form').addEventListener('submit',e=>{
  e.preventDefault();
  submitImport($('snapshot-file').files[0],$('cutoff').value,e.submitter).catch(e=>notice(e.message))
});
$('research-form').addEventListener('submit',e=>{
  e.preventDefault();
  const a=[...document.querySelectorAll('input[name="symbols"]:checked')].map(x=>x.value);
  if(!a.length)return notice('至少选择一个快照中的标的。');
  const t=$('research-task');
  if(!t.value.trim())t.value=key();
  submitResearch({
    snapshot_id:$('research-snapshot').value,task_id:t.value,expires_at:$('research-expiry').value,symbols:a
  },$('research-submit'))
});
$('account-setup-form').addEventListener('submit',e=>{
  e.preventDefault();
  if(redirectLegacySimulationSetup())return;
  submitAccountInitialization($('initial-cash').value,e.submitter||$('initialize-account')).catch(e=>notice(e.message))
});
$('account-config-form').addEventListener('submit',e=>{
  e.preventDefault();
  if(redirectLegacySimulationSetup())return;
  submitAccountConfiguration(e.submitter||$('save-account-config')).catch(e=>notice(e.message))
});
$('account-assembly-form').addEventListener('submit',e=>{
  e.preventDefault();
  submitAccountAssembly(e.submitter||$('assemble-account')).catch(e=>notice(e.message))
});
$('open-paper-application').addEventListener('click',()=>submitOpenPaper($('open-paper-application')).catch(e=>notice(e.message)));
$('bind-execution-policy').addEventListener('click',()=>submitBindExecutionPolicy($('bind-execution-policy')).catch(e=>notice(e.message)));
document.querySelectorAll('[data-control]').forEach(b=>b.addEventListener('click',()=>run(`control:${b.dataset.control}`,b,k=>api(`/api/workbench/${b.dataset.control}`,{
  command_key:k
}))));
$('research-task').value=key();
refresh();
