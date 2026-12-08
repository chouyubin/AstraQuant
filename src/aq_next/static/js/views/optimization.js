// Profile-bound multi-period optimization UI. Server owns every result and limit.
import { post } from '../api.js';
import { notice } from '../components.js';
import { esc } from '../terminal/format.js';
import { getState, refresh, subscribe } from '../terminal/store.js';
import { retryCommandKey, completeCommandIntent } from '../terminal/command.js';
import { renderHistorySourceChain, renderResearchExecution } from '../backtest-report-export.js';
const sessions = new Map();
let reportAccountId = null;
let reportConfigurationScope = null;
let reportAccountGeneration = 0;
let strategySwitchOutcomeUnknownCheck = () => false;
const OPTIMIZATION_CREATE_INTENT = 'create-strategy-optimization-batch';
const OPTIMIZATION_CREATE_PATH = '/api/workbench/create_strategy_optimization_batch';
const labels = { QUEUED:'已排队', RUNNING:'登记为运行中', WAITING_FOR_APPROVAL:'等待本人选择', OPTIMIZATION_LIMIT_REACHED:'已达本批优化上限', APPROVED_PENDING_ACTIVATION:'已保存本人选择', BLOCKED:'存在缺口', FAILED:'失败', COMPLETED:'已完成' };
const fieldLabels={before:'修改前',after:'修改后',exclude_symbols:'排除股票',research_universe_max:'每轮标的上限',total:'合计',currency:'币种',status:'状态',reason_code:'原因',return_pct:'收益率',provider_id:'数据来源',start_date:'开始日期',end_date:'结束日期',basis:'口径',instrument_id:'证券',source:'来源'};
Object.assign(fieldLabels,{max_position_lots:'单标的持仓上限（手）',max_cash_fraction:'每笔订单现金上限比例',minimum_listing_calendar_months:'上市满自然月门槛（BUY/ADD）',max_position_lots_by_instrument:'各证券持仓上限（手）',max_position_shares_by_instrument:'各证券持仓上限（股）',research_interval_minutes:'研究间隔（分钟）',market_observation_interval_seconds:'行情观察间隔（秒）'});
const proposalFieldLabels={max_position_lots:'单标的持仓上限（手）',max_cash_fraction:'每笔现金比例',minimum_listing_calendar_months:'上市满自然月门槛（BUY/ADD）',exclude_symbols:'排除股票范围',research_universe_max:'每轮研究标的上限'};
const value = v => v === null || v === undefined ? '未知' : esc(v);
const read = (root,id) => String(root.querySelector(`#${id}`)?.value ?? '').trim();
function account(state) { return state?.account_setup?.account?.account_id || ''; }
function optimizationConfigurationScope(state) {
  return JSON.stringify({
    account_id: account(state),
    configuration_digest: state?.account_configuration?.configuration?.digest ?? null,
    workspace_configuration_digest: state?.strategy_workspace?.executable_presets?.configuration_digest ?? null,
    preset_configuration_digest: state?.executable_presets?.configuration_digest ?? null,
  });
}
function observeReportAccount(state) {
  const id = account(state);
  const scope = optimizationConfigurationScope(state);
  if (id !== reportAccountId || scope !== reportConfigurationScope) {
    const previous = sessions.get(reportAccountId);
    if (previous) {
      previous.createSubmitting = false;
      previous.resumeSubmitting = false;
      previous.createRequestSeq++;
      previous.resumeRequestSeq++;
      if (previous.result) previous.resumeReadRequired = true;
      if (previous.result) previous.resultReadRequired = true;
      previous.reports.clear();
      previous.reportRequests.clear();
      previous.reportRevision++;
      previous.exportFeedback='';
      previous.historyPage=null;
      previous.historyCursors=[null];
      previous.historyIndex=0;
      previous.historyWarnings=[];
      previous.historyRequestSeq++;
      previous.confirmedChoiceIdentity = null;
      previous.paperFeedback = null;
    }
    reportAccountId = id;
    reportConfigurationScope = scope;
    reportAccountGeneration++;
  }
}
subscribe(observeReportAccount);
function savedStrategyVersions(state) {
  const strategy = state?.strategy_workspace?.strategy;
  if (!strategy || !Array.isArray(strategy.versions)) return [];
  const strategyId = typeof strategy.strategy_id === 'string' ? strategy.strategy_id : 'STRAT-DEFAULT';
  return strategy.versions.filter(item => isRecord(item)
    && item.strategy_id === strategyId
    && typeof item.version_id === 'string' && item.version_id.trim().length > 0);
}
function strategyVersionBindingReady(state) {
  return state?.strategy_optimization?.capabilities?.strategy_version_binding === true;
}
function strategyChoiceIdentity(state, parentPresetDigest, strategyVersion) {
  return JSON.stringify({
    account_id: account(state),
    configuration_digest: configurationDigest(state),
    parent_preset_digest: parentPresetDigest || null,
    strategy_version: strategyVersion || null,
  });
}
function optimizationFormSnapshot(root) {
  const intervals = [];
  for (let i = 0; i < 4; i += 1) {
    intervals.push({
      kind: read(root, `opt-kind-${i}`),
      start_date: read(root, `opt-start-${i}`),
      end_date: read(root, `opt-end-${i}`),
    });
  }
  return {
    title: read(root, 'opt-title'),
    parent_preset_digest: read(root, 'opt-parent'),
    strategy_version: read(root, 'opt-strategy-version'),
    goal_description: read(root, 'opt-goal'),
    symbols: read(root, 'opt-symbols'),
    initial_cash: read(root, 'opt-cash'),
    data_binding_id: read(root, 'opt-data'),
    target_return_pct: read(root, 'opt-return'),
    max_drawdown_pct: read(root, 'opt-drawdown'),
    intervals,
  };
}
const homeRecommendationKey = id => `aqn:home-optimization-recommendation:${encodeURIComponent(id)}`;
const recommendationFields = ['account_id','goal_description','intervals','max_drawdown_pct','missing_fields','model_source','schema','source','source_context','status','symbols','target_return_pct','title'];
const sourceContextFields = ['account_id','account_symbols','backtest_symbols','configuration_digest','configuration_schema','data_binding_id','initial_cash','strategy_version'];
function configurationDigest(state) {
  return state?.account_configuration?.configuration?.digest
    ?? state?.strategy_workspace?.executable_presets?.configuration_digest
    ?? state?.executable_presets?.configuration_digest
    ?? null;
}
function isRecord(value) { return Boolean(value) && typeof value === 'object' && !Array.isArray(value); }
function validHomeRecommendation(value, state) {
  if (!isRecord(value) || Object.keys(value).sort().join('|') !== recommendationFields.sort().join('|')
    || value.schema !== 'AQN-STRATEGY-OPTIMIZATION-RECOMMENDATION/1'
    || value.source !== 'MODEL_HOME_CHAT' || value.account_id !== account(state)
    || !['NEEDS_INPUT','READY_TO_LOAD'].includes(value.status)) return false;
  const source = value.source_context;
  if (!isRecord(source) || Object.keys(source).sort().join('|') !== sourceContextFields.sort().join('|')
    || source.account_id !== value.account_id
    || typeof source.configuration_digest !== 'string'
    || source.configuration_digest !== configurationDigest(state)
    || typeof source.configuration_schema !== 'string' || !source.configuration_schema
    || !Array.isArray(source.account_symbols) || !Array.isArray(source.backtest_symbols)
    || source.backtest_symbols.some(symbol => typeof symbol !== 'string' || !/^\d{6}\.(SH|SZ|BJ)$/.test(symbol))) return false;
  if (!isRecord(value.model_source) || Object.keys(value.model_source).sort().join('|') !== ['evidence_origin','model','provider_id'].sort().join('|')
    || Object.values(value.model_source).some(item => item !== null && typeof item !== 'string')) return false;
  if (value.title !== null && typeof value.title !== 'string') return false;
  if (value.goal_description !== null && typeof value.goal_description !== 'string') return false;
  if (value.target_return_pct !== null && (typeof value.target_return_pct !== 'string' || !/^-?\d{1,8}(?:\.\d{1,4})?$/.test(value.target_return_pct))) return false;
  if (value.max_drawdown_pct !== null && (typeof value.max_drawdown_pct !== 'string' || !/^\d{1,8}(?:\.\d{1,4})?$/.test(value.max_drawdown_pct)
    || Number(value.max_drawdown_pct) > 100)) return false;
  if (!Array.isArray(value.symbols) || value.symbols.some(symbol => !source.backtest_symbols.includes(symbol))
    || new Set(value.symbols).size !== value.symbols.length) return false;
  if (!Array.isArray(value.intervals) || value.intervals.length < 2 || value.intervals.length > 4) return false;
  for (let index = 0; index < value.intervals.length; index += 1) {
    const row = value.intervals[index];
    if (!isRecord(row) || Object.keys(row).sort().join('|') !== ['data_binding_id','end_date','interval_id','kind','start_date'].sort().join('|')
      || row.interval_id !== `period-${index + 1}`
      || !['IN_SAMPLE','OUT_OF_SAMPLE'].includes(row.kind)
      || (row.start_date !== null && !/^\d{4}-\d{2}-\d{2}$/.test(row.start_date))
      || (row.end_date !== null && !/^\d{4}-\d{2}-\d{2}$/.test(row.end_date))
      || (row.start_date && row.end_date && row.start_date > row.end_date)
      || row.data_binding_id !== source.data_binding_id) return false;
  }
  if (!Array.isArray(value.missing_fields) || value.missing_fields.some(code => typeof code !== 'string')
    || new Set(value.missing_fields).size !== value.missing_fields.length) return false;
  return true;
}
function takeHomeRecommendation(state) {
  const id = account(state);
  if (!id) return { suggestion: null, error: null };
  const key = homeRecommendationKey(id);
  let raw = null;
  try { raw = sessionStorage.getItem(key); sessionStorage.removeItem(key); } catch { return { suggestion: null, error: '无法读取首页建议；请从首页重新载入。' }; }
  if (raw == null) return { suggestion: null, error: null };
  try {
    const suggestion = JSON.parse(raw);
    if (!validHomeRecommendation(suggestion, state)) return { suggestion: null, error: '首页建议与当前账户或配置版本不匹配，未载入。' };
    return { suggestion, error: null };
  } catch {
    return { suggestion: null, error: '首页建议格式无效，未载入。' };
  }
}
function context(state) {
  const id=account(state);
  if (!sessions.has(id)) {
    let batchId='';
    try { batchId=sessionStorage.getItem(`aqn:optimization:${id}`) || ''; } catch {}
    let createPending = null;
    try {
      const stored = JSON.parse(sessionStorage.getItem(`aqn:optimization-create-pending:${encodeURIComponent(id)}`) || 'null');
      if (stored?.account_id === id && isRecord(stored.body) && isRecord(stored.form)) createPending = stored;
    } catch {}
    sessions.set(id,{accountId:id,batchId,result:null,resultReadRequired:false,reports:new Map(),reportRequests:new Map(),reportRevision:0,batchRequestSeq:0,exportFeedback:'',suggestion:null,suggestionError:null,suggestionRevision:0,historyPage:null,historyWarnings:[],historyCursors:[null],historyIndex:0,historyRequestSeq:0,historyGeneration:null,historyPageSequence:0,createPendingBody:createPending?.body||null,createPendingForm:createPending?.form||null,createPendingScope:typeof createPending?.configuration_scope==='string'?createPending.configuration_scope:null,createOutcomeUnknown:Boolean(createPending),createSubmitting:false,createRequestSeq:0,resumeSubmitting:false,resumeRequestSeq:0,resumeReadRequired:false,confirmedChoiceIdentity:null});
  }
  return sessions.get(id);
}
export function setStrategySwitchOutcomeUnknownCheck(check) {
  strategySwitchOutcomeUnknownCheck = typeof check === 'function' ? check : () => false;
}

export function selectedOptimizationReviewIdentity(state) {
  observeReportAccount(state);
  const ctx=context(state), batch=ctx.result;
  if (ctx.resultReadRequired) return null;
  const selected = batch?.account_id===account(state)
    && batch.status==='APPROVED_PENDING_ACTIVATION'
    && batch.candidates?.some(c=>c.preset_digest===batch.selected_preset_digest
      && candidateIntervalsComplete(batch,c));
  return selected
    ? { account_id: batch.account_id, batch_id: batch.batch_id, preset_digest: batch.selected_preset_digest }
    : null;
}

export function selectedOptimizationPreset(state) {
  return selectedOptimizationReviewIdentity(state)?.preset_digest ?? null;
}
function accept(state,result) {
  if (!result || result.account_id !== account(state) || result.schema !== 'AQN-STRATEGY-OPTIMIZATION-BATCH/1') throw new Error('优化结果与当前账户不一致。');
  const ctx=context(state);
  if (ctx.result?.batch_id !== result.batch_id) {
    ctx.reports.clear();
    ctx.reportRequests.clear();
    ctx.reportRevision++;
  }
  ctx.exportFeedback='';
  ctx.result=result; ctx.batchId=result.batch_id;
  if(result.mode==='PAPER_FEEDBACK') {
    const fb=feedbackContext(ctx);fb.batchId=result.batch_id;
    try { sessionStorage.setItem(`aqn:paper-feedback:${encodeURIComponent(account(state))}`,result.batch_id); } catch {}
  }
  ctx.resultReadRequired=false;
  ctx.resumeReadRequired=false;
  if (account(getState()) === account(state)) {
    for (const id of ['opt-batch','paper-feedback-batch']) {
      const field=document.getElementById(id); if(field) field.value=result.batch_id;
    }
  }
  try { sessionStorage.setItem(`aqn:optimization:${account(state)}`,result.batch_id); } catch {}
  return result;
}
function pct(v) { return v == null ? '未知' : `${value(v)}%`; }
function readable(obj) {
  if (obj == null) return '未知';
  if (Array.isArray(obj)) return obj.length ? obj.map(readable).join('；') : '无';
  if (typeof obj === 'object') return Object.keys(obj).length ? Object.entries(obj).map(([k,v])=>`${esc(fieldLabels[k]||k)}：${readable(v)}`).join('；') : '未知';
  return value(obj);
}
function downloadJson(text, filename) {
  let url = null;
  let link = null;
  try {
    url = URL.createObjectURL(new Blob([text], { type: 'application/json;charset=utf-8' }));
    link = document.createElement('a');
    link.href = url;
    link.download = filename;
    document.body?.append(link);
    link.click();
  } finally {
    link?.remove();
    if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
  }
}
function reportBelongsToBatch(ctx, accountId, batchId, id) {
  const batch = ctx.result;
  return Boolean(!ctx.resultReadRequired && accountId && batch?.schema === 'AQN-STRATEGY-OPTIMIZATION-BATCH/1'
    && batch.account_id === accountId && batch.batch_id === batchId && ctx.batchId === batchId
    && typeof id === 'string' && id
    && batch.candidates?.some(candidate => candidate.results?.some(row => row.backtest_id === id)));
}
function validateFullReport(report, id, accountId) {
  const fields = ['schema_version','backtest_id','request_key','evidence_label','status','stopped',
    'failure_code','period','initial_cash','final_equity','return_pct','daily_equity','orders',
    'fills','fees','decisions','provider_id','data_gap','coverage','discarded_after_stop','finished_at'];
  if (!isRecord(report) || !fields.every(field => Object.hasOwn(report, field))
    || report.schema_version !== 1 || report.backtest_id !== id
    || (Object.hasOwn(report, 'account_id') && report.account_id !== accountId)
    || report.evidence_label !== 'CONTROLLED/REPLAY'
    || !['COMPLETED','FAILED','STOPPED'].includes(report.status)
    || report.stopped !== (report.status === 'STOPPED')
    || !isRecord(report.period) || typeof report.period.start_date !== 'string'
    || typeof report.period.end_date !== 'string' || !isRecord(report.coverage)
    || (report.fees !== null && !isRecord(report.fees))
    || !['daily_equity','orders','fills','decisions','data_gap'].every(field =>
      Array.isArray(report[field]) && report[field].every(isRecord))) {
    throw new Error('回测报告身份不一致或缺少完整内容；未载入或下载。');
  }
  return report;
}
function reportTriggerBatchMatches(trigger, batchId) {
  const requested = trigger.getAttribute('data-batch-id');
  return requested == null || requested === batchId;
}
async function readOptimizationReport(trigger) {
  const state = getState(), accountId = account(state), ctx = context(state);
  observeReportAccount(state);
  const batchId = ctx.batchId, id = trigger.getAttribute('data-backtest-id');
  if (!reportBelongsToBatch(ctx, accountId, batchId, id) || !reportTriggerBatchMatches(trigger, batchId)) {
    throw new Error('回测不属于当前账户已读取的批次。');
  }
  observeReportAccount(state);
  const request = { generation: reportAccountGeneration, revision: ctx.reportRevision };
  ctx.reportRequests.set(id, request);
  const current = () => {
    const latest = getState();
    observeReportAccount(latest);
    return request.generation === reportAccountGeneration && account(latest) === accountId
      && context(latest) === ctx && ctx.reportRevision === request.revision
      && ctx.reportRequests.get(id) === request && reportBelongsToBatch(ctx, accountId, batchId, id);
  };
  try {
    let report, source = 'ACTIVE';
    try {
      report = await post('/api/workbench/backtest_report', {backtest_id:id});
    } catch (error) {
      if (!current()) return null;
      // HTTP error text can include diagnostics. Only the owner's exact code
      // permits looking in the original retention archive.
      const code = error?.body?.code ?? error?.body?.error_code ?? error?.code;
      if (code !== 'BACKTEST_RUN_NOT_FOUND') throw error;
      source = 'ARCHIVED';
      report = await post('/api/workbench/backtest_archived_report', {backtest_id:id});
    }
    if (!current()) return null;
    validateFullReport(report, id, accountId);
    ctx.reports.set(id, {report, accountId, batchId, source});
    await refresh();
    return report;
  } catch (error) {
    if (!current()) return null;
    throw error;
  } finally {
    if (ctx.reportRequests.get(id) === request) ctx.reportRequests.delete(id);
  }
}
export function optimizationRequest(root) {
  const state = getState() || {};
  const ctx = context(state);
  if (ctx.createOutcomeUnknown && isRecord(ctx.createPendingBody)) {
    if (ctx.createPendingBody.mode === 'PAPER_FEEDBACK') throw new Error('请在实际模拟反馈入口核对原请求。');
    if (ctx.createPendingScope !== optimizationConfigurationScope(state)) {
      throw new Error('原创建请求的配置身份未知或已变化；保留原请求，请先读取历史批次核对，不能在当前配置下重发。');
    }
    return JSON.parse(JSON.stringify(ctx.createPendingBody));
  }
  const title=read(root,'opt-title'), description=read(root,'opt-goal');
  if (!title || !description) throw new Error('请填写批次名称和本人确认的目标。');
  if (!root.querySelector('#opt-confirm')?.checked) throw new Error('请本人确认研究目标和区间后开始。');
  const symbols=read(root,'opt-symbols').split(/[，,\s]+/).filter(Boolean);
  const cash=read(root,'opt-cash'), data=read(root,'opt-data');
  if (!symbols.length || !/^\d+(?:\.\d{1,2})?$/.test(cash) || !/[1-9]/.test(cash) || !data) throw new Error('请填写研究股票、正数模拟本金和历史数据绑定。');
  const intervals=[];
  for (let i=0;i<4;i++) {
    const start=read(root,`opt-start-${i}`), end=read(root,`opt-end-${i}`);
    if (!start && !end) continue;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(start) || !/^\d{4}-\d{2}-\d{2}$/.test(end) || start>end) throw new Error('请完整填写每个区间的开始和结束日期。');
    intervals.push({interval_id:`period-${i+1}`,kind:read(root,`opt-kind-${i}`),symbols,start_date:start,end_date:end,initial_cash:cash,data_binding_id:data});
  }
  if (intervals.length<2 || !intervals.some(x=>x.kind==='IN_SAMPLE') || !intervals.some(x=>x.kind==='OUT_OF_SAMPLE')) throw new Error('至少填写一个样本内区间和一个样本外区间。');
  const lastIn=intervals.filter(x=>x.kind==='IN_SAMPLE').map(x=>x.end_date).sort().at(-1);
  if (intervals.some(x=>x.kind==='OUT_OF_SAMPLE' && x.start_date<=lastIn)) throw new Error('样本外区间必须晚于全部样本内区间。');
  const min=read(root,'opt-return'), max=read(root,'opt-drawdown');
  if (![min,max].every(x=>/^-?\d+(?:\.\d+)?$/.test(x)) || Number(max)<0 || Number(max)>100) throw new Error('请填写收益目标和0到100之间的最大回撤目标。');
  const parentDigest=read(root,'opt-parent');
  const presetProjection=state.executable_presets ?? state.strategy_workspace?.executable_presets;
  const presets=(presetProjection?.versions ?? presetProjection?.presets ?? []).filter(item => isRecord(item)
    && item.account_id===account(state) && typeof item.preset_digest==='string' && item.preset_digest
    && typeof item.strategy_version==='string' && item.strategy_version);
  const parentPreset=parentDigest ? presets.find(item=>item.preset_digest===parentDigest) : null;
  if (parentDigest && !parentPreset) throw new Error('父预设已不在当前账户列表中，请重新选择。');
  const strategyVersion=read(root,'opt-strategy-version');
  const savedVersions=savedStrategyVersions(state);
  if (!strategyVersion || !savedVersions.some(item=>item.version_id===strategyVersion)) {
    throw new Error('请选择当前同一账户已保存的策略版本。');
  }
  const expectedVersion=parentPreset?.strategy_version
    ?? state.account_configuration?.configuration?.strategy_version;
  if (typeof expectedVersion!=='string' || !expectedVersion || strategyVersion!==expectedVersion) {
    throw new Error('父预设与策略版本不一致；请选择该父预设绑定的已保存策略版本。');
  }
  if (!strategyVersionBindingReady(state)) {
    throw new Error('优化服务尚未确认支持已保存策略版本绑定；本次不会提交不受支持的 strategy_version 字段。');
  }
  const choiceIdentity=strategyChoiceIdentity(state,parentDigest,strategyVersion);
  if (ctx.confirmedChoiceIdentity!==choiceIdentity) {
    throw new Error('账户、父预设或策略版本选择已变化；请重新核对并勾选本人确认。');
  }
  const body={title,user_confirmed:true,goal:{description,criteria:[{scope:'OUT_OF_SAMPLE',metric:'return_pct',operator:'>=',value:min},{scope:'ALL',metric:'max_drawdown_pct',operator:'<=',value:max}]},intervals};
  if(parentDigest) body.parent_preset_digest=parentDigest;
  body.strategy_version=strategyVersion;
  return body;
}
function feeSummary(fees) {
  const reported=fees?.report ?? fees;
  return reported?.status==='REPORTED' && reported.total != null
    ? `${value(reported.total)} ${value(reported.currency ?? 'CNY')}` : '未知';
}
function benchmarkSummary(benchmark) {
  if (!benchmark) return '未提供基准来源';
  const method=benchmark.method==='EQUAL_WEIGHT_BUY_AND_HOLD_PRICE_RETURN'
    ? '初始股票池等权买入持有价格收益（未复权、不扣费用）'
    : '基准口径未确认';
  return `${method}；${benchmark.status==='AVAILABLE'?'数据可用':'数据不可用'}；来源：${value(benchmark.source_provider_id ?? benchmark.data_binding_id)}；${value(benchmark.start_date)} 至 ${value(benchmark.end_date)}${benchmark.reason_code?`；原因：${esc(benchmark.reason_code)}`:''}`;
}
function researchExecutionComplete(coverage) {
  if (!isRecord(coverage) || !Object.hasOwn(coverage,'research_execution')) return false;
  const execution=coverage.research_execution;
  if (!isRecord(execution)) return false;
  if (execution.mode==='LEGACY_SINGLE_CLIENT') return false;
  return execution.mode==='FIVE_ROLE_TEAM' && Array.isArray(execution.rounds) && execution.rounds.length>0
    && Number.isInteger(execution.completed_team_rounds) && execution.completed_team_rounds===execution.rounds.length
    && execution.rounds.every(row=>isRecord(row) && row.five_role_execution_completed===true
      && row.run_status==='COMPLETED' && row.record_status==='RECORDED'
      && ['COMPLETED','SUCCEEDED'].includes(row.status));
}
function candidateIntervalsComplete(batch,candidate) {
  if (batch.mode === 'PAPER_FEEDBACK') {
    // Only a server-produced evidence snapshot with exact references can be
    // displayed as selectable. Selection and activation reverify it server-side.
    const e=batch.paper_feedback, refs=candidate.evidence_refs;
    return e?.schema==='AQN-PAPER-FEEDBACK-EVIDENCE/1' && e.account_id===batch.account_id
      && e.strategy_version===batch.strategy_version
      && /^sha256:[0-9a-f]{64}$/.test(e.evidence_digest || '')
      && /^sha256:[0-9a-f]{64}$/.test(e.configuration_digest || '')
      && e.authority==='OBSERVATION_ONLY_REQUIRES_USER_APPROVAL'
      && e.improvement==='NOT_EVALUATED' && candidate.improvement==='NOT_EVALUATED'
      && e.research?.data_origin==='OBSERVED_FREE'
      && [e.review?.review_id,e.summary?.summary_id,e.research?.run_id].every(id=>typeof id==='string' && id.length>0)
      && refs?.review_id===e.review.review_id && refs?.summary_id===e.summary.summary_id
      && refs?.run_id===e.research.run_id;
  }
  if (!Array.isArray(batch.intervals)
      || !batch.intervals.length || !Array.isArray(candidate.results)
      || candidate.results.length!==batch.intervals.length) return false;
  const intervalIds=batch.intervals.map(row=>row?.interval_id);
  const resultIds=candidate.results.map(row=>row?.interval_id);
  return intervalIds.every(id=>typeof id==='string' && id.length>0)
    && new Set(intervalIds).size===intervalIds.length
    && new Set(resultIds).size===resultIds.length
    && candidate.results.every(row=>isRecord(row) && intervalIds.includes(row.interval_id)
      && row.status==='COMPLETED' && Array.isArray(row.data_gap) && row.data_gap.length===0
      && researchExecutionComplete(row.coverage));
}
function canApprove(batch,candidate) {
  return candidate.selection?.allowed===true && candidateIntervalsComplete(batch,candidate);
}
const resumeModeMessages = {
  REUSE_DURABLE_PAPER_FEEDBACK: '沿原批次核对证据并补齐候选；已有提案只复用，模型请求结果未知时不会重发。',
  CONTINUE: '从原批次进度继续；仍在运行的回测继续等待原任务。',
  READ_BACKTEST: '读取原回测任务的状态与报告，不重新提交该回测。',
  REPLAY_PRESET: '按原创建命令核对或补齐初始预设，保留已有结果。',
  REUSE_PROPOSAL: '复用已保存提案补齐候选，不再次请求模型生成同一提案。',
  REPLAY_SUBMISSION: '沿原回测请求标识核对或继续提交，不另建同一区间任务。',
  RECORD_MODEL_OUTCOME: '原优化任务已停止时，仅将原模型请求记录为结果未明，保留调用与费用；任务仍在运行时只读取状态。不会再次请求模型或提交回测，可审阅已有完整候选。',
};
function resumeControl(ctx, state) {
  const recording=ctx.result?.resume?.mode==='RECORD_MODEL_OUTCOME';
  if (ctx.resumeSubmitting) return {allowed:false,message:recording?'中断结果记录请求正在处理中，请等待原请求返回。':'继续请求正在处理中，请等待原请求返回。',label:recording?'正在记录…':'正在继续…'};
  if (ctx.resumeReadRequired) return {allowed:false,message:recording?'上次记录请求的结果尚未确认，请先读取原批次结果。':'上次继续请求的结果尚未确认，请先读取原批次结果，再核对是否可以继续。'};
  const batch=ctx.result;
  if (!batch || batch.account_id!==account(state) || batch.batch_id!==ctx.batchId) {
    return {allowed:false,message:'请先读取当前账户的批次结果，核对服务端给出的继续条件。'};
  }
  const resume=batch.resume;
  if (!isRecord(resume) || typeof resume.allowed!=='boolean'
      || typeof resume.mode!=='string' || typeof resume.reason_code!=='string') {
    return {allowed:false,message:'当前结果未提供可识别的继续条件，请重新读取结果；条件仍缺失时无法继续。'};
  }
  if (resume.allowed===true && Object.hasOwn(resumeModeMessages,resume.mode)) {
    return {allowed:true,message:resumeModeMessages[resume.mode],label:recording?'记录中断结果':'继续原批次'};
  }
  const reasons={
    OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED: '原模型请求是否完成尚未确认，不能重新发送。请保留本批记录并核对原调用结果。',
    OPTIMIZATION_RECOVERY_NOT_SAFE: '现有记录不足以确认可以安全继续，本批保持现状。请保留结果及诊断信息，先处理原阻塞。',
    OPTIMIZATION_ARCHIVE_CAPACITY_REACHED: '本批记录已接近可继续写入的上限，保留原结果，当前不能继续；可审阅已保存记录。',
    OPTIMIZATION_BATCH_FINISHED: '本批已进入结果审阅或完成阶段，无需继续计算。可审阅已有结果，再由本人选择符合条件的候选。',
  };
  return {allowed:false,message:reasons[resume.reason_code] || '服务端未允许继续此批次，或继续方式尚不能识别。请保留原结果并核对诊断信息。'};
}
function resumeGuidanceMarkup(ctx,state) {
  const control=resumeControl(ctx,state), resume=ctx.result?.resume;
  return `<div class="optimization-resume-guidance" role="status"><p>${esc(control.message)}</p>
    ${ctx.result?`<p class="field-hint">继续沿用本批记录和最多${ctx.result.mode==='PAPER_FEEDBACK'?'1次提案':'3次优化'}上限，已有调用与费用不重置，未知费用仍待核对。继续计算不代表本人选择或策略生效。</p>`:''}
    ${isRecord(resume)?`<details><summary>继续条件的诊断信息</summary><p>服务端允许继续：${resume.allowed===true?'是':resume.allowed===false?'否':'未知'}；方式：${value(resume.mode)}；原因：${value(resume.reason_code)}</p></details>`:''}
  </div>`;
}
function proposalFailure(batch) {
  return ['BLOCKED','FAILED'].includes(batch?.status)
    && typeof batch.reason_code==='string' && /PROPOSAL/.test(batch.reason_code);
}
function proposalFeedbackMarkup(batch) {
  const feedback=batch?.proposal_feedback;
  if (!isRecord(feedback)) return '';
  const supported=Array.isArray(feedback.supported_fields)
    ? [...new Set(feedback.supported_fields.filter(item=>typeof item==='string'))].slice(0,12) : [];
  const unsupported=Array.isArray(feedback.unsupported_items)
    ? [...new Set(feedback.unsupported_items.filter(item=>typeof item==='string' && item.trim()))].slice(0,12) : [];
  const message=typeof feedback.message==='string' && feedback.message.trim()
    ? `<p>${esc(feedback.message)}</p>` : '';
  const failure=proposalFailure(batch);
  return `<section class="card card-muted optimization-proposal-feedback" aria-label="优化提案反馈">
    <h4>本批提案反馈</h4>
    ${message}
    <p>以下字段由本批服务端回执列为可执行提案参数：</p>
    ${supported.length
      ? `<ul>${supported.map(field=>`<li>${esc(proposalFieldLabels[field]||fieldLabels[field]||field)} <code>${esc(field)}</code></li>`).join('')}</ul>`
      : '<p class="field-hint">服务端没有列出可支持字段。</p>'}
    ${unsupported.length
      ? `<p>本次未支持的提案内容：</p><ul>${unsupported.map(item=>`<li>${esc(item)}</li>`).join('')}</ul>`
      : '<p class="field-hint">服务端未列出具体未支持项。</p>'}
    <p class="field-hint">自然语言策略说明或保存的文本版本不会直接成为可执行策略；只有上列结构化参数会进入候选回测。</p>
    ${failure&&!isRecord(batch.optimization_issue)?'<p class="lock-hint" role="status">本次新提案未成功。之前已完成全部区间且无数据缺口的候选，仅在服务端允许时可由本人选择；原失败与费用记录继续保留。</p>':''}
  </section>`;
}
function optimizationIssueMarkup(batch) {
  const issue=batch.optimization_issue;
  if (!isRecord(issue)) return '';
  const message=issue.phase==='MODEL_OUTCOME_UNRESOLVED'
    ? '后续优化的模型请求结果尚未确认，不能重新发送原请求。'
    : issue.phase==='MODEL_PROPOSAL_FAILED'
      ? '后续优化的新提案未成功。'
      : '本批保留一项优化问题，当前结果未说明该问题已解决。';
  return `<section class="card card-muted optimization-issue" aria-label="保留的优化问题"><h4>保留的优化问题</h4>
    <p>${esc(message)}之前已完成全部区间且无数据缺口的候选，仅在服务端允许时可由本人选择。</p>
    <p class="field-hint">保存选择不会清除原失败、未知调用或费用记录，也不表示模型已恢复。策略生效仍需读取下一轮变更预览并由本人批准。</p>
    <details><summary>原优化问题的诊断信息</summary><p>原状态：${value(labels[issue.status]||issue.status)}；阶段：${value(issue.phase)}；原因：${value(issue.reason_code)}</p></details>
  </section>`;
}
export function configurationSummary(report) {
  if (report?.schema!=='AQN-BACKTEST-STRATEGY-CONFIGURATION-REPORT/1') return '<p class="field-hint">本次回测未提供可识别的候选参数绑定记录，实际参数与应用范围未知。</p>';
  const app=report.application||{};
  const cadence=app.cadence_fields||{};
  return `<details><summary>本区间实际参数与应用范围</summary><p>来源：${value(report.source)}；预设 v${value(report.preset_version)}</p><p>请求参数：${readable(report.requested_parameters)}</p><p>回测配置：${readable(report.effective_parameters)}</p><p>已应用参数：${Array.isArray(app.applied_fields)?app.applied_fields.map(k=>esc(fieldLabels[k]||k)).join('、')||'无':'未知'}；沿用默认值：${Array.isArray(app.preset_defaults_used)?app.preset_defaults_used.map(k=>esc(fieldLabels[k]||k)).join('、')||'无':'未知'}</p><p>本次差异：${readable(report.field_diff)}</p><p class="field-hint">${['research_interval_minutes','market_observation_interval_seconds'].map(k=>`${esc(fieldLabels[k])}：${cadence[k]==='BOUND_TO_PAPER_APPLICATION_SPEC_NOT_EXERCISED_BY_DAILY_REPLAY'?'已绑定配置，但日线回放未实际验证此频率':'应用范围未知'}`).join('；')}。参数绑定不代表运行账户已采用该候选。</p></details>`;
}
function selectedCandidateLifecycle(state, batch) {
  const selected = batch?.selected_preset_digest;
  const projection = state?.executable_presets ?? state?.strategy_workspace?.executable_presets;
  const bound = typeof selected === 'string' && selected
    && projection?.schema === 'AQN-PAPER-EXECUTABLE-PRESETS/1'
    && projection.account_id === account(state);
  if (bound && isRecord(projection.active_reference)
      && projection.active_reference.preset_digest === selected) {
    return {label:'已选候选当前已生效',message:'原账户调度状态确认该候选已生效，现仓由该策略接管。',canPreview:false};
  }
  if (bound && isRecord(projection.pending_reference)
      && projection.pending_reference.preset_digest === selected) {
    return {label:'已批准，等待下一轮生效',message:'原账户调度状态已记录该候选的切换预约，等待指定研究轮生效。',canPreview:false};
  }
  if (!batch.candidates?.some(c=>c.preset_digest===selected && candidateIntervalsComplete(batch,c))) {
    return {label:'已保存的选择待核对',message:batch.mode==='PAPER_FEEDBACK'
      ? '原选择记录仍保留；实际反馈引用尚未确认，不能据此发起新的策略切换。'
      : '原选择记录仍保留；其五角色回测证据尚未确认完整，不能据此发起新的策略切换。',canPreview:false};
  }
  return {label:'已保存本人选择，生效状态待核对',message:'本人选择已保存；批次记录不代表当前运行状态。可读取原账户的激活预览，核对当前版本、持仓及旧订单影响后确认下一轮变更。',canPreview:true};
}
function resultsMarkup(ctx, state) {
  const b=ctx.result; if(!b) return '<p class="field-hint">创建批次或输入已有批次编号读取结果。刷新结果不会重新回测。</p>';
  if(ctx.resultReadRequired) return '<p class="lock-hint" role="status">账户、配置或读取请求已变化。请显式读取原批次结果后再审阅候选、读取报告或导出；旧缓存不作为当前可操作结果。</p>';
  const lifecycle=b.status==='APPROVED_PENDING_ACTIVATION'?selectedCandidateLifecycle(state,b):null;
  return `<h3>${esc(b.title)} · ${esc(lifecycle?.label || labels[b.status] || b.status)}</h3><p>优化 ${value(b.optimizations_used)} / ${value(b.max_optimizations)} 次 · ${b.target_met===true?'达到本批目标':b.target_met===false?'未达到本批目标':'目标尚未判定'}${b.reason_code?` · ${esc(b.reason_code)}`:''}</p>
    ${proposalFeedbackMarkup(b)}
    ${optimizationIssueMarkup(b)}
    ${b.status==='RUNNING'?'<p class="field-hint">运行中是原批次保存的登记状态，不表示当前工作进程仍在执行。读取结果不会重启任务；按服务端给出的继续条件处理原批次。</p>':''}
    <div class="toolbar-inline"><button type="button" class="btn" data-act="optimization-export" data-batch-id="${esc(b.batch_id)}" data-account-id="${esc(b.account_id)}">导出完整优化批次 JSON</button><span class="field-hint" data-opt-export-status role="status" aria-live="polite">${esc(ctx.exportFeedback||'')}</span></div>
    ${lifecycle?`<p class="lock-hint">${esc(lifecycle.message)}</p>${lifecycle.canPreview?'<button type="button" class="btn" data-act="save-strategy" data-preset-action="preview-optimized">预览本人已选候选的下一轮变更</button>':''}`:''}
    ${(b.candidates || []).map(c=>`<article class="card"><h3>候选 ${value(c.candidate_no)} · 预设 v${value(c.preset_version)}</h3><p>参数差异：${readable(c.field_diff)}</p>
    <div class="table-wrap"><table class="data-table"><thead><tr><th>区间</th><th>状态</th><th>收益</th><th>最大回撤</th><th>胜率</th><th>成交数</th><th>费用</th><th>基准收益</th><th>对初版收益差</th></tr></thead><tbody>${(c.results||[]).map(r=>{
      const m=r.metrics||{}, benchmark=r.coverage?.market_benchmark;
      return `<tr><td>${esc(r.interval_id)} · ${r.kind==='OUT_OF_SAMPLE'?'样本外':'样本内'}</td><td>${esc(labels[r.status]||r.status)}</td><td>${pct(m.return_pct)}</td><td>${pct(m.max_drawdown_pct)}</td><td>${pct(m.win_rate_pct)}</td><td>${value(m.filled_order_count)}</td><td>${feeSummary(r.fees)}</td><td>${benchmark?.status==='AVAILABLE'?pct(benchmark.return_pct):'未知'}</td><td>${pct(r.baseline_delta?.return_pct)}</td></tr>
      <tr><td colspan="9">${r.status==='RUNNING'?'原记录登记为运行中，当前工作进程状态未确认；':r.status==='COMPLETED'?'':'尚未完成；'}${researchExecutionComplete(r.coverage)?'':'五角色执行证据未确认完整（可能缺失、有限或失败），本区间不能用于达标或候选选择；'}证据：${value(r.evidence_label)}；配置主来源：${value(r.provider_id)}。数据缺口：${readable(r.data_gap)}。${m.win_rate_pct==null?`胜率依据：${value(m.win_rate_reason)}。`:''}基准依据：${benchmarkSummary(benchmark)}${r.backtest_id?` <button type="button" class="btn btn-sm" data-act="optimization-report" data-batch-id="${esc(b.batch_id)}" data-backtest-id="${esc(r.backtest_id)}">查看完整回测报告</button>`:''}${configurationSummary(r.coverage?.strategy_configuration)}${Array.isArray(r.history_source_chain)?renderHistorySourceChain(r):''}</td></tr>`;
    }).join('')}</tbody></table></div><button type="button" class="btn" data-act="optimization-approve" data-batch-id="${esc(b.batch_id)}" data-preset-digest="${esc(c.preset_digest)}" ${canApprove(b,c)?'':'disabled'}>本人选择此候选</button>${isRecord(c.selection)?`<details><summary>候选选择条件的诊断信息</summary><p>服务端允许选择：${c.selection.allowed===true?'是':c.selection.allowed===false?'否':'未知'}；原因：${value(c.selection.reason_code)}</p></details>`:''}</article>`).join('')}
    ${[...ctx.reports.entries()].filter(([id,entry])=>entry.accountId===account(state)
      && entry.batchId===b.batch_id && reportBelongsToBatch(ctx,entry.accountId,entry.batchId,id))
      .map(([id,{report,source}])=>`<details open><summary>回测 ${esc(id)} 的完整报告</summary><p>${source==='ARCHIVED'?'来源：原归档报告；':''}证据：${value(report.evidence_label)}；费用：${feeSummary(report.fees)}</p>${renderHistorySourceChain(report)}${renderResearchExecution(report)}<button type="button" class="btn" data-act="optimization-report-export" data-batch-id="${esc(b.batch_id)}" data-backtest-id="${esc(id)}">导出完整回测报告 JSON</button><div class="table-wrap"><table class="data-table"><thead><tr><th>证券</th><th>方向</th><th>数量</th><th>价格</th><th>费用</th><th>时间</th></tr></thead><tbody>${report.fills.map(f=>`<tr><td>${value(f.instrument_id)}</td><td>${value(f.side)}</td><td>${value(f.quantity)}</td><td>${value(f.price)}</td><td>${readable(f.fees)}</td><td>${value(f.occurred_at)}</td></tr>`).join('')}</tbody></table></div></details>`).join('')}`;
}
function historyMarkup(ctx, state) {
  const page=ctx.historyPage;
  if (!page) return '<p class="field-hint">读取后显示本账户已归档的优化批次；选择批次只读取原结果，不会继续优化或生效。</p>';
  if (!currentHistoryPage(ctx,state)) return '<p class="lock-hint" role="status">历史目录本次读取尚未确认，请重新读取历史批次；旧页游标及选择入口不可用。</p>';
  const warnings=[...new Set([...(ctx.historyWarnings||[]),...(Array.isArray(page.warnings)?page.warnings:[])])];
  const notice=page.integrity_status==='PARTIAL'||warnings.length
    ? `<p class="pill-warning" role="status">历史目录存在未验证或损坏记录，当前列表可能不完整：${warnings.map(esc).join('、')||'目录完整性未确认'}。</p>` : '';
  const items=Array.isArray(page.items)?page.items:[];
  return `${notice}${items.length?items.map(item=>{
    const lifecycle=item.selected===true?selectedCandidateLifecycle(state,item):null;
    const selected=lifecycle?.label || (item.selected===false?'尚未选择':'选择状态未知');
    const missing=Array.isArray(item.missing_reasons)?item.missing_reasons:[];
    return `<article class="card optimization-history-item"><h3>${esc(item.title||'历史批次')} · ${esc(lifecycle?.label||labels[item.status]||item.status||'状态未知')}</h3>
      <p>批次 ${esc(item.batch_id||'未知')} · 创建于 ${value(item.created_at)} · 阶段 ${value(item.phase)}</p>
      <p>候选 ${value(item.candidate_count)} 个 · 优化 ${value(item.optimizations_used)} / ${value(item.max_optimizations)} 次 · ${esc(selected)}${item.selected_candidate_no!=null?`（候选 ${value(item.selected_candidate_no)}）`:''}</p>
      ${item.reason_code?`<p>原因：${esc(item.reason_code)}</p>`:''}${missing.length?`<p>待处理原因：${missing.map(esc).join('、')}</p>`:''}
      ${item.integrity_status==='UNVERIFIED'?'<p class="pill-warning">该批次归档未能完整验证，读取结果时仍会按原批次身份校验。</p>':''}
      <button type="button" class="btn" data-act="optimization-history-select" data-batch-id="${esc(item.batch_id||'')}">读取原批次结果</button></article>`;
  }).join(''):'<p class="field-hint">此页没有可显示的账户批次。</p>'}
  <div class="toolbar-inline"><span class="field-hint">第 ${ctx.historyIndex+1} 页${page.has_more?' · 还有更早批次':' · 当前页没有后续批次'}</span><button type="button" class="btn" data-act="optimization-history-prev" ${ctx.historyIndex>0?'':'disabled'}>较新批次</button><button type="button" class="btn" data-act="optimization-history-next" ${page.has_more&&page.next_cursor?'':'disabled'}>更早批次</button></div>`;
}
function feedbackContext(ctx) {
  if(!ctx.paperFeedback) {
    let batchId='';
    try { batchId=sessionStorage.getItem(`aqn:paper-feedback:${encodeURIComponent(ctx.accountId)}`)||''; } catch {}
    ctx.paperFeedback = {batchId,reports:[],summaries:[],reviewCursor:null,summaryCursor:null,
      loaded:false,loading:false,revision:0,error:null,confirmed:false,
      defaultSelection:false,defaultReason:null,goalReference:null,goalText:null,goalRequired:false,
      form:{title:'实际模拟复盘候选',review_id:'',summary_id:'',run_id:''}};
  }
  return ctx.paperFeedback;
}
function feedbackErrorCode(error) {
  const code=typeof error?.code==='string'?error.code:error?.message;
  return typeof code==='string' && /^[A-Z][A-Z0-9_]{2,120}$/.test(code)
    ? code : 'PAPER_FEEDBACK_REQUEST_FAILED';
}
function feedbackRuns(state, fb, form=fb.form) {
  const review=fb.reports.find(row=>row.review_id===form.review_id);
  const summary=fb.summaries.find(row=>row.summary_id===form.summary_id);
  const version=state.account_configuration?.configuration?.strategy_version;
  if (!review || !summary || review.account_id!==account(state) || summary.account_id!==account(state)
      || typeof review.date!=='string' || typeof summary.period?.start_date!=='string'
      || typeof summary.period?.end_date!=='string'
      || review.date<summary.period.start_date || review.date>summary.period.end_date) return [];
  const groups=Array.isArray(summary.strategy_groups)?summary.strategy_groups:[];
  const refs=groups.filter(group=>group?.strategy_version===version)
    .flatMap(group=>Array.isArray(group.research_runs)?group.research_runs:[]);
  const runs=review.sections?.strategy_and_research?.runs;
  return (Array.isArray(runs)?runs:[]).filter(run=>isRecord(run)
    && run.status==='COMPLETED' && run.strategy_version===version
    && typeof run.run_id==='string' && run.run_id.length>0
    && refs.filter(ref=>ref?.run_id===run.run_id && ref.binding_status==='EXACT_ACCOUNT_BOUND').length===1);
}
function feedbackHomeGoal(value,state) {
  if(value===null || value===undefined) return {reference:null,text:null,required:false};
  if(!isRecord(value) || !isRecord(value.reference)) return {reference:null,text:null,required:value?.required===true};
  const reference=value.reference;
  if(Object.keys(reference).sort().join('|')!=='account_id|request_id|schema'
      || reference.schema!=='AQN-HOME-STRATEGY-FEEDBACK-REFERENCE/1'
      || reference.account_id!==account(state)
      || typeof reference.request_id!=='string' || !/^HOME-[0-9a-f]{64}$/.test(reference.request_id)
      || typeof value.text!=='string' || !value.text.trim() || value.text.length>4000) {
    return {reference:null,text:null,required:value.required===true};
  }
  return {reference:{...reference},text:value.text,required:value.required===true};
}
function selectLatestFeedbackEvidence(state,fb) {
  const choices=[];
  for(const review of fb.reports) for(const summary of fb.summaries) {
    const form={review_id:review.review_id,summary_id:summary.summary_id,run_id:''};
    for(const run of feedbackRuns(state,fb,form)) {
      choices.push({review,summary,run,completed:typeof run.completed_at==='string'?run.completed_at:''});
    }
  }
  choices.sort((left,right)=>right.completed.localeCompare(left.completed)
    || String(right.review.date||'').localeCompare(String(left.review.date||''))
    || String(right.summary.period?.end_date||'').localeCompare(String(left.summary.period?.end_date||''))
    || String(right.run.run_id).localeCompare(String(left.run.run_id)));
  const selected=choices[0];
  if(!selected) {
    fb.form.review_id='';fb.form.summary_id='';fb.form.run_id='';
    fb.defaultSelection=false;fb.defaultReason='NO_MATCHING_SAVED_RESEARCH';
    return;
  }
  fb.form.review_id=selected.review.review_id;
  fb.form.summary_id=selected.summary.summary_id;
  fb.form.run_id=selected.run.run_id;
  fb.defaultSelection=true;fb.defaultReason=null;
}
async function readPaperFeedbackSources(kind=null) {
  const state=getState();observeReportAccount(state);
  if (!account(state)) throw new Error('当前账户未加载。');
  const ctx=context(state), fb=feedbackContext(ctx), generation=reportAccountGeneration;
  if (fb.loading || ctx.createSubmitting || ctx.createOutcomeUnknown) throw new Error('请先处理原创建或读取请求。');
  const cursor=kind==='reviews'?fb.reviewCursor:kind==='summaries'?fb.summaryCursor:null;
  if (kind && !cursor) throw new Error('当前没有更早的证据页。');
  const current=()=>{
    observeReportAccount(getState());
    return generation===reportAccountGeneration && account(getState())===account(state)
      && context(getState())===ctx && ctx.paperFeedback===fb;
  };
  fb.loading=true;fb.error=null;fb.confirmed=false;
  try {
    const [reviews,summaries]=await Promise.all([
      kind==='summaries'?null:post('/api/workbench/account_review_list',{limit:20,cursor}),
      kind==='reviews'?null:post('/api/workbench/strategy_summary_list',{limit:20,cursor}),
    ]);
    if (!current()) return null;
    for (const [page,key,id,schema] of [[reviews,'reports','review_id','AQN-ACCOUNT-DAILY-REVIEW/1'],
      [summaries,'summaries','summary_id','AQN-STRATEGY-SUMMARY/1']]) {
      if (page===null) continue;
      if (!isRecord(page) || !Array.isArray(page[key]) || page[key].length>20
          || !(page.next_cursor===null || typeof page.next_cursor==='string')
          || page[key].some(row=>!isRecord(row) || row.account_id!==account(state)
            || (key==='reports'?row.schema:row.schema_id)!==schema
            || typeof row[id]!=='string' || !row[id])) throw new Error('PAPER_FEEDBACK_INDEX_INVALID');
    }
    if (reviews!==null) { fb.reports=reviews.reports;fb.reviewCursor=reviews.next_cursor; }
    if (summaries!==null) { fb.summaries=summaries.summaries;fb.summaryCursor=summaries.next_cursor; }
    fb.loaded=true;fb.revision++;
    if(!kind) selectLatestFeedbackEvidence(state,fb);
    else { fb.form.run_id='';fb.defaultSelection=false;fb.defaultReason=null; }
  } catch (error) {
    if (!current()) return null;
    fb.loaded=false;fb.error=feedbackErrorCode(error);fb.revision++;
  } finally {
    if (current()) { fb.loading=false;await refresh(); }
  }
}
export async function readHomePaperFeedbackSources(goal) {
  const state=getState();observeReportAccount(state);
  if(!account(state)) throw new Error('当前账户未加载。');
  const fb=feedbackContext(context(state));
  const normalized=feedbackHomeGoal(goal,state);
  fb.goalReference=normalized.reference;
  fb.goalText=normalized.text;
  fb.goalRequired=normalized.required;
  return readPaperFeedbackSources();
}
function paperFeedbackRequest(root) {
  const state=getState(), ctx=context(state);
  if (ctx.createOutcomeUnknown && isRecord(ctx.createPendingBody)) {
    if (ctx.createPendingBody.mode!=='PAPER_FEEDBACK') throw new Error('请先在原回测入口核对未确认请求。');
    if (ctx.createPendingScope!==optimizationConfigurationScope(state)) {
      throw new Error('原创建请求的配置身份未知或已变化；请先读取原批次核对。');
    }
    return JSON.parse(JSON.stringify(ctx.createPendingBody));
  }
  const fb=feedbackContext(ctx), title=read(root,'paper-feedback-title');
  const evidence={review_id:read(root,'paper-feedback-review'),summary_id:read(root,'paper-feedback-summary'),run_id:read(root,'paper-feedback-run')};
  if (!title || title.length>106) throw new Error('请填写不超过106字的候选名称。');
  if (!fb.loaded || fb.loading || !feedbackRuns(state,fb,evidence).some(run=>run.run_id===evidence.run_id)) {
    throw new Error('WAITING_OBSERVATION');
  }
  if(fb.goalRequired&&!fb.goalReference) throw new Error('PAPER_FEEDBACK_GOAL_REFERENCE_UNAVAILABLE');
  if(fb.goalReference && fb.goalReference.account_id!==account(state)) {
    throw new Error('PAPER_FEEDBACK_GOAL_ACCOUNT_MISMATCH');
  }
  if (!root.querySelector('#paper-feedback-confirm')?.checked) throw new Error('请本人确认所选实际证据与仅创建待批准候选。');
  return {mode:'PAPER_FEEDBACK',title,user_confirmed:true,evidence,
    ...(fb.goalReference?{goal_reference:{...fb.goalReference}}:{})};
}
function feedbackResultsMarkup(ctx,state) {
  const b=ctx.result;
  if (ctx.resultReadRequired) return '<p class="lock-hint" role="status">账户、配置或读取请求已变化，请重新读取原批次结果；旧缓存不能用于本人选择。</p>';
  if (!b) return '<p class="field-hint">候选尚未创建。实际证据由服务端核验，未获核验的引用不能产生候选。</p>';
  if (b.mode!=='PAPER_FEEDBACK') return '<p class="field-hint">当前读取的是旧回测批次，请在兼容入口查看其原结果。</p>';
  const e=b.paper_feedback || {}, lifecycle=b.status==='APPROVED_PENDING_ACTIVATION'?selectedCandidateLifecycle(state,b):null;
  const diffValue=field=>isRecord(field)&&typeof field.present==='boolean'
    ? field.present ? readable(field.value) : '未配置' : readable(field);
  return `<h3>${esc(b.title)} · ${esc(lifecycle?.label || labels[b.status] || b.status)}</h3>
    <p role="status">提案 ${value(b.optimizations_used)} / ${value(b.max_optimizations)} 次。改进效果未评估（NOT_EVALUATED）；候选收益、回撤与已实现盈亏未知。</p>
    ${b.reason_code?`<p class="pill-warning" role="status">${b.reason_code==='PAPER_FEEDBACK_GOAL_UNSUPPORTED'?'当前支持范围无法实现这条变更目标；没有创建候选。':`服务端未完成本步骤：${esc(b.reason_code)}。原记录保留；不足的观察需继续积累。`}</p>`:''}
    ${Array.isArray(b.unsupported_goal_items)&&b.unsupported_goal_items.length?`<p class="pill-warning" role="status">未支持的目标：${b.unsupported_goal_items.map(esc).join('；')}</p>`:''}
    <dl class="deflist"><dt>复盘引用 / 数据日</dt><dd>${value(e.review?.review_id)} / ${value(e.review?.date)}</dd>
    <dt>总结引用 / 原状态</dt><dd>${value(e.summary?.summary_id)} / ${value(e.summary?.status)}</dd>
    <dt>研究轮次 / 完成时间</dt><dd>${value(e.research?.run_id)} / ${value(e.research?.completed_at)}</dd>
    <dt>观测来源 / 证据摘要</dt><dd>${value(e.research?.data_origin)} / ${value(e.evidence_digest)}</dd>
    <dt>配置摘要</dt><dd>${value(e.configuration_digest)}</dd>
    <dt>总结订单来源引用状态</dt><dd>${value(e.summary_source_reference_status)}</dd></dl>
    <p class="field-hint">只引用原研究与已确认模拟成交；未成交或未知盈亏不会改写为盈利，原 UNKNOWN / PARTIAL 状态保持原样。</p>
    <details><summary>原研究意图与已确认成交（${Array.isArray(e.fills)?e.fills.length:'未知'}条）</summary>
      <p>研究意图：${readable(e.research?.intents)}</p>
      <div class="table-wrap"><table class="data-table"><thead><tr><th>订单 / 证券</th><th>方向</th><th>数量（股）</th><th>价格（元/股）</th><th>费用（元）</th><th>发生时间</th></tr></thead><tbody>${(Array.isArray(e.fills)?e.fills:[]).map(f=>`<tr><td>${value(f.order_id)} / ${value(f.instrument_id)}</td><td>${value(f.side)}</td><td>${value(f.quantity)}</td><td>${value(f.price)}</td><td>${readable(f.fees)}</td><td>${value(f.occurred_at)}</td></tr>`).join('')}</tbody></table></div>
    </details>
    ${lifecycle?`<p class="lock-hint">${esc(lifecycle.message)}</p>${lifecycle.canPreview?'<button type="button" class="btn" data-act="save-strategy" data-preset-action="preview-optimized">预览本人已选候选的下一轮变更</button>':''}`:''}
    ${(b.candidates || []).map(c=>`<article class="card"><h3>待审阅候选 · 预设 v${value(c.preset_version)}</h3>
      <div class="table-wrap"><table class="data-table"><thead><tr><th>参数</th><th>修改前</th><th>修改后</th></tr></thead><tbody>${Object.entries(c.field_diff||{}).map(([key,change])=>`<tr><td>${esc(fieldLabels[key]||key)}</td><td>${diffValue(change?.before)}</td><td>${diffValue(change?.after)}</td></tr>`).join('')}</tbody></table></div>
      <p>引用：${value(c.evidence_refs?.review_id)} / ${value(c.evidence_refs?.summary_id)} / ${value(c.evidence_refs?.run_id)}</p>
      <p class="lock-hint">该差异尚无效果评估；保存本人选择后仍须单独预览并确认下一轮生效。</p>
      <button type="button" class="btn" data-act="optimization-approve" data-batch-id="${esc(b.batch_id)}" data-preset-digest="${esc(c.preset_digest)}" ${canApprove(b,c)?'':'disabled'}>本人选择此候选</button>
      <p class="field-hint">选择条件：${value(c.selection?.reason_code)}</p></article>`).join('')}
    <button type="button" class="btn" data-act="optimization-export" data-batch-id="${esc(b.batch_id)}" data-account-id="${esc(b.account_id)}">导出原候选批次 JSON</button>
    <span data-opt-export-status role="status">${esc(ctx.exportFeedback||'')}</span>`;
}
function renderPaperFeedback(state) {
  observeReportAccount(state);
  if (!account(state)) return '';
  const ctx=context(state), fb=feedbackContext(ctx), pending=ctx.createPendingBody;
  const cfg=state.account_configuration?.configuration || {};
  const lots=cfg.risk_envelope?.max_position_lots ?? cfg.max_position_lots;
  const fraction=cfg.risk_envelope?.max_cash_fraction ?? cfg.max_cash_fraction;
  const cashText=(typeof fraction==='number' || (typeof fraction==='string' && /^\d+(?:\.\d+)?$/.test(fraction)))
    && Number.isFinite(Number(fraction)) && Number(fraction)>0 && Number(fraction)<=1
    ? `${Number(fraction)*100}%` : '未知';
  const frozen=ctx.createOutcomeUnknown || ctx.createSubmitting;
  const ownPending=frozen && pending?.mode==='PAPER_FEEDBACK';
  const form=ownPending?{title:pending.title,...pending.evidence}:fb.form;
  const requestedGoal=fb.goalText || (ctx.result?.mode==='PAPER_FEEDBACK'
    && ctx.result.requested_goal?.source==='SAVED_HOME_CONVERSATION' ? ctx.result.requested_goal.text : null);
  const hasGoalReference=Boolean(fb.goalReference&&fb.goalReference.account_id===account(state));
  const runs=feedbackRuns(state,fb,form);
  const selected=runs.some(run=>run.run_id===form.run_id);
  const retryAllowed=ownPending && ctx.createPendingScope===optimizationConfigurationScope(state);
  const option=(id,label,current)=>`<option value="${esc(id)}" ${id===current?'selected':''}>${esc(label)}</option>`;
  const pendingOption=(id)=>ownPending&&id?option(id,id,id):'';
  return `<section class="card" id="paper-feedback-candidate" data-draft-scope="${esc(JSON.stringify([account(state),optimizationConfigurationScope(state),fb.revision]))}">
    <h2>调整研究方向与策略</h2><p>候选会使用下方显示的原始目标和同账户保存研究；提交时会重新核验账户与证据。本入口只生成模拟反馈候选，不执行历史回测。先确认创建候选，再查看变更差异；本人另行确认是否选择，并按原策略预览显示的生效时点另行确认是否激活。这里不会自动批准、激活或下单。</p>
    ${requestedGoal?`<div class="field-hint home-paper-feedback-goal"><strong>本次变更目标（来自已保存的首页对话）</strong><p>${esc(requestedGoal)}</p><span>提交时服务端会按当前账户重新读取并核对这条原文。</span></div>`:fb.goalRequired&&fb.goalText?'<p class="pill-warning" role="alert">这条对话缺少可核验的账户内引用；请重新在首页发送明确的策略或方向修改请求。</p>':fb.goalRequired?'<p class="pill-warning" role="alert">请先在首页对话中明确说明需要调整的研究方向或策略；新候选只接受来自本账户已保存对话的原文。</p>':'<p class="field-hint">旧的无目标模拟反馈批次仍可读取。新的调整请求应先在首页对话中明确说明。</p>'}
    <p class="lock-hint">本模式保留原批准的风险限制（持仓${Number.isInteger(lots)&&lots>0?value(lots):'未知'}单位 / 单笔${esc(cashText)}）与上市月龄；只允许研究范围、受支持的观察节奏变更，不能自动批准或激活。</p>
    <div class="toolbar-inline"><button type="button" class="btn" data-act="paper-feedback-read-sources" ${fb.loading||frozen?'disabled':''}>读取已保存复盘与总结</button>
      <button type="button" class="btn" data-act="paper-feedback-next-reviews" ${fb.loading||frozen||!fb.reviewCursor?'disabled':''}>更早复盘</button>
      <button type="button" class="btn" data-act="paper-feedback-next-summaries" ${fb.loading||frozen||!fb.summaryCursor?'disabled':''}>更早总结</button></div>
    <p class="field-hint">每页最多20份原记录；${fb.loaded?`本页复盘${fb.reports.length}份、总结${fb.summaries.length}份。${fb.reviewCursor||fb.summaryCursor?'还有更早记录，可主动翻页。':'当前页无后续记录。'}`:'尚未读取，或本次读取未确认。'} ${fb.defaultSelection?'已预选本页最近的可匹配研究；提交时会重新核验账户与证据。':fb.loaded&&fb.defaultReason==='NO_MATCHING_SAVED_RESEARCH'?'未找到可匹配的已保存研究；没有自动填入引用。':''}本入口不会生成、补写或改动原复盘。</p>
    ${fb.error?`<p class="pill-warning" role="alert">读取或创建未完成：${esc(fb.error)}。原结果保持原状态。</p>`:''}
    <fieldset ${frozen||fb.loading?'disabled':''} style="border:0;padding:0;min-width:0">
      <div class="field"><label for="paper-feedback-title">候选名称</label><input id="paper-feedback-title" class="input" maxlength="106" value="${esc(form.title)}"></div>
      <div class="grid-2"><div class="field"><label for="paper-feedback-review">实际账户复盘</label><select id="paper-feedback-review" class="input"><option value="">请选择已保存复盘</option>${pendingOption(form.review_id)}${fb.reports.map(r=>option(r.review_id,`${r.date} · 第${r.revision}版 · ${r.status} · ${r.review_id}`,form.review_id)).join('')}</select></div>
      <div class="field"><label for="paper-feedback-summary">覆盖该日的策略总结</label><select id="paper-feedback-summary" class="input"><option value="">请选择已保存总结</option>${pendingOption(form.summary_id)}${fb.summaries.map(s=>option(s.summary_id,`${s.period?.start_date}—${s.period?.end_date} · ${s.status} · ${s.summary_id}`,form.summary_id)).join('')}</select></div></div>
      <div class="field"><label for="paper-feedback-run">原记录中完成且同策略的研究轮次</label><select id="paper-feedback-run" class="input"><option value="">请选择研究轮次</option>${pendingOption(form.run_id)}${runs.map(r=>option(r.run_id,`${r.run_id} · ${r.strategy_version}`,form.run_id)).join('')}</select></div>
      <p class="field-hint" role="status">${selected?'已选定原记录引用，创建时仍由服务端逐项核验原 Session、Team、Knowledge、Ledger 与配置绑定。':'WAITING_OBSERVATION：尚未选定可匹配的实际研究。没有有效证据时保持待观察；可在此读取或翻阅本账户保存的原记录。'}</p>
      <label><input id="paper-feedback-confirm" type="checkbox" ${ownPending||fb.confirmed?'checked':''}>本人确认所选证据，仅请求一个待批准候选；效果仍未评估</label>
    </fieldset>
    ${frozen?`<p class="lock-hint" role="status">${ctx.createSubmitting?'原创建请求正在处理中。':ownPending?'创建结果尚未确认，保留原命令、配置和证据。':'旧回测请求结果尚未确认，请先在兼容入口处理。'}${ownPending&&!retryAllowed?' 原配置已变化，不能重发。':''}</p>`:''}
    <button type="button" class="btn btn-primary" data-act="paper-feedback-create" ${ctx.createSubmitting||fb.loading||(frozen?!retryAllowed:!fb.loaded||!selected)||(fb.goalRequired&&!hasGoalReference)?'disabled':''}>${ownPending?'用原命令核对创建':'生成待本人审阅的候选'}</button>
    <details><summary>本账户候选与兼容批次归档</summary><button type="button" class="btn" data-act="optimization-history-list">读取批次目录</button>${historyMarkup(ctx,state)}</details>
    <div class="toolbar-inline"><span class="field-hint">${fb.batchId?'已载入当前账户的原反馈候选批次。':'尚未载入反馈候选批次。'}</span><button type="button" class="btn" data-act="paper-feedback-status" ${fb.batchId?'':'disabled'}>重新读取当前候选</button>
      <button type="button" class="btn" data-act="paper-feedback-resume" ${ctx.result?.mode==='PAPER_FEEDBACK'&&resumeControl(ctx,state).allowed?'':'disabled'}>核对并补齐原批次</button></div>
    ${ctx.result?.mode==='PAPER_FEEDBACK'?resumeGuidanceMarkup(ctx,state):''}${feedbackResultsMarkup(ctx,state)}</section>`;
}
export function renderOptimization(state, {mode=null,feedbackGoal}={}) {
  if (mode==='PAPER_FEEDBACK') {
    if(feedbackGoal!==undefined) {
      const fb=feedbackContext(context(state)),normalized=feedbackHomeGoal(feedbackGoal,state);
      fb.goalReference=normalized?.reference||null;fb.goalText=normalized?.text||null;
      fb.goalRequired=normalized?.required===true;
    }
    return renderPaperFeedback(state);
  }
  observeReportAccount(state);
  const id=account(state); if(!id) return '';
  const ctx=context(state), cfg=state.account_configuration?.configuration||{};
  const pendingSuggestion=takeHomeRecommendation(state);
  if (pendingSuggestion.suggestion || pendingSuggestion.error) {
    ctx.suggestion=pendingSuggestion.suggestion;
    ctx.suggestionError=pendingSuggestion.error;
    ctx.suggestionRevision++;
  }
  if (ctx.suggestion && !validHomeRecommendation(ctx.suggestion,state)) {
    ctx.suggestion=null;
    ctx.suggestionError='建议所依据的配置已变化，请重新载入当前账户建议并确认。';
    ctx.suggestionRevision++;
  }
  const suggestion=ctx.suggestion;
  const projection=state.executable_presets ?? state.strategy_workspace?.executable_presets;
  const presets=(projection?.versions ?? projection?.presets ?? []).filter(item => isRecord(item)
    && item.account_id===id && typeof item.preset_digest==='string' && item.preset_digest
    && typeof item.strategy_version==='string' && item.strategy_version);
  const savedVersions=savedStrategyVersions(state);
  const pendingForm=ctx.createOutcomeUnknown ? ctx.createPendingForm : null;
  const formValue=(key,fallback='')=>pendingForm?.[key] ?? fallback;
  const selectedParent=formValue('parent_preset_digest','');
  const selectedStrategyVersion=formValue('strategy_version',
    savedVersions.some(item=>item.version_id===cfg.strategy_version) ? cfg.strategy_version : '');
  const selectedParentPreset=selectedParent ? presets.find(item=>item.preset_digest===selectedParent) : null;
  const requiredStrategyVersion=selectedParentPreset?.strategy_version ?? cfg.strategy_version;
  const strategyVersionConsistent=typeof requiredStrategyVersion==='string'
    && requiredStrategyVersion.length>0
    && selectedStrategyVersion===requiredStrategyVersion
    && savedVersions.some(item=>item.version_id===selectedStrategyVersion);
  const versionBindingReady=strategyVersionBindingReady(state);
  const formLocked=ctx.createOutcomeUnknown || ctx.createSubmitting;
  const canCreateWithStrategyVersion=formLocked
    ? ctx.createPendingBody?.mode!=='PAPER_FEEDBACK' && ctx.createPendingScope===optimizationConfigurationScope(state)
    : versionBindingReady && strategyVersionConsistent;
  const parentOptions=presets.map(item=>`<option value="${esc(item.preset_digest)}" ${item.preset_digest===selectedParent?'selected':''}>${esc(item.title||'预设')} v${value(item.preset_version??item.version)}</option>`).join('');
  const strategyVersionOptions=savedVersions.map(item=>`<option value="${esc(item.version_id)}" ${item.version_id===selectedStrategyVersion?'selected':''}>v${value(item.version)} · ${esc(item.title||'策略版本')} · ${esc(item.version_id)}</option>`).join('');
  const suggestedIntervals=suggestion?.intervals||[];
  const suggestedSymbols=suggestion?.symbols||[];
  const source=suggestion?.source_context||{};
  const intervalValue=(index,key,fallback)=>pendingForm?.intervals?.[index]?.[key] ?? fallback;
  const missingLabels={BATCH_TITLE_REQUIRED:'批次名称',GOAL_DESCRIPTION_REQUIRED:'目标说明',RETURN_TARGET_REQUIRED:'收益目标',MAX_DRAWDOWN_TARGET_REQUIRED:'最大回撤目标',SYMBOLS_REQUIRED:'股票范围',INITIAL_CASH_REQUIRED:'虚拟本金',DATA_BINDING_REQUIRED:'历史数据绑定',ACCOUNT_CONFIGURATION_VERSION_REQUIRED:'账户配置版本',IN_SAMPLE_INTERVAL_REQUIRED:'样本内区间',OUT_OF_SAMPLE_INTERVAL_REQUIRED:'样本外区间',OUT_OF_SAMPLE_INTERVAL_MUST_FOLLOW_IN_SAMPLE:'样本外区间顺序'};
  const suggestionNotice=suggestion
    ? `<p class="field-hint" role="status">已载入首页模型建议（账户配置：${value(source.configuration_schema)} · 配置版本：${value(source.configuration_digest)} · 策略版本：${value(source.strategy_version)}）。来源仅用于追溯；建议仍需本人修改/核对并勾选确认。${suggestion.missing_fields.length?`原建议待补：${suggestion.missing_fields.map(code=>esc(missingLabels[code]||code)).join('、')}。`:''}载入时本人确认框保持未勾；修改后请自行确认。</p>`
    : ctx.suggestionError ? `<p class="field-hint pill-warning" role="status">${esc(ctx.suggestionError)}</p>` : '';
  return `<section class="card" id="strategy-optimization" data-draft-scope="${esc(JSON.stringify([id,configurationDigest(state),ctx.suggestionRevision]))}"><h2>多区间回测与候选优化</h2>
  <p class="field-hint">先与团队讨论目标和区间，再由本人确认。每批最多优化3次，当前支持2至4个区间；可执行提案参数以本批服务端 proposal_feedback 回执为准，候选卡片展示原 owner 返回的 field_diff 和各区间实际回测配置。研究与行情观察频率可绑定配置，但日线回放不验证频率效果，不能仅凭频率变更宣称优化。回测不保证收益，也不改变运行账户。</p>
  ${suggestionNotice}
  <p class="field-hint">上市月龄门槛为 1–120 个自然月（默认 12），只限制新 BUY/ADD。是否列入本批优化参数以服务端 proposal_feedback.supported_fields 和 unsupported_items 为准；未列出的字段不视为受支持。最终生效仍须单独读取策略预设激活预览并由本人批准。</p>
  <fieldset class="optimization-create-fields" ${formLocked?'disabled':''} style="border:0;padding:0;margin:0;min-width:0">
  <div class="grid-2"><div class="field"><label for="opt-title">批次名称</label><input id="opt-title" class="input" maxlength="106" value="${esc(formValue('title',suggestion?.title||''))}"></div><div class="field"><label for="opt-parent">初始预设</label><select id="opt-parent" class="input"><option value="" ${selectedParent?'':'selected'}>当前配置</option>${parentOptions}</select></div>
  <div class="field"><label for="opt-strategy-version">服务端已保存策略版本</label><select id="opt-strategy-version" class="input"><option value="" ${selectedStrategyVersion?'':'selected'} disabled>请选择同账户策略版本</option>${strategyVersionOptions}</select><p class="field-hint">只读取 Workbench 保存的 strategy version ID；首页建议来源和自由文本不会替代它。</p></div></div>
  <p class="field-hint ${strategyVersionConsistent?'':'pill-warning'}" role="status" data-opt-strategy-version-status>${strategyVersionConsistent?'父预设与所选策略版本一致。':`父预设要求版本 ${esc(requiredStrategyVersion||'未知')}；请选择一致的同账户已保存版本。`}</p>
  <div class="field"><label for="opt-goal">本人确认的目标与说明</label><textarea id="opt-goal" class="input" maxlength="512">${esc(formValue('goal_description',suggestion?.goal_description||''))}</textarea></div>
  <div class="grid-2"><div class="field"><label for="opt-symbols">股票代码（逗号分隔）</label><input id="opt-symbols" class="input" value="${esc(formValue('symbols',(suggestedSymbols.length?suggestedSymbols:cfg.symbols||[]).join(', ')))}"></div><div class="field"><label for="opt-cash">回测虚拟本金</label><input id="opt-cash" class="input" inputmode="decimal" value="${esc(formValue('initial_cash',source.initial_cash||state.account_setup.account.initial_cash||''))}"></div><div class="field"><label for="opt-data">历史数据绑定</label><input id="opt-data" class="input" value="${esc(formValue('data_binding_id',source.data_binding_id||cfg.data_binding_id||''))}"></div><div class="field"><label for="opt-return">样本外最低收益（%）</label><input id="opt-return" class="input" inputmode="decimal" value="${esc(formValue('target_return_pct',suggestion?.target_return_pct||''))}"></div><div class="field"><label for="opt-drawdown">所有区间最大回撤（%）</label><input id="opt-drawdown" class="input" inputmode="decimal" value="${esc(formValue('max_drawdown_pct',suggestion?.max_drawdown_pct||''))}"></div></div>
  ${[0,1,2,3].map(i=>{const row=suggestedIntervals[i];return `<div class="toolbar-inline"><label>区间${i+1}${i>1?'（可选）':''}<select id="opt-kind-${i}" class="input"><option value="IN_SAMPLE" ${intervalValue(i,'kind',row?.kind)==='IN_SAMPLE'?'selected':''}>样本内</option><option value="OUT_OF_SAMPLE" ${intervalValue(i,'kind',row?.kind||(!suggestion&&i===1?'OUT_OF_SAMPLE':null))==='OUT_OF_SAMPLE'?'selected':''}>样本外</option></select></label><label>开始日期<input id="opt-start-${i}" class="input" type="date" value="${esc(intervalValue(i,'start_date',row?.start_date||''))}"></label><label>结束日期<input id="opt-end-${i}" class="input" type="date" value="${esc(intervalValue(i,'end_date',row?.end_date||''))}"></label></div>`;}).join('')}
  <label><input id="opt-confirm" type="checkbox" ${formLocked?'checked disabled':''}>本人确认以上目标、区间、父预设和策略版本，同意研究团队在本批最多修改并回测3次</label>
  </fieldset>
  ${ctx.createSubmitting?'<p class="lock-hint" role="status">创建请求正在处理中；请求内容已锁定，避免重复提交。</p>':ctx.createOutcomeUnknown?`<p class="lock-hint" role="status">上次创建结果未知。原账户、原父预设、策略版本和请求内容已冻结。${ctx.createPendingScope===optimizationConfigurationScope(state)?'点击同一按钮会用原命令重试。':'原配置身份未知或已变化；不能在当前配置重发，请先读取历史批次核对。'}</p>`:!versionBindingReady?'<p class="pill-warning" role="status">服务端尚未公开策略版本绑定能力；当前可选择已保存版本，但批次创建暂不可提交，界面不会发送不受支持的 strategy_version 字段。</p>':''}
  <button type="button" class="btn btn-primary" data-act="optimization-create" ${ctx.createSubmitting || !canCreateWithStrategyVersion?'disabled':''}>${ctx.createSubmitting?'正在创建…':ctx.createOutcomeUnknown?'用同一请求重试':'开始本批回测'}</button>
  <div class="toolbar-inline"><button type="button" class="btn" data-act="optimization-history-list">读取历史批次</button></div>
  ${historyMarkup(ctx,state)}
  <div class="toolbar-inline"><label for="opt-batch">批次编号</label><input id="opt-batch" class="input" value="${esc(ctx.batchId)}"><button type="button" class="btn" data-act="optimization-status">读取结果</button><button type="button" class="btn" data-act="optimization-resume" ${resumeControl(ctx,state).allowed?'':'disabled'}>${esc(resumeControl(ctx,state).label||'继续原批次')}</button></div>
  ${resumeGuidanceMarkup(ctx,state)}
  ${ctx.result?.mode==='PAPER_FEEDBACK'?'<p class="field-hint">实际模拟反馈结果显示在本页主流程的候选卡片。</p>':resultsMarkup(ctx,state)}</section>`;
}
async function perform(action,body,description,command=false) {
  const state=getState(); if(!account(state)) throw new Error('当前账户未加载。');
  if (action==='strategy_optimization_status') {
    const ctx=context(state), accountId=account(state);
    observeReportAccount(state);
    const generation=reportAccountGeneration, sequence=++ctx.batchRequestSeq;
    // Explicit read supersedes only local response presentation. Frozen create
    // identity and unresolved resume state remain until this read is accepted.
    ctx.createRequestSeq++;
    ctx.resumeRequestSeq++;
    ctx.createSubmitting=false;
    ctx.resumeSubmitting=false;
    ctx.resumeReadRequired=true;
    ctx.resultReadRequired=true;
    ctx.reportRevision++;
    ctx.reportRequests.clear();
    if (ctx.batchId!==body.batch_id) {
      ctx.reports.clear();
      ctx.result=null;
      ctx.exportFeedback='';
    }
    ctx.batchId=body.batch_id;
    const current=()=>{
      const latest=getState();
      observeReportAccount(latest);
      return generation===reportAccountGeneration && account(latest)===accountId
        && context(latest)===ctx && ctx.batchRequestSeq===sequence && ctx.batchId===body.batch_id;
    };
    try {
      const result=await post('/api/workbench/strategy_optimization_status',body);
      if (!current()) return null;
      if (result?.batch_id!==body.batch_id) throw new Error('返回的优化批次与本次选择不一致。');
      accept(state,result);
      await refresh();
      return result;
    } catch (error) {
      if (!current()) return null;
      throw error;
    }
  }
  // Selection is a mutation, but its delayed receipt belongs to the original
  // account and batch. Do not let the generic mutation toast label a new view.
  const ctx=context(state), accountId=account(state);
  observeReportAccount(state);
  const generation=reportAccountGeneration, sequence=++ctx.batchRequestSeq;
  const current=()=>generation===reportAccountGeneration && account(getState())===accountId
    && context(getState())===ctx && ctx.batchRequestSeq===sequence && ctx.batchId===body.batch_id;
  const request=command?{...body,command_key:retryCommandKey(`${accountId}:${action}`,body)}:body;
  try {
    const result=await post(`/api/workbench/${action}`,request);
    if (!current()) return null;
    if (result?.batch_id!==body.batch_id) throw new Error('本人选择回执的批次不一致，请读取原批次核对。');
    accept(state,result);
    await refresh({afterMutation:true});
    if (current()) notice('本人选择已记录', '候选尚未生效；仍须预览并确认下一轮切换。');
    return result;
  } catch (error) {
    if (!current()) return null;
    throw error;
  }
}
async function submitOptimizationResume(root, field='opt-batch') {
  const state=getState();observeReportAccount(state);
  const ctx=context(state), batchId=field===null?ctx.batchId:read(root,field);
  if (!account(state)) throw new Error('当前账户未加载。');
  if (!ctx.result || ctx.result.batch_id!==batchId || ctx.result.account_id!==account(state)) {
    throw new Error('批次编号与已读取结果不一致，请先读取该批次结果。');
  }
  const control=resumeControl(ctx,state);
  if (!control.allowed) throw new Error(control.message);
  const accountId=account(state), generation=reportAccountGeneration;
  const sequence=++ctx.batchRequestSeq, requestSequence=++ctx.resumeRequestSeq;
  const current=()=>{
    const latest=getState();observeReportAccount(latest);
    return generation===reportAccountGeneration && account(latest)===accountId
      && context(latest)===ctx && ctx.batchRequestSeq===sequence
      && ctx.resumeRequestSeq===requestSequence && ctx.batchId===batchId;
  };
  const description=ctx.result.resume.mode==='RECORD_MODEL_OUTCOME'?'记录优化中断结果':'继续原优化批次';
  ctx.resumeSubmitting=true;
  ctx.resumeReadRequired=true;
  try {
    const result=await post('/api/workbench/resume_strategy_optimization_batch',{batch_id:batchId});
    if (!current()) return null;
    if (result?.batch_id!==batchId) throw new Error('继续请求返回的批次不一致，请先读取原批次结果。');
    accept(state,result);
    ctx.resumeSubmitting=false;
    await refresh({afterMutation:true});
    if (current()) notice(description+'已返回', '已读取原批次回执；不代表本人选择或策略生效。');
    return result;
  } catch(error) {
    if (!current()) return null;
    ctx.resumeSubmitting=false;
    await refresh();
    if (!current()) return null;
    throw error;
  } finally {
    if (generation===reportAccountGeneration && ctx.resumeRequestSeq===requestSequence) ctx.resumeSubmitting=false;
  }
}
function optimizationCreateStorageKey(accountId) {
  return `aqn:optimization-create-pending:${encodeURIComponent(accountId)}`;
}
function saveOptimizationCreatePending(accountId, body, form, configurationScope) {
  try { sessionStorage.setItem(optimizationCreateStorageKey(accountId), JSON.stringify({account_id:accountId,body,form,configuration_scope:configurationScope})); } catch {}
}
function clearOptimizationCreatePending(accountId, ctx, body) {
  if (body) completeCommandIntent(`${accountId}:create_strategy_optimization_batch`, body);
  try { sessionStorage.removeItem(optimizationCreateStorageKey(accountId)); } catch {}
  ctx.createPendingBody = null;
  ctx.createPendingForm = null;
  ctx.createPendingScope = null;
  ctx.createOutcomeUnknown = false;
  ctx.createSubmitting = false;
}
function definiteOptimizationCreateRejection(error) {
  return Number.isInteger(error?.status) && error.status >= 400 && error.status < 500
    && error.status !== 408;
}
async function submitOptimizationCreate(root, {paperFeedback=false}={}) {
  const state = getState() || {};
  observeReportAccount(state);
  const accountId = account(state);
  if (!accountId) throw new Error('当前账户未加载。');
  const ctx = context(state);
  if (ctx.createSubmitting) throw new Error('优化批次创建请求仍在处理中。');
  const body = paperFeedback ? paperFeedbackRequest(root) : optimizationRequest(root);
  const requestBody = ctx.createOutcomeUnknown
    ? JSON.parse(JSON.stringify(ctx.createPendingBody))
    : JSON.parse(JSON.stringify(body));
  const form = ctx.createOutcomeUnknown
    ? JSON.parse(JSON.stringify(ctx.createPendingForm || optimizationFormSnapshot(root)))
    : paperFeedback ? JSON.parse(JSON.stringify(body)) : optimizationFormSnapshot(root);
  if (!ctx.createOutcomeUnknown) ctx.createPendingScope=optimizationConfigurationScope(state);
  const generation=reportAccountGeneration, sequence=++ctx.batchRequestSeq;
  const requestSequence=++ctx.createRequestSeq;
  const current=()=>{
    const latest=getState();observeReportAccount(latest);
    return generation===reportAccountGeneration && account(latest)===accountId
      && context(latest)===ctx && ctx.batchRequestSeq===sequence && ctx.createRequestSeq===requestSequence;
  };
  ctx.createPendingBody = requestBody;
  ctx.createPendingForm = form;
  ctx.createOutcomeUnknown = true;
  ctx.createSubmitting = true;
  if (paperFeedback) feedbackContext(ctx).error=null;
  saveOptimizationCreatePending(accountId, requestBody, form, ctx.createPendingScope);
  const commandKey = retryCommandKey(`${accountId}:create_strategy_optimization_batch`, requestBody);
  let outcomeRecorded = false;
  try {
    const response = await post(OPTIMIZATION_CREATE_PATH, {
      ...requestBody,
      command_key: commandKey,
    }, {preserveCommandKey:true});
    if (!current()) return null;
    if (!isRecord(response)
        || response.schema !== 'AQN-STRATEGY-OPTIMIZATION-BATCH/1'
        || response.account_id !== accountId
        || (paperFeedback && response.mode !== 'PAPER_FEEDBACK')
        || typeof response.batch_id !== 'string'
        || !/^OPT-[0-9a-f]{24}$/.test(response.batch_id)) {
      throw new Error('OPTIMIZATION_CREATE_OUTCOME_UNKNOWN');
    }
    const accepted = accept(state, response);
    clearOptimizationCreatePending(accountId, ctx, requestBody);
    outcomeRecorded = true;
    await refresh({afterMutation:true});
    if (current()) notice('创建优化批次已返回', '已读取原批次结果；候选仍须本人审阅与单独批准。');
    return accepted;
  } catch (error) {
    if (!current()) return null;
    if (outcomeRecorded) throw error;
    if (paperFeedback) feedbackContext(ctx).error=feedbackErrorCode(error);
    ctx.createSubmitting = false;
    if (definiteOptimizationCreateRejection(error)) {
      clearOptimizationCreatePending(accountId, ctx, requestBody);
    } else {
      ctx.createOutcomeUnknown = true;
      saveOptimizationCreatePending(accountId, requestBody, form, ctx.createPendingScope);
    }
    await refresh();
    if (!current()) return null;
    throw error;
  } finally {
    if (generation===reportAccountGeneration && ctx.createRequestSeq===requestSequence) ctx.createSubmitting=false;
  }
}
async function readHistoryPage(ctx, requestedAccount, cursor, {index, restart=false}) {
  observeReportAccount(getState());
  if(account(getState())!==requestedAccount || context(getState())!==ctx) throw new Error('历史目录账户已变化，请重新读取。');
  const generation=reportAccountGeneration;
  const sequence=++ctx.historyRequestSeq;
  const current=()=>{
    const latest=getState();observeReportAccount(latest);
    return generation===reportAccountGeneration && account(latest)===requestedAccount
      && context(latest)===ctx && ctx.historyRequestSeq===sequence;
  };
  try {
    const page=await post('/api/workbench/strategy_optimization_batches_page',{cursor,limit:20});
    if (!current()) return null;
    if (!page || page.schema!=='AQN-STRATEGY-OPTIMIZATION-DIRECTORY/1'
      || page.account_id!==requestedAccount || !Array.isArray(page.items)
      || typeof page.has_more!=='boolean'
      || (page.next_cursor!==null && typeof page.next_cursor!=='string')) throw new Error('历史批次目录与当前账户不一致。');
    if(restart) { ctx.historyCursors=[null]; ctx.historyWarnings=[]; }
    ctx.historyPage=page;
    ctx.historyGeneration=generation;
    ctx.historyPageSequence=sequence;
    ctx.historyIndex=index;
    ctx.historyCursors[index]=cursor;
    ctx.historyWarnings=[...new Set([...(ctx.historyWarnings||[]),...(Array.isArray(page.warnings)?page.warnings:[])])];
    if(page.integrity_status==='PARTIAL'&&!ctx.historyWarnings.length) ctx.historyWarnings=['OPTIMIZATION_DIRECTORY_PARTIAL'];
    await refresh();
    return page;
  } catch(error) {
    if (!current()) return null;
    throw error;
  }
}
function currentHistoryPage(ctx,state) {
  return ctx.historyPage?.account_id===account(state)
    && ctx.historyGeneration===reportAccountGeneration
    && ctx.historyPageSequence===ctx.historyRequestSeq;
}
function startHistoryRead() {
  const state=getState(), requestedAccount=account(state);
  if(!requestedAccount) throw new Error('当前账户未加载。');
  const ctx=context(state);
  return readHistoryPage(ctx,requestedAccount,null,{index:0,restart:true});
}
function nextHistoryPage() {
  observeReportAccount(getState());
  const state=getState(), requestedAccount=account(state), ctx=context(state), page=ctx.historyPage;
  if(!currentHistoryPage(ctx,state)) throw new Error('请重新读取历史批次目录。');
  if(!page?.has_more || typeof page.next_cursor!=='string') throw new Error('没有更早的历史批次页。');
  return readHistoryPage(ctx,requestedAccount,page.next_cursor,{index:ctx.historyIndex+1});
}
function previousHistoryPage() {
  observeReportAccount(getState());
  const state=getState(), requestedAccount=account(state), ctx=context(state);
  if(!currentHistoryPage(ctx,state)) throw new Error('请重新读取历史批次目录。');
  if(ctx.historyIndex<=0) throw new Error('没有较新的历史批次页。');
  const previousIndex=ctx.historyIndex-1;
  return readHistoryPage(ctx,requestedAccount,ctx.historyCursors[previousIndex]??null,{index:previousIndex});
}
export const optimizationActions={
  'paper-feedback-read-sources': ()=>readPaperFeedbackSources(),
  'paper-feedback-next-reviews': ()=>readPaperFeedbackSources('reviews'),
  'paper-feedback-next-summaries': ()=>readPaperFeedbackSources('summaries'),
  'paper-feedback-create': root=>submitOptimizationCreate(root,{paperFeedback:true}),
  'paper-feedback-status': ()=>{
    observeReportAccount(getState());const ctx=context(getState()),fb=feedbackContext(ctx);
    if(!fb.batchId) throw new Error('当前账户没有已载入的反馈候选批次。');
    return perform('strategy_optimization_status',{batch_id:fb.batchId},'读取候选结果');
  },
  'paper-feedback-resume': root=>{
    if (context(getState()).result?.mode!=='PAPER_FEEDBACK') throw new Error('请先读取原反馈批次。');
    return submitOptimizationResume(root,null);
  },
  'optimization-create': root=>submitOptimizationCreate(root),
  'optimization-status': root=>perform('strategy_optimization_status',{batch_id:read(root,'opt-batch')},'读取优化结果'),
  'optimization-resume': root=>submitOptimizationResume(root),
  'optimization-history-list': ()=>startHistoryRead(),
  'optimization-history-next': ()=>nextHistoryPage(),
  'optimization-history-prev': ()=>previousHistoryPage(),
  'optimization-history-select': (root,trigger)=>{
    const state=getState();observeReportAccount(state);
    const ctx=context(state);
    const batchId=trigger.getAttribute('data-batch-id');
    if(typeof batchId!=='string'||!/^OPT-[0-9a-f]{24}$/.test(batchId)) throw new Error('历史批次编号无效。');
    if(!currentHistoryPage(ctx,state) || !ctx.historyPage.items.some(item=>item?.batch_id===batchId)) {
      throw new Error('该批次不属于当前已读取的历史页，请重新读取目录。');
    }
    for (const id of ['opt-batch','paper-feedback-batch']) {
      const field=document.getElementById(id); if(field&&account(getState())) field.value=batchId;
    }
    return perform('strategy_optimization_status',{batch_id:batchId},'读取历史批次结果');
  },
  'optimization-approve': (root,trigger)=>{
    observeReportAccount(getState());
    if (strategySwitchOutcomeUnknownCheck()) {
      throw new Error('策略切换预约结果尚未确认；请先在原账户用原命令和原处置选择核对结果。');
    }
    const ctx=context(getState()), b=ctx.result, digest=trigger.getAttribute('data-preset-digest');
    const candidate=b?.candidates?.find(c=>c.preset_digest===digest);
    if(ctx.resultReadRequired || !candidate || b.account_id!==account(getState()) || trigger.getAttribute('data-batch-id')!==b.batch_id || !canApprove(b,candidate)) throw new Error(b?.mode==='PAPER_FEEDBACK'
      ? '请先读取当前账户结果；服务端未允许选择，或实际反馈引用不完整。'
      : '请先读取结果；只有服务端允许且全部区间完整、无数据缺口的候选才能选择。');
    if(!window.confirm(`确认由你本人选择候选 ${candidate.candidate_no}？此操作仅保存选择，不立即激活；仍需预览并确认下一轮生效。`)) return;
    return perform('approve_strategy_optimization_candidate',{batch_id:b.batch_id,preset_digest:digest},'保存本人选择',true);
  },
  'optimization-export': (root,trigger)=>{
    observeReportAccount(getState());
    const state=getState(), ctx=context(state), batch=ctx.result;
    if (ctx.resultReadRequired || !batch || batch.account_id!==account(state)
        || trigger?.getAttribute('data-batch-id')!==batch.batch_id
        || trigger?.getAttribute('data-account-id')!==batch.account_id
        || batch.schema!=='AQN-STRATEGY-OPTIMIZATION-BATCH/1'
        || typeof batch.batch_id!=='string' || !/^OPT-[0-9a-f]{24}$/.test(batch.batch_id)) {
      throw new Error('请先读取当前账户的完整优化批次结果。');
    }
    try {
      downloadJson(JSON.stringify(batch,null,2),`strategy-optimization-${batch.batch_id}.json`);
      ctx.exportFeedback='已请求浏览器下载完整优化批次 JSON；浏览器是否保存由浏览器决定。';
    } catch (error) {
      ctx.exportFeedback='未能请求优化批次下载；请稍后重试。';
      throw error;
    }
    const status=root.querySelector('[data-opt-export-status]');
    if (status) status.textContent=ctx.exportFeedback;
  },
  'optimization-report-export': (root,trigger)=>{
    observeReportAccount(getState());
    const state=getState(), ctx=context(state), id=trigger.getAttribute('data-backtest-id');
    const entry=ctx.reports.get(id);
    if (!entry || entry.accountId!==account(state) || entry.batchId!==ctx.batchId
        || !reportBelongsToBatch(ctx,entry.accountId,entry.batchId,id)
        || !reportTriggerBatchMatches(trigger,entry.batchId)) {
      throw new Error('该回测报告未在当前账户优化批次中读取。');
    }
    const report=validateFullReport(entry.report,id,entry.accountId);
    try {
      const reportId=String(report.backtest_id||id).replace(/[^A-Za-z0-9._-]/g,'_').slice(0,96)||'report';
      downloadJson(JSON.stringify(report,null,2),`aqn-backtest-report-${reportId}.json`);
      ctx.exportFeedback='已请求浏览器下载完整回测报告 JSON；浏览器是否保存由浏览器决定。';
    } catch (error) {
      ctx.exportFeedback='未能请求回测报告下载；请稍后重试。';
      throw error;
    }
    const status=root.querySelector('[data-opt-export-status]');
    if (status) status.textContent=ctx.exportFeedback;
  },
  'optimization-report': (root,trigger)=>{
    return readOptimizationReport(trigger);
  },
};

function optimizationParentPreset(state, digest) {
  if (!digest) return null;
  const projection=state?.executable_presets ?? state?.strategy_workspace?.executable_presets;
  const presets=(projection?.versions ?? projection?.presets ?? []).filter(item => isRecord(item)
    && item.account_id===account(state) && typeof item.preset_digest==='string' && item.preset_digest
    && typeof item.strategy_version==='string' && item.strategy_version);
  return presets.find(item=>item.preset_digest===digest) || null;
}
function updateOptimizationVersionStatus(root, state) {
  const parent=optimizationParentPreset(state,read(root,'opt-parent'));
  const cfg=state.account_configuration?.configuration||{};
  const required=parent?.strategy_version ?? cfg.strategy_version;
  const selected=read(root,'opt-strategy-version');
  const consistent=typeof required==='string' && required.length>0 && selected===required
    && savedStrategyVersions(state).some(item=>item.version_id===selected);
  const status=root.querySelector('[data-opt-strategy-version-status]');
  if (status) {
    status.textContent=consistent ? '父预设与所选策略版本一致。'
      : `父预设要求版本 ${required||'未知'}；请选择一致的同账户已保存版本。`;
    status.classList.toggle('pill-warning',!consistent);
  }
}
function clearOptimizationConfirmation(root, state) {
  const ctx=context(state);
  ctx.confirmedChoiceIdentity=null;
  const checkbox=root.querySelector('#opt-confirm');
  if (checkbox) checkbox.checked=false;
}
function handleOptimizationFormEdit(event) {
  const target=event.target;
  const root=target?.closest?.('#strategy-optimization');
  if (!root || !target.closest?.('.optimization-create-fields')) return;
  const state=getState()||{};
  const ctx=context(state);
  if (ctx.createOutcomeUnknown || ctx.createSubmitting) return;
  if (target.id==='opt-confirm') {
    if (!target.checked) {
      ctx.confirmedChoiceIdentity=null;
      return;
    }
    const parentDigest=read(root,'opt-parent');
    const strategyVersion=read(root,'opt-strategy-version');
    const parent=optimizationParentPreset(state,parentDigest);
    const required=parent?.strategy_version ?? state.account_configuration?.configuration?.strategy_version;
    const valid=savedStrategyVersions(state).some(item=>item.version_id===strategyVersion)
      && typeof required==='string' && strategyVersion===required
      && strategyVersionBindingReady(state);
    if (!valid) {
      target.checked=false;
      ctx.confirmedChoiceIdentity=null;
      updateOptimizationVersionStatus(root,state);
      return;
    }
    ctx.confirmedChoiceIdentity=strategyChoiceIdentity(state,parentDigest,strategyVersion);
    return;
  }
  clearOptimizationConfirmation(root,state);
  if (target.id==='opt-parent') {
    const parent=optimizationParentPreset(state,target.value);
    const required=parent?.strategy_version ?? state.account_configuration?.configuration?.strategy_version;
    const versionSelect=root.querySelector('#opt-strategy-version');
    const versionExists=savedStrategyVersions(state).some(item=>item.version_id===required);
    if (versionSelect) versionSelect.value=versionExists ? required : '';
  }
  updateOptimizationVersionStatus(root,state);
}
function handlePaperFeedbackFormEdit(event) {
  const target=event.target, root=target?.closest?.('#paper-feedback-candidate');
  if (!root) return;
  const state=getState();observeReportAccount(state);
  const ctx=context(state), fb=feedbackContext(ctx);
  if (ctx.createOutcomeUnknown || ctx.createSubmitting || fb.loading) return;
  if (target.id==='paper-feedback-confirm') { fb.confirmed=target.checked===true;return; }
  const key={
    'paper-feedback-title':'title','paper-feedback-review':'review_id',
    'paper-feedback-summary':'summary_id','paper-feedback-run':'run_id',
  }[target.id];
  if (!key) return;
  fb.form[key]=String(target.value ?? '').trim();fb.confirmed=false;
  if(key!=='title') fb.defaultSelection=false;
  const confirmation=root.querySelector('#paper-feedback-confirm');if(confirmation) confirmation.checked=false;
  if (key!=='title' && event.type==='change') {
    if (key!=='run_id') fb.form.run_id='';
    fb.revision++;
    void refresh();
  }
}
globalThis.document?.addEventListener('input', (event) => {
  if (event.target?.id!=='paper-feedback-confirm') handlePaperFeedbackFormEdit(event);
  if (event.target?.id==='opt-confirm') return;
  handleOptimizationFormEdit(event);
});
globalThis.document?.addEventListener('change', handleOptimizationFormEdit);
globalThis.document?.addEventListener('change', handlePaperFeedbackFormEdit);
