import { onWorkbenchRefresh } from '../app.js';
import { getWorkbench, store } from '../state.js';
import { research, newCommandKey, strategyChat, saveStrategy } from '../api.js';
import { canSubmitResearch, isProductionPaper, isSyntheticSession } from '../workbench-state.js';
import { escapeHtml } from '../format.js';
import { notice } from '../components.js';
import { renderResearchTeam } from '../team-view.js';
import { describeConfidence } from '../confidence.js';
import { archiveActions, mountArchiveView, setResearchArchiveAccountId } from '../research-archives.js';
import { retryCommandKey, completeCommandIntent, settleChatIntent } from '../terminal/command.js';
import { failedResearchReference, hasFailedResearchOutcome, renderAllMarketResearchOutcome, renderResearchFollowup } from '../views/research-outcome.js';

const $ = (id) => document.getElementById(id);
const form = $('research-form');
const submit = $('research-submit');
const snapSelect = $('research-snapshot');
const fieldset = $('symbol-options');
const teamHost = $('research-team');
const researchArchiveAccountId = (state) => {
  const value = state?.account_setup?.account?.account_id;
  return typeof value === 'string' ? value : '';
};
const snapshotList = (state) => Array.isArray(state?.snapshots) ? state.snapshots : [];
setResearchArchiveAccountId(researchArchiveAccountId(getWorkbench()));
let currentChannel = 'room';
let workspace = null;
// A chosen version or local edit owns its CAS basis until explicit load/save.
// Polling must not replace a historical selection or silently rebase edits.
let editorPinned = false;
let editorBaseVersion = 0;
const pageAccounts = new Map();
let pageAccountId = '', pageScope = null, pageEpoch = 0;
const draftIds = ['strategy-title','strategy-draft','strategy-chat-input','research-task','research-expiry','research-snapshot'];
const scopeOf = state => researchArchiveAccountId(state) && state?.strategy_workspace
  && typeof state.strategy_workspace==='object' && !Array.isArray(state.strategy_workspace) ? JSON.stringify([
  researchArchiveAccountId(state), state?.account_configuration?.configuration?.digest ?? null,
  state?.strategy_workspace?.executable_presets?.configuration_digest ?? null,
]) : null;
const pendingStorageKey = accountId => `aqn:research-page:pending:${encodeURIComponent(accountId)}`;
const legacyReviewed = new Map();
const legacyRecoveryHost=document.createElement('div');
legacyRecoveryHost.id='research-legacy-request-recovery';
document.querySelector('main')?.append(legacyRecoveryHost);
function legacyReferences() {
  if(!pageAccountId) return [];
  if(!legacyReviewed.has(pageAccountId)) {
    let refs=[];
    try { const saved=JSON.parse(sessionStorage.getItem(`aqn:research-page:legacy-review:${encodeURIComponent(pageAccountId)}`)||'null');
      if(saved?.reviewed_in_account===pageAccountId && Array.isArray(saved.references)) refs=saved.references;
    } catch {}
    legacyReviewed.set(pageAccountId,refs);
  }
  const refs=[];
  for(const [kind,intent] of [['chat','strategy-chat'],['save','save-strategy'],['research','research-submit']]) {
    let reference=null;
    try { reference=sessionStorage.getItem(`aqn:pending-command:${encodeURIComponent(intent)}`); } catch {}
    if(reference && !legacyReviewed.get(pageAccountId).some(item=>item?.kind===kind && item.reference===reference)) refs.push({kind,reference});
  }
  return refs;
}
function renderLegacyRecovery() {
  legacyRecoveryHost.replaceChildren();
  const refs=legacyReferences();if(!refs.length) return;
  const warning=document.createElement('p');warning.textContent='旧版尚有结果未知的请求，没有可核对的账户和原内容，可能已经执行。请自行核对原讨论、策略版本或研究记录；不会自动重发旧请求。';
  const button=document.createElement('button');button.type='button';button.className='btn';
  button.textContent='保留旧未知引用并继续';button.disabled=!pageUsable();
  const epoch=pageEpoch,accountId=pageAccountId;
  button.addEventListener('click',()=>{
    if(epoch!==pageEpoch || !pageUsable()) return;
    if(!window.confirm('确认已自行核对旧记录？旧请求可能已执行，未知状态不会改为未执行。继续仅允许你另行提交新请求，旧命令及引用全部保留；此按钮本身不会调用模型或写入策略。')) return;
    const preserved=[...legacyReviewed.get(accountId),...refs];legacyReviewed.set(accountId,preserved);
    try { sessionStorage.setItem(`aqn:research-page:legacy-review:${encodeURIComponent(accountId)}`,JSON.stringify({reviewed_in_account:accountId,references:preserved})); } catch {}
    updatePageControls();
  });
  legacyRecoveryHost.append(warning,button);
}
function validPendingBody(kind,body) {
  if(!body || typeof body!=='object' || Array.isArray(body)) return false;
  const fields={chat:['channel','message'],save:['title','content','baseVersion'],research:['snapshot_id','task_id','expires_at','symbols']}[kind];
  if(Object.keys(body).length!==fields.length || fields.some(field=>!Object.hasOwn(body,field))) return false;
  return kind==='chat'?typeof body.channel==='string' && typeof body.message==='string'
    :kind==='save'?typeof body.title==='string' && typeof body.content==='string' && Number.isSafeInteger(body.baseVersion) && body.baseVersion>=0
    :['snapshot_id','task_id','expires_at'].every(field=>typeof body[field]==='string') && Array.isArray(body.symbols) && body.symbols.every(symbol=>typeof symbol==='string');
}
function accountDraft(accountId) {
  if (!pageAccounts.has(accountId)) {
    let pending = {};
    try {
      const saved = JSON.parse(sessionStorage.getItem(pendingStorageKey(accountId)) || 'null');
      if(saved!==null && (saved?.account_id!==accountId || !saved.pending || typeof saved.pending!=='object' || Array.isArray(saved.pending))) throw new Error('PENDING_IDENTITY_UNKNOWN');
      if (saved?.account_id === accountId && saved.pending && typeof saved.pending === 'object') {
        for (const kind of ['chat','save','research']) {
          const item = saved.pending[kind];
          if (item) pending[kind] = typeof item.scope === 'string' && typeof item.key === 'string'
            && validPendingBody(kind,item.body) ? item : { invalid: true };
        }
      }
    } catch { pending = {chat:{invalid:true},save:{invalid:true},research:{invalid:true}}; }
    pageAccounts.set(accountId, {values:{'research-task':newCommandKey()}, symbols:[], pinned:false,
      base:0, channel:'room', status:'', pending, busy:{}, sequence:{chat:0,save:0,research:0}});
  }
  return pageAccounts.get(accountId);
}
function persistPending(owner) {
  try { sessionStorage.setItem(pendingStorageKey(pageAccountId), JSON.stringify({account_id:pageAccountId,pending:owner.pending})); }
  catch { /* In-memory frozen requests remain available. */ }
}
function captureDraft() {
  if (!pageAccountId) return;
  const owner=accountDraft(pageAccountId);
  owner.values=Object.fromEntries(draftIds.map(id=>[id,$(id)?.value || '']));
  owner.symbols=[...document.querySelectorAll('input[name="symbols"]:checked')].map(input=>input.value);
  owner.pinned=editorPinned;owner.base=editorBaseVersion;owner.channel=currentChannel;
  owner.status=$('strategy-status').textContent;
}
function observePageScope(state, error=null) {
  const next=error?null:scopeOf(state);
  if (next === pageScope) return;
  captureDraft();
  if (pageAccountId) accountDraft(pageAccountId).busy={};
  pageEpoch++;pageScope=next;pageAccountId=next?researchArchiveAccountId(state):'';
  workspace=null;
  const owner=pageAccountId?accountDraft(pageAccountId):null;
  editorPinned=owner?.pinned||false;editorBaseVersion=owner?.base||0;currentChannel=owner?.channel||'room';
  draftIds.forEach(id=>{ if($(id)) $(id).value=owner?.values[id]||''; });
  $('strategy-status').textContent=owner?.status||'';
  for(const id of ['strategy-chat-messages','agent-roster','strategy-channel-tabs','strategy-version-select',
    'strategy-bind-info','research-results','research-rationale','research-team','symbol-options']) $(id)?.replaceChildren();
  renderWorkspace(null);
}
store.subscribe(({workbench,workbenchError})=>observePageScope(workbench,workbenchError));
function pageUsable() {
  return Boolean(pageAccountId && pageScope===scopeOf(getWorkbench()) && workspace);
}
function updatePageControls() {
  const owner=pageAccountId?accountDraft(pageAccountId):null, usable=pageUsable();
  const legacy=legacyReferences();
  for (const [kind,id,label] of [['chat','strategy-chat-send','发送'],['save','strategy-save','保存草稿']]) {
    const pending=owner?.pending[kind];
    $(id).disabled=!usable || Boolean(owner?.busy[kind]) || Boolean(pending && pending.scope!==pageScope) || legacy.some(item=>item.kind===kind);
    $(id).textContent=owner?.busy[kind]?'处理中…':pending?'核对原请求 / 同一请求重试':label;
  }
  for(const id of ['strategy-load','strategy-clear','strategy-title','strategy-draft','strategy-chat-input']) $(id).disabled=!usable;
  const pending=owner?.pending;
  $('strategy-chat-note').textContent=$('strategy-chat-note').textContent.split(' 原请求结果尚未确认；')[0];
  if(pending?.chat || pending?.save) $('strategy-chat-note').textContent += ' 原请求结果尚未确认；重试仅核对原内容，不会使用当前编辑内容。配置身份变化时请只读刷新核对原记录。';
  updateResearchSubmitState(getWorkbench());
  renderLegacyRecovery();
}
function beginRequest(kind, body) {
  observePageScope(getWorkbench(),store.get('workbenchError'));
  if (!pageUsable()) throw new Error('当前账户工作区不可读取，请先刷新；原草稿保留。');
  if(legacyReferences().some(item=>item.kind===kind)) throw new Error('旧版请求身份未知，请先自行核对记录并明确保留旧引用后继续。');
  const owner=accountDraft(pageAccountId);
  if(owner.busy[kind]) return null;
  let pending=owner.pending[kind];
  if(pending && (pending.invalid || pending.scope!==pageScope)) throw new Error('原请求配置身份未知或已变化；仅可读取原记录核对，不能重新发送。');
  if(pending && !window.confirm(`原${kind==='chat'?'讨论':kind==='save'?'策略保存':'研究'}结果未知。是否用原内容和原命令核对？\n${kind==='chat'?pending.body.message:kind==='save'?pending.body.title:pending.body.task_id}`)) return null;
  const intent=`research-page:${pageAccountId}:${kind}`;
  if(!pending) {
    pending={scope:pageScope,body:JSON.parse(JSON.stringify(body)),key:retryCommandKey(intent,body)};
    owner.pending[kind]=pending;persistPending(owner);
  }
  const epoch=pageEpoch,sequence=++owner.sequence[kind];owner.busy[kind]=true;
  updatePageControls();
  return {owner,pending,intent,body:pending.body,key:pending.key,current:()=>{
    observePageScope(getWorkbench(),store.get('workbenchError'));
    return epoch===pageEpoch && owner===pageAccounts.get(pageAccountId) && owner.sequence[kind]===sequence;
  },settle:()=>{
    delete owner.pending[kind];completeCommandIntent(intent,pending.body);
    // A restored frozen request may not be registered in command.js's fresh
    // in-memory map. Retire only this exact, now-confirmed scoped reference.
    try {
      const storageKey=`aqn:pending-command:${encodeURIComponent(intent)}`;
      if(JSON.parse(sessionStorage.getItem(storageKey)||'null')?.key===pending.key) sessionStorage.removeItem(storageKey);
    } catch {}
    persistPending(owner);
  },
  finish:()=>{if(epoch===pageEpoch && owner.sequence[kind]===sequence){owner.busy[kind]=false;updatePageControls();}}};
}

const archiveHost = document.createElement('div');
document.querySelector('main')?.append(archiveHost);
mountArchiveView(archiveHost, (message) => notice('研究档案操作未完成', message));
// Account and task transitions invalidate even A -> B -> A pending requests.
let archiveLocateInFlight = false;
let archiveLocateEpoch = 0;
const locateContextKey = (state) => JSON.stringify([
  researchArchiveAccountId(state), state?.scheduler?.last_task?.task_key,
  state?.scheduler?.last_task?.status, failedResearchReference(state),
]);
let archiveLocateContext = locateContextKey(getWorkbench());
store.subscribe(({ workbench }) => {
  const next = locateContextKey(workbench);
  if (next !== archiveLocateContext) {
    archiveLocateContext = next;
    archiveLocateEpoch += 1;
    archiveLocateInFlight = false;
  }
});
$('research-results').addEventListener('click', async (event) => {
  const trigger = event.target.closest('[data-act="archive-locate-team-run"]');
  if (!trigger || !$('research-results').contains(trigger) || trigger.disabled || archiveLocateInFlight) return;
  const expected = failedResearchReference(getWorkbench());
  const fields = { accountId: 'data-account-id', runId: 'data-team-run-id', taskId: 'data-team-task-id',
    bindingHash: 'data-team-binding-hash', snapshotId: 'data-team-snapshot-id',
    snapshotHash: 'data-team-snapshot-hash', status: 'data-team-run-status', errorCode: 'data-team-error-code' };
  if (!expected || Object.entries(fields).some(([key, attr]) => trigger.getAttribute(attr) !== expected[key])) {
    notice('研究记录已变化', '请刷新后重新定位当前账户的原团队记录。');
    return;
  }
  const epoch = archiveLocateEpoch;
  archiveLocateInFlight = true;
  trigger.disabled = true;
  try {
    await archiveActions['archive-locate-team-run'](archiveHost, trigger);
    if (epoch === archiveLocateEpoch && trigger.isConnected) archiveHost.scrollIntoView({ block: 'start' });
  } catch (failure) {
    if (epoch === archiveLocateEpoch) notice('研究档案定位未完成', failure.message);
  } finally {
    if (epoch === archiveLocateEpoch) archiveLocateInFlight = false;
    if (trigger.isConnected) trigger.disabled = false;
  }
});

draftIds.forEach(id=>$(id)?.addEventListener('input',captureDraft));

function mergeMessages(existing, incoming) {
  const merged = new Map();
  for (const message of [...(Array.isArray(existing) ? existing : []), ...(Array.isArray(incoming) ? incoming : [])]) {
    if (!message || typeof message !== 'object') continue;
    const identity = message.message_id || message.request_id
      || `${message.channel || ''}:${message.sender_type || ''}:${message.created_at || ''}:${message.content || ''}`;
    merged.set(identity, message);
  }
  return [...merged.values()]
    .sort((left, right) => String(left.created_at || '').localeCompare(String(right.created_at || '')))
    .slice(-500);
}

function setCapability(state, error) {
  const badge = $('research-badge');
  const help = $('research-help');
  if (error || !state) {
    badge.className = 'pill pill-danger';
    badge.textContent = '状态不可用';
    form.hidden = true;
    help.textContent = error ? `无法读取状态：${error.message}` : '等待状态。';
    return;
  }
  const allowed = canSubmitResearch(state);
  form.hidden = !allowed;
  updateResearchSubmitState(state);
  if (isSyntheticSession(state)) {
    badge.className = 'pill pill-warning';
    badge.textContent = '合成验证';
    help.textContent = '合成协议会话；普通研究表单关闭。结果可能来自 validation fixture。';
  } else if (state.stage === 'BOOTSTRAP_NOT_READY') {
    badge.className = 'pill pill-neutral';
    badge.textContent = '只读启动';
    help.textContent = '当前未装配自动研究；请查看首页资源缺口。策略草稿仍可保存。';
  } else if (state.stage === 'ACCOUNT_SETUP_NOT_READY') {
    badge.className = 'pill pill-warning';
    badge.textContent = '账户阶段';
    help.textContent = '账户初始化不会启动研究；模型、数据、时钟和策略资源仍待就绪。';
  } else if (isProductionPaper(state)) {
    badge.className = 'pill pill-info';
    badge.textContent = '自动主链';
    help.textContent = 'Paper 自动主流程由后端计划触发研究；手工策略讨论仍不能逐单接受或绕过执行守门。';
  } else if (state.runtime) {
    badge.className = 'pill pill-positive';
    badge.textContent = '运行层已接入';
    help.textContent = '可选择快照后提交研究。重试复用同一任务编号。';
  } else {
    badge.className = 'pill pill-warning';
    badge.textContent = '资源不足';
    help.textContent = `等待模型服务与数据证据。缺口：${(state.resource_gaps || []).join('、') || '未知'}`;
  }
  const selectedSnapshot = selectedResearchSnapshot(state);
  if (allowed && selectedSnapshot && selectedSnapshot.research_eligible !== true) {
    help.textContent = `所选快照的研究资格为${selectedSnapshot.research_eligible === false ? '不可用' : '未知'}；请改选明确允许研究的快照。其来源类型和资格依据显示在标的选择框中。`;
  }
}

function snapshotOriginLabel(origin) {
  return ({
    SYNTHETIC: '合成数据',
    IMPORTED_UNVERIFIED: '导入文件，来源未核验',
    OBSERVED_FREE: '观察到的免费来源',
  })[origin] || `未知来源（${origin || '未提供'}）`;
}
function snapshotStatusLabel(status) {
  return ({ READY: '已就绪', BLOCKED: '存在缺口' })[status] || `未知（${status || '未提供'}）`;
}
function eligibilityLabel(value) {
  return value === true ? '是' : value === false ? '否' : '未知';
}
function snapshotProviderLabel(snapshot) {
  return typeof snapshot?.source_provider_id === 'string' && snapshot.source_provider_id.trim()
    ? snapshot.source_provider_id : '未提供';
}
function snapshotRawCoverageLabel(snapshot) {
  const coverage = snapshot?.raw_price_coverage;
  const start = typeof coverage?.start_date === 'string' && coverage.start_date.trim() ? coverage.start_date : null;
  const end = typeof coverage?.end_date === 'string' && coverage.end_date.trim() ? coverage.end_date : null;
  return start && end ? `${start} 至 ${end}` : '未提供';
}
function researchEligibilityLabel(value) {
  return value === true ? '可用于研究' : value === false ? '不可用于研究' : '研究资格未知';
}
function selectedResearchSnapshot(state = getWorkbench()) {
  return snapshotList(state).find((item) => item.id === snapSelect.value) || null;
}
function updateResearchSubmitState(state = getWorkbench()) {
  const owner=pageAccountId?accountDraft(pageAccountId):null;
  const requestedSnapshot=owner?.pending.research?.body?.snapshot_id || snapSelect.value;
  submit.disabled = !pageUsable() || Boolean(owner?.busy.research)
    || legacyReferences().some(item=>item.kind==='research')
    || Boolean(owner?.pending.research && owner.pending.research.scope!==pageScope) || !canSubmitResearch(state)
    || snapshotList(state).find(item=>item.id===requestedSnapshot)?.research_eligible !== true;
  submit.textContent=owner?.busy.research?'正在提交…':owner?.pending.research?'核对原研究请求':'提交研究';
}

function renderSnapshots(state) {
  const list = Array.isArray(state?.snapshots) ? state.snapshots : [];
  const current = snapSelect.value;
  snapSelect.replaceChildren(
    ...[
      (() => {
        const o = document.createElement('option');
        o.value = '';
        o.textContent = list.length ? '选择快照' : '先导入或配置快照';
        return o;
      })(),
      ...list.map((s) => {
        const o = document.createElement('option');
        o.value = s.id;
        o.textContent = `${s.snapshot_id || s.id} · 修订 ${s.revision_id || '未提供'} · ${snapshotOriginLabel(s.origin)} · ${snapshotStatusLabel(s.status)} · ${researchEligibilityLabel(s.research_eligible)} · 提供方 ${snapshotProviderLabel(s)} · 价格日期 ${snapshotRawCoverageLabel(s)} · 截止 ${s.cutoff || '未知'}`;
        return o;
      }),
    ]
  );
  if (list.some((s) => s.id === current)) snapSelect.value = current;
  snapSelect.disabled = !canSubmitResearch(state) || !list.length;
  updateResearchSubmitState(state);
}

function renderSymbols(state) {
  const checked=new Set([...document.querySelectorAll('input[name="symbols"]:checked')].map(input=>input.value));
  const saved=pageAccountId?accountDraft(pageAccountId).symbols:[];
  const id = snapSelect.value;
  const snap = snapshotList(state).find((s) => s.id === id);
  fieldset.disabled = !snap;
  fieldset.replaceChildren();
  const legend = document.createElement('legend');
  legend.textContent = '研究标的';
  fieldset.append(legend);
  if (snap) {
    const provenance = document.createElement('div');
    provenance.className = 'field-hint snapshot-provenance';
    const facts = [
      `数据集：${snap.snapshot_id || '未提供'} · 修订：${snap.revision_id || '未提供'}`,
      `来源类型：${snapshotOriginLabel(snap.origin)} · 状态：${snapshotStatusLabel(snap.status)}`,
      `来源提供方：${snapshotProviderLabel(snap)} · 原始价格日期范围：${snapshotRawCoverageLabel(snap)}（不代表连续覆盖）`,
      `真实数据资格：${eligibilityLabel(snap.real_data_eligible)} · 研究资格：${eligibilityLabel(snap.research_eligible)}`,
      `知识截止：${snap.cutoff || '未知'} · 快照内容 SHA-256：${snap.content_hash || '未提供'}`,
      `数据范围：价格 ${Number.isSafeInteger(snap.raw_price_count) ? snap.raw_price_count : '未知'} 项 · 财务 ${Number.isSafeInteger(snap.financial_count) ? snap.financial_count : '未知'} 项`,
    ];
    facts.forEach((fact) => {
      const line = document.createElement('p');
      line.textContent = fact;
      provenance.append(line);
    });
    const issues = Array.isArray(snap.issues) ? snap.issues : [];
    if (issues.length) {
      const issueLine = document.createElement('p');
      issueLine.textContent = `快照缺口：${issues.map((issue) => issue?.code || issue?.reason_code || issue?.message || JSON.stringify(issue)).join('、')}`;
      provenance.append(issueLine);
    }
    fieldset.append(provenance);
  }
  if (!snap || !(snap.instruments || []).length) {
    const empty = document.createElement('div');
    empty.className = 'field-hint';
    empty.textContent = snap ? '该快照没有可选标的。' : '先选择快照。';
    fieldset.append(empty);
    return;
  }
  snap.instruments.forEach((inst) => {
    const label = document.createElement('label');
    label.style.display = 'block';
    const input = document.createElement('input');
    input.type = 'checkbox';
    input.name = 'symbols';
    input.value = inst.instrument_id;
    input.checked = checked.has(input.value) || saved.includes(input.value);
    label.append(input, document.createTextNode(` ${inst.instrument_id}`));
    fieldset.append(label);
  });
  updateResearchSubmitState(state);
}

function renderResults(state) {
  const host = $('research-results');
  const followup = renderResearchFollowup(state);
  const followupCard = followup ? (() => {
    const wrapper = document.createElement('div');
    wrapper.innerHTML = followup;
    return wrapper.firstElementChild;
  })() : null;
  if (state?.validation?.result) {
    renderOne(host, state.validation.result, true);
    if (followupCard) host.prepend(followupCard);
    return;
  }
  const results = Array.isArray(state?.results) ? state.results : [];
  const graph = Array.isArray(state?.graph_records) ? state.graph_records : [];
  const config = state?.account_configuration?.configuration;
  const lastTask = state?.scheduler?.last_task;
  const layered = config?.universe_mode === 'ALL_MARKET' && config?.research_mode === 'LAYERED';
  const limited = lastTask?.status === 'LIMITED_ANALYSIS' || lastTask?.outcome?.status === 'LIMITED_ANALYSIS';
  const failed = hasFailedResearchOutcome(state);
  const scheduledOutcome = (layered || limited || failed)
    && lastTask && typeof lastTask === 'object'
    ? renderAllMarketResearchOutcome(state, { heading: layered ? '最近全市场研究结果' : failed ? '最近研究失败记录' : '最近有限研究结果', eyebrow: 'Paper 自动研究' }) : '';
  if (!results.length && !graph.length && !scheduledOutcome && !followupCard) {
    host.className = 'empty';
    const msg =
      state?.stage === 'ACCOUNT_SETUP_NOT_READY'
        ? '账户初始化不会启动研究；资源就绪后由调度产生结果。'
        : state?.stage === 'BOOTSTRAP_NOT_READY'
          ? '当前未装配自动研究，尚无研究结果。'
          : isProductionPaper(state)
            ? '尚无后端自动研究结果；是否运行请查看计划状态和资源缺口。'
            : '等待模型服务与数据证据接入。';
    host.innerHTML = `<div class="empty-icon" aria-hidden="true">✦</div><p>${escapeHtml(msg)}</p>`;
    return;
  }
  host.className = 'stack-3';
  const scheduledCard = scheduledOutcome ? (() => {
    const wrapper = document.createElement('div');
    wrapper.innerHTML = scheduledOutcome;
    return wrapper.firstElementChild;
  })() : null;
  host.replaceChildren(...[followupCard, scheduledCard, ...graph.map((item) => wrapGraphRecord(item)), ...results.map((r) => wrapOne(r, false))]
    .filter(Boolean));
}

function renderRationale() {
  const host = $('research-rationale');
  const record = workspace?.latest_research?.graph_record;
  const runtime = workspace?.latest_research?.latest_runtime_result;
  host.replaceChildren();
  const eyebrow = document.createElement('span');
  eyebrow.className = 'eyebrow';
  eyebrow.textContent = '本轮投资原因';
  host.append(eyebrow);
  if (!record && !runtime) {
    const empty = document.createElement('p');
    empty.textContent = '暂无权威研究判断；模型、数据或调度就绪后会显示证据、反证和失效条件。';
    host.append(empty);
    return;
  }
  if (record) {
    const headline = document.createElement('p');
    headline.textContent = `${record.instrument_id || '标的'}：${record.action_bias || '未形成方向'}，置信度 ${describeConfidence(record.confidence, record.confidence_source)}。${record.as_of_time || ''}`;
    host.append(headline);
    const grid = document.createElement('div');
    grid.className = 'research-rationale-grid';
    const invalidators = Array.isArray(record.invalidators) ? record.invalidators : [];
    const evidenceRefs = Array.isArray(record.evidence_refs) ? record.evidence_refs : [];
    const missingDomains = Array.isArray(record.graph_evidence?.missing_domains) ? record.graph_evidence.missing_domains : [];
    const blocks = [
      ['技术/市场', record.analyst_reports?.technical || '未提供'],
      ['多头依据', record.bull_thesis || '未提供'],
      ['空头反证', record.bear_thesis || '未提供'],
      ['失效条件', invalidators.join('、') || '未提供'],
      ['证据引用', evidenceRefs.join('、') || '未提供'],
      ['研究范围', missingDomains.length ? `缺失：${missingDomains.join('、')}` : '范围完整'],
    ];
    blocks.forEach(([label, value]) => {
      const item = document.createElement('div');
      const strong = document.createElement('strong');
      strong.textContent = label;
      const text = document.createElement('span');
      text.textContent = String(value);
      item.append(strong, text);
      grid.append(item);
    });
    host.append(grid);
    return;
  }
  const fallback = document.createElement('p');
  const intents = (runtime.intents || []).map((item) => `${item.instrument_id || '标的'} ${item.action || '未形成方向'}`).join('；');
  fallback.textContent = `运行层研究结果：${intents || '未形成可展示方向'}。详细证据需查看对应研究记录。`;
  host.append(fallback);
}

function wrapGraphRecord(record) {
  const card = document.createElement('article');
  card.className = 'card card-muted';
  const decision = record.decision || {};
  const evidence = record.graph_evidence || {};
  const title = document.createElement('h3');
  title.textContent = `${record.instrument_id || '标的'} · ${decision.action_bias || '未形成方向'} · 置信度 ${describeConfidence(decision.confidence, decision.model_manifest?.confidence_source)}`;
  card.append(title);
  const reason = document.createElement('p');
  reason.textContent = decision.technical_view || '本轮没有可展示的技术分析。';
  card.append(reason);
  const details = document.createElement('details');
  const summary = document.createElement('summary');
  summary.textContent = '查看牛熊论点、证据与失效条件';
  details.append(summary);
  const pre = document.createElement('pre');
  pre.style.whiteSpace = 'pre-wrap';
  pre.textContent = JSON.stringify({
    bull: decision.bull_thesis,
    bear: decision.bear_thesis,
    evidence_refs: decision.evidence_refs,
    invalidators: decision.invalidators,
    scope_status: evidence.scope_status,
    missing_domains: evidence.missing_domains,
  }, null, 2);
  details.append(pre);
  card.append(details);
  return card;
}

function wrapOne(result, synthetic) {
  const card = document.createElement('article');
  card.className = 'card card-muted';
  if (synthetic) {
    const tag = document.createElement('span');
    tag.className = 'pill pill-warning';
    tag.textContent = 'SYNTHETIC fixture';
    card.append(tag);
  }
  const pre = document.createElement('pre');
  pre.style.whiteSpace = 'pre-wrap';
  pre.style.marginTop = 'var(--space-2)';
  pre.textContent = JSON.stringify(result, null, 2);
  card.append(pre);
  return card;
}

function avatarFor(message) {
  if (message.sender_type === 'USER') return '你';
  if (message.sender_type === 'AGENT') return (message.sender_name || 'A').slice(0, 1);
  return '系统';
}

function visibleMessages() {
  const messages = Array.isArray(workspace?.messages) ? workspace.messages : [];
  return currentChannel === 'room' ? messages : messages.filter((item) => item.channel === currentChannel);
}

function renderChatMessages() {
  const renderedEpoch=pageEpoch;
  const host = $('strategy-chat-messages');
  const messages = visibleMessages();
  if (!messages.length) {
    host.className = 'strategy-messages empty';
    host.innerHTML = '<div class="empty-icon" aria-hidden="true">✦</div><p>还没有本聊天室的讨论。可以先询问本轮判断的证据和反证。</p>';
    return;
  }
  host.className = 'strategy-messages';
  host.replaceChildren(...messages.map((message) => {
    const row = document.createElement('article');
    row.className = `chat-message ${message.sender_type === 'USER' ? 'user' : 'agent'}`;
    const avatar = document.createElement('div');
    avatar.className = `chat-avatar ${message.sender_type === 'USER' ? 'user' : 'system'}`;
    avatar.textContent = avatarFor(message);
    const body = document.createElement('div');
    const meta = document.createElement('div');
    meta.className = 'chat-meta';
    meta.textContent = `${message.sender_name || '系统'} · ${message.created_at || ''}`;
    const bubble = document.createElement('div');
    bubble.className = 'chat-bubble';
    bubble.textContent = message.content;
    body.append(meta, bubble);
    const evidence = message.evidence && typeof message.evidence === 'object' ? message.evidence : {};
    const tags = Object.entries(evidence).filter(([, value]) => value !== null && value !== undefined && value !== '').slice(0, 4);
    if (tags.length) {
      const evidenceBox = document.createElement('div');
      evidenceBox.className = 'chat-evidence';
      tags.forEach(([key, value]) => {
        const tag = document.createElement('span');
        tag.textContent = `${key}: ${String(value).slice(0, 100)}`;
        evidenceBox.append(tag);
      });
      body.append(evidenceBox);
    }
    if (message.sender_type === 'AGENT') {
      const apply = document.createElement('button');
      apply.type = 'button';
      apply.className = 'btn btn-ghost btn-sm';
      apply.textContent = '加入编辑器';
      apply.addEventListener('click', () => {
        if(renderedEpoch!==pageEpoch || !pageUsable()) return;
        $('strategy-draft').value = `${$('strategy-draft').value.trim()}\n\n${message.content}`.trim();
        editorPinned = true;
        $('strategy-status').textContent = '已加入编辑器，尚未保存版本';
        $('strategy-draft').focus();
      });
      body.append(apply);
    }
    row.append(avatar, body);
    return row;
  }));
  host.scrollTop = host.scrollHeight;
}

function selectChannel(channel) {
  if(!pageUsable()) return;
  currentChannel = channel;
  const selected = (workspace?.channels || []).find((item) => item.id === currentChannel);
  $('strategy-channel-title').textContent = selected?.name || '总聊天室';
  document.querySelectorAll('.strategy-channel-tab').forEach((tab) => {
    tab.setAttribute('aria-selected', tab.dataset.channel === currentChannel ? 'true' : 'false');
  });
  renderChatMessages();
}

function renderAgents() {
  const host = $('agent-roster');
  const agents = Array.isArray(workspace?.agents) ? workspace.agents : [];
  if (!agents.length) {
    host.className = 'agent-roster empty';
    host.textContent = '角色配置不可用。';
    return;
  }
  host.className = 'agent-roster';
  host.replaceChildren(...agents.map((agent) => {
    const card = document.createElement('article');
    card.className = 'agent-card';
    card.tabIndex = 0;
    card.addEventListener('click', () => selectChannel(agent.id));
    card.addEventListener('keydown', (event) => { if (event.key === 'Enter') selectChannel(agent.id); });
    const head = document.createElement('div');
    head.className = 'agent-card-head';
    const dot = document.createElement('span');
    dot.className = 'agent-status';
    dot.dataset.status = agent.status || '';
    const name = document.createElement('strong');
    name.textContent = agent.label || agent.name;
    const status = document.createElement('span');
    status.className = `pill ${agent.status === 'READY' ? 'pill-positive' : 'pill-warning'}`;
    status.textContent = agent.status === 'READY' ? '可讨论' : '待模型';
    head.append(dot, name, status);
    const responsibility = document.createElement('p');
    responsibility.textContent = agent.responsibility;
    const meta = document.createElement('div');
    meta.className = 'agent-card-meta';
    meta.textContent = `${agent.permission} · ${agent.evidence_status}`;
    card.append(head, responsibility, meta);
    return card;
  }));
}

function renderChannelTabs() {
  const host = $('strategy-channel-tabs');
  const channels = Array.isArray(workspace?.channels) ? workspace.channels : [];
  host.replaceChildren(...channels.map((channel) => {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'strategy-channel-tab';
    button.dataset.channel = channel.id;
    button.setAttribute('role', 'tab');
    button.setAttribute('aria-selected', channel.id === currentChannel ? 'true' : 'false');
    button.textContent = channel.name;
    button.addEventListener('click', () => selectChannel(channel.id));
    return button;
  }));
}

function renderStrategyEditor() {
  const current = workspace?.strategy?.current;
  const versions = Array.isArray(workspace?.strategy?.versions) ? workspace.strategy.versions : [];
  const select = $('strategy-version-select');
  const previous = select.value;
  select.replaceChildren(...[
    (() => { const option = document.createElement('option'); option.value = ''; option.textContent = '选择已保存版本'; return option; })(),
    ...versions.map((version) => {
      const option = document.createElement('option');
      option.value = String(version.version);
      option.textContent = `v${version.version} · ${version.title}`;
      return option;
    }),
  ]);
  if (versions.some((version) => String(version.version) === previous)) select.value = previous;
  if (!editorPinned && current) {
    $('strategy-title').value = current.title || '未命名策略草稿';
    $('strategy-draft').value = current.content || '';
    editorBaseVersion = Number(current.version || 0);
  }
  const bound = workspace?.strategy?.bound_execution_version;
  $('strategy-bind-info').textContent = bound
    ? `运行时绑定版本：${bound}。当前编辑器保存的是研究草稿，需显式运行配置才会改变绑定。`
    : '当前草稿不绑定执行策略；保存不会启动自动买卖。';
}

function renderWorkspace(state) {
  workspace = pageAccountId && scopeOf(state)===pageScope ? state?.strategy_workspace || null : null;
  for(const id of ['strategy-chat-messages','agent-roster','strategy-channel-tabs','strategy-version-select',
    'strategy-title','strategy-draft','research-rationale']) $(id).hidden=!workspace;
  const capability = workspace?.chat_capability;
  const status = $('strategy-chat-status');
  if (!workspace) {
    status.className = 'pill pill-danger';
    status.textContent = '工作区不可用';
    $('strategy-chat-note').textContent = '无法读取 profile 工作区。';
    updatePageControls();
    return;
  }
  status.className = capability?.status === 'READY' ? 'pill pill-positive' : 'pill pill-warning';
  status.textContent = capability?.status === 'READY' ? `模型可用 · ${capability.model || '已绑定'}` : '模型未就绪';
  $('strategy-chat-note').textContent = capability?.status === 'READY'
    ? '角色通过已配置的模型服务生成研究文本；输出不具备交易执行权限。'
    : `问题仍可保存到讨论记录，但不会生成假回答：${capability?.reason || 'MODEL_CAPABILITY_NOT_READY'}`;
  renderChannelTabs();
  renderAgents();
  renderStrategyEditor();
  renderRationale();
  selectChannel(currentChannel);
  updatePageControls();
}

snapSelect.addEventListener('change', () => {
  const state = getWorkbench();
  if(pageAccountId) accountDraft(pageAccountId).symbols=[];
  fieldset.replaceChildren();
  renderSymbols(state);
  updateResearchSubmitState(state);
  captureDraft();
});
fieldset.addEventListener('change',captureDraft);

form.addEventListener('submit', async (e) => {
  e.preventDefault();
  let request;
  try {
    observePageScope(getWorkbench(),store.get('workbenchError'));
    const state=getWorkbench(), original=pageAccountId?accountDraft(pageAccountId).pending.research?.body:null;
    if (!canSubmitResearch(state)) throw new Error('当前阶段不允许提交研究。');
    const snapshotId=original?.snapshot_id || snapSelect.value;
    const selectedSnapshot=snapshotList(state).find(item=>item.id===snapshotId);
    if (selectedSnapshot?.research_eligible !== true) throw new Error('原快照研究资格未知或不可用，请读取数据来源与原任务核对。');
    const body=original || {snapshot_id:snapshotId,task_id:$('research-task').value.trim(),
      expires_at:$('research-expiry').value.trim(),
      symbols:[...document.querySelectorAll('input[name="symbols"]:checked')].map(input=>input.value)};
    if(!body.task_id || !body.symbols?.length) throw new Error('请填写任务编号并至少选择一个标的。');
    request=beginRequest('research',body);if(!request) return;
    await research(request.body,request.key);
    if(!request.current()) return;
    const refreshed=await window.aqnRefreshWorkbench({afterMutation:true});
    if(!request.current()) return;
    if(refreshed) request.settle();
    notice('研究请求已返回',refreshed?'请核对权威结果；请求返回不代表研究成功。':'状态尚未确认，保留原研究请求。');
  } catch(error) { if(!request || request.current()) notice('研究未完成',error.message); }
  finally { request?.finish(); }
});

$('strategy-chat-form').addEventListener('submit', async (event) => {
  event.preventDefault();let request;
  try {
    observePageScope(getWorkbench(),store.get('workbenchError'));
    const message=$('strategy-chat-input').value.trim();
    const pending=pageAccountId?accountDraft(pageAccountId).pending.chat:null;
    if(!message && !pending) throw new Error('请输入要讨论的策略问题。');
    request=beginRequest('chat',{channel:currentChannel,message});if(!request) return;
    const response=await strategyChat(request.body.channel,request.body.message,request.key);
    if(!request.current()) return;
    const settled=settleChatIntent(request.intent,request.body,response);
    if(settled) request.settle();
    workspace.messages=mergeMessages(workspace.messages,response.messages);
    if(settled && currentChannel===request.body.channel && $('strategy-chat-input').value.trim()===request.body.message) $('strategy-chat-input').value='';
    renderChatMessages();captureDraft();
    const outcome=response.outcome_status||response.status;
    if(!settled) notice('Agent 结果尚未确认','保留原问题，明确重试只核对同一请求；不会另建模型调用。');
    else if(outcome==='NOT_READY') notice('问题已记录',`Agent 尚未回答：${response.reason||'模型未就绪'}`);
    else if(outcome==='FAILED'||outcome==='LEGACY_RECORDED') notice('Agent 未完成',`请核对原记录：${response.reason||outcome}`);
    else notice('讨论已更新','请核对回答中的证据、假设与失效条件。');
  } catch(error) { if(!request || request.current()) notice('发送未完成',error.message); }
  finally { request?.finish(); }
});

['strategy-title', 'strategy-draft'].forEach((id) => $(id).addEventListener('input', () => {
  editorPinned = true;
  $('strategy-status').textContent = '编辑中…';
}));

$('strategy-save').addEventListener('click', async () => {
  let request;
  try {
    observePageScope(getWorkbench(),store.get('workbenchError'));
    request=beginRequest('save',{title:$('strategy-title').value.trim()||'未命名策略草稿',
      content:$('strategy-draft').value,baseVersion:editorBaseVersion});
    if(!request) return;
    editorPinned=true;captureDraft();
    const response=await saveStrategy(request.body,request.key);
    if(!request.current()) return;
    const saved=response?.strategy;
    if(response?.status!=='SAVED' || !Number.isSafeInteger(saved?.version) || saved.version!==request.body.baseVersion+1
      || saved.title!==request.body.title.trim() || saved.content!==request.body.content.trim()) {
      throw new Error('服务器回执不能确认原保存内容；保留原请求，请读取已保存版本核对。');
    }
    request.settle();editorPinned=true;editorBaseVersion=saved.version;
    $('strategy-status').textContent=$('strategy-draft').value===request.body.content
      && ($('strategy-title').value.trim()||'未命名策略草稿')===request.body.title
      ?`已保存服务器版本 v${saved.version}（草稿）`:`服务器已保存 v${saved.version}；当前编辑尚未保存`;
    captureDraft();
    await window.aqnRefreshWorkbench({afterMutation:true});
    if(request.current()) notice('策略版本已保存','新版本已写入原账户，不会自动启用或下单。');
  } catch(error) {
    if(!request || request.current()) {
      // These original owner errors occur before INSERT/commit. Unknown
      // transport and command-reuse outcomes retain the frozen request.
      if(request && ['STRATEGY_VERSION_CONFLICT','STRATEGY_CONTENT_INVALID','STRATEGY_TITLE_INVALID',
        'STRATEGY_BASE_VERSION_INVALID'].includes(error.code)) request.settle();
      $('strategy-status').textContent=request && !request.owner.pending.save?'原保存被拒绝，请核对最新版本或修正输入后再保存':'保存结果未确认；原请求保留';
      notice('保存未完成',error.message);
    }
  } finally { request?.finish(); }
});

$('strategy-load').addEventListener('click', () => {
  if(!pageUsable()) return;
  if(accountDraft(pageAccountId).pending.save) return notice('原保存尚未确认','请先用原请求核对；不会用新版本重放旧保存。');
  const selected = Number($('strategy-version-select').value);
  const version = (workspace?.strategy?.versions || []).find((item) => Number(item.version) === selected);
  if (!version) return notice('未选择版本', '请选择一个已保存的策略版本。');
  $('strategy-title').value = version.title;
  $('strategy-draft').value = version.content;
  editorBaseVersion = version.version;
  editorPinned = true;
  $('strategy-status').textContent = Number(version.version) === Number(workspace?.strategy?.current?.version)
    ? `已载入最新草稿 v${version.version}，修改后保存会创建新版本`
    : `已载入历史草稿 v${version.version}；保存将被版本冲突保护拒绝。请先核对并载入最新版本再编辑。`;
});

$('strategy-clear').addEventListener('click', () => {
  if(!pageUsable()) return;
  if (!window.confirm('确认清空编辑器？服务器上的已保存版本不会删除。')) return;
  $('strategy-title').value = '未命名策略草稿';
  $('strategy-draft').value = '';
  editorPinned = true;
  $('strategy-status').textContent = '已清空编辑器，尚未保存';
});

$('refresh-workbench')?.addEventListener('click', () => window.aqnRefreshWorkbench?.({ announce: true }));

onWorkbenchRefresh((state, error) => {
  observePageScope(state,error);
  setResearchArchiveAccountId(error?'':researchArchiveAccountId(state));
  setCapability(state, error);
  if (state && !error) {
    renderSnapshots(state);
    renderSymbols(state);
    renderResults(state);
    renderWorkspace(state);
    renderResearchTeam(state, teamHost);
  } else renderWorkspace(null);
});

const initial = getWorkbench();
observePageScope(initial,store.get('workbenchError'));
if (initial && !store.get('workbenchError')) {
  setCapability(initial, null);
  renderSnapshots(initial);
  renderSymbols(initial);
  renderResults(initial);
  renderWorkspace(initial);
  renderResearchTeam(initial, teamHost);
} else renderWorkspace(null);
