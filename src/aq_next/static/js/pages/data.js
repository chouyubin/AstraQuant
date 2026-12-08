import { onWorkbenchRefresh } from '../app.js';
import { getWorkbench } from '../state.js';
import { captureFreeSnapshot, importSnapshot, newCommandKey } from '../api.js';
import { notice } from '../components.js';
import { renderResearchFollowup } from '../views/research-outcome.js';

const $ = (id) => document.getElementById(id);
const capture = $('capture-free-snapshot');
const freeBegin = $('free-data-begin');
const freeEnd = $('free-data-end');
const importFile = $('import-file');
const importCutoff = $('import-cutoff');
const importSubmit = $('import-submit');
const importHelp = $('import-help');
const captureResult = document.createElement('p');
captureResult.className = 'field-hint';
captureResult.setAttribute?.('role', 'status');
$('free-data-help')?.parentElement?.append(captureResult);
const sourceStatus = document.createElement('div');
$('snapshots')?.parentElement?.append(sourceStatus);
let accountEpoch = 0;
let accountIdentity = null;
let capturePending = null;
let importPending = null;
const record = value => value && typeof value === 'object' && !Array.isArray(value);
const knownBoolean = value => value === true ? 'true' : value === false ? 'false' : '未知';

function syncAccount(state, failed = false) {
  const next = state?.account_setup?.account?.account_id || '';
  if (failed || next !== accountIdentity) {
    accountIdentity = next;
    accountEpoch += 1;
    capturePending = null; importPending = null;
    captureResult.textContent = '';
    importHelp.textContent = '导入仅保存本地快照；来源与模型输入许可需分别核实，不授予交易资格。';
  }
  importSubmit.disabled = Boolean(importPending) || failed;
}

const issueDomains = {
  FINANCIALS_MISSING: '财务', EQUITY_EVIDENCE_MISSING: '证券状态/股本证据',
  RAW_PRICE_MISSING: '行情原始价格', RESEARCH_PRICE_MISSING: '行情复权价格',
  CALENDAR_MISSING: '交易日历', CALENDAR_CONFLICT: '交易日历',
};
function issueText(issue) {
  if (!record(issue)) return '缺失记录格式未知';
  const domain = issueDomains[issue.code] || issue.path || '范围未提供';
  return `${domain}：${issue.code || '原因码未提供'}${issue.message ? ` · ${issue.message}` : ''}`;
}
function snapshotReceiptText(summary) {
  return `结构状态 ${summary?.status || '未知'}；real_data_eligible=${knownBoolean(summary?.real_data_eligible)}；`
    + `research_eligible=${knownBoolean(summary?.research_eligible)}（仅数据层范围判断）。`
    + (Array.isArray(summary?.issues) && summary.issues.length ? `缺失/限制：${summary.issues.map(issueText).join('；')}。` : '')
    + '本地保存或上述标记均不代表模型输入已获准、完整研究就绪或交易资格。';
}
function confirmedSnapshotReceipt(summary) {
  return record(summary) && typeof (summary.id || summary.snapshot_id) === 'string'
    && Boolean(summary.id || summary.snapshot_id) && typeof summary.status === 'string'
    && typeof summary.real_data_eligible === 'boolean' && typeof summary.research_eligible === 'boolean'
    && Array.isArray(summary.issues);
}
function dataFailureText(error) {
  const code = error?.code || error?.message || 'UNKNOWN';
  const labels = {
    ANALYSIS_SOURCE_EF_MARKET_ENTITLEMENT_REQUIRED: '行情采集用途尚无可用核验依据',
    ANALYSIS_SOURCE_F10_FINANCIAL_ENTITLEMENT_REQUIRED: '财务采集用途尚无可用核验依据',
    SNAPSHOT_MODEL_INPUT_EF_MARKET_RIGHTS_VERIFIER_REQUIRED: '行情模型输入用途尚无可用核验依据',
    SNAPSHOT_MODEL_INPUT_F10_FINANCIAL_RIGHTS_VERIFIER_REQUIRED: '财务模型输入用途尚无可用核验依据',
    SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED: '该快照来源未登记模型输入核验器',
    SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED: '该本地或远程模型输入用途未获准',
    SNAPSHOT_MODEL_INPUT_FIELD_MISSING: '所需字段缺失',
    SNAPSHOT_MODEL_INPUT_FIELD_AFTER_CUTOFF: '字段晚于本轮知识截止时间',
    SNAPSHOT_RECEIPT_UNCONFIRMED: '返回内容没有完整快照回执，保存结果未确认；请读取列表，不自动重试',
  };
  return `${labels[code] ? `${labels[code]}（${code}）` : code}。不能据此认定来源、模型输入或交易已就绪。`;
}
function renderSourceStatus(state, error) {
  if (error || !state) {
    sourceStatus.textContent = '当前账户来源与模型输入状态不可读取；旧记录已清除。';
    return;
  }
  const team = state.research_team || state.application?.research_team;
  sourceStatus.innerHTML = (team ? renderResearchFollowup(state) : '')
    || '<p class="field-hint">尚无本轮来源采集及模型输入记录。不能从快照已保存推断行情、财务或新闻已获准用于模型。</p>';
  const source = team?.source_refresh;
  if (Array.isArray(source?.limitations) && source.limitations.length) {
    const limits = document.createElement('p');
    limits.className = 'field-hint';
    limits.textContent = `来源采集原限制：${source.limitations.filter(value => typeof value === 'string').join('；')}。局部来源缺失不等于完整研究就绪。`;
    sourceStatus.append(limits);
  }
}


const shanghaiParts = Object.fromEntries(new Intl.DateTimeFormat('en-CA', {
  timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit',
}).formatToParts(new Date()).map(({ type, value }) => [type, value]));
const shanghaiToday = `${shanghaiParts.year}-${shanghaiParts.month}-${shanghaiParts.day}`;
const today = new Date(`${shanghaiToday}T00:00:00Z`);
const prior = new Date(today);
prior.setUTCDate(today.getUTCDate() - 7);
const isoDate = (value) => value.toISOString().slice(0, 10);
freeBegin.value = freeBegin.value || isoDate(prior);
freeEnd.value = freeEnd.value || isoDate(today);

// Capturing display/research data and admitting model inputs are separate decisions.
function canCaptureFreeData(state) {
  return !!state && !state.validation && state.account_configuration?.status === 'CONFIGURED';
}

function setFreeDataCapability(state, error) {
  const badge = $('free-data-capability');
  const allowed = !error && canCaptureFreeData(state);
  capture.disabled = !allowed || Boolean(capturePending);
  if (error) {
    badge.className = 'pill pill-danger';
    badge.textContent = '状态不可用';
    $('free-data-help').textContent = `无法读取状态：${error.message}`;
  } else if (!allowed) {
    badge.className = 'pill pill-neutral';
    badge.textContent = '等待配置';
    $('free-data-help').textContent = '先完成同账户配置；来源资格和 Paper 确认仍由后端分别判断。';
  } else {
    badge.className = 'pill pill-positive';
    badge.textContent = '可请求';
    $('free-data-help').textContent = '优先 efinance 0.5.9 · Eastmoney 日线；上游不可用时后端可有界切换 AKShare。保存不等于模型输入获准，实际来源以回执为准。';
  }
}

function renderSnapshots(state) {
  const host = $('snapshots');
  const list = Array.isArray(state?.snapshots) ? state.snapshots : [];
  if (!list.length) {
    host.className = 'empty';
    host.innerHTML = '<div class="empty-icon" aria-hidden="true">✦</div><p>尚无本次会话导入的快照。</p>';
    return;
  }
  host.className = 'stack-2';
  host.replaceChildren(
    ...list.map((s) => {
      const card = document.createElement('article');
      card.className = 'card card-muted';
      const title = document.createElement('strong');
      title.textContent = s.id || s.snapshot_id || 'snapshot';
      const meta = document.createElement('p');
      meta.className = 'field-hint';
      meta.textContent = `来源 ${s.origin || 'UNKNOWN'} · 提供者 ${s.source_provider_id || '未知'} · 截止 ${s.cutoff || '—'} · 标的 ${Array.isArray(s.instruments) ? s.instruments.length : '未知'}`;
      const eligibility = document.createElement('p');
      eligibility.className = 'field-hint';
      eligibility.textContent = snapshotReceiptText(s);
      card.append(title, meta, eligibility);
      return card;
    })
  );
}

$('refresh-workbench')?.addEventListener('click', () => window.aqnRefreshWorkbench?.({ announce: true }));

capture.addEventListener('click', async () => {
  const state = getWorkbench();
  syncAccount(state);
  if (capturePending) return;
  if (!canCaptureFreeData(state)) return notice('抓取不可用', '请先完成同账户配置。');
  const begin = freeBegin.value;
  const end = freeEnd.value;
  if (!begin || !end) return notice('缺少日期', '请选择开始和结束日期。');
  const epoch = accountEpoch;
  const token = {};
  capturePending = token;
  const current = () => epoch === accountEpoch && capturePending === token;
  capture.disabled = true;
  captureResult.textContent = '正在请求，等待原快照回执；页面刷新不会重复发送。';
  try {
    const summary = await captureFreeSnapshot(begin, end, newCommandKey());
    if (!current()) return;
    if (!confirmedSnapshotReceipt(summary)) throw new Error('SNAPSHOT_RECEIPT_UNCONFIRMED');
    captureResult.textContent = snapshotReceiptText(summary)
      + (summary.end_clamped ? ` 请求结束日 ${summary.requested_end || '未知'}，实际覆盖到 ${summary.covered_through || '未知'}；${summary.end_clamped}。` : '');
    notice('免费快照已导入', captureResult.textContent);
    await window.aqnRefreshWorkbench?.();
  } catch (err) {
    if (!current()) return;
    captureResult.textContent = dataFailureText(err);
    notice('免费数据未完成', captureResult.textContent);
  } finally {
    if (current()) { capturePending = null; setFreeDataCapability(getWorkbench(), null); }
  }
});

// Hand import remains an advanced offline-data entry. The original host
// decides whether the request is admissible; its refusal never becomes success.
importSubmit.addEventListener('click', async () => {
  syncAccount(getWorkbench());
  if (importPending) return;
  const file = importFile.files?.[0];
  const cutoff = importCutoff.value.trim();
  if (!file) return notice('缺少文件', '请选择 JSON 市场快照。');
  if (!cutoff) return notice('缺少截止时间', '请填写含时区的知识截止时间。');
  const epoch = accountEpoch;
  const token = {};
  importPending = token;
  const current = () => epoch === accountEpoch && importPending === token;
  importSubmit.disabled = true;
  importHelp.textContent = '正在读取并导入所选文件，等待原快照回执。';
  try {
    const documentText = await file.text();
    if (!current()) return;
    const summary = await importSnapshot(documentText, cutoff);
    if (!current()) return;
    if (!confirmedSnapshotReceipt(summary)) throw new Error('SNAPSHOT_RECEIPT_UNCONFIRMED');
    importHelp.textContent = snapshotReceiptText(summary);
    notice('快照已导入（来源未核验）', importHelp.textContent);
    await window.aqnRefreshWorkbench?.();
  } catch (err) {
    if (!current()) return;
    importHelp.textContent = dataFailureText(err);
    notice('导入未完成', importHelp.textContent);
  } finally {
    if (current()) { importPending = null; importSubmit.disabled = false; }
  }
});

onWorkbenchRefresh((state, error) => {
  syncAccount(state, Boolean(error));
  setFreeDataCapability(state, error);
  renderSnapshots(error ? null : state);
  renderSourceStatus(state, error);
});
syncAccount(getWorkbench());
setFreeDataCapability(getWorkbench(), null);
renderSnapshots(getWorkbench());
renderSourceStatus(getWorkbench(), null);
