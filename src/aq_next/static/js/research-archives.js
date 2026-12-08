// One source-only archive view shared by the terminal and research page.
import { fetchResearchArchives, saveResearchArchive, loadResearchArchive, setResearchArchiveVisibility, readResearchArchiveWrite, listResearchArchiveWrites } from './api.js';
import { esc } from './terminal/format.js';
import { retryCommandKey, completeCommandIntent } from './terminal/command.js';
import { prepareResearchArchivesDownload, refreshResearchArchivesDownload } from './history-records.js';

let catalogue = null;
let catalogueText = '';
let catalogueAccountId = '';
let archiveAccountId = '';
let archiveAccountEpoch = 0;
let catalogueRequestSequence = 0;
let error = null;
let trace = [];
let traceRun = null;
let paused = false;
let role = '';
let roleChoice = '';
let report = null;
let reportText = '';
let reportAccountId = '';
let reportRequestSequence = 0;
let activeViewRequest = null;
const archiveMounts = new WeakMap();
const archiveSelectionRoots = new WeakSet();
const archivePendingWrites = new Map();
const archivePendingStorageErrors = new Map();
const ARCHIVE_PENDING_PREFIX = 'aqn:pending-command:research-archive:';
const ARCHIVE_PENDING_LIMIT = 32;
let sourceChoice = '';
let sourceOffset = 0;
let archiveOffset = 0;
let archiveQuery = '';
let feedback = '';
let archiveExport = null;
let exportController = null;
let exportSequence = 0;
let exportStatus = '';
let exportRunning = false;
let exportFormat = 'json';
let selectedTeamLookup = null;
let selectedTeamSequence = 0;
let writeDiscovery = null;
let writeDiscoverySequence = 0;
let writeDiscoveryBusy = false;
let writeDiscoveryError = '';

function resetArchiveExport() {
  exportSequence += 1;
  exportController?.abort();
  exportController = null;
  archiveExport = null;
  exportRunning = false;
  exportStatus = '';
}

function changed() { window.dispatchEvent(new Event('aqn-research-view')); }

export function setResearchArchiveAccountId(value) {
  const next = typeof value === 'string' ? value : '';
  if (next === archiveAccountId) return false;
  archiveAccountId = next;
  archiveAccountEpoch += 1;
  writeDiscoverySequence += 1; writeDiscovery = null; writeDiscoveryBusy = false; writeDiscoveryError = '';
  activeViewRequest = null;
  selectedTeamSequence += 1;
  selectedTeamLookup = null;
  resetArchiveExport();
  catalogueRequestSequence += 1;
  reportRequestSequence += 1;
  catalogue = null;
  catalogueText = '';
  catalogueAccountId = '';
  trace = [];
  traceRun = null;
  report = null;
  reportText = '';
  reportAccountId = '';
  sourceChoice = '';
  sourceOffset = 0;
  archiveOffset = 0;
  archiveQuery = '';
  role = '';
  roleChoice = '';
  paused = false;
  error = null;
  feedback = '';
  changed();
  return true;
}

function normalizeArchiveQuery(value) {
  if (typeof value !== 'string') return '';
  const bounded = Array.from(value.normalize('NFC').trim()).slice(0, 128).join('');
  return bounded.trim() ? bounded : '';
}

export async function refreshArchiveView() {
  selectedTeamSequence += 1;
  selectedTeamLookup = null;
  if (!archiveAccountId) {
    catalogue = null;
    catalogueText = '';
    catalogueAccountId = '';
    trace = [];
    traceRun = null;
    error = '当前账户未就绪，不能读取研究档案。';
    feedback = '';
    changed();
    return;
  }
  const requestAccountId = archiveAccountId;
  const scope = archiveScope();
  const reportSequenceAtStart = reportRequestSequence;
  const requestSequence = ++catalogueRequestSequence;
  try {
    const response = await fetchResearchArchives({
      source_offset: sourceOffset, archive_offset: archiveOffset, archive_query: archiveQuery,
    });
    if (requestSequence !== catalogueRequestSequence || !archiveScopeCurrent(scope)) return;
    catalogue = response;
    catalogueText = JSON.stringify(response, null, 2);
    catalogueAccountId = requestAccountId;
    if (typeof catalogue.archive_query === 'string') archiveQuery = normalizeArchiveQuery(catalogue.archive_query);
    error = null;
    if (!paused) { trace = catalogue.trace || []; traceRun = catalogue.latest_team_run || null; }
    else {
      trace = trace.filter(item => catalogue.source_status?.[item.source_kind]?.status !== 'UNAVAILABLE');
      if (catalogue.source_status?.TEAM?.status === 'UNAVAILABLE') traceRun = null;
    }
    if (!sourceChoice) sourceChoice = catalogue.source_candidates?.[0]?.source_digest || '';
    if (reportRequestSequence === reportSequenceAtStart && report && catalogue.source_status?.[report.archive.manifest.source_kind]?.status === 'UNAVAILABLE') {
      report = null; reportText = ''; reportAccountId = '';
    }
  } catch (failure) {
    if (requestSequence !== catalogueRequestSequence || !archiveScopeCurrent(scope)) return;
    catalogue = null;
    catalogueText = '';
    catalogueAccountId = '';
    trace = [];
    traceRun = null;
    if (reportRequestSequence === reportSequenceAtStart) { report = null; reportText = ''; reportAccountId = ''; reportRequestSequence += 1; }
    error = failure.message;
    feedback = '';
    throw failure;
  } finally { if (archiveScopeCurrent(scope) && requestSequence === catalogueRequestSequence) changed(); }
}

export function selectTrace(records, selectedRole) {
  return records.filter((record) => !selectedRole || record.role_id === selectedRole);
}

function newsAnalysisSummary(item) {
  const content = item.content;
  if (item.source_kind !== 'TEAM' || !content || typeof content !== 'object'
      || content.schema_id !== 'AQN-PAPER-NEWS-FOLLOWUP/1') return '';
  const statuses = {
    PARTIAL: '部分来源已分析', LIMITED_ANALYSIS: '已取得有限分析',
    SKIPPED: '本轮分析已跳过', NOT_READY: '本轮分析未就绪',
    UNCHANGED: '来源未变化', NOT_NEEDED: '本轮无需新增分析',
  };
  const reasons = {
    NEWS_INPUT_EXCEEDS_ANALYSIS_BOUND: '该证券输入超过本轮分析上限',
    NEWS_BATCH_INPUT_LIMIT: '本批累计输入达到上限，本轮暂缓分析',
  };
  const analyzed = content.analyzed_instruments;
  const analyzedText = Array.isArray(analyzed) && analyzed.every(value => typeof value === 'string')
    ? analyzed.length ? analyzed.join('、') : '无' : '未知（记录未提供有效名单）';
  const skipped = content.analysis_skipped;
  const skippedText = Array.isArray(skipped)
    ? skipped.length ? skipped.map(row => row && typeof row === 'object'
        && typeof row.instrument_id === 'string' && typeof row.reason === 'string'
      ? `${row.instrument_id}：${Object.hasOwn(reasons, row.reason) ? reasons[row.reason] : row.reason}`
      : '有未能识别的跳过记录，请查看原始内容').join('；') : '无'
    : '未知（记录未提供）';
  return `<div aria-label="新闻分析范围"><p>${esc(Object.hasOwn(statuses, content.analysis_status) ? statuses[content.analysis_status] : content.analysis_status || '分析状态未知')}。本轮已分析证券：${esc(analyzedText)}。</p>
    <p>记录中的跳过项及原因：${esc(skippedText)}。</p>
    <p class="field-hint">以上为本轮分析范围；来源覆盖、完整输入与模型记录见下方原始内容。部分分析不能作为完整研究或交易依据。</p></div>`;
}

export function renderArchiveView() {
  const lookup = selectedTeamLookup;
  const activeTrace = lookup ? lookup.response?.trace || [] : trace;
  const activeRun = lookup ? lookup.response?.selected_team_run || null : traceRun;
  const candidates = lookup ? [] : catalogue?.source_candidates || [];
  const archives = catalogue?.archives || [];
  const roles = [...new Set(activeTrace.map((record) => record.role_id))];
  if (roleChoice && !roles.includes(roleChoice)) roles.push(roleChoice);
  const selected = selectTrace(activeTrace, role);
  const sourceLabel = { DISCUSSION: '讨论', TEAM: '团队', GRAPH: 'Graph', RUNTIME: '研究结果' };
  const sourceAvailable = candidates.some(source => source.source_digest === sourceChoice);
  const failures = Object.entries(catalogue?.source_status || {}).filter(([, value]) => value.status === 'UNAVAILABLE');
  const observation = activeRun?.mode === 'OBSERVATION_ONLY';
  const newsFollowup = activeRun?.mode === 'NEWS_FOLLOWUP';
  const analysisOnly = activeRun?.mode === 'ANALYSIS_ONLY';
  const limited = activeRun?.status === 'LIMITED_ANALYSIS';
  const nextResearch = activeRun?.next_research;
  return `<section class="card research-archives" data-archive-scope="${esc(archiveAccountId)}" data-archive-epoch="${archiveAccountEpoch}" aria-label="研究轨迹与档案">
    <div class="card-h"><div><h2>研究轨迹与档案</h2><div class="sub">${lookup ? '指定团队运行的原始只读记录。' : '最近讨论与最近团队记录。暂停只冻结此处展示；'}账户运行状态见主控制台。</div></div></div>
    <div class="toolbar-inline">
      <button class="btn" type="button" data-act="archive-refresh">${lookup ? '返回最近记录' : '读取记录'}</button>
      <button class="btn" type="button" data-act="archive-page-export" ${lookup?.response || (!lookup && catalogueText) ? '' : 'disabled'}>${lookup ? '导出指定运行 JSON' : '导出当前读取页 JSON'}</button>
      <a class="btn" href="/history.html">完整讨论历史与导出</a>
      <button class="btn" type="button" data-act="trace-pause" ${catalogue && !lookup ? '' : 'disabled'}>${paused ? '继续展示' : '暂停展示'}</button>
      <label>角色 <select id="archive-trace-role" class="input" data-trace-role><option value="">全部</option>${roles.map((id) => `<option value="${esc(id)}" ${id === roleChoice ? 'selected' : ''}>${esc(id)}${activeTrace.some(item => item.role_id === id) ? '' : '（当前窗口无记录）'}</option>`).join('')}</select></label>
      <button class="btn" type="button" data-act="trace-filter" ${catalogue || lookup?.response ? '' : 'disabled'}>筛选</button>
      <button class="btn" type="button" data-act="nav" data-nav="ledger" data-view="ledger">去模拟交易</button>
    </div>
    ${error ? `<p role="alert">档案读取失败：${esc(error)}</p>` : ''}
    ${failures.map(([kind, value]) => `<p role="alert">${esc(sourceLabel[kind])}来源不可用：${esc(value.error)}。该来源数量未知；其他来源可独立读取。</p>`).join('')}
    ${feedback ? `<p role="status">${esc(feedback)}</p>` : ''}
    ${pendingArchiveMarkup()}
    ${writeDiscoveryMarkup()}
    <p class="field-hint">${lookup ? '以下只显示指定运行，不以最近运行替代；原记录未证明外部证据或执行资格。' : paused ? '展示已暂停，以下为读取时的记录。' : '显示最近一次明确读取的记录。'} 保存与报告只引用源记录，不启用策略。</p>
    ${lookup ? `<aside aria-label="指定团队运行"><h3>指定团队运行</h3><p>运行 ${esc(lookup.runId)} · ${esc(lookup.phase)}</p><p role="status">${esc(lookup.message)}</p>${activeRun ? `<p>原运行状态 ${esc(activeRun.status || '未知')} · 任务 ${esc(activeRun.task_id || '未知')} · 原错误 ${esc(activeRun.error || '未记录')}</p><p>来源验证 ${esc(lookup.response.verification_status)} · 未新增研究结果或交易指令</p><details><summary>原运行身份与限制</summary><pre>${esc(JSON.stringify(activeRun, null, 2))}</pre></details>` : ''}</aside>` : ''}
    ${observation ? `<aside aria-label="观察研究边界"><h3>${activeRun.status === 'OBSERVATION_COMPLETED' ? '五角色观察报告已保存' : '观察研究记录'}</h3><p>仅观察研究 · OBSERVATION_ONLY。未生成交易意图，不可据此自动下单；不代表模拟盘交易资格或成交。</p><p>运行 ${esc(activeRun.run_id || '未知')} · 任务 ${esc(activeRun.task_id || '未知')}</p>${(Array.isArray(activeRun.limitations) ? activeRun.limitations : []).map(value => `<p class="field-hint">${esc(value)}</p>`).join('')}</aside>` : ''}
    ${newsFollowup || limited || analysisOnly ? `<aside aria-label="有限分析边界"><h3>${newsFollowup ? '新闻跟踪' : analysisOnly ? '通用五角色有限分析' : '有限分析'} · ${esc(activeRun.status)}</h3><p>无交易意图。当前记录不能作为完整研究或自动下单依据。</p><p>模式 ${esc(activeRun.mode)} · 运行 ${esc(activeRun.run_id || '未知')} · 任务 ${esc(activeRun.task_id || '未知')}</p><p class="field-hint">缺失项与限制：${(Array.isArray(activeRun.limitations) && activeRun.limitations.length ? activeRun.limitations : ['请查看角色输出与来源状态。']).map(value => esc(value)).join('；')}</p></aside>` : ''}
    ${nextResearch && Number.isSafeInteger(nextResearch.next_research_delay_seconds) && nextResearch.next_research_delay_seconds > 0 ? `<p class="field-hint">团队建议下一次研究间隔 ${esc(nextResearch.next_research_delay_seconds)} 秒：${esc(nextResearch.reason || '未附理由')}。实际调度以账户频率边界及运行状态为准。</p>` : ''}
    ${observation ? selected.filter(item => item.source_kind === 'TEAM').map(item => `<p class="field-hint">${esc(item.role_id)} · ${typeof item.evidence?.usage?.cached === 'boolean' ? (item.evidence.usage.cached ? '本轮复用已保存的模型响应' : '本轮取得新的模型响应') : '响应是否复用未知'}</p>`).join('') : ''}
    <div>${selected.length ? selected.map((item) => `<details><summary>${esc(item.role_id)} · ${esc(item.status)} · ${esc(item.created_at || '时间未知')}</summary>${newsAnalysisSummary(item)}<pre>${esc(typeof item.content === 'string' ? item.content : JSON.stringify(item.content, null, 2))}</pre><pre>${esc(JSON.stringify(item.evidence, null, 2))}</pre></details>`).join('') : '<p>没有可显示的研究轨迹。</p>'}</div>
    ${!lookup ? `<h3>保存原始记录的引用</h3>
    <p class="field-hint">此处保存的讨论来源仅包含最近 160 条窗口；原消息继续保留。要查阅任意游标页或导出完整讨论，请使用“完整讨论历史与导出”。其他研究按任务保存，每类每页 ${esc(catalogue?.source_page_size || 66)} 项，最新记录在前。</p>
    <div class="toolbar-inline"><button class="btn" type="button" data-act="archive-source-newer" ${sourceOffset ? '' : 'disabled'}>较新来源</button><span>来源页 ${Math.floor(sourceOffset / (catalogue?.source_page_size || 66)) + 1}</span><button class="btn" type="button" data-act="archive-source-older" ${catalogue?.source_has_more ? '' : 'disabled'}>较旧来源</button></div>
    ${candidates.length ? `<label>选择记录 <select id="archive-source-choice" class="input" data-archive-source>${sourceChoice && !sourceAvailable ? `<option value="${esc(sourceChoice)}" selected disabled>先前来源已离开当前页，请重新选择</option>` : ''}${candidates.map((source) => `<option value="${esc(source.source_digest)}" ${source.source_digest === sourceChoice ? 'selected' : ''}>${esc(sourceLabel[source.source_kind] || source.source_kind)} · ${esc(source.title)} · ${esc(source.source_id)}</option>`).join('')}</select></label><button class="btn btn-primary" type="button" data-act="archive-save" ${sourceAvailable ? '' : 'disabled'}>保存讨论 / 研究</button>` : '<p>本页没有可保存的来源；可返回较新来源或读取记录。</p>'}
    ` : '<p class="field-hint">指定运行查询不会保存新档案。需要浏览或保存其他来源时，点击“返回最近记录”。</p>'}
    <h3>研究档案</h3><p class="field-hint">隐藏只改变档案列表的可见性，原研究、订单和账本保留；可恢复显示。</p>
    <div class="toolbar-inline"><label>搜索档案 <input id="archive-query" class="input" type="search" maxlength="128" data-archive-query value="${esc(archiveQuery)}" placeholder="按档案清单元数据搜索"></label><button class="btn" type="button" data-act="archive-search">搜索</button><span class="field-hint">按清单元数据匹配，也包括已隐藏档案；最多 128 个字符，清空后显示全部。</span></div>
    <div class="toolbar-inline"><button class="btn" type="button" data-act="archive-newer" ${archiveOffset ? '' : 'disabled'}>较新档案</button><span>档案页 ${Math.floor(archiveOffset / (catalogue?.archive_limit || 200)) + 1} · 匹配 ${esc(catalogue?.archive_count ?? '未知')} / 已核验总计 ${esc(catalogue?.archive_total_count ?? '未知')} 项</span><button class="btn" type="button" data-act="archive-older" ${catalogue?.archive_has_more ? '' : 'disabled'}>较旧档案</button></div>
    <div class="toolbar-inline"><label>整库格式 <select class="input" data-archive-export-format ${exportRunning ? 'disabled' : ''}><option value="json" ${exportFormat === 'json' ? 'selected' : ''}>JSON</option><option value="csv" ${exportFormat === 'csv' ? 'selected' : ''}>CSV</option></select></label><button class="btn" type="button" data-act="archive-export" ${archiveAccountId && !exportRunning ? '' : 'disabled'}>导出全部匹配档案</button><button class="btn" type="button" data-act="archive-export-cancel" ${exportRunning ? '' : 'disabled'}>取消导出</button><button class="btn" type="button" data-act="archive-export-download" ${archiveExport && !exportRunning ? '' : 'disabled'}>下载完整档案</button></div>
    <p class="field-hint">按已应用查询“${esc(archiveQuery || '全部')}”固定整库快照，包含隐藏档案及其可见性版本；来源内容完整核验后才开放下载。最多 100,000 份档案、源快照 64 MiB（JSON/CSV 包装另计）；超限或损坏会失败，不提供截断文件。</p>
    <p class="field-hint" role="status" aria-live="polite">${esc(exportStatus || '导出在后台逐页生成，离开当前页不会删除原始记录。')}</p>
    ${archives.length ? `<div class="table-wrap"><table class="data-table"><thead><tr><th>档案</th><th>状态</th><th>操作</th></tr></thead><tbody>${archives.map((item) => `<tr><td>${esc(item.manifest.title)}<div class="field-hint">${esc(item.archive_id)} · ${esc(item.manifest.saved_at)}</div></td><td>${item.visible ? '显示' : '已隐藏'} · v${esc(item.version)}</td><td><button class="btn" type="button" data-act="archive-load" data-archive-id="${esc(item.archive_id)}" ${item.visible ? '' : 'disabled'}>加载报告</button><button class="btn" type="button" data-act="archive-visibility" data-archive-id="${esc(item.archive_id)}">${item.visible ? '隐藏档案' : '恢复显示'}</button></td></tr>`).join('')}</tbody></table></div>` : '<p>当前没有保存的档案。</p>'}
    ${report ? `<section role="dialog" aria-label="研究档案报告"><h3>研究档案报告</h3><p>原始记录 · SOURCE_ONLY · 非交易或自然验收回执</p><div class="toolbar-inline"><button class="btn" type="button" data-act="archive-report-close">关闭报告</button><button class="btn" type="button" data-act="archive-report-copy">复制报告</button><button class="btn" type="button" data-act="archive-report-export">保存报告 JSON</button></div><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(reportText)}</pre></section>` : ''}
  </section>`;
}

function archiveScope() { return {accountId:archiveAccountId,epoch:archiveAccountEpoch}; }
function archiveScopeCurrent(scope) { return !!scope.accountId && scope.accountId === archiveAccountId && scope.epoch === archiveAccountEpoch; }
function currentArchiveTrigger(trigger) {
  const owner = trigger?.closest?.('[data-archive-scope]');
  return !owner || (owner.getAttribute('data-archive-scope') === archiveAccountId
    && Number(owner.getAttribute('data-archive-epoch')) === archiveAccountEpoch);
}
function validPendingArchiveWrite(entry, accountId) {
  if (!entry || entry.schema !== 'AQN-ARCHIVE-WRITE-PENDING/1' || entry.account_id !== accountId
      || !['archive-save','archive-visibility'].includes(entry.intent)
      || typeof entry.command_key !== 'string' || !entry.command_key || entry.command_key.length > 256
      || !entry.body || typeof entry.body !== 'object' || Array.isArray(entry.body)) return false;
  const body = entry.body;
  if (entry.intent === 'archive-save') return Object.keys(body).length === 3
    && ['DISCUSSION','TEAM','GRAPH','RUNTIME'].includes(body.source_kind)
    && typeof body.source_id === 'string' && body.source_id.length > 0 && body.source_id.length <= 320
    && /^[a-f0-9]{64}$/.test(body.source_digest || '');
  return Object.keys(body).length === 3 && typeof body.archive_id === 'string' && body.archive_id.length > 0
    && body.archive_id.length <= 128 && Number.isSafeInteger(body.expected_version) && body.expected_version >= 1
    && typeof body.visible === 'boolean';
}
function pendingArchiveWrites(accountId = archiveAccountId) {
  if (!accountId) return [];
  if (archivePendingWrites.has(accountId)) return archivePendingWrites.get(accountId);
  const entries = [];
  try {
    const raw = globalThis.sessionStorage?.getItem(ARCHIVE_PENDING_PREFIX + encodeURIComponent(accountId));
    if (raw != null) {
      if (raw.length > 65536) throw new Error();
      const saved = JSON.parse(raw);
      if (!Array.isArray(saved) || saved.length > ARCHIVE_PENDING_LIMIT || saved.some(entry => !validPendingArchiveWrite(entry,accountId))
        || new Set(saved.map(entry => entry.command_key)).size !== saved.length) throw new Error();
      entries.push(...saved.map(entry => ({schema:entry.schema,account_id:accountId,intent:entry.intent,command_key:entry.command_key,
        body:{...entry.body},inFlight:false,persistence:'BROWSER_SESSION',error:'结果仍未知，已恢复原请求引用。'})));
    }
  } catch { archivePendingStorageErrors.set(accountId,'原操作引用无法可靠读取，未覆盖或删除；不能据此认定原保存或显隐未执行。'); }
  archivePendingWrites.set(accountId,entries);
  return entries;
}
function persistArchiveWrites(accountId) {
  const entries = pendingArchiveWrites(accountId);
  const value = entries.map(({schema,account_id,intent,command_key,body}) => ({schema,account_id,intent,command_key,body}));
  let stored = false;
  try {
    const storage = globalThis.sessionStorage;
    if (storage) {
      const key = ARCHIVE_PENDING_PREFIX + encodeURIComponent(accountId);
      if (value.length) { const raw = JSON.stringify(value); storage.setItem(key,raw); stored = storage.getItem(key) === raw; }
      else { storage.removeItem(key); stored = storage.getItem(key) == null; }
    }
  } catch { /* Exact identities stay in memory; never pretend storage succeeded. */ }
  for (const entry of entries) entry.persistence = stored ? 'BROWSER_SESSION' : 'MEMORY_ONLY';
}
function pendingArchiveMarkup() {
  const entries = pendingArchiveWrites();
  const storageError = archivePendingStorageErrors.get(archiveAccountId);
  if (!entries.length && !storageError) return '';
  return `<aside aria-label="待核对的档案操作"><h3>原档案操作结果待核对</h3>
    <p class="field-hint">只显示当前账户的原请求。“只读核对”仅查询已保存的原回执，查不到仍是未知，不代表未执行。按原请求重试会再次调用原保存或显隐接口：已记录时由服务器幂等返回，未到达时可能执行原操作。这不是只读查询，不会自动重发。</p>
    ${storageError ? `<p role="alert">${esc(storageError)}</p>` : ''}
    ${entries.map(entry => `<details><summary>${entry.intent === 'archive-save' ? '保存引用' : entry.body.visible ? '恢复显示' : '隐藏档案'} · ${esc(entry.command_key)} · ${entry.inFlight ? '请求处理中' : '结果未知'}</summary>
      <pre>${esc(JSON.stringify({account_id:entry.account_id,command_key:entry.command_key,...entry.body},null,2))}</pre>
      <p>${esc(entry.error || '原请求已发送，尚未取得可核对回执。')}</p>
      <button class="btn" type="button" data-act="archive-read-write" data-command-key="${esc(entry.command_key)}" ${entry.inFlight ? 'disabled' : ''}>只读核对原结果</button>
      <button class="btn" type="button" data-act="archive-retry-write" data-command-key="${esc(entry.command_key)}" ${entry.inFlight ? 'disabled' : ''}>按原请求重试</button>
      <p class="field-hint">${entry.persistence === 'BROWSER_SESSION' ? '本浏览器会话内可恢复原引用；关闭浏览器或重启应用后不保证保留。' : '原引用仅在当前页面内存中，刷新或关闭后可能丢失。'}</p></details>`).join('')}
  </aside>`;
}
function validArchiveWriteReceipt(entry, receipt) {
  const body = entry.body;
  if (!receipt || typeof receipt !== 'object' || receipt.execution_authority !== false || typeof receipt.idempotent !== 'boolean'
      || !Number.isSafeInteger(receipt.version) || receipt.version < 1 || typeof receipt.visible !== 'boolean'
      || !/^[a-f0-9]{64}$/.test(receipt.manifest_digest || '')) return false;
  return entry.intent === 'archive-save'
    ? receipt.status === 'SAVED' && receipt.archive_id === `ARCH-${body.source_digest}`
    : receipt.archive_id === body.archive_id && receipt.visible === body.visible && receipt.status === (body.visible ? 'VISIBLE' : 'HIDDEN')
      && receipt.version >= body.expected_version && receipt.version <= body.expected_version + 1;
}
function writeDiscoveryMarkup() {
  return `<aside aria-label="已提交档案操作发现"><h3>找回已提交的档案操作</h3>
    <p class="field-hint">仅发现当前账户已保存到原档案库的操作。未到达或未提交的请求无法在这里发现；空页不代表从未执行。可重建只表示取得精确核对入口，尚未查询原回执。</p>
    <button class="btn" type="button" data-act="archive-discover-writes" ${!archiveAccountId || writeDiscoveryBusy ? 'disabled' : ''}>${writeDiscovery ? '重新发现' : '发现已提交操作'}</button>
    ${writeDiscoveryBusy ? '<p role="status">正在只读发现原操作……</p>' : ''}
    ${writeDiscoveryError ? `<p role="alert">${esc(writeDiscoveryError)}</p>` : ''}
    ${writeDiscovery ? `<p class="field-hint">本页读取 ${writeDiscovery.scanned_count} 条；原截点 ${writeDiscovery.through.rowid}。${writeDiscovery.truncated ? '此截点还有后续页。' : '此截点没有后续页；不代表所有历史或未提交请求均已覆盖。'}不进行完整历史审计。</p>
      ${writeDiscovery.entries.map(entry => `<details><summary>记录 ${entry.rowid} · ${entry.record_status === 'RECONSTRUCTED' ? entry.lookupResult ? '已查询到原回执' : '可核对，尚未查询到原回执' : '无法重建，状态未知'}</summary>
        ${entry.body ? `<p>${entry.intent === 'archive-save' ? '保存档案' : entry.body.visible ? '恢复显示' : '隐藏档案'} · ${esc(entry.command_key)}</p><pre>${esc(JSON.stringify(entry.body,null,2))}</pre>
          <button class="btn" type="button" data-act="archive-read-discovered-write" data-discovery-row="${entry.rowid}" ${entry.inFlight ? 'disabled' : ''}>只读核对原结果</button>` : `<p>原记录不能唯一重建，未猜测请求身份；${esc(entry.error_code)}。</p>`}
        ${entry.error ? `<p>${esc(entry.error)}</p>` : ''}
        ${entry.lookupResult ? `<p>原回执：${esc(entry.lookupResult.status)} · ${esc(entry.lookupResult.archive_id)} · v${entry.lookupResult.version}。只表示原操作，不代表当前显隐或完整研究。</p>` : ''}
      </details>`).join('') || '<p>本页没有可展示的已提交记录，其他请求结果仍未知。</p>'}
      ${writeDiscovery.next_cursor ? `<button class="btn" type="button" data-act="archive-discover-writes-next" ${writeDiscoveryBusy ? 'disabled' : ''}>继续下一页</button>` : ''}` : ''}
  </aside>`;
}
function validWriteDiscovery(response, prior) {
  const cut = response?.through;
  if (!response || response.schema !== 'AQN-RESEARCH-ARCHIVE-WRITE-PAGE/1' || response.read_only !== true || response.execution_authority !== false
      || response.scope !== 'PERSISTED_COMMANDS_ONLY_NOT_COMPLETE_HISTORY_AUDIT' || response.absence_meaning !== 'NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION'
      || response.order !== 'ROWID_DESC' || !/^[a-f0-9]{64}$/.test(response.profile_binding || '')
      || !cut || !Number.isSafeInteger(cut.rowid) || cut.rowid < 0 || (cut.rowid === 0 ? cut.digest !== 'GENESIS' : !/^[a-f0-9]{64}$/.test(cut.digest || ''))
      || response.limit !== 20 || response.scan_limit !== 50 || !Array.isArray(response.items) || response.items.length > 20
      || response.scanned_count !== response.items.length || typeof response.truncated !== 'boolean'
      || !(response.next_cursor === null || typeof response.next_cursor === 'string' && response.next_cursor.length > 0 && response.next_cursor.length <= 2048)
      || response.truncated !== (response.next_cursor !== null)
      || prior && (response.profile_binding !== prior.profile_binding || cut.rowid !== prior.through.rowid || cut.digest !== prior.through.digest)) return false;
  let before = prior?.entries.at(-1)?.rowid || cut.rowid + 1;
  const keys = new Set();
  for (const item of response.items) {
    if (!item || !Number.isSafeInteger(item.rowid) || item.rowid < 1 || item.rowid >= before || item.rowid > cut.rowid) return false;
    before = item.rowid;
    if (item.record_status === 'UNAVAILABLE') {
      if (item.status !== 'UNKNOWN' || item.request !== null || item.command_key !== null || item.action !== null || item.error_code !== 'RESEARCH_ARCHIVE_WRITE_UNRECONSTRUCTABLE') return false;
    } else if (item.record_status === 'RECONSTRUCTED') {
      if (item.status !== 'NOT_QUERIED' || item.error_code !== null || !['save_research_archive','research_archive_visibility'].includes(item.action)
          || !item.request || item.command_key !== item.request.command_key || keys.has(item.command_key)) return false;
      const {command_key,...body} = item.request;
      if (!validPendingArchiveWrite({schema:'AQN-ARCHIVE-WRITE-PENDING/1',account_id:archiveAccountId,intent:item.action === 'save_research_archive'?'archive-save':'archive-visibility',command_key,body},archiveAccountId)) return false;
      keys.add(command_key);
    } else return false;
  }
  return !response.next_cursor || response.items.length > 0;
}
async function discoverArchiveWrites(next=false) {
  const scope = archiveScope();
  if (!archiveScopeCurrent(scope) || writeDiscoveryBusy || next && !writeDiscovery?.next_cursor) return;
  const prior = next ? writeDiscovery : null;
  const sequence = ++writeDiscoverySequence;
  writeDiscoveryBusy = true; writeDiscoveryError = '';
  // Old page lookups cannot alter the replacement page or clear local UNKNOWNs.
  if (!next) writeDiscovery = null;
  changed();
  try {
    const response = await listResearchArchiveWrites({limit:20,...(prior ? {cursor:prior.next_cursor} : {})});
    if (!archiveScopeCurrent(scope) || sequence !== writeDiscoverySequence) return;
    if (!validWriteDiscovery(response,prior)) throw new Error('RESEARCH_ARCHIVE_DISCOVERY_UNVERIFIED');
    writeDiscovery = {...response,entries:response.items.map(item => {
      const {command_key,...body} = item.request || {};
      return {...item,account_id:scope.accountId,intent:item.action === 'save_research_archive'?'archive-save':'archive-visibility',
        body:item.request ? body : null,discoverySequence:sequence,inFlight:false,error:'',lookupResult:null};
    })};
  } catch (failure) {
    if (!archiveScopeCurrent(scope) || sequence !== writeDiscoverySequence) return;
    writeDiscovery = null;
    const code = failure?.code || failure?.message;
    writeDiscoveryError = `发现结果未确认，请手动重新发现；本地未决请求仍保留，未重发。${typeof code === 'string' && /^[A-Z0-9_]{1,128}$/.test(code) ? ' 原原因：'+code : ''}`;
  } finally {
    if (archiveScopeCurrent(scope) && sequence === writeDiscoverySequence) { writeDiscoveryBusy = false; changed(); }
  }
}
async function readPendingArchiveWrite(entry) {
  const scope = archiveScope();
  const discovered = !!entry.discoverySequence;
  const current = () => archiveScopeCurrent(scope) && (!discovered || entry.discoverySequence === writeDiscoverySequence && writeDiscovery?.entries.includes(entry));
  if (!current() || entry.account_id !== scope.accountId || !(discovered || pendingArchiveWrites().includes(entry)) || entry.inFlight) return null;
  entry.inFlight = true; entry.error = ''; changed();
  const action = entry.intent === 'archive-save' ? 'save_research_archive' : 'research_archive_visibility';
  const request = {command_key:entry.command_key,...entry.body};
  try {
    const response = await readResearchArchiveWrite(action,request);
    if (!current()) return null;
    if (!response || response.schema !== 'AQN-RESEARCH-ARCHIVE-WRITE-LOOKUP/1' || response.read_only !== true
        || response.execution_authority !== false || response.action !== action || response.command_key !== entry.command_key
        || !response.request || typeof response.request !== 'object' || Array.isArray(response.request)
        || Object.keys(response.request).length !== Object.keys(request).length
        || Object.keys(request).some(key => response.request[key] !== request[key])
        || !['RESOLVED','UNKNOWN'].includes(response.status)) throw new Error('RESEARCH_ARCHIVE_LOOKUP_UNVERIFIED');
    if (response.status === 'UNKNOWN') {
      if (response.result !== null || typeof response.error_code !== 'string' || !/^[A-Z][A-Z0-9_]{1,127}$/.test(response.error_code)) throw new Error('RESEARCH_ARCHIVE_LOOKUP_UNVERIFIED');
      entry.error = `只读核对仍为 UNKNOWN（${response.error_code}）；不能据此认定未执行。原引用继续保留，未重发操作。`;
      feedback = entry.error;
      return null;
    }
    if (response.error_code !== null || !validArchiveWriteReceipt(entry,response.result) || response.result.idempotent !== true) throw new Error('RESEARCH_ARCHIVE_LOOKUP_UNVERIFIED');
    const list = pendingArchiveWrites(scope.accountId);
    const index = list.findIndex(value => value.command_key === entry.command_key && value.intent === entry.intent && Object.keys(value.body).length === Object.keys(entry.body).length && Object.keys(entry.body).every(key => value.body[key] === entry.body[key]));
    if (index >= 0) list.splice(index,1);
    if (discovered) entry.lookupResult = response.result;
    completeCommandIntent('archive-write',{account_id:scope.accountId,intent:entry.intent,body:entry.body});
    persistArchiveWrites(scope.accountId);
    feedback = `只读核对已找到原回执：${response.result.status} · ${response.result.archive_id} · v${response.result.version}。这是原操作记录，不代表档案当前显隐状态；可手动刷新列表。`;
    return {receipt:response.result,scope};
  } catch (failure) {
    if (!current()) return null;
    const detail = failure?.code || failure?.message;
    entry.error = '只读核对未取得可信回执，原操作结果仍未知；原请求已保留，未重发。';
    if (typeof detail === 'string' && /^[A-Z0-9_]{1,128}$/.test(detail)) entry.error += ` 原原因：${detail}`;
    feedback = entry.error;
    return null;
  } finally {
    entry.inFlight = false;
    if (current()) changed();
  }
}
async function sendPendingArchiveWrite(entry) {
  const scope = archiveScope();
  if (!archiveScopeCurrent(scope) || entry.account_id !== scope.accountId || !pendingArchiveWrites().includes(entry)) return null;
  if (entry.inFlight) return null;
  entry.inFlight = true; entry.error = '';
  const catalogueSequence = catalogueRequestSequence;
  const originalReport = report, originalReportSequence = reportRequestSequence;
  changed();
  try {
    const receipt = entry.intent === 'archive-save' ? await saveResearchArchive(entry.body,entry.command_key)
      : await setResearchArchiveVisibility({archive_id:entry.body.archive_id,version:entry.body.expected_version},entry.body.visible,entry.command_key);
    if (!archiveScopeCurrent(scope)) return null;
    if (!validArchiveWriteReceipt(entry,receipt)) throw new Error('RESEARCH_ARCHIVE_RECEIPT_UNVERIFIED');
    const list = pendingArchiveWrites(scope.accountId);
    const index = list.indexOf(entry); if (index >= 0) list.splice(index,1);
    completeCommandIntent('archive-write',{account_id:scope.accountId,intent:entry.intent,body:entry.body});
    persistArchiveWrites(scope.accountId);
    if (entry.intent === 'archive-visibility' && !entry.body.visible
        && originalReport === report && originalReportSequence === reportRequestSequence
        && report?.archive?.archive_id === entry.body.archive_id) {
      reportRequestSequence += 1; report = null; reportText = ''; reportAccountId = '';
    }
    const recorded = `服务器已记录：${receipt.status} · ${receipt.archive_id} · v${receipt.version}`;
    feedback = recorded;
    if (catalogueSequence === catalogueRequestSequence) {
      try { await refreshArchiveView(); }
      catch { if (archiveScopeCurrent(scope)) feedback = `${recorded}。列表刷新失败；已取得原操作回执，不代表操作结果未知。`; }
    }
    if (!archiveScopeCurrent(scope)) return null;
    return {receipt,scope};
  } catch (failure) {
    entry.error = '原操作结果尚未核对；请保留原请求，按原请求重试，不根据当前列表重新生成。';
    if (!archiveScopeCurrent(scope)) return null;
    const detail = failure?.code || failure?.message;
    if (typeof detail === 'string' && /^[A-Z0-9_]{1,128}$/.test(detail)) entry.error += ` 原原因：${detail}`;
    // Handlers return scoped feedback rather than leaking rejection to a generic
    // terminal dispatcher whose notification has no account epoch guard.
    feedback = entry.error;
    return null;
  } finally {
    entry.inFlight = false;
    if (archiveAccountId === entry.account_id) changed();
  }
}
async function write(intent, body) {
  if (!archiveAccountId) throw new Error('当前账户未就绪，不能保存研究档案。');
  const entries = pendingArchiveWrites();
  if (archivePendingStorageErrors.has(archiveAccountId)) throw new Error('原操作引用无法读取，不能覆盖未知请求。');
  let entry = entries.find(value => value.intent === intent && JSON.stringify(value.body) === JSON.stringify(body));
  if (!entry) {
    if (entries.length >= ARCHIVE_PENDING_LIMIT) throw new Error('已有 32 条未核对引用，请先核对原操作；未丢弃任何原请求。');
    const account_id = archiveAccountId;
    entry = {schema:'AQN-ARCHIVE-WRITE-PENDING/1',account_id,intent,body:{...body},
      command_key:retryCommandKey('archive-write',{account_id,intent,body}),inFlight:false,persistence:'MEMORY_ONLY',error:''};
    if (!validPendingArchiveWrite(entry,account_id)) throw new Error('原档案请求身份不完整，未发送。');
    entries.push(entry); persistArchiveWrites(account_id);
  }
  return sendPendingArchiveWrite(entry);
}

export function bindArchiveSelections(root) {
  if (archiveSelectionRoots.has(root)) return;
  archiveSelectionRoots.add(root);
  root.addEventListener('change', event => {
    if (!currentArchiveTrigger(event.target)) return;
    if (event.target.matches('[data-archive-source]')) sourceChoice = event.target.value;
    if (event.target.matches('[data-trace-role]')) roleChoice = event.target.value;
    if (event.target.matches('[data-archive-export-format]')) exportFormat = event.target.value;
  });
}

async function page(sourceDelta = 0, archiveDelta = 0) {
  sourceOffset = Math.max(0, sourceOffset + sourceDelta);
  archiveOffset = Math.max(0, archiveOffset + archiveDelta);
  if (sourceDelta) sourceChoice = '';
  feedback = '';
  return refreshArchiveView();
}

export const archiveActions = {
  async 'archive-locate-team-run'(_root, trigger) {
    const attr = name => trigger?.getAttribute(`data-${name}`);
    const accountId = attr('account-id');
    const expected = {
      run_id: attr('team-run-id'), task_id: attr('team-task-id'),
      team_binding_hash: attr('team-binding-hash'), account_id: accountId,
      snapshot_ref: attr('team-snapshot-id'), snapshot_hash: attr('team-snapshot-hash'),
    };
    if (!archiveAccountId || accountId !== archiveAccountId
        || Object.values(expected).some(value => typeof value !== 'string' || !value)) {
      throw new Error('原运行定位身份不完整或账户已变化，请刷新研究结果后重新定位。');
    }
    const sequence = ++selectedTeamSequence;
    catalogueRequestSequence += 1;
    reportRequestSequence += 1;
    report = null; reportText = ''; reportAccountId = '';
    role = ''; roleChoice = ''; error = null; feedback = '';
    const lookup = { runId: expected.run_id, accountId, phase: 'LOADING', message: '正在读取指定运行的原始记录…', response: null };
    selectedTeamLookup = lookup;
    const current = () => sequence === selectedTeamSequence && accountId === archiveAccountId;
    changed();
    try {
      const response = await fetchResearchArchives({ team_run_id: expected.run_id });
      if (!current()) return;
      if (!response || response.trace_scope !== 'SELECTED_TEAM_RUN'
          || response.requested_team_run_id !== expected.run_id || response.execution_authority !== false
          || response.verification_status !== 'UNVERIFIED'
          || !['FOUND', 'MISSING', 'UNAVAILABLE'].includes(response.selected_team_run_status)
          || !Array.isArray(response.trace)) {
        throw new Error('指定运行响应不完整或身份不一致，未显示其他运行。');
      }
      if (response.selected_team_run_status === 'FOUND') {
        const run = response.selected_team_run;
        if (!run || Object.entries(expected).some(([key, value]) => run[key] !== value)
            || response.trace.some(item => !item || typeof item !== 'object' || Array.isArray(item))) {
          throw new Error('指定运行与原任务、快照或账户绑定不一致，未显示该响应。');
        }
        lookup.message = '已找到指定原记录；FOUND 仅表示记录可读取，不代表研究成功。';
      } else {
        if (response.selected_team_run !== null || response.trace.length) {
          throw new Error('未找到指定运行的响应含有其他轨迹，已拒绝显示。');
        }
        lookup.message = response.selected_team_run_status === 'MISSING'
          ? '原记录未找到（MISSING）；未跳转到最近运行，也未创建替代档案。'
          : `原记录当前不可读取（UNAVAILABLE）：${response.reason || '原因未提供'}。未显示其他运行。`;
      }
      lookup.response = response;
      lookup.phase = response.selected_team_run_status;
    } catch (failure) {
      if (!current()) return;
      lookup.phase = 'UNAVAILABLE';
      lookup.message = failure.message || '指定运行读取失败。';
      lookup.response = null;
      throw failure;
    } finally { if (current()) changed(); }
  },
  'archive-refresh': () => refreshArchiveView(),
  'archive-page-export'() {
    const selectedResponse = selectedTeamLookup?.response;
    const exportText = selectedTeamLookup ? selectedResponse ? JSON.stringify(selectedResponse, null, 2) : '' : catalogueText;
    const exportAccount = selectedTeamLookup ? selectedTeamLookup.accountId : catalogueAccountId;
    if (!exportText || exportAccount !== archiveAccountId || !archiveAccountId) {
      throw new Error('请先读取当前账户的研究记录页。');
    }
    let url = null;
    let link = null;
    try {
      url = URL.createObjectURL(new Blob([exportText], { type: 'application/json;charset=utf-8' }));
      link = document.createElement('a');
      link.href = url;
      link.download = selectedResponse ? `research-selected-team-run-${Date.now()}.json` : `research-records-page-${sourceOffset}-${archiveOffset}-${Date.now()}.json`;
      document.body?.append(link);
      link.click();
      feedback = `已请求浏览器下载${selectedResponse ? '指定运行' : '当前研究记录页'} JSON；浏览器是否保存由浏览器决定。`;
      changed();
    } finally {
      link?.remove();
      if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
    }
  },
  'archive-search'(root) {
    const requested = normalizeArchiveQuery(root.querySelector('[data-archive-query]')?.value ?? '');
    if (requested !== archiveQuery) { archiveOffset = 0; resetArchiveExport(); }
    archiveQuery = requested;
    feedback = '';
    return refreshArchiveView();
  },
  async 'archive-export'(root) {
    if (!archiveAccountId) throw new Error('当前账户未就绪，不能导出研究档案。');
    if (exportRunning) return;
    const requestAccountId = archiveAccountId;
    const requestQuery = archiveQuery;
    const sequence = ++exportSequence;
    const controller = new AbortController();
    exportController = controller;
    exportFormat = root?.querySelector('[data-archive-export-format]')?.value || exportFormat;
    archiveExport = null;
    exportRunning = true;
    exportStatus = '正在创建当前账户的整库导出任务…';
    changed();
    const current = () => sequence === exportSequence && requestAccountId === archiveAccountId && requestQuery === archiveQuery;
    try {
      const receipt = await prepareResearchArchivesDownload(requestAccountId, requestQuery, exportFormat, {
        signal: controller.signal,
        onProgress(progress) {
          if (!current()) return;
          exportStatus = progress.phase === 'CLEANUP_PENDING' ? '已撤销下载入口，正在确认临时文件清理。'
            : `后台导出：${progress.phase} · 已处理 ${progress.records_written ?? 0} 份档案 / ${progress.pages_read ?? 0} 页`;
          changed();
        },
      });
      if (!current()) return;
      archiveExport = receipt;
      exportStatus = `完整档案文件已就绪：${receipt.record_count} 份 · ${receipt.byte_count} 字节。包括隐藏档案；下载有效至 ${receipt.expires_at}。`;
    } catch (failure) {
      if (!current()) return;
      archiveExport = null;
      const code = failure.code || failure.message;
      exportStatus = code === 'HISTORY_EXPORT_CANCELLED' ? failure.message
        : `导出未完成：${code}。${failure.cleanup_status === 'PENDING' ? '取消或临时文件清理尚未确认。' : failure.cleanup_status === 'FAILED' ? '临时文件清理失败。' : '未提供不完整下载。'} 可重新发起导出。`;
    } finally {
      if (current()) { exportController = null; exportRunning = false; changed(); }
    }
  },
  'archive-export-cancel'() {
    if (!exportController) return;
    exportStatus = '已请求取消，等待服务器确认。';
    exportController.abort();
    changed();
  },
  async 'archive-export-download'() {
    const receipt = archiveExport;
    const sequence = exportSequence;
    if (!receipt || receipt.account_id !== archiveAccountId || receipt.filters.archive_query !== archiveQuery) {
      throw new Error('请先生成当前账户和查询的完整档案文件。');
    }
    try {
      if (Date.parse(receipt.expires_at) <= Date.now()) throw new Error('HISTORY_EXPORT_EXPIRED');
      const latest = await refreshResearchArchivesDownload(receipt);
      if (sequence !== exportSequence || receipt !== archiveExport || receipt.account_id !== archiveAccountId) return;
      const link = document.createElement('a');
      link.href = latest.download_url;
      link.download = `aqn-research-archives-${latest.snapshot_id}.${latest.format}`;
      document.body?.append(link);
      try { link.click(); } finally { link.remove(); }
      exportStatus = `已请求下载完整档案（${latest.record_count} 份）；是否保存由浏览器决定。`;
    } catch (failure) {
      if (sequence !== exportSequence) return;
      archiveExport = null;
      exportStatus = `下载未开始：${failure.code || failure.message}。请重新生成完整档案文件。`;
    } finally { changed(); }
  },
  'archive-source-newer': () => page(-(catalogue?.source_page_size || 66)),
  'archive-source-older': () => page(catalogue?.source_page_size || 66),
  'archive-newer': () => page(0, -(catalogue?.archive_limit || 200)),
  'archive-older': () => page(0, catalogue?.archive_limit || 200),
  'trace-pause': () => { paused = !paused; if (!paused && catalogue) trace = catalogue.trace || []; changed(); },
  'trace-filter': (root) => { role = roleChoice = root.querySelector('[data-trace-role]')?.value || ''; changed(); },
  'archive-discover-writes'(_root,trigger) { if (currentArchiveTrigger(trigger)) return discoverArchiveWrites(); },
  'archive-discover-writes-next'(_root,trigger) { if (currentArchiveTrigger(trigger)) return discoverArchiveWrites(true); },
  'archive-read-discovered-write'(_root,trigger) {
    if (!currentArchiveTrigger(trigger)) return;
    const row = Number(trigger?.getAttribute('data-discovery-row'));
    const entry = writeDiscovery?.entries.find(item => item.rowid === row && item.record_status === 'RECONSTRUCTED');
    if (entry) return readPendingArchiveWrite(entry);
  },
  async 'archive-read-write'(_root,trigger) {
    if (!currentArchiveTrigger(trigger)) return;
    const entry = pendingArchiveWrites().find(item => item.command_key === trigger?.getAttribute('data-command-key'));
    if (!entry || entry.account_id !== archiveAccountId) throw new Error('当前账户没有该原操作引用，未查询。');
    return readPendingArchiveWrite(entry);
  },
  async 'archive-retry-write'(_root,trigger) {
    if (!currentArchiveTrigger(trigger)) return;
    const entry = pendingArchiveWrites().find(item => item.command_key === trigger?.getAttribute('data-command-key'));
    if (!entry || entry.account_id !== archiveAccountId) throw new Error('当前账户没有该原操作引用，未重试。');
    return sendPendingArchiveWrite(entry);
  },
  async 'archive-save'(root,trigger) {
    if (!currentArchiveTrigger(trigger)) return;
    if (selectedTeamLookup) throw new Error('当前显示指定运行，请返回最近记录并明确选择要保存的来源。');
    if (!archiveAccountId || catalogueAccountId !== archiveAccountId) {
      throw new Error('请先读取当前账户的研究记录页。');
    }
    sourceChoice = root.querySelector('[data-archive-source]')?.value || '';
    const source = catalogue?.source_candidates?.find(item => item.source_digest === sourceChoice);
    if (!source) throw new Error('所选来源已变化，请重新选择已有记录。');
    const body = { source_kind: source.source_kind, source_id: source.source_id, source_digest: source.source_digest };
    return write('archive-save', body);
  },
  async 'archive-load'(_root, trigger) {
    if (!currentArchiveTrigger(trigger)) return;
    if (!archiveAccountId || catalogueAccountId !== archiveAccountId) {
      throw new Error('请先读取当前账户的研究档案页。');
    }
    const item = catalogue?.archives?.find(archive => archive.archive_id === trigger.getAttribute('data-archive-id'));
    if (!item || !item.visible) throw new Error('所选档案已变化或已隐藏，请重新读取。');
    const requestAccountId = archiveAccountId;
    const scope = archiveScope();
    const requestSequence = ++reportRequestSequence;
    report = null; reportText = ''; reportAccountId = ''; changed();
    try {
      const loaded = await loadResearchArchive(trigger.getAttribute('data-archive-id'));
      if (requestSequence !== reportRequestSequence || !archiveScopeCurrent(scope)) return;
      if (loaded?.schema !== 'AQN-RESEARCH-ARCHIVES/1' || loaded.archive?.archive_id !== item.archive_id
          || loaded.archive?.visible !== true || !/^[a-f0-9]{64}$/.test(item.manifest_digest || '')
          || loaded.archive?.manifest_digest !== item.manifest_digest
          || loaded.evidence_scope !== 'SOURCE_ONLY' || loaded.execution_authority !== false || !Array.isArray(loaded.records)) {
        throw new Error('返回报告与原档案身份或只读范围不一致，未加载。');
      }
      report = loaded;
      reportText = JSON.stringify(loaded, null, 2);
      reportAccountId = requestAccountId;
      error = null; feedback = '原始来源已校验，报告已加载。';
    } catch (failure) {
      if (requestSequence !== reportRequestSequence || !archiveScopeCurrent(scope)) return;
      error = failure.message; throw failure;
    }
    finally { if (archiveScopeCurrent(scope) && requestSequence === reportRequestSequence) changed(); }
  },
  async 'archive-visibility'(_root, trigger) {
    if (!currentArchiveTrigger(trigger)) return;
    if (!archiveAccountId || catalogueAccountId !== archiveAccountId) {
      throw new Error('请先读取当前账户的研究档案页。');
    }
    const item = catalogue?.archives?.find((archive) => archive.archive_id === trigger.getAttribute('data-archive-id'));
    if (!item) throw new Error('档案列表已变化，请重新读取。');
    const body = { archive_id: item.archive_id, expected_version: item.version, visible: !item.visible };
    return write('archive-visibility',body);
  },
  'archive-report-close': () => { reportRequestSequence += 1; report = null; reportText = ''; reportAccountId = ''; changed(); },
  async 'archive-report-copy'() {
    if (!report || reportAccountId !== archiveAccountId || !archiveAccountId) throw new Error('请先加载当前账户的报告。');
    if (!navigator.clipboard?.writeText) throw new Error('当前窗口不支持复制，可保存 JSON。');
    const scope = archiveScope(), originalReport = report, sequence = reportRequestSequence;
    try { await navigator.clipboard.writeText(reportText); }
    catch (failure) { if (archiveScopeCurrent(scope) && sequence === reportRequestSequence && originalReport === report) throw failure; return; }
    if (!archiveScopeCurrent(scope) || sequence !== reportRequestSequence || originalReport !== report) return;
    feedback = '报告已复制。'; changed();
  },
  'archive-report-export'() {
    if (!report || reportAccountId !== archiveAccountId || !archiveAccountId) throw new Error('请先加载当前账户的报告。');
    let url = null;
    let link = null;
    try {
      const archiveId = report.archive?.archive_id;
      if (typeof archiveId !== 'string' || !archiveId) throw new Error('档案编号不可用，不能导出。');
      const safeArchiveId = archiveId.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 96) || 'archive';
      url = URL.createObjectURL(new Blob([reportText], { type: 'application/json;charset=utf-8' }));
      link = document.createElement('a');
      link.href = url;
      link.download = `research-archive-${safeArchiveId}.json`;
      document.body?.append(link);
      link.click();
      feedback = '已请求浏览器下载完整研究档案 JSON；浏览器是否保存由浏览器决定。';
      changed();
    } finally {
      link?.remove();
      if (url) setTimeout(() => URL.revokeObjectURL(url), 30_000);
    }
  },
};

export function mountArchiveView(host, onError) {
  if (!host) return;
  archiveMounts.get(host)?.();
  let mounted = true;
  const render = () => { if (mounted && host.isConnected !== false) host.innerHTML = renderArchiveView(); };
  bindArchiveSelections(host);
  window.addEventListener('aqn-research-view',render);
  const onClick = async event => {
    const trigger = event.target.closest('[data-act]');
    if (!trigger || !host.contains(trigger) || trigger.disabled || !currentArchiveTrigger(trigger)) return;
    const action = trigger.getAttribute('data-act');
    const locksView = action !== 'archive-export' && action !== 'archive-export-cancel';
    if (activeViewRequest && locksView) return;
    if (action === 'nav') { window.location.href = '/simulation.html'; return; }
    if (!archiveActions[action]) return;
    const operation = {scope:archiveScope(),host};
    if (locksView) activeViewRequest = operation;
    trigger.disabled = true;
    try { await archiveActions[action](host,trigger); }
    catch (failure) { if (mounted && archiveScopeCurrent(operation.scope)) onError?.(failure.message); }
    finally {
      if (activeViewRequest === operation) activeViewRequest = null;
      if (mounted && archiveScopeCurrent(operation.scope)) render();
    }
  };
  host.addEventListener('click',onClick);
  const dispose = () => {
    mounted = false;
    window.removeEventListener('aqn-research-view',render);
    host.removeEventListener?.('click',onClick);
    if (activeViewRequest?.host === host) activeViewRequest = null;
    if (archiveMounts.get(host) === dispose) archiveMounts.delete(host);
  };
  archiveMounts.set(host,dispose);
  render();
  return dispose;
}
