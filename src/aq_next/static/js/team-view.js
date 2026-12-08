// Read-only rendering for the research-team observability block.
//
// This module is intentionally pure: it only builds DOM nodes from the
// workbench state.  It never issues a request, mutates the profile, submits an
// order, changes risk limits or writes the ledger.  Missing values are shown as
// "未知 + 原因" — never as fabricated prices, returns or placeholders.

const STATUS_LABELS = {
  COMPLETED: '已完成',
  OBSERVATION_COMPLETED: '观察研究已完成',
  LIMITED_ANALYSIS: '有限分析',
  DATA_UNAVAILABLE: '数据缺失',
  FAILED: '失败',
  BLOCKED: '被阻塞',
  WAITING: '等待',
  RUNNING: '进行中',
  NO_TEAM_RUN_YET: '尚无团队运行',
  NOT_RUN: '未运行',
  UNKNOWN: '未知',
};

function statusLabel(status) {
  return STATUS_LABELS[status] || STATUS_LABELS.UNKNOWN;
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function statusPill(status) {
  const pill = el('span', 'pill team-pill', statusLabel(status));
  pill.dataset.status = status || 'UNKNOWN';
  return pill;
}

function specById(team) {
  const map = new Map();
  const roles = Array.isArray(team.roles) ? team.roles : [];
  roles.forEach((spec) => {
    if (spec && typeof spec.role_id === 'string') map.set(spec.role_id, spec);
  });
  return map;
}

function roleHead(spec, record) {
  const head = el('div', 'team-role-head');
  const dot = el('span', 'team-role-dot');
  dot.dataset.status = record.status || 'UNKNOWN';
  const label = el('strong', 'team-role-label', (spec && spec.label) || record.role_id || '未知角色');
  head.append(dot, label, statusPill(record.status));
  return head;
}

function roleIdentity(record) {
  const usage = record.usage && typeof record.usage === 'object' ? record.usage : {};
  if (record.role_kind === 'PROGRAM_SERVICE') {
    // The deterministic program service is never presented as a model analysis.
    const provider = record.provider_id || usage.provider_id;
    return el('p', 'team-role-kind', `程序服务（确定性）· 不发起模型调用${provider ? ` · 提供方：${provider}` : ''}`);
  }
  const model = record.model_version;
  const modelText = typeof model === 'string' && model.trim()
    ? `模型角色 · 模型：${model}`
    : '模型角色 · 模型：未知（角色未返回模型标识）';
  const provider = record.provider_id || usage.provider_id;
  const calls = Number.isSafeInteger(usage.calls) && usage.calls >= 0
    ? ` · 调用 ${usage.calls} 次` : '';
  return el('p', 'team-role-kind', `${modelText} · 提供方：${provider || '未提供'}${calls}`);
}

function listBlock(className, prefix, values) {
  const items = Array.isArray(values) ? values.filter((value) => value !== null && value !== undefined) : [];
  if (!items.length) return null;
  const box = el('ul', className);
  items.forEach((value) => {
    box.append(el('li', null, `${prefix}${typeof value === 'string' ? value : JSON.stringify(value)}`));
  });
  return box;
}

function renderRoleCard(spec, record) {
  const card = el('article', 'team-role');
  card.dataset.roleId = record.role_id || (spec && spec.role_id) || '';
  card.dataset.roleKind = record.role_kind || '';
  card.dataset.status = record.status || 'UNKNOWN';
  card.append(roleHead(spec, record), roleIdentity(record));

  const responsibility = spec && spec.responsibility ? spec.responsibility : null;
  if (responsibility) card.append(el('p', 'team-role-responsibility', responsibility));

  if (record.conclusion !== null && record.conclusion !== undefined) {
    card.append(el('p', 'team-role-conclusion', `结论：${JSON.stringify(record.conclusion)}`));
  }
  const counter = listBlock('team-role-counter', '反证：', record.counter_evidence);
  if (counter) card.append(counter);
  const invalidators = listBlock('team-role-invalidators', '失效条件：', record.invalidation_conditions);
  if (invalidators) card.append(invalidators);
  const limits = listBlock('team-role-limits', '局限：', record.limitations);
  if (limits) card.append(limits);
  const evidence = listBlock('team-role-evidence', '证据引用：', record.evidence_refs);
  if (evidence) card.append(evidence);
  if (typeof record.usage?.cached === 'boolean') {
    card.append(el('p', 'team-role-cache', record.usage.cached
      ? '本轮复用已保存的模型响应' : '本轮取得新的模型响应'));
  }
  if (record.error) card.append(el('p', 'team-role-error', `错误：${record.error}`));
  return card;
}

function renderSpecCard(spec) {
  const card = el('article', 'team-role team-role-idle');
  card.dataset.roleId = spec.role_id;
  card.dataset.roleKind = spec.role_kind || '';
  card.dataset.status = 'NOT_RUN';
  const head = el('div', 'team-role-head');
  const dot = el('span', 'team-role-dot');
  dot.dataset.status = 'NOT_RUN';
  head.append(dot, el('strong', 'team-role-label', spec.label || spec.role_id), statusPill('NOT_RUN'));
  card.append(head);
  card.append(
    spec.role_kind === 'PROGRAM_SERVICE'
      ? el('p', 'team-role-kind', '程序服务（确定性）· 不发起模型调用')
      : el('p', 'team-role-kind', '模型角色 · 模型：未知（尚无运行）')
  );
  if (spec.responsibility) card.append(el('p', 'team-role-responsibility', spec.responsibility));
  return card;
}

function actionLabel(item) {
  // Intent actions arrive as {instrument_id, action} records from the runner,
  // not bare strings; rendering the raw value would print "[object Object]".
  if (item && typeof item === 'object') {
    const action = typeof item.action === 'string' && item.action ? item.action : '未知';
    const instrument = typeof item.instrument_id === 'string' && item.instrument_id ? item.instrument_id : '未知';
    return `${instrument} ${action}`;
  }
  return String(item);
}

function runSummary(latest) {
  const box = el('p', 'team-view-run');
  const failed = ['FAILED', 'BLOCKED'].includes(latest.status);
  const actions = Array.isArray(latest.intent_actions) ? latest.intent_actions : [];
  const parts = [`任务 ${latest.task_id || '未知'}`];
  if (latest.run_id) parts.push(`运行 ${latest.run_id}`);
  parts.push(`状态 ${statusLabel(latest.status)}`);
  if (latest.created_at) parts.push(`开始 ${latest.created_at}`);
  if (latest.completed_at) parts.push(`${latest.status === 'LIMITED_ANALYSIS' || failed ? '记录结束' : '完成'} ${latest.completed_at}`);
  // Intent actions are actions (e.g. BUY/HOLD), never a role status.
  parts.push(failed
    ? '本轮研究失败或被阻断，角色进度仅供追溯，不能作为新交易意图'
    : latest.status === 'LIMITED_ANALYSIS'
    ? '仅有限分析，不能作为完整研究、交易决定或 HOLD 观望结论'
    : latest.mode === 'OBSERVATION_ONLY'
    ? '仅观察研究 · 未生成交易意图，不可据此自动下单'
    : `动作 ${actions.length ? actions.map(actionLabel).join('、') : '未知（无意图动作）'}`);
  box.textContent = parts.join(' · ');
  return box;
}

function renderRun(host, team) {
  const roster = el('div', 'team-roster');
  const specs = specById(team);
  const records = Array.isArray(team.roles_latest) ? team.roles_latest : [];
  records.forEach((record) => roster.append(renderRoleCard(specs.get(record.role_id), record)));
  host.append(roster);
}

function renderIdle(host, team) {
  host.append(el(
    'p',
    'team-view-empty',
    '尚无团队运行记录：该 profile 还没有完成一次多角色研究。以下为研究委员会角色名单。'
  ));
  const roster = el('div', 'team-roster');
  (Array.isArray(team.roles) ? team.roles : []).forEach((spec) => roster.append(renderSpecCard(spec)));
  host.append(roster);
}

export function renderResearchTeam(state, host) {
  if (!host) return;
  host.replaceChildren();
  const team = state && typeof state === 'object' ? state.research_team : null;
  if (!team || typeof team !== 'object') {
    host.append(el('p', 'team-view-empty', '团队研究状态不可用：工作台未暴露 research_team。'));
    return;
  }

  const latest = team.latest_run && typeof team.latest_run === 'object' ? team.latest_run : null;
  const overall = latest ? latest.status : (team.status || 'NO_TEAM_RUN_YET');
  const view = el('article', 'team-view');
  view.dataset.teamStatus = overall || 'UNKNOWN';

  const head = el('div', 'team-view-head');
  head.append(el('span', 'eyebrow', '团队任务'));
  head.append(statusPill(overall));
  head.append(el('span', 'team-view-version', `角色规范 ${team.role_spec_version || '未知'}`));
  view.append(head);

  if (latest) {
    view.append(runSummary(latest));
    const runLimits = listBlock('team-view-limits', '团队局限：', latest.limitations);
    if (runLimits) view.append(runLimits);
    renderRun(view, team);
  } else {
    renderIdle(view, team);
  }
  host.append(view);
}
