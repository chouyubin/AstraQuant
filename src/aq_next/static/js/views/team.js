// View: 研究团队 (team).
//
// Shows what the research side is doing: the agent roster with each role's
// declared responsibility and its real readiness, the channels those agents
// operate in, and any messages recorded so far.
//
// The roster's status comes from the backend, so a role that cannot run is
// shown as such rather than as available.  Research submission is gated on the
// real capability, and the hard limits (no order, no risk change, no ledger
// write) are stated because they are what makes the team safe to observe.

import { strategyChat } from '../api.js';
import { renderArchiveView, setResearchArchiveAccountId } from '../research-archives.js';
import { notice } from '../components.js';
import { esc, known, num, notes, emptyState, when } from '../terminal/format.js';
import { refresh } from '../terminal/store.js';
import { retryCommandKey, settleChatIntent } from '../terminal/command.js';
import { canSubmitResearch } from '../workbench-state.js';
import { hasFailedResearchOutcome, renderAllMarketResearchOutcome, renderResearchFollowup } from './research-outcome.js';

function allMarketLayered(state) {
  const configuration = state.account_configuration?.configuration;
  return configuration?.universe_mode === 'ALL_MARKET' && configuration?.research_mode === 'LAYERED';
}

function capabilityPanel(workspace) {
  const cap = workspace.chat_capability || {};
  const ready = cap.status === 'READY';
  const limits = [
    ['可以提交订单', cap.can_submit_order],
    ['可以修改风控', cap.can_change_risk],
    ['可以写账本', cap.can_write_ledger],
  ];
  return `<div class="tiles">
    <div class="tile"><div class="k">聊天能力</div>
      <div class="v"><span class="pill ${ready ? 'pill-positive' : 'pill-warning'}">${esc(cap.status || '未知')}</span></div>
      <div class="d">${esc(cap.reason || '')}</div></div>
    <div class="tile"><div class="k">讨论编排</div><div class="v" style="font-size:var(--text-md)">${known(cap.orchestration)}</div>
      <div class="d">${known(cap.execution)}</div></div>
    ${limits.map(([label, value]) => `<div class="tile"><div class="k">${esc(label)}</div>
      <div class="v"><span class="pill ${value === true ? 'pill-negative' : value === false ? 'pill-positive' : 'pill-warning'}">${value === true ? '是' : value === false ? '否' : '未知'}</span></div>
      <div class="d">${value === true ? '⚠️ 与聊天只读边界不符，请核查' : value === false ? '聊天不能改动交易状态' : '后端未明确返回聊天权限，不视为已授权'}</div></div>`).join('')}
  </div>`;
}

function roster(workspace) {
  const agents = Array.isArray(workspace.agents) ? workspace.agents : [];
  if (!agents.length) return emptyState('◇', '尚未取得讨论人格');

  return `<div class="agent-roster">${agents.map((agent) => {
    const ready = agent.status === 'READY';
    return `<article class="agent-card">
      <div class="agent-card-head">
        <span class="agent-avatar" aria-hidden="true">${esc((agent.label || agent.name || '?').slice(0, 1))}</span>
        <div><div class="agent-name">${known(agent.label || agent.name)}</div>
        <div class="agent-role">${known(agent.id)}</div></div>
        <span class="pill ${ready ? 'pill-positive' : 'pill-warning'}">${known(agent.status)}</span>
      </div>
      <p class="agent-body">${known(agent.responsibility)}</p>
      <div class="agent-card-meta">
        <span>数据范围：${known(agent.data_scope)}</span>
        <span>权限：${known(agent.permission)}</span>
        <span>证据：${known(agent.evidence_status)}</span>
      </div>
    </article>`;
  }).join('')}</div>`;
}

function channels(workspace) {
  const list = Array.isArray(workspace.channels) ? workspace.channels : [];
  if (!list.length) return emptyState('◇', '没有频道');
  return `<div class="toolbar-inline">${list.map((channel) => `<span class="pill pill-neutral">${known(channel.name || channel.id)}</span>`).join('')}</div>`;
}

function messages(workspace) {
  const list = Array.isArray(workspace.messages) ? workspace.messages : [];
  if (!list.length) return emptyState('✦', '还没有讨论消息', '发送问题后的讨论记录按时间显示；聊天不会启动正式五角色研究或下单。');

  return `<div class="agent-feed">${list.slice(-20).map((message) => `<div class="agent-message">
    <div class="agent-meta">${known(message.agent_id || message.author)} · ${esc(when(message.at || message.created_at))}</div>
    <div>${esc(message.content || message.text || '')}</div>
    ${message.evidence ? `<div class="chat-evidence">依据：${esc(message.evidence)}</div>` : ''}
  </div>`).join('')}</div>`;
}

function roleDetails(record) {
  const list = value => Array.isArray(value) && value.length
    ? `<ul>${value.map(item => `<li>${esc(typeof item === 'string' ? item : JSON.stringify(item))}</li>`).join('')}</ul>`
    : '<p class="field-hint">后端未提供。</p>';
  const conclusion = record.conclusion === null || record.conclusion === undefined
    ? '<p class="field-hint">后端未返回角色判断。</p>'
    : `<pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(JSON.stringify(record.conclusion, null, 2))}</pre>`;
  let rawRecord = '当前角色记录不可序列化。';
  try { rawRecord = JSON.stringify(record, null, 2); } catch { /* Keep a readable fallback for malformed DTOs. */ }
  return `<details><summary>查看输入来源引用与角色输出</summary>
    <h4>输入证据来源引用</h4>${list(record.evidence_refs)}
    <h4>依赖角色</h4>${list(record.depends_on)}
    <h4>上游输出引用</h4>${list(record.upstream_refs)}
    <h4>角色输出 / 判断</h4>${conclusion}
    <h4>反证</h4>${list(record.counter_evidence)}
    <h4>失效条件</h4>${list(record.invalidation_conditions)}
    <h4>局限与缺失</h4>${list(record.limitations)}
    ${record.error ? `<p class="lock-hint">角色错误：${esc(record.error)}</p>` : ''}
    <details><summary>完整角色记录 JSON</summary><pre style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(rawRecord)}</pre></details>
  </details>`;
}

function autoTeamPanel(team) {
  const status = team?.latest_run?.status || team?.status || '未知';
  const roles = Array.isArray(team?.roles) ? team.roles : [];
  const latest = team?.latest_run;
  const records = Array.isArray(team?.roles_latest) ? team.roles_latest : [];
  const labels = new Map(roles.map((role) => [role.role_id, role.label || role.role_id]));

  if (!latest) {
    return `<section class="card">
      <div class="card-h"><div><span class="eyebrow">自动研究</span><h2>调度研究记录</h2>
      <div class="sub">这部分只显示调度器已保存的记录，与下方手动聊天分开。</div></div>
      <div class="spacer"></div><span class="pill pill-neutral">${esc(status)}</span></div>
      <p class="field-hint">当前未取得自动研究运行记录。运行状态就绪后，这里会显示后端保存的结果。</p>
      ${roles.length ? `<div class="auto-role-specs">${roles.map((role) => `<div><strong>${known(role.label)}</strong><span>${known(role.role_kind)}</span><p>${known(role.responsibility)}</p></div>`).join('')}</div>` : ''}
    </section>`;
  }

  const usage = latest.total_usage && typeof latest.total_usage === 'object' ? latest.total_usage : {};
  const intents = Array.isArray(latest.intent_actions) ? latest.intent_actions : [];
  const limitations = Array.isArray(latest.limitations) ? latest.limitations : [];
  const limited = latest.status === 'LIMITED_ANALYSIS';
  const failed = ['FAILED', 'BLOCKED'].includes(latest.status);
  return `<section class="card">
    <div class="card-h"><div><span class="eyebrow">自动研究</span><h2>调度研究记录</h2>
    <div class="sub">只读显示自动任务的已保存结果；不会从这里启动或影响调度。</div></div>
    <div class="spacer"></div><span class="pill ${status === 'COMPLETED' ? 'pill-positive' : 'pill-warning'}">${esc(limited ? '有限分析' : status)}</span></div>
    <div class="tiles tiles-compact">
      <div class="tile"><div class="k">任务</div><div class="v auto-id">${known(latest.task_id)}</div><div class="d">${known(latest.run_id)}</div></div>
      <div class="tile"><div class="k">模型调用</div><div class="v">${num(usage.calls)}</div><div class="d">输出 ${num(usage.output_tokens)} tokens</div></div>
      <div class="tile"><div class="k">开始</div><div class="v auto-time">${esc(when(latest.created_at))}</div><div class="d">${limited || failed ? '记录结束' : '完成'} ${esc(when(latest.completed_at))}</div></div>
    </div>
    ${failed ? '<div class="lock-hint">本轮研究失败或被阻断，角色进度仅供追溯，不能作为新交易意图。</div>' : limited ? '<div class="lock-hint">仅有限分析，不能作为完整研究、交易决定或 HOLD 观望结论。</div>' : `<div class="auto-intents"><strong>意图</strong>${intents.length ? intents.map((intent) => `<span class="pill pill-neutral">${esc(intent.action || '—')} ${esc(intent.instrument_id || '')}</span>`).join('') : '<span class="field-hint">后端未记录意图。</span>'}</div>`}
    ${latest.error ? `<div class="lock-hint">任务错误：${esc(latest.error)}</div>` : ''}
    ${limitations.length ? `<details class="workbench-details"><summary>限制与缺失证据</summary><div class="fl-hint">${esc(limitations.join('、'))}</div></details>` : ''}
    <div class="table-wrap"><table class="data-table"><caption class="sr-only">自动研究角色记录</caption>
      <thead><tr><th>角色</th><th>状态</th><th>模型</th><th>提供方</th><th>调用</th><th>结果、来源与缺失</th></tr></thead>
      <tbody>${records.length ? records.map((record) => { const roleUsage = record.usage && typeof record.usage === 'object' ? record.usage : {}; const result = record.error || (Array.isArray(record.limitations) && record.limitations.length ? record.limitations.join('、') : '—'); return `<tr><td>${known(labels.get(record.role_id) || record.role_id)}</td><td>${known(record.status)}</td><td>${known(record.model_version)}</td><td>${known(record.provider_id)}</td><td class="tabular-nums">${num(roleUsage.calls)}</td><td>${esc(result)}${roleDetails(record)}</td></tr>`; }).join('') : '<tr><td colspan="6">后端尚未返回角色记录。</td></tr>'}</tbody>
    </table></div>
  </section>`;
}

export function renderTeam(state) {
  setResearchArchiveAccountId(state?.account_setup?.account?.account_id || '');
  const workspace = state.strategy_workspace || {};
  const canResearch = canSubmitResearch(state);
  const limitedTask = state?.scheduler?.last_task?.status === 'LIMITED_ANALYSIS'
    || state?.scheduler?.last_task?.outcome?.status === 'LIMITED_ANALYSIS';
  const failedTask = hasFailedResearchOutcome(state);
  const automaticResearchPanel = allMarketLayered(state) || limitedTask || failedTask
    ? renderAllMarketResearchOutcome(state, { heading: allMarketLayered(state) ? '全市场分层研究记录' : failedTask ? '最近研究失败记录' : '有限研究记录', eyebrow: 'Paper 自动研究' })
    : autoTeamPanel(state.research_team);

  return `
    <section class="card" aria-labelledby="formal-team-title">
      <div class="card-h"><div><span class="eyebrow">Paper 自动研究</span><h2 id="formal-team-title">正式研究团队 · 5 个模型角色</h2></div></div>
      <p class="field-hint">行情分析师、基本面分析师、新闻公告分析师、反证评审、组合决策协作产出研究意图。程序证据服务负责核验证据，不是模型角色。</p>
      <p class="field-hint">角色是否就绪、是否完成及证据限制以下方真实记录为准；旧记录保留原角色定义，不补写为五角色已运行。研究意图仍须通过已批准策略、确定性风控和模拟成交确认；聊天消息不触发这条执行链。</p>
      <div class="toolbar-inline"><a class="btn" href="/research.html">打开策略聊天室（不执行交易）</a></div>
    </section>
    ${renderResearchFollowup(state)}
    ${automaticResearchPanel}
    ${renderArchiveView()}

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">策略讨论</span><h2>聊天室 · 非执行讨论</h2>
      <div class="sub">下方人格提供不同讨论视角，不是正式五角色执行记录。即使聊天能力就绪，也不代表自动研究或模拟交易已就绪。</div></div></div>
      ${capabilityPanel(workspace)}
    </section>

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">聊天视角</span><h2>讨论人格</h2></div></div>
      ${roster(workspace)}
    </section>

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">策略讨论</span><h2>讨论频道</h2></div></div>
      ${channels(workspace)}
      <div class="field" style="margin-top:12px"><label for="t-research-message">提一个问题（研究，不下单）</label>
        <textarea id="t-research-message" class="input" rows="3" placeholder="例如：当前持仓的集中度风险如何？"></textarea></div>
      <div class="toolbar-inline" style="margin-top:12px">
        <button class="btn btn-primary" type="button" data-act="submit-research" ${canResearch ? '' : 'disabled'}>发送讨论问题</button>
      </div>
      ${canResearch ? '' : '<div class="lock-hint">🔒 研究能力未就绪，或当前处于只读启动阶段。</div>'}
      ${notes('聊天权限边界', '讨论人格只能提供研究文本；聊天不能提交订单、修改风控或写账本，也不能代替本人批准策略。')}
    </section>

    <section class="card">
      <div class="card-h"><div><span class="eyebrow">聊天记录</span><h2>讨论消息</h2></div></div>
      ${messages(workspace)}
    </section>
  `;
}

export const teamActions = {
  async 'submit-research'(root) {
    const message = (root.querySelector('#t-research-message')?.value || '').trim();
    if (!message) throw new Error('请输入研究问题。');
    const body = { channel: 'room', message };
    const result = await strategyChat(body.channel, body.message, retryCommandKey('research', body));
    const settled = settleChatIntent('research', body, result);
    await refresh({ afterMutation: true });
    const outcome = result.outcome_status || result.status;
    if (!settled) notice('Agent 结果尚未确认', '保留原问题，重试将读取同一请求；不会再次调用模型。');
    else if (outcome !== 'COMPLETED') notice(result.user_message ? '问题已记录，Agent 尚未回答' : '讨论结果待核对', `${outcome}：${result.reason || '未确认完整回答'}`);
    else notice('讨论已更新', '请核对回答中的证据、假设与失效条件。');
    return result;
  },
};
