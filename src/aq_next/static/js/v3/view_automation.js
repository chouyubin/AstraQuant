import {
  SB, ROLES, read, write, query, action, formData, esc, known, empty, table, timestamp, finite, errorText,
} from './app_shell.js';

const taskStatus = { ACTIVE: '启用', PAUSED: '暂停', RUNNING: '运行中', MISSED: '漏跑', FAILED: '失败', COMPLETED: '已完成', QUEUED: '排队中', CANCELLED: '已取消' };
const deliveryStatus = { PENDING: '等待确认', DELIVERED: '已投递', FALLBACK_SENT: '已触发备用补发' };
const fallbackDelivery = { DELIVERED: '已送达微信', PENDING: '补发待送达', UNAVAILABLE: '已留痕桌面', SUPERSEDED: '主推送已送达' };
const alertNames = { intraday_pct: '日内涨跌幅', short_window_pct: '短时振幅', price_range: '价格区间', stop_take_hit: '触及止损止盈' };
const schedules = { daily: '每日', trading_days: '交易日', weekly: '每周', once: '一次', intraday_interval: '盘中间隔' };

const shanghaiTime = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit',
  weekday: 'long', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
});
const slotTime = (value, fallback) => {
  if (!value) return fallback;
  const date = new Date(value);
  return Number.isFinite(date.getTime()) ? esc(shanghaiTime.format(date)) : esc(value);
};
const nodes = [
  ['evidence_service', '程序证据'], ['market_analyst', '行情分析'], ['fundamental_analyst', '基本面'],
  ['news_announcement_analyst', '新闻公告'], ['counter_reviewer', '反证评审'], ['synthesizer', '组合裁决'],
];

export function pipelineSteps(status, stage, results = {}, errors = {}) {
  const current = nodes.findIndex(([id]) => id === stage);
  return `<div class="v3-pipeline">${nodes.map(([id, label], index) => {
    const active = index === current && status === 'RUNNING';
    const state = Object.hasOwn(errors, id) || (index === current && status === 'FAILED') ? '失败'
      : Object.hasOwn(results, id) ? '完成' : active ? '运行中'
        : index === current && status === 'CANCELLED' ? '已取消'
          : index < current || stage === 'execution_card_and_memory' ? '已执行' : status === 'COMPLETED' ? '无节点回执' : '待运行';
    return `<div class="v3-stage-node"${active ? ' aria-current="step"' : ''}>
      <strong class="${active ? 'v3-up' : ''}">${String(index + 1).padStart(2, '0')} ${label}</strong>
      <span class="v3-tag">${state}</span></div>`;
  }).join('')}</div>`;
}

function schedulePreview(row) {
  const sources = { pending_order: '挂单', position: '持仓', watchlist: '自选', explicit: '手动绑定' };
  const sections = row.preview_sections || [];
  return `<details><summary>推送内容预览（消息一 / 消息二 &amp; 绑定标的）</summary>
    ${row.bound_symbols?.length ? table(['名称', '代码', '来源'], row.bound_symbols.map(item =>
      [known(item.name), known(item.symbol), known(sources[item.source] || item.source)])) : empty('暂无绑定标的')}
    ${sections.map(section => `<p><strong>${known(section.title)}</strong> · ${known(section.summary)}</p>`).join('')}
    ${sections.some(section => section.title === '消息一【短线精灵】') && row.notify_weixin ?
      '<p>09:25 主推送未确认送达时，09:40 检查并尝试在原微信对话补发。其他时段按运行时间顺延 15 分钟。</p>' : ''}</details>`;
}

export function scheduleSentence(text) {
  const sentence = text.trim();
  const match = /^(每个交易日|交易日|每天|每日|明早|明天早上)\s*(?:([01]?\d|2[0-3])[:：]([0-5]\d))?\s*(?:发给我|帮我)?\s*(\S[\s\S]*)$/.exec(sentence);
  const once = match?.[1].startsWith('明');
  if (match && ((!once && !match[2]) || /^\d{1,2}[:：]/.test(match[4]))) throw new Error('请填写有效任务时间，例如 09:50。');
  if (!match) throw new Error('请输入「每个交易日 09:50 筛选 3 只短线标的」格式的任务。');
  return {
    action: 'create', sentence, schedule_kind: once ? 'once' : /交易日/.test(match[1]) ? 'trading_days' : 'daily',
    run_time: match[2] ? match[2].padStart(2, '0') + ':' + match[3] : '09:25',
    goal: match[4], execution_tier: 'research_only', notify_desktop: true,
  };
}

export function mountAutomation(host, context) {
  const TASKS = SB + '/scheduled-tasks';
  const ALERTS = SB + '/intraday-alerts';
  const DISPATCH = SB + '/dispatch-tasks';
  host.className = 'v3-view';
  host.innerHTML = `<div class="v3-page-head"><h1>自动化与派发中心</h1></div>
    <div class="v3-grid v3-automation-grid">
      <section class="v3-panel"><div class="v3-panel-head"><h2>定时任务</h2><span class="v3-tag" data-channel-health></span></div>
        <div class="v3-panel-body"><form data-schedule>
          <label>一句话新建<input name="sentence" required maxlength="640" placeholder="每个交易日 09:50 筛选 3 只短线标的"></label>
          <div class="v3-actions"><label class="v3-check"><input name="notify_weixin" type="checkbox">推送到已绑定微信</label>
          <button class="v3-primary" type="submit">新建只读任务</button></div>
        </form><div data-schedule-list></div><div data-run-history></div>
        <p role="status" data-schedule-status></p></div></section>
      <section class="v3-panel"><div class="v3-panel-head"><h2>盘中波动提醒</h2></div>
        <div class="v3-panel-body"><form data-alert>
          <div class="v3-grid v3-two"><label>标的（可选）<input name="symbol" placeholder="留空仅监测自选"></label>
          <label>日内涨跌幅（%）<input name="pct" type="number" min="0.01" max="100" step="0.01" required placeholder="3"></label></div>
          <div class="v3-actions"><label class="v3-check"><input name="notify_weixin" type="checkbox">微信提醒</label><button type="submit">添加波动提醒</button></div>
        </form><div data-alert-list></div><p role="status" data-alert-status></p></div></section>
    </div>
    <section class="v3-panel"><div class="v3-panel-head"><h2>Agent 任务派发</h2><span class="v3-tag">六角色联席</span></div>
      <div class="v3-panel-body"><div data-roles></div>
        <form class="v3-dispatch-form" data-dispatch><label>研究目标<input name="goal" required maxlength="2000" placeholder="复核两只证券的短线机会和反证"></label>
          <label>证券代码<input name="symbols" required maxlength="360" placeholder="600000.SH, 000001.SZ"></label>
          <label>主会话<select name="role_key">${Object.entries(ROLES).map(([id, label]) =>
            `<option value="${id}"${id === 'researcher' ? ' selected' : ''}>${label}</option>`).join('')}</select></label>
          <button class="v3-primary" type="submit">派发研究任务</button></form>
        <div data-dispatch-list></div><p role="status" data-dispatch-status></p></div></section>`;
  const scheduleList = host.querySelector('[data-schedule-list]');
  const alertList = host.querySelector('[data-alert-list]');
  const dispatchList = host.querySelector('[data-dispatch-list]');
  const scheduleStatus = host.querySelector('[data-schedule-status]');
  const alertStatus = host.querySelector('[data-alert-status]');
  const dispatchStatus = host.querySelector('[data-dispatch-status]');
  const history = host.querySelector('[data-run-history]');
  const roleHost = host.querySelector('[data-roles]');
  roleHost.innerHTML = pipelineSteps();
  let taskData;
  let alertData;
  let account;
  let active = true;
  let dispatchReading = false;
  let dispatchBusy = false;
  let scheduleBusy = false;
  let alertBusy = false;
  let accountVersion = 0;
  let openHistory = null;

  function taskButtons(row) {
    const status = row.status === 'PAUSED' ? 'resume' : 'pause';
    const emergency = context.state?.scheduler?.emergency_stop != null;
    return `<div class="v3-actions"><button type="button" data-history="${esc(row.task_id)}">运行记录</button>
      <button type="button" data-task="run_now" data-id="${esc(row.task_id)}"${emergency ? ' disabled' : ''}>立即运行</button>
      <button type="button" data-task="${status}" data-id="${esc(row.task_id)}"${emergency && status === 'resume' ? ' disabled' : ''}>${status === 'resume' ? '恢复' : '暂停'}</button>
      <button type="button" class="v3-danger" data-task="delete" data-id="${esc(row.task_id)}">删除</button></div>`;
  }

  function paintSchedules() {
    const health = taskData?.channel_health;
    host.querySelector('[data-channel-health]').textContent = health?.weixin_ready ? '微信直连已就绪'
      : health?.weixin_bound ? '微信已绑定，通道未就绪' : health ? '微信未绑定（仅桌面留痕）' : '通道状态未读取';
    scheduleList.innerHTML = Array.isArray(taskData?.tasks)
      ? taskData.tasks.length ? taskData.tasks.map(row => {
        const latest = row.latest_run;
        const fallback = latest?.fallback_check_at || row.expected_fallback_check_at;
        const fallbackStatus = fallbackDelivery[latest?.fallback_delivery_status] ||
          (latest?.fallback_error ? '已留痕桌面' : row.notify_weixin ? '暂无补发回执' : '仅桌面留痕');
        return `<article class="v3-subcard"><div class="v3-row"><strong>${known(row.name)}</strong>
          <span class="v3-tag">${known(taskStatus[row.status] || row.status)}</span></div>
          <p>${known(schedules[row.schedule_kind] || row.schedule_kind)} ${known(row.run_time || row.run_date, '')} · ${known(ROLES[row.role_key])}</p>
          <dl class="v3-facts"><dt>下次运行</dt><dd>${row.status === 'PAUSED' ? '已暂停' : slotTime(row.next_run_at, '暂无下次运行')}</dd>
          <dt>最近投递</dt><dd>${latest ? known(deliveryStatus[latest.delivery_status] || latest.delivery_status, row.notify_weixin ? '无投递回执' : '仅桌面留痕') : '待首次运行'}</dd>
          <dt>15 分钟备用检查</dt><dd>${row.notify_weixin ? slotTime(fallback, '尚未安排备用检查') : '仅桌面留痕'}</dd>
          <dt>备用补发</dt><dd>${esc(fallbackStatus)}${latest?.fallback_error ? ` · ${known(latest.fallback_error === 'WEIXIN_FALLBACK_CHANNEL_UNAVAILABLE' ? '微信补发通道不可用' : latest.fallback_error)}` : ''}</dd></dl>
          ${schedulePreview(row)}
          ${taskButtons(row)}</article>`;
      }).join('') : empty('暂无定时任务') : empty('定时任务未读取');
  }

  function paintAlerts() {
    alertList.innerHTML = Array.isArray(alertData?.rules) ? alertData.rules.length ? alertData.rules.map(row =>
      `<article class="v3-subcard"><div class="v3-row"><strong>${known(row.name)}</strong>
      <span class="v3-tag">${known(taskStatus[row.status] || row.status)}</span></div>
      <p>${known(alertNames[row.kind] || row.kind)} · ${known(alertScope(row))} ${(row.pct ?? null) === null ? '' : `· ${known(row.pct)}%`}</p>
      <p class="v3-muted">最近触发 ${timestamp(row.last_trigger_at)}</p><div class="v3-actions">
      <button type="button" data-alert-action="${row.status === 'PAUSED' ? 'resume' : 'pause'}" data-id="${esc(row.rule_id)}">${row.status === 'PAUSED' ? '恢复' : '暂停'}</button>
      <button type="button" data-alert-action="delete" data-id="${esc(row.rule_id)}" class="v3-danger">删除</button></div></article>`
    ).join('') : empty('暂无盘中提醒') : empty('盘中提醒未读取');
    if (alertData?.events?.length) alertList.insertAdjacentHTML('beforeend', `<details><summary>近期触发记录</summary>
      <ul class="v3-list">${alertData.events.slice(-10).reverse().map(row =>
        `<li>${timestamp(row.observed_at)} · ${known(row.summary)}</li>`).join('')}</ul></details>`);
  }

  async function loadSchedules() {
    const version = accountVersion;
    const data = await write(TASKS, { action: 'list' });
    if (version !== accountVersion) return;
    taskData = data;
    paintSchedules();
  }

  async function loadAlerts() {
    const version = accountVersion;
    const data = await write(ALERTS, { action: 'list' });
    if (version !== accountVersion) return;
    alertData = data;
    paintAlerts();
  }

  async function loadDispatch() {
    if (dispatchReading) return;
    dispatchReading = true;
    try {
      const data = await read(query(DISPATCH, { limit: 20 }));
      if (!active) return;
      if (!Array.isArray(data?.items) || !Array.isArray(data.roles)) throw new Error('派发状态未读取');

      const listHTML = data.items.length ? data.items.map(row =>
        `<article class="v3-subcard"><div class="v3-row"><strong>${known(row.goal)}</strong>
          <span class="v3-tag">${known(taskStatus[row.status] || row.status)}</span></div>
          <p>${known(row.task_id)} · ${known(ROLES[row.role_key])} · ${esc((row.symbols || []).join('、'))}</p>
          ${pipelineSteps(row.status, row.stage, row.result?.role_results, row.result?.role_errors)}
          <div class="v3-row">${finite(row.progress)
            ? `<progress max="100" value="${Number(row.progress)}" aria-label="任务进度"></progress><span>${known(row.progress)}%</span>`
            : '<span>等待进度回执</span>'}</div>
          ${row.error ? `<p>${known(row.error)}</p>` : ''}
          ${['RUNNING', 'QUEUED'].includes(row.status) ? `<button type="button" data-cancel-dispatch="${esc(row.task_id)}">取消派发</button>` : ''}
        </article>`).join('') : empty('暂无派发任务');
      if (listHTML !== dispatchList.dataset.rendered) {
        dispatchList.innerHTML = listHTML;
        dispatchList.dataset.rendered = listHTML;
      }
    } catch (error) {
      if (active) {
        dispatchList.innerHTML = empty(errorText(error));
        delete dispatchList.dataset.rendered;
      }
    } finally { dispatchReading = false; }
  }

  async function scheduleCommand(payload) {
    const data = await write(TASKS, payload, { timeoutMs: 300000 });
    if (data?.kind !== 'SCHEDULED_TASK' || data.action !== payload.action) throw new Error('定时任务回执未确认');
    const id = data.task?.task_id;
    if (!id) throw new Error('未返回定时任务编号');
    await loadSchedules();
    if (data.ok !== true) throw new Error(data.run?.error_code || data.summary || '定时任务运行失败');
    return data.summary;
  }

  async function alertCommand(payload) {
    const result = await write(ALERTS, payload);
    if (result?.ok !== true || result.action !== payload.action || !result.rule?.rule_id) throw new Error('盘中提醒回执未确认');
    await loadAlerts();
    return result.summary;
  }

  function runSchedule(button, run) {
    if (scheduleBusy) return;
    scheduleBusy = true;
    void action(button, scheduleStatus, run).finally(() => { scheduleBusy = false; });
  }

  function runAlert(button, run) {
    if (alertBusy) return;
    alertBusy = true;
    void action(button, alertStatus, run).finally(() => { alertBusy = false; });
  }

  host.addEventListener('submit', event => {
    event.preventDefault();
    const form = event.target;
    const fields = formData(form);
    if (form.matches('[data-schedule]')) runSchedule(event.submitter, async () => {
      const { action, sentence, execution_tier, notify_desktop, ...timing } = scheduleSentence(String(fields.get('sentence')));
      // The backend parses the sentence only when schedule_kind is omitted.
      const result = await scheduleCommand({
        action, sentence, execution_tier, notify_desktop, notify_weixin: fields.has('notify_weixin'),
        ...(timing.schedule_kind === 'once' ? {} : timing),
      });
      form.reset();
      return result;
    });
    if (form.matches('[data-alert]')) runAlert(event.submitter, async () => {
      const result = await alertCommand({
        action: 'create', kind: 'intraday_pct', symbol: String(fields.get('symbol')).trim(),
        pct: Number(fields.get('pct')), notify_desktop: true, notify_weixin: fields.has('notify_weixin'),
      });
      form.reset();
      return result;
    });
    if (form.matches('[data-dispatch]') && !dispatchBusy) {
      dispatchBusy = true;
      void action(event.submitter, dispatchStatus, async () => {
        const data = await write(DISPATCH, {
          goal: String(fields.get('goal')).trim(), role_key: fields.get('role_key'),
          symbols: String(fields.get('symbols')).trim().split(/[\s,，、]+/).filter(Boolean),
        });
        if (!data?.task?.task_id) throw new Error('派发回执未确认');
        form.reset();
        await loadDispatch();
        return `任务 ${data.task.task_id} · ${taskStatus[data.task.status] || data.task.status || '状态未知'}`;
      }).finally(() => { dispatchBusy = false; });
    }
  });

  host.addEventListener('click', event => {
    const button = event.target.closest('button');
    if (!button) return;
    const data = button.dataset;
    if (data.history) void action(button, scheduleStatus, async () => {
      if (openHistory === data.history) { openHistory = null; history.innerHTML = ''; return; }
      const id = data.history;
      openHistory = id;
      const result = await read(query(TASKS + '/runs', { task_id: id }));
      if (openHistory !== id) return;
      history.innerHTML = `<h3>运行记录 · ${esc(id)}</h3>` + table(['时间', '状态', '投递', '备用检查', '摘要'],
        result?.runs?.map(row => [timestamp(row.executed_at), known(taskStatus[row.status] || row.status),
          known(deliveryStatus[row.delivery_status] || row.delivery_status, '未投递 / 仅桌面'), timestamp(row.fallback_check_at),
          known(row.summary || row.error_code)]), result?.runs ? '暂无运行记录' : '运行记录未读取');
    });
    if (data.task) {
      const row = taskData?.tasks?.find(item => item.task_id === data.id);
      if (data.task === 'delete' && !window.confirm('删除此定时任务？')) return;
      if (data.task === 'run_now' && row?.execution_tier !== 'research_only' &&
          !window.confirm('此任务已有模拟执行配置，仍要运行吗？')) return;
      runSchedule(button, () => scheduleCommand({ action: data.task, task_id: data.id }));
    }
    if (data.alertAction && (data.alertAction !== 'delete' || window.confirm('删除此盘中提醒？'))) {
      runAlert(button, () => alertCommand({ action: data.alertAction, rule_id: data.id }));
    }
    if (data.cancelDispatch && !dispatchBusy) {
      dispatchBusy = true;
      void action(button, dispatchStatus, async () => {
        const result = await write(DISPATCH + '/' + encodeURIComponent(data.cancelDispatch) + '/cancel', {});
        if (result?.task?.task_id !== data.cancelDispatch || result.task.status !== 'CANCELLED') throw new Error('任务取消未确认');
        await loadDispatch();
        return `已取消 ${result.task.task_id}`;
      }).finally(() => { dispatchBusy = false; });
    }
  });

  paintSchedules();
  paintAlerts();
  context.subscribeState(state => {
    const next = state?.local_sandbox?.enabled ? state.local_sandbox.account_id : null;
    if (next !== account) {
      account = next;
      accountVersion++;
      taskData = alertData = null;
      openHistory = null;
      history.innerHTML = '';
      paintSchedules();
      paintAlerts();
    }
    for (const form of host.querySelectorAll('[data-schedule], [data-alert], [data-dispatch]')) {
      form.querySelector('button[type="submit"]').disabled = !account;
    }
    if (account) {
      if (!scheduleBusy) void loadSchedules().catch(error => { scheduleList.innerHTML = empty(errorText(error)); });
      if (!alertBusy) void loadAlerts().catch(error => { alertList.innerHTML = empty(errorText(error)); });
    }
  });
  void loadDispatch();
  const timer = setInterval(() => {
    if (document.visibilityState !== 'hidden') void loadDispatch();
  }, 4000);
  return () => { active = false; clearInterval(timer); };
}

function alertScope(row) {
  if (row.target_scope === 'watchlist') return '全部自选'
  if (row.target_scope === 'holdings') return '全部持仓'
  const names = Array.isArray(row.symbols) ? row.symbols.join('、') : ''
  return String(row.symbol || names || '监测范围未知')
}
