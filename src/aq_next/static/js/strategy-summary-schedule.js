const labels = {
  STARTING: '正在启动', WAITING: '等待到期', RUNNING: '正在生成', RETRY_WAIT: '等待有限重试',
  COMPLETE: '已保存完整总结', SUMMARY_PARTIAL: '已保存，来源不完整', FACTS_SAVED: '已保存事实',
  FACTS_SAVED_NO_ADVICE: '已保存事实，未生成建议', FACTS_SAVED_ADVICE_UNAVAILABLE: '已保存事实，模型建议不可用',
  MODEL_NOT_CONFIGURED: '模型未配置，保留事实', ADVICE_EMPTY: '模型未返回建议', FAILED: '本期重试已结束',
  ACCOUNT_NOT_INITIALIZED: '账户尚未初始化', ACCOUNT_BINDING_CHANGED: '账户绑定已变化',
  CLOSED: '调度已关闭', CLOSING: '正在安全关闭', DISABLED: '已停用', ERROR: '调度异常',
};

export function describeWeeklySummary(value) {
  if (!value || typeof value.enabled !== 'boolean' || typeof value.state !== 'string'
      || value.cadence !== 'WEEKLY' || value.timezone !== 'Asia/Shanghai') {
    throw new Error('STRATEGY_SUMMARY_SCHEDULE_RESPONSE_INVALID');
  }
  const period = value.current_period;
  const last = value.last_result;
  const lines = [
    `${value.enabled ? '已启用' : '已停用'} · ${labels[value.state] || value.state}`,
    '按上海时间汇总已结束的周一至周日；启动时仅补最近一周。',
    `当前应汇总区间：${period ? `${period.start_date} 至 ${period.end_date}` : '未确定'}`,
    `下次安排：${value.next_due || '未确定'}`,
  ];
  if (Number.isInteger(value.attempt_count) && Number.isInteger(value.max_attempts)) {
    lines.push(`本期已尝试 ${value.attempt_count} / ${value.max_attempts} 次。`);
  }
  if (last) {
    lines.push(`最近保存：${last.start_date} 至 ${last.end_date}（${last.summary_id}）`);
    lines.push(last.advice_complete === true ? '该报告包含完整来源与模型建议。' : '该报告可能仅含事实或部分来源，不能当作完整模型建议。');
  } else lines.push('尚无已保存的周期总结。');
  if (typeof value.last_error === 'string' && /^[A-Z0-9_]{1,96}$/.test(value.last_error)) {
    lines.push(`原因：${value.last_error}`);
  }
  return lines.join('\n');
}

export function mountWeeklySummary(doc, { get, post, openSummary, getAccountId }) {
  const host = doc.getElementById('strategy-summary-block');
  if (!host) return null;
  const panel = doc.createElement('section');
  panel.className = 'stack-2';
  panel.setAttribute('aria-label', '每周自动策略总结');
  panel.innerHTML = `<h3>每周自动总结</h3>
    <p class="field-hint">周期总结仅整理事实和提出建议，不批准策略、不改变风险参数。停用后正在生成的报告仍会安全保存。</p>
    <div class="top-actions"><button class="btn" type="button" data-weekly="refresh">读取周期状态</button>
    <button class="btn" type="button" data-weekly="toggle" disabled>读取状态后设置</button>
    <button class="btn" type="button" data-weekly="open" disabled>查看最近周期总结</button></div>
    <p class="field-hint" data-weekly="status" role="status" aria-live="polite" style="white-space:pre-wrap">尚未读取。</p>`;
  host.appendChild(panel);
  const $ = name => panel.querySelector(`[data-weekly="${name}"]`);
  let value = null, busy = false, uncertain = false;
  let boundAccountId = typeof getAccountId === 'function' ? getAccountId() : '';
  let requestSequence = 0;
  function controls() {
    $('refresh').disabled = busy;
    $('toggle').disabled = busy || uncertain || !value?.account_id || ['CLOSED', 'CLOSING'].includes(value?.state);
    $('toggle').textContent = value ? (value.enabled ? '停用自动周总结' : '启用自动周总结') : '读取状态后设置';
    $('open').disabled = busy || typeof value?.last_result?.summary_id !== 'string';
  }
  function setAccountId(nextValue) {
    const next = typeof nextValue === 'string' ? nextValue : '';
    if (next === boundAccountId) return false;
    boundAccountId = next;
    requestSequence += 1;
    value = null;
    uncertain = false;
    $('status').textContent = next
      ? '账户已切换；请重新读取当前账户的周期总结状态。'
      : '当前账户未就绪，不能确认周期总结状态。';
    controls();
    return true;
  }
  async function request(change) {
    if (busy || (change && $('toggle').disabled)) return;
    if (typeof getAccountId === 'function') setAccountId(getAccountId());
    if (typeof getAccountId === 'function' && !boundAccountId) {
      $('status').textContent = '当前账户未就绪，不能读取或更改周期总结状态。';
      return;
    }
    const accountId = boundAccountId;
    const sequence = ++requestSequence;
    const desired = change ? !value.enabled : null;
    busy = true; controls();
    $('status').textContent = change ? '正在保存周期设置…' : '正在读取周期状态…';
    try {
      const next = change
        ? await post('/api/strategy-summary/schedule', { enabled: desired }, { timeoutMs: 15_000 })
        : await get('/api/strategy-summary/schedule', { timeoutMs: 15_000 });
      if (sequence !== requestSequence || accountId !== boundAccountId
          || (typeof getAccountId === 'function' && accountId !== getAccountId())) return;
      const text = describeWeeklySummary(next);
      if (typeof getAccountId === 'function' && next.account_id !== accountId) {
        throw new Error('ACCOUNT_BINDING_CHANGED');
      }
      if (change && (next.enabled !== desired || next.account_id !== value.account_id)) {
        throw new Error('STRATEGY_SUMMARY_SCHEDULE_CHANGE_UNCONFIRMED');
      }
      value = next; uncertain = false;
      $('status').textContent = text;
    } catch {
      if (sequence !== requestSequence || accountId !== boundAccountId) return;
      if (change) uncertain = true;
      $('status').textContent = change
        ? '设置结果未确认。先读取当前状态再继续，不会自动重发或显示保存成功。'
        : '周期状态暂不可用，请稍后读取；不会因此生成总结或更改配置。';
    } finally { busy = false; controls(); }
  }
  $('refresh').addEventListener('click', () => { void request(false); });
  $('toggle').addEventListener('click', () => { void request(true); });
  $('open').addEventListener('click', () => {
    if (!busy && typeof value?.last_result?.summary_id === 'string') openSummary(value.last_result.summary_id);
  });
  controls();
  return { refresh: () => request(false), setAccountId };
}
