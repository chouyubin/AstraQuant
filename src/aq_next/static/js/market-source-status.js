
import { get } from './api.js';
import { esc, reasonText } from './terminal/format.js';

const purposes = {
  QUOTE: '行情观察',
  DAILY_RESEARCH: '日线研究',
  HISTORICAL_REPLAY: '历史回放',
  MINUTE_FILL: '分钟模拟成交',
};

const states = {
  READY: '可用', DEGRADED: '备用来源', STALE: '数据已过期',
  NOT_OBSERVED: '尚未观察', UNAVAILABLE: '受阻', BOUND: '已绑定', RUN_SCOPED: '随回放任务确定',
};

function nextStep(purpose, state) {
  if (purpose === 'HISTORICAL_REPLAY' && state === 'RUN_SCOPED') return '在历史回放中查看该次运行的实际来源。';
  if (state === 'BOUND') return '成交仍需通过当前订单的时段、报价和风控检查。';
  if (!['NOT_OBSERVED', 'UNAVAILABLE', 'STALE', 'DEGRADED'].includes(state)) return '';
  if (purpose === 'QUOTE') return '在 K 线中重试或检查本次来源选择。';
  if (purpose === 'DAILY_RESEARCH') return '检查账户来源绑定与研究任务回执。';
  if (purpose === 'MINUTE_FILL') return '查看账户的分钟来源资格与运行条件。';
  return '在回放记录中核对来源和覆盖。';
}

export function marketSourceSelectionText(row, purpose = 'QUOTE') {
  if (!row || row.purpose !== purpose || typeof row.state !== 'string') return '';
  const reason = row.reason_code;
  return [
    Object.hasOwn(states, row.state) ? states[row.state] : '状态待核对（' + row.state + '）',
    row.current_source ? '来源 ' + row.current_source : '',
    row.upstream ? '上游 ' + row.upstream : '',
    row.data_at ? '数据时间 ' + row.data_at : '',
    row.locked_source ? '锁定 ' + row.locked_source : '',
    typeof reason === 'string' && reason
      ? (reasonText(reason) === reason ? reason : reasonText(reason) + '（' + reason + '）') : '',
  ].filter(Boolean).join(' · ');
}

export function marketSourceDetails(symbol, interval = '1d', provider = '', controls = '', open = '') {
  return `<details class="advanced-config" id="market-purpose-details" data-market-purpose-details data-symbol="${esc(symbol || '')}" data-interval="${esc(interval)}" data-provider="${esc(provider)}"${open}>
    <summary>按用途查看行情状态</summary>
    ${controls}
    <div data-market-purpose-status role="status" aria-live="polite"></div>
    <button type="button" class="btn btn-sm" data-market-purpose-refresh>重新读取来源状态</button>
  </details>`;
}

async function readDetails(details) {
  const status = details.querySelector('[data-market-purpose-status]');
  const button = details.querySelector('[data-market-purpose-refresh]');
  if (!details.open || !status || !button || button.disabled) return;
  const { symbol, interval, provider } = details.dataset;
  const query = new URLSearchParams({ status:'1', interval, limit:['1d', '1w', '1mo'].includes(interval) ? '120' : '240' });
  if (symbol) query.set('symbol', symbol);
  if (provider) query.set('provider_id', provider === 'IFIND_LOCAL' ? 'IFIND' : provider);
  if (provider === 'IFIND_LOCAL') query.set('history_mode', 'LOCAL_HISTORY');
  const requestIsCurrent = () => details.isConnected && details.open && details.dataset.provider === provider;
  button.disabled = true;
  status.textContent = '正在读取已有来源状态…';
  try {
    const response = await get('/api/market-data?' + query, {timeoutMs:5000});
    if (!requestIsCurrent()) return;
    const selections = response?.source_selection;
    if (!selections || !Object.keys(purposes).every(key => selections[key]?.purpose === key)) {
      throw new Error('MARKET_SOURCE_STATUS_UNAVAILABLE');
    }
    status.innerHTML = '<dl class="deflist market-purpose-status">' + Object.entries(purposes).map(([key, label]) => {
      const row = selections[key];
      const text = key === 'QUOTE' && !symbol ? '在工作台选择标的后查看报价来源。'
        : marketSourceSelectionText(row, key) || '状态未提供';
      const next = key === 'QUOTE' && !symbol ? '' : nextStep(key, row.state);
      return `<dt>${label}</dt><dd>${esc(text)}${next ? `<div class="field-hint">${esc(next)}</div>` : ''}</dd>`;
    }).join('') + '</dl>';
  } catch (error) {
    if (requestIsCurrent()) status.textContent = '来源状态暂不可用（' + (error?.code || error?.message || 'UNKNOWN') + '）。可重新读取。';
  } finally {
    button.disabled = false;
    if (details.isConnected && details.open && details.dataset.provider !== provider) void readDetails(details);
  }
}

if (typeof document !== 'undefined' && document.addEventListener) {
  document.addEventListener('toggle', event => {
    const details = event.target;
    if (details.matches?.('[data-market-purpose-details]')) void readDetails(details);
  }, true);
  document.addEventListener('click', event => {
    const button = event.target?.closest?.('[data-market-purpose-refresh]');
    if (button) void readDetails(button.closest('[data-market-purpose-details]'));
  });
}
