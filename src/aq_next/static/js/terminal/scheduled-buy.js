import { get, post } from '../api.js';
import { esc, reasonText } from './format.js';

const STATES = {
  PENDING: '待触发', WAITING: '等待执行条件', ACCEPTED: '委托已受理',
  FAILED: '执行失败', EXPIRED: '已过期', CANCELLED: '已取消',
};
const REASONS = {
  PAPER_APPLICATION_REQUIRED: '当前账户的模拟运行宿主尚未打开，无法读写计划。',
  PAPER_APPLICATION_NOT_FACTORY_ISSUED: '当前账户的模拟运行宿主尚未打开，无法读写计划。',
  SCHEDULED_LIMIT_BUY_INTRADAY_ROUTE_REQUIRED: '当前策略缺少日内模拟撮合路径，日线策略无法执行此计划。',
  SCHEDULED_LIMIT_BUY_INSTRUMENT_OUTSIDE_POOL: '所选股票不在当前模拟策略的标的范围内。',
  SCHEDULED_LIMIT_BUY_TRADING_DAY_NOT_VERIFIED: '所选日期未获当前账户交易日历验证。',
  SCHEDULED_LIMIT_BUY_TIME_NOT_FUTURE: '请选择尚未到达的北京时间。',
  SCHEDULED_LIMIT_BUY_OUTSIDE_SESSION: '请选择交易日内可受理的盘中时段。',
  SCHEDULED_LIMIT_BUY_CLOCK_NOT_READY: '可信时钟尚未就绪，暂时无法确认执行时间。',
  SCHEDULED_LIMIT_BUY_WINDOW_MISSED: '已错过该计划的执行时段。',
  SCHEDULED_LIMIT_BUY_TERMS_INVALID: '计划条款无效，请核对股数和限价。',
  REQUEST_TIMEOUT_UNKNOWN: '请求超时，服务器结果暂未确认。',
};
const WATCH_SYMBOL = /^\d{6}\.(?:SH|SZ|BJ)$/;
const INSTRUMENT = /^CN\.(SH|SZ|BJ)\.(\d{6})$/;
const PANEL = '[data-scheduled-buy-account]';
const scopes = new Map();
const shanghaiOffsetMs = 8 * 60 * 60 * 1000;

function scopeFor(accountId) {
  if (!scopes.has(accountId)) scopes.set(accountId, {
    plans: [], watchlist: [], ready: false, busy: false, needsRead: false,
    status: '展开后读取本账户计划和自选股。',
  });
  return scopes.get(accountId);
}

function priceIsValid(value) {
  return typeof value === 'string' && /^\d{1,8}(?:\.\d{1,2})?$/.test(value) && Number(value) > 0;
}

export function readScheduledBuyTerms(values, watchlist, instrumentFor) {
  if (!watchlist.includes(values.symbol)) throw new Error('请选择已保存在自选中的股票。');
  const at = values.executeAt;
  const instant = Date.parse(at + ':00+08:00');
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(at)
      || !Number.isFinite(instant)
      || new Date(instant + shanghaiOffsetMs).toISOString().slice(0, 16) !== at) {
    throw new Error('请选择有效的北京时间日期和时刻。');
  }
  const quantity = Number(values.quantity);
  if (!/^\d+$/.test(values.quantity) || !Number.isSafeInteger(quantity) || quantity < 1) {
    throw new Error('请输入正整数股数。');
  }
  if (!priceIsValid(values.price)) throw new Error('请输入大于零的限价，整数最多 8 位、小数最多 2 位。');
  return {
    instrument_id: instrumentFor(values.symbol),
    execute_at: at + ':00+08:00',
    quantity,
    limit_price: values.price,
  };
}

function readPlan(row, accountId) {
  if (!row || row.account_id !== accountId || typeof row.plan_id !== 'string' || !row.plan_id.trim()
      || typeof row.instrument_id !== 'string' || !INSTRUMENT.test(row.instrument_id)
      || !Object.hasOwn(STATES, row.status)
      || typeof row.execute_at !== 'string' || !/(Z|[+-]\d{2}:\d{2})$/.test(row.execute_at)
      || !Number.isFinite(Date.parse(row.execute_at))
      || !Number.isSafeInteger(row.quantity) || row.quantity < 1 || !priceIsValid(row.limit_price)
      || (row.reason_code != null && typeof row.reason_code !== 'string')
      || (row.order_id != null && typeof row.order_id !== 'string')) {
    throw new Error('计划回执无法核对，请刷新计划列表。');
  }
  return row;
}

function scheduledBuyReason(code) {
  return Object.hasOwn(REASONS, code) ? REASONS[code] + '（' + code + '）' : reasonText(code);
}

function planRows(state) {
  if (!state.plans.length) return state.ready ? '<p class="field-hint">本账户暂无定时买入计划。</p>' : '';
  return '<div class="table-wrap"><table class="data-table"><caption class="sr-only">定时模拟买入计划</caption>'
    + '<thead><tr><th scope="col">股票与条款</th><th scope="col">北京时间</th><th scope="col">状态与结果</th><th scope="col">操作</th></tr></thead>'
    + '<tbody>' + state.plans.map(row => {
      const [, exchange, code] = INSTRUMENT.exec(row.instrument_id);
      const time = new Date(Date.parse(row.execute_at) + shanghaiOffsetMs).toISOString().slice(0, 16).replace('T', ' ');
      const order = row.order_id ? '<span class="field-hint">模拟委托 ' + esc(row.order_id) + '，成交见上方账本。</span>' : '';
      const reason = row.reason_code ? '<span class="field-hint">' + esc(scheduledBuyReason(row.reason_code)) + '</span>' : '';
      const cancellable = row.status === 'PENDING' && state.ready && !state.needsRead;
      return '<tr><th scope="row">' + code + '.' + exchange + ' · ' + row.quantity + ' 股 × ¥' + esc(row.limit_price)
        + '</th><td>' + time + '</td><td><div>' + STATES[row.status] + '</div>' + reason + order + '</td><td>'
        + (cancellable ? '<button type="button" class="btn btn-sm" data-scheduled-buy-cancel="' + esc(row.plan_id)
          + '" aria-label="取消计划 ' + code + '.' + exchange + ' ' + time + '"'
          + (state.busy ? ' disabled' : '') + '>取消计划</button>' : '—') + '</td></tr>';
    }).join('') + '</tbody></table></div>';
}

function watchlistOptions(state) {
  return '<option value="">选择自选股</option>'
    + state.watchlist.map(symbol => '<option value="' + esc(symbol) + '">' + esc(symbol) + '</option>').join('');
}

function saveEnabled(state) {
  return state.ready && !state.busy && !state.needsRead && state.watchlist.length > 0;
}

export function scheduledBuyPanel(accountId) {
  if (!accountId) return '';
  const state = scopeFor(accountId);
  return [
    '<details class="card" id="scheduled-paper-buys" data-scheduled-buy-account="' + esc(accountId)
      + '" data-draft-scope="scheduled-paper-buys:' + esc(accountId) + '">',
    '<summary>定时模拟买入</summary>',
    '<p class="field-hint">仅模拟。保存一次性计划后，应用在指定时间尝试提交限价买入。委托受理后请在账本核对成交。</p>',
    '<form data-scheduled-buy-form>',
    '<div class="grid-2">',
    '<div class="field"><label for="scheduled-buy-symbol">自选股票</label>'
      + '<select id="scheduled-buy-symbol" name="symbol" class="input" required>' + watchlistOptions(state) + '</select></div>',
    '<div class="field"><label for="scheduled-buy-time">执行时间（北京时间 UTC+8）</label>'
      + '<input id="scheduled-buy-time" name="executeAt" class="input" type="datetime-local" required></div>',
    '<div class="field"><label for="scheduled-buy-quantity">数量（股）</label>'
      + '<input id="scheduled-buy-quantity" name="quantity" class="input" type="number" min="1" step="1" required></div>',
    '<div class="field"><label for="scheduled-buy-price">限价（元/股）</label>'
      + '<input id="scheduled-buy-price" name="price" class="input" type="text" inputmode="decimal" autocomplete="off" required></div>',
    '</div><div class="toolbar-inline">',
    '<button type="submit" class="btn btn-primary" data-scheduled-buy-save' + (saveEnabled(state) ? '' : ' disabled') + '>保存并启用</button>',
    '<button type="button" class="btn" data-scheduled-buy-refresh' + (state.busy ? ' disabled' : '') + '>刷新计划</button>',
    '<button type="button" class="btn btn-sm" data-act="nav" data-view="home">管理自选</button>',
    '</div></form>',
    '<p class="field-hint" role="status" tabindex="-1" data-scheduled-buy-status>' + esc(state.status) + '</p>',
    '<div data-scheduled-buy-list>' + planRows(state) + '</div></details>',
  ].join('');
}

export function bindScheduledBuy(doc, currentAccount, instrumentFor) {
  if (!doc?.addEventListener) return;
  const panelFor = accountId => {
    const panel = doc.querySelector(PANEL);
    return panel?.dataset.scheduledBuyAccount === accountId && currentAccount() === accountId ? panel : null;
  };
  const accountFor = panel => {
    const id = panel?.dataset.scheduledBuyAccount;
    return id && panel.isConnected && panelFor(id) === panel ? id : null;
  };

  function paint(accountId, state) {
    const panel = panelFor(accountId);
    if (!panel) return;
    const symbol = panel.querySelector('#scheduled-buy-symbol');
    const selected = symbol.value;
    if (symbol.options.length !== state.watchlist.length + 1
        || state.watchlist.some((value, index) => symbol.options[index + 1].value !== value)) {
      symbol.innerHTML = watchlistOptions(state);
      symbol.value = state.watchlist.includes(selected) ? selected : '';
    }
    const refresh = panel.querySelector('[data-scheduled-buy-refresh]');
    const status = panel.querySelector('[data-scheduled-buy-status]');
    const list = panel.querySelector('[data-scheduled-buy-list]');
    const focus = doc.activeElement;
    const restoreFocus = focus === status || focus === refresh || list.contains(focus);
    panel.querySelector('[data-scheduled-buy-save]').disabled = !saveEnabled(state);
    refresh.disabled = state.busy;
    status.textContent = state.status;
    list.innerHTML = planRows(state);
    if (restoreFocus) (state.busy ? status : refresh).focus({ preventScroll: true });
  }

  function failure(error) {
    return String(error?.code ? scheduledBuyReason(error.code) : error?.message || '未获得服务器回执。');
  }

  async function read(accountId) {
    const state = scopeFor(accountId);
    if (state.busy) return;
    state.busy = true;
    state.ready = false;
    state.status = '正在读取本账户计划和自选股…';
    paint(accountId, state);
    try {
      const [result, preferences] = await Promise.allSettled([
        post('/api/workbench/scheduled_limit_buy_list', {account_id: accountId}, {timeoutMs: 10000}),
        get('/api/display-preferences', {timeoutMs: 10000}),
      ]);
      if (result.status === 'rejected') throw result.reason;
      if (!Array.isArray(result.value?.plans)) throw new Error('未读取到权威计划列表。');
      state.plans = result.value.plans.map(row => readPlan(row, accountId));
      state.ready = true;
      state.needsRead = false;
      if (preferences.status === 'fulfilled') {
        const values = preferences.value?.chart_watchlist;
        state.watchlist = [...new Set(Array.isArray(values) ? values.filter(value => typeof value === 'string' && WATCH_SYMBOL.test(value)) : [])];
        state.status = state.watchlist.length ? '已读取当前计划。' : '自选为空。可先在工作台添加股票。';
      } else {
        state.watchlist = [];
        state.status = '计划已读取，自选股暂不可用，可刷新重试。';
      }
      if (typeof result.value.reason_code === 'string' && result.value.reason_code) {
        state.status += ' 执行状态：' + scheduledBuyReason(result.value.reason_code);
      }
    } catch (error) {
      state.status = '计划状态未确认。' + failure(error);
    } finally {
      state.busy = false;
      paint(accountId, state);
    }
  }

  async function write(accountId, action, payload, submittedFields) {
    const state = scopeFor(accountId);
    state.busy = true;
    state.status = action === 'create' ? '正在保存计划…' : '正在取消计划…';
    paint(accountId, state);
    try {
      const result = await post('/api/workbench/scheduled_limit_buy_' + action,
        {account_id: accountId, ...payload}, {timeoutMs: 10000});
      const plan = readPlan(result?.plan, accountId);
      if (action === 'cancel' && plan.plan_id !== payload.plan_id) throw new Error('取消回执不属于原计划。');
      if (action === 'create' && (plan.instrument_id !== payload.instrument_id || plan.quantity !== payload.quantity
          || Date.parse(plan.execute_at) !== Date.parse(payload.execute_at)
          || Number(plan.limit_price) !== Number(payload.limit_price))) throw new Error('保存回执与原计划无法核对。');
      state.plans = [plan, ...state.plans.filter(row => row.plan_id !== plan.plan_id)];
      state.status = (action === 'create' ? '服务器已返回计划：' : '服务器已返回处理结果：') + STATES[plan.status] + '。';
      const form = panelFor(accountId)?.querySelector('[data-scheduled-buy-form]');
      if (submittedFields && form) {
        const current = new FormData(form);
        if (Object.entries(submittedFields).every(([key, value]) => current.get(key) === value)) form.reset();
      }
    } catch (error) {
      state.needsRead = true;
      state.status = failure(error) + ' 请先刷新列表核对计划，再进行新操作。';
    } finally {
      state.busy = false;
      paint(accountId, state);
    }
  }

  doc.addEventListener('toggle', event => {
    const panel = event.target;
    if (!panel?.matches?.(PANEL) || !panel.open) return;
    const accountId = accountFor(panel);
    if (accountId) void read(accountId);
  }, true);

  doc.addEventListener('submit', event => {
    const form = event.target;
    if (!form?.matches?.('[data-scheduled-buy-form]')) return;
    event.preventDefault();
    const accountId = accountFor(form.closest(PANEL));
    if (!accountId) return;
    const state = scopeFor(accountId);
    if (!saveEnabled(state)) return;
    const values = Object.fromEntries(new FormData(form));
    try {
      const terms = readScheduledBuyTerms(values, state.watchlist, instrumentFor);
      void write(accountId, 'create', terms, values);
    } catch (error) {
      state.status = error.message;
      paint(accountId, state);
    }
  });

  doc.addEventListener('click', event => {
    const button = event.target?.closest?.('[data-scheduled-buy-refresh], [data-scheduled-buy-cancel]');
    if (!button || button.disabled) return;
    const accountId = accountFor(button.closest(PANEL));
    if (!accountId) return;
    const state = scopeFor(accountId);
    if (state.busy) return;
    if (button.hasAttribute('data-scheduled-buy-refresh')) {
      void read(accountId);
      return;
    }
    const planId = button.dataset.scheduledBuyCancel;
    if (state.ready && !state.needsRead && state.plans.some(row => row.plan_id === planId && row.status === 'PENDING')) {
      void write(accountId, 'cancel', {plan_id: planId});
    }
  });
}
