import { esc } from './format.js';

export const MINIMUM_LISTING_CALENDAR_MONTHS_MIN = 1;
export const MINIMUM_LISTING_CALENDAR_MONTHS_MAX = 120;
export const MINIMUM_LISTING_CALENDAR_MONTHS_DEFAULT = 12;

export function isMinimumListingCalendarMonths(value) {
  return Number.isSafeInteger(value)
    && value >= MINIMUM_LISTING_CALENDAR_MONTHS_MIN
    && value <= MINIMUM_LISTING_CALENDAR_MONTHS_MAX;
}

export function renderMinimumListingCalendarMonthsControl({
  id,
  value,
  required = true,
  disabled = false,
} = {}) {
  if (typeof id !== 'string' || !/^[A-Za-z][A-Za-z0-9_-]{0,63}$/.test(id)) {
    throw new TypeError('MINIMUM_LISTING_CALENDAR_MONTHS_CONTROL_ID_INVALID');
  }
  const shownValue = value === null || value === undefined ? '' : String(value);
  return `<div class="field"><label for="${esc(id)}">新股最短上市期限</label>
    <div class="input-suffix"><input id="${esc(id)}" class="input" type="number" min="${MINIMUM_LISTING_CALENDAR_MONTHS_MIN}" max="${MINIMUM_LISTING_CALENDAR_MONTHS_MAX}" step="1" value="${esc(shownValue)}" autocomplete="off"${required ? ' required' : ''}${disabled ? ' disabled' : ''}><span>个自然月</span></div>
    <div class="field-hint">填写 1–120 的整数。到上市日加 N 个自然月时即可买入；月末没有对应日期时按月末计算。12 个月为一个自然年，不折算为 252 个交易日或固定 365 天。此门槛限制 BUY/ADD；受限持仓仍按原规则 SELL/REDUCE。</div></div>`;
}
