const DAILY_LISTING_GUIDANCE = new Map([
  ['NEW_LISTING_CALENDAR_AGE_NOT_MET', '该证券尚未达到当前策略要求的上市期限，本次买入或加仓未提交。请核对上市日期和策略中的自然月门槛。'],
  ['DAILY_LISTING_RESOLVER_UNAVAILABLE', '当前缺少可用的上市日期，请检查数据来源状态，重新采集研究数据后再预览订单。'],
  ['DAILY_LISTING_FACTS_UNAVAILABLE', '当前缺少可用的上市日期，请检查数据来源状态，重新采集研究数据后再预览订单。'],
  ['LISTING_EVIDENCE_UNKNOWN', '当前缺少可用的上市日期，请检查数据来源状态，重新采集研究数据后再预览订单。'],
  ['LISTING_EVIDENCE_NOT_AVAILABLE', '当前缺少可用的上市日期，请检查数据来源状态，重新采集研究数据后再预览订单。'],
  ['PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED', '上市日期需要在当前会话重新采集。请重新采集研究数据，再生成新的订单预览。'],
  ['PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY', '上市日期来源尚未就绪，请检查数据来源设置和状态。'],
  ['PAPER_DAILY_LISTING_BINDING_CHANGED', '数据来源或账户状态已变化，请刷新页面并重新生成订单预览。'],
  ['PAPER_DAILY_LISTING_CONTEXT_CHANGED', '数据来源或账户状态已变化，请刷新页面并重新生成订单预览。'],
  ['DAILY_LISTING_ACQUISITION_AFTER_CUTOFF', '上市日期在本次决策截止后才取得，请重新研究或生成新的订单预览。'],
]);

export function dailyListingGuidance(code) {
  if (typeof code !== 'string') return null;
  return DAILY_LISTING_GUIDANCE.get(code) ?? null;
}
