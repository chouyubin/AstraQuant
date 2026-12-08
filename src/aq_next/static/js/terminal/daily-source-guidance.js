// Read-only plain-language guidance for exact daily-source failure codes.
const DAILY_RESULT_RECEIPT_CODES = [
  "DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_INVALID",
  "DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_MISSING",
  "DAILY_SCOPE_RESULT_ACCEPTANCE_ORDER_INVALID",
  "DAILY_SCOPE_RESULT_BOOK_NOT_CURRENT",
  "DAILY_SCOPE_RESULT_EXECUTION_NOT_CURRENT",
  "DAILY_SCOPE_RESULT_EXPECTED_VERSION_STALE",
  "DAILY_SCOPE_RESULT_INTENTS_INVALID",
  "DAILY_SCOPE_RESULT_LEDGER_RECEIPT_INVALID",
  "DAILY_SCOPE_RESULT_PREPARED_HANDLE_INVALID",
  "DAILY_SCOPE_RESULT_PREPARED_HANDLE_MISSING",
  "DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT",
  "DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT",
  "DAILY_SCOPE_RESULT_RESEARCH_HANDLE_INVALID",
  "DAILY_SCOPE_RESULT_RESEARCH_HANDLE_MISSING",
  "DAILY_SCOPE_RESULT_SESSION_FOREIGN_HANDLE",
  "DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT"
];

const DAILY_SOURCE_GUIDANCE = new Map([
  ...DAILY_RESULT_RECEIPT_CODES.map(code => [code, "本轮研究与账户或委托记录未能一致核对，请先查看研究、订单和系统诊断。已接纳委托的状态以订单列表实际记录为准。"]),
  ["PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT", "本次日线数据的读取范围未能核对，请查看账户、订单和系统诊断。已接纳委托的状态以订单列表实际记录为准。"],
  ["PAPER_DAILY_SCOPE_FINANCIAL_ONLY", "本轮研究提交时需要重新核对服务状态，请查看系统诊断。已接纳委托的状态以订单列表实际记录为准。"],
  ["DAILY_HELD_EXIT_VERSION_BINDING_INVALID", "本次退出委托的规则登记记录未能一致核对，请先核实账户和订单状态，再查看系统诊断。"],
  ["DAILY_HELD_EXIT_VERSION_SELECTION_INVALID", "本次持仓退出所需的证券、日历或获批风险规则未能核对，请先查看账户和订单状态。已接纳委托的状态以订单列表实际记录为准。"],
  ['PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING', '数据来源的研究或模拟用途尚待核实，请补充适用的来源或权限说明；仅重新采集无法解决。'],
  ['PAPER_DAILY_FINANCIAL_USE_EVIDENCE_PENDING', '财务数据的研究用途尚待核实，请补充来源或权限说明；仅重新采集无法解决。'],
  ['DAILY_SCOPE_TRUSTED_CLOCK_NOT_READY', '可信时间尚未就绪，请查看时间服务状态，等待同步恢复。'],
  ['DAILY_SCOPE_COMPLETE_DAY_PENDING', '当前交易日的完整日线尚未就绪，请等待收盘后数据更新并通过完整性检查。'],
  ['DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN', '无法确认该观察日适用的原交易日历；请核对账户已发布的日历版本及其来源，不能自动续期或用最新日历替代。'],
  ['DAILY_SCOPE_ACCOUNT_UNIVERSE_UNKNOWN', '无法确认该观察日适用的原股票范围；请核对账户范围版本和发布记录，不能用当前股票范围替代历史范围。'],
  ['DAILY_SCOPE_ACCOUNT_SCHEDULE_UNKNOWN', '无法核验账户原日线计划版本；请查看账户计划与调度记录，由维护者核对原版本后再判断观察状态。'],
  ['DAILY_SCOPE_ACCOUNT_DAY_UNKNOWN', '观察交易日不在已核实的原交易日历内；请核对观察日期与账户原日历，当前观察不能视为完成。'],
  ['DAILY_SCOPE_ACCOUNT_CHANGED', '读取期间账户账本或调度记录发生变化；请刷新账户状态并核对原记录，不能把旧观察当作当前状态。'],
  ['DAILY_RISK_OBSERVATION_CALENDAR_TAIL_UNKNOWN', '原交易日历未提供判定参考有效期所需的下一交易日；请核对完整日历来源，系统不会自动续期。'],
  ['DAILY_RISK_OBSERVATION_COMPLETE_DAY_UNKNOWN', '可信时间下没有可确认的完整交易日日线；15:35（Asia/Shanghai）只是最早具备读取资格的时点，不保证数据届时到达。请查看对应交易日的来源状态。'],
  ['DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_MISSING', '账户日线观察缺少原始来源证据，尚不能确认观察完成；请查看对应日期的采集记录和资源缺口。'],
  ['DAILY_RISK_OBSERVATION_RAW_BAR_UNAVAILABLE', '账户观察所需的证券日线不可用；请核对对应证券、交易日和数据源状态，缺少数据时估值保持未知。'],
  ['DAILY_OPEN_SOURCE_EVIDENCE_MISSING', '已承诺委托的目标日开盘证据尚未取得，成交未确认；15:35（Asia/Shanghai）只是最早具备读取资格的时点，不保证数据届时到达。请查看对应交易日的数据源状态与证据缺口。'],
  ['DAILY_OPEN_SOURCE_EVIDENCE_INVALID', '已承诺委托的目标日开盘证据未通过核验，成交尚未确认；请查看委托原始证据并由维护者核对来源记录。'],
  ['PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY', '该日线任务的执行服务尚未就绪，请查看系统状态后处理；本任务尚未进入研究或下单。'],
  ['PAPER_DAILY_SCOPE_PUBLICATION_OWNER_REQUIRED', '本次调度修改需要先核实交易日历与股票范围，请查看数据来源状态；修改尚未生效。'],
]);

export function dailySourceGuidance(code) {
  if (typeof code !== 'string') return null;
  return DAILY_SOURCE_GUIDANCE.get(code) ?? null;
}
