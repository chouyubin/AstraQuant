import { canonicalPaperInstrumentId } from './ledger.js';

const ENDPOINT = '/api/workbench/research_observation_only';
export const PAPER_RESEARCH_STRATEGIES = new Map([
  ['market-observation', '行情研究（仅观察）'],
  ['announcement-observation', '正式公告研究（仅观察）'],
]);

const STATES = {NOT_READY:'未就绪', PARTIAL:'部分完成', COMPLETED:'已完成'};
const COVERAGE = {AVAILABLE:'已获准作为模型输入', NOT_PROVIDED:'未提供', NOT_QUALIFIED:'未获准作为模型输入', UNAVAILABLE:'不可用'};

const text = value => typeof value === 'string' && value.trim() ? value : '';
const rows = value => Array.isArray(value) ? value.filter(row => row && typeof row === 'object') : [];
const list = value => Array.isArray(value) ? value.map(text).filter(Boolean) : [];

export function paperStrategyObservation(mode, accountId, digest, instrument, planState, ready) {
  if (!PAPER_RESEARCH_STRATEGIES.has(mode)) return {hint:'请选择观察策略。'};
  const marketOnly = mode === 'market-observation';
  if (!ready || !accountId || !digest || digest === 'unconfigured') {
    return {hint:'请先保存账户配置并完成账户准备。'};
  }
  if (planState !== 'PAUSED' && (marketOnly || planState !== 'STOPPED')) {
    return {hint:'请先暂停模拟运行，再提交观察研究。'};
  }
  if (marketOnly && !instrument) return {hint:'请在 K 线选择正式股票池中的标的。'};
  return {
    endpoint: ENDPOINT,
    body: {
      account_id:accountId,
      configuration_digest:digest,
      ...(marketOnly ? {instrument_id:instrument, market_only:true} : {}),
    },
    target: marketOnly ? instrument : '正式股票池',
    hint: '研究 ' + (marketOnly ? instrument : '正式股票池') + ' · 仅观察',
  };
}

export function paperStrategyReceipt(mode, body, report, roleLabels) {
  const label = PAPER_RESEARCH_STRATEGIES.get(mode);
  const marketOnly = mode === 'market-observation';
  if (report?.schema !== 'AQN-DAILY-RESEARCH-OBSERVATION/1'
      || report.account_id !== body.account_id || report.configuration_digest !== body.configuration_digest
      || !Array.isArray(report.symbols) || !report.symbols.length
      || (marketOnly && (report.symbols.length !== 1
        || canonicalPaperInstrumentId(report.symbols[0]) !== canonicalPaperInstrumentId(body.instrument_id)))
      || !Object.hasOwn(STATES, report.state) || report.trade_eligible !== false || report.orders_created !== 0
      || !Array.isArray(report.role_views)
      || (marketOnly && (report.strategy_version !== 'market-only@1'
        || report.announcement_policy !== 'NOT_CONSUMED' || report.announcement_influence !== false))
      || (!marketOnly && report.strategy_version === 'market-only@1')) {
    return {status:label + ' · 回执无法核对（PAPER_RESEARCH_OBSERVATION_REPORT_INVALID）', answer:''};
  }

  const archive = report.archived_market_snapshot;
  const archiveCutoff = text(archive?.knowledge_cutoff).slice(0, 10);
  const referenceDate = /^\d{4}-\d{2}-\d{2}$/.test(archiveCutoff) ? archiveCutoff : '日期未提供';
  const coverage = rows(report.source_summary?.entries).filter(row => row.kind === 'NEWS_ANNOUNCEMENT');
  const roleViews = rows(report.role_views).map(row => [
    (roleLabels.get(row.role_id) || text(row.role_id) || '未知角色') + ' · ' + (text(row.status) || '状态未提供'),
    text(row.analysis?.summary), text(row.error_code), text(row.record_id),
    ...list(row.analysis?.concerns), ...list(row.analysis?.evidence_refs),
  ].filter(Boolean).join(' · '));
  const decisions = rows(report.decisions).map(row => [
    '研究决策', text(row.instrument), text(row.direction), text(row.rationale),
    ...list(row.missing_inputs),
  ].filter(Boolean).join(' · '));
  const announcementInfluence = report.announcement_influence === true ? '公告参与决策'
    : report.announcement_influence === false ? '公告未参与决策' : '公告是否影响本次决策未核实';
  return {
    status: label + ' · ' + (marketOnly ? body.instrument_id : '正式股票池') + ' · ' + STATES[report.state] + '（' + report.state + '）',
    answer: [
      (text(report.reason_code) || text(report.error_code)) && '原因：' + (text(report.reason_code) || report.error_code),
      !marketOnly && '股票池：' + list(report.symbols).join('、'),
      '策略版本：' + (text(report.strategy_version) || '回执未提供'),
      '公告规则：' + (text(report.announcement_policy) || '回执未提供'),
      announcementInfluence,
      ...(!marketOnly ? [
        '正式公告覆盖：' + (coverage.length ? coverage.map(row => [
          text(row.instrument_id), Object.hasOwn(COVERAGE, row.status) ? COVERAGE[row.status] : text(row.status),
          ...list(row.limitations),
        ].filter(Boolean).join(' · ')).join(' / ') : '回执未提供覆盖记录'),
      ] : []),
      text(report.market_input_day) && '本轮行情日期：' + report.market_input_day,
      text(report.knowledge_cutoff) && '本轮资料截止：' + report.knowledge_cutoff,
      archive && '历史快照仅供参考 · 归档资料截止日期：' + referenceDate
        + (text(archive.required_market_input_day) ? ' · 本轮所需行情日期：' + archive.required_market_input_day : ''),
      ...roleViews, ...decisions,
      '仅观察 · 模拟委托 0',
    ].filter(Boolean).join('\n'),
  };
}
