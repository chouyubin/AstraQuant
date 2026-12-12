import { str, type Row } from './api'

export type Props = {
  symbol: string
  date: string
  revision: number
  sandbox: Row
  light: boolean
  onSelect: (symbol: string) => void
}

export const accent = '#0A84FF'
const labels: Record<string, string> = {
  FRESH:'在来源时效内', STALE:'已过期', UNKNOWN:'未知', READY:'可用', EMPTY:'暂无记录',
  FAILED:'读取失败', NO_SYMBOL:'未指定标的', BUSY:'正在使用中', UNAVAILABLE:'暂不可用',
  CURRENT:'已同步', PENDING:'等待同步', TENCENT:'腾讯行情', TENCENT_MINUTE:'腾讯分时',
  PINGAN_AI_SKILL:'平安证券', PINGAN_OFFICIAL_AI_SKILL:'平安证券', PINGAN_SKILL:'平安证券',
  SINA:'新浪财经', EFINANCE:'东方财富', HITHINK_FUYAO:'同花顺', YAHOO_FINANCE:'雅虎财经', TUSHARE_PRO:'Tushare 行情',
  EASTMONEY:'东方财富', AKSHARE:'AKShare', BENCHMARK_DISABLED:'已关闭基准比较',
  INSUFFICIENT_COMMON_DAYS:'与基准重合的交易日不足', INSUFFICIENT_NAV_DAYS:'净值记录不足两天',
  ALL_BENCHMARK_SOURCES_UNAVAILABLE:'指数行情源暂不可用', NO_VALID_BENCHMARK_CLOSES:'没有有效的指数收盘价',
  BUY:'买入', SELL:'卖出', HOLD:'持有', NO_EVENT:'观察期内无事件', RISK_REJECTED:'风控拒绝',
  FILL_CONFIRMED:'成交已确认', caused:'导致', enabled:'促成', prevented:'阻止', no_effect:'未观察到影响'
}
export const labelFor = (v: unknown, fallback = '未知') => labels[str(v)] ?? fallback
export const shanghaiDay = new Intl.DateTimeFormat('sv-SE', {timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit'})
