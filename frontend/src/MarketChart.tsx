import { useEffect, useMemo, useRef, useState } from 'react'
import { ColorType, createChart, LineStyle, type Time, type UTCTimestamp } from 'lightweight-charts'
import { errorText, get, number as num, obj, rows, SB, str, useRead, type Row } from './api'
import { accent, labelFor, shanghaiDay, type Props } from './Charts'
import { Notice } from './Notice'

export function expiryTime(freshness:Row,received:number,minute:boolean){
  const observed=Date.parse(str(freshness.observed_at))
  const explicit=Date.parse(str(freshness.expires_at || freshness.valid_until))
  const lifetime=num(freshness.max_age_seconds) ?? (minute?300:604800)
  const age=num(freshness.age_seconds) ?? 0
  const bound=Math.min(observed+lifetime*1000,received+(lifetime-age)*1000)
  return Number.isFinite(explicit)?Math.min(bound,explicit):bound
}
const minuteLabel = new Intl.DateTimeFormat('zh-CN', {timeZone: 'Asia/Shanghai', hourCycle: 'h23', hour: '2-digit', minute: '2-digit'})

function makeBars(input: Row[]) {
  const result = input.flatMap(row => {
    const raw = str(row.time, '')
    const stamp = Date.parse(raw)
    const close = num(row.close), open = num(row.open), high = num(row.high), low = num(row.low)
    if (!Number.isFinite(stamp) || close === null || open === null || high === null || low === null ||
        low <= 0 || low > Math.min(open, close) || high < Math.max(open, close)) return []
    const day = shanghaiDay.format(stamp)
    return [{ time: Math.floor(stamp / 1000) as UTCTimestamp, day, open, high, low, close, volume: num(row.volume) }]
  }).sort((a, b) => a.time - b.time)
  return result.filter((row, i) => row.time !== result[i + 1]?.time)
}

export function Market({symbol, date, revision, sandbox, light}: Props) {
  const [minute, setMinute] = useState(false)
  const [ma, setMA] = useState(true), [volume, setVolume] = useState(true)
  const [overlay, setOverlay] = useState(true), [fullError, setFullError] = useState('')
  const outer = useRef<HTMLDivElement>(null), plot = useRef<HTMLDivElement>(null)
  const [fullscreen, setFullscreen] = useState(false)
  useEffect(() => {
    const changed = () => setFullscreen(document.fullscreenElement === outer.current)
    document.addEventListener('fullscreenchange', changed)
    return () => document.removeEventListener('fullscreenchange', changed)
  }, [])
  const interval = minute ? '1m' : '1d'
  const pool = useRead(symbol ? SB + '/data-sources/pool' : null, revision)
  const [snapshot, setSnapshot] = useState<{received:number,pool: Row, symbol: string, interval: string, data: Row | null, issues: string[]}>()
  useEffect(() => {
    const config = pool.data
    if (!symbol || !config) return
    const controller = new AbortController()
    const provider: Record<string, string> = {EASTMONEY:'EFINANCE', AKSHARE:'AKSHARE'}
    if (minute) provider.TENCENT_MINUTE = 'TENCENT_MINUTE'
    else provider.PINGAN_AI_SKILL = 'PINGAN_SKILL'
    const order = Array.isArray(config.source_order) ? config.source_order.filter((k): k is string =>
      typeof k === 'string' && Object.hasOwn(provider, k)) : []
    async function loadBars(config: Row) {
      const issues: string[] = []
      let data: Row | null = null
      for (const key of new Set(order)) {
        if (key === 'PINGAN_AI_SKILL' && obj(config.data_source_status).pingan_verified !== true) {
          issues.push('请在行情来源设置中验证当前平安证券配置，再读取日线')
          continue
        }
        try {
          const candidate = await get('/api/market-data?' + new URLSearchParams({
            symbol, interval, provider_id: provider[key], limit: minute ? '240' : '120'
          }), controller.signal)
          if (controller.signal.aborted) return
          if (candidate.symbol !== symbol || candidate.interval !== interval || !Array.isArray(candidate.bars))
            throw new Error('行情标的、周期或序列不匹配')
          if (!candidate.bars.length) throw new Error('暂无行情记录')
          data = candidate
          break
        } catch (e) {
          if (controller.signal.aborted) return
          issues.push(labelFor(key) + ' · ' + errorText(e))
        }
      }
      if (!order.length) issues.push(minute ? '当前源池没有分时图表源，可在设置中启用腾讯分时、东方财富或 AKShare' : '当前源池没有日线图表源')
      if (!controller.signal.aborted) setSnapshot({received:Date.now(),pool:config, symbol, interval, data, issues})
    }
    void loadBars(config)
    return () => controller.abort()
  }, [pool.data, symbol, interval, minute])
  const current = snapshot && snapshot.pool === pool.data && snapshot.symbol === symbol && snapshot.interval === interval ? snapshot : null
  const data = current?.data, error = pool.error || current?.issues.join(' / ')
  const matched = data?.symbol === symbol && data.interval === interval
  const allBars = useMemo(() => makeBars(rows(matched ? data?.bars : null)), [matched,data])
  const bars = useMemo(() => {
    const day = date || allBars.at(-1)?.day
    return allBars.filter(bar=>minute ? bar.day===day : !day || bar.day<=day)
  }, [allBars, minute, date])
  const cost = num(rows(sandbox.positions).find(r => r.symbol === symbol)?.avg_cost)
  const pendingPrices = rows(sandbox.orders)
    .filter(r => r.symbol === symbol && ['PENDING', 'PARTIAL_FILLED'].includes(str(r.display_state || r.state)))
    .map(r => num(r.limit_price)).filter(p => p !== null && p > 0).join(',')
  useEffect(() => {
    const el = plot.current
    if (!el || !bars.length) return
    const up=light?'#E53935':'#FF453A', down=light?'#00A86B':'#30D158'
    const theme = light ? {text: '#334155', grid: '#dbe3eb'} : {text: '#a4b4c6', grid: '#273342'}
    const chart = createChart(el, {
      width: el.clientWidth, height: el.clientHeight,
      layout: {background: {type: ColorType.Solid, color: 'transparent'}, textColor: theme.text},
      grid: {vertLines: {color: theme.grid}, horzLines: {color: theme.grid}},
      rightPriceScale: {scaleMargins: {top: 0.08, bottom: volume ? 0.28 : 0.1}},
      timeScale: {timeVisible: minute, secondsVisible: false, tickMarkFormatter: (time:Time) => {
        if (typeof time !== 'number') return null
        return minute ? minuteLabel.format(time * 1000) : shanghaiDay.format(time * 1000).slice(5)
      }},
      localization: {locale: 'zh-CN', timeFormatter: (time:Time) => {
        if(typeof time !== 'number')return String(time)
        return shanghaiDay.format(time*1000)+(minute?' '+minuteLabel.format(time*1000):'')
      }}
    })
    const price = minute ? chart.addLineSeries({color: accent, lineWidth: 2}) :
      chart.addCandlestickSeries({upColor: up, downColor: down, borderVisible: false, wickUpColor: up, wickDownColor: down})
    price.setData(bars.map(b => ({...b, value: b.close})))
    if (minute && bars.every(b => b.volume !== null && b.volume >= 0)) {
      let totalVolume = 0, weightedClose = 0
      const average = chart.addLineSeries({title:'量加权分钟收盘价', color:'#c89a54', lineWidth:1, priceLineVisible:false})
      average.setData(bars.flatMap(b => {
        const v = b.volume ?? 0
        totalVolume += v
        weightedClose += b.close * v
        return totalVolume ? [{time:b.time, value:weightedClose / totalVolume}] : []
      }))
    }
    if (ma && !minute) [5, 10, 20].forEach((period, i) => {
      const series = chart.addLineSeries({title: 'MA' + period, lineWidth: 1, priceLineVisible: false,
        lastValueVisible: false, color: ['#e9af50', '#a88ae4', accent][i]})
      series.setData(bars.slice(period - 1).map((bar, index) => ({
        time: bar.time, value: bars.slice(index, index + period).reduce((sum, b) => sum + b.close, 0) / period
      })))
    })
    if (volume) {
      const hist = chart.addHistogramSeries({priceScaleId: 'volume', priceFormat: {type: 'volume'},
        lastValueVisible: false, priceLineVisible: false})
      hist.priceScale().applyOptions({scaleMargins: {top: 0.82, bottom: 0}})
      hist.setData(bars.flatMap(b => b.volume === null || b.volume < 0 ? [] :
        [{time: b.time, value: b.volume, color: b.close >= b.open ? up : down}]))
    }
    if (overlay) {
      const line = (v: unknown, title: string, color: string) => {
        const value = num(v)
        if (value !== null && value > 0) price.createPriceLine({price: value, title, color,
          lineStyle: LineStyle.Dashed, lineWidth: 1, axisLabelVisible: true})
      }
      line(cost, '当前持仓成本', '#c89842')
      if (pendingPrices) pendingPrices.split(',').forEach(price => line(price, '当前模拟挂单', '#9e83cf'))
    }
    chart.timeScale().fitContent()
    const observer = new ResizeObserver(() => { if (el.clientWidth && el.clientHeight) chart.resize(el.clientWidth, el.clientHeight) })
    observer.observe(el)
    return () => { observer.disconnect(); chart.remove() }
  }, [bars, light, ma, volume, overlay, minute, cost, pendingPrices])
  const source = obj(data?.data), last = bars.at(-1)
  const freshness = obj(data?.freshness)
  const observation = Date.parse(str(freshness.observed_at))
  const expires=expiryTime(freshness,snapshot?.received ?? 0,minute)
  const [,tick]=useState(0)
  useEffect(()=>{
    if(!Number.isFinite(expires))return
    let timer:number
    function check(){
      const left=expires-Date.now()
      if(left<=0)tick(value=>value+1)
      else timer=window.setTimeout(check,Math.min(left,2147483647))
    }
    check()
    return ()=>window.clearTimeout(timer)
  },[expires])
  const sourceLabel = str(source.upstream || source.provider, '来源未知')
  const sourceName = labelFor(sourceLabel, /[\u3400-\u9fff]/.test(sourceLabel) ? sourceLabel : '行情来源见诊断')
  let ageLabel = '时效未知'
  if (last && last.time !== allBars.at(-1)?.time) {
    ageLabel = '历史切片'
  } else if (last && Number.isFinite(observation)) {
    const sameBar = minute ? Math.floor(observation / 1000) === last.time : shanghaiDay.format(observation) === last.day
    ageLabel = sameBar ? labelFor(freshness.freshness_status, '时效未知') : '历史切片'
    if(sameBar && freshness.freshness_status==='FRESH' && !(Date.now()<expires))ageLabel='行情待核验'
  }
  let emptyLabel='所选期间没有有效行情'
  if(!matched)emptyLabel='行情标的或周期不匹配'
  if(!data)emptyLabel='正在读取行情…'
  if(!symbol)emptyLabel='请选择标的'
  async function toggleFull() {
    try {
      if (document.fullscreenElement === outer.current) await document.exitFullscreen()
      else await outer.current?.requestFullscreen()
      setFullError('')
    } catch (e) { setFullError(errorText(e)) }
  }
  return <div ref={outer} className="market-widget" style={{background: light ? '#fff' : '#1C1C1E', padding: 8}}>
    <div className="chart-toolbar"><button aria-pressed={minute} onClick={() => setMinute(true)}>分时</button>
      <button aria-pressed={!minute} onClick={() => setMinute(false)}>日 K</button>
      {!minute && <button aria-pressed={ma} onClick={() => setMA(!ma)}>MA5/10/20</button>}
      <button aria-pressed={volume} onClick={() => setVolume(!volume)}>成交量</button>
      <button aria-pressed={overlay} onClick={() => setOverlay(!overlay)}>挂单 / 成本</button>
      <button onClick={toggleFull}>{fullscreen ? '退出全屏' : '全屏'}</button></div>
    {fullError && <Notice message="无法切换全屏显示" detail={fullError}/>}
    {error && <Notice message={data ? '已切换到下一行情源' : '所选行情来源暂不可用'} detail={error}/>}
    {last ? <><strong>{symbol}　{last.close.toFixed(2)}</strong>
      <div ref={plot} role="img" aria-label={symbol + (minute ? ' 分时走势' : ' 日 K 走势')} style={{height:fullscreen ? 'calc(100vh - 120px)' : 'clamp(190px, 30vh, 440px)', minWidth:0}} />
      <small>{sourceName} · {last.day}{minute && ' ' + minuteLabel.format(last.time * 1000)} · {ageLabel}</small>
      {sourceName==='行情来源见诊断' && <details><summary>查看行情来源</summary>{sourceLabel}</details>}
    </> : !error && <p role="status">{emptyLabel}</p>}
  </div>
}

