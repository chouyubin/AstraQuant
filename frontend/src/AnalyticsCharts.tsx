import { useEffect, useMemo, useRef, useState } from 'react'
import * as echarts from 'echarts/core'
import { GraphChart, LineChart } from 'echarts/charts'
import { GridComponent, LegendComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import { errorText, number as num, obj, post, rows, SB, str, useRead, type Row } from './api'
import { accent, labelFor, shanghaiDay, type Props } from './Charts'
import { Notice } from './Notice'

echarts.use([GraphChart, LineChart, GridComponent, LegendComponent, TooltipComponent, CanvasRenderer])

function EPlot({option, light, label, onClick, height = 220}: {option: echarts.EChartsCoreOption, light: boolean,
  label: string, onClick?: (row: Row) => void, height?:number}) {
  const host = useRef<HTMLDivElement>(null)
  const instance=useRef<echarts.ECharts|null>(null)
  const click=useRef(onClick)
  useEffect(()=>{click.current=onClick},[onClick])
  useEffect(() => {
    if (!host.current) return
    const chart = echarts.init(host.current, light ? undefined : 'dark')
    instance.current=chart
    chart.on('click', (event: unknown) => click.current?.(obj(obj(event).data)))
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(host.current)
    return () => { observer.disconnect(); chart.dispose(); instance.current=null }
  }, [light])
  useEffect(()=>{instance.current?.setOption({...option,backgroundColor:'transparent',animation:false})},[option,light])
  return <div role="img" aria-label={label} ref={host} style={{height, minWidth:0}} />
}

export function Analytics({revision, light, date}: Props) {
  const [bench, setBench] = useState('000300.SH'), [data, setData] = useState<Row | null>(null)
  const [error, setError] = useState('')
  useEffect(() => {
    const controller = new AbortController()
    setData(null); setError('')
    async function load() {
      try {
        const r = await post(SB + '/analytics', {benchmark: bench, include_benchmark: true}, controller.signal)
        if (!controller.signal.aborted) setData(r)
      } catch (e) { if (!controller.signal.aborted) setError(errorText(e)) }
    }
    void load()
    return () => controller.abort()
  }, [bench, revision])
  const curve = rows(data?.curve)
  const metrics = obj(data?.metrics)
  const attribution = obj(data?.drawdown_attribution)
  const segments = rows(attribution.eod_segments)
  const explanations: Record<string, string> = {
    max_drawdown:'从净值高点到随后低点，账户曾经出现的最大跌幅。',
    sharpe:'每承担一份收益波动所获得的超额收益。计算需要足够的净值记录。'
  }
  const defs: [string, string, boolean][] = [['累计收益','cumulative_return',true], ['年化收益','cagr',true],
    ['最大回撤','max_drawdown',true], ['夏普比率','sharpe',false], ['胜率','win_rate',true]]
  const option = {
    color: [accent, '#d09e4b', '#a37bd7'],
    grid:[{left:55, right:12, top:48, height:100}, {left:55, right:12, top:180, bottom:30}],
    legend:{data:['净值','基准','水下回撤']}, tooltip:{trigger:'axis', renderMode:'richText'},
    axisPointer:{link:[{xAxisIndex:'all'}]},
    xAxis:[0,1].map(i => ({type:'category', gridIndex:i, data:curve.map(r => r.day), axisLabel:{show: i === 1}})),
    yAxis:[{type:'value', scale:true, gridIndex:0}, {type:'value', gridIndex:1, max:0, axisLabel:{formatter:'{value}%'}}],
    series:[['净值','nav'], ['基准','benchmark_nav'], ['水下回撤','drawdown']].map(([name,key]) => {
      const water = key === 'drawdown'
      return {name, type:'line', showSymbol: curve.length < 3, connectNulls:false,
        xAxisIndex:water ? 1 : 0, yAxisIndex:water ? 1 : 0, areaStyle:water ? {opacity:0.25} : undefined,
        data:curve.map(r => { const value = num(r[key]); return water && value !== null ? -100 * value : value })}
    })
  }
  const chosen = curve.find(r => r.day === date)
  return <div><label>市场基准　<select value={bench} onChange={e => setBench(e.target.value)}>
    <option value="000300.SH">沪深 300</option><option value="000905.SH">中证 500</option><option value="399006.SZ">创业板指</option>
    </select></label>
    {error && <Notice message="绩效数据读取失败" detail={error}/>}{!error && !data && <p>正在读取绩效…</p>}{!error && data && <>
      <dl className="chart-metrics">{defs.map(([label,key,pct]) => {
        const v = num(metrics[key])
        let display='—'
        if(v!==null)display=pct?(100*v).toFixed(2)+'%':v.toFixed(2)
        return <div key={key}><dt title={explanations[key]} tabIndex={explanations[key] ? 0 : undefined}>{label}</dt><dd>{display}</dd></div>
      })}</dl>
      {curve.length ? <EPlot light={light} label="模拟账户净值、指数基准及水下回撤" height={285} option={option}/> : <p>尚无净值记录</p>}
      {date && <p>{date}　净值 {str(chosen?.nav, '无记录')}</p>}
      <small>{data.benchmark_unavailable ? '基准不可用 · ' + labelFor(data.benchmark_unavailable_reason, str(data.benchmark_unavailable_reason,'原因未知')) : '基准来源 · ' + labelFor(data.benchmark_source,str(data.benchmark_source,'未知'))}</small>
      <details><summary>最大回撤分解{segments.length > 0 && ' · ' + segments.length + ' 段'}</summary>
        {segments.length ? <><p>{str(attribution.start, '日期未知')} 至 {str(attribution.trough, '日期未知')}</p>
          {segments.map(s => <section key={str(s.day) + str(s.segment_id)}><h4>{str(s.day)} · {num(s.drawdown_pct) === null ? '回撤未知' : '回撤 ' + s.drawdown_pct + '%'}</h4>
            <small>{str(s.status,'待核对')} · 分段 {str(s.segment_id)}</small>
            <dl>{[['权益变动','equity_change'], ['已实现损益','realized_pnl'], ['浮动损益变化','unrealized_change'],
              ['公司行为损益','corporate_pnl'], ['净现金流','net_cash_flow'], ['已含费用','fees_included'], ['未解释差额','unexplained']].map(([name,k]) =>
                <div key={k}><dt>{name}</dt><dd>{num(s[k]) === null ? '—' : str(s[k]) + ' 元'}</dd></div>)}</dl>
            {rows(s.contributions).map(f => <p key={str(f.fill_id)}>{str(f.symbol)} · 成交 {str(f.fill_id)} · 损益 {str(f.realized_pnl,'未知')}</p>)}
          </section>)}</> : <p>尚无可归因的盘后分段记录</p>}
      </details>
    </>}
  </div>
}

function symbolOf(id: unknown) {
  const raw = str(id, '')
  return raw.replace(/^CN\.(SH|SZ|BJ)\.(\d{6})$/, '$2.$1')
}

export function Memory({symbol, date, revision, light, onSelect}: Props) {
  const {data, error} = useRead(SB + '/memory/workspace', revision)
  const [query, setQuery] = useState('')
  const {edges,option}=useMemo(()=>{
  const graph = obj(data?.causal_graph)
  const edges = rows(graph.edges).filter(e => {
    const raw = str(e.observed_at, '')
    const stamp = Date.parse(raw)
    const day = str(e.trade_day, '') || (Number.isFinite(stamp) ? shanghaiDay.format(stamp) : '')
    return (!symbol || symbolOf(e.instrument_id) === symbol) && (!date || day === date) &&
      [e.decision_ref, e.outcome_ref, e.evidence_ref, labelFor(e.decision_action), labelFor(e.relation), labelFor(e.outcome_type), symbolOf(e.instrument_id)]
        .some(field => str(field, '').toLowerCase().includes(query.trim().toLowerCase()))
  })
  const ids = new Set(edges.flatMap(e => [e.source,e.target]))
  const nodes = rows(graph.nodes).filter(n => ids.has(n.id))
  const option = {
    tooltip:{renderMode:'richText'}, series:[{type:'graph', layout:'force', roam:true,
      force:{repulsion:170,edgeLength:70}, edgeSymbol:['none','arrow'], edgeSymbolSize:7,
      label:{show:true, position:'bottom', formatter:'{b}'},
      data:nodes.map(n => ({id:n.id, name:(n.type === 'decision' ? '决策' : '结果') + ' · ' + symbolOf(n.instrument_id),
        symbolCode:symbolOf(n.instrument_id), symbolSize:18, itemStyle:{color:n.type === 'decision' ? accent : '#b98b54'}})),
      links:edges.map(e => ({source:e.source,target:e.target,name:labelFor(e.relation),symbolCode:symbolOf(e.instrument_id)}))
    }]
  }
  return {edges,option}
  },[data,symbol,date,query])
  return <div><input aria-label="检索教训" placeholder="检索教训、决策或证据" value={query} onChange={e => setQuery(e.target.value)}/>
    {error && <Notice message="因果记忆读取失败" detail={error}/>}{!error && !data && <p>正在读取记忆…</p>}{!error && data && <>
      <p><small>{symbol || '全部标的'} · {date || '全部日期'} · 召回{labelFor(data.recall_status)} · 索引{labelFor(data.causal_index_status)}</small></p>
      {edges.length ? <><EPlot light={light} label="决策与结果因果图" option={option} onClick={r => {if (r.symbolCode) onSelect(str(r.symbolCode))}}/>
        <h4>教训与证据</h4>{edges.map(e => <details key={str(e.edge_id)}><summary>{symbolOf(e.instrument_id)} · {labelFor(e.decision_action, '决策')} → {labelFor(e.outcome_type, '已记录结果')}</summary>
          <p>{labelFor(e.relation)} · 权重 {str(e.weight)} · {str(e.observed_at)}</p>
          <p>决策 {str(e.decision_ref)}　结果 {str(e.outcome_ref)}　证据 {str(e.evidence_ref)}</p>
          <button onClick={() => onSelect(symbolOf(e.instrument_id))}>查看标的</button>
        </details>)}</> : <p>{['READY','EMPTY'].includes(str(data.recall_status)) ? '当前筛选条件下暂无因果记录' : '因果记忆尚不可用'}</p>}
      <small>工作区提供决策与结果的证据关联，独立教训正文尚未提供。</small>
    </>}
  </div>
}
