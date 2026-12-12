import { useEffect, useRef, useState } from 'react'
import { errorText, get, obj, post, rows, SB, str, useRead, type Row } from './api'
import { Notice } from './Notice'

const presetPath = SB + '/strategies/presets'
const numericRules: Record<string, string> = {
  min_volume_ratio: '最低量比', max_volume_ratio: '最高量比', pe_max: '市盈率上限',
  rsi_min: 'RSI 下限', rsi_max: 'RSI 上限', distance_to_60d_high_min_pct: '距 60 日高点下限 (%)',
  distance_to_60d_high_max_pct: '距 60 日高点上限 (%)',
}
const booleanRules: Record<string, string> = {
  exclude_st: '排除风险警示股', ma20_gt_ma60: 'MA20 > MA60', positive_ma20_slope: 'MA20 斜率为正',
  ma5_gt_ma10_gt_ma20: '均线多头排列', positive_main_net_inflow: '主力资金净流入', strong_sector: '强势板块',
  positive_growth: '业绩正增长', positive_pe: '市盈率为正', no_risk_flags: '无财务或公告风险标记',
  above_ma20_or_golden_cross: '站上 MA20 或均线金叉',
}
const ruleLabels = { ...numericRules, ...booleanRules }
export function PresetManager() {
  const [config, setConfig] = useState<Row | null>(null)
  const [selected, setSelected] = useState<string[]>([])
  const [busy, setBusy] = useState(false)
  const [status, setStatus] = useState('')
  function display(data: Row) {
    if (!Array.isArray(data.presets) || !Array.isArray(data.active_preset_ids)) throw new Error('策略配置未读回')
    setConfig(data)
    setSelected(data.active_preset_ids as string[])
  }
  useEffect(() => {
    const abort = new AbortController()
    void get(presetPath, abort.signal).then(data => { if (!abort.signal.aborted) display(data) })
      .catch(reason => { if (!abort.signal.aborted) setStatus(errorText(reason)) })
    return () => abort.abort()
  }, [])
  async function save(body: Row, form?: HTMLFormElement) {
    setBusy(true)
    try {
      const data = await post(presetPath, body)
      if (body.action === 'delete' && data.deleted !== true) throw new Error('删除策略回执未确认')
      if (body.action === 'save' && obj(data.preset).preset_id !== obj(body.preset).preset_id) throw new Error('保存策略回执未确认')
      if (body.action === 'activate' && (!Array.isArray(data.active_preset_ids) || data.active_preset_ids.length !== selected.length ||
        !data.active_preset_ids.every(id => selected.includes(id)))) throw new Error('启用组合读回不一致')
      display(data)
      form?.reset()
      setStatus('策略配置已读回')
    } catch (reason) { setStatus(errorText(reason)) } finally { setBusy(false) }
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>策略组合</h2></div><div className="v3-panel-body">
    <fieldset disabled={!config || busy}><div className="v3-preset-grid">{rows(config?.presets).map(row => {
      const id = str(row.preset_id)
      return <article className="v3-preset" key={id}><label className="v3-check"><input type="checkbox" checked={selected.includes(id)}
        onChange={e => setSelected(e.target.checked ? [...selected, id] : selected.filter(key => key !== id))} />{str(row.name)}</label>
        <small>{row.builtin ? '内置' : '自定义'}</small><p>{str(row.operation || row.prompt)}</p>
        {id === 'holding_radar' ? <p>MA5 / MA20 位置、MA20 斜率、距 60 日高点及操作点位</p> :
          Object.entries(obj(row.rules)).map(([rule, value]) => <span className="v3-tag" key={rule}>{ruleLabels[rule] || rule}{value !== true && ' · ' + JSON.stringify(value)}</span>)}
        {row.builtin === false && <button onClick={() => { if (window.confirm('删除此自定义策略？')) void save({action:'delete', preset_id:id}) }}>删除</button>}
      </article>
    })}</div><button onClick={() => void save({action:'activate', active_preset_ids:selected})}>保存启用组合</button></fieldset>
    <h3>新建自定义策略</h3><form onSubmit={event => {
      event.preventDefault()
      const form = event.currentTarget
      const data = new FormData(form)
      const rules: Row = {}
      for (const key of Object.keys(numericRules)) if (data.get(key)) rules[key] = Number(data.get(key))
      for (const key of Object.keys(booleanRules)) if (data.has(key)) rules[key] = true
      const prompt = String(data.get('prompt')).trim()
      if (prompt && Object.keys(rules).length) { setStatus('请选择自然语言或结构化条件之一'); return }
      void save({action:'save', preset:{preset_id:String(data.get('id')).trim(), name:String(data.get('name')).trim(), ...(prompt ? {prompt} : {rules})}}, form)
    }}><fieldset disabled={busy}><label>策略代号<input name="id" required maxLength={64} /></label><label>策略名称<input name="name" required maxLength={64} /></label>
      <label>自然语言条件<textarea name="prompt" rows={2} /></label><details><summary>使用结构化条件</summary>
        <div className="v3-grid v3-two">{Object.entries(numericRules).map(([id, label]) => <label key={id}>{label}<input type="number" step="any" name={id} /></label>)}
        {Object.entries(booleanRules).map(([id,label]) => <label key={id} className="v3-check"><input type="checkbox" name={id} />{label}</label>)}</div></details>
      <button>保存自定义策略</button></fieldset></form><p role="status">{status}</p></div></section>
}

const schedules = SB + '/scheduled-tasks'
const alerts = SB + '/intraday-alerts'
const dispatch = SB + '/dispatch-tasks'
const roleNames: Record<string,string> = {assistant:'投研总助', watcher:'盘中盯盘员', researcher:'深度研究员', reviewer:'盘后复盘员'}
const stageNames: Record<string,string> = {evidence_service:'程序证据', market_analyst:'行情分析', fundamental_analyst:'基本面', news_announcement_analyst:'新闻公告', counter_reviewer:'反证评审', synthesizer:'组合裁决'}
const labels: Record<string,string> = {
  ACTIVE:'启用', PAUSED:'暂停', RUNNING:'运行中', MISSED:'漏跑', FAILED:'失败', COMPLETED:'完成', QUEUED:'排队中', CANCELLED:'已取消',
  PENDING:'等待回执', DELIVERED:'已投递', FALLBACK_SENT:'已补发', UNAVAILABLE:'通道不可用', SUPERSEDED:'已由主推送送达',
  trading_days:'每个交易日', daily:'每日', weekly:'每周', once:'仅一次', intraday_interval:'盘中间隔',
  intraday_pct:'日内涨跌幅', short_window_pct:'短时波动', price_range:'价格区间', stop_take_hit:'止盈止损',
  position:'持仓', pending_order:'挂单', explicit:'手动绑定', watchlist:'自选',
}
const label = (value: unknown, fallback = '未知') => labels[str(value)] || str(value, fallback)

function useCommandList(path: string, state: Row, revision: number) {
  const [data, setData] = useState<Row | null>(null)
  const [error, setError] = useState('')
  useEffect(() => {
    if (!obj(state.local_sandbox).enabled) { setData(null); setError('请先启用本地模拟账户'); return }
    const abort = new AbortController()
    void post(path, {action:'list'}, abort.signal).then(result => {
      if (!abort.signal.aborted) { setData(result); setError('') }
    }).catch(reason => { if (!abort.signal.aborted) { setError(errorText(reason)); setData(null) } })
    return () => abort.abort()
  }, [path, state, revision])
  return {data, error}
}

function TaskList({state}: {state: Row}) {
  const [revision, setRevision] = useState(0)
  const list = useCommandList(schedules, state, revision)
  const [history, setHistory] = useState('')
  const runs = useRead(history ? schedules + '/runs?task_id=' + encodeURIComponent(history) : null, revision)
  const [busy, setBusy] = useState(false)
  const [notice, setNotice] = useState('')
  const emergency = (obj(state.scheduler).emergency_stop ?? null) !== null
  async function command(action: string, row: Row) {
    if (action === 'delete' && !window.confirm('删除此定时任务？')) return
    if (action === 'run_now' && row.execution_tier !== 'research_only' && !window.confirm('此任务已有模拟执行配置，仍要运行吗？')) return
    setBusy(true)
    try {
      const result = await post(schedules, {action,task_id:row.task_id})
      if (result.kind !== 'SCHEDULED_TASK' || result.action !== action || result.ok !== true || obj(result.task).task_id !== row.task_id)
        throw new Error(str(result.summary, '定时任务回执未确认'))
      setNotice(str(result.summary))
      if (action === 'delete' && history === row.task_id) setHistory('')
    } catch (reason) { setNotice(errorText(reason)) } finally { setBusy(false); setRevision(value => value + 1) }
  }
  const health = obj(list.data?.channel_health)
  let channel='通道状态未读取'
  if(health.weixin_bound===false)channel='微信未绑定'
  if(health.weixin_bound===true)channel='微信已绑定，通道未就绪'
  if(health.weixin_ready===true)channel='微信直连已就绪'
  return <section className="v3-panel"><div className="v3-panel-head"><h2>定时任务</h2></div><div className="v3-panel-body">
    <p>{channel}</p>
    <p role="status">{list.error || notice}</p>{Array.isArray(list.data?.tasks) ? rows(list.data.tasks).length === 0 && <p>暂无定时任务</p> : <p>定时任务未读取</p>}
    {rows(list.data?.tasks).map(row => {
      const id = str(row.task_id), latest = obj(row.latest_run)
      return <article className="v3-subcard" key={id}><h3>{str(row.name)} · {label(row.status)}</h3>
        <p>{label(row.schedule_kind)} {str(row.run_time || row.run_date)} · {roleNames[str(row.role_key)] || str(row.role_key)}</p>
        <p>下次运行 · {row.status === 'PAUSED' ? '已暂停' : str(row.next_run_at, '尚未安排')}</p>
        <p>最近投递 · {label(latest.delivery_status, '暂无回执')} · 15 分钟备用检查 {str(latest.fallback_check_at || row.expected_fallback_check_at, '尚未安排')} · {label(latest.fallback_delivery_status, str(latest.fallback_error, '暂无补发回执'))}</p>
        <details><summary>推送内容预览（消息一 / 消息二与绑定标的）</summary>
          {rows(row.bound_symbols).map(item => <p key={str(item.symbol)}>{str(item.name)} {str(item.symbol)} · {label(item.source)}</p>)}
          {rows(row.preview_sections).map(item => <p key={str(item.title)}><strong>{str(item.title)}</strong> {str(item.summary)}</p>)}
          {row.notify_weixin === true && <p>主推送未确认送达时，在运行时间 15 分钟后检查备用补发。</p>}</details>
        <div className="v3-actions"><button onClick={() => setHistory(history === id ? '' : id)}>运行记录</button>
          <button disabled={busy || emergency} onClick={() => void command('run_now', row)}>立即运行</button>
          <button disabled={busy || (emergency && row.status === 'PAUSED')} onClick={() => void command(row.status === 'PAUSED' ? 'resume' : 'pause', row)}>{row.status === 'PAUSED' ? '恢复' : '暂停'}</button>
          <button disabled={busy} onClick={() => void command('delete', row)}>删除</button></div>
        {history === id && <div><h4>运行记录 · {id}</h4>{runs.error && <p role="alert">{runs.error}</p>}
          {Array.isArray(runs.data?.runs) && !runs.data.runs.length && <p>暂无运行记录</p>}
          {rows(runs.data?.runs).map(run => <p key={str(run.run_id)}>{str(run.executed_at)} · {label(run.status)} · {label(run.delivery_status, '仅桌面')} · 备用检查 {str(run.fallback_check_at, '—')} · {str(run.summary || run.error_code)}</p>)}</div>}
      </article>
    })}</div></section>
}

function Alerts({state}: {state:Row}) {
  const [revision, setRevision] = useState(0)
  const list = useCommandList(alerts, state, revision)
  const [busy,setBusy] = useState(false)
  const [notice,setNotice] = useState('')
  async function command(body:Row, form?:HTMLFormElement) {
    if (body.action === 'delete' && !window.confirm('删除此盘中提醒？')) return
    setBusy(true)
    try {
      const result = await post(alerts, body)
      const id = obj(result.rule).rule_id
      if (result.ok !== true || result.action !== body.action || !id || (body.rule_id && body.rule_id !== id)) throw new Error('盘中提醒回执未确认')
      setNotice(str(result.summary))
      form?.reset()
      setRevision(value => value + 1)
    } catch(reason) { setNotice(errorText(reason)) } finally { setBusy(false) }
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>盘中波动提醒</h2></div><div className="v3-panel-body">
    <form onSubmit={event => { event.preventDefault(); const form = event.currentTarget, fields = new FormData(form)
      void command({action:'create', kind:'intraday_pct', symbol:str(fields.get('symbol')).trim(), pct:Number(fields.get('pct')), notify_desktop:true, notify_weixin:fields.has('notify_weixin')},form)
    }}><fieldset disabled={busy || !obj(state.local_sandbox).enabled}><label>标的（可选）<input name="symbol" placeholder="留空仅监测自选" /></label>
      <label>日内涨跌幅（%）<input type="number" name="pct" min="0.01" max="100" step="0.01" required /></label><label className="v3-check"><input name="notify_weixin" type="checkbox" />微信提醒</label><button>添加波动提醒</button>
    </fieldset></form><p role="status">{list.error || notice}</p>
    {Array.isArray(list.data?.rules) && !list.data.rules.length && <p>暂无盘中提醒</p>}
    {rows(list.data?.rules).map(row => <article key={str(row.rule_id)}><strong>{str(row.name)} · {label(row.status)}</strong>
      <p>{label(row.kind)} · {alertScope(row)} {(row.pct ?? null) !== null && str(row.pct)+'%'} · 最近触发 {str(row.last_trigger_at,'暂无')}</p>
      <button disabled={busy} onClick={() => void command({action:row.status === 'PAUSED' ? 'resume' : 'pause',rule_id:row.rule_id})}>{row.status === 'PAUSED' ? '恢复' : '暂停'}</button>
      <button disabled={busy} onClick={() => void command({action:'delete',rule_id:row.rule_id})}>删除</button></article>)}
    {rows(list.data?.events).length > 0 && <details><summary>近期触发记录</summary>
      {rows(list.data?.events).slice(-10).reverse().map((event,index) => <p key={index}>{str(event.observed_at)} · {str(event.summary)}</p>)}</details>}
  </div></section>
}

function Dispatch({enabled}: {enabled:boolean}) {
  const [revision,setRevision] = useState(0)
  const [items,setItems] = useState<Row[] | null>(null)
  const [notice,setNotice] = useState('')
  const [error,setError] = useState('')
  const [busy,setBusy] = useState(false)
  const writing = useRef(false)
  useEffect(() => {
    const abort = new AbortController()
    let reading = false
    async function readList() {
      if (reading || document.visibilityState === 'hidden') return
      reading = true
      try {
        const data = await get(dispatch + '?limit=20', abort.signal)
        if (!Array.isArray(data.items) || !Array.isArray(data.roles)) throw new Error('派发状态未读取')
        if (!abort.signal.aborted) { setItems(rows(data.items)); setError('') }
      } catch(reason) { if (!abort.signal.aborted) { setItems(null); setError(errorText(reason)) } }
      finally { reading = false }
    }
    void readList()
    const timer = window.setInterval(() => void readList(),4000)
    return () => { abort.abort(); window.clearInterval(timer) }
  }, [revision])
  async function send(body:Row, id?:string, form?:HTMLFormElement) {
    if (writing.current) return
    writing.current = true
    setBusy(true)
    try {
      const result = await post(id ? dispatch + '/' + encodeURIComponent(id) + '/cancel' : dispatch, body)
      const task = obj(result.task)
      if (!task.task_id || (id && (task.task_id !== id || task.status !== 'CANCELLED'))) throw new Error('研究派发回执未确认')
      setNotice(str(task.task_id) + ' · ' + label(task.status)); form?.reset()
      setRevision(value => value+1)
    } catch (reason) { setNotice(errorText(reason)) } finally { writing.current = false; setBusy(false) }
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>研究任务派发</h2></div><div className="v3-panel-body">
    <form onSubmit={e => { e.preventDefault(); const form = e.currentTarget, fields = new FormData(form)
      void send({goal:str(fields.get('goal')).trim(), role_key:fields.get('role'), symbols:str(fields.get('symbols')).trim().split(/[\s,，、]+/).filter(Boolean)}, undefined, form)
    }}><fieldset disabled={!enabled || busy}><label>研究目标<input required name="goal" maxLength={2000}/></label>
      <label>证券代码<input required name="symbols" maxLength={360} placeholder="600000.SH, 000001.SZ"/></label>
      <label>主会话<select name="role" defaultValue="researcher">{Object.entries(roleNames).map(([id,text]) => <option key={id} value={id}>{text}</option>)}</select></label>
      <button>派发研究任务</button></fieldset></form><p role="status">{error || notice}</p>{items?.length === 0 && <p>暂无派发任务</p>}
    {items?.map(row => {
      const traces = rows(row.role_trace)
      return <article className="v3-subcard" key={str(row.task_id)}><strong>{str(row.goal)}</strong><p>{str(row.task_id)} · {label(row.status)} · {roleNames[str(row.role_key)] || str(row.role_key)} · {Array.isArray(row.symbols) && row.symbols.join('、')}</p>
        <div className="v3-pipeline">{Object.entries(stageNames).map(([id,name]) => <div className="v3-stage-node" key={id}>
          <strong>{name}</strong><span>{label(traces.find(r=>r.role_id===id)?.status,'尚无角色回执')}</span></div>)}</div>
        {typeof row.progress === 'number' && <p><progress max={100} value={row.progress}/> {row.progress}%</p>}{(row.error ?? null) !== null && <Notice message="研究任务未能完成" detail={str(row.error)}/>}
        {(row.status === 'RUNNING' || row.status === 'QUEUED') && <button disabled={busy} onClick={() => void send({},str(row.task_id))}>取消派发</button>}</article>
    })}</div></section>
}

export function AutomationControls({state}: {state:Row}) {
  return <><TaskList state={state}/><Alerts state={state}/><Dispatch enabled={obj(state.local_sandbox).enabled === true}/></>
}

function alertScope(row:Row) {
  if (row.target_scope === 'watchlist') return '全部自选'
  if (row.target_scope === 'holdings') return '全部持仓'
  const names = Array.isArray(row.symbols) ? row.symbols.join('、') : ''
  return String(row.symbol || names || '监测范围未知')
}
