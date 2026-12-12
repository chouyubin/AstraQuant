import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { enableSandbox, get, obj, post, rows, SB, str, useRead, type Row } from './api'
import { AutomationControls, PresetManager } from './PanelControls'

type Panel = 'strategies' | 'automation' | 'settings' | 'weixin' | 'portfolio'
type Props = {
  panel: Panel
  orderDraft?: {symbol:string; side:'BUY'|'SELL'} | null
  state: Row
  routing: Row
  onSelect: (symbol: string) => void
  refreshAccount: () => Promise<Row>
  refreshHeader: () => Promise<Row>
  refreshWeixin: () => void
  saveRouting: (patch: Row) => Promise<Row>
}
type Listener = (value: Row) => void
const mountNames = {
  settings: 'mountSettings', weixin: 'mountSettings', portfolio: 'mountPortfolio',
}
const message = (error: unknown) => error instanceof Error ? error.message : String(error)

function NativePanel(props: Props & { panel: keyof typeof mountNames }) {
  const host = useRef<HTMLDivElement>(null)
  const latest = useRef(props)
  const stateListener = useRef<Listener | null>(null)
  const routingListener = useRef<Listener | null>(null)
  const [error, setError] = useState('')
  const [mcpHost, setMcpHost] = useState<HTMLDivElement | null>(null)
  const { panel } = props
  useLayoutEffect(() => {
    const previous = latest.current
    latest.current = props
    if (props.state !== previous.state) stateListener.current?.(props.state)
    if (props.routing !== previous.routing && JSON.stringify(props.routing) !== JSON.stringify(previous.routing)) {
      routingListener.current?.(props.routing)
    }
  }, [props])

  useEffect(() => {
    const container = host.current!
    const view = document.createElement('div')
    container.replaceChildren(view)
    let disposed = false
    let cleanup: (() => void) | undefined
    setError('')
    setMcpHost(null)
    const url = '/js/v3/view_' + (panel === 'weixin' ? 'settings' : panel) + '.js'
    void import(/* @vite-ignore */ url).then(module => {
      if (disposed) return
      cleanup = module[mountNames[panel]](view, {
        get state() { return latest.current.state },
        refreshWeixin: () => latest.current.refreshWeixin(),
        get routing() { return latest.current.routing },
        refreshAccount: () => latest.current.refreshAccount(),
        refreshHeader: () => latest.current.refreshHeader(),
        saveRouting: (patch: Row) => latest.current.saveRouting(patch),
        openSymbol: (symbol: string) => latest.current.onSelect(symbol),
        subscribeState(listener: Listener) {
          stateListener.current = listener
          listener(latest.current.state)
        },
        subscribeRouting(listener: Listener) {
          routingListener.current = listener
          listener(latest.current.routing)
          return () => { routingListener.current = null }
        },
        async controlSandbox(operation: string) {
          if (operation !== 'enable') throw new Error('当前无法启用模拟账户')
          return enableSandbox(latest.current.state,latest.current.refreshAccount)
        },
      })
      if (panel === 'portfolio' && latest.current.orderDraft) {
        const draft = latest.current.orderDraft
        const button = Array.from(view.querySelectorAll<HTMLButtonElement>('button[data-prefill]'))
          .find(node => node.dataset.prefill === draft.symbol && node.dataset.side === draft.side)
        button?.click()
        if (!button) setError('持仓已变化，请核对当前记录后预填委托。')
      }
      if (panel === 'weixin') view.querySelector<HTMLButtonElement>('[data-settings-tab="weixin"]')?.click()
      if (panel === 'settings' || panel === 'weixin') {
        const tab = document.createElement('button')
        tab.type = 'button'
        tab.dataset.settingsTab = 'mcp'
        tab.textContent = '只读 MCP'
        tab.setAttribute('aria-pressed', 'false')
        const tabs = view.querySelector('.v3-subtabs')
        if (!tabs) throw new Error('设置分组未读取')
        tabs.append(tab)
        const target = document.createElement('div')
        target.dataset.settingsPanel = 'mcp'
        target.hidden = true
        view.append(target)
        setMcpHost(target)
        if (panel === 'settings' && window.location.hash === '#/settings/mcp') tab.click()
      }
    }).catch(reason => { if (!disposed) setError(message(reason)) })
    return () => {
      disposed = true
      cleanup?.()
      stateListener.current = null
      routingListener.current = null
      view.remove()
    }
  }, [panel])
  return <>{error && <p role="alert">{error}</p>}<div ref={host} />{mcpHost && createPortal(<McpPresets />, mcpHost)}</>
}

function archiveLabel(archive:Row){
  if(archive.result_stale===true)return '源码已修改，历史结果已过时。请重新预览当前版本。'
  if(archive.result_stale!==false)return '归档结果状态未知'
  if((archive.recent_result ?? null)===null)return '当前源码版本尚无归档结果'
  return '当前已保存版本的最近归档结果 · '+JSON.stringify(archive.recent_result)
}
function FactorEditor() {
  const [revision, setRevision] = useState(0)
  const directory = useRead(SB + '/factors', revision)
  const factorFiles = rows(directory.data?.items)
  const [name, setName] = useState('')
  const [code, setCode] = useState('')
  const [savedCode,setSavedCode]=useState('')
  const [context, setContext] = useState('{}')
  const [version, setVersion] = useState<string | null>(null)
  const [preview, setPreview] = useState('')
  const [archive, setArchive] = useState<Row | null>(null)
  const [status, setStatus] = useState('')
  const [busy, setBusy] = useState(false)
  const path = SB + '/factors/' + encodeURIComponent(name.trim())
  function selectName(value: string) {
    setName(value)
    setVersion(null)
    setPreview('')
    setArchive(null)
    setStatus('')
  }
  async function execute(operation: 'read' | 'preview' | 'save') {
    if(operation==='read' && (code!==savedCode || (!!code && version===null)) && !window.confirm('读取将覆盖未保存的因子草稿，继续？')) return
    setBusy(true)
    setStatus('')
    setPreview('')
    try {
      if (operation === 'read') {
        const data = await get(path)
        if (data.factor_name !== name.trim() || typeof data.code !== 'string' || typeof data.version !== 'string') throw new Error('因子读取回执缺失')
        setCode(data.code)
        setSavedCode(data.code)
        setVersion(data.version)
        setArchive(data)
        setStatus('已读取当前版本')
      } else if (operation === 'preview') {
        const data = await post(path + '/preview', { code, data_context: JSON.parse(context) })
        if (data.ok !== true) throw new Error(str(data.error, str(data.status)))
        setPreview(JSON.stringify(data.result, null, 2))
        setStatus('预览完成')
      } else {
        const data = await post(path + '/save', { code, expected_version: version })
        if (data.ok !== true || data.factor_name !== name.trim() || typeof data.version !== 'string') throw new Error('因子保存回执缺失')
        setVersion(data.version)
        setArchive(null)
        setStatus('已保存当前版本')
        setSavedCode(code)
        setRevision(value => value + 1)
        try {
          const saved = await get(path)
          if (saved.version !== data.version) throw new Error('版本已变化，请重新读取')
          setArchive(saved)
        } catch (reason) { setStatus('已保存，归档状态未确认 · ' + message(reason)) }
      }
    } catch (reason) {
      setStatus(obj(reason).status === 409
        ? '文件已被其他操作更新。当前草稿已保留，请先复制要保留的修改，再读取最新版本。'
        : message(reason))
    } finally { setBusy(false) }
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>因子编辑器</h2></div>
    <fieldset className="v3-panel-body" disabled={busy}>
      <label>因子名称<input list="factor-names" value={name} maxLength={64} onChange={event => selectName(event.target.value)} /></label>
      <datalist id="factor-names">{factorFiles.map(row => <option key={str(row.factor_name)} value={str(row.factor_name)}>{str(row.path)}</option>)}</datalist>
      {directory.data && !Array.isArray(directory.data.items) && <p role="alert">因子目录未读取</p>}
      {Array.isArray(directory.data?.items) && <p>{factorFiles.length ? '已有因子 · ' + factorFiles.map(row => str(row.factor_name)).join('、') : '当前尚无因子文件'}</p>}
      {directory.error && <p role="status">{directory.error}</p>}
      <button disabled={!name.trim()} onClick={() => void execute('read')}>读取已有因子</button>
      <label>Python 源码<textarea rows={8} spellCheck={false} value={code} placeholder={'def compute(data):\n    return data["value"]'} onChange={e => { setCode(e.target.value); setPreview(''); setStatus('') }} /></label>
      <label>预览输入（JSON 对象）<textarea rows={2} value={context} onChange={e => { setContext(e.target.value); setPreview(''); setStatus('') }} /></label>
      <small>纯内存预览，不改原文件。</small>
      <div className="v3-actions"><button disabled={!name.trim() || !code.trim()} onClick={() => void execute('preview')}>预览因子</button>
        <button disabled={!name.trim() || !code.trim()} onClick={() => void execute('save')}>保存因子</button></div>
    </fieldset><p role="status">{busy ? '处理中…' : status}</p>
    {archive && <p role="status">{archiveLabel(archive)}</p>}
    {preview && <pre>{preview}</pre>}
  </section>
}

function StrategyTrial({ state, onSelect }: Pick<Props, 'state' | 'onSelect'>) {
  const [symbols, setSymbols] = useState('')
  const [reports, setReports] = useState<Row | null>(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  async function run(radar = false) {
    setBusy(true)
    setReports(null)
    setError('')
    try {
      const sb = obj(state.local_sandbox)
      let requested = symbols.trim() ? symbols.trim().split(/[\s,，、]+/) :
        [...rows(sb.positions), ...rows(obj(sb.multi_agent).watchlist_items)].map(row => str(row.symbol))
      if(radar)requested=rows(sb.positions).map(row=>str(row.symbol))
      const universe = [...new Set(requested.map(value => value.toUpperCase()))]
      if (!universe.length || universe.length > 12) throw new Error('请选择 1 至 12 只证券')
      const response = await post(SB + '/strategies/presets', { action: 'run', symbols: universe,
        ...(radar ? {preset_id:'holding_radar', universe_rows:rows(sb.positions).map(position => ({symbol: position.symbol, position}))} : {}) })
      const results = radar && Array.isArray(obj(response.results).radars) ? { holding_radar: response.results } : obj(response.results)
      if (!Object.keys(results).length) throw new Error('未返回策略评估，请检查启用组合')
      setReports(results)
    } catch (reason) { setError(message(reason)) } finally { setBusy(false) }
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>组合试跑与字段证据</h2></div>
    <div className="v3-panel-body"><label>证券代码（留空使用持仓和自选）<input value={symbols} disabled={busy} onChange={e => setSymbols(e.target.value)} placeholder="600000.SH, 000001.SZ" /></label>
      <button disabled={busy} onClick={() => void run()}>{busy ? '正在试跑…' : '试跑已启用组合'}</button>
      <button disabled={busy} onClick={() => void run(true)}>持仓体检</button>
      {error && <p role="alert">{error}</p>}
      {Object.entries(reports ?? {}).map(([id, value]) => {
        const result = obj(value)
        const entries = [
          ...rows(result.candidates).map(row => ({ symbol: str(row.symbol), outcome: 'PASS', fields: obj(row.matched_evidence) })),
          ...rows(result.rejections).map(row => ({ symbol: str(row.symbol), outcome: str(row.status), fields: obj(row.rules) })),
        ]
        return <article key={id}><h3>{id}</h3><p>{str(result.brief)}</p>
          {rows(result.radars).map(row => <p key={str(row.symbol)}><button onClick={() => onSelect(str(row.symbol))}>{str(row.symbol)}</button> · {str(row.summary_line)} · {str(row.source, '来源未知')} · {str(row.observed_at, '观测时间未知')}</p>)}
          {entries.map(entry => <details key={entry.symbol}><summary>{entry.symbol} · {entry.outcome}</summary>
            <div className="v3-table-wrap"><table><thead><tr>{['条件', '结果', '值', '来源', '报告期', '观测时间'].map(label => <th key={label}>{label}</th>)}</tr></thead>
              <tbody>{Object.entries(entry.fields).map(([field, raw]) => {
                const evidence = obj(raw)
                return <tr key={field}><td>{field}</td><td>{str(evidence.status, entry.outcome)}</td><td>{(evidence.value ?? null) === null ? '缺失' : JSON.stringify(evidence.value)}</td>
                  <td>{str(evidence.source, '未知')}</td><td>{str(evidence.report_period, '—')}</td><td>{str(evidence.observed_at ?? evidence.time, '未知')}</td></tr>
              })}</tbody></table></div><button onClick={() => onSelect(entry.symbol)}>研究 {entry.symbol}</button>
          </details>)}
        </article>
      })}
    </div></section>
}

const tiers = {
  research_only: '1 档 · 只读研究',
  proposal_confirm: '2 档 · 提案后手工确认',
  notify_then_auto_cooldown: '3 档 · 预告与冷静期后模拟下单',
  notify_then_auto_immediate: '4 档 · 预告后立即模拟下单',
}

function ScheduleEditor({ state, refreshAccount }: Pick<Props, 'state' | 'refreshAccount'>) {
  const [tier, setTier] = useState('research_only')
  const [pending, setPending] = useState<Row | null>(null)
  const [status, setStatus] = useState('')
  const [busy, setBusy] = useState(false)
  const sandbox = obj(state.local_sandbox)
  const cooldowns = obj(sandbox.multi_agent).scheduled_cooldowns
  async function command(body: Row) {
    setBusy(true)
    setStatus('')
    setPending(null)
    try {
      const result = await post(SB + '/scheduled-tasks', body)
      if (result.kind === 'ACTION_CONFIRM' && result.action === 'scheduled_task_confirm' && result.requires_explicit_confirmation === true && obj(result.command).action === 'create') {
        setPending(obj(result.command))
        setStatus(str(result.summary))
        return
      }
      if (result.ok !== true || result.action !== 'create' || !obj(result.task).task_id) throw new Error(str(result.summary, '定时任务未确认'))
      setStatus('已创建 ' + str(obj(result.task).task_id))
      await refreshAccount()
    } catch (reason) { setStatus(message(reason)) } finally { setBusy(false) }
  }
  async function cancelCooldown(cd: Row) {
    setBusy(true)
    try {
      const response = await post(SB + '/scheduled-tasks/cooldowns/cancel', { cooldown_id: cd.cooldown_id, task_id: cd.task_id })
      if (response.cooldown_id !== cd.cooldown_id || !response.status) throw new Error('冷静期操作回执未确认')
      setStatus(str(response.summary, str(response.status)))
      await refreshAccount()
    } catch (reason) { setStatus(message(reason)) } finally { setBusy(false) }
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>新建定时任务</h2></div>
    <div className="v3-panel-body"><form onChange={() => { setPending(null); setStatus('') }} onSubmit={e => {
      e.preventDefault()
      const form = new FormData(e.currentTarget)
      const amount = form.get('amount'), position = form.get('position')
      void command({ action: 'create', sentence: form.get('sentence'), execution_tier: tier, ask_tier: tier !== 'research_only',
        notify_weixin: form.has('notify_weixin'), notify_desktop: true,
        ...(tier === 'notify_then_auto_cooldown' ? { cooldown_seconds: Number(form.get('seconds')) } : {}),
        ...(amount ? { max_amount_per_stock: Number(amount) } : {}), ...(position ? { max_position_pct: Number(position) } : {}) })
    }}><fieldset disabled={busy || !sandbox.enabled}><label>时间和任务目标<input name="sentence" required maxLength={640} placeholder="每个交易日 09:50 筛选 3 只短线标的" /></label>
      <label>执行档位<select value={tier} onChange={e => setTier(e.target.value)}>{Object.entries(tiers).map(([id, label]) => <option key={id} value={id}>{label}</option>)}</select></label>
      {tier !== 'research_only' && <div className="v3-grid v3-two"><label>单只最大金额（元）<input type="number" name="amount" min="100" step="0.01" placeholder="继承账户限制" /></label>
        <label>持仓上限（%）<input type="number" name="position" min="1" max="100" step="0.01" placeholder="继承账户限制" /></label></div>}
      {tier === 'notify_then_auto_cooldown' && <label>冷静期（秒）<input name="seconds" type="number" required min="60" max="300" defaultValue="120" /></label>}
      <label className="v3-check"><input type="checkbox" name="notify_weixin" />推送到已绑定微信</label>
      <button disabled={!!pending} type="submit">{tier === 'research_only' ? '新建只读任务' : '预览任务并核对权限'}</button>
    </fieldset></form><p role="status">{status}</p>
    {pending && <button disabled={busy || !sandbox.enabled} onClick={() => void command(pending)}>确认创建此档位任务</button>}
    <h3>等待冷静期结束</h3>{!Array.isArray(cooldowns) && <p>冷静期记录未读取</p>}
    {Array.isArray(cooldowns) && !rows(cooldowns).some(cd=>cd.status==='PENDING') && <p>当前没有待执行项</p>}
    {
      rows(cooldowns).filter(cd => cd.status === 'PENDING').map(cd => <p key={str(cd.cooldown_id)}>{str(cd.task_id)} · {str(cd.expires_at)}
        <button disabled={busy} onClick={() => void cancelCooldown(cd)}>取消本次执行</button></p>)}
    </div></section>
}

function McpPresets() {
  const { data, error } = useRead(SB + '/mcp-presets')
  const controls = useRef<HTMLDivElement>(null)
  const [ready, setReady] = useState(false)
  const [loadError, setLoadError] = useState('')
  useEffect(() => {
    let active = true
    const host = controls.current!
    const moduleUrl = '/js/mcp-data.js'
    void Promise.all([import('../../src/aq_next/static/settings.html?raw'), import(/* @vite-ignore */ moduleUrl)])
      .then(([template, controller]) => {
        if (!active) return
        const fragment = new DOMParser().parseFromString(template.default,'text/html')
        const section = fragment.querySelector('.mcp-data-settings')
        if (!section) throw new Error('MCP 设置表单未读取')
        host.replaceChildren(section)
        controller.bindMcpData()
        setReady(true)
      }).catch(reason => { if (active) setLoadError(message(reason)) })
    return () => { active = false; host.replaceChildren() }
  }, [])
  function prefill(preset: Row) {
    const host = controls.current!
    const config = obj(preset.config)
    host.querySelector<HTMLButtonElement>('#mcp-add-server')?.click()
    for (const [id, value] of [
      ['server-id', config.server_id], ['display-name', config.display_name], ['transport', config.transport],
      ['command', config.command], ['args', JSON.stringify(config.args)], ['cwd', config.cwd],
      ['scope-root', config.scope_root], ['env-keys', Array.isArray(config.env_keys) ? config.env_keys.join(', ') : ''],
    ]) {
      const field = host.querySelector<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>('#mcp-' + id)
      if (field) { field.value = str(value); field.dispatchEvent(new Event('change', { bubbles: true })) }
    }
    const enabled = host.querySelector<HTMLInputElement>('#mcp-enabled')
    if (enabled) enabled.checked = config.enabled === true
    host.querySelector<HTMLInputElement>('#mcp-command')?.focus()
  }
  return <section className="v3-panel"><div className="v3-panel-head"><h2>只读 MCP 预设</h2></div>
    <div className="v3-panel-body"><p>MCP 用于连接研究数据服务。选择模板后填写本机程序路径，保存配置并手动发现工具，再勾选允许查询的项目。</p>
      {error && <p role="alert">{error}</p>}
      {data && !Array.isArray(data.items) && <p role="alert">MCP 预设列表未读取</p>}
      {!data && !error && <p>正在读取预设…</p>}
      {rows(data?.items).map(item => <details key={str(item.preset_id)}><summary>{str(obj(item.config).display_name)}</summary>
        <p>{str(item.description)}</p><p>{str(item.repository)}</p>
        <p>权限 · {obj(item.config).classification === 'READ_ONLY' ? '只读' : '未知'} · 隔离进程网络 {str(obj(item.config).network, '未知')}</p>
        <p>查询工具 · {Array.isArray(item.suggested_read_tools) ? item.suggested_read_tools.join('、') : '未知'}</p>
        <button disabled={!ready} onClick={() => prefill(item)}>预填此模板</button>
      </details>)}
      {loadError && <p role="alert">{loadError}</p>}
      <div ref={controls} />
    </div></section>
}

function LedgerHistory({ account }: { account: string }) {
  const [kind, setKind] = useState<'orders' | 'fills'>('orders')
  const [cursor, setCursor] = useState<string | null>(null)
  const [page, setPage] = useState<Row | null>(null)
  const [error, setError] = useState('')
  const [revision, setRevision] = useState(0)
  useEffect(() => {
    const abort = new AbortController()
    setPage(null)
    setError('')
    if (account) void post('/api/workbench/local_sandbox_history', { kind, limit: 20, ...(cursor ? { cursor } : {}) }, abort.signal)
      .then(data => {
        if (abort.signal.aborted) return
        if (data.account_id !== account || data.kind !== kind || !Array.isArray(data.items)) throw new Error('模拟账本分页回执不匹配')
        setPage(data)
      }).catch(reason => { if (!abort.signal.aborted) setError(message(reason)) })
    return () => abort.abort()
  }, [kind, cursor, account, revision])
  const orders = kind === 'orders'
  return <section className="v3-panel"><div className="v3-panel-head"><h2>完整模拟账本</h2></div>
    <div className="v3-panel-body"><div className="v3-actions"><label>记录类型<select value={kind} onChange={event => {
      setKind(event.target.value === 'orders' ? 'orders' : 'fills')
      setCursor(null)
    }}><option value="orders">委托历史</option><option value="fills">成交历史</option></select></label>
      <button onClick={() => { setCursor(null); setRevision(n => n + 1) }}>最新记录</button></div>
      {error && <p role="alert">{error}</p>}
      {!page && !error && <p>{account ? '正在读取账本…' : '模拟账户未读取'}</p>}
      {page && <><p>{str(page.total_count)} 笔记录</p><div className="v3-table-wrap"><table>
        <thead><tr>{['时间', '证券', '方向', '股数', orders ? '限价' : '成交价', orders ? '委托状态' : '成交额'].map(title => <th key={title}>{title}</th>)}</tr></thead>
        <tbody>{rows(page.items).map(row => <tr key={str(orders ? row.order_id : row.fill_id)}>
          <td>{str(orders ? row.created_at : row.filled_at)}</td><td>{str(row.symbol)}</td>
          <td>{new Map([['BUY','买入'],['SELL','卖出']]).get(str(row.side)) ?? str(row.side)}</td><td>{str(row.quantity)}</td>
          <td>{str(orders ? row.limit_price : row.fill_price)}</td><td>{str(orders ? row.display_state ?? row.state : row.notional)}</td>
        </tr>)}</tbody></table></div>
        <div className="v3-actions"><button disabled={!page.newer_cursor} onClick={() => setCursor(str(page.newer_cursor))}>上一页</button>
          <button disabled={!page.older_cursor} onClick={() => setCursor(str(page.older_cursor))}>下一页</button></div></>}
    </div></section>
}

export function Panels(props: Props) {
  const account = str(obj(props.state.local_sandbox).account_id, '')
  return <div className="drawer-panels">
    {props.panel !== 'strategies' && props.panel !== 'automation' && <NativePanel {...props} panel={props.panel} />}
    {props.panel === 'strategies' && <><PresetManager key={'presets' + account} /><StrategyTrial key={'trial' + account} state={props.state} onSelect={props.onSelect} /><FactorEditor key={account} /></>}
    {props.panel === 'automation' && <><ScheduleEditor key={account} state={props.state} refreshAccount={props.refreshAccount} /><AutomationControls key={'controls' + account} state={props.state} /></>}
    {props.panel === 'portfolio' && <LedgerHistory key={account} account={account} />}
  </div>
}
