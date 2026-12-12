import { Component, lazy, Suspense, useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import { createRoot } from 'react-dom/client'
import { flushSync } from 'react-dom'
import { Activity, BookOpen, CandlestickChart, ChartNoAxesCombined, ChevronRight, CircleStop, Layers, MessageCircle, Moon, Network, Pause, Play, RefreshCw, Settings2, ShieldCheck, Sun, Wallet, X } from 'lucide-react'
import { obj, rows, str, number, errorText, get, post, SB, setToken, isStopped, type Row } from './api'
import { Cards, Chat, Traces } from './Research'
import { Canvas, type Widget } from './Layout'
import { Selection, validSymbol } from './Selection'
import { Notice } from './Notice'
import './workbench.css'

const Market = lazy(() => import('./MarketChart').then(m => ({default:m.Market})))
const Analytics = lazy(() => import('./AnalyticsCharts').then(m => ({default:m.Analytics})))
const Memory = lazy(() => import('./AnalyticsCharts').then(m => ({default:m.Memory})))
const Panels = lazy(() => import('./Panels').then(m => ({default:m.Panels})))

type Panel = 'strategies'|'automation'|'settings'|'weixin'|'portfolio'
const panelNames:Record<Panel,string>={strategies:'策略与因子',automation:'自动化与派发',settings:'设置与 MCP',weixin:'个人微信出差托管',portfolio:'持仓与模拟委托'}
const routingPath = SB+'/model-routing'
const empty: Row = {}
function profileAccount(state:Row) {
  return str(obj(obj(state.account_setup).account).account_id || obj(obj(state.runtime).ledger).account_id || obj(state.profile_restore).account_id)
}
function useSnapshot(path:string, poll=false) {
  const [data,setData]=useState<Row>(empty)
  const [error,setError]=useState('')
  const sequence=useRef(0)
  const lifetime=useRef<AbortController|null>(null)
  const refresh=useCallback(async()=>{
    const n=++sequence.current
    try {
      const next=await get(path,lifetime.current?.signal)
      const sandbox=obj(next.local_sandbox)
      if(path==='/api/workbench' && !str(sandbox.account_id).trim() && ![sandbox.status,sandbox.code,sandbox.error].some(value=>value==='DISABLED'||value==='SANDBOX_NOT_ENABLED')) {
        const owner=profileAccount(next)
        if(owner && n===sequence.current)setData(previous=>{
          const priorOwner=profileAccount(previous) || str(obj(previous.local_sandbox).account_id)
          return priorOwner && owner!==priorOwner ? empty : previous
        })
        throw new Error('当前响应缺少模拟账户资料')
      }
      if(n===sequence.current){setData(next);setError('')}
      return next
    }catch(e){if(n===sequence.current)setError(errorText(e));throw e}
  },[path])
  useEffect(()=>{
    const controller=new AbortController()
    lifetime.current=controller
    let active=true
    let timer:ReturnType<typeof setTimeout>
    async function read(initial=false){
      try{if(initial || !document.hidden)await refresh()}catch{/* The hook exposes the request error. */}
      if(active && poll)timer=setTimeout(()=>void read(),15000)
    }
    void read(true)
    return ()=>{active=false;++sequence.current;clearTimeout(timer);controller.abort()}
  },[refresh,poll])
  return {data,error,refresh}
}
function Frame({title,icon,children,action}:{title:string;icon:ReactNode;children:ReactNode;action?:ReactNode}){
  return <><div className="widget-heading">{icon}<h2>{title}</h2>{action}</div><div className="widget-content">{children}</div></>
}
class Boundary extends Component<{children:ReactNode},{error:string}> {
  state={error:''}
  static getDerivedStateFromError(e:unknown){return {error:errorText(e)}}
  render(){return this.state.error?<><Notice message="此面板暂时无法打开" detail={this.state.error}/><button onClick={()=>this.setState({error:''})}>再试一次</button></>:this.props.children}
}
function Drawer({title,close,refresh,busy,children}:{title:string;close:()=>void;refresh:()=>void;busy:boolean;children:ReactNode}){
  const dialog=useRef<HTMLDialogElement>(null)
  useEffect(()=>{const d=dialog.current;d?.showModal();return()=>d?.close()},[])
  return <dialog className="desk-drawer" ref={dialog} aria-label={title} onCancel={close}>
    <header><h2>{title}</h2><button onClick={refresh} disabled={busy}><RefreshCw size={15}/>刷新行情</button><button onClick={close} aria-label="关闭面板"><X size={18}/></button></header>
    <div className="drawer-body"><Boundary><Suspense fallback={<p>正在打开面板…</p>}>{children}</Suspense></Boundary></div>
  </dialog>
}
function openTheme(){try{return localStorage.getItem('qv.v4.theme')==='light'}catch{return false}}
function modelKey(row:Row){return JSON.stringify([row.service_id || 'default',row.connection_id,row.model])}
function fmt(value:unknown){const n=number(value);return n===null?'—':n.toLocaleString('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:2})}
function Workspace({state,routing,refreshAccount,refreshHeader,sourceError}:{
  state:Row;routing:Row;refreshAccount:()=>Promise<Row>;refreshHeader:()=>Promise<Row>;sourceError:string
}){
  const sb=obj(state.local_sandbox)
  const account=str(sb.account_id)
  const [pro,setPro]=useState(false),[light,setLight]=useState(openTheme)
  const [panel,setPanel]=useState<Panel|null>(null),[revision,revise]=useState(0)
  const [picked,pick]=useState(''),[date,setDate]=useState('')
  const [orderDraft,setOrderDraft]=useState<{symbol:string;side:'BUY'|'SELL'}|null>(null)
  const [message,setMessage]=useState(''),[busy,setBusy]=useState(false)
  const [diagnostic,setDiagnostic]=useState('')
  const [stopping,setStopping]=useState(false)
  const [checkingStop,setCheckingStop]=useState(false)
  const emergencyKey=useRef(''), emergencyPending=useRef(false)
  const stopGeneration=useRef(0), inFlightResume=useRef<Promise<Row>|null>(null)
  const lock=useRef(false),routingLock=useRef(false)
  const [wx,setWx]=useState<Row>(empty),[curve,setCurve]=useState<Row[]>([])
  const positions=rows(sb.positions)
  const symbols=[...new Map([...positions,...rows(obj(sb.multi_agent).watchlist_items)].filter(row=>validSymbol(str(row.symbol))).map(row=>[str(row.symbol),row])).values()]
  const symbol=picked || str(symbols[0]?.symbol)
  const name=str(symbols.find(x=>x.symbol===symbol)?.name)
  const selectionVersion=useRef(0)
  const [researchRevision,refreshResearch]=useState(0)
  const select=useCallback((s:string)=>{if(validSymbol(s)){selectionVersion.current++;pick(s)}},[])
  const [wxRevision,refreshWx]=useState(0)
  const day=str(sb.sandbox_day)
  const today=curve.at(-1),previous=curve.at(-2)
  const last=today?.day===day?number(today.nav):null,prior=number(previous?.nav)
  const daily=last!==null && prior!==null && prior>0 ? (last/prior-1)*100:null
  const water=today?.day===day ? number(today.drawdown):null
  useEffect(()=>{
    const c=new AbortController()
    post('/api/personal-weixin/status',{},c.signal).then(v=>{if(!c.signal.aborted)setWx(v)},()=>{if(!c.signal.aborted)setWx(empty)})
    return()=>c.abort()
  },[account,revision,wxRevision])
  useEffect(()=>{
    if(!account)return
    const c=new AbortController()
    post(SB+'/analytics',{include_benchmark:false},c.signal).then(v=>{if(!c.signal.aborted)setCurve(rows(v.curve))},()=>{if(!c.signal.aborted)setCurve([])})
    return()=>c.abort()
  },[account,revision])
  useEffect(()=>{
    document.documentElement.dataset.theme=light?'light':'dark'
    try{localStorage.setItem('qv.v4.theme',light?'light':'dark')}catch{/* use in-memory theme */}
  },[light])
  async function run(fn:()=>Promise<void>){
    if(lock.current)return
    lock.current=true;setBusy(true);setMessage('');setDiagnostic('')
    try{await fn()}catch(e){setMessage('操作尚未确认，请核对后重试');setDiagnostic(errorText(e))}finally{lock.current=false;setBusy(false)}
  }
  const saveRouting=async(patch:Row)=>{
    if(routingLock.current) throw new Error('模型设置正在保存')
    routingLock.current=true
    try{
      const url='/js/v3/app_shell.js'
      const {routingMatches}: {routingMatches:(saved:Row,requested:Row)=>boolean}=await import(/* @vite-ignore */ url)
      await post(routingPath,patch)
      const next=await refreshHeader()
      if(!routingMatches(next,patch))throw new Error('模型设置读回不一致，请核对当前配置')
      return next
    }finally{routingLock.current=false}
  }
  const stopped=isStopped(state),paused=sb.status==='PAUSED'
  async function reconcileStop(issues:string[],compensate=false){
    setMessage(issues.length?'操作结果未知，正在核对账户状态':'正在核对急停状态')
    setCheckingStop(true)
    setStopping(false)
    for(let attempt=0;attempt<3;attempt++){
      if(attempt) await new Promise(resolve=>window.setTimeout(resolve,1000*attempt))
      try{
        const next=await refreshAccount()
        const local=obj(next.local_sandbox)
        if(local.account_id!==account || local.ledger_generation!==sb.ledger_generation) break
        if(compensate && local.status==='ACTIVE' && attempt<2){
          compensate=false
          await post('/api/workbench/local_sandbox_pause',{})
          continue
        }
        if(local.status==='PAUSED' && isStopped(next)){
          emergencyKey.current='';setMessage('模拟盘已暂停 · 账户急停已锁定');return
        }
      }catch(error){issues.push(errorText(error))}
    }
    setMessage('急停结果未知，请刷新核对账户状态');setDiagnostic(issues.join('\n'))
  }
  async function emergencyStop(){
    if(emergencyPending.current || !window.confirm('立即暂停本地模拟盘，并请求账户急停锁？'))return
    emergencyPending.current=true;setStopping(true);setDiagnostic('')
    ++stopGeneration.current
    const priorResume=inFlightResume.current
    try{
      if(!emergencyKey.current)emergencyKey.current=crypto.randomUUID()
      const receipts=await Promise.allSettled([
        post('/api/workbench/local_sandbox_pause',{}),
        stopped?Promise.resolve():post('/api/workbench/emergency_stop',{command_key:emergencyKey.current,reason:'用户在工作台触发紧急停止'}),
        priorResume
      ])
      const issues=receipts.flatMap(r=>r.status==='rejected'?[errorText(r.reason)]:[])
      await reconcileStop(issues,!!priorResume && receipts[0].status==='fulfilled')
    }catch(e){setDiagnostic(errorText(e));await reconcileStop([errorText(e)])}
    finally{emergencyPending.current=false;setStopping(false);setCheckingStop(false)}
  }
  async function control(){
    if(!window.confirm(paused?'恢复本地模拟运行？':'暂停新开仓与自动化？'))return
    const generation=stopGeneration.current
    await run(async()=>{
      const request=post('/api/workbench/local_sandbox_'+(paused?'resume':'pause'),{})
      if(paused)inFlightResume.current=request
      try{
        const receipt=await request
        if(generation!==stopGeneration.current)return
        if(receipt.status!==(paused?'ACTIVE':'PAUSED'))throw new Error('模拟盘操作回执未确认')
        const after=await refreshAccount()
        if(generation!==stopGeneration.current)return
        if(obj(after.local_sandbox).status!==(paused?'ACTIVE':'PAUSED'))throw new Error('状态已变化，请刷新核对')
        setMessage(paused?'已恢复模拟运行':'已暂停模拟运行')
      }catch(e){if(generation===stopGeneration.current)throw e}
      finally{if(inFlightResume.current===request)inFlightResume.current=null}
    })
  }
  const shared={symbol,date:pro?date:'',revision,sandbox:sb,light,onSelect:select}
  const wxOnline=wx.bound===true && wx.gateway_state==='READY'
  let wxLabel='状态未知'
  if(wx.bound===false) wxLabel='未绑定'
  if(wx.bound===true) wxLabel='连接待检查'
  if(wxOnline) wxLabel='在线'
  const research={...shared,revision:revision+researchRevision}
  const refreshAll=()=>run(async()=>{revise(n=>n+1);await Promise.all([refreshAccount(),refreshHeader()])})
  const eventRows=rows(sb.events).slice(-12).reverse()
  const widgets:Record<Widget,ReactNode>={
    chat:<Frame title="私人投研管家" icon={<MessageCircle/>}><Chat symbol={symbol} professional={pro} onSelect={select} selectionVersion={selectionVersion} onResearch={chosen=>{if(chosen)pick(chosen);refreshResearch(value=>value+1)}} state={state} refreshAccount={refreshAccount}/></Frame>,
    market:<Frame title={name || '行情画板'} icon={<CandlestickChart/>} action={<small>{symbol}</small>}><Selection symbols={symbols} value={symbol} onSelect={select}/>{symbol?<Suspense fallback={<p>正在打开图表…</p>}><Boundary><Market {...shared}/></Boundary></Suspense>:<p className="chart-empty"><CandlestickChart/>搜索证券，或从持仓与自选中选择标的</p>}</Frame>,
    cards:<Frame title={pro?'历史执行卡':'操作建议'} icon={<BookOpen/>}><Cards {...research} professional={pro}/></Frame>,
    analytics:<Frame title="净值与回撤" icon={<ChartNoAxesCombined/>}><Analytics {...shared}/></Frame>,
    memory:<Frame title="因果记忆" icon={<Network/>} action={<abbr title="把过去的判断与后来的结果连起来，查看哪些经验有记录支持。">?</abbr>}><Memory {...shared}/></Frame>,
    traces:<Frame title="多角色研究记录" icon={<Layers/>}><Traces {...research}/></Frame>,
    holdings:<Frame title="持仓雷达" icon={<Wallet/>} action={<button onClick={()=>{setOrderDraft(null);setPanel('portfolio')}}>模拟账本 <ChevronRight size={14}/></button>}>
      {!Array.isArray(sb.positions) && <p>持仓未读取</p>}{Array.isArray(sb.positions) && !positions.length && <p>暂无持仓</p>}{positions.length>0 && <div className="table-scroll"><table><thead><tr><th>名称 / 代码</th><th>持股</th><th>成本价</th><th>浮动盈亏</th><th>模拟委托</th></tr></thead><tbody>{positions.map(p=><tr key={str(p.symbol)}><td><button onClick={()=>select(str(p.symbol))}>{str(p.name)} {str(p.symbol)}</button></td><td>{str(p.quantity,'—')}</td><td>{fmt(p.avg_cost)}</td><td>{fmt(p.unrealized_pnl)}</td><td>{(['BUY','SELL'] as const).map(side=><button key={side} onClick={()=>{select(str(p.symbol));setOrderDraft({symbol:str(p.symbol),side});setPanel('portfolio')}}>{side==='BUY'?'加仓':'减仓'}</button>)}</td></tr>)}</tbody></table></div>}
      <details><summary>账户事件</summary>{!eventRows.length?<p>暂无事件记录</p>:eventRows.map((row,i)=><p key={i}>{str(row.at)} {str(row.summary,'账户记录')} {validSymbol(str(row.symbol)) && <button onClick={()=>{
        select(str(row.symbol))
        const stamp=Date.parse(str(row.at))
        if(Number.isFinite(stamp))setDate(str(row.sandbox_day) || new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Shanghai'}).format(stamp))
      }}>{str(row.symbol)}</button>}</p>)}</details>
    </Frame>
  }
  for(const id of Object.keys(widgets) as Widget[])widgets[id]=<Boundary><Suspense fallback={<p>正在读取面板…</p>}>{widgets[id]}</Suspense></Boundary>
  return <>
    <header className="desk-top"><div className="brand"><span className="brand-mark"><Activity size={21}/></span>QuantVista</div>
      <div className="mode segments"><button aria-pressed={!pro} onClick={()=>setPro(false)}>小白护航</button><button aria-pressed={pro} onClick={()=>setPro(true)}>专业工作台</button></div>
      <div className="account-strip">
        <div><small>模拟盘总资产</small><strong>{fmt(sb.total_equity)}</strong></div>
        <div title="相对上一个有记录交易日的单位净值变化"><small>当日收益率</small><strong className={['down','','up'][1+Math.sign(daily??0)]}>{daily===null?'—':daily.toFixed(2)+'%'}</strong></div>
        <div title="当前净值比历史高点低了多少"><small>回撤水位</small><strong>{water===null?'—':(water*100).toFixed(2)+'%'}</strong></div>
      </div>
      <div className="desk-actions"><button className="health" onClick={()=>setPanel('weixin')}><i className={wxOnline?'online':''}/>微信 · {wxLabel}</button>
        <select aria-label="当前主力模型" disabled={busy || !!sourceError} value={modelKey(obj(routing.primary_model))} onChange={e=>{const model=rows(routing.models).find(m=>modelKey(m)===e.target.value);if(model)void run(async()=>{await saveRouting({primary_model:{service_id:model.service_id||'default',connection_id:model.connection_id,model:model.model}})})}}>
        {!rows(routing.models).some(m=>modelKey(m)===modelKey(obj(routing.primary_model))) && <option value={modelKey(obj(routing.primary_model))}>{str(obj(routing.primary_model).model,'选择模型')}</option>}
        {rows(routing.models).map(m=><option disabled={m.enabled!==true} key={modelKey(m)} value={modelKey(m)}>{str(m.model)} · {str(m.service_id)}</option>)}</select>
        <button disabled={stopping || checkingStop || busy || sb.enabled!==true || (paused && (stopped || !!sourceError))} onClick={()=>void control()}>{paused?<Play size={14}/>:<Pause size={14}/>} {paused?'恢复':'暂停'}</button>
        <button className="stop" disabled={stopping || checkingStop || !account || (stopped && paused)} onClick={()=>void emergencyStop()}><CircleStop size={15}/>{checkingStop && '正在核对急停状态'}{!checkingStop && (stopped && paused?'已急停':'急停')}</button>
        <button title="切换浅色或暗色" aria-label="切换浅色或暗色" onClick={()=>setLight(!light)}>{light?<Moon size={16}/>:<Sun size={16}/>}</button>
        <button aria-label="设置" title="设置" onClick={()=>setPanel('settings')}><Settings2 size={16}/></button>
      </div>
    </header>
    <main className="desk-main"><Canvas account={account} pro={pro} widgets={widgets} heading={reset=><>
      <div className="desk-heading"><div><div className="context"><ShieldCheck size={14}/>模拟盘 <span> / </span>{day || '交易日待核对'}</div><h1>{pro?'专业工作台':'今日护航'}</h1></div>
      <div className="head-tools">{pro && <label>研究日期 <input type="date" aria-label="联动研究日期" value={date} onChange={e=>setDate(e.target.value)}/></label>}
        {reset}<button disabled={busy} onClick={()=>void refreshAll()}><RefreshCw size={15}/>刷新行情</button></div></div>
      {sourceError && <Notice message="工作台更新未完成，当前保留上次读取的资料" detail={sourceError}/>}
      {message && <Notice message={message} detail={diagnostic}/>}
      </>} tools={<div className="panel-shortcuts">{(['strategies','automation'] as const).map(p=><button key={p} onClick={()=>setPanel(p)}>{panelNames[p]}</button>)}</div>}/>
    </main>
    {panel && <Drawer title={panelNames[panel]} close={()=>setPanel(null)} busy={busy} refresh={()=>void refreshAll()}>{sourceError && <Notice message="刷新未完成，已保留当前表单" detail={sourceError}/>}<Panels panel={panel} orderDraft={orderDraft} state={state} routing={routing} refreshAccount={refreshAccount} refreshWeixin={()=>refreshWx(value=>value+1)} refreshHeader={refreshHeader} saveRouting={saveRouting} onSelect={s=>{select(s);setPanel(null)}}/></Drawer>}
  </>
}
function App({switchToClassic}:{switchToClassic:()=>void}){
  const snapshot=useSnapshot('/api/workbench',true),routing=useSnapshot(routingPath)
  if(!snapshot.data.local_sandbox)return <main className="desk-main"><h1>QuantVista</h1>{snapshot.error
    ? <><Notice message="暂时无法打开模拟账户" detail={snapshot.error}/><button onClick={()=>void snapshot.refresh().catch(()=>{})}>重新读取</button> <button onClick={switchToClassic}>切换到经典界面 (V3)</button></>
    : <p role="status">正在读取模拟账户…</p>}</main>
  const account=obj(snapshot.data.local_sandbox)
  return <Workspace key={JSON.stringify([profileAccount(snapshot.data) || account.account_id,account.account_id,account.ledger_generation])} state={snapshot.data} routing={routing.data} refreshAccount={snapshot.refresh} refreshHeader={routing.refresh} sourceError={snapshot.error || routing.error}/>
}
export function mountV4App(root:HTMLElement,csrf:string,switchToClassic:()=>void){
  setToken(csrf)
  root.classList.add('v4-shell')
  const app=createRoot(root)
  try{flushSync(()=>app.render(<App switchToClassic={switchToClassic}/>))}catch(error){app.unmount();throw error}
  return ()=>app.unmount()
}
