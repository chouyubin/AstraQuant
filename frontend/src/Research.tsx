import { useEffect, useRef, useState } from 'react'
import type { ReactNode } from 'react'
import { Activity, Bell, History, Search } from 'lucide-react'
import { errorText, get, obj, post, rows, SB, str, token, useRead } from './api'
import type { Row } from './api'
import { CandidateForm, DraftForm, confirmationCards, confirmedFailure, lastAgentResult, rejectionMessage, terminalResult, withChatKey, type FinalTurn } from './ChatActions'
import { Notice } from './Notice'
import { deadline, enableSandbox, isStopped, readResponse } from './api'
import { sideText, structuredCard } from './ChatActions'

const WB = '/api/workbench'
const scalar = str
const label = (v: unknown) => scalar(v) || '未提供'
const values = (v: unknown): string[] => Array.isArray(v) ? v.map(item=>scalar(item) || scalar(obj(item).claim)).filter(Boolean) : []
const validSymbol = (s: string) => /^\d{6}\.(SH|SZ|BJ)$/.test(s)
const dateFormat = new Intl.DateTimeFormat('sv-SE', {timeZone: 'Asia/Shanghai'})
function onDate(time: unknown, date: string) {
  if (!date) return true
  const d = new Date(scalar(time))
  return Number.isFinite(d.getTime()) && dateFormat.format(d) === date
}
type Filter = { symbol: string; date: string; revision: number }
type Selection = { onSelect: (symbol: string) => void }

function Note({text}: {text: string}) {
  return <p className="research-note" role="status">{text}</p>
}
function inline(text:string) {
  return text.split(/(\*\*[^*\n]+\*\*|`[^`\n]+`)/g).map((part,i)=>{
    if(part.startsWith('**') && part.endsWith('**'))return <strong key={i}>{part.slice(2,-2)}</strong>
    if(part.startsWith('`') && part.endsWith('`'))return <code key={i}>{part.slice(1,-1)}</code>
    return part
  })
}
function Markdown({text}: {text:string}) {
  const blocks:ReactNode[]=[]
  const lines=text.split(/\r?\n/)
  const listItem=/^\s*([-*+]|\d+[.)])\s+(.+)$/
  const heading=/^\s{0,3}(#{1,6})\s+(.+)$/
  for(let i=0;i<lines.length;) {
    const start=i
    const line=lines[i++]
    if(!line.trim()) continue
    if(line.trimStart().startsWith('```')) {
      const code=[]
      while(i<lines.length && !lines[i].trimStart().startsWith('```')) code.push(lines[i++])
      i++
      blocks.push(<pre key={start}><code>{code.join('\n')}</code></pre>)
      continue
    }
    const title=heading.exec(line)
    if(title) {
      const Tag=(['h4','h5','h6'] as const)[Math.min(title[1].length,3)-1]
      blocks.push(<Tag key={start}>{inline(title[2])}</Tag>)
      continue
    }
    const first=listItem.exec(line)
    if(first) {
      const ordered=/^\d/.test(first[1])
      const Tag=ordered?'ol':'ul'
      const items=[first[2]]
      while(i<lines.length) {
        const next=listItem.exec(lines[i])
        if(!next || /^\d/.test(next[1])!==ordered) break
        items.push(next[2]);i++
      }
      blocks.push(<Tag key={start}>{items.map((s,j)=><li key={j}>{inline(s)}</li>)}</Tag>)
      continue
    }
    const paragraph=[line]
    while(i<lines.length && lines[i].trim() && !heading.test(lines[i]) && !listItem.test(lines[i]) && !lines[i].trimStart().startsWith('```')) paragraph.push(lines[i++])
    blocks.push(<p key={start}>{inline(paragraph.join('\n'))}</p>)
  }
  return <div className="research-copy">{blocks}</div>
}
function Details({items}: {items: [string, string][]}) {
  return <dl className="research-facts">{items.map(([k,v]) => <div key={k}><dt>{k}</dt><dd>{v || '未提供'}</dd></div>)}</dl>
}
const directions: Record<string,string> = {BUY:'等待买入触发', SELL:'评估减仓', HOLD:'持有观察', WATCH:'观望'}
const statusLabels:Record<string,string> = {FRESH:'时效有效',STALE:'行情偏旧',UNKNOWN:'未知',HISTORICAL:'历史行情',UNVERIFIED:'未核验',
  COMPLETED:'已完成',DEGRADED:'研究降级',FAILED:'失败',RUNNING:'进行中',CANCELLED:'已取消',QUEUED:'排队中',
  RESEARCH_ONLY:'仅模拟研究',SUBMITTED:'已提交',PENDING:'待处理',FILLED:'已成交',PARTIAL_FILLED:'部分成交',REJECTED:'已拒绝',DISMISSED:'已忽略'}
const statusText=(value:unknown)=>statusLabels[scalar(value)] || label(value)
function ArchiveDialog({card,onClose}:{card:Row;onClose:()=>void}) {
  const dialog=useRef<HTMLDialogElement>(null)
  useEffect(()=>{dialog.current?.showModal()},[])
  const url=SB+'/execution-cards/'+encodeURIComponent(scalar(card.symbol))+'/html?card_id='+encodeURIComponent(scalar(card.card_id))
  return <dialog ref={dialog} className="research-preview" aria-label="归档执行卡预览" onClose={onClose}>
    <header><strong>{label(card.symbol)} · {label(card.card_id)}</strong><button type="button" onClick={()=>dialog.current?.close()}>关闭预览</button></header>
    <iframe sandbox="" src={url} title={label(card.card_id)+' 归档执行卡'} referrerPolicy="no-referrer"/>
  </dialog>
}
function Preview({card}:{card:Row}) {
  const [open,setOpen]=useState(false)
  if(!card.card_id || !validSymbol(scalar(card.symbol))) return null
  return <><button type="button" onClick={()=>setOpen(true)}>预览此版执行卡</button>{open && <ArchiveDialog card={card} onClose={()=>setOpen(false)}/>}</>
}
function CardSummary({card}: {card: Row}) {
  const zone = card.trigger_zone
  const views=obj(card.role_views)
  const decisive=[obj(views.synthesizer),obj(views.counter_reviewer)].flatMap(v=>values(v.counter_evidence || v.counter_items))
  const counter=decisive[0] || values(card.counter_evidence)[0]
  let range=scalar(zone)
  if(Array.isArray(zone))range=values(zone).join(' – ')
  else if(zone && typeof zone==='object')range=[label(obj(zone).low),label(obj(zone).high)].join(' – ')
  return <article className="research-card">
    <header><strong>{label(card.name)} {label(card.symbol)}</strong> · {directions[scalar(card.direction)] || label(card.direction)}</header>
    <time>{label(card.created_at)}</time><p>{label(card.rationale)}</p>
    <p><strong>最值得留意的反证</strong>　{counter || '尚无记录'}</p>
    <p><strong>何时应重新判断</strong>　{values(card.invalidation_conditions).join('；') || '尚无记录'}</p>
    <Details items={[
      ['触发价 / 区间',[scalar(card.trigger_price),range].filter(Boolean).join(' / ')], ['建议股数',scalar(card.suggested_shares)],
      ['止损价',scalar(card.stop_loss_price)], ['止损风险（元）',scalar(card.risk_amount)],
      ['行情来源',scalar(card.source)], ['行情时点',scalar(card.observed_at)],
    ]}/>
    <details><summary>止盈、风险与证据</summary><Details items={[
      ['参考止盈价',scalar(card.take_profit_price)],
      ['止损风险（元）',scalar(card.risk_amount)], ['反证',values(card.counter_evidence).join('；')],
      ['失效条件',values(card.invalidation_conditions).join('；')], ['来源',scalar(card.source)],
      ['行情观测时间',scalar(card.observed_at)], ['时效',statusText(obj(card.freshness).freshness_status)],
      ['研究 / 执行状态',[statusText(card.research_status),statusText(card.execution_status)].join(' / ')],
    ]}/></details>
    <details className="research-hint"><summary title="按止损风险预算估算股数，并复核可用现金、单票仓位及申报单位">以损定仓</summary>
      <p>按入场价与止损价之间的每股损失及预计费用计算股数，再按可用现金、剩余仓位和申报单位收紧。</p>
      <Details items={[['单笔风险预算（占总权益 %）',scalar(card.risk_budget_pct)],['单票仓位上限（%）',scalar(card.max_position_pct)],['定仓假设',scalar(card.sizing_assumptions)]]}/>
    </details>
    {rows(card.source_chain).length>0 && <details><summary>行情来源明细</summary><ul>{rows(card.source_chain).map((s,i)=>
      <li key={i}>{[label(s.label),label(s.source),label(s.observed_at),statusText(s.freshness_status)].join(' · ')}</li>)}</ul></details>}
    {values(card.evidence_warnings).map((s,i)=><p key={i}>{s}</p>)}
    <footer>{label(card.card_id)}　<Preview card={card}/></footer>
  </article>
}
function Archive({symbol,date}: Pick<Filter,'symbol'|'date'>) {
  const [cards,setCards] = useState<Row[]>([])
  const [page,setPage] = useState('')
  const [next,setNext] = useState('')
  const [busy,setBusy] = useState(true)
  const [error,setError] = useState('')
  const [attempt,setAttempt] = useState(0)
  useEffect(() => {
    const c = new AbortController()
    const q = new URLSearchParams({history:'true',limit:'20'})
    if (symbol) q.set('symbol', symbol)
    if (page) q.set('cursor', page)
    setBusy(true)
    setError('')
    void get(SB+'/execution-cards?'+q,c.signal).then(data => {
      if (!Array.isArray(data.items)) throw new Error('执行卡列表未读取')
      if (c.signal.aborted) return
      setCards(prev=>page ? [...prev,...rows(data.items)] : rows(data.items))
      setNext(scalar(data.next_cursor))
    }).catch(e=>{if (!c.signal.aborted) setError(errorText(e))})
      .finally(()=>{if (!c.signal.aborted) setBusy(false)})
    return ()=>c.abort()
  },[symbol,page,attempt])
  const filtered = cards.filter(card=>onDate(card.created_at,date))
  return <section className="research-panel"><h3>执行卡时间轴</h3>
    {filtered.map(card=><CardSummary key={scalar(card.card_id)} card={card}/>)}
    {busy && <Note text="正在读取归档…"/>}
    {!busy && !error && !filtered.length && <Note text={next ? '已加载记录中没有匹配的执行卡' : '没有匹配的归档执行卡'}/>}
    {error && <><Notice message="执行卡归档暂时无法读取。" detail={error}/><button onClick={()=>setAttempt(v=>v+1)}>重试本页</button></>}
    {next && !error && <button disabled={busy} onClick={()=>setPage(next)}>加载更早的执行卡</button>}
  </section>
}
export function Cards({symbol,date,revision,professional=false}: Filter & {professional?:boolean}) {
  const latest = useRead(professional || !symbol ? null : SB+'/execution-cards?'+new URLSearchParams({symbol}),revision)
  if (professional) return <Archive key={[symbol,date,revision].join('/')} symbol={symbol} date={date}/>
  if (!symbol) return <Note text="选中标的后，这里会显示对应的最新操作建议。"/>
  const list = rows(latest.data?.items).filter(card=>card.symbol===symbol && onDate(card.created_at,date))
  return <section className="research-panel"><h3>最新模拟执行卡</h3>
    {latest.error && <Notice message="暂时无法读取本标的的操作建议。" detail={latest.error}/>}{!latest.error && !Array.isArray(latest.data?.items) &&
      <Note text={latest.data?'执行卡列表未读取':'正在读取执行卡…'}/>}{!latest.error && Array.isArray(latest.data?.items) && !list.length && <Note text="没有匹配的最新执行卡"/>}
    {list.map(card=><CardSummary key={scalar(card.card_id)} card={card}/>)}
  </section>
}
const roles: Record<string,string> = {evidence_service:'程序证据',market_analyst:'行情分析',fundamental_analyst:'基本面分析',
  news_announcement_analyst:'新闻公告',counter_reviewer:'反证评审',synthesizer:'综合裁决'}
function toolStatus(ok:unknown,fallback:string){
  if(ok===true)return '完成'
  if(ok===false)return '失败'
  return fallback
}
function remaining(end:number,now:number){
  if(!Number.isFinite(end))return '期限未知'
  return end>now?'剩余 '+Math.ceil((end-now)/1000)+' 秒':'已到期，等待执行回执'
}
function Tools({trace}: {trace: unknown}) {
  return <ul>{rows(trace).map((t,i)=><li key={i}>{label(t.label || t.tool)} · {toolStatus(t.ok,label(t.status))} · {label(t.summary || t.code || t.source)}{(t.elapsed_ms ?? null)!==null && ' · '+scalar(t.elapsed_ms)+' ms'}</li>)}</ul>
}
export function Traces({symbol,date,revision,onSelect}: Filter & Selection) {
  const {data,error} = useRead(SB+'/dispatch-tasks?limit=100',revision)
  const tasks = rows(data?.items).filter(t=>(!symbol || values(t.symbols).includes(symbol)) && onDate(t.created_at,date))
  return <section className="research-panel"><h3>联席研究辩论轨迹</h3>
    {error && <Notice message="暂时无法读取联席研究任务。" detail={error}/>}{!error && !Array.isArray(data?.items) && <Note text={data?'任务列表未读取':'正在读取研究任务…'}/>}{!error && Array.isArray(data?.items) &&
      !tasks.length && <Note text="最近任务中没有匹配记录"/>}
    {tasks.map(t=><details className="research-card" key={scalar(t.task_id)}>
      <summary>{label(t.goal)} · {statusText(t.research_status || t.status)}</summary>
      <p>{label(t.task_id)} · {label(t.created_at)} · {label(t.stage)}</p>
      {values(t.symbols).filter(validSymbol).map(s=><button key={s} onClick={()=>onSelect(s)}>{s}</button>)}
      {t.error ? <Notice message="本次研究任务未能完成。" detail={label(t.error)}/> : null}
      {obj(t.result).research_detail ? <Note text={label(obj(t.result).research_detail)}/> : null}
      {!rows(t.role_trace).length && <Note text="暂无角色回执"/>}
      <ol className="research-timeline">{rows(t.role_trace).map(r=><li key={scalar(r.role_id)}>
        <strong>{roles[scalar(r.role_id)] || label(r.role_id)}</strong> · {statusText(r.status)}
        {r.claim ? <blockquote>{scalar(r.claim)}</blockquote> : null}
        <p>{label(r.summary || r.error_detail)}</p>
        <Details items={[['起止时间',[label(r.started_at),label(r.finished_at)].join(' → ')],['耗时（ms）',scalar(r.elapsed_ms)],
          ['依赖角色',values(r.depends_on).map(id=>roles[id]||id).join('、')],['证据',values(r.evidence_refs).join('；')]]}/>
        {r.summary && r.error_detail ? <p>{label(r.error_detail)}</p> : null}
        {rows(r.tool_trace_summary).length>0 && <details><summary>工具记录</summary><Tools trace={r.tool_trace_summary}/></details>}
      </li>)}</ol>
      {rows(obj(t.result).execution_cards).filter(entry=>!symbol || obj(entry.card).symbol===symbol).map(entry=>{
        const card=obj(entry.card)
        return <details key={scalar(card.card_id)}><summary>{label(card.symbol)} · 逐票裁决</summary>
          <Details items={[['裁决依据',scalar(card.rationale)],['分歧',Object.entries(obj(entry.disagreements)).map(([role,d])=>(roles[role]||role)+' · '+(directions[scalar(d)]||label(d))).join('；')],
            ['反证',values(card.counter_evidence).join('；')],['失效条件',values(card.invalidation_conditions).join('；')]]}/>
          {Object.entries(obj(card.role_views)).map(([role,raw])=>{
            const view=obj(raw)
            const claims=values(view.counter_items || view.items || view.counter_evidence)
            return <details key={role}><summary>{roles[role] || role}</summary>
              <p>{scalar(view.summary || view.rationale || view.evidence_gap || raw,'暂无观点正文')}</p>
              {claims.map((claim,i)=><blockquote key={i}>{claim}</blockquote>)}</details>
          })}
          <Preview card={card}/>
        </details>
      })}
    </details>)}
  </section>
}

type AccountProps = { state:Row; refreshAccount:()=>Promise<Row> }
function Decisions({state,refreshAccount}:AccountProps) {
  const team = obj(obj(state.local_sandbox).multi_agent)
  const proposals = rows(team.pending_proposals).filter(p=>p.status==='PENDING')
  const cooldowns = rows(team.scheduled_cooldowns).filter(p=>p.status==='PENDING')
  const [busy,setBusy] = useState(false)
  const [notice,setNotice] = useState('')
  const [detail,setDetail] = useState('')
  const [now,setNow] = useState(Date.now)
  const hasPending = cooldowns.length>0
  const deadlines = cooldowns.map(p=>Date.parse(scalar(p.expires_at)))
  const expired = cooldowns.filter((_,i)=>deadlines[i]<=now).map(p=>scalar(p.cooldown_id)).sort().join('|')
  useEffect(()=>{
    if(!hasPending) return
    setNow(Date.now())
    const timer=window.setInterval(()=>setNow(Date.now()),1000)
    return ()=>window.clearInterval(timer)
  },[hasPending])
  useEffect(()=>{
    if(!expired) return
    let active=true
    void refreshAccount().catch(e=>{if(active) {setNotice('冷静期已到，暂未读到执行状态。');setDetail(errorText(e))}})
    return ()=>{active=false}
  },[expired,refreshAccount])
  async function decide(path:string, body:Row) {
    if (busy) return
    setBusy(true)
    setNotice('');setDetail('')
    try {
      const r = await post(path,body)
      if (!r.status || (body.cooldown_id ? r.cooldown_id!==body.cooldown_id : obj(r.proposal).proposal_id!==body.proposal_id)) throw new Error('操作回执未确认')
      setNotice([scalar(body.proposal_id || body.cooldown_id),statusText(r.status),scalar(r.summary),scalar(obj(r.order).order_id)].filter(Boolean).join(' · '))
    } catch(e) { setNotice('未取得本次操作的确认，请核对账户状态。');setDetail(errorText(e)) }
    try { await refreshAccount() }
    catch(e) { setNotice(previous=>[previous,'账户状态暂未刷新。'].filter(Boolean).join(' '));setDetail(previous=>[previous,errorText(e)].filter(Boolean).join('\n')) }
    finally {setBusy(false)}
  }
  const proposalPath = WB+'/local_sandbox_proposal_decide'
  return <section className="research-decisions" aria-label="模拟提案与冷静期">
    {proposals.map(p=><article className="research-card" key={scalar(p.proposal_id)}>
      <strong>待确认模拟提案 · {label(p.symbol)} · {sideText(p.side)}</strong>
      <p>{label(p.rationale)}</p>
      <p>{label(p.quantity)} 股 · 限价 {label(p.limit_price)} 元</p>
      {values(obj(p.risk_check).notes).map((note,i)=><p key={i}>{note}</p>)}
      <button disabled={busy} onClick={()=>void decide(proposalPath,{proposal_id:p.proposal_id,decision:'APPROVE'})}>确认模拟委托</button>
      <button disabled={busy} onClick={()=>void decide(proposalPath,{proposal_id:p.proposal_id,decision:'DISMISS'})}>拦截提案</button>
    </article>)}
    {cooldowns.map((p,i)=><article className="research-card" key={scalar(p.cooldown_id)}>
      <strong>冷静期 · {label(obj(p.order).symbol)}</strong><p>{label(p.summary)}</p>
      <details className="research-hint"><summary title="截止前可拦截本次模拟委托">冷静期如何生效？</summary>
        <p>截止前可拦截本次委托。到期后，调度器复核行情、额度和任务状态，通过风控后才会提交模拟委托。</p>
      </details>
      <p>截止 {label(p.expires_at)} · {remaining(deadlines[i],now)} · {label(p.cooldown_id)}</p>
      <button disabled={busy} onClick={()=>void decide(SB+'/scheduled-tasks/cooldowns/cancel',{cooldown_id:p.cooldown_id})}>拦截冷静期委托</button>
    </article>)}
    {notice && <Notice message={notice} detail={detail}/>}
  </section>
}

async function streamChat(body:Row, parent:AbortSignal, update:(event:Row)=>void) {
  const limit=deadline(parent,20000)
  try {return await consumeChat(body,limit.signal,update,limit.reset)}
  catch(error){limit.signal.throwIfAborted();throw error}
  finally {limit.close()}
}
async function consumeChat(body:Row, signal:AbortSignal, update:(event:Row)=>void,heartbeat:()=>void) {
  const response = await fetch(SB+'/chat/stream',{method:'POST',signal,credentials:'same-origin',redirect:'error',cache:'no-store',
    headers:{'Content-Type':'application/json',Accept:'text/event-stream','X-AQN-CSRF':token()},body:JSON.stringify(body)})
  if (!response.ok) await readResponse(response)
  if (!response.body || !response.headers.get('content-type')?.startsWith('text/event-stream')) throw new Error('SANDBOX_CHAT_STREAM_INVALID')
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  try {
    while (true) {
      const {value,done} = await reader.read()
      buffer += decoder.decode(value,{stream:!done})
      let boundary
      while ((boundary=/\r?\n\r?\n/.exec(buffer))) {
        const frame = buffer.slice(0,boundary.index)
        if(/^(?:data:|:)/m.test(frame)) heartbeat()
        buffer = buffer.slice(boundary.index+boundary[0].length)
        const lines = frame.split(/\r?\n/).filter(line=>line.startsWith('data:')).map(line=>line.slice(5).trimStart())
        if (!lines.length) continue
        const event = obj(JSON.parse(lines.join('\n')))
        const name = frame.split(/\r?\n/).find(line=>line.startsWith('event:'))?.slice(6).trim()
        if (name && event.type && name !== event.type) throw new Error('研究进度事件不一致')
        if (name) event.type = name
        if (event.type==='cancelled') return null
        if (event.type==='final') {
          return terminalResult(obj(event.result))
        }
        update(event)
      }
      if (done) throw new Error('SANDBOX_CHAT_STREAM_INTERRUPTED')
      if (buffer.length>2000000) throw new Error('SANDBOX_CHAT_STREAM_INVALID')
    }
  } finally {await reader.cancel().catch(()=>{}); reader.releaseLock()}
}
const shortcuts = [
  {title:'每日持仓体检',detail:'查看持仓变化、集中度和风险提示',icon:Activity},
  {title:'帮我挑强势机会',detail:'筛选近期强势标的并查看入选依据',icon:Search},
  {title:'设个自动盯盘',detail:'选择关注标的、监测条件和提醒时间',icon:Bell},
  {title:'复盘最近盈亏',detail:'结合模拟成交与持仓回顾盈亏来源',icon:History},
]
function streamLabel(e:Row) {
  const tool=/[\u3400-\u9fff]/.test(str(e.label)) ? str(e.label) : '研究工具'
  switch(e.type) {
    case 'dispatch_routed': return '已安排本次研究'
    case 'synthesis_start': return '正在汇总研究结果'
    case 'tool_start': return '正在调用 · '+tool
    case 'tool_end': return [tool,toolStatus(e.ok,'已返回'),(e.elapsed_ms ?? null)===null?'':scalar(e.elapsed_ms)+' 毫秒'].filter(Boolean).join(' · ')
    default: return ''
  }
}
const threadRequest = (action:string,params:Row,signal?:AbortSignal)=>post(WB+'/home_thread_'+action,{scope:'sandbox',...params},signal)
export function Chat({symbol,professional,onSelect,state,refreshAccount,selectionVersion,onResearch}: {symbol:string;professional:boolean;selectionVersion:{current:number};onResearch:(symbol?:string)=>void} & Selection & AccountProps) {
  const sandbox=obj(state.local_sandbox)
  const account=str(sandbox.account_id)
  const disabled=[sandbox.status,sandbox.code,sandbox.error].some(value=>value==='DISABLED'||value==='SANDBOX_NOT_ENABLED')
  const [threads,setThreads] = useState<Row[]>([])
  const [thread,setThread] = useState('')
  const [history,setHistory] = useState<Row[]>([])
  const [drafts,setDrafts] = useState<Row[]>([])
  const [listed,setListed] = useState(false)
  const [version,setVersion] = useState(0)
  const [checkConfig,setCheckConfig]=useState(false)
  const [listVersion,setListVersion] = useState(0)
  const [listError,setListError] = useState('')
  const [historyError,setHistoryError] = useState('')
  const [ready,setReady] = useState(false)
  const [input,setInput] = useState('')
  const [openedReadOnly,setOpenedReadOnly]=useState(false)
  const readOnly=openedReadOnly || threads.some(row=>row.thread_id===thread && row.read_only===true)
  const [busy,setBusy] = useState(false)
  const [message,setMessage] = useState('')
  const [diagnostic,setDiagnostic] = useState('')
  const [events,setEvents] = useState<string[]>([])
  const [sending,setSending] = useState('')
  const [latest,setLatest] = useState('')
  const [finalTurn,setFinalTurn] = useState<FinalTurn|null>(null)
  const [pendingOrder,setPendingOrder] = useState(false)
  const [toolCodes,setToolCodes] = useState<string[]>([])
  const [handled,setHandled] = useState(()=>new Set<string>())
  const active = useRef<AbortController|null>(null)
  const uncertainCreation = useRef(false)
  useEffect(()=>()=>{active.current?.abort();active.current=null},[])
  useEffect(()=>{
    const c = new AbortController()
    setListError('')
    setListed(false)
    if(disabled)return
    void threadRequest('list',{include_roles:true},c.signal).then(r=>{
      if (!Array.isArray(r.items)) throw new Error(str(r.code || r.error || r.status,'会话列表未读取'))
      if (c.signal.aborted) return
      const list = rows(r.items)
      setThreads(list)
      setThread(prev=>prev || scalar(list.find(t=>!t.read_only)?.thread_id))
      setListed(true)
    }).catch(e=>{if (!c.signal.aborted) setListError(errorText(e))})
    return ()=>c.abort()
  },[listVersion,disabled])
  useEffect(()=>{
    setHistoryError('');setReady(false)
    if (!thread || disabled) return
    const c = new AbortController()
    void threadRequest('open',{thread_id:thread,limit:80},c.signal).then(r=>{
      if (obj(r.thread).thread_id!==thread || !Array.isArray(r.items)) throw new Error('会话响应未确认')
      if (!c.signal.aborted) {
        setHistory(rows(r.items))
        setOpenedReadOnly(obj(r.thread).read_only===true)
        setDrafts(rows(obj(r.thread).pending_confirmations).filter(row=>row.status==='draft' && !row.continuation_card && (row.card_key || row.id)))
        setReady(true)
      }
    }).catch(e=>{if (!c.signal.aborted) setHistoryError(errorText(e))})
    return ()=>c.abort()
  },[thread,version,disabled])
  function selectThread(id:string) {
    if(id===thread) return
    setOpenedReadOnly(false)
    setCheckConfig(false)
    setThread(id);setLatest('');setFinalTurn(null);setEvents([]);setToolCodes([]);setMessage('');setDiagnostic('');setSending('');setInput('');setReady(false);setHistory([]);setDrafts([])
    const s=scalar(threads.find(t=>t.thread_id===id)?.instrument_id)
    if(validSymbol(s)) onSelect(s)
  }
  async function create() {
    if (active.current) return
    const title=window.prompt('会话名称','新投研会话')?.trim()
    if(!title)return
    const c=new AbortController()
    active.current=c;setBusy(true);setMessage('');setDiagnostic('')
    try {
      const r=await threadRequest('create',{title:title.trim(),...(symbol?{instrument_id:symbol}:{})},c.signal)
      const id=scalar(obj(r.thread).thread_id)
      if (!id) throw new Error('会话创建未确认')
      if (c.signal.aborted) return
      setListed(false);selectThread(id);setListVersion(v=>v+1)
    } catch(e) {if (!c.signal.aborted) {setMessage('会话创建未确认，请先重读会话列表');setDiagnostic(errorText(e));setListVersion(v=>v+1)}}
    finally {if(active.current===c){active.current=null;setBusy(false)}}
  }
  async function ensureThread(signal:AbortSignal) {
    if(thread){
      if(readOnly || !threads.some(row=>row.thread_id===thread))throw new Error('当前会话不可写')
      return thread
    }
    let found=threads.find(t=>!t.read_only)
    if (uncertainCreation.current) {
      const existing=await threadRequest('list',{include_roles:true},signal)
      if (!Array.isArray(existing.items)) throw new Error('会话列表未读取')
      found=rows(existing.items).find(t=>!t.read_only)
    }
    if (!found) {
      uncertainCreation.current=true
      const created=await threadRequest('create',{title:'私人投研助理'},signal)
      found=obj(created.thread)
    }
    const id=scalar(found.thread_id)
    if (!id || found.read_only) throw new Error('会话创建未确认')
    uncertainCreation.current=false
    setThreads(prev=>[found!,...prev.filter(t=>t.thread_id!==id)])
    setThread(id)
    return id
  }
  const cards=confirmationCards(thread,history,drafts,finalTurn,handled)
  const card=structuredCard(cards.result,account,thread)
  const fullAuto=card?.action==='full_auto' || card?.action==='undo_full_auto'
  const storageKey=JSON.stringify(['qv.v4.handled',account,sandbox.ledger_generation,thread,card?.key])
  function consumed(){try{return localStorage.getItem(storageKey)==='1'}catch{return false}}
  function dismiss(){
    if(!card || readOnly)return
    setHandled(prev=>new Set(prev).add(JSON.stringify([thread,card.key])))
    try{localStorage.setItem(storageKey,'1')}catch{setMessage('本次处理状态仅在当前页面保留')}
  }
  async function confirmCard(){
    if(!card || !canSend || active.current || consumed() || isStopped(state))return
    if(fullAuto && !window.confirm(`${card.title}？\n账户：${account}\n${card.terms}\n${card.message}\n编号：${card.draftId}`))return
    setCheckConfig(false)
    const controller=new AbortController()
    active.current=controller;setBusy(true);setMessage('');setDiagnostic('')
    let writing=false
    try{
      const next=await refreshAccount()
      const current=obj(next.local_sandbox)
      if(current.account_id!==account || current.ledger_generation!==sandbox.ledger_generation || isStopped(next))throw new Error('账户已变化或急停已锁定')
      const opened=await threadRequest('open',{thread_id:thread,limit:80},controller.signal)
      const last=rows(opened.items).at(-1)
      const fresh=structuredCard(obj(obj(last?.evidence).sandbox_chat_result),account,thread)
      if(obj(opened.thread).thread_id!==thread || obj(opened.thread).read_only || last?.sender_type!=='AGENT' || !fresh || JSON.stringify(fresh)!==JSON.stringify(card) || consumed()){
        setFinalTurn(null)
        throw new Error('草稿已失效，请核对最新会话')
      }
      if(card.action==='rule'){
        active.current=null
        await act({message:card.message,route_mode:'auto'},false,false,card.key)
        return
      }
      writing=true
      const undo=card.action==='undo_config' || card.action==='undo_full_auto'
      const autopilot=fullAuto?{enabled:true,execution_mode:'FULL_AUTO'}:cards.result.autopilot
      const receipt=undo?await post(SB+'/actions/undo',{receipt_id:card.draftId,confirmed:true},controller.signal):await post(WB+'/local_sandbox_team_config',{autopilot},controller.signal)
      if(undo ? receipt.status!=='UNDONE' || obj(receipt.receipt).receipt_id!==card.draftId : receipt.status!=='SAVED')throw new Error('配置回执未确认')
      setMessage('模拟配置已确认');dismiss()
    }catch(error){
      const status=obj(error).status
      setCheckConfig(writing)
      if(writing && (status===400 || status===409)){
        setMessage('配置被拒绝：'+errorText(error))
        return
      }
      setDiagnostic(errorText(error))
      if(!writing){setMessage('无法确认此草稿');return}
      dismiss()
      const interrupted=error instanceof TypeError || (error instanceof Error && ['TimeoutError','AbortError','NetworkError'].includes(error.name))
      setMessage(interrupted?'配置结果未知，请核对当前设置':'配置回执未确认，请核对当前设置：'+errorText(error))
    }finally{
      if(active.current===controller){
        active.current=null;setBusy(false);setReady(false);setVersion(value=>value+1)
        if(writing)void refreshAccount().catch(error=>setDiagnostic(errorText(error)))
      }
    }
  }
  async function act(request:Row,order=false,fromComposer=false,source='') {
    const text=str(request.message).trim()
    if (active.current || readOnly || disabled || (!order && !text) || !listed || (thread && !ready)) return
    const startedAt=selectionVersion.current
    const c=new AbortController()
    active.current=c;setBusy(true);setPendingOrder(order);setSending(order?'正在提交模拟委托…':text);setMessage('');setDiagnostic('');setLatest('');setEvents([]);setToolCodes([])
    let attempted=false
    try {
      const id=await ensureThread(c.signal)
      c.signal.throwIfAborted()
      attempted=true
      const payload={...request,thread_id:id}
      let sentKey=''
      const sandbox=obj(state.local_sandbox)
      const scope=JSON.stringify([sandbox.account_id,sandbox.ledger_generation,id])
      const r=await withChatKey(scope,order?'order':'chat',payload,async body=>{
        sentKey=str(body.command_key)
        if (order) {
          const receipt=await post(WB+'/local_sandbox_submit_order',body,c.signal)
          if (receipt.thread_id!==id || receipt.chat_command_key!==request.chat_command_key) throw new Error('委托回执与原草稿不匹配')
          terminalResult(receipt)
          if (!obj(receipt.order).order_id) throw new Error('未收到模拟委托编号')
          return receipt
        }
        return streamChat(body,c.signal,event=>{
          const s=streamLabel(event)
          if(s && !c.signal.aborted) setEvents(prev=>[...prev,s])
          const diagnostic=[event.tool,event.source,event.code].map(value=>str(value)).filter(Boolean).join(' · ')
          if(diagnostic && !c.signal.aborted) setToolCodes(prev=>[...prev,diagnostic])
        }).then(result=>{
          if(result && ((result.thread_id && result.thread_id!==id) || (result.command_key && result.command_key!==sentKey) ||
            (['CANDIDATE_CONFIRM','ACTION_CONFIRM'].includes(str(result.kind)) && (result.thread_id!==id || result.command_key!==sentKey)))) {
            throw new Error('聊天回执与当前会话请求不匹配')
          }
          return result
        })
      })
      if (!r) {setMessage('本次研究已停止');return}
      const {sandbox:_sandbox,multi_agent:_team,...visible}=r
      setFinalTurn({thread:id,key:sentKey,previous:lastAgentResult(history).identity,result:visible})
      if(source) setHandled(prev=>new Set(prev).add(JSON.stringify([id,source])))
      setLatest(order && r.status==='CANCELLED'?'模拟委托已受理，当前已撤销 · '+str(obj(r.order).order_id):scalar(r.summary || r.reply));if (fromComposer) setInput('')
      const symbols=Array.from(new Set([scalar(r.symbol),...rows(r.runs || r.per_symbol_results).map(row=>scalar(row.symbol))].filter(validSymbol)))
      if(!c.signal.aborted)onResearch(symbols.length===1 && startedAt===selectionVersion.current?symbols[0]:undefined)
    } catch(e) {
      if(active.current===c) {
        if(!attempted)setMessage('未能打开助理会话，请重读会话列表。')
        else setMessage(confirmedFailure(e)?rejectionMessage(e):
          '尚未取得最终回执。请核对会话记录，重试相同操作会沿用原请求编号。')
        setDiagnostic(errorText(e))
        if (!attempted) setListVersion(v=>v+1)
      }
    }
    finally {
      if(active.current===c){
        active.current=null;setBusy(false);setSending('');setReady(false);setVersion(v=>v+1)
        void refreshAccount().catch(e=>{setMessage(previous=>[previous,'账户状态暂未刷新，请重新读取。'].filter(Boolean).join(' '));setDiagnostic(previous=>[previous,errorText(e)].filter(Boolean).join('\n'))})
      }
    }
  }
  const canSend=!disabled && listed && !busy && !readOnly && (!thread || (ready && threads.some(row=>row.thread_id===thread)))
  const sendText=(text:string)=>act({message:text,route_mode:'auto',...(symbol?{symbol}:{})},false,true)
  async function activate(){
    if(busy || isStopped(state))return
    setBusy(true);setMessage('')
    try{await enableSandbox(state,refreshAccount);setListVersion(value=>value+1)}
    catch(error){setMessage(errorText(error))}finally{setBusy(false)}
  }
  if(disabled || /SANDBOX_NOT_ENABLED|DISABLED/.test(listError))return <section className="research-chat"><article className="welcome">
    <h2>启用本地模拟账户</h2><p>用模拟资金开始投研对话，不连接真实券商。</p>
    <button disabled={busy || isStopped(state)} onClick={activate}>启用本地模拟账户</button>
    {isStopped(state) && <p>急停已锁定，暂不可启用</p>}{message && <Notice message={message}/>}
  </article></section>
  let emptyLabel='正在读取会话…'
  if(thread && ready)emptyLabel='本会话暂无消息'
  if(!thread && listed)emptyLabel='选择下方场景或直接提问即可开始'
  return <section className="research-chat">
    <header className="thread-bar"><select aria-label="当前会话" value={thread} disabled={busy || !threads.length} onChange={event=>selectThread(event.target.value)}>
      {!thread && <option value="">当前会话 · 自动开启</option>}
      {[true,false].map(role=><optgroup key={String(role)} label={role?'常驻投研角色':'用户会话'}>
        {threads.filter(row=>scalar(row.thread_id).startsWith('role:')===role).map(row=><option key={scalar(row.thread_id)} value={scalar(row.thread_id)}>{label(row.title || row.thread_id)}{row.read_only?' · 只读':''}</option>)}
      </optgroup>)}
    </select><button disabled={busy} onClick={create}>＋ 新建</button></header>
    <div className="chat-scroll">
    {readOnly && <aside>历史记录，仅供查看 <button disabled={busy} onClick={create}>新建会话继续讨论</button></aside>}
    {listError && <><Notice message="暂时无法读取会话列表。" detail={listError}/><button onClick={()=>setListVersion(v=>v+1)}>重读会话</button></>}
    {historyError && <><Notice message="当前会话记录读取失败。" detail={historyError}/><button onClick={()=>setVersion(v=>v+1)}>重读消息</button></>}
    <div className="research-messages" aria-label="会话消息">
      {!history.length && !historyError && <div>{!thread && listed && <strong>今天想研究什么？</strong>}<Note text={emptyLabel}/></div>}
      {history.map((row,i)=>{
        const result=obj(obj(row.evidence).sandbox_chat_result)
        return <article className={'research-message '+(row.sender_type==='USER'?'from-user':'from-agent')} key={scalar(row.message_id)||i}>
          <header><strong>{str(row.sender_name,row.sender_type==='USER'?'你':'投研助手')}</strong> <time>{scalar(row.created_at)}</time></header>
          <Markdown text={scalar(row.content)}/>
          {professional && rows(result.tool_trace).length>0 && <details><summary>工具调用记录</summary><Tools trace={result.tool_trace}/></details>}
        </article>
      })}
      {sending && <p className="research-message from-user">{sending}</p>}
      {latest && !history.some(m=>m.sender_type==='AGENT' && m.content===latest) && <Markdown text={latest}/>}
    </div>
    {card && !consumed() && (cards.immediate || history.at(-1)?.sender_type==='AGENT') && <article className="research-card">
      <strong>{card.title}</strong><p>{card.terms}</p><p>{card.message || card.draftId}</p>
      {fullAuto && <p>模拟账户：{account} · 编号：{card.draftId}</p>}
      <button disabled={!canSend || isStopped(state)} onClick={confirmCard}>{fullAuto?card.title:'确认'}</button> <button disabled={!canSend} onClick={dismiss}>取消</button>
    </article>}
    {thread && <CandidateForm key={thread+cards.identity} result={cards.candidate} busy={!canSend} onSend={body=>void act(body,false,false,cards.identity)}/>}
    {cards.orders.map(draft=>{
      const key=str(draft.card_key || draft.id)
      return <DraftForm key={[thread,key,draft.quantity,draft.limit_price].join('/')} draft={draft} busy={!canSend}
        onSubmit={body=>void act(body,true,false,key)} onDismiss={()=>void act({message:'取消待确认委托',route_mode:'auto',source_card_key:key,card_decision:'dismiss_order',implicit_confirmation:true},false,false,key)}/>
    })}
    {cards.cancelOrders.command_key ? <section className="research-card"><strong>待确认撤销模拟挂单</strong>
      <ul>{rows(cards.cancelOrders.orders).map(row=><li key={str(row.order_id)}>{label(row.symbol)} · {label(row.order_id)}</li>)}</ul>
      <button disabled={!canSend} onClick={()=>void act({message:'确认撤销所列挂单',route_mode:'auto',
        card_decision:'cancel_orders',implicit_confirmation:true,source_card_key:cards.identity},false,false,cards.identity)}>确认撤销所列挂单</button>
    </section> : null}
    {events.length>0 && <details open={busy || undefined}><summary>研判过程 · {events.length} 条</summary><ol className="research-timeline">{events.map((s,i)=><li key={i}>{s}</li>)}</ol></details>}
    {toolCodes.length>0 && <details><summary>查看工具诊断</summary><pre>{toolCodes.join('\n')}</pre></details>}
    {message && <Notice message={message} detail={diagnostic}/>}
    {checkConfig && <button disabled={busy} onClick={()=>{setReady(false);setVersion(value=>value+1);void refreshAccount().catch(error=>setDiagnostic(errorText(error)))}}>重新核对账户与会话</button>}
    {!readOnly && <Decisions state={state} refreshAccount={refreshAccount}/>}
    </div>
    <div className="research-shortcuts">{shortcuts.map(({title:caption,detail,icon:Icon})=><button key={caption} disabled={!canSend} onClick={()=>{setInput(caption);void sendText(caption)}}>
      <Icon size={18} aria-hidden="true"/><span><strong>{caption}</strong><small>{detail}</small></span>
    </button>)}</div>
    <form onSubmit={e=>{e.preventDefault();void sendText(input.trim())}} className="research-composer"><label>发送给当前会话{symbol?' · '+symbol:''}
      <textarea required maxLength={2000} value={input} disabled={!canSend} onChange={e=>setInput(e.target.value)} placeholder="输入投研问题…"/></label>
      <button disabled={!canSend || !input.trim()}>发送</button>
      {sending && !pendingOrder && <button type="button" onClick={()=>active.current?.abort()}>停止生成</button>}
    </form>
  </section>
}
