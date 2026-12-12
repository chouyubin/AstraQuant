import { useState, type FormEvent } from 'react'
import { obj, rows, str, type Row } from './api'
import { completeCommandIntent, retryCommandKey } from '../../src/aq_next/static/js/terminal/command.js'

export class ChatRejected extends Error {}
export function structuredCard(result:Row,account:string,thread:string){
  const key=str(result.command_key)
  if(!key || !account || !thread || result.thread_id!==thread || (result.account_id && result.account_id!==account)) return null
  const draft=obj(result.confirmation)
  if(result.kind==='RULE_CONFIRM' || result.kind==='RULE_SCHEDULE_CONFIRM'){
    const prefix=result.kind==='RULE_CONFIRM'?'确认创建规则 ':'确认安排恢复 '
    const message=str(draft.confirmation_text)
    if(draft.account_id!==account || draft.session_id!==thread || !str(draft.draft_id) || message!==prefix+draft.draft_id)return null
    return {key,message,title:prefix.trim(),terms:str(result.summary),action:'rule',draftId:str(draft.draft_id)}
  }
  if(result.kind!=='ACTION_CONFIRM')return null
  if(result.action==='full_auto' || result.action==='undo_full_auto'){
    const undo=result.action==='undo_full_auto'
    if(undo && !str(result.receipt_id).trim())return null
    const patch=obj(result.autopilot)
    if(result.autopilot!==undefined && (patch.execution_mode!=='FULL_AUTO' || (patch.enabled!==undefined && patch.enabled!==true) || Object.keys(patch).some(field=>!['enabled','execution_mode'].includes(field))))return null
    return {key,message:'仅限本地模拟盘，开启后系统可自动提交模拟委托。',title:undo?'撤销并恢复全自动':'开启全自动',terms:str(result.summary),action:result.action,draftId:undo?str(result.receipt_id):key}
  }
  if(!['update_config','undo_config'].includes(str(result.action)))return null
  const undo=result.action==='undo_config'
  const patch=obj(result.autopilot)
  if(!Object.keys(patch).length || 'reset_circuit' in patch || (undo && !str(result.receipt_id)))return null
  return {key,message:'',title:undo?'确认撤销模拟配置':'确认更新模拟配置',terms:JSON.stringify(patch),action:str(result.action),draftId:str(result.receipt_id,key)}
}
export function sideText(side:unknown){
  if(side==='BUY')return '买入'
  if(side==='SELL')return '卖出'
  return '方向未知'
}
export type FinalTurn = { thread:string; key:string; previous:string; result:Row }
export function lastAgentResult(history:Row[]) {
  const agent=[...history].reverse().find(row=>row.sender_type==='AGENT')
  const result=obj(obj(agent?.evidence).sandbox_chat_result)
  return {result,identity:str(result.command_key || agent?.message_id || agent?.created_at)}
}
export function confirmationCards(thread:string,history:Row[],drafts:Row[],final:FinalTurn|null,handled:Set<string>) {
  const saved=lastAgentResult(history)
  // A later message or a matching persisted message supersedes the stream projection.
  const immediate=final?.thread===thread && final.previous===saved.identity && final.key!==saved.identity
  const result=immediate ? final.result : saved.result
  const visible=(key:unknown)=>!handled.has(JSON.stringify([thread,key]))
  const orders=drafts.filter(draft=>visible(draft.card_key || draft.id))
  const slip=obj(result.order)
  if(immediate && result.kind==='ACTION_CONFIRM' && result.action==='order' && result.command_key===final.key &&
    result.thread_id===thread && visible(final.key) && !orders.some(d=> (d.card_key || d.id)===final.key) &&
    /^\d{6}\.(SH|SZ|BJ)$/.test(str(slip.symbol)) && ['BUY','SELL'].includes(str(slip.side))) {
    orders.push({...slip,id:final.key,status:'draft'})
  }
  const available=visible(result.command_key || saved.identity) && (!result.thread_id || result.thread_id===thread)
  const candidate=available && result.kind==='CANDIDATE_CONFIRM' ? result : {}
  const cancelOrders=available && result.kind==='ACTION_CONFIRM' && result.action==='cancel_orders' && result.command_key ? result : {}
  return {orders,candidate,cancelOrders,identity:str(result.command_key,saved.identity),immediate,result:available?result:{}}
}
export function terminalResult(result:Row) {
  if (!Object.keys(result).length) throw new Error('SANDBOX_CHAT_RESULT_UNCONFIRMED')
  if ([result.code,result.error,result.detail,result.status].some(value=>str(value).includes('SANDBOX_CHAT_OUTCOME_PENDING'))) {
    throw new Error('SANDBOX_CHAT_OUTCOME_PENDING')
  }
  if(result.kind==='ACTION_RECEIPT' && result.action==='order_submitted' && obj(result.order).order_id &&
    result.status==='CANCELLED' && result.ok!==false && !result.error) return result
  const failure=result.error || result.ok===false || ['FAILED','REJECTED','CANCELLED'].includes(str(result.status))
  if (failure) {
    const reason=[result.summary || result.reply, result.detail || result.error || result.code || result.status].map(v=>str(v)).filter(Boolean).join(' · ')
    if (/SANDBOX_LEDGER_RECOVERY_REQUIRED|SANDBOX_CHAT_STREAM_FAILED|HOME_(?:CHAT|THREAD)_REQUEST_IN_PROGRESS/.test(reason)) throw new Error(reason)
    throw new ChatRejected(reason || '当前操作已被拒绝')
  }
  if (!result.kind && !result.status && !result.reply && !result.summary) throw new Error('SANDBOX_CHAT_RESULT_UNCONFIRMED')
  return result
}
export function confirmedFailure(e:unknown) {
  const status=obj(e).status
  return e instanceof ChatRejected || (typeof status==='number' && status>=400 && status<500 && status!==408 &&
    !/RECOVERY_REQUIRED|IN_PROGRESS|OUTCOME_UNKNOWN|SANDBOX_CHAT_OUTCOME_PENDING/.test(e instanceof Error?e.message:''))
}
export function rejectionMessage(e:unknown) {
  const code=e instanceof Error?e.message:String(e)
  if (/MODEL_CONFIGURATION_REQUIRED|SANDBOX_RESEARCH_MODEL_UNAVAILABLE/.test(code)) return '当前没有可用于本次研究的模型。请在设置中选择可用模型。'
  if (/AGENT_INVALID_RESPONSE/.test(code)) return '模型未返回可用结果。可缩小问题范围后重试。'
  if (/SANDBOX_CHAT_SELECTION_INVALID/.test(code)) return '候选选择未通过校验。请按本张卡片重新选择证券。'
  if (/SANDBOX_CHAT_ORDER_CARD_INVALID/.test(code)) return '这张委托草稿已发生变化。请核对当前会话中的最新数量和价格。'
  if (/SANDBOX_CHAT_MESSAGE_INVALID/.test(code)) return '消息未通过校验。请检查长度，并移除敏感信息后发送。'
  if (/CSRF_REJECTED/.test(code)) return '会话校验已失效。请刷新工作台后再操作。'
  if (/SANDBOX_NOT_ENABLED|HOME_CHAT_ACCOUNT_UNAVAILABLE/.test(code)) return '本地模拟账户尚未就绪。请先核对模拟账户状态。'
  return '本次请求未能完成。请核对会话和下方诊断后重试。'
}
export async function withChatKey(scope:string, operation:string, body:Row, send:(request:Row)=>Promise<Row|null>) {
  const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(JSON.stringify([scope,operation,body])))
  const intent='v4-chat-'+Array.from(new Uint8Array(digest),byte=>byte.toString(16).padStart(2,'0')).join('')
  const key=retryCommandKey(intent,body)
  try {
    const result=await send({...body,command_key:key})
    if (result) completeCommandIntent(intent,body)
    return result
  } catch(e) {
    if (confirmedFailure(e)) completeCommandIntent(intent,body)
    throw e
  }
}
export function CandidateForm({result,busy,onSend}:{result:Row;busy:boolean;onSend:(request:Row)=>void}) {
  const [dismissed,setDismissed]=useState(false)
  const [hint,setHint]=useState('')
  const candidates=rows(result.candidates).filter(row=>/^\d{6}\.(SH|SZ|BJ)$/.test(str(row.symbol)))
  const confirmation=obj(result.confirmation)
  if (result.kind!=='CANDIDATE_CONFIRM' || !confirmation.message || !candidates.length) return null
  if (dismissed) return <button type="button" disabled={busy} onClick={()=>setDismissed(false)}>重新选择候选证券</button>
  function submit(event:FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const selected=[...new Set([...new FormData(event.currentTarget).values()].map(String))]
    if (!selected.length || selected.length>12) {setHint('请选择 1 至 12 只候选证券');return}
    setHint('')
    onSend({...confirmation,selected_symbols:selected})
  }
  return <form className="research-card" onSubmit={submit}><fieldset disabled={busy}><legend>确认候选证券</legend>
    {candidates.map((row,i)=>{
      const query=str(row.query)
      const single=result.selection_mode==='single' || !!query && result.topic!==true
      return <label key={i}><input name={single?'pick:'+query:'picks'} type={single?'radio':'checkbox'} required={single} value={str(row.symbol)}/>
        {[query,str(row.name),str(row.symbol)].filter(Boolean).join(' · ')}</label>
    })}
    <button>确认所选证券</button><button type="button" onClick={()=>setDismissed(true)}>取消选择</button>
    {hint && <p role="status">{hint}</p>}
  </fieldset></form>
}
export function DraftForm({draft,busy,onSubmit,onDismiss}:{draft:Row;busy:boolean;onSubmit:(body:Row)=>void;onDismiss:()=>void}) {
  function submit(event:FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const data=new FormData(event.currentTarget)
    onSubmit({symbol:draft.symbol,side:draft.side,quantity:Number(data.get('quantity')),limit_price:String(data.get('price')),
      execution_mode:'IMMEDIATE_OR_PENDING',chat_command_key:draft.card_key || draft.id})
  }
  return <form className="research-card" onSubmit={submit}><fieldset disabled={busy}>
    <legend>待确认模拟委托 · {str(draft.symbol)} · {sideText(draft.side)}</legend>
    <label>股数 <input name="quantity" type="number" min="1" step="1" required defaultValue={str(draft.quantity)}/></label>
    <label>限价（元） <input name="price" type="number" min="0.001" step="any" required defaultValue={str(draft.limit_price)}/></label>
    <button type="submit">确认提交模拟委托</button><button type="button" onClick={onDismiss}>取消草稿</button>
  </fieldset></form>
}
