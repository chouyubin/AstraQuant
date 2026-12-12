import { useEffect, useState } from 'react'

export type Row = Record<string, unknown>
export const SB = '/api/local-sandbox'
const record = (value: unknown): value is Row => !!value && typeof value === 'object' && !Array.isArray(value)
export const obj = (value: unknown): Row => record(value) ? value : {}
export const rows = (value: unknown): Row[] => Array.isArray(value) ? value.filter(record) : []
export const str = (value: unknown, fallback = ''): string => typeof value === 'string' || typeof value === 'number' ? String(value) : fallback
export function number(value: unknown) {
  if ((typeof value !== 'number' && typeof value !== 'string') || String(value).trim() === '') return null
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}
let csrf = ''
export function setToken(value: string) {
  if (typeof value !== 'string' || !value.trim()) throw new Error('页面校验已失效，请刷新后重试')
  csrf = value
}
export function token() {
  if (!csrf) throw new Error('登录校验已失效，请刷新工作台')
  return csrf
}
export function deadline(parent:AbortSignal|null|undefined, milliseconds:number) {
  const controller=new AbortController()
  const abort=()=>controller.abort(parent?.reason)
  if(parent?.aborted) abort()
  else parent?.addEventListener('abort',abort,{once:true})
  let timer:number
  function reset(){
    window.clearTimeout(timer)
    timer=window.setTimeout(()=>controller.abort(new DOMException('请求超时','TimeoutError')),milliseconds)
  }
  reset()
  return {signal:controller.signal,reset,close(){window.clearTimeout(timer);parent?.removeEventListener('abort',abort)}}
}
export async function readResponse(response:Response):Promise<Row> {
  const text=await response.text()
  let body:unknown
  try {body=JSON.parse(text)} catch {
    if(response.ok) throw new Error('服务未返回有效 JSON')
  }
  if(!response.ok){
    const detail=obj(body)
    const message=[...new Set([detail.error,detail.code,detail.message,detail.detail].map(value=>str(value)).filter(Boolean))].join(' · ') || response.statusText
    throw Object.assign(new Error(`HTTP ${response.status} ${message}`),{status:response.status,body})
  }
  if(!record(body)) throw new Error('服务未返回有效记录')
  return body
}
async function request(path: string, init: RequestInit, timeout=15000): Promise<Row> {
  if (!path.startsWith('/api/')) throw new Error('请求地址无效')
  const limit=deadline(init.signal,timeout)
  try {
    const response=await fetch(path,{...init,signal:limit.signal,credentials:'same-origin',redirect:'error',cache:'no-store'})
    return await readResponse(response)
  } catch(error){limit.signal.throwIfAborted();throw error}
  finally {limit.close()}
}
export const isStopped=(state:Row)=> (obj(state.scheduler).emergency_stop ?? null)!==null
export async function enableSandbox(state:Row,refresh:()=>Promise<Row>){
  if(isStopped(state)) throw new Error('当前无法启用模拟账户')
  const receipt=await post('/api/workbench/local_sandbox_enable',{})
  if(receipt.status!=='ACTIVE') throw new Error('沙盒操作回执未确认')
  const next=await refresh()
  if(isStopped(next) || obj(next.local_sandbox).status!=='ACTIVE') throw new Error('沙盒状态已变化，请核对')
  return '沙盒已启用'
}
export const get = (path: string, signal?: AbortSignal) => request(path, {signal})
export function post(path: string, body: Row, signal?: AbortSignal) {
  const readOnly=body.action==='list' || /\/(home_thread_list|home_thread_open|local_sandbox_history|personal-weixin\/status|analytics|symbols\/resolve|preview)$/.test(path)
  return request(path, {
    method: 'POST', signal, headers: { 'Content-Type': 'application/json', 'X-AQN-CSRF': token() }, body: JSON.stringify(body)
  },readOnly?15000:20000)
}
export const errorText = (e: unknown) => e instanceof Error ? e.message : String(e)

export function useRead(path: string | null, revision = 0) {
  const [result, setResult] = useState<{path: string|null; revision:number; data:Row|null; error:string}>()
  useEffect(() => {
    if (!path) return
    const controller = new AbortController()
    get(path, controller.signal).then(data => {
      if (!controller.signal.aborted) setResult({path, revision, data, error:''})
    }, e => {
      if (!controller.signal.aborted) setResult({path, revision, data:null, error:errorText(e)})
    })
    return () => controller.abort()
  }, [path, revision])
  return result && result.path === path && result.revision === revision ? result : {data:null, error:''}
}
