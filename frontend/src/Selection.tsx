import { useEffect, useRef, useState } from 'react'
import { Search } from 'lucide-react'
import { SB, post, rows, str, errorText, type Row } from './api'
import { Notice } from './Notice'

export const validSymbol = (s:string) => /^\d{6}\.(SH|SZ|BJ)$/.test(s)
export function Selection({symbols,value,onSelect}:{symbols:Row[];value:string;onSelect:(s:string)=>void}) {
  const [input,setInput]=useState('')
  const [choices,setChoices]=useState<Row[]>([])
  const [message,setMessage]=useState('')
  const [error,setError]=useState('')
  const request=useRef<AbortController|null>(null)
  const version=useRef(0)
  useEffect(()=>()=>{request.current?.abort()},[])
  function clear() {
    ++version.current
    request.current?.abort()
    setChoices([]);setMessage('');setError('')
  }
  function choose(s:string) { clear();setInput('');onSelect(s) }
  async function search() {
    clear()
    const keyword=input.trim()
    if (!keyword) return
    const stamp=version.current
    const controller=new AbortController()
    request.current=controller
    setMessage('正在搜索…')
    try {
      const data=await post(SB+'/symbols/resolve',{keyword,limit:8},controller.signal)
      if (stamp!==version.current || controller.signal.aborted) return
      if (!Array.isArray(data.candidates)) throw new Error('未读到搜索结果')
      const matches=rows(data.candidates).filter(x=>validSymbol(str(x.symbol)))
      if(matches.length===1) choose(str(matches[0].symbol))
      else {setChoices(matches);setMessage(matches.length?'':'没有找到匹配证券')}
    } catch(e) {if (stamp===version.current && !controller.signal.aborted){setMessage('');setError(errorText(e))}}
  }
  function chip(row:Row) {
    const code=str(row.symbol)
    return <button key={code} type="button" aria-pressed={value===code} onClick={()=>choose(code)}>{str(row.name)} <small>{code}</small></button>
  }
  return <div className="selection"><form onSubmit={e=>{e.preventDefault();void search()}}>
    <Search size={16}/><input aria-label="证券名称或代码" placeholder="搜索名称或代码" value={input} onChange={e=>{clear();setInput(e.target.value)}}/>
    <button type="submit" disabled={!input.trim()}>查找</button></form>
    <div className="chip-list">{symbols.slice(0,8).map(chip)}</div>
    {error && <Notice message="暂时无法搜索证券，请重试" detail={error}/>}
    {(message || choices.length>0) && <div role="status" className="search-results">{message}{choices.map(chip)}</div>}
  </div>
}
