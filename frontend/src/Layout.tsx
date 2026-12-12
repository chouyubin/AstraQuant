import { useEffect, useRef, useState } from 'react'
import type { CSSProperties, PointerEvent, ReactNode } from 'react'
import { Columns2, GripVertical } from 'lucide-react'

export const presets = ['深度投研', '盘中盯盘', '策略与复盘'] as const
type Preset = typeof presets[number]
export type Widget = 'chat'|'market'|'cards'|'analytics'|'traces'|'memory'|'holdings'
const arrangements: Record<Preset, Widget[]> = {
  深度投研: ['chat','market','traces','cards','memory','analytics','holdings'],
  盘中盯盘: ['chat','market','holdings','cards','traces','analytics','memory'],
  策略与复盘: ['analytics','cards','memory','traces','holdings','market','chat']
}
type Layout = { version?:2; preset:Preset; order:Widget[]; wide:Widget[]; ratio:number; heights?: Partial<Record<Widget,number>> }
const fresh = (preset:Preset): Layout => ({version:2,preset, order:arrangements[preset],wide:preset==='策略与复盘'?['analytics']:[],ratio:52,heights:{}})
function restore(key:string): Layout {
  try {
    const saved = JSON.parse(localStorage.getItem(key) || 'null') as Layout|null
    if (saved && presets.includes(saved.preset) && Array.isArray(saved.order) && saved.order.length === 7 &&
      new Set(saved.order).size === 7 && saved.order.every(id=>arrangements.深度投研.includes(id)) &&
      Array.isArray(saved.wide) && saved.wide.every(id=>saved.order.includes(id)) && saved.ratio>=30 && saved.ratio<=70) {
      // Upgrade the previously auto-saved factory layout, keeping explicit personal layouts.
      const oldOrder = saved.preset === '深度投研' ? arrangements.深度投研 :
        ['market','holdings','chat','cards','traces','analytics','memory']
      if(!saved.version && !key.endsWith('.custom') && saved.preset!=='策略与复盘' && saved.ratio===52 &&
        !Object.keys(saved.heights || {}).length && saved.wide.length===1 &&
        saved.wide[0]===oldOrder[0] && saved.order.every((id,i)=>id===oldOrder[i])) return fresh(saved.preset)
      return {...saved,ratio:Math.max(32,Math.min(68,saved.ratio)),version:2}
    }
  } catch { /* A private browser may disable preferences. */ }
  return fresh('深度投研')
}

type Gesture={pointer:number,x:number,y:number,clientX:number,clientY:number,from:Widget|null,slots:Map<Widget,DOMRect>}
function dragPreview(drag:Gesture,from:Widget){
  const pointerX=drag.clientX+window.scrollX,pointerY=drag.clientY+window.scrollY
  let to=from
  for(const [id,rect] of drag.slots){
    if(pointerX>=rect.left && pointerX<=rect.right && pointerY>=rect.top && pointerY<=rect.bottom)to=id
  }
  return {from,to,slots:drag.slots,dx:pointerX-drag.x,dy:pointerY-drag.y}
}
export function Canvas({account,pro,widgets,tools,heading}:{
  heading:(reset:ReactNode)=>ReactNode
  account:string; pro:boolean; widgets:Record<Widget,ReactNode>; tools:ReactNode
}) {
  const key = 'qv.v4.layout.' + account
  const [layout, setLayout] = useState(() => restore(key))
  const savedKey=key+'.custom'
  const [hasCustom,setHasCustom]=useState(()=>{
    try{return localStorage.getItem(savedKey)!==null}catch{return false}
  })
  const [editing,setEditing] = useState(false)
  const grid=useRef<HTMLDivElement>(null)
  const [feedback,setFeedback]=useState('')
  const [ratio,setRatio]=useState<number|null>(null)
  const [preview,setPreview]=useState<{from:Widget,to:Widget,dx:number,dy:number,slots:Map<Widget,DOMRect>} | null>(null)
  const gesture=useRef<Gesture|null>(null)
  useEffect(()=>{
    function scroll(){
      const drag=gesture.current
      if(drag?.from)setPreview(dragPreview(drag,drag.from))
    }
    window.addEventListener('scroll',scroll)
    return ()=>window.removeEventListener('scroll',scroll)
  },[])
  const order:Widget[]=pro?layout.order:['chat','market','cards']
  const split=ratio ?? layout.ratio
  useEffect(()=>{
    try{localStorage.setItem(key,JSON.stringify(layout))}
    catch{setFeedback('当前浏览器无法保存布局')}
  },[key,layout])
  function swap(from:Widget,to:Widget){
    if(from===to)return
    const order=[...layout.order]
    const first=order.indexOf(from),second=order.indexOf(to)
    order[first]=to;order[second]=from
    setLayout({...layout,order})
  }
  function start(event:PointerEvent<HTMLDivElement>){
    if(!event.isPrimary || event.button!==0 || gesture.current)return
    const target=event.target as Element
    const divider=target.closest('.divider')
    if(!divider && (!pro || !target.closest('.widget-heading,.grip') || target.closest('button:not(.grip),input,select,a')))return
    const from=target.closest<HTMLElement>('[data-widget]')?.dataset.widget as Widget|undefined
    const slots=new Map<Widget,DOMRect>()
    event.currentTarget.querySelectorAll<HTMLElement>('[data-widget]').forEach(node=>{
      const rect=node.getBoundingClientRect()
      rect.x+=window.scrollX;rect.y+=window.scrollY
      slots.set(node.dataset.widget as Widget,rect)
    })
    gesture.current={pointer:event.pointerId,x:event.pageX,y:event.pageY,clientX:event.clientX,clientY:event.clientY,from:from ?? null,slots}
    event.currentTarget.setPointerCapture(event.pointerId)
    event.preventDefault()
  }
  function track(event:PointerEvent<HTMLDivElement>,finish=false){
    const drag=gesture.current
    if(!drag || drag.pointer!==event.pointerId)return
    if(!drag.from){
      const bounds=event.currentTarget.getBoundingClientRect()
      const next=Math.max(32,Math.min(68,Math.round(100*(event.clientX-bounds.left-7)/(bounds.width-14))))
      if(finish)setLayout({...layout,ratio:next})
      else setRatio(next)
    }else{
      drag.clientX=event.clientX;drag.clientY=event.clientY
      const {from,slots,dx,dy,to}=dragPreview(drag,drag.from)
      if(finish){
        const node=grid.current?.querySelector<HTMLElement>('[data-widget="'+from+'"]')
        const origin=slots.get(from)!
        swap(from,to)
        requestAnimationFrame(()=>{
          if(!node || matchMedia('(prefers-reduced-motion: reduce)').matches)return
          const end=node.getBoundingClientRect()
          node.animate([{transform:'translate('+(origin.left+dx-window.scrollX-end.left)+'px,'+(origin.top+dy-window.scrollY-end.top)+'px) scale(1.02)'},{transform:'none'}],{duration:260,easing:'cubic-bezier(0.2,0.8,0.2,1)'})
        })
      }else setPreview({from,to,slots,dx,dy})
    }
    if(finish)cancel()
  }
  function cancel(){gesture.current=null;setRatio(null);setPreview(null)}
  function position(id:Widget):CSSProperties{
    const style:CSSProperties={}
    if(pro && layout.heights?.[id]){style.height=layout.heights[id];style.overflowY='auto'}
    if(preview?.from===id)style.transform='translate3d('+preview.dx+'px,'+preview.dy+'px,0) scale(1.02)'
    else if(preview?.to===id){
      const origin=preview.slots.get(preview.from)!,target=preview.slots.get(id)!
      style.transform='translate('+(origin.left-target.left)+'px,'+(origin.top-target.top)+'px) scale('+(origin.width/target.width)+','+(origin.height/target.height)+')'
    }
    return style
  }
  const reset=<button onClick={()=>setLayout(fresh(layout.preset))}>恢复默认布局</button>
  return <>
    {heading(pro?null:reset)}
    {(pro || feedback) && <div className="layout-tools">
      {pro && <><div className="segments">{presets.map(preset=><button key={preset} aria-pressed={layout.preset===preset} onClick={()=>setLayout(fresh(preset))}>{preset}</button>)}</div>
      <button aria-pressed={editing} onClick={()=>setEditing(!editing)}>调整高度</button>
      {hasCustom && <button onClick={()=>setLayout(restore(savedKey))}>我的布局</button>}
      {editing && <button onClick={()=>{
        try{localStorage.setItem(savedKey,JSON.stringify(layout));setHasCustom(true);setFeedback('已保存我的布局')}
        catch{setFeedback('当前浏览器无法保存布局')}
      }}>保存为我的布局</button>}</>}
      {pro && reset}
      {pro && tools}{feedback && <small role="status">{feedback}</small>}
    </div>}
    <div ref={grid} className={'desk-grid '+(pro?'professional':'guided')+(preview?' dragging':'')} style={{'--split':split+'fr','--rest':(100-split)+'fr','--handle':'calc('+split+'% + '+(7-0.14*split)+'px)'} as CSSProperties}
      onPointerDown={start} onPointerMove={event=>track(event)} onPointerUp={event=>track(event,true)} onPointerCancel={cancel} onLostPointerCapture={cancel}>
      <div role="separator" aria-label="调整左右栏宽" tabIndex={0} aria-orientation="vertical" aria-valuemin={32} aria-valuemax={68} aria-valuenow={split} className={'divider'+(ratio!==null?' resizing':'')}
        onKeyDown={event=>{if(['ArrowLeft','ArrowRight'].includes(event.key)){event.preventDefault();setLayout({...layout,ratio:Math.max(32,Math.min(68,split+(event.key==='ArrowLeft'?-2:2)))})}}}/>
      {order.map((id,index)=><section data-widget={id} key={id} style={position(id)} className={'widget '+(pro && layout.wide.includes(id)?'wide ':'')+(preview?.from===id?'lifted':'')}>
        {pro && <><button className="grip" aria-label="拖动交换位置，或按方向键移动" onKeyDown={event=>{
          if(!['ArrowUp','ArrowDown','ArrowLeft','ArrowRight'].includes(event.key))return
          event.preventDefault()
          const target=order[index+(['ArrowUp','ArrowLeft'].includes(event.key)?-1:1)]
          if(target)swap(id,target)
        }}><GripVertical size={17}/></button>
        <button className="span-control" title={layout.wide.includes(id)?'收为半宽':'展开通栏'} onClick={()=>setLayout({...layout,wide:layout.wide.includes(id)?layout.wide.filter(item=>item!==id):[...layout.wide,id]})}><Columns2 size={14}/>{layout.wide.includes(id)?'半宽':'通栏'}</button></>}
        {widgets[id]}
        {pro && editing && <label className="arrange">高度 <input aria-label="面板高度" type="range" min="220" max="1000" step="10" value={layout.heights?.[id] || 480} onChange={event=>setLayout({...layout,heights:{...layout.heights,[id]:Number(event.target.value)}})}/></label>}
      </section>)}
      {preview && [...new Set([preview.from,preview.to])].map(id=>{
        const rect=preview.slots.get(id)!
        return <div key={'slot-'+id} className="drop-slot" style={{left:rect.left-window.scrollX,top:rect.top-window.scrollY,width:rect.width,height:rect.height}}/>
      })}
    </div>
  </>
}
