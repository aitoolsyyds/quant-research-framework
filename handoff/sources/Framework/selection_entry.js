(()=>{
'use strict'
const root=document.getElementById('selection')
function put(parent,tag,txt){
 const child=document.createElement(tag)
 child.textContent=txt
 parent.append(child)
 return child
}
put(root,'small','澜川 · NASDAQ 普通股 / Windows 隔离预览')
root.querySelector('p').remove()
put(root,'h1','长短线选股观察')
put(root,'p','仅供订阅有效期内本人在本机研究。核对已发布的证据后，按需进入研究台查看明细。本页不会下载行情、更改持有项或下单。')
const retry=put(root,'button','重新核对发布')
const message=put(root,'p','')
message.setAttribute('role','status')
const panel=put(root,'section','')
const nav=put(root,'nav','')
const links=[]
for(const [name,id] of [['进入研究台',''],['查看数据缺口','#freshness'],['核对存档公式','#personal'],['管理持有项','#held'],['回看核对记录','#history']]){
 const a=put(nav,'a',name)
 links.push([a,id])
 a.href='/'+id
}
put(root,'p','历史记录和练习均不提供当前判断。缺件、过期或来源变化时请先查看数据缺口，待发布方补齐后重新核对。')
let generation=0
async function refresh(){
 const request=++generation,key=crypto.randomUUID().replaceAll('-','')
 for(const [a,id] of links)a.href='/'+id
 retry.disabled=true
 panel.replaceChildren()
 message.textContent='正在核对发布，当前推荐不可用。'
 try{
   const response=await fetch('/api/portal/selection',{cache:'no-store',headers:{'X-MVP':'1','X-MVP-Request':key},signal:AbortSignal.timeout(20000)})
   if(!response.ok)throw Error()
   const data=await response.json()
   if(request!==generation)return
   if(data.request_id!==key||data.current!==false)throw Error()
   for(const [id,title] of [['long','长线 · 月度动量'],['short','短线 · 10 日 ROC 追涨']]){
     const line=data.lines[id]
     if(line.selection!=='unavailable'||line.candidate_count!==null)throw Error()
     put(panel,'h2',title+' · 当前不可用')
     const clock=data.calendar_plan?.[id]
     if(clock?.state==='calendar_only'){
       if(clock.current!==false||clock.signal!==null||clock.candidate_count!==null||!data.calendar_checked||
          !['before_open','missed_open'].includes(clock.phase))throw Error()
       put(panel,'p','核对时的计划观察日 '+clock.observed+' · 纽约开盘 '+clock.local.action+'。'+
          (clock.phase==='missed_open'?'计划开盘已过。':'核对时尚未开盘。')+
          (clock.receipt_relation==='older_period'?'下方收件属于更早一期，不沿用覆盖数。':'')+'仅为日历推算。')
     }else put(panel,'p','计划窗口待核，不能由旧收件推定。')
     const w=data.freshness.windows?.[id]
     if(w?.state==='not_issued'){
       if(w.current!==false||w.candidate_count!==null||w.actual_signal!==null)throw Error()
       put(panel,'p','旧批次观察日 '+w.observed+' · 截止前已收 '+w.timely+' / '+w.required+(id==='long'?' 个月末':' 个交易日')+'。仅核对 11 份旧行情收件的日期。')
       put(panel,'p','纽约计划锁定 '+w.plan.planned_lock+' · 行动边界 '+w.plan.action+'。'+(w.action_missed?'收件核对时已错过开盘。':'收件时尚未到开盘，但目录生成晚于截止。')+'无实际信号。')
     }else put(panel,'p','分线收件依据未核准，不能沿用旧状态。')
     put(panel,'p','候选数未知，续持与退出待核。'+line.next_check)
   }
   const f=data.freshness
   put(panel,'p',f.state==='historical_receipt'?'截至收件时刻 '+f.captured+'，旧行情窗口已失效。尚缺 '+f.missing.join('、')+' 的同套已验收件。':'收件信息未核准，请在研究台重新核对。')
   for(const [a,id] of links)a.href='/?from='+key+id
   message.textContent='本机核对 '+(data.calendar_checked||data.checked)+' · 任务 '+data.task.slice(0,12)+' · 版本 '+data.version.slice(0,12)
 }catch{
   if(request===generation){panel.replaceChildren();message.textContent='读取失败，已停止展示。请求 '+key
     put(panel,'a','到研究台查回执').href='/#requests/'+key
   }
 }finally{if(request===generation)retry.disabled=false}
}
retry.onclick=refresh
window.addEventListener('pagehide',()=>{generation++;panel.replaceChildren();message.textContent='已离开，需重新核对。'})
window.addEventListener('pageshow',e=>{if(e.persisted)refresh()})
refresh()
})()
