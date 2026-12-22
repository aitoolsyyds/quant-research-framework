const fs=require('node:fs'), assert=require('node:assert/strict')
const html=fs.readFileSync('选股研究台.html','utf8')
assert(!html.includes('fetch('))
class Element {
  constructor(){this.children=[];this.value=''}
  append(x){this.children.push(x)}
  replaceChildren(){this.children=[]}
}
const ids=[...html.matchAll(/ id="([^"]+)"/g)].map(m=>m[1])
assert.equal(ids.length,new Set(ids).size)
const ui=Object.fromEntries(ids.map(k=>[k,new Element()]))
const document={createElement:()=>new Element(),getElementById:k=>ui[k]}
const hooks=new Function('document',html.split('<script>')[1].split('</script>')[0]+'\nreturn {events:bundle["/history"],displayHistory,clearHistory}')(document)
setImmediate(async()=>{
 assert.equal(ui.boards.children.length,2)
 assert(ui.history.children.length)
 const walk=()=>{
   const records=[]
   for(;;){
     assert(ui.history.children.length<=12)
     for(const box of ui.history.children){
       const label=box.children[0].textContent
       assert(!label.includes('undefined'))
       records.push(label.split(' · ')[0])
     }
     if(ui.historyNext.disabled)break
     ui.historyNext.onclick()
     assert(!ui.historyPrev.disabled)
     assert(records.length<=hooks.events.length)
   }
   return records
 }
 const newest=[...hooks.events].reverse()
 const match=(kind,filter)=>{
   ui.historyKind.value=kind
   ui.historyKind.onchange()
   assert(ui.historyPrev.disabled)
   const expected=newest.filter(filter)
   assert(expected.length)
   assert.deepEqual(walk(),expected.map(e=>e.checked))
   return expected.length
 }
 const n=match('all',()=>true)
 const failed=match('failed',e=>e.integrity==='invalid'||e.status!=='verified'||(e.release_state&&e.release_state!=='diagnostic')||Object.values(e.release_changes||{}).includes('isolated'))
 assert(ui.history.children.some(x=>x.children[0].textContent.includes('撤回')))
 const restored=match('restored',e=>Object.values(e.release_changes||{}).includes('restored'))
 assert(ui.history.children.some(x=>x.children.some(v=>v.textContent.includes('交接状态'))))
 const legacy=match('legacy',e=>e.integrity==='legacy')
 ui.historyClear.onclick()
 const target=newest.find(e=>e.integrity==='verified'&&e.incoming?.batch_id)
 for(const term of [target.task,target.version_key,target.checked,target.incoming.batch_id]){
   ui.historyQuery.value=term.toUpperCase()
   ui.historyQuery.oninput()
   const want=newest.filter(e=>[e.task,e.version_key,e.checked,e.incoming?.batch_id].includes(term))
   assert.deepEqual(walk(),want.map(e=>e.checked))
 }
 ui.historyQuery.value='xxx-never-found'
 ui.historyQuery.oninput()
 assert.equal(ui.history.children.length,0)
 assert(ui.historyCount.textContent.includes('没有匹配'))
 ui.historyClear.onclick()
 const next=ui.history.children[0].children[0].textContent
 ui.historyNext.onclick();ui.historyPrev.onclick()
 assert.equal(ui.history.children[0].children[0].textContent,next)
 const bad=structuredClone(target)
 bad.integrity='invalid'
 hooks.displayHistory([bad])
 assert.equal(ui.history.children[0].children.length,2)
 assert(ui.history.children[0].children[1].textContent.includes('停止展示'))
 hooks.clearHistory()
 assert.equal(ui.history.children.length,0)
 assert(ui.historyQuery.disabled&&!ui.historyQuery.oninput)
 hooks.displayHistory(hooks.events)
 console.log('history, failed, restored, legacy',n,failed,restored,legacy,'pagination, precise lookup, previous, damaged and reset OK')
 assert(ui.researchPanel.hidden && ui.gapReview.children.length===0)
 const methods=ui.methods.children[0].children
 assert.equal(methods.length,6)
 assert.deepEqual(methods.slice(1).map(row=>row.children[5].textContent),['2/2','0/2','0/2','2/3','3/3'])
 assert.equal(methods[5].children[2].textContent,'-0.043')
 assert(ui.state.textContent.includes('已核对'))
 ui.held.value='EX01'
 ui.held.oninput({target:ui.held})
 assert(ui.action.textContent.includes('待核'))
 for(const rule of ['momentum_12_1','gross_profit_assets','roc10_trend','roc10_reversal']){
   ui.rule.value=rule
   for(const scenario of ['normal','risk_gap','missing','changed','expired','withdraw','empty','late','ineligible']){
     ui.scenario.value=scenario
     ui.scenario.onchange()
     assert.equal(ui.example.children.length,0)
     assert.equal(ui.follow.children.length,0)
     await ui.try.onclick()
     const trail=ui.follow.children[0].children.map(v=>v.textContent)
     assert.equal(trail.length,23)
     if(['normal','risk_gap'].includes(scenario)){
       assert(trail[0].includes('续持 17 · 退出 2 · 待核 1'))
       assert(trail.some(s=>s.includes('同代码对应不同永久编号')))
       assert.equal(trail.filter(s=>s.includes('→ 退出')).length,2)
     }else assert(trail[0].includes('续持 0 · 退出 0 · 待核 20'))
     const entries=ui.example.children
     assert.equal(entries.filter(x=>x.children.length>0).length,['normal','risk_gap'].includes(scenario)?20:0)
     if(['normal','risk_gap'].includes(scenario)){
       const risks=entries.filter(x=>x.children.length).map(x=>x.children[2].textContent)
       if(scenario==='risk_gap'){
         assert(risks[0].includes('NATR14 未知')&&!risks[0].includes('中位数 未知'))
         assert(!risks[1].includes('NATR14 未知')&&risks[1].includes('中位数 未知'))
         assert(risks[2].includes('NATR14 未知')&&risks[2].includes('中位数 未知'))
       }else assert(risks.every(x=>x.includes('NATR14 ')&&!x.includes('未知')))
       const exits=entries.filter(x=>x.textContent.includes('退出'))
       assert.equal(exits.length,2)
       for(const i of [21,22])assert(exits.some(x=>x.textContent.includes('第 '+i+' / 22 名')&&x.textContent.includes('最晚失效')))
       if(rule.startsWith('roc'))assert(entries.some(x=>x.textContent.includes('13:00:01-04:00')))
     }else{
       assert(entries.some(x=>x.textContent.includes('待核')))
       if(scenario==='missing')assert(entries.some(x=>x.textContent.includes('21 / 22')))
     }
   }
 }
 console.log('offline mock DOM 36/36, history and holding fallback verified')
})
