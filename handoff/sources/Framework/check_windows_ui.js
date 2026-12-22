const fs=require('node:fs'),assert=require('node:assert/strict')
const name=process.env.WINDOW_RECEIPT || '51154c5f6f452b91'
const read=file=>fs.readFileSync(file,'utf8')
const doc=JSON.parse(read('01-window-receipt-'+name+'.json'))
const fresh=JSON.parse(read('02-current_check-receipt-'+name+'.json'))
assert.equal(fresh.task,doc.task)
assert.deepEqual(fresh.windows,doc.lines)
class Node{
 constructor(tag){this.tag=tag;this.children=[]}
 replaceChildren(){this.children=[]}
 append(c){this.children.push(c)}
 setAttribute(){}
 querySelector(){return {remove(){}}}
 all(){return [this.textContent,...this.children.map(x=>x.all())].join(' ')}
}
const root=new Node('root'),detail=new Node('div')
const document={getElementById:k=>root,createElement:k=>new Node(k)}
const el=()=>detail,add=(parent,k,text)=>{const node=new Node(k);node.textContent=text;parent.append(node);return node}
const source=read('index.html')
const show=new Function('el','add',source.slice(source.indexOf('function displayFreshness'),source.indexOf('function displayChecks'))+';return displayFreshness')(el,add)
const line={selection:'unavailable',candidate_count:null,next_check:'待核'}
const data={task:doc.task,checked:doc.times[0],version:doc.version,current:false,lines:{long:line,short:line},freshness:fresh}
const clock=JSON.parse(read('01-calendar-plan-0a3d226fd6be76c4.json'))
assert.equal(clock.task,data.task)
data.calendar_checked=clock.checked
data.calendar_plan=clock.plan
const view=new Node('section')
const plan=new Function('el','add',source.slice(source.indexOf('function displayPlan('),source.indexOf('function displayResearch('))+';return displayPlan')(()=>view,add)
const events={},window={addEventListener:(k,f)=>events[k]=f}
let ok=true
const fetch=async(path,opts)=>({ok,json:async()=>({...data,request_id:opts.headers['X-MVP-Request']})})
new Function('document','window','fetch',read('selection_entry.js'))(document,window,fetch)
setImmediate(async()=>{
 const retry=root.children.find(c=>c.tag==='button')
 const links=root.children.find(c=>c.tag==='nav').children
 assert.equal(links.length,5)
 assert(links.every(a=>/^\/\?from=[a-f0-9]{32}(#(held|freshness|personal|history))?$/.test(a.href)))
 assert.equal(new Set(links.map(a=>a.href.split('#')[0])).size,1)
 show(fresh)
 for(const text of [detail.all(),root.all()]){
   for(const key of ['0 / 12','8 / 11','2026-11-30','2026-12-18','错过','目录生成晚于截止'])assert(text.includes(key),key)
 }
 for(const x of Object.values(doc.lines))for(const t of [...Object.values(x.plan),...Object.values(x.utc),...x.absent])assert(detail.all().includes(t))
 data.freshness=structuredClone(fresh)
 data.freshness.windows.long={state:'unavailable'}
 await retry.onclick()
 show(data.freshness)
 for(const t of [detail.all(),root.all()])assert(!t.includes('0 / 12')&&t.includes('8 / 11'))
 plan(data.calendar_plan,data.calendar_checked)
 for(const v of Object.values(clock.plan)){
   assert(root.all().includes(v.local.action)&&view.all().includes(v.local.action))
   assert(view.all().includes(v.utc.signal)&&view.all().includes(v.first)&&view.all().includes(v.last))
 }
 for(const stamp of ['2026-12-24T18:00:01Z','2027-01-29T21:00:01Z']){
   data.calendar_checked=stamp
   data.calendar_plan={long:clock.plan.long,short:clock.cases['short '+stamp]}
   await retry.onclick()
   plan(data.calendar_plan,stamp)
   for(const text of [view.all(),root.all()]){
     if(stamp.startsWith('2026'))assert(text.includes('属于更早一期')&&text.includes('2026-12-28'))
     else assert(!text.includes('2026-12-28')&&(text.includes('待核')||text.includes('无法判断')))
   }
 }
 events.pagehide()
 assert(!root.all().includes('8 / 11'))
 ok=false
 await retry.onclick()
 assert(links.every(a=>!a.href.includes('?from=')))
 assert(root.all().includes('读取失败')&&!root.all().includes('8 / 11'))
 ok=true
 data.freshness=fresh
 await retry.onclick()
 assert(root.all().includes('0 / 12'))
 console.log('two views, 16 clock fields, missing dates, separate loss, pagehide, failure and recovery verified',name)
})
