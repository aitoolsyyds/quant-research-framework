const assert=require('node:assert/strict'),fs=require('node:fs')
const page=fs.readFileSync('index.html','utf8')
const source=page.slice(page.indexOf('const researchMethods='),page.indexOf('function displayMethods('))+page.slice(page.indexOf('function clearHistory(){'),page.indexOf('const serviceNotes='))
let mode,shown=0
const x={task:'a',checked:'date',status:'verified',version_key:'v',code:{'index.html':'h','portal.py':'p'},release_state:'diagnostic',lines:{},availability:{}}
x.research_meta={};x.research={}
for(const line of ['long','short','long_quality','short_reversal']){
 x.research_meta[line]={output:'hash',selection:'unavailable',review:null,version:null}
 x.research[line]={selection:'unavailable',current:false}
}
const hash=obj=>require('node:crypto').createHash('sha256').update(JSON.stringify(obj).replace(/[^\x00-\x7f]/g,c=>'\\u'+c.charCodeAt(0).toString(16).padStart(4,'0'))).digest('hex')
for(const line of Object.keys(x.research)){
 x.research[line]={current:false,line:line.split('_')[0],reason:'未核 · 𠮷',rule:({long:'momentum_12_1',short:'roc10_trend',long_quality:'gross_profit_assets',short_reversal:'roc10_reversal'})[line],selection:'unavailable'}
 x.research_meta[line].output=hash(x.research[line])
}
x.issuer={state:'unavailable'}
x.issuer_digest=hash(x.issuer)
const fixtures=process.env.TEST_METHODS==='1'
if(fixtures)Object.assign(x,JSON.parse(fs.readFileSync(0,'utf8').trim()))
if(fixtures){
 const doc=fs.readFileSync('01-issuer-receipt-f4dc2c8ed4c31d46.json')
 assert.equal(require('node:crypto').createHash('sha256').update(doc).digest('hex'),'f4dc2c8ed4c31d46c59695a5e2f0143aa4d8432cd596b1cee70c9b77d8e0b3db')
 x.issuer=JSON.parse(doc).issuer
 x.issuer_digest=hash(x.issuer)
}
const canonical=v=>Array.isArray(v)?v.map(canonical):v&&typeof v==='object'?Object.fromEntries(Object.keys(v).sort().map(k=>[k,canonical(v[k])])):v
Object.assign(x,{request_id:'1'.repeat(32),current:'unavailable',hold:'pending',candidates:[]})
x.display_digest=hash(canonical(x))
const drift=['freshness','gaps','reports','archive_checks','methods','coverage','incoming','availability','current','hold','candidates','risk_review','personal','sec','last_diagnostic']
const mock=async(path,opts)=>{
 assert(opts.signal instanceof AbortSignal)
 if(path==='/refresh'){
   const payload=structuredClone(x)
   if(drift.includes(mode))payload[mode]=mode==='current'?'authorized':{unexpected:true}
   if(mode==='substitution')payload.research.long.rows=[{id:'swapped'}]
   if(mode==='issuer')payload.issuer.state='changed'
   if(mode==='risk')payload.research.short_reversal.rows[0].risk='changed'
   if(mode==='swap'){
     for(const part of ['research','research_meta']){
       const obj=payload[part]
       ;[obj.long,obj.long_quality]=[obj.long_quality,obj.long]
     }
   }
   return {ok:true,json:async()=>payload}
 }
 assert.equal(path,'/history')
 const entry=structuredClone({...x,integrity:'verified',audit:{issuer_digest:x.issuer_digest,research_meta:x.research_meta,data:{}},release_changes:{}})
 if(mode==='newer')return {ok:true,json:async()=>[entry,{...entry,checked:'later',release_state:'withdrawn',version_key:'other'}]}
 if(mode==='swap')entry.audit.research_meta=(await (await mock('/refresh',opts)).json()).research_meta
 if(mode==='timeout')throw new DOMException('timeout','TimeoutError')
 if(mode==='template')entry.code['index.html']='other'
 if(['status','version_key','task','checked','integrity','release_state'].includes(mode))entry[mode]='wrong'
 return {ok:mode!=='503',json:async()=>mode==='duplicate'?[entry,entry]:mode==='missing'?[]:[entry]}
}
const ui={}
const el=k=>ui[k]??={children:[],replaceChildren(){this.children=[]}}
const add=(p,tag,text)=>{const node={children:[],tag,text};p.children.push(node);return node}
const nop=()=>{}
const context={crypto:{subtle:globalThis.crypto.subtle,randomUUID:()=>'1'.repeat(32)},el,add,displayMethods:nop,displayGaps:nop,fetch:mock,displayFreshness:()=>{shown++},displayChecks:nop,displayCoverage:nop,displayReports:nop,receive:nop,show:nop,refreshHeld:nop,serviceNotes:true,receiveLabels:{}}
const refresh=new Function(...Object.keys(context),source+'\nreturn refresh')(...Object.values(context))
;(async()=>{
 for(mode of ['good',...drift,'newer','substitution','swap','issuer',...(fixtures?['risk']:[]),'timeout','503','missing','duplicate','status','version_key','task','checked','integrity','release_state','template','good']){
   const count=shown
   await refresh()
   assert.equal(el('refresh').disabled,false)
   const valid=mode==='good'
   const content=el('research').children
   if(!valid)assert.equal(content.length,0)
   if(valid&&fixtures){
     const details=el('gapReview').children[0].children.map(v=>v.text).join(' ')
     for(const word of ['10 份申报','2020-07-30','2020-07-31','早 4 份，晚 6 份','明确除息日 5 笔','无排名或持有用途'])assert(details.includes(word),word)
     assert.equal(content.filter(n=>n.tag==='strong'&&n.text.includes('限定样本，不代表全市场')).length,4)
     assert.equal(content.filter(n=>n.tag==='p'&&n.text.includes('应核 26 · 已排除 4 · 资格待核 0 · 可评分 22 · 入选 20')).length,4)
     for(const reason of ['退市','转板','其他市场','非普通股'])assert.equal(content.filter(n=>n.tag==='small'&&n.text.includes(reason+' 1')).length,4)
     const displayed=content.filter(v=>v.tag==='details')
     const rows=['long','short','long_quality','short_reversal'].flatMap(k=>x.research[k].rows)
     assert.equal(rows.length,80)
     assert.equal(displayed.length,rows.length)
     rows.forEach((r,i)=>{
       const children=displayed[i].children
       const [title,body]=children,evidence=children.at(-1)
       if(r.risk_review)assert(children[2].text.includes(r.risk_available)&&children[2].text.includes(r.risk_review.slice(0,12)))
       assert(title.text.startsWith(r.rank+'　'+r.ticker+' · 百分位 '+(100*Number(r.score)).toFixed(2)))
       assert.equal(body.text,r.reason+' · '+r.risk)
       assert(evidence.text.includes(r.available_at)&&evidence.text.includes(r.evidence.slice(0,12)))
     })
   }
   assert.equal(shown-count,Number(valid),mode)
   assert.equal(el('history').children.length,Number(valid),mode)
   assert(el('state').textContent.includes(valid?'核对成功':[...drift,'substitution','swap','issuer','risk'].includes(mode)?'结果读取异常':'未能核实本次历史回执'),mode)
 }
 if(fixtures){
   let at=Date.parse('2026-01-01T00:00:00Z'),tick
   const timer=(f,ms)=>{tick={f,ms};return 1}
   const test=new Function('el','add','Date','setTimeout','clearTimeout',source+'\nreturn {displayResearch,clearResearch}')(el,add,{now:()=>at,parse:Date.parse},timer,()=>{})
   const items=structuredClone(x.research)
   const rows=()=>el('research').children.filter(n=>n.tag==='details')
   const risk=()=>rows().filter(n=>n.children.length===4).length
   items.long.rows[0].risk_until=new Date(at+1000).toISOString()
   items.long.display_until=new Date(at+3000).toISOString()
   items.short.display_until=null
   test.displayResearch(items)
   assert.equal(rows().length,60)
   assert.equal(risk(),3)
   assert.equal(tick.ms,1000)
   at+=1000;tick.f()
   assert.equal(rows().length,60)
   assert.equal(risk(),2)
   assert(rows()[0].children[1].text.includes('NATR14 未知'))
   assert.equal(tick.ms,2000)
   at+=2000;tick.f()
   assert.equal(rows().length,40)
   assert.equal(tick.ms,2147483647)
   test.clearResearch()
   tick.f()
   assert.equal(rows().length,0)
   console.log('missing scope, risk-only expiry, single-board expiry, stale callback, long timeout passed')
 }
 console.log('paired history, 15 panel changes, newer withdrawal, substitution, cross-rule swap, cleared state and recovery verified',fixtures?'4 methods, 80 fixture rows including risk':'unavailable')
})()
