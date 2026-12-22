const fs=require('node:fs'),assert=require('node:assert/strict')
const page=fs.readFileSync('index.html','utf8')
const source=page.slice(page.indexOf('const temporaryHoldings='),page.indexOf("el('try').onclick"))
const view={},node=()=>({children:[],focus(){},replaceChildren(){this.children=[]}})
const el=k=>view[k]??=node()
const add=(parent,tag,text)=>{const n={...node(),tag,text};parent.children.push(n);return n}
const item={line:'short',id:'TEST-22'}, state={reason:'仅限诊断',next_check:'待核'}
const ref={task:'a'.repeat(64),version_key:'b'.repeat(64),checked:'2019-01-02'}
const status={...ref,availability:{short:state}}
const initial={items:[item],revision:1,history:[]}
const review={reference:ref,states:{short:state}}
const saved={items:[item],revision:2,history:[{at:'2019-01-03',op:'review',revision:2,review,items:[item]}]}
let code=200,seen
const fetch=async(path,opts)=>{
 assert.equal(path,'/holdings')
 seen=JSON.parse(opts.body)
 return {ok:code===200,status:code,json:async()=>seen.op==='read'?initial:saved}
}
const ctx={el,add,fetch,location:{protocol:'http:',hostname:'127.0.0.1'},localStorage:{getItem(){return 'mock'}}}
const ui=new Function(...Object.keys(ctx),source+'\nreturn {refreshHeld,notes} ')(...Object.values(ctx))
;(async()=>{
 await ui.notes('read')
 assert(view.saveReview.disabled)
 ui.refreshHeld(status)
 assert(!view.saveReview.hidden&&!view.saveReview.disabled)
 await view.saveReview.onclick()
 assert.deepEqual(seen,{op:'review',reference:ref,revision:1})
 const text=view.noteLog.children[0].children.map(x=>x.text).join(' ')
 for(const s of ['待核','短线','TEST-22',ref.task,ref.version_key,ref.checked,'仅限诊断'])assert(text.includes(s))
 code=412
 await view.saveReview.onclick()
 assert(view.action.textContent.includes('未保存')&&view.saveReview.disabled)
 assert.equal(view.holdings.children.length,1)
 ui.refreshHeld(status)
 code=409
 await view.saveReview.onclick()
 assert.equal(view.holdings.children.length,0)
 assert(view.saveReview.disabled&&view.action.textContent.includes('其他页面已更新'))
 console.log('note UI: initial gate, request without identifiers, private history, stale and edit conflict verified')
})()
