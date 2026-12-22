const fs=require('node:fs'),assert=require('node:assert/strict')
const html=fs.readFileSync('index.html','utf8')
const code=html.slice(html.indexOf('const temporaryHoldings='),html.indexOf("el('try').onclick"))
const make=()=>({children:[],replaceChildren(){this.children=[]},focus(){}})
const view={},el=id=>view[id]??=make()
const add=(parent,tag,text)=>{const n=Object.assign(make(),{tag,text});parent.children.push(n);return n}
const old={line:'long',id:'CASE77'}
const symbol={...old,kind:'ticker'}
const perm={...old,id:'Case77',kind:'permanent'}
const caps={...perm,id:old.id}
const other={...perm,line:'short'}
let rows=[old],requests=[]
const fetch=async(path,opts)=>{
 assert.equal(path,'/holdings')
 const request=JSON.parse(opts.body)
 requests.push(request)
 if(request.op==='edit'){
   assert.deepEqual(request.old,old)
   assert.deepEqual(request.new,perm)
   rows=[perm]
 }
 if(request.op==='add')rows.push(...request.items)
 if(request.op==='remove')rows=rows.filter(x=>JSON.stringify(x)!==JSON.stringify(request.old))
 return {ok:true,json:async()=>({revision:requests.length,items:rows,history:[],changed:1})}
}
const run=new Function('el','add','fetch','location','localStorage',code+'\nreturn {notes}')
const ui=run(el,add,fetch,{protocol:'http:',hostname:'127.0.0.1'},{getItem(){return 'mock'}})
const list=()=>view.holdings.children
const text=node=>[node.text,...node.children.map(text)].join(' ')
;(async()=>{
 await ui.notes('read')
 assert(text(list()[0]).includes('类型未确认'))
 list()[0].children[0].children[1].onclick()
 assert.equal(view.noteKind.value,'legacy')
 await view.addHolding.onclick()
 assert.equal(requests.length,1)
 view.noteKind.value='permanent';view.held.value='Case77'
 await view.addHolding.onclick()
 assert.equal(view.noteKind.value,'permanent')
 view.held.value='CASE77'
 await view.addHolding.onclick()
 view.noteKind.value='ticker';view.held.value='case77'
 await view.addHolding.onclick()
 view.horizon.value='short';view.noteKind.value='permanent';view.held.value='Case77'
 await view.addHolding.onclick()
 assert.deepEqual(rows,[perm,caps,symbol,other])
 assert.equal(list().length,4)
 assert(list().every(n=>text(n).includes('待核')))
 assert(text(list()[2]).includes('被复用'))
 assert(text(list()[0]).includes('永久 ID · Case77'))
 await list()[2].children[0].children.at(-1).onclick()
 assert.deepEqual(requests.at(-1).old,symbol)
 assert.equal(list().length,3)
 console.log('UI old type explicit edit, permanent case, same ticker and cross-line independence, exact removal passed')
})()
