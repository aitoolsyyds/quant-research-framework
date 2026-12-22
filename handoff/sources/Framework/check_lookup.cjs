const assert=require('node:assert/strict'),fs=require('node:fs')
const html=fs.readFileSync('index.html','utf8'),key='a'.repeat(32)
const nodes={},el=k=>nodes[k]??={}
let calls=0,state='unknown'
const fetch=async(path,opt)=>{
 calls++
 assert.equal(path,'/request/'+key)
 assert.equal(opt.headers['X-MVP'],'1')
 return {ok:state!=='503',json:async()=>({request_id:state==='wrong'?'b'.repeat(32):key,state,task:state==='recorded'?'c'.repeat(64):null,status:'verified',checked:'time'})}
}
const source=html.slice(html.indexOf("el('requests').hidden=!serviceNotes"),html.indexOf("if(serviceNotes){\n window.addEventListener('focus'"))
new Function('el','fetch','location','serviceNotes','refresh',source)(el,fetch,{hash:'#requests/'+key},true,()=>assert.fail('replayed'))
assert.equal(el('requestKey').value,key)
assert.equal(calls,0)
;(async()=>{
 for(const [mode,msg] of Object.entries({unknown:'未找到',pending:'处理中',failed:'刷新失败',recorded:'c'.repeat(64),wrong:'暂无法核实',503:'暂无法核实'})){
  state=mode
  await el('lookup').onclick()
  assert(el('requestStatus').textContent.includes(msg),mode)
 }
 el('requestKey').value='../x'
 await el('lookup').onclick()
 assert.equal(calls,6)
 console.log('lookup-only navigation, 6 states, invalid ID OK')
})()
