const fs=require('node:fs'),vm=require('node:vm'),test=require('node:test'),assert=require('node:assert/strict');
const code=fs.readFileSync(__dirname+'/customer.js','utf8');
test('Selection requests only its summary and clears unavailable data, including late replies',async()=>{
  const root={append(b){this.retry=b},replaceChildren(){this.data=null}};
  const events={},queue=[];
  vm.runInNewContext(code,{window:{addEventListener:(name,cb)=>events[name]=cb,SelectionView:(r,b)=>r.data=b},
    document:{getElementById:()=>root,createElement:()=>({})},AbortSignal,
    fetch:(u,o)=>new Promise(resolve=>{assert.equal(u,'/api/portal/selection');assert.equal(o.cache,'no-store');queue.push(resolve)})});
  const boards=Array.from({length:5},()=>({rows:Array(20)}));
  const tick=()=>new Promise(r=>setImmediate(r));
  const good={ok:true,json:()=>({boards})};
  queue.shift()(good);await tick();assert.equal(root.data.length,5);
  events.focus();events.focus();queue.pop()({ok:false});await tick();assert.equal(root.data.length,0);
  queue.shift()(good);await tick();assert.equal(root.data.length,0);
  root.retry.onclick();queue.shift()({ok:true,json:()=>({boards:[boards[0]]})});await tick();assert.equal(root.data.length,0);
  root.retry.onclick();queue.shift()(good);await tick();assert.equal(root.data.length,5);
  events.pagehide();assert.equal(root.data,null);
});
