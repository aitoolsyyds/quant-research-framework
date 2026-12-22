'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync}=require('node:fs');
const vm=require('node:vm');

function setup(readDesk){
  const window={}, nodes={};
  vm.runInNewContext(readFileSync(__dirname+'/jobreview.js','utf8'),{window,readDesk});
  const root={querySelector:k=>nodes[k]??={value:''}};
  return {root,nodes,mount:()=>window.PortalJobReview(root,{esc:s=>String(s).replaceAll('<','&lt;')})};
}
const job={id:'f'.repeat(32),operation:'knowledge.search',label:'<tag>',reason:'超时',
  status:'failed',outcome_unknown:true,binding:'missing',source:'unverified',checks:['待查']};
const ok={status:'ok',total:2,missing:1,mismatch:0,unknown_outcomes:1,
  jobs:[job,{...job,label:'other',outcome_unknown:false,status:'succeeded',source:'matched',binding:'matched'}]};

test('核对未明、搜索和匹配状态，原始标签不能作为 HTML',async()=>{
  const {nodes,mount}=setup(async name=>{assert.equal(name,'job-review');return ok;});
  await mount();
  assert.match(nodes.tbody.innerHTML,/&lt;tag>/);
  assert.doesNotMatch(nodes.tbody.innerHTML,/<tag>/);
  nodes.select.value='unknown';
  nodes.select.onchange();
  assert.equal(nodes['[role=status]'].textContent,'1 / 2 条');
  nodes['[data-binding]'].value='matched';
  nodes['[data-binding]'].onchange();
  assert.match(nodes.tbody.innerHTML,/没有匹配/);
  nodes.select.value='';
  nodes.input.value='other';nodes.input.oninput();
  assert.match(nodes.tbody.innerHTML,/other/);
});
test('旧响应不覆盖新结果，不可读或条数不符不得显示空通过',async()=>{
  let resolve,iteration=0;
  const {root,mount}=setup(()=>++iteration===1?new Promise(r=>resolve=r):{...ok,total:0});
  const first=mount();await mount();resolve(ok);await first;
  assert.match(root.innerHTML,/暂不可核对/);
});
