const {test}=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const script=name=>fs.readFileSync(__dirname+'/'+name+'.js','utf8');
function shell(){
  const fields={};
  return {fields,querySelector(s){return fields[s]??={value:'',textContent:'',innerHTML:''}},
    querySelectorAll(s){return [this.querySelector('prev'),this.querySelector('next')]},
    replaceChildren(){this.innerHTML=''}};
}
test('Post-date comparison can never replace the original seats',()=>{
  const slot=shell();
  const env=vm.createContext({assert,document:{getElementById:()=>slot},slot});
  vm.runInContext(script('desk')+`
    const old=Array.from({length:23},(_,i)=>({id:String(i),name:'Unit',code:'T'+i,rank:i===22?null:i+1,score:i===22?null:100-i,reason:'normal'}));
    const newRows=old.map(x=>({...x,rank:x.id==='22'?1:x.rank+1,reason:'<b>test</b>',risk:'none'})).sort((a,b)=>a.rank-b.rank);
    const board={file:'unit',ranked:22,day:'2026-01-01',rows:old};
    index=1;byId=[null,new Map(old.map(r=>[r.id,r]))];sources={unit:{sha:'a'}};
    postReview={pin:'x',tables:{unit:{name:'test',ranked:23,rows:newRows,sha:'b'}}};
    const before=JSON.stringify(board);
    revisionPanel(board);
    assert.match(slot.innerHTML,/T22 未评分 → 1/);
    assert.match(slot.innerHTML,/T19 20 → 21/);
    assert.match(slot.fields['[role=status]'].textContent,/1–2 \\/ 2/);
    slot.fields.select.value='new';slot.fields.select.onchange();
    assert.ok(slot.fields.tbody.innerHTML.includes('T22'));
    assert.ok(!slot.fields.tbody.innerHTML.includes('<b>test</b>'));
    slot.fields.input.value='T18';slot.fields.input.oninput();
    assert.match(slot.fields.tbody.innerHTML,/T18/);
    slot.fields.input.value='';slot.fields.input.oninput();slot.fields.next.onclick();
    assert.match(slot.fields['[role=status]'].textContent,/21–23/);
    assert.ok(slot.fields.next.disabled);
    assert.equal(JSON.stringify(board),before);
    index=4;revisionPanel(board);assert.equal(slot.innerHTML,'');
    index=2;postReview=null;revisionPanel(board);assert.match(slot.innerHTML,/暂不可核实/);
  `,env);
});
test('Control filters intersect, missing grants never enable recovery',async()=>{
  const rows=[
    {id:'x',feature:'D00-07',status:'paused',health:'unknown',checkpoint:true,affected_by:['D00-07','D00-05'],recovery:'needs_reconciliation'},
    {id:'y',feature:'D00-05',decision:'applicable',budget:'within_budget',affected_by:['D00-05']}
  ];
  const control={jobs:{},issues:{},tasks:rows,checks:{'D00-07':{},'D00-05':{},'D00-10':{parties:{'01':{sent:1,recorded_accepted:1,verified:false}},same_snapshot:0,required:5}}};
  const node=shell(),other=shell();
  other.isConnected=false;node.isConnected=true;
  const panels=[];
  const env={window:{
    PortalJobReview:()=>panels.push('jobs'),PortalPrecheck:()=>panels.push('precheck'),
    PortalTransfer:(root,options,snapshot)=>panels.push(snapshot===control?'live':'unavailable')
  },readDesk:async name=>name==='control'?control:{}};
  vm.runInNewContext(script('operations'),env);
  const jump={dataset:{jump:'control'}};
  const container={querySelector:s=>s==='[data-control]'?node:other,
    querySelectorAll:s=>{assert.equal(s,'[data-jump]');return [jump];}};
  env.window.PortalSections.infrastructure(container,{esc:String});
  await Promise.resolve();
  assert.equal(typeof jump.onclick,'function');
  assert.deepEqual(panels,['unavailable','jobs','precheck','live']);
  const f=node.fields, view=f['[data-examine]'];
  assert.match(node.innerHTML,/同一版本 0 \/ 5/);
  assert.match(node.innerHTML,/disabled class="btn">恢复已锁定/);
  for(const filter of ['pending','checkpoint','unverified','billing','multiple','unknown']){
    view.value=filter;view.onchange();
    assert.match(f['[data-count]'].textContent,/1 \/ 2/);
    assert.match(f['[data-tasks]'].innerHTML,/结果不明时不重发/);
  }
  f.input.value='d00-05';f.input.oninput();assert.match(f['[data-count]'].textContent,/0 \/ 2/);
  view.value='';view.onchange();assert.match(f['[data-count]'].textContent,/1 \/ 2/);
});
