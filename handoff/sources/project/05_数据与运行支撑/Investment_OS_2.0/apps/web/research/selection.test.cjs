const test=require('node:test'), assert=require('node:assert/strict'), vm=require('node:vm'), fs=require('node:fs');
const source=file=>fs.readFileSync(__dirname+'/'+file+'.js','utf8');
const ctx=vm.createContext({window:{}});
vm.runInContext(source('../app').split('const $ =')[0]+source('selection')+source('page-help'),ctx);
const ids=vm.runInContext('modules.map(m=>m[0])',ctx);
test('All admin views have specific offline-readable guidance and a valid onward route',()=>{
  const keys=[...ids,'quant/watch'],copy=new Set();
  for(const key of keys){
    const el={};
    ctx.window.PortalHelp(el,key,false);
    const html=el.innerHTML;
    assert.ok(keys.includes(html.match(/href="#([^"]+)"/)[1]));
    for(const label of ['准备','操作','怎么看','影响'])assert.ok(html.includes('<dt>'+label+'</dt>'));
    copy.add(html.match(/<span>(.*?)<\/span>/)[1]);
  }
  assert.equal(copy.size,16);
});
test('Local customer preview isolates unscored or non-top-20 rows, unknown risk and unavailable history',()=>{
  const detail={},root={querySelector:()=>detail};
  const esc=s=>String(s).replaceAll('<','&lt;');
  const row={status:'N',code:'<abc>',id:'1',rank:1,move:0,name:'example',reason:'<markup>',risk:'缺报价',vol:null};
  const data={rows:[row,{...row,code:'UNRATED',rank:null},{...row,code:'TOOLOW',rank:21}],day:'test',ranked:2,private:'private'};
  ctx.window.SelectionView(root,[data],esc);
  assert.match(root.innerHTML,/&lt;abc>/);
  assert.match(root.innerHTML,/历史效果尚未验证/);
  assert.match(root.innerHTML,/波动资料不全/);
  assert.doesNotMatch(root.innerHTML+detail.innerHTML,/UNRATED|TOOLOW|<markup>|private|预检|sha256|Admin/);
  ctx.window.SelectionView(root,[],esc);
  assert.match(root.innerHTML,/暂无|暂时无法/);
  assert.doesNotMatch(root.innerHTML,/abc/);
});
test('Unresolved corporate actions suppress affected percentages but preserve rank and warning',()=>{
  const detail={},root={querySelector:()=>detail};
  const row={status:'N',code:'T',id:'T1',rank:3,move:901.4,name:'test',reason:'demo',risk:'代码或合并沿革待核',vol:45};
  ctx.window.SelectionView(root,[{rows:[row],day:'d',ranked:1}],String);
  assert.match(detail.innerHTML,/第 3 名/);
  assert.match(detail.innerHTML,/合并记录待核实/);
  assert.doesNotMatch(detail.innerHTML+root.innerHTML,/901\.40%|45\.00%/);
});
