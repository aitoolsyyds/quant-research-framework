// Offline unit checks. No browser, network or formal application is started.
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const read = name => fs.readFileSync(__dirname+'/'+name,'utf8');
const html = read('../index.html');
const packet = JSON.parse(fs.readFileSync(0,'utf8'));
const logic = read('../app.js').split('const $ =')[0] + read('desk.js') + read('selection.js') + read('page-help.js') + read('home.js');
const elements = new Map([...html.split('<script id="snapshot"')[0].matchAll(/ id="(\w+)"/g)].map(m=>[m[1],{
  children:[],replaceChildren(){},append(){},querySelector(s){return s==="section"?{replaceWith(){}}:null},value:'',showModal(){this.open=true},close(){this.open=false},
  classList:{toggle(){}},setAttribute(){},focus(){}
}]));

const comparison=elements.get('toolsIntro');
const fields={};
comparison.querySelector=s=>fields[s]??={value:''};
comparison.querySelectorAll=s=>[fields.back={},fields.forward={}];
comparison.replaceChildren=()=>{comparison.innerHTML='';};
const location={hash:''};
const host = vm.createContext({
  URLSearchParams,packet,document:{createElement(){return {}},getElementById:id=>elements.get(id),addEventListener(){}},
  window:{addEventListener(){},scrollTo(){}}, location,
  history:{pushState(a,b,path){location.hash=path}},assert
});
vm.runInContext(logic, host);
vm.runInContext(`
bindWatch(); setSnapshot(packet); navigate('overview');assert.equal(active,'overview');
assert.equal(modules.length,15);
assert.equal(el('navigation').innerHTML.match(/aria-current/g).length,1);
assert.ok(el('overview').innerHTML.includes('MRNA'));
for(const [page] of modules){
  navigate(page);
  assert.equal(active,page);
  assert.ok(el('pageHelp').innerHTML.includes('怎么用'));
  assert.equal([el('overview'),el('child'),el('business')].filter(e=>!e.hidden).length,1);
  assert.equal(el('formal').hidden,true);
}
navigate('overview');
chooseBoard(4);
openStock(boards[4].rows.find(r=>r.code==='CODX').id);
assert.equal(location.hash,'#quant/watch');
assert.equal(el('child').hidden,false);
assert.ok(el('detail').innerHTML.includes('曾有停牌'));
assert.ok(el('navigation').innerHTML.includes('五榜观察'));
const firsts=['MRNA','HOUR','RCEL','GNLN','IMUX'];
const counts=[1915,746,665,2492,2492];
let tested=0;
for(let j=0;j<5;j++){
  chooseBoard(j);
  const b=boards[j];
  assert.equal(matches.length,20);
  assert.equal(matches[0].code,firsts[j]);
  assert.equal(b.ranked,counts[j]);
  if (j===1 || j===2) {
    assert.equal(postReview.tables[b.file].ranked,j===1?758:676);
    const note=el('toolsIntro').innerHTML;
    assert.ok(note.includes('事后复核'));
    if(j===2){
      assert.ok(note.includes('VNCE 未评分 → 3'));
      assert.ok(note.includes('VMD 20 → 21'));
      assert.ok(el('toolsIntro').querySelector('tbody').innerHTML.includes('VNCE'));
    }
  } else assert.equal(el('toolsIntro').innerHTML,'');
  assert.ok(el('detail').innerHTML.includes(firsts[j]));
  assert.equal(el('next').disabled,true);
  const q=term=>{el('query').value=term;el('query').oninput()};
  q(firsts[j].toLowerCase());
  assert.equal(matches[0].code,firsts[j]);
  q('no-ticker-<bad>');
  assert.equal(el('empty').hidden,false);
  assert.equal(el('rows').innerHTML,'');
  el('reset').onclick();
  assert.equal(matches.length,20);
  view=2;selected=null;refresh();
  assert.equal(matches.length,b.rows.length-b.ranked);
  assert.ok(el('detail').innerHTML.includes('未评分原因'));
  el('next').onclick();assert.equal(page,1);
  el('prev').onclick();assert.equal(page,0);
  view=3;selected=null;refresh();
  assert.ok(matches.length>0 && matches.every(hasNotice));
  for(const row of b.rows){
    stockDetail(row.id);
    const body=el('detail').innerHTML;
    assert.ok(body.includes(esc(row.reason)) && body.includes(esc(row.id)));
    assert.ok(body.includes(esc(row.risk)));
    if(row.vol==null)assert.ok(body.includes('缺数据'));
    if(row.event)assert.ok(body.includes(esc(row.event)));
    tested++;
  }
}
chooseBoard(4);
assert.equal(metric(matches[0]),'-91.90%');
el('query').value='UPLD';el('query').oninput();
assert.ok(el('detail').innerHTML.includes('拟自愿退市'));
const hit=selected;
chooseBoard(3,hit);
assert.equal(selected,hit);
assert.ok(el('rows').innerHTML.includes('UPLD'));
assert.ok(page>0);
assert.equal(tested,13213);
assert.ok(Object.values(sources).every(s=>s.sha.length===64&&!s.url));
el('info').onclick();
assert.ok(el('sources').open && el('sourceBody').innerHTML.includes('原件索引'));
el('close').onclick();
assert.equal(el('sources').open,false);
assert.equal(pct(null),'—');assert.equal(pct(0),'0.00%');
assert.equal(esc('<img>'),'&lt;img&gt;');
`,host);
console.log('五榜、搜索、空结果、恢复、分页、跨榜、公告、缺值、来源逻辑检查通过，详情行数',vm.runInContext('tested',host));
