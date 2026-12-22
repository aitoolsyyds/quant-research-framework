const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs=require('node:fs'), vm=require('node:vm');
function node(){
  const parts=new Map();
  return {children:[],append(x){this.children.push(x)},prepend(x){this.children.unshift(x)},replaceChildren(){this.children=[]},
    querySelector(key){if(!parts.has(key))parts.set(key,node());return parts.get(key)}};
}
const window={};
vm.runInNewContext(fs.readFileSync(__dirname+'/review.js','utf8'),{window,document:{createElement:node}});
function run(page,i=0){
  const root=node();
  window.PortalChecks[page](root,{esc:x=>x.replaceAll('<','&lt;')});
  const group=root.children[i], read=s=>group.querySelector(s);
  function attempt(idx,v={}){
    if(idx!==null)read('[data-example="'+idx+'"]').onclick();
    for(const [k,val] of Object.entries(v)) read('[data-entry="'+k+'"]').value=val;
    read('[data-check]').onclick();
    return read('[role=status]').textContent;
  }
  attempt.history=read('[data-history]');
  attempt.reset=()=>read('[data-reset]').onclick();
  return attempt;
}
test('Market: bound the view to the original period',()=>{
  const call=run('macro');
  assert.match(call(0),/生产者或受益、采购者或承压/);
  assert.match(call(1),/事后记录/);
  assert.match(call(2),/分开报告/);
  assert.match(call(0,{at:'2025-02-29'}),/有效日期/);
  assert.equal(call.history.children.length,3);
});
test('Policy: changes to drafts cannot silently overwrite the original',()=>{
  const call=run('personal');
  assert.match(call(0),/短期重评，长期未到期/);
  assert.match(call(1),/规划草案 15000，原政策 P1 仍为 8000/);
  assert.match(call(2),/缺硬限额/);
  assert.match(call(1,{base:'7'}),/冲突/);
  assert.match(call(0,{long:'2024-03-02'}),/期限|到期顺序/);
  call.reset();assert.equal(call.history.children.length,0);
});
test('Evidence: same-day events, late revisions and revoked citations',()=>{
  const call=run('research');
  assert.match(call(0),/待定位/);assert.match(call(1),/披露/);
  assert.match(call(2),/同日多事件/);assert.match(call(3),/窗口外/);
  assert.match(call(1,{action:'留存验证请求'}),/未发送/);
  assert.match(call(1,{action:'留存验证请求'}),/重复请求/);
  assert.match(call(1,{action:'记录未支持结论',revision:'V9'}),/未找到/);
  assert.match(call(1,{action:'记录未支持结论'}),/记录未支持结论/);
  assert.match(call(1,{action:'撤回引用'}),/缺证据.*记录未支持结论/);
  assert.match(call(1,{action:'留存验证请求'}),/不能建立/);
  assert.match(call(1,{quote:'other'}),/冲突/);
});
test('Matched windows: full eligible denominator is preserved',()=>{
  const call=run('opportunities');
  assert.match(call(0),/90\/100.*缺分 10.*无资格 4.*对因子组 -2/);
  assert.match(call(1),/不比较/);assert.match(call(2),/缺批/);
  assert.match(call(0,{rated:'101'}),/未留存/);
});
test('Intents: partial reports, cancellation, out-of-order and retry',()=>{
  const call=run('execution');
  assert.match(call(0),/重复回报 1.*已确认 4 股.*待查 6 股.*1039.00.*偏差 1.00/);
  assert.match(call(0,{via:'目标'}),/沿用原意图.*已确认 4 股/);
  assert.match(call(0,{quantity:'9'}),/同号内容冲突/);
  assert.match(call(1),/已撤余 6 股/);assert.match(call(2),/全部成交/);
  assert.match(call(3),/上限 0 股.*费用 0.00/);
  assert.match(call(3,{open:'10'}),/上限 4 股/);
  assert.match(call(3,{open:''}),/无可执行报价/);
  assert.match(call(3,{events:'1|确认成交|1'}),/同一回报序号/);
  assert.match(call(0,{key:'R',checkpoint:'发送前撤回'}),/停止旧意图/);
  assert.match(call(0,{key:'R'}),/此前已撤回/);
  assert.match(call(0,{key:'F',checkpoint:'发送后结果未知'}),/不重发/);
  assert.match(call(0,{key:'F',quantity:'7'}),/冲突/);
  assert.match(call(0,{key:'Q',events:'2|接受|0'}),/缺号/);
  for(const via of ['人工','目标'])assert.match(call(0,{via,cap:'9'}),/限额/);
});
test('Costs: uncovered periods and negative stress outcome',()=>{
  const call=run('execution',1);assert.match(call(0),/8\/10.*转负/);assert.match(call(1),/缺覆盖/);
  assert.match(call(0,{count:'11'}),/未留存/);
});
test('Workflow: repeated events, unknown outcomes, replay, errors and rights',()=>{
  const call=run('infrastructure');
  assert.match(call(1),/先收件/);assert.match(call(0),/留存/);assert.match(call(0),/重复事件/);
  assert.match(call(1),/已手录/);assert.match(call(2),/待查.*2025-02-01/);
  assert.match(call(2,{ref:'C-03'}),/C-02、C-03/);
  assert.match(call(2,{ref:'C-04',status:'记录写失败'}),/记录写失败/);
  assert.match(call(2,{ref:'C-04',status:'未登录'}),/鉴权问题/);
  assert.match(call(2,{ref:'C-05',status:'额度耗尽'}),/额度耗尽/);
  assert.match(call(3),/不可用于交易/);assert.match(call(4),/预算或单价/);
  assert.match(call(0,{operation:'重看断点'}),/结果 1，不重复/);
});
test('Bound snapshots, rights, current qualification and historical evidence',()=>{
  const call=run('data');
  assert.match(call(0),/普通股 A。24 见 资料 A/);assert.match(call(1),/缺许可/);
  assert.match(call(2),/可读完整版本 V1/);
  assert.match(call(3),/结果一致/);assert.match(call(4),/副本与原查询一致/);
  assert.match(call(4,{acl:'允许报告引用',purpose:'公开报告'}),/原件登记/);
  assert.match(call(0,{batch:'new'}),/旧记录保留/);
  assert.match(call(0,{universe:'A|普通股|2025-01-01|2024-01-01'}),/区间错误/);
});
test('Input markup is escaped and replay does not append records',()=>{
  const call=run('macro');call(0,{subject:'<tag>'});call(0,{subject:'<tag>'});
  assert.equal(call.history.children.length,1);assert.doesNotMatch(call.history.children[0].innerHTML,/<tag>/);
});

test('Only the main Portal hosts the independent review panels',()=>{
  const html=fs.readFileSync(__dirname+'/../index.html','utf8');
  const scripts=Array.from(html.matchAll(/<script src="research\/([a-z-]+)\.js"/g),m=>m[1]);
  const mount=vm.createContext({window:{}});
  for(const file of ['allocation','performance','exposure','ledger','evidence','method','review']){
    assert.ok(scripts.includes(file)&&scripts.indexOf(file)<scripts.indexOf('home'),file);
    vm.runInContext(fs.readFileSync(__dirname+'/'+file+'.js','utf8'),mount);
  }
  assert.deepEqual(Object.keys(mount.window.PortalChecks).sort(),
    'personal opportunities macro research data infrastructure execution risk holdings portfolio performance evolution factors'.split(' ').sort());
});
