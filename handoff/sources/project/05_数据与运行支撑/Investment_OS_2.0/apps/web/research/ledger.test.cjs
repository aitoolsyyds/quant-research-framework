'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync(__dirname+'/ledger.js','utf8');
const esc = x => String(x).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
  .replaceAll('"','&quot;').replaceAll("'",'&#39;');
const raw = s => s.replaceAll('&quot;','"').replaceAll('&#39;',"'").replaceAll('&lt;','<')
  .replaceAll('&gt;','>').replaceAll('&amp;','&');

// A small control tree exercises the mounted handlers, including replacement of event rows.
function panel() {
  const window = {PortalChecks:{other:true}};
  vm.runInNewContext(source,{window});
  const nodes = new Map();
  const el = k=>nodes.get(k);
  function create(key) {
    let body = '';
    return {
      value:'', closest:()=>({}),
      get innerHTML() {return body;},
      get textContent() {return raw(body.replace(/<[^>]*>/g,''));},
      set textContent(x) {body=esc(x);},
      set innerHTML(html) {
        body=html;
        if (key==='events') for (const k of nodes.keys()) if (/^\d+-/.test(k)) nodes.delete(k);
        for (const m of html.matchAll(/<([a-z]+) [^>]*data-ledger="([^"]+)"([^>]*)>/g)) {
          const [,tag,id,attrs] = m;
          assert.ok(!nodes.has(id),'repeated control '+id);
          const node = create(id);
          if (tag==='select') {
            const options = html.slice(m.index).split('</select>')[0];
            node.value = options.match(/<option selected>([^<]+)/)?.[1] || '';
          } else node.value = raw(attrs.match(/value="([^"]*)"/)?.[1] || '');
          nodes.set(id,node);
        }
      }
    };
  }
  const root = create('root');
  root.querySelector = selector=>el(selector.match(/"([^"]+)"/)[1]) || null;
  window.PortalChecks.holdings(root,{esc});
  assert.equal(window.PortalChecks.other,true);
  const click = k => el(k).onclick();
  const fill = values => {
    for (const [key,value] of Object.entries(values)) {
      const target=el(key);
      assert.ok(target,'missing control '+key);
      target.value=value;
      root.oninput({target});
      target.onchange?.();
    }
  };
  const text = k=>el(k).textContent;
  const run = (data={})=>{fill(data);click('run');return text('result');};
  const add = (n,kind,values)=>{
    click('add');
    fill({[n+'-kind']:kind});
    fill(Object.fromEntries(Object.entries({time:'2025-06-03T10:1'+n,...values}).map(([k,v])=>[n+'-'+k,v])));
    return run();
  };
  return {el,click,fill,text,run,add,sample:i=>click('sample'+i)};
}

test('X07 X08 X11 · confirmed buy counted once, no automatic balance, zero fee boundary',()=>{
  const p=panel();
  assert.match(p.text('result'),/等待手填/);
  p.sample(0);
  assert.match(p.text('result'),/合成示例.*账面现金 959.00 · 持仓 4 股 · 总成本 40.00 · 费用 1.00 · 净值 999.00/);
  assert.match(p.text('rows'),/重复送达/);
  assert.match(p.run({'2-seq':'1',upper:'1'}),/持仓 4 股/);
  assert.match(p.text('rows'),/原样重放/);
  p.click('remove');
  assert.match(p.run({'1-n':'0'}),/零成交不得/);
  assert.match(p.run({'1-fee':'0'}),/账面现金 1000.00 · 持仓 0 股/);
  assert.match(p.run({'1-sid':'other'}),/身份未知/);
  assert.match(p.run({'1-sid':'SYN-A','1-n':'1.5'}),/非负整数/);
  assert.match(p.run({'1-n':'1','1-fee':'0.001'}),/最多两位/);
  assert.match(p.run({'1-fee':'0','1-price':'1e9'}),/非负金额/);
});

test('X07 X09 X11 · sell deviation does not reduce cash twice, settlement needs unique source and amount',()=>{
  const p=panel();p.sample(1);
  assert.match(p.text('result'),/1039.00 · 持仓 16 股 · 总成本 128.00 · 费用 1.00 · 净值 1199.00/);
  assert.match(p.text('result'),/待结算 39\.00.*可用 1000\.00.*参考偏差 1\.00/s);
  assert.match(p.run({'1-n':'21'}),/超过持仓/);
  p.sample(1);
  assert.match(p.add(2,'结算',{id:'S1',link:'F1',amount:'40'}),/金额不符/);
  assert.match(p.run({'2-amount':'39'}),/账面现金 1039.00.*待结算 0.00.*可用 1039.00/s);
  assert.match(p.add(3,'结算',{id:'S2',link:'F1',amount:'39'}),/已结算/);
});

test('X09 · confirmed cash flows, limits, holds and absent fee/calendar evidence',()=>{
  const p=panel();p.sample(2);
  assert.match(p.text('result'),/账面现金 899.00/);
  assert.match(p.add(3,'冻结',{id:'H',amount:'99'}),/可用 800.00/);
  assert.match(p.add(4,'入金',{id:'D',amount:'0.10'}),/可用 800.10/);
  assert.match(p.add(5,'出金',{id:'W',amount:'0.11'}),/可用 799.99/);
  assert.match(p.add(6,'解冻',{id:'R',amount:'100'}),/解冻超额/);
  assert.match(p.run({'6-amount':'99',calendar:''}),/可用 待核/);
  assert.match(p.run({calendar:'C',feeRule:''}),/税费规则/);
  assert.match(p.run({currency:''}),/缺少三字币种/);
});

test('X10 · split preserves cost and correct timing, repeat action, fractional shares and dividend',()=>{
  const p=panel();p.sample(6);
  assert.match(p.text('result'),/持仓 10 股 · 总成本 100.00/);
  assert.match(p.text('rows'),/未来行动/);
  assert.match(p.run({cut:'2025-06-03T10:45'}),/持仓 20 股 · 总成本 100.00/);
  assert.match(p.run({'2-den':'3'}),/碎股/);
  assert.match(p.run({'2-policy':'','2-den':'1'}),/行动依据缺失/);
  p.sample(2);
  assert.match(p.add(3,'拆并股',{id:'A1',time:'2025-06-03T10:02',num:'2',den:'1',policy:'合成拆股条款',effect:'2025-06-03T10:03'}),/持仓 20 股/);
  assert.match(p.text('rows'),/重复送达/);
  assert.match(p.add(4,'分红',{id:'DIV',amount:'0.10',policy:'手填'}),/账面现金 901.00.*待结算 2.00/s);
});

test('X11 X15 · stale cutoffs cannot reconcile, differences and excess risk, filters leave totals intact',()=>{
  const p=panel();p.sample(8);
  assert.match(p.text('result'),/陈旧快照.*不可比/);
  assert.doesNotMatch(p.text('result'),/项目一致/);
  p.sample(0);
  assert.match(p.run({balance:'958',shares:'5'}),/现金差异 1.00.*股数差异 -1/);
  assert.match(p.run({balance:'959',shares:'4',risk:'1'}),/超过手填单股上限/);
  const before=p.text('result');
  p.fill({filter:'unknown'});
  assert.match(p.text('rows'),/无匹配/);
  p.fill({filter:'F1'});
  assert.match(p.text('rows'),/买入/);
  assert.equal(before,p.text('result'));
  assert.match(p.run({mark:''}),/净值 缺估值价/);
  assert.match(p.run({source:''}),/核对中止/);
  assert.doesNotMatch(p.text('result'),/持仓 0/);
});

test('X13 · stale, changed, expired and unauthorized attempts preserve V2, reread allows only append',()=>{
  const p=panel();p.sample(7);
  assert.match(p.text('message'),/版本冲突.*V2/);
  const stored = p.text('saved');
  p.click('read');p.fill({right:'已失效'});p.click('keep');
  assert.match(p.text('message'),/失效/);
  p.fill({writer:'乙',right:'有效'});p.click('keep');
  assert.match(p.text('message'),/保管人/);
  p.fill({writer:'甲','1-price':'11','2-price':'11'});p.click('keep');
  assert.match(p.text('message'),/重放冲突/);
  assert.equal(p.text('saved'),stored);
  p.fill({'1-price':'10','2-price':'10'});
  p.add(3,'更正费用',{id:'C1',link:'F1',fee:'0.20',reason:'更正'});
  p.click('keep');
  assert.match(p.text('saved'),/V2.*V3.*959.80/);
});

test('X14 · deterministic chained fee corrections require latest id and a reason',()=>{
  const p=panel();p.sample(3);
  const before=p.text('result');
  assert.match(before,/959.80/);
  assert.equal(p.run(),before);
  assert.match(p.text('rows'),/F1 → C1/);
  assert.match(p.add(3,'更正费用',{id:'C2',link:'F1',fee:'0.50',reason:'二次核对'}),/最新成交版本/);
  assert.match(p.run({'3-link':'C1','3-reason':''}),/缺更正理由/);
  assert.match(p.run({'3-reason':'<img src=x>'}),/959.50/);
  assert.match(p.text('rows'),/C1 → C2/);
  assert.doesNotMatch(p.el('rows').innerHTML,/<img/);
  assert.match(p.run({'1-n':'999'}),/不足/);
});

test('X14 · collisions, missing tail, invalid time and event order stop replay',()=>{
  const p=panel();p.sample(4);
  assert.match(p.text('result'),/同编号内容冲突/);
  p.sample(5);
  assert.match(p.text('result'),/应为序号 2/);
  p.sample(2);
  assert.match(p.run({upper:'3'}),/截止序号/);
  assert.match(p.run({upper:'2','2-time':'2025-06-03T10:00'}),/时间倒序/);
  assert.match(p.run({'2-time':'2025-02-30T10:20'}),/缺失或无效/);
  p.click('reset');
  assert.match(p.text('result'),/等待手填/);
  assert.equal(p.text('saved'),'');
});

test('X08 · partial oldest lot retains remaining cents, then consumes the next purchase',()=>{
  const p=panel();
  p.sample(0);
  p.click('remove');
  assert.match(p.run({qty:'3',cost:'10.00'}),/持仓 7 股 · 总成本 50.00/);
  const sale = {sid:'SYN-A',price:'11',ref:'11',fee:'0'};
  assert.match(p.add(2,'卖出',{...sale,id:'S1',n:'1'}),/持仓 6 股 · 总成本 46.67/);
  assert.match(p.add(3,'卖出',{...sale,id:'S2',n:'3'}),/持仓 3 股 · 总成本 30.00/);
});

test('X13 · exact replay of a sequence does not increment the saved version',()=>{
  const p=panel();
  p.sample(1);
  p.click('keep');
  p.click('read');
  const before=p.text('saved');
  p.add(2,'卖出',{seq:'1',id:'F1',sid:'SYN-A',time:'2025-06-03T10:01',price:'10',ref:'10.25',n:'4',fee:'1'});
  p.fill({upper:'1'});
  p.click('keep');
  assert.match(p.text('message'),/没有新增事件序号/);
  assert.equal(p.text('saved'),before);
  p.click('read');
  assert.equal(p.el('version').value,'2');
});

test('X09 X15 · missing basis clears old totals and unconfirmed or adjusted events are rejected',()=>{
  const p=panel();
  p.sample(1);
  assert.match(p.run({calendar:''}),/已结算 待核.*可用 待核/);
  assert.match(p.run({confirm:'待核'}),/核对中止/);
  assert.equal(p.text('rows'),'');
  assert.match(p.run({confirm:'含复权资料'}),/复权资料不可入账/);
  assert.match(p.run({confirm:'已确认原始事件',mark:'0'}),/估值价为零/);
  p.click('keep');
  assert.equal(p.text('saved'),'');
});
