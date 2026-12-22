'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync(__dirname+'/allocation.js','utf8');
const esc = s => s.replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');

function mount(name) {
  const window={PortalChecks:{other:1}};
  vm.runInNewContext(source,{window});
  const nodes=new Map();
  const root={
    set innerHTML(html) {
      const labels=[...html.matchAll(/<label class="field">([^<]+)/g)].map(m=>m[1]);
      assert.equal(new Set(labels).size,labels.length);
      for(const [,id] of html.matchAll(/data-allocation="(\w+)"/g)) {
        assert.ok(!nodes.has(id),id);
        nodes.set(id,{value:'',innerHTML:'',set textContent(v){this.innerHTML=esc(v);}});
      }
    },
    querySelector(s){const id=s.split('"')[1];assert.ok(nodes.has(id),id);return nodes.get(id);}
  };
  window.PortalChecks.portfolio(root,{esc,get boards(){assert.fail('board access');},get records(){assert.fail('records access');}});
  assert.equal(window.PortalChecks.other,1);
  function click(key='Check') {nodes.get(name+key).onclick(); return nodes.get(name+'Out').innerHTML;}
  function edit(values) {
    for(const [id,value] of Object.entries(values)) {
      const el=nodes.get(id);
      el.value=String(value);
      el.oninput();
      assert.match(nodes.get(name+'Out').innerHTML,/重新核对/);
    }
    return click();
  }
  return {click,edit,value:id=>nodes.get(id).value};
}

test('batch contract, stable tie, missing and empty, version conflict, clear and reset',()=>{
  const {click,edit,value}=mount('rank');
  const result=click('Demo');
  assert.match(result,/2026-03-09T13:30Z.*1. B · 0.*2. C · -1 · 并列.*3. A · -1 · 并列/);
  assert.match(result,/D 资格待查.*E 缺分.*F 不合格/);
  const reversed=value('scores').split('\n').reverse().join('\n');
  assert.equal(edit({scores:reversed}).replace('重复核对，仅计一次','首次留痕'),result);
  assert.match(edit({scores:reversed.replace('AA -1','AA 9')}),/同编号不同内容/);
  assert.match(click('0'),/缺批/);
  assert.match(click('1'),/合法完整空批/);
  assert.match(click('2'),/尚不可见/);
  assert.match(click('3'),/不兼容/);
  assert.match(click('Clear'),/已清空/);
  assert.equal(value('scores'),'');
  assert.equal(click('Demo'),result);
});

test('time, identity, eligibility, opposite directions and malformed scores',()=>{
  const {click,edit}=mount('rank');
  click('Demo');
  assert.match(edit({calendar:''}),/缺少允许/);
  assert.match(edit({calendar:'2026-03-10T20:00Z'}),/过期/);
  click('Clear');click('Demo');
  assert.match(edit({batch:'Z',expected:'Z',method:'A 减 B',scores:'A aa 1 -2 合格 0\nB bb 2 2 合格 0'}),/空席 1.*A · 3.*B · 0/);
  assert.match(edit({batch:'Y',expected:'Y',scores:'A xx 1 2 合格 0\nB xx 2 2 合格 1'}),/多义/);
  assert.match(edit({scores:'A AA Infinity 2 合格 1'}),/不是有效数值/);
  assert.match(edit({tie:'未定'}),/缺并列/);
});

test('locked cash, retain, replacement, missing score and limits',()=>{
  const {click,edit,value}=mount('weight');
  assert.match(click('Demo'),/锁仓占用 10000.*A · 续持.*B · 补位.*C · 退出.*D · 锁定.*股票 70000 分.*现金 30000/);
  assert.match(click('2'),/缓冲续持/);
  assert.match(click('0'),/单股超限.*不可行/);
  assert.match(click('1'),/抑制小幅调整.*抑制后仍有约束冲突/);
  assert.match(edit({single:60}),/1.00% → 0.00%.*仅核对所列条件/);
  click('Demo');
  const p=value('positions');
  assert.match(edit({positions:p.replace('A 1','A -')}),/缺分保留/);
  assert.match(edit({positions:p.replace('科技 可卖 1000','- 可卖 1')}),/缺行业.*超参与率容量/);
  assert.match(edit({positions:p.replace('可卖 1000','可卖 -')}),/缺成交量/);
  assert.match(edit({positions:p.replace('1000 0','1000 1')}),/未结挂单/);
  assert.match(edit({fresh:'过期'}),/过期/);
});

test('netting preserves attribution on missing or misassigned fills',()=>{
  const {click,edit}=mount('net');
  assert.match(click('Demo'),/原分账 7 股 · 合计变化 -1 股.*价值 · 原有 4 股 · 核对后 4 股.*短期 · 原有 3 股 · 核对后 2 股/);
  assert.match(edit({fees:4}),/费用差额 1 分.*保留原分账/);
  assert.match(click('0'),/无成交.*核对后 3 股/);
  assert.match(click('1'),/差额 0 股 · 费用差额 0 分.*冲突/);
  assert.match(click('2'),/超过账户/);
});

test('pending order, same ID replay, account, risk and expiry',()=>{
  const {click,edit}=mount('gap');
  assert.match(click('Demo'),/剩余差额 20 股/);
  assert.match(click(),/重复核对/);
  assert.match(edit({want:99}),/与参考金额不符/);
  assert.match(edit({amount:99000}),/同编号不同内容/);
  assert.match(click('Demo'),/重复核对/);
  assert.match(edit({first:'2026-03-06T21:00Z'}),/时点冲突/);
  assert.match(click('0'),/剩余差额 20 股/);
  assert.match(click('1'),/越界.*0 股/);
  assert.match(click('2'),/风险条件/);
  assert.match(edit({owner:'B'}),/账户不符/);
  click('Demo');
  assert.match(edit({free:1}),/资金不足/);
  assert.match(edit({checked:'2026-03-09T15:00Z'}),/过期/);
});

test('partial fills and stale events never roll back state',()=>{
  const {click,edit}=mount('events');
  assert.match(click('Demo'),/已成 4\/10.*持仓 4 股/);
  assert.match(click('0'),/待核.*最后有效状态 全部成交/);
  assert.match(edit({log:'2 2026-03-09T14:00Z <img> 1'}),/&lt;img&gt;.*待核/);
});

test('period gaps and source incompatibility remain visible',()=>{
  const {click}=mount('period');
  assert.match(click('Demo'),/股数差 5.*同期可对照 2\/2/);
  assert.match(click('0'),/错位.*缺批/);
  assert.match(click('1'),/效果不可比.*同期可对照 0\/2/);
});

test('view withdrawal, hard limit and invalid matrix remain independent',()=>{
  const {click,edit}=mount('risk');
  assert.match(click('Demo'),/合计 5.*方差贡献/);
  assert.match(click('0'),/撤回.*贡献 0.*有效软观点.*贡献 2/);
  assert.match(click('1'),/权重不平或超限/);
  assert.match(click('2'),/矩阵无效/);
  assert.match(edit({samples:1,max:40}),/样本不足.*不可行/);
});
