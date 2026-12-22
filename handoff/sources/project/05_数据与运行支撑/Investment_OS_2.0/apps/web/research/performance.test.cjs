'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = require('node:fs').readFileSync(__dirname + '/performance.js','utf8');

function page() {
  const nodes = {}, window = {PortalChecks:{other:true}};
  vm.runInNewContext(source, {window});
  const root = {querySelector(selector) {
    const k = selector.split('"')[1];
    assert.ok(this.innerHTML.includes('data-perf="' + k + '"'), k);
    return nodes[k] ??= {value:'',innerHTML:''};
  }};
  window.PortalChecks.performance(root,{esc:x=>String(x).replaceAll('<','&lt;')});
  assert.equal(window.PortalChecks.other,true);
  const get = k => root.querySelector('[data-perf="' + k + '"]');
  const click = k => { get(k).onclick(); return get('status').textContent + get('out').innerHTML; };
  const run = values => {
    for (const [k,v] of Object.entries(values)) { get(k).value = v; get(k).oninput(); }
    return click('run');
  };
  return {click,run,get,root};
}

test('synthetic snapshot, geometric return, split, drawdown, gross fees, two benchmarks and residuals', () => {
  const {click,root} = page();
  const html = click('demo');
  for (const text of ['合成','1000.00','990.00','-1.00%','-10.00%','期末未恢复','理论除权价 30.00',
    '费用前损益 -8.00','净损益 -10.00','累计偏差 -0.75','累计偏差 -0.96','价格差成本 10.00',
    '无法区分价差与延迟','残差 0.00','因子贡献 -0.50%','决策时不可见','事后事实不支持','不能作为独立验证','不年化'])
    assert.ok(html.includes(text),text);
  assert.doesNotMatch(html,/NaN|Infinity/);
  const keys = Array.from(root.innerHTML.matchAll(/data-perf="(.*?)"/g),m=>m[1]);
  assert.equal(new Set(keys).size,keys.length);
});

test('deposit, withdrawal and timing boundaries', () => {
  const {click,get,run} = page();
  assert.match(click('deposit'),/累计净收益.*?0\.00%/);
  const original = get('book').value;
  assert.match(run({book:original.replace('200,0,0,200,100','50,0,0,50,-50')}),/账面损益.*?0\.00/);
  assert.match(run({book:original.replace('100,期末','100,未知')}),/时点不明/);
  assert.match(run({book:original.replace('200,0,0,200,100,期末','220,0,0,220,100,期初')}),/累计净收益.*?10\.00%/);
});

test('counterexamples, no stale output, immutable history and reset', () => {
  const {click,get,run} = page();
  const initial = click('demo');
  for (const [k,re] of [['price',/价格缺失/],['mixed',/版本冲突/],['duplicate',/重复分红/]]) {
    assert.match(click(k),re);
    assert.equal(get('out').innerHTML,'');
    assert.match(get('status').textContent,/上次账本复算 20/);
  }
  assert.match(click('gap'),/双边现金不符.*转出方差 20.00/);
  get('history').value = '0';
  get('history').onchange();
  assert.ok(initial.endsWith(get('out').innerHTML));
  assert.equal(get('transfer').value,'2,10,20,20');
  assert.match(run({marks:get('marks').value.replace('24.5','25')}),/与账面差 10.00/);
  click('clear');
  assert.equal(get('book').value + get('history').innerHTML,'');
});

test('partial scope, duplicate dates, currency, injection and implementation shortfall', () => {
  const {click,get,run} = page();
  click('demo');
  const result = run({basis:get('basis').value.replace('USD','AUD'),refs:'S,,R,,C,M',
    parts:'X,,12\n<img>,,0',fill:'卖,10,11,10.5,10,1'});
  for (const r of [/甲.*不可比/,/乙 · 样本乙 累计/,/缺少目标、成交/,/未知行业/,/残差 -20.00/,/决策至到达 5.00/,/&lt;img/])
    assert.match(result,r);
  assert.doesNotMatch(result,/<img>/);
  assert.match(run({costs:''}),/必要费用缺失/);
  assert.match(run({marks:''}),/持仓覆盖不齐/);
});

test('recovery, zero active variance and monthly annualization', () => {
  const {run} = page();
  const days = Array.from({length:13},(_,i)=>new Date(Date.UTC(2024,i+1,0)).toISOString().slice(0,10));
  const book = days.map((d,i)=>d+',A,V,100,0,0,100,0,期末,0').join('\n');
  const data = {book,costs:days.slice(1).map(d=>d+',0,0,0,0').join('\n'),
    bench:days.slice(1).map(d=>d+',0,0').join('\n'),basis:'甲,B,USD,净总回报,同池,完整'};
  const r = run(data);
  assert.match(r,/几何年化 0.00%/);
  assert.match(r,/信息比率 不可算/);
  assert.doesNotMatch(r,/Infinity|NaN/);
  assert.match(run({book:book.replace('02-29,A,V,100,0,0,100','02-29,A,V,90,0,0,90')}),/恢复于 2024-03-31/);
  assert.match(run({book:book.replace('2024-02-29','2024-01-31')}),/日期无效、重复/);
});

test('dated corrections preserve original snapshot and local gaps do not hide valid results', () => {
  const {click,run,get} = page();
  click('demo');
  const basis = get('basis').value.replace('完整','缺退出价');
  const next = run({book:get('book').value.replaceAll('V1','V2').replace('990','1000'),
    marks:get('marks').value.replace('24.5','25'),basis,strategies:'一,500,490,-8',
    stress:'2025-02-01,2025-03-31,5'});
  for (const text of ['合成样例编辑','A · V2','缺退出价','乙 · 样本乙','分账与账户存在差异','区间未对齐'])
    assert.ok(next.includes(text),text);
  get('history').value = '0';
  get('history').onchange();
  assert.match(get('out').innerHTML,/A · V1/);
  assert.match(get('marks').value,/24\.5/);
  assert.match(run({marks:get('marks').value.replace('20,24.5','19,24.5')}),/拆股数量不守恒/);
});
