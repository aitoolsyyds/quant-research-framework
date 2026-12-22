'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(__dirname + '/discovery.js', 'utf8');
const esc = v => String(v ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;');

// Synthetic build.py-shaped fixtures. Deliberately reuse a ticker across two IDs.
const first = {id:'one', code:'AAA', name:'测试甲', rank:1, score:99.91, move:0,
  vol:null, reason:'动量说明', risk:'观察日缺失', status:'N', directory:'目录时间'};
const second = {id:'two', code:'AAA', name:'测试乙', rank:null, score:null, reason:'缺端点'};
const board = (title, rows, day = '2025-06-30') => ({
  title, label:title, day, rows, cutoff:'截止时点', file:title + '.csv', note:'仅限诊断'
});
const sample = [
  board('长线动量', [first, second]),
  board('长线毛利资产比', [{...first, move:null, gp:12.1, event:'公告事项',
    filing:'编号ABC', received:'收件时刻', evidence:'分类依据', reason:'年报直核'}]),
  board('短线反转', [{...first, code:'BBB', move:-2.13, reason:'短线说明'}], '2025-07-02')
];

// Exercise the two public renderers and their actual handlers, without a browser or storage APIs.
function portal(boards = sample) {
  const routes = [];
  const window = {PortalSections:{other:true}};
  vm.runInNewContext(source, {window});
  assert.equal(window.PortalSections.other, true);
  function mount(key, index = 0) {
    const parts = new Map();
    const root = {innerHTML:'', querySelector(selector) {
      assert.ok(this.innerHTML.includes(selector.slice(1,-1)), selector);
      if (!parts.has(selector)) parts.set(selector, {...root, innerHTML:this.innerHTML});
      return parts.get(selector);
    }};
    window.PortalSections[key](root, {boards, index, esc, go:route => routes.push(route)});
    const view = root.querySelector('[data-discovery]');
    return {
      html:root.innerHTML,
      manual(value) { view.querySelector('[data-manual]').value = value; },
      part:name => parts.get('[data-' + name + ']'),
      input(field, value) {
        view.oninput({target:{dataset:{field}, value, checked:value}});
      },
      click(dataset) { view.onclick({target:{dataset}}); }
    };
  }
  return {mount, routes};
}

function keys(html, attr = 'card') {
  return [...html.matchAll(new RegExp('data-' + attr + '="([^"]+)"', 'g'))]
    .map(m => m[1].replaceAll('&quot;', '"').replaceAll('&amp;', '&'));
}

test('no snapshot or identifiable rows produces no fabricated card', () => {
  for (const data of [[], [board('长线动量', [])], [board('短线追涨', [{id:''}])]]) {
    const {mount} = portal(data);
    const list = mount('opportunities');
    assert.match(list.part('results').innerHTML, /没有可定位/);
    const research = mount('research');
    assert.match(research.part('detail').innerHTML, /没有可定位/);
    research.input('lookup', 'AAA');
    assert.match(research.part('hits').innerHTML, /0 张匹配/);
  }
});

test('merge only the same ID, horizon and date, keep source evidence and unscored rows', () => {
  const {mount, routes} = portal([...sample, board('长线动量', [first], '2025-05-30')]);
  const list = mount('opportunities');
  const body = list.part('results');
  const [a, b] = keys(body.innerHTML);
  assert.equal(keys(body.innerHTML).length, 2);
  assert.notEqual(a, b);
  assert.match(body.innerHTML, /长线毛利资产比 第 1 名/);
  assert.match(body.innerHTML, /未评分/);
  list.input('scope', '全部期限');
  assert.equal(new Set(keys(body.innerHTML)).size, 4);
  list.click({follow:a});
  list.input('followed', true);
  assert.deepEqual(keys(body.innerHTML), [a]);
  list.click({card:a});
  assert.deepEqual(routes, ['research']);
  const research = mount('research');
  const detail = research.part('detail');
  for (const text of ['取消关注','动量说明','年报直核','公告事项','编号ABC','收件时刻','分类依据',
    '毛利 / 总资产 12.10%', '12–1 动量 0.00%', 'NATR14 未提供', '长线动量.csv', '截止时点']) {
    assert.ok(detail.innerHTML.includes(text), text);
  }
  assert.doesNotMatch(detail.innerHTML, /测试乙|短线说明|99\.91/);
  research.click({follow:a});
  research.click({route:'opportunities'});
  assert.match(mount('opportunities').part('results').innerHTML, /没有匹配/);
  assert.deepEqual(routes, ['research', 'opportunities']);
});

test('search, switch horizon, edit separate drafts and return to filtered opportunities', () => {
  const {mount, routes} = portal();
  const research = mount('research');
  const detail = research.part('detail');
  research.input('lookup', 'aaa');
  const [a, b] = keys(research.part('hits').innerHTML);
  research.click({card:a});
  const fields = {decision:'观察', price:'22.50', financial:'财报期间未核', valuation:'待核净债务',
    counter:'一次性收益', failure:'假设被推翻', review:'披露后重评', horizon:'一季', until:'2025-09-30'};
  for (const [key, value] of Object.entries(fields)) research.input(key, value);
  research.input('lookup', '不存在');
  assert.ok(detail.hidden);
  assert.match(research.part('hits').innerHTML, /0 张匹配/);
  research.input('lookup', 'two');
  assert.deepEqual(keys(research.part('hits').innerHTML), [b]);
  research.click({card:b});
  assert.equal(detail.hidden, false);
  assert.match(detail.innerHTML, /缺端点/);
  assert.doesNotMatch(detail.innerHTML, /一次性收益|22\.50/);
  research.input('lookup', 'BBB');
  research.click({card:keys(research.part('hits').innerHTML)[0]});
  assert.match(detail.innerHTML, /ROC10 -2\.13%/);
  assert.doesNotMatch(detail.innerHTML, /待核净债务|22\.50|编号ABC/);
  assert.deepEqual(keys(detail.innerHTML), [a]);
  research.click({card:a});
  for (const value of Object.values(fields)) assert.ok(detail.innerHTML.includes(value), value);
  research.click({route:'opportunities'});
  const list = mount('opportunities');
  list.input('decision', '观察');
  list.input('price', '已填写');
  const body = list.part('results');
  assert.deepEqual(keys(body.innerHTML), [a]);
  assert.match(body.innerHTML, /≤ 22\.50/);
  list.input('scope', '短线');
  assert.match(body.innerHTML, /没有匹配/);
  assert.deepEqual(routes, ['opportunities']);
  assert.doesNotMatch(portal().mount('opportunities').part('results').innerHTML, /22\.50/);
});

test('review notes freeze the previous judgment in memory without starting a task', () => {
  const {mount, routes} = portal();
  const list = mount('opportunities');
  const [a, b] = keys(list.part('results').innerHTML);
  list.click({card:a});
  const r = mount('research');
  r.click({review:'save'});
  assert.match(r.part('reviews').innerHTML, /请先填写/);
  r.input('thesis', '原先判断');
  r.input('review', '核对修订 <正文>');
  r.input('price', '20.70');
  r.click({review:'save'});
  r.input('thesis', '修订判断');
  r.input('review', '核对下期披露');
  r.click({review:'save'});
  const history = r.part('reviews').innerHTML;
  assert.match(history, /核对修订 &lt;正文&gt;[\s\S]*原先判断[\s\S]*20\.70[\s\S]*核对下期披露[\s\S]*修订判断/);
  assert.ok(mount('research').part('detail').innerHTML.includes(history));
  r.input('lookup', 'two');
  r.click({card:b});
  assert.doesNotMatch(r.part('detail').innerHTML, /原先判断|核对下期披露/);
  assert.deepEqual(routes, ['research']);
});

test('sort numeric price limits, keep invalid or missing values out of set conditions', () => {
  const {mount} = portal();
  const list = mount('opportunities');
  const [a, b] = keys(list.part('results').innerHTML);
  list.click({card:a});
  const r = mount('research');
  for (const v of ['0', '-1', 'NaN', 'Infinity', '123abc']) {
    r.input('price', v);
    assert.match(r.part('validation').textContent, /大于零/);
  }
  const check = mount('opportunities');
  check.input('price', '已填写');
  assert.deepEqual(keys(check.part('results').innerHTML), []);
  r.input('price', '100');
  assert.equal(r.part('validation').textContent, '');
  r.input('lookup', '测试乙');
  r.click({card:b});
  r.input('price', '9.9');
  const sorted = mount('opportunities');
  sorted.input('sort', '上限从低到高');
  assert.deepEqual(keys(sorted.part('results').innerHTML), [b, a]);
  sorted.input('sort', '上限从高到低');
  assert.deepEqual(keys(sorted.part('results').innerHTML), [a, b]);
});

test('page all rows, select current board, clear page on search, leave snapshot unchanged', () => {
  const rows = Array.from({length:18}, (_, i) => ({...first, id:'K'+i, rank:i+1}));
  const boards = [sample[0], board('短线追涨', rows)];
  const before = JSON.stringify(boards);
  const {mount} = portal(boards);
  const list = mount('opportunities', 1);
  const body = list.part('results');
  assert.equal(keys(body.innerHTML).length, 15);
  list.click({page:'1'});
  assert.equal(keys(body.innerHTML).length, 3);
  list.input('query', 'k0');
  assert.equal(keys(body.innerHTML).length, 1);
  assert.match(body.innerHTML, /K0/);
  assert.equal(JSON.stringify(boards), before);
});

test('escape snapshot and hand-entered text on every remount, allow only research routes', () => {
  const unsafe = '</textarea><img src=x onerror="bad()">';
  const {mount, routes} = portal([board('长线动量', [{...first, name:unsafe, reason:unsafe, filing:unsafe}])]);
  const list = mount('opportunities');
  assert.doesNotMatch(list.part('results').innerHTML, /<img/);
  list.click({card:keys(list.part('results').innerHTML)[0]});
  const r = mount('research');
  r.input('thesis', unsafe);
  r.input('review', unsafe);
  r.input('price', unsafe);
  const next = mount('research');
  assert.doesNotMatch(next.part('detail').innerHTML, /<img/);
  assert.ok(next.part('detail').innerHTML.includes(esc(unsafe)));
  next.click({route:'execution'});
  next.click({route:'quant/watch'});
  assert.deepEqual(routes, ['research', 'quant/watch']);
});

function fill(view, fields) {
  for (const [key, value] of Object.entries(fields)) view.input(key, value);
}

function openCard(mount) {
  const list = mount('opportunities');
  list.click({card:keys(list.part('results').innerHTML)[0]});
  return mount('research');
}

test('manual card needs no board and keeps distinct confirmed versions and related unconfirmed leads', () => {
  const {mount, routes} = portal([]);
  const list = mount('opportunities');
  list.manual(' ');
  list.click({create:'manual'});
  assert.match(list.part('message').textContent, /永久 ID/);
  list.manual('SEC-1');
  list.click({create:'manual'});
  const card = mount('research');
  assert.match(card.part('detail').innerHTML, /手工证据 · SEC-1/);
  fill(card, {topic:'业绩', documentId:'D', revision:'v1', fact:'净利 10 USD', source:'披露',
    thesis:'原假设', decision:'观察', priority:'高'});
  const event = () => { card.click({note:'event'}); return card.part('events').innerHTML; };
  assert.match(event(), /新线索 · 高/);
  assert.match(event(), /已记录/);
  card.input('source','镜像');
  assert.match(event(), /不重复触发[\s\S]*披露、镜像/);
  card.input('fact','净利 12 USD');
  assert.match(event(), /同版本事实冲突/);
  fill(card, {revision:'v2', thesis:'新假设'});
  assert.match(event(), /请核对上版/);
  card.input('previous','v1');
  assert.match(event(), /净利 10 USD[\s\S]*原假设[\s\S]*修订重评[\s\S]*v1 → v2[\s\S]*新假设/);
  fill(card, {documentId:'', previous:'', source:'<未核>', fact:'净利 13 USD'});
  assert.match(event(), /#3[\s\S]*&lt;未核&gt;[\s\S]*同主题关联保留 #1、#2/);
  assert.match(mount('opportunities').part('results').innerHTML, /手工线索 3 · 未跟踪 · 有修订/);
  assert.deepEqual(routes, ['research']);
});

test('watch retains prior reasons, distinguishes outages, expiry and explicit abandonment', () => {
  const {mount} = portal();
  const r = openCard(mount);
  const save = () => { r.click({note:'watch'}); return r.part('watch').innerHTML; };
  assert.match(save(), /UTC/);
  fill(r, {decision:'观察', thesis:'首次理由', cause:'等待公告', checkedAt:'2025-06-01T00:00Z',
    expiry:'2025-06-03T00:00Z', connection:'正常'});
  assert.match(save(), /观察中 · 2025-06-01/);
  assert.match(save(), /同次核对已记录/);
  fill(r, {cause:'资料断开', connection:'失联', checkedAt:'2025-06-02T00:00Z'});
  assert.match(save(), /观察中断[\s\S]*最近正常 · 2025-06-01/);
  fill(r, {cause:'条件失效', connection:'正常', checkedAt:'2025-06-03T00:00Z'});
  assert.match(save(), /到期 · 2025-06-03/);
  fill(r, {decision:'放弃', cause:'反证', thesis:'新理由'});
  assert.match(save(), /冲突/);
  r.input('checkedAt','2025-06-04T00:00Z');
  assert.match(save(), /放弃 · 2025-06-04[\s\S]*反证[\s\S]*首次理由/);
  assert.match(mount('research').part('detail').innerHTML, /观察中断/);
  assert.match(mount('opportunities').part('results').innerHTML, /· 放弃/);
});

test('trend excludes later revisions, uses exact cents and refuses incomplete or ambiguous history', () => {
  const {mount} = portal();
  const r = openCard(mount);
  const a = '2026-03-04 2026-03-04T21:10Z 9.30 正常 A';
  const b = '2026-03-05 2026-03-05T21:10Z 10.20 正常 B';
  const trend = (...lines) => {
    r.input('quotes', lines.join('\n'));
    r.click({note:'trend'});
    return r.part('trend').innerHTML;
  };
  fill(r, {cutoff:'2026-03-05T21:10Z', sessions:'2026-03-04T21:00Z 2026-03-05T21:00Z'});
  const before = trend(a,b);
  assert.match(before, /change-v1[\s\S]*首末差额 0.90 USD/);
  assert.equal(trend(a,b,'2026-03-05 2026-03-06T00:00Z 77.00 正常 C'), before);
  assert.match(trend(a), /历史不足/);
  assert.match(trend(a,b,b), /同日多条/);
  for (const bad of ['停牌','未核','未知']) assert.doesNotMatch(trend(a,b.replace('正常',bad)), /首末差额/);
  assert.match(trend(a,b.replace('21:10','20:30')), /早于收盘/);
  assert.match(trend(a,b.replace('10.20','0.00')), /正数/);
  r.input('cutoff','2026-02-30T21:10Z');
  assert.match(trend(a,b), /窗口/);
});
