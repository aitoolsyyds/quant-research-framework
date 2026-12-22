'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const window = {};
vm.runInNewContext(fs.readFileSync(__dirname + '/transfer.js', 'utf8'), {window});
const esc = s => String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
const ids = ['01', '02', '03', '04', 'Portal'];
const empty = {sent:0, received:0, recorded_accepted:0, consumed:0, rejected:0, invalid:0, verified:false};
const full = {...empty, sent:1, received:1, recorded_accepted:1, consumed:1, verified:true};
function fixture(same = 5, changes = {}, reason = 'incomplete_or_mismatched') {
  const parties = Object.freeze(Object.fromEntries(ids.map(id => [id, Object.freeze(changes[id] ?? full)])));
  const check = Object.freeze({parties, same_snapshot:same, required:5,
    status:same === 5 ? 'verified' : 'unverified', reason:same === 5 ? null : reason});
  return Object.freeze({status:'ok', read_only:true, as_of:'<stamp>', checks:Object.freeze({'D00-10':check})});
}

function mount(control) {
  const ui = {};
  const root = {
    set innerHTML(html) {
      ui.html = html;
      for (const [,key] of html.matchAll(/ data-(\w+)/g)) ui[key] = {};
    },
    querySelector(selector) { return ui[selector.slice(6,-1)]; }
  };
  window.PortalTransfer(root, {esc}, control);
  ui.change = (field, value) => {
    ui[field].value = value;
    ui[field].onchange();
  };
  return ui;
}

test('real coverage comes from D00-10 and permits older rejected receipts', () => {
  const {html} = mount(fixture(5, {'01':{...full, rejected:4, received:2}}));
  assert.match(html, /同批 5 \/ 5/);
  assert.match(html, /01 · 独立来源已匹配[\s\S]*接收 2.*登记签收 1.*实际消费 1.*拒收 4/);
  assert.match(html, /&lt;stamp&gt;/);
  assert.doesNotMatch(html, /<details[^>]* open|<stamp>/);
  const split = mount(fixture(3, {'02':{...full, sent:2}})).html;
  assert.match(split, /02 · 独立来源已匹配，另有发送未签收/);
  assert.match(split, /同批 3 \/ 5/);
  assert.doesNotMatch(split, /五方独立来源匹配同一快照/);
});

test('five different gaps, including a recorded acceptance with no verified consumption', () => {
  const {html} = mount(fixture(0, {
    '01':empty, '02':{...empty, sent:1}, '03':{...empty, sent:1, received:1, rejected:1},
    '04':{...full, invalid:1, consumed:0, verified:false}, Portal:{...full, verified:false}
  }, 'missing_verifier'));
  for (const text of ['同批 0 / 5','缺独立核验来源','01 · 缺发送记录','02 · 缺有效收件',
    '03 · 缺接收端签收','04 · 缺有效消费链','Portal · 缺独立来源匹配']) assert.ok(html.includes(text), text);
});

test('unknown and contradictory summaries never look complete or borrow drill results', () => {
  for (const data of [null, {}, {...fixture(), status:'unavailable'}, {...fixture(), read_only:false},
    fixture(6), fixture(5, {Portal:empty}), fixture(5, {'03':{...full, invalid:1}}),
    fixture(5, {'04':{...full, sent:'<img>'}})]) {
    const ui = mount(data);
    assert.match(ui.html, /同批 待核对/);
    assert.doesNotMatch(ui.html, /<img>|undefined|五方独立来源匹配同一快照/);
    assert.match(ui.result.innerHTML, /演练同批最多 5 \/ 5/);
  }
});

test('drill groups by both batch and rule, restores one party, then resets without storage', () => {
  const data = fixture(3);
  const ui = mount(data);
  const original = ui.html;
  ui.change('batch','B');
  ui.change('party','02');
  ui.change('rule','v2');
  assert.match(ui.result.innerHTML, /3 \/ 5.*分组核对.*01 · B \/ v1.*02 · A \/ v2/);
  for (const id of ['03','04','Portal']) {
    ui.change('party',id);
    ui.change('batch','B');
  }
  assert.match(ui.result.innerHTML, /4 \/ 5/);
  ui.change('party','02');
  assert.equal(ui.rule.value,'v2');
  ui.restore.onclick();
  assert.match(ui.result.innerHTML, /4 \/ 5.*01 · B \/ v1.*02 · A \/ v1/);
  assert.match(mount(data).result.innerHTML, /5 \/ 5/);
  ui.reset.onclick();
  assert.equal(ui.party.value,'01');
  assert.match(ui.result.innerHTML, /5 \/ 5/);
  assert.equal(ui.html, original);
});

test('faults stop at the correct stage and recovery remains isolated', () => {
  const ui = mount(null);
  ui.change('party','Portal');
  for (const [scenario,stage,reason] of [
    ['none',0,'查 05'], ['offline',1,'勿重复派发'], ['version',1,'1.0.0'],
    ['route',1,'交接号不符'], ['digest',1,'核对原包'], ['conflict',1,'拒收冲突件'], ['inbox',2,'缺接收端回执'],
    ['reject',2,'保留拒收原因'], ['invalid',3,'输入摘要'], ['origin',4,'独立摘要'],
    ['duplicate',5,'只计一次']
  ]) {
    assert.ok(ui.html.includes('value="' + scenario + '"'));
    ui.change('scenario',scenario);
    const row = ui.result.innerHTML.split('Portal · ')[1];
    const trail = row.split('</b>　')[1].split('　')[0];
    assert.equal(trail, ['发送','接收','登记签收','消费复核','来源匹配'].slice(0,stage).join(' → ') || '尚无记录');
    assert.ok(row.includes(reason), scenario);
    assert.ok(ui.result.innerHTML.includes((stage === 5 ? 5 : 4) + ' / 5'));
    ui.restore.onclick();
    assert.match(ui.result.innerHTML, /5 \/ 5.*演练 Portal 原为.*Portal · A \/ v1 · 正常/);
  }
  for (const id of ids) {
    ui.change('party',id);
    ui.change('scenario','offline');
  }
  assert.match(ui.result.innerHTML, /0 \/ 5/);
});
