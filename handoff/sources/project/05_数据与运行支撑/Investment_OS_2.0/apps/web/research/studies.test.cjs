'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync(__dirname + '/studies.js', 'utf8');
const esc = x => String(x ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');

function register(window = {}) {
  vm.runInNewContext(source, {window});
  return window.PortalSections;
}

// Minimal section double for the local controls. No document, storage, network or navigation APIs.
function mount(key, boards = [], index = 0) {
  const routes = [];
  const nodes = {};
  const root = {
    querySelector(selector) {
      const name = selector.match(/^\[data-study="(.+)"\]$/)[1];
      assert.ok(this.innerHTML.includes(`data-study="${name}"`), name);
      return nodes[name] ??= {
        value: '', innerHTML: '',
        set textContent(x) { this.innerHTML = esc(x); },
        get textContent() { return this.innerHTML; },
      };
    },
  };
  const get = name => root.querySelector(`[data-study="${name}"]`);
  const render = register()[key];
  const redraw = () => {
    for (const name of Object.keys(nodes)) delete nodes[name];
    render(root, {boards, index, esc, go: hash => routes.push(hash)});
  };
  redraw();
  const fill = values => {
    for (const [k, v] of Object.entries(values)) get(k).value = v;
    nodes.inputs?.oninput();
  };
  return {root, get, fill, routes, redraw, click: k => get(k).onclick(), message: () => get('notice').textContent};
}

test('registers only the four sections and keeps siblings intact', () => {
  const other = () => {};
  const registry = register({PortalSections: {other}});
  assert.equal(registry.other, other);
  assert.deepEqual(Object.keys(registry).sort(), ['evolution', 'macro', 'other', 'personal', 'quant']);
  for (const key of ['personal', 'macro', 'evolution', 'quant']) {
    const page = mount(key);
    assert.match(page.root.innerHTML, /本页内存/);
    assert.doesNotMatch(page.root.innerHTML, /<form|href=|type="submit"/);
    assert.deepEqual(page.routes, []);
  }
});

const config = {
  scope: '账户', currency: 'USD', budget: '1000', preference: '<svg onload=evil()>',
  quantity: '0', positions: '5', single: '10', gross: '80', drawdown: '12',
  limitAction: '拒绝新增', drawdownAction: '暂停新增并人工复核',
};

test('personal rejects empty, invalid, and expired input without creating a version', () => {
  const {fill, click, message, get} = mount('personal');
  click('save');
  assert.match(message(), /请补充/);
  for (const [key, value, error] of [
    ['budget', '0', /正数/], ['budget', '1e6', /正数/], ['positions', '2.5', /整数/],
    ['drawdown', '100.1', /百分比/], ['gross', '-1', /百分比/], ['expires', '2001-01-01T00:00', /失效/],
  ]) {
    fill({...config, [key]: value});
    click('save');
    assert.match(message(), error);
  }
  assert.doesNotMatch(get('base').innerHTML, /V1/);
});

test('version comparison uses a frozen copy, escapes input, and clears stale results on edit or remount', () => {
  const {fill, click, get, message, redraw} = mount('personal');
  fill(config);
  click('save');
  assert.match(message(), /V1/);
  assert.match(get('diff').innerHTML, /&lt;svg/);
  assert.doesNotMatch(get('diff').innerHTML, /<svg/);
  click('save');
  assert.match(message(), /未重复/);
  fill({budget: '1200'});
  assert.match(get('diff').textContent, /重新核对/);
  click('compare');
  assert.match(get('diff').innerHTML, /1 项差异.*1000.*1200/s);
  click('save');
  assert.match(message(), /V2/);
  get('base').value = '1';
  get('base').onchange();
  assert.match(get('diff').innerHTML, /内容相同/);
  redraw();
  click('compare');
  assert.doesNotMatch(get('diff').innerHTML, /1200|V2/);
});

test('evolution requires a distinct control and flags a missing verification record', () => {
  const {fill, click, get, message} = mount('evolution');
  fill({source: 'S1', failure: '偏差', hypothesis: '窗口过短', refute: '延长无效',
    control: '原窗口', change: '原窗口', criterion: '成本后差异', review: '建议提交采用复核', reason: '复查'});
  click('save');
  assert.match(message(), /对照相同/);
  fill({change: '延长窗口'});
  click('save');
  assert.match(message(), /缺少独立验证/);
  fill({review: '暂缓，补充证据'});
  click('save');
  assert.match(message(), /V1/);
  fill({review: '建议提交采用复核', evidence: '待查原件 R1'});
  click('save');
  assert.match(get('diff').innerHTML, /2 项差异/);
  assert.match(message(), /未提交或执行/);
});

test('quant freezes parameters only, rejects mismatched horizons and shows changes without running', () => {
  const {root, fill, click, get, message, routes} = mount('quant');
  assert.match(root.innerHTML, /disabled>实验运行已暂停/);
  assert.match(root.innerHTML, /2024–2025 仅回顾/);
  fill({hypothesis: '比较方向', version: 'D1', method: '短线 ROC10 追涨', horizon: '1 个月',
    size: '20', weight: '等权', period: '2021–2023 比较', pool: '共同可得', control: '同池等权',
    clock: '信号收盘与次日开盘 ET', cost: '-5', benchmark: '许可待查', criterion: '方向一致'});
  click('save');
  assert.match(message(), /交易日/);
  fill({horizon: '5 个交易日'});
  click('save');
  assert.match(message(), /成本/);
  fill({cost: '0'});
  click('save');
  assert.match(message(), /V1/);
  fill({method: '短线 ROC10 反转'});
  click('compare');
  assert.match(get('diff').innerHTML, /1 项差异.*追涨.*反转/s);
  click('save');
  fill({size: '30'});
  get('target').value = '1';
  get('target').onchange();
  assert.match(get('diff').innerHTML, /1 项差异.*草案 V1.*草案 V2.*追涨.*反转/s);
  assert.doesNotMatch(get('diff').innerHTML, /入选数量/);
  assert.equal(get('size').value, '30');
  fill({cost: '1'});
  click('compare');
  assert.match(get('diff').innerHTML, /3 项差异.*当前输入/s);
  assert.deepEqual(routes, []);
});

const experiment = {
  hypothesis: '固定任务', version: 'D1', method: '短线 ROC10 追涨', horizon: '5 个交易日',
  size: '20', weight: '等权', period: '2021–2023 比较', pool: '池 A', control: '同池等权',
  clock: '收盘后 ET', cost: '0.30', fees: '0.1', spread: '0.2', slippage: '0', impact: '0',
  benchmark: 'B1', criterion: '双增量', forward: '留验 H1', riskRule: '不增加',
  sources: '资料 A', resources: '配置 R', rule: '原方案', ref: 'R0',
  normal: '接受', bad: '接受', disputed: '拒绝', reason: '人工样例',
};
const challenger = {
  rule: '候选', ref: 'R1', fees: '0.100', bad: '拒绝', disputed: '接受', reason: '<img>',
  usage: '未用于调参', calculation: '正确', selection: '1', net: '0.5', risk: '-1',
};

function fixedStudy() {
  const page = mount('quant');
  page.fill(experiment);
  page.click('save');
  page.click('lock');
  assert.match(page.get('fixed').textContent, /固定 V1.*R0.*1\/2/);
  return page;
}

test('freezing without itemized costs is allowed, locking is not', () => {
  const {click, get, fill, message} = mount('quant');
  click('pair');
  assert.match(get('result').textContent, /固定基线/);
  fill({...experiment, spread: ''});
  click('save');
  assert.match(message(), /V1/);
  click('lock');
  assert.match(get('result').textContent, /缺少价差/);
  fill({spread: '0.199999'});
  click('save');
  get('base').value = '1';
  click('lock');
  assert.match(get('result').textContent, /总额不符/);
  fill({net: '1e3'});
  click('save');
  assert.match(message(), /增量/);
});

test('fixed study keeps failed attempts, disallows unequal inputs and pairs corrected frozen copies only', () => {
  const {fill, click, get, redraw} = fixedStudy();
  const bad = [
    [{spread: ''}, /缺少价差/], [{fees: '0.2', spread: '0.1'}, /手续费不同.*价差不同/],
    [{pool: '池 B'}, /股票池不同/], [{period: '2024–2025 回顾'}, /样本期不同/],
    [{sources: '资料 A 和额外数据'}, /可见数据.*不同/], [{resources: '配置 S'}, /资源版本不同/],
  ];
  for (const [i, [overrides, reason]] of bad.entries()) {
    fill({...experiment, ...challenger, ...overrides, ref: 'bad' + i});
    click('save');
    click('pair');
    assert.match(get('result').textContent, /不可直接比较/);
    assert.match(get('result').textContent, reason);
  }
  assert.doesNotMatch(get('attempts').innerHTML, /人工配对|保留供/);
  fill({...experiment, ...challenger});
  click('save');
  get('base').value = '1';
  click('lock');
  fill({pool: '未冻结的改动'});
  click('pair');
  const log = get('attempts').innerHTML;
  assert.match(log, /A1 · V1 \/ V2.*不排名.*A7 · V1 \/ V8.*R0 \/ R1.*人工配对.*1\/2 → 2\/2.*接受 · 待审.*保留供人工复核/s);
  assert.match(log, /&lt;img&gt;/);
  assert.doesNotMatch(log, /<img>|未冻结的改动/);
  click('pair');
  assert.match(get('result').textContent, /已有尝试/);
  redraw();
  assert.equal(get('attempts').innerHTML, '');
});

test('correct arithmetic alone cannot pass and tuning revokes earlier independent status', () => {
  const {fill, click, get} = fixedStudy();
  for (const [i, [change, expected]] of [
    [{selection: '0'}, /拒绝.*选股未改善/],
    [{net: '-1'}, /拒绝.*扣费后未改善/],
    [{risk: '1'}, /拒绝.*风险上升/],
    [{normal: '拒绝'}, /拒绝.*误判/],
    [{usage: '不确定'}, /继续测试/],
    [{}, /保留供人工复核/],
    [{usage: '用于调参'}, /取消独立验证资格/],
    [{}, /取消独立验证资格/],
  ].entries()) {
    fill({...experiment, ...challenger, ...change, ref: 'try' + i});
    click('save');
    click('pair');
    assert.match(get('result').textContent, expected);
  }
  assert.doesNotMatch(get('attempts').innerHTML, /保留供人工复核/);
  assert.match(get('attempts').innerHTML, /选股未改善 · 取消独立验证资格/);
  assert.match(get('attempts').innerHTML, /0 \/ 0.5 \/ -1/);
});

test('a reused result cannot masquerade as another attempt and unknown answers stay out of scoring', () => {
  const {fill, click, get} = fixedStudy();
  fill({...challenger, ref: 'R0'});
  click('save');
  click('pair');
  assert.match(get('result').textContent, /结果编号重复/);
  fill({ref: 'R2', disputed: '待审'});
  click('save');
  click('pair');
  assert.match(get('attempts').innerHTML, /1\/2 → 2\/2.*待审/s);
  fill({net: '3'});
  click('save');
  click('pair');
  assert.match(get('result').textContent, /结果编号已用于其他尝试/);
});

const event = {industry: '能源', date: '2025-12-04', event: '<img>', source: '原件编号', impact: '待核'};
test('macro supports events without a board and does not fabricate an association', () => {
  const {fill, click, get, message} = mount('macro');
  assert.match(get('evidence').textContent, /无候选/);
  click('link');
  assert.match(message(), /请补充/);
  fill(event);
  click('link');
  assert.match(get('links').innerHTML, /未关联证券/);
  assert.doesNotMatch(get('links').innerHTML, /<img>/);
});

test('macro uses the selected board and permanent ID, preserves unranked evidence and resets stale selections', () => {
  const rows = Object.freeze([
    Object.freeze({code: 'X', id: '1', name: '甲', event: '其他'}),
    Object.freeze({code: 'X', id: '2', name: '<b>', rank: null, event: '更名', filing: 'A123'}),
  ]);
  const {fill, click, get, message, routes} = mount('macro', [{rows: []},
    {title: '短线', day: '2025-12-03', cutoff: '收盘', rows}], 1);
  fill({...event, search: 'a123'});
  get('search').oninput();
  assert.match(get('candidate').innerHTML, /匹配 1 \/ 2.*value="1">X · 2/);
  get('candidate').value = '1';
  get('candidate').onchange();
  assert.match(get('evidence').innerHTML, /&lt;b&gt;.*未评分.*更名.*A123/s);
  click('link');
  assert.match(get('links').innerHTML, /X · 2.*晚于信号日/);
  click('link');
  assert.match(message(), /相同记录/);
  fill({search: '甲'});
  get('search').oninput();
  assert.equal(get('candidate').value, '');
  assert.match(get('links').innerHTML, /核对 07T 原记录.*更名.*A123/s);
  fill({filter: '其他'});
  get('filter').oninput();
  assert.match(get('links').innerHTML, /未匹配/);
  fill({filter: '能源'});
  get('filter').oninput();
  assert.match(get('links').innerHTML, /X · 2/);
  get('links').onclick({target: {closest: () => ({dataset: {study: 'remove-0'}})}});
  assert.match(get('links').innerHTML, /暂无关联/);
  click('watch');
  assert.deepEqual(routes, ['quant/watch']);
});
