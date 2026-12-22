'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync(__dirname + '/policy.js', 'utf8');
const esc = x => String(x).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');

function mount() {
  const window = {PortalSections: {personal: 1}};
  vm.runInNewContext(source, {window});
  assert.equal(window.PortalSections.personal, 1);
  const nodes = {};
  const root = {
    set innerHTML(html) {
      for (const [, k] of html.matchAll(/data-policy="(\w+)"/g)) {
        nodes[k] = {value: '', innerHTML: '', set textContent(s) { this.innerHTML = esc(s); }};
      }
    },
    querySelector(selector) {
      const node = nodes[selector.match(/"(\w+)"/)[1]];
      assert.ok(node, selector);
      return node;
    },
  };
  const render = () => window.PortalSections.policy(root, {
    esc, get boards() { assert.fail('trial data accessed'); },
    get records() { assert.fail('account records accessed'); },
  });
  render();
  function fill(values) {
    for (const [k, v] of Object.entries(values)) {
      nodes[k].value = v;
      nodes[k].oninput?.();
    }
  }
  const click = (k, values = {}) => { fill(values); nodes[k].onclick(); };
  const version = id => { nodes.version.value = id; nodes.version.onchange(); };
  return {nodes, render, fill, click, version};
}

const original = {quote: '  希望尽量低于 10%\n<原句> ', meaning: '软偏好', kind: '可权衡偏好',
  portfolio: '组合甲', owner: '甲方', strategy: 'S1', alias: '别名一', mode: '试算'};

test('original wording survives revisions and owner changes require a basis', () => {
  const {nodes: n, click, version, render} = mount();
  assert.ok(n.related.hidden);
  click('save', {quote: ' '});
  assert.match(n.notice.innerHTML, /原则原话/);
  click('save', original);
  assert.equal(n.quote.value, original.quote);
  assert.match(n.history.innerHTML, /&lt;原句&gt;/);
  click('preview', {owner: '乙方', meaning: '<script>'});
  assert.match(n.diff.innerHTML, /&lt;script&gt;.*甲方.*乙方/s);
  click('save');
  assert.match(n.notice.innerHTML, /变更依据/);
  click('save', {basis: '归属待核'});
  assert.match(n.history.innerHTML, /修订自 V1.*甲方.*乙方/s);
  assert.doesNotMatch(n.history.innerHTML, /<script>/);
  version('V1');
  assert.equal(n.quote.value, original.quote);
  assert.equal(n.meaning.value, '软偏好');
  assert.equal(n.owner.value, '甲方');
  assert.match(n.history.innerHTML, /另有修订 V2/);
  click('save');
  assert.match(n.notice.innerHTML, /没有变更/);
  render();
  assert.doesNotMatch(n.version.innerHTML, /V1|V2/);
});

test('opposing views coexist with repeated evidence, ambiguity and expiry notices', () => {
  const {nodes: n, click} = mount();
  click('save', {quote: '尽量', kind: '含义待确认', expiry: '2000-01-01'});
  assert.match(n.history.innerHTML, /原意待澄清.*期限已过/);
  click('view', {subject: 'XYZ', direction: '看多', evidence: 'F1', until: '2000-01-01'});
  click('view', {subject: 'XYZ', direction: '看空', evidence: 'F1'});
  click('refresh');
  assert.match(n.timeline.innerHTML, /观点已到期.*相反观点.*重复引用.*看多.*看空/s);
  assert.match(n.timeline.innerHTML, /观点截止日/);
});

test('short and long dates, decisions, corrections and reviews remain independent and traceable', () => {
  const {nodes: n, click} = mount();
  click('save', original);
  click('goal', {asset: 'XYZ', path: '长线', deadline: '2099-12-31'});
  click('goal', {asset: 'XYZ', path: '短线', deadline: '2000-01-01'});
  assert.match(n.timeline.innerHTML, /短线机会已到期/);
  assert.doesNotMatch(n.timeline.innerHTML, /长线机会已到期/);
  click('diary', {diaryRef: 'R2', at: '2099-01-01T12:00', decision: '暂缓'});
  assert.match(n.notice.innerHTML, /未来/);
  click('diary', {at: '2020-01-01T12:00', conflict: '有分歧', opinion: '观察', intervention: '证据不足'});
  assert.match(n.timeline.innerHTML, /R3.*事后补记于.*存在分歧.*R2.*观察.*暂缓.*证据不足/s);
  click('diary', {diaryRef: 'R3', at: '2020-01-02T12:00', decision: '更正理由'});
  click('review', {reviewRef: 'R3', finding: '证据失效', reviewer: '复核甲', detail: '<img>'});
  assert.match(n.timeline.innerHTML, /暂缓.*R4.*R3.*更正理由.*R5.*证据失效.*R3.*复核甲.*&lt;img&gt;/s);
  assert.match(n.history.innerHTML, /复核草案/);
});

test('same portfolio names and unfinished notes remain isolated by version', () => {
  const {nodes: n, click, fill, version} = mount();
  click('save', original);
  click('view', {subject: 'A1'});
  fill({decision: '未写完'});
  version('');
  click('save', {...original, mode: '模拟', alias: '别名二'});
  assert.match(n.version.innerHTML, /试算.*别名一.*模拟.*别名二/);
  assert.equal(n.decision.value, '');
  assert.doesNotMatch(n.timeline.innerHTML, /A1/);
  click('review', {reviewRef: 'R1', finding: '拟撤回', reviewer: '某人', detail: '错版'});
  assert.match(n.notice.innerHTML, /不属于当前版本/);
  version('V1');
  assert.equal(n.decision.value, '未写完');
  assert.match(n.timeline.innerHTML, /A1/);
});

test('selection, amendment, withdrawal and history are bound to the exact draft', () => {
  const {nodes: n, click, version} = mount();
  click('save', {...original, scope: '普通股', condition: '人工复核后'});
  click('choose', {actionReason: '比较一'});
  assert.match(n.state.innerHTML, /V1 仅作对照.*未授权/);
  click('save', {meaning: '新解释', basis: '修改'});
  assert.match(n.state.innerHTML, /查看 V2 · V1 仅作对照/);
  click('withdraw', {actionReason: '不对应'});
  assert.match(n.notice.innerHTML, /无法撤回/);
  version('V1');
  click('withdraw', {actionReason: '<撤回>'});
  assert.match(n.state.innerHTML, /已撤回，无对照.*&lt;撤回&gt;/);
  n.asOf.value = '1';
  n.asOf.onchange();
  assert.match(n.state.innerHTML, /V1 仅作对照/);
  assert.ok(n.choose.disabled);
  version('V1');
  click('choose', {actionReason: '过时'});
  assert.match(n.notice.innerHTML, /仅供回看/);
  version('V2');
  click('choose', {meaning: '未保存', actionReason: '已改'});
  assert.match(n.notice.innerHTML, /保持待定/);
  click('choose', {meaning: '新解释'});
  assert.match(n.state.innerHTML, /V2 仅作对照/);
});

const rule = {rule_scope: '普通股', rule_trigger: 'price <= 10.50 USD', rule_holding: 'days < 20 days',
  rule_exit: 'days >= 20 days', rule_costs: 'fee <= 0.01 USD', rule_exception: 'halted == 1'};
const lines = '适用范围：普通股\n## 触发\nprice ≤ 10.500 USD\nholding: days < 20 days\n退出：days ≥ 20 days\n成本：fee <= 0.01 USD\n异常：halted = 1';
const inputs = {clause: '触发', sampleUnit: 'USD', below: '10.49', above: '10.500000000000000000000001'};

test('form and labeled text normalize identically, including precise boundary and source positions', () => {
  const {nodes: n, click, fill, version} = mount();
  click('testRule', {...rule, ...inputs});
  const result = n.results.innerHTML;
  assert.match(result, /10.49 符合.*10.5 符合.*000001 不符合/);
  click('testRule', {ruleText: lines});
  assert.match(n.parsed.innerHTML, /六项一致.*第 2 行 起/s);
  assert.equal(n.results.innerHTML, result);
  click('save', original);
  version('');
  click('testRule', {...inputs, ruleText: lines});
  assert.equal(n.results.innerHTML, result);
  version('V1');
  assert.equal(n.ruleText.value, lines);
  click('testRule', inputs);
  fill({rule_trigger: 'price < 10.50 USD'});
  assert.equal(n.results.innerHTML, '');
  click('testRule');
  assert.match(n.parsed.innerHTML, /录入不一致/);
  assert.doesNotMatch(n.results.innerHTML, /10.49/);
});

test('unparsed and conflicting lines are retained without execution', () => {
  const {nodes: n, click} = mount();
  click('testRule', {...inputs, ruleText: lines + '\n表现好就买\n触发：price > 12 USD\n<script>bad()</script>'});
  assert.match(n.parsed.innerHTML, /定义冲突.*表现好就买.*12 USD.*&lt;script&gt;/s);
  assert.doesNotMatch(n.results.innerHTML, /10.49/);
  click('parse', {ruleText: '触发：表现好就买'});
  assert.match(n.parsed.innerHTML, /需细化.*持有 未定.*表现好就买/s);
});

test('missing, wrong unit, invalid decimal and wrong side never yield a match', () => {
  const {nodes: n, click} = mount();
  click('testRule', {...rule, ...inputs, sampleUnit: 'EUR'});
  assert.match(n.results.innerHTML, /单位缺失或不符/);
  for (const below of ['', '1e-2', 'NaN']) {
    click('testRule', {...inputs, below});
    assert.match(n.results.innerHTML, /样例缺失/);
  }
  click('testRule', {...inputs, below: '10.50'});
  assert.match(n.results.innerHTML, /严格低于/);
  click('testRule', {rule_trigger: 'x > -0.1 USD', below: '-0.2', above: '0'});
  assert.match(n.results.innerHTML, /-0.2 不符合.*-0.1 不符合.*0 符合/);
});
