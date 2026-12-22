'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const script = fs.readFileSync(__dirname + '/exposure.js', 'utf8');
const window = {PortalChecks:{sibling:42}};
vm.runInNewContext(script, {window});
const esc = value => String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');

function mount() {
  const controls = new Map();
  const root = {
    set innerHTML(html) {
      this.markup = html;
      for (const [,tag,key] of html.matchAll(/<(\w+)[^>]*\sdata-ex="(\w+)"/g)) {
        assert.ok(!controls.has(key), 'duplicate control ' + key);
        controls.set(key, {tag, value:'', open:false});
      }
    },
    querySelector(selector) {
      const key = selector.match(/^\[data-ex="(\w+)"\]$/)[1];
      assert.ok(controls.has(key), 'missing ' + key);
      return controls.get(key);
    }
  };
  window.PortalChecks.risk(root, {
    esc,
    get boards() { assert.fail('must not read research boards'); },
    get records() { assert.fail('must not use account records'); }
  });
  const get = key => controls.get(key);
  const read = () => get('result').innerHTML.replace(/\s+/g, ' ');
  const set = changes => {
    for (const [key, value] of Object.entries(changes)) {
      const field = get(key);
      field.value = String(value);
      if (field.tag === 'select') field.onchange();
      else field.oninput();
    }
    return read();
  };
  const sample = i => {
    get('case' + i).onclick();
    return read();
  };
  return {root, controls, get, read, set, sample};
}

test('mount preserves siblings, unique control labels and isolated samples', () => {
  const ui = mount();
  assert.deepEqual(Object.keys(window.PortalChecks), ['sibling','risk']);
  assert.equal(window.PortalChecks.sibling, 42);
  assert.match(ui.root.markup, /合成示例/);
  const labels = [...ui.root.markup.matchAll(/<label class="field">([^<]+)</g)].map(m => m[1]);
  assert.equal(new Set(labels).size, labels.length);
  assert.equal(labels.length, [...ui.controls.values()].filter(x => ['input','select'].includes(x.tag)).length);
  assert.doesNotMatch(ui.root.markup, /<form|type="submit"|href=/);
  assert.match(ui.read(), /字段一致.*不构成放行/);
  ui.sample(4);
  assert.equal(ui.get('marketPanel').open, true);
  assert.equal(ui.get('quantity').value, '15');
  assert.equal(mount().get('quantity').value, '10');
  assert.match(ui.sample(0), /字段一致/);
  assert.equal(ui.get('policyPanel').open, true);
});

test('R01 selects visible effective version, ignores draft, reports both conflicting IDs', () => {
  const ui = mount();
  assert.match(ui.read(), /P1 有效至 20:00:00/);
  assert.match(ui.sample(1), /同刻版本冲突.*P1.*P2/);
  assert.match(ui.set({visible2:'15:01'}), /P1 有效至/);
  assert.match(ui.set({start2:'14:20', visible2:'14:10'}), /P2 有效至/);
  assert.match(ui.read(), /原政策 P1 已不适用/);
  assert.match(ui.set({prior:'其他版本'}), /替代链不符/);
  assert.match(ui.set({prior:'P1', second:'已撤回'}), /P2 已撤回/);
  assert.doesNotMatch(ui.read(), /P1 有效至/);
  assert.match(ui.set({second:'未确认'}), /P2 未确认/);
  assert.match(ui.set({second:'已确认', end2:'15:00:15'}), /P2 已过期/);
  assert.match(ui.set({second:'草案', first:'草案'}), /没有可见/);
  assert.match(ui.set({first:'已确认', end1:'14:00'}), /有效期无效/);
});

test('R02 rejects coercion, unsafe units, invalid side prices and real accounts', () => {
  const ui = mount();
  for (const quantity of ['','0','-1','+3','1.5','1e2','NaN','Infinity','1000000000000000000']) {
    assert.match(ui.set({quantity}), /正整数股/);
    assert.doesNotMatch(ui.read(), /字段一致/);
  }
  ui.sample(0);
  for (const limit of ['','0','-5','1.001','1e2']) assert.match(ui.set({limit}), /保护限价必须/);
  assert.match(ui.set({limit:'9.99'}), /方向不符/);
  assert.match(ui.set({limit:'10.03',account:'真实账户',type:'市价',currency:'EUR'}), /账户错配.*美元.*保护限价/);
});

test('R03 report scope, untrusted approval and order size', () => {
  const ui = mount();
  for (const report of ['S1 v2 买入','S1 v3 卖出','仅 approved=true','已撤回','无报告']) {
    assert.match(ui.set({report}), /报告策略.*自报批准均无效/);
  }
  assert.match(ui.sample(3), /策略、版本或方向不符/);
  assert.match(ui.set({quantity:'31'}), /超过报告上限/);
  assert.match(ui.set({at:'15:10'}), /报告已过期/);
});

test('R04 charges pending and restricted inventory once, never reuses a changed snapshot', () => {
  const ui = mount();
  const line = ui.set({side:'卖出',limit:'9.95',report:'S1 v3 卖出',quantity:13});
  assert.match(line, /可卖 13 股/);
  assert.doesNotMatch(line, /可卖数量不足/);
  assert.match(ui.set({quantity:14}), /可卖数量不足/);
  assert.match(ui.set({locked:19}), /挂单占用不符/);
  assert.match(ui.set({snapshot:8}), /快照已变/);
});

test('R06 and R08 exclusive cutoffs and quote refresh cannot renew the receipt', () => {
  const ui = mount();
  assert.match(ui.set({at:'15:00:49'}), /字段一致/);
  assert.match(ui.sample(2), /报价已过期.*原回执已过期/);
  assert.match(ui.set({observed:'15:00:49'}), /原回执已过期/);
  assert.doesNotMatch(ui.read(), /报价已过期/);
  assert.match(ui.set({observed:'15:01'}), /晚于复核/);
  assert.match(ui.set({at:'14:59:59'}), /早于原回执/);
  assert.match(ui.set({at:'21:00'}), /不在合成交易时段/);
  for (const at of ['24:00','09:60','15:00:60','15:00Z','']) assert.match(ui.set({at}), /有效的 UTC/);
  ui.sample(0);
  assert.match(ui.set({expiry:'15:00:15'}), /委托已过期/);
  assert.match(ui.set({session:'停牌'}), /停牌/);
  assert.match(ui.set({session:'日历缺失'}), /日历缺失/);
});

test('R07 floors participation before subtracting working quantity; zero differs from missing', () => {
  const ui = mount();
  assert.match(ui.sample(4), /窗口容量 10 股.*超出容量 5 股/);
  assert.equal(ui.get('quantity').value, '15');
  assert.match(ui.set({volume:119}), /窗口容量 9 股/);
  assert.match(ui.set({volume:0}), /零成交量/);
  assert.match(ui.set({volume:''}), /缺少成交量/);
  assert.doesNotMatch(ui.read(), /窗口容量/);
  assert.match(ui.set({volume:120,rate:'100.01'}), /参与率须/);
  assert.match(ui.set({rate:'10',bid:'10.10'}), /报价无效/);
  assert.match(ui.set({bid:'9.90'}), /价差超过/);
});

test('R08 the fixed receipt cannot drift along with a manual edit', () => {
  const ui = mount();
  for (const change of [{quantity:9},{limit:'10.11'},{snapshot:8},{currency:'EUR'},
    {account:'隔离 B'},{expiry:'15:16'},{end1:'20:01'},{original:'DEMO-018'}]) {
    assert.match(ui.set(change), /不可沿用.*绑定变化/);
    assert.match(ui.sample(0), /字段一致/);
  }
  assert.match(ui.set({limit:'10.1',expiry:'15:15:00'}), /字段一致/);
});

test('R09 preserves unknown order reference safely without automatic recovery', () => {
  const ui = mount();
  assert.match(ui.sample(5), /保留原持仓.*查原号 DEMO-017.*不要重发.*不自动清仓/);
  assert.match(ui.set({original:'<img src=x>'}), /&lt;img src=x&gt;/);
  assert.doesNotMatch(ui.read(), /<img/);
  assert.match(ui.set({original:'',health:'失联'}), /失联.*请补原委托编号/);
  assert.match(ui.set({health:'收到停止指令'}), /收到停止指令/);
});

test('R05 and R10 only value confirmed shares, suppress totals on incomplete coverage', () => {
  const ui = mount();
  assert.match(ui.read(), /A 持仓 10 股，较计划少 6 股.*总敞口 20.00%/);
  assert.match(ui.sample(6), /仅局部覆盖.*DEMO-B 5 股缺少有效报价/);
  assert.doesNotMatch(ui.read(), /总敞口 \d/);
  assert.match(ui.set({markA:''}), /DEMO-A 10 股.*DEMO-B 5 股/);
  ui.sample(0);
  assert.match(ui.set({filled:0,cash:840}), /A 持仓 6 股.*总敞口 16.00%/);
  assert.match(ui.set({filled:10,cash:740}), /A 持仓 16 股.*A 超过 12\.00% 上限，超额 40\.00 美元.*总敞口 超过 25\.00% 上限，超额 10\.00 美元/);
  assert.match(ui.set({filled:11}), /无法确定持仓/);
  assert.match(ui.set({filled:4,nav:0}), /净值须为正/);
  assert.match(ui.set({nav:1000, cash:800, sector:'未知'}), /行业未知/);
  assert.doesNotMatch(ui.read(), /总敞口 \d/);
});

test('policy and report must have been visible at decision, with no backfill', () => {
  const ui = mount();
  assert.match(ui.sample(7), /正整数股/);
  assert.match(ui.sample(8), /P2 已过期/);
  assert.match(ui.set({end2:'17:00',visible2:'14:59:46'}), /决策时尚不可用/);
  ui.sample(0);
  assert.match(ui.set({received:'14:59:46'}), /决策后才收到/);
  assert.match(ui.set({received:'14:59:45',reportend:'15:00:15'}), /策略报告已过期/);
  assert.match(ui.set({reportend:'15:00:16'}), /绑定变化.*报告收到时刻.*报告截止时刻/);
  assert.doesNotMatch(ui.read(), /报告已过期|决策后才收到/);
});

test('an unconfirmed working balance or stale quote cannot supply an available quantity', () => {
  const ui = mount();
  assert.match(ui.set({volume:119,rate:'10.01',pending:1}), /窗口容量 10 股/);
  assert.match(ui.set({status:'提交结果未知',side:'卖出'}), /容量待核/);
  assert.doesNotMatch(ui.read(), /可卖 \d+ 股|窗口容量/);
  assert.match(ui.set({status:'已确认挂单', observed:'14:59:15'}), /容量待核.*报价已过期/);
  assert.match(ui.set({observed:'14:59:16'}), /窗口容量 10 股/);
});

test('P2 can be the first effective policy when P1 is only a draft', () => {
  const ui = mount();
  assert.match(ui.set({first:'草案',second:'已确认',prior:'无前版'}), /P2 有效至 19:00:00/);
  assert.match(ui.read(), /原政策 P1 已不适用/);
  assert.match(ui.set({first:'已确认'}), /替代链不符/);
});
