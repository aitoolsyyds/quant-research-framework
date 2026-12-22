'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync(__dirname + '/method.js', 'utf8');

function mount() {
  const window = {PortalChecks:{other:1}};
  vm.runInNewContext(source,{window});
  const nodes = {};
  const root = {
    set innerHTML(html) {
      const labels = [...html.matchAll(/<label class="field">([^<]+)/g)].map(m => m[1]);
      assert.ok(labels.length > 30);
      assert.equal(new Set(labels).size, labels.length);
      for (const [,id] of html.matchAll(/data-method="(\w+)"/g)) {
        assert.ok(!nodes[id], id);
        nodes[id] = {value:'', innerHTML:'', textContent:''};
      }
    },
    querySelector(selector) {
      const node = nodes[selector.match(/"(\w+)"/)[1]];
      assert.ok(node, selector);
      return node;
    },
  };
  window.PortalChecks.evolution(root,{
    esc: x => String(x).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;'),
    get boards() { assert.fail('unexpected boards'); },
    get records() { assert.fail('unexpected records'); },
  });
  assert.equal(window.PortalChecks.other, 1);
  const edit = values => {
    for (const [key,value] of Object.entries(values)) {
      nodes[key].value = value;
      nodes[key].oninput();
    }
  };
  return {nodes, edit, click: id => nodes[id].onclick(), out: id => nodes['out'+id].textContent};
}

test('01 · missing provenance and both original revisions remain visible and escaped', () => {
  const {nodes, click, edit, out} = mount();
  assert.match(out('01'), /未核实/);
  click('example0');
  assert.match(nodes.mode.textContent, /合成示例/);
  click('save');
  edit({version:'V2',parent:'V1',source:'<img>'});
  assert.match(out('01'), /V1 → V2/);
  click('save');
  assert.match(nodes.history.innerHTML, /V1 → V2.*&lt;img&gt;.*V0 → V1/s);
  assert.doesNotMatch(nodes.history.innerHTML, /<img>/);
  edit({source:''});
  assert.match(out('01'), /未核实/);
  click('blank');
  assert.match(nodes.history.innerHTML, /V1 → V2/);
  click('reset');
  assert.equal(nodes.history.innerHTML,'');
});

test('02 · transitive dependencies, unknown nodes and cycles', () => {
  const {click, edit, out} = mount();
  click('example0');
  assert.match(out('02'), /评分方向、选股、报告、历史结果/);
  click('example1');
  assert.match(out('02'), /未知依赖 · 外部报告/);
  assert.match(out('06'), /待审/);
  click('agree');
  assert.match(out('06'), /无法记录同意/);
  assert.match(out('07'), /停止比较/);
  edit({graph:'x → y\nx → z'});
  assert.match(out('02'), /重复/);
});

test('06 · rejection, revocation, and revision and scope do not carry approval forward', () => {
  const {click, edit, out} = mount();
  click('example0');
  click('reject');
  assert.match(out('06'), /演练拒绝/);
  click('agree');
  edit({version:'V2'});
  assert.match(out('06'), /待审/);
  click('agree');
  assert.match(out('06'), /演练同意/);
  edit({scope:'A'});
  assert.match(out('06'), /待审/);
  click('agree');
  click('revoke');
  assert.match(out('07'), /停止比较/);
});

test('07 · changes deltas only for a bounded read-only task with untouched state', () => {
  const {click, edit, out, nodes} = mount();
  click('example2');
  assert.match(out('07'), /超限.*越界/);
  assert.doesNotMatch(out('07'), /数量/);
  edit({used:'B',cost:'5',candidate:'17,350,0'});
  assert.match(out('07'), /数量 7，单价分 0，费用分 -2/);
  assert.equal(nodes.before.value, nodes.after.value);
  edit({candidate:'1.5,350,0'});
  assert.match(out('07'), /整数/);
  edit({after:'目标甲,账本乙'});
  assert.match(out('07'), /账本/);
  edit({after:nodes.before.value,access:'有写入'});
  assert.match(out('07'), /停止比较/);
});

test('08 · restore is keyed, detects missing and extra files, and never overwrites active data', () => {
  const {click, edit, out} = mount();
  click('example0');
  assert.match(out('08'), /清单相符/);
  edit({restored:'文件/其他=a\n依赖/策略=rev2'});
  assert.match(out('08'), /状态 缺失.*策略 内容不同.*其他 多余/);
  edit({restored:'文件/状态=a\n文件/状态=a'});
  assert.match(out('08'), /不可重复/);
  edit({copy:'主区'});
  assert.match(out('08'), /未隔离/);
  click('example0');
  edit({irreversible:'只能停用'});
  assert.match(out('08'), /不能回滚/);
  edit({activeAfter:'变动'});
  assert.match(out('08'), /现用状态/);
});

test('09 · independent denominators, exact thresholds, insufficient and malformed windows', () => {
  const {click,edit,out} = mount();
  click('example3');
  assert.match(out('09'), /毛利缺失率变化 26.*漂移待查.*评分样本不足.*净表现变化 -4.*漂移待查/);
  edit({now:'200,14,100,49.9,99,10', thresholds:'5,0.1,1'});
  assert.match(out('09'), /5 个百分点，漂移待查.*-0.1 分，漂移待查/);
  edit({now:'200,1,0,-,0,-'});
  assert.match(out('09'), /评分样本不足.*净表现样本不足/);
  for (const now of ['','1,2,0,-,0,-','0,0,0,-,0,-','1,0,0,0,0,-','1,0,1,NaN,0,-']) {
    edit({now});
    assert.match(out('09'), /窗口格式/);
  }
});

test('10 · retain failed case, require independent same-case evidence and reopen on later failure', () => {
  const {click, edit, out, nodes} = mount();
  click('example4');
  click('save');
  assert.match(out('10'), /未解决/);
  edit({result:'符合预期',tester:'乙',retest:'其他',receipt:''});
  assert.match(out('10'), /案例不符.*独立复验.*证据/);
  edit({tester:'丁',retest:'BUG-1',receipt:'check2'});
  click('save');
  assert.match(nodes.history.innerHTML, /演练可关闭.*check2.*仍失败/s);
  edit({result:'仍失败'});
  assert.match(out('11'), /暂缓切换.*10/);
});

test('11 · preserve old result, validate next task, fallback on failure, disable or retire', () => {
  const {click,edit,out} = mount();
  click('example0');
  assert.match(out('11'), /旧结果.*V0.*新任务 → V1/);
  edit({next:'V0'});
  assert.match(out('11'), /版本不符/);
  edit({linked:'V1'});
  assert.match(out('11'), /追溯不符/);
  click('example5');
  assert.match(out('11'), /模拟回退至 V0/);
  edit({restoreRef:''});
  assert.match(out('08'), /不能回滚/);
  assert.doesNotMatch(out('11'), /模拟回退/);
  click('example6');
  assert.match(out('11'), /不能回滚，须停用/);
  for (const action of ['停用','退役']) {
    edit({action});
    assert.match(out('11'), /不再分配/);
    edit({next:'V1'});
    assert.match(out('11'), /仍有新任务/);
    edit({next:''});
  }
});
