'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const vm = require('node:vm');
const source = readFileSync(__dirname + '/precheck.js', 'utf8');

function mount() {
  const window = {};
  vm.runInNewContext(source, {window});
  const fields = {}, result = {}, hold = {}, reset = {};
  const panel = {
    querySelector: s => ({'[data-hold]':hold, '[data-reset]':reset, '[data-result]':result})[s],
    querySelectorAll(selector) {
      assert.equal(selector, '[data-precheck]');
      for (const [,key,value,first] of root.innerHTML.matchAll(/data-precheck="(\w+)"[^>]*?(?:value="([^"]*)"|><option>([^<]+))/g)) {
        fields[key] = {dataset:{precheck:key}, value:value ?? first, defaultValue:value, options:[{value:first}]};
      }
      return Object.values(fields);
    }
  };
  const root = {querySelector: s => s === 'details' && panel};
  window.PortalPrecheck(root, {esc: s => s.replaceAll('<','&lt;')});
  const change = (values, event='oninput') => {
    for (const [k,v] of Object.entries(values)) fields[k].value = v;
    panel[event]();
    return result.innerHTML;
  };
  return {root, result, change, hold, reset};
}

test('默认收起，无真实接口或持久化环境也能操作，未核实不可占用', () => {
  const {root,result,change,hold} = mount();
  assert.match(root.innerHTML, /<details class="panel">/);
  assert.doesNotMatch(root.innerHTML, /<form|type="submit"/);
  assert.match(result.innerHTML, /未核实/);
  assert.ok(hold.disabled);
  hold.onclick();
  assert.match(result.innerHTML, /占用 0 笔/);
  assert.match(change({decision:'有效'},'onchange'), /演练条件相符.*余额 \$0.00/);
  assert.equal(hold.disabled,false);
});

test('各项授权缺失、越界或撤回均立即拦截', () => {
  for (const [input, message] of [
    [{decision:'已撤回'},/已撤回/], [{decision:'已拒绝'},/已拒绝/],
    [{request:'资料整理'},/超出授权范围/], [{request:'交易'},/超出授权范围/],
    [{version:'',requested:''},/版本缺失/], [{requested:'v2'},/不匹配/],
    [{revision:'2'},/修订号/], [{revision:'0',pinned:'0'},/修订号/],
    [{max:'24.99'},/单次上限/]
  ]) {
    const {change,hold} = mount();
    assert.match(change({decision:'有效',...input}), message);
    assert.ok(hold.disabled);
  }
});

test('UTC 左闭右开，非法日期与空值不能通过', () => {
  const {change} = mount();
  change({decision:'有效'});
  for (const [at, message] of [
    ['2025-12-31T23:59',/尚未生效/], ['2026-01-01T00:00',/条件相符/],
    ['2026-01-31T23:59',/条件相符/], ['2026-02-01T00:00',/已到期/],
    ['2026-02-29T00:00',/有效的 UTC/], ['',/有效的 UTC/]
  ]) assert.match(change({at}),message);
  assert.match(change({at:'2026-01-01T00:00',end:'2026-01-01T00:00'}),/须晚于/);
});

test('按分精算含在途总额，缺数不当零，耗尽独立拦截', () => {
  const {change,hold} = mount();
  assert.match(change({decision:'有效',limit:'0.30',used:'0.10',pending:'0.05',cost:'0.15'}),/条件相符.*合计 \$0.30/);
  assert.match(change({pending:'0.06'}),/超出 \$0.01/);
  for (const bad of ['', '-1', '0.001', '1e2', 'NaN', '92233720368547758.08']) {
    assert.match(change({pending:bad}),/预算待核对.*已有在途/);
    assert.ok(hold.disabled);
  }
  assert.match(change({pending:'0',used:'0',cost:'0',limit:'0'}),/条件相符/);
  assert.match(change({quota:'已耗尽'}),/额度已耗尽/);
  assert.match(change({quota:'未知'}),/额度未知/);
});

test('同号重送不重复占用，改内容冲突，换号仍累计，重置和新挂载不共享', () => {
  const {change,hold,result,reset} = mount();
  change({decision:'有效'});
  hold.onclick();
  assert.match(result.innerHTML,/已模拟占用.*占用 1 笔 \/ \$25.00/);
  hold.onclick();
  assert.match(result.innerHTML,/合计 \$100.00.*同号重送/);
  assert.match(change({cost:'25'}),/同号重送/);
  assert.match(change({cost:'24'}),/同号任务内容冲突/);
  assert.match(change({key:'B'}),/超出 \$24.00/);
  change({limit:'124'});
  hold.onclick();
  assert.match(result.innerHTML,/余额 \$0.00.*占用 2 笔 \/ \$49.00/);
  assert.match(mount().result.innerHTML,/占用 0 笔/);
  reset.onclick();
  assert.match(result.innerHTML,/合计 \$100.00.*占用 0 笔.*未核实/);
  assert.match(change({decision:'有效'}),/条件相符/);
});

test('依赖及上次结果独立核查，改号不解除未知结果，拦截后不占用', () => {
  const {change,hold,result} = mount();
  change({decision:'有效'});
  for (const deps of ['未完成','失败','未知']) assert.match(change({deps}),/核对前置结果/);
  assert.match(change({deps:'无依赖',prior:'已完成'}),/沿用原回执/);
  assert.match(change({prior:'在途'}),/本次不追加.*合计 \$75.00.*禁止重送/);
  assert.match(change({prior:'结果未知',key:'B',deps:'失败'}),/先查原编号.*依赖失败/);
  hold.onclick();
  assert.match(result.innerHTML,/占用 0 笔/);
  assert.match(change({prior:'无历史',deps:'无依赖',key:''}),/业务编号/);
  assert.doesNotMatch(change({deps:'<img>'}),/<img>/);
});
