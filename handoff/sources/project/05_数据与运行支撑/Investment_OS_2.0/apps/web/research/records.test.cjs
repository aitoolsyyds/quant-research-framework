'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const script = fs.readFileSync(__dirname + '/records.js', 'utf8');
const window = {PortalSections:{overview:42}};
vm.runInNewContext(script, {window});
const pages = ['portfolio', 'risk', 'execution', 'holdings', 'performance'];
const esc = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
const row = (id, fields) => Object.freeze({
  record_id:id, available_at:'2025-01-02T00:00:00Z', source_ref:'ref/' + id, ...fields
});

function mount(page, records) {
  const controls = {};
  const root = {
    set innerHTML(html) {
      for (const [,key] of html.matchAll(/ data-(\w+)/g)) controls[key] = {value:'', checked:false};
    },
    querySelector(selector) { return controls[selector.slice(6, -1)]; }
  };
  window.PortalSections[page](root, {
    records:Object.freeze(records), esc,
    get boards() { assert.fail('must not read trial boards'); },
    go() { assert.fail('unexpected navigation'); }
  });
  return controls;
}

function choose(control, value) {
  control.value = String(value);
  control.onchange();
}

test('registry preserves siblings, empty views stay interactive and isolate trial records', () => {
  assert.equal(window.PortalSections.overview, 42);
  assert.deepEqual(Object.keys(window.PortalSections).slice(1), pages);
  for (const page of pages) {
    const ui = mount(page, []);
    assert.match(ui.count.textContent, /暂无可审阅记录/);
    const before = ui.hint.textContent;
    choose(ui.view, 1);
    assert.notEqual(ui.hint.textContent, before);
    assert.doesNotMatch(ui.results.innerHTML, /undefined|通过/);
    const trial = mount(page, [null, {rank:1, ticker:'TRIAL'}, row('TRIAL', {schema:'research_trial_v32'})]);
    assert.doesNotMatch(trial.results.innerHTML, /TRIAL/);
  }
});

test('portfolio compares the full target before search and never mixes packages', () => {
  const leg = {instrument_id:'ABC', target_id:'pkg', target_qty:'0', cash_weight:'0.15'};
  const ui = mount('portfolio', [
    row('first', leg), row('second', {...leg, target_qty:'0.0'}),
    row('third', {...leg, target_qty:'1', cash_weight:'0.2'}),
    row('fourth', {...leg, target_id:'pkg2', action:'退出'})
  ]);
  ui.query.value = 'SECOND';
  ui.query.oninput();
  assert.match(ui.results.innerHTML, /同包同证券目标不一致.*同包现金权重不一致/);
  assert.doesNotMatch(ui.results.innerHTML, /ref\/first/);
  ui.clear.onclick();
  choose(ui.group, 1);
  assert.match(ui.results.innerHTML, /退出/);
  assert.doesNotMatch(ui.results.innerHTML, /不一致/);
  choose(ui.view, 1);
  assert.match(ui.results.innerHTML, /评分批次/);
});

test('risk compares only paired percentage fields and escapes text and evidence', () => {
  const limits = {max_position_pct:'5.00', peak_position_pct:'5', policy_sha256:'p',
    decision:'allow', receipt_sha256:'r', trigger_value:'9', limit:'8'};
  const ui = mount('risk', [row('base', limits), row('other', {...limits,
    origin_strategy_id:'<img>', peak_position_pct:'5.0001', evidence_ids:['<script>']})]);
  ui.review.checked = true;
  ui.review.onchange();
  assert.match(ui.results.innerHTML, /单股峰值高于上限/);
  assert.doesNotMatch(ui.results.innerHTML, /ref\/base|<img>|<script>/);
  assert.match(ui.results.innerHTML, /&lt;script&gt;/);
  choose(ui.view, 1);
  assert.match(ui.results.innerHTML, /触发值/);
  ui.clear.onclick();
  assert.match(ui.count.textContent, /2 \/ 2/);
});

test('execution separates unknown provenance from terminal and open quantities', () => {
  const order = {state:'partially_filled_cancelled', requested_quantity:10, filled_quantity:4,
    cancelled_quantity:6, order_id:'one', target_id:'t', decision_run_id:'run', decision_sha256:'d', order_sha256:'o'};
  const ui = mount('execution', [
    row('partial', order),
    row('open', {...order, state:'partially_filled', cancelled_quantity:0, order_id:'two'}),
    row('bad', {...order, order_id:'three', cancelled_quantity:7}),
    row('fill', {order_id:'four', fill_id:'f', event_seq:0, event_ledger_id:'book', price:'0.10',
      quantity:'3', notional:'0.30', missing_reason:'ORDER_DECISION_NOT_VERIFIED'})
  ]);
  assert.equal(ui.results.innerHTML.match(/委托数量不平/g).length, 1);
  choose(ui.group, 3);
  choose(ui.view, 1);
  assert.match(ui.results.innerHTML, /原委托决策待核/);
  assert.match(ui.results.innerHTML, /状态未知/);
  assert.doesNotMatch(ui.results.innerHTML, /成交金额不符|成交账本定位待补|ref\/partial/);
  const wrong = mount('execution', [row('mismatch', {fill_id:'f', quantity:'1.5', price:'10', notional:'14.99'})]);
  assert.match(wrong.results.innerHTML, /成交金额不符/);
});

test('search keeps original codes while distinguishing cancellations, rejection and unknown state', () => {
  const ui = mount('execution', [
    row('part', {state:'partially_filled_cancelled'}), row('denied', {state:'rejected'}),
    row('missing', {state:'submit_unknown'}), row('cancel', {state:'cancelled'})
  ]);
  for (const [term, code, count] of [['部分成交','partially_filled_cancelled',1], ['撤单','cancelled',2],
    ['拒单','rejected',1], ['状态未知','submit_unknown',1]]) {
    ui.query.value = term;
    ui.query.oninput();
    assert.ok(ui.results.innerHTML.includes(code));
    assert.ok(ui.count.textContent.includes(count + ' / 4'));
  }
  const portfolio = mount('portfolio', [row('held', {action:'hold'}), row('out', {action:'exit_to_zero'})]);
  portfolio.query.value = '续持';
  portfolio.query.oninput();
  assert.match(portfolio.results.innerHTML, /续持 · hold/);
  assert.doesNotMatch(portfolio.results.innerHTML, /exit_to_zero/);
});

test('cash uses settled less frozen, same ledger and sequence, including zero', () => {
  const funds = {event_seq:0, event_ledger_id:'a', settled_cash:'0.30', frozen_cash:'0.10', available_cash:'0.20'};
  const ui = mount('holdings', [row('a', funds), row('b', {...funds, available_cash:'0.21'}),
    row('c', {...funds, event_ledger_id:'b'}), row('d', {...funds, event_seq:1, frozen_cash:null})]);
  assert.equal(ui.results.innerHTML.match(/同一账本截面资金不一致/g).length, 2);
  assert.equal(ui.results.innerHTML.match(/可用资金不符/g).length, 1);
  choose(ui.group, 2);
  assert.match(ui.results.innerHTML, /资金分项待补/);
  assert.doesNotMatch(ui.results.innerHTML, /不一致/);
});

test('performance checks offset times, both benchmark IDs and exact cents without assuming returns', () => {
  const base = {start_at:'2025-01-01T11:00:00+02:00', end_at:'2025-01-01T10:00:00Z', closing_nav:'123.45',
    nav_cents:12345, fees:'0.00', fees_cents:0, market_benchmark_id:'m', equal_weight_benchmark_id:'e',
    return_basis:'net', net_return_pct:'0', max_drawdown_pct:'0'};
  const ui = mount('performance', [row('good', base), row('bad', {...base,
    end_at:'2025-01-01T08:00:00Z', fees_cents:1, closing_nav:'123.44', equal_weight_benchmark_id:'m'})]);
  choose(ui.group, 0);
  assert.doesNotMatch(ui.results.innerHTML, /badge warn/);
  choose(ui.group, 1);
  choose(ui.view, 1);
  for (const message of ['起止异常','费用与美分不符','期末净值与美分不符','双基准编号相同']) {
    assert.ok(ui.results.innerHTML.includes(message));
  }
});

function edit(ui, key, value) {
  ui[key].value = String(value);
  ui[key].oninput();
}

test('risk combines both legs, subtracts frozen once and keeps the requested quantity', () => {
  const ui = mount('risk', []);
  assert.match(ui.totals.textContent, /可用 800\.00.*需要 802\.00/);
  assert.match(ui.verdict.textContent, /资金不足，差 2\.00.*合并行业超限/);
  ui.second.onclick();
  assert.match(ui.verdict.textContent, /超出容量 30 股/);
  assert.equal(ui.qty.value, '40');
  edit(ui, 'capacity', '0');
  assert.match(ui.verdict.textContent, /容量为零/);
  edit(ui, 'capacity', '');
  assert.match(ui.verdict.textContent, /容量上限.*缺失/);
  assert.equal(ui.totals.textContent, '');
  ui.first.onclick();
  edit(ui, 'settled', '1002');
  edit(ui, 'sectorlimit', '16');
  assert.match(ui.verdict.textContent, /未见差异/);
  choose(ui.policy, '同刻版本冲突');
  choose(ui.scope, '混入真实账户');
  choose(ui.quote, '旧单状态未知');
  assert.match(ui.verdict.textContent, /版本冲突.*混入真实账户.*原委托号/);
});

test('execution uses confirmed amounts and keeps unresolved orders separate', () => {
  const ui = mount('execution', []);
  assert.match(ui.totals.textContent, /65 股.*15 股.*差额 20 股/);
  assert.match(ui.verdict.textContent, /撤单待查/);
  edit(ui, 'filled', '0');
  assert.match(ui.totals.textContent, /60 股.*20 股.*差额 20 股/);
  ui.second.onclick();
  assert.match(ui.totals.textContent, /64 股.*占用 0 股/);
  choose(ui.intent, '重复回报');
  assert.match(ui.verdict.textContent, /不累加/);
  edit(ui, 'cancelled', 7);
  assert.match(ui.verdict.textContent, /数量不平/);
  assert.equal(ui.totals.textContent, '');
  ui.second.onclick();
  edit(ui, 'fillprice', '12');
  assert.match(ui.verdict.textContent, /成交价超限/);
  choose(ui.reply, '提交结果未知');
  assert.match(ui.verdict.textContent, /先查原委托号/);
  choose(ui.reply, '拒单');
  assert.match(ui.verdict.textContent, /拒单与成交.*冲突/);
});

test('holdings reconciles both sides, pending cash, replay and exact cents', () => {
  const ui = mount('holdings', []);
  assert.match(ui.totals.textContent, /持仓 10 股.*账面现金 899\.00/);
  ui.second.onclick();
  assert.match(ui.totals.textContent, /持仓 6 股.*1039\.00.*参考价成本 1\.00/);
  choose(ui.event, '相同成交重放');
  assert.match(ui.totals.textContent, /只计一次.*持仓 6 股/);
  edit(ui, 'unsettled', '39');
  edit(ui, 'reserved', '0.01');
  assert.match(ui.totals.textContent, /可用 999\.99/);
  assert.match(ui.verdict.textContent, /可用现金不符/);
  edit(ui, 'reported', '999.99');
  assert.match(ui.verdict.textContent, /未见差异/);
  edit(ui, 'beforeqty', '3');
  assert.match(ui.verdict.textContent, /卖出超过.*持仓不符/);
  choose(ui.settlement, '结算日历缺失');
  assert.equal(ui.totals.textContent, '');
  assert.match(ui.verdict.textContent, /余额待核/);
});

test('invalid drafts cannot retain output, change a record or survive remount', () => {
  const ui = mount('holdings', [row('source', {cash:'78'})]);
  const original = ui.results.innerHTML;
  for (const value of ['-1', '1.234', '1e2', 'NaN', '<script>', '9'.repeat(30)]) {
    edit(ui, 'deal', value);
    assert.equal(ui.totals.textContent, '');
    assert.doesNotMatch(ui.verdict.textContent, /未见差异|<script>/);
  }
  assert.equal(ui.results.innerHTML, original);
  ui.empty.onclick();
  assert.match(ui.verdict.textContent, /缺失/);
  ui.clear.onclick();
  assert.equal(ui.traded.value, '');
  assert.equal(mount('holdings', []).traded.value, '10');
  assert.equal(mount('performance', []).traded, undefined);
});

test('post-fill exposure stays partial on missing prices or unreconciled holdings', () => {
  const ui = mount('holdings', []);
  assert.match(ui.totals.textContent, /持仓市值 100\.00/);
  assert.doesNotMatch(ui.verdict.textContent, /超过单股/);
  edit(ui, 'markprice', '10.01');
  assert.match(ui.verdict.textContent, /超过单股上限 10\.00%/);
  edit(ui, 'markprice', '');
  assert.match(ui.verdict.textContent, /风险覆盖不全/);
  assert.match(ui.totals.textContent, /现金 899\.00/);
  assert.doesNotMatch(ui.totals.textContent, /市值/);
  edit(ui, 'afterqty', '9');
  assert.match(ui.verdict.textContent, /股数未对平/);
  ui.empty.onclick();
  assert.equal(ui.event.value, '');
});
