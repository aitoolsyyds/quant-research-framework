'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const {webcrypto} = require('node:crypto');
const source = fs.readFileSync(__dirname + '/filings.js', 'utf8');
const esc = v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;');

// Synthetic manual input only. No file, account, snapshot or service is needed by the panel.
const entry = {
  sid:'ID-A', series:'FY-TEST', kind:'原公布', ref:'原件号', location:'利润表第 2 行',
  published:'2025-02-03T09:00', available:'2025-02-03T10:00', quote:'初版内容',
  profit:'120', revenue:'600', stated:'20'
};
for (const prefix of ['profit', 'revenue']) {
  for (const [k, v] of Object.entries({Start:'2024-01-01', End:'2024-12-31', Period:'全年',
    Unit:'百万元', Currency:'USD', Standard:'测试准则', Basis:'原报'})) entry[prefix+k] = v;
}
const revision = {kind:'后来修订', published:'2025-02-04T08:00', available:'2025-02-04T11:00',
  ref:'更正号', quote:'改后内容', profit:'90'};
const annual = {...entry, profitUnit:'元', revenueUnit:'元', oneOff:'20'};
const scenario = {
  anchor:'1', modelAt:'2025-02-05T15:00', scenario:'基准', year:'2025', currency:'USD',
  method:'量价成本法', origin:'手填驱动', volume:'100', unitPrice:'10', unitCost:'8', fixed:'80',
  valuation:'远期 EV/EBIT', marketRef:'手填时点', price:'9', priceCurrency:'USD', shares:'100',
  shareUnit:'股', debt:'100', debtCurrency:'USD', debtUnit:'元', debtBasis:'有息债务减现金',
  low:'8', base:'10', high:'12'
};

function panel(crypto = webcrypto) {
  const window = {crypto, PortalSections:{research:true}};
  vm.runInNewContext(source, {window, TextEncoder});
  assert.equal(window.PortalSections.research, true);
  const parts = new Map();
  const root = {querySelector(selector) {
    assert.ok(root.innerHTML.includes(selector.slice(1,-1)), selector);
    if (!parts.has(selector)) parts.set(selector, {value:'', textContent:'', innerHTML:''});
    return parts.get(selector);
  }};
  const mount = () => {
    parts.clear();
    window.PortalSections.filings(root, {esc});
  };
  mount();
  const el = key => root.querySelector(`[data-f="${key}"]`);
  const fill = values => {
    for (const [key, value] of Object.entries(values)) el(key).value = value;
    el('editor').oninput();
  };
  const click = key => el(key).onclick();
  return {el, fill, click, mount, history:() => el('history').innerHTML,
    project(patch, action='preview') { fill(patch); click(action); return el('projection').textContent; },
    say:() => el('notice').textContent,
    async save(patch) { fill(patch); await click('save'); },
    asof(value) { el('asof').value = value; el('asof').oninput(); },
    check(patch) { fill(patch); click('check'); return el('result').textContent; }
  };
}

test('S02-09 scenario changes retain versions and hide later inputs at earlier cutoffs', async () => {
  const p = panel();
  await p.save(annual);
  assert.match(p.project(scenario,'keep'), /100 × 10 = 1000，经营成本 880，预测 EBIT 120.*收入变化 10，EBIT 变化 2/);
  p.fill({volume:'110'});
  assert.equal(p.el('projection').textContent, '');
  assert.match(p.project({modelAt:'2025-02-06T15:00',origin:'<修订>'},'keep'), /110 × 10 = 1100.*预测 EBIT 140/);
  assert.match(p.history(), /100 → 110/);
  assert.match(p.history(), /&lt;修订&gt;/);
  assert.match(p.project({},'keep'), /未变/);
  assert.match(p.project({modelAt:scenario.modelAt},'keep'), /不能早于/);
  p.asof('2025-02-05T15:00');
  assert.match(p.history(), /预测 EBIT 120/);
  assert.doesNotMatch(p.history(), /预测 EBIT 140|100 → 110|&lt;修订&gt;/);
  p.mount();
  assert.match(p.history(), /预测 EBIT 140/);
});

test('S02-09 missing drivers, unsupported model or stale time do not freeze a forecast', async () => {
  const p = panel();
  await p.save(annual);
  for (const patch of [{volume:''},{unitCost:'-1'},{fixed:'bad'},{unitPrice:''},{method:''},{origin:''},
    {currency:'CAD'},{year:'2024'},{modelAt:'2025-02-03T09:30'}]) {
    assert.doesNotMatch(p.project({...scenario,...patch},'keep'), /预测 EBIT|每股估值/);
  }
  assert.doesNotMatch(p.history(), /情景 #/);
});

test('S02-10 recurring EBIT, price implied EBIT, multiple sensitivity and scaling', async () => {
  const p = panel();
  await p.save(annual);
  assert.match(p.project(scenario), /原报减一次性影响）100.*8.6 \/ 11 \/ 13.4 USD.*隐含 EBIT 100，隐含减预测 -20，隐含减历史持续利润 0.*每股变化 1.2/);
  assert.match(p.project({price:'11',debt:'0.1',debtUnit:'千元',shares:'0.01',shareUnit:'万股'}), /隐含 EBIT 120，隐含减预测 0/);
  assert.match(p.project({debt:'0'}), /隐含 EBIT 110/);
});

test('S02-10 refuses missing or incompatible inputs and nonpositive forward EBIT', async () => {
  const p = panel();
  await p.save(annual);
  for (const patch of [{debt:''},{debtBasis:''},{debtCurrency:''},{debtCurrency:'CAD'},{priceCurrency:''},
    {priceCurrency:'EUR'},{debtUnit:''},{shareUnit:''},{marketRef:''},{shares:'0'},{unitCost:'12'},
    {valuation:''},{low:'11'},{base:''},{high:'-1'},{debt:'2000'}]) {
    const value = p.project({...scenario,...patch});
    assert.match(value, /估值不可用/);
    assert.doesNotMatch(value, /每股估值|隐含 EBIT/);
  }
  await p.save({...revision,oneOff:''});
  assert.match(p.project({...scenario,anchor:'2'}), /一次性经营影响缺失/);
});

test('S02-14 observation, inclusive expiry, missing measure and invalid review plan', async () => {
  const p = panel();
  const plan = {expected:'销量改善', measure:'单季件数', threshold:'超过上季', verification:'季度表',
    owner:'甲', failure:'销量回落', from:'2025-02-04T00:00', until:'2025-02-10', reviewDate:'2025-02-11'};
  await p.save({...entry,...plan});
  p.asof('2025-02-10T23:59');
  assert.match(p.history(), /观察 · 等待可验证结果/);
  p.asof('2025-02-11T00:00');
  assert.match(p.history(), /已到期 · 待人工复核/);
  p.click('clear');
  for (const patch of [{measure:''},{threshold:''},{until:''},{reviewDate:'2025-02-01'}]) {
    p.fill({...plan,...patch});
    p.click('study');
    assert.match(p.el('studyResult').textContent, /不可检验/);
  }
});

test('arithmetic compares reported and recomputed percentages, including signed adjustments', () => {
  const p = panel();
  assert.match(p.check(entry), /120 ÷ 600 × 100% = 20%.*算术相同/);
  assert.match(p.check({stated:'21.3', oneOff:'30'}), /-1.3 个百分点.*= 90，利润率 15%/);
  assert.match(p.check({profit:'0.3', revenue:'1.5', oneOff:'-0.15', stated:'20'}), /算术相同.*= 0.45，利润率 30%/);
  assert.match(p.check({profit:'-1', revenue:'3', oneOff:'', stated:'-33.3333'}), /-33.3333%.*有差异/);
  assert.match(p.check({profit:'0', stated:'0'}), /0%.*算术相同/);
  assert.match(p.check({profitBasis:'调整后', revenueBasis:'调整后', oneOff:'1'}), /不重复扣除/);
  assert.match(p.history(), /暂无可见/);
  p.fill({profit:'1'});
  assert.equal(p.el('result').textContent, '');
});

test('no ratio for missing, malformed or incompatible amounts and periods', () => {
  const p = panel();
  for (const [patch, reason] of [
    [{revenue:'0'}, '收入为零'], [{profit:''}, '未填齐'], [{profit:'1.0000009'}, '金额格式'],
    [{revenue:'NaN'}, '金额格式'], [{revenue:'1e9'}, '金额格式'], [{profitUnit:'千元'}, '单位'],
    [{profitCurrency:'EUR'}, '币种'], [{profitStandard:'另一准则'}, '会计准则'],
    [{profitPeriod:'单季', revenuePeriod:'累计'}, '期间类型'], [{profitBasis:'调整后'}, '列报口径'],
    [{profitEnd:'2024-09-30'}, '期间止日'], [{profitStart:'2024-02-30', revenueStart:'2024-02-30'}, '期间无效'],
    [{profitEnd:'2025-12-31', revenueEnd:'2025-12-31'}, '晚于公布日']
  ]) {
    const result = p.check({...entry, ...patch});
    assert.ok(result.includes(reason), result);
    assert.doesNotMatch(result, /利润率 =/);
  }
});

test('availability, not publication, controls revisions and preserves the original hash and fields', async () => {
  const p = panel();
  await p.save(entry);
  const original = p.history();
  const hash = original.match(/[0-9a-f]{64}/)[0];
  await p.save(revision);
  assert.match(p.history(), /120 → 90/);
  assert.match(p.history(), /初版内容 → 改后内容/);
  assert.match(p.history(), /15%.*-5 个百分点/);
  assert.ok(p.history().includes(hash));
  assert.equal(new Set(p.history().match(/[0-9a-f]{64}/g)).size, 2);
  p.asof('2025-02-03T09:59');
  assert.match(p.history(), /暂无可见/);
  assert.equal(p.el('editor').hidden, true);
  for (const time of ['2025-02-03T10:00', '2025-02-04T10:59']) {
    p.asof(time);
    assert.equal(p.history(), original);
    assert.doesNotMatch(p.el('target').innerHTML, /后来修订/);
  }
  p.asof('2025-02-04T11:00');
  assert.match(p.history(), /已有可见修订/);
  assert.match(p.history(), /改后内容/);
  p.click('clear');
  assert.equal(p.el('editor').hidden, false);
});

test('unknown relationships remain parallel and cannot replace or parent a confirmed version', async () => {
  const p = panel();
  await p.save({...entry, kind:'后来修订'});
  assert.match(p.say(), /须有原公布/);
  await p.save(entry);
  await p.save({quote:'覆盖原件'});
  assert.match(p.say(), /原公布已留存/);
  await p.save({kind:'后来修订', available:entry.available});
  assert.match(p.say(), /晚于上一版/);
  await p.save({...revision, sid:'ID-B'});
  assert.match(p.say(), /须有原公布/);
  await p.save({...revision, sid:entry.sid, kind:'关系待核', quote:'并列原件'});
  assert.match(p.history(), /并列待核，不替代原版/);
  assert.doesNotMatch(p.history(), /已有可见修订|覆盖原件/);
  await p.save(revision);
  assert.match(p.history(), /相对 #1 的修订差异/);
  assert.doesNotMatch(p.history(), /并列原件 →/);
});

test('effective window and manual review records do not appear before their own time', async () => {
  const p = panel();
  await p.save({...entry, available:'2025-02-03T08:59'});
  assert.match(p.say(), /不得早于公布/);
  await p.save({...entry, expected:'未来假设', from:'2025-02-05T12:00', until:'2025-02-04'});
  assert.match(p.say(), /不得倒置/);
  await p.save({until:'2025-02-10', counter:'反向证据', failure:'假设失效'});
  p.fill({target:'1', reviewer:'复核人甲', reviewed:'2025-02-03T09:59', opinion:'待查附注'});
  p.click('append');
  assert.match(p.say(), /不早于/);
  p.fill({reviewed:'2025-02-06T10:00'});
  p.click('append');
  p.asof('2025-02-05T11:59');
  assert.doesNotMatch(p.history(), /未来假设|反向证据|待查附注/);
  p.asof('2025-02-05T12:00');
  assert.match(p.history(), /未来假设.*反向证据.*假设失效/);
  assert.doesNotMatch(p.history(), /待查附注/);
  p.asof('2025-02-10T23:59');
  assert.match(p.history(), /复核人甲.*待查附注/);
  assert.doesNotMatch(p.history(), /已过有效期/);
  p.asof('2025-02-11T00:00');
  assert.match(p.history(), /已过有效期/);
});

test('revision differences respect each hypothesis date and reviews stay on the reviewed version', async () => {
  const p = panel();
  await p.save({...entry, expected:'原判断', from:entry.available, until:'2025-03-01'});
  p.fill({target:'1', reviewer:'甲', reviewed:entry.available, opinion:'仅核原件'});
  p.click('append');
  await p.save({...revision, from:'2025-02-07T10:30', expected:'新判断'});
  p.asof('2025-02-07T10:29');
  assert.doesNotMatch(p.history(), /新判断/);
  assert.match(p.history(), /仅核原件[\s\S]*#2[\s\S]*人工复核记录（0）/);
  p.asof('2025-02-07T10:30');
  assert.match(p.history(), /原判断 → 新判断/);
  p.fill({target:'2', opinion:'不应写入', reviewed:'2025-02-07T11:00'});
  p.click('append');
  p.click('clear');
  assert.doesNotMatch(p.history(), /不应写入/);
});

test('escape source text and comments, retain in the same page only, disclose missing digest', async () => {
  const p = panel(null);
  const unsafe = '<img src=x onerror="x()">';
  await p.save({...entry, ref:unsafe, quote:'', sid:unsafe});
  p.fill({target:'1', reviewer:unsafe, reviewed:entry.available, opinion:unsafe});
  p.click('append');
  p.mount();
  assert.match(p.history(), /未附原文/);
  assert.match(p.history(), /摘要不可用/);
  assert.ok(p.history().includes(esc(unsafe)));
  assert.doesNotMatch(p.history() + p.el('target').innerHTML, /<img/);
  assert.match(panel().history(), /暂无可见/);
});
