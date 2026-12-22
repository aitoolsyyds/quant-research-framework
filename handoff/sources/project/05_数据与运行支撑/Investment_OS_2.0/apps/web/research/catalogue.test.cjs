'use strict';
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {test} = require('node:test');
const vm = require('node:vm');

const script = readFileSync(__dirname + '/catalogue.js', 'utf8');
const esc = value => String(value).replaceAll('&', '&amp;').replaceAll('<', '&lt;')
  .replaceAll('>', '&gt;').replaceAll('"', '&quot;');

function packet() {
  const rows = [];
  for (let i = 0; i < 527; i++) {
    const base = {
      factor_id: i === 526 ? 'TALIB::NATR' : 'fixture:' + i, component_id: 'raw', frequency: i % 2 ? 'monthly' : 'daily',
      purpose: '用途 <img onerror="fail">', formula: 'a < b', explanation: '', version: 'v1',
      parameters: '{}', definition_sha256: 'a'.repeat(64), legacy_coverage: '单一截点',
      definition: '定义记录', coverage: '覆盖未知', verification: '复算待验',
      effectiveness: '尚未检验', adoption: '未核实采用'
    };
    rows.push(base);
    if (i < 51) rows.push({...base, component_id: 'extra-' + i});
  }
  return {status: 'ok', source: 'fixture', checked_at: '2026-12-16T01:02:03Z',
    source_sha256: 'b'.repeat(64), factors: 527, components: 578, rows};
}

function element() {
  const children = new Map();
  return {
    value: '', focus() {},
    set innerHTML(html) { this.html = html; children.clear(); },
    querySelector(selector) {
      assert.ok(this.html.includes(selector.slice(1, -1)), 'Missing ' + selector);
      if (!children.has(selector)) children.set(selector, element());
      return children.get(selector);
    }
  };
}
function setup(fetch) {
  const window = {PortalSections: {other: true}};
  vm.runInNewContext(script, {window, fetch, AbortSignal});
  const root = element();
  const mount = () => window.PortalSections.factors(root, {boards: [], index: 0, esc});
  assert.equal(window.PortalSections.other, true);
  return {mount, host: () => root.querySelector('[data-catalogue]')};
}
const click = (node, key, index) => node.onclick({
  target: {closest: selector => selector === '[data-' + key + ']' ? {dataset: {[key]: index}} : null}
});
const ok = data => ({ok: true, json: async () => data});

test('read-only, empty boards, component lookup, siblings, frequency and paging', async () => {
  let requests = 0;
  const {mount, host} = setup(async (url, options) => {
    requests++;
    assert.equal(url, '/api/portal/catalogue');
    assert.equal(options.cache, 'no-store');
    assert.equal(options.mode, 'same-origin');
    assert.equal(options.redirect, 'error');
    assert.equal(options.method ?? 'GET', 'GET');
    return ok(packet());
  });
  await mount();
  const get = name => host().querySelector('[data-' + name + ']');
  const search = get('search'), list = get('list'), detail = get('detail');
  assert.match(get('count').textContent, /527.*578/);
  assert.match(detail.html, /&lt;img/);
  assert.doesNotMatch(detail.html, /<img/);
  assert.match(detail.html, /定义记录.*覆盖未知.*复算待验.*尚未检验.*未核实采用/s);
  click(list, 'next');
  assert.match(list.html, /第 2 \/ 49 页/);
  click(list, 'prev');
  click(list, 'pick', '3');
  assert.match(detail.html, /extra-1 · 验收状态/);
  search.value = 'EXTRA-50 用途';
  search.oninput();
  assert.match(get('count').textContent, /1 项指标 \/ 1 个组件/);
  assert.match(detail.html, /extra-50 · 验收状态/);
  click(detail, 'related', '0');
  assert.match(detail.html, /fixture:50 /);
  assert.match(detail.html, /raw · 验收状态/);
  get('frequency').value = 'monthly';
  get('frequency').onchange();
  assert.match(list.html, /没有匹配/);
  assert.equal(detail.html, '');
  assert.match(host().html, /NATR · 仅提示风险/);
  click(get('first'), 'id', 'TALIB::NATR');
  assert.match(detail.html, /TALIB::NATR/);
  assert.equal(get('frequency').value, '');
  get('clear').onclick();
  assert.match(get('count').textContent, /527.*578/);
  assert.equal(requests, 1);
});

test('failure, missing metadata, partial and duplicate records never show a usable directory', async () => {
  const duplicate = packet();
  duplicate.rows[1] = duplicate.rows[0];
  const partial = packet();
  partial.rows.pop();
  for (const response of [{ok: false}, ok({status: 'unavailable', message: '/Users/private'}),
    ok(duplicate), ok(partial), ok(null), {ok: true, json() { throw Error('bad JSON'); }}]) {
    const {mount, host} = setup(async () => response);
    await mount();
    assert.match(host().html, /role="alert"/);
    assert.doesNotMatch(host().html, /private|data-list/);
  }
});

test('retry after disconnect and stale responses on remount', async () => {
  let resolve;
  const pending = new Promise(done => { resolve = done; });
  const calls = [() => pending, () => { throw Error('offline'); }, () => ok(packet())];
  const {mount, host} = setup(() => calls.shift()());
  const first = mount();
  assert.match(host().html, /正在核对/);
  await mount();
  assert.match(host().html, /未能读取/);
  await host().querySelector('[data-retry]').onclick();
  resolve({ok: false});
  await first;
  assert.match(host().html, /527 项指标/);
});

test('快捷中文名称与因子编号可选择同一指标，仍遵守频率',async()=>{
  const data=packet();
  data.rows.find(r=>r.factor_id==='TALIB::NATR').factor_id='TALIB::ROC';
  const {mount,host}=setup(async()=>ok(data));
  await mount();
  const get=k=>host().querySelector('[data-'+k+']');
  for(const term of ['10 日涨跌幅','10日涨跌幅','涨跌幅','TALIB::ROC']){
    get('search').value=term;
    get('search').oninput();
    assert.match(get('detail').html,/TALIB::ROC/);
  }
  get('frequency').value='monthly';
  get('frequency').onchange();
  assert.doesNotMatch(get('detail').html,/TALIB::ROC/);
});
