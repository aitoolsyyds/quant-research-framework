'use strict';
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {test} = require('node:test');
const vm = require('node:vm');
const script = readFileSync(__dirname + '/quality.js','utf8');

function fixture() {
  const sha256 = 'b'.repeat(64);
  const at = '2026-12-12T16:00:00Z';
  const purposes = ['MOM12_1','GP_AT','ROC10','NATR14','RETURN_LABELS'].map((purpose,i) =>
    ({purpose, eligible:false, keys:i === 4 ? null : 12, unknown:i === 4 ? null : 0, gaps:['<script>']}));
  return {status:'ok', missing:[], plan_sha256:sha256, snapshot:'test', rules:'rules', checked_at:at, created:at,
    fields:5, tables:1, partitions:2, receipts:{
      Q01:{sha256, rows:12, verified:2, tables:[{table:'stocks', rows:12, partitions:2, verified:2, first:null, last:null}]},
      B07:{sha256, state:'PARTIAL', fields:{E:2,P:58}, rows:{E:1,P:11}},
      A07:{sha256, state:'PARTIAL', at, contract:false, retention:false, cloud:false},
      Q21:{sha256, state:'PARTIAL', at, purposes}
    }};
}

function mockLab() {
  const boxes = new Map();
  return {
    querySelector(selector) {
      if (!boxes.has(selector)) {
        const html = this.innerHTML.split('<details class="block" ' + selector.slice(1,-1) + '>')[1].split('</details>')[0];
        const fields = new Map();
        for (const m of html.matchAll(/data-key="(\w+)"[^>]*?(?:value="([^"]*)"|>(?:<option>)?([^<]*))/g))
          fields.set(m[1], {value:m[2] ?? m[3]});
        const nodes = {'[data-run]':{}, '[data-reset]':{}, '[data-result]':{
          set textContent(text) { this.innerHTML = text; }
        }};
        boxes.set(selector, {
          querySelector(key) {
            assert.ok(html.includes(key.slice(1,-1)), key);
            return nodes[key] || fields.get(key.split('"')[1]);
          },
          run(values={}) {
            for (const [key,value] of Object.entries(values)) fields.get(key).value = value;
            this.oninput();
            nodes['[data-run]'].onclick();
            return nodes['[data-result]'].innerHTML;
          }
        });
      }
      return boxes.get(selector);
    }
  };
}

function setup(fetch) {
  const window = {PortalSections:{data:'parent'}};
  vm.runInNewContext(script, {window, fetch, AbortSignal});
  assert.equal(window.PortalSections.data, 'parent');
  const root = {
    set innerHTML(value) {
      assert.match(value, /data-quality-view/);
      this.lab = mockLab();
      this.host = {refresh:{}, querySelector(key) {
        assert.equal(key, '[data-refresh]');
        assert.match(this.innerHTML, /data-refresh/);
        return this.refresh;
      }};
    },
    querySelector(selector) { return selector === '[data-quality-lab]' ? this.lab : this.host; }
  };
  const esc = value => String(value).replaceAll('<','&lt;').replaceAll('>','&gt;');
  return {root, mount:() => window.PortalSections.quality(root, {boards:[],esc})};
}
const ok = data => ({ok:true, json:async () => data});

test('fixed endpoint, quality conflicts, missing denominators, no implicit license', async () => {
  const {root,mount} = setup(async (url,opts) => {
    assert.equal(url, '/api/portal/quality');
    assert.equal(opts.cache, 'no-store');
    assert.equal(opts.mode, 'same-origin');
    assert.equal(opts.redirect, 'error');
    assert.equal(opts.method ?? 'GET', 'GET');
    return ok(fixture());
  });
  await mount();
  const html = root.host.innerHTML;
  for (const text of ['2 / 2','2 个字段值、1 行','未确认','未获放行','0 / 12','分母未提供','&lt;script&gt;']) {
    assert.ok(html.includes(text), text);
  }
  assert.doesNotMatch(html, /<script>|undefined|NaN/);
});

test('omitted or inconsistent evidence stays unknown', async () => {
  const data = fixture();
  data.status = 'partial';
  data.missing.push('A07');
  data.receipts.Q21.purposes.pop();
  data.receipts.Q01.tables[0].rows = 6;
  const {root,mount} = setup(async () => ok(data));
  await mount();
  const html = root.host.innerHTML;
  for (const code of ['A07','Q21','Q01']) assert.ok(html.includes(code + ' 回执缺失'));
  assert.match(html, /冲突涉及 2/);
  assert.doesNotMatch(html, /未获放行|0 \/ 12/);
});

test('reload after disconnect discards stale or invalid responses', async () => {
  let release;
  const slow = new Promise(resolve => { release = resolve; });
  const queue = [() => slow, () => { throw Error('/Users/private'); },
    () => ok({status:'unavailable'}), () => ({ok:false}), () => ok(fixture())];
  const {root,mount} = setup(() => queue.shift()());
  const first = mount();
  await mount();
  for (let i = 0; i < 3; i++) {
    assert.match(root.host.innerHTML, /role="alert"/);
    assert.doesNotMatch(root.host.innerHTML, /private|字段值/);
    await root.host.refresh.onclick();
  }
  release({ok:false});
  await first;
  assert.match(root.host.innerHTML, /2 个字段值/);
});

async function exercise(index) {
  const {root,mount} = setup(async () => ({ok:false}));
  await mount();
  return root.lab.querySelector('[data-check="' + index + '"]');
}

test('D09-04/10 keeps both versions and distinguishes historical availability from replay', async () => {
  const box = await exercise(0);
  assert.match(box.run(), /历史可得版本 · v1.*原样回放版本 · 不可见.*v2/s);
  assert.match(box.run({cutoff:'2025-06-02T17:12-04:00'}), /历史可得版本 · v2.*原样回放版本 · v1/s);
  assert.match(box.run({cutoff:'2025-02-30T21:00Z'}), /时间无效/);
  assert.match(box.run({cutoff:'2025-06-02T21:10'}), /时区/);
  const chain = box.querySelector('[data-key="chain"]').value;
  assert.match(box.run({cutoff:'2025-06-02T21:10Z',chain:chain.replace('v2','v1')}), /来源漂移/);
  assert.match(box.run({chain,proof:'缺证'}), /不能支持严格历史重建/);
  box.querySelector('[data-reset]').onclick();
  assert.match(box.run(), /历史可得版本 · v1/);
  box.oninput();
  assert.match(box.querySelector('[data-result]').innerHTML, /重新核对/);
});

test('D09-05/06 checks US daylight offset, ticker reuse, closures and ambiguous identity', async () => {
  const box = await exercise(1);
  assert.match(box.run(), /09:30.*A2/s);
  assert.match(box.run({day:'2024-12-02',at:'2024-12-02T14:30Z'}), /09:30.*A1/s);
  assert.match(box.run({vendor:'乙'}), /跨供应商/);
  assert.match(box.run({session:'休市'}), /休市日/);
  assert.match(box.run({calendar:'XNYS'}), /不能借用/);
  const line = '甲,TEST,普通股,2024-01-01,2025-01-01,A1';
  assert.match(box.run({calendar:'XNAS',session:'交易日',vendor:'甲',mapping:line+'\n'+line}), /不唯一/);
  const mapping = ['2024-12-20','2025-01-17'].map((expiry,i) =>
    '甲,TEST,期权-' + expiry + ',2024-01-01,2024-12-10,OPT' + i).join('\n');
  assert.match(box.run({mapping,share:'期权-2025-01-17'}), /OPT1/);
  assert.match(box.run({share:'期权-2024-12-20'}), /OPT0/);
});

test('sample changes stay local through receipt refresh and clear on remount', async () => {
  let reads = 0;
  const {root,mount} = setup(async () => { reads++; return ok(fixture()); });
  await mount();
  const units = () => root.lab.querySelector('[data-check="2"]');
  const receipt = root.host.innerHTML;
  assert.match(units().run({amount:'5'}), /500 万元/);
  assert.equal(reads, 1);
  assert.equal(root.host.innerHTML, receipt);
  await root.host.refresh.onclick();
  assert.match(units().run(), /500 万元/);
  await mount();
  assert.match(units().run(), /100 万元/);
});

test('D09-08 preserves the original amount and rejects missing comparability', async () => {
  const box = await exercise(2);
  assert.match(box.run(), /1 百万元 → 100 万元/);
  assert.match(box.run({amount:'-0.000001',to:'元'}), /→ -1 元/);
  assert.match(box.run({amount:'1e5'}), /十进制/);
  assert.match(box.run({amount:'1',currency:'未知'}), /不能合并/);
  assert.match(box.run({currency:'USD',period:'未知'}), /不能合并/);
});

test('D09-09/11 locates duplicate, missing and unusable prices without issuing orders', async () => {
  const box = await exercise(3);
  const output = box.run();
  assert.match(output, /局部异常.*1 \/ 4.*重复记录 1 · 缺失价格 1 · 缺行 1/s);
  assert.match(output, /不能直接.*S2 重复主键 · 第 2、3 行.*S3 第 4 行缺失价格.*S4/s);
  assert.match(box.run({quotes:'S1,0\nS2,-1',priceType:'未知'}), /整批不可用.*限制整批/s);
  assert.match(box.run({expected:'S1,S1'}), /无重复/);
  assert.match(box.run({expected:'S1,<img>',quotes:'S1,2'}), /&lt;img&gt;/);
});
