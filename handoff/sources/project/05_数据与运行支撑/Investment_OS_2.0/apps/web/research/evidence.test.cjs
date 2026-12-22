'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = require('node:fs').readFileSync(__dirname + '/evidence.js','utf8');
const esc = s => String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');

function mount() {
  const window = {PortalChecks:{other:true}};
  vm.runInNewContext(source,{window});
  const cases = new Map();
  const root = {
    querySelector(selector) {
      const part = this.innerHTML.split(selector.slice(1,-1) + '>')[1].split('</details>')[0];
      const nodes = new Map();
      const box = {
        querySelector(key) {
          assert.ok(part.includes(key.slice(1,-1)),key);
          if (!nodes.has(key)) nodes.set(key,{set textContent(text) {this.innerHTML = text;}});
          return nodes.get(key);
        },
        get result() { return this.querySelector('[data-answer]').innerHTML; },
        click(n) { this.querySelector('[data-mode="' + n + '"]').onclick(); return this.result; },
        type(key,value) {
          const input = this.querySelector('[data-field="' + key + '"]');
          input.value = value;
          input.oninput();
          return this.result;
        }
      };
      cases.set(selector,box);
      return box;
    }
  };
  window.PortalChecks.factors(root,{esc});
  assert.equal(window.PortalChecks.other,true);
  assert.equal(cases.size,8);
  return {html:root.innerHTML, boxes:[...cases.values()]};
}

test('each folded exercise has unique control labels, working presets and local reset', () => {
  const {html,boxes} = mount();
  const labels = [...html.matchAll(/aria-label="([^"]+)"/g)].map(m => m[1]);
  assert.equal(labels.length,new Set(labels).size);
  assert.equal(labels.length,(html.match(/<(?:input|button|textarea|select) /g)||[]).length);
  for (const [i,part] of html.split('<details').slice(1).entries()) {
    const box = boxes[i], initial = box.result;
    assert.doesNotMatch(initial,/待核 · |NaN|undefined|Infinity/);
    const count = part.match(/data-mode=/g).length;
    for(let j=1;j<count-1;j++) assert.notEqual(box.click(j),initial);
    assert.match(box.click(count-1),/清空/);
    assert.equal(box.click(0),initial);
  }
  const other = boxes[1].result;
  assert.match(boxes[0].type('ref','<img>'),/&lt;img&gt;/);
  assert.equal(boxes[1].result,other);
  assert.doesNotMatch(mount().boxes[0].result,/img/);
});

test('F03-01/03 distinguishes version, raw zero and missingness', () => {
  const b=mount().boxes[0];
  assert.match(b.result,/原值 3/);
  assert.match(b.click(1),/定义冲突/);
  const output = b.click(2);
  for(const s of ['有效零值','合法无值','窗口不足','分母为零','缺少组件','数据不可用']) assert.ok(output.includes(s));
  b.click(0);
  b.type('version','示例02');
  assert.match(b.type('direction','反向'),/方向处理 -3/);
  assert.match(b.type('formula','差值'),/方向处理 -4/);
});

test('F03-02 later exit retained, later listing excluded, no historical backfill', () => {
  const b=mount().boxes[1];
  assert.match(b.result,/合格池 · A、C.*排除 · B.*A 初版/s);
  assert.match(b.type('cutoff','2025-01-06T16:10-05:00'),/A 修订版/);
  assert.match(b.type('cutoff','2025-01-07T21:00Z'),/同一纽约日期/);
  assert.match(b.click(1),/资格未知 · A、C/);
  assert.match(b.click(2),/资格未知 · D.*资料缺口 · E/s);
  assert.match(b.type('cutoff','2025-02-30T01:00Z'),/有效日期/);
});

test('F03-04 late signal and unknown terminal prices retain valid zero score', () => {
  const b=mount().boxes[2];
  assert.match(b.result,/毛收益标签 10%/);
  assert.match(b.click(1),/晚于信号/);
  assert.match(b.click(2),/保留样例评分 · 0.*无报价/s);
  assert.match(b.click(3),/残值未知/);
  assert.match(b.type('value','0'),/-100%/);
  b.click(0);
  b.type('shares','2');
  assert.match(b.type('value','5'),/标签 0%/);
  assert.match(b.type('known','2025-01-07T21:00Z'),/顺序错误/);
  assert.match(b.type('known','未知'),/保留样例评分 · 0.*标签缺口/s);
});

test('F03-05 exact ranks, ties, flat outcomes and coverage', () => {
  const b=mount().boxes[3];
  assert.match(b.result,/甲 · Rank IC 1 .*高组 C、D.*毛差 3.*乙 · Rank IC -1 /s);
  assert.match(b.click(1),/甲 · 相关性不可计算/);
  assert.match(b.click(2),/2 \/ 3.*样本不足/s);
  assert.match(b.type('pairs','A,1,1,2\nB,2,2,2\nC,3,3,2'),/不可计算/);
  assert.match(b.type('pairs','A,1,1,1\nB,2,2,2\nC,2,3,3\nD,4,4,4'),/0.948683.*同分/s);
  assert.match(b.type('pairs','A,1,1,2\nA,2,2,3'),/重复编号/);
});

test('F03-06 strict split isolates equal, crossing and late observations', () => {
  const b=mount().boxes[4];
  assert.match(b.click(1),/1 \/ 4.*边界相等.*跨界.*标签迟到/s);
  assert.match(b.click(2),/仅探索性/);
  assert.match(b.type('trials','x,3\ny,-2'),/-2 至 3/);
});

test('F03-07/08 score reception never establishes effectiveness or reuse', () => {
  const b=mount().boxes[5];
  assert.match(b.result,/A=0.*标签缺口 A.*样本外增量 负.*相同样例读取格式.*未核验/s);
  assert.match(b.click(1),/复用缺口/);
  assert.match(b.click(2),/漏产 B.*迟到或缺评分 A/s);
  assert.match(b.type('pool','A'),/池外/);
});

test('S01-13 policy requires matched scope and evidence', () => {
  const b=mount().boxes[6];
  assert.match(b.result,/支持提交人工复审/);
  assert.match(b.click(1),/证据不足/);
  assert.match(b.click(2),/证据不足/);
  assert.match(b.click(3),/不支持/);
  b.click(0);
  assert.match(b.type('report',''),/证据不足/);
});

test('D00-11 handles old and conflicting receipts, omissions and legitimate nulls', () => {
  const b=mount().boxes[7];
  assert.match(b.click(1),/评分 1 \/ 4 · 合法空 1 · 失败 1.*漏产 D.*忽略旧登记 1.*R2.*部分批次/s);
  assert.match(b.click(2),/登记冲突/);
  assert.match(b.type('log','A,2025-01-06T21:05Z,评分,0,R2\nA,2025-01-06T21:00Z,评分,1,R1\nA,2025-01-06T16:00-05:00,评分,3,R3'),/登记冲突/);
  b.click(0);
  assert.match(b.type('until','2025-01-06T21:00Z'),/晚于登记/);
});
