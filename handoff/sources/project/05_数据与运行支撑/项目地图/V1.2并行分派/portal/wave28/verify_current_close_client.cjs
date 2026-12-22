// Exercise the delivered close form script with real loopback fetches and a small DOM harness.
"use strict";
const assert = require("node:assert/strict");
const vm = require("node:vm");
const { setTimeout: wait } = require("node:timers/promises");

const [base, older, received, checked] = process.argv.slice(2);
const api = "/api/research-close";
const observation = "/api/research-close-observation";

class Element {
  children = [];
  textContent = "";
  dataset = {};
  append(...children) { this.children.push(...children); }
  replaceChildren() { this.children = []; }
  addEventListener() {}
  text() { return this.textContent + this.children.map(child => child instanceof Element ? child.text() : child).join(" "); }
}

async function check(source, date, at, period, expectedCalls, expectedText, rejectedText = []) {
  const status = new Element(), result = new Element(), summary = new Element(), form = new Element();
  const inputs = new Map([["strategy", { value: "combined" }], ...["period", "date", "reported_at", "managed_run"]
    .map(name => [name, {}])]);
  form.elements = { namedItem: name => inputs.get(name) };
  form.action = api;
  form.dataset = { currentSession: "2026-12-07", observationApi: observation };
  const calls = [];
  const ids = { "close-status": status, "close-result": result, "current-close-observation": summary };
  const query = new URLSearchParams({ period, date, reported_at: at });
  vm.runInNewContext(source, {
    document: { querySelector: () => form, getElementById: id => ids[id], createElement: () => new Element() },
    location: { hash: "#close-reports?" + query }, window: { addEventListener() {} },
    URLSearchParams, AbortController,
    fetch: async (path, options) => {
      calls.push(path.split("?")[0]);
      return fetch(base + path, options);
    },
  });
  for (let i = 0; i < 150 && (!status.dataset.phase || status.dataset.phase === "loading"); ++i) await wait(20);
  assert.equal(summary.hidden, true);
  assert.deepEqual(calls, expectedCalls);
  const body = status.text() + " " + result.text();
  expectedText.forEach(text => assert(body.includes(text), body));
  rejectedText.forEach(text => assert(!body.includes(text), body));
  return { date, at, period, calls, phase: status.dataset.phase, body };
}

(async () => {
  const source = await (await fetch(base + "/apps/web/research-close.js")).text();
  const results = [
    await check(source, "2026-12-07", older, "day", [api, observation],
      ["该时点尚无已接收的行情回执"], ["无已批准运行", "本机已接收 4"]),
    await check(source, "2026-12-07", received, "day", [api, observation],
      ["本机已接收 4 条日线，本交易日 2 条", "运行与报告状态待核查"], ["无已批准运行", "无可发布报告"]),
    await check(source, "2026-12-07", checked, "day", [api, observation],
      ["无已批准运行", "无可发布报告", "无可送达的现行报表", "此 Portal 查询未启用"], ["期末净值"]),
    await check(source, "2021-06-08", "2026-12-07T16:07:28.595070Z", "day", [api],
      ["期末净值"], ["无已批准运行", "本交易日 2 条"]),
    await check(source, "2026-12-07", checked, "week", [api],
      ["所选日期超出已登记的日终报表范围"], ["无已批准运行", "本交易日 2 条"]),
  ];
  process.stdout.write(JSON.stringify(results, null, 2));
})().catch(error => { console.error(error); process.exitCode = 1; });
