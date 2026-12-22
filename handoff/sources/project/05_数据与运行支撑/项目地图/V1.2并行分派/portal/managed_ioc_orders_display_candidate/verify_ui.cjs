"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const candidate = fs.readFileSync(process.argv[3], "utf8");
const fixture = name => JSON.parse(fs.readFileSync(path.join(process.argv[2], name + ".json"), "utf8"));

class Node {
  constructor(tag) {
    this.tag = tag;
    this.dataset = {};
    this.children = [];
    this.attrs = {};
    this.textContent = "";
  }
  setAttribute(name, value) { this.attrs[name] = value; }
  addEventListener() {}
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  get text() {
    return this.textContent + this.children.map(child => typeof child === "string" ? child : child.text).join("");
  }
  find(tag) {
    return (this.tag === tag ? [this] : []).concat(this.children.flatMap(child =>
      typeof child === "string" ? [] : child.find(tag)));
  }
}

async function render(report, run = report.managed_close.source_run_id) {
  const form = new Node("form");
  form.action = "/api/research-close";
  form.elements = { namedItem: () => ({value: report.strategy}) };
  const byId = new Map(["close-status", "close-result", "current-close-observation", "current-managed-close",
    "current-managed-close-state"].map(id => [id, new Node("div")]));
  const requested = [];
  const position = new URLSearchParams({period: "day", date: report.date, reported_at: report.reported_at,
    managed_run: run, managed_strategy: report.strategy});
  const env = {
    document: {querySelector: () => form, getElementById: id => byId.get(id), createElement: tag => new Node(tag)},
    location: {hash: "#close-reports?" + position},
    window: {addEventListener: () => {}},
    fetch: async url => {
      requested.push(url);
      return {ok: true, json: async () => report};
    },
    URLSearchParams, AbortController,
  };
  vm.runInNewContext(candidate, env, {filename: "research-close.js"});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(requested.length, 1);
  assert.ok(requested[0].startsWith("/api/research-close?"));
  return {result: byId.get("close-result"), status: byId.get("close-status").text};
}

const cells = table => table.find("tbody")[0].find("tr").map(row => row.find("td").map(cell => cell.text));
const section = (node, titleId) => node.find("section").find(item => item.attrs["aria-labelledby"] === titleId);
const orders = node => section(node, "opening-execution-title")?.find("table")[0];
const closing = node => node.find("section").find(item => item.find("h3").some(title => title.text === "期末现金与持仓"));

(async () => {
  const partial = fixture("partial");
  const {result, status} = await render(partial);
  assert.match(status, /已就绪/);
  const table = orders(result);
  assert.ok(table);
  assert.equal(table.find("th").every(cell => cell.scope === "col"), true);
  assert.deepEqual(cells(table), [["SHARADAR:198508", "买入", "4", "2", "2", "部分成交，撤销余量", "开盘可成交量不足"]]);
  for (const key of ["as_of", "recorded_at"]) {
    assert.ok(result.find("time").some(node => node.dateTime === partial.opening_execution[0][key]));
  }
  const close = partial.closing_portfolio;
  if (close) {
    const holdings = closing(result);
    assert.ok(holdings.text.includes(close.cash + " " + close.currency));
    assert.deepEqual(cells(holdings.find("table")[0])[0].slice(0, 3), ["SHARADAR:198508", "2", "458.57 USD"]);
  }
  for (const [name, cause] of [["zero_capacity", "开盘可成交量不足"], ["price_limit", "开盘价不满足委托限价"]]) {
    const {result} = await render(fixture(name));
    assert.deepEqual(cells(orders(result))[0].slice(2), ["4", "0", "4", "未成交，已撤销", cause]);
    if (close) assert.match(closing(result).text, /该账本截面没有持仓/);
  }
  const legacy = await render(fixture("legacy"));
  assert.ok(legacy.result.text.includes("原 04 报告 ID") && !orders(legacy.result));
  const extra = structuredClone(partial);
  extra.opening_execution[0].opening_orders = fixture("cash_reserve_orders");
  const cash = await render(extra);
  assert.deepEqual(cells(orders(cash.result)), [
    ["SHARADAR:1", "卖出", "5", "1", "4", "部分成交，撤销余量", "开盘可成交量不足"],
    ["SHARADAR:2", "买入", "4", "2", "2", "部分成交，撤销余量", "需保留目标现金"],
  ]);
  const filled = structuredClone(partial);
  Object.assign(filled.opening_execution[0].opening_orders[0], {
    state: "filled", filled_quantity: "4", cancelled_quantity: "0", constraints: [],
  });
  const all = await render(filled);
  assert.deepEqual(cells(orders(all.result))[0].slice(2), ["4", "4", "0", "全部成交", "—"]);
  if (process.argv[4]) {
    const evidence = JSON.parse(fs.readFileSync(process.argv[4], "utf8")).portal_http;
    const denied = await render(evidence.published);
    const panel = section(denied.result, "opening-rejection-title");
    assert.ok(panel);
    assert.match(panel.text, /开盘模拟整笔拒收/);
    assert.match(panel.text, /开盘价不满足委托限价/);
    assert.ok(panel.text.includes(evidence.published.opening_rejection.receipt_sha256));
    assert.equal(orders(denied.result), undefined);
    assert.match(denied.result.text, /报表与原账本版本/);
    const before = await render(evidence.before_publication, evidence.published.managed_close.source_run_id);
    assert.equal(section(before.result, "opening-rejection-title"), undefined);
    assert.match(before.status, /待查/);
  }
  console.log(JSON.stringify({status: "PASS_PORTAL_VISIBLE_CHINESE_IOC_DOM", partial: cells(table)[0],
    retained_legacy_report_evidence: true, both_original_event_times: true,
    checked_same_ledger_closing_portfolio: Boolean(close),
    verified_original_03_rejection: Boolean(process.argv[4]),
    checked_states: ["partial", "zero_capacity", "price_limit", "cash_reserve", "filled", "legacy"]}));
})().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
