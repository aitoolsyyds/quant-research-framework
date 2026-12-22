"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const [file, origin, checkedAt, want] = process.argv.slice(2);
const client = fs.readFileSync(file, "utf8");

class Element {
  constructor() {
    this.textContent = "";
    this.children = [];
    this.dataset = {};
  }
  addEventListener() {}
  replaceChildren() { this.children = []; this.textContent = ""; }
  append(...children) { this.children.push(...children); }
  text() {
    return this.textContent + this.children.map((child) => typeof child === "string" ? child : child.text()).join("");
  }
}

async function render(hash, until) {
  const controls = new Map();
  const ids = new Map();
  const requests = [];
  const form = new Element();
  form.dataset.observationApi = "/api/research-close-observation";
  form.dataset.currentSession = "2026-12-07";
  form.action = "/api/research-close";
  form.elements = { namedItem(name) {
    if (!controls.has(name)) controls.set(name, { value: name === "strategy" ? "mom12m" : "" });
    return controls.get(name);
  }};
  const document = {
    querySelector() { return form; },
    getElementById(id) { if (!ids.has(id)) ids.set(id, new Element()); return ids.get(id); },
    createElement() { return new Element(); }
  };
  vm.runInNewContext(client, {
    document, location: { hash }, window: { addEventListener() {} }, URLSearchParams, AbortController,
    fetch: (target, options) => {
      requests.push(target);
      return fetch(new URL(target, origin), options);
    },
  }, { filename: file });
  for (let attempt = 0; attempt < 100; attempt++) {
    const read = [...ids].map(([k, v]) => [k, v.text()]);
    if (read.some(([, value]) => value.includes(until))) return { requests, text: Object.fromEntries(read) };
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
  assert.fail(`Expected current status not rendered: ${until}`);
}

(async () => {
  const label = want === "awaiting_market_close" ? "该交易日尚未收盘" : "等待 05 登记获准的日终行情";
  const home = await render("", label);
  assert(home.requests.some((path) => path.endsWith("?view=current")));
  assert(home.text["current-managed-close-state"].includes("2026-12-08"));
  if (want === "awaiting_market_close") {
    assert(home.text["current-managed-close-state"].includes("2026-12-07（纽约） 已登记 2 条日终行情"));
  }
  const selected = await render("#close-reports?" + new URLSearchParams({
    period: "day", date: "2026-12-08", reported_at: checkedAt,
  }), label);
  assert(selected.requests.some((path) => path.startsWith("/api/research-close-observation?date=2026-12-08")));
  assert(selected.text["close-status"].includes(label));
  process.stdout.write(JSON.stringify({ home, selected }));
})().catch((error) => { console.error(error); process.exitCode = 1; });
