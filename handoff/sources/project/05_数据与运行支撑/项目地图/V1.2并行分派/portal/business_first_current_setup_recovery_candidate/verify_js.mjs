import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const [sample, page, base, query] = process.argv.slice(2);
const javascript = readFileSync(sample, 'utf8');
const html = readFileSync(page, 'utf8');
const formHtml = html.match(/<form class="close-query"[^>]+>/)[0];
const sectionHtml = html.match(/<section id="current-managed-close"[^>]+>/)[0];
function node() {
  return {
    dataset: {}, hidden: false, children: [], textContent: '',
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = items; },
  };
}
const nodes = Object.fromEntries(['close-status','close-result','current-close-observation','current-managed-close','current-managed-close-state'].map(id => [id,node()]));
nodes['current-managed-close'].hidden = /\shidden(?:\s|>)/.test(sectionHtml);
const originallyHidden = nodes['current-managed-close'].hidden;
const elements = new Map(['strategy','period','date','reported_at','managed_run','managed_strategy'].map(key => [key, {value: key === 'strategy' ? 'combined' : ''}]));
const form = {
  dataset: { observationApi: '/api/research-close-observation', liveView: formHtml.match(/data-live-view="([^"]+)"/)?.[1] },
  elements: {namedItem(key) { return elements.get(key); }},
  action: '/api/research-close', addEventListener() {},
};
const requests = [];
let lastResolve = Promise.resolve();
vm.runInNewContext(javascript, {
  document: {querySelector: () => form, getElementById: key => nodes[key], createElement: () => node()},
  window: {addEventListener() {}},
  location: {hash: query || ''},
  URLSearchParams,
  AbortController,
  fetch: (...args) => {
    requests.push(args[0]);
    const response = fetch(new URL(args[0], base), args[1]);
    lastResolve = response.then(() => {});
    return response;
  },
});
await lastResolve;
for (let attempt = 0; attempt < 20; attempt++) {
  await new Promise(resolve => setTimeout(resolve, 10));
  await lastResolve;
}
if (!query && requests.length) assert.ok(requests[0].includes('view=current'));
const flatten = n => typeof n === 'string' ? n : [n.textContent, ...n.children.map(flatten)].join(' ');
const links = n => typeof n === "string" ? [] : [n.href, ...n.children.flatMap(links)].filter(Boolean);
console.log(JSON.stringify({originallyHidden, hidden: nodes['current-managed-close'].hidden, requests,
  status: nodes['close-status'].textContent, links: links(nodes['current-managed-close-state']), market: flatten(nodes['current-managed-close-state'])}));
