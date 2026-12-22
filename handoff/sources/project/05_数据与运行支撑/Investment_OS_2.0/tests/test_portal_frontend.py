"""Run shipped JS handlers offline in Node, with Python workspace responses."""
import json
from pathlib import Path
import subprocess
import unittest

from domains.control.contracts import digest
from domains.historical_performance import page
from domains.portal.workspace import PAGES, Workspace
from test_portal_workspace import original, VERIFIED, LATER

WEB = Path(__file__).resolve().parents[1] / "apps/web"


class PortalClient(unittest.TestCase):
    def test_all_shells_and_dev_only_refresh(self):
        index = (WEB / "index.html").read_text()
        self.assertNotIn("live-reload.js", index)
        self.assertEqual(tuple(k for k, _, _ in page.NAV), PAGES)
        for name in PAGES:
            shell = page.shell(index, section=name)
            self.assertEqual(shell.count('aria-current="page"'), 1)
            self.assertNotIn("live-reload", shell)
            self.assertIn('href="/apps/web/#' + name + '"', shell)
        for script in WEB.glob("*.js"):
            subprocess.run(["node", "--check", script], check=True, timeout=10)

    def test_navigation_statuses_filters_refresh_and_export(self):
        row = original()
        row["pages"]["overview"][0]["label"] = '<img src="x">'
        bound = Workspace(row, expected_sha256=digest(row), run_id="RUN-01",
                          account_id="acct-1", permissions=["read", "export"],
                          last_verified_at=VERIFIED, now=LATER)
        views = {k: bound.query(k) for k in PAGES}
        source = "\n".join((WEB / f).read_text() for f in ("workspace.js", "app.js"))
        code = r"""
const assert = require('node:assert/strict');
const nodes = new Map();
function find(key) {
  if (!nodes.has(key)) nodes.set(key,{isConnected:true,innerHTML:'',textContent:'',
    lastChild:{},addEventListener(){},insertAdjacentHTML(){},replaceChildren(){this.innerHTML='';},
    elements:{record_id:{value:''}},reset(){}});
  return nodes.get(key);
}
const document={querySelector:find,addEventListener(){},createElement(){return {click(){downloads++;}}}};
let downloads=0, calls=0;
const location={hash:'',search:'',pathname:'/apps/web/'};
const history={replaceState(a,b,value){location.search=value.split('#')[0];}};
const window={scrollTo(){},addEventListener(){}};
const next=()=>new Promise(done=>setImmediate(done));
let responseCode=200;
async function fetch(path,options) {
  calls++;
  assert.equal(options.cache,'no-store');
  const q=new URL(path,'http://127.0.0.1').searchParams;
  const result=views[q.get('page')];
  if (q.has('export') || q.has('record_id')) assert.equal(q.get('snapshot_sha256'),result.snapshot_sha256);
  return {ok:responseCode===200,status:responseCode,json:async()=>structuredClone(result)};
}
""" + "const views=" + json.dumps(views) + ";\n" + source + r"""
(async()=>{
  assert.equal(calls,0);
  assert.deepEqual(modules.map(m=>m[0]),Object.keys(views));
  const content=find('#run-result');
  const filter=find('#run-filter');
  const note=find('#run-message');
  const event={preventDefault(){},submitter:{value:'export'}};
  location.search='?run_id=RUN-01&account_id=acct-1';
  for (const key of Object.keys(views)) {
    location.hash='#'+key;
    render();await next();
    assert.equal(note.textContent,'');
    assert.ok(content.innerHTML.includes('RUN-01'));
    assert.ok(!content.innerHTML.includes('<img'));
    assert.ok(location.search.includes(views[key].snapshot_sha256));
    assert.ok(content.innerHTML.includes(runStatuses[views[key].status]));
    const original=views[key].status;
    for (const state of Object.keys(runStatuses)) {
      views[key].status=state;
      render();await next();
      assert.ok(content.innerHTML.includes(runStatuses[state]));
    }
    views[key].status=original;
    filter.elements.record_id.value='detail';
    filter.onsubmit({preventDefault(){}});await next();
    const prior=downloads;
    filter.onsubmit(event);await next();
    assert.equal(downloads,prior+1);
    views[key].binding.event_upper_seq++;
    filter.onsubmit(event);await next();
    assert.equal(downloads,prior+1);
    assert.equal(note.textContent,runErrors[409]);
    views[key].binding.event_upper_seq--;
    for (responseCode of [400,403,404,409,503]) {
      render();await next();
      assert.equal(note.textContent,runErrors[responseCode]+' 最后核验 '+views[key].last_verified_at);
      assert.equal(content.innerHTML,'');
      assert.equal(filter.hidden,true);
    }
    responseCode=200;
  }
  location.search+='&run_id=OTHER';
  render();await next();
  assert.equal(content.textContent,runErrors[400]);
})().catch(error=>{console.error(error);process.exitCode=1;});
"""
        run = subprocess.run(["node", "-"], input=code, text=True, capture_output=True, timeout=12)
        self.assertEqual(run.returncode, 0, run.stderr[-1100:])

    def test_readiness_matches_requested_strategy_and_time(self):
        data = {k: dict(mode="current_paper_readiness", strategy=k, status="no_approved_run",
                        first_decision_status="draft_missing" if k == "value" else "missing_effective_usd",
                        funding=None, approved_run_count=0, cash_only_approval_count=0,
                        opening_execution_approval_count=0, runs=[], checked_at="2026-01-01T00:00:00Z",
                        planning_window=dict(status="calendar_preview_only"))
                for k in ("value", "short_term", "combined")}
        code = "const data=" + json.dumps(data) + ";\n"
        code += "const choices={mode:'current_paper',status:'no_approved_run',choices:[]};\n"
        app = (WEB / "app.js").read_text()
        code += app[app.index("const escapeHTML"):app.index("function render()")]
        code += (WEB / "workspace.js").read_text() + r"""
const assert = require('node:assert/strict');
const location = {search:'', hash:'#execution'};
let calls=[], request, panel;
const document={querySelector(){return panel;}};
const fresh=scope=>({dataset:{strategy:scope},isConnected:true,innerHTML:'',textContent:''});
function query(path, options) {
  assert.equal(options.cache,'no-store');
  calls.push(path);
  const u=new URL(path,'http://localhost');
  if(u.pathname==='/api/workspace-snapshot'){
    assert.equal(u.search,'?mode=current_paper');
    return {ok:true,json:async()=>choices};
  }
  const scope=u.searchParams.get('strategy');
  return {ok:true,json:async()=>structuredClone(data[scope])};
}
async function fetch(path, options){return request ? request(path,options) : query(path,options);}
(async()=>{
  const checked=[];
  for(const key of ['overview','execution']){
    for(const scope of Object.keys(data)){
      location.search='?workspace=paper&strategy='+scope;
      const view=workspacePage(key);
      assert.ok(view.includes('id="current-paper-readiness" data-strategy="'+scope+'"'));
      assert.equal(view.split('aria-current="page"').length,2);
      for(const other of Object.keys(data)) assert.ok(view.includes('?workspace=paper&amp;strategy='+other+'#'+key));
      panel=fresh(scope);
      await loadCurrentPaper(panel);
      assert.equal(calls.at(-1),'/api/user-config/paper-readiness?strategy='+scope);
      assert.ok(panel.innerHTML.includes('user-config?strategy='+scope+'"'));
      assert.ok(panel.innerHTML.includes(scope==='value'?'首场资金草案未保存':'缺少生效美元配置'));
      assert.ok(panel.innerHTML.includes('尚未排场'));
      assert.ok(panel.innerHTML.includes('当前没有获准场次'));
      checked.push([key,scope]);
    }
    for (const suffix of ['archive','paper&run=demo','paper&date=2026-01-01','paper&decision_at=now',
          'paper&report_id=demo','paper&ledger_id=demo','paper&strategy=bad','paper&strategy=value&strategy=short_term']) {
      location.search='?workspace='+suffix;
      assert.ok(!workspacePage(key).includes('id="current-paper-readiness"'));
    }
  }
  const empty=fresh('combined');
  panel=null;
  location.search='?workspace=paper';
  await loadWorkspace('execution',empty);
  assert.ok(empty.innerHTML.includes('当前没有获批的模拟场次'));
  request=async()=>({ok:true,json:async()=>({...choices,status:'approved_awaiting_first_close'})});
  await loadWorkspace('execution',empty);
  assert.ok(empty.innerHTML.includes('尚无可查看的日终报告'));
  request=async()=>({ok:false,status:503});
  await loadWorkspace('execution',empty);
  assert.ok(empty.innerHTML.includes('暂不可用') && !empty.innerHTML.includes('尚无可查看的日终报告'));
  const binding={run:'a'.repeat(64),date:'2026-03-01',decision_at:'2026-03-01T20:00:00Z',ledger_id:'book',report_id:'report'};
  location.search='?workspace=paper&'+new URLSearchParams(binding);
  const snap={schema:'portal.workspace.v1',mode:'current_paper',status:'available',
    run_id:binding.run,ledger_id:'book',report_id:'report',selection:binding,
    detail_path:'/apps/web/research-history#close-reports?period=day'};
  request=async()=>({ok:true,json:async()=>snap});
  assert.deepEqual(await getWorkspace(),snap);
  for(const key of Object.keys(binding)){
    request=async()=>({ok:true,json:async()=>({...snap,selection:{...binding,[key]:'different'}})});
    await assert.rejects(getWorkspace());
  }
  location.search+='&report_id=second';
  await assert.rejects(getWorkspace());
  for(const [code,message] of [[403,'没有权限'],[503,'无法核验']]){
    request=async()=>({ok:false,status:code});
    const el=fresh('combined');
    await loadCurrentPaper(el);
    assert.ok(el.textContent.includes(message));
  }
  const original=data.combined;
  for(const delta of [{strategy:'value'}, {mode:'demo'}, {status:'unavailable'},
       {approved_run_count:1},{cash_only_approval_count:1},{opening_execution_approval_count:2}]){
    request=async()=>({ok:true,json:async()=>({...original,...delta})});
    const el=fresh('combined');
    await loadCurrentPaper(el);
    assert.ok(el.textContent.includes('无法核验') && !el.innerHTML);
  }
  let finish;
  request=()=>new Promise(resolve=>{finish=resolve;});
  const el=fresh('value');
  const pending=loadCurrentPaper(el);
  el.dataset.strategy='combined';
  request=null;
  await loadCurrentPaper(el);
  const active=el.innerHTML;
  assert.ok(active.includes('user-config?strategy=combined'));
  finish({ok:true,json:async()=>data.value});
  await pending;
  assert.equal(el.innerHTML,active);
  console.log(JSON.stringify({checked,calls}));
})().catch(error=>{console.error(error);process.exitCode=1});
"""
        run = subprocess.run(["node", "-"], input=code, text=True, capture_output=True, timeout=12)
        self.assertEqual(run.returncode, 0, run.stderr[-1100:])
        self.assertEqual(len(json.loads(run.stdout)["checked"]), 6)
