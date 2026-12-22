"""Read-only account projections. No quote service, release, scheduler or actual experiment."""
import json
from pathlib import Path
import sqlite3
import subprocess
import unittest

import test_acceptance_context as c
import test_acceptance_mixed as m
import test_performance_experiments as fx
from domains.control import contracts
from domains.control.contracts import digest
from domains.performance import experiments as exp
from domains.portal import account, evidence


def dates(row):
    return json.loads(json.dumps(row).replace("2026-01-", "2025-01-"))


def experiment(s, *, wrong_basis=False, **changes):
    contexts = {}
    for name, day in zip(("catalog","benchmark","baseline","comparison","challenge"), (1,3,5,6,9)):
        contexts[name] = dict(dates(fx.ctx(day)), strategy_id="L",
                              **{k:s[k] for k in ("account_id","config_id","mode","currency")})
    entries = dates([fx.entry()])
    plan = dates(fx.plan())
    plan["basis"]["config_id"] = s["config_id"]
    cases = dates(fx.cases())
    catalog = exp.candidate_catalog(contexts["catalog"], entries)
    bench = exp.freeze_benchmark(contexts["benchmark"], catalog, "e1", plan, cases)
    left, right = (dates(fx.run(bench, side)) for side in ("baseline","candidate"))
    if wrong_basis:
        right["basis"]["universe_ref"] = "different"
    baseline = exp.score_baseline(contexts["baseline"], bench, left)
    comp = exp.compare_methods(contexts["comparison"], baseline, right)
    val = dict(dates(fx.evidence(comp)), **changes)
    checks = fx.pins(comparison=comp, validation=val)
    challenge = exp.assess_challenger(contexts["challenge"], comp, val, trusted=checks)
    archive = dict(account_run_id=s["run_id"], account_window=evidence.task_binding(s),
                   contexts=contexts, entries=entries, entry_id="e1",
                   plan=plan, cases=cases, baseline=left, candidate=right)
    return archive, val, dict(checks, archive=digest(archive), challenge=digest(challenge))


def task(db, s, key, failed=False):
    at = m.later(5)
    manifest = dict(schema_version="1.0.0", run_id=key, task_id="inspect-"+key, component="04",
                    scope=s["scope"], code_version="v1", as_of=at, source_ref="fixture:task",
                    sample_window=[s["started_at"],s["valuation_at_utc"]], command=["hidden-command"],
                    config=dict(version=s["config_id"],digest=s["config_sha256"]),
                    ledger=dict(ledger_id=s["ledger_id"],event_upper_seq=s["event_upper_seq"],
                                digest=s["ledger_snapshot_sha256"]), feedback_ids=[], evidence_ref="test",
                    inputs={"account.window":evidence.task_binding(s)}, environment={"local":"not-for-export"},
                    artifacts={} if failed else {"test":digest("result")}, exit_code=int(failed))
    if failed:
        manifest["failure"] = "private traceback"
    return contracts.handle(db, "record_run", manifest, now=at)


def inputs(db, logs, **options):
    args, s, _, _ = c.setup(db)
    src, val, pins = experiment(s, **options)
    contracts.install(logs)
    tasks = [task(logs,s,"done"), task(logs,s,"failure",True)]
    logs.execute("PRAGMA query_only=ON")
    args["trusted"].update(experiments={"ex":pins}, task_runs={r["manifest"]["run_id"]:digest(r) for r in tasks})
    args["review_host"] = dict(read_experiment={"ex":src}.get, read_validation={"ex":val}.get,
        read_task_run=lambda key: contracts.handle(logs,"get_run",{"run_id":key},now=args["now"]))
    return args, s, src, val, tasks


def conn():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    return db


class Projections(unittest.TestCase):
    def setUp(self):
        self.db, self.log = conn(), conn()
        self.addCleanup(self.db.close)
        self.addCleanup(self.log.close)
        self.args, self.s, self.src, self.val, self.tasks = inputs(self.db,self.log)
        self.pins = self.args["trusted"]
        self.host = self.args["review_host"]

    def attached(self):
        return evidence.evidence_pages(self.s, self.args["current"], self.pins, self.host)

    def test_shared_batch_once_with_unchanged_account(self):
        before = self.db.total_changes,self.log.total_changes
        snap, review = m.review(self.db,self.args)
        self.assertEqual(before,(self.db.total_changes,self.log.total_changes))
        self.assertFalse(review["execution_eligible"])
        self.assertEqual(review["business"],"unverified")
        pages = m.acct.query(snap).export()["pages"]
        self.assertEqual(len(pages),15)
        self.assertFalse([k for k,v in pages.items() if v["status"]=="gap"])
        for key in self.s["pages"]:
            self.assertEqual(self.s["pages"][key],snap["pages"][key])
        scores = pages["factors"]["items"]
        self.assertEqual([(x["instrument_id"],x["score"]) for x in scores],[("sec1","1.000000"),("sec2","3.000000")])
        data, = pages["data"]["items"]
        self.assertEqual(data["used_by"],"L、S")
        self.assertEqual(data["coverage"],"2/2 有评分，排除 0，缺评分 0")
        self.assertEqual({x["score_sha256"] for x in scores},{data["score_sha256"]})
        self.assertEqual(pages["data"]["gaps"],["DATA_RELEASE_UNVERIFIED"])
        self.assertEqual(pages["factors"]["status"],"partial")
        self.assertIn("未独立复算",m.render(pages["factors"]))

    def test_no_reader_or_backfill_when_unattached(self):
        del self.pins["experiments"],self.pins["task_runs"]
        for k in self.host:
            self.host[k]=self.fail
        snap,_=m.review(self.db,self.args)
        for k in ("quant","evolution","infrastructure"):
            self.assertEqual(m.acct.query(snap).query(k)["status"],"gap")

    def test_no_result_inference_from_accepted_challenge(self):
        pages, gaps = self.attached()
        left, = pages["quant"]
        right, = pages["evolution"]
        self.assertEqual((left["baseline_correct"],left["candidate_correct"],left["correct_delta"]),(1,2,1))
        self.assertEqual(left["disputed_count"],1)
        self.assertEqual(left["comparison_sha256"],right["comparison_sha256"])
        self.assertEqual(right["result"],"retain_for_review")
        self.assertEqual(gaps["evolution"],["ADOPTION_UNVERIFIED"])
        self.assertIn("隔离样例",right["label"])

    def test_failed_or_mismatched_experiment_is_visible(self):
        for kw, expected in [({"wrong_basis":True},"continue_testing"),({"net_bps":-1},"reject"),
                             ({"log_complete":False},"continue_testing")]:
            src,val,pins=experiment(self.s,**kw)
            self.pins["experiments"]["ex"]=pins
            self.host.update(read_experiment={"ex":src}.get, read_validation={"ex":val}.get)
            snap,_=m.review(self.db,self.args)
            page=m.acct.query(snap).query("evolution")
            self.assertEqual(page["items"][0]["result"],expected)
            self.assertTrue(page["items"][0]["reason"])
            if "wrong_basis" in kw:
                self.assertEqual(m.acct.query(snap).query("quant")["status"],"partial")
                self.assertIsNone(snap["pages"]["quant"][0]["correct_delta"])

    def test_rehashed_comparison_without_original_validation(self):
        self.src["candidate"]["outcomes"][1]["observed"]="different"
        self.pins["experiments"]["ex"]["archive"]=digest(self.src)
        with self.assertRaises(ValueError):
            self.attached()

    def test_rehashed_challenge_cannot_replace_reviewer(self):
        self.val["reviewer"]="new"
        self.pins["experiments"]["ex"]["validation"]=digest(self.val)
        with self.assertRaisesRegex(ValueError,"INDEPENDENT_REVIEW_REQUIRED"):
            self.attached()

    def test_stale_or_unreadable_experiment_refused(self):
        self.src["cases"].clear()
        with self.assertRaisesRegex(ValueError,"REVIEW_SOURCE_CHANGED"):
            self.attached()
        del self.host["read_experiment"]
        with self.assertRaisesRegex(ValueError,"REVIEW_READER_REQUIRED"):
            self.attached()

    def test_rebound_other_run(self):
        self.src["account_run_id"]="other"
        self.pins["experiments"]["ex"]["archive"]=digest(self.src)
        with self.assertRaisesRegex(ValueError,"EXPERIMENT_BINDING"):
            self.attached()

    def test_same_run_changed_ledger(self):
        self.src["account_window"]=evidence.task_binding(dict(self.s,event_upper_seq=8))
        self.pins["experiments"]["ex"]["archive"]=digest(self.src)
        with self.assertRaisesRegex(ValueError,"EXPERIMENT_BINDING"):
            self.attached()

    def test_future_decision_and_cross_account(self):
        ctx=self.src["contexts"]["challenge"]
        for field,value,reason in [("account_id","B","EXPERIMENT_SCOPE"),("as_of","2028-01-01T00:00:00Z","EXPERIMENT_CLOCK")]:
            old=ctx[field]
            ctx[field]=value
            self.pins["experiments"]["ex"]["archive"]=digest(self.src)
            with self.assertRaisesRegex(ValueError,reason):
                self.attached()
            ctx[field]=old

    def test_separate_pinned_results(self):
        self.pins["experiments"]["ex"]["challenge"]=digest("other")
        with self.assertRaisesRegex(ValueError,"CHALLENGE_CONFLICT"):
            self.attached()

    def test_failed_task_still_visible_without_configuration_or_paths(self):
        rows=self.attached()[0]["infrastructure"]
        self.assertEqual([x["status"] for x in rows],["recorded","failed"])
        self.assertEqual([x["artifact_count"] for x in rows],[1,0])
        for s in ("hidden-command","not-for-export","private traceback"):
            self.assertNotIn(s,json.dumps(rows))

    def test_recopied_task_on_other_account_ledger_config_or_window(self):
        row=self.tasks[0]
        for field in ("ledger_id","event_upper_seq","account_id","config_sha256","run_id","scope"):
            foreign=dict(self.s,**{field:"other"})
            with self.assertRaisesRegex(ValueError,"TASK_SCOPE"):
                evidence._task("done",digest(row),self.host,foreign)

    def test_task_failure_cannot_be_hidden(self):
        row=self.tasks[1]
        row["status"]="recorded"
        self.host["read_task_run"]={"failure":row}.get
        with self.assertRaisesRegex(ValueError,"TASK_STATUS"):
            evidence._task("failure",digest(row),self.host,self.s)

    def test_future_task(self):
        row=self.tasks[0]
        row["recorded_at"]=m.later(8)
        self.host["read_task_run"]={"done":row}.get
        with self.assertRaisesRegex(ValueError,"TASK_CLOCK"):
            evidence._task("done",digest(row),self.host,self.s)

    def test_replay_refuses_tampering_on_all_five_pages(self):
        for k in ("factors","data","quant","evolution","infrastructure"):
            snap=account.build_snapshot(self.db,**self.args,published_at=m.later(7))
            snap["pages"][k][0]["source_sha256"]=digest("forged")
            with self.subTest(page=k), self.assertRaisesRegex(ValueError,"ACCOUNT_DISPLAY_CONFLICT"):
                account.verify_snapshot(self.db,**self.args,snapshot=snap,expected_sha256=digest(snap))

    def test_wrong_manifest_or_weight_reference_rejected(self):
        item=self.args["current"]["sources"]["L"]["proposal"]["inputs"]["plan"]["factors"][0]
        item["sha256"]=digest("another")
        with self.assertRaisesRegex(ValueError,"ADOPTED_SCORE"):
            self.attached()

    def test_withdrawal_before_decision_or_later_on_record(self):
        raw=self.args["current"]["batches"]["b1"]
        raw["withdrawn_at"]=self.s["started_at"]
        with self.assertRaisesRegex(ValueError,"SCORE_WITHDRAWN_OR_EXPIRED"):
            self.attached()
        raw["withdrawn_at"]=m.later(1)
        pages,_=self.attached()
        for k in ("factors","data"):
            self.assertEqual(pages[k][0]["missing_reason"],"SCORE_LATER_WITHDRAWN")
        raw["withdrawn_at"]=m.later(8)
        self.assertNotIn("withdrawn_at",self.attached()[0]["factors"][0])

    def test_inconsistent_coverage_and_rehashed_definition(self):
        batch=self.args["current"]["batches"]["b1"]["manifest"]["batch"]
        spec=batch["definition"]
        spec["expression"]="always 100"
        spec["sha256"]=digest({k:v for k,v in spec.items() if k!="sha256"})
        with self.assertRaisesRegex(ValueError,"DEFINITION_CONFLICT"):
            evidence._definition(spec,[])
        for key,value in (("known",3),("valid",1),("eligible",True),("unknown",1)):
            with self.assertRaises(ValueError):
                evidence._coverage(dict(batch,coverage=dict(batch["coverage"],**{key:value})))

    def test_catalog_time_and_digest_required_before_any_access(self):
        for t,h in ((m.later(8),evidence.releases.FACTOR_INDEX),(m.later(1),digest("not index"))):
            with self.assertRaisesRegex(ValueError,"CATALOG_SCOPE"):
                evidence._reference(dict(checked_at=t,sha256=h),self.s)


    def test_ui_exact_filter_refresh_and_export(self):
        s,_=m.review(self.db,self.args)
        views=m.acct.query(s).export()["pages"]
        web=Path(__file__).resolve().parents[1]/"apps/web"
        script="const views="+json.dumps(views)+";\n"+r"""
const assert=require("node:assert/strict"), nodes=new Map(), queries=[];
const location={hash:'',search:'',pathname:'/apps/web/'}, history={replaceState(a,b,url){location.search=url.split('#')[0];}};
function find(k){
 if(!nodes.has(k))nodes.set(k,{isConnected:true,innerHTML:'',textContent:'',lastChild:{},
   addEventListener(){},insertAdjacentHTML(){},replaceChildren(){this.innerHTML='';},
   elements:{field:{value:''},record_id:{value:''}},reset(){}});
 return nodes.get(k);
}
let downloads=0;
const document={querySelector:find,addEventListener(){},createElement(){return {click(){downloads++}}}};
const window={scrollTo(){},addEventListener(){}}, localStorage={getItem(){return "[]";}};
async function fetch(url) {
 const q=new URL(url,'http://127.0.0.1').searchParams;
 const view=structuredClone(views[q.get('page')]);
 queries.push(q);
 if(q.has('filters')){
  assert.equal(q.get('snapshot_sha256'),view.snapshot_sha256);
  assert(!q.has('record_id'));
  const [[field,value]]=Object.entries(JSON.parse(q.get('filters')));
  view.items=view.items.filter(row=>row[field]===value);
 }
 return {ok:true,json:async()=>view};
}
"""+"\n".join((web/f).read_text() for f in ("workspace.js","app.js"))+r"""
(async()=>{
 const tick=()=>new Promise(resolve=>setImmediate(resolve));
 location.search='?run_id=run1&account_id=account1';
 for(const [page,field] of Object.entries({factors:'factor_id',quant:'experiment_id',data:'snapshot_id',
                  evolution:'origin_strategy_id',infrastructure:'task_id'})){
  location.hash='#'+page;render();await tick();
  assert(find('#content').innerHTML.includes('value="'+field+'"'));
  const filter=find('#run-filter'), ev={preventDefault(){}};
  const value=views[page].items[0][field];
  filter.elements.field.value=field;
  filter.elements.record_id.value=value;
  filter.onsubmit(ev);await tick();
  assert.deepEqual(JSON.parse(queries.at(-1).get('filters')),{[field]:value});
  assert(!location.search.includes('filters'));
  filter.onsubmit({...ev,submitter:{value:'export'}});await tick();
  assert.equal(queries.at(-1).get('export'),'1');
  assert.deepEqual(JSON.parse(queries.at(-1).get('filters')),{[field]:value});
  filter.elements.record_id.value='';
  filter.onsubmit(ev);await tick();
  assert(!queries.at(-1).has('filters')&&!queries.at(-1).has('export'));
  assert.equal(find('#run-message').textContent,'');
 }
 assert.equal(downloads,5);
})().catch(err=>{console.error(err);process.exitCode=1});
"""
        run=subprocess.run(["node","-"],input=script,text=True,capture_output=True,timeout=12)
        self.assertEqual(run.returncode,0,run.stderr)


class Endpoints(unittest.TestCase):
    setUp=m.acct.AccountRoutes.setUp
    boot=m.acct.AccountRoutes.boot
    path=m.acct.AccountRoutes.path

    def test_previously_checked_views_survive_closed_stores(self):
        db,logs=conn(),conn()
        try:
            a,_,_,_,_=inputs(db,logs)
            s,review=m.review(db,a)
        finally:
            db.close()
            logs.close()
        self.pin,self.query=m.acct.register(self.state,s,review,a["now"])
        captured=[]
        def check(request):
            def get(**kw):
                code,payload=request(self.path(snapshot_sha256=self.pin,**kw))
                self.assertEqual(code,200,payload)
                return json.loads(payload)
            full=get(export=1)["pages"]
            for k,field in [("factors","factor_id"),("data","snapshot_id"),("quant","experiment_id"),
                            ("evolution","origin_strategy_id"),("infrastructure","task_id")]:
                original=full[k]
                self.assertEqual(get(page=k),original)
                hit=original["items"][0]
                filtered=dict(page=k,filters=json.dumps({field:hit[field]}))
                self.assertEqual(get(**filtered),get(**filtered,export=1))
                self.assertEqual(get(page=k,record_id=hit["record_id"],export=1)["items"],[hit])
                captured.append(original)
                self.assertEqual(request(self.path(page=k,account_id="wrong"))[0],403)
                self.assertEqual(request(self.path(page=k,snapshot_sha256=digest("foreign")))[0],409)
        self.boot(check)
        self.assertEqual(len(captured),5)
        for original in captured:
            self.assertIn(original["items"][0]["label"],m.render(original))


def source_packet(src):
    """Synthetic materials for the external-record branch, never a release."""
    from test_performance_integration import experiment_case, register_experiment
    from domains.data_support.snapshots import build_snapshot, digest as batch_digest
    from base64 import b64encode
    r=experiment_case()
    r.update(catalog_ctx=src["contexts"]["catalog"],benchmark_ctx=src["contexts"]["benchmark"],
             entries=src["entries"],entry_id=src["entry_id"],cases=src["cases"],plan=src["plan"])
    r["grants"]["allowed"].update(valid_from="2022-01-01T00:00:00Z",valid_until="2099-12-31T00:00:00Z")
    item=r["deliveries"]["sample-1"]
    plan=item["plan"]
    plan["versions"]["config"]=src["plan"]["basis"]["config_id"]
    plan["as_of"]=plan["as_of"].replace("2025-","2023-")
    item["licenses"]["fixture"].update(valid_from="2022-01-01T00:00:00Z",valid_until="2099-12-31T00:00:00Z")
    rows=json.loads(item["packet"].replace("2025-","2023-"))["records"]
    plan["records_digest"]=batch_digest(rows)
    item["packet"]=build_snapshot(rows,plan=plan,sources=item["sources"],licenses=item["licenses"],now=src["contexts"]["benchmark"]["as_of"])
    for case in src["cases"]:
        r["originals"]["cases"][case["case_id"]]["content"]=str(case).encode()
    register_experiment(r)
    proof=dict(account_window=src["account_window"],experiment_id=src["plan"]["experiment_id"],
               originals=r["originals"],grants=r["grants"],deliveries=r["deliveries"])
    for group in proof["originals"].values():
        for d in group.values():d["content"]=b64encode(d["content"]).decode()
    item["sources"]={k:b64encode(v).decode() for k,v in item["sources"].items()}
    return proof,r["trusted"]


class SourceBoundary(unittest.TestCase):
    attached=Projections.attached
    def setUp(self):
        Projections.setUp(self)
        self.src,self.val,pins=experiment(self.s,evidence_type="real")
        self.proof,controls=source_packet(self.src)
        self.pins["experiments"]["ex"]=dict(pins,input_proof=digest(self.proof),input_controls=controls)
        self.host.update(read_experiment={"ex":self.src}.get, read_validation={"ex":self.val}.get,
                         read_experiment_proof={"ex":self.proof}.get,reviewed_at=self.args["now"])

    def test_checked_external_path(self):
        before=digest(self.proof)
        pages,gaps=self.attached()
        self.assertEqual(pages["quant"][0]["evidence_kind"],"外部复核记录")
        self.assertEqual(gaps["evolution"],["ADOPTION_UNVERIFIED"])
        self.assertEqual(before,digest(self.proof))
        self.assertNotIn("originals",json.dumps(pages))

    def test_no_receipts(self):
        for k in ("input_controls","input_proof"):del self.pins["experiments"]["ex"][k]
        with self.assertRaisesRegex(ValueError,"EXPERIMENT_INPUT_PROOF_REQUIRED"):
            self.attached()

    def test_altered_answer(self):
        self.src["cases"][0]["expected"]=999
        self.pins["experiments"]["ex"]["archive"]=digest(self.src)
        with self.assertRaisesRegex(ValueError,"REFERENCE_ANSWERS_UNVERIFIED_OR_REVISED"):
            self.attached()

    def test_altered_original(self):
        self.proof["originals"]["methods"]["e1"]["content"]="QWJj"
        self.pins["experiments"]["ex"]["input_proof"]=digest(self.proof)
        with self.assertRaisesRegex(ValueError,"METHOD_ORIGINS_UNVERIFIED_OR_REVISED"):
            self.attached()

    def test_expired(self):
        self.host["reviewed_at"]="2099-12-31T00:00:00Z"
        with self.assertRaisesRegex(ValueError,"license_expired"):
            self.attached()

    def test_different_account_window(self):
        self.proof["account_window"]=digest("unrelated")
        self.pins["experiments"]["ex"]["input_proof"]=digest(self.proof)
        with self.assertRaisesRegex(ValueError,"EXPERIMENT_PROOF_BINDING"):
            self.attached()

    def test_bad_packet_is_not_ignored(self):
        self.proof["deliveries"]["sample-1"]["sources"]["raw-1"]="YmFk"
        self.pins["experiments"]["ex"]["input_proof"]=digest(self.proof)
        with self.assertRaisesRegex(ValueError,"unreproducible:changed"):
            self.attached()

    def test_receipt_substitution(self):
        self.proof["originals"]["cases"]["bad"]["content"]="YmFk"
        with self.assertRaisesRegex(ValueError,"REVIEW_SOURCE_CHANGED"):
            self.attached()

    def test_review_before_publication(self):
        self.host["reviewed_at"]=self.src["contexts"]["catalog"]["as_of"]
        with self.assertRaisesRegex(ValueError,"EXPERIMENT_REVIEW_CLOCK"):
            self.attached()

    def test_export_does_not_contain_documents(self):
        snap, review=m.review(self.db,self.args)
        export=m.acct.query(snap).export()
        self.assertEqual(export["pages"]["quant"]["items"][0]["evidence_kind"],"外部复核记录")
        self.assertEqual(review["business"],"unverified")
        raw=json.dumps(export)
        for content in ("input_proof","input_controls","originals","experiment_grants","raw-1",
                        self.proof["originals"]["methods"]["e1"]["content"]):
            self.assertNotIn(content,raw)

    def test_reopen_checks_current_license(self):
        self.attached()
        self.host["reviewed_at"]="2100-01-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError,"license_expired"):
            self.attached()


class ArchivedReview(unittest.TestCase):
    def setUp(self):
        import test_acceptance_host as archive
        archive.boot.IsolatedBoot.setUp(self)
        self.archive = archive
        self.refs, records, trusted = archive.bundle(self.state,attach=False)
        with archive.closing(conn()) as db:
            args, binding, _, _ = c.setup(db)
        src, validation, pins = experiment(binding,evidence_type="real")
        proof, controls = source_packet(src)
        self.assertEqual(archive.put(self.state,src),pins["archive"])
        self.assertEqual(archive.put(self.state,validation),pins["validation"])
        self.location = archive.put(self.state,proof)
        trusted["experiments"]={"ex":dict(pins,input_controls=controls,input_proof=self.location)}
        records["inputs_sha256"]=self.refs[account.SOURCE]=archive.put(self.state,trusted)
        self.refs[archive.host.RECORDS]=archive.put(self.state,records)

    def test_reopen_and_recheck(self):
        archive=self.archive
        row=archive.host.build_candidate(self.state,self.refs)
        self.assertEqual(row["pages"]["quant"][0]["evidence_kind"],"外部复核记录")
        pin=archive.put(self.state,row)
        prior=archive.boot.snapshot(self.state)
        review=archive.host.verify_candidate(self.state,self.refs,pin)
        self.assertFalse(review["execution_eligible"])
        self.assertEqual(review["business"],"unverified")
        self.assertEqual(archive.boot.snapshot(self.state),prior)
        archive.path(self.state,self.location).unlink()
        with self.assertRaises(archive.routes.WorkspaceError):
            archive.host.verify_candidate(self.state,self.refs,pin)
