"""Artificial 10/14/20 handoffs with the exact frozen control identities."""
from copy import deepcopy
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location("continuation_candidate",HERE/"collector.py")
c=importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)
o=c.obs
L=c.ledger
CTX=c.load()


def row(n,k,state):
    hexid=sha256(k.encode()).hexdigest()
    if k==c.FAILED:
        return dict(identity=n["identity"],state="failed",reason=c.REASON,phase="compute",compute_attempts=1,
                    compute_failures=1,check_attempts=0,calculated=0,pid=None,pgid=None,
                    start_identity=None,receipt=None,result_identity=None)
    return dict(identity=n["identity"],state=state,reason=None,phase="check" if state in ("passed","reused") else "compute",
                compute_attempts=0 if state=="reused" else 1,check_attempts=1,calculated=int(state=="passed"),
                pid=None,pgid=None,start_identity=None,receipt=f"/fixture/{k}.json",result_identity=hexid)


def record(ctx,k):
    lane={o.FISCAL:"fiscal_axis",o.MOM:"mom2_scope",o.GC:"program_validation",o.PRICE:"program_validation"}.get(k,"month_axis")
    facts=dict(product=sha256(k.encode()).hexdigest())
    if lane=="fiscal_axis":
        facts["months"]={p:ctx["base"]["months"][p]["total_keys"] for p in o.PERIODS}
    elif lane=="mom2_scope":
        facts["months"]={"201001":5190}
    elif lane=="program_validation":
        facts["program_validation"]=True
    else:
        facts.update({f:ctx["month_rows"][k][f] for f in ("bucket","year")})
    n,k2=o.COUNTS[k] if k in o.COUNTS else (ctx["month_rows"][k]["keys"],1464)
    return dict(task_id=k,identity=ctx["nodes"][k]["identity"],sqlite_result_identity=sha256(k.encode()).hexdigest(),
                kind=lane,structure_keys=n,independent_samples=k2,all_keys_independent_arithmetic=False,
                details=facts,effects=False)


class Checks(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix="multifamily-fixture-",dir=HERE)
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.ctl=self.root/"ctl"
        self.work=self.root/"work"
        self.ctl.mkdir()
        self.work.mkdir()
        self.ctx=CTX|{"archive_record":deepcopy(CTX["archive_record"])}
        self.states={n:{k:row(node,k,"reused" if k in o.ARCHIVES else "passed")
                       for k,node in e["nodes"].items()} for n,e in CTX["epochs"].items()}
        for rows in self.states.values():
            rows[c.ARCHIVE]["result_identity"]=self.ctx["archive_record"]["sqlite_result_identity"]
        base=CTX["base"]
        periods={p:base["months"][p]["total_keys"] for p in L.BASE_PERIODS}
        index=dict(schema_version=1,stage=o.STAGE,family="FISCAL162",baseline_periods=list(periods),
                    baseline_keys=L.BASE_KEYS,scope_bundle=base["bundle"],pilot_acceptance=base["pilot_pin"],
                    all_keys_independent_arithmetic=False,efficacy_authorized=False,pairs={})
        events=[dict(event="real_automatic_fiscal_pilot_root_acceptance",receipt=base["pilot_pin"],
                     accepted_keys=base["pilot"]["scope"]["structure_keys"])]
        for k,old in base["nodes"].items():
            if k==o.legacy.FIRST:
                continue
            pair=o.legacy.periods_for(k)
            values={p:base["months"][p]["total_keys"] for p in pair}
            original=self.ctx["archive_record"] if k==c.FAILED else dict(
                task_id=k,identity=old["identity"],months={p:dict(keys=v) for p,v in values.items()},
                structure_keys=sum(values.values()),prespecified_numeric_cases=5832,
                sqlite_result_identity=self.states[14][k]["result_identity"])
            index["pairs"][k]=original
            event=dict(event=L.EVENT,task_id=k,result_identity=original["sqlite_result_identity"],periods=list(pair),
                       added_keys=sum(values.values()),prespecified_numeric_cases=5832)
            if k==c.FAILED:
                event["recovery"]=original["recovery"]
            events.append(event)
            periods.update(values)
        progress={L.AXIS:dict(accepted_periods=list(periods),accepted_keys=sum(periods.values()),planned_keys=79327674,
                              planned_periods=192,effects=False),
                  c.base.MONTH_AXIS:dict(accepted_bucket_years=224,accepted_keys=6605934,total_bucket_years=1024,
                                         total_keys=29870297),
                  "OTHER_FAMILY":{"keep":True}}
        for k,value in ((L.INDEX,index),(L.PROGRESS,progress)):
            (self.ctl/k).write_bytes(L.wire(value))
        (self.ctl/L.EVENTS).write_text("".join(json.dumps(e,ensure_ascii=False)+"\n" for e in events))
        self.origin_keys=progress[L.AXIS]["accepted_keys"]

    def apply(self,n,*,hook=lambda _:None):
        e=self.ctx["epochs"][n]
        new=set(e["nodes"])-set(e["base"]["nodes"])-{c.ARCHIVE}
        rows=[record(e,k) for k in sorted(new)]
        with L.writer(self.work):
            L.recover(self.ctl,self.work)
            before=c.project(self.ctl,e)
            c.validate_legacy(self.ctx,self.states[n],before,metadata=False)
            return c.publish(self.ctl,self.work,e,before,rows,before_replace=hook)

    def test_exact_14_20_accept_one_retained_failure_and_five_reuses(self):
        self.assertEqual(c.classify(self.ctx,self.states[14],False)["ready"],14)
        self.assertEqual(c.classify(self.ctx,self.states[14],False)["successful"],13)
        twenty=c.classify(self.ctx,self.states[20],False)
        self.assertEqual((twenty["ready"],twenty["successful"]),(20,19))
        self.assertEqual(twenty["historical_failures"],{c.FAILED:1})
        self.assertEqual(sum(r["state"]=="reused" for r in self.states[20].values()),5)

    def test_fake_success_or_second_failure_is_rejected(self):
        rows=deepcopy(self.states[14])
        rows[c.FAILED]["state"]="passed"
        with self.assertRaisesRegex(ValueError,"ORIGINAL_NATIVE_ONE"):
            c.classify(self.ctx,rows,False)
        rows=deepcopy(self.states[14])
        rows[o.GC]["state"]="failed"
        with self.assertRaisesRegex(ValueError,"UNEXPECTED_PHYSICAL_TASK_STATE"):
            c.classify(self.ctx,rows,False)

    def test_wait_or_pause_without_accepting_partial_queue(self):
        rows=deepcopy(self.states[20])
        rows[o.ANNUAL]["state"]="running"
        self.assertEqual(c.classify(self.ctx,rows,False)["ready"],14)
        self.assertIsNone(c.classify(self.ctx,rows,True)["ready"])
        rows.pop(o.ANNUAL)
        with self.assertRaisesRegex(ValueError,"EXACT_TEN_FOURTEEN_OR_TWENTY_ROWS"):
            c.classify(self.ctx,rows,False)

    def test_same_sized_task_identity_drift_rejected(self):
        self.states[14][o.FISCAL]["identity"]="1"*64
        with self.assertRaisesRegex(ValueError,"PHYSICAL_QUEUE_IDENTITY_DRIFT"):
            c.classify(self.ctx,self.states[14],False)

    def test_archive_row_cannot_claim_another_result_identity(self):
        e=self.ctx["epochs"][14]
        index=c.project(self.ctl,e)
        self.states[14][c.ARCHIVE]["result_identity"]="1"*64
        with self.assertRaisesRegex(ValueError,"CHECKED_ARCHIVE_MUST_MATCH"):
            c.validate_legacy(self.ctx,self.states[14],index,metadata=False)

    def test_official_archive_record_cannot_be_replaced_by_old_row_pass(self):
        e=self.ctx["epochs"][14]
        state=c.project(self.ctl,e)
        state["index"]["pairs"][c.FAILED]=dict(state["index"]["pairs"][c.FAILED],result_origin="COMPUTE")
        with self.assertRaisesRegex(ValueError,"NINE_LOGICAL_SLOTS"):
            c.validate_legacy(self.ctx,self.states[14],state,metadata=False)

    def test_increment_both_epochs_preserving_legacy_and_no_program_credit(self):
        self.assertEqual(set(self.apply(14)),set(o.COUNTS))
        e=self.ctx["epochs"][20]
        stage14=c.project(self.ctl,e)
        self.assertEqual(sum(stage14["fiscal"].values()),self.origin_keys+739368)
        self.assertEqual(sum(stage14["month"].values()),6605934)
        self.assertEqual(set(self.apply(20)),o.ARCHIVES|{o.ANNUAL})
        stage20=c.project(self.ctl,e)
        self.assertEqual(sum(stage20["fiscal"].values()),self.origin_keys+739368)
        self.assertEqual(sum(stage20["month"].values()),6605934+32513+107787)
        self.assertEqual(stage20["index"]["pairs"][c.FAILED],self.ctx["archive_record"])
        events=[json.loads(s) for s in stage20["raw"][L.EVENTS].splitlines()]
        for event in events:
            if event.get("event")==c.EVENT and event["task_id"] in (o.MOM,o.GC,o.PRICE):
                self.assertEqual(event["formal_axis_keys"],0)
                self.assertEqual(event["slots"],[])
        self.assertEqual(stage20["progress"]["OTHER_FAMILY"],{"keep":True})
        self.assertEqual(self.apply(20),[])
        self.assertEqual(c.project(self.ctl,e)["raw"],stage20["raw"])

    def test_a_previous_multifamily_writer_cannot_recredit_program_receipts(self):
        path=self.ctl/L.INDEX
        x=json.loads(path.read_bytes())
        x[c.base.EXTENSION]={"records":{o.PRICE:{"fixture":"already published"}}}
        path.write_bytes(L.wire(x))
        with self.assertRaisesRegex(ValueError,"PRIOR_MULTIFAMILY_WRITER_ALREADY_POSTED"):
            self.apply(14)

    def test_crash_after_index_recovers_single_publication(self):
        def break_at(n):
            if n==L.EVENTS:
                raise InterruptedError("fixture write interruption")
        with self.assertRaises(InterruptedError):
            self.apply(14,hook=break_at)
        self.assertTrue((self.work/"active.json").exists())
        self.assertEqual(self.apply(14),[])
        view=c.project(self.ctl,self.ctx["epochs"][14])
        self.assertEqual(len(view["records"]),4)
        self.assertEqual(sum(view["fiscal"].values()),self.origin_keys+739368)

    def test_verifier_runs_only_newly_scoped_family_nodes(self):
        e=self.ctx["epochs"][14]
        seen=[]
        def verify(controls,node,_row):
            k=node["task"]["id"]
            seen.append(k)
            return record(controls,k)
        result=c.observe(self.ctx,14,reader=lambda _:(self.states[14],False),verifier=verify,
                         official_reader=lambda _ctl,b:c.project(self.ctl,b),
                         verify_history=lambda ctx,rows,official:c.validate_legacy(ctx,rows,official,metadata=False),
                         verify_producer=lambda *_:{"fixture":True})
        self.assertTrue(result["ready"])
        self.assertEqual(set(seen),set(o.COUNTS))

    def test_certificate_does_not_allow_native_failure_to_be_hidden(self):
        ready=dict(compute={"exit":"actual-resumed-producer"},check={"exit":"check"},
                   receipt="independent",details={"prior_commits":16})
        checkpoint=dict(commits=128,original_commits=16,structure_keys=739368,prespecified_numeric_cases=5832,
                        compute=ready["compute"],independent_check=ready["check"],check_receipt=ready["receipt"])
        actual=dict(registered_records=14,passed_scopes=13,historical_failure=c.FAILED,original_adapter_exit=1,
                    resumed_frozen_core_exit=1,checkpoint=checkpoint,effects=False)
        parent=dict(source="OWN_SUBPROCESS_WAIT",native_exit=0,wait_stop=None,effects=False)
        c.certificate14(self.ctx,actual,parent,ready)
        with self.assertRaisesRegex(ValueError,"ACTUAL_CHECKPOINT_REHEARSAL"):
            c.certificate14(self.ctx,actual|{"resumed_frozen_core_exit":0},parent,ready)

if __name__=="__main__":
    print(f"ARTIFICIAL_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
