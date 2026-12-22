"""Isolated controls and results. No scheduler or formula calls."""
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

import collector as app
import observations as obs


def put(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = content if isinstance(content, bytes) else app.ledger.wire(content)
    path.write_bytes(raw)
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())


def read(path):
    return json.loads(path.read_bytes())


def row(identity, state):
    return dict(identity=identity, state=state, reason=None)


def make_record(ctx, task):
    lane = {obs.FISCAL:"fiscal_axis", obs.MOM:"mom2_scope", obs.GC:"program_validation",
            obs.PRICE:"program_validation"}.get(task,"month_axis")
    if lane == "fiscal_axis":
        detail = dict(months={p:ctx["base"]["months"][p]["total_keys"] for p in obs.PERIODS})
    elif lane == "mom2_scope":
        detail = dict(months={"201001":5190})
    elif lane == "program_validation":
        detail = dict(program_validation=True)
    else:
        r = ctx["month_rows"][task]
        detail = dict(bucket=r["bucket"],year=r["year"])
    detail["product"] = sha256(task.encode()).hexdigest()
    n,k = obs.COUNTS[task] if task in obs.COUNTS else (ctx["month_rows"][task]["keys"],1464)
    return dict(task_id=task,identity=ctx["nodes"][task]["identity"],sqlite_result_identity="f"*64,
                kind=lane,structure_keys=n,independent_samples=k,
                all_keys_independent_arithmetic=False,details=detail,effects=False)


class Checks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.frozen = obs.load()
        # Use a scratch v2-shaped control with the exact frozen 19 task objects.
        temp=TemporaryDirectory(prefix="binding-",dir=obs.HERE)
        cls.addClassCleanup(temp.cleanup)
        root=Path(temp.name)
        v1=obs.V1_MONTH.parent/"binding.json"
        old, previous=obs.legacy.doc(v1)
        target=root/"binding.json"
        entry=put(root/"stage.py",b"# controls-only adapter fixture\n")
        proof=put(root/"identity_and_limits.json",{"fixture":True})
        evidence=put(root/"native_parent_evidence_contract.json",{"fixture":True})
        pin=put(target,dict(config=old["config"],registry=old["registry"],effect=False,
                            status="MONTH61_FIRST_BATCH_V2_CANDIDATE_ONLY",state=old["state"],
                            parent=old["parent"],previous=previous,entry=entry,identity_proof=proof,
                            native_parent_evidence=evidence))
        cls.fixture_binding=target
        with patch.object(obs,"MONTH",target):
            cls.nineteen=obs.load(pin["sha256"])

    def setUp(self):
        self.scratch = TemporaryDirectory(prefix="checks-",dir=obs.HERE)
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.ctl = self.root/"ctl"
        self.ctl.mkdir()
        self.work = self.root/"shared_writer"
        self.ctx = self.nineteen | {"root":self.root,"cache":obs.Cache()}

    def old_fixture(self, complete=True):
        base = self.ctx["base"]
        legacy = app.ledger
        periods = list(legacy.BASE_PERIODS)
        pilot = dict(event="real_automatic_fiscal_pilot_root_acceptance",receipt=base["pilot_pin"],
                     accepted_keys=base["pilot"]["scope"]["structure_keys"])
        index = dict(schema_version=1,stage=obs.STAGE,family="FISCAL162",baseline_periods=periods.copy(),
                     baseline_keys=legacy.BASE_KEYS,scope_bundle=base["bundle"],pilot_acceptance=base["pilot_pin"],
                     all_keys_independent_arithmetic=False,efficacy_authorized=False,pairs={})
        events = [pilot]
        if complete:
            for task in base["nodes"]:
                if task == obs.legacy.FIRST:
                    continue
                pair = obs.legacy.periods_for(task)
                months = {m:dict(keys=base["months"][m]["total_keys"]) for m in pair}
                n = sum(x["keys"] for x in months.values())
                index["pairs"][task] = dict(task_id=task,identity=base["nodes"][task]["identity"],months=months,
                    sqlite_result_identity="a"*64,structure_keys=n,prespecified_numeric_cases=5832)
                events.append(dict(event=legacy.EVENT,task_id=task,periods=list(pair),result_identity="a"*64,
                                   added_keys=n,prespecified_numeric_cases=5832))
                periods.extend(pair)
        progress = {legacy.AXIS:dict(accepted_periods=periods,
            accepted_keys=sum(base["months"][x]["total_keys"] for x in periods),
            planned_keys=79327674,planned_periods=192,effects=False),
            app.MONTH_AXIS:dict(accepted_bucket_years=224,accepted_keys=6605934,total_bucket_years=1024,total_keys=29870297),
            "unrelated":{"untouched":True}}
        put(self.ctl/legacy.INDEX,index)
        put(self.ctl/legacy.PROGRESS,progress)
        put(self.ctl/legacy.EVENTS,b"".join((json.dumps(x,ensure_ascii=False)+"\n").encode() for x in events))

    def test_exact_13_19_frozen_config_and_wrong_pin(self):
        self.assertEqual(len(self.frozen["nodes"]),13)
        self.assertEqual(len(self.ctx["nodes"]),19)
        self.assertTrue(all(self.ctx["nodes"][k] == node for k,node in self.frozen["nodes"].items()))
        with patch.object(obs,"MONTH",self.fixture_binding):
            with self.assertRaisesRegex(ValueError,"CONTROL_PIN_DRIFT"):
                obs.load("0"*64)

    def test_partial_or_wrong_live_queue(self):
        rows = {k:row(n["identity"],"passed") for k,n in self.ctx["base"]["nodes"].items()}
        rows[obs.MOM] = row(self.ctx["nodes"][obs.MOM]["identity"],"paused")
        with self.assertRaisesRegex(ValueError,"UNBOUND_OR_PARTIAL"):
            obs.collect(self.ctx,reader=lambda _: (rows,True))
        del rows[obs.MOM]
        rows[obs.legacy.FIRST]["identity"] = "a"*64
        with self.assertRaisesRegex(ValueError,"PREVIOUS_NINE_IDENTITY"):
            obs.collect(self.ctx,reader=lambda _: (rows,False))

    def test_paused_failed_not_complete_and_row_races(self):
        rows = {k:row(n["identity"],"passed") for k,n in self.ctx["nodes"].items()}
        rows[obs.MOM]["state"] = "paused"
        rows[obs.GC]["state"] = "failed"
        rows[obs.ANNUAL]["state"] = "pending"
        for key in obs.ARCHIVES:
            rows[key]["state"] = "pending"
        changed = deepcopy(rows)
        changed[obs.PRICE]["reason"] = "moved"
        sequence = iter([(rows,True),(rows,True),(changed,True)])
        got = obs.collect(self.ctx,reader=lambda _:next(sequence),verifier=lambda _c,n,_r:make_record(self.ctx,n["task"]["id"]))
        self.assertTrue(got["paused"])
        self.assertEqual(got["states"][obs.MOM],"paused")
        self.assertEqual(got["states"][obs.GC],"evidence_failed")
        self.assertEqual(got["states"][obs.PRICE],"evidence_failed")
        self.assertEqual([r["task_id"] for r in got["records"]],[obs.FISCAL])

    def test_real_sqlite_readonly_snapshot_in_scratch(self):
        st = self.ctx["core"].state
        with closing(st.connect(self.root,create=True)) as db:
            st.register(db,self.ctx["parent_nodes"])
            st.set_pause(db,True)
        before = (self.root/"pipeline.sqlite3").read_bytes()
        rows,paused = obs.snapshot(self.ctx)
        self.assertEqual(len(rows),13)
        self.assertTrue(paused)
        self.assertEqual(before,(self.root/"pipeline.sqlite3").read_bytes())

    def test_input_signature_rechecked_same_size(self):
        path = self.root/"facts.parquet"
        original = put(path,b"ABCD")
        self.ctx["cache"].hash_file(original,limit=1024)
        put(path,b"WXYZ")
        with self.assertRaisesRegex(ValueError,"BODY_SHA_DRIFT"):
            self.ctx["cache"].hash_file(original,limit=1024)

    def test_old_nine_must_be_exported_first(self):
        self.old_fixture(complete=False)
        before = app.projection(self.ctl,self.ctx)
        self.assertFalse(before["old_nine_exported"])
        with self.assertRaisesRegex(ValueError,"OLD_NINE_OFFICIAL"):
            app.changes(self.ctl,before,[make_record(self.ctx,obs.MOM)],ctx=self.ctx)

    def test_all_lanes_and_replay_without_formal_overcount(self):
        self.old_fixture()
        records = [make_record(self.ctx,k) for k in sorted(set(self.ctx["nodes"])-set(self.ctx["base"]["nodes"]))]
        with app.ledger.writer(self.work):
            snap = app.projection(self.ctl,self.ctx)
            original_fiscal = sum(snap["fiscal"].values())
            self.assertEqual(len(app.publish(self.ctl,self.work,self.ctx,snap,records)),10)
            archive = next(r for r in records if r["task_id"] in obs.ARCHIVES)
            archive["sqlite_result_identity"] = "0"*64
            final = app.projection(self.ctl,self.ctx)
            self.assertEqual(len(final["month"]),230)
            self.assertEqual(sum(final["month"].values()),6605934+32513+107787)
            self.assertEqual(sum(final["fiscal"].values()),original_fiscal+739368)
            self.assertEqual(final["progress"]["unrelated"],{"untouched":True})
            self.assertEqual(final["index"][app.EXTENSION]["coverage"]["program_validation"]["structure_keys"],15204)
            self.assertEqual(app.publish(self.ctl,self.work,self.ctx,final,records),[])
            archive["details"]["product"] = "1"*64
            with self.assertRaisesRegex(ValueError,"PREVIOUSLY_ACCEPTED_PRODUCT_DRIFT"):
                app.publish(self.ctl,self.work,self.ctx,app.projection(self.ctl,self.ctx),[archive])

    def test_three_file_crash_recovery(self):
        self.old_fixture()
        rec = make_record(self.ctx,obs.FISCAL)
        fired = []
        def after_first_install(path):
            fired.append(path)
            if len(fired) == 2:
                raise OSError("fixture simulated process crash")
        with app.ledger.writer(self.work):
            with self.assertRaisesRegex(OSError,"fixture simulated"):
                app.publish(self.ctl,self.work,self.ctx,app.projection(self.ctl,self.ctx),[rec],
                            before_replace=after_first_install)
            self.assertTrue((self.work/"active.json").is_file())
            self.assertIn(obs.FISCAL,read(self.ctl/app.ledger.INDEX)[app.EXTENSION]["records"])
            self.assertEqual(app.ledger.recover(self.ctl,self.work),[obs.FISCAL])
            self.assertEqual(app.ledger.recover(self.ctl,self.work),None)
            self.assertEqual(app.publish(self.ctl,self.work,self.ctx,app.projection(self.ctl,self.ctx),[rec]),[])

    def test_writer_excludes_competing_descriptor(self):
        attempted = threading.Event()
        acquired = threading.Event()
        def contender():
            attempted.set()
            with app.ledger.writer(self.work):
                acquired.set()
        with app.ledger.writer(self.work):
            thread = threading.Thread(target=contender)
            thread.start()
            self.assertTrue(attempted.wait(1))
            self.assertFalse(acquired.wait(0.05))
        self.assertTrue(acquired.wait(1))
        thread.join(1)
        self.assertFalse(thread.is_alive())

    def test_divergent_official_baseline_fails_closed(self):
        self.old_fixture()
        p = self.ctl/app.ledger.PROGRESS
        d = read(p)
        d[app.MONTH_AXIS]["accepted_keys"] += 1
        put(p,d)
        with self.assertRaisesRegex(ValueError,"MONTH61_BASELINE"):
            app.projection(self.ctl,self.ctx)

    def native_fixture(self, task, mode="checkpoint"):
        starts = {}
        n = self.ctx["nodes"][task]["task"]
        for phase,key in (("compute","command"),("check","check_command")):
            folder = self.root/"attempts"/task/f"{phase}-001"
            launch = dict(pid=11,pgid=11,start_identity="a"*64,claim_token="d"*32,
                          argv_sha256=self.ctx["core"].digest(n[key]))
            adapter = launch | {"adapter_pid":12,"adapter_start_identity":"b"*64}
            completed = launch | {"adapter_pid":12,"native_exit":0}
            pins = {k:put(folder/(k+".json"),v) for k,v in
                    zip(("worker_launched","adapter_launched","worker_completed"),(launch,adapter,completed),strict=True)}
            end = dict(schema_version=2,phase=phase,mode=mode,reason=None,native_exit=0,supervisor_exit=0,
                       reconciled_orphan=False,claim_token="d"*32,pid=12,adapter_pid=12,adapter_start_identity="b"*64,
                       supervisor_pid=11,supervisor_pgid=11,supervisor_start_identity="a"*64,proofs=pins)
            starts[phase]=put(folder/"exit.json",end)
        check_row = dict(compute_attempts=1,check_attempts=1,mode=mode,claim_token="d"*32,
                         claim_argv_sha256=launch["argv_sha256"],receipt=str(folder/"receipt.json"))
        return n,check_row,starts

    def test_native_adapter_pid_and_terminal_drift(self):
        task,row,proof = self.native_fixture(obs.FISCAL)
        c = obs.native(self.ctx,task,row,"compute","checkpoint")
        self.assertEqual(c["pid"],12)
        self.assertEqual(c["exit"],proof["compute"])
        self.assertEqual(obs.native(self.ctx,task,row,"check","checkpoint")["exit"],proof["check"])
        filename = Path(proof["compute"]["path"])
        bad = read(filename) | {"pid":11}
        put(filename,bad)
        with self.assertRaisesRegex(ValueError,"NATIVE_PROOF_IDENTITY"):
            obs.native(self.ctx,task,row,"compute","checkpoint")

    def test_good_orphan_compute_exit_without_claiming_parent_exit(self):
        task,row,proof = self.native_fixture(obs.FISCAL)
        filename = Path(proof["compute"]["path"])
        put(filename,read(filename)|{"supervisor_exit":None,"reconciled_orphan":True})
        self.assertEqual(obs.native(self.ctx,task,row,"compute","checkpoint")["pid"],12)
        filename = Path(proof["check"]["path"])
        put(filename,read(filename)|{"supervisor_exit":None,"reconciled_orphan":True})
        with self.assertRaisesRegex(ValueError,"UNSUCCESSFUL_NATIVE_EXIT"):
            obs.native(self.ctx,task,row,"check","checkpoint")

    def test_fiscal_checkpoint_128_real_shaped_commits_and_missing_bucket(self):
        key = obs.FISCAL
        out = self.root/"fiscal"
        node = deepcopy(self.ctx["nodes"][key])
        node["task"]["outputs"]=[str(out)]
        identity=node["identity"]
        buckets={m:{str(n):sha256(f"{m}:{n}".encode()).hexdigest() for n in range(64)} for m in obs.PERIODS}
        oracle=put(self.root/"READY.json",{"months":{m:{"keys":2916} for m in obs.PERIODS}})
        node["task"]["inputs"]=[oracle]
        scope=put(out/"scope.json",dict(task_id=key,task_identity=identity,bucket_keys=buckets))
        producer={"pid":12,"attempt":2,"mode":"checkpoint"}
        owned={}
        for index,pid in ((1,10),(2,12)):
            owned[index]=put(out/"producer_attempts"/f"{index:03}"/"started.json",
                             dict(index=index,pid=pid,mode="fresh" if index==1 else "checkpoint",
                                  group=pid,scope=scope,task_id=key,task_identity=identity))
            put(self.root/"attempts"/key/f"compute-{index:03}"/"adapter_launched.json",
                dict(adapter_pid=pid,pgid=pid,argv_sha256=self.ctx["core"].digest(node["task"]["command"])))
        commits={}
        owners={}
        for m in obs.PERIODS:
            commits[m]={}
            owners[m]={}
            calendar=self.ctx["base"]["months"][m]
            for n in range(64):
                folder=out/f"period={m}"/f"bucket={n:02}"
                files={table:put(folder/(table+".parquet"),f"{m}:{n}:{table}".encode()) for table in obs.legacy.FILES}
                keys=calendar["total_keys"]-63 if n==0 else 1
                commits[m][str(n)]=put(folder/"commit.json",dict(key_sha256=buckets[m][str(n)],
                    status="COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED",origin="REAL",period=m,bucket=n,
                    decision_at=calendar["decision_at"],files=files,states={"FINITE":keys},keys=keys,
                    samples=2916 if n==0 else 0))
                owners[m][str(n)]=owned[1 if n==0 else 2]
        complete=out/"producer_attempts/002/complete.json"
        data=dict(scope=scope,producer=owned[2],effects=False,commits=commits,bucket_producers=owners,
                  previous_committed=2,new_committed=126)
        ref=put(complete,data)
        receipt=dict(artifacts=[ref],observed={"pins":[oracle]})
        found=obs.checkpoint(self.ctx,node,receipt,producer,fiscal=True)
        self.assertEqual((found["commits"],found["prior_commits"],found["payloads"]),(128,2,896))
        del commits["201210"]["31"]
        receipt["artifacts"]=[put(complete,data)]
        with self.assertRaisesRegex(ValueError,"INCOMPLETE_CHECKPOINT_BUCKETS"):
            obs.checkpoint(self.ctx,node,receipt,producer,fiscal=True)

    def test_program_validations_have_distinct_proof_requirements(self):
        for key in (obs.PRICE,obs.GC):
            node=deepcopy(self.ctx["nodes"][key])
            out=self.root/key
            node["task"]["outputs"]=[str(out)]
            if key==obs.PRICE:
                report=put(out/"report.json",dict(pid=21,canonical_equal=True,scope=948,effects=False))
                scope={"full_history_completion_credit":False}
                totals=dict(finite_stc_samples=3,compute_native_exit=0)
            else:
                report=put(out/"RESULT_READY.json",dict(formal_factor_completion_weight=0,origin="REAL",effects=False))
                scope={"formal_factor_completion_weight":0}
                totals=dict(trial_results=[{}]*10,real_factor_completion_keys=0)
            receipt=dict(scope=scope|{"kind":"program_validation"}, observed=totals,artifacts=[report],
                         native=dict(compute_adapter_pid=21,compute_native_exit=0))
            valid=obs.program(self.ctx,node,receipt,{"pid":21})
            self.assertTrue(valid["program_validation"])
            with self.assertRaisesRegex(ValueError,"GC_NO_FORMAL|PRICE_MATCHED"):
                obs.program(self.ctx,node,receipt,{"pid":22})

    def test_month61_archive_binds_comparator_to_original_native_and_payload(self):
        key=sorted(obs.ARCHIVES)[0]
        node=self.ctx["nodes"][key]
        target=self.ctx["month_rows"][key]
        out=self.root/"old"
        ticket_root=self.root/"ticket"
        new=self.root/"current_check"
        data=put(out/"baseline/H1_01/facts.parquet",b"archived numerical result fixture")
        coord=put(out/"native_coordinates/001.parquet",b"ordered locators fixture")
        commit=put(out/"baseline/H1_01/commit.json",dict(keys=target["keys"],files={"facts":data},coordinate_pins=[coord]))
        exit_pin=put(ticket_root/"exit.json",dict(exit=0,pid=72))
        ticket=put(ticket_root/"comparison_ticket.json",dict(commits=[commit],independent_expected_ready_sha256="e"*64))
        summary=put(ticket_root/"production_result.json",dict(batches=[dict(pid=72,
            native_scheduler_receipt=exit_pin,key_sha256=target["full_key_sha256"],actual_keys=target["keys"])]))
        original=dict(compute_exit=exit_pin,ticket=ticket,producer_summary=summary,commits=[commit],run_root=str(out))
        ctx=self.ctx|{"reviewed":{"archives":{key:original}}}
        result=dict(status="PASS_A97_SCOPED_ANNUAL_RESULT",pid=42,readset_sha256=ticket["sha256"], raw_market_opens=0,A73_quote_payload_opens=0,
                    not_released_results_opened=0,labels_or_effects=0,peak_rss_bytes=123456,
                    real_output_and_oracle_budget=dict(current_payload=96,arrow=200),
                    years={str(target["year"]):dict(full_keys=target["keys"],sample_keys=1464,
                                                 differences=dict(sample=0,structure=0))},
                    real_output_and_oracle_read_events=[r|{"opens":1} for r in [commit,data,coord]])
        result_pin=put(new/"comparison/result.json",result)
        receipt=dict(scope=dict(policy_sha256=ctx["annual_policy"]["sha256"],bucket=target["bucket"],
                        year=target["year"],full_key_sha256=target["full_key_sha256"],
                        sample_key_sha256=target["source_expectation_keys_sha256"],archive_only=True,
                        readset_sha256=ticket["sha256"],expected_ready_sha256="e"*64),observed={"pins":[result_pin]})
        proof={"pid":42,"exit":{"path":str(new/"exit.json")}}
        self.assertEqual(obs.month61(ctx,node,receipt,proof,None)["payloads"],2)
        old=Path(data["path"]).read_bytes()
        put(Path(data["path"]),bytes([old[0]^1])+old[1:])
        with self.assertRaisesRegex(ValueError,"RESULT_BODY_SHA_DRIFT"):
            obs.month61(ctx,node,receipt,proof,None)

    def test_price_receipt_and_real_scheduler_result_identity_integration(self):
        key=obs.PRICE
        task,settled,runs=self.native_fixture(key,mode="fresh")
        node=deepcopy(self.ctx["nodes"][key])
        out=self.root/"program"
        node["task"]["outputs"]=[str(out)]
        node["task"]["inputs"]=[]
        node["check"]["pins"]=[]
        node["compute"]["pins"]=[]
        report=put(out/"report.json",dict(pid=12,canonical_equal=True,scope=948,effects=False))
        def count(n,mode):
            return dict(mode=mode,checked=n,expected=n,differences=0)
        receipt=dict(schema_version=1,task_id=key,task_identity=node["identity"],status="passed",complete=True,
            scope=dict(family="PRICE265_PROGRAM_VALIDATION",stage=obs.STAGE,efficacy_authorized=False,
                       kind="program_validation",full_history_completion_credit=False),
            observed=dict(counts=dict(structure=count(948,"full"),numeric=count(12,"prespecified_sample")),
                          pins=[runs["compute"],report],versions={"fixture":1},
                          finite_stc_samples=3,compute_native_exit=0),
            comparison=dict(mode="exact",passed=True),limitations=["fixture"],artifacts=[report])
        where=Path(settled["receipt"])
        put(where,receipt)
        fingerprint=self.ctx["core"].checked_receipt(where,node)
        settled.update(state="passed",phase="check",identity=node["identity"],pid=None,pgid=None,
                       start_identity=None,calculated=1,result_identity=fingerprint)
        got=obs.verify(self.ctx,node,settled)
        self.assertEqual((got["kind"],got["structure_keys"],got["independent_samples"]),
                         ("program_validation",948,12))
        self.assertEqual(obs.verify(self.ctx,node,settled),got)
        put(out/"unexpected_new_file",b"drift")
        with self.assertRaisesRegex(ValueError,"SCHEDULER_RESULT_IDENTITY_DRIFT"):
            obs.verify(self.ctx,node,settled)

    def test_independent_counts_must_be_exact(self):
        def count(a,b):
            return dict(mode=b,checked=a,expected=a,differences=0)
        receipt = dict(observed=dict(counts=dict(structure=count(948,"full"),numeric=count(12,"prespecified_sample"))))
        obs.coverage(receipt,(948,12))
        with self.assertRaisesRegex(ValueError,"COUNTS_OR_DIFF"):
            obs.coverage(receipt,(948,948))
        receipt["observed"]["counts"]["numeric"]["differences"] = 1
        with self.assertRaisesRegex(ValueError,"COUNTS_OR_DIFF"):
            obs.coverage(receipt,(948,12))


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Checks)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    print(json.dumps(dict(pid=os.getpid(),tests=result.testsRun,errors=len(result.errors),
                          failures=len(result.failures),live_writes=0,program_invocations=0)))
    raise SystemExit(not result.wasSuccessful())
