"""Isolate proof reading and the real historical ledger transaction."""
from copy import deepcopy
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("archive_candidate", HERE/"collector.py")
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)
L = c.ledger

BIND = HERE/"binding.candidate.json"
ctx = c.load(BIND, sha256(BIND.read_bytes()).hexdigest())
core = ctx["core"]


class Archive(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="archive-ledger-", dir=HERE)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.ctl = self.root/"ctl"
        self.work = self.root/"work"
        self.ctl.mkdir()
        self.work.mkdir()
        self.out = self.root/"archive"
        self.out.mkdir()
        self.old_out = self.root/"original"
        self.old_out.mkdir()
        self.context = deepcopy({k:v for k,v in ctx.items() if k not in {"core", "base"}})
        self.context.update(core=core,state=self.root)
        self.original_id = ctx["base"]["nodes"][c.ORIGINAL]["identity"]
        self.archive_id = self.context["node"]["identity"]
        months = {k:{"total_keys":400000} for k in L.BASE_PERIODS} | {
            k:{"total_keys":v} for k,v in c.AXIS.items()
        }
        months[L.BASE_PERIODS[0]]["total_keys"] += L.BASE_KEYS - sum(
            months[k]["total_keys"] for k in L.BASE_PERIODS)
        self.base = dict(months=months,pilot_pin={"fixture": "pilot"},
                         pilot={"scope":{"structure_keys":800000}},
                         bundle=ctx["base"]["bundle"],
                         nodes={c.ORIGINAL:{"identity":self.original_id}})
        self.context["base"] = self.base
        self.context["node"]["task"]["outputs"] = [str(self.out)]
        self.context["node"]["task"]["inputs"] = []
        self.context["node"]["compute"]["pins"] = []
        self.context["node"]["check"]["pins"] = []
        progress={L.AXIS:dict(accepted_keys=L.BASE_KEYS,accepted_periods=list(L.BASE_PERIODS),
                             planned_keys=79327674,planned_periods=192,effects=False),
                  "OTHER_FAMILY":{"keep":[1,2,3]}}
        (self.ctl/L.PROGRESS).write_bytes(L.wire(progress))
        (self.ctl/L.EVENTS).write_bytes(L.wire(dict(event="real_automatic_fiscal_pilot_root_acceptance",
                                                 receipt=self.base["pilot_pin"],accepted_keys=800000)).replace(b"\n",b"")+b"\n")
        common = dict(pid=None, pgid=None, start_identity=None)
        old = self.context["old_completion"]
        self.old = dict(common, identity=self.original_id, state="failed", phase="compute", calculated=0,
                        compute_attempts=1, check_attempts=0, claim_token=old["claim_token"],
                        claim_argv_sha256=old["argv_sha256"], receipt=None, result_identity=None)
        self.row = dict(common, identity=self.archive_id, state="passed", phase="check", calculated=1, mode="fresh",
                        compute_attempts=1, check_attempts=1)
        self.markers = {}
        for i, (phase, field) in enumerate((("compute","command"),("check","check_command"))):
            base = self.root/"attempts"/c.ARCHIVE/f"{phase}-001"
            base.mkdir(parents=True)
            task = self.context["node"]["task"]
            argv = core.digest(task[field])
            launch = dict(pid=20000+i, pgid=20000+i, claim_token=str(i+1)*32, start_identity="a"*64,argv_sha256=argv)
            adapter = launch | dict(adapter_pid=21000+i,adapter_start_identity="b"*64)
            completed = launch | dict(adapter_pid=21000+i,native_exit=0)
            for name, value in (("worker_launched",launch),("adapter_launched",adapter),("worker_completed",completed)):
                self.write(base/(name+".json"),value)
            terminal = core.terminal_proof(base,launch,completed) | dict(phase=phase,mode="fresh",reason=None,
                                                                        supervisor_exit=0,reconciled_orphan=False)
            self.write(base/"exit.json",terminal)
            self.markers[phase] = (base, terminal, completed)
            if phase == "check":
                self.row.update(receipt=str(base/"receipt.json"),claim_token=launch["claim_token"],claim_argv_sha256=argv)
        for field in ("inventory_pin","failure"):
            self.context[field] = self.write(self.root/(field+".json"), {"fixture":field})
        p = self.context["plan"]
        i = self.context["inventory"]
        i["actual_native"], i["attempt"] = (
            self.write(self.root/(k+".json"), {"fixture":k}) for k in ("actual_native","attempt"))
        comparator = self.write(self.root/"comparator.json", {"fixture":"comparator"})
        p["policy"] = self.write(self.root/"policy.json", {"adapter_controls":{"fiscal_comparator":comparator}})
        p["oracle_ready"] = {x:self.write(self.root/(x+".json"),{"fixture":x}) for x in c.AXIS}
        years = {m:dict(commit=d["commit"],buckets={str(j):e for j,e in enumerate(d["bucket_commits"])},
                        keys=c.AXIS[m],samples=2916,states=d["states"]) for m,d in i["months"].items()}
        self.ready = dict(status="ARCHIVE_FINALIZATION_PENDING_INDEPENDENT_COMPARISON",task=c.ARCHIVE,
                         original_task=c.ORIGINAL,keys=c.KEYS,periods=years,inventory=self.context["inventory_pin"],
                         original_policy=p["policy"],origin_attempt=i["attempt"],original_worker_completion=i["actual_native"],
                         original_adapter_exit=1,original_scheduler_wait=None,original_wrapper_wait=None,effects=False,
                         payload_opens=0,actual_formula_calls=0,original_input_opens=0)
        ready = self.write(self.out/"ARCHIVE_FINALIZED.json",self.ready)
        ob = sum(x["bytes"] for x in p["finalize_and_check"]["oracle_files"])
        self.receipt = dict(schema_version=1,task_id=c.ARCHIVE,task_identity=self.archive_id,status="passed",complete=True,
                            scope=dict(stage=c.evidence.STAGE,family="FISCAL162",scope=c.ARCHIVE,
                                       periods=list(c.AXIS),efficacy_authorized=False),
                            comparison=dict(mode="tolerance",passed=True,abs=1e-12,rel=1e-12),
                            limitations=["Artificial tokens. Independent arithmetic is bounded."],
                            artifacts=[dict(path=ready["path"],sha256=ready["sha256"])],
                            observed=dict(counts=deepcopy(c.COUNTS),pins=[
                                ready,self.context["inventory_pin"],p["policy"],i["actual_native"],
                                *p["oracle_ready"].values(),comparator],
                                versions=dict(archive_adapter=p["adapter"]["sha256"],original_compute_status="NATIVE_EXIT_1"),
                                metrics=dict(structure=deepcopy(c.COUNTS["structure"]),numeric=deepcopy(c.COUNTS["numeric"]),
                                    flow="archive_original_commits",original_adapter_exit=1,original_scheduler_wait=None,
                                    original_wrapper_wait=None,actual_formula_calls=0,original_input_reopens=0,
                                    peak_rss_bytes=10000,io=dict(outputs=896,output_bytes=c.BODY_BYTES,
                                                              oracle_files=2,oracle_bytes=ob,total_bytes=c.BODY_BYTES+ob))))
        self.save_receipt()
        self.matches = 0

    def write(self,path,obj):
        raw = L.wire(obj)
        path.write_bytes(raw)
        return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())

    def save_receipt(self):
        self.write(Path(self.row["receipt"]),self.receipt)
        self.row["result_identity"] = core.checked_receipt(Path(self.row["receipt"]),self.context["node"])

    def verify(self):
        def body(inv,plan):
            self.assertIs(inv,self.context["inventory"])
            self.assertIs(plan,self.context["plan"])
            self.matches += 1
            return {}
        with patch.object(c,"OUT",self.out):
            record, _ = c.verify_archive(self.context,{c.ORIGINAL:self.old,c.ARCHIVE:self.row},verify_body=body)
            return record

    def publish(self,*records,hook=lambda _:None):
        with L.writer(self.work):
            L.recover(self.ctl,self.work)
            return c.guarded_write(self.ctl,self.work,self.base,records,before_replace=hook)

    def test_native_and_checker_then_exactly_once_publish(self):
        rec = self.verify()
        self.assertEqual(self.matches,1)
        self.assertEqual(rec["recovery"]["task_id"],c.ARCHIVE)
        self.assertEqual(rec["recovery"]["original_native_exit"],1)
        self.assertEqual(rec["structure_keys"],761076)
        self.assertEqual(self.publish(rec),[c.ORIGINAL])
        state = c.read_ledger(self.ctl,self.base)
        self.assertEqual(state["progress"][L.AXIS]["accepted_keys"],L.BASE_KEYS+761076)
        self.assertEqual(state["progress"]["OTHER_FAMILY"],{"keep":[1,2,3]})
        self.assertEqual(self.publish(rec),[])
        self.assertEqual(c.read_ledger(self.ctl,self.base)["raw"],state["raw"])

    def test_changed_recovery_evidence_rejected_even_same_result_identity(self):
        rec = self.verify()
        self.publish(rec)
        rec["recovery"]["original_native_exit"] = 0
        with self.assertRaisesRegex(ValueError,"RECOVERY_SLOT_EVIDENCE_DRIFT"):
            self.publish(rec)

    def test_first_publish_cannot_relabel_the_failed_native_exit(self):
        rec = self.verify()
        rec["recovery"]["original_native_exit"] = 0
        with self.assertRaisesRegex(ValueError,"RECOVERY_SLOT_NEEDS_NEW_TASK_PROOF"):
            self.publish(rec)
        self.assertFalse((self.ctl/L.INDEX).exists())

    def test_old_failure_cannot_be_reset_passed(self):
        self.old["state"] = "passed"
        with self.assertRaisesRegex(ValueError,"ORIGINAL_FAILED_ROW_MUST_REMAIN_FAILED"):
            self.verify()
        self.assertEqual(self.matches,0)

    def test_missing_or_nonzero_archive_finalizer_rejected(self):
        base, terminal, _ = self.markers["compute"]
        (base/"exit.json").unlink()
        with self.assertRaises(FileNotFoundError):
            self.verify()
        self.write(base/"exit.json",terminal | dict(native_exit=1))
        with self.assertRaisesRegex(ValueError,"UNSUCCESSFUL_NATIVE_EXIT"):
            self.verify()

    def test_same_length_native_marker_drift_rejected(self):
        base, _, done = self.markers["check"]
        self.write(base/"worker_completed.json",done | dict(adapter_pid=21999))
        with self.assertRaisesRegex(ValueError,"PIN_DRIFT"):
            self.verify()

    def test_check_census_and_read_accounting_are_separate(self):
        changes=(("counts","numeric","checked",5831),("metrics","io","outputs",895))
        for group, obj, field, val in changes:
            data=self.receipt["observed"][group][obj]
            old=data[field]
            data[field]=val
            self.write(Path(self.row["receipt"]),self.receipt)
            with self.assertRaisesRegex(ValueError,"COMPLETE_ARCHIVE_INDEPENDENT_RECEIPT_REQUIRED"):
                self.verify()
            data[field]=old

    def test_all_128_original_commits_must_map_to_bound_archive(self):
        self.ready["periods"]["201203"]["buckets"].pop("63")
        self.write(self.out/"ARCHIVE_FINALIZED.json",self.ready)
        with self.assertRaisesRegex(ValueError,"EXACT_NONNUMERICAL_FINALIZATION"):
            self.verify()

    def test_prior_partial_month_conflict_fails_whole_write(self):
        rec = self.verify()
        old = c.read_ledger(self.ctl,self.base)
        old["official"]["201202"] = c.AXIS["201202"]
        with self.assertRaisesRegex(ValueError,"PARTIAL_OR_DUPLICATE_PAIR"):
            c.changes(self.ctl,old,[rec])

    def test_crash_after_index_and_log_replays_no_duplicate(self):
        for point in (L.INDEX, L.EVENTS, L.PROGRESS):
            with self.subTest(point=point):
                rec = self.verify()
                original={n:(self.ctl/n).read_bytes() if (self.ctl/n).exists() else None for n in L.NAMES}
                def crash(n):
                    if n==point:
                        raise InterruptedError(n)
                with self.assertRaises(InterruptedError):
                    self.publish(rec,hook=crash)
                self.assertEqual(self.publish(rec),[])
                self.assertEqual(c.read_ledger(self.ctl,self.base)["progress"][L.AXIS]["accepted_keys"],L.BASE_KEYS+761076)
                for n,raw in original.items():
                    if raw is None:
                        (self.ctl/n).unlink()
                    else:
                        (self.ctl/n).write_bytes(raw)

    def test_body_byte_drift_refused_with_same_length(self):
        payload = self.root/"fixture.parquet"
        payload.write_bytes(b"abc")
        pin=dict(path=str(payload),bytes=3,sha256=sha256(b"abc").hexdigest())
        periods={month:dict(commit=self.write(self.old_out / f"{month}.json",{}),
                            bucket_commits=[self.write(self.old_out / f"{month}-{n}.json",{}) for n in range(64)])
                 for month in c.AXIS}
        with patch.object(c,"payload_pins",return_value=[pin]),patch.object(c,"OLD_OUTPUT",self.old_out):
            refs=dict(months=periods)
            self.assertIn(payload,c.verify_payloads(refs,self.context["plan"]))
            payload.write_bytes(b"abd")
            with self.assertRaisesRegex(ValueError,"ARCHIVE_PAYLOAD_DRIFT"):
                c.verify_payloads(refs,self.context["plan"])

    def test_real_readset_has_896_outputs_and_two_frozen_oracles(self):
        self.assertEqual(len(c.payload_pins(self.context["inventory"],self.context["plan"])),898)


if __name__ == "__main__":
    print(f"ARTIFICIAL_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
