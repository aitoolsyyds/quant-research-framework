"""Isolated handoff journal fixtures, no live SQLite access."""
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import unittest
from unittest.mock import patch

import bridge as b


class Successor(unittest.TestCase):
    def setUp(self):
        env=TemporaryDirectory(prefix="orphan-successor-artificial-")
        self.addCleanup(env.cleanup)
        self.root=Path(env.name).resolve()
        self.ctx=dict(bundle={"path":"old.configuration","bytes":1,"sha256":"bundle"},
            code={"path":"old.py","bytes":1,"sha256":"source"},
            plan={f"a{k}":{"identity":f"identity{k}"} for k in range(9)})
        self.new={"pid":501,"pgid":501,"start_identity":"a"*64}
        self.selected=dict(native_exit=0,supervisor_pid=b.recover.WORKER["pid"],pid=b.recover.ADAPTER["pid"],
                           proofs={"worker_completed":"own-native"},claim_token="fixed",adapter_start_identity="fixture")
        self.orphan=dict(task=b.recover.TASK,known_adapter_native_exit=0,crashed_scheduler_exit=None,
                         orphan_wrapper_wait_exit=None,worker=b.recover.WORKER,adapter=b.recover.ADAPTER,
                         phase_terminal=self.selected)
        self.e=self.write("eligible_to_adopt.json",proof=self.orphan,bundle=self.ctx["bundle"],code=self.ctx["code"])
        self.write("scheduler_owns_queue.json",owner=self.new,crashed_owner=b.recover.OWNER,proof=self.orphan)
        self.write("old_nine_recovered.json",status="OLD_NINE_PASSED_AFTER_ORPHAN_ADOPTION",
                   task=b.recover.TASK,new_owner=self.new,original_owner=b.recover.OWNER,
                   child_scheduler_native_exit=0,original_scheduler_exit=None,orphan_wrapper_wait_exit=None,
                   check_attempts=1,compute_attempts=1,
                   old_nine={k:v["identity"] for k,v in self.ctx["plan"].items()},next_thirteen_started=False)
        self.write_terminal()

    def write(self,name,**obj):
        return b.recover.save(self.root/name,**obj)

    def write_terminal(self,**fields):
        clean=dict(source="OWN_SUBPROCESS_WAIT",native_exit=0,wait_stop=None,original_scheduler_exit=None,
                   orphan_wrapper_wait_exit=None,bundle=self.ctx["bundle"],eligibility=self.e,pid=self.new["pid"])
        file=self.root/"scheduler_terminal.json"
        if file.exists():
            file.unlink()
        self.write(file.name,**(clean|fields))

    def test_old9_native_proof_uses_only_new_wait(self):
        recovered=b.bridge_old9(self.root,self.ctx)
        self.assertEqual(recovered["owner"],self.new)
        self.assertIsNone(recovered["orphan"]["orphan_wrapper_wait_exit"])
        self.write_terminal(original_scheduler_exit=0)
        with self.assertRaisesRegex(ValueError,"OLD9_ACTUAL_WAIT"):
            b.bridge_old9(self.root,self.ctx)

    def test_old9_incomplete_or_nonzero_native_wait_rejected(self):
        self.write_terminal(native_exit=3)
        with self.assertRaisesRegex(ValueError,"OLD9_ACTUAL_WAIT"):
            b.bridge_old9(self.root,self.ctx)
        self.write_terminal(pid=999)
        with self.assertRaisesRegex(ValueError,"OLD9_ACTUAL_WAIT"):
            b.bridge_old9(self.root,self.ctx)
        self.write_terminal(wait_stop="TimeoutExpired")
        with self.assertRaisesRegex(ValueError,"OLD9_ACTUAL_WAIT"):
            b.bridge_old9(self.root,self.ctx)

    def test_unknown_wrapper_allowed_for_only_exact_compute(self):
        orphaned=self.selected|{"supervisor_exit":None,"reconciled_orphan":True}
        self.assertTrue(b.wait_admissible(b.recover.TASK,"compute",orphaned,self.orphan))
        for task,phase,value in (
            (b.recover.TASK,"check",orphaned),("different","compute",orphaned),
            (b.recover.TASK,"compute",orphaned|{"pid":333}),
            (b.recover.TASK,"compute",orphaned|{"claim_token":"drift"}),
            (b.recover.TASK,"compute",orphaned|{"native_exit":1}),
            (b.recover.TASK,"compute",orphaned|{"supervisor_exit":0}),
            ("different","compute",{"supervisor_exit":False}),
        ):
            self.assertFalse(b.wait_admissible(task,phase,value,self.orphan))
        self.assertTrue(b.wait_admissible("other","check",{"supervisor_exit":0},self.orphan))

    def test_exact_frozen_13_and_19_proof_adapters_load_without_data(self):
        pins=b.verify_sources()
        self.assertEqual(pins["adoption"]["sha256"],b.ADOPTION_SHA)
        _sup,env=b.native13_helpers()
        native=b.source_variant(env.native.__globals__,Path(env.native.__code__.co_filename),"native",
                 "completed['supervisor_exit']==0","known_wait(task,phase,completed)",
                 {"known_wait":lambda *_: True})
        self.assertIn("orphan_aware",native.__code__.co_filename)
        stage=b.module("_synthetic_stage19_bridge",b.S19/"stage.py",b.S19_CODE)
        revised=b.source_variant(vars(stage),b.S19/"stage.py","native_success",
              'type(terminal["supervisor_exit"]) is int and terminal["supervisor_exit"]==0',
              "known_wait(task_id,phase,terminal)",{"known_wait":lambda *_: True})
        self.assertEqual(revised.__name__,"native_success")

    def create13(self):
        prior=b.bridge_old9(self.root,self.ctx)
        cfg={"sha256":"parenthash"}
        ids={k:v["identity"] for k,v in self.ctx["plan"].items()}
        target="fiscal162cp.201210.201211"
        ids|={target:"target-id","mom":"mom-id","gc":"gc-id","price":"price-id"}
        task_data={k:dict(compute={"exit":"compute-"+k},check={"exit":"check-"+k},receipt={"path":"receipt-"+k},
                          result_identity="result-"+k) for k in ids}
        next_owner={"pid":502,"pgid":502,"start_identity":"b"*64}
        argv=[str(b.recover.PYTHON),"-B","-u",str(b.PIPE/"runtime_multifamily_v2/pipeline.py"),"resume",
             "--adopt-bundle-sha256",cfg["sha256"]]
        write=self.write
        write("001_started.json",event="started",real_transition_authorized=True,scope=dict(bundle=cfg,next_tasks=ids,target=target,
             previous_recovered_epoch={k:v for k,v in prior.items() if k!="orphan"},
             old_task_ids={k:ids[k] for k in self.ctx["plan"]}))
        write("002_old_nine_settled.json",event="old_nine_settled",original_owner=prior["owner"],
               recovery_terminal=prior["terminal"],scheduler_exit_code=0,earlier_crashed_scheduler_exit=None,
               code_status="RECOVERED_SCHEDULER_OWN_WAIT_ZERO",owner_lock_free=True,original_process_gone=True,
               native_tasks={k:task_data[k] for k in self.ctx["plan"]})
        write("008_resume_scheduler_launched.json",event="resume_scheduler_launched",identity=next_owner,pid=502,argv=argv)
        write("009_resume_scheduler_terminal.json",event="resume_scheduler_terminal",pid=502,exit=0)
        final=write("010_recovery_verified.json",event="recovery_verified",all_tasks_passed=13,commits=128,
              check_receipt=task_data[target]["receipt"],compute=task_data[target]["compute"],
              independent_check=task_data[target]["check"])
        request=write("13_launch_intent.json",old=prior,argv=b.phase_argv(13))
        reply=write("13_returned.json",pid=601,status="FINITE13_RETURNED",final=final)
        write("13_native_terminal.json",native_exit=0,wait_stop=None,source="OWN_SUBPROCESS_WAIT",
              pid=601,intent=request,returned=reply)
        return cfg,prior,ids,task_data

    def test_bound_new_13_terminal_and_reject_halt_or_metadata_drift(self):
        args=self.create13()
        with patch.multiple(b,JOURNAL=self.root,OUTER=self.root):
            evidence=b.proof13(*args)
            self.assertEqual(evidence["owner"]["pid"],502)
            self.assertEqual(evidence["child_scheduler_exit"],0)
            args[3]["a1"]["compute"]={"exit":"drift"}
            with self.assertRaisesRegex(ValueError,"OLD9_COMPUTATION_OR_CHECK_DRIFT"):
                b.proof13(*args)
            self.write("011_halted.json",event="halted")
            with self.assertRaisesRegex(ValueError,"REPORTED_HALT"):
                b.proof13(*args)

    def test_one_watch_orders_next_native_phases_without_retry(self):
        calls=[]
        def failed(phase,*_):
            calls.append(phase)
            raise ValueError("synthetic check/paused")
        with patch.object(b,"OUTER",self.root):
            with self.assertRaisesRegex(ValueError,"paused"):
                b.watch(self.ctx,19,watch_old=lambda _,cutoff:"previous",run_phase=failed)
        self.assertEqual(calls,[13])
        report=b.doc(self.root/"halted.json")[0]
        self.assertEqual(report["automatic_retries"],0)

    def test_successful_watch_runs_13_then_19_once(self):
        calls=[]
        with patch.object(b,"OUTER",self.root):
            self.assertEqual(b.watch(self.ctx,19,watch_old=lambda _,cutoff:"previous",
                run_phase=lambda phase,old,deadline:calls.append((phase,old))),0)
        self.assertEqual(calls,[(13,"previous"),(19,"previous")])
        self.assertEqual(b.doc(self.root/"completed.json")[0]["last_successful_stage"],19)

    def test_wait_pause_halts_without_receipt_or_live_worker(self):
        with patch.object(b.recover,"snapshot",return_value=({},None,True,1)):
            with self.assertRaisesRegex(ValueError,"OPERATOR_PAUSE"):
                b.wait_old9({"core":"ARTIFICIAL"},1,clock=lambda:0,root=self.root)

if __name__=="__main__":
    print(f"ARTIFICIAL_BRIDGE_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
