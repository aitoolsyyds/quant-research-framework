"""Exercise the archive-aware handoff without touching the actual live ledger."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import json
import os
import runpy
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

import archive_contract as b
import archive_evidence as e
import archive_supervision as r
import successor as s


class Successor(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ctx=b.prepare()

    def test_reproducible_three_epochs_with_actual_frozen_identities(self):
        ctx=self.ctx
        p=b.summary(ctx)
        self.assertEqual(p,b.doc(b.HERE/"control_plan.json")[0])
        self.assertEqual(p["rows_by_epoch"],[10,14,20])
        self.assertEqual(p["successful_scopes_by_epoch"],[9,13,19])
        versions=ctx["stages"]
        self.assertEqual(versions[14]["rows"][b.ARCHIVE],versions[20]["rows"][b.ARCHIVE])
        for key,val in ctx["prior"].items():
            self.assertEqual(val,versions[20]["rows"][key])

    def make_rows(self,n=14):
        stage=self.ctx["stages"][n]
        rows={k:dict(identity=v["identity"],state="passed",pid=None,pgid=None,start_identity=None)
                       for k,v in stage["rows"].items()}
        rows[b.FAILED]|=dict(state="failed",reason=b.REASON,phase="compute",compute_attempts=1,compute_failures=1,
                         check_attempts=0,calculated=0,receipt=None,result_identity=None)
        status=dict(versions=stage["versions"],paused=False,active_tasks=[],pending_queue_total=0,
                    counts=dict(total=n,failed=1,passed=n-1,reused=0))
        return rows,status

    def test_new_one_shot_requires_exact_failed_row_and_archive_pass(self):
        rows,st=self.make_rows()
        a,z=self.ctx["stages"].values()
        s.stage20_ready(st,rows,False,a,z,self.ctx["month61_new"],False,"run")
        rows[b.FAILED]["state"]="passed"
        with self.assertRaisesRegex(ValueError,"PRESERVE_VERIFIED"):
            s.stage20_ready(st,rows,False,a,z,self.ctx["month61_new"],False,"run")
        rows,st=self.make_rows()
        rows[b.ARCHIVE]["state"]="pending"
        with self.assertRaisesRegex(ValueError,"PRESERVE_VERIFIED"):
            s.stage20_ready(st,rows,False,a,z,self.ctx["month61_new"],False,"run")

    def test_stage20_never_absorbs_an_explicit_pause(self):
        rows,st=self.make_rows()
        a,z=self.ctx["stages"].values()
        with self.assertRaisesRegex(ValueError,"FIRST_MONTH61_RUN"):
            s.stage20_ready(st,rows,True,a,z,self.ctx["month61_new"],False,"run")
        with self.assertRaisesRegex(ValueError,"REQUIRES_EXPLICIT_RESUME"):
            s.stage20_ready(st,rows,True,a,z,self.ctx["month61_new"],True,"run")
        s.stage20_ready(st,rows,True,a,z,self.ctx["month61_new"],True,"resume")

    def test_other_task_failure_and_raw_native_nonzero_without_archive_rejected(self):
        rows,st=self.make_rows()
        other=next(k for k in rows if k not in (b.FAILED,b.ARCHIVE))
        rows[other]["state"]="failed"
        with self.assertRaisesRegex(ValueError,"ONLY_BOUND_FAILURE"):
            e.validate_scope(rows,st,st["versions"],self.ctx["stages"][14]["rows"])
        rows,st=self.make_rows()
        rows[b.FAILED]["compute_attempts"]=2
        with self.assertRaisesRegex(ValueError,"ONLY_BOUND_FAILURE"):
            e.validate_scope(rows,st,st["versions"],self.ctx["stages"][14]["rows"])

    def test_active_checkpoint_gate_requires_sole_compute_and_unchanged_pause(self):
        rows,_=self.make_rows()
        owner={"pid":100,"pgid":100,"start_identity":"a"*64}
        rows[b.TARGET]|=dict(state="running",phase="compute",mode="fresh",compute_attempts=1,check_attempts=0,
                             calculated=0,pid=301)
        world=SimpleNamespace(ctx=self.ctx,new=self.ctx["stages"][14]["rows"])
        snap=dict(owner=owner,rows=rows,paused=False,generation=0)
        child=SimpleNamespace(identity=owner)
        previous=dict(owner={"pid":50},pause_generation=0)
        self.assertTrue(r.active_gate(world,snap,child,previous))
        snap["generation"]=1
        with self.assertRaisesRegex(ValueError,"NO_NEW_FAILURE"):
            r.active_gate(world,snap,child,previous)

    def test_archive_wait_halts_on_user_pause_without_any_stage_launch(self):
        ctx=self.ctx
        with patch.object(s,"snapshot",return_value={"paused":True,"generation":1}):
            with self.assertRaisesRegex(ValueError,"DO_NOT_RESUME"):
                s.wait14(ctx,1,clock=lambda:0)

    def test_finite_watch_halts_or_dispatches_each_phase_once(self):
        ctx=self.ctx
        with TemporaryDirectory() as d:
            with patch.object(s,"RUN",Path(d).resolve()):
                calls=[]
                def interrupted(*_):
                    calls.append(14)
                    raise ValueError("scope clipped")
                with self.assertRaisesRegex(ValueError,"scope clipped"):
                    s.watch(ctx,20,await_parent=lambda *_:"parent",rehearse=interrupted,
                            advance=lambda *_:self.fail("halted run cannot continue"))
                self.assertEqual(calls,[14])
                self.assertEqual(b.doc(Path(d).resolve()/"halted.json")[0]["automatic_retries"],0)
        with TemporaryDirectory() as d:
            calls=[]
            def perform14(ctx,deadline,parent):
                calls.append((14,parent))
                return "verified"
            def perform20(ctx,deadline,proof):
                calls.append((20,proof))
                return {"registered_records":20,"passed_scopes":19}
            with patch.object(s,"RUN",Path(d).resolve()):
                self.assertEqual(s.watch(ctx,20,await_parent=lambda *_:"parent",rehearse=perform14,advance=perform20),0)
            self.assertEqual(calls,[(14,"parent"),(20,"verified")])

    def test_real_synthetic_process_preserves_native_result_and_ledger(self):
        validation=b.PIPE/"validation"
        sys.path.insert(0,str(validation))
        try:
            f=runpy.run_path(str(validation/"acceptance.py"))
        finally:
            sys.path.remove(str(validation))
        f["Case"].argv.__globals__["PIPELINE"]=b.PIPE/"scheduler_v2/pipeline.py"
        with TemporaryDirectory(prefix="archive-successor-no-live-") as d:
            x=f["Case"](Path(d).resolve())
            out,_=x.add("original",mode="fail")
            x.add("archive")
            x.save()
            argv=x.argv("run")
            p=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=15,text=True,start_new_session=True)
            self.assertEqual(p.returncode,1,p.stdout+p.stderr)
            before=x.rows()
            self.assertEqual(before["original"]["state"],"failed")
            self.assertEqual(before["archive"]["state"],"passed")
            self.assertEqual(before["original"]["compute_attempts"],1)
            x.add("next_check")
            x.save()
            pid,raw,stop=self.ctx["recovery"].native_wait(x.argv("run"),Path(d)/"child_append.log",20)
            self.assertTrue(pid>0)
            self.assertEqual((raw,stop),(1,None))
            rows=x.rows()
            self.assertEqual(rows["original"],before["original"])
            self.assertEqual(rows["archive"],before["archive"])
            self.assertEqual(rows["next_check"]["state"],"passed")

if __name__=="__main__":
    print(f"ARCHIVE_SUCCESSOR_SYNTHETIC_NATIVE_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
