"""Public native tests using only an isolated synthetic scheduler ledger."""
from contextlib import closing
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import recovery as r

sys.path.insert(0,str(r.SCHEDULER))
import pipeline as core
sys.path.pop(0)
sys.path.insert(0,str(r.PIPE/"validation"))
fixture=runpy.run_path(str(r.PIPE/"validation/acceptance.py"))
sys.path.pop(0)
fixture["Case"].argv.__globals__["PIPELINE"]=r.SCHEDULER/"pipeline.py"
wait_for=fixture["wait_for"]


class Recovery(unittest.TestCase):
    def case(self,exit_code=0):
        directory=TemporaryDirectory(prefix="orphan-native-artificial-")
        self.addCleanup(directory.cleanup)
        c=fixture["Case"](Path(directory.name).resolve())
        source=c.worker.read_text()
        gate="""    if mode == 'gate':
        output.mkdir(exist_ok=True)
        exclusive_json(output / 'READY_TO_SETTLE.json', {'pid': os.getpid()})
        while not (output / 'GATE.json').is_file():
            time.sleep(0.025)
        if FIXTURE_EXIT:
            return FIXTURE_EXIT
"""
        gate=gate.replace("FIXTURE_EXIT",str(exit_code))
        mark="    output.mkdir(exist_ok=True)"
        self.assertEqual(source.count(mark),1)
        check="    build_check(output)\n    return 0"
        self.assertEqual(source.count(check),1)
        source=source.replace(mark,gate+mark).replace(check,"""    if output.name == 'art-orphan':
        native = json.loads((Path(os.environ['PIPELINE_RECEIPT']).parent.parent/'compute-001/exit.json').read_bytes())
        produced = json.loads((output/'attempt_1.json').read_bytes())
        assert native['native_exit'] == 0 and native['supervisor_exit'] is None and native['reconciled_orphan'] is True
        assert native['pid'] == produced['pid'] and native['pid'] != native['supervisor_pid']
"""+check)
        c.worker.write_text(source)
        c.add_registry()
        c.policy["entries"][0]["tail_regex"][2]+="|gate"
        out,cmd=c.add("art-orphan",mode="gate",timeout=30)
        c.add("art-next",deps=["art-orphan"])
        c.save()
        original=subprocess.Popen(c.argv("run"),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
        self.addCleanup(lambda: original.kill() if original.poll() is None else None)
        wait_for(lambda: (out/"READY_TO_SETTLE.json").is_file() and c.rows()["art-orphan"]["pid"] is not None)
        row=c.rows()["art-orphan"]
        ident=core.process_identity(row["pid"])
        self.assertEqual(ident,(row["pgid"],row["start_identity"]))
        original.kill()
        self.assertEqual(original.wait(timeout=5),-9)
        self.assertEqual(core.process_identity(row["pid"]),ident)
        self.assertFalse(r.unowned(core,c.state))
        self.addCleanup(lambda: (out/"GATE.json").write_text("{}") if not (out/"GATE.json").exists() else None)
        (out/"GATE.json").write_text("{}")
        attempt=c.state/"attempts/art-orphan/compute-001"
        wait_for(lambda: (attempt/"worker_completed.json").is_file() and r.unowned(core,c.state))
        launch,done=core.worker_evidence(c.state,row)
        terminal=core.terminal_proof(attempt,launch,done)
        self.assertEqual(terminal["native_exit"],exit_code)
        self.assertEqual(terminal["pid"],json.loads((out/"READY_TO_SETTLE.json").read_bytes())["pid"])
        return c,out,cmd,terminal

    def test_actual_synthetic_orphan_adopted_to_check_only(self):
        c,out,cmd,terminal=self.case()
        before=(out/"attempt_1.json").read_bytes()
        root,limits,plan,versions=core.load_plan(c.root/"config.json",c.root/"policy.json")
        hook=r.adopt_check(core,dict(phase_terminal=terminal))
        with patch.object(r,"TASK","art-orphan"):
            with patch.object(core,"initial_state",hook),core.state.owner(root) as fd,closing(core.state.connect(root)) as db:
                self.assertEqual(core.execute(db,root,limits,plan,fd,False,versions),0)
        rows=c.rows()
        self.assertEqual(rows["art-orphan"]["state"],"passed")
        self.assertEqual((rows["art-orphan"]["compute_attempts"],rows["art-orphan"]["check_attempts"]),(1,1))
        self.assertEqual((out/"attempt_1.json").read_bytes(),before)
        self.assertFalse((out/"attempt_2.json").exists())
        self.assertEqual(rows["art-next"]["state"],"passed")

    def test_real_pause_survives_and_dispatches_no_new_compute(self):
        c,out,cmd,terminal=self.case()
        root,limits,plan,versions=core.load_plan(c.root/"config.json",c.root/"policy.json")
        with core.state.owner(root) as fd,closing(core.state.connect(root)) as db:
            core.state.set_pause(db,True)
            with patch.object(r,"TASK","art-orphan"),patch.object(core,"initial_state",r.adopt_check(core,dict(phase_terminal=terminal))):
                self.assertEqual(core.execute(db,root,limits,plan,fd,False,versions),3)
            self.assertTrue(core.state.is_paused(db))
            self.assertEqual(core.state.pause_generation(db),1)
        self.assertEqual(c.rows()["art-orphan"]["compute_attempts"],1)
        self.assertEqual(c.rows()["art-orphan"]["check_attempts"],0)
        self.assertEqual(c.rows()["art-next"]["compute_attempts"],0)

    def test_nonzero_worker_result_cannot_enter_check(self):
        c,out,cmd,terminal=self.case(7)
        rows=c.rows()
        ctx=dict(core=core,root=c.state,plan={"art-orphan":{"task":cmd}})
        owner={"pid":rows["art-orphan"]["pid"],"pgid":rows["art-orphan"]["pgid"],"start_identity":rows["art-orphan"]["start_identity"]}
        adapter={"pid":terminal["pid"],"pgid":owner["pgid"],"start_identity":terminal["adapter_start_identity"]}
        with patch.multiple(r,WORKER=owner,ADAPTER=adapter,TASK="art-orphan"):
            with self.assertRaisesRegex(ValueError,"NATIVE_COMPLETION_NOT_PROVABLE_ZERO"):
                r.completion(ctx,rows["art-orphan"])
        self.assertEqual(c.rows()["art-orphan"]["check_attempts"],0)
        self.assertFalse((c.state/"attempts/art-orphan/compute-001/exit.json").exists())

    def test_detached_guard_has_its_own_session_and_native_wait_receipt(self):
        with TemporaryDirectory(prefix="finite-detach-fixture-") as d:
            root=Path(d)
            guard=root/"guardian.py"
            guard.write_text("import json,os,subprocess,sys,time\n"
                "from pathlib import Path\n"
                "p=Path(sys.argv[1]); time.sleep(.3)\n"
                "child=subprocess.Popen([sys.executable,'-c','raise SystemExit(4)'])\n"
                "p.write_text(json.dumps({'pid':os.getpid(),'parent':os.getppid(),'sid':os.getsid(0),'child':child.pid,'exit':child.wait()}))\n")
            terminal=root/"native.json"
            dispatch="import subprocess,sys; p=subprocess.Popen(sys.argv[1:],start_new_session=True,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); print(p.pid)"
            owner=subprocess.run([sys.executable,"-c",dispatch,sys.executable,str(guard),str(terminal)],
                                 capture_output=True,text=True,check=True)
            wait_for(terminal.is_file)
            value=json.loads(terminal.read_bytes())
            self.assertEqual(value["parent"],1)
            self.assertEqual(value["pid"],value["sid"])
            self.assertEqual(value["pid"],int(owner.stdout))
            self.assertEqual(value["exit"],4)

if __name__=="__main__":
    print(f"ARTIFICIAL_NATIVE_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
