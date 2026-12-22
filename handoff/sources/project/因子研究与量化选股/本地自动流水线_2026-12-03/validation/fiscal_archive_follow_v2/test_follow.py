"""Isolated clock, state, real exporter exits and inherited lock tests."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

import follow as f


def state(signature="original", *, ready=(), accepted=(), paused=False, active=(), drift=False, sources=None):
    return dict(signature=signature, pending_export=list(ready), accepted_targets=list(accepted), paused=paused,
                active=list(active), startup_drift=drift, sources=sources or {"archive":"sha"})


class Fixture:
    def __init__(self, observations, launches=None):
        self.states=iter(observations)
        self.launches = [] if launches is None else launches
        self.witness=[]
        self.seconds=0

    def observe(self):
        value=next(self.states)
        if isinstance(value,Exception):
            raise value
        return value

    def run_export(self,n,remaining):
        self.launches.append((n,remaining))
        return {"added":[]}

    def sleep(self,seconds):
        self.seconds+=seconds

    def run(self,limit=10):
        return f.watch(self,self.run_export,self.witness.append,1,limit,clock=lambda:self.seconds,sleep=self.sleep)


class Follow(unittest.TestCase):
    def test_unchanged_baseline_times_out_without_export(self):
        a=Fixture([state() for _ in range(4)])
        self.assertEqual(a.run(limit=3)[:2],(4,"FINITE_WAIT_DEADLINE"))
        self.assertEqual(a.launches,[])
        self.assertEqual(a.witness,[])

    def test_one_new_pair_at_a_time_and_no_duplicate_readback(self):
        a,b,c=f.TARGETS
        parts=[state(),state("ready1",ready=[a]),state("saved1",accepted=[a]),
               state("saved1",accepted=[a]),state("ready2",ready=[b],accepted=[a]),
               state("saved2",accepted=[a,b]),state("saved2",accepted=[a,b]),
               state("ready3",ready=[c],accepted=[a,b]),state("saved3",accepted=[a,b,c])]
        world=Fixture(parts)
        self.assertEqual(world.run()[0],0)
        self.assertEqual([n for n,_ in world.launches],[1,2,3])
        self.assertEqual([x["attempt"] for x in world.witness if x["type"]=="EXPORT_RETURNED"],[1,2,3])

    def test_paused_with_active_waits_then_stops_without_export(self):
        world=Fixture([state(paused=True,active=[f.TARGETS[0]]),state(paused=True,ready=[f.TARGETS[0]])])
        self.assertEqual(world.run()[:2],(3,"PAUSED_WITH_NO_ACTIVE_WORK"))
        self.assertEqual(world.launches,[])

    def test_source_signature_change_causes_one_export_then_stays_idle(self):
        world=Fixture([state(),state("replacement"),state("replacement"),state("replacement"),state(paused=True)])
        self.assertEqual(world.run()[0],3)
        self.assertEqual(len(world.launches),1)
        self.assertEqual(world.witness[0]["reasons"],["EVIDENCE_SIGNATURE_CHANGED"])

    def test_bootstrap_drift_causes_one_export(self):
        world=Fixture([state(drift=True),state(),state(paused=True)])
        self.assertEqual(world.run()[0],3)
        self.assertEqual(world.launches,[(1,10)])

    def test_bad_observation_stops_without_an_export(self):
        world=Fixture([ValueError("ACCEPTED_SQLITE_EVIDENCE_DRIFT")])
        with self.assertRaisesRegex(ValueError,"ACCEPTED_SQLITE_EVIDENCE_DRIFT"):
            world.run()
        self.assertEqual(world.launches,[])

    def test_export_cannot_claim_pending_target_without_ledger_receipt(self):
        world=Fixture([state(ready=[f.TARGETS[0]]),state()])
        with self.assertRaisesRegex(ValueError,"EXPORT_DID_NOT_PUBLISH_TRIGGERING_TASKS"):
            world.run()
        self.assertEqual(len(world.launches),1)

    def test_changed_accepted_source_during_export_stops_no_retry(self):
        world=Fixture([state(ready=[f.TARGETS[0]]),
                       state(accepted=[f.TARGETS[0]],sources={"archive":"other"})])
        with self.assertRaisesRegex(ValueError,"PREVIOUS_PUBLICATION_CHANGED_DURING_EXPORT"):
            world.run()
        self.assertEqual(len(world.launches),1)

    def test_failed_export_no_automatic_retry(self):
        class Fail(Fixture):
            def run_export(self,n,remaining):
                super().run_export(n,remaining)
                raise ValueError("EXISTING_EXPORTER_EXIT:1")
        world=Fail([state(ready=[f.TARGETS[0]]),state(ready=[f.TARGETS[0]])])
        with self.assertRaisesRegex(ValueError,"EXISTING_EXPORTER_EXIT:1"):
            world.run()
        self.assertEqual(len(world.launches),1)

    def test_stat_detects_same_length_replacement_without_reading_body(self):
        with tempfile.TemporaryDirectory(dir=f.HERE) as folder:
            p=Path(folder)/"fixture.parquet"
            p.write_bytes(b"abc")
            old=f.stat_signature(p)
            new=p.with_name("replacement")
            new.write_bytes(b"xyz")
            os.replace(new,p)
            self.assertEqual(len(f.stat_signature(p)),5)
            self.assertNotEqual(old,f.stat_signature(p))

    def test_native_exporter_child_wait_and_bounded_timeout(self):
        class Local:
            archive=type("Archive",(),{"ORIGINAL":"original"})
            def authority(self,d):
                if d != "fixture":
                    raise ValueError("wrong fake adoption")
            def argv(self,_):
                return [sys.executable,"-B","-c",self.code]
        good={"archive_validated":True,"exceptions":[],"added":[f.TARGETS[0]]}
        local=Local()
        with tempfile.TemporaryDirectory(dir=f.HERE) as folder:
            out=Path(folder)
            local.code=f"print({json.dumps(json.dumps(good))})"
            self.assertEqual(f.exporter(local,out,"fixture",1,5),good)
            self.assertEqual(json.loads((out/"export-01.exit.json").read_text())["native_exit"],0)
            local.code="raise SystemExit(5)"
            with self.assertRaisesRegex(ValueError,"EXISTING_EXPORTER_EXIT:5"):
                f.exporter(local,out,"fixture",2,5)
            fail=json.loads((out/"export-02.exit.json").read_text())
            self.assertEqual(fail["native_exit"],5)
            local.code="import time; time.sleep(20)"
            with self.assertRaisesRegex(ValueError,"EXISTING_EXPORTER_EXIT:"):
                f.exporter(local,out,"fixture",3,.2)
            receipt=json.loads((out/"export-03.exit.json").read_text())
            self.assertTrue(receipt["timeout"])
            self.assertIsInstance(receipt["native_exit"],int)
            self.assertNotEqual(receipt["native_exit"],0)

    def test_detached_child_inherits_exclusive_lease_after_parent_fd_closes(self):
        code="import os, sys; os.fstat(int(sys.argv[1])); print('ready',flush=True); sys.stdin.read()"
        with tempfile.TemporaryDirectory(dir=f.HERE) as folder:
            lock=Path(folder)/"follow.lock"
            with lock.open("a+b") as fd:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
                child=subprocess.Popen([sys.executable,"-B","-c",code,str(fd.fileno())],
                                       stdout=subprocess.PIPE,stdin=subprocess.PIPE,pass_fds=(fd.fileno(),),
                                       start_new_session=True)
            try:
                self.assertEqual(child.stdout.readline(),b"ready\n")
                with lock.open("a+b") as other, self.assertRaises(BlockingIOError):
                    fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
            finally:
                child.communicate(timeout=5)
            self.assertEqual(child.returncode,0)
            with lock.open("a+b") as other:
                fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)

    def test_native_python_launch_retains_flags_and_venv_identity(self):
        code="import follow,json; print(json.dumps(follow.current_argv()))"
        argv=[sys.executable,"-B","-u","-c",code]
        got=subprocess.run(argv,cwd=f.HERE,capture_output=True,text=True,timeout=5,check=True)
        self.assertEqual(json.loads(got.stdout),argv)
        wrong=[sys.executable,"-B","-c",code]
        self.assertNotEqual(json.loads(got.stdout),wrong)

    def test_run_watch_consumes_exact_detached_intent_under_real_fd(self):
        # This child runs run_watch, receives a real inherited lock and uses an artificial
        # already-complete scope so neither production paths nor exporter are entered.
        code="""import sys
import follow as f
from pathlib import Path
class Local:
    def authority(self, digest):
        assert digest == 'fixture'
    def observe(self):
        return {"states":{},"active":[],"paused":False,"pending_export":[],
                "accepted_targets":list(f.TARGETS),"signature":"fixture","sources":{},"startup_drift":False}
f.RUN=Path(sys.argv[1])
f.LOCK=Path(sys.argv[2])
raise SystemExit(f.run_watch(Local(),'fixture',1,5,int(sys.argv[3])))
"""
        with tempfile.TemporaryDirectory(dir=f.HERE) as folder:
            root=Path(folder)
            lock=root/"follow.lock"
            with lock.open("a+b") as fd:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
                argv=[sys.executable,"-B","-u","-c",code,str(root),str(lock),str(fd.fileno())]
                f.publish(root/"intent.json",dict(adoption_sha="fixture",interval=1,limit=5,lock_fd=fd.fileno(),argv=argv))
                proc=subprocess.Popen(argv,cwd=f.HERE,pass_fds=(fd.fileno(),),start_new_session=True)
            self.assertEqual(proc.wait(timeout=5),0)
            terminal=json.loads((root/"watch_terminal.json").read_text())
            self.assertEqual(terminal["status"],"ALL_THREE_FISCAL_PAIRS_ACCEPTED")
            self.assertEqual(terminal["pid"],proc.pid)

    def test_native_exit_if_requested_timeout_exceeds_seven_hours(self):
        done=subprocess.run([sys.executable,"-B",str(f.HERE/"follow.py"),"plan","--limit",str(f.AGE+1)],
                            capture_output=True,text=True,timeout=5)
        self.assertEqual(done.returncode,2)
        self.assertEqual(json.loads(done.stdout)["reason"],"FINITE_SCOPE_MAX_SEVEN_HOURS")


if __name__=="__main__":
    print(f"ARTIFICIAL_PID={os.getpid()}",flush=True)
    unittest.main(verbosity=2)
