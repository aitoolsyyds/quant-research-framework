"""Run the actual frozen scheduler and the corrected handoff on two isolated SQLite ledgers."""
from contextlib import closing,redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import stage
from stage import HOME,PIPE,STAGE,doc,publish,read

sys.path.insert(0,str(PIPE/"validation"))
from acceptance import Case
sys.path.pop(0)

CORE_PATH=PIPE/"scheduler_v2/pipeline.py"
sys.path.insert(0,str(PIPE/"scheduler_v2"))
import pipeline as core
sys.path.pop(0)

PY=sys.executable
COLLECTED={}


def fixture_path(root):
    assert root.resolve()==root and root.is_relative_to(HOME/"fixtures") and root.is_dir()
    return root


def current_process():
    pid=os.getpid()
    pgid,start=core.process_identity(pid)
    return dict(pid=pid,pgid=pgid,start_identity=start)


def run_subprocess(args, timeout=60):
    return subprocess.run(args,capture_output=True,text=True,timeout=timeout,start_new_session=True)


def fixture_setup(root):
    fixture=Case(root)
    old_ids=[f"prior_{n:02}" for n in range(13)]
    for k in old_ids:
        fixture.add(k)
    fixture.save()
    old_config=(root/"config.json").read_bytes()
    old,_,old_nodes,old_versions=core.load_plan(root/"config.json",root/"policy.json")
    assert old==fixture.state
    prior=run_subprocess([PY,"-B","-u",str(CORE_PATH),"--config",str(root/"config.json"),
                          "--policy",str(root/"policy.json"),"run"])
    assert prior.returncode==0,(prior.stdout[-4000:],prior.stderr[-2000:])
    status=fixture.snapshot()
    assert status["counts"]["passed"]==13 and status["versions"]==old_versions
    with closing(core.state.connect(fixture.state)) as db:
        owner=core.state.read_owner(db)
    assert stage.owner_already_gone(core,owner)
    terminal=publish(root/"synthetic_parent_wait.json",dict(kind="FIXTURE_CAUGHT_NATIVE_CHILD_WAIT",owner=owner,
              child_scheduler_exit=prior.returncode,older_nonchild_scheduler_exit=None,real_factors=0,effects=False))
    with (root/"old_config.json").open("xb") as frozen:
        frozen.write(old_config)
    for k in range(6):
        fixture.add(f"next_{k:02}",deps=old_ids,resume="checkpoint")
    fixture.save()
    _,_,next_nodes,next_versions=core.load_plan(root/"config.json",root/"policy.json")
    assert len(next_nodes)==19 and all(next_nodes[k]==v for k,v in old_nodes.items())
    return fixture,old_nodes,next_nodes,terminal


def run_steps(op,root):
    fixture_path(root)
    ledger=root/"state"
    old,limits,prior,prior_versions=core.load_plan(root/"old_config.json",root/"policy.json")
    new,_,nodes,versions=core.load_plan(root/"config.json",root/"policy.json")
    assert old==new==ledger
    proof=dict(unchanged={k:n["identity"] for k,n in prior.items()},
               added={k:dict(identity=n["identity"]) for k,n in nodes.items() if k not in prior},
               old_versions=prior_versions,versions=versions)
    wait,pin=doc(root/"synthetic_parent_wait.json")
    previous_config=read(root/"old_config.json")[0]
    action="resume" if op.startswith("resume") else "run"
    journal=root/"handoff_evidence"
    assert wait["kind"]=="FIXTURE_CAUGHT_NATIVE_CHILD_WAIT"
    with closing(core.state.connect(ledger)) as probe:
        observed_generation=core.state.pause_generation(probe)
    def fixture_supervisor(cfg,ids,proofs):
        assert cfg==previous_config and len(ids)==len(proofs)==13
        return dict(owner=wait["owner"],child_scheduler_exit=wait["child_scheduler_exit"],
                    older_nonchild_scheduler_exit=None,fixture_parent_exit=pin)
    with core.state.conductor(ledger),core.state.owner(ledger) as fd,closing(core.state.connect(ledger)) as db:
        rows_before=core.state.records(db)
        current_status,_=doc(ledger/"status.json")
        owner=current_process()
        result=stage.admit_locked(core,db,ledger,journal,current_status,owner,prior,proof,
                                  previous_config,previous_config,action,fixture_supervisor)
        core.state.publish_owner(db,owner)
        if op=="pause-before-register":
            with closing(core.state.connect(ledger)) as operator:
                core.state.set_pause(operator,True)
            with redirect_stdout(io.StringIO()) as relay:
                exit_code=core.execute(db,ledger,limits,nodes,fd,False,versions)
            snap=json.loads(relay.getvalue())
            assert exit_code==3 and snap["counts"]["total"]==13 and snap["versions"]==versions
        elif op=="register-no-snapshot":
            core.state.register(db,nodes)
            stale,_=doc(ledger/"status.json")
            assert len(core.state.records(db))==19 and stale["counts"]["total"]==13 and stale["versions"]==prior_versions
            exit_code=0
        elif op=="resume-newer-pause":
            with closing(core.state.connect(ledger)) as operator:
                core.state.set_pause(operator,True)
            with redirect_stdout(io.StringIO()) as relay:
                exit_code=core.execute(db,ledger,limits,nodes,fd,True,versions,observed_generation)
            snap=json.loads(relay.getvalue())
            assert exit_code==3 and snap["paused"] and snap["counts"]["total"]==19
            assert all(n["compute_attempts"]==n["check_attempts"]==0 for k,n in core.state.records(db).items() if k not in prior)
        else:
            with redirect_stdout(io.StringIO()) as relay:
                exit_code=core.execute(db,ledger,limits,nodes,fd,action=="resume",versions,
                                       observed_generation if action=="resume" else None)
            snap=json.loads(relay.getvalue().splitlines()[-1])
            assert exit_code==0 and snap["counts"]["passed"]==19
        after=core.state.records(db)
        assert {k:dict(rows_before[k]) for k in prior}=={k:dict(after[k]) for k in prior}
        return result|dict(exit=exit_code,pid=os.getpid(),observed_generation=observed_generation,
                           new_attempts=sum(r["compute_attempts"] for k,r in after.items() if k not in prior),
                           rows=len(after),paused=core.state.is_paused(db))


class NativeRecovery(unittest.TestCase):
    def setUp(self):
        (HOME/"fixtures").mkdir(exist_ok=True)
        d=TemporaryDirectory(prefix="isolated-",dir=HOME/"fixtures")
        self.addCleanup(d.cleanup)
        self.root=Path(d.name)
        self.fixture,self.prior,self.combined,self.wait_pin=fixture_setup(self.root)

    def step(self,operation,exit_code=0):
        out=run_subprocess([PY,"-B","-u",str(Path(__file__).resolve()),operation,str(self.root)])
        self.assertEqual(out.returncode,exit_code,(out.stdout[-2500:],out.stderr[-2500:]))
        if exit_code:
            return out.stderr
        return json.loads(out.stdout)

    def paused_rows(self):
        with closing(core.state.connect(self.fixture.state)) as db:
            return core.state.records(db),core.state.is_paused(db),core.state.pause_generation(db)

    def test_before_registration_pause_needs_explicit_resume_and_keeps_newer_pause(self):
        first=self.step("pause-before-register")
        self.assertEqual((first["handoff"],first["exit"],first["rows"],first["new_attempts"]),("settled_parent",3,13,0))
        self.assertIn("SELECT_RUN_OR_RESUME_FROM_ACTUAL_LEDGER",self.step("run",2))
        evidence=Path(self.wait_pin["path"])
        original=evidence.read_bytes()
        evidence.write_text(json.dumps(json.loads(original)|{"changed_after_attestation":True}))
        self.assertIn("DURABLE_PARENT_ATTESTATION_DRIFT",self.step("resume",2))
        evidence.write_bytes(original)
        next_attempt=self.step("resume-newer-pause")
        rows,paused,gen=self.paused_rows()
        self.assertEqual((next_attempt["handoff"],next_attempt["exit"],len(rows),paused,gen,next_attempt["new_attempts"]),
                         ("attested_before_registration",3,19,True,2,0))
        recovered=self.step("resume")
        self.assertEqual((recovered["exit"],recovered["rows"],recovered["paused"],recovered["new_attempts"]),(0,19,False,6))
        rerun=self.step("run")
        self.assertEqual((rerun["handoff"],rerun["new_attempts"]),("same_batch_restart",6))
        COLLECTED["before_registration"]=dict(initial=first,second_pause=next_attempt,recovered=recovered,idempotent=rerun)

    def test_after_registration_pause_resumes_from_old_projection(self):
        registered=self.step("register-no-snapshot")
        self.assertEqual((registered["rows"],registered["new_attempts"]),(19,0))
        pause=run_subprocess([PY,"-B","-u",str(CORE_PATH),"--config",str(self.root/"config.json"),
                              "--policy",str(self.root/"policy.json"),"pause"])
        self.assertEqual(pause.returncode,0,pause.stderr)
        status=self.fixture.snapshot()
        self.assertTrue(status["paused"])
        self.assertEqual(status["counts"]["total"],19)
        self.assertIn("SELECT_RUN_OR_RESUME_FROM_ACTUAL_LEDGER",self.step("run",2))
        recovered=self.step("resume")
        self.assertEqual((recovered["handoff"],recovered["exit"],recovered["rows"],recovered["paused"]),
                         ("registered_before_snapshot",0,19,False))
        COLLECTED["after_registration"]=dict(registration=registered,recovered=recovered,native_pause_exit=pause.returncode)

    def test_wait_code_and_native_receipt_drift_reject_before_adoption(self):
        wait=Path(self.wait_pin["path"])
        saved=wait.read_bytes()
        payload=json.loads(saved)
        payload["child_scheduler_exit"]=1
        wait.write_text(json.dumps(payload))
        self.assertIn("NATIVE_PARENT_EXIT_OR_PROCESS_LIVENESS",self.step("run",2))
        wait.write_bytes(saved)
        receipt=self.fixture.state/"attempts/prior_00/check-001/receipt.json"
        raw=receipt.read_bytes()
        body=json.loads(raw)
        body["complete"]=False
        receipt.write_text(json.dumps(body))
        self.assertIn("PARENT_INDEPENDENT_RECEIPT_REQUIRED",self.step("run",2))
        receipt.write_bytes(raw)
        self.assertFalse((self.root/"handoff_evidence/accepted_parent.json").exists())
        self.assertEqual(len(self.paused_rows()[0]),13)

    def test_competing_owner_holds_real_lease(self):
        with core.state.conductor(self.fixture.state),core.state.owner(self.fixture.state):
            self.assertIn("STARTUP_OR_RECOVERY_IN_PROGRESS",self.step("run",2))
        self.assertFalse((self.root/"handoff_evidence").exists())


class ProjectionGuards(unittest.TestCase):
    def setUp(self):
        self.prev={f"prior_{k}":f"old{k}" for k in range(13)}
        self.new={f"next_{k}":f"new{k}" for k in range(6)}
        self.rows={k:dict(identity=v,state="passed",pid=None) for k,v in self.prev.items()}
        self.status=dict(versions={"config":"old"},counts=dict(total=13,passed=13,reused=0),paused=False,
                         active_tasks=[],pending_queue_total=0)

    def gate(self,attested=False):
        return stage.validate_handoff(self.status,self.rows,False,self.prev,self.new,
             {"config":"old"},{"config":"new"},"run",attested)

    def test_first_never_accepts_spoof_projection_or_partial_adoption(self):
        self.status["versions"]={"config":"new"}
        with self.assertRaisesRegex(ValueError,"FIRST_ADOPTION"):
            self.gate()
        self.rows[next(iter(self.new))]=dict(identity=next(iter(self.new.values())),state="pending",pid=None)
        with self.assertRaisesRegex(ValueError,"UNEXPECTED_LIVE_LEDGER_TASK_SET"):
            self.gate(True)

    def test_parent_not_settled_or_scope_drift_is_never_recoverable(self):
        self.rows[next(iter(self.prev))]["state"]="running"
        with self.assertRaisesRegex(ValueError,"PARENT_13_NOT"):
            self.gate(True)
        self.rows[next(iter(self.prev))].update(state="passed",identity="changed")
        with self.assertRaisesRegex(ValueError,"LIVE_TASK_IDENTITY_DRIFT"):
            self.gate(True)


if __name__=="__main__":
    if len(sys.argv)==3:
        try:
            print(json.dumps(run_steps(sys.argv[1],Path(sys.argv[2]))))
        except (ValueError,OSError,core.ContractError) as exc:
            print(str(exc),file=sys.stderr)
            raise SystemExit(2)
    else:
        suite=unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__])
        result=unittest.TextTestRunner(verbosity=2).run(suite)
        print(json.dumps(dict(pid=os.getpid(),tests=result.testsRun,errors=len(result.errors),
                              failures=len(result.failures),native_windows=COLLECTED,
                              live_accesses=0,real_effects=0,synthetic_isolated_sqlite=True),sort_keys=True))
        raise SystemExit(not result.wasSuccessful())
