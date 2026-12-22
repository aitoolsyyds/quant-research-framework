"""Independent regression harness over an explicitly supplied scheduler_v2 code snapshot."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import unittest

HERE = Path(__file__).resolve().parent
VALIDATION = HERE.parent
V2 = VALIDATION.parent/"scheduler_v2"
sys.path.insert(0,str(VALIDATION))
from acceptance import Case, PYTHON, bind, encode, wait_for

CODE_FILES = ("pipeline.py","processes.py","state.py","contracts.py")
EVIDENCE = {}
SCHEDULER = None
RUN_ROOT = None


def read(path):
    return json.loads(path.read_bytes())


def read_only(case, sql, params=()):
    uri = (case.state/"pipeline.sqlite3").as_uri()+"?mode=ro"
    with sqlite3.connect(uri,uri=True) as db:
        return db.execute(sql,params).fetchall()


def read_generation(case):
    rows=dict(read_only(case,"SELECT key,value FROM settings WHERE key IN ('paused','pause_generation')"))
    return int(rows["pause_generation"]), rows["paused"]=="1"


def proc_stamp(pid):
    p=subprocess.run(["/bin/ps","-p",str(pid),"-o","stat=,pgid=,lstart=,command="],capture_output=True,text=True)
    output=p.stdout.strip()
    if p.returncode or not output or output.split()[0].startswith("Z"):
        return None
    return output.split(None,1)[1]


def file_identity(path):
    st=path.stat()
    return {"inode":st.st_ino,"bytes":st.st_size,"sha256":bind(path)["sha256"]}


def write_archive(case, target, task):
    target.mkdir()
    body=encode(target/"values.json",{"x":3,"y":-1})
    encode(target/"COMMIT.json",{"task_id":task,"body_sha256":bind(body)["sha256"],"version":"synthetic-v1"})


class V2Case(Case):
    def __init__(self,root):
        super().__init__(root)
        fixture=root/"fixture_worker.py"
        shutil.copyfile(HERE/"fixture_worker.py",fixture)
        self.prefix=[*self.prefix[:3],str(fixture)]
        for entry in self.policy["entries"]:
            entry["argv_prefix"]=self.prefix[:]
            entry["pins"]=[*entry["pins"],bind(fixture)]
            if entry["role"]=="check":
                entry["tail_regex"][2]="normal|no_receipt|hold_second|check_pid"
            else:
                entry["tail_regex"][2]+="|producer_pid|wrong_supervisor_pid"

    def argv(self,action):
        before=super().argv(action)
        before[2]=str(SCHEDULER/"pipeline.py")
        return before

    def command(self,action,probe=None):
        if probe is None:
            return self.argv(action)
        return [PYTHON,"-B",str(HERE/"race_runner.py"),probe,str(SCHEDULER),str(self.root),action]

    def record(self,record):
        EVIDENCE[self.root.name]["native_commands"].append(record)

    def call(self,action):
        argv=self.command(action)
        with subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as p:
            out,err=p.communicate(timeout=20)
            row={"argv":argv,"pid":p.pid,"exit":p.returncode,"stdout":out,"stderr":err}
        self.record(row)
        return row


class PauseRecoveryAcceptance(unittest.TestCase):
    def setUp(self):
        self.name=self._testMethodName
        self.root=RUN_ROOT/self.name
        self.root.mkdir()
        self.c=V2Case(self.root)
        EVIDENCE[self.name]={"native_commands":[],"checks":{}}

    def assert_ok(self,result):
        self.assertEqual(result["exit"],0,result["stdout"]+result["stderr"])

    def launch(self,action,probe=None):
        self.assert_ok(self.c.call("plan"))
        argv=self.c.command(action,probe)
        child=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,start_new_session=True)
        self.addCleanup(self.cleanup_runner,child)
        return child,argv

    def cleanup_runner(self,p):
        if p.poll() is None:
            (self.root/"race_release").touch()
            if self.c.state.is_dir():
                try:
                    self.c.call("pause")
                except (OSError,subprocess.SubprocessError):
                    pass
            try:
                p.communicate(timeout=4)
            except subprocess.TimeoutExpired:
                p.kill()
                p.communicate(timeout=6)
        for stream in (p.stdout,p.stderr):
            if stream is not None and not stream.closed:
                stream.close()

    def finish(self, launched, timeout=15):
        p,argv=launched
        out,err=p.communicate(timeout=timeout)
        row={"argv":argv,"pid":p.pid,"exit":p.returncode,"stdout":out,"stderr":err}
        self.c.record(row)
        return row

    def note(self,**observations):
        EVIDENCE[self.name]["checks"].update(observations)

    def wait_file(self,path):
        wait_for(path.is_file,timeout=12)
        return read(path)

    def arm_pause_race(self):
        self.c.add("done")
        self.c.save()
        self.assert_ok(self.c.call("run"))
        previous=file_identity(Path(self.c.rows()["done"]["receipt"]))
        self.assert_ok(self.c.call("pause"))
        return previous

    def settle_pause_race(self, mode):
        prior=self.arm_pause_race()
        generation,paused=read_generation(self.c)
        self.assertTrue(paused)
        run=self.launch("resume",mode)
        picked=self.wait_file(self.root/"race_entered.json")
        self.assert_ok(self.c.call("pause"))
        newer=read_generation(self.c)
        self.assertEqual(newer,(generation+1,True))
        (self.root/"race_release").touch()
        finish=self.finish(run)
        self.assertEqual(finish["exit"],3,finish["stdout"]+finish["stderr"])
        after=read_generation(self.c)
        self.assertEqual(after,newer)
        self.assertEqual(file_identity(Path(self.c.rows()["done"]["receipt"])),prior)
        self.note(previous_generation=generation,posted_generation=newer[0],final_generation=after[0],
                  final_paused=after[1],rendezvous=picked,old_receipt_preserved=True)

    def test_new_pause_wins_even_before_stale_resume_commits(self):
        self.settle_pause_race("pre_resume_commit")
        self.assertEqual(EVIDENCE[self.name]["checks"]["rendezvous"]["generation_selected"],
                         EVIDENCE[self.name]["checks"]["previous_generation"])

    def test_new_pause_during_resume_readback_stays_set(self):
        self.settle_pause_race("during_restore_readback")

    def test_pause_does_not_consume_max_attempts_one_failure_budget(self):
        target,task=self.c.add("one_budget",mode="resumable",resume="checkpoint")
        task["max_attempts"]=1
        self.c.save()
        run=self.launch("run")
        self.wait_file(target/"PART.json")
        part=file_identity(target/"PART.json")
        self.assert_ok(self.c.call("pause"))
        stopped=self.finish(run)
        self.assertEqual(stopped["exit"],3,stopped["stdout"]+stopped["stderr"])
        before=self.c.rows()["one_budget"]
        self.assertEqual((before["state"],before["compute_attempts"],before["compute_failures"]),("paused",1,0))
        stopped_exit=read(self.c.state/"attempts/one_budget/compute-001/exit.json")
        self.assertNotEqual(stopped_exit["native_exit"],0)
        self.assertEqual(self.c.call("run")["exit"],3)
        self.assert_ok(self.c.call("resume"))
        after=self.c.rows()["one_budget"]
        self.assertEqual((after["state"],after["compute_attempts"],after["compute_failures"],after["check_attempts"]),
                         ("passed",2,0,1))
        self.assertEqual(file_identity(target/"PART.json"),part)
        self.note(max_attempts=1,first_attempt_native_exit=stopped_exit["native_exit"],attempts=2,
                  failure_budget_consumed=0,checkpoint_unchanged=True)

    def test_native_exit_zero_in_pause_round_is_settled_and_resume_checks_only(self):
        output,task=self.c.add("finished")
        task["max_attempts"]=1
        self.c.save()
        run=self.launch("run","completion_same_round")
        native=self.wait_file(self.root/"race_entered.json")
        self.assertEqual(native["native_exit"],0)
        self.assertEqual(native["pre_settlement"],["running","compute",0])
        commit=file_identity(output/"COMMIT.json")
        self.assert_ok(self.c.call("pause"))
        (self.root/"race_release").touch()
        stopped=self.finish(run)
        self.assertEqual(stopped["exit"],3,stopped["stdout"]+stopped["stderr"])
        mid=self.c.rows()["finished"]
        self.assertEqual((mid["phase"],mid["calculated"],mid["compute_attempts"],mid["check_attempts"]),
                         ("check",1,1,0))
        artifact=self.c.state/"attempts/finished/compute-001/exit.json"
        self.assertEqual(read(artifact)["native_exit"],0)
        self.assertEqual(list(output.glob("attempt_*.json")),[output/"attempt_1.json"])
        self.assert_ok(self.c.call("resume"))
        post=self.c.rows()["finished"]
        self.assertEqual((post["state"],post["compute_attempts"],post["check_attempts"]),("passed",1,1))
        self.assertEqual(file_identity(output/"COMMIT.json"),commit)
        self.note(native_completion=native,settled_phase=mid["phase"],calculated=mid["calculated"],
                  compute_attempts=1,check_attempts_after_resume=1,commit_unchanged=True)

    def test_interrupted_archive_revalidation_preserves_downstream_success_receipt(self):
        archive,_=self.c.add("a_archive",resume="reuse_only",check="hold_second")
        downstream,_=self.c.add("b_downstream",deps=("a_archive",))
        write_archive(self.c,archive,"a_archive")
        self.c.save()
        self.assert_ok(self.c.call("run"))
        baseline=self.c.rows()["b_downstream"]
        old_receipt=file_identity(Path(baseline["receipt"]))
        prior_output=file_identity(downstream/"COMMIT.json")
        run=self.launch("run")
        reuse_worker=self.wait_file(self.root/"reuse_check_entered.json")
        self.assertEqual(reuse_worker["attempt"],2)
        held=self.c.rows()["b_downstream"]
        self.assertEqual((held["state"],held["receipt"],held["result_identity"]),
                         ("blocked",baseline["receipt"],baseline["result_identity"]))
        self.assert_ok(self.c.call("pause"))
        self.assertEqual(self.finish(run)["exit"],3)
        paused=self.c.rows()
        self.assertEqual((paused["a_archive"]["state"],paused["a_archive"]["check_failures"]),("paused",0))
        self.assertEqual(paused["b_downstream"]["receipt"],baseline["receipt"])
        self.assert_ok(self.c.call("resume"))
        final=self.c.rows()
        self.assertEqual((final["a_archive"]["state"],final["a_archive"]["check_attempts"],
                          final["a_archive"]["compute_attempts"]),("reused",3,0))
        saved=final["b_downstream"]
        self.assertEqual((saved["state"],saved["receipt"],saved["result_identity"]),
                         ("passed",baseline["receipt"],baseline["result_identity"]))
        self.assertEqual((saved["compute_attempts"],saved["check_attempts"]),(1,1))
        self.assertEqual(file_identity(Path(saved["receipt"])),old_receipt)
        self.assertEqual(file_identity(downstream/"COMMIT.json"),prior_output)
        self.note(upstream_check_attempts=3,interrupted_attempt=2,upstream_compute_attempts=0,
                  downstream_compute_attempts=1,downstream_check_attempts=1,receipt_identity=old_receipt,
                  downstream_original_output_unchanged=True)

    def known_fixture_group(self,user_task):
        attempt=self.c.state/"attempts"/user_task/"compute-001"
        launch=self.wait_file(attempt/"worker_launched.json")
        adapter=self.wait_file(attempt/"adapter_launched.json")
        supervisor=launch["pid"]
        original=proc_stamp(supervisor)
        child_before=proc_stamp(adapter["adapter_pid"])
        self.assertIsNotNone(original)
        self.assertIsNotNone(child_before)
        self.assertEqual(launch["pgid"],supervisor)
        def cleanup():
            if proc_stamp(supervisor)==original:
                self.note(test_cleanup_signal="SIGTERM for own fixture after observation")
                import os
                os.killpg(supervisor,signal.SIGTERM)
            elif proc_stamp(adapter["adapter_pid"])==child_before:
                self.note(test_cleanup_signal="SIGTERM for remaining own adapter after observation")
                import os
                os.kill(adapter["adapter_pid"],signal.SIGTERM)
        self.addCleanup(cleanup)
        return launch,adapter

    def test_hard_killed_scheduler_explicit_recover_stops_only_owned_group(self):
        target,task=self.c.add("orphan",mode="resumable",resume="checkpoint")
        task["max_attempts"]=1
        self.c.save()
        bystander=subprocess.Popen(["/bin/sleep","30"],start_new_session=True)
        self.addCleanup(lambda:bystander.wait(timeout=4))
        self.addCleanup(lambda:bystander.terminate() if bystander.poll() is None else None)
        control=proc_stamp(bystander.pid)
        runner=self.launch("run")
        self.wait_file(target/"PART.json")
        before=file_identity(target/"PART.json")
        launch,adapter=self.known_fixture_group("orphan")
        runner[0].kill()  # The foreman created by this test, deliberately not its worker.
        self.assertEqual(runner[0].wait(timeout=8),-signal.SIGKILL)
        self.assertIsNotNone(proc_stamp(launch["pid"]))
        ordinary=self.c.call("run")
        self.assertNotEqual(ordinary["exit"],0,ordinary["stdout"]+ordinary["stderr"])
        self.assertIsNotNone(proc_stamp(launch["pid"]))
        recovery=self.c.call("recover")
        self.assert_ok(recovery)
        killed=self.finish(runner)
        self.assertEqual(killed["exit"],-signal.SIGKILL)
        wait_for(lambda:proc_stamp(launch["pid"]) is None and proc_stamp(adapter["adapter_pid"]) is None,timeout=8)
        self.assertEqual(proc_stamp(bystander.pid),control)
        staged=self.c.rows()["orphan"]
        self.assertEqual((staged["state"],staged["calculated"],staged["compute_failures"]),("interrupted",0,0))
        self.assertEqual(file_identity(target/"PART.json"),before)
        self.assert_ok(self.c.call("resume"))
        resume=self.c.rows()["orphan"]
        self.assertEqual((resume["state"],resume["compute_attempts"],resume["check_attempts"]),("passed",2,1))
        self.note(scheduler_signal="SIGKILL",ordinary_run_exit=ordinary["exit"],owned_worker=launch,
                  owned_adapter=adapter,unrelated_pid=bystander.pid,unrelated_alive=True,
                  explicit_recover_exit=recovery["exit"],checkpoint_unchanged=True)

    def test_hangup_settles_owned_group_and_resume_keeps_checkpoint(self):
        target,task=self.c.add("hangup",mode="resumable",resume="checkpoint")
        task["max_attempts"]=1
        self.c.save()
        run=self.launch("run")
        self.wait_file(target/"PART.json")
        launch,adapter=self.known_fixture_group("hangup")
        before=file_identity(target/"PART.json")
        run[0].send_signal(signal.SIGHUP)
        stopped=self.finish(run)
        self.assertNotEqual(stopped["exit"],0,stopped["stdout"]+stopped["stderr"])
        wait_for(lambda:proc_stamp(launch["pid"]) is None and proc_stamp(adapter["adapter_pid"]) is None,timeout=8)
        row=self.c.rows()["hangup"]
        self.assertEqual((row["state"],row["compute_failures"]),("interrupted",0))
        self.assert_ok(self.c.call("recover"))
        self.assert_ok(self.c.call("resume"))
        self.assertEqual((self.c.rows()["hangup"]["state"],file_identity(target/"PART.json")),("passed",before))
        self.note(signal="SIGHUP",native_control_exit=stopped["exit"],owned_group=launch["pgid"],
                  adapter_pid=adapter["adapter_pid"],no_orphan_remaining=True,checkpoint_unchanged=True)

    def test_recover_rejects_forged_start_identity_without_signalling_bystander(self):
        self.c.add("stale")
        self.c.save()
        self.assert_ok(self.c.call("run"))
        # Exercise the mismatch boundary with a synthetic stale claim around an unrelated benign test process.
        bystander=subprocess.Popen(["/bin/sleep","30"],start_new_session=True)
        self.addCleanup(lambda:bystander.wait(timeout=4))
        self.addCleanup(lambda:bystander.terminate() if bystander.poll() is None else None)
        initial=proc_stamp(bystander.pid)
        self.assertIsNotNone(initial)
        row=self.c.rows()["stale"]
        d=self.c.state/"attempts/stale/compute-002"
        d.mkdir()
        token="a"*32
        mismatch="b"*64
        compute_argv=self.c.config["tasks"][0]["command"]
        # Use the public encoded argv digest format, with deliberately stale PID start identity.
        identity=sha256((json.dumps(compute_argv,ensure_ascii=False,sort_keys=True,separators=(",",":"))+"\n").encode()).hexdigest()
        encode(d/"worker_launched.json",dict(claim_token=token,pid=bystander.pid,pgid=bystander.pid,
                                             start_identity=mismatch,argv_sha256=identity))
        with sqlite3.connect(self.c.state/"pipeline.sqlite3") as db:
            db.execute("""UPDATE tasks SET state='running', phase='compute',compute_attempts=2,
                        pid=?,pgid=?,start_identity=?,claim_token=?,claim_argv_sha256=? WHERE id='stale'""",
                       (bystander.pid,bystander.pid,mismatch,token,identity))
        recovery=self.c.call("recover")
        self.assertEqual(proc_stamp(bystander.pid),initial,"recover signalled a different process")
        after=self.c.rows()["stale"]
        self.assertNotIn(after["state"],{"passed","reused"})
        self.note(old_pipeline_identity=row["identity"],new_pid=bystander.pid,forged_start=mismatch,
                  process_untouched=True,recover_exit=recovery["exit"],resulting_state=after["state"])

    def test_adapter_pid_is_consumable_by_checker_and_supervisor_is_rejected(self):
        genuine,_=self.c.add("a_actual_pid",mode="producer_pid",check="check_pid")
        forged,_=self.c.add("b_wrapper_pid",mode="wrong_supervisor_pid",check="check_pid")
        self.c.save()
        run=self.c.call("run")
        self.assertNotEqual(run["exit"],0,run["stdout"]+run["stderr"])
        rows=self.c.rows()
        self.assertEqual((rows["a_actual_pid"]["state"],rows["b_wrapper_pid"]["state"]),("passed","failed"))
        att=self.c.state/"attempts"
        correct=read(att/"a_actual_pid/check-001/producer_pid_join.json")
        wrong=read(forged/"PRODUCER_READY.json")
        suspect_terminal=read(att/"b_wrapper_pid/compute-001/exit.json")
        self.assertEqual(correct["producer_pid"],read(genuine/"PRODUCER_READY.json")["producer_pid"])
        self.assertNotEqual(correct["producer_pid"],correct["supervisor_pid"])
        self.assertNotEqual(correct["producer_pid"],correct["checker_pid"])
        self.assertEqual(wrong["producer_pid"],suspect_terminal["supervisor_pid"])
        self.assertNotEqual(wrong["producer_pid"],suspect_terminal["pid"])
        wrong_log=(att/"b_wrapper_pid/check-001/worker.log").read_text()
        self.assertIn("SYNTH_FIXTURE_PRODUCER_PID_DIFFERS_FROM_NATIVE_ADAPTER",wrong_log)
        self.assertFalse((att/"b_wrapper_pid/check-001/receipt.json").exists())
        self.note(genuine_native_join=correct,wrong_producer_claim=wrong,
                  wrong_task_native_adapter_pid=suspect_terminal["pid"],
                  correct_status="passed",supervisor_claim_status="failed")


def main():
    global RUN_ROOT,SCHEDULER
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("pins",type=Path)
    cli.add_argument("pins_sha256")
    cli.add_argument("run_dir",type=Path)
    args=cli.parse_args()
    RUN_ROOT=args.run_dir
    if RUN_ROOT!=RUN_ROOT.resolve() or RUN_ROOT.parent!=HERE or RUN_ROOT.exists():
        raise ValueError("REQUIRE_FRESH_VALIDATION_ONLY_RUN_DIR")
    raw=args.pins.read_bytes()
    if sha256(raw).hexdigest()!=args.pins_sha256:
        raise ValueError("PUBLISHED_SCHEDULER_PIN_DOCUMENT_DRIFT")
    pins=json.loads(raw)["pins"]
    if set(pins)!=set(CODE_FILES):
        raise ValueError("EXACT_V2_SOURCE_FILE_SET")
    sources={name:(V2/name).read_bytes() for name in CODE_FILES}
    if any(sha256(raw).hexdigest()!=pins[name] for name,raw in sources.items()):
        raise ValueError("ACTUAL_V2_SOURCE_PACKAGE_DRIFT")
    RUN_ROOT.mkdir()
    SCHEDULER=RUN_ROOT/"scheduler_snapshot"
    SCHEDULER.mkdir()
    for name,data in sources.items():
        (SCHEDULER/name).write_bytes(data)
    import os
    print(json.dumps({"native_pid":os.getpid(),"scheduler_pins":pins,"run_dir":str(RUN_ROOT)}),flush=True)
    runner=unittest.TextTestRunner(verbosity=2)
    result=runner.run(unittest.defaultTestLoader.loadTestsFromTestCase(PauseRecoveryAcceptance))
    final=dict(scheduler_pins=pins,pins_sha256=args.pins_sha256,tests=result.testsRun,
               failures=[{"test":str(test),"detail":detail} for test,detail in [*result.failures,*result.errors]],
               success=result.wasSuccessful(),evidence=EVIDENCE,production_runs=0,efficacy=False)
    encode(RUN_ROOT/"result.json",final)
    return int(not final["success"])


if __name__=="__main__":
    sys.exit(main())
