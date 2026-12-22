"""Use frozen A92 math, codec, commit verification and a generated artificial price package."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from annual import committed_set
from controls import A92,HERE,WAVE,bound,doc,module,need,read
from plan import code_refs


def child(root,mode):
    need(root.parent == HERE/"fixture_runs" and mode in ("stop","resume","baseline"),"ARTIFICIAL_TEST_PATH")
    runner_parent = code_refs()
    wave = module("_test_a92_wave",WAVE/"wave_run.py",runner_parent["wave"])
    _,adapter,_ = wave.components()
    _,runner = adapter.common()
    runner.pa.set_cpu_count(2)
    runner.pa.set_io_thread_count(2)
    def persist(path,raw):
        need(path.is_relative_to(root) and len(raw)+4096 < runner.local_room(root),"SYNTHETIC_OUTPUT_CAP")
        runner.publish(path,raw)
    runner.persist = persist
    rx = runner.Inputs()
    rx.register({runner.A73/"prepare_bucket.py":runner.PREPARE_SHA})
    path = A92/"artificial_fixture.py"
    manifest = doc(A92/"delivery_manifest.json")[0]
    pin = next(m["sha256"] for m in manifest["files"] if m["relative_path"]=="artificial_fixture.py")
    fixture = module("_test_a92_input",path,pin)
    trace,totals = runner.observe_io(rx,root,False,set())
    out = root/("baseline" if mode=="baseline" else "interrupted")
    source = root/"shared_input"
    out.mkdir(exist_ok=True)
    source.mkdir(exist_ok=True)
    progress={"stage":"fixture_prepare"}
    with runner.ExitStack() as stack,runner.record_run_failure(out,"baseline",False,trace,progress,rx,totals):
        _,c,p,_,_,schema = runner.frozen_context(rx)
        engine = runner.calculation_engine(rx,runner.CALC_ART)
        plan,cache,session,refs,geo,ns,parent = fixture.packet(source,rx,c,p,schema,engine,runner.PreparedCache,
                                                               14,2010,runner.save,persist)
        parent["fixture_code"] = pin
        progress["cache"] = cache
        stack.callback(runner.close_cache,cache)
        if mode=="stop":
            actual_sync=runner.sync
            def stop_after_first(directory):
                actual_sync(directory)
                if directory == out/"baseline":
                    raise InterruptedError("ARTIFICIAL_STOP_AFTER_ATOMIC_COMMIT")
            runner.sync=stop_after_first
        note = runner.run_phase(out,"baseline",rx,engine,plan,cache,session,refs,geo,ns,parent,progress)
        pins = committed_set(out,plan,note["identity"])
        rows=[bound(pin) for pin in pins]
        print("A92_RESULT "+json.dumps(dict(
            mode=mode,pid=note["pid"],origin=note["origin"],counts=note["counts"],
            canonical=[(p["part"],p["keys"],p["key_sha256"],p["plain_sha256"],p["states"]) for p in rows],
            max_rss=note["peak_rss_bytes"],outside_body_opens=[x for x in trace if x["role"]!="control"])))
    return 0


def run(root,mode,exit_code=0):
    result=subprocess.run([sys.executable,"-B","-u",str(Path(__file__).resolve()),mode,str(root)],
                           capture_output=True,text=True,timeout=60)
    need(result.returncode==exit_code,f"A92_{mode}_EXIT:{result.returncode}\n{result.stdout[-1500:]}\n{result.stderr[-3200:]}")
    if exit_code:
        need("ARTIFICIAL_STOP_AFTER_ATOMIC_COMMIT" in result.stderr,"EXPECTED_STOP_POINT")
        return
    return json.loads(next(line.removeprefix("A92_RESULT ") for line in result.stdout.splitlines()
                           if line.startswith("A92_RESULT ")))


def all_checks():
    sandbox=HERE/"fixture_runs"
    sandbox.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="frozen-math-",dir=sandbox) as d:
        root=Path(d)
        run(root,"stop",1)
        committed=root/"interrupted/baseline"
        part,=committed.iterdir()
        before=read(part/"commit.json")[0]
        resume=run(root,"resume")
        baseline=run(root,"baseline")
        need(resume["origin"]==baseline["origin"]=="ARTIFICIAL_NATIVE_SHAPE" and
             resume["outside_body_opens"]==baseline["outside_body_opens"]==[] and
             resume["canonical"]==baseline["canonical"] and
             resume["counts"]["skipped_existing_keys"]==doc(part/"commit.json")[0]["keys"] and
             resume["counts"]["new_keys"]+resume["counts"]["skipped_existing_keys"]==1220 and
             baseline["counts"]["new_keys"]==1220 and read(part/"commit.json")[0]==before,
             "FROZEN_A92_CANONICAL_WIRE_OR_RECOVERY_MISMATCH")
        print(json.dumps(dict(mode="ARTIFICIAL_FROZEN_A92",partial_exit=1,resume_exit=0,baseline_exit=0,
             committed_keys=1220,canonical_wire_hashes_equal=True,old_commit_unchanged=True,
             resumed=resume,baseline=baseline,pid=os.getpid(),
             real_body_opens=0,effects=False),sort_keys=True))


if __name__=="__main__":
    if len(sys.argv)==3:
        child(Path(sys.argv[2]),sys.argv[1])
    else:
        all_checks()
