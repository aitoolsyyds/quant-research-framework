"""Pause a real subprocess after one committed bucket; resume under the same identity."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

import checkpoint as ck

HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1]
CORE=BASE/"scheduler_v2/pipeline.py"
HEADER={"schema_version":1,"stage":"calculation_correctness_only","efficacy_authorized":False}


def stamp(p):
    return sha256(p.read_bytes()).hexdigest()


def case(root,kind):
    root.mkdir()
    outputs=root/"outputs";outputs.mkdir()
    state=root/"state"
    out=outputs/"result"
    task="fixture."+kind
    worker=HERE/"fixture_worker.py"
    python=Path(sys.executable)
    prefix=[str(python),"-B","-u",str(worker)]
    policy=[]
    argv={}
    resources=dict(rss_bytes=128*ck.MIB,threads=1,output_bytes=2*ck.MIB)
    for phase in ("compute","check"):
        tail=[phase,str(out),str(state),kind]
        argv[phase]=prefix+tail
        policy.append(dict(role=phase,argv_prefix=prefix,tail_regex=[re.escape(x) for x in tail],cwd=str(HERE),
            checkpoint_safe=phase=="compute",output_schema="declared_outputs_v1" if phase=="compute" else "validator_receipt_v1",
            pins=[dict(path=str(s),sha256=stamp(s)) for s in (python,worker,HERE/"checkpoint.py")],
            limits=dict(resources,timeout_seconds=45)))
    config=root/"config.json";registry=root/"policy.json"
    ck.final_write(config,dict(HEADER,scope={"synthetic_kind":kind},resource_limits=dict(production_slots=1,
       comparison_slots=1,memory_budget_bytes=512*ck.MIB,min_free_disk_bytes=8<<30,
       classes={x:dict(resources,lane=x) for x in ("production","comparison")}),
       tasks=[dict(id=task,family="FISCAL162",cwd=str(HERE),dependencies=[],command=argv["compute"],check_command=argv["check"],
           inputs=[],outputs=[str(out)],resume_policy="checkpoint",resource_class="production",timeout_seconds=45,max_attempts=2)]))
    ck.final_write(registry,dict(HEADER,state_dir=str(state),output_roots=[str(outputs)],entries=policy))
    base=[sys.executable,"-B","-u",str(CORE),"--config",str(config),"--policy",str(registry)]
    return state,out,task,base


def wait_file(p,proc):
    until=time.monotonic()+10
    while not p.is_file():
        if proc.poll() is not None or time.monotonic()>until:
            raise AssertionError((p,proc.poll()))
        time.sleep(.03)


def terminate_if_running(p):
    if p.poll() is None:
        p.terminate()
        p.wait(10)


def run(argv,cmd,exitcode):
    p=subprocess.run(argv+[cmd],capture_output=True,text=True,timeout=25)
    assert p.returncode==exitcode,(cmd,p.returncode,p.stdout,p.stderr)
    return json.loads(p.stdout)


def attempts(state,task,which,index):
    return ck.document(state/"attempts"/task/f"{which}-{index:03}"/"exit.json")[0]


def paused_case(root,kind):
    state,out,task,argv=case(root,kind)
    signal_name={"pause_compute":"partial_visible.json","slow_check":"in_check.json",
                 "atomic_complete":"part_commit_visible.json"}[kind]
    with (root/"first_run.log").open("w") as log:
        p=subprocess.Popen(argv+["run"],stdout=log,stderr=subprocess.STDOUT)
        try:
            wait_file(state/signal_name,p)
            real_child=ck.document(state/signal_name)[0]["pid"]
            cp=out/"period=201001/bucket=00/commit.json"
            original=stamp(cp)
            run(argv,"pause",0)
            assert p.wait(10)==3
        finally:
            terminate_if_running(p)
    phase="check" if kind=="slow_check" else "compute"
    interrupted=attempts(state,task,phase,1)
    assert interrupted["pid"]==real_child and interrupted["reason"] in {"OPERATOR_STOP"},interrupted
    first=run(argv,"resume",0)
    assert first["counts"]["passed"]==1 and stamp(cp)==original
    second=run(argv,"run",0)
    assert second["counts"]["passed"]==1 and stamp(cp)==original
    with sqlite3.connect((state/"pipeline.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
        row=db.execute("SELECT compute_attempts,check_attempts,compute_failures,check_failures FROM tasks").fetchone()
    if phase=="compute":
        assert row==(2,1,0,0)
        receipt=ck.document(out/"producer_attempts/002/complete.json")[0]
        assert (receipt["previous_committed"],receipt["new_committed"])==(1,0 if kind=="atomic_complete" else 2)
        quarantine=out/"retained_partial/compute-001/period=201001/bucket=01.pending/payload.json"
        assert quarantine.is_file() == (kind=="pause_compute")
    else:
        assert row==(1,2,0,0)
    return {"phase":phase,"interrupted_native_pid":real_child,"native_exit":interrupted["native_exit"],
            "old_commit_sha256":original,"attempt_counts":row,"second_run_new_attempts":0}


def transient_case(root,kind):
    state,out,task,argv=case(root,kind)
    status=run(argv,"run",0 if kind=="transient" else 1)
    first=attempts(state,task,"compute",1)
    second=attempts(state,task,"compute",2)
    assert first["native_exit"]==75 and not (state/"attempts"/task/"compute-003").exists()
    if kind=="transient":
        assert second["native_exit"]==0 and status["counts"]["passed"]==1
        r=ck.document(out/"producer_attempts/002/complete.json")[0]
        assert (r["previous_committed"],r["new_committed"])==(1,2)
    else:
        assert second["native_exit"]==75 and status["counts"]["failed"]==1
    return {"native_attempt_exits":[first["native_exit"],second["native_exit"]],"third_attempt":False}


def main():
    work=Path(tempfile.mkdtemp(prefix="synthetic_checkpoint_",dir=HERE))
    result=dict(pause_compute=paused_case(work/"compute","pause_compute"),
                pause_check=paused_case(work/"check","slow_check"),
                atomic_complete_adoption=paused_case(work/"atomic","atomic_complete"),
                bounded_retry=transient_case(work/"transient","transient"),
                retries_exhausted=transient_case(work/"exhausted","always_transient"))
    evidence=ck.final_write(HERE/"synthetic_checkpoint_verification.json",dict(pid=os.getpid(),cases=result,
                              actual_fiscal_formula_calls=0,original_real_state_access=False))
    shutil.rmtree(work)
    print(json.dumps(evidence,ensure_ascii=False))


if __name__=="__main__":
    main()
