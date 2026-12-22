"""Exercise native scheduler interruption, lease and resume against an inert committed prefix."""
import fcntl
import os
import signal
import subprocess
import sys
import time

from common import *
from operate import CLASSES, command

EVIDENCE=HERE/"checkpoint_rehearsal"
STORE=EVIDENCE/"state"
ROOT_OUT=EVIDENCE/"outputs"
OUT=ROOT_OUT/"inert_commits"
TASK_ID="price265_v3_checkpoint_mechanics_fixture"
FIRST=OUT/"block_248.json"
READY=OUT/"READY.json"


def fixture_worker(role, out):
    need(out==OUT and os.environ.get("PIPELINE_TASK_ID")==TASK_ID,"FIXTURE_ONLY")
    if role=="compute":
        mode=os.environ["PIPELINE_RUN_MODE"]
        if mode=="fresh":
            out.mkdir()
            write(FIRST,{"inert_commit_of_four_dates":True})
            while True:
                signal.pause()
        need(mode=="checkpoint" and read(FIRST)=={"inert_commit_of_four_dates":True},"EXISTING_PREFIX")
        first=pin(FIRST)
        second=write(OUT/"block_244.json",dict(second=True,previous=first))
        write(READY,dict(commit=[first,second]))
    else:
        evidence=pin(READY)
        for ref in read(READY)["commit"]:
            match(ref)
        path=Path(os.environ["PIPELINE_RECEIPT"])
        count=lambda mode:dict(mode=mode,checked=2,expected=2,differences=0)
        write(path,dict(schema_version=1,task_id=TASK_ID,task_identity=os.environ["PIPELINE_TASK_IDENTITY"],
                        complete=True,status="passed",scope=STAGE | dict(family="PRICE265"),
                        observed=dict(versions={"fixture":"checkpoint-mechanics"},pins=[evidence],
                                      counts=dict(structure=count("full"),numeric=count("prespecified_sample"))),
                        comparison=dict(mode="exact",passed=True),limitations=["Inert scheduler mechanics fixture only."],
                        artifacts=[evidence]))


def scheduler_control():
    entries=[]
    commands={}
    for role in ("compute","check"):
        prefix=[str(PY),"-B","-u",str(Path(__file__).resolve())]
        tail=["worker",role,str(OUT)]
        commands[role]=prefix+tail
        entry=dict(role=role,argv_prefix=prefix,tail_regex=[re.escape(x) for x in tail],cwd=str(ROOT),
                   pins=[pin(PY),pin(Path(__file__).resolve()),pin(HERE/"common.py")],
                   limits=dict(rss_bytes=1<<30,threads=2,output_bytes=256<<20,timeout_seconds=30),
                   checkpoint_safe=role=="compute",output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        if role=="compute":
            entry["output_args"]=[2]
        entries.append(entry)
    resources=dict(production_slots=1,comparison_slots=1,min_free_disk_bytes=8<<30,memory_budget_bytes=2<<30,
                   classes=CLASSES,log_bytes=1<<20)
    cfg=EVIDENCE/"CONFIG.json"; policy=EVIDENCE/"POLICY.json"
    write(cfg,STAGE | dict(resource_limits=resources,tasks=[dict(id=TASK_ID,family="PRICE265",dependencies=[],
          command=commands["compute"],check_command=commands["check"],cwd=str(ROOT),inputs=[],
          outputs=[str(OUT)],resume_policy="checkpoint",resource_class="production",
          check_resource_class="comparison",timeout_seconds=30,max_attempts=1)]))
    write(policy,STAGE | dict(state_dir=str(STORE),output_roots=[str(ROOT_OUT)],entries=entries))
    return cfg,policy


def rehearse():
    ROOT_OUT.mkdir(parents=True)
    cfg,pol=scheduler_control()
    invocations=[]
    fixture_lock=EVIDENCE/"local_lease"
    with fixture_lock.open("a") as f:
        fd=f.fileno()
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        lease=["--production-lease-fd",str(fd),"--production-lease-path",str(fixture_lock)]
        run=command(cfg,pol,"run")+lease
        logfile=EVIDENCE/"run_interrupted.log"
        with logfile.open("xb") as log:
            proc=subprocess.Popen(run,stdout=log,stderr=subprocess.STDOUT,pass_fds=(fd,))
            try:
                deadline=time.monotonic()+20
                while not FIRST.is_file() and proc.poll() is None and time.monotonic()<deadline:
                    time.sleep(0.06)
                need(FIRST.is_file() and proc.poll() is None,"FIRST_COMMIT_BEFORE_INTERRUPT")
                before=pin(FIRST)
                proc.send_signal(signal.SIGTERM)
                first_exit=proc.wait(timeout=20)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=20)
        invocations.append(dict(argv=run,exit=first_exit,stdout=pin(logfile)))
        need(first_exit==130 and not READY.exists(),"ORIGINAL_INTERRUPTED_EXIT_WITH_PREFIX")
        for ordinal in (1,2):
            argv=command(cfg,pol,"resume")+lease
            logfile=EVIDENCE/f"resume_{ordinal}.log"
            with logfile.open("xb") as log:
                settled=subprocess.run(argv,stdout=log,stderr=subprocess.STDOUT,pass_fds=(fd,),timeout=20,check=False)
            invocations.append(dict(argv=argv,exit=settled.returncode,stdout=pin(logfile)))
            need(settled.returncode==0 and pin(FIRST)==before,"PID_REUSED_OR_COMMIT_DRIFT")
    proofs=[pin(x) for x in sorted((STORE/"attempts"/TASK_ID).glob("*/exit.json"))]
    need(len(proofs)==3 and read(Path(proofs[-1]["path"]))["mode"]=="checkpoint","ORIGINAL_ATTEMPT_PROOFS")
    write(EVIDENCE/"RESULT.json",dict(status="ORIGINAL_SCHEDULER_INTERRUPTED_RESUMED_IDEMPOTENT",
          invocations=invocations,proofs=proofs,first_commit=before,ready=pin(READY),
          no_duplicated_worker_on_second_resume=True,price_formula_invocations=0,real_shared_lock_used=False))


if __name__=="__main__":
    if sys.argv[1:2]==["worker"]:
        fixture_worker(sys.argv[2],Path(sys.argv[3]))
    else:
        rehearse()
