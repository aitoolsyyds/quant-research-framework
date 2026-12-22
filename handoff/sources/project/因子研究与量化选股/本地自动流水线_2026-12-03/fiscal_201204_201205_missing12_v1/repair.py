"""Run the existing D111 prior-commit path for one interrupted fiscal pair."""
from argparse import ArgumentParser
from contextlib import ExitStack
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
import json
import os
import resource
import shutil
import signal
import subprocess
import sys

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
sys.path.insert(0,str(PIPE/"month61_autonomous_v1"))
from controls import MIB,STATE,doc,module,need,read
ARCHIVE=PIPE/"finite_fiscal_commit_adoption_v1"
sys.path.insert(0,str(ARCHIVE))
from adopt import Meter, recovery
sys.path.remove(str(ARCHIVE))

SCOPE="fiscal162.201204.201205"
REPAIR="fiscal162_repair.201204.201205"
PERIODS=["201204","201205"]
ROOT=PIPE/"adapters/runs"
PRIOR=ROOT/SCOPE
OUT=ROOT/REPAIR
PLAN=HERE/"prepared_plan.json"
POLICY=PIPE/"adapters/production_runtime_v1/queue_adoption_bundle_v2.json"
POLICY_SHA="a1ad8584cdbf74bbc33adfa3599acdb9d92c255933aa95019909594bed9a8e07"
ENTRY_SHA="1067561868aae3355ae716634d96567c99ac279431e732098dd1deb8de580645"
OLD=STATE/"attempts"/SCOPE/"compute-001"
EXPECTED={"201204":list(range(64)),"201205":list(range(52))}
SUFFIX={n for n in range(52,64)}
TABLES={"facts","envelopes","leaves","refs","versions","leaf_paths","version_paths"}


def existing():
    checker=module("_missing12_frozen_checker",PIPE/"adapters/check_fiscal.py",ENTRY_SHA,include=PIPE/"adapters")
    policy,allowed=checker.config(POLICY,POLICY_SHA,execution=True)
    batch,old,runtime,plans,_,fixed=checker.fiscal_context(allowed,PERIODS,execution=True)
    need(old.CAPS==dict(rss_bytes=4<<30,output_bytes=256*MIB,disk_reserve_bytes=8<<30,
                       prepared_bytes=350760923,prepared_objects=709,threads=2),"EXISTING_FISCAL_RESOURCE_LIMIT")
    return checker,policy,allowed,batch,old,runtime,plans,fixed


def inventory(env):
    verifier,policy,_,batch,old,runtime,plans,fixed=env
    produced,attempt=doc(PRIOR/"attempt.json")
    ended,terminal=doc(OLD/"exit.json")
    need(produced==dict(plan=policy,release=policy,pid=ended["pid"],origin="REAL") and
         ended["native_exit"]==-15 and ended["supervisor_exit"]==143 and ended["reason"]=="OPERATOR_STOP" and
         ended["phase"]=="compute" and not (PRIOR/"result.json").exists(),"EXACT_ORIGINAL_PAUSED_PRODUCER")
    commits={}
    old_keys=payload=control=0
    key_delta={}
    for month,p in plans.items():
        runtime.samples=runtime.sample_by_month[month]
        folder=PRIOR/f"period={month}"
        found=sorted(folder.glob("bucket=*/commit.json"))
        bucket=runtime.provider.bucket.layout(p)
        need([int(x.parent.name.split("=")[1]) for x in found]==EXPECTED[month] and len(bucket)==64,
             "ORIGINAL_116_RETAINED_BUCKETS")
        commits[month]=[]
        for f in found:
            _,ref=doc(f,cap=32*1024)
            c=batch.verified_commit(old,runtime,ref,p,"REAL",False,expected_dir=folder)
            old_keys+=c["keys"]
            payload+=sum(x["bytes"] for x in c["files"].values())
            control+=ref["bytes"]
            commits[month].append(ref)
        key_delta[month]={str(n):len(bucket[n])*162 for n in sorted(set(bucket)-set(EXPECTED[month]))}
    need(old_keys==684126 and payload==76418789 and fixed["calculation_plan"]["month_keys"]==757512 and
         set(map(int,key_delta["201205"]))==SUFFIX and not key_delta["201204"] and
         sum(key_delta["201205"].values())==73386,"FIXED_ONLY_MISSING_12_BUCKETS")
    return dict(task=REPAIR,original_task=SCOPE,prior=dict(directory=str(PRIOR),attempt=attempt,commits=commits,
          committed_bytes=payload+control),original_exit=terminal,adopted_policy=policy,
          old_payload_bytes=payload,retained_keys=old_keys,new_keys=73386,combined_keys=757512,
          keys_by_new_bucket=key_delta,independent_ready=fixed["independent_ready"],prespecified_samples=5832,
          output=str(OUT),producer_prepared_read_bytes=350760923,resource=old.CAPS,efficacy=False)


def bind(expected):
    env=existing()
    marker,ref=doc(PLAN,expected)
    need(marker==inventory(env),"EXACT_REPAIR_PLAN_AND_UNCHANGED_PRIOR")
    return env,marker,ref


class CommittedPaths:
    """For the existing checker, locate each committed bucket in its actual attempt."""
    def __init__(self,commits):
        self.commits=commits

    def __truediv__(self,bucket):
        return Path(self.commits[int(bucket.removeprefix("bucket="))]["path"]).parent


def partitions(plan,product):
    commits={}
    facts=[]
    for period in PERIODS:
        summary=product["months"][period]
        need(summary["retained_buckets"]==len(EXPECTED[period]) and
             summary["new_buckets"]==64-len(EXPECTED[period]) and len(summary["buckets"])==64,"REPAIRED_PAIR_CLOSURE")
        commits[period]={}
        for n,item in enumerate(summary["buckets"]):
            cp=item["commit"]
            old=n in EXPECTED[period]
            expected=plan["prior"]["commits"][period][n] if old else read(OUT/f"period={period}"/f"bucket={n:02}"/"commit.json")[0]
            need(cp==expected and item["bucket"]==n and
                 Path(cp["path"])==(PRIOR if old else OUT)/f"period={period}"/f"bucket={n:02}"/"commit.json",
                 "COMBINED_PARTITION_OWNER_AND_BLOB_PIN")
            c,_=doc(Path(cp["path"]),cp,cap=32*1024)
            need(set(c["files"])==TABLES and c["keys"]==item["keys"] and c["samples"]==item["sample_keys"] and
                 c["period"]==period and c["bucket"]==n,"COMBINED_PARTITION_MANIFEST")
            if not old:
                need(c["keys"]==plan["keys_by_new_bucket"][period][str(n)],"MISSING_SCOPE_KEY_DRIFT")
            commits[period][n]=cp
            facts.extend(c["files"].values())
    need(len(facts)==896 and sum(x["keys"] for x in product["months"].values())==plan["combined_keys"],"COMBINED_PAIR_128_BUCKETS")
    return commits,facts


def compute(env,plan,ref):
    _,policy,_,batch,old,runtime,plans,_=env
    clone=runtime.provider.d92.clone
    check_prior=clone(batch.collect_prior,HERE=ROOT)
    authority=(ref,dict(independent_ready=plan["independent_ready"],prepared_passes=1,prior=plan["prior"]),policy)
    existing_run=clone(batch.real,HERE=ROOT,collect_prior=check_prior,authorize=lambda *args:authority)
    existing_run(SimpleNamespace(out=OUT),old,runtime,plans,None)
    data,produced=doc(OUT/"result.json")
    need(data["prepared_objects"]==709 and data["prepared_bytes"]==350760923 and data["keys"]==plan["combined_keys"] and
         data["effects"] is False,"EXACTLY_ONE_NORMAL_PREPARED_PASS")
    commits,_=partitions(plan,data)
    need(not (OUT/"period=201204").exists() and
         {p.name for p in (OUT/"period=201205").iterdir()}=={f"bucket={i:02d}" for i in SUFFIX},
         "ONLY_THE_TWELVE_NEW_COMPUTED_BUCKETS")
    recovery.save(HERE/"produced.json",task=REPAIR,producer_pid=os.getpid(),result=produced,
                  new_buckets=sorted(SUFFIX),bound_plan=ref,original_task=SCOPE,existing_buckets=116,
                  original_exit=plan["original_exit"],keys=plan["combined_keys"])


def verify(env,plan,ref):
    checker,_,policy,_,_,_,_,fixed=env
    terminal,terminal_pin=doc(HERE/"compute_native_exit.json")
    produced,produced_pin=doc(HERE/"produced.json")
    attempt,attempt_pin=doc(OUT/"attempt.json")
    need(terminal["native_exit"]==0 and terminal["pid"]==produced["producer_pid"]==attempt["pid"] and
         attempt["release"]==produced["bound_plan"]==ref and produced["original_exit"]==plan["original_exit"],
         "REQUIRE_ACTUAL_REPAIR_PRODUCER_NATIVE_EXIT")
    value,result=doc(OUT/"result.json",produced["result"])
    commits,facts=partitions(plan,value)
    answers=[]
    for period,pin in plan["independent_ready"].items():
        oracle=checker.read_ref(pin)["months"][period]
        answers.append(oracle["expected_rows"])
    meter=Meter(facts,answers)
    import pyarrow as pa
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    k=checker.comparator(policy)
    checker.checked=meter.checked
    checks=[]
    for period in PERIODS:
        data=checker.compare_month(k,period,CommittedPaths(commits[period]),
            fixed["calculation_plan"]["months"][period],plan["independent_ready"][period],commits[period])
        need(data["keys"]==value["months"][period]["keys"] and dict(data["states"])==value["months"][period]["states"] and
             data["independent_cases"]==2916 and data["difference_count"]==0,"FULL_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC")
        checks.append(data)
    readback=meter.complete()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=="darwin" else 1024)
    need(rss<=2<<30,"EXISTING_INDEPENDENT_COMPARISON_RSS_CAP")
    recovery.save(HERE/"independent_check.json",task=REPAIR,original_task=SCOPE,status="passed",
                  checker_pid=os.getpid(),original_actual_native_exit=-15,original_exit=plan["original_exit"],
                  archive_binding=ref,compute_native_exit=terminal_pin,proofs=[produced_pin,attempt_pin,result],
                  prior_commits=116,new_commits=12,full_keys=757512,numeric_cases=5832,
                  retained_keys=684126,new_keys=73386,physical_readback=readback,peak_rss=rss,
                  periods=checks,partitions=commits,validation_only=True)


def run(expected):
    env,plan,ref=bind(expected)
    ctx=recovery.context()
    core=ctx["core"]
    root=ctx["root"]
    t=monotonic()
    with ExitStack() as held:
        with core.state.conductor(root):
            held.enter_context(core.state.owner(root))
            rows,owner,paused,generation=recovery.snapshot(core,root)
            need(not paused and not recovery.matching(core,owner) and
                 not any(x["state"] in ("running","checking") for x in rows.values()),"NATIVE_QUEUE_MUST_HAVE_RELEASED_ROLES")
            row=rows[SCOPE]
            need(row["state"]=="blocked" and row["compute_attempts"]==1 and row["check_attempts"]==0 and
                 row["reason"]=="EXISTING_OUTPUT_REQUIRES_ADOPTION_OR_OWNED_CHECKPOINT" and
                 row["identity"]==ctx["plan"][SCOPE]["identity"],"PRESERVE_ORIGINAL_BLOCKED_HISTORICAL_ROW")
            free=shutil.disk_usage(root).free
            available=core.memory_available()
            need(free>=plan["resource"]["disk_reserve_bytes"]+plan["resource"]["output_bytes"],
                 "ORIGINAL_DISK_RESERVE")
            need(available>=plan["resource"]["rss_bytes"],"ORIGINAL_FISCAL_RAM_ADMISSION")
            print(json.dumps(dict(task=REPAIR,phase="start",pid=os.getpid(),disk_free_bytes=free,
                  admitted_ram_bytes=available,own_rss_cap=plan["resource"]["rss_bytes"],effects=False)),flush=True)
        for phase in ("compute","check"):
            cmd=[sys.executable,"-B","-u",str(HERE/"repair.py"),phase,expected]
            started=monotonic()
            print(json.dumps(dict(task=REPAIR,stage=phase,command=cmd),ensure_ascii=False),flush=True)
            pid,code,why=recovery.native_wait(cmd,HERE/(phase+".log"),3600)
            recovery.save(HERE/(phase+"_native_exit.json"),task=REPAIR,pid=pid,native_exit=code,
                          wait_stop=why,elapsed_sec=monotonic()-started,command=cmd)
            need(code==0 and why is None,"UNEXPECTED_NATIVE_TERMINAL_"+phase)
        cert,check=doc(HERE/"independent_check.json")
        print(json.dumps(dict(task=REPAIR,accepted=check,elapsed_sec=monotonic()-t,old_buckets=116,new_buckets=12,
           full_keys=cert["full_keys"],sample=cert["numeric_cases"],effects=False),ensure_ascii=False),flush=True)


def main():
    parser=ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("plan","run","compute","check"))
    parser.add_argument("sha256",nargs="?")
    a=parser.parse_args()
    if a.mode=="plan":
        from controls import publish
        print(json.dumps(publish(PLAN,inventory(existing())),ensure_ascii=False),flush=True)
    elif a.mode=="run":
        def requested_stop(signum,_frame):
            raise InterruptedError(f"FISCAL_REPAIR_STOP_REQUESTED_{signum}")
        for sig in (signal.SIGHUP,signal.SIGINT,signal.SIGTERM):
            signal.signal(sig,requested_stop)
        run(a.sha256)
    else:
        env,plan,ref=bind(a.sha256)
        (compute if a.mode=="compute" else verify)(env,plan,ref)


if __name__=="__main__":
    main()
