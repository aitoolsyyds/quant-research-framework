"""Alternating short-boundary A/B runs with exact result and resource checks."""
from pathlib import Path
from statistics import median
import subprocess
from time import monotonic,sleep

from common import *

ENV_THREADS=("OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","POLARS_MAX_THREADS","MKL_NUM_THREADS",
             "VECLIB_MAXIMUM_THREADS","NUMEXPR_NUM_THREADS","ARROW_NUM_THREADS")
LOG=HERE/"evidence"


def run_once(mode,edition,name):
    args=([str(PY),"-B","-u",str(HERE/"attribution.py")] if mode=="attribution"
          else [str(PY),"-B","-u",str(HERE/"run.py"),mode,edition,name])
    env=os.environ.copy() | {key:"2" for key in ENV_THREADS}
    out=LOG/(name+".stdout")
    err=LOG/(name+".stderr")
    reason=None
    rss=0
    start=monotonic()
    with out.open("xb") as stdout,err.open("xb") as stderr:
        proc=subprocess.Popen(args,cwd=ROOT,stdout=stdout,stderr=stderr,env=env)
        while proc.poll() is None:
            sampled=subprocess.run(["ps","-o","rss=","-p",str(proc.pid)],capture_output=True,text=True,check=False)
            value=sampled.stdout.strip()
            if value.isdigit():
                rss=max(rss,int(value)*1024)
            if rss>=MAX_RSS or monotonic()-start>WALL_SECONDS:
                reason="SAMPLED_RSS_CAP" if rss>=MAX_RSS else "BOUNDED_WALL_LIMIT"
                proc.kill()
                break
            sleep(0.35)
        exitcode=proc.wait()
    result=(HERE/"ATTRIBUTION.json" if mode=="attribution" else HERE/"runs"/name/"RESULT.json")
    witness=save(LOG/(name+".json"),dict(args=args,pid=proc.pid,exit=exitcode,reason=reason,observed_peak_rss=rss,
         stdout=pin(out),stderr=pin(err),machine_total_wall_s=monotonic()-start,result=pin(result) if result.is_file() else None))
    need(exitcode==0 and result.is_file(),"BOUNDED_ATTEMPT_FAILED "+witness["path"])
    return dict(witness=witness,result=load(result))


def equal(a,b,fields):
    need(all(a["result"]["data"][k]==b["result"]["data"][k] for k in fields),"A_B_CANONICAL_OR_OUTPUT_DRIFT")


def metrics(rows,key):
    values=[r["result"]["data"][key] for r in rows]
    return dict(median=median(values),range=[min(values),max(values)],values=values)


def main():
    LOG.mkdir(exist_ok=True)
    which=sys.argv[1]
    if which=="attribution":
        row=run_once("attribution","baseline","one_endpoint_attribution")
        print(raw(row["witness"]).decode())
        return
    if which=="profiles_finite":
        for edition in ("baseline","candidate"):
            row=run_once("profile_finite",edition,"profile_finite_"+edition)
            print(raw(row["witness"]).decode())
        return
    if which in {"short","warm"}:
        from itertools import cycle
        repeats=5
        mode="warm" if which=="warm" else "endpoint"
        timing={label:[] for label in ("baseline","candidate")}
        order=[]
        bound_load_start=subprocess.check_output(["uptime"],text=True).strip()
        sequence=cycle((("baseline","candidate"),("candidate","baseline")))
        for i in range(repeats):
            pair=next(sequence)
            step={}
            for edition in pair:
                attempt=run_once(mode,edition,f"{mode}_{i+1}_{edition}")
                timing[edition].append(attempt)
                step[edition]=attempt
                order.append(attempt["witness"])
            equal(step["baseline"],step["candidate"],("keys","canonical","states","fixed_scope_cache"))
        check={}
        for mode in (("cases","block") if which=="short" else ()):
            check[mode]={edition:run_once(mode,edition,mode+"_"+edition) for edition in ("baseline","candidate")}
            a,b=check[mode].values()
            if mode=="cases":
                need(a["result"]["data"]==b["result"]["data"],"MISSING_LATE_OR_MULTI_ENDPOINT_DRIFT")
            else:
                equal(a,b,("comparison","offset","result"))
        bound_load_end=subprocess.check_output(["uptime"],text=True).strip()
        profile={x:pin(HERE/"runs"/("profile_finite_"+x)/"RESULT.json") for x in ("baseline","candidate")}
        evidence=save(HERE/("BENCHMARK.json" if which=="short" else "WARM_BENCHMARK.json"),dict(status="COMPLETE_SHORT_NATIVE_AB",setup=dict(openmp_threads=2,
             max_rss=MAX_RSS,case_timeout_s=WALL_SECONDS,concurrency=1,bounds=("One untimed finite endpoint, then one 209-component timed finite endpoint." if which=="warm" else "One 209-component finite endpoint per timing; one full native four-session block per edition.")),
             machine_load=[bound_load_start,bound_load_end],order=order,profiles=profile,
             repeats=repeats,timed_endpoints={key:dict(wall=metrics(v,"timed_wall_s"),cpu=metrics(v,"timed_cpu_s"))
                    for key,v in timing.items()},paired_deltas_wall=[a["result"]["data"]["timed_wall_s"]-
                        b["result"]["data"]["timed_wall_s"] for a,b in zip(timing["baseline"],timing["candidate"],strict=True)],
             verified_finite_rows_per_endpoint=209,isolated_runs=check,official_lock_used=False,raw_prepared_price_open_count=0))
        print(raw(evidence).decode())
        return
    raise ValueError("PROFILE_OR_SHORT_REQUIRED")


if __name__=="__main__":
    main()
