"""One worker at a time, measured with bounded resources and exclusive receipts."""
import subprocess
from time import monotonic,sleep
from shared import *

ENV_KEYS=("OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","POLARS_MAX_THREADS","MKL_NUM_THREADS",
          "VECLIB_MAXIMUM_THREADS","NUMEXPR_NUM_THREADS","ARROW_NUM_THREADS")
LOGS=HERE/"runs"


def call(case):
    result=HERE/"attempts"/case/"RESULT.json"
    rec=LOGS/(case+"-exit.json")
    if rec.exists():
        saved=read(rec)
        need(saved["exit"]==0 and match(saved["result"],result)==result,"ALREADY_FAILED_MUST_RETAIN_EVIDENCE")
        return
    argv=[str(PY),"-B","-u",str(HERE/"native_trial.py"),case]
    start=monotonic()
    stdout=LOGS/(case+"-stdout")
    stderr=LOGS/(case+"-stderr")
    peak=0
    limit=None
    with stdout.open("xb") as out,stderr.open("xb") as err:
        proc=subprocess.Popen(argv,cwd=ROOT,stdout=out,stderr=err,env=os.environ | {k:"2" for k in ENV_KEYS})
        while proc.poll() is None:
            ps=subprocess.run(["ps","-o","rss=","-p",str(proc.pid)],capture_output=True,text=True,check=False)
            rss=ps.stdout.strip()
            if rss.isdigit():
                peak=max(peak,int(rss)*1024)
            if peak>=MAX_RSS or monotonic()-start>SECONDS:
                limit="SINGLE_CHILD_RSS_OR_WALL_LIMIT"
                proc.kill()
                break
            sleep(.4)
        exitcode=proc.wait()
    witness=write(rec,dict(argv=argv,wall_s=monotonic()-start,pid=proc.pid,peak_worker_rss=peak,exit=exitcode,limit=limit,
                          stdout=pin(stdout),stderr=pin(stderr),result=pin(result) if result.is_file() else None))
    print(wire(witness).decode(),flush=True)
    need(exitcode==0,"PRIVATE_NATIVE_TRIAL_FAILED "+case)


if __name__=="__main__":
    LOGS.mkdir(exist_ok=True)
    roles=sys.argv[1:]
    need(all(case in {"cold_start","cold_244","hot_244","damaged_240","older_240"} for case in roles),"EXACT_MEASURED_SCOPE")
    for case in roles:
        call(case)
