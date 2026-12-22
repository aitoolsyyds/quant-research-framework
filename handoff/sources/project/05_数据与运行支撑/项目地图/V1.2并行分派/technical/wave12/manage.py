"""One short private process at a time, with wall and RSS limits."""
from time import monotonic,sleep
import subprocess

from support import *

OUT=HERE/"runs"
ENV_KEYS=("OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","POLARS_MAX_THREADS","MKL_NUM_THREADS",
          "VECLIB_MAXIMUM_THREADS","NUMEXPR_NUM_THREADS","ARROW_NUM_THREADS")


def call(mode,*tail):
    args=[str(PY),"-B","-u",str(HERE/"trial.py"),mode,*tail]
    out=OUT/(mode+"-stdout")
    err=OUT/(mode+"-stderr")
    reason=None
    elapsed=monotonic()
    high=0
    with out.open("xb") as stdout,err.open("xb") as stderr:
        child=subprocess.Popen(args,env=os.environ | {key:"2" for key in ENV_KEYS},cwd=ROOT,stdout=stdout,stderr=stderr)
        while child.poll() is None:
            proc=subprocess.run(["ps","-o","rss=","-p",str(child.pid)],capture_output=True,text=True,check=False)
            value=proc.stdout.strip()
            if value.isdigit():
                high=max(high,int(value)*1024)
            if high>=MAX_RSS or monotonic()-elapsed>120:
                reason="RSS_OR_120S_CAP"
                child.kill()
                break
            sleep(.4)
        exitcode=child.wait()
    root=HERE/(mode.upper()+"_CHECKPOINT.json")
    evidence=save(OUT/(mode+"-exit.json"),dict(argv=args,pid=child.pid,exit=exitcode,reason=reason,
          stdout=pin(out),stderr=pin(err),checkpoint=pin(root) if root.exists() else None,
          maximum_sampled_rss=high,end_to_end_wall_s=monotonic()-elapsed))
    print(wire(evidence).decode(),flush=True)
    need(exitcode==0,"BOUNDED_EXECUTION_FAILED "+mode)
    return load(root)


if __name__=="__main__":
    OUT.mkdir(exist_ok=True)
    if sys.argv[1]=="producer":
        call("producer")
    elif sys.argv[1]=="rest":
        trusted=load(HERE/"PRODUCER_CHECKPOINT.json")["active_result"]["manifest"]["sha256"]
        for command in ("restore","extra_rejections","repeat_publish","rollback"):
            existing=OUT/(command+"-exit.json")
            if existing.is_file():
                prior=load(existing)
                need(prior["exit"]==0 and prior["checkpoint"],"RETRY_REQUIRES_SEPARATE_FAILURE_EVIDENCE")
                check_pin(prior["checkpoint"],HERE/(command.upper()+"_CHECKPOINT.json"))
                continue
            call(command,trusted)
    else:
        raise ValueError("BOUNDED_ROLE")
