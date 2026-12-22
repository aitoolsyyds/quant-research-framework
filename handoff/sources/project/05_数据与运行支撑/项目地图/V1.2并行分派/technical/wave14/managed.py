"""Bound a single isolated worker. Never acquire a shared lease."""
from time import monotonic,sleep
import subprocess
from shared import *

ENV=("OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","POLARS_MAX_THREADS","MKL_NUM_THREADS","VECLIB_MAXIMUM_THREADS",
     "NUMEXPR_NUM_THREADS","ARROW_NUM_THREADS")


def call(case,filename,*args):
    folder=HERE/"runs"
    folder.mkdir(exist_ok=True)
    log=folder/(case+".stdout")
    err=folder/(case+".stderr")
    argv=[str(PY),"-B","-u",str(HERE/filename),*args]
    opened=monotonic()
    rss=0
    halted=None
    with log.open("xb") as f,err.open("xb") as e:
        cmd=subprocess.Popen(argv,cwd=ROOT,stdout=f,stderr=e,env=os.environ|{k:"2" for k in ENV})
        while cmd.poll() is None:
            sample=subprocess.run(["ps","-o","rss=","-p",str(cmd.pid)],capture_output=True,text=True,check=False)
            raw=sample.stdout.strip()
            if raw.isdigit():
                rss=max(rss,int(raw)*1024)
            if rss>=MAX_RSS or monotonic()-opened>WALL_LIMIT:
                halted="PRIVATE_CASE_RESOURCE_CAP"
                cmd.kill()
                break
            sleep(.5)
        rc=cmd.wait()
    witness=write(folder/(case+".json"),dict(case=case,argv=argv,pid=cmd.pid,exit=rc,elapsed_s=monotonic()-opened,
          max_sampled_worker_rss=rss,watchdog=halted,stdout=pin(log),stderr=pin(err)))
    print(wire(witness).decode(),flush=True)
    return rc


if __name__=="__main__":
    raise SystemExit(call(*sys.argv[1:]))
