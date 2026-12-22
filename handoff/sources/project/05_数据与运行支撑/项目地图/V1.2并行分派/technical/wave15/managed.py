"""Bound a single isolated worker. Never acquire a shared lease."""
from time import monotonic,sleep
import subprocess
from datetime import datetime, timezone
from shared import *

ENV=("OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","POLARS_MAX_THREADS","MKL_NUM_THREADS","VECLIB_MAXIMUM_THREADS",
     "NUMEXPR_NUM_THREADS","ARROW_NUM_THREADS")


def pressure():
    value=subprocess.run(["/usr/sbin/sysctl","-n","kern.memorystatus_vm_pressure_level"],
                         capture_output=True,text=True,check=False)
    return int(value.stdout.strip()) if value.returncode==0 and value.stdout.strip().isdigit() else None


def call(case,filename,*args):
    folder=HERE/"runs"
    folder.mkdir(exist_ok=True)
    log=folder/(case+".stdout")
    err=folder/(case+".stderr")
    argv=[str(PY),"-B","-u",str(HERE/filename),*args]
    opened=monotonic()
    rss=0
    halted=None
    start=pressure()
    recent=start
    started_at=datetime.now(timezone.utc).isoformat()
    next_pressure_check=opened+5
    with log.open("xb") as f,err.open("xb") as e:
        if start is None or start>1 or shutil.disk_usage(HERE).free<1<<30:
            witness=write(folder/(case+".json"),dict(case=case,argv=argv,pid=None,exit=None,
                watchdog="HOST_CAPACITY_PRESTART",initial_vm_pressure=start,free_bytes=shutil.disk_usage(HERE).free,
                started_at=started_at,stdout=pin(log),stderr=pin(err)))
            print(wire(witness).decode(),flush=True)
            return 75
        cmd=subprocess.Popen(argv,cwd=ROOT,stdout=f,stderr=e,
                             env=os.environ|{k:"2" for k in ENV}|{"PYTHONDONTWRITEBYTECODE":"1"})
        while cmd.poll() is None:
            sample=subprocess.run(["ps","-o","rss=","-p",str(cmd.pid)],capture_output=True,text=True,check=False)
            raw=sample.stdout.strip()
            if raw.isdigit():
                rss=max(rss,int(raw)*1024)
            if rss>=MAX_RSS or monotonic()-opened>WALL_LIMIT:
                halted="PRIVATE_CASE_RESOURCE_CAP"
                cmd.kill()
                break
            if monotonic()>=next_pressure_check:
                recent=pressure()
                if recent is not None and recent>=4:
                    halted="HOST_MEMORY_PRESSURE_CRITICAL"
                    cmd.kill()
                    break
                next_pressure_check=monotonic()+5
            sleep(.5)
        rc=cmd.wait()
    witness=write(folder/(case+".json"),dict(case=case,argv=argv,pid=cmd.pid,exit=rc,elapsed_s=monotonic()-opened,
          max_sampled_worker_rss=rss,watchdog=halted,stdout=pin(log),stderr=pin(err),started_at=started_at,
          ended_at=datetime.now(timezone.utc).isoformat(),initial_vm_pressure=start,last_sampled_vm_pressure=recent,
          thread_environment={k:2 for k in ENV},memory_cap_bytes=MAX_RSS))
    print(wire(witness).decode(),flush=True)
    return rc


if __name__=="__main__":
    raise SystemExit(call(*sys.argv[1:]))
