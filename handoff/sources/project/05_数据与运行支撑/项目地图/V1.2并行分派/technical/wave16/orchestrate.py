"""Run only the four bounded pairs that bring Wave15 and Wave16 to five pairs."""
from datetime import datetime, timezone
import fcntl
from hashlib import file_digest
import json
import os
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PY = PROJECT / ".venv-qlib/bin/python"
ORDERS = (("hot", "cold"), ("cold", "hot"), ("hot", "cold"), ("cold", "hot"))
WAVE15_SHA = "156e6f753713f3583dbe6512ad98eb9e3090deb162167d76f5ef3ecc34390b9d"


def utc():
    return datetime.now(timezone.utc).isoformat()


def atomic_create(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2)
        stream.write("\n")


def call(pair, name, script, *arguments):
    argv = [str(PY), "-B", "-u", str(HERE / script), *arguments]
    started = utc()
    result = subprocess.run(argv, cwd=PROJECT, env=os.environ | {"WAVE16_PAIR_DIR":str(pair)}, check=False)
    with (pair / "PARENT_WAIT.jsonl").open("a") as stream:
        stream.write(json.dumps(dict(name=name, argv=argv, exit=result.returncode, at=utc(), started_at=started),
                                ensure_ascii=False,sort_keys=True)+"\n")
        stream.flush()
        os.fsync(stream.fileno())
    return result.returncode


def main():
    first = HERE.parent / "wave15/RESULT.json"
    with first.open("rb") as stream:
        if file_digest(stream, "sha256").hexdigest() != WAVE15_SHA:
            raise ValueError("EXACT_WAVE15_PASS_RECEIPT")
    with (HERE / "runner.lock").open("a+b") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        plan_path=HERE / "PLAN.json"
        atomic_create(plan_path,dict(status="STARTED",owner_pid=os.getpid(),at=utc(), prior_wave15_sha256=WAVE15_SHA,
                      orders={f"pair_{i:02d}":order for i,order in enumerate(ORDERS,2)},
                      output="exclusive new private pair directories",shared_production_lock_attempts=0))
        for i,order in enumerate(ORDERS,2):
            pair=HERE/f"pair_{i:02d}"
            pair.mkdir()
            atomic_create(pair / "ORDER.json",dict(pair=pair.name,order=order,created_at=utc(),driver_pid=os.getpid()))
            steps=[]
            for case in order:
                steps.extend(((case+"_prepare","managed.py",case+"_prepare","stage.py","prepare",case),
                              (case+"_phase","managed.py",case+"_phase","stage.py","phase",case)))
            steps.extend((("pair_readback","managed.py","pair_readback","verify.py","compare"),
                          ("original_b","managed.py","original_b","b_readonly.py"),
                          ("finalize","verify.py","finalize")))
            for name,script,*args in steps:
                rc=call(pair,name,script,*args)
                if rc:
                    atomic_create(HERE/"DRIVER_RESULT.json",dict(status="ISSUES",pair=pair.name,step=name,
                                  wrapper_exit=rc,at=utc(),prior_successful_pairs=i-1))
                    return rc
            print(f"{pair.name} complete",flush=True)
        atomic_create(HERE/"DRIVER_RESULT.json",dict(status="PASS",new_pairs=len(ORDERS),cumulative_pairs=1+len(ORDERS),at=utc()))
        return 0


if __name__=="__main__":
    raise SystemExit(main())
