"""Inject a cross-process rendezvous at the actual scheduler boundary."""
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from types import SimpleNamespace

def read(path):
    return json.loads(path.read_bytes())

def wait(check, timeout=12):
    stop = time.monotonic() + timeout
    while not check():
        if time.monotonic() >= stop:
            raise RuntimeError("SYNTHETIC_RACE_RENDEZVOUS_TIMEOUT")
        time.sleep(.009)

def ordinary_process_state(pid):
    return subprocess.run(["/bin/ps","-p",str(pid),"-o","state="],capture_output=True,text=True).stdout.strip()

def main():
    mode, scheduler, case, action = sys.argv[1:]
    case = Path(case)
    scheduler = Path(scheduler)
    sys.path.insert(0,str(scheduler))
    import pipeline

    entered = case/"race_entered.json"
    release = case/"race_release"
    state = case/"state"
    checkpoint = state/"attempts"/"finished"/"compute-001"

    def rendezvous(record):
        with entered.open("x") as f:
            json.dump(record,f)
        wait(release.is_file)

    if mode == "pre_resume_commit":
        old = pipeline.state.request_resume
        def request(db, generation):
            if not entered.exists():
                rendezvous({"generation_selected":generation})
            return old(db,generation)
        pipeline.state.request_resume = request
    elif mode == "during_restore_readback":
        old = pipeline.verify_stored
        def verify(row,node,root):
            out = old(row,node,root)
            if not entered.exists():
                rendezvous({"task":row["id"],"receipt":row["receipt"]})
            return out
        pipeline.verify_stored = verify
    elif mode == "completion_same_round":
        def sleep(seconds):
            if not entered.exists() and checkpoint.is_dir():
                wait(lambda:(checkpoint/"worker_completed.json").is_file())
                completed=read(checkpoint/"worker_completed.json")
                wait(lambda: not ordinary_process_state(completed["pid"]).strip()
                     or ordinary_process_state(completed["pid"]).startswith("Z"))
                with sqlite3.connect((state/"pipeline.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
                    row=db.execute("SELECT state,phase,calculated FROM tasks WHERE id='finished'").fetchone()
                if completed["native_exit"] != 0 or row != ("running","compute",0):
                    raise RuntimeError(f"FIXTURE_DID_NOT_REACH_UNSETTLED_EXIT_ZERO: {row}")
                rendezvous(completed|{"pre_settlement":list(row)})
            time.sleep(seconds)
        pipeline.time=SimpleNamespace(monotonic=time.monotonic,sleep=sleep)
    else:
        raise ValueError("UNKNOWN_RACE_PROBE")

    sys.argv=[str(scheduler/"pipeline.py"),"--config",str(case/"config.json"),
              "--policy",str(case/"policy.json"),action]
    return pipeline.main()

if __name__ == "__main__":
    sys.exit(main())
