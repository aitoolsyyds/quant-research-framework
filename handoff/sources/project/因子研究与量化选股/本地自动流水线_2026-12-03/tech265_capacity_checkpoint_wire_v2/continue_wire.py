"""Reuse the native checkpoint supervisor with the wire-backed transcript codec."""
from hashlib import sha256
from pathlib import Path
import fcntl
import os
import signal
import shutil
import sys
import time

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
sys.path.insert(0,str(ROOT/"tech265_capacity_checkpoint_resume_v1"))
import continue_once as base

PRIOR=base.HERE
base.HERE=HERE


def preflight():
    first=base.doc(PRIOR/"DETACHED_LAUNCH.json")
    failed=base.doc(PRIOR/"900002_compute.exit.json")
    base.require(failed["reason"]=="WORKER_GROUP_RSS_CAP" and failed["native_exit"]==-15 and
                 all(base.process_identity(pid) is None for pid in (first["supervisor_pid"],failed["pid"],failed["supervisor_pid"])),
                 "first checkpoint attempt must be stopped")
    state,node,out,frozen=base.preflight()
    original=base.doc(PRIOR/"PREFLIGHT.json")["original_commits"]
    base.require(frozen==original and shutil.disk_usage(HERE).free>=8*base.GIB+3*256*(1<<20),"checkpoint pins or disk")
    return state,node,out,frozen


def main():
    for sig in (signal.SIGINT,signal.SIGTERM,signal.SIGHUP):
        signal.signal(sig,base.signal_stop)
    start=time.monotonic()
    with (HERE/"standalone.lock").open("xb") as lease:
        fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            s,node,out,frozen=preflight()
            evidence={name:sha256((HERE/name).read_bytes()).hexdigest()
                for name in ("wire_book.py","resume_entry.py","continue_wire.py","PUBLIC_TEST.json")}
            base.write_marker(HERE/"PREFLIGHT.json",dict(original_commits=frozen,scope=base.ID,identity=node["identity"],
                              code=evidence,sqlite_written=False))
            results=[]
            for attempt in range(900101,900110):
                limits=base.doc(s/"status.json")["resources"]
                base.require(limits["reserved_rss_bytes"]+base.GIB<=9*base.GIB,"joint native budget")
                rr=base.phase(s,node,"compute",attempt,lease.fileno(),12)
                result=base.doc(rr.parent/"BOUNDARY_RESULT.json")
                base.require(result["raw_prepared_piece_opens"]==0 and result["old_commits_unchanged"] is True,
                             "exact continuation proof")
                results.append(result)
                print("proved block boundary",result,flush=True)
                if result["root_ready"]:
                    break
            else:
                raise ValueError("bounded attempts completed without a READY")
            task=node["task"]
            argv=task["check_command"]
            check_node=node|{"task":task|{"check_command":[*argv[:3],str(HERE/"resume_entry.py"),*argv[4:]]}}
            check=base.phase(s,check_node,"check",900101,lease.fileno())
            identity=base.checked_receipt(check,node)
            counts=base.doc(check)["observed"]["counts"]
            base.require(counts["structure"]["checked"]==79632 and counts["numeric"]["checked"]==16,"annual independent counts")
            for name,sha in frozen.items():
                base.require(base.digest(out/"122988"/name/"COMMIT.json")==sha,"original prefix drift")
        except BaseException as e:
            base.write_marker(HERE/"TERMINAL.json",dict(status="NOT_PASSED",issue=repr(e),wall_seconds=time.monotonic()-start,
                              sqlite_written=False))
            raise
        base.write_marker(HERE/"TERMINAL.json",dict(status="ANNUAL_NATIVE_CHECK_PASSED",counts=counts,receipt=str(check),
                          result_identity=identity,continuations=results,wall_seconds=time.monotonic()-start,sqlite_written=False))


if __name__=="__main__":
    main()
