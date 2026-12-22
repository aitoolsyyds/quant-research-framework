"""Sequential, isolated native attempts for only the unfinished annual checkpoint."""
from hashlib import sha256
from pathlib import Path
from uuid import uuid4
import fcntl
import json
import os
import shutil
import signal
import sqlite3
import sys
import time

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
sys.path.insert(0,str(ROOT/"scheduler_v2"))
from contracts import load_plan, require
from pipeline import checked_receipt, terminal_proof, worker_limit
from processes import completion_proof, group_rss, launch_proof, process_identity, spawn, write_marker

GIB=1<<30
ID="price265_2010_44_native122988_capacity"
CONTROL=ROOT/"tech265_capacity_queue_append_v1/TECH265_CAPACITY_CONTROL.json"


def doc(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def pin(ref):
    p=Path(ref["path"])
    raw=p.read_bytes()
    require(p.resolve()==p and len(raw)==ref["bytes"] and sha256(raw).hexdigest()==ref["sha256"],f"pin drift: {p}")
    return p


def preflight():
    require(digest(CONTROL)=="86447e51c47e43abeccd073d415bd89801636ab8cfda6c5e061b561ec1e4c644","exact control")
    c=doc(CONTROL)
    s,limits,nodes,_=load_plan(pin(c["config"]),pin(c["registry"]),verify_inputs=False)
    node=nodes[ID]
    require(node["identity"]==c["new_node_identity"] and limits["memory_budget_bytes"]==9*GIB,"exact adopted production node")
    for ref in node["task"]["inputs"]:
        pin(ref)
    require(pin(c["release_file_expected"]).read_bytes()==pin(c["template_exact_bytes"]).read_bytes(),"exact adopted authority")
    old=ROOT/"tech265_capacity_native_run_v1"
    terminal=doc(old/"COMPUTE_WAIT.json")
    require(terminal["reason"]=="WORKER_GROUP_RSS_CAP" and terminal["native_exit"]==-15 and
            process_identity(terminal["adapter_pid"]) is None and process_identity(terminal["supervisor_pid"]) is None,
            "expected first stopped run")
    output=Path(node["task"]["outputs"][0])
    folder=output/"122988"
    items={x.parent.name:digest(x) for x in folder.glob("block_*/COMMIT.json")}
    require(set(items)=={f"block_{offset:03d}" for offset in range(172,252,4)} and not (output/"READY.json").exists()
            and (folder/"source_frame/BOUNDARY.json").is_file(),"exact first 20 commits and source window")
    with sqlite3.connect((s/"pipeline.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
        require(db.execute("select 1 from tasks where id=?",(ID,)).fetchone() is None,"A queue owns this job")
    require(shutil.disk_usage(HERE).free>=8*GIB+3*256*(1<<20), "joint free disk cap")
    return s,node,output,items


def phase(state,node,kind,attempt,lease,quota=None):
    resource=node["work_resource"] if kind=="compute" else node["check_resource"]
    scoped=node
    if quota is not None:
        command=node["task"]["command"]
        new=[*command[:3],str(HERE/"resume_entry.py"),str(quota),*command[4:]]
        scoped=node|{"task":node["task"]|{"command":new}}
    worker=spawn(scoped["task"],node["identity"],kind,"checkpoint",attempt,resource,state,lease,1<<20,uuid4().hex)
    started=time.monotonic()
    mark=HERE/f"{attempt}_{kind}"
    write_marker(mark.with_suffix(".launch.json"),dict(phase=kind,attempt=attempt,quota=quota,worker_pid=worker.pid,
        adapter_argv=scoped["task"]["command" if kind=="compute" else "check_command"], outputs=node["task"]["outputs"]))
    print(kind,attempt,"worker pid",worker.pid,"quota",quota,flush=True)
    reason=None
    error=None
    try:
        while True:
            worker.drain()
            worker.last_rss=group_rss().get(worker.pid,0)
            worker.peak_rss=max(worker.peak_rss,worker.last_rss)
            reason=worker_limit(worker,node,state,8*GIB)
            if worker.process.poll() is not None or reason:
                if worker.pid in group_rss():
                    worker.stop()
                    reason=reason or "UNSETTLED_GROUP_MEMBER_AFTER_WORKER_EXIT"
                worker.drain(final=True)
                break
            time.sleep(.20)
    except BaseException as e:
        reason=repr(e)
        error=e
        if worker.process.poll() is None:
            worker.stop()
    finally:
        launch=launch_proof(worker.directory,worker.claim_token)
        proof=terminal_proof(worker.directory,launch,completion_proof(worker.directory,launch))
        record=proof|dict(phase=kind,mode="checkpoint",supervisor_exit=worker.process.returncode,
            peak_group_rss_sampled=worker.peak_rss,log_written_bytes=worker.log_written,log_discarded_bytes=worker.log_dropped,
            reconciled_orphan=False,reason=reason,wall_seconds=time.monotonic()-started,attempt=attempt,sqlite_written=False)
        write_marker(worker.directory/"exit.json",record)
        write_marker(mark.with_suffix(".exit.json"),record)
        worker.process.stdout.close()
    if error is not None:
        raise error
    require(reason is None and record["native_exit"]==0 and record["supervisor_exit"]==0,"native bounded phase failed: "+str(mark))
    return worker.receipt


def signal_stop(_sig,_frame):
    raise KeyboardInterrupt("operator stopped this owned continuation")


def main():
    for s in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):
        signal.signal(s,signal_stop)
    started=time.monotonic()
    with (HERE/"standalone.lock").open("xb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            state,node,out,frozen=preflight()
            write_marker(HERE/"PREFLIGHT.json",dict(original_commits=frozen,scope=ID,identity=node["identity"],
                 code={name:digest(HERE/name) for name in ("continue_once.py","resume_entry.py")},sqlite_written=False))
            records=[]
            for attempt in range(900002,900010):
                statements=doc(state/"status.json")["resources"]
                require(statements["reserved_rss_bytes"]+GIB<=9*GIB,"joint rss budget")
                receipt=phase(state,node,"compute",attempt,lock.fileno(),8)
                result=doc(receipt.parent/"BOUNDARY_RESULT.json")
                require(result["old_commits_unchanged"] is True and result["raw_prepared_piece_opens"]==0,"checkpoint evidence")
                records.append(result)
                print("proved boundary",result,flush=True)
                if result["root_ready"]:
                    break
            else:
                raise ValueError("bounded resume attempts exhausted without complete year")
            check=phase(state,node,"check",900002,lock.fileno())
            identity=checked_receipt(check,node)
            counts=doc(check)["observed"]["counts"]
            require(counts["structure"]["checked"]==79632 and counts["numeric"]["checked"]==16,"full annual independent counts")
            for label,sha in frozen.items():
                require(digest(out/"122988"/label/"COMMIT.json")==sha,"first committed prefix changed")
        except BaseException as error:
            write_marker(HERE/"TERMINAL.json",dict(status="NOT_PASSED",issue=repr(error),wall_seconds=time.monotonic()-started,
                      sqlite_written=False))
            raise
        write_marker(HERE/"TERMINAL.json",dict(status="ANNUAL_NATIVE_CHECK_PASSED",counts=counts,receipt=str(check),
                result_identity=identity,continuations=records,wall_seconds=time.monotonic()-started,sqlite_written=False))


if __name__=="__main__":
    main()
