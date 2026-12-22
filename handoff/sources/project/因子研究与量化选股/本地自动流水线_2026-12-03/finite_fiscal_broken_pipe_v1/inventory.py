"""Read-only census for the stopped 201202/201203 financial pair."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
sys.path.insert(0,str(PIPE/"month61_autonomous_v1"))
from controls import MIB,STATE,doc,publish
sys.path.insert(0,str(PIPE/"finite_fiscal_recovery_v1"))
import recovery as r

MONTHS=("201202","201203")
ROWS={"201202":381024,"201203":380052}
TABLES={"facts","envelopes","leaves","refs","versions","leaf_paths","version_paths"}


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def small_exact(path,cap):
    need(path.resolve()==path and path.is_file(),"EXACT_BOUNDED_PROGRESS_PATH")
    with path.open("rb") as handle:
        raw=handle.read(cap+1)
    need(0<len(raw)<=cap,"BOUNDED_PROGRESS_READ")
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest()),raw


def recoverable(ctx,out,attempt,halted):
    control_reads=[]
    def read_doc(path,expected=None,cap=MIB):
        d,p=doc(path,expected,cap)
        control_reads.append(p)
        return d,p
    task=ctx["plan"][r.TASK]["task"]
    active,rpin=read_doc(out/"attempt.json",cap=8192)
    launch,lp=read_doc(attempt/"worker_launched.json",cap=4096)
    adapter,ap=read_doc(attempt/"adapter_launched.json",cap=4096)
    terminal,tp=read_doc(attempt/"worker_completed.json",cap=4096)
    stop,hp=read_doc(halted,cap=4096)
    want=dict(argv_sha256=ctx["core"].digest(task["command"]),claim_token=r.TOKEN,**r.WORKER)
    policy=ctx["queue"]["adoption"]
    need(active==dict(plan=policy,release=policy,origin="REAL",pid=r.ADAPTER["pid"]) and launch==want and
         adapter==want|dict(adapter_pid=r.ADAPTER["pid"],adapter_start_identity=r.ADAPTER["start_identity"]) and
         terminal==want|dict(adapter_pid=r.ADAPTER["pid"],native_exit=1) and
         stop["reason"]=="ValueError:ORPHAN_NATIVE_COMPLETION_NOT_PROVABLE_ZERO" and stop["automatic_retries"]==0,
         "EXACT_FAILED_NATIVE_ATTEMPT_AND_PROVENANCE")
    need(all(not (out/p).exists() for p in ("result.json","RESULT_READY.json")) and
         not (attempt/"exit.json").exists(),"EXPECTED_MISSING_TERMINAL_ARTIFACTS")
    ledger_pin,raw=small_exact(out/"ledger.jsonl",2*MIB)
    events=[json.loads(p) for p in raw.splitlines()]
    last=events[-1]
    need(last["event"]=="FAILED_KEEP_COMMITS_NO_AUTOMATIC_REOPEN" and
         last["why"]=="BrokenPipeError(32, 'Broken pipe')" and last["prepared_started"]==709 and
         last["prepared_completed_bytes"]==350760923,"MONITORED_BROKEN_PIPE_CAUSE_AND_ACTUAL_INPUT_IO")
    counts=Counter()
    ledger_buckets={}
    for item in events:
        counts[item["event"]]+=1
        if item["event"]=="BUCKET_COMMITTED":
            key=(item["period"],item["bucket"])
            need(key not in ledger_buckets,"DUPLICATE_LEDGER_COMMIT")
            ledger_buckets[key]=item
    need(counts["BUCKET_COMMITTED"]==128 and counts["MONTH_COMMITTED"]==2,"COMPLETE_BOTH_MONTHS_ON_LEDGER")
    evidence={}
    numeric_files={}
    data_bytes=0
    for period in MONTHS:
        month,mp=read_doc(out/f"commit_{period}.json")
        where=out/f"period={period}"
        need({p.name for p in where.iterdir()}=={f"bucket={n:02d}" for n in range(64)} and
             month["keys"]==ROWS[period] and month["new_buckets"]==64 and month["retained_buckets"]==0 and
             len(month["buckets"])==64,"EXPECTED_FULL_ORIGINAL_MONTH_AXIS")
        keys=samples=0
        states=Counter()
        records=[]
        for b,row in enumerate(month["buckets"]):
            group=where/f"bucket={b:02d}"
            need({p.name for p in group.iterdir()}==({"commit.json"}|{t+".parquet" for t in TABLES}),
                 "COMMITTED_EXACT_BUCKET_OBJECT_SET")
            rec,rp=read_doc(group/"commit.json",row["commit"])
            log=ledger_buckets[period,b]
            need(rec["period"]==period and rec["bucket"]==row["bucket"]==b and rec["origin"]=="REAL" and
                 rec["status"]=="COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and rec["keys"]==row["keys"]==log["keys"] and
                 rec["samples"]==row["sample_keys"] and log["paths"]==rec["files"] and
                 rec["typed_rows_sha256"]==row["typed_rows_sha256"] and
                 set(rec["files"])==TABLES and sum(rec["states"].values())==rec["keys"],"BOUND_LEDGER_AND_BUCKET_COMMIT")
            for table,pin in rec["files"].items():
                local=group/(table+".parquet")
                need(str(local)==pin["path"] and pin["path"] not in numeric_files and
                     local.resolve()==local and local.is_file() and local.stat().st_size==pin["bytes"] and
                     re.fullmatch("[0-9a-f]{64}",pin["sha256"]),"EXACT_DECLARED_PHYSICAL_MEMBER")
                numeric_files[pin["path"]]=pin
                data_bytes+=pin["bytes"]
            keys+=rec["keys"]
            samples+=rec["samples"]
            states.update(rec["states"])
            records.append(rp)
        need(keys==ROWS[period] and samples==2916 and dict(states)==month["states"] and
             sha256(json.dumps([x["typed_rows_sha256"] for x in month["buckets"]],separators=(",",":")).encode()).hexdigest()
             ==month["ordered_bucket_digests_sha256"],"EXACT_MONTH_KEY_AND_STATE_SUMMARY")
        evidence[period]=dict(commit=mp,bucket_commits=records,keys=keys,samples=samples,states=dict(states))
    return dict(status="ALL_ORIGINAL_BUCKET_COMMIT_METADATA_PRESENT_NATIVE_FAILURE_RETAINED",
        native_adapter_exit=1,dead_original_scheduler_wait=None,orphan_wrapper_wait=None,actual_native=tp,
        launch=lp,adapter=ap,attempt=rpin,halted=hp,ledger=ledger_pin,last_durable_event=last,
        full_keys=sum(ROWS.values()),prespecified_numeric_cases=5832,months=evidence,
        undecoded_payload_files=len(numeric_files),undecoded_payload_bytes=data_bytes,
        control_bytes=sum(p["bytes"] for p in control_reads)+ledger_pin["bytes"],
        control_members=control_reads+[ledger_pin],payload_members=list(numeric_files.values()),
        payload_open_count=0,original_input_reopens=0,complete_program_receipt=False,independent_value_check=False,
        restored_pass_status=False,effects=False)


def main():
    ctx=r.context()
    row=r.ensure_queue(ctx,r.snapshot(ctx["core"],STATE))
    need(not any(r.matching(ctx["core"],p) for p in (r.OWNER,r.WORKER,r.ADAPTER)) and
         r.WORKER["pgid"] not in ctx["core"].group_rss(),"FAILED_PROCESS_GROUP_ALREADY_GONE")
    out=Path(ctx["plan"][r.TASK]["task"]["outputs"][0])
    marker=r.RUN/"halted.json"
    evidence=recoverable(ctx,out,ctx["core"].attempt_directory(STATE,row),marker)
    ref=publish(HERE/"commit_inventory.json",evidence)
    print(json.dumps(dict(report=ref,pid=__import__("os").getpid(),native_adapter_exit=evidence["native_adapter_exit"],
                          keys=evidence["full_keys"],payload_bytes=evidence["undecoded_payload_bytes"],data_opens=0,
                          control_bytes=evidence["control_bytes"],effects=False),ensure_ascii=False))

if __name__=="__main__":
    main()
