"""Owned bucket recovery with actual scheduler attempt and commit provenance."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

HERE=Path(__file__).resolve().parent
SCHEMA="B5_LOCAL_CALCULATION_CHECKPOINT_V1"
MIB=1<<20
PART=re.compile(r"bucket=\d{2}")
INCOMPLETE=re.compile(r"bucket=\d{2}\.pending")


def need(ok, message):
    if not ok:
        raise ValueError(message)


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()+b"\n"


def payload_pin(path, cap=32*MIB):
    path=Path(path)
    need(path.is_absolute() and path.resolve()==path and path.is_file(),"EXACT_CHECKPOINT_FILE")
    size=path.stat().st_size
    need(0<=size<=cap,"CHECKPOINT_FILE_SIZE_LIMIT")
    with path.open("rb") as f:
        b=f.read(cap+1)
    need(len(b)==size,"CHECKPOINT_FILE_SIZE_CHANGED")
    return b,dict(path=str(path),bytes=len(b),sha256=sha256(b).hexdigest())


def document(path, cap=2*MIB):
    b,pin=payload_pin(path,cap)
    return json.loads(b),pin


def final_write(path,value):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as out:
        temporary=Path(out.name)
        try:
            out.write(wire(value));out.flush();os.fsync(out.fileno())
            os.link(temporary,path)
        finally:
            temporary.unlink()
    return document(path)[1]


def scheduler_env(phase,state_root,task_prefix):
    metadata=Path(os.environ["PIPELINE_RECEIPT"])
    folder=metadata.parent
    task=os.environ["PIPELINE_TASK_ID"]
    identity=os.environ["PIPELINE_TASK_IDENTITY"]
    mode=os.environ["PIPELINE_RUN_MODE"]
    plus=os.environ["PIPELINE_ATTEMPT"]
    need(task.startswith(task_prefix) and re.fullmatch(r"[a-f0-9]{64}",identity) and re.fullmatch(r"[1-9][0-9]*",plus)
         and mode in {"fresh","checkpoint"} and metadata==state_root/"attempts"/task/f"{phase}-{int(plus):03}"/"receipt.json"
         and metadata.resolve()==metadata, "OWNED_SCHEDULER_ATTEMPT_PATH")
    return dict(task=task,identity=identity,mode=mode,index=int(plus),directory=folder,receipt=metadata)


def prior_native(env, stamp, *, for_check=False):
    n=stamp["index"]
    folder=env["directory"].parent/f"compute-{n:03}"
    launch,lpin=document(folder/"worker_launched.json")
    need(launch["pid"]==stamp["group"]==launch["pgid"] and re.fullmatch("[a-f0-9]{32}",launch["claim_token"]),
         "OWNED_CHECKPOINT_GROUP")
    evidence=None
    pin=None
    for name in ("adapter_launched.json","worker_completed.json"):
        file=folder/name
        if file.is_file():
            candidate,cpin=document(file)
            need(candidate["adapter_pid"]==stamp["pid"] and
                 all(candidate[k]==launch[k] for k in ("claim_token","pid","pgid","start_identity","argv_sha256")),
                 "OWNED_CHECKPOINT_ADAPTER_PID")
            evidence,pin=candidate,cpin
    need(evidence is not None,"NO_OWNED_CHECKPOINT_NATIVE_LAUNCH")
    terminal=folder/"exit.json"
    if terminal.is_file():
        result,t_pin=document(terminal)
        need(result["claim_token"]==launch["claim_token"] and result["supervisor_pgid"]==stamp["group"] and
             result["pid"]==result["adapter_pid"]==stamp["pid"] and result["phase"]=="compute"
             and result["mode"]==stamp["mode"],"OWNED_CHECKPOINT_TERMINAL_IDENTITY")
        if for_check:
            need(type(result["native_exit"]) is int and result["native_exit"]==0 and result["reason"] is None,
                 "FINAL_ADAPTER_ATTEMPT_NOT_SUCCESSFUL")
        return [lpin,pin,t_pin]
    # A hard-stop reconciliation can preserve launch proof without a terminal code.
    need(not for_check,"FINAL_ADAPTER_NATIVE_EXIT_MISSING")
    return [lpin,pin]


def init(out, identity, env):
    need(out.resolve()==out and out.parent.is_dir(),"EXACT_OWNED_OUTPUT")
    root=out/"scope.json"
    if not out.exists():
        scratch=Path(tempfile.mkdtemp(prefix=f".new-{out.name}-",dir=out.parent))
        final_write(scratch/"scope.json",identity)
        (scratch/"producer_attempts").mkdir()
        (scratch/"retained_partial").mkdir()
        scratch.rename(out)
    have,pin=document(root)
    need(have==identity and env["identity"]==identity["task_identity"]
         and env["task"]==identity["task_id"],"CHECKPOINT_SCOPE_VERSION_OR_INPUT_DRIFT")
    stamp=dict(index=env["index"],pid=os.getpid(),group=os.getpgrp(),mode=env["mode"],scope=pin,
               task_id=env["task"],task_identity=env["identity"])
    folder=out/"producer_attempts"/f'{env["index"]:03}'
    staging=Path(tempfile.mkdtemp(prefix="attempt-init-",dir=out/"retained_partial"))
    final_write(staging/"started.json",stamp)
    (staging/"intents").mkdir()
    staging.rename(folder)
    return pin,folder,document(folder/"started.json")[1]


def safe_bounds(out, bytes_cap, reserve):
    used=sum(p.stat().st_size for p in out.rglob("*") if p.is_file())
    need(used<=bytes_cap and shutil.disk_usage(out).free>=reserve,"CHECKPOINT_OUTPUT_OR_DISK_RESERVE")


def published_buckets(out, identity, env, validate):
    inventory={}
    ownership={}
    scope,scope_pin=document(out/"scope.json")
    need(scope==identity,"CHECKPOINT_SOURCE_IDENTITY")
    attempts={}
    for directory in (out/"producer_attempts").iterdir():
        need(directory.is_dir() and re.fullmatch(r"\d{3,}",directory.name),"UNKNOWN_OWNED_ATTEMPT_DIR")
        number=int(directory.name)
        if number>=env["index"]:
            continue
        stamp,tag=document(directory/"started.json")
        need((stamp["index"],stamp["scope"],stamp["task_id"],stamp["task_identity"])==
             (number,scope_pin,env["task"],env["identity"]),"OWNED_PRIOR_ATTEMPT_SCOPE")
        intents=directory/"intents"
        need(intents.is_dir(),"MISSING_PRIOR_INTENT_DIRECTORY")
        for marker in intents.iterdir():
            record,_=document(marker)
            key=record["period"],record["bucket"]
            need(record["attempt"]==tag and marker.name==f"{key[0]}-{key[1]:02}.json"
                 and str(key[1]) in identity["bucket_keys"][key[0]]
                 and record["key_sha256"]==identity["bucket_keys"][key[0]][str(key[1])],
                 "PRIOR_BUCKET_INTENT_IDENTITY")
            attempts.setdefault(key,[]).append((stamp,tag))
    for period,expected in identity["bucket_keys"].items():
        dest=out/f"period={period}"
        dest.mkdir(exist_ok=True)
        need(dest.resolve()==dest,"PERIOD_OUTPUT_SYMLINK")
        for p in sorted(dest.iterdir()):
            need(p.is_dir() and p.resolve()==p and (PART.fullmatch(p.name) or INCOMPLETE.fullmatch(p.name)),
                 "UNEXPECTED_BUCKET_OUTPUT")
            n=int(p.name[7:9])
            key=period,n
            need(str(n) in expected,"UNEXPECTED_BUCKET_ID")
            intents=attempts.get(key,[])
            need(bool(intents),"BUCKET_WITHOUT_OWNED_PRODUCER_INTENT")
            stamp,tag=max(intents,key=lambda pair:pair[0]["index"])
            prior_native(env,stamp)
            if INCOMPLETE.fullmatch(p.name):
                dest_retained=out/"retained_partial"/f"compute-{stamp['index']:03}"/f"period={period}"/p.name
                dest_retained.parent.mkdir(parents=True,exist_ok=True)
                need(not dest_retained.exists(),"PARTIAL_QUARANTINE_COLLISION")
                p.rename(dest_retained)
            else:
                pin=validate(period,n,p,True,stamp)
                inventory[key]=pin
                ownership[key]=tag
    return inventory,ownership


def intent(folder, producer, identity, month, number):
    key=identity["bucket_keys"][month][str(number)]
    return final_write(folder/"intents"/f"{month}-{number:02}.json",
                       dict(period=month,bucket=number,attempt=producer,key_sha256=key))


def produce(out,identity,env,validate,write_missing,*,bytes_cap,reserve):
    root,folder,producer=init(out,identity,env)
    safe_bounds(out,bytes_cap,reserve)
    prior,ownership=published_buckets(out,identity,env,validate)
    missing=[(m,int(b)) for m,keys in identity["bucket_keys"].items() for b in keys if (m,int(b)) not in prior]
    new=write_missing(missing,lambda m,b:intent(folder,producer,identity,m,b))
    need(set(new)==set(missing) and not set(new)&set(prior),"EXACT_MISSING_BUCKETS")
    merged=prior | new
    ownership.update({key:producer for key in new})
    for (m,n),pin in merged.items():
        p=out/f"period={m}"/f"bucket={n:02}"
        need(validate(m,n,p,False)==pin,"COMMITTED_BUCKET_CHANGED_BEFORE_END")
    result=final_write(folder/"complete.json",dict(scope=root,producer=producer,
       commits={m:{str(b):pin for (p,b),pin in sorted(merged.items()) if p==m} for m in identity["bucket_keys"]},
       bucket_producers={m:{str(b):pin for (p,b),pin in sorted(ownership.items()) if p==m} for m in identity["bucket_keys"]},
       previous_committed=len(prior),new_committed=len(new),effects=False))
    safe_bounds(out,bytes_cap,reserve)
    # Preserve crash and failure receipts. Only the scheduler can settle exit 0.
    return result


def complete_for_check(out,identity,env,validate):
    db_path=env["directory"].parents[2]/"pipeline.sqlite3"
    with sqlite3.connect(db_path.as_uri()+"?mode=ro",uri=True) as db:
        row=db.execute("SELECT identity,state,phase,mode,calculated,compute_attempts,check_attempts FROM tasks WHERE id=?",(env["task"],)).fetchone()
    need(row is not None and row[:5]==(env["identity"],"checking","check",env["mode"],1) and row[5]>=1 and
         row[6]==env["index"],"EXACT_SETTLED_CHECKPOINT_TASK")
    scope,scope_pin=document(out/"scope.json")
    need(scope==identity,"CHECK_SCOPE_IDENTITY")
    folder=out/"producer_attempts"/f"{row[5]:03}"
    stamp,producer=document(folder/"started.json")
    need((stamp["scope"],stamp["index"],stamp["mode"],stamp["task_id"],stamp["task_identity"])==
         (scope_pin,row[5],env["mode"],env["task"],env["identity"]),"FINAL_CHECK_PRODUCER_STATE_BINDING")
    proof=prior_native(env,stamp,for_check=True)
    sources={producer["path"]:stamp}
    result,ref=document(folder/"complete.json")
    need(result["scope"]==scope_pin and result["producer"]==producer and result["effects"] is False
         and set(result["commits"])==set(identity["bucket_keys"]),"EXACT_OWNED_COMPLETE_RECEIPT")
    for m,keys in identity["bucket_keys"].items():
        rec=result["commits"][m]
        producers=result["bucket_producers"][m]
        need(set(rec)==set(keys)==set(producers),"ALL_BUCKETS_AND_PRODUCERS_REQUIRED_FOR_CHECK")
        for n, pin in rec.items():
            claimed=producers[n]
            if claimed["path"] not in sources:
                path=Path(claimed["path"])
                original,check_pin=document(path)
                need(claimed==check_pin and path==out/"producer_attempts"/f"{original['index']:03}"/"started.json"
                     and original["index"]<stamp["index"] and original["scope"]==scope_pin and
                     (original["task_id"],original["task_identity"])==(env["task"],env["identity"]),
                     "OWNED_RETAINED_PRODUCER_ORIGIN")
                proof+=prior_native(env,original)
                sources[claimed["path"]]=original
            intent_path=Path(claimed["path"]).parent/"intents"/f"{m}-{int(n):02}.json"
            entry,_=document(intent_path)
            need(entry==dict(period=m,bucket=int(n),attempt=claimed,key_sha256=keys[n]),
                 "EXACT_PUBLISHED_BUCKET_PRODUCER_INTENT")
            need(validate(m,int(n),out/f"period={m}"/f"bucket={int(n):02}",False)==pin,"CHECK_COMMIT_DRIFT")
    return result,ref,proof+[producer]
