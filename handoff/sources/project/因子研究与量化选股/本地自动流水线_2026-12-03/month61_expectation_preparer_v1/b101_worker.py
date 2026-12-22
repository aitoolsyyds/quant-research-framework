"""Owned serial child for the pinned B101/B80/B71 phases. Importing it runs nothing."""
import argparse
import ast
from collections import Counter
import os
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parent
sys.path.insert(0,str(ROOT.parent/"month61_autonomous_v1"))
from controls import B101,NUM,PROJ,STATE,bound,doc,module,need,publish,read

PROGRAM_SHA="63188cd863b30aab37207bfbee5995060fc936169a0eacbac9f8b05572a84a3b"
B75=NUM/"B_桶08余13年独立预期_v75"
B75_READY="8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b"
STATUS="OWNED_B101_BUCKET_COHORT_EXPECTATION_ONLY"
PHASES=("input","expected","readback")
BODY={".parquet",".gz",".zip",".npz",".arrow",".csv",".bin",".sqlite3",".pkl",".jsonl",".zst"}


def reference_aliases(public):
    ready,ready_pin=doc(B75/"EXPECTED_READY.json",B75_READY)
    by_name={p["relative_path"]:p for p in ready["files"]}
    found={}
    for name,orig in public.items():
        need("/" not in name and name not in {"",".."},"EXACT_PUBLIC_ARTIFACT_NAME")
        p=B75/"verified_input_v1"/name
        q=by_name[str(p.relative_to(B75))]
        need(p.resolve()==p and p.is_file() and p.stat().st_size==orig["bytes"]==q["bytes"] and
             orig["sha256"]==q["sha256"],"ORIGINAL_REFERENCE_BYTES_AND_VINTAGE")
        found[name]={"path":str(p),"bytes":q["bytes"],"sha256":q["sha256"]}
    need(len(found)==3 and sum(p["bytes"] for p in found.values())==301548,"EXACT_THREE_PUBLIC_REFERENCE_BUFFERS")
    return dict(source=ready_pin,files=found)


def load_owned(release,own):
    pin,raw=read(B101/"adapter.py")
    need(pin["sha256"]==PROGRAM_SHA,"FROZEN_B101_VERSION")
    program=module("_b101_bucket_cohort",B101/"adapter.py",pin)
    decl,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=="phase_run")
    source=ast.get_source_segment(raw.decode(),decl)
    edits={"release_path.parent==CTL":"release_path==OWNED_RELEASE",
           "'RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'":"OWNED_STATUS",
           "own.parent.is_relative_to(HERE) and own.parent.parent==HERE":"own==OWNED_BUCKET"}
    for old,new in edits.items():
        need(source.count(old)==1,"FROZEN_B101_PATH_PATCH_POINT")
        source=source.replace(old,new)
    vars(program).update(OWNED_RELEASE=release,OWNED_STATUS=STATUS,OWNED_BUCKET=own,save=publish)
    exec(compile(source,str(pin["path"])+":owned_bucket_cohort","exec"),vars(program))
    return program


def run(mode,release,expected,attempt):
    from preparer import fingerprint,sync_directory
    cfg,pin=doc(release,expected)
    scope=bound(cfg["scope"])
    own=Path(cfg["scope"]["path"]).parent
    root=own.parent
    need(root.is_relative_to(ROOT/"runs") and root.resolve()==root and release==root/"release.json" and
         attempt.parent==root/"attempts" and attempt.resolve()==attempt and attempt.is_dir() and
         cfg["status"]==STATUS and cfg["phases"]==list(PHASES) and cfg["scope"]["path"]==str(own/"prespecified_scope.json") and
         cfg["prepared_parts"]==scope["exact_prepared_parts"] and cfg["public_reference_pins"]==scope["public_reference_pins"] and
         cfg["reference_aliases"]==reference_aliases(scope["public_reference_pins"]),"ONLY_EXACT_OWNED_RELEASE")
    source=cfg["prepared_parts"]+list(cfg["reference_aliases"]["files"].values())
    need(all(fingerprint(p["path"])==cfg["source_stat"][p["path"]] for p in source),"EXTERNAL_INPUT_STAT_DRIFT")
    program=load_owned(release,own)
    allows={p["path"]:p["bytes"] for p in source} if mode=="input" else {}
    opens=Counter()
    local=Counter()
    invalid=[]
    alive=True
    ledger=attempt/"opened.jsonl"
    ledger.touch(exist_ok=False)
    sync_directory(attempt)
    def guard(event,args):
        if not alive or event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).absolute()
        if not p.is_relative_to(PROJ):
            return
        if p.is_relative_to(STATE) or any("dependency_windows" in part for part in p.parts):
            invalid.append(str(p))
            raise ValueError("FORBIDDEN_STATE_OR_DEPENDENCY_WINDOW")
        if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC):
            need(p.is_relative_to(root),"NO_WRITES_OUTSIDE_ORACLE_COHORT")
        elif p.suffix in BODY:
            if p.is_relative_to(own):
                local[str(p)]+=1
                return
            key=str(p)
            if key not in allows or opens[key] or p.resolve()!=p or fingerprint(p)!=cfg["source_stat"][key]:
                invalid.append(key)
                raise ValueError("OUTSIDE_EXACT_ONCE_INPUT_READSET:"+key)
            opens[key]+=1
            with ledger.open("a",encoding="utf-8") as out:
                import json
                print(json.dumps(dict(path=key,declared_bytes=allows[key],event="admitted_open"),ensure_ascii=False),file=out)
                out.flush()
                os.fsync(out.fileno())
    sys.addaudithook(guard)
    outcome=None
    try:
        program.phase_run(mode,cfg["bucket"],release,expected)
        need(set(opens)==set(allows),"EXACT_EXTERNAL_READSET_CLOSURE")
    except BaseException as exc:
        outcome=f"{type(exc).__name__}:{exc}"
        raise
    finally:
        alive=False
        publish(attempt/"worker_audit.json",dict(phase=mode,pid=os.getpid(),execution=pin,
            outcome=outcome,external_admitted=dict(opens),own_opens=dict(local),denied=invalid,
            real_production_result_opens=0,effects=False))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase",choices=PHASES)
    parser.add_argument("release",type=Path)
    parser.add_argument("sha256")
    parser.add_argument("attempt",type=Path)
    parser.add_argument("lease_fd",type=int)
    opt=parser.parse_args()
    need(os.path.samestat(os.fstat(opt.lease_fd),(ROOT/"runs"/"queue.lock").stat()),"INHERITED_QUEUE_LEASE_REQUIRED")
    run(opt.phase,opt.release,opt.sha256,opt.attempt)


if __name__=="__main__":
    main()
