"""Plan and resume one serial wave of B101 bucket-cohort expectations."""
import argparse
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

from b101_worker import B101, PHASES, ROOT, STATE, STATUS, reference_aliases
from controls import MIB,bound,doc,need,publish,read,sha,wire
from plan import oracle_scope

GIB=1024*MIB
FLOOR=8*GIB
OUT=256*MIB
WAVE_LIMIT=2*GIB
MAX_ATTEMPTS=2
CAMPAIGN_MAX=16*MIB
PLAN_SHA="b83541f947cf5e4633cc474cb7afe9e2928991693ee5b560310d9b9e700502f8"
PAST=ROOT.parent/"month61_remaining_queue_plan_v1/preflight_result.json"
RUNS=ROOT/"runs"
INPUT="verified_input_v1/input_receipt.json"
EXPECTED="expected_v1/oracle_receipt.json"
READBACK="expected_v1/readback_receipt.json"
PHASE_OUTPUT={"input":INPUT,"expected":EXPECTED,"readback":READBACK}
STATUS_BY_PHASE={"input":"PASS_INPUT_ONLY","expected":"INDEPENDENT_EXPECTATIONS_COMPUTED",
                 "readback":"PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES"}


def sync_directory(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save(path,value):
    r=publish(path,value)
    sync_directory(path.parent)
    return r


def fingerprint(path):
    p=Path(path)
    need(p.is_absolute() and p.resolve()==p and not p.is_relative_to(STATE) and
         not any("dependency_windows" in n for n in p.parts),"CANONICAL_ORACLE_OBJECT")
    v=p.stat()
    need(stat.S_ISREG(v.st_mode),"INPUT_NOT_REGULAR")
    return [v.st_dev,v.st_ino,v.st_size,v.st_mtime_ns,v.st_ctime_ns]


def stat_map(refs):
    result={}
    for ref in refs:
        s=fingerprint(ref["path"])
        need(s[2]==ref["bytes"] and ref["path"] not in result,"EXACT_PREPARED_OBJECT_SET_AND_SIZE")
        result[ref["path"]]=s
    return result


def job_for(group):
    b=group["bucket"]
    years=group["years"]
    need(0<len(years)<=16 and years==sorted(set(years)) and
         not (b in (27,30) and any(y>=2024 for y in years)) and b>=14 and
         not (b==14 and 2010 in years),"EXACT_MISSING_BASE_COHORT")
    scope=oracle_scope(b,years)
    need(scope["source_readset"]==group["source_readset"] and
         scope["independent_samples"]==group["samples"]<=24000 and
         scope["full_structure_keys"]==group["key_count"] and
         scope["expected_read_bytes"]+301548<=group["verified_read_once_upper_bytes"] and
         scope["expected_read_bytes"]<=80*MIB,"EXACT_PROSPECTIVE_SAMPLE_AND_READSET")
    alias=reference_aliases(scope["public_reference_pins"])
    stat=stat_map(scope["exact_prepared_parts"]+list(alias["files"].values()))
    budget=dict(encoded_prepared=scope["expected_read_bytes"],decoded_arrow=256*MIB,output=OUT,reserve=FLOOR,rss=1024*MIB)
    return dict(bucket=b,years=years,scope=scope,scope_sha256=sha(wire(scope)),source_stat=stat,
                reference_aliases=alias,budgets=budget,observed_method="stat_only_frozen_D74_prepared")


def make_plan(path,buckets):
    info,basis=doc(PAST,PLAN_SHA,cap=4*MIB)
    jobs={e["bucket"]:e for e in info["oracle_input_groups"]}
    need(buckets and len(buckets)==len(set(buckets)) and set(buckets)<=set(jobs) and
         len(buckets)*(OUT+4*MIB)<=WAVE_LIMIT,"EXACT_ORDINARY_BOUNDED_WAVE")
    need(path.parent==ROOT and path.resolve()==path and not path.exists(),"NEW_OWNED_PLAN")
    value=dict(status="MONTH61_B101_COHORT_WAVE_NOT_EXECUTED",stage="calculation_correctness_only",effects=False,
       prior_preflight=basis,code=[read(ROOT/n)[0] for n in ("preparer.py","b101_worker.py")],
       adapter=read(B101/"adapter.py")[0],jobs=[job_for(jobs[b]) for b in sorted(buckets)],
       reserve=FLOOR,wave_output_limit=WAVE_LIMIT,threads_per_process=2,worker_slots=1,
       planned_production_or_effectiveness_tests=0,raw_source_open_limit=0)
    need(len(wire(value))<=CAMPAIGN_MAX,"CAMPAIGN_CONTROL_CAP")
    return save(path,value)


@contextmanager
def queue_lease(root):
    root.mkdir(exist_ok=True)
    with (root/"queue.lock").open("a+b") as f:
        try:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("ORACLE_QUEUE_ALREADY_HAS_OWNER") from exc
        yield f.fileno()


def bounded_member(ref,own):
    path=Path(ref["path"])
    need(path.resolve()==path and path.is_relative_to(own) and 0<ref["bytes"]<=OUT,"EXACT_OWNED_ARTIFACT")
    with path.open("rb") as field:
        start=os.fstat(field.fileno())
        need(stat.S_ISREG(start.st_mode) and start.st_size==ref["bytes"],"CACHED_ARTIFACT_SIZE_DRIFT")
        h=sha256()
        remaining=ref["bytes"]
        while remaining:
            content=field.read(min(remaining,MIB))
            need(content,"CACHED_ARTIFACT_TRUNCATED")
            h.update(content)
            remaining-=len(content)
        need(not field.read(1) and h.hexdigest()==ref["sha256"] and
             fingerprint(path)==[start.st_dev,start.st_ino,start.st_size,start.st_mtime_ns,start.st_ctime_ns],
             "CACHED_ARTIFACT_HASH_OR_STAT_DRIFT")


def phase_members(phase,release,own,scope):
    body,pin=doc(own/PHASE_OUTPUT[phase])
    need(body["status"]==STATUS_BY_PHASE[phase] and body["scope"]==release["scope"] and
         body["release_sha256"]==release["self_sha"] and body["effects"] is False and
         body["original_source_opens"]==body["production_result_opens"]==0,"BOUND_B101_PHASE_RECEIPT")
    if phase=="input":
        need(body["D75_manifest_sha256"]==scope["base_input_manifest"]["sha256"] and
             body["bytes"]["payload"]==scope["expected_read_bytes"] and
             body["stats"]["full_hash_frames"]==scope["expected_frame_count"] and
             body["stats"]["decoded_rows"]==scope["expected_frame_rows"] and body["full_schema_fields"]==37 and
             set(body["public_reference_checkpoints"])==set(scope["public_reference_pins"]),"COMPLETE_NARROW_INPUT_PHASE")
        for name,p in body["public_reference_checkpoints"].items():
            orig=scope["public_reference_pins"][name]
            need(p["path"]==str(own/"verified_input_v1"/name) and
                 all(p[k]==orig[k] for k in ("bytes","sha256")),"UNALTERED_OWN_PUBLIC_REFERENCE")
        members=[body["sample"],*body["public_reference_checkpoints"].values()]
        need(body["sample"]["path"]==str(own/"verified_input_v1/sample_prefix.parquet"),"EXACT_SAMPLE_PREFIX_PATH")
    elif phase=="expected":
        need(body["keys"]==scope["independent_samples"] and body["bytes"].get("payload",0)==0 and
             set(body["source_contracts"])==set(scope["sources"]) and
             body["fixed_tolerance"]=={"abs":1e-12,"rel":1e-10},"COMPLETE_INDEPENDENT_EXPECTED_PHASE")
        members=body["artifacts"]
        need({p["path"] for p in members}=={str(own/"expected_v1"/n) for n in
             ("expected_rows.jsonl.gz","dependency_nodes.jsonl.gz")},"EXACT_EXPECTED_BODY_AND_DEPENDENCY_OBJECTS")
    else:
        ready,ready_pin=doc(own/"EXPECTED_READY.json")
        need(ready["status"]=="EXPECTED_READY" and ready["bucket"]==scope["bucket"] and
             ready["scope"]==release["scope"] and ready["release_sha256"]==release["self_sha"] and
             ready["readback"]==pin and ready["effects"] is False and
             ready["original_source_opens"]==ready["production_result_opens"]==0 and
             ready["independent_samples"]==body["keys"]==scope["independent_samples"] and
             body["bytes"].get("payload",0)==0 and set(ready["years"])==set(scope["years"]),
             "COMPLETE_READY_READBACK_CLOSURE")
        for key,r in scope["years"].items():
            row=ready["years"][key]
            need(all(row[k]==r[k] for k in ("full_keys","full_key_sha256","sample_keys")) and
                 row["sample_keys_sha256"]==r["sample_key_sha256"] and
                 row["states"]==body["states_by_year"][key] and sum(row["states"].values())==row["sample_keys"],
                 "COMPLETE_ANNUAL_SAMPLE_AND_STATE_COUNTS")
        members=[ready_pin]
        ready_files={r["path"]:r for r in ready["files"]}
        expected_members=[release["scope"],pin]
        for predecessor in ("input","expected"):
            old,objects=phase_members(predecessor,release,own,scope)
            expected_members.extend([old,*objects])
        need(len(ready_files)==len(ready["files"])==len(expected_members) and
             ready_files=={r["path"]:r for r in expected_members},"READY_EXACT_PREDECESSOR_ARTIFACT_CLOSURE")
    need(sum(p["bytes"] for p in members)<=OUT and len({p["path"] for p in members})==len(members),
         "OWN_PHASE_OUTPUT_BOUND")
    for ref in members:
        bounded_member(ref,own)
    return pin,members


def complete_commit(root,phase,release,own,scope,execution):
    pin,members=phase_members(phase,release,own,scope)
    return save(root/(phase+".commit.json"),dict(status="B101_PHASE_COMMITTED",phase=phase,scope=release["scope"],
               receipt=pin,members=members,execution=execution,effects=False))


def verify_commit(root,phase,release,own,scope):
    saved,pin=doc(root/(phase+".commit.json"))
    got,members=phase_members(phase,release,own,scope)
    need(saved["status"]=="B101_PHASE_COMMITTED" and saved["phase"]==phase and saved["scope"]==release["scope"] and
         saved["receipt"]==got and saved["members"]==members and saved["effects"] is False,"DURABLE_PHASE_COMMIT_DRIFT")
    return pin


def native_phase(phase,release_pin,attempt,lease):
    lang=dict(os.environ,OPENBLAS_NUM_THREADS="2",OMP_NUM_THREADS="2",MKL_NUM_THREADS="2",ARROW_NUM_THREADS="2")
    cmd=[sys.executable,"-B","-u",str(ROOT/"b101_worker.py"),phase,release_pin["path"],release_pin["sha256"],
         str(attempt),str(lease)]
    result=subprocess.run(cmd,pass_fds=(lease,),env=lang,capture_output=True,timeout=2400)
    for name,data in (("stdout.log",result.stdout),("stderr.log",result.stderr)):
        with (attempt/name).open("xb") as f:
            f.write(data[:MIB])
            f.flush()
            os.fsync(f.fileno())
    return dict(native_exit=result.returncode,argv=cmd,stdout_bytes=len(result.stdout),stderr_bytes=len(result.stderr))


def keep_uncommitted(phase,own,attempt):
    candidates={"input":[own/"verified_input_v1"],"expected":[own/"expected_v1"],
                "readback":[own/READBACK,own/"EXPECTED_READY.json"]}[phase]
    stash=attempt/"retained_partial"
    for p in candidates:
        if p.exists():
            stash.mkdir(exist_ok=True)
            need(p.resolve()==p and not (stash/p.name).exists(),"UNCOMMITTED_OUTPUT_ISOLATION")
            p.rename(stash/p.name)
            sync_directory(p.parent)
    if stash.exists():
        sync_directory(stash)


def drive_phase(root,phase,release,own,scope,lease,*,retry,runner=native_phase):
    committed=root/(phase+".commit.json")
    if committed.exists():
        return verify_commit(root,phase,release,own,scope)
    attempts=root/"attempts"
    attempts.mkdir(exist_ok=True)
    old=sorted(attempts.glob(phase+"-*"))
    if old and (own/PHASE_OUTPUT[phase]).is_file() and (phase!="readback" or (own/"EXPECTED_READY.json").is_file()):
        end=old[-1]/"native_terminal.json"
        stopped,_=doc(end) if end.exists() else ({},None)
        if not end.exists():
            # Revalidate the durable phase receipt without inferring native exit.
            return complete_commit(root,phase,release,own,scope,dict(native_exit=None,recovered_receipt=True))
        if stopped["native_exit"]==0:
            return complete_commit(root,phase,release,own,scope,stopped)
        need(retry,"FAILED_NATIVE_PHASE_MUST_NOT_BECOME_COMMIT")
    need(not old or retry,"INCOMPLETE_PHASE_PRESERVED_USE_EXPLICIT_RETRY")
    need(len(old)<MAX_ATTEMPTS,"BOUNDED_PHASE_ATTEMPTS_EXHAUSTED")
    if old:
        keep_uncommitted(phase,own,old[-1])
    destination=attempts/f"{phase}-{len(old)+1:02}"
    destination.mkdir()
    release_pin=read(root/"release.json")[0]
    save(destination/"started.json",dict(phase=phase,release=release_pin,attempt=len(old)+1))
    exit_result=runner(phase,release_pin,destination,lease)
    save(destination/"native_terminal.json",exit_result)
    need(exit_result["native_exit"]==0,"NONZERO_NATIVE_B101_PHASE")
    return complete_commit(root,phase,release,own,scope,exit_result)


def write_identity(root,own,job,campaign):
    scope=job["scope"]
    if not root.exists():
        root.mkdir()
        sync_directory(root.parent)
    own.mkdir(exist_ok=True)
    provisional=own/"prespecified_scope.json"
    expected=job["scope_sha256"]
    scope_pin=doc(provisional,expected)[1] if provisional.exists() else save(provisional,scope)
    need(scope_pin["sha256"]==expected,"PRESPECIFIED_SAMPLE_BEFORE_ANY_INPUT")
    value=dict(status=STATUS,bucket=job["bucket"],scope=scope_pin,adapter=campaign["adapter"],phases=list(PHASES),
               prepared_parts=scope["exact_prepared_parts"],public_reference_pins=scope["public_reference_pins"],
               reference_aliases=job["reference_aliases"],source_stat=job["source_stat"],threads=2,budgets=job["budgets"],
               original_source_opens=False,production_result_opens=False,effects=False,annual_production_authorized=False)
    f=root/"release.json"
    pin=doc(f,sha(wire(value)))[1] if f.exists() else save(f,value)
    return value|{"self_sha":pin["sha256"]}


def retained(root):
    total=0
    for q in root.rglob("*"):
        need(not q.is_symlink(),"RETAINED_ARTIFACTS_MUST_NOT_BE_SYMLINKS")
        if q.is_file():
            total+=q.stat().st_size
    return total


def campaign_plan(path,expected):
    data,pin=doc(path,expected,cap=CAMPAIGN_MAX)
    need(path.parent==ROOT and data["status"]=="MONTH61_B101_COHORT_WAVE_NOT_EXECUTED" and
         data["effects"] is False and data["worker_slots"]==1 and data["reserve"]==FLOOR and
         data["threads_per_process"]==2 and data["wave_output_limit"]==WAVE_LIMIT and
         data["code"]==[read(ROOT/n)[0] for n in ("preparer.py","b101_worker.py")] and
         read(B101/"adapter.py")[0]==data["adapter"],"FROZEN_BOUNDED_CAMPAIGN")
    info,basis=doc(PAST,PLAN_SHA,cap=4*MIB)
    jobs={e["bucket"]:e for e in info["oracle_input_groups"]}
    buckets=[j["bucket"] for j in data["jobs"]]
    need(basis==data["prior_preflight"] and buckets and buckets==sorted(set(buckets)) and set(buckets)<=set(jobs)
         and len(buckets)*(OUT+4*MIB)<=WAVE_LIMIT and
         data["jobs"]==[job_for(jobs[b]) for b in buckets],"FROZEN_CAMPAIGN_SCOPE_AND_INPUT_VERSION")
    return data,pin


def run(path,expected,retry):
    data,pin=campaign_plan(path,expected)
    with queue_lease(RUNS) as lease:
        session=RUNS/pin["sha256"]
        session.mkdir(exist_ok=True)
        completed=[]
        for job in data["jobs"]:
            scope=job["scope"]
            proof=scope["exact_prepared_parts"]+list(job["reference_aliases"]["files"].values())
            need(stat_map(proof)==job["source_stat"],"SOURCE_VERSION_CHANGED_REPLAN_NOT_REUSE")
            root=session/f'cohort_{job["bucket"]:02}'
            own=root/f'bucket_{job["bucket"]:02}'
            release=write_identity(root,own,job,data)
            for phase in PHASES:
                if not (root/(phase+".commit.json")).exists():
                    need(shutil.disk_usage(session).free>=FLOOR+OUT+4*MIB and
                         retained(session)+OUT+4*MIB<=data["wave_output_limit"],"FRESH_PHASE_DISK_RESERVE_AND_WAVE_CAP")
                commit=drive_phase(root,phase,release,own,scope,lease,retry=retry)
            completed.append(dict(bucket=job["bucket"],years=job["years"],ready=read(own/"EXPECTED_READY.json")[0],
                   readback_commit=commit,input_receipt=read(own/INPUT)[0],independent_scope=release["scope"],
                   execution=read(root/"release.json")[0],upstream_input_acceptance=scope["input_acceptance"]))
        result=dict(status="OWNED_B101_COHORT_EXPECTATIONS_COMPLETE",wave=pin,buckets=completed,
                    production_result_opens=0,real_annual_tasks_started=0,effects=False)
        finish=session/"READY_INDEX.json"
        if finish.exists():
            report,got=doc(finish,sha(wire(result)))
        else:
            got=save(finish,result)
        print(json.dumps(got,ensure_ascii=False))


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    parser=cli.add_subparsers(dest="action",required=True)
    p=parser.add_parser("plan")
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--bucket",type=int,action="append",required=True)
    p=parser.add_parser("run")
    p.add_argument("--campaign",type=Path,required=True)
    p.add_argument("--sha256",required=True)
    p.add_argument("--retry-partial",action="store_true")
    a=cli.parse_args()
    if a.action=="plan":
        print(json.dumps(make_plan(a.output,a.bucket),ensure_ascii=False))
    else:
        run(a.campaign,a.sha256,a.retry_partial)


if __name__=="__main__":
    main()
