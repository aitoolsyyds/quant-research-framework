"""Bounded native compute and comparison worker for the original scheduler."""
from datetime import datetime
from pathlib import Path
import os
import signal
import subprocess
import sys
from uuid import uuid4

from common import *


def admission(path, sha, native, out):
    need(Path(path) == REQUEST and REQUEST.resolve() == REQUEST, "EXACT_REQUEST_PATH")
    need(pin(REQUEST)["sha256"] == sha, "EXACT_REQUEST_SHA")
    need(Path(out) == LIVE and LIVE.resolve() == LIVE, "EXACT_OUTPUT_PATH")
    need(native == str(NATIVE), "EXACT_NATIVE")
    pkg = read(PACKAGE)
    need(pkg["request"] == pin(REQUEST) and pkg["release"] == pin(RELEASE) and pkg["expected"] == pin(EXPECTED),
         "PACKAGE_PINS")
    for ref in pkg["pins"]:
        match(ref)
    req = read(REQUEST)
    release = read(match(req["release"]))
    for ref in (release["original_ready"], release["approved_old_target"], release["original_failure"],
                release["v2_fresh"], release["shadow_independent"], release["original_native_ready"],
                *release["frozen_frame"].values()):
        match(ref)
    targets = read(match(release["approved_old_target"]))
    days = targets["targets"][str(NATIVE)]
    need(days == sorted(set(days)) and len(days) == 252 and req["target_sha256"] == digest({str(NATIVE):days})
         and req["component_keys"] == 79632 and len(offset_order(days)) == 63, "EXACT_FULL_YEAR")
    v2 = read(V2 / "REQUEST.json")
    need(req == v2 | {k: req[k] for k in ("task_id", "component_keys", "target_sha256", "release",
                                         "input_manifest_sha256", "output", "snapshot", "frozen_source_input_sha256")}
         and req["task_id"] == TASK and req["output"] == str(LIVE) and req["original_tolerance"] == TOL
         and req["release"] == pkg["release"] and release["version"] == VERSION and req["native"] == NATIVE
         and req["year"] == "2010" and req["bucket"] == 3
         and req["snapshot"]==release["original_values"]["snapshot"]
         and req["frozen_source_input_sha256"]==release["original_binding"]["input"], "EXACT_V2_FROZEN_SEMANTICS")
    for ref in req["parts"]:
        p = Path(ref["path"])
        need(p.resolve(strict=True) == p and p.stat().st_size == ref["bytes"], "PREPARED_INPUT_STAT " + str(p))
    for ref in (req["native_index"], req["input_complete"], read(ORIGINAL/"EXPECTED_READY.json")["ordered_dependencies"]):
        match(ref)
    appointments = {x["observation_session"]: x for x in targets["appointments"]}
    return req, release, days, [appointments[d] for d in days]


def audit(req, release, out, role, receipt=None):
    body = {".parquet",".npz",".npy",".zip",".gz",".zst"}
    permit = {Path(req["calendar"]["path"]), Path(release["frozen_frame"]["data"]["path"])}
    if role == "check":
        permit = {Path(ref["path"]) for group in release["original_compact_files"] for ref in group.values()}
        permit.add(BASELINE / str(NATIVE) / "coordinate_window.parquet")
    def guard(event, args):
        need(event != "fcntl.flock", "WORKER_CANNOT_ACQUIRE_LOCK")
        if event != "open" or not isinstance(args[0], (str,bytes,os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            need((role == "phase" and path.is_relative_to(out)) or path == receipt, "WRITE_OUTSIDE_EXACT_LANE "+str(path))
        if path.suffix in body and (path.is_relative_to(FACTOR) or path.is_relative_to(PARALLEL)):
            need(path in permit or path.is_relative_to(out), "BODY_OUTSIDE_EXACT_LANE "+str(path))
    sys.addaudithook(guard)


def models(release):
    paths = [ENGINE,V2/"engine",PIPE/"tech265_capacity_checkpoint_wire_v2",
             PIPE/"technical_adapter/price265_full_native_adapter_v1"]
    sys.path[:0] = [str(x) for x in paths]
    import annual_lane
    import carrier
    import checker
    need(pin(Path(carrier.__file__)) == release["revised_carrier"] and
         pin(Path(annual_lane.__file__))==release["revised_lane"], "STATIC_YEAR_CARRIER_AND_LANE")
    return carrier, annual_lane, checker


def activate_slot(sha, release):
    need(re.fullmatch("[a-f0-9]{64}", sha) is not None, "SLOT_HEX")
    path = SLOTS / (sha+".json")
    need(path.is_file() and path.resolve() == path and pin(path)["sha256"] == sha, "COORDINATOR_SLOT_NOT_ISSUED_OR_HASH")
    slot = read(path)
    need(slot["decision"] == "RUN_PRICE265_STD5_V3_NATIVE_YEAR" and slot["issuer_chat"] == MODERATOR
         and slot["version"] == VERSION and slot["task"] == TASK and slot["package"] == pin(PACKAGE)
         and slot["request"] == pin(REQUEST) and slot["release"] == pin(RELEASE) and slot["expected"] == pin(EXPECTED)
         and slot["target_sha256"] == release["original_binding"]["schedule"] and slot["output"] == str(LIVE)
         and slot["lock"] == file_id(LOCK) and slot["scheduler_controls"] == [pin(CONFIG),pin(POLICY)],
         "EXACT_YEAR_SLOT_SCOPE")
    opening, closing = [datetime.fromisoformat(slot[k]) for k in ("start_at","end_at")]
    need(opening.tzinfo is not None and closing.tzinfo is not None and opening <= now() < closing, "SLOT_NOT_ACTIVE")
    match(slot["predecessor_release"])
    return closing


def active_worker(role, release, is_phase=False):
    from scheduler_paths import process_identity
    need(os.environ.get("PIPELINE_TASK_ID") == TASK and os.environ.get("PIPELINE_RUN_MODE") in {"fresh","checkpoint"},
         "EXACT_NATIVE_OWNER_MODE")
    receipt = Path(os.environ["PIPELINE_RECEIPT"])
    need(receipt.resolve() == receipt and receipt.parent.parent == STATE/"attempts"/TASK and receipt.name == "receipt.json"
         and receipt.parent.name.startswith(("compute-" if role=="compute" else "check-")), "EXACT_WORKER_RECEIPT")
    marker = read(receipt.with_name("worker_launched.json"))
    group,_ = process_identity(os.getpid())
    need(marker["pid"] == group and (is_phase or group == os.getppid()), "ORIGINAL_SUPERVISOR_GROUP")
    registered = read(ACTIVE)
    closing = activate_slot(registered["sha256"], release)
    launcher = process_identity(registered["launcher_pid"])
    need(launcher is not None and launcher[1] == registered["launcher_start"], "ACTIVE_LAUNCHER_IDENTITY")
    fd = marker["production_lease"]["fd"]
    s = os.fstat(fd)
    lease = marker["production_lease"]
    lock = file_id(LOCK)
    need((s.st_dev,s.st_ino) == (lease["device"],lease["inode"]) == (lock["device"],lock["inode"]),
         "ORIGINAL_SHARED_LOCK_DESCRIPTOR")
    return receipt, fd, closing, registered["launcher_pid"]


def prefix(out, req, days):
    order = offset_order(days)
    folder = out / str(NATIVE)
    if out.exists():
        need(out.resolve() == out, "OUTPUT_OWNER")
        if (out / "SCOPE.json").exists():
            need(read(out / "SCOPE.json") == binding(req), "RESUME_BINDING")
    published = {p.name for p in folder.glob("block_*")}
    need(published == {f"block_{i:03}" for i in order[:len(published)]}, "RESUME_NEWEST_CONTIGUOUS_PREFIX")
    for i in order[:len(published)]:
        f = folder / f"block_{i:03}" / "COMMIT.json"
        need(f.resolve(strict=True) == f, "RESUME_COMMIT_PATH")
        cm=read(f)
        need(cm["binding"] == binding(req) and cm["native"] == NATIVE and cm["dates"] == days[i:i+4]
             and cm["keys"] == 1264, "RESUME_COMMIT_IDENTITY")
    if (out / "READY.json").exists():
        need(len(published) == len(order), "READY_WITH_MISSING_COMMITS")
    return len(published)


def discard_pending(out, destination):
    # Preserve interrupted private temporaries outside the declared product.
    folder = out / str(NATIVE)
    for p in folder.glob(".*"):
        if re.fullmatch(r"(\.frame_pending_|\.block_pending_|\.coordinates_)[a-f0-9]{32}",p.name):
            need(p.resolve(strict=True) == p, "PENDING_OUTPUT_PATH")
            destination.mkdir(exist_ok=True)
            p.rename(destination/(p.name+"-"+uuid4().hex))


def seed(out, req, release, days, checkpoint):
    frame = release["frozen_frame"]
    data = match(frame["data"])
    old = read(match(frame["manifest"]))
    boundary = read(match(frame["boundary"]))
    identity = dict(native=NATIVE,end=days[-1])
    need(old["binding"] == release["original_binding"] | identity
         and old["parquet"] == {k:frame["data"][k] for k in ("bytes","sha256")}, "SEALED_CHECKPOINT_IDENTITY")
    source_index = read(match(req["native_index"]))
    approved = [x for x in source_index["observations"][str(NATIVE)]["windows"] if x["day_start"] <= days[-1]]
    certificate = boundary["boundary"]
    need(boundary["windows"] == approved and certificate["native_id"] == NATIVE
         and certificate["qualification_target_sha256"] == req["target_sha256"]
         and certificate["verified_frame_set_sha256"] == digest(approved)
         and certificate["native_index_sha256"] == req["native_index"]["sha256"]
         and certificate["input_complete_sha256"] == req["input_complete"]["sha256"], "SEALED_SOURCE_BOUNDARY")
    candidate_binding = binding(req) | identity
    folder = out / str(NATIVE)
    folder.mkdir(parents=True,exist_ok=True)
    target = folder / "source_frame"
    need(target.resolve() == target, "PRIVATE_CHECKPOINT_DIRECTORY")
    if not target.exists():
        stage = folder / (".frame_pending_"+uuid4().hex)
        stage.mkdir()
        with (stage/"window.parquet").open("xb") as stream:
            stream.write(data.read_bytes())
        write(stage/"window_manifest.json",old | dict(binding=candidate_binding))
        write(stage/"BOUNDARY.json",boundary)
        checkpoint.load(stage,candidate_binding)
        stage.rename(target)
    need(pin(target/"window.parquet") == frame["data"] | dict(path=str(target/"window.parquet"))
         and read(target/"BOUNDARY.json") == boundary
         and read(target/"window_manifest.json") == old | dict(binding=candidate_binding), "OWNED_SEAL_REUSE")
    return pin(target/"window_manifest.json")


def phase(req, release, days, apps, n_before):
    audit(req,release,LIVE,"phase")
    base,lane,_ = models(release)
    batch,_,runtime,_ = base.runtime(req)
    loaded = pin(Path(runtime[2].engine.finite.__file__))
    need(loaded == release["c39"] and pin(Path(batch.__file__)) == req["code"]["batch"], "EXACT_V2_MATH_RUNTIME")
    seed(LIVE,req,release,days,runtime[4])
    need(prefix(LIVE,req,days) == n_before, "UNCHANGED_SEGMENT_START")
    commits = [pin(p) for p in (LIVE/str(NATIVE)).glob("block_*/COMMIT.json")]
    remaining = 63 - n_before
    result = lane.run(req,LIVE,appointments=apps,targets={NATIVE:days},
                      stop_after=MAX_PHASE_BLOCKS if remaining>MAX_PHASE_BLOCKS else None)
    after = prefix(LIVE,req,days)
    for ref in commits:
        match(ref)
    need(after == min(n_before+MAX_PHASE_BLOCKS,63) and not result["opens"] and
         result["complete"] == (after == 63) and result["keys"] == after*1264, "BOUNDED_NATIVE_PHASE_RESULT")
    return result | dict(prior_blocks=n_before,committed_blocks=after,formula=loaded,unchanged_prior_commits=len(commits))


def wait_for_interruption(pid):
    os.kill(pid,signal.SIGTERM)
    while True:
        signal.pause()


def compute(req,days,fd,closing,identity,launcher):
    count = prefix(LIVE,req,days)
    if (LIVE/"READY.json").exists():
        print("ALREADY_SEALED_RECHECK_ONLY",flush=True)
        return
    quarantine=HERE/"interrupted_temporaries"
    discard_pending(LIVE,quarantine)
    archived_bytes=sum(p.stat().st_size for p in quarantine.rglob("*") if p.is_file())
    need(archived_bytes <= (64 << 20), "OWNED_INTERRUPTION_EVIDENCE_CAP_REVIEW_REQUIRED")
    while True:
        if (closing-now()).total_seconds() < PHASE_LIMIT + STOP_BUFFER:
            print("SLOT_INSUFFICIENT_FOR_NEXT_SEGMENT",flush=True)
            wait_for_interruption(launcher)
        command = [str(PY),"-B","-u",str(HERE/"native.py"),"segment",*identity,str(count)]
        print(encoded(dict(event="SEGMENT_START",prior_blocks=count,at=now().isoformat(),argv=command)).decode(),flush=True)
        run = subprocess.run(command,pass_fds=(fd,),timeout=PHASE_LIMIT,check=False)
        need(run.returncode == 0,"NATIVE_SEGMENT_EXIT_"+str(run.returncode))
        count = prefix(LIVE,req,days)
        if (LIVE/"READY.json").exists():
            need(count == 63,"INCOMPLETE_PRODUCT")
            return


def checker_receipt(receipt, task, out, comparison, details):
    ready = pin(out/"READY.json")
    write(receipt,dict(schema_version=1,task_id=task,task_identity=os.environ["PIPELINE_TASK_IDENTITY"],
        status="passed",complete=True,scope=STAGE | dict(family="PRICE265",native=NATIVE,version=VERSION),
        comparison=dict(mode="tolerance",passed=True,**TOL),
        observed=dict(versions=dict(release=pin(RELEASE)["sha256"],candidate=VERSION),pins=[ready],
                      counts=comparison,decoded_business_comparison=details),
        limitations=["The frozen original numeric sample count for this native is zero.",
                     "New independent numeric samples cover all STD5 dates, not all other component formulas.",
                     "Observed actual release times remain unknown as under the original contract."],artifacts=[ready]))


def check(req,release,days,out,receipt=None):
    import verify
    audit(req,release,out,"check",receipt)
    base,_,checker = models(release)
    coverage,details = verify.check(base,checker,req,out,release,days)
    if receipt:
        checker_receipt(receipt,os.environ["PIPELINE_TASK_ID"],out,coverage,details)
    return dict(coverage=coverage,details=details)


def replay(req,release,receipt=None):
    old_req=read(V2/"REQUEST.json")
    days=[row["key"][0] for row in read(V2/"SLICE_EXPECTED.json")["rows"]]
    appointments = read(ORIGINAL/"TARGETS.json")["appointments"]
    out=V2_REPLAY
    audit(req,release,out,"phase",receipt)
    base,lane,_=models(release)
    manifest=pin(out/"READY.json")
    part=lane.run(old_req,out,appointments=[a for a in appointments if a["observation_session"] in days],
                  targets={NATIVE:days})
    need(part["complete"] and part["keys"]==1264 and part["resumed"]==1 and part["published"]==0
         and part["opens"]==[] and pin(out/"READY.json")==manifest,"V2_EXACT_COMMITTED_REPLAY")
    return part


def main():
    role,*args=sys.argv[1:]
    req,release,days,apps=admission(*args[:4])
    if role=="preflight":
        base,_,_=models(release)
        batch,_,rt,_=base.runtime(req)
        need(pin(Path(rt[2].engine.finite.__file__))==release["c39"] and pin(Path(batch.__file__))==req["code"]["batch"],
             "ACTUAL_MODEL_PIN")
        result=dict(status="V3_NATIVE_PRODUCTION_RUNTIME_LOADED",keys=79632,segments=63,formula=release["c39"])
    elif role=="seed-preflight":
        dst = OUTPUTS/"seed_preflight"
        audit(req,release,dst,"phase")
        base,_,_=models(release)
        _,_,rt,_=base.runtime(req)
        first=seed(dst,req,release,days,rt[4])
        second=seed(dst,req,release,days,rt[4])
        need(first==second and prefix(dst,req,days)==0,"IDEMPOTENT_SEED_PREFLIGHT")
        result=dict(first=first,second=second,new_formula_calls=0,raw_prepared_body_reads=0)
    elif role=="fixture":
        receipt=Path(os.environ["PIPELINE_RECEIPT"])
        need(receipt.resolve()==receipt and receipt.parent.parent==HERE/"fixture_state/attempts"/FIXTURE_TASK
             and os.environ.get("PIPELINE_TASK_ID")==FIXTURE_TASK,"REHEARSAL_ONLY_OWNER")
        for ref in (read(PACKAGE)["check_fixture"]["scope"],read(PACKAGE)["check_fixture"]["ready"]):
            match(ref)
        frozen=read(REHEARSAL/"SCOPE.json")
        result=check(req | dict(input_manifest_sha256=frozen["input"]),release,days,REHEARSAL,receipt)
    elif role=="replay":
        result=replay(req,release)
    elif role=="probe":
        need(len(args)==5,"SLOT_PROBE_ARGUMENTS")
        result={"closes":activate_slot(args[4],release).isoformat()}
    else:
        need(role in ("compute","segment","check"),"EXACT_WORKER_ROLE")
        receipt,fd,closing,launcher=active_worker("check" if role=="check" else "compute",release,role=="segment")
        if role=="compute":
            compute(req,days,fd,closing,args[:4],launcher)
            return
        if role=="segment":
            result=phase(req,release,days,apps,int(args[4]))
        else:
            if (closing-now()).total_seconds() < CHECK_ALLOWANCE + STOP_BUFFER:
                print("SLOT_INSUFFICIENT_FOR_FINAL_CHECK",flush=True)
                wait_for_interruption(launcher)
            result=check(req,release,days,LIVE,receipt)
    print(encoded(result).decode(),flush=True)


if __name__=="__main__":
    try:
        main()
    except (ValueError,KeyError,TypeError,OSError,subprocess.SubprocessError) as error:
        print("REJECTED",str(error),file=sys.stderr,flush=True)
        sys.exit(2)
