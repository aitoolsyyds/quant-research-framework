"""Finish 2010/bucket-03's short target and its remaining frozen sample holders."""
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import sys
import traceback
from zoneinfo import ZoneInfo

import launch

prior, E, WORK = launch.prior, launch.E, launch.WORK
PREVIOUS = WORK.parent


def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def append(event, **fields):
    with (WORK/"TRIALS.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(dict(at=now(), event=event, **fields), ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def approved_previous(item, context):
    oracle = E.verify_native(item, 107907, context)
    approved = {"107907": dict(keys=oracle["keys"], original_samples=oracle["samples"],
                                readback=oracle["receipt"])}
    evidence = []
    for wave, ids in (("wave3", (176451,123907)), ("wave4", (114563,))):
        result_file = PREVIOUS/wave/"RESULT.json"
        data = prior.read(result_file)
        assert data["status"] == "PASS" and data["formal_keys_added"] == 0
        evidence.append(prior.pin(result_file))
        for native in ids:
            path = PREVIOUS/wave/f"2010_03_{native}"/"READBACK.json"
            checked = prior.read(path)
            readback = prior.pin(path)
            bound = (next(r for r in data["candidate_results"] if r["native"]==native)["readback"]
                     if wave=="wave3" else data["readback"])
            assert readback == bound
            assert checked["record"]["native"] == native
            assert checked["structure_differences"] == checked["numeric_differences"] == 0
            assert prior.pin(Path(checked["record"]["ready"]["path"])) == checked["record"]["ready"]
            approved[str(native)] = dict(keys=checked["record"]["keys"],
                                         original_samples=checked["record"]["samples"], readback=readback)
    return approved, evidence


def no_overlap(native):
    for wave in ("wave2", "wave3", "wave4"):
        base = PREVIOUS/wave/f"2010_03_{native}"
        assert not any((base/r).exists() for r in ("runs", "native", "READBACK.json"))
    return launch.duplicate_gate(native)


def stage():
    item, context = launch.context()
    old, scope, target, pre, expected, wanted, _, oracle_phase = context
    accepted, past_proofs = approved_previous(item, context)
    nindex = E.original.doc(scope["native_index"])
    history = {}
    for native in launch.CANDIDATES:
        no_overlap(native)
        run = launch.configure(native)
        launch.stage(native, item, context)
        plan = launch.check_manifest(native)
        days = plan["target_days"]
        hist = nindex["observations"][str(native)]["windows"]
        selected = [w for w in hist if w["day_start"] <= days[-1]]
        assert selected and set(w["path"] for w in selected) <= {p["path"] for p in scope["parts"]}
        samples = [r for r in wanted if r["key"][1] == f"SHARADAR:{native}"]
        history[str(native)] = dict(native=native, dates=len(days), blocks=plan["blocks"],
            phases_at_most=plan["compute_phases_at_most"], key_target=plan["component_keys"],
            original_samples=len(samples), original_finite_samples=sum(r["state"]=="FINITE" for r in samples),
            authorized_prepared_windows=len(selected), earliest_indexed_date=min(w["day_start"] for w in selected),
            final_target_date=days[-1], manifest=prior.pin(run/"PREFLIGHT.json"))
    assert set(accepted).isdisjoint(map(str,launch.CANDIDATES))
    assert len(target["targets"])==38 and len(accepted)==4 and len(wanted)==56
    assert sum(r["original_samples"] for r in accepted.values()) == 44
    assert sum(r["original_samples"] for r in history.values()) == 12
    disk = shutil.disk_usage(WORK)
    assert disk.free >= (8<<30) + len(history)*(256<<20)
    # Estimate using observed prior 63-block full run and the warmup geometry above, not a benchmark.
    previous_times = prior.read(PREVIOUS/"wave3"/"RESULT.json")
    observed = next(r for r in previous_times["candidate_results"] if r["native"]==123907)
    candidate_times = [prior.read(Path(r["exit"]["path"]))["seconds"] for r in observed["phases"]
                       if r["kind"]=="compute"]
    assert len(candidate_times)==6 and all(t>0 for t in candidate_times)
    chosen_blocks = sum(r["blocks"] for r in history.values())
    result=dict(at=now(), frozen_bucket=prior.SCOPE_ID, frozen_keeper=prior.pin(old/"TARGETS.json"),
        expected=prior.pin(old/"EXPECTED_READY.json"), expected_native_exit=oracle_phase,
        qualification_keys=target["component_keys"], qualification_natives=len(target["targets"]),
        original_samples=56, current_verified=accepted, previous_wave_evidence=past_proofs,
        candidates=history, remaining_after_success=sorted(set(target["targets"])-set(accepted)-set(history)),
        prepared_input_parts=scope["parts"], authorized_prepared_encoded_bytes=scope["prepared_bytes"],
        startup_free_bytes=disk.free, disk_reserve_bytes=8<<30, per_native_output_cap=256<<20,
        monitor_rss_cap=prior.CAP, worker_threads=2, sequential_runtime_planning_seconds=round(sum(candidate_times)*chosen_blocks/63),
        reference_seconds_previous_63_blocks=round(sum(candidate_times)),
        runtime_estimate_basis="Previous 123907 elapsed seconds scaled by block count. Warmup and status differ. Actual native exits decide completion.",
        preflight_command=list(sys.orig_argv), source_policy="Read only released D74 prepared Parquet; no raw archive, alternate inputs, or cache rebuild",
        formal_ledger_before=launch.ledger())
    prior.write(WORK/"STARTUP.json",result)
    print(f"{now()} three frozen candidates, {chosen_blocks} blocks, {result['sequential_runtime_planning_seconds']}s planning",flush=True)


def worker():
    # Bind candidate output first; the inherited worker checks phase, pins, owner and shared flock.
    manifest = prior.verify_staged()
    permit = {r["path"] for r in manifest["price_parts"]}
    run = prior.RUN

    def restrict_bodies(event, args):
        if event != "open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p = Path(os.fsdecode(args[0]))
        if p.suffix in (".parquet",".npz",".npy") and not p.resolve().is_relative_to(run):
            if str(p.resolve()) not in permit:
                raise PermissionError(f"DATA_BODY_OUTSIDE_RELEASED_D74_OR_OWN_RUN: {p}")

    sys.addaudithook(restrict_bodies)
    prior.worker()


def one(lease,native):
    no_overlap(native)
    manifest=launch.check_manifest(native)
    run=prior.RUN
    (run/"tmp").mkdir(exist_ok=True)
    append("CANDIDATE_START",native=native)
    for i in range(1,manifest["compute_phases_at_most"]+1):
        task=f"{native}_segment{i:03d}"
        launch.phase_or_reuse(lease,"compute",task)
        record=prior.read(run/"segments"/(task+".json"))
        phase=E.original.phase(run,task,"compute")
        assert record["pid"]==phase["pid"]
        result=record["result"]
        assert result["opens"]==(manifest["price_parts"] if i==1 else [])
        append("COMPUTE_COMPLETE",native=native,task=task,published=result["published"],
               opened_prepared=len(result["opens"]),exit=phase["exit"],full=result["complete"])
        print(f"{now()} {task} committed {result['published']} blocks",flush=True)
        if result["complete"]:break
    assert result["complete"] and result["ready"]==prior.pin(run/"runs"/str(native)/"READY.json")
    sys.path.append(str(PREVIOUS/"wave3"))
    from resume_wave3 import isolated_check
    isolated_check(lease,native,run)
    checked=prior.read(run/"READBACK.json")["record"]
    assert checked["ready"]==result["ready"]
    append("CANDIDATE_READBACK",native=native,keys=checked["keys"],samples=checked["samples"],
           evidence=prior.pin(run/"READBACK.json"))
    print(f"{now()} {native} verified {checked['keys']} keys and {checked['samples']} original samples",flush=True)


def run():
    start=prior.read(WORK/"STARTUP.json")
    assert set(start["candidates"])==set(map(str,launch.CANDIDATES))
    with launch.compute_lease() as lease:
        st=os.fstat(lease.fileno())
        actual=prior.LOCK.stat()
        assert (st.st_dev,st.st_ino)==(actual.st_dev,actual.st_ino)
        append("LOCK_ACQUIRED",pid=os.getpid(),identity=prior.process_identity(os.getpid()),
               launch_command=list(sys.orig_argv),path=str(prior.LOCK),device=st.st_dev,inode=st.st_ino)
        try:
            for native in launch.CANDIDATES:
                one(lease,native)
            append("ALL_READ_BACK")
        except BaseException as exc:
            append("ERROR",native=native,error=repr(exc),trace=traceback.format_exc())
            raise
        finally:
            append("LEAVING_LOCK_CONTEXT")


if __name__=="__main__":
    command,=sys.argv[1:]
    {"stage":stage,"run":run}[command]()
