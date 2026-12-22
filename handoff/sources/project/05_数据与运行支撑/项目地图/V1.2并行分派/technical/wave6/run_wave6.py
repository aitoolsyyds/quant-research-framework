"""Reconcile the frozen bucket and run two nonoverlapping shortest-history targets."""
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import traceback

import launch

prior,E,WORK=launch.prior,launch.E,launch.WORK
PARENT=WORK.parent
WAVE5=PARENT/"wave5"
sys.path.append(str(WAVE5))
from run_wave5 import append, now, one, worker


def gate(native):
    for wave in ("wave2","wave3","wave4","wave5"):
        older=PARENT/wave/f"2010_03_{native}"
        assert not any((older/name).exists() for name in ("runs","native","READBACK.json"))
    assert not (launch.SCOPE/"runs"/str(native)).exists()
    return launch.duplicate_gate(native)


def plan():
    item,ctx=launch.context()
    old,scope,target,pre,expected,oracle_rows,_,oracle_exit=ctx
    frozen=target["targets"]
    previous_path=WAVE5/"RESULT.json"
    previous=prior.read(previous_path)
    assert previous["status"]=="PASS" and previous["whole_bucket_year_complete"] is False
    assert previous["formal_keys_added"]==previous["formal_bucket_years_added"]==0
    for artifact in previous["output_hashes"]:
        assert prior.pin(Path(artifact["path"]))==artifact
    accepted=previous["existing_scope_already_verified"]|{
        str(x["native"]):dict(keys=x["independently_checked_keys"],original_samples=x["original_samples_checked"],
                              readback=x["readback"]) for x in previous["candidates"]
    }
    assert sorted(map(int,accepted))==previous["local_coverage"]["verified_natives"]
    assert set(frozen)==set(accepted)|set(map(str,previous["local_coverage"]["missing_natives"]))
    assert not set(accepted).intersection(map(str,previous["local_coverage"]["missing_natives"]))
    index=E.original.doc(scope["native_index"])
    part_pins={r["path"]:r for r in scope["parts"]}
    by_n={}
    for row in oracle_rows:
        native=row["key"][1].split(":")[-1]
        by_n.setdefault(native,[]).append(row["key"])
    inventory=[]
    for native,days in sorted(frozen.items(),key=lambda x:int(x[0])):
        frames=[r for r in index["observations"][native]["windows"] if r["day_start"]<=days[-1]]
        assert frames and len({r["path"] for r in frames})==len(frames)
        assert all(r["part_sha256"]==part_pins[r["path"]]["sha256"] for r in frames)
        current=accepted.get(native)
        if current:
            assert current["keys"]==316*len(days)
            assert current["original_samples"]==len(by_n.get(native,[]))
            pin=current["readback"]
            assert prior.pin(Path(pin["path"]))==pin
        else:
            assert not by_n.get(native) and len(days)==252
        inventory.append(dict(native=int(native),dates=len(days),qualification_keys=316*len(days),
                              dates_start=days[0],dates_end=days[-1],original_sample_keys=by_n.get(native,[]),
                              prepared_windows=len(frames),prepared_first_native_observation=min(r["day_start"] for r in frames),
                              inherited_readback=current,needs_production=current is None))
    assert sum(r["qualification_keys"] for r in inventory)==target["component_keys"]==2877496
    assert sum(len(r["original_sample_keys"]) for r in inventory)==len(oracle_rows)==56
    remaining=sorted([r for r in inventory if r["needs_production"]],
                     key=lambda r:(r["prepared_first_native_observation"],-r["native"]),reverse=True)
    assert len(remaining)==31 and tuple(r["native"] for r in remaining[:2])==launch.CANDIDATES
    releases=prior.read(old/"PRODUCTION_RELEASE.json")
    assert releases["status"]=="EXPECTED_NATIVE0_BOUND_NOT_PRODUCTION_PASS"
    launched=[]
    for native in launch.CANDIDATES:
        gate(native)
        launch.stage(native,item,ctx)
        manifest=launch.check_manifest(native)
        assert manifest["prespecified_keys"]==[]
        launched.append(prior.pin(launch.configure(native)/"PREFLIGHT.json"))
    free=shutil.disk_usage(WORK).free
    assert free>=(8<<30)+len(launched)*(256<<20)
    ref=prior.read(PARENT/"wave3"/"RESULT.json")
    reference=next(r for r in ref["candidate_results"] if r["native"]==123907)
    interval=sum(prior.read(Path(a["exit"]["path"]))["seconds"]
                 for a in reference["phases"] if a["kind"]=="compute")
    lock_view=subprocess.run(["lsof","-Fp",str(prior.LOCK)],capture_output=True,text=True,check=False)
    prior.write(WORK/"STARTUP.json",dict(at=now(),preflight_command=list(sys.orig_argv),
        inventory=inventory,expected_target=prior.pin(old/"TARGETS.json"),
        original_expected=prior.pin(old/"EXPECTED_READY.json"),
        original_oracle_exit=oracle_exit, frozen_production_release=prior.pin(old/"PRODUCTION_RELEASE.json"),
        wave5=prior.pin(previous_path),current_verified=accepted,actual_current_verified_keys=sum(x["keys"] for x in accepted.values()),
        preflight_candidates=launched,remaining_natives_before=[r["native"] for r in remaining],
        candidate_rank_policy="same 252 qualified dates, shortest entire indexed input history first",
        approved_prepared_parts=scope["parts"], approved_parts_bytes=scope["prepared_bytes"],
        observed_disk_free_bytes=free, reserve_bytes=8<<30, per_native_cap=256<<20,
        prior_worker_held_lock_owner_pids=[int(l[1:]) for l in lock_view.stdout.splitlines() if l.startswith("p")],
        per_native_phases_at_most=6, part_open_rule="only first phase reads released D74, continuations open their own persisted checkpoint",
        two_native_baseline_seconds=round(2*interval), estimated_basis="Twice the observed wave3 63-block compute baseline. Candidate warmups differ.",
        ledger_before=launch.ledger(), math_scope="no original samples in either selected native; structure only"))
    print(f"{now()} reconciled 38 frozen targets, staged {launch.CANDIDATES}",flush=True)


def run():
    start=prior.read(WORK/"STARTUP.json")
    assert [prior.read(Path(r["path"]))["native"] for r in start["preflight_candidates"]] == list(launch.CANDIDATES)
    append("LOCK_WAIT", pid=os.getpid(), command=list(sys.orig_argv), path=str(prior.LOCK))
    with prior.LOCK.open("rb") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX)
        st=os.fstat(lease.fileno())
        found=prior.LOCK.stat()
        assert (st.st_dev,st.st_ino)==(found.st_dev,found.st_ino)
        append("LOCK_ACQUIRED",pid=os.getpid(),identity=prior.process_identity(os.getpid()),
               launch_command=list(sys.orig_argv),path=str(prior.LOCK),device=st.st_dev,inode=st.st_ino)
        try:
            for native in launch.CANDIDATES:
                gate(native)
                one(lease,native)
            append("ALL_READ_BACK")
        except BaseException as err:
            append("ERROR",native=native,error=repr(err),trace=traceback.format_exc())
            raise
        finally:
            append("LEAVING_LOCK_CONTEXT")


if __name__=="__main__":
    command,=sys.argv[1:]
    {"stage":plan,"run":run}[command]()
