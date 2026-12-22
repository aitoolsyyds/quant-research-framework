"""Copy committed products, relocate only their file pins, and resume missing blocks."""
from datetime import datetime
import fcntl
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import ceil
import os
from pathlib import Path
import shutil
import sys
import traceback
from zoneinfo import ZoneInfo

import launch

prior, E, WORK = launch.prior, launch.E, launch.WORK
N, RUN, OLD, OUT = launch.NATIVE, launch.RUN, launch.OLD, launch.OUT
WAVE2, WAVE3 = WORK.parent / "wave2", WORK.parent / "wave3"


def now():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def log(event, **fields):
    with (WORK / "TRIALS.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(dict(at=now(), event=event, **fields), ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def cold_original(ctx):
    path = WAVE2 / "verify.py"
    spec = spec_from_file_location("_wave2_original_cold_reader", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    found = module.cold_partial(ctx)
    expected = prior.read(WAVE2 / "HISTORICAL_READBACK.json")["prior_114563"]
    assert json.loads(json.dumps(found)) == expected
    return found


def copy_verified(source, destination, source_ref):
    assert source.resolve(strict=True) == source and source.is_file()
    assert source == Path(source_ref["path"]) and prior.pin(source) == source_ref
    assert destination.is_relative_to(OUT) and not destination.exists()
    shutil.copyfile(source, destination)
    ref = prior.pin(destination)
    assert source_ref | {"path": str(destination)} == ref
    assert prior.pin(source) == source_ref
    return ref


def stage():
    launch.configure(N)
    ledger = launch.validate_owners()
    ctx = launch.context()
    _, scope, target, _, expected, wanted, binding, original_oracle = ctx
    historic = cold_original(ctx)
    original_launch = launch.SCOPE / "native" / f"{N}_segment002" / "compute.launch.json"
    stalled = prior.read(original_launch)
    assert prior.process_identity(stalled["pid"]) != tuple(stalled["identity"])
    assert not original_launch.with_name("compute.exit.json").exists()
    days = target["targets"][str(N)]
    assert historic["committed_blocks"] == 20 and historic["missing_blocks"] == 43
    assert historic["component_keys_decoded"] == 25280 and historic["missing_keys"] == 54352
    exact_calendar = prior.GOAL / "technical_full_history_scope_v1/2010.json"
    job, = (r for r in prior.read(exact_calendar)["jobs"] if r["native"] == N)
    assert len(days) == job["observations"] == 252
    assert job["observation_dates_sha256"] == E.digest(days)
    assert job["component_keys"] == len(days)*316
    plan = E.g.bound("adapter", launch.SCOPE)
    _, _, _, _, req, _, _, _ = plan.basis(N)
    assert req["input_manifest_sha256"] == binding
    old_boundary = prior.read(OLD / "SCOPE.json")
    assert old_boundary["input"] == binding and old_boundary["schedule"] == req["target_sha256"]
    candidates = [r["key"] for r in wanted if r["key"][1] == f"SHARADAR:{N}"]
    assert len(candidates) == 12
    inherited, copied = [], []
    original_security = OLD / str(N)
    isolated_security = OUT / str(N)
    isolated_security.mkdir(parents=True)
    (isolated_security / "source_frame").mkdir()
    for path in [OLD / "SCOPE.json", original_security / "coordinate_window.parquet",
                 *(original_security / "source_frame" / name
                   for name in ("BOUNDARY.json", "window_manifest.json", "window.parquet"))]:
        before = prior.pin(path)
        after = copy_verified(path, OUT / path.relative_to(OLD), before)
        copied.append(dict(source=before, isolated=after))
    coordinate = prior.pin(isolated_security / "coordinate_window.parquet")
    for checked in historic["commit_pins"]:
        old_commit_pin = checked["commit"]
        old_commit_path = Path(old_commit_pin["path"])
        assert prior.pin(old_commit_path) == old_commit_pin
        doc = prior.read(old_commit_path)
        assert doc["tables"] == checked["members"] and doc["dates"] == checked["dates"]
        assert doc["binding"] == old_boundary
        normalized = dict(doc)
        folder = isolated_security / old_commit_path.parent.name
        folder.mkdir()
        normalized["window"] = coordinate
        normalized["tables"] = {}
        for name, ref in doc["tables"].items():
            p = old_commit_path.parent / (name + ".parquet")
            fresh = copy_verified(p, folder / p.name, ref)
            copied.append(dict(source=ref, isolated=fresh))
            normalized["tables"][name] = fresh
        assert normalized | {"tables": doc["tables"], "window": doc["window"]} == doc
        copy = folder / "COMMIT.json"
        prior.write(copy, normalized)
        inherited.append(dict(source=old_commit_pin, isolated=prior.pin(copy),
                              canonical=doc["canonical"], keys=doc["keys"], dates=doc["dates"]))
    assert sum(r["keys"] for r in inherited) == 25280 and len(copied) == 145
    recover = RUN / "recover.py"
    recover.write_text(
        "from pathlib import Path\nimport sys\n"
        "sys.path.insert(0, str(Path(__file__).resolve().parents[1]))\n"
        "from run_wave4 import worker\nworker()\n", encoding="utf-8",
    )
    preflight = dict(
        scope=prior.SCOPE_ID, native=N, production_binding=binding, schedule_sha256=req["target_sha256"],
        original_controls=[prior.pin(launch.SCOPE/name) for name in prior.CONTROLS],
        generic_release=prior.pin(prior.GENERIC/"RELEASE.json"), recover_entry=prior.pin(recover),
        original_expected=prior.pin(launch.SCOPE/"EXPECTED_READY.json"), original_oracle_exit=original_oracle,
        planned_qualification=prior.pin(exact_calendar), qualification_array=scope["qual_npz"],
        qualification_index=scope["qual_index"], calendar=scope["calendar"],
        original_input_controls=scope["input_controls"], quote_parts=scope["parts"],
        ordered_dependencies=expected["ordered_dependencies"], target_days=days, component_keys=job["component_keys"],
        prespecified_keys=candidates, block_count=63, inherited_blocks=20, missing_blocks=43,
        inherited_keys=25280, missing_keys=54352, original_state_before=ledger,
        reused_commits=inherited, copied_bytes=copied, original_cold_read=historic,
        original_stalled_compute_launch=prior.pin(original_launch), original_stalled_compute_native_exit=None,
        previous_wave3=prior.pin(WAVE3/"RESULT.json"),
        previous_wave3_moderator=prior.pin(WAVE3/"moderator_acceptance.json"),
        isolated_checker=prior.pin(WORK/"check_wave3.py"), original_frozen_decoder=prior.pin(WAVE3/"check_wave3.py"),
        preparation_command=list(sys.orig_argv),
    )
    prior.write(RUN/"PREFLIGHT.json", preflight)
    launch.check_manifest(N)
    print(f"{now()} verified and staged 20 old blocks, 43 to produce", flush=True)


def verify_inherited():
    man = launch.check_manifest(N)
    for row in man["copied_bytes"] + man["reused_commits"]:
        for side in ("source", "isolated"):
            ref = row[side]
            assert prior.pin(Path(ref["path"])) == ref, "INHERITED_EVIDENCE_CHANGED"
    assert not (OLD/"READY.json").exists()
    return man


def worker():
    mode, task = sys.argv[1:]
    assert mode == "compute" and task.startswith(f"{N}_segment")
    launch.configure(N)
    fd = int(os.environ["V12_PRICE265_SHARED_LOCK_FD"])
    st, seen = os.fstat(fd), prior.LOCK.stat()
    assert (st.st_dev, st.st_ino) == (seen.st_dev, seen.st_ino)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    sys.addaudithook(prior.only_owned_writes)
    man = verify_inherited()
    old_adapter = E.g.bound("adapter", launch.SCOPE)
    annual, _, wire_book, _, req, spec, _, targets = old_adapter.basis(N)
    assert man["production_binding"] == req["input_manifest_sha256"]
    prepared_paths = {r["path"] for r in req["parts"]}

    def deny_source_reopen(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            if os.fsdecode(args[0]) in prepared_paths:
                raise PermissionError("ISOLATED_CONTINUATION_CANNOT_REOPEN_PREPARED_PARTS")

    sys.addaudithook(deny_source_reopen)
    blocks = {path: prior.pin(path) for path in (OUT/str(N)).glob("block_*/COMMIT.json")}
    remaining = 63-len(blocks)
    assert remaining > 0, "NO_MISSING_PHASE_WORK"
    annual.Book = wire_book
    completed = annual.run(req, OUT, appointments=list(spec["appointments"].values()),
                           targets=targets, stop_after=12 if remaining > 12 else None)
    assert completed["opens"] == [] and completed["published"] == min(12, remaining)
    for path, ref in blocks.items():
        assert prior.pin(path) == ref
    segments = RUN / "segments"
    segments.mkdir(exist_ok=True)
    prior.write(segments/(task+".json"), dict(pid=os.getpid(), native=N, result=completed,
                prior_committed_blocks=len(blocks), new_blocks=completed["published"],
                original_prepared_part_reads=0, effects=False))


def run():
    launch.configure(N)
    with prior.LOCK.open("a") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stat = os.fstat(lease.fileno())
        actual = prior.LOCK.stat()
        assert (stat.st_dev, stat.st_ino) == (actual.st_dev, actual.st_ino)
        log("LOCK_ACQUIRED", pid=os.getpid(), identity=prior.process_identity(os.getpid()),
            path=str(prior.LOCK), device=stat.st_dev, inode=stat.st_ino,
            command=list(sys.orig_argv))
        try:
            launch.validate_owners()
            man = verify_inherited()
            (RUN/"tmp").mkdir(exist_ok=True)
            for i in range(1, ceil(man["missing_blocks"]/12)+1):
                task = f"{N}_segment{i:03d}"
                if not (RUN/"native"/task).exists():
                    prior.phase(lease, "compute", task)
                phase = E.original.phase(RUN, task, "compute")
                value = prior.read(RUN/"segments"/(task+".json"))
                assert phase["pid"] == value["pid"]
                log("COMPUTE_PHASE_EXIT", task=task, exit=phase["exit"],
                    prior_blocks=value["prior_committed_blocks"], new_blocks=value["new_blocks"],
                    complete=value["result"]["complete"])
                print(f"{now()} {task}: added {value['new_blocks']} blocks", flush=True)
            assert value["result"]["complete"] and value["result"]["ready"] == prior.pin(OUT/"READY.json")
            sys.path.append(str(WAVE3))
            from resume_wave3 import isolated_check
            isolated_check(lease, N, RUN)
            check = prior.read(RUN/"READBACK.json")
            assert check["record"]["ready"] == value["result"]["ready"]
            verify_inherited()
            log("READBACK_COMPLETE", receipt=prior.pin(RUN/"READBACK.json"), keys=check["record"]["keys"],
                samples=check["record"]["samples"])
            print(f"{now()} cold readback verified {check['record']['keys']} keys and {check['record']['samples']} samples",
                  flush=True)
        except BaseException as e:
            log("ERROR", error=repr(e), trace=traceback.format_exc())
            raise
        finally:
            log("LEAVING_LOCK_CONTEXT")


if __name__ == "__main__":
    func, = sys.argv[1:]
    {"stage":stage, "run":run}[func]()
