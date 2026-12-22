"""Exact read-only preflight and a future one-owner PRICE265 handoff."""
from collections import Counter
from csv import DictReader
from datetime import datetime, timedelta
from gzip import open as gzopen
from importlib.util import module_from_spec, spec_from_file_location
import io
import json
import os
from pathlib import Path
import shutil
import sys

import launch
import run_wave7 as wave

prior, E = launch.prior, launch.E
WORK, WAVE7, NATIVE = launch.WORK, launch.WAVE7, launch.NATIVE
WAVE8 = WORK.with_name("wave8")
RUN = launch.configure(NATIVE)
PARALLEL = WORK.parents[1]
RESULT = WORK / "RESULT.json"
SLOT = WORK / "COORDINATOR_SLOT.json"
TASK = f"{prior.SCOPE_ID}.SHARADAR:{NATIVE}"
CROSS = PARALLEL / "cross26/wave6"
CROSS_TASK = "cross26.00.2016.segment.032_040"
MODERATOR = "REF_REDACTED"

spec = spec_from_file_location("_wave8_preflight", WAVE8 / "prepare.py")
reference = module_from_spec(spec)
spec.loader.exec_module(reference)


def argv(script, *args):
    return [sys.executable, "-B", "-u", str(WORK / script), *args]


def commands():
    return dict(read_only=argv("prepare.py", "verify"),
                future_only=argv("prepare.py", "run-after-predecessors", "<coordinator-slot-sha256>"),
                future_independent_arithmetic=argv("independent_arithmetic.py", "verify"))


def old_outputs():
    wave.no_duplicate(NATIVE)
    for root in (WAVE7, WAVE8):
        assert not (root / RUN.name).exists()
    found = reference.existing_outputs()
    assert not found["exact_commit_ready_check_or_segment_paths"] and not found["owner_snapshot_rows"], found
    legacy = prior.FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
    checks = (
        ("PRICE188", "C_PRICE188其余63桶实际演算_v95/buckets/bucket_03/result.json", "output_parts"),
        ("RECURSIVE77", "C_递归77双路读取入口修复_v100/buckets/bucket_03/run1/result.json", "outputs"),
    )
    owners = []
    for family, name, field in checks:
        path = legacy / name
        hits = [r for r in prior.read(path)[field] if r["native"] == NATIVE]
        assert not hits, ("LEGACY_HIT_REQUIRES_SEPARATE_REVIEW", family, hits)
        owners.append(dict(family=family, metadata=prior.pin(path), matches=0))
    return dict(found, legacy_owners=owners, reusable_2010_blocks=0, candidate_payloads_opened=0)


def prepared_grid(manifest):
    import numpy as np

    refs = [*manifest["price_parts"], manifest["qualification_array"], manifest["calendar"]]
    for ref in [*refs, manifest["qualification_index"]]:
        assert prior.pin(Path(ref["path"])) == ref
    quality = prior.read(Path(manifest["qualification_index"]["path"]))
    appointments = quality["appointments"]
    with np.load(io.BytesIO(Path(manifest["qualification_array"]["path"]).read_bytes()), allow_pickle=False) as z:
        ids, decision_dates, states = z["native"], z["date"], z["state"]
        assert states.shape == (len(appointments), quality["exact_native_axis_count"]) == (252, 21052)
        matches = np.flatnonzero(ids == NATIVE)
        assert len(matches) == 1
        assert decision_dates.tolist() == [r["decision_session"] for r in appointments]
        days = [r["observation_session"] for r, code in zip(appointments, states[:, matches[0]], strict=True) if code == 1]
    with gzopen(manifest["calendar"]["path"], "rt", newline="") as file:
        calendar = [row["session_date"] for row in DictReader(file)]
    assert calendar == sorted(set(calendar))
    assert days == manifest["target_days"] == [day for day in calendar if day.startswith("2010-")]
    session_number = {day: i for i, day in enumerate(calendar)}
    for row in appointments:
        assert calendar[session_number[row["observation_session"]] + 1] == row["decision_session"]
        assert datetime.fromisoformat(row["score_at"]) - datetime.fromisoformat(row["quote_ready_at"]) == timedelta(seconds=1)
    assert len(days) == 252 and len({(d, i) for d in days for i in range(316)}) == 79632
    return dict(observation_days=days, decision_days=[r["decision_session"] for r in appointments],
                date_digest=E.digest(days), eligible_days=len(days), calendar_gaps=0, duplicates=0,
                decision_date_first=appointments[0]["decision_session"], decision_date_last=appointments[-1]["decision_session"],
                earliest_observation=days[0], latest_observation=days[-1], expected_keys=316*len(days),
                reference_paths=[*refs, manifest["qualification_index"]], strict_first_availability_proven=False)


def observation():
    identity = reference.lock_state()
    assert (identity["device"], identity["inode"]) == (16777232, 103179891)
    rows = [
        ("Cross26 032–040", CROSS_TASK, CROSS/"LOCK_ACQUIRED.json", CROSS/"NATIVE_RESULT.json"),
        ("Fiscal next", "fiscal162.201802.201803", PARALLEL/"fiscal/wave12/RESULT.json", None),
        ("Monthly and Daily pair", "month61.33.2013 + other39-daily6.52.2023", PARALLEL/"monthly/wave16/PAIR_CONFIGURATION.json", None),
    ]
    return dict(at=wave.now(), lock=identity, reservations=[
        dict(lane=lane, scope=scope, source=prior.pin(registration), terminal_path=str(terminal) if terminal else None,
             terminal=prior.pin(terminal) if terminal and terminal.is_file() else None)
        for lane, scope, registration, terminal in rows],
        precedence="Cross26 032–040 has the current reservation. Wave 9 awaits its real clean terminal and release, then any earlier reserved work in controller order, then its own authorized slot.",
        current_turn_has_production_time_slot=False)


def install_read_audit():
    inherited = prior.read(WAVE8/"2010_03_192451/PREFLIGHT.json")
    approved = {Path(ref["path"]) for ref in [*inherited["price_parts"], inherited["calendar"], inherited["qualification_array"]]}
    hits = Counter()

    def audit(event, args):
        assert event != "fcntl.flock", "read-only preflight must never test or take a flock"
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if path.is_relative_to(prior.FACTOR) and path.suffix in {".parquet", ".npz", ".npy", ".gz", ".zip"}:
            assert path in approved, ("UNAPPROVED_DATA_BODY", path)
            hits[str(path)] += 1
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            assert path.is_relative_to(WORK), ("WRITE_OUTSIDE_WAVE9", path)

    sys.addaudithook(audit)
    return hits


def verify_staged_plan():
    p = prior.read(RESULT)
    for ref in p["deliverables"] + p["source_code"]:
        assert prior.pin(Path(ref["path"])) == ref
    assert not any((RUN/name).exists() for name in ("runs", "native", "READBACK.json"))
    frozen = launch.check_manifest(NATIVE)
    assert frozen["component_keys"] == 79632 and frozen["blocks"] == 63 and not frozen["prespecified_keys"]
    assert frozen["commands"] == commands()
    return p, frozen


def stage():
    inventory = old_outputs()
    old_run = WAVE8 / "EXECUTION_RESULT.json"
    previous = prior.read(old_run)
    assert previous["status"] == "PASS" and previous["bucket"]["remaining_natives"][0] == NATIVE
    moderator = WAVE8 / "MODERATOR_FULL_STRUCTURE_192451.json"
    md = prior.read(moderator)
    assert md["status"] == "PASS_INDEPENDENT_ALL_COORDINATES_AND_BOUND_PAYLOADS"
    assert (md["scope"], md["commit_count"], md["distinct_coordinates"]) == (192451, 63, 79632)
    item, ctx = launch.context()
    owner, scope, target, pre, expected, samples, _, _ = ctx
    frozen_queue = prior.GOAL / "technical_generic_execution_queue_v1/run.py"
    assert "for sid in sorted(target['targets'],key=int):" in frozen_queue.read_text()
    candidates = set(map(int, target["targets"]))
    missing = previous["bucket"]["remaining_natives"]
    assert missing == sorted(missing) == sorted(set(missing) & candidates)
    assert len(candidates)-len(missing) == 12 and len(samples) == 56
    assert all(int(r["key"][1].split(":")[-1]) in candidates-set(missing) for r in samples)
    assert len({r[0] for r in pre["catalog_components"]}) == 265
    assert len(set(map(tuple, pre["catalog_components"]))) == 316 and expected["before_production"]
    assert prior.read(owner/"PRODUCTION_RELEASE.json")["status"] == "EXPECTED_NATIVE0_BOUND_NOT_PRODUCTION_PASS"
    launch.stage(NATIVE, item, ctx)
    manifest_path = RUN / "PREFLIGHT.json"
    manifest = prior.read(manifest_path)
    manifest["commands"] = commands()
    revised = RUN / "PREFLIGHT.pending.json"
    prior.write(revised, manifest)
    revised.replace(manifest_path)
    manifest = launch.check_manifest(NATIVE)
    grid = prepared_grid(manifest)
    days = grid["observation_days"]
    assert target["targets"][str(NATIVE)] == days
    price_parts = {r["path"]:r for r in manifest["price_parts"]}
    index = E.original.doc(scope["native_index"])["observations"][str(NATIVE)]
    windows = [r for r in index["windows"] if r["day_start"] <= days[-1]]
    assert len(windows) == len(price_parts) == 12 and {r["path"] for r in windows} == price_parts.keys()
    assert all(r["part_sha256"] == price_parts[r["path"]]["sha256"] for r in windows)
    disk_free = shutil.disk_usage(WORK).free
    assert disk_free >= (8 << 30)+(512 << 20)
    slot = observation()
    binding_refs = [prior.pin(p) for p in sorted(RUN.iterdir()) if p.is_file()]
    setup_files = [Path(__file__).resolve(), WORK/"launch.py", WORK/"check_wave3.py", WORK/"independent_arithmetic.py",
                   WAVE8/"prepare.py", WAVE8/"independent_arithmetic.py", WAVE7/"launch.py",
                   WAVE7/"check_wave3.py", WAVE7/"run_wave7.py", Path(prior.__file__).resolve(),
                   WORK.parent/"wave5/run_wave5.py", WORK.parent/"wave3/resume_wave3.py"]
    result = dict(status="PASS", status_scope="READ_ONLY_PREFLIGHT_NO_PRODUCTION", at=wave.now(),
                  scope_id=prior.SCOPE_ID, task=TASK, native=NATIVE, task_keys=["F03-03","02:F03-03"],
                  previous=prior.pin(old_run), moderator_previous=prior.pin(moderator),
                  owner_inventory=inventory, grid=grid, native_index=scope["native_index"], source_windows=windows,
                  original_queue=prior.pin(frozen_queue), eligible_key_count=79632, parts=manifest["price_parts"],
                  prepared_price_bytes=manifest["part_bytes"],
                  segments_block_counts=[12,12,12,12,12,3], max_phase_rss=manifest["phase_rss_cap_bytes"],
                  max_threads=manifest["threads"], disk_free=disk_free, original_numeric_samples=0,
                  structural_check=dict(keys=79632,parts=63,phase="isolated compact decoder under inherited flock"),
                  arithmetic_plan=argv("independent_arithmetic.py","plan"),
                  queue=slot, commands=commands(), exact_executed_stage=list(sys.orig_argv),
                  source_code=[prior.pin(p) for p in setup_files], deliverables=binding_refs,
                  new_produced_keys=0, new_formal_keys=0, flock_attempted=False, api_used=False)
    prior.write(RESULT,result)
    return dict(status="STAGED", native=NATIVE, preflight=prior.pin(manifest_path), tracked_keys=79632)


def admit(expected_sha):
    assert SLOT.is_file() and SLOT.resolve() == SLOT
    assert prior.pin(SLOT)["sha256"] == expected_sha
    slot = prior.read(SLOT)
    assert slot["issuer_chat"] == MODERATOR and slot["decision"] == "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE"
    assert slot["task"] == TASK and slot["output_owner"] == str(RUN)
    assert slot["prepared_plan"] == prior.pin(RUN/"PREFLIGHT.json")
    begin, end = (datetime.fromisoformat(slot[key]) for key in ("start_at","end_at"))
    assert begin.tzinfo is not None and end.tzinfo is not None and begin <= datetime.fromisoformat(wave.now()) < end

    cross_receipt_path = CROSS/"NATIVE_RESULT.json"
    cross_result = prior.read(cross_receipt_path)
    assert cross_result["task"] == CROSS_TASK
    assert cross_result["status"] == "BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATES_PASSED"
    assert cross_result["checked_keys"] == 15808 and cross_result["fixed_state_samples"] == 21
    cross_proof = reference.checked(cross_result["comparison"])
    assert cross_proof["independent_samples"] == 21 and cross_proof["differences"] == 0
    cross_owner = reference.checked(cross_result["acquisition"])
    cross_leaving = reference.checked(cross_result["leaving"])
    assert (cross_owner["pid"],cross_owner["device"],cross_owner["inode"]) == (
        cross_leaving["pid"],cross_leaving["device"],cross_leaving["inode"])
    assert (cross_leaving["device"],cross_leaving["inode"]) == (16777232,103179891)
    assert prior.process_identity(cross_owner["pid"]) != tuple(cross_owner["identity"])
    queue = slot["predecessors"]
    assert queue and queue[0]["scope"] == CROSS_TASK
    assert len({item["scope"] for item in queue}) == len(queue)
    for i, item in enumerate(queue):
        release = reference.checked(item["resolution"])
        assert release["scope"] == item["scope"] and release["issuer_chat"] == MODERATOR
        if i == 0:
            assert release["disposition"] == "NATIVE_COMPLETE_AND_RELEASED"
            assert release["completion_evidence"] == prior.pin(cross_receipt_path)
        if release["disposition"] == "COORDINATOR_RELEASED_RESERVATION":
            continue
        assert release["disposition"] == "NATIVE_COMPLETE_AND_RELEASED"
        assert isinstance(reference.checked(release["completion_evidence"]), dict)
        for phase in ("compute", "check"):
            exits = release["native_terminals"][phase]
            assert exits and (i or cross_result[f"{phase}_exit"] in exits)
            for ref in exits:
                row = reference.checked(ref)
                assert row.get("phase",phase) == phase and row.get("native_exit",row.get("exit_code")) == 0
                assert row.get("supervisor_exit",0) == 0 and row.get("reason") is None
                assert row.get("source") == "OWN_SUBPROCESS_WAIT" or row.get("native_wait") is True or (
                    row.get("reconciled_orphan") is False and row.get("supervisor_start_identity") and row.get("proofs"))
    return dict(slot=prior.pin(SLOT), predecessor=prior.pin(cross_receipt_path), lock=reference.lock_state())


def run_after_predecessors(expected_sha):
    before = admit(expected_sha)
    assert not before["lock"]["openers"] and not (WORK/"TRIALS.jsonl").exists()
    verify_staged_plan()
    try:
        with launch.compute_lease() as lease:
            lock = os.fstat(lease.fileno())
            assert (lock.st_dev,lock.st_ino) == (before["lock"]["device"],before["lock"]["inode"])
            after = admit(expected_sha)
            assert after["slot"] == before["slot"] and after["predecessor"] == before["predecessor"]
            assert set(after["lock"]["openers"]) <= {os.getpid()}
            wave.append("LOCK_ACQUIRED", pid=os.getpid(), identity=prior.process_identity(os.getpid()),
                        path=str(prior.LOCK), device=lock.st_dev, inode=lock.st_ino, slot=before["slot"],
                        command=list(sys.orig_argv))
            try:
                wave.one(lease, NATIVE)
                wave.append("ALL_READ_BACK")
            except BaseException as error:
                wave.append("ERROR", native=NATIVE, error=repr(error))
                raise
            finally:
                wave.append("LEAVING_LOCK_CONTEXT")
    except BlockingIOError:
        return 75
    return 0


if __name__ == "__main__":
    mode, *args = sys.argv[1:]
    if mode == "run-after-predecessors" and len(args) == 1:
        sys.exit(run_after_predecessors(args[0]))
    assert not args and mode in ("stage", "verify")
    tracked = install_read_audit()
    if mode == "stage":
        output = stage()
    else:
        result, staged = verify_staged_plan()
        assert prepared_grid(staged) == result["grid"]
        old_outputs()
        output = dict(status="READ_ONLY_PREFLIGHT_REPLAYED", native=NATIVE, keys=79632, blocks=63,
                      lock=reference.lock_state(), verified_production_path=False, stage=prior.pin(RESULT))
    print(json.dumps(dict(output, audited_data_body_paths=tracked, flock_attempted=False,
                          production_started=False, executed_argv=list(sys.orig_argv)),ensure_ascii=False))
