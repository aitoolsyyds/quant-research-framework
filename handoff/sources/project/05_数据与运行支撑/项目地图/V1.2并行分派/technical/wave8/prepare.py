"""Inventory, prepare and reverify exactly one frozen PRICE265 security-year."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import launch
import run_wave7 as wave

prior, E = launch.prior, launch.E
WORK, WAVE7, NATIVE = launch.WORK, launch.WAVE7, launch.NATIVE
PARALLEL = WORK.parents[1]
RUN = WORK / f"2010_03_{NATIVE}"
DAY = PARALLEL / "daily6"
DAY_RESULT = DAY / "wave6/RESULT.json"
PREVIOUS_RESULT = WAVE7 / "EXECUTION_RESULT.json"
RESULT = WORK / "RESULT.json"


def invocation_commands():
    argv = [sys.executable, "-B", "-u", str(Path(__file__).resolve())]
    return dict(repeat_read_only=[*argv, "verify"],
                future_only=[*argv, "run-after-predecessors", str(DAY_RESULT)])


def write_local_manifest_commands():
    path = RUN / "PREFLIGHT.json"
    manifest = prior.read(path)
    inherited = manifest["commands"]
    assert all(Path(command[3]) == WAVE7 / "launch.py" for command in inherited.values())
    manifest["commands"] = invocation_commands()
    replacement = RUN / "PREFLIGHT_COMMANDS_PENDING.json"
    prior.write(replacement, manifest)
    replacement.replace(path)


def checked(ref):
    path = Path(ref["path"])
    assert prior.pin(path) == ref, ("PIN_CHANGED", path)
    return prior.read(path)


def lock_state():
    stat = prior.LOCK.stat()
    cmd = ["lsof", "-Fp", str(prior.LOCK)]
    result = subprocess.run(cmd, text=True, capture_output=True, check=False)
    assert result.returncode in (0, 1)
    openers = [int(line[1:]) for line in result.stdout.splitlines() if line.startswith("p")]
    return dict(at=wave.now(), path=str(prior.LOCK), device=stat.st_dev, inode=stat.st_ino,
                openers=openers, observation_command=cmd, exit=result.returncode, flock_attempted=False)


def existing_outputs():
    name = str(NATIVE)
    cmd = ["rg", "--files", "--hidden", str(prior.FACTOR), str(WORK.parent),
           "-g", "READY.json", "-g", "COMMIT.json", "-g", "READBACK.json",
           "-g", f"CHECK_{name}.json", "-g", f"{name}_segment*.json", "-g", f"*{name}*"]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    files = [Path(line) for line in result.stdout.splitlines()]
    exact_hits = [str(p) for p in files if not p.is_relative_to(WORK) and
                  (name in p.parts or RUN.name in p.parts or p.name == f"CHECK_{name}.json"
                   or p.name.startswith(f"{name}_segment"))]
    latest = WORK.parent / "coverage/技术265进度_当前.json"
    wave7_inventory = WAVE7 / "original_owner_inventory/技术265进度_当前.json"
    snapshots = {Path(prior.read(p)["snapshot"]) for p in (latest, wave7_inventory)}
    owner_hits = [r for p in snapshots for r in prior.read(p)["records"]
                  if int(r["native"]) == NATIVE and str(r["year"]) == "2010"]
    return dict(search_command=cmd, search_exit=result.returncode, paths_inspected=len(files),
                exact_commit_ready_check_or_segment_paths=exact_hits, owner_snapshot_rows=owner_hits,
                inventory_pins=[prior.pin(p) for p in sorted({latest, wave7_inventory, *snapshots})],
                other_paths_named_for_native=sum(name in p.name and p.suffix in (".gz", ".parquet") for p in files))


def legacy_receipts():
    shelf = prior.FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
    case_specs = [
        ("PRICE188", shelf / "C_PRICE188其余63桶实际演算_v95/buckets/bucket_03", "output_parts", 209),
        ("RECURSIVE77", shelf / "C_递归77双路读取入口修复_v100/buckets/bucket_03/run1", "outputs", 107),
    ]
    records = []
    for family, folder, field, keys in case_specs:
        result = folder / "result.json"
        manifest = folder / "window_manifest.json"
        item, = (row for row in prior.read(result)[field] if row["native"] == NATIVE)
        binding = prior.read(manifest)["binding"]
        assert binding["day"] == "2020-12-31" and item["keys"] == keys
        assert Path(item["path"]).stat().st_size == item["bytes"]
        records.append(dict(family=family, score_date=binding["day"], scoped_component_keys=keys,
                            member_pin_from_existing_metadata=item, member_payload_opened=False,
                            metadata=[prior.pin(result), prior.pin(manifest)],
                            reusable_2010_blocks=0))
    return records


def assert_no_duplicate():
    wave.no_duplicate(NATIVE)
    assert not (WAVE7 / RUN.name).exists()
    inventory = existing_outputs()
    assert not inventory["exact_commit_ready_check_or_segment_paths"], inventory
    assert not inventory["owner_snapshot_rows"], inventory
    return inventory


def exact_frozen():
    previous = prior.read(PREVIOUS_RESULT)
    assert previous["status"] == "PASS"
    verified = set(previous["bucket"]["verified_native_years"])
    item, scope_context = launch.context()
    owner, scope, target, specs, expected, samples, _, _ = scope_context
    pending = sorted(set(map(int, target["targets"])) - verified)
    assert pending == previous["bucket"]["remaining_native_years"] and pending[0] == NATIVE
    assert NATIVE % 64 == prior.BUCKET == 3
    order = prior.GOAL / "technical_generic_execution_queue_v1/run.py"
    assert "for sid in sorted(target['targets'],key=int):" in order.read_text()
    days = target["targets"][str(NATIVE)]
    assert days == sorted(set(days)) and len(days) == 252 and all(d.startswith("2010-") for d in days)
    assert len({r[0] for r in specs["catalog_components"]}) == 265
    assert len({tuple(r) for r in specs["catalog_components"]}) == 316
    assert all(int(row["key"][1].split(":")[-1]) in verified for row in samples)
    assert len(samples) == 56 and expected["before_production"]
    return item, scope_context, days, prior.pin(order), owner, scope


def verify(admission_path=None):
    result = prior.read(RESULT)
    assert result["status"] == "PASS" and result["next_native"] == NATIVE
    for ref in result["source_code"] + result["preparation_outputs"]:
        assert prior.pin(Path(ref["path"])) == ref
    prior_expected = prior.read(PREVIOUS_RESULT)
    assert result["ready_for_future_production"]["current_verified_keys"] == prior_expected["bucket"]["verified_keys"]
    assert prior.pin(PREVIOUS_RESULT) == result["prior_execution"]
    assert_no_duplicate()
    manifest = launch.check_manifest(NATIVE)
    assert manifest["commands"] == invocation_commands()
    assert manifest["component_keys"] == 79632 and manifest["blocks"] == 63
    for ref in manifest["price_parts"]:
        assert prior.pin(Path(ref["path"])) == ref
    lock = lock_state()
    assert (lock["device"], lock["inode"]) == (result["lock"]["device"], result["lock"]["inode"])
    return dict(status="PREPARED_AND_VERIFIED", native=NATIVE, keys=manifest["component_keys"],
                blocks=manifest["blocks"], original_samples=0, prepared_d74_sha256_checked=12,
                lock=lock, daily_terminal_exists=(admission_path or DAY_RESULT).is_file(),
                production_started=False, formula_calls=0)


def stage():
    inventory = assert_no_duplicate()
    legacy = legacy_receipts()
    item, context, days, queue_pin, owner, scope = exact_frozen()
    released = prior.read(owner / "PRODUCTION_RELEASE.json")
    assert released["status"] == "EXPECTED_NATIVE0_BOUND_NOT_PRODUCTION_PASS"
    index = E.original.doc(scope["native_index"])["observations"][str(NATIVE)]
    price_parts = {p["path"]: p for p in scope["parts"]}
    windows = [r for r in index["windows"] if r["day_start"] <= days[-1]]
    assert len(windows) == len(price_parts) == 12
    assert {r["path"] for r in windows} == price_parts.keys()
    assert all(r["part_sha256"] == price_parts[r["path"]]["sha256"] for r in windows)
    for ref in price_parts.values():
        assert prior.pin(Path(ref["path"])) == ref
    launch.stage(NATIVE, item, context)
    write_local_manifest_commands()
    manifest = launch.check_manifest(NATIVE)
    assert manifest["component_keys"] == 79632 and manifest["blocks"] == 63
    assert manifest["compute_phases_at_most"] == 6 and manifest["max_new_blocks_per_phase"] == 12
    assert manifest["prespecified_keys"] == [] and manifest["price_parts"] == list(price_parts.values())
    assert shutil.disk_usage(WORK).free >= (8 << 30) + (512 << 20)
    previous = prior.read(PREVIOUS_RESULT)
    by_security_seconds = [
        round(sum(checked(p["exit"])["seconds"] for p in r["native_phases"]), 1)
        for r in previous["batches"]
    ]
    lock = lock_state()
    assert (lock["device"], lock["inode"]) == (previous["same_lock"]["device"], previous["same_lock"]["inode"])
    state = dict(
        status="PASS", coverage="READ_ONLY_INVENTORY_AND_EXACT_PREFLIGHT_ONLY", at=wave.now(),
        task_keys=["F03-03","02:F03-03"], clickup_task_id="14znrcgtw53", scope_id=prior.SCOPE_ID,
        next_native=NATIVE, existing_outputs=inventory, rejected_legacy=legacy, prior_execution=prior.pin(PREVIOUS_RESULT),
        frozen_queue_code=queue_pin, frozen_original_controls=manifest["original_controls"],
        prepared_input_hash_checks=list(price_parts.values()), protected_original_archive_opens=0,
        prepared_input_bytes=manifest["part_bytes"], prepared_native_windows=windows,
        date_count=len(days), first_date=days[0], last_date=days[-1], dates_sha256=E.digest(days),
        original_prespecified_numeric_samples=0, future_phase_blocks=[12,12,12,12,12,3],
        prior_actual_wave7_seconds_including_cold_check=by_security_seconds,
        resource_caps=dict(rss=manifest["phase_rss_cap_bytes"], threads=2, native_output=256 << 20,
                           free_at_observation=shutil.disk_usage(WORK).free),
        lock=lock, current_predecessor_receipts=[prior.pin(p) for p in (
            PARALLEL / "cross26/wave3/RESULT.json", PARALLEL / "fiscal/wave11/BOARD_OWNER_WAIT_PLAN.json",
            DAY / "wave6/CURRENT_BLOCKER.json")],
        ready_for_future_production=dict(candidate_keys=79632, current_verified_keys=727432,
             current_verified_natives=11, expected_after_success_keys=807064, expected_after_success_natives=12,
             expected_after_success_remaining_keys=2070432, eventual_activation_required=True,
             reserved_predecessors=["cross26.00.2016.segment.016_024", "fiscal162.201712.201801",
                                    "any recorded prior monthly reservation", "other39-daily6.51.2023"]),
        commands=dict(executed_stage=list(sys.orig_argv), **invocation_commands()),
        source_code=[prior.pin(p) for p in (Path(__file__).resolve(),WORK/"launch.py",WORK/"check_wave3.py",
            WAVE7/"launch.py",WAVE7/"run_wave7.py",WAVE7/"check_wave3.py",
            WORK.parent/"wave5/run_wave5.py",WORK.parent/"wave3/resume_wave3.py",
            WORK.parent/"wave3/run_wave3.py",Path(prior.__file__).resolve())],
        preparation_outputs=[prior.pin(p) for p in sorted(RUN.iterdir()) if p.is_file()],
        production_started=False, native_processes_started=0, new_structural_keys=0,
        formal_bucket_years_added=0, formal_keys_added=0, shared_writes=False, clickup_written=False)
    prior.write(RESULT, state)
    return verify()


def daily_admission(path):
    path = path.resolve(strict=True)
    assert path.is_relative_to(DAY) and path.name == "RESULT.json"
    result = prior.read(path)
    assert result["status"] == "PASS" and result["scope_id"] == "other39-daily6.51.2023"
    assert result["structure"] == dict(checked=63930, expected=63930, differences=0, mode="full")
    assert result["independent_comparison"] == dict(checked=72, expected=72, differences=0, mode="prespecified_sample")
    for name in ("compute","check"):
        terminal = checked(result["native"][name]["exit"])
        assert terminal["phase"] == name and terminal["native_exit"] == terminal["supervisor_exit"] == 0
        assert terminal["reason"] is None
    admitted = checked(result["admission"])
    earlier = admitted["earlier"]
    assert earlier["ready"] and all(earlier[name]["ready"] for name in ("technical","cross26","fiscal","monthly"))
    lock = prior.LOCK.stat()
    assert (admitted["device"],admitted["inode"]) == (lock.st_dev,lock.st_ino)
    last_comparison = checked(result["receipt"])
    assert last_comparison["status"] == "passed" and last_comparison["complete"]
    assert prior.process_identity(admitted["pid"]) is None
    return prior.pin(path)


def run_after_predecessors(path):
    if not path.is_file():
        print("RESERVED_DAILY_51_TERMINAL_ABSENT_NO_FLOCK", file=sys.stderr)
        return 75
    daily = daily_admission(path)
    assert not (WORK / "TRIALS.jsonl").exists()
    try:
        with launch.compute_lease() as lease:
            st = os.fstat(lease.fileno())
            assert (st.st_dev,st.st_ino) == (prior.LOCK.stat().st_dev,prior.LOCK.stat().st_ino)
            assert daily_admission(path) == daily
            verify(path)
            wave.append("LOCK_ACQUIRED", pid=os.getpid(), identity=prior.process_identity(os.getpid()),
                        path=str(prior.LOCK), device=st.st_dev, inode=st.st_ino, daily_predecessor=daily,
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
        sys.exit(run_after_predecessors(Path(args[0])))
    assert not args and mode in ("stage","verify")
    print(json.dumps((stage if mode == "stage" else verify)(), ensure_ascii=False))
