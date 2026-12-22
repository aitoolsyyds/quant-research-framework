"""Reconcile the frozen queue and exercise Day56's original controls in plan mode."""
from collections import Counter
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W13 = HERE.with_name("wave13")
spec = importlib.util.spec_from_file_location("_daily56_previous_entry", W13 / "launch55.py")
previous = importlib.util.module_from_spec(spec)
spec.loader.exec_module(previous)
S, W, R, D, H = previous.S, previous.W, previous.R, previous.D, previous.P.H
TASK, PRIOR = "other39-daily6.56.2023", previous.TASK
KEYS, SAMPLES, FRAMES, PARTS = 66036, 72, 1268, 11
FROZEN = S.FROZEN / TASK / "execution_v1"
BOARD = S.BOARD / "V1.2全量验收/daily6_wave14_56_2023_run_001"
FORMAL = W13 / "acceptance55/MODERATOR_FORMAL_ACCEPTANCE.json"
PAIR = S.PARALLEL / "monthly/wave24/controller_runs/mp33_dp55_20261208_1537"
TECH = S.PARALLEL / "technical/wave9/std5_full_year_candidate_v3"
FISCAL = S.PARALLEL / "fiscal/wave14"
scope = previous.scope


def write(path, value):
    scope(previous.P.write, {"HERE": HERE})(path, value)


def official_position():
    snapshot = H.raw_formal()
    raw = snapshot["raw"]
    axis = json.loads(raw[H.L.PROGRESS])[S.AXIS]
    matrix = H.frozen_matrix()
    queue_path = H.QUEUE / "QUEUE.json"
    queue = S.read(queue_path)["tasks"]
    original_progress = S.pin(H.QUEUE / "PROGRESS.json")
    old_prefix = [row["task"] for row in W.checked(original_progress)]
    assert old_prefix == queue[:len(old_prefix)] and old_prefix[-1] == "other39-daily6.48.2023"
    events = {}
    for line in raw[H.L.EVENTS].splitlines():
        event = json.loads(line)
        task = event.get("task_id")
        if event.get("event") != S.EVENT:
            assert task not in matrix and set(event.get("slots") or []).isdisjoint(matrix)
            continue
        assert task in matrix and task not in events and event["slots"] == [task]
        assert (event["keys"], event["samples"]) == (matrix[task]["keys"], matrix[task].get("samples", 72))
        events[task] = event
    assert len(queue) == len(set(queue))
    assert len(events) == axis["accepted_bucket_years"] and sum(e["keys"] for e in events.values()) == axis["accepted_keys"]
    assert len(matrix) == axis["planned_bucket_years"] and sum(e["keys"] for e in matrix.values()) == axis["planned_keys"]
    missing = [task for task in queue if task not in events]
    assert set(missing) == matrix.keys() - events.keys() and len(missing) == 130
    assert queue[queue.index(PRIOR) + 1] == missing[0] == TASK
    accept_ref = S.pin(FORMAL)
    accept = W.checked(accept_ref)
    e = events[PRIOR]
    assert accept["status"] == "PASS_DAILY_55_2023_FORMAL" and accept["added"] == [PRIOR] and accept["repeat_added"] == []
    assert accept["progress"] == axis and accept["event"] == e and accept["candidate"] == e["evidence"]
    assert (axis["accepted_bucket_years"], axis["planned_bucket_years"], axis["accepted_keys"]) == (894, 1024, 53279802)
    c = W.checked(e["evidence"])
    assert c["task_id"] == PRIOR and e["keys"] == c["keys"] == 71436 and e["samples"] == c["samples"] == 72
    branch = W.checked(c["result"])
    assert c["result"] == S.pin(previous.RESULT) and c["B_receipt"] == branch["receipt"]
    assert branch["status"] == "PASS" and W.checked(branch["scheduler_exit"])["native_exit"] == 0
    pair_ref = S.pin(PAIR / "RESULT.json")
    pair = W.checked(pair_ref)
    assert c["pair"] == pair_ref and c["outer_wait"] == S.pin(PAIR / "daily.exit.json")
    assert pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
    assert not pair["formal_write"] and not pair["drain"]["other_openers"]
    assert pair["business"]["daily"]["result"] == c["result"] and pair["business"]["daily"]["exits"] == c["native_exits"]
    for role in ("daily", "month"):
        wait = W.checked(S.pin(PAIR / f"{role}.exit.json"))
        assert pair["waits"][role] == wait and wait["native_exit"] == 0 and wait["source"] == "OWN_SUBPROCESS_WAIT"
    return {"current_earliest": TASK, "prior_axis": axis, "formal_52": events["other39-daily6.52.2023"],
            "formal_55": e, "formal_55_acceptance": accept_ref, "prior_pair_terminal": pair_ref,
            "prior_daily_wait": c["outer_wait"], "prior_native_55": c["result"], "frozen_queue": S.pin(queue_path),
            "queue_index_0_based": queue.index(TASK), "previous_queue_task": PRIOR,
            "original_paused_progress": original_progress, "original_paused_last": old_prefix[-1],
            "missing_bucket_years": len(missing), "missing_keys": sum(matrix[t]["keys"] for t in missing),
            "nearby_unbooked_queue": missing[:4], "ledger_files_sha256": {n: H.L.sha(blob) for n, blob in raw.items()}}


def input_plan():
    record = H.frozen_matrix()[TASK]
    ready = S.read(FROZEN / "READY.json")
    projection = S.read(FROZEN / "PROJECTION_SCOPE.json")
    plan, samples = [W.checked(ready[name]) for name in ("first_bucket_plan", "sample_plan")]
    frozen_scope = W.checked(record["scope"])
    assert (record["keys"], record["samples"], record["bucket"], record["year"]) == (KEYS, SAMPLES, 56, "2023")
    assert not record["special_open_input_required"] and plan["scope"] == ready["scope"]
    assert plan["output_keys"] == ready["full_keys"] == frozen_scope["keys"] == KEYS
    assert projection["plan"] == ready["first_bucket_plan"] and projection["samples"] == ready["sample_plan"]
    assert samples["samples"] == frozen_scope["samples"] and samples["tolerance"] == {"abs": 1e-12, "rel": 1e-12}
    keys = [tuple(row["key"]) for row in samples["samples"]]
    assert len(keys) == len(set(keys)) == SAMPLES and Counter(k[2] for k in keys) == {src: 12 for src in S.SOURCES}
    assert plan["exact_candidate_frame_count"] == FRAMES and len(plan["parts"]) == PARTS
    assert plan["existing_cache_reused"] and plan["projected_raw_archive_bytes"] == 0
    refs = [S.pin(FROZEN / "READY.json"), S.pin(FROZEN / "PROJECTION_SCOPE.json"), record["scope"],
            ready["first_bucket_plan"], ready["sample_plan"], ready["targets"]]
    pins = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    pins += [plan[k] for k in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index")]
    return record, ready, plan, samples, projection, refs, {r["path"]: r for r in pins + plan["parts"]}


def old_owners():
    assert BOARD.resolve() == BOARD and not BOARD.exists() and not S.owned_native(TASK).exists()
    assert not any((FROZEN / name).exists() for name in ("PROJECTION.json", "EXPECTED_CANDIDATE.json", "EXPECTED_READY.json"))
    files = subprocess.check_output(["rg", "--files", "--hidden", "--no-ignore", "-g", "RESULT_READY.json",
        "-g", "SEGMENT_READY.json", "-g", "OWNER.json", "-g", "EXPECTED_READY.json",
        "-g", "!**/.venv*/**", str(S.BOARD), str(S.PARALLEL)], text=True, timeout=30).splitlines()
    matches = []
    for path in files:
        row = S.read(path)
        sc = row.get("scope")
        if (TASK in (row.get("task"), row.get("task_id"), row.get("scope_id"), sc)
                or (isinstance(sc, dict) and (sc.get("bucket"), sc.get("year")) == (56, "2023")
                    and row.get("origin") == "REAL")):
            matches.append(S.pin(path))
    assert not matches, matches
    paths = subprocess.check_output(["rg", "--files", "--hidden", "--no-ignore", "-g", "!**/.venv*/**",
        str(S.BOARD), str(S.PARALLEL)], text=True, timeout=35).splitlines()
    historical_named_paths = [path for path in paths if TASK in path or "daily6_wave" in path and "_56_2023_" in path]
    old_prepare = S.GOAL / "other6_ordinary_scope_batch_v1/native" / TASK
    preserved = {name: S.pin(old_prepare / name) for name in ("prepare.launch.json", "prepare.exit.json", "prepare.log")}
    assert {Path(ref["path"]) for ref in preserved.values()} == {
        Path(path) for path in historical_named_paths if not Path(path).is_relative_to(FROZEN.parent)}
    launch, end, log = (W.checked(preserved[name]) for name in ("prepare.launch.json", "prepare.exit.json", "prepare.log"))
    assert launch["argv"][-2:] == ["prepare", TASK] and end["source"] == "OWN_SUBPROCESS_WAIT"
    assert end["native_exit"] == 0 and end["reason"] is None
    assert (launch["pid"], launch["identity"]) == (end["pid"], end["identity"])
    assert (log["task"], log["keys"], log["samples"], log["frames"], log["quote_payload_opens"]) == (
        TASK, KEYS, SAMPLES, FRAMES, 0)
    assert not D.previous_observer.exact_pid(end["pid"], end["identity"])
    ps = subprocess.check_output(["/bin/ps", "-ww", "-axo", "pid=,stat=,command="], text=True, timeout=8)
    peers = []
    for line in ps.splitlines():
        pid, state, argv = line.strip().split(maxsplit=2)
        if "python" in argv.split(maxsplit=1)[0].lower() and (TASK in argv or str(BOARD) in argv) and not state.startswith("Z"):
            peers.append(int(pid))
    assert not peers, peers
    old_inventory = HERE.parent / "wave5/INVENTORY.json"
    return dict(proposed_owner=str(BOARD), historical_native_owner=str(S.owned_native(TASK)),
                manifest_files_checked=len(files), matching_manifests=matches, matching_live_processes=peers,
                historical_named_paths=historical_named_paths,
                historical_metadata_prepare_only=preserved, prior_metadata_prepare_no_quote_payload_opens=True,
                retained_earlier_candidates=[S.pin(HERE.parent / "wave1/README.md"), S.pin(old_inventory)],
                no_older_state_or_output=True)


def scheduling():
    lock = R.LOCK.stat()
    snapshot = R.process_snapshot()
    fiscal_ref = S.pin(FISCAL / "START_CANDIDATE.json")
    fiscal = W.checked(fiscal_ref)
    assert fiscal["status"] == "PASS_READONLY_FISCAL_START_CANDIDATE" and fiscal["scope"] == "fiscal162.201806.201807"
    assert not fiscal["slots_signed"] and not fiscal["production_started"]
    tech_ref = fiscal["original_technical_active_record"]
    tech = W.checked(tech_ref)
    assert tech["scope"] == "price265_std5_v3_2010_03_192707"
    tech_open = [row.strip().split()[0] for row in snapshot["processes"] if str(TECH) in row]
    fiscal_open = [row.strip().split()[0] for row in snapshot["processes"] if str(FISCAL) in row]
    governor = S.load("_daily56_original_resources", S.PIPE / "scheduler_v2/processes.py")
    return dict(at=R.now(), shared_lock=dict(path=str(R.LOCK), device=lock.st_dev, inode=lock.st_ino),
                production_lock_opened=False, available_memory_bytes=governor.memory_available(),
                available_disk_bytes=shutil.disk_usage(BOARD.parent).free,
                observed_same_lock_openers=list(map(int,snapshot["openers"])), technical_scope=tech["scope"],
                technical_live_evidence=tech_ref, technical_matching_openers=list(map(int, tech_open)),
                fiscal_scope=fiscal["scope"], fiscal_candidate=fiscal_ref, fiscal_matching_openers=list(map(int, fiscal_open)),
                fiscal_requires_actual_technical_terminal=fiscal["technical_scope"],
                acceptance_and_predecessor_dispositions_issued_here=False)


def main():
    record, ready, plan, samples, projection, refs, manifest = input_plan()
    opened = scope(previous.P.install_audit, {"HERE": HERE})(manifest)
    initial = official_position()
    owners = old_owners()
    facts = S.validate_input(record | {"plan": ready["first_bucket_plan"]}, hash_cache=True)
    assert facts["verified_references"] == len(manifest) == 30
    assert facts["verified_prepared_parquet_hashes"] == PARTS and facts["qualification_coordinates"] * 6 == KEYS
    assert facts["raw_archive_reads"] == 0 and not facts["quote_payload_decoded"]
    S.verify_pins(refs + list(projection["code"].values()))
    oracle = S.load("_daily56_original_oracle", S.FROZEN / "oracle_job.py")
    materializer, _ = oracle.bind(FROZEN)
    _, _, prior, frames = materializer.preflight()
    assert prior == samples and sum(len(row["windows"]) for row in frames["observations"].values()) == FRAMES
    control = scope(H.preflight_control, {"HERE":HERE, "TASK":TASK, "FROZEN":FROZEN, "BOARD_OWNER":BOARD, "write":write})
    isolated = Path(mkdtemp(prefix="daily56-control-", dir=HERE)) / "owner"
    proof = control(isolated, {"keys":KEYS, "frozen_references":refs}, isolated=True)
    legacy, exact = (proof["dry_runs"][name] for name in ("legacy_registry", "exact_registry"))
    assert W.checked(legacy["exit"])["native_exit"] == 2 and W.checked(exact["exit"])["native_exit"] == 0
    installed = W.checked(S.pin(previous.MATERIAL))["installed"]
    S.verify_pins([installed[key] for key in ("entry", "manifest", "scheduler")])
    original_argv = R.command(Path(proof["config"]["path"]), Path(proof["exact_policy"]["path"]), "plan")
    installed_argv = original_argv[:3] + [installed["scheduler"]["path"]] + original_argv[4:]
    call = scope(previous.P.native_call, {"HERE":HERE, "write":write})
    plan_exit, replay = call(installed_argv, "installed_plan", isolated)
    runtime_exit, runtime = call(D.runtime_readback_argv(installed), "installed_runtime", isolated)
    assert replay["dry_run"] and replay["tasks"] == exact["body"]["tasks"] and not runtime["real_task_started"]
    ended = official_position()
    assert all(initial[k] == ended[k] for k in initial if k != "ledger_files_sha256")
    assert not BOARD.exists() and not (isolated / "state").exists() and not (isolated / "outputs").exists()
    report = dict(status="PASS_DAILY56_FORMAL_AND_ORIGINAL_READONLY_PLAN", at=R.now(), scope=TASK, keys=KEYS,
                  B_samples=SAMPLES, frame_count=FRAMES, official=initial, official_unchanged=(initial == ended),
                  ownership=owners, latest_scheduling_observation=scheduling(),
                  readset=dict(hashes=list(manifest.values()), raw_archive_bytes=0, quote_payload_decoded=False,
                               prepared_parts=PARTS, prepared_bytes=sum(ref["bytes"] for ref in plan["parts"]),
                               logical_input_bytes=plan["logical_encoded_bytes"], caps=plan["caps"], validation=facts,
                               frozen_references=refs, plan=ready["first_bucket_plan"], fixed_samples=ready["sample_plan"],
                               original_oracle=projection["code"], observed_payload_opens=dict(opened)),
                  roles=W.checked(proof["exact_policy"]), original_native=proof, original_native_replay_argv=original_argv,
                  installed_native=plan_exit, installed_runtime=runtime_exit, installed=installed,
                  production_began=False, formal_written=False)
    write(HERE / "PREFLIGHT.json", report)
    print(json.dumps(S.pin(HERE / "PREFLIGHT.json"), ensure_ascii=False))


if __name__ == "__main__":
    main()
