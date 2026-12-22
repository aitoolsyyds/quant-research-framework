"""Select the first unbooked daily6 scope and run its original scheduler plan in isolation."""
from collections import Counter
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import mkdtemp

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
W14 = HERE.with_name("wave14")
spec = importlib.util.spec_from_file_location("_previous_exact_preflight", W14 / "preflight56.py")
old = importlib.util.module_from_spec(spec)
spec.loader.exec_module(old)
S, W, H, D, R = old.S, old.W, old.H, old.D, old.R
retarget = old.scope


def write(path, value):
    retarget(old.previous.P.write, {"HERE": HERE})(path, value)


def select_scope(before):
    raw = before["raw"]
    axis = json.loads(raw[H.L.PROGRESS])[S.AXIS]
    matrix_path = S.FROZEN / "ALL_SCOPE_READY.json"
    matrix = H.frozen_matrix()
    queue_path, old_path = (H.QUEUE / name for name in ("QUEUE.json", "PROGRESS.json"))
    queue = S.read(queue_path)["tasks"]
    original_prefix = [row["task"] for row in S.read(old_path)]
    assert len(queue) == len(set(queue)) and original_prefix == queue[:len(original_prefix)]
    booked = {}
    for event in map(json.loads, raw[H.L.EVENTS].splitlines()):
        task = event.get("task_id")
        if event.get("event") != S.EVENT:
            assert task not in matrix and set(event.get("slots") or []).isdisjoint(matrix)
            continue
        assert task in matrix and task not in booked and event["slots"] == [task]
        assert event["keys"] == matrix[task]["keys"] and event["samples"] == matrix[task].get("samples", 72)
        booked[task] = event
    assert (len(booked), sum(e["keys"] for e in booked.values())) == (axis["accepted_bucket_years"], axis["accepted_keys"])
    assert (len(matrix), sum(r["keys"] for r in matrix.values())) == (axis["planned_bucket_years"], axis["planned_keys"])
    pending = [task for task in queue if task not in booked]
    assert pending and set(pending) == matrix.keys() - booked.keys()
    task = pending[0]
    pos = queue.index(task)
    predecessor = booked[queue[pos - 1]]
    latest = next(reversed(booked.values()))
    assert predecessor == latest and axis["receipt"] == latest["evidence"]["path"]
    last_path = W14 / "acceptance56/MODERATOR_FORMAL_ACCEPTANCE.json"
    terminal = S.read(last_path)
    assert terminal["event"] == predecessor and terminal["candidate"] == predecessor["evidence"]
    assert terminal["added"] == [predecessor["task_id"]] and terminal["repeat_added"] == [] and terminal["progress"] == axis
    candidate = W.checked(predecessor["evidence"])
    pair = W.checked(candidate["pair"])
    assert pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
    assert pair["business"]["daily"]["result"] == candidate["result"]
    assert pair["business"]["daily"]["exits"] == candidate["native_exits"]
    for name, ref in zip(("compute", "check"), candidate["native_exits"], strict=True):
        exit_record = W.checked(ref)
        assert exit_record["phase"] == name and exit_record["native_exit"] == exit_record["supervisor_exit"] == 0
    return matrix[task], dict(queue=S.pin(queue_path), original_paused_checkpoint=S.pin(old_path),
        frozen_matrix=S.pin(matrix_path), ordinal=pos + 1, current_earliest=task, next_not_admitted=pending[1:4],
        previous_event=predecessor, prior_formal_receipt=S.pin(last_path), prior_pair_release=candidate["pair"],
        axis=axis, missing_bucket_years=len(pending), missing_keys=sum(matrix[k]["keys"] for k in pending))


def frozen_contract(record, home):
    task, keys, samples = record["task"], record["keys"], record["samples"]
    ready, projection = (S.read(home / name) for name in ("READY.json", "PROJECTION_SCOPE.json"))
    plan, chosen = (W.checked(ready[name]) for name in ("first_bucket_plan", "sample_plan"))
    scope = W.checked(record["scope"])
    assert plan["scope"] == ready["scope"] and plan["scope"]["bucket"] == record["bucket"]
    assert plan["scope"]["year"] == record["year"] and keys == plan["output_keys"] == ready["full_keys"] == scope["keys"]
    assert (projection["plan"], projection["samples"]) == (ready["first_bucket_plan"], ready["sample_plan"])
    assert chosen["samples"] == scope["samples"] and chosen["tolerance"] == {"abs": 1e-12, "rel": 1e-12}
    ids = {tuple(item["key"]) for item in chosen["samples"]}
    assert len(ids) == len(chosen["samples"]) == samples
    assert Counter(k[2] for k in ids) == {sid: samples // 6 for sid in S.SOURCES}
    assert {s["source_id"] for s in plan["sources"]} == set(S.SOURCES)
    assert plan["existing_cache_reused"] and not record["special_open_input_required"]
    assert plan["projected_raw_archive_bytes"] == 0
    controls = [S.pin(home / "READY.json"), S.pin(home / "PROJECTION_SCOPE.json"), record["scope"],
                ready["first_bucket_plan"], ready["sample_plan"], ready["targets"]]
    refs = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    refs.extend(plan[name] for name in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index"))
    manifest = {ref["path"]: ref for ref in refs + plan["parts"]}
    audit = retarget(old.previous.P.install_audit, {"HERE": HERE})(manifest)
    validation = S.validate_input(record | {"plan":ready["first_bucket_plan"]}, hash_cache=True)
    assert validation["verified_references"] == len(manifest)
    assert validation["verified_prepared_parquet_hashes"] == len(plan["parts"])
    assert validation["qualification_coordinates"] * 6 == keys
    assert not validation["quote_payload_decoded"] and not validation["raw_archive_reads"]
    S.verify_pins(controls + list(projection["code"].values()))
    oracle = S.load("_new_daily6_original_oracle", S.FROZEN / "oracle_job.py")
    materializer, _ = oracle.bind(home)
    _, _, frozen_samples, frames = materializer.preflight()
    assert chosen == frozen_samples
    assert sum(len(block["windows"]) for block in frames["observations"].values()) == plan["exact_candidate_frame_count"]
    fields = dict(task=task, keys=keys, samples=samples, sample_per_source=dict(Counter(k[2] for k in ids)),
        sample_tolerance=chosen["tolerance"], input_refs=list(manifest.values()), frozen_controls=controls,
        source_versions=plan["sources"], mask_and_targets=validation, scope=plan["scope"], caps=plan["caps"],
        frame_count=plan["exact_candidate_frame_count"], cache=plan["parts"], calendar=plan["calendar"],
        cache_encoded_bytes=sum(ref["bytes"] for ref in plan["parts"]), planned_input_bytes=plan["logical_encoded_bytes"],
        observed_approved_payload_opens=dict(audit), quote_payload_decoded=False)
    return fields, controls


def empty_owner(record, home, board):
    task = record["task"]
    historical = S.owned_native(task)
    assert board.resolve() == board and not board.exists() and not historical.exists()
    assert not any((home / name).exists() for name in ("PROJECTION.json", "EXPECTED_CANDIDATE.json", "EXPECTED_READY.json"))
    old_prepare = S.GOAL / "other6_ordinary_scope_batch_v1/native" / task
    check = []
    if old_prepare.is_dir():
        check = [S.pin(old_prepare / name) for name in ("prepare.launch.json", "prepare.exit.json", "prepare.log")]
        launch, exit_record, log = map(W.checked, check)
        assert launch["argv"][-2:] == ["prepare", task] and exit_record["native_exit"] == 0
        assert exit_record["reason"] is None and exit_record["source"] == "OWN_SUBPROCESS_WAIT"
        assert (exit_record["pid"], exit_record["identity"]) == (launch["pid"], launch["identity"])
        assert not D.previous_observer.exact_pid(launch["pid"], launch["identity"])
        assert log["task"] == task and log["quote_payload_opens"] == 0
        assert (log["keys"], log["samples"]) == (record["keys"], record["samples"])
        assert set(old_prepare.iterdir()) == {Path(ref["path"]) for ref in check}
    args = ["rg","--files","--hidden","--no-ignore","-g","!**/.venv*/**",str(S.BOARD),str(S.PARALLEL)]
    files = subprocess.check_output(args, text=True, timeout=35).splitlines()
    manifests = [Path(f) for f in files if Path(f).name in {"RESULT_READY.json", "SEGMENT_READY.json",
                                                             "OWNER.json", "EXPECTED_READY.json"}]
    matches = []
    for path in manifests:
        row = S.read(path)
        own = row.get("scope")
        if task in (row.get("task"), row.get("task_id"), row.get("scope_id"), own):
            matches.append(str(path))
        elif (isinstance(own, dict) and row.get("origin") == "REAL"
                and (own.get("bucket"), own.get("year")) == (record["bucket"], record["year"])):
            matches.append(str(path))
    coordinates = f'{record["bucket"]:02d}_{record["year"]}'
    names = [f for f in files if task in f or ("daily6_wave" in f and coordinates in f)]
    assert not matches and all(Path(f).is_relative_to(home.parent) or Path(f).is_relative_to(old_prepare) for f in names)
    ps = subprocess.check_output(["/bin/ps","-ww","-axo","pid=,stat=,command="], text=True, timeout=8)
    conflict = [line for line in ps.splitlines() if "python" in line.lower() and any(x in line for x in (task, str(board)))]
    assert not conflict, conflict
    return dict(proposed_empty_board=str(board), absent_historical_owner=str(historical),
                metadata_prepare_only=check, matching_production_metadata=matches, matching_processes=conflict,
                scanned_manifests=len(manifests), matching_named_paths=names)


def orig_plan(scope, home, board, inputs, root):
    task = scope["task"]
    target = retarget(H.preflight_control, {"HERE": HERE,"TASK":task,"FROZEN":home,"BOARD_OWNER":board,"write":write})
    bare = root / "owner"
    proof = target(bare, {"keys":scope["keys"], "frozen_references":inputs}, isolated=True)
    old_policy, current = (proof["dry_runs"][n] for n in ("legacy_registry", "exact_registry"))
    assert W.checked(old_policy["exit"])["native_exit"] == 2 and W.checked(current["exit"])["native_exit"] == 0
    config, policy = map(W.checked, (proof["config"], proof["exact_policy"]))
    node, = config["tasks"]
    assert node["id"] == task and node["inputs"] == inputs
    assert node["resume_policy"] == "fresh_only" and node["max_attempts"] == 1
    assert node["command"][4] == "compute" and node["check_command"][4] == "check"
    assert node["command"][-1] == node["check_command"][-1] == node["outputs"][0] == str(bare / "outputs/real_first")
    assert [p["role"] for p in policy["entries"]] == ["compute", "check"]
    assert [p["output_schema"] for p in policy["entries"]] == ["declared_outputs_v1", "validator_receipt_v1"]
    assert all(not p["checkpoint_safe"] and p["limits"]["timeout_seconds"] == node["timeout_seconds"] for p in policy["entries"])
    asserted = dict(rss_bytes=scope["caps"]["rss_bytes"], threads=scope["caps"]["threads"], output_bytes=scope["caps"]["output_bytes"])
    assert all(all(p["limits"][k] == v for k,v in asserted.items()) for p in policy["entries"])
    installed = W.checked(S.pin(W14 / "START_CANDIDATE.json"))["installed"]
    S.verify_pins([installed[n] for n in ("entry", "manifest", "scheduler")])
    argv = R.command(Path(proof["config"]["path"]), Path(proof["exact_policy"]["path"]), "plan")
    argv[3] = installed["scheduler"]["path"]
    call = retarget(old.previous.P.native_call, {"HERE": root, "write": write})
    installed_exit, installed_plan = call(argv, "installed_plan", bare)
    assert installed_plan["dry_run"] and installed_plan["tasks"] == current["body"]["tasks"]
    assert not board.exists() and not (bare / "state").exists() and not (bare / "outputs").exists()
    return dict(original=proof, installed=installed, installed_exit=installed_exit,
                original_compute_argv=node["command"], original_B_argv=node["check_command"],
                validated_config=proof["config"], validated_policy=proof["exact_policy"],
                policy_role_limits={p["role"]:p["limits"] for p in policy["entries"]}, semantics="read_only_plan")


def pair_interface(scope, board, native_plan):
    month_root = S.PARALLEL / "monthly"
    candidates = [(int(match[1]), check) for check in month_root.glob("wave*/MONTH_CONTROL.json")
                  if (match := re.fullmatch(r"wave(\d+)",check.parent.name)) and int(match[1]) > 25]
    daily = dict(scope=scope["task"], owner=str(board), output=str(board / "outputs/real_first"),
                 state=str(board / "state"), private_lock=str(board / "state/scheduler.lock"))
    common = dict(shared_lock_path=str(R.LOCK), inherits_parent_held_fd=True,
                  required_child_arguments=["--slot", "--slot-sha256", "--production-lease-fd"],
                  prior_release_and_queue_identity_checked_by_parent=True, slot_issued=False,
                  daily_exact_native_plan=native_plan["original"]["dry_runs"]["exact_registry"]["exit"])
    if not candidates:
        return dict(status="MONTH_EXACT_NEXT_CONTROL_NOT_YET_PRESENT", daily=daily,
                    monthly=dict(output_from="month.output", state_from="month.state", private_lock_from="month.private_lock"),
                    shared_control=common, production_lock_opened=False)
    _, path = max(candidates)
    receipt = S.pin(path)
    m = W.checked(receipt)
    month = m["month"]
    left, right = board, Path(month["owner"])
    separate = (left.resolve() == left and right.resolve() == right and not left.is_relative_to(right)
                and not right.is_relative_to(left) and not any(Path(p).exists() for p in
                    (daily["state"], daily["output"], month["state"], month["output"])))
    same_lock = m["shared_lock_path"] == str(R.LOCK)
    same_runtime = m["installed"] == native_plan["installed"]
    all_locks = len({daily["private_lock"], month["private_lock"], str(R.LOCK)}) == 3
    year = W.checked(month["year_readset"])
    overlap = bool({ref["path"] for ref in scope["cache"]} & {ref["path"] for ref in year["prepared_payloads"]})
    exact = separate and same_lock and same_runtime and all_locks and not overlap
    return dict(status="PAIR_INTERFACES_COMPATIBLE" if exact else "PAIR_INTERFACE_REQUIRES_REVIEW",
        daily=daily, monthly={k:month[k] for k in ("scope","owner","output","state","private_lock")},
        monthly_control=receipt, shared_control=common, distinct_outputs_and_private_state=separate,
        distinct_private_locks=all_locks, identical_original_lock=same_lock, identical_installed_runtime=same_runtime,
        prepared_payload_overlap=overlap, production_lock_opened=False)


def main():
    baseline = H.raw_formal()
    record, order = select_scope(baseline)
    task = record["task"]
    home = S.FROZEN / task / "execution_v1"
    owner = S.BOARD / f'V1.2全量验收/daily6_wave15_{record["bucket"]:02d}_{record["year"]}_run_001'
    result_root = Path(mkdtemp(prefix="preflight-", dir=HERE))
    inventory = empty_owner(record, home, owner)
    fields, controls = frozen_contract(record, home)
    plans = orig_plan(fields, home, owner, controls, result_root)
    pair = pair_interface(fields, owner, plans)
    final = H.raw_formal()
    assert select_scope(final)[1] == order
    assert not owner.exists() and not (owner / "state").exists()
    report = dict(status="PASS_EXACT_NEXT_DAILY6_READ_ONLY_NATIVE_PLAN", at=R.now(), official_order=order,
                  official_byte_snapshot_unchanged=baseline == final, ownership=inventory, frozen=fields,
                  original_plan=plans, pair_interface=pair, production_started=False,
                  production_lock_opened=False, formal_written=False)
    target = result_root / "PREFLIGHT.json"
    write(target, report)
    print(json.dumps(S.pin(target), ensure_ascii=False))


if __name__ == "__main__":
    main()
