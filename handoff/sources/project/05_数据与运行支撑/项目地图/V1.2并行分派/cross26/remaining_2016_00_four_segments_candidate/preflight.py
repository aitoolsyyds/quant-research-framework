"""Read-only Cross26 2016/00 evidence and four frozen segment candidates."""
from collections import Counter
from datetime import datetime
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
LANES = CROSS.parent
PROJECT = HERE.parents[4]
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
WAVE16 = CROSS / "wave16_frozen_176_184_candidate"
ATTEMPT = WAVE16 / "attempt-001"
LOCK = LANES / "v12-heavy.lock"
SCOPE = "cross26.00.2016"
REMAINING = ("192_200", "208_216", "224_232", "240_248")
BOUND = ((16, 16640, 25), (16, 16276, 16), (16, 16224, 19), (12, 12194, 35))


def need(check, reason):
    if not check:
        raise ValueError(reason)


def pin(path):
    need(path.is_absolute() and path.resolve() == path, f"NONCANONICAL_EVIDENCE:{path}")
    data = path.read_bytes()
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def read(ref):
    path = Path(ref["path"])
    raw = path.read_bytes()
    need(path.resolve() == path and (len(raw), sha256(raw).hexdigest()) ==
         (ref["bytes"], ref["sha256"]), f"EVIDENCE_CHANGED:{path}")
    return json.loads(raw)


def read_only(event, args):
    if event in {"fcntl.flock", "fcntl.lockf", "os.rename", "os.remove", "os.mkdir", "os.rmdir",
                 "os.symlink", "os.link", "socket.connect", "subprocess.Popen", "os.system",
                 "os.posix_spawn", "os.fork"}:
        raise RuntimeError("READ_ONLY:" + event)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        mode = args[2] or 0
        need(not mode & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
             f"FILE_WRITE_FORBIDDEN:{path}")
        need(path != LOCK and path.suffix not in {".npy", ".parquet"}, f"BODY_OR_LOCK_READ_FORBIDDEN:{path}")


def wave16_terminal(custody):
    identity, wait, wait_ref, result_ref = custody.previous_close.read_success(
        ATTEMPT, SCOPE + ".segment.176_184", 16640, 13)
    release_ref = pin(ATTEMPT / "continuation_wait/SAME_INODE_RELEASE.json")
    release = read(release_ref)
    result = read(result_ref)
    st = LOCK.stat()
    need((st.st_dev, st.st_ino) == (identity["device"], identity["inode"])
         and custody.close_proof(release_ref, identity, wait_ref, result_ref, wait["at"]) == release["closed_at"]
         and not result["whole_year_complete"] and result["formal_writes"] == result["formal_credit"] == 0
         and result["states"] == {"HELD": 16640}
         and result["finite_numeric_samples"] == 0, "EXACT_WAVE16_ACTUAL_PARENT_AB_RELEASE_REQUIRED")
    return result, {"parent": wait_ref, "parent_pid": wait["pid"], "parent_exit": wait["native_exit"],
                    "native_phases": {phase: [{"receipt": ref, "pid": read(ref)["pid"],
                                                 "exit": read(ref)["native_exit"]} for ref in refs]
                                      for phase, refs in result["native_terminals"].items()},
                    "result": result_ref, "release": release_ref, "identity": identity,
                    "closed_at": release["closed_at"]}


def source_contract(queue, plans):
    adopted = read(queue["input_source_binding"])
    request, gold, capsule = (read(adopted[key]) for key in ("request", "gold", "capsule"))
    root = read(adopted["root_expected"])
    expected = read(adopted["expected_receipt"])
    closure_ref = plans[0]["original_input_closure"]
    closure = read(closure_ref)
    proof = adopted["input_mapping"]["mapping"]
    phases = proof.get("native") or proof["source"]["native"]
    need(adopted["request"] == queue["request"] == gold["request"] == capsule["request"]
         and adopted["gold"] == queue["gold"] == expected["gold"]
         and next(item for item in root["years"] if item["year"] == "2016")["receipt"] == adopted["expected_receipt"]
         and root["status"] == "ROOT2013_2022_ORIGINAL_ORACLE_INPUT_NATIVE_PROMOTION_ACCEPTED_NOT_FACTOR"
         and adopted["input_provenance_kind"] == queue["input_provenance_kind"] == "ROOT_ADOPTED_ORIGINAL_NATIVE_INPUT"
         and adopted["year"] == "2016" and capsule["origin"] == "REAL" and request["mode"] == "prepared_real"
         and adopted["original_prepare_exit"] == phases["prepare"]["exit"]
         and expected["input_mapping"] == adopted["input_mapping"]
         and all(adopted[name] == expected["input_mapping"][name] for name in ("capsule", "input_qa"))
         and read(adopted["input_qa"])["capsule"] == adopted["capsule"]
         and closure["input_source_binding"] == queue["input_source_binding"]
         and all(capsule.get(field) is None for field in ("actual_published_at", "actual_available_at", "actual_received_at"))
         and len(request["sources"]) == 26 and len(gold["values"]) == 312,
         "EXACT_ROOT_ADOPTED_2016_00_SOURCE_REQUIRED")
    for rows in (phases, expected["native"]):
        for phase, refs in rows.items():
            if not isinstance(refs, dict) or "exit" not in refs:
                continue
            launch, stop = read(refs["launch"]), read(refs["exit"])
            need(stop["source"] == "OWN_SUBPROCESS_WAIT" and stop["native_exit"] == 0
                 and stop["pid"] == launch["pid"] and stop["identity"] == launch["identity"]
                 and stop["reason"] is None and launch["rss_cap"] == 1 << 30,
                 f"ORIGINAL_INPUT_OR_GOLD_NATIVE_WAIT:{phase}")
    first = plans[0]["source_pins"]
    need((len(first), len({ref["path"] for ref in first})) == (204, 204)
         and all(plan["source_pins"] == first and plan["request"] == queue["request"] and plan["gold"] == queue["gold"]
                 and plan["shared_manifest"] == adopted["capsule"] and plan["original_input_closure"] == closure_ref
                 and (plan["rss_bytes"], plan["threads"], plan["output_bytes"]) == (1 << 30, 2, 256 << 20)
                 for plan in plans), "EXACT_COMMON_SOURCE_SET_AND_CAPS_REQUIRED")
    for ref in first + capsule["files"]:
        path = Path(ref["path"])
        need(path.resolve() == path and path.stat().st_size == ref["bytes"], f"SOURCE_METADATA_CHANGED:{path}")
    for role in ("output_mask", "reference_mask", "node_proofs", "calendar"):
        ref = request["input"][role]
        need(pin(Path(ref["path"])) == ref, f"FROZEN_REFERENCE_META_DIGEST:{role}")
    return request, gold, {"input_binding": queue["input_source_binding"], "root_adoption": adopted["root_expected"],
                           "input_closure": closure_ref, "prepared_manifest": adopted["capsule"],
                           "input_QA": adopted["input_qa"], "gold": adopted["gold"],
                           "original_input_waits": phases, "original_expected_waits": expected["native"],
                           "declared_source_pins_metadata_matched": len(first),
                           "source_components": len(request["sources"]), "prepared_market_body_opens": 0,
                           "market_source_clock": {key: capsule.get(key) for key in
                                                   ("actual_published_at", "actual_available_at", "actual_received_at")},
                           "future_original_A_revalidates_all_sha_pins_and_carrier": True}


def segment_grid(bridge, plan, request, gold, job):
    keys, fixed = bridge.frozen_grid(plan, request, gold)
    dates = plan["selected_endpoint_dates"]
    needed = [tuple(row["key"]) for row in gold["values"] if row["key"][0] in dates]
    need(len(keys) == job["expected_keys"] and len(needed) == len(fixed) == job["sample_count"]
         and set(needed) == set(fixed) and set(dates) == {key[0] for key in keys},
         "QUEUE_GRID_SAMPLE_OR_DATE_MISMATCH:" + job["id"])
    return keys, fixed


def retained(custody, result, queue, plans, bridge, request, gold):
    prior_queue = read(result["queue"])
    rows = custody.prefix() + [(prior_queue["jobs"][-1], result["completion"])]
    need(len(rows) == 12 and prior_queue["jobs"] == [job for job, _ in rows],
         "EXACT_TWELVE_PREFIX_COMPLETIONS_REQUIRED")
    keys, samples, dates, paths, hashes = set(), set(), set(), set(), set()
    readbacks, payload = [], []
    fixed_fields = ("selected_endpoint_dates", "prespecified_sample_keys", "request", "gold",
                    "shared_manifest", "source_pins", "scope", "full_output_endpoints")
    for (job, completion), original, original_plan in zip(rows, queue["jobs"][:12], plans[:12], strict=True):
        live_plan = read(job["plan"])
        need(all(job[k] == original[k] for k in ("id", "offsets", "expected_keys", "sample_count"))
             and all(live_plan[k] == original_plan[k] for k in fixed_fields), "RETAINED_FROZEN_SLICE_CHANGED:" + job["id"])
        group = read(completion)["validated_group"]
        proof = custody.base.ORIGINAL.validated_job(queue, job, group)
        partial = read(proof["partial_check"])
        a, b = read(proof["exit"]), read(group["check_exit"])
        need(proof["kind"] == "NEW_NATIVE_SEGMENT" and a["source"] == b["source"] == "OWN_SUBPROCESS_WAIT"
             and a["native_exit"] == b["native_exit"] == partial["differences"] == 0
             and a["reason"] is b["reason"] is None and partial["states"] == {"HELD": job["expected_keys"]},
             "RETAINED_ORIGINAL_AB_OR_B_COMPARISON_FAILED:" + job["id"])
        expected, fixed = segment_grid(bridge, original_plan, request, gold, original)
        local, observed_fixed = set(), {}
        digest = sha256()
        for item in proof["pairs"]:
            path = Path(item["path"])
            need(item["path"] not in paths and item["sha256"] not in hashes and pin(path) == item,
                 f"DUPLICATE_OR_DRIFTED_RETAINED_PART_OR_RANKS:{path}")
            paths.add(item["path"])
            hashes.add(item["sha256"])
            if not path.name.startswith("part"):
                continue
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                for line in stream:
                    row = json.loads(line)
                    key = (row["period"], row["native"], row["source_id"], row["component"])
                    state = (row["state"], row["raw"], row["exact"])
                    need(key in expected and key not in local and state == ("HELD", None, None),
                         "RETAINED_ROW_DUPLICATE_OR_GRID_STATE_MISMATCH:" + job["id"])
                    local.add(key)
                    if key in fixed:
                        observed_fixed[key] = state
                    digest.update(json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
        selected = set(original_plan["selected_endpoint_dates"])
        need(local == expected and observed_fixed == fixed and digest.hexdigest() == read(proof["segment_ready"])["key_sha256"]
             and not (keys & local or samples & observed_fixed.keys() or dates & selected),
             "RETAINED_PHYSICAL_GRID_SAMPLE_DIGEST_OR_CROSS_SEGMENT_OVERLAP:" + job["id"])
        keys.update(local)
        samples.update(fixed)
        dates.update(selected)
        payload.extend(proof["pairs"])
        readbacks.append({"segment": job["id"], "offsets": job["offsets"], "keys": len(local),
                          "dates": len(selected), "samples": len(fixed), "physical_key_digest": digest.hexdigest(),
                          "completion": completion, "producer_wait": proof["exit"], "checker_wait": group["check_exit"],
                          "proof": group["proof"], "partial_check": proof["partial_check"], "files": proof["pairs"]})
    need((len(keys), len(samples), len(dates), len(paths)) ==
         (result["isolated_combined_keys"], result["isolated_combined_state_samples"], 192, 48) ==
         (194506, 217, 192, 48), "RETAINED_PREFIX_TOTAL_CHANGED")
    return keys, samples, dates, readbacks, payload


def history(custody, queue, plans):
    old_scan = custody.old.board.frozen.reader.history(queue)
    roots = [*(path for path in GOAL.glob("cross26*") if path.is_dir()),
             *(path for path in (FACTOR / "V1.2全量验收").glob("cross26*") if path.is_dir()), CROSS]
    historical = {row["segment"]: row for row in old_scan["remaining_jobs"]}
    checks = {}
    for job, plan in zip(queue["jobs"][12:], plans[12:], strict=True):
        seg = job["id"]
        pattern = {f"{pre}{off:03d}.{ext}.gz" for off in job["offsets"]
                   for pre, ext in (("part", "jsonl"), ("ranks", "json"))}
        unbound = [name for name in old_scan["unbound_2016_candidate_names"] if Path(name).name in pattern]
        native = sorted(str(path) for root in roots for path in root.glob(f"**/native/{SCOPE}.segment.{seg}")
                        if path.is_dir())
        source = (GOAL / "cross26_2013_2023_segmented_production_queue_v1/plans/2016/segments" / seg)
        archive = sorted(Path(job["directory"]).iterdir())
        out = Path(plan["execution_invocation"]["target"])
        old = historical[seg]
        possible = any(old[key] for key in ("bound_historical_members", "committed_marker_present",
                                          "validated_completion_present", "exact_native_historical",
                                          "original_archive_output_present"))
        candidate_dirs = sorted(str(path) for root in roots
                                for path in root.rglob(f"*2016*{seg}*") if path.is_dir())
        checks[seg] = {"history": old, "unbound_members": unbound, "native_phase_dirs": native,
                       "matching_named_owner_dirs": candidate_dirs,
                       "archive_contents": {str(Path(job["directory"])): [path.name for path in archive],
                                            str(source): sorted(path.name for path in source.iterdir())},
                       "requires_existing_owner_review": bool(possible or unbound or native or candidate_dirs or
                          out.exists() or out.is_symlink() or [path.name for path in archive] != ["PLAN.json", "PLAN_REF.json"]
                          or sorted(path.name for path in source.iterdir()) != ["PLAN.json", "PLAN_REF.json"])}
    return {"scanned_roots": len(roots), "scope_marked_or_unbound_check": checks,
            "no_reusable_or_suspect_remaining_outcome_found":
                not any(row["requires_existing_owner_review"] for row in checks.values())}


def ordered_queue(prior_terminal):
    wave24 = LANES / "fiscal/wave24_readonly_candidate"
    attempt = wave24 / "attempt-001"
    flight = attempt / "controller_launch"
    paths = [flight / "LAUNCH.json", attempt / "run-001/admission.json", attempt / "run-001/compute.identity.json"]
    launch_ref, admission_ref, compute_ref = map(pin, paths)
    launch, admission, compute = map(read, (launch_ref, admission_ref, compute_ref))
    lock = prior_terminal["identity"]
    cross = admission["predecessors"]["queue_predecessors"]["Cross16"]
    need(launch["scope"] == "fiscal162.202002.202003" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and launch["pid"] == admission["pid"] == compute["ppid"]
         and launch["identity"] == admission["parent_identity"]
         and admission["lock_device"] == compute["inherited_lock_device"] == lock["device"]
         and admission["lock_inode"] == compute["inherited_lock_inode"] == lock["inode"]
         and cross["wait"] == prior_terminal["parent"] and cross["result"] == prior_terminal["result"]
         and cross["release"] == prior_terminal["release"]
         and datetime.fromisoformat(launch["at"]) >= datetime.fromisoformat(prior_terminal["closed_at"]),
         "WAVE24_ACTUAL_LAUNCH_OR_CROSS16_PREDECESSOR_DRIFT")
    monthly = LANES / "monthly/wave33_candidate"
    price = LANES / "technical/recursive77_existing_endpoint_audit/original_resume_dispatch"
    fresh = LANES / "technical/recursive77_fresh_eleven_candidate/fresh-001/controller_launch"
    watch = {"wave24_actual_native_parent_wait": flight / "WAIT.json",
             "wave24_formal": wave24 / "adoption_candidate/FINAL_READBACK.json",
             "wave33_formal": monthly / "moderator_follow_candidate/moderator-after-fiscal124/FINAL_READBACK.json",
             "price77_old05_wait": price / "bucket_05/WAIT.json",
             "price77_old05_B": price / "bucket_05/INDEPENDENT_REVIEW.json",
             "price77_old06_wait": price / "bucket_06/WAIT.json",
             "price77_old06_B": price / "bucket_06/INDEPENDENT_REVIEW.json",
             "price77_old05_06_release": price / "SAME_INODE_RELEASE.json",
             "price77_fresh28_31_release_if_dispatched": fresh / "SAME_INODE_RELEASE.json"}
    return {"root_order": ["Wave24 formal", "Wave33 formal", "coordinator-admitted PRICE77 slices",
                            "192_200", "208_216", "224_232", "240_248", "full original B"],
            "wave24_observed": {"launch": launch_ref, "admission": admission_ref, "compute": compute_ref,
                                "parent_pid": launch["pid"], "compute_pid": compute["pid"]},
            "completion_refs_observed_only": {name: {"expected_path": str(path), "present": path.is_file()}
                                              for name, path in watch.items()},
            "requires_real_root_handoff_with_latest_PRICE77_native_AB_and_same_inode_release": True,
            "observation_does_not_issue_any_slot": True}


def audit(custody, bridge):
    queue_ref = pin(custody.frozen.QUEUE)
    queue = read(queue_ref)
    need(queue_ref["sha256"] == custody.frozen.QUEUE_SHA and queue["scope"] == SCOPE
         and queue["full_offsets"] == list(range(0, 252, 8)) and len(queue["jobs"]) == 16
         and not queue["original_failed_prefix_reused"] and queue["formal_credit"] == 0,
         "ORIGINAL_FROZEN_QUEUE_DRIFT")
    plans = [read(job["plan"]) for job in queue["jobs"]]
    result, preceding = wave16_terminal(custody)
    request, gold, permission = source_contract(queue, plans)
    keys, samples, dates, previous, payload = retained(custody, result, queue, plans, bridge, request, gold)
    remaining, rows = Counter(), []
    blocks, endpoints = bridge.inventory(request, queue["full_offsets"])
    predecessor_b = read(result["completion"])["validated_group"]["expected_validation_argv"]
    for index, (job, plan, segment, counts) in enumerate(zip(queue["jobs"][12:], plans[12:], REMAINING, BOUND,
                                                              strict=True), 13):
        frozen_dates = [day for offset in job["offsets"] for day in blocks[offset]]
        planned, fixed = segment_grid(bridge, plan, request, gold, job)
        need(job["id"] == segment and endpoints == 252 and frozen_dates == plan["selected_endpoint_dates"]
             and len(frozen_dates) == len(set(frozen_dates))
             and (len(frozen_dates), len(planned), len(fixed)) == counts
             and not (dates & set(frozen_dates) or keys & planned or samples & fixed.keys()), "FROZEN_FUTURE_GRID:" + segment)
        native = custody.prior.segment_invocation(plan, job["plan"])
        owner = FACTOR / "V1.2全量验收" / f"cross26_2016_00_offsets{segment}_run_001"
        need(owner.resolve() == owner, "PROPOSED_OWNER_NOT_CANONICAL:" + segment)
        rebound = custody.base.rebind(plan, owner)["execution_invocation"]
        need(rebound["expected_segment_argv"][:-2] == native[:-2], "ORIGINAL_A_PROGRAM_DRIFT:" + segment)
        rows.append({"ordinal": index, "segment": segment, "offsets": job["offsets"],
                     "endpoint_blocks": {str(off): blocks[off] for off in job["offsets"]},
                     "keys": len(planned), "fixed_samples": len(fixed), "dates": frozen_dates,
                     "keys_per_date": dict(sorted(Counter(key[0] for key in planned).items())),
                     "fixed_sample_keys": sorted(fixed), "expected_fixed_state": "HELD",
                     "prefix_overlap": {"date": 0, "key": 0, "fixed_sample": 0},
                     "strict_reference": bridge.reference_condition(plan, request), "original_frozen_plan": job["plan"],
                     "original_archive_A_argv_reference_only": native,
                     "original_A_runtime": plan["execution_invocation"]["runtime_binding"],
                     "proposed_fresh_owner": str(owner), "candidate_owner_exists": owner.exists(),
                     "proposed_rebound_A_argv_reference_only": rebound["expected_segment_argv"],
                     "proposed_B_argv_reference_only":
                         predecessor_b[:-2] + [str(owner / "VALIDATION_PLAN_REF.json"), str(owner / "validation_output")],
                     "new_owner_rebind_and_actual_A_required_before_original_B": True})
        remaining.update({"dates": len(frozen_dates), "keys": len(planned), "samples": len(fixed)})
        dates.update(frozen_dates)
        keys.update(planned)
        samples.update(fixed)
    need(dict(remaining) == {"dates": 60, "keys": 61334, "samples": 95}
         and (len(dates), len(keys), len(samples)) == (252, queue["keys"], queue["sample_count"])
         and dates == {day for block in blocks.values() for day in block}
         and samples == {tuple(item["key"]) for item in gold["values"]}, "FULL_PROJECTED_UNION_DRIFT")
    scan = history(custody, queue, plans)
    adapter = Path(plans[-1]["execution_invocation"]["program"]["path"]).parent
    fiscal_order = ordered_queue(preceding)
    state_file = FACTOR / "中控/新中控接手_2026-12-01/阶段进度百分比_当前.json"
    state_ref = pin(state_file)
    state = read(state_ref)["OTHER39_cross26_formal_state_axis_current"]
    floor = request["caps"]["disk_floor"] + request["caps"]["output_bytes"]
    already_formal = SCOPE in state["accepted_scopes"]
    pending = scan["no_reusable_or_suspect_remaining_outcome_found"] and not any(row["candidate_owner_exists"] for row in rows)
    status = ("REVIEW_ALREADY_FORMAL_SCOPE" if already_formal else "FOUR_READ_ONLY_CANDIDATES_AWAITING_ROOT_ORDER"
              if pending else "REVIEW_POSSIBLE_PRIOR_OUTPUT_FIRST")
    return {"status": status,
            "scope": SCOPE, "queue": queue_ref, "previous_actual_wave16": preceding, "source_permission": permission,
            "retained_physical": {"jobs": previous, "keys": 194506, "samples": 217, "dates": 192,
                                   "physical_files": len(payload),
                                   "budget": custody.prior.full_scope_output_budget(request, payload)},
            "remaining": dict(remaining), "segments": rows, "history": scan, "actual_order": fiscal_order,
            "official_snapshot": {"ref": state_ref, "whole_bucket_already_formal": already_formal},
            "serial_micro_batches_after_root_handoff": [list(REMAINING[:2]), list(REMAINING[2:])],
            "resource": {"per_original_native_rss_bytes": request["caps"]["rss_bytes"],
                         "per_original_native_threads": request["caps"]["threads"],
                         "original_disk_floor_with_output_bytes": floor,
                         "observed_local_free_disk_bytes": shutil.disk_usage(HERE).free,
                         "cross_segment_parallel_runtime_verified": False,
                         "existing_controllers_use_same_exclusive_production_inode": True,
                         "original_B_depends_on_its_own_A_exit_and_pinned_outputs": True},
            "whole_bucket_independent_intake": {
                "A_B_for_all_16_real_owners": True, "current_frozen_total": {"dates": len(dates), "keys": len(keys),
                    "samples": len(samples), "factor_rank_pairs": 32, "physical_files": 64},
                "original_B_program": pin(adapter / "pair_validation.py"),
                "original_full_collect_program": pin(adapter / "execution.py"),
                "original_full_collect_plan_builder": pin(GOAL / "cross26_2011_segmented_controller_candidate_v1/controller.py"),
                "full_check_requires_unprojected_original_assertions_and_physical_nonoverlap": True,
                "annual_size_strictly_below_bytes": 256 << 20, "planned_gold_state_only_samples": len(samples),
                "finite_numeric_samples": 0, "whole_reference_pool_confirmed": False,
                "requires_separate_root_formal_acceptance": True},
            "effects": {"lock_opened": False, "production_started": False, "permission_issued": False,
                        "formal_writes": 0, "formal_credit": 0}}


if __name__ == "__main__":
    need(__debug__ and not sys.argv[1:], "READ_ONLY_NO_ARGUMENTS")
    sys.dont_write_bytecode = True
    sys.addaudithook(read_only)
    sys.path.insert(0, str(WAVE16))
    import custody
    bridge = custody.frozen.load(CROSS / "wave14/prepare144.py", "_cross_actual_remaining_original_metadata")
    print(json.dumps(audit(custody, bridge), ensure_ascii=False, indent=2))
