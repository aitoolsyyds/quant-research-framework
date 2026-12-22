"""Read the original Cross26 2017 queue and admit only the completed daily/monthly predecessor."""

from copy import deepcopy
from collections import Counter
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
LANES = CROSS.parent
PROJECT = HERE.parents[4]
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
SOURCE = GOAL / "cross26_2013_2023_segmented_production_queue_v1"
V6 = GOAL / "cross26_block_continuation_candidate_v6"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
BOOK = CONTROL / "阶段进度百分比_当前.json"
EVENTS = CONTROL / "验收记录.jsonl"
ACTIVE_JOURNAL = FACTOR / "本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work/active.json"
AXIS = "OTHER39_cross26_formal_state_axis_current"
APPROVED_2016 = CROSS / "whole_2016_00_adoption_candidate/FINAL_READBACK.json"
LOCK = LANES / "v12-heavy.lock"
PAIR_HOME = LANES / "monthly/daily_month_next_after_wave26_candidate"
PAIR_ADOPT = PAIR_HOME / "adoption_candidate"
PAIR_RUN = PAIR_HOME / "managed_pair_candidate/controller_runs/day01-month31-after-fiscal128"
PAIR_FOLLOW = PAIR_HOME / "follow_candidate/moderator_follow/FINAL_READBACK.json"
PAIR = ["other39-daily6.01.2024", "month61.31.2018"]
PAIR_COUNTS = {"MONTH61_formal_axis_current": [662, 19069210], "OTHER39_daily6_formal_axis_current": [904, 53960706]}
FISCAL_FINAL = LANES / "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"
YEAR, SCOPE, SEGMENT = "2017", "cross26.00.2017", "000_008"
YEAR_QUEUE = SOURCE / "plans" / YEAR / "QUEUE.json"
FUTURE_OWNER = FACTOR / "V1.2全量验收/cross26_2017_00_offsets000_008_run_001"
ROOT_RELEASE_SHA = "1dd97bc5fd39054689db85124e787039dcc594c0772724b96a5ea26be6fcd5fa"
QUEUE_SHA = "a51b5f01a8b1837300236734389ea12e10d7ea4f107279771d4c7fb7855f6a2a"
ADOPTION_SHA = "b323d34b26adfe347999388a22ffe0e669cd710f057f86f9aa325ea48c663727"
ALIAS_MAP = FACTOR / "研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz"
EVENT = "OTHER39_CROSS26_REAL_BUCKETYEAR_PROGRAM_STATE_ACCEPTED_V1"
MARKERS = {"ACCEPTED_SCOPE.json", "COMPOSITE_COLLECTION.json", "RESULT_READY.json",
           "SEGMENT_READY.json", "SEGMENT_EXECUTION.json", "COMPLETED.json", "PAIR_VALIDATION.json",
           "compute.launch.json", "compute.exit.json", "check.launch.json", "check.exit.json"}


def need(ok, why):
    if not ok:
        raise ValueError(why)


def pin(path):
    need(path.resolve() == path, "NONCANONICAL_CONTROL_PATH:" + str(path))
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path, ref=None):
    if ref is not None:
        need(pin(path) == ref, "ORIGINAL_CONTROL_PIN_DRIFT:" + str(path))
    return json.loads(path.read_bytes())


def exact(ref):
    return read(Path(ref["path"]), ref)


def zero(value):
    return type(value) is int and value == 0


def load(path, name):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def audit(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "os.remove", "os.rename", "os.link", "os.mkdir",
                                                "os.system", "os.posix_spawn", "os.fork"}:
        raise PermissionError("READONLY_PREVIEW:" + event)
    if event == "subprocess.Popen":
        allowed = ["/usr/sbin/lsof", "-nP", "-Fp", str(LOCK)]
        need(args[1] == allowed, "ONLY_EXACT_METADATA_OPENERS_CHECK")
    if event != "open" or isinstance(args[0], int):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    bits = args[2] or 0
    need(not bits & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
         "WRITES_FORBIDDEN:" + str(path))
    need(path.suffix not in {".lock", ".npy", ".parquet", ".arrow", ".feather", ".zst", ".zip", ".csv"}
         and (path.suffix != ".gz" or path == ALIAS_MAP), "LOCK_OR_MARKET_BODY_FORBIDDEN:" + str(path))
    if path.suffix == ".npz":
        need(path.name in {"output.npz", "reference.npz", "roster.npz"} and path.is_relative_to(FACTOR),
             "ONLY_C136_FROZEN_STATE_MASKS_ALLOWED:" + str(path))


def same_inode():
    inode = LOCK.stat()
    need(LOCK.resolve() == LOCK and inode.st_nlink == 1, "ORIGINAL_LOCK_METADATA_DRIFT")
    return {"path": str(LOCK), "device": inode.st_dev, "inode": inode.st_ino}


def closure(row, inode):
    return all(row[k] == v for k, v in inode.items()) and row["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and (
        row["acquired"] is row["closed"] is True)


def at_path(ref, path):
    need(Path(ref["path"]) == path, "UNEXPECTED_ACTUAL_RECEIPT_OWNER:" + str(path))
    return read(path, ref)


def parent(wait):
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]), "NONZERO_OR_NONACTUAL_PARENT_WAIT")
    for stream in ("stdout", "stderr"):
        ref = wait[stream]
        need(pin(Path(ref["path"])) == ref, "ORIGINAL_WAIT_LOG_DRIFT:" + stream)


def timestamps(*values):
    stamps = list(map(datetime.fromisoformat, values))
    need(all(v.utcoffset() is not None for v in stamps) and stamps == sorted(stamps),
         "PREDECESSOR_ACTUAL_TIME_ORDER_DRIFT")


def formal_sequence(state, events, inode):
    cross_events = [event for event in events if event.get("event") == EVENT]
    ids = [row["task_id"] for row in cross_events]
    axis = state[AXIS]
    need(set(ids) == set(axis["accepted_scopes"]) and len(ids) == len(set(ids)) == axis["accepted_bucket_years"] == 53
         and sum(row["keys"] for row in cross_events) == axis["accepted_keys"] == 14660230
         and sum(row["samples"] for row in cross_events) == axis["prespecified_state_cases"] == 16562
         and axis["finite_arithmetic_sample_cases"] == 0
         and all(f"cross26.00.{year}" in ids for year in range(2013, 2017))
         and SCOPE not in ids and ids[-1] == "cross26.00.2016", "EXACT_FROZEN_CROSS26_QUEUE_HEAD_CHANGED")
    old = read(APPROVED_2016)
    wait, release, result = [exact(old[k]) for k in ("formal_wait", "same_inode_release", "result")]
    parent(wait)
    need(old["status"] == "PASS_2016_00_CROSS26_FORMAL_READBACK" and old["scope"] == ids[-1]
         and old["formal_event"] == cross_events[-1] and old["actual_added_keys"] == 255840
         and (result["official_bucket_years"], result["official_keys"]) == (53, 14660230)
         and old["repeat_added"] == 0 and closure(release, inode), "ACTUAL_2016_FULL_FORMAL_PREDECESSOR_REQUIRED")
    timestamps(release["closed_at"], old["formal_event"]["at"], wait["at"])
    return {"cross26_formal": pin(APPROVED_2016), "accepted_scopes": len(ids), "accepted_keys": axis["accepted_keys"],
            "accepted_samples": axis["prespecified_state_cases"], "unaccepted_original_queue_year": YEAR,
            "formal_wait": old["formal_wait"], "same_inode_release": old["same_inode_release"]}


def daily_month_guard(state, events, inode):
    paths = {"follower": PAIR_FOLLOW, "adoption": PAIR_ADOPT / "FINAL_READBACK.json",
             "managed_release": PAIR_RUN / "NATIVE_TERMINAL_READBACK.json",
             "managed_parent": PAIR_RUN / "WAIT.json", "managed_result": PAIR_RUN / "RESULT.json",
             "same_inode_release": PAIR_RUN / "SAME_INODE_RELEASE.json", "fiscal128": FISCAL_FINAL}
    refs = {role: pin(path) if path.is_file() else None for role, path in paths.items()}
    if any(ref is None for ref in refs.values()):
        if refs["managed_parent"] is not None:
            parent(exact(refs["managed_parent"]))
        return {"status": "WAIT_ACTUAL_DAILY01_2024_MONTH31_2018_FORMAL_AND_SAME_INODE_RELEASE", "paths": {
            role: {"expected": str(path), "observed": refs[role]} for role, path in paths.items()}}
    follow, final, terminal, native, _, released, fiscal = [exact(refs[role]) for role in paths]
    parent(native)
    formal_post = at_path(final["formal_post"], PAIR_ADOPT / "FORMAL_POST.json")
    post_owner = Path(final["post_wait"]["path"]).parent
    need(post_owner.parent == PAIR_ADOPT and post_owner.name in {"post-001", "post-002"},
         "UNEXPECTED_DAILY_MONTH_FORMAL_POST_OWNER")
    formal_wait = at_path(final["post_wait"], post_owner / "POST_WAIT.json")
    parent(formal_wait)
    launch = at_path(native["launch"], PAIR_RUN / "LAUNCH.json")
    post_launch = at_path(formal_wait["launch"], post_owner / "POST_LAUNCH.json")
    need(native["pid"] == launch["pid"] and launch["argv"][4:8] == [
             str(PAIR_HOME / "managed_pair_candidate/controller.py"), "parent", "--job", PAIR_RUN.name]
         and post_launch["source"] == "ACTUAL_CHILD_LAUNCH" and post_launch["pid"] == formal_wait["pid"]
         and terminal["pair"] == PAIR and terminal["status"] == "ACTUAL_PAIR_DAY01_MONTH31_RELEASED"
         and final["native_readback"] == refs["managed_release"]
         and final["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and final["scope"] == PAIR
         and follow["status"] == "PASSED_ORIGINAL_DAY01_MONTH31_NATIVE_AND_JOINT_FORMAL" and follow["scope"] == PAIR
         and follow["original_formal"] == refs["adoption"] and follow["original_native_wait"] == refs["managed_parent"]
         and final["native_wait"] == terminal["actual_parent_wait"] == released["parent_actual_wait"] == refs["managed_parent"]
         and final["native_result"] == terminal["original_result"] == released["pair_result"] == refs["managed_result"]
         and final["same_inode_release"] == terminal["same_inode_release"] == follow["same_inode_release"] == refs["same_inode_release"]
         and follow["original_result"] == refs["managed_result"] and closure(released, inode)
         and fiscal["status"] == "WAVE26_FISCAL128_READBACK" and fiscal["scope"] == "fiscal162.202006.202007"
         and final["fiscal_final"] == refs["fiscal128"] and final["counts"] == follow["counts"] == PAIR_COUNTS
         and final["repeat_added"] == 0 and (final["key_total_this_pair"], final["sample_total_this_pair"]) == (96573, 1536)
         and formal_post["events"] == final["formal_events"] and len(final["formal_events"]) == 2
         and formal_post["parent_actual_wait"] == refs["managed_parent"] and formal_post["same_inode_release"] == refs["same_inode_release"]
         and all(events.count(row) == 1 for row in final["formal_events"])
         and all([state[k]["accepted_bucket_years"], state[k]["accepted_keys"]] == v for k, v in PAIR_COUNTS.items()),
         "DAILY_MONTH_ACTUAL_ORIGINAL_POST_AND_RELEASE_REQUIRED")
    phase_readback = {}
    for role, keys, samples in (("daily", 69306, 72), ("month", 27267, 1464)):
        phase = terminal["original_A_B_phases"][role]
        receipt = exact(phase["receipt"])
        need(receipt["complete"] is True and receipt["observed"]["counts"] == {
             "structure": {"mode": "full", "expected": keys, "checked": keys, "differences": 0},
             "numeric": {"mode": "prespecified_sample", "expected": samples, "checked": samples, "differences": 0}}
             and set(phase["exits"]) == {"compute", "check"}, "DAILY_MONTH_FIXED_ORIGINAL_REPORT:" + role)
        for key, ref in phase["exits"].items():
            phase_exit = exact(ref)
            need(phase_exit["phase"] == key and zero(phase_exit["native_exit"]) and zero(phase_exit["supervisor_exit"])
                 and phase_exit["reason"] is None, "DAILY_MONTH_NONZERO_OR_UNVERIFIED_ORIGINAL_PHASE:" + role)
        phase_readback[role] = phase
    timestamps(fiscal["at"], native["at"], released["closed_at"], formal_wait["at"], final["at"])
    proc = subprocess.run(["/usr/sbin/lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, text=True, timeout=10, check=False)
    need(proc.returncode in (0, 1) and not proc.stderr.strip(), "PRODUCTION_DESCRIPTOR_OBSERVATION_UNAVAILABLE")
    pids = sorted({int(row[1:]) for row in proc.stdout.splitlines() if row.startswith("p")})
    need(bool(pids) == (proc.returncode == 0), "AMBIGUOUS_PRODUCTION_DESCRIPTOR_OBSERVATION")
    return {"status": "WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else "ORIGINAL_DAILY_MONTH_FORMAL_RELEASE_VERIFIED",
            "refs": refs, "actual_formal_wait": final["post_wait"], "original_AB": phase_readback,
            "observed_open_pids": pids, "released_at": released["closed_at"], "formal_at": final["at"]}


def historical_owners(queue, request):
    roots = sorted(set(GOAL.glob("cross26*")) | set(FUTURE_OWNER.parent.glob("cross26*")) |
                   {FACTOR / "本地自动流水线_2026-12-03/other39_cross26"})
    roots = [path for path in roots if path.is_dir()]
    suspect = []
    for root in roots:
        for directory, dirs, files in os.walk(root, followlinks=False):
            path = Path(directory)
            exact_owner_path = SCOPE in directory or "2017_00" in directory or "/2017/bucket_00/" in directory
            if exact_owner_path and any(name.startswith(("part", "ranks")) and name.endswith(".gz") for name in files):
                suspect.append({"literal_scope_owner_with_unclaimed_factor_members": str(path)})
            for name in sorted(MARKERS & set(files)):
                marker = path / name
                raw = marker.read_bytes()
                if SCOPE.encode() in raw or queue["request"]["sha256"].encode() in raw:
                    suspect.append(pin(marker))
        for directory in (root / "years" / YEAR, root / "plans" / YEAR, root / YEAR / "bucket_00"):
            if directory.is_dir() and (directory / "production_output").exists():
                suspect.append({"existing_directory": str(directory / "production_output")})
    archives = {}
    for job in queue["jobs"]:
        path = Path(job["directory"])
        names = sorted(row.name for row in path.iterdir())
        archives[job["id"]] = names
        if names != ["PLAN.json", "PLAN_REF.json"]:
            suspect.append({"archive_job_directory": str(path), "children": names})
    need(request["scope"]["year"] == YEAR and request["scope"]["bucket"] == 0, "HISTORICAL_OWNER_SCOPE_DRIFT")
    return {"control_marker_roots": len(roots), "archive_job_children": archives, "suspect": suspect,
            "future_owner_exists": FUTURE_OWNER.exists() or FUTURE_OWNER.is_symlink(),
            "reusable_proven_factor_segments": 0, "historical_data_bodies_read": 0}


def original_inputs(bridge, execution, queue, plans):
    adopted = exact(queue["input_source_binding"])
    need(queue["input_source_binding"]["sha256"] == ADOPTION_SHA and bridge.adoption(YEAR) == adopted
         and adopted["input_provenance_kind"] == "ROOT_ADOPTED_ORIGINAL_NATIVE_INPUT"
         and adopted["request"] == queue["request"] and adopted["gold"] == queue["gold"]
         and adopted["scope"] == SCOPE and adopted["formal_credit"] == adopted["new_prepare_calls"] == adopted["new_oracle_calls"] == 0,
         "ORIGINAL_2017_ADOPTION_OR_REQUEST_CHANGED")
    request, gold, capsule = execution.context(plans[0])
    source = plans[0]["source_pins"]
    for plan in plans:
        need(plan["source_pins"] == source and plan["request"] == queue["request"] and plan["gold"] == queue["gold"]
             and plan["shared_manifest"] == adopted["capsule"]
             and plan["original_input_closure"] == plans[0]["original_input_closure"]
             and (plan["rss_bytes"], plan["threads"], plan["output_bytes"]) == (1 << 30, 2, 256 << 20),
             "ORIGINAL_COMMON_CLOSURE_AND_CAPS_CHANGED")
    closure_doc = exact(plans[0]["original_input_closure"])
    need(closure_doc["input_source_binding"] == queue["input_source_binding"]
         and closure_doc["declared_shared_files"] == capsule["files"] and closure_doc["raw_quote_recomputed"] is False
         and len(source) == len({ref["path"] for ref in source}) == 204 and len(request["sources"]) == 26
         and capsule["request"] == queue["request"] and capsule["origin"] == "REAL" and request["mode"] == "prepared_real"
         and all(capsule.get(k) is None for k in ("actual_published_at", "actual_available_at", "actual_received_at")),
         "CARRIER_DECLARATION_OR_HISTORICAL_CLOCK_DRIFT")
    binding = read(Path(queue["request"]["path"]).with_name("INPUT_BINDING.json"))
    readset = [ref for row in binding["readset"] for ref in row["parts"]]
    ledger = {r["path"]: r for r in capsule["read_ledger"]}
    need(len(binding["readset"]) == 64 and len(readset) == len(ledger) == len(capsule["read_ledger"]) == 731
         and ledger == {r["path"]: r for r in readset} and binding["request"] == queue["request"],
         "REAL_PREPARED_CARRIER_READ_LEDGER_NOT_THE_ORIGINAL_64_BUCKETS")
    for row in [*readset, *capsule["files"]]:
        path = Path(row["path"])
        need(path.stat().st_size == row["bytes"] and path.resolve() == path, "LICENSED_INPUT_METADATA_DRIFT:" + str(path))
    facts = {"input_binding": queue["input_source_binding"], "input_qa": adopted["input_qa"], "capsule": adopted["capsule"],
             "root_adoption": adopted["root_expected"], "original_prepare_exit": adopted["original_prepare_exit"],
             "oracle_receipt": adopted["expected_receipt"], "gold": queue["gold"],
             "declared_closed_control_inputs": len(source), "prepared_carrier_files": len(capsule["files"]),
             "original_licensed_pipe_parts": len(readset), "raw_price_body_opens": 0, "prepared_carrier_body_opens": 0,
             "market_clock": {key: capsule.get(key) for key in ("actual_published_at", "actual_available_at", "actual_received_at")},
             "strict_PIT": False, "finite_numeric_samples": gold["finite_arithmetic_cases"]}
    return request, gold, facts


def frozen_counts(validator, queue, plans, request, gold):
    import numpy as np

    blocks, total = validator.inventory(request, queue["full_offsets"])
    need(total == queue["full_output_endpoints"] == request["scope"]["output_sessions"] == 251
         and len(blocks) == 32 and list(blocks) == queue["full_offsets"] == list(range(0, 251, 8)),
         "ORIGINAL_2017_FROZEN_DAILY_GRID_DRIFT")
    day_set = set()
    all_witness = {tuple(value["key"]): (value["state"], value["raw"], value["exact"]) for value in gold["values"]}
    seen = set()
    need(len(all_witness) == len(gold["values"]) == 312 and set(all_witness.values()) == {("HELD", None, None)},
         "ORIGINAL_2017_FIXED_STATE_OR_DEDUP_DRIFT")
    with np.load(Path(request["input"]["output_mask"]["path"]), allow_pickle=False) as mask:
        natives = mask["native"]
        eligible = {day: set(map(int, natives[(natives % 64 == 0) & (states == 1)]))
                    for day, states in zip(mask["observations"].tolist(), mask["state"], strict=True)}
    with np.load(Path(request["input"]["reference_mask"]["path"]), allow_pickle=False) as mask:
        unknown = {day: int(np.count_nonzero(states == 2))
                   for day, states in zip(mask["dates"].tolist(), mask["state"], strict=True)}
        need(len(mask["native"]) == 21052, "ORIGINAL_FULL_REFERENCE_ROSTER_DRIFT")
    sources = {source["source_id"] for source in request["sources"]}
    reports = []
    for job, plan in zip(queue["jobs"], plans, strict=True):
        dates = [day for offset in job["offsets"] for day in blocks[offset]]
        subset = {key for key in all_witness if key[0] in dates}
        day_keys = {day: len(eligible[day]) * len(sources) for day in dates}
        need(dates == plan["selected_endpoint_dates"] and len(dates) == len(set(dates)) and not day_set.intersection(dates)
             and len(subset) == job["sample_count"] and not seen.intersection(subset)
             and subset == set(map(tuple, plan["prespecified_sample_keys"])) and len(sources) == 26
             and sum(day_keys.values()) == job["expected_keys"] == plan["expected_keys"]
             and all(native in eligible[day] and source in sources and component == "raw"
                     for day, native, source, component in subset) and all(unknown[day] > 0 for day in dates),
             "FROZEN_JOB_GRID_OR_WITNESS_DIFFERS:" + job["id"])
        reports.append({"id": job["id"], "offsets": job["offsets"], "dates": len(dates), "first": dates[0], "last": dates[-1],
                        "keys": sum(day_keys.values()), "fixed_HELD_samples": len(subset),
                        "unknown_market_reference_min_max": [min(unknown[day] for day in dates), max(unknown[day] for day in dates)],
                        "key_domain_overlap_with_previous": 0})
        day_set.update(dates)
        seen.update(subset)
    need(len(day_set) == 251 and len(seen) == 312 and seen == set(all_witness)
         and sum(row["keys"] for row in reports) == queue["keys"] == 247442
         and (reports[0]["id"], reports[0]["dates"], reports[0]["keys"], reports[0]["fixed_HELD_samples"])
         == (SEGMENT, 16, 16484, 46), "PROJECTED_BUCKET_OR_FIRST_SEGMENT_TOTAL_DRIFT")
    return reports


def native_template(receipts, queue, original):
    old = receipts.segment_invocation(original, queue["jobs"][0]["plan"])
    plan = deepcopy(original)
    invocation = plan["execution_invocation"]
    expected = [str(FUTURE_OWNER / "PLAN_REF.json"), str(FUTURE_OWNER / "output")]
    invocation["plan_ref_file"], invocation["target"] = expected
    for key in ("expected_segment_argv", "expected_runtime_argv"):
        invocation[key][-2:] = expected
    launch = invocation["expected_segment_argv"]
    runtime, _ = receipts.expected_runtime(launch, invocation)
    need(launch[:-2] == old[:-2] and plan | {"execution_invocation": original["execution_invocation"]} == original,
         "REBOUND_PRIVATE_TEMPLATE_CHANGED_ORIGINAL_COMPUTATION")
    return {"original_A_archive_argv_reference_only": old, "future_owner": str(FUTURE_OWNER),
            "rebound_A_argv_reference_only": launch, "rebound_runtime_argv_reference_only": runtime, "plan": plan,
            "next_original_B": {"builder": str(SOURCE / "bridge.py"), "function": "make_validation",
                                "expected_program": str(V6 / "pair_validation.py"), "requires_real_same_segment_A_zero": True}}


def preflight():
    release_ref = pin(SOURCE / "RELEASE.json")
    queue_ref = pin(YEAR_QUEUE)
    need(release_ref["sha256"] == ROOT_RELEASE_SHA and queue_ref["sha256"] == QUEUE_SHA,
         "FROZEN_ORIGINAL_QUEUE_RELEASE_DRIFT")
    queue = exact(queue_ref)
    need(queue["scope"] == SCOPE and len(queue["jobs"]) == 16 and queue["jobs"][0]["id"] == SEGMENT
         and queue["validated_prefix_groups"] == [] and queue["formal_credit"] == 0
         and queue["original_failed_prefix_reused"] is False, "EXACT_FROZEN_FIRST_2017_SEGMENT_REQUIRED")
    book_ref, events_ref = pin(BOOK), pin(EVENTS)
    events = [json.loads(line) for line in EVENTS.read_bytes().splitlines()]
    state = exact(book_ref)
    inode = same_inode()
    predecessor = formal_sequence(state, events, inode)
    pair = daily_month_guard(state, events, inode)
    sys.path.insert(0, str(V6))
    bridge = load(SOURCE / "bridge.py", "_cross26_2017_original_queue_bridge")
    bridge.verify()
    import execution
    import pair_validation
    import receipts

    plans = [exact(job["plan"]) for job in queue["jobs"]]
    request, gold, permission = original_inputs(bridge, execution, queue, plans)
    grid = frozen_counts(pair_validation, queue, plans, request, gold)
    history = historical_owners(queue, request)
    template = native_template(receipts, queue, plans[0])
    need(pin(BOOK) == book_ref and pin(EVENTS) == events_ref and same_inode() == inode,
         "CURRENT_LEDGER_OR_INODE_CHANGED_DURING_PREVIEW_RECHECK")
    floor = request["caps"]["disk_floor"] + request["caps"]["output_bytes"]
    free = shutil.disk_usage(FUTURE_OWNER.parent).free
    status = "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR"
    if history["suspect"] or history["future_owner_exists"]:
        status = "REVIEW_EXISTING_SAME_SCOPE_OWNERS_PRESERVE"
    elif pair["status"] != "ORIGINAL_DAILY_MONTH_FORMAL_RELEASE_VERIFIED":
        status = pair["status"]
    elif ACTIVE_JOURNAL.exists():
        status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    elif free < floor:
        status = "WAIT_ORIGINAL_DISK_FLOOR"
    return {"status": status, "scope": SCOPE, "segment": SEGMENT, "original_queue": queue_ref, "original_release": release_ref,
            "actual_cross26_previous": predecessor, "actual_daily_month_predecessor": pair,
            "current_bookkeeping": {"progress": book_ref, "events": events_ref}, "production_inode_metadata": inode,
            "input_permission": permission, "historical_owners": history, "exact_segment": grid[0], "year_segments": grid,
            "year_totals": {"dates": 251, "keys": 247442, "fixed_HELD_samples": 312, "finite_arithmetic_samples": 0},
            "capacity": {"free_bytes": free, "minimum_bytes": floor, "per_native_rss": 1 << 30, "threads": 2},
            "native_template": template, "issued": False, "production_started": False,
            "production_lock_opened": False, "formal_write": False}


if __name__ == "__main__":
    assert len(sys.argv) == 1 and sys.flags.isolated and sys.flags.dont_write_bytecode
    sys.addaudithook(audit)
    try:
        report = preflight()
    except (AssertionError, AttributeError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_READONLY_PRESERVE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
    # Keep the frozen plan in the receipt so the future authorised owner can copy its exact bytes.
    print(json.dumps(report, ensure_ascii=False, indent=2))
    raise SystemExit(0 if report["status"] == "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR" else 75)
