"""Read the exact Cross26 176/184 frozen scope after eleven real accepted segments."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import sys


HERE = Path(__file__).resolve().parent
CROSS = HERE.parent
LANES = HERE.parents[1]
PROJECT = HERE.parents[4]
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
WAVE15 = CROSS / "wave15_after_fiscal_candidate"
TECH = LANES / "technical/after_cross15_parallel_candidate"
WAVE23 = LANES / "fiscal/wave23_candidate"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
LOCK = LANES / "v12-heavy.lock"
RECEIPT = HERE / "FROZEN_PREFLIGHT.json"
SCOPE = "cross26.00.2016"
TASK = SCOPE + ".segment.176_184"
TARGET = ("176_184", [176, 184], 16_640, 13)
FIELD = ("id", "offsets", "expected_keys", "sample_count")
UNCHANGED_PLAN_FIELDS = ("selected_endpoint_dates", "prespecified_sample_keys", "request", "gold", "shared_manifest",
                         "source_pins", "scope", "full_output_endpoints")
FISCAL_SCOPE = "fiscal162.201912.202001"
CODE = {
    WAVE15 / "gate.py": "8c9a248ac1c71df4726175376a92f6cf1ed84b2db697fbc2f0c52a24d808e9b8",
    CROSS / "wave14/prepare144.py": "5346671ff519368c7ce533a95a7fa9521826118beda29fcfa23d392f53636db7",
    TECH / "cross_proof.py": "92907eb48e12c8786f56a0018e197c049c07332fed0551b130b0f9a17625f1e2",
}
QUEUE = CROSS / "wave2/cross26.00.2016/QUEUE.json"
QUEUE_SHA = "80149f04156bab3b3c34ef3645d3e9d1b2691c8c00c2c1184d4a174ffaadea5d"
OWNER = FACTOR / "V1.2全量验收/cross26_wave16_2016_00_offsets176_184_run_001"
AUDIT_STATE = {"seal_allowed": False}


def need(value, label):
    if not value:
        raise ValueError(label)


def pin(path, *, digest=None):
    need(path.resolve() == path and path.is_absolute(), "EXACT_CANONICAL_FILE_REQUIRED")
    raw = path.read_bytes()
    result = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(digest is None or result["sha256"] == digest, "FROZEN_FILE_DRIFT:" + path.name)
    return result


def doc(ref):
    path = Path(ref["path"])
    need(pin(path) == ref, "PINNED_FILE_DRIFT:" + path.name)
    body = json.loads(path.read_bytes())
    need(pin(path) == ref, "PINNED_FILE_CHANGED_WHILE_READING:" + path.name)
    return body


def load(path, name):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def guard(event, args):
    if event in {"fcntl.flock", "fcntl.lockf", "os.rename", "os.remove", "os.mkdir", "os.rmdir", "os.symlink", "os.link"}:
        raise ValueError("FROZEN_PREFLIGHT_READ_ONLY:" + event)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        need(path != LOCK, "PRODUCTION_LOCK_FORBIDDEN")
        if args[2] and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            need(path == RECEIPT and AUDIT_STATE["seal_allowed"] and bool(args[2] & os.O_EXCL),
                 "ONLY_CREATE_PRIVATE_FROZEN_RECEIPT")
    if event == "subprocess.Popen":
        argv = args[1]
        need(Path(argv[0]).name in {"ps", "lsof"} or
             (len(argv) == 6 and argv[:5] == [sys.executable, "-I", "-B", str(TECH / "cross_proof.py"), "original-review"]
              and argv[5] in {"attempt-001", "attempt-002"}), "ONLY_ORIGINAL_READ_ONLY_REVIEW_CHILD")


def prefix_for(gate, queue, closed, frozen):
    result = doc(closed["result"])
    finished = doc(result["queue"])
    # The real Wave15 queue includes the same ten validated jobs plus the 11th original output.
    rows = gate.prefix()
    need(len(rows) == 10 and len(finished["jobs"]) == 11
         and finished["jobs"][:10] == [job for job, _ in rows]
         and all(finished[k] == queue[k] for k in ("scope", "request", "gold", "full_output_endpoints")),
         "LIVE_WAVE15_IS_NOT_THE_EXACT_FROZEN_PREFIX")
    previous = gate.validate_prefix(finished, rows)
    latest = finished["jobs"][-1]
    completion = doc(result["completion"])["validated_group"]
    checked = gate.base.ORIGINAL.validated_job(finished, latest, completion)
    need(checked["pairs"] == result["files"] and checked["keys"] == result["keys"] == 16640
         and doc(checked["partial_check"])["independent_samples"] == 14
         and result["states"] == {"HELD": 16640}, "ACTUAL_ELEVENTH_SEGMENT_DIFFERED_FROM_ORIGINAL_REVIEW")
    jobs = finished["jobs"]
    proofs = previous + [(completion, checked)]
    windows, samples, payload_paths = set(), set(), set()
    payload_refs = []
    for job, expected, (_, proof) in zip(jobs, frozen["jobs"][:11], proofs, strict=True):
        plan, plan_expected = doc(job["plan"]), doc(expected["plan"])
        need(all(job[key] == expected[key] for key in FIELD)
             and all(plan[key] == plan_expected[key] for key in UNCHANGED_PLAN_FIELDS)
             and job["offsets"] == proof["offsets"] and proof["keys"] == job["expected_keys"],
             "RETAINED_CROSS_SEGMENT_SHAPE_DRIFT:" + job["id"])
        dates, sample_keys = set(plan["selected_endpoint_dates"]), set(map(tuple, plan["prespecified_sample_keys"]))
        members = {ref["path"] for ref in proof["pairs"]}
        need(not (windows & dates or samples & sample_keys or payload_paths & members)
             and len(sample_keys) == job["sample_count"] and len(members) == 4,
             "DUPLICATE_RETAINED_SEGMENT_DATE_SAMPLE_OR_PAYLOAD")
        windows.update(dates)
        samples.update(sample_keys)
        payload_paths.update(members)
        payload_refs.extend(proof["pairs"])
    keys = sum(job["expected_keys"] for job in jobs)
    need((keys, len(samples), len(windows), len(payload_paths)) == (177866, 204, 176, 44)
         and (result["isolated_combined_keys"], result["isolated_combined_state_samples"]) == (keys, len(samples)),
         "CROSS_PREFIX_NATIVE_COUNTER_MISMATCH")
    return {"segments": len(jobs), "keys": keys, "state_samples": len(samples), "payloads": len(payload_paths)}, windows, samples, payload_refs


def history(adapter, queue, job, plan):
    scan = adapter.reader.history(queue)
    old, = (item for item in scan["remaining_jobs"] if item["segment"] == job["id"])
    patterns = {f"{prefix}{offset:03d}.{ext}.gz" for offset in job["offsets"]
                for prefix, ext in (("part", "jsonl"), ("ranks", "json"))}
    suspect = [name for name in scan["unbound_2016_candidate_names"] if Path(name).name in patterns]
    roots = [*(p for p in GOAL.glob("cross26*") if p.is_dir()),
             *(p for p in (FACTOR / "V1.2全量验收").glob("cross26*") if p.is_dir()), CROSS]
    phases = sorted(str(p) for root in roots for p in root.glob(f"**/native/{TASK}") if p.is_dir())
    original_source_plan = GOAL / "cross26_2013_2023_segmented_production_queue_v1/plans/2016/segments/176_184"
    archive_contents = {str(path): sorted(p.name for p in path.iterdir())
                        for path in (Path(job["directory"]), original_source_plan)}
    old_target = Path(plan["execution_invocation"]["target"])
    need(not suspect and not phases and not old_target.exists()
         and not any(old[k] for k in ("bound_historical_members", "exact_native_historical", "validated_completion_present",
                                      "committed_marker_present", "original_archive_output_present"))
         and all(names == ["PLAN.json", "PLAN_REF.json"] for names in archive_contents.values())
         and OWNER.resolve() == OWNER and not OWNER.exists() and not OWNER.is_symlink(),
         "POSSIBLE_PRIOR_CROSS176_OWNER_OUTPUT_OR_PHASE_REQUIRES_REVIEW")
    return {"matching_paths": old, "unbound_payloads": suspect, "exact_native_directories": phases,
            "existing_archive_control_files": archive_contents, "scanned_roots": len(roots)}


def future_chain(lock):
    tech_board = TECH / "controller_launch"
    phase_brief = {}
    for role, basename in (("parent_wait", "NATIVE_WAIT.json"), ("supplements", "SUPPLEMENT_RESULT.json"),
                           ("exclusive_release", "SAME_INODE_RELEASE.json")):
        path = tech_board / basename
        phase_brief[role] = pin(path) if path.is_file() else None
    stage = pin(WAVE23 / "STAGING.json")
    staged = doc(stage)
    read_draft = (WAVE23 / "controller.py").read_text()
    need(staged["scope"] == FISCAL_SCOPE and staged["periods"] == ["201912", "202001"]
         and staged["shared_lock"] == lock
         and all(token in read_draft for token in ("after_cross15_parallel_candidate", "196483, 196547",
                                                    "def checked_technical(", 'tech["finished"]')),
         "WAVE23_CURRENT_ORDER_OR_FROZEN_TECHNICAL_PREDECESSOR_CONFLICT")
    progress_path, index_path, events_path = [CONTROL / n for n in (
        "阶段进度百分比_当前.json", "自动财报162阶段验收索引_v1.json", "验收记录.jsonl")]
    refs = list(map(pin, (progress_path, index_path, events_path)))
    progress, index = (doc(ref) for ref in refs[:2])
    fiscal_events = [row for line in events_path.read_bytes().splitlines()
                     if FISCAL_SCOPE.encode() in line and (row := json.loads(line)).get("task_id") == FISCAL_SCOPE
                     and row.get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    need(refs == list(map(pin, (progress_path, index_path, events_path))), "FORMAL_BOOKS_CHANGED_DURING_READ_RETRY")
    fiscal = progress["FISCAL162_formal_axis_current"]
    axis = progress["OTHER39_cross26_formal_state_axis_current"]
    need(SCOPE not in axis["accepted_scopes"], "WHOLE_CROSS_SCOPE_ALREADY_FORMALLY_ACCEPTED")
    official = FISCAL_SCOPE in index["pairs"]
    need(official == bool(fiscal_events) and len(fiscal_events) <= 1, "WAVE23_OFFICIAL_INDEX_EVENT_INCONSISTENT")
    if official:
        current = index["pairs"][FISCAL_SCOPE]
        need(fiscal_events[0]["added_keys"] == current["structure_keys"] == 779868
             and fiscal_events[0]["prespecified_numeric_cases"] == current["prespecified_numeric_cases"] == 5832
             and set(staged["periods"]) <= set(fiscal["accepted_periods"]), "WAVE23_FORMAL_SCOPE_OR_COUNTER_DRIFT")
    return {
        "planned_order": ["cross26.00.2016.segment.160_168", "PRICE265.196483.2010+196547.2010",
                          "fiscal162.201912.202001:formal_three_books", TASK],
        "prior_technical_actual_pins_present": phase_brief,
        "fiscal_wave23_draft": pin(WAVE23 / "controller.py"), "fiscal_wave23_frozen_staging": stage,
        "formal_three_books_readonly": refs,
        "fiscal_snapshot": {"months": len(fiscal["accepted_periods"]), "keys": fiscal["accepted_keys"],
                            "wave23_event_and_index_seen": official},
        "production_handoff_requires_original_technical_parent_each_A_B_supplement_and_exclusive_release": True,
        "production_handoff_requires_wave23_original_parent_A_B_release_formal_post_wait_three_books_and_same_inode": True,
        "production_handoff_granted_by_this_candidate": False,
    }


def preflight():
    code = [pin(path, digest=digest) for path, digest in CODE.items()]
    cross = load(TECH / "cross_proof.py", "_cross176_prior_actual_terminal")
    closed = cross.predecessor()
    gate = load(WAVE15 / "gate.py", "_cross176_pinned_prior_custody")
    adapter = gate.board.frozen
    queue_ref = pin(QUEUE, digest=QUEUE_SHA)
    queue = doc(queue_ref)
    prior, dates_before, samples_before, prior_payloads = prefix_for(gate, queue, closed, queue)
    job = queue["jobs"][prior["segments"]]
    need(tuple(job[key] for key in FIELD) == TARGET and queue["scope"] == SCOPE, "WRONG_NEXT_FROZEN_CROSS_SEGMENT")
    plan_ref = job["plan"]
    plan = doc(plan_ref)
    adopted = doc(queue["input_source_binding"])
    need(adopted == gate.prior.binding.adoption("2016")
         and plan["request"] == queue["request"] == adopted["request"]
         and plan["gold"] == queue["gold"] == adopted["gold"] and plan["shared_manifest"] == adopted["capsule"]
         and plan["source_pins"] == doc(queue["jobs"][10]["plan"])["source_pins"]
         and len({ref["path"] for ref in plan["source_pins"]}) == 204, "EXACT_APPROVED_SOURCE_SET_CHANGED")
    request, gold, capsule = gate.prior.context(plan)
    bridge = load(CROSS / "wave14/prepare144.py", "_cross176_original_frozen_windows")
    need(str(Path(bridge.inventory.__code__.co_filename).resolve().parent)
         == str(Path(plan["execution_invocation"]["program"]["path"]).parent), "ORIGINAL_NATIVE_INVENTORY_MODULE_DRIFT")
    blocks, endpoints = bridge.inventory(request, job["offsets"])
    keys, samples = bridge.frozen_grid(plan, request, gold)
    dates = plan["selected_endpoint_dates"]
    need(endpoints == queue["full_output_endpoints"] == 252 and len(set(dates)) == 16
         and dates == [date for offset in job["offsets"] for date in blocks[offset]]
         and len(keys) == 16640 and len(samples) == len(plan["prespecified_sample_keys"]) == 13
         and not dates_before.intersection(dates) and not samples_before.intersection(samples)
         and len(request["sources"]) == 26 and capsule["origin"] == "REAL", "TARGET_SCOPE_SAMPLE_OR_OVERLAP_CHANGED")
    ref_state = bridge.reference_condition(plan, request)
    old = history(adapter, queue, job, plan)
    chain = future_chain(closed["same_inode"])
    prior_budget = gate.prior.full_scope_output_budget(request, prior_payloads)
    disk = shutil.disk_usage(OWNER.parent).free
    disk_floor = request["caps"]["disk_floor"] + request["caps"]["output_bytes"]
    return {
        "status": "FROZEN_CROSS12_READ_ONLY_PREFLIGHT_PASSED_AWAITING_ORDERED_ORIGINAL_TERMINALS",
        "at": datetime.now(timezone.utc).isoformat(), "task": TASK, "original_queue": queue_ref,
        "original_plan": plan_ref, "original_native_argv_reference_only": gate.prior.segment_invocation(plan, plan_ref),
        "code": code, "preflight": pin(Path(__file__).resolve()), "source_binding": queue["input_source_binding"],
        "source_pins_verified": len(plan["source_pins"]), "source_components": len(request["sources"]),
        "prior_actual_cross": closed, "retained_prefix": prior, "endpoint_blocks": {str(i): blocks[i] for i in job["offsets"]},
        "dates": dates, "planned_keys": len(keys), "keys_by_date": dict(sorted(Counter(k[0] for k in keys).items())),
        "original_state_samples": len(samples), "frozen_sample_keys": sorted(samples),
        "expected_sample_state": "HELD", "finite_numeric_samples": 0, "target_prefix_overlap": 0,
        "planned_combined_keys": prior["keys"] + len(keys), "planned_combined_state_samples": prior["state_samples"] + len(samples),
        "remaining": {"segments": len(queue["jobs"]) - prior["segments"] - 1,
                      "keys": queue["keys"] - prior["keys"] - len(keys),
                      "state_samples": queue["sample_count"] - prior["state_samples"] - len(samples)},
        "source_clock_readback": {k: capsule.get(k) for k in ("actual_published_at", "actual_available_at", "actual_received_at")},
        "strict_reference": ref_state, "historical_owner_scan": old,
        "resource_floor": {"available_disk_bytes_at_readback": disk, "minimum_disk_bytes": disk_floor,
                           "disk_floor_met": disk >= disk_floor, "rss_bytes": request["caps"]["rss_bytes"],
                           "threads": request["caps"]["threads"], "retained_prefix_output_budget": prior_budget},
        "proposed_fresh_owner": str(OWNER), "next_production_dependencies": chain, "production_lock_opened": False,
        "production_started": False, "authorization_issued": False, "formal_credit": 0,
    }


def main():
    need(__debug__ and sys.argv[1:] in ([], ["--seal"]), "USE_READ_ONLY_PREFLIGHT_OR_SEAL")
    sys.addaudithook(guard)
    result = json.loads(json.dumps(preflight(), ensure_ascii=False))
    if sys.argv[1:] == ["--seal"]:
        AUDIT_STATE["seal_allowed"] = True
        with RECEIPT.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        AUDIT_STATE["seal_allowed"] = False
        ref = pin(RECEIPT)
        need(doc(ref) == result, "PRIVATE_PREFLIGHT_RECEIPT_READBACK_DIFFERS")
        result = ref
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
