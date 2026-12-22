"""Read the exact second frozen 2017/00 segment and current custody."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
FIRST = HERE.with_name("wave17_2017_00_after_daily_month_candidate")
FISCAL = LANES / "fiscal/wave27_next_frozen_candidate"
FISCAL_ADOPT = FISCAL / "adoption_candidate"
FISCAL_BOARD = FISCAL / "managed_candidate/attempt-001/controller_launch"
CROSS_READER = LANES / "technical/paired_2010_188808_2011_198252_candidate/after_board_recovery_candidate/cross_proof.py"
FISCAL_SCOPE = "fiscal162.202008.202009"
FISCAL_COUNTS = (130, 50_102_712)
FISCAL_EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
INDEX_NAME = "自动财报162阶段验收索引_v1.json"
SEGMENT = "016_024"
OFFSETS = [16, 24]
KEYS, SAMPLES = 16_224, 15
READY = "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR"
PREDECESSOR_READY = "ORIGINAL_WAVE27_AND_CROSS_RELEASES_VERIFIED"
PREDECESSOR_PENDING = "WAIT_ACTUAL_WAVE27_FORMAL130_AND_SAME_INODE_RELEASE"


def load_source(name, path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("WAVE18_EXACT_ORIGINAL_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


O = load_source("_cross26_2017_original_readonly", FIRST / "preflight.py",
                "8cd46f0bd5dafed555026d37fe4330677edd1328fc04b4d2c4cb3daa38b8b18c")
SCOPE, PROJECT, YEAR_QUEUE, QUEUE_SHA, LOCK, ACTIVE_JOURNAL = (
    O.SCOPE, O.PROJECT, O.YEAR_QUEUE, O.QUEUE_SHA, O.LOCK, O.ACTIVE_JOURNAL)
FUTURE_OWNER = O.FACTOR / "V1.2全量验收/cross26_2017_00_offsets016_024_run_001"
need, pin, exact, at_path, zero = O.need, O.pin, O.exact, O.at_path, O.zero
BOOKS = {"progress": O.BOOK, "events": O.EVENTS, "fiscal_index": O.CONTROL / INDEX_NAME}


def next_template(receipts, queue, plan):
    original = O.native_template
    from types import FunctionType
    method = FunctionType(original.__code__, original.__globals__ | {"FUTURE_OWNER": FUTURE_OWNER})
    return method(receipts, queue | {"jobs": [queue["jobs"][1]]}, plan)


def original_scope():
    queue_ref, release_ref = pin(YEAR_QUEUE), pin(O.SOURCE / "RELEASE.json")
    need(queue_ref["sha256"] == QUEUE_SHA and release_ref["sha256"] == O.ROOT_RELEASE_SHA,
         "WAVE18_ORIGINAL_IMMUTABLE_2017_QUEUE_DRIFT")
    queue = exact(queue_ref)
    need(queue["scope"] == SCOPE and queue["formal_credit"] == 0 and len(queue["jobs"]) == 16
         and queue["validated_prefix_groups"] == [] and queue["original_failed_prefix_reused"] is False
         and [j["id"] for j in queue["jobs"][:3]] == ["000_008", SEGMENT, "032_040"],
         "WAVE18_ORIGINAL_2017_NEXT_JOB_DRIFT")
    sys.path.insert(0, str(O.V6))
    bridge = O.load(O.SOURCE / "bridge.py", "_cross26_2017_original_queue_bridge")
    bridge.verify()
    import execution
    import pair_validation
    import receipts
    plans = [exact(job["plan"]) for job in queue["jobs"]]
    request, gold, permission = O.original_inputs(bridge, execution, queue, plans)
    grid = O.frozen_counts(pair_validation, queue, plans, request, gold)
    current, older = grid[1], grid[0]
    current_dates, older_dates = (plans[pos]["selected_endpoint_dates"] for pos in (1, 0))
    need((current["id"], current["offsets"], current["dates"], current["keys"], current["fixed_HELD_samples"]) ==
         (SEGMENT, OFFSETS, 16, KEYS, SAMPLES)
         and (current_dates[0], current_dates[-1]) == ("2017-01-26", "2017-02-16")
         and len(set(current_dates) & set(older_dates)) == 0
         and not set(map(tuple, plans[0]["prespecified_sample_keys"])) & set(map(tuple, plans[1]["prespecified_sample_keys"])),
         "WAVE18_NEXT_DATES_OR_FIXED_SAMPLE_OVERLAP")
    for job in queue["jobs"]:
        at = Path(job["directory"])
        need(sorted(child.name for child in at.iterdir()) == ["PLAN.json", "PLAN_REF.json"],
             "WAVE18_EXISTING_ARCHIVE_SIDE_EFFECT_PRESERVE:" + str(at))
    history_roots = (O.GOAL, FUTURE_OWNER.parent, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
    found = sorted({str(p) for root in history_roots for p in root.glob("*2017*00*016*024*") if p.is_dir()})
    need(not found and not FUTURE_OWNER.exists() and not FUTURE_OWNER.is_symlink(),
         "WAVE18_EXACT_NEXT_EXISTING_OWNER_PRESERVE:" + repr(found))
    return {"original_queue": queue_ref, "original_release": release_ref, "input_permission": permission,
            "historical_owners": {"suspect": found, "future_owner_exists": False, "historical_data_bodies_read": 0},
            "previous_segment": older, "exact_segment": current, "selected_dates": current_dates,
            "native_template": next_template(receipts, queue, plans[1]), "archived_plan": queue["jobs"][1]["plan"],
            "year_totals": {"dates": 251, "keys": 247442, "fixed_HELD_samples": 312, "finite_arithmetic_samples": 0},
            "capacity": {"free_bytes": shutil.disk_usage(FUTURE_OWNER.parent).free,
                         "minimum_bytes": request["caps"]["disk_floor"] + request["caps"]["output_bytes"],
                         "per_native_rss": 1 << 30, "threads": 2}}


def fiscal_custody(state, events, index, refs, lock):
    handoff_path = FISCAL_ADOPT / "FINAL_READBACK.json"
    parent_path = FISCAL_BOARD / "WAIT.json"
    axis = state["FISCAL162_formal_axis_current"]
    counts = (len(axis["accepted_periods"]), axis["accepted_keys"])
    accepted = [item for item in events if item.get("task_id") == FISCAL_SCOPE and item.get("event") == FISCAL_EVENT]
    if not handoff_path.is_file():
        if parent_path.is_file():
            observed = O.read(parent_path)
            need(observed["scope"] == FISCAL_SCOPE and observed["source"] == "ACTUAL_PARENT_WAIT"
                 and zero(observed["native_exit"]), "WAVE18_ACTUAL_WAVE27_PARENT_FAILED_PRESERVE")
        need(counts in {(128, 49_305_672), FISCAL_COUNTS} and len(accepted) <= 1,
             "WAVE18_FISCAL_BASELINE_MOVED")
        return {"status": PREDECESSOR_PENDING, "current_fiscal_counts": list(counts),
                "expected_handoff": str(handoff_path), "observed_fiscal_parent": pin(parent_path) if parent_path.is_file() else None}
    ref = pin(handoff_path)
    final = exact(ref)
    formal = at_path(final["formal_receipt"], FISCAL_ADOPT / "FORMAL_ACCEPTANCE.json")
    review = at_path(final["independent_review"], FISCAL_ADOPT / "INDEPENDENT_REVIEW.json")
    native = at_path(final["native_readback"], FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json")
    own_result = at_path(formal["actual_native_terminal"], FISCAL_ADOPT / "NATIVE_TERMINAL_READBACK.json")
    native_parent = at_path(final["native_wait"], parent_path)
    O.parent(native_parent)
    native_launch = at_path(native_parent["launch"], FISCAL_BOARD / "LAUNCH.json")
    native_stage = at_path(native["staging"], FISCAL_BOARD.parent / "STAGING.json")
    order = at_path(native["order"], FISCAL_BOARD.parent / "CONTROLLER_ORDER.json")
    need(native_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and native_parent["pid"] == native_launch["pid"] == native_launch["identity"][0]
         and native_launch["staged"] == native["staging"] and native_launch["order"] == native["order"]
         and native_launch["argv"][-4:] == [str(FISCAL_BOARD.parent.parent / "managed.py"), "run",
                                           native["staging"]["sha256"], native["order"]["sha256"]]
         and native_stage["scope"] == order["scope"] == FISCAL_SCOPE and native_stage["shared_lock"] == lock
         and native_stage["expected_keys"] == 797040 and native_stage["expected_samples"] == 5832,
         "WAVE18_WRONG_ACTUAL_WAVE27_NATIVE_PARENT_SCOPE_OR_ORDER")
    release = at_path(final["same_inode_release"], FISCAL_BOARD / "SAME_INODE_RELEASE.json")
    post_path = Path(final["post_wait"]["path"])
    need(post_path.name == "POST_WAIT.json" and post_path.parent.parent == FISCAL_ADOPT
         and post_path.parent.name in {"post-001", "post-002"}, "WAVE18_WRONG_FISCAL_POST_ROOT")
    post = at_path(final["post_wait"], post_path)
    post_board = post_path.parent
    launch = at_path(post["launch"], post_board / "POST_LAUNCH.json")
    intent = at_path(post["intent"], post_board / "POST_INTENT.json")
    need(post["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and post["scope"] == launch["scope"] == intent["scope"] == FISCAL_SCOPE
         and post["pid"] == launch["pid"] == launch["identity"][0] and zero(post["exit"])
         and launch["intent"] == post["intent"] and launch["argv"] == intent["argv"]
         and launch["argv"][-5:] == [str(FISCAL_ADOPT / "adopt.py"), "attempt-001", "post",
                                    final["adoption_binding"]["sha256"], final["independent_review"]["sha256"]]
         and intent["binding"] == final["adoption_binding"] and intent["review"] == final["independent_review"]
         and intent["native_readback"] == final["native_readback"]
         and post["stdout"] == pin(post_board / "post.stdout") and post["stderr"] == pin(post_board / "post.stderr"),
         "WAVE18_WRONG_WAVE27_FORMAL_PARENT_OR_BINDING")
    event, = accepted
    row = index["pairs"][FISCAL_SCOPE]
    need(final["status"] == "WAVE27_FISCAL130_READBACK" and formal["status"] == "PASS_FISCAL_202008_202009_OFFICIAL"
         and all(d["scope"] == FISCAL_SCOPE for d in (final, formal, review, native, own_result, native_parent))
         and (formal["official_months"], formal["official_keys"]) == counts == FISCAL_COUNTS
         and (formal["keys_this_pair"], formal["samples_this_pair"], formal["repeat_added"]) == (797040, 5832, 0)
         and formal["formal_index"] == refs["fiscal_index"] and accepted == [final["formal_event"]]
         and native["parent_actual_wait"] == final["native_wait"] == release["native_parent_wait"]
         and native["release"] == final["same_inode_release"]
         and zero(native["parent_exit_code"]) and O.closure(release, lock)
         and native["published_under_same_inode"] == lock and formal["strict_publication_pit_verified"] is False
         and event["periods"] == ["202008", "202009"] and event["standalone_recovery"] == row["recovery"]
         and event["added_keys"] == 797040 and event["prespecified_numeric_cases"] == 5832
         and row["recovery"]["verification"] == native["production_verification"],
         "WAVE18_EXACT_WAVE27_130_AND_THREE_BOOK_FORMAL_ADOPTION_REQUIRED")
    phases = {}
    run = FISCAL_BOARD.parent / "run-001"
    for role, phase in native["native"].items():
        actual = at_path(phase["wait"], run / (role + ".exit.json"))
        need(actual["source"] == "OWN_SUBPROCESS_WAIT" and zero(actual["exit_code"])
             and zero(phase["exit_code"]) and actual["pid"] == phase["pid"] and phase["ppid"] == native_parent["pid"],
             "WAVE18_WRONG_WAVE27_ACTUAL_A_OR_B")
        phases[role] = phase["wait"]
    need(set(phases) == {"compute", "check"}, "WAVE18_BOTH_WAVE27_ACTUAL_PHASES_REQUIRED")
    O.timestamps(native_launch["at"], native_parent["at"], release["acquired_at"], release["closed_at"], intent["at"],
                 launch["at"], event["at"], formal["at"], post["at"])
    return {"formal": ref, "official": final["formal_receipt"], "actual_formal_wait": final["post_wait"],
            "native_terminal": final["native_readback"], "native_wait": final["native_wait"], "original_AB": phases,
            "same_inode_release": final["same_inode_release"], "released_at": release["closed_at"], "formal_at": post["at"]}


def observe(lock):
    proc = subprocess.run(["/usr/sbin/lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, text=True, timeout=10)
    pids = sorted({int(row[1:]) for row in proc.stdout.splitlines() if row.startswith("p")})
    need(proc.returncode in (0, 1) and not proc.stderr.strip()
         and bool(pids) == (proc.returncode == 0) and O.same_inode() == lock,
         "WAVE18_READ_ONLY_LOCK_DESCRIPTOR_OBSERVATION_FAILED")
    return pids


def preflight():
    refs = {key: pin(path) for key, path in BOOKS.items()}
    lock = O.same_inode()
    state, events, index = exact(refs["progress"]), [
        json.loads(line) for line in O.EVENTS.read_bytes().splitlines()], exact(refs["fiscal_index"])
    axis = O.formal_sequence(state, events, lock)
    frozen = original_scope()
    cross = load_source("_cross26_previous_000_008", CROSS_READER,
                        "b4ac4aee0caf4595c18d7c1baf13b0054ac4cedbda5a433256d8aa660310b9a0").CrossReadback().cross_readback(lock)
    need(cross["phase_exits"] == {"A": 0, "B": 0}
         and (cross["acceptance"]["keys"], cross["acceptance"]["fixed_HELD_samples"]) == (16484, 46)
         and cross["acceptance"]["full_bucket_year_formally_accepted"] is False,
         "WAVE18_WRONG_FIRST_SEGMENT_OR_WHOLE_YEAR_PUBLICATION")
    cross["acceptance"].pop("books")
    fiscal = fiscal_custody(state, events, index, refs, lock)
    pids = observe(lock)
    if fiscal.get("status") == PREDECESSOR_PENDING:
        priority = fiscal | {"observed_open_pids": pids}
        status = PREDECESSOR_PENDING
    else:
        O.timestamps(cross["closed_at"], fiscal["released_at"], fiscal["formal_at"])
        status = "WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else READY
        priority = {"status": status if pids else PREDECESSOR_READY, "refs": {
                    "same_inode_release": fiscal["same_inode_release"], "first_segment": cross, "wave27": fiscal},
                    "actual_formal_wait": fiscal["actual_formal_wait"], "original_AB": fiscal["original_AB"],
                    "released_at": fiscal["released_at"], "formal_at": fiscal["formal_at"], "observed_open_pids": pids}
    if ACTIVE_JOURNAL.exists():
        status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    if frozen["capacity"]["free_bytes"] < frozen["capacity"]["minimum_bytes"]:
        status = "WAIT_ORIGINAL_DISK_FLOOR"
    need(refs == {key: pin(path) for key, path in BOOKS.items()}, "WAVE18_THREE_BOOKS_MOVED_RETRY")
    return frozen | dict(status=status, scope=SCOPE, segment=SEGMENT, current_bookkeeping=refs,
        actual_cross26_previous=axis | {"first_segment": cross}, wave27_priority_predecessors=priority,
        production_inode_metadata=lock, issued=False, production_started=False, production_lock_opened=False,
        formal_write=False)


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    sys.addaudithook(O.audit)
    try:
        result = preflight()
    except (AssertionError, AttributeError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "REFUSED_READONLY_PRESERVE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(0 if result["status"] == READY else 75)
