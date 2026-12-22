"""Preview the next exact archived Cross26 2017/00 segment and its custody."""
import ast
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import shutil
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
LAST = HERE.with_name("wave18_2017_00_016_024_after_fiscal_candidate")
LAST_SHA = "ce0018ad9c54b0e05e4d98658df2f7e575f3bb75e0762a661406c15961876e0e"
MONTH = LANES / "monthly/retained_29_2012_managed_candidate"
M_AUDIT = MONTH / "controller_after_wave28_001"
M_BOARD = MONTH / "batch-after-wave28-001"
FISCAL = LANES / "fiscal/wave28_next_frozen_candidate"
F_ADOPT = FISCAL / "adoption_candidate"
F_WATCH = F_ADOPT / "controller_actual_formal_watch_001"
F_NATIVE = FISCAL / "managed_candidate/attempt-001/controller_launch"
SEGMENT = "032_040"
PAIR = (16_224, 13)


class Pending(ValueError):
    pass


def load(path, digest, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_WAVE19_ORIGINAL_SOURCE_PIN_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


P = load(LAST / "preflight.py", LAST_SHA, "_wave19_sealed_wave18_preflight")
O = P.O
SCOPE, PROJECT, YEAR_QUEUE, QUEUE_SHA, LOCK, ACTIVE_JOURNAL = O.SCOPE, O.PROJECT, O.YEAR_QUEUE, O.QUEUE_SHA, O.LOCK, O.ACTIVE_JOURNAL
FUTURE_OWNER = O.FACTOR / "V1.2全量验收/cross26_2017_00_offsets032_040_run_001"
SECOND_OWNER = O.FACTOR / "V1.2全量验收/cross26_2017_00_offsets016_024_run_001"
BYTE_READY = "ORIGINAL_FROZEN_SEGMENT_SCOPE_READY_FOR_COORDINATOR"
need, pin, read, exact, at_path, zero = O.need, O.pin, O.read, O.exact, O.at_path, O.zero
OWNER = FUTURE_OWNER


def frozen():
    queue_ref = pin(O.YEAR_QUEUE)
    release = pin(O.SOURCE / "RELEASE.json")
    need(queue_ref["sha256"] == O.QUEUE_SHA and release["sha256"] == O.ROOT_RELEASE_SHA, "EXACT_ORIGINAL_FROZEN_QUEUE_DRIFT")
    queue = exact(queue_ref)
    jobs = queue["jobs"]
    offsets = [[start, start+8] for start in range(0, 251, 16)]
    need(queue["scope"] == O.SCOPE and queue["formal_credit"] == 0 and queue["validated_prefix_groups"] == []
         and queue["original_failed_prefix_reused"] is False and [j["offsets"] for j in jobs] == offsets
         and [row["id"] for row in jobs[:3]] == ["000_008", "016_024", SEGMENT],
         "EXACT_FIRST_TWO_ACCEPTED_AND_ONE_NEXT_QUEUE_SEGMENT_REQUIRED")
    sys.path.insert(0, str(O.V6))
    bridge = O.load(O.SOURCE / "bridge.py", "_wave19_original_queue_bridge")
    bridge.verify()
    import execution
    import pair_validation
    import receipts

    plans = [exact(job["plan"]) for job in jobs]
    request, gold, permission = O.original_inputs(bridge, execution, queue, plans)
    all_rows = O.frozen_counts(pair_validation, queue, plans, request, gold)
    fresh = all_rows[2]
    need((fresh["id"], fresh["offsets"], fresh["dates"], fresh["first"], fresh["last"], fresh["keys"], fresh["fixed_HELD_samples"])
         == (SEGMENT, [32,40], 16, "2017-02-17", "2017-03-13", *PAIR), "NEXT_EXACT_2017_GEOMETRY_CHANGED")
    for job in jobs:
        at = Path(job["directory"])
        need(sorted(child.name for child in at.iterdir()) == ["PLAN.json", "PLAN_REF.json"],
             "PRESERVE_UNEXPECTED_ARCHIVED_SEGMENT_ATTRIBUTES:" + str(at))
    roots = (O.GOAL, OWNER.parent, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
    candidates = {str(path) for root in roots for path in root.glob("*2017*00*032*040*") if path.is_dir()}
    need(not candidates and not OWNER.exists() and not OWNER.is_symlink(),
         "PRESERVE_EXISTING_EXACT_NEXT_FACTOR_OWNER:" + repr(candidates))
    original = O.native_template
    build = FunctionType(original.__code__, original.__globals__ | {"FUTURE_OWNER": OWNER})
    template = build(receipts, queue | {"jobs":[jobs[2]]}, plans[2])
    need(template["next_original_B"]["requires_real_same_segment_A_zero"], "B_REQUIRES_ORIGINAL_A_WAIT0")
    return {"queue":queue_ref, "scope_release":release, "frozen_input_authority":permission, "all_segments":all_rows,
            "exact_segment":fresh,"archived_plan":jobs[2]["plan"],"selected_dates":plans[2]["selected_endpoint_dates"],
            "original_held_sample_keys":plans[2]["prespecified_sample_keys"],
            "series_totals":{"sessions":251,"keys":247442,"held_state_samples":312,"finite_arithmetic_samples":0},
            "archived_missing_owner":str(OWNER),"reference_only_native_template":template,
            "resources":{"rss_bytes":1<<30,"threads":2,"output_cap_bytes":request["caps"]["output_bytes"],
                "disk_reserve_bytes":request["caps"]["disk_floor"],"observed_disk_free_bytes":shutil.disk_usage(OWNER.parent).free}}, plans


def archived_wave27():
    root = P.FISCAL_ADOPT / "FINAL_READBACK.json"
    fiscal = read(root)
    release = at_path(fiscal["same_inode_release"], P.FISCAL_BOARD / "SAME_INODE_RELEASE.json")
    post = exact(fiscal["post_wait"])
    need(fiscal["status"] == "WAVE27_FISCAL130_READBACK" and fiscal["scope"] == P.FISCAL_SCOPE and zero(post["exit"]),
         "WAVE27_ARCHIVED_ORIGINAL_FORMAL_AND_POST_REQUIRED")
    return {"final":pin(root),"same_inode_release":fiscal["same_inode_release"],
            "formal_at":post["at"],"released_at":release["closed_at"]}


def former_segments(inode, plans):
    first = P.load_source("_wave19_first_actual_cross_historical", P.CROSS_READER,
                         "b4ac4aee0caf4595c18d7c1baf13b0054ac4cedbda5a433256d8aa660310b9a0").CrossReadback().cross_readback(inode)
    need(first["phase_exits"] == {"A":0,"B":0} and first["acceptance"]["full_bucket_year_formally_accepted"] is False,
         "FIRST_2017_FRAGMENT_NOT_FULL_BUCKET_FORMAL")
    day_source = LANES / "monthly/daily_month_next_after_wave27_import_recovery_candidate/managed_pair_candidate/fiscal_gate.py"
    raw = day_source.read_bytes()
    need(sha256(raw).hexdigest() == "9b37f4532c29a9fe8f1bc50f062b79a9fba3460ebf203ecedf81a8b246f44383",
         "SEALED_ORIGINAL_SECOND_SEGMENT_READER_CHANGED")
    tree = ast.parse(raw)
    method, = (n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "intervening_cross")
    namespace = {"os":os,"ROOT":O.PROJECT,"CROSS":LAST,"CROSS_BOARD":LAST/"attempt-001",
                 "CROSS_MANAGED_SHA":"092fd269b580a7e452960d4ced6658b20b46340dff25cffae6605e782bbf7366",
                 "need":need,"pin":pin,"read_pin":exact,"exact":lambda path,ref: at_path(ref,path),
                 "sha256":sha256,"zero":zero,"timestamp":datetime.fromisoformat,"Pending":Pending}
    exec(compile(ast.Module([method], type_ignores=[]), str(day_source), "exec"), namespace)
    second = namespace["intervening_cross"](inode, archived_wave27())
    need(second is not None, "EXACT_SECOND_CROSS_REAL_DONE_MISSING")
    for idx, (name, phase, expected) in enumerate((("000_008",first["original_phases"],(16484,46)),
                                                   ("016_024",second["phases"],(16224,15)))):
        physical = O.FACTOR / f"V1.2全量验收/cross26_2017_00_offsets{name}_run_001/validation_output/PARTIAL_CHECK.json"
        checked = at_path(phase["original_partial_check"], physical)
        need(checked["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
             and checked["complete"] is False and checked["differences"] == 0
             and (checked["full_keys"], checked["independent_samples"]) == expected
             and checked["states"] == {"HELD":expected[0]} and checked["selected_days"] == plans[idx]["selected_endpoint_dates"],
             "EXACT_ALREADY_ACCEPTED_SEGMENT_PARTIAL_CHECK_CHANGED:" + name)
    O.timestamps(first["closed_at"], second["closed_at"])
    return {"first":first,"second":second,"combined_observed_partial_keys":32708,
            "combined_observed_fixed_held_samples":61,"formal_bucket_credit":0}


def fiscal_latest(inode):
    final_path = F_ADOPT / "FINAL_READBACK.json"
    projected = F_WATCH / "RESULT.json"
    if not final_path.is_file() or not projected.is_file():
        if (F_WATCH/"FAILURE.json").is_file():
            raise Pending("WAIT_WAVE28_ACTUAL_FORMAL_FAILURE_REVIEW")
        raise Pending("WAIT_WAVE28_REAL_FISCAL132_FORMAL_AND_SAME_INODE_RELEASE")
    proj = read(projected)
    f = at_path(proj["final"], final_path)
    native = at_path(f["native_readback"], F_NATIVE / "NATIVE_TERMINAL_READBACK.json")
    parent = at_path(f["native_wait"], F_NATIVE / "WAIT.json")
    release = at_path(f["same_inode_release"], F_NATIVE / "SAME_INODE_RELEASE.json")
    formal = at_path(f["formal_receipt"], F_ADOPT / "FORMAL_ACCEPTANCE.json")
    post_path = Path(f["post_wait"]["path"])
    need(post_path.parent in (F_ADOPT/"post-001", F_ADOPT/"post-002") and post_path.name == "POST_WAIT.json",
         "EXACT_WAVE28_FORMAL_PARENT_PATH")
    post = at_path(f["post_wait"], post_path)
    O.parent(parent)
    need(proj["status"] == "WAVE28_ACTUAL_FORMAL132_RECEIPT_READ_BACK" and proj["totals"] == [132,50920974]
         and f["status"] == "WAVE28_FISCAL132_READBACK" and f["scope"] == parent["scope"] == native["scope"] == "fiscal162.202010.202011"
         and (formal["official_months"], formal["official_keys"], native["keys"], native["fixed_samples"]) == (132,50920974,818262,5832)
         and post["source"] == "ACTUAL_PARENT_WAIT" and zero(post["exit"])
         and native["parent_actual_wait"] == f["native_wait"] == release["native_parent_wait"]
         and native["release"] == f["same_inode_release"] and O.closure(release, inode)
         and {key:pin(O.CONTROL / key) for key in f["formal_books"]} == f["formal_books"],
         "EXACT_WAVE28_ACTUAL_FISCAL132_AND_CURRENT_THREE_BOOKS_REQUIRED")
    for role, phase in native["native"].items():
        ended = at_path(phase["wait"], F_NATIVE.parent / "run-001" / (role + ".exit.json"))
        need(ended["source"] == "OWN_SUBPROCESS_WAIT" and zero(ended["exit_code"]) and ended["pid"] == phase["pid"],
             "EXACT_WAVE28_ACTUAL_A_B_REQUIRED")
    need(set(native["native"]) == {"compute","check"}, "WAVE28_BOTH_ACTUAL_PHASES_REQUIRED")
    O.timestamps(parent["at"], release["acquired_at"], release["closed_at"], post["at"], f["at"])
    return {"formal":proj["final"],"formal_controller":pin(projected),"native_parent":f["native_wait"],
            "formal_parent":f["post_wait"],"actual_AB":native["native"],"same_inode_release":f["same_inode_release"],"formal_at":f["at"]}


def month_wait(label, ref):
    path = M_AUDIT / (label+".WAIT.json")
    stopped = at_path(ref,path)
    launch = at_path(stopped["launch"],M_AUDIT / (label+".LAUNCH.json"))
    body = at_path(stopped["stdout"],M_AUDIT / (label+".stdout"))
    need(stopped["source"] == "ACTUAL_OWNER_SUBPROCESS_WAIT" and zero(stopped["exit"]) and stopped["pid"] == launch["pid"]
         and launch["argv"][4] == str(MONTH/"managed.py"), "ACTUAL_MONTH29_ORIGINAL_RECEIPT_WAIT_REQUIRED:" + label)
    return stopped, body


def month_phase(ref, phase):
    path = Path(ref["path"])
    attempt = path.parent
    need(path.name == "WAIT.json" and attempt.parent == M_BOARD / phase and attempt.name.startswith("attempt-"),
         "EXACT_MONTH29_PHASE_OWNER_REQUIRED:" + phase)
    ended = at_path(ref,path)
    launch = at_path(ended["launch"], attempt/"LAUNCH.json")
    intent = at_path(launch["intent"], attempt/"INTENT.json")
    need(ended["source"] == "ACTUAL_PARENT_WAIT" and ended["phase"] == launch["phase"] == intent["phase"] == phase
         and zero(ended["exit"]) and ended["reason"] is None and ended["pid"] == launch["pid"]
         and intent["attempt"] == str(attempt) and intent["command"][4] == str(MONTH/"managed.py")
         and ended["stdout"] == pin(attempt/"stdout.log") and ended["stderr"] == pin(attempt/"stderr.log"),
         "ACTUAL_MONTH29_NATIVE_PHASE_REQUIRED:" + phase)
    checked = at_path(ended["result"], attempt/"RESULT.json")
    return ended, checked


def monthly_latest(inode, fiscal):
    start_path = M_AUDIT / "START.json"
    if not start_path.is_file():
        if M_BOARD.exists() or (M_AUDIT/"ORIGINAL_ACQUISITION.json").exists():
            raise Pending("WAIT_ACTUAL_MONTH29_COORDINATOR_START_RECEIPT")
        return None
    start = read(start_path)
    need(start["scope"] == "month61.29.2012" and type(start["pid"]) is int and start["pid"] > 1
         and start["release"] == pin(MONTH/"RELEASE.json"), "EXACT_RESERVED_MONTH29_COORDINATOR_REQUIRED")
    if (M_AUDIT/"FAILURE.json").is_file():
        raise Pending("WAIT_MONTH29_FAILED_ATTEMPT_REVIEW")
    path = M_AUDIT / "RESULT.json"
    if not path.is_file():
        raise Pending("WAIT_RESERVED_MONTH29_2012_NATIVE_A_B_AND_SAME_INODE_RELEASE")
    final = read(path)
    rc = at_path(final["native"], M_BOARD/"RECOVERY_CANDIDATE.json")
    parent, a = month_wait("02-original-monthly-resume",final["actual_parent_wait"])
    readback, b = month_wait("03-original-monthly-readback",final["original_readback"])
    released = at_path(final["same_inode_release"], M_AUDIT/"SAME_INODE_RELEASE.json")
    acquired = at_path(released["acquisition"], M_AUDIT/"ORIGINAL_ACQUISITION.json")
    need(final["status"] == "MONTH29_2012_ACTUAL_RECOVERED_CANDIDATE_READ_BACK" and zero(final["formal_credit"])
         and rc == a == b and rc["status"] == "MONTH29_2012_ALL_TARGETS_CANDIDATE_ONLY" and rc["scope"] == start["scope"]
         and final["fiscal_formal"] == acquired["fiscal_formal"] == fiscal["formal"]
         and acquired["previous_same_inode_release"] == fiscal["same_inode_release"] and acquired["pid"] == start["pid"]
         and released["actual_parent_wait"] == final["actual_parent_wait"] and acquired["lock"] == released["lock"] == inode
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and released["acquired"] is released["closed"] is True
         and rc["structural_keys"] == {"retained":3660,"recovered":19764,"total":23424}
         and rc["original_fixed_B_samples"] == {"retained":610,"recovered":854,"total":1464}
         and len(rc["actual_A"]) == 12 and rc["formal_written"] is False and zero(rc["formal_credit"]),
         "EXACT_MONTH29_ACTUAL_RECOVERED_YEAR_AND_UPDATED_INODE_RELEASE_REQUIRED")
    b_wait, b_report = month_phase(rc["actual_B_wait"], "B")
    need(b_wait["result"] == rc["actual_B_report"]
         and b_report["status"] == "ORIGINAL_B_29_2012_WHOLE_YEAR_PASSED_MULTI_OWNER_CANDIDATE_ONLY"
         and b_report["new_A_actual_waits"] == {tag: row["wait"] for tag,row in rc["actual_A"].items()},
         "EXACT_MONTH29_INDEPENDENT_ORIGINAL_B_CONTRACT")
    for tag, step in rc["actual_A"].items():
        ended, _ = month_phase(step["wait"], tag)
        need(ended["result"] == step["result"] and ended["pid"] == step["pid"], "A_RETAINED_MONTH_ACTUAL_PHASE_SCOPE_DRIFT")
    O.timestamps(fiscal["formal_at"], acquired["at"], parent["at"], released["at"], readback["at"], final["at"])
    return {"terminal":pin(path),"native":final["native"],"actual_parent_wait":final["actual_parent_wait"],
            "actual_A":rc["actual_A"],"actual_B":rc["actual_B_wait"],"same_inode_release":final["same_inode_release"],
            "released_at":released["at"],"completed_at":final["at"]}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 1, "EXACT_ISOLATED_READONLY_PREFLIGHT")
    sys.addaudithook(O.audit)
    report, plans = frozen()
    inode = O.same_inode()
    former = former_segments(inode, plans)
    first = former["first"]
    first["acceptance"].pop("books", None)
    refs = {key:pin(path) for key,path in P.BOOKS.items()}
    previous = O.formal_sequence(exact(refs["progress"]), [json.loads(line) for line in O.EVENTS.read_bytes().splitlines()], inode)
    prior = previous | {"first_segment":first,"second_segment":former["second"]}
    report |= {"actual_former_segments":former,"same_inode":inode,"production_lock_opened":False,
               "production_dispatched":False,"formal_bucket_credit":0,"scope":SCOPE,"segment":SEGMENT,
               "issued":False,"production_started":False,"formal_write":False,"current_bookkeeping":refs,
               "production_inode_metadata":inode,"original_queue":report["queue"],"original_release":report["scope_release"],
               "native_template":report["reference_only_native_template"], "actual_cross26_previous":prior,
               "historical_owners":{"suspect":[],"future_owner_exists":False},
               "capacity":{"free_bytes":report["resources"]["observed_disk_free_bytes"],
                           "minimum_bytes":report["resources"]["output_cap_bytes"]+report["resources"]["disk_reserve_bytes"]}}
    try:
        latest_fiscal = fiscal_latest(inode)
        report["fiscal132"] = latest_fiscal
        monthly = monthly_latest(inode, latest_fiscal)
        if monthly is None:
            raise Pending("MONTH29_RESERVED_SEQUENCE_RECONCILIATION_REQUIRED_BEFORE_CROSS_START")
        pids = P.observe(inode)
        status = "WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else BYTE_READY
        month_gate = {"status":status if pids else "ORIGINAL_WAVE28_MONTH29_AND_BOTH_CROSS_RELEASES_VERIFIED",
                      "observed_open_pids":pids,"refs":{"same_inode_release":monthly["same_inode_release"],
                      "month29":monthly,"wave28":latest_fiscal},"released_at":monthly["released_at"],
                      "formal_at":monthly["completed_at"],"actual_formal_wait":latest_fiscal["formal_parent"],
                      "original_AB":{"fiscal":latest_fiscal["actual_AB"],"monthly_A":monthly["actual_A"],"monthly_B":monthly["actual_B"]}}
        if ACTIVE_JOURNAL.exists():
            status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
        if report["capacity"]["free_bytes"] < report["capacity"]["minimum_bytes"]:
            status = "WAIT_ORIGINAL_DISK_FLOOR"
        need(refs == {key:pin(path) for key,path in P.BOOKS.items()} and O.same_inode() == inode,
             "EXACT_REAL_PREDECESSORS_CHANGED_DURING_PREFLIGHT")
        return report | {"status":status,"month29_2012":monthly,"month29_priority_predecessors":month_gate,
                         "latest_required_release":monthly["same_inode_release"],"earliest_custody_time":monthly["completed_at"]}, 0 if status==BYTE_READY else 75
    except Pending as state:
        return report | {"status":"FROZEN_CROSS032_040_VERIFIED_WAIT_REAL_PREDECESSORS","reason":str(state),
                         "monthly_reserved":(M_AUDIT/"START.json").is_file(),
                         "month29_priority_predecessors":{"status":"WAIT_ACTUAL_PREDECESSOR","reason":str(state)}},75


if __name__ == "__main__":
    try:
        value,code = main()
    except (ValueError, KeyError, OSError, TypeError, AssertionError) as error:
        value,code = {"status":"REFUSED_READONLY_PRESERVE","reason":str(error),"formal_bucket_credit":0},2
    print(json.dumps(value,ensure_ascii=False,indent=2))
    raise SystemExit(code)
