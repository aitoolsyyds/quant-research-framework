"""Reopen the first unposted D111 task after the actual Fiscal142 close."""
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
FISCAL = HERE.parent
LANES = FISCAL.parent
W32 = FISCAL / "wave32_202107_202108_readonly_candidate"
W30 = FISCAL / "wave30_202103_202104_readonly_candidate"
W29 = FISCAL / "wave29_next_frozen_candidate"
FINAL = FISCAL / "after_fiscal140_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"
FINAL_SHA = "a9a42e69387c17fdc6ad89f0f1217e8e10f0fea6072ff406aa31bfc3c0324121"
PAIR = LANES / "monthly/after_day910_month668_cross112_candidate/managed_candidate"
PAIR_JOB = PAIR / "controller_runs/day09-month36-after-cross112-120"
PAIR_FORMAL = PAIR.parent / "adoption_candidate/FINAL_READBACK.json"
PAIR_STAGE_SHA = "0cb68d1bb0ab3ab33ba3fcda061140aa95d3b04744bb30dcb5c2a26f30f573d7"
PAIR_NATIVE_SHA = "7c57606bff90e178beedc154456b7d4cb6af98f661d71c2e4ecb226af727ac20"
PAIR_SCOPE = ["other39-daily6.09.2024", "month61.36.2019"]
SCOPE = "fiscal162.202111.202112"
PRIOR = "fiscal162.202109.202110"
PERIODS = ["202111", "202112"]
KEYS = 1_029_672


def need(value, reason):
    if not value:
        raise ValueError(reason)


def module(path, digest, name):
    raw = path.read_bytes()
    need(path.resolve() == path and sha256(raw).hexdigest() == digest, "EXACT_ORIGINAL_SOURCE_CHANGED:" + path.name)
    spec = spec_from_file_location(name, path)
    loaded = module_from_spec(spec)
    sys.modules[name] = loaded
    exec(compile(raw, str(path), "exec"), vars(loaded))
    return loaded


def rebind(callback, **changes):
    rebound = FunctionType(callback.__code__, callback.__globals__ | changes, callback.__name__,
                           callback.__defaults__, callback.__closure__)
    rebound.__kwdefaults__ = callback.__kwdefaults__
    return rebound


def proven_queue(old, draft, accepted):
    revision = old.exact(draft["queue"]["queue_revision"])
    originals = old.exact(revision["original_config"])["tasks"]
    effective = old.exact(revision["config"])["tasks"]
    changed = revision["changed79"]
    orders = [[task["id"] for task in rows if task["id"] in changed] for rows in (originals, effective)]
    need(orders[0] == orders[1] and len(set(orders[0])) == 79 and len(originals) == len(effective) == 89,
         "D111_79_REVISION_ORDER_MOVED")
    order = orders[1]
    eligible = next(index for index, scope in enumerate(order) if not set(scope.split(".")[1:]) <= accepted)
    need(eligible == 54 and order[eligible-1:eligible+2] == [PRIOR, SCOPE, "fiscal162.202201.202202"]
         and set(PERIODS).isdisjoint(accepted), "ALREADY_POSTED_PARTIAL_OR_NOT_FIRST_D111_FROZEN_TASK")
    task, = [item for item in effective if item["id"] == SCOPE]
    original, = [item for item in originals if item["id"] == SCOPE]
    need(task["dependencies"] == original["dependencies"] == []
         and (task["resume_policy"], task["max_attempts"], task["timeout_seconds"]) == ("fresh_only", 1, 7200),
         "EXACT_D111_FROZEN_TASK_POLICY")
    for ref in task["inputs"]:
        need(Path(ref["path"]).suffix == ".json" and ref.items() <= old.pin(Path(ref["path"])).items(),
             "EXACT_FROZEN_D111_TASK_INPUT:" + Path(ref["path"]).name)
    return task, {"effective_ordinal": eligible + 1, "original_full_ordinal": originals.index(original) + 1,
                  "prior_queue_tasks_all_periods_posted": eligible, "neighbor_scopes": order[eligible-1:eligible+2],
                  "revision": draft["queue"]["queue_revision"], "original_config": revision["original_config"],
                  "applicable_config": revision["config"], "task_identity": changed[SCOPE],
                  "dependencies": [], "resume_policy": "fresh_only", "max_attempts": 1, "timeout_seconds": 7200}


def official_142(old, books, formal_link):
    final_ref = old.pin(FINAL, FINAL_SHA)
    final = old.exact(final_ref)
    official, native, wait, closed, post = [old.exact(final[key]) for key in (
        "formal_receipt", "native_readback", "native_wait", "same_inode_release", "post_wait")]
    event = final["formal_event"]
    need(final["status"] == "WAVE33_FISCAL142_READBACK" and final["scope"] == PRIOR
         and official["status"] == "PASS_FISCAL_202109_202110_OFFICIAL"
         and (official["official_months"], official["official_keys"], official["repeat_added"]) == (142, 55_629_828, 0)
         and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and event["periods"] == ["202109", "202110"]
         and (event["added_keys"], event["prespecified_numeric_cases"]) == (1005696, 5832)
         and wait["source"] == post["source"] == "ACTUAL_PARENT_WAIT"
         and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and type(post["exit"]) is int and post["exit"] == 0
         and native["parent_actual_wait"] == final["native_wait"] and native["release"] == final["same_inode_release"]
         and set(native["native"]) == {"compute", "check"}
         and all(type(item["exit_code"]) is int and item["exit_code"] == 0 for item in native["native"].values())
         and closed["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and closed["acquired"] is closed["closed"] is True,
         "ACTUAL_WAVE33_NATIVE_PUBLISH_AND_SAME_INODE_TERMINALS_REQUIRED")
    if formal_link is None:
        need(books == final["formal_books"], "LIVE_THREE_BOOKS_MOVED_BEFORE_DAY09_MONTH36_FORMAL")
    else:
        need(books == formal_link["formal_books"]
             and books["自动财报162阶段验收索引_v1.json"] == final["formal_books"]["自动财报162阶段验收索引_v1.json"],
             "EXACT_JOINT_POST_WITH_UNCHANGED_FISCAL_INDEX_REQUIRED")
        previous = final["formal_books"]["验收记录.jsonl"]
        raw = Path(books["验收记录.jsonl"]["path"]).read_bytes()
        need(sha256(raw[:previous["bytes"]]).hexdigest() == previous["sha256"]
             and [json.loads(line) for line in raw[previous["bytes"]:].splitlines()] == formal_link["formal_events"],
             "EXACT_DAY09_MONTH36_EVENT_APPEND_REQUIRED")
    progress = old.exact(books["阶段进度百分比_当前.json"])
    index = old.exact(books["自动财报162阶段验收索引_v1.json"])
    axis = progress["FISCAL162_formal_axis_current"]
    accepted = set(axis["accepted_periods"])
    current = {k: progress[v]["accepted_bucket_years"] for k, v in (
        ("daily", "OTHER39_daily6_formal_axis_current"), ("monthly", "MONTH61_formal_axis_current"))}
    need(len(accepted) == len(axis["accepted_periods"]) == 142 and axis["accepted_keys"] == 55_629_828
         and (current["daily"], current["monthly"]) == ((910, 668) if formal_link is None else (911, 669))
         and set(PERIODS).isdisjoint(accepted) and SCOPE not in index["pairs"] and PRIOR in index["pairs"]
         and (axis["planned_periods"], axis["planned_keys"]) == (192, 79_327_674),
         "FISCAL142_OR_DAY_MONTH_FORMAL_AXIS_CHANGED")
    return accepted, {"wave33_formal": final_ref, "wave33_formal_receipt": final["formal_receipt"],
                      "wave33_original_terminal": final["native_readback"], "wave33_original_parent": final["native_wait"],
                      "wave33_same_inode_release": final["same_inode_release"], "wave33_publisher_wait": final["post_wait"],
                      "formal_at": final["at"], "formal_now": current | {"fiscal": 142, "fiscal_keys": 55_629_828}, "three_books": books,
                      "inode": closed["inode"]}


def actual_shared(old, terminal_ref, formal_ref, final_info):
    staged_ref = old.pin(PAIR / "PREDECESSORS.json", PAIR_STAGE_SHA)
    staged = old.exact(staged_ref)
    terminal = old.exact(terminal_ref)
    cross = staged["cross_if_preceded"]
    cross_review, cross_wait, cross_release = [old.exact(cross[k]) for k in (
        "independent_readback", "native_wait", "same_inode_release")]
    pair_wait = old.exact(terminal["actual_parent_wait"])
    pair_release = old.exact(terminal["same_inode_release"])
    need(staged["fiscal"]["final"] == final_info["wave33_formal"]
         and cross_review["status"] == "CROSS112_120_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and (cross_review["structure_keys"], cross_review["fixed_HELD_samples"], cross_review["formal_bucket_credit"]) == (15028, 18, 0)
         and cross_review["wave33_fiscal_formal"] == final_info["wave33_formal"]
         and cross_review["wave33_fiscal_release"] == final_info["wave33_same_inode_release"]
         and cross_review["actual_original_AB"] == cross["actual_AB"]
         and cross_review["same_inode_release"] == cross["same_inode_release"]
         and cross_review["terminal"] == cross["native_terminal"]
         and cross_wait["native_exit"] == 0 and cross_release["acquired"] is cross_release["closed"] is True
         and terminal["status"] == "ACTUAL_PAIR_DAY09_MONTH36_RELEASED" and terminal["pair"] == PAIR_SCOPE
         and pair_wait["source"] == "ACTUAL_PARENT_WAIT" and pair_wait["native_exit"] == 0
         and pair_release["acquired"] is pair_release["closed"] is True
         and all({key: value[key] for key in ("path", "device", "inode")} == staged["shared_lock"]
                 for value in (cross_release, pair_release))
         and pair_release["inode"] == final_info["inode"]
         and pair_release["parent_actual_wait"] == terminal["actual_parent_wait"]
         and pair_release["pair_result"] == terminal["original_result"]
         and pair_wait["controller_result"] == terminal["original_result"]
         and old.exact(terminal["original_result"])["status"] == "PASS_PAIR"
         and datetime.fromisoformat(final_info["formal_at"]) < datetime.fromisoformat(cross_release["closed_at"])
         and datetime.fromisoformat(pair_wait["at"]) < datetime.fromisoformat(pair_release["closed_at"])
         and datetime.fromisoformat(cross_release["closed_at"]) < datetime.fromisoformat(pair_release["closed_at"]),
         "EXACT_FISCAL142_CROSS112_DAILY07_MONTH33_RELEASE_CHAIN_REQUIRED")
    for phase in ("compute", "check"):
        started = old.exact(cross["actual_AB"][phase + "_launch"])
        stopped = old.exact(cross["actual_AB"][phase + "_exit"])
        need(stopped["native_exit"] == 0 and started["pid"] == stopped["pid"], "CROSS112_ACTUAL_A_B_WAIT")
    for name, scope, keys, samples in (("daily", PAIR_SCOPE[0], 63150, 72), ("month", PAIR_SCOPE[1], 28304, 1464)):
        branch = terminal["original_A_B_phases"][name]
        verify = old.exact(branch["receipt"])
        counts = verify["observed"]["counts"]
        need(verify["task_id"] == scope and verify["status"] == "passed" and
             counts["structure"]["checked"] == keys and counts["numeric"]["checked"] == samples and
             counts["structure"]["differences"] == counts["numeric"]["differences"] == 0 and
             all(old.exact(branch["exits"][phase])["native_exit"] == 0 for phase in ("compute", "check")),
             "EXACT_JOINT_DAY09_MONTH36_ACTUAL_A_B_WAIT_AND_COUNTS")
    if formal_ref:
        linked = old.exact(formal_ref)
        formal_post = old.exact(linked["formal_post"])
        post = old.exact(linked["post_wait"])
        need(linked["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and linked["scope"] == PAIR_SCOPE
             and linked["native_wait"] == terminal["actual_parent_wait"] and linked["native_readback"] == terminal_ref
             and linked["same_inode_release"] == terminal["same_inode_release"]
             and linked["native_result"] == terminal["original_result"] and linked["cross_predecessor"] == cross
             and linked["fiscal_final"] == final_info["wave33_formal"]
             and formal_post["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
             and formal_post["events"] == linked["formal_events"]
             and post["source"] == "ACTUAL_PARENT_WAIT" and type(post["native_exit"]) is int and post["native_exit"] == 0
             and datetime.fromisoformat(post["at"]) == datetime.fromisoformat(linked["at"]) >
             datetime.fromisoformat(pair_release["closed_at"])
             and (linked["key_total_this_pair"], linked["sample_total_this_pair"], linked["repeat_added"]) ==
             (91454, 1536, 0)
             and [(event["event"], event["slots"]) for event in linked["formal_events"]] ==
             [("MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", [PAIR_SCOPE[1]]),
              ("OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1", [PAIR_SCOPE[0]])],
             "ACTUAL_DAY09_MONTH36_FINAL_NOT_BOUND_TO_EXACT_NATIVE_PARENT")
    return final_info | {"cross112_independent": cross["independent_readback"], "cross112_original_parent": cross["native_wait"],
                         "cross112_same_inode_release": cross["same_inode_release"], "day09_month36_stage": staged_ref,
                         "day09_month36_actual_terminal": terminal_ref,
                         "day09_month36_actual_parent": terminal["actual_parent_wait"],
                         "day09_month36_actual_release": terminal["same_inode_release"],
                         "day09_month36_formal": formal_ref,
                         "status": ("ACTUAL_JOINT_FORMAL_READBACK_PRESENT" if formal_ref else
                                    "WAIT_ACTUAL_DAY09_MONTH36_FORMAL_911_669"),
                         "actual_missing_formal_receipt": None if formal_ref else str(PAIR_FORMAL)}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "RUN_ORIGINAL_ISOLATED_READ_ONLY")
    prior = module(W32 / "preflight.py", "6bdc5fb0d8fd0189727c3dfbcf3d9b83628b9bd1dc38bc97692656bf3df0c25d",
                   "_original_wave32_metadata_functions")
    old = module(W30 / "preflight.py", "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1",
                 "_approved_original_fiscal_manifest")
    checker = module(W29 / "controller_handoff_repair/check_next_fiscal_metadata.py", old.CHECKER_SHA,
                     "_original_fiscal_metadata_dependencies_after142")
    P, W = checker.P, checker.W
    draft_ref = old.pin(W29 / "ACTUAL_PREFLIGHT.json", old.W29_METADATA_SHA)
    draft = old.exact(draft_ref)
    inventory = rebind(prior.scheduler, SCOPE=SCOPE, HERE=HERE)(old, P)
    old.metadata_guard({Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"]})
    books = {name: old.pin(W.CONTROL / name) for name in W.BOOKS}
    terminal_ref = old.pin(PAIR_JOB / "NATIVE_TERMINAL_READBACK.json",
                           PAIR_NATIVE_SHA)
    formal_ref = old.pin(PAIR_FORMAL) if PAIR_FORMAL.is_file() else None
    formal_link = old.exact(formal_ref) if formal_ref else None
    accepted, formal = official_142(old, books, formal_link)
    task, ordered = proven_queue(old, draft, accepted)
    state = inventory["task"]
    need((state["identity"], state["state"], state["phase"]) == (ordered["task_identity"]["new"], "pending", "compute")
         and state["compute_attempts"] == state["check_attempts"] == state["calculated"] == 0 and
         all(state[field] is None for field in ("pid", "claim_token", "receipt", "result_identity")),
         "EXACT_ORIGINAL_SCHEDULER_FRESH_TASK_OWNER")
    output, = map(Path, task["outputs"])
    attempt = P.LIVE / "attempts" / SCOPE
    need(output == P.ADAPTER / "runs" / SCOPE and all(p.resolve() == p and not p.exists() and not p.is_symlink()
                                                      for p in (output, attempt)), "ORIGINAL_OWNER_OR_ATTEMPT_EXISTS")
    sys.path.insert(0, str(P.WRAPPER.parent))
    argv, inputs = rebind(prior.original_native, SCOPE=SCOPE, KEYS=KEYS, PERIODS=PERIODS)(old, checker, draft, task, output)
    predecessors = actual_shared(old, terminal_ref, formal_ref, formal)
    overlaps = {}
    for period, original_slice in (("202111", "slice_202110_202112"), ("202112", "slice_202110_202112")):
        expected = inputs["per_month"][period]["expected_rows_ref_metadata_only"]
        parent = Path(expected["path"]).parent
        need(parent.name == "expected_candidate" and parent.parent.name == original_slice, "EXACT_2021_FROZEN_B_SLICE")
        overlaps[period] = old.pin(parent / "READY.json")
        value = old.exact(overlaps[period])
        need(value["status"] == "INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE" and value["effects"] is False,
             "OLDER_INDEPENDENT_ORACLE_IS_NOT_A_POSTED_OWNER")
    need(all(old.pin(W.CONTROL / name) == ref for name, ref in books.items())
         and not output.exists() and not attempt.exists() and (PAIR_FORMAL.is_file() == bool(formal_ref)),
         "LIVE_FORMAL_OR_OWNER_CHANGED_DURING_METADATA_READ")
    return {"status": "PASS_FROZEN_D111_TASK55_READ_ONLY", "at": datetime.now().astimezone().isoformat(),
            "scope": SCOPE, "queue": ordered, "native_preflight_argv": argv, "native_preflight_exit": 0,
            "keys": KEYS, "prespecified_B_samples": 5832, "verified_original_inputs": inputs,
            "original_roles": {"A": "original D111 full frozen production keyed structure",
                               "B": "original C119 2021 fixed independent expected comparisons"},
            "frozen_B_overlap_metadata": overlaps, "older_B_expectations_formal_credit": 0,
            "inventory": inventory | {"original_output_absent": str(output), "original_attempt_absent": str(attempt)},
            "original_basis": draft_ref, "licenses": draft["license_receipts"], "predecessors": predecessors,
            "production_started": False, "production_lock_opened": False, "numeric_body_opens": 0,
            "signed": False, "formal_written": False}


if __name__ == "__main__":
    try:
        result, code = main(), 0
    except (AssertionError, KeyError, OSError, ValueError, TypeError, IndexError, sqlite3.Error) as issue:
        result, code = {"status": "REFUSED_READ_ONLY_PRESERVE", "scope": SCOPE, "reason": str(issue)}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
