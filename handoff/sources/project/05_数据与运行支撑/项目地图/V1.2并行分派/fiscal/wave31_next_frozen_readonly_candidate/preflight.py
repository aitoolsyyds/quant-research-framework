"""Reread D111 ordinal 52 and its exact frozen controls after real fiscal 136 close."""

from datetime import datetime, timezone
from pathlib import Path
from hashlib import sha256
import importlib.util
import inspect
import json
import sys


HERE = Path(__file__).resolve().parent
FISCAL = HERE.parent
LANES = FISCAL.parent
BATCH = FISCAL / "wave30_202103_202104_readonly_candidate"
W29 = FISCAL / "wave29_next_frozen_candidate"
CROSS_HOME = LANES / "cross26/wave21_2017_00_064_072_readonly_candidate/managed_candidate"
DAY_HOME = LANES / "monthly/next_after_day907_month665_candidate/managed_candidate/controller_wiring"
DAY_OWNER = DAY_HOME / "controller_runs/day05-month29-after-cross064-072"
TASK = "fiscal162.202105.202106"
PRIOR = "fiscal162.202103.202104"
MONTHS = ["202105", "202106"]
BOOKS = {
    "index": "自动财报162阶段验收索引_v1.json",
    "events": "验收记录.jsonl",
    "progress": "阶段进度百分比_当前.json",
}
AXES = {"FISCAL162_formal_axis_current": (136, 52692606),
        "OTHER39_daily6_formal_axis_current": (907, 54154740),
        "MONTH61_formal_axis_current": (665, 19146924)}


def need(condition, label):
    if not condition:
        raise ValueError(label)


def bind(path, digest, name):
    raw = path.read_bytes()
    need(path.resolve() == path and sha256(raw).hexdigest() == digest, "ORIGINAL_SOURCE_DRIFT:" + path.name)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def bookmarks(progress):
    fiscal = progress["FISCAL162_formal_axis_current"]
    dates = fiscal["accepted_periods"]
    need(len(dates) == len(set(dates)) and dates[-2:] == PRIOR.split(".")[1:]
         and (fiscal["planned_periods"], fiscal["planned_keys"]) == (192, 79327674)
         and set(dates).isdisjoint(MONTHS), "FISCAL_136_PRIOR_PERIODS_CHANGED")
    for name, (number, keys) in AXES.items():
        axis = progress[name]
        count = len(dates) if name == "FISCAL162_formal_axis_current" else axis["accepted_bucket_years"]
        need((count, axis["accepted_keys"]) == (number, keys), "CURRENT_OFFICIAL_AXIS_DRIFT:" + name)
    return set(dates)


def verify_predecessor(old, refs):
    take = old.exact
    wave_home = BATCH / "managed_candidate/attempt-001/controller_launch"
    accept_home = BATCH / "adoption_candidate"
    final_ref = old.pin(accept_home / "FINAL_READBACK.json")
    final = take(final_ref)
    formal, native, wait, release = (take(final[name]) for name in
                                    ("formal_receipt", "native_readback", "native_wait", "same_inode_release"))
    info = (LANES / "v12-heavy.lock").lstat()
    inode = {"path": str(LANES / "v12-heavy.lock"), "device": info.st_dev, "inode": info.st_ino}
    need(final["status"] == "WAVE30_FISCAL136_READBACK" and final["scope"] == PRIOR
         and final["formal_books"] == refs and formal["formal_index"] == refs[BOOKS["index"]]
         and final["formal_receipt"] == old.pin(accept_home / "FORMAL_ACCEPTANCE.json")
         and final["native_readback"] == old.pin(wave_home / "NATIVE_TERMINAL_READBACK.json")
         and final["native_wait"] == old.pin(wave_home / "WAIT.json")
         and final["same_inode_release"] == old.pin(wave_home / "SAME_INODE_RELEASE.json")
         and final["native_wait"] == release["native_parent_wait"] == native["parent_actual_wait"]
         and all(release[key] == value for key, value in inode.items())
         and release["acquired"] is release["closed"] is True and wait["native_exit"] == 0
         and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (136, 52692606, 0),
         "WAVE30_EXACT_FORMAL136_AND_ACTUAL_RELEASE_REQUIRED")
    post = take(final["post_wait"])
    need(post["scope"] == PRIOR and post["source"] == "ACTUAL_PARENT_WAIT" and post["exit"] == 0,
         "WAVE30_ORIGINAL_FORMAL_WRITER_NOT_CLOSED")
    index = take(refs[BOOKS["index"]])
    need(PRIOR in index["pairs"] and TASK not in index["pairs"], "FISCAL_OFFICIAL_TARGET_CHANGED")
    events = []
    with Path(refs[BOOKS["events"]]["path"]).open("rb") as stream:
        for line in stream:
            event = json.loads(line)
            if event.get("task_id") in {PRIOR, TASK} and event.get("event") == old.FISCAL_EVENT:
                events.append(event)
    need(events == [final["formal_event"]], "EXACT_FISCAL_PRIOR_EVENT_REQUIRED")

    cross_board = CROSS_HOME / "attempt-001"
    cross_ref = old.pin(CROSS_HOME / "controller_after_fiscal136_001/INDEPENDENT_TERMINAL_READBACK_V2.json")
    cross = take(cross_ref)
    cross_release = take(cross["same_inode_release"])
    cross_terminal = take(cross["terminal"])
    need(cross["status"] == "CROSS064_072_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and cross["wave30_fiscal_formal"] == final_ref and cross["wave30_fiscal_release"] == final["same_inode_release"]
         and cross["terminal"] == old.pin(cross_board / "NATIVE_TERMINAL_READBACK.json")
         and cross["same_inode_release"] == old.pin(cross_board / "SAME_INODE_RELEASE.json")
         and all(cross_release[key] == value for key, value in inode.items())
         and cross_release["acquired"] is cross_release["closed"] is True
         and (cross_terminal["keys"], cross_terminal["fixed_HELD_samples"], cross_terminal["formal_credit"]) == (15808, 15, 0),
         "EXPECTED_ACTUAL_CROSS064_PREDECESSOR_DRIFT")

    day_ref = old.pin(DAY_OWNER / "FAILED_ATTEMPT_RELEASE_READBACK.json")
    day = take(day_ref)
    day_wait = take(day["failed_parent"])
    day_acquired = take(day["acquired"])
    daily_exit = take(day["failed_daily_exit"])
    source_log = Path(day["daily_error"]["path"])
    need(day["status"] == "FAILED_PAIR_ORIGINAL_PARENT_TERMINAL_SAME_INODE_CUSTODY_RELEASED"
         and day["failed_parent"] == old.pin(DAY_OWNER / "WAIT.json")
         and day["acquired"] == old.pin(DAY_OWNER / "LOCK_ACQUIRED.json")
         and day["failed_daily_exit"] == old.pin(DAY_OWNER / "daily.exit.json")
         and day_wait["source"] == "ACTUAL_PARENT_WAIT" and day_wait["native_exit"] == day["failed_parent_exit"] == 1
         and day["lock"] == inode
         and {key: day_acquired[key] for key in ("device", "inode")} | {"path": day_acquired["lock"]} == inode
         and day_acquired["pid"] == day_wait["pid"] and daily_exit["native_exit"] == 1
         and day["formal_books_verified"] == refs and day["month_launched"] is False
         and day["production_business_completed"] is False and day["formal_credit"] == 0,
         "EXPECTED_DAY05_MONTH29_FAILED_PENDING_CUSTODY_DRIFT")
    need(source_log == DAY_HOME / "branches/other39-daily6.05.2024/native/producer_preflight.log"
         and old.pin(source_log) == day["daily_error"] and "pin_path_or_budget" in source_log.read_text(),
         "DAY05_EXACT_NATIVE_REFUSAL_NOT_FOUND")
    need(all(old.pin(Path(ref["path"])) == ref for ref in refs.values()), "FORMAL_BOOKS_MOVED")
    return {"original_wave30_formal": final_ref, "wave30_release": final["same_inode_release"],
            "original_wave30_post_wait": final["post_wait"], "cross064_independent_readback": cross_ref,
            "cross064_release": cross["same_inode_release"], "day05_month29_failure_release": day_ref,
            "day05_month29_status": day["status"], "day05_parent_exit": day_wait["native_exit"],
            "failed_day05_reason": "pin_path_or_budget", "failed_day05_log": day["daily_error"],
            "month29_launched": day["month_launched"],
            "formal_book_refs": refs, "no_successful_daily_monthly_handoff_asserted": True}


def verify_queue(old, checker, draft, result, accepted):
    queued = old.exact(draft["queue"]["queue_revision"])
    plans = [old.exact(queued[key]) for key in ("original_config", "config")]
    changed = queued["changed79"]
    orders = [[task["id"] for task in plan["tasks"] if task["id"] in changed] for plan in plans]
    order = orders[0]
    need(order == orders[1] and len(order) == len(set(order)) == 79
         and order[50:52] == [PRIOR, TASK] and result["queue_ordinal"] == 52
         and all(set(row.split(".")[1:]) <= accepted for row in order[:51])
         and next(row for row in order if set(row.split(".")[1:]).isdisjoint(accepted)) == TASK,
         "D111_FROZEN_ORDER_DOES_NOT_SELECT_TASK52")
    task, = (row for row in plans[1]["tasks"] if row["id"] == TASK)
    need(task["dependencies"] == [] and (task["resume_policy"], task["max_attempts"], task["timeout_seconds"]) ==
         ("fresh_only", 1, 7200) and changed[TASK]["new"] == result["scheduler"]["identity"],
         "D111_NEXT_OWNER_OR_DEPENDENCY_DRIFT")
    return task, {"ordinal": 52, "preceding_formally_accepted_queue_items": 51, "relevant_order_50_through_53": order[49:53],
                  "declared_D111_dependencies": task["dependencies"], "original_config": queued["original_config"],
                  "effective_config": queued["config"], "identity": changed[TASK],
                  "resume_policy": task["resume_policy"], "attempt_limit": 1, "timeout_seconds": 7200}


def original_months(old, checker, draft, observed, task):
    source = inspect.getsource(old.native_months)
    need(source.count("910116") == 2, "ORIGINAL_MONTH_METADATA_BINDING_SITE_CHANGED")
    env = vars(old) | {"PERIODS": MONTHS, "SCOPE": TASK}
    exec(compile(source.replace("910116", "951264"), str(BATCH / "preflight.py"), "exec"), env)
    return env["native_months"](checker, draft, observed, task)


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_ISOLATED_READ_ONLY_ENVIRONMENT")
    old = bind(BATCH / "preflight.py", "fe8347895bcb3b0ab625ab814669e88f4fdb047e4e54d8934a64726ea437d2f1",
               "_fiscal_wave31_original_wave30_metadata")
    draft_ref = old.pin(W29 / "ACTUAL_PREFLIGHT.json", old.W29_METADATA_SHA)
    draft = old.exact(draft_ref)
    old.metadata_guard({Path(ref["path"]) for ref in draft["A_metadata"]["frozen_members"]})
    checker, checker_ref = old.load(W29 / "controller_handoff_repair/check_next_fiscal_metadata.py",
                                    old.CHECKER_SHA, "_wave31_original_d111_task52_metadata")
    checker.check_bookmarks = bookmarks
    need(not (checker.W.JOURNAL / "active.json").exists(), "WAIT_SHARED_FORMAL_JOURNAL_TO_CLOSE")
    earlier_ref = old.pin(BATCH / "managed_candidate/controller_wave30_run_001/NEXT_D111_TASK52_METADATA_153310_736457.json",
                         "3e42669a2ff1ede35e6c749878d36f8effa201a4bc69fdef6f0c109b2b16049d")
    earlier = old.exact(earlier_ref)
    observed = checker.record(TASK)
    for field in ("queue_ordinal", "native", "same_prepared_members", "fixed_samples", "scheduler"):
        need(observed[field] == earlier[field], "ORIGINAL_PREVIOUS_TASK52_METADATA_DRIFT:" + field)
    refs = observed["formal_books_unchanged"]
    accepted = bookmarks(old.exact(refs[BOOKS["progress"]]))
    task, queue = verify_queue(old, checker, draft, observed, accepted)
    native = original_months(old, checker, draft, observed, task)
    for name, license_ref in draft["license_receipts"].items():
        need(old.pin(Path(license_ref["path"])) == license_ref, "APPROVED_LOCAL_LICENSE_EVIDENCE_DRIFT:" + name)
    predecessor = verify_predecessor(old, refs)
    need(not (checker.W.JOURNAL / "active.json").exists() and
         all(old.pin(Path(ref["path"])) == ref for ref in refs.values()), "SHARED_BOOKS_OR_JOURNAL_MOVED")
    print(json.dumps({
        "status": "NEXT_D111_ORDINAL_52_METADATA_VERIFIED_SHARED_PREDECESSORS_PENDING",
        "local_time": datetime.now(timezone.utc).astimezone().isoformat(), "scope": TASK,
        "original_plan_preflight_exit": 0, "original_checker": checker_ref,
        "previous_exact_task52_run": earlier_ref, "original_Wave29_manifest_and_licenses": draft_ref,
        "queue": queue, "native": native, "scheduler": observed["scheduler"], "expected_total_keys": observed["native"]["keys"],
        "existing_output_absent": observed["original_output_absent"], "existing_attempt_absent": observed["original_attempt_absent"],
        "licenses": draft["license_receipts"], "predecessors": predecessor,
        "waiting_for": "CURRENT_CONTROLLER_SELECTED_NATIVE_SUCCESSORS_AND_LIVE_RESERVATION_AFTER_DAILY05_MONTH29_REPAIR",
        "production_started": False, "production_lock_opened": False, "issued": False, "formal_written": False,
        "numeric_body_opens": observed["native"]["numeric_body_opens"], "strict_publication_PIT_verified": False,
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    try:
        code = main()
    except (AssertionError, OSError, ValueError, KeyError, TypeError) as issue:
        print(json.dumps({"status": "READ_ONLY_REFUSED_PRESERVE", "scope": TASK, "reason": str(issue),
                          "issued": False, "production_started": False, "production_lock_opened": False,
                          "formal_written": False}, ensure_ascii=False))
        code = 2
    raise SystemExit(code)
