"""Exercise book, source-role and path boundaries without any production input."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as M
import rebinding as R


def expect(callback, reason):
    try:
        callback()
    except (OSError, ValueError) as issue:
        R.need(str(issue) == reason, "UNEXPECTED_BOUNDARY:" + str(issue))
        return reason
    raise ValueError("INVALID_INPUT_PASSED:" + reason)


def encoded(data):
    return (json.dumps(data, ensure_ascii=False, sort_keys=True) + "\n").encode()


def book_fixture(before, index_path):
    event = {"event": "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1", "task_id": R.SCOPE, "periods": R.PERIODS,
             "added_keys": 980262, "prespecified_numeric_cases": 5832, "accepted_keys": 54624132,
             "at": "2026-12-09T07:45:00+00:00", "standalone_recovery": {"fixture_only": True}}
    i, p = json.loads(before[R.INDEX]), json.loads(before[R.PROGRESS])
    i["updated_at"] = p["at"] = event["at"]
    i["pairs"][R.SCOPE] = {"recovery": event["standalone_recovery"], "structure_keys": 980262,
                           "prespecified_numeric_cases": 5832}
    axis = p[R.AXIS]
    axis.update(accepted_keys=54624132, accepted_periods=axis["accepted_periods"] + R.PERIODS,
                percent=100 * 54624132 / axis["planned_keys"], scope=axis["scope"].replace("138 complete months", "140 complete months"),
                latest_receipt=str(index_path))
    raw = {R.INDEX: encoded(i), R.PROGRESS: encoded(p), R.EVENTS: before[R.EVENTS] + encoded(event)}
    return raw, event


def main():
    sys.addaudithook(M.audit)
    entry, _ = M.load_old().original()
    joint, base, _, _ = R.accepted_joint()
    before_a = entry.read(entry.C.HERE.parent / "bucket00_2014_expected_candidate/CONTROLLER_LOCAL_D74_ROLE_AUTHORITY_003.json")
    old_source = before_a["actual_user_goal_evidence"]
    last_old = max(old_source["pins"], key=lambda row: row["line"])
    reasons = {
        "old_actual_B_human_source": expect(lambda: entry.verify_user_source({"path": old_source["path"],
                         "line": last_old["line"], "sha256": last_old.get("sha256", "unused")}),
                         "CURRENT_USER_SOURCE_MUST_BE_LATER_IN_EXACT_ORIGINAL_CHAT"),
        "other_transcript": expect(lambda: entry.verify_user_source({"path": str(HERE / "foreign-transcript.jsonl"),
                         "line": last_old["line"] + 1, "sha256": "fixture"}),
                         "CURRENT_USER_SOURCE_MUST_BE_LATER_IN_EXACT_ORIGINAL_CHAT"),
        "no_A_role_file": expect(lambda: entry.grant(entry.C.expectation(), live=True),
                                 "WAIT_EXACT_SEPARATE_ORIGINAL_A_D74_ROLE_APPROVAL"),
    }
    for name in ("virtual-test.parquet", "virtual-test.lock"):
        path = HERE / name
        R.need(not path.exists(), "PRIVATE_SENTINEL_MUST_NOT_EXIST")
        reasons[name] = expect(lambda: path.open("rb"), "C140_METADATA_ONLY_NO_PAYLOAD_OR_WRITE:" + name)
    idx = Path(joint["joint"]["formal_books"][R.INDEX]["path"])
    raw, event = book_fixture(base, idx)
    R.check_books(base, raw, event, idx)
    reasons["surplus_event"] = expect(lambda: R.check_books(base, raw | {R.EVENTS: raw[R.EVENTS] + b"{}\n"}, event, idx),
                                      "ONLY_EXACT_WAVE32_FISCAL_EVENT_APPEND_ALLOWED")
    flags = json.loads(raw[R.PROGRESS])
    flags[R.DAILY]["accepted_bucket_years"] += 1
    reasons["day_axis_drift"] = expect(lambda: R.check_books(base, raw | {R.PROGRESS: encoded(flags)}, event, idx),
                                       "UNRELATED_909_667_OR_OTHER_PROGRESS_AXIS_DRIFT")
    changed_index = json.loads(raw[R.INDEX])
    first = next(key for key in changed_index["pairs"] if key != R.SCOPE)
    changed_index["pairs"].pop(first)
    reasons["old_fiscal_index_rewrite"] = expect(lambda: R.check_books(base, raw | {R.INDEX: encoded(changed_index)}, event, idx),
                                                  "ONLY_EXACT_WAVE32_FISCAL_INDEX_ENTRY_ALLOWED")
    current = datetime.now(timezone.utc)
    fiscal = {"formal": {"private": 1}, "same_inode_release": {"private": 2}, "books": {}, "formal_at": current.isoformat(),
              "released_at": (current - timedelta(seconds=1)).isoformat()}
    idle = {"issuer_chat": entry.C.ISSUER, "scope": entry.C.SCOPE, "case": "EXCLUSIVE_TECH_123136_2014_IDLE_WINDOW",
            "fiscal140": fiscal["formal"], "joint909_667": {"private": 3}, "cross080": {"private": 4},
            "latest_release": {"private": "wrong"}, "formal_books": {},
            "day_month_priority": ["other39-daily6.06.2024", "month61.31.2019"],
            "day_month_disposition": "NO_PRIORITY_DAY_MONTH_SLOT_DUE_BEFORE_TECH_A_B_RELEASE",
            "reserve_until_original_release": True, "observed_at": current.isoformat(), "not_before": current.isoformat(),
            "launch_by": (current + timedelta(minutes=1)).isoformat()}
    reasons["wrong_idle_release"] = expect(lambda: M.idle_window(entry, idle, fiscal, {"formal": {"private": 3}},
                              {"independent_readback": {"private": 4}}), "COORDINATOR_IDLE_WINDOW_NOT_BOUND_TO_ACTUAL_140_AND_JOINT")
    print(json.dumps({"status": "ACTUAL_PRIVATE_ROLE_AND_METADATA_BOUNDARIES_PASSED", "rejections": reasons,
                      "synthetic_exact_book_append": "PASSED", "actual_140_proven": False,
                      "prepared_bodies_read": False, "production_lock_opened": False, "formal_credit": 0},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    R.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_C140_ISOLATED_PRIVATE_TEST")
    main()
