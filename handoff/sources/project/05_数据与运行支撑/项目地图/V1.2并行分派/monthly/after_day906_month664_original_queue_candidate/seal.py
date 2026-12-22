"""Seal successful plan-only receipts and observe the actual predecessor."""
from pathlib import Path
from hashlib import sha256
from datetime import datetime
from zoneinfo import ZoneInfo
from subprocess import run
import json

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]


def read(path):
    return json.loads(Path(path).read_bytes())


def pin(path):
    path = Path(path).resolve()
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def main():
    scan, day, month = (read(HERE / name) for name in ("QUEUE_SCAN.json", "DAILY_PREFLIGHT.json", "MONTH_PREFLIGHT.json"))
    assert all((HERE / name).read_text().strip() == "0" for name in ("rescan.exit", "daily.exit", "monthly.exit"))
    assert all(pin(ref["path"]) == ref for ref in scan["formal_three_books"].values())
    assert scan["formal_three_books"] == read(HERE / "readback-002/QUEUE_SCAN.json")["formal_three_books"]
    assert day["queue"] == month["queue"] == pin(HERE / "QUEUE_SCAN.json")
    assert day["scope"] == scan["daily"]["first_unposted"] == "other39-daily6.04.2024"
    assert month["scope"] == scan["monthly"]["unowned_in_frozen_order"][0] == "month61.43.2018"
    assert day["frozen"]["quote_payload_decoded"] is month["payload_rows_decoded"] is month["raw_quotes_opened"] is False
    assert month["admission"]["body_open_count"] == month["admission"]["body_bytes"] == 0
    assert not scan["monthly"]["retained"]["read_only_adoption_candidates"]
    assert all(doc["production_lock_opened"] is doc["production_started"] is False and doc["three_books_unchanged"] is True
               for doc in (day, month))
    fiscal = LANES / "fiscal/wave29_next_frozen_candidate"
    fiscal_live = fiscal / "controller_handoff_repair/PRODUCTION_LIVE_READBACK.json"
    fiscal_attempt = fiscal / "managed_candidate/attempt-001/controller_launch"
    fiscal_required = [fiscal_attempt / name for name in ("WAIT.json", "SAME_INODE_RELEASE.json", "NATIVE_TERMINAL_READBACK.json")]
    fiscal_required += [fiscal / "adoption_candidate" / name for name in ("FORMAL_POST.json", "FINAL_READBACK.json")]
    pids = list(map(str, read(fiscal_live)["lock_openers"]))
    ps = run(["/bin/ps", "-p", ",".join(pids), "-o", "pid=,ppid=,state="], capture_output=True, check=False, text=True)
    progress = read(next(ref["path"] for name, ref in scan["formal_three_books"].items() if "阶段进度" in name))
    axis = progress["FISCAL162_formal_axis_current"]
    baseline = [len(axis["accepted_periods"]), axis["accepted_keys"]]
    assert baseline == [132, 50920974] and {"202101", "202102"}.isdisjoint(axis["accepted_periods"])
    cross = LANES / "cross26/wave20_2017_00_048_056_readonly_candidate/ACTUAL_PREFLIGHT.json"
    cross_plan = read(cross)
    assert cross_plan["status"] == "FROZEN_CROSS048_056_PREFLIGHT_PASSED_ONLY"
    result = {
        "status": "PASS_NATIVE_QUEUE_AND_METADATA_WAIT_PRODUCTION_PREDECESSORS",
        "observed_at": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "formal_before": {"daily": [906, 54092922], "monthly": [664, 19121914], "fiscal": baseline},
        "formal_three_books": scan["formal_three_books"],
        "last_pair_final": pin(HERE.parent / "daily_month_next_after_cross032_040_candidate/adoption_candidate/FINAL_READBACK.json"),
        "queue": pin(HERE / "QUEUE_SCAN.json"),
        "repeat_queue": pin(HERE / "readback-002/QUEUE_SCAN.json"),
        "daily": {"scope": day["scope"], "ordinal": scan["daily"]["original_first_ordinal"],
                  "keys": day["frozen"]["keys"], "samples": day["frozen"]["samples"],
                  "prepared_frame_count": day["frozen"]["frame_count"], "planned_input_bytes": day["frozen"]["planned_input_bytes"],
                  "allowed_control_opens": day["frozen"]["observed_approved_payload_opens"],
                  "native_receipt": pin(HERE / "DAILY_PREFLIGHT.json"),
                  "frozen_plan": day["original_version_plan"], "frozen_B_samples": day["sample_plan"]},
        "monthly": {"scope": month["scope"], "keys": month["frozen_B"]["full_keys"], "samples": month["frozen_B"]["sample_keys"],
                    "frozen_B": month["frozen_B"], "licensed_encoded_bytes": month["admission"]["licensed_encoded_bytes"],
                    "year_counts": read(month["control"]["path"])["year_counts"],
                    "native_registry_node": month["owner_evidence"]["native_registry_node"],
                    "native_receipt": pin(HERE / "MONTH_PREFLIGHT.json"),
                    "private_lease_observed_holders": month["original_month_private_lease_holders"],
                    "retained_summary": scan["monthly"]["retained"]["status_counts"], "independently_adoptable_retained": 0},
        "expected_if_accepted": {"daily": [907, 54154740], "monthly": [665, 19146924],
                                 "delta_keys": 86828, "independent_samples": 1536},
        "fiscal_predecessor": {"live_ref": pin(fiscal_live), "pids_at_launch": pids,
                               "observed_process_states": ps.stdout.splitlines(), "expected_final": [134, 51782490],
                               "native_samples": 5832,
                               "terminal_and_formal_observed": {str(path): path.is_file() for path in fiscal_required}},
        "cross_if_required_by_controller_order": {"preflight": pin(cross), "scope": "cross26.00.2017.segment.048_056",
                                                   "actual_terminal_proven_here": False, "planned": cross_plan["next"],
                                                   "requires_actual_parent_wait_ab_and_same_inode": True},
        "formal_keys_added": 0, "original_price_or_prepared_payloads_opened": 0,
        "production_lock_opened": False, "production_started": False,
    }
    for axis_name, branch in (("daily", day["frozen"]), ("monthly", month["frozen_B"])):
        row = result["formal_before"][axis_name]
        next_row = result["expected_if_accepted"][axis_name]
        added = branch.get("keys", branch.get("full_keys"))
        assert next_row == [row[0] + 1, row[1] + added]
    path = HERE / "HANDOFF.json"
    with path.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert read(path) == result
    print(pin(path))


if __name__ == "__main__":
    main()
