"""Verify the adjacent frozen PRICE265 pair, then stage only this private owner."""
from hashlib import sha256

from borrow import PRIOR, rebind


rebind("prepare.py", globals())
native_metadata = frozen_metadata
PAIR = (196483, 196547)
COMPLETE = (195587, 195971, 196163, 196419)
OLD_STAGE = PRIOR / "stage_gate_candidate"
PARTITION = OLD_STAGE / "RETAINED_PARTITION_15.json"
PARTITION_SHA = "a785fc051e6f0503d538681bc690f8b7bf3391767d0473b8df3cea90842fec5f"
OLD_SUPPLEMENT = OLD_STAGE / "after_fiscal_candidate/SUPPLEMENT_RESULT.json"
OLD_SUPPLEMENT_SHA = "c0410076a6ec81dba061a43b1ddc34e8fceb303df7a3bbb880eeacce6bc8c949"
WAVE19_SUPPLEMENT = WAVE19 / "SUPPLEMENT_RESULT.json"


def need(value, label):
    if not value:
        raise ValueError(label)


def evidence(path, digest=None):
    ref = P.pin(path)
    need(path.resolve() == path and (digest is None or ref["sha256"] == digest), "FROZEN_EVIDENCE_DRIFT:" + path.name)
    return ref, P.read(path)


def completed_receipts(summary_path, natives, digest=None):
    ref, value = evidence(summary_path, digest)
    board = summary_path.parent
    wait_ref, wait = evidence(board / "NATIVE_WAIT.json")
    need(value["status"] == "PASS_BOTH_SUPPLEMENTS" and value["formal_credit_delta"] == 0
         and value["native_wait"] == wait_ref and wait["source"] == "ACTUAL_PARENT_WAIT"
         and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and [row["native"] for row in value["checks"]] == list(natives),
         "PRIOR_EXACT_SUCCESSFUL_NATIVE_PAIR_REQUIRED")
    for check in value["checks"]:
        path = Path(check["summary"]["path"])
        proof_ref, proof = evidence(path)
        need(proof_ref == check["summary"] and type(check["exit"]) is int and check["exit"] == 0
             and proof["native"] == check["native"] and proof["status"] == "PASS_INDEPENDENT_SUPPLEMENT"
             and proof["target_comparisons"] == 5292 and not proof["failures"] and proof["formal_credit_delta"] == 0,
             "PRIOR_PRICE265_SUPPLEMENT_FAILED_OR_CHANGED")
    return [wait_ref, ref]


def frozen_metadata():
    item, context, previous = native_metadata()
    partition_ref, partition = evidence(PARTITION, PARTITION_SHA)
    targets, wanted = context[2]["targets"], context[5]
    known = {row["native"] for row in partition["verified_candidate_owners"]}
    missing = [native for native in sorted(map(int, targets)) if native not in known]
    need(launch.CANDIDATES == PAIR and partition["scope_id"] == P.SCOPE_ID and len(targets) == 38
         and len(known) == 15 and len(missing) == 23 and missing == partition["missing_natives"]
         and partition["candidate_frozen_samples"] == 56 and not partition["missing_frozen_samples"]
         and tuple(missing[:4]) == COMPLETE and tuple(missing[4:6]) == PAIR,
         "EXACT_NEXT_ADJACENT_FROZEN_196483_196547")
    previous_terminal = completed_receipts(WAVE19_SUPPLEMENT, COMPLETE[:2])
    prior_terminal = completed_receipts(OLD_SUPPLEMENT, COMPLETE[2:], OLD_SUPPLEMENT_SHA)
    for reference in (context[1]["native_index"], context[7]["launch"], context[7]["exit"]):
        check_pin(reference)
    per_lane = []
    for native in PAIR:
        days = targets[str(native)]
        need(days[0] == "2010-01-04" and days[-1] == "2010-12-31"
             and launch.E.digest(days) == "62c47e0b6144e5c747fc9f1fd149e812924e375cf4890fa632e56902074742a5"
             and not any(row["key"][1] == f"SHARADAR:{native}" for row in wanted),
             "NEXT_LANE_DATE_OR_ORIGINAL_SAMPLE_DRIFT")
        per_lane.append({"native": native, "first": days[0], "last": days[-1], "days": len(days),
                         "keys": len(days) * 316, "blocks": len(days) // 4, "original_samples": 0,
                         "planned_supplement": len(days) * 21, "threads": 2, "rss_cap_bytes": 1 << 30})
    return item, context, previous | {
        "partition_snapshot": partition_ref,
        "already_complete": len(known) + len(COMPLETE),
        "keys_before_pair": partition["candidate_keys"] + len(COMPLETE) * 79632,
        "frozen_bucket_samples_already_covered": len({tuple(row["key"]) for row in wanted}),
        "prior_waves": [previous_terminal, prior_terminal], "candidates": per_lane,
    }


def preview():
    _, _, metadata = frozen_metadata()
    screen = original.owner_inventory()
    return metadata | {"unique_owner_scan": screen, "ordinary_current_scope": launch.ledger(),
                       "stage_writes": 0, "formula_calls": 0}
