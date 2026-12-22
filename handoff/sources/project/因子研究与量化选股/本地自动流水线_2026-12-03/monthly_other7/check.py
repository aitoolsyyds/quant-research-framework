"""Independent synthetic checker. The expected output is a literal, not a producer call."""
from argparse import ArgumentParser
from pathlib import Path
import os
import re
import sqlite3

from common import FAMILY, HERE, MIB, STAGE, VERSION, doc, publish, require


def native_proof(produced, target_pin):
    receipt = Path(os.environ["PIPELINE_RECEIPT"])
    attempt_dir = receipt.parent
    state = attempt_dir.parents[2]
    task, identity = os.environ["PIPELINE_TASK_ID"], os.environ["PIPELINE_TASK_IDENTITY"]
    require(attempt_dir.parent == state / "attempts" / task
            and re.fullmatch(r"check-[0-9]{3,}", attempt_dir.name), "CHECK_ATTEMPT_DIRECTORY")
    with sqlite3.connect((state / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True) as db:
        row = db.execute("SELECT identity,state,phase,mode,calculated,compute_attempts,check_attempts "
                         "FROM tasks WHERE id=?", (task,)).fetchone()
    require(row is not None and row[:5] == (identity, "checking", "check", "fresh", 1)
            and row[5] > 0 and row[6] == int(attempt_dir.name.split("-")[-1]), "SETTLED_NATIVE_COMPUTE_REQUIRED")
    pin, terminal = doc(attempt_dir.parent / f"compute-{row[5]:03d}" / "exit.json")
    require(terminal["phase"] == "compute" and terminal["mode"] == "fresh"
            and type(terminal["native_exit"]) is int and terminal["native_exit"] == 0 and terminal["reason"] is None
            and terminal["pid"] == terminal["adapter_pid"] == produced["pid"]
            and produced["task_id"] == task and produced["task_identity"] == identity, "NATIVE_ADAPTER_PID_OR_TASK_MISMATCH")
    require(produced["input"] == target_pin, "CALCULATED_INPUT_PIN_DIFF")
    return pin, receipt, task, identity


def verify(actual, expected):
    require(actual["origin"] == "ARTIFICIAL" and actual["period_id"] == expected["period"]
            and actual["version"] == VERSION and actual["strict_historical_known_at_proven"] is False,
            "EXACT_ARTIFICIAL_SCOPE")
    rows = actual["rows"]
    require(len(rows) == len(expected["rows"]) > 0, "FULL_KEY_COVERAGE")
    mode = expected["mode"]
    expected_nodes = {
        "MomRev_Q5_short": (31,36,"price_index"),
        "MomRev_Q5_long": (0,24,"price_index"),
        "MomVol_Q10_short": (31,36,"price_index"),
        "MomVol_Q3_meanvol6_min5": (32,37,"monthly_volume"),
    }
    require(set(actual["nodes"]) == set(expected_nodes), "EXACT_FOUR_RANK_NODES")
    for label, (a,b,field) in expected_nodes.items():
        node = actual["nodes"][label]
        require(node["expected"] == node["supplied"] == expected["ref_count"]
                and node["reference_locator"] == expected["reference"], "REFERENCE_COHORT_SCOPE")
        ranges = node["dependency_trace"]["leaf_ranges"]
        if mode == "late_reference":
            require(node["ranked"] == 0 and not ranges and node["used_clock"] is None, "LATE_POOL_USED")
        else:
            native_ranges = [[f"ARTIFICIAL:{i:02d}", [[a,b]]] for i in range(1,11)]
            require(ranges == {field:native_ranges}, "FULL_REFERENCE_LEAF_RANGES")
            require(node["ranked"] == (0 if mode == "missing_volume" and field == "monthly_volume" else 10)
                    and node["used_clock"] == expected["eligibility"], "NODE_COVERAGE_CLOCK")
    totals = {}
    for got, want in zip(rows, expected["rows"]):
        for key, value in [("source_id",want["source"]), ("security_id",want["native"]), ("period_id", expected["period"]),
                           ("status",want["status"]), ("source_version","9f053398c4995651d822e90d81526d0644c6f3e5"),
                           ("latest_input_available_at",expected["eligibility"]),
                           ("signal_model_at",expected["eligibility"]), ("actual_available_at",None),
                           ("actual_published_at",None), ("parameters",{}), ("raw_kind","float64")]:
            require(got[key] == value, "ROW_DIFF:"+key)
        if want["raw"] is None:
            require(got["raw"] is None and bool(got["reasons"]), "NULL_OR_HELD_WITH_REASON")
        else:
            require(type(got["raw"]) is float and got["raw"].hex() == want["raw"].hex()
                    and not got["reasons"], "RAW_FLOAT64_EXACT")
        rev = want["source"].endswith("MomRev")
        links = got["dependency_trace"]
        require(got["unit"] == ("BINARY_INDICATOR" if rev else "ORDINAL_DECILE")
                and links["parent_node_ids"] == sorted(k for k in expected_nodes if k.startswith("MomRev" if rev else "MomVol"))
                and not links["leaf_ranges"] and len(links["count_locators"]) == (0 if rev else 1),
                "ROW_TRACE_OR_UNIT")
        totals[got["status"]] = totals.get(got["status"],0)+1
    require(actual["state_counts"] == totals, "EXACT_STATE_COUNTS")
    return len(rows)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("expected")
    parser.add_argument("input")
    parser.add_argument("output")
    args = parser.parse_args()
    input_ref, _ = doc(args.input, 8*MIB)
    expected_ref, expected = doc(args.expected)
    output_ref, actual = doc(args.output, 8*MIB)
    native, receipt, task, identity = native_proof(actual["invocation"], input_ref)
    count = verify(actual, expected)
    obs = {"counts": {k:{"mode":mode,"checked":count,"expected":count,"differences":0} for k,mode in
                      [("structure","full"),("numeric","prespecified_sample")]},
           "versions": {"execution":VERSION,"checker":"MONTHLY_MOM2_LITERAL_TRACE_V1"},
           "pins": [input_ref,expected_ref,output_ref,native]}
    publish(receipt, {
        "schema_version":1,"task_id":task,"task_identity":identity,"status":"passed","complete":True,
        "scope":{"stage":STAGE,"family":FAMILY,"efficacy_authorized":False,"kind":"artificial_fixture"},
        "observed":obs,"comparison":{"mode":"exact","passed":True},
        "limitations":["Independent literal multi-security artificial fixture; no historical result acceptance."],
        "artifacts":[output_ref],
    })
    print(f"{task}: {count} exact fixture keys, producer PID {actual['invocation']['pid']}")


if __name__ == "__main__":
    main()
