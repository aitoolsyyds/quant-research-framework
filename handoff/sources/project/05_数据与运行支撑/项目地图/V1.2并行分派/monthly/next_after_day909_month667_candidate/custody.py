"""Verify the next pair's actual Fiscal140 and Cross096 predecessors without a lease."""
import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from preflight import FINAL, LANES, P, load, selected

CROSS = LANES / "cross26/wave23_2017_00_096_104_readonly_candidate/managed_candidate"
ATTEMPT = CROSS / "attempt-001"
GATE_SHA = "7253b3789e8c2ca81b158d6ac94b7ba337d05b4c799b3dbfa72af076f69d4ba4"
READER_SHA = "7aff1319b0959289d3c55d4f4919bdc8c69a9718ca989bec0dc2d55af7974210"
PROOFS = {
    "QUEUE_SCAN.json": "f47daa949b76e41fea2b7254c346a4135754662a6efe07d409491ce301127cfc",
    "DAILY_PREFLIGHT.json": "3382922d088e5be933d09c4477289767a733081eff3c927fea2ffe71957c1745",
    "MONTH_PREFLIGHT.json": "e15d56eb45bf455fb9ffd510b068a3b931b07a39e8b85d53a65d36f4945de256",
}


def fiscal_receipts(gate, books):
    inode = gate.O.same_inode()
    frozen = gate.original_manifest()
    retained = gate.retained_six(inode, frozen)
    current = gate.fiscal_running(inode, retained["sixth_segment"])
    missing = {name: str(path) for name, path in (
        ("formal140", gate.FISCAL_FINAL), ("native_wait", gate.FISCAL_BOARD / "WAIT.json"),
        ("native_terminal", gate.FISCAL_BOARD / "NATIVE_TERMINAL_READBACK.json"),
        ("released", gate.FISCAL_BOARD / "SAME_INODE_RELEASE.json"),
    ) if not path.is_file()}
    if (gate.FISCAL_BOARD / "WAIT.json").is_file():
        wait = gate.exact(gate.pin(gate.FISCAL_BOARD / "WAIT.json"))
        gate.O.parent(wait)
        gate.need(wait["launch"] == current["original_parent"] and wait["pid"] == current["parent_pid"],
                  "WAVE32_WRONG_ACTUAL_PARENT_WAIT")
    if missing:
        return None, inode, current | {"missing_required_receipts": missing}, frozen
    accepted = gate.fiscal_final_custody(current, inode, books)
    return accepted, inode, current, frozen


def cross_receipts(gate, fiscal, inode, independent, digest):
    wait_path = ATTEMPT / "WAIT.json"
    if wait_path.is_file():
        wait = gate.exact(gate.pin(wait_path))
        gate.need(wait["source"] == "ACTUAL_PARENT_WAIT" and gate.zero(wait["native_exit"])
                  and wait["scope"] == gate.SCOPE and wait["segment"] == gate.SEGMENT,
                  "CROSS096_ACTUAL_FAILURE_OR_FOREIGN_PARENT_PRESERVE")
    paths = {label: ATTEMPT / name for label, name in
             (("parent", "WAIT.json"), ("terminal", "NATIVE_TERMINAL_READBACK.json"), ("release", "SAME_INODE_RELEASE.json"))}
    missing = {label: str(path) for label, path in paths.items() if not path.is_file()}
    if missing:
        return {"missing": missing}, 75
    refs = {name: gate.pin(path) for name, path in paths.items()}
    term = gate.exact(refs["terminal"])
    wait = gate.exact(refs["parent"])
    release = gate.exact(refs["release"])
    launch = gate.at_path(wait["launch"], ATTEMPT / "LAUNCH.json")
    result = gate.at_path(term["result"], ATTEMPT / "RESULT.json")
    acquired = gate.at_path(result["acquisition"], ATTEMPT / "LOCK_ACQUIRED.json")
    slot = gate.at_path(launch["slot"], CROSS / "SLOT-attempt-001.json")
    phases = term["native_phases"]
    gate.need(term["status"] == "ACTUAL_CROSS26_2017_00_096_104_PARENT_AND_AB_SAME_INODE_CLOSED"
              and all(row["scope"] == gate.SCOPE and row["segment"] == gate.SEGMENT
                      for row in (term, wait, launch, release, slot, result))
              and term["native_wait"] == release["parent_wait"] == refs["parent"]
              and term["result"] == release["result"] and term["same_inode_release"] == refs["release"]
              and (term["keys"], term["fixed_HELD_samples"], term["formal_credit"], term["full_bucket_year"]) ==
              (15392, 18, 0, False) and gate.O.closure(release, inode)
              and wait["pid"] == launch["pid"] == acquired["pid"] and gate.zero(wait["native_exit"])
              and launch["source"] == "ACTUAL_CHILD_LAUNCH" and slot["shared_lock"] == inode
              and acquired["latest_real_predecessor_release"] == fiscal["same_inode_release"]
              and slot["predecessors"]["refs"]["fiscal140"]["formal"] == fiscal["formal"],
              "EXACT_CROSS096_PARENT_SLOT_AND_FISCAL140_RELEASE_REQUIRED")
    gate.O.parent(wait)
    gate.O.timestamps(fiscal["formal_at"], launch["at"], acquired["at"], wait["at"], release["acquired_at"], release["closed_at"])
    for phase in ("compute", "check"):
        started, stopped = [gate.exact(phases[f"{phase}_{part}"]) for part in ("launch", "exit")]
        gate.need(started["pid"] == stopped["pid"] and gate.zero(stopped["native_exit"]),
                  "CROSS096_ACTUAL_PHASE_NOT_CLOSED:" + phase)
    gate.exact(phases["original_partial_check"])
    reader = gate.sealed(CROSS / "terminal_readback.py", READER_SHA)
    bound = {"reader": reader, "native_terminal": refs["terminal"], "native_wait": refs["parent"],
             "same_inode_release": refs["release"], "actual_AB": phases, "closed_at": release["closed_at"]}
    if independent is None:
        return bound, 75
    gate.need(independent.is_absolute() and independent.resolve() == independent and independent.is_relative_to(CROSS)
              and not independent.is_relative_to(ATTEMPT) and independent.suffix == ".json",
              "EXACT_CONTROLLER_INDEPENDENT096_RECEIPT_PATH_REQUIRED")
    independent_ref = gate.sealed(independent, digest)
    review = gate.exact(independent_ref)
    gate.need(review["status"] == "CROSS096_104_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
              and (review["structure_keys"], review["fixed_HELD_samples"], review["formal_bucket_credit"]) == (15392, 18, 0)
              and review["production_lock_opened"] is False and review["terminal"] == refs["terminal"]
              and review["same_inode_release"] == refs["release"] and review["actual_original_AB"] == phases
              and review["wave32_fiscal_formal"] == fiscal["formal"] and review["wave32_fiscal_release"] == fiscal["same_inode_release"],
              "EXACT_CROSS096_INDEPENDENT_READBACK_AND_FISCAL140_REQUIRED")
    return bound | {"independent_readback": independent_ref}, 0


def run(gate_sha, independent, digest):
    gate = load(CROSS / "gate.py", gate_sha, "_verified_original_cross096_custody")
    sys.addaudithook(gate.fence)
    folder = HERE / "readback-001"
    proof = {name: gate.sealed(folder / name, sha) for name, sha in PROOFS.items()}
    q, d, m = [gate.exact(item) for item in proof.values()]
    day, month = selected(q, gate.need)
    gate.need((day, month) == (d["scope"], m["scope"]) and d["queue"] == m["queue"] == proof["QUEUE_SCAN.json"]
              and (d["frozen"]["keys"], d["frozen"]["samples"]) == (61110, 72)
              and (m["frozen_B"]["full_keys"], m["frozen_B"]["sample_keys"]) == (24034, 1464)
              and d["three_books_unchanged"] is m["three_books_unchanged"] is True,
              "EXACT_DAILY07_MONTH33_2019_READ_ONLY_PROOFS_REQUIRED")
    joint = gate.exact(gate.pin(FINAL))
    books = {name: gate.pin(Path(p["path"])) for name, p in joint["formal_books"].items()}
    fiscal, inode, current, frozen = fiscal_receipts(gate, books)
    report = {"pair": [day, month], "actual_live_books": books, "scope_proofs": proof,
              "production_inode_metadata": inode, "original_joint": gate.pin(FINAL),
              "selected_wave32_parent": {key: current[key] for key in ("parent_pid", "original_parent", "bucket_metadata")},
              "original_cross096_plan": frozen["exact_segment"], "production_started": False,
              "production_lock_opened": False, "issued": False, "formal_write": False}
    if fiscal is None:
        if books != joint["formal_books"]:
            return report | {"status": "WAIT_WAVE32_EXACT_FORMAL_PUBLICATION_READBACK"}, 75
        return report | {"status": "WAIT_ACTUAL_WAVE32_FORMAL140_AND_SAME_INODE_RELEASE",
                         "missing": current["missing_required_receipts"]}, 75
    cross, code = cross_receipts(gate, fiscal, inode, independent, digest)
    report.update(fiscal140=fiscal, cross096=cross)
    status = ("ACTUAL_140_CROSS096_READY_FOR_ORIGINAL_COORDINATOR" if code == 0 else
              "WAIT_ACTUAL_CROSS096_104_PARENT_A_B_AND_SAME_INODE_RELEASE" if "missing" in cross else
              "WAIT_ACTUAL_CONTROLLER_INDEPENDENT_CROSS096_READBACK")
    return report | {"status": status}, code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gate-sha", default=GATE_SHA)
    parser.add_argument("--cross-readback", type=Path)
    parser.add_argument("--cross-readback-sha")
    args = parser.parse_args()
    if not sys.flags.isolated or not sys.flags.dont_write_bytecode or not __debug__:
        parser.error("use isolated read-only launcher")
    if (args.cross_readback is None) != (args.cross_readback_sha is None):
        parser.error("provide both actual independent Cross path and SHA")
    try:
        value, rc = run(args.gate_sha, args.cross_readback, args.cross_readback_sha)
    except (ValueError, KeyError, OSError, AssertionError, TypeError) as error:
        value, rc = {"status": "REFUSED_READ_ONLY_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(value, ensure_ascii=False, indent=2))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
