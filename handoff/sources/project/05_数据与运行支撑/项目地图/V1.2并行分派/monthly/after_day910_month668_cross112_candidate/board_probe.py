"""Verify Day09 against the original BOARD path and input-model routines."""
import argparse
from hashlib import sha256
import importlib
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = next(path for path in HERE.parents if path.name == "量化研究")
BOARD = ROOT / "因子研究与量化选股"
PIPE = BOARD / "本地自动流水线_2026-12-03/other39_production"
OUTPUT = BOARD / "V1.2全量验收/daily6_after_cross112_09_2024/outputs/real_first"
OWNER = OUTPUT.parents[1]


def need(condition, msg):
    if not condition:
        raise ValueError(msg)


def audit(event, args):
    need(not event.startswith(("fcntl.", "socket.", "subprocess.")) and event not in {
        "os.mkdir", "os.unlink", "os.remove", "os.rename", "os.link", "os.symlink", "os.fork",
    }, "DAY09_BOARD_METADATA_ONLY")
    if event == "open" and not isinstance(args[0], int):
        p = Path(os.fsdecode(args[0]))
        need(p.suffix.lower() not in {".parquet", ".npz", ".npy", ".gz", ".zip", ".csv", ".lock", ".arrow", ".feather"}
             and not args[2] & (os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_RDWR | os.O_APPEND),
             "DAY09_BOARD_NO_PAYLOAD_OR_WRITE:" + p.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label", nargs="?", default="readback-001")
    label = parser.parse_args().label
    directory = HERE / label
    need(label.startswith("readback-") and directory.parent == HERE and directory.resolve() == directory,
         "EXACT_CANDIDATE_READBACK_ROOT_REQUIRED")
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_DAILY09_ISOLATED_REQUIRED")
    sys.addaudithook(audit)
    sys.path.insert(0, str(PIPE))
    support, run = (importlib.import_module(name) for name in ("support", "run"))
    for mod, name, digest in ((support, "support.py", "f2e8929b3ffee43671a79851eab12a6fe7bc89728660b71439d6fa44efc6e12a"),
                              (run, "run.py", "8b209ffbe833c487a648278c791c8a89d7ce2f51f639d378a04dd877db4ceeaa")):
        p = PIPE / name
        need(Path(mod.__file__) == p and sha256(p.read_bytes()).hexdigest() == digest, "ORIGINAL_PRODUCER_SOURCE_DRIFT")
    daily = json.loads((directory / "DAILY_PREFLIGHT.json").read_bytes())
    plan_ref = daily["original_version_plan"]
    carrier = support.document(plan_ref)
    model = run.check_input_model(carrier, {"mode": "prepared_real"})
    need(support.BOARD == BOARD and OWNER.parent == BOARD / "V1.2全量验收" and OWNER.resolve() == OWNER
         and not OWNER.exists() and not OWNER.is_symlink() and (model["bucket"], model["year"]) == (9, "2024")
         and (len(model["parts"]), model["exact_candidate_frame_count"], model["logical_encoded_bytes"]) == (12, 1349, 81242646)
         and model["qual_npz"]["bytes"] == model["mask_encoded_cap"] == 24145827
         and model["projected_raw_archive_bytes"] == 0, "EXACT_DAY09_BOARD_OWNER_AND_ORIGINAL_INPUT_BUDGET_REQUIRED")
    previous = HERE.parent / "next_after_day908_month666_candidate/readback-moderator-fiscal138-001/CONTROLLER_ORIGINAL_DAILY06_BOARD_MODEL.json"
    old = json.loads(previous.read_bytes())
    good = support.document(old["prior_good_request"])
    need(Path(good["output"]).is_relative_to(BOARD), "NO_ORIGINAL_SUCCESSFUL_REQUEST_IN_BOARD")
    for bad in (old["prior_bad_request"], old["prior_good_request"] | {"bytes": (8 << 20) + 1}):
        try:
            support.document(bad)
        except ValueError as issue:
            need(issue.args == (("pin_path_or_budget", Path(bad["path"])),), "WRONG_ORIGINAL_PRODUCER_REJECTION")
        else:
            raise ValueError("OUTSIDE_BOARD_OR_OVER_BUDGET_REQUEST_PASSED")
    return {"status": "ORIGINAL_DAILY09_BOARD_AND_METADATA_INPUT_MODEL_PASSED", "scope": daily["scope"],
            "plan": plan_ref, "proposed_production_owner": str(OWNER), "proposed_output": str(OUTPUT),
            "original_BOARD": str(BOARD), "owner_absent": True, "approved_parts": model["parts"],
            "qualification_roster": model["qual_npz"], "public_calendar": model["calendar"],
            "frames": model["exact_candidate_frame_count"], "declared_input_bytes": model["logical_encoded_bytes"],
            "input_cap": model["caps"]["logical_input_bytes"], "mask_cap": model["mask_encoded_cap"],
            "existing_board_request_read": old["prior_good_request"], "original_path_and_budget_rejections": 2,
            "actual_day09_request_issued": False, "quote_payload_opened": False, "production_lock_opened": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
