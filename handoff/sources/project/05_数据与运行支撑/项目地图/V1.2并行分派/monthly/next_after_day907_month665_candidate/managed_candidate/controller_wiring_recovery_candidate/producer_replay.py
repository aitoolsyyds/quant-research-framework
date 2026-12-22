"""Replay the original producer's ownership and input-model checks without payloads or writes."""
import ast
import importlib
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from contract import DAY_OWNER, ROOT, need, pin, read_pin
from recovery_gate import FAILED_OWNER

PIPE = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/other39_production"
SUPPORT = "f2e8929b3ffee43671a79851eab12a6fe7bc89728660b71439d6fa44efc6e12a"
RUN = "8b209ffbe833c487a648278c791c8a89d7ce2f51f639d378a04dd877db4ceeaa"
ACCEPTED_OWNER = PIPE.parents[1] / "V1.2全量验收/daily6_after_cross048_04_2024_run_001"


def no_effect(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "subprocess.Popen", "os.mkdir",
                                                "os.remove", "os.rename", "os.link", "os.symlink"}:
        raise PermissionError("NO_EFFECT_IN_PRODUCER_PROBE:" + event)
    if event != "open" or isinstance(args[0], int):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    flags = args[2]
    need(not flags & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_TRUNC)
         and path.suffix.lower() not in {".parquet", ".npz", ".gz", ".csv", ".zst", ".arrow", ".feather", ".npy", ".zip", ".lock"},
         "NO_WRITES_OR_ORIGINAL_NUMERIC_BODY:" + str(path))


def binding(path):
    tree = ast.parse(path.read_text())
    statement, = [node for node in ast.walk(tree) if isinstance(node, ast.Assign)
                  and any(isinstance(target, ast.Name) and target.id == "changes" for target in node.targets)]
    return ast.literal_eval(statement.value)


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_PRODUCER_PROBE")
    sys.addaudithook(no_effect)
    need(pin(PIPE / "support.py")["sha256"] == SUPPORT and pin(PIPE / "run.py")["sha256"] == RUN,
         "ORIGINAL_PRODUCER_SOURCE_DRIFT")
    sys.path.insert(0, str(PIPE))
    support, run = (importlib.import_module(name) for name in ("support", "run"))
    need(Path(support.__file__) == PIPE / "support.py" and Path(run.__file__) == PIPE / "run.py",
         "UNEXPECTED_PRODUCER_MODULE_ORIGIN")
    accepted, failed = (pin(owner / "REQUEST.json") for owner in (ACCEPTED_OWNER, FAILED_OWNER))
    prior_body = support.document(accepted)
    try:
        support.document(failed)
    except ValueError as error:
        need(error.args == (("pin_path_or_budget", FAILED_OWNER / "REQUEST.json"),),
             "ORIGINAL_FAILED_REQUEST_CHANGED")
    else:
        raise ValueError("OUTSIDE_BOARD_REQUEST_UNEXPECTEDLY_PASSED")
    frozen_body = read_pin(failed)
    carrier = support.document(frozen_body["plan"])
    current = run.check_input_model(carrier, frozen_body)
    need(binding(ACCEPTED_OWNER / "entry.py") == binding(FAILED_OWNER / "entry.py")
         and len(binding(FAILED_OWNER / "entry.py")) == 7
         and Path(prior_body["output"]).is_relative_to(support.BOARD)
         and DAY_OWNER.resolve() == DAY_OWNER and DAY_OWNER.parent == support.BOARD / "V1.2全量验收"
         and not DAY_OWNER.exists() and not DAY_OWNER.is_symlink()
         and (current["bucket"], current["year"]) == (5, "2024"),
         "ORIGINAL_SCOPE_REBIND_OR_NEW_OWNER_DRIFT")
    return {"status": "ORIGINAL_DAILY05_INPUT_MODEL_PASSED_AND_OWNER_CAUSE_REPRODUCED",
            "same_approved_request_adaptations": 7, "original_board": str(support.BOARD),
            "prior_live_board_request_consumed": accepted, "actual_failed_request_rejected": failed,
            "producer_model": {"bucket": current["bucket"], "year": current["year"],
                               "frames": current["exact_candidate_frame_count"],
                               "declared_input_bytes": current["logical_encoded_bytes"],
                               "entry_plan": frozen_body["plan"]}, "retry_owner": str(DAY_OWNER),
            "retry_full_producer_preflight": "WAIT_ACTUAL_REQUEST_IN_NEW_BOARD_OWNER",
            "raw_numeric_body_opened": False, "formal_effect": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
