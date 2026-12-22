"""Write and digest the exact named plan after the actual independent physical review."""
import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import adopt
from contract import need, pin, read_pin
from fiscal_gate import Pending
from prepare_pair import publish


def freeze(job):
    value = adopt.plan(job)
    path = HERE / "ACTUAL_PLAN_001.json"
    if not path.is_file():
        try:
            publish(path, value)
        except FileExistsError:
            pass
    reference = pin(path)
    need(read_pin(reference) == value, "PRESERVE_EXISTING_DIFFERENT_REAL_PLAN")
    return {"status": "EXACT_REAL_ADOPTION_PLAN_PINNED", "plan": reference, "formal_write": False}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    args = parser.parse_args()
    try:
        need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ORIGINAL_ISOLATED_PYTHON_I_B_REQUIRED")
        result, rc = freeze(args.job), 0
    except Pending as error:
        result, rc = {"status": "PENDING_NO_FORMAL_WRITE", "reason": str(error)}, 75
    except (ValueError, OSError, KeyError, TypeError, RuntimeError, AssertionError) as error:
        result, rc = {"status": "REFUSED_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(rc)
