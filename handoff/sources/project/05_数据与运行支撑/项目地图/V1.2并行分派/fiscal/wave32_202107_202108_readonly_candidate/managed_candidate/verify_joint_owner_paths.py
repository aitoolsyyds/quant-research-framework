"""Check actual native pair references and reject foreign owners without moving any receipt."""
from datetime import datetime
from pathlib import Path
import json
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import chain as c


def main():
    c.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "WAVE32_REQUIRE_ISOLATION")
    sys.addaudithook(c.C.safe_io)
    original = c.pin(c.PAIR_BOARD / "NATIVE_TERMINAL_READBACK.json")
    formal = c.pin(c.V.FISCAL_FINAL)
    inode = c.V.O.same_inode()
    native, parent, launch, acquired, release = c.joint_native(original, formal, inode)
    result = c.at_path(native["original_result"], c.PAIR_BOARD / "RESULT.json")
    phases = native["original_A_B_phases"]
    daily = phases["daily"]["exits"]["compute"]
    month = phases["month"]
    actual = Path(daily["path"])
    wrong_sibling = actual.parents[3].with_name(actual.parents[3].name + "_sibling") / actual.relative_to(actual.parents[3])
    wrong_attempt = actual.parent.with_name("compute-002") / actual.name
    wrong_scope = actual.parents[1].with_name("other39-daily6.07.2024") / actual.parent.name / actual.name
    cases = {
        "wrong_daily_sibling_same_suffix": ("daily", "compute", daily | {"path": str(wrong_sibling)}, "exit.json"),
        "wrong_daily_attempt": ("daily", "compute", daily | {"path": str(wrong_attempt)}, "exit.json"),
        "wrong_scope": ("daily", "compute", daily | {"path": str(wrong_scope)}, "exit.json"),
        "real_daily_check_as_compute": ("daily", "compute", phases["daily"]["exits"]["check"], "exit.json"),
        "real_month_compute_as_daily": ("daily", "compute", month["exits"]["compute"], "exit.json"),
        "real_daily_B_as_month_B": ("month", "check", phases["daily"]["receipt"], "receipt.json"),
        "same_path_wrong_digest": ("daily", "compute", daily | {"sha256": "0" * 64}, "exit.json"),
    }
    rejected = {}
    for name, args in cases.items():
        try:
            c.lane_receipt(*args)
        except (AssertionError, ValueError) as issue:
            rejected[name] = str(issue)
        else:
            raise ValueError("JOINT_PATH_SHOULD_REFUSE:" + name)
    assert c.pin(c.PAIR_BOARD / "NATIVE_TERMINAL_READBACK.json") == original
    return {"status": "PASS_ACTUAL_DAY06_MONTH31_OWNER_PHASE_AND_ORIGINAL_REFERENCES",
            "observed_at": datetime.now().astimezone().isoformat(),
            "exact_attempt_scope_paths": {lane: str(path) for lane, path in c.PAIR_STATES.items()},
            "actual_native_terminal": original, "actual_wait": native["actual_parent_wait"],
            "actual_result": native["original_result"], "parent_pid": parent["pid"], "actual_launch": parent["launch"],
            "actual_parent_argv": launch["argv"], "actual_B_and_phase_pins": phases,
            "actual_coverage": {lane: item["coverage"] for lane, item in result["business"].items()},
            "same_inode": inode, "acquired_at": acquired["at"], "closed_at": release["closed_at"],
            "same_inode_release": native["same_inode_release"], "refused": rejected,
            "joint_formal_checked": False, "production_started": False,
            "production_lock_opened": False, "receipt_written": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
