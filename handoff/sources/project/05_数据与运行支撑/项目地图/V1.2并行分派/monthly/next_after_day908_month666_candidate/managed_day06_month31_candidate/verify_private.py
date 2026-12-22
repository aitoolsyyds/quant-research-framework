"""Check the actual native bindings and reject wrong scope without any production files."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import contract as c
import controller as ctl
import fiscal_gate as gate
import native

root = Path(mkdtemp(prefix="private-day06-month31-", dir=HERE))


def audit(event, args):
    if event == "subprocess.Popen" and list(args[1]) in (
        ["lsof", "-nP", "-t", "--", str(c.REAL_LOCK)],
        ["lsof", "-nP", "-t", "--", str(c.read_pin(c.preview_inputs()[2]["control"])["month"]["private_lock"])],
    ):
        return
    if event.startswith(("fcntl.", "socket.", "subprocess.")) or event in {"os.fork", "os.posix_spawn"}:
        raise PermissionError("NO_CHILD_OR_PRODUCTION_LOCK_IN_BINDING_REPLAY")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        c.need(path.suffix.lower() not in {".lock", ".parquet", ".npz", ".npy", ".gz", ".zip", ".csv",
                                           ".arrow", ".feather", ".zst", ".sqlite", ".db"}, "NO_PAYLOAD_IN_BINDING_REPLAY")
        if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
            c.need(path.is_relative_to(root), "ONLY_PRIVATE_OWNER_WRITES")
    if event == "os.mkdir":
        c.need(Path(args[0]).resolve().is_relative_to(root), "ONLY_PRIVATE_OWNER_DIRS")


def expect(callback, message):
    try:
        callback()
    except (OSError, ValueError) as error:
        c.need(str(error) == message, "WRONG_ACTUAL_REASON:" + str(error))
    else:
        raise ValueError("INVALID_INPUT_ACCEPTED:" + message)


def month_model(case):
    fields, *rest = case
    owner = root / c.MONTH
    month = fields["month"] | {"owner": str(owner), "state": str(owner / "native_state"), "output": str(owner / "runs" / c.MONTH)}
    rebased = tuple([fields | {"month": month}, *rest])
    installed = c.rebind(ctl.installed_month, MONTH_OWNER=owner)(rebased, create=True)
    node = c.read_pin(installed["month"]["node"])
    for name, phase in (("command", "compute"), ("check_command", "check")):
        c.need(node["task"][name] == [str(c.PY), "-B", "-u", str(HERE / "month_adapter.py"), str(owner), phase, c.MONTH],
               "PRIVATE_MONTH_ORIGINAL_PHASE_ARGV_WRONG")
    c.need(node["task"]["cwd"] == str(owner) and node["task"]["outputs"] == [month["output"]],
           "PRIVATE_MONTH_ACTUAL_OWNER_OUTPUT_WRONG")
    callbacks = ctl.engine(case[2])
    function = c.rebind(callbacks.month_preflight, CONTRACT=root / "PAIR_CONTRACT.json")
    source = function(installed, body_hash=False)
    bad = installed | {"month": installed["month"] | {"output": str(root / "wrong")}}
    expect(lambda: function(bad, body_hash=False), "MONTH_EXACT_OWNER")
    return {"phase_argv": [node["task"][key] for key in ("command", "check_command")],
            "static_original_resource_inputs": source["exact_payload_hashes"], "metadata_gate": "PASSED"}


def day_model(case):
    runner = native.daily_runner()
    board = root / "daily-only"
    board.mkdir()
    runner.HERE = runner.RUN = board
    runner.OUTPUT = board / "outputs/real_first"
    with (board / "entry.py").open("x") as file:
        file.write(runner.exact_entry(case[2]["daily_frozen_plan"]))
    config, policy = runner.configure(case[4]), runner.make_registry()
    task, = config["tasks"]
    for phase, key in (("compute", "command"), ("check", "check_command")):
        reg, = [entry for entry in policy["entries"] if entry["role"] == phase]
        argv = task[key]
        need = c.need
        need(argv == reg["argv_prefix"] + [phase, str(runner.OUTPUT)]
             and argv[:3] == [str(c.PY), "-B", "-u"] and reg["cwd"] == str(board),
             "PRIVATE_DAILY_ORIGINAL_ROLE_PREFIX_OR_TAIL_DRIFT")
    return {"phase_argv": [task[key] for key in ("command", "check_command")],
            "production_owner": str(c.DAY_OWNER), "metadata_gate": "PASSED", "actual_policy_roles": len(policy["entries"])}


def upstream_negatives(live):
    verifier = gate.source()
    old_paths, old_review = gate.PATHS, gate.INDEPENDENT
    fiscal = {"formal": live["fiscal"]["final"], "same_inode_release": live["fiscal"]["release"],
              "formal_at": live["posted_at"]}
    try:
        gate.PATHS = {key: root / path.name for key, path in old_paths.items()}
        expect(lambda: gate.actual_cross(verifier, fiscal), "WAIT_ACTUAL_CROSS080_PARENT_A_B_AND_SAME_INODE_RELEASE")
        gate.PATHS = old_paths
        gate.INDEPENDENT = root / "absent-review.json"
        expect(lambda: gate.actual_cross(verifier, fiscal), "WAIT_INDEPENDENT_ORIGINAL_CROSS080_TERMINAL_READBACK")
    finally:
        gate.PATHS, gate.INDEPENDENT = old_paths, old_review
    now = datetime.now(timezone.utc)
    old = {key: (now - timedelta(minutes=1)).isoformat() for key in ("closed_at", "posted_at", "last_predecessor_released_at")}
    expected = {"controller_pid": 1, "controller_identity": [1, "private"]}
    slot = expected | {"start_at": (now - timedelta(minutes=2)).isoformat(), "end_at": (now + timedelta(seconds=30)).isoformat()}
    expect(lambda: ctl.verify_slot(slot, expected, 1, (1, "private"), old, now), "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    expect(lambda: native.authorize("daily", root, "wrong"), "NATIVE_REQUIRES_CONTROLLER_JOB")
    return ["missing_cross_terminal", "missing_independent_cross", "slot_predates_release", "foreign_native_job"]


if __name__ == "__main__":
    c.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATED_PRIVATE_TEST")
    sys.addaudithook(audit)
    live = gate.custody()
    case = c.build_case(live)
    ctl.runtime(case[0]["installed"])
    ctl.fresh(case)
    print(json.dumps({"status": "ACTUAL_NATIVE_METADATA_AND_PRIVATE_BOUNDARIES_PASSED", "contract_sha256": case[1],
                      "native_month": month_model(case), "native_day": day_model(case),
                      "refused": upstream_negatives(live), "production_started": False,
                      "production_lock_opened": False, "formal_written": False}, indent=2, ensure_ascii=False))
