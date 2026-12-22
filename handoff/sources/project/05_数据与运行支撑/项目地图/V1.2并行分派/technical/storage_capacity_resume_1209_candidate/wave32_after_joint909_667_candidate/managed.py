"""Reuse the original C140 launcher after the actual 909/667 and Wave32 sequence."""
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rebinding as R

OLD = HERE.parent / "retry003_capacity_metadata_candidate/managed_candidate/managed.py"
OLD_SHA = "df5b16c9e1bb3e10716760f231dc70aff9de5877adbf68b3e94d820f4315eb2b"
IDLE = HERE / "COORDINATOR_IDLE_WINDOW.json"


def load_old():
    R.need(R.ref(OLD)["sha256"] == OLD_SHA, "PINNED_PREVIOUS_ORIGINAL_C140_LAUNCHER_CHANGED")
    spec = spec_from_file_location("_approved_original_c140_launcher_transport", OLD)
    mod = module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def audit(event, args):
    if event == "subprocess.Popen" and args[:2] == (
        "/usr/sbin/sysctl", ["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"]
    ):
        return
    R.need(not event.startswith(("subprocess.", "fcntl.", "socket.", "sqlite3.")) and event not in {
        "os.mkdir", "os.rename", "os.remove", "os.symlink", "os.link", "os.system", "os.fork", "os.posix_spawn",
        "os.truncate", "os.chmod", "os.rmdir",
    }, "C140_METADATA_ONLY_NO_SUBPROCESS_OR_LOCK")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0]))
        R.need(path.suffix.lower() not in {".lock", ".parquet", ".npz", ".npy", ".gz", ".zip", ".csv", ".arrow",
                                         ".feather", ".zst", ".sqlite", ".db"}
               and not args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR),
               "C140_METADATA_ONLY_NO_PAYLOAD_OR_WRITE:" + path.name)


def idle_window(entry, receipt, fiscal, joint, cross):
    expected = {
        "issuer_chat": entry.C.ISSUER, "scope": entry.C.SCOPE, "case": "EXCLUSIVE_TECH_123136_2014_IDLE_WINDOW",
        "fiscal140": fiscal["formal"], "joint909_667": joint["formal"], "cross080": cross["independent_readback"],
        "latest_release": fiscal["same_inode_release"], "formal_books": fiscal["books"],
        "day_month_priority": ["other39-daily6.06.2024", "month61.31.2019"],
        "day_month_disposition": "NO_PRIORITY_DAY_MONTH_SLOT_DUE_BEFORE_TECH_A_B_RELEASE",
        "reserve_until_original_release": True,
    }
    allowed = set(expected) | {"observed_at", "not_before", "launch_by"}
    R.need(set(receipt) == allowed and all(receipt[k] == v for k, v in expected.items()),
           "COORDINATOR_IDLE_WINDOW_NOT_BOUND_TO_ACTUAL_140_AND_JOINT")
    fields = ("observed_at", "not_before", "launch_by")
    observed, start, end = (entry.timestamp(receipt[k]) for k in fields)
    limit = max(entry.timestamp(fiscal[key]) for key in ("formal_at", "released_at"))
    now = datetime.now(timezone.utc)
    R.need(limit <= observed <= start < end and observed <= now and (end - start).total_seconds() <= 1800,
           "ORIGINAL_IDLE_SLOT_MUST_FOLLOW_LATEST_ACTUAL_RELEASE")
    if now >= end:
        raise entry.C.Pending("WAIT_CURRENT_COORDINATOR_IDLE_WINDOW_EXPIRED")
    return {key: receipt[key] for key in fields}


def current(entry, identity, context):
    chain, before, original, sync = R.accepted_joint()
    context.update(actual_joint909_667=chain["joint"]["formal"],
                   joint_same_inode_release=chain["joint"]["actual_same_inode_release"],
                   actual_chain_readback=original, coordinator_three_book_readback=sync,
                   pending_fiscal_scope=R.SCOPE, frozen_next_keys=R.COUNTS[0], frozen_next_fixed_samples=R.COUNTS[1])
    if not R.FINAL.is_file():
        books = {name: R.ref(Path(want["path"])) for name, want in chain["joint"]["formal_books"].items()}
        context["live_three_books_match_138_909_667"] = books == chain["joint"]["formal_books"]
        context["actual_wave32_native"] = R.observed_native(entry, chain)
        context["wave32_actual_owner_files"] = {name: path.is_file() for name, path in {
            "stage": R.NATIVE / "STAGING.json", "native_launch": R.BOARD / "LAUNCH.json",
            "actual_parent_wait": R.BOARD / "WAIT.json", "formal_final": R.FINAL}.items()}
    fiscal = R.actual_140(entry, chain, before)
    context["actual_next_fiscal140"] = fiscal
    if not IDLE.is_file():
        raise entry.C.Pending("WAIT_ORIGINAL_COORDINATOR_CONFIRMED_IDLE_WINDOW_AFTER_FORMAL140")
    request = R.ref(IDLE)
    moment = idle_window(entry, R.exact(request), fiscal, chain["joint"], chain["cross080"])
    R.need(all(R.ref(Path(book["path"])) == book for book in fiscal["books"].values()),
           "LIVE_BOOKS_MOVED_REBIND_BEFORE_ORIGINAL_SLOT")
    return {"scope": entry.C.SCOPE, "same_inode": fiscal["inode"], "latest_successor": fiscal,
            "cross080": chain["cross080"], "day909_month667": chain["joint"],
            "idle_window": moment | {"receipt": request}, "minimum_start": moment["not_before"],
            "governed_wiring": identity}


def authority_readback(entry):
    expected = entry.C.expectation()
    fields = entry.grant_template(expected)
    ancestry = entry.read(entry.C.HERE.parent / "bucket00_2014_expected_candidate/CONTROLLER_LOCAL_D74_ROLE_AUTHORITY_003.json")
    n = ancestry["actual_user_goal_evidence"]
    message_path = Path(n["path"])
    R.need(ancestry["allow_producer_A"] is False and ancestry["allowed_prepared_parts"] == fields["allowed_A_initial_parts"]
           and (len(fields["allowed_A_initial_parts"]), sum(p["bytes"] for p in fields["allowed_A_initial_parts"])) == (12, 54817381)
           and fields["A_subsequent_prepared_body_reads"] == 0 and fields["allow_B_prepared_body"] is False,
           "EXACT_INDEPENDENT_B_AND_UNAPPROVED_A_BOUNDARY_CHANGED")
    grant_status = "EXACT_EXISTING_ORIGINAL_A_GRANT_VALIDATED"
    try:
        entry.grant(expected, live=True)
    except entry.C.Pending as issue:
        grant_status = str(issue)
    return {"status": "UNSIGNED_ORIGINAL_A_ROLE_READBACK", "scope": entry.C.SCOPE, "role_fields": fields,
            "actual_A_status": grant_status, "A_authority_path": str(entry.AUTH), "A_authority_present": entry.AUTH.is_file(),
            "independent_prior_role": ancestry["role"], "independent_prior_producer_A_allowed": ancestry["allow_producer_A"],
            "same_original_chat_transcript_present": message_path.is_file(),
            "last_original_B_user_evidence_line": max(item["line"] for item in n["pins"]),
            "native_owner_present": entry.OWNER.exists(), "slot_present": entry.SLOT.is_file(),
            "production_lock_opened": False, "prepared_bodies_opened": 0, "authority_issued": False}, 0


def run():
    R.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "USE_ORIGINAL_ISOLATED_C140_RUNTIME")
    old = load_old()
    entry, ancestry = old.original()
    if sys.argv[1:] in (["preview"], ["authority-template"], ["role-readback"], ["slot-template"]):
        sys.addaudithook(audit)
    if sys.argv[1:] == ["role-readback"]:
        return authority_readback(entry)
    launcher = Path(__file__).resolve()
    wiring = {"launcher": R.ref(launcher), "predecessor": R.ref(Path(R.__file__).resolve()),
              "original_c140_transport": R.ref(OLD), "actual_joint_readback": R.ref(R.BASELINE)}
    result = {"scope": entry.C.SCOPE, "formal_credit": 0}
    old.bind(entry, ancestry, launcher, lambda: current(entry, wiring, result), wiring)
    try:
        answer, code = entry.main()
        return result | answer, code
    except (entry.C.Pending, BlockingIOError) as error:
        return result | {"status": "WAITING_NO_COMPUTE", "reason": str(error)}, 75


if __name__ == "__main__":
    try:
        result, code = run()
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as issue:
        result, code = {"status": "REJECTED_OR_FAILURE_PRESERVED", "reason": str(issue), "formal_credit": 0}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    raise SystemExit(code)
