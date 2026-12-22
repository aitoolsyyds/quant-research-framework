"""Read-only wiring contract for the day05/2024 and month29/2019 native pair."""
import argparse
import ast
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
META = HERE.parent
MONTHLY = META.parent
PRIOR = MONTHLY / "after_day906_month664_original_queue_candidate/managed_wiring"
PRIOR_JOB = PRIOR / "controller_runs/day04-month43-after-cross048-056"
PAIR = ("other39-daily6.05.2024", "month61.29.2019")
DECISION = "RUN_DAILY05_2024_AND_MONTH29_2019_AFTER_FISCAL136_AND_CROSS064_072"
JOB = HERE / "controller_runs/day05-month29-after-cross064-072"
SLOT = JOB / "JOINT_SLOT.json"
REQUEST = JOB / "REQUEST.json"
OWNERS = {"daily": HERE / "branches" / PAIR[0], "month": HERE / "branches" / PAIR[1]}
META_SHA = "5447ea7fcfc3288e2fa0c22a625f824145c97d938a32c9058f9f69bec5e58732"
PRIOR_RELEASE_SHA = "6ac62fe023617ef7c03c9186f93da631cd30e1389214fe1671ef563d524880be"
PRIOR_SLOT_SHA = "9078bc0307ce8e0f377d68475658c37d02ed09c217e21225bc4de0b21cc39975"
PRIOR_INPUT_SHA = "facc06636156b4a54f1470b41abad3bbd0927613bd87cd3bfbdc52ab130b1aa3"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def pinned(path, digest=None):
    need(path.is_absolute() and path.resolve() == path, "NONCANONICAL_REFERENCE:" + str(path))
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    need(digest is None or digest == ref["sha256"], "PIN_DRIFT:" + path.name)
    return ref, raw


def checked(ref, path=None):
    owner = Path(ref["path"]) if path is None else path
    observed, raw = pinned(owner, ref["sha256"])
    need(observed == ref, "EXACT_REFERENCE_PATH_OR_LENGTH_CHANGED:" + str(owner))
    return raw


def document(ref, path=None):
    return json.loads(checked(ref, path))


def own(path):
    need(path.is_absolute() and path.is_relative_to(HERE) and path != HERE
         and path.resolve() == path, "OUTSIDE_ASSIGNED_MANAGED_CANDIDATE:" + str(path))
    return path


def audit(books):
    blocked_books = {Path(item["path"]) for item in books.values()}

    def enforce(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf", "subprocess.Popen",
                "os.rename", "os.remove", "os.link", "os.symlink", "os.mkdir", "os.fork", "os.posix_spawn"}:
            raise PermissionError("METADATA_CONTRACT_NO_EFFECT:" + event)
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0]))
        need(path.resolve() not in blocked_books, "FORMAL_THREE_BOOKS_OPEN_FORBIDDEN")
        need(path.suffix.lower() not in {".lock", ".parquet", ".gz", ".csv", ".npz", ".zst", ".arrow", ".feather", ".npy", ".zip"},
             "LOCK_OR_MARKET_BODY_OPEN_FORBIDDEN")
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC):
            own(path)
            raise PermissionError("METADATA_CONTRACT_READ_ONLY")
    return enforce


def exact_replace(source, old, new):
    need(source.count(old) == 1, "PREVIOUS_SUPERVISOR_REBIND_SITE_CHANGED:" + old)
    return source.replace(old, new, 1)


def rebound_sources(prior):
    """Prepare source strings for future coordinator integration. Never import or run a worker."""
    loader = ModuleType("_native_pair_source_reader")
    loader.__file__ = prior["members"]["borrow.py"]["path"]
    exec(compile(checked(prior["members"]["borrow.py"]), loader.__file__, "exec"), vars(loader))
    native = loader.source("native.py")
    wrapper = ast.parse(checked(prior["members"]["native.py"]))
    binding, = [node.value for node in wrapper.body if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
                and getattr(node.value.func, "id", None) == "bind"]
    for before, after in ast.literal_eval(binding.args[2]):
        native = exact_replace(native, before, after)
    native = exact_replace(native, "FROZEN, DAY, 61818, 72", "FROZEN, DAY, 59868, 72")
    native = exact_replace(native, "SCOPE=MONTH, YEAR=2018, BUCKET=43", "SCOPE=MONTH, YEAR=2019, BUCKET=29")

    release = checked(prior["members"]["release.py"]).decode()
    for before, after in (
        ("61818, 72", "59868, 72"),
        ("25010, 1464", "26169, 1464"),
        ("ACTUAL_PAIR_DAY04_MONTH43_RELEASED", "ACTUAL_PAIR_DAY05_MONTH29_RELEASED"),
        ("wave27_handoff", "wave30_handoff"),
    ):
        expected = 2 if before == "wave27_handoff" else 1
        need(release.count(before) == expected, "PREVIOUS_RELEASE_BINDING_CHANGED:" + before)
        release = release.replace(before, after)
    for name, text, required in (
        ("native", native, {"authorize", "daily", "month", "oracle"}),
        ("release", release, {"actual", "phase_refs", "terminal"}),
    ):
        nodes = {node.name for node in ast.parse(text).body if isinstance(node, ast.FunctionDef)}
        need(required <= nodes, "PREVIOUS_SUPERVISOR_FUNCTIONS_CHANGED:" + name)
    return {"native.py": native, "release.py": release}


def bound_contract(metadata):
    previous_ref, raw = pinned(PRIOR / "NATIVE_WIRING_RELEASE.json", PRIOR_RELEASE_SHA)
    previous = json.loads(raw)
    _, raw = pinned(PRIOR / "PAIR_INPUTS.json", PRIOR_INPUT_SHA)
    previous_input = json.loads(raw)
    prior_formal = document(metadata["prior_day04_month43_actual"], PRIOR / "adoption_candidate/FINAL_READBACK.json")
    need([row["slots"] for row in prior_formal["formal_events"]] == [[scope] for scope in reversed(previous["pair"])]
         and prior_formal["repeat_added"] == 0, "PREVIOUS_ONE_TIME_FORMAL_TRANSACTION_ORDER_CHANGED")
    _, raw = pinned(PRIOR_JOB / "JOINT_SLOT.json", PRIOR_SLOT_SHA)
    used_slot = json.loads(raw)
    need(previous["pair"] == previous_input["pair"] == used_slot["pair"] == [
        "other39-daily6.04.2024", "month61.43.2018"], "PREVIOUS_NATIVE_PAIR_SCOPE_CHANGED")
    need(not any(previous[name] for name in ("production_started", "signed", "formal_written")),
         "OLD_WIRING_RELEASE_IS_NOT_UNISSUED_SOURCE_ARTIFACT")
    sources = rebound_sources(previous)
    day = document(metadata["day"]["preflight"])
    month = document(metadata["month"]["preflight"])
    control = document(month["control"])
    capsule = day["frozen"]["caps"]
    monthly_compute = control["resource"]["work_resource"]
    monthly_check = control["resource"]["check_resource"]
    caps = previous_input["resources"]
    maximum = {"rss": capsule["rss_bytes"] + max(monthly_compute["rss_bytes"], monthly_check["rss_bytes"]),
               "threads": capsule["threads"] + max(monthly_compute["threads"], monthly_check["threads"]),
               "output_bytes": capsule["output_bytes"] + max(monthly_compute["output_bytes"], monthly_check["output_bytes"]),
               "disk_reserve": capsule["min_free_disk_bytes"]}
    need(caps == maximum == {"rss": 3 << 30, "threads": 4, "output_bytes": 128 << 20, "disk_reserve": 8 << 30}
         and day["frozen"]["planned_input_bytes"] <= capsule["logical_input_bytes"]
         and ((metadata["day"]["keys"], metadata["day"]["samples"]), (metadata["month"]["keys"], metadata["month"]["samples"]))
         == ((59868, 72), (26169, 1464)), "NEXT_PAIR_EXCEEDS_ORIGINAL_RESOURCE_OR_SCOPE_ENVELOPE")
    need(all(own(path) for path in (JOB, SLOT, REQUEST, *OWNERS.values()))
         and used_slot["shared_lock"] == previous_input["fiscal"]["shared_lock"]
         and Path(control["month"]["private_lock"]).name == "bucket_29.lock"
         and control["month"]["private_lock"] != used_slot["shared_lock"]["path"], "NEXT_PAIR_OWNERSHIP_OR_LEASE_LAYOUT_DRIFT")
    return {
        "pair": PAIR, "decision": DECISION, "job": JOB.name, "owners": {k: str(v) for k, v in OWNERS.items()},
        "issuer_chat": used_slot["issuer_chat"], "baseline_inode_from_actual_prior_slot": used_slot["shared_lock"],
        "resources": caps, "daily_limits": capsule,
        "monthly_compute_limits": monthly_compute, "monthly_check_limits": monthly_check,
        "monthly_phase_timeout_seconds": control["timeout_seconds"], "monthly_private_lock_path_string": control["month"]["private_lock"],
        "admission_files": {"request": str(REQUEST), "slot": str(SLOT)},
        "prior_original_native_release": previous_ref,
        "scope_bound_source_sha256": {name: sha256(text.encode()).hexdigest() for name, text in sources.items()},
        "existing_paths": metadata["predecessor_paths"], "formal_adoption_axes_in_original_transaction_order": [PAIR[1], PAIR[0]],
        "scope_owners_need_controller_live_readback": True,
    }


def slot_shape(slot, scope):
    need((tuple(slot["pair"]), slot["decision"], slot["issuer_chat"]) ==
         (PAIR, DECISION, scope["issuer_chat"]), "WRONG_ACTUAL_SLOT_SCOPE_DECISION_OR_ISSUER")
    need(slot["shared_lock"] == scope["baseline_inode_from_actual_prior_slot"],
         "WRONG_ACTUAL_SLOT_LOCK_IDENTITY")
    need(slot["request"]["path"] == str(REQUEST), "WRONG_ACTUAL_SLOT_REQUEST_PATH")
    fiscal = scope["existing_paths"]["fiscal_formal"]
    cross = scope["existing_paths"]
    handoff = slot["wave30_handoff"]
    need(slot["fiscal_formal"] == handoff["final"] and slot["fiscal_formal"]["path"] == fiscal
         and handoff["cross_if_preceded"]["terminal"]["path"] == cross["cross_native_terminal"]
         and handoff["cross_if_preceded"]["release"]["path"] == cross["cross_same_inode_release"]
         and handoff["cross_if_preceded"]["parent"]["path"] == cross["cross_native_parent"],
         "WRONG_ACTUAL_SLOT_CROSS_OR_FISCAL_OWNER")
    start, end, closed = map(datetime.fromisoformat, (slot["start_at"], slot["end_at"],
                                                    handoff["cross_if_preceded"]["closed_at"]))
    need(closed <= start < end and (end - start).total_seconds() <= 25 * 60,
         "WRONG_ACTUAL_SLOT_WINDOW")


def observe(scope):
    found = {role: Path(name).is_file() for role, name in scope["existing_paths"].items()}
    missing = [name for name, exists in found.items() if not exists]
    return {"status": "WAIT_ACTUAL_WAVE30_AND_CROSS064_PREDECESSORS" if missing else
                      "AWAIT_ORIGINAL_CONTROLLER_INDEPENDENT_CUSTODY",
            "missing_predecessors": missing, "present_receipt_paths": [name for name, exists in found.items() if exists],
            "scope": scope, "issued": False, "production_started": False, "production_lock_opened": False,
            "formal_books_opened": False, "formal_credit": 0}


def refusal_tests(scope, fence, books):
    tests = {}

    def refuse(label, fn, message):
        try:
            fn()
        except (ValueError, PermissionError) as error:
            need(message in str(error), "UNEXPECTED_PRIVATE_REFUSAL:" + label)
            tests[label] = str(error)
        else:
            raise ValueError("PRIVATE_REFUSAL_NOT_OBSERVED:" + label)

    _, raw = pinned(PRIOR_JOB / "JOINT_SLOT.json", PRIOR_SLOT_SHA)
    refuse("old_real_joint_slot", lambda: slot_shape(json.loads(raw), scope), "WRONG_ACTUAL_SLOT_SCOPE_DECISION_OR_ISSUER")
    refuse("unowned_write", lambda: fence("open", (PRIOR / "UNTOUCHED.json", "w", os.O_CREAT | os.O_WRONLY)),
           "OUTSIDE_ASSIGNED_MANAGED_CANDIDATE")
    refuse("relative_escape", lambda: own(HERE / "../forbidden.json"), "OUTSIDE_ASSIGNED_MANAGED_CANDIDATE")
    refuse("lease_open", lambda: fence("open", (scope["baseline_inode_from_actual_prior_slot"]["path"], "r", 0)),
           "LOCK_OR_MARKET_BODY_OPEN_FORBIDDEN")
    refuse("numeric_body_open", lambda: fence("open", (HERE / "coverage.parquet", "r", 0)),
           "LOCK_OR_MARKET_BODY_OPEN_FORBIDDEN")
    first_book = next(iter(books.values()))["path"]
    refuse("formal_book_open", lambda: fence("open", (first_book, "r", 0)), "FORMAL_THREE_BOOKS_OPEN_FORBIDDEN")
    refuse("scheduler_start", lambda: fence("subprocess.Popen", ()), "METADATA_CONTRACT_NO_EFFECT")
    need(not SLOT.exists() and not REQUEST.exists(), "NO_FUTURE_REQUEST_OR_SLOT_CREATED_IN_METADATA_CONTRACT")
    return {"status": "PRIVATE_REFUSALS_PASSED", "cases": tests,
            "actual_predecessor_status": observe(scope)["status"], "issued": False}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("verify", "preview", "private"))
    args = cli.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "REQUIRE_ISOLATED_METADATA_CONTRACT")
    _, raw = pinned(META / "HANDOFF.json", META_SHA)
    metadata = json.loads(raw)
    fence = audit(metadata["formal_three_books"])
    sys.addaudithook(fence)
    scope = bound_contract(metadata)
    if args.action == "verify":
        result, rc = {"status": "STATIC_NATIVE_PAIR_RESOURCE_CONTRACT_VERIFIED", "scope": scope}, 0
    elif args.action == "private":
        result, rc = refusal_tests(scope, fence, metadata["formal_three_books"]), 0
    else:
        result, rc = observe(scope), 75
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(rc)
