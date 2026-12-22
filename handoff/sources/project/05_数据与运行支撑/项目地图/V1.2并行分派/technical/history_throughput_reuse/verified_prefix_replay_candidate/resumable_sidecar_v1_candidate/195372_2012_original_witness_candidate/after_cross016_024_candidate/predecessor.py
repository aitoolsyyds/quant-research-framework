"""Use real Wave27, Cross016/024 and any intervening day02/month33 release."""
import ast
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from types import ModuleType

HERE = Path(__file__).resolve().parent
OLD = HERE.parent / "predecessor.py"


def sealed(path, digest):
    raw = path.read_bytes()
    got = sha256(raw).hexdigest()
    if path.resolve() != path or got != digest:
        raise ValueError(f"195372_V2_PINNED_ORIGINAL_SOURCE_DRIFT:{path}:{got}:{digest}")
    return raw


def load(path, digest, name):
    result = ModuleType(name)
    result.__file__ = str(path)
    exec(compile(sealed(path, digest), str(path), "exec"), vars(result))
    return result


O = load(OLD, "57f32ee8162478a52decf30efa7ba4e90c343147e16d407a5000bc3455ef374b", "195372_original_wave27_contract")
need, pin, read, exact, timestamp, Pending = O.need, O.pin, O.read, O.exact, O.timestamp, O.Pending
PROJECT, LANES, LOCK = O.PROJECT, O.LANES, O.LOCK
inode, order, zero, stream_refs = O.inode, O.order, O.zero, O.stream_refs
CROSS = LANES / "cross26/wave18_2017_00_016_024_after_fiscal_candidate"
CROSS_BOARD = CROSS / "attempt-001"
CROSS_SLOT = CROSS / "SLOT-attempt-001.json"
CROSS_PHYSICAL = PROJECT / "因子研究与量化选股/V1.2全量验收/cross26_2017_00_offsets016_024_run_001"
CROSS_PREFLIGHT_SHA = "ce0018ad9c54b0e05e4d98658df2f7e575f3bb75e0762a661406c15961876e0e"
CROSS_MANAGED_SHA = "092fd269b580a7e452960d4ced6658b20b46340dff25cffae6605e782bbf7366"
FOLLOW = O.FISCAL / "managed_candidate/moderator_follow"
FOLLOW_PROGRAM = FOLLOW / "controller_fiscal_to_cross.py"
FOLLOW_SHA = "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e"
TRANSITION = FOLLOW / "controller_fiscal_to_cross_attempt_001"
DAY_ROOT = LANES / "monthly/daily_month_next_after_wave27_managed_candidate"
DAY_RUNS = DAY_ROOT / "managed_pair_candidate/controller_runs"
DAY_GATE = DAY_RUNS.parent / "fiscal_gate.py"
DAY_CLAIM = DAY_RUNS.parent / "PAIR_ISSUED.json"
DAY_GATE_SHA = "9b37f4532c29a9fe8f1bc50f062b79a9fba3460ebf203ecedf81a8b246f44383"
DAY_HELPER = HERE / "day_native.py"
DAY_HELPER_SHA = "17e1c112f19a622372015dcb00cca806cbc1f94ea79ab7b09c57aca96d10e853"
DAY_SCOPE = ["other39-daily6.02.2024", "month61.33.2018"]
DAY_COUNTS = {"OTHER39_daily6_formal_axis_current": [905, 54030066],
              "MONTH61_formal_axis_current": [663, 19093915]}
PY = PROJECT / ".venv-qlib/bin/python"
INDEX, BOOK, EVENTS = "自动财报162阶段验收索引_v1.json", "阶段进度百分比_当前.json", "验收记录.jsonl"
C = load(CROSS / "preflight.py", CROSS_PREFLIGHT_SHA, "195372_original_cross016_fiscal_custody")


def original_technical_wave27_verifier():
    tree = ast.parse(sealed(OLD, "57f32ee8162478a52decf30efa7ba4e90c343147e16d407a5000bc3455ef374b"))
    method, = (x for x in tree.body if isinstance(x, ast.FunctionDef) and x.name == "predecessor")
    source = ast.unparse(method)
    old = 'all((pin(BOOKS / name) == ref for name, ref in books.items()))'
    need(source.count(old) == 1, "ORIGINAL_195372_WAVE27_BOOK_CHECK_SITE_CHANGED")
    # Its former current-byte equality is enforced after recognizing any genuine intervening formal pair.
    source = source.replace(old, "validate_original_books(books)")
    scope = vars(O) | {"validate_original_books": lambda refs: all(Path(pin_ref["path"]) == O.BOOKS / key for key, pin_ref in refs.items())}
    exec(compile(source, str(OLD), "exec"), scope)
    return scope["predecessor"]


verify_technical_wave27 = original_technical_wave27_verifier()


def original_intervening_cross():
    source = sealed(DAY_GATE, DAY_GATE_SHA)
    tree = ast.parse(source)
    method, = (x for x in tree.body if isinstance(x, ast.FunctionDef) and x.name == "intervening_cross")
    scope = globals() | {"ROOT": PROJECT, "read_pin": lambda ref: exact(ref, Path(ref["path"])),
                         "exact": lambda path, ref: exact(ref, path), "sha256": sha256}
    exec(compile(ast.Module([method], type_ignores=[]), str(DAY_GATE), "exec"), scope)
    return scope["intervening_cross"]


verify_cross = original_intervening_cross()


def transition():
    start_path = TRANSITION / "START.json"
    if not start_path.is_file():
        need(not os.path.lexists(TRANSITION), "CROSS_TRANSITION_OWNER_EXISTS_WITHOUT_ORIGINAL_START")
        return None
    sealed(FOLLOW_PROGRAM, FOLLOW_SHA)
    start = read(start_path)
    need(type(start["pid"]) is int and start["pid"] > 1 and start["scope"] == O.FISCAL_SCOPE
         and start["next_cross"] == "016_024", "EXACT_COORDINATOR_FISCAL_TO_CROSS_INTENT_REQUIRED")
    if (TRANSITION / "FAILURE.json").is_file():
        raise Pending("WAIT_ORIGINAL_CROSS_TRANSITION_FAILURE_REVIEW")
    return pin(start_path)


def cross_after_wave27(lock, fiscal, start):
    if not os.path.lexists(CROSS_BOARD):
        if start is not None or os.path.lexists(CROSS_SLOT) or os.path.lexists(CROSS_PHYSICAL):
            raise Pending("WAIT_ORIGINAL_CROSS016_024_ATTEMPT_AND_FINAL_RELEASE")
        return None
    cross = verify_cross(lock, fiscal | {"final": fiscal["formal"]})
    need(cross is not None, "ORIGINAL_CROSS_ATTEMPT_NEEDS_READBACK")
    part = cross["phases"]["original_partial_check"]
    checked = exact(part, CROSS_PHYSICAL / "validation_output/PARTIAL_CHECK.json")
    need(checked["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE"
         and checked["complete"] is False and checked["independent_samples"] == 15
         and checked["states"] == {"HELD": 16224} and checked["full_keys"] == 16224
         and len(checked["selected_days"]) == 16 and checked["selected_days"][0] == "2017-01-26"
         and checked["selected_days"][-1] == "2017-02-16" and zero(checked["differences"]),
         "CROSS016_024_ORIGINAL_PARTIAL_PROOF_REQUIRED")
    if start is not None:
        final_path = TRANSITION / "RESULT.json"
        if not final_path.is_file():
            raise Pending("WAIT_ORIGINAL_FISCAL_TO_CROSS_ACTUAL_TERMINAL_READBACK")
        final = read(final_path)
        need(final["status"] == "FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK"
             and final["fiscal_formal"] == fiscal["formal"] and final["cross_terminal"] == cross["terminal"]
             and zero(final["cross_formal_bucket_credit"]), "WRONG_ORIGINAL_CROSS_TRANSITION_TERMINAL")
        order(cross["closed_at"], final["at"])
        cross |= {"transition_start": start, "transition_result": pin(final_path), "transition_written_at": final["at"]}
    return cross


def one_day_attempt():
    if not os.path.lexists(DAY_RUNS):
        if os.path.lexists(DAY_CLAIM):
            raise Pending("DAY02_MONTH33_ORIGINAL_CLAIM_WITHOUT_ATTEMPT_NEEDS_RECONCILIATION")
        return None
    need(DAY_RUNS.is_dir() and DAY_RUNS.resolve() == DAY_RUNS, "EXACT_DAY02_MONTH33_PRODUCTION_JOB_ROOT_REQUIRED")
    paths = sorted(DAY_RUNS.iterdir())
    jobs = [p for p in paths if p.is_dir() or p.is_symlink()]
    need(len(jobs) <= 1, "DAY02_MONTH33_MULTIPLE_ATTEMPTS_REQUIRE_ORIGINAL_CONTROLLER_RECONCILIATION")
    if not jobs:
        if os.path.lexists(DAY_CLAIM):
            raise Pending("DAY02_MONTH33_ORIGINAL_CLAIM_WITHOUT_ATTEMPT_NEEDS_RECONCILIATION")
        return None
    need(jobs[0].is_dir() and jobs[0].resolve() == jobs[0], "EXACT_DAY02_MONTH33_PRODUCTION_ATTEMPT_REQUIRED")
    return jobs[0]


def day_after_wave27(lock, fiscal, cross):
    job = one_day_attempt()
    if job is None:
        return None
    path = job / "WAIT.json"
    if not path.is_file():
        raise Pending("WAIT_ACTUAL_DAY02_MONTH33_NATIVE_PARENT_CURRENT_ATTEMPT:" + str(job))
    parent_ref = pin(path)
    parent = exact(parent_ref, path)
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and type(parent["native_exit"]) is int,
         "DAY02_MONTH33_ORIGINAL_ACTUAL_PARENT_REQUIRED")
    if not zero(parent["native_exit"]):
        raise Pending("WAIT_DAY02_MONTH33_FAILED_ATTEMPT_AND_RELEASE_RESOLUTION:" + str(parent["native_exit"]))
    release_path, terminal_path = (job / name for name in ("SAME_INODE_RELEASE.json", "NATIVE_TERMINAL_READBACK.json"))
    if not release_path.is_file() or not terminal_path.is_file():
        raise Pending("DAY02_MONTH33_ENDED_NEEDS_ORIGINAL_UPDATED_RELEASE_OR_TERMINAL:" + str(job))
    sealed(DAY_HELPER, DAY_HELPER_SHA)
    output = subprocess.run([str(PY), "-I", "-B", str(DAY_HELPER), str(job)], cwd=PROJECT, capture_output=True,
                            text=True, timeout=20, check=False)
    need(output.returncode == 0 and not output.stderr, "DAY02_MONTH33_ORIGINAL_NATIVE_READBACK_REFUSED:" + output.stderr[-1200:])
    actual = json.loads(output.stdout)
    terminal_ref, release_ref = pin(terminal_path), pin(release_path)
    terminal, release = exact(terminal_ref, terminal_path), exact(release_ref, release_path)
    slot_ref = pin(job / "JOINT_SLOT.json")
    slot = exact(slot_ref, job / "JOINT_SLOT.json")
    need(actual["status"] == "READ_BACK_ORIGINAL_DAY02_MONTH33_PARENT_AND_AB" and actual["production_lock_opened"] is False
         and actual["inode"] == slot["shared_lock"] == {k: release[k] for k in lock} == lock
         and terminal["status"] == "ACTUAL_PAIR_DAY02_MONTH33_RELEASED" and terminal["pair"] == slot["pair"] == DAY_SCOPE
         and terminal["actual_parent_wait"] == actual["parent"] == release["parent_actual_wait"] == parent_ref
         and terminal["original_result"] == actual["result"] == release["pair_result"]
         and terminal["original_A_B_phases"] == actual["original_AB"] and terminal["same_inode_release"] == release_ref
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and release["acquired"] is release["closed"] is True
         and slot["fiscal_formal"] == fiscal["formal"], "DAY02_MONTH33_EXACT_ORIGINAL_RELEASE_AND_WAVE27_REQUIRED")
    if cross is not None:
        earlier = slot["wave27_handoff"].get("cross_if_preceded")
        need(earlier is not None and earlier["terminal"] == cross["terminal"] and earlier["release"] == cross["release"],
             "DAY02_MONTH33_WRONG_CROSS016_024_PREDECESSOR_REPORT_TO_COORDINATOR")
        order(cross["closed_at"], slot["start_at"], parent["at"], release["acquired_at"], release["closed_at"])
    else:
        order(fiscal["formal_at"], slot["start_at"], parent["at"], release["acquired_at"], release["closed_at"])
    return {"terminal": terminal_ref, "release": release_ref, "parent": parent_ref, "slot": slot_ref,
            "original_AB": actual["original_AB"], "closed_at": release["closed_at"]}


def books_with_actual_native_release(final, books, state, events, day):
    original = final["formal_books"]
    need(set(original) == {BOOK, INDEX, EVENTS} == set(books) and original[INDEX] == books[INDEX],
         "WAVE27_THREE_BOOK_AUTHORITY_DRIFT")
    if original[EVENTS] != books[EVENTS]:
        before = original[EVENTS]
        need(before["path"] == books[EVENTS]["path"], "ORIGINAL_WAVE27_EVENT_LEDGER_PATH_CHANGED")
        with (O.BOOKS / EVENTS).open("rb") as stream:
            prefix = stream.read(before["bytes"])
        need(len(prefix) == before["bytes"] and sha256(prefix).hexdigest() == before["sha256"],
             "WAVE27_FORMAL_EVENT_PREFIX_DRIFT")
    changes = [name for name in (BOOK, EVENTS) if original[name] != books[name]]
    if not changes:
        return None
    path = DAY_ROOT / "adoption_candidate/FINAL_READBACK.json"
    if day is None or not path.is_file():
        raise Pending("CURRENT_THREE_BOOKS_MOVED_REQUIRES_EXACT_INTERVENING_FORMAL_READBACK")
    receipt = read(path)
    day_events = receipt["formal_events"]
    need(receipt["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and receipt["scope"] == DAY_SCOPE
         and receipt["native_wait"] == day["parent"] and receipt["same_inode_release"] == day["release"]
         and receipt["counts"] == DAY_COUNTS and receipt["formal_books"] == books
         and {key: [state[key]["accepted_bucket_years"], state[key]["accepted_keys"]] for key in DAY_COUNTS} == DAY_COUNTS
         and len(day_events) == 2 and all(events.count(item) == 1 for item in day_events)
         and (receipt["key_total_this_pair"], receipt["sample_total_this_pair"], receipt["repeat_added"]) == (94065, 1536, 0),
         "EXACT_DAY02_MONTH33_FORMAL_BOOK_ADVANCE_REQUIRED")
    order(day["closed_at"], receipt["at"])
    return {"ref": pin(path), "formal_at": receipt["at"]}


def predecessor():
    start = transition()
    live = inode()
    fiscal_path = O.ADOPT / "FINAL_READBACK.json"
    if not fiscal_path.is_file():
        if (O.BOARD / "WAIT.json").is_file():
            ended = read(O.BOARD / "WAIT.json")
            need(ended["scope"] == O.FISCAL_SCOPE and ended["source"] == "ACTUAL_PARENT_WAIT" and zero(ended["native_exit"]),
                 "ACTUAL_WAVE27_NATIVE_FAILURE_PRESERVED")
        raise Pending("WAIT_ACTUAL_WAVE27_FORMAL130_AND_SAME_INODE_RELEASE_BEFORE_CROSS016_024")
    books = {name: pin(O.BOOKS / name) for name in (BOOK, EVENTS, INDEX)}
    state = exact(books[BOOK], O.BOOKS / BOOK)
    index = exact(books[INDEX], O.BOOKS / INDEX)
    events = [json.loads(row) for row in (O.BOOKS / EVENTS).read_bytes().splitlines()]
    fiscal = C.fiscal_custody(state, events, index, {"fiscal_index": books[INDEX]}, live)
    need(fiscal["formal"] == pin(fiscal_path), "WAVE27_FORMAL_PIN_CHANGED")
    prior = verify_technical_wave27()
    need(prior["wave27_formal"] == fiscal["formal"] and prior["wave27_same_inode_release"] == fiscal["same_inode_release"]
         and prior["wave27_actual_post"] == fiscal["actual_formal_wait"] and prior["shared_inode"] == live,
         "WAVE27_ORIGINAL_SINGLE_TECH_AND_CROSS_VERIFIERS_DISAGREE")
    cross = cross_after_wave27(live, fiscal, start)
    day = day_after_wave27(live, fiscal, cross)
    day_formal = books_with_actual_native_release(exact(fiscal["formal"], fiscal_path), books, state, events, day)
    latest_kind = "DAY02_MONTH33" if day else "CROSS016_024" if cross else "WAVE27"
    latest = day or cross or {"release": fiscal["same_inode_release"], "closed_at": fiscal["released_at"]}
    floors = [fiscal["formal_at"], prior["minimum_new_slot_start"], latest["closed_at"]]
    if cross and "transition_written_at" in cross:
        floors.append(cross["transition_written_at"])
    if day_formal:
        floors.append(day_formal["formal_at"])
    floor = max(floors, key=timestamp)
    need(books == {n:pin(O.BOOKS / n) for n in books} and inode() == live
         and not (O.PROJECT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work/active.json").exists(),
         "LATEST_PREDECESSOR_BOOKS_OR_SHARED_INODE_CHANGED")
    return {"shared_inode": live, "wave27": fiscal, "prior_technical_release": prior["older_tech_pair_release"],
            "cross016_024": cross, "day02_month33": day,
            "day02_month33_formal_if_present": day_formal, "current_books": books, "latest_required_owner": latest_kind,
            "latest_required_same_inode_release": latest["release"], "latest_required_release_at": latest["closed_at"],
            "minimum_new_slot_start": floor}


def preview_idle():
    now = inode()
    opened = C.observe(now)
    if opened:
        raise Pending("WAIT_REAL_PRODUCTION_INODE_OPENERS:" + ",".join(map(str, opened)))
