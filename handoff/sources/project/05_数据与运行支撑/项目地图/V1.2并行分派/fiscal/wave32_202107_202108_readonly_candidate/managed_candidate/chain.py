"""Read the selected Wave31 → Cross080 → daily06/month31 handoff."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
FAMILY = HERE.parent
FISCAL = FAMILY.parent
LANES = FISCAL.parent
PAIR_HOME = LANES / "monthly/next_after_day908_month666_candidate"
PAIR_OWNER = PAIR_HOME / "managed_day06_month31_candidate"
PAIR_BOARD = PAIR_OWNER / "controller_runs/day06-month31-after-cross080-088"
CROSS_HOME = LANES / "cross26/wave22_2017_00_080_088_readonly_candidate/managed_candidate"
INPUT = HERE / "PREDECESSOR_INPUT.json"
DAY, MONTH = "other39-daily6.06.2024", "month61.31.2019"
AFTER = [[909, 54272544], [667, 19200299]]
PAIR_KEYS, PAIR_SAMPLES = (57936, 27206), (72, 1464)
SCOPE = "fiscal162.202107.202108"
CHAIN = ["fiscal162.202105.202106", "cross26.00.2017.segment.080_088", DAY, MONTH, SCOPE]


def load(name, path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("WAVE32_EXACT_ORIGINAL_SOURCE_REQUIRED:" + str(path))
    spec = spec_from_file_location(name, path)
    result = module_from_spec(spec)
    sys.modules[name] = result
    exec(compile(raw, str(path), "exec"), vars(result))
    return result


M = load("_wave32_original_next_joint_preview", PAIR_HOME / "preflight.py",
         "4dfd661d13a9bdc5039ed25bcaebd37416fc036debd72cac74d3ebc681cee0e8")
V, C = M.V, M.C
need, pin, exact, at_path, zero = V.need, V.pin, V.exact, V.at_path, V.zero
PAIR_STATES = {
    "daily": C.ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_cross080_06_2024/state/attempts" / DAY,
    "month": PAIR_OWNER / "branches" / MONTH / "native_state/attempts" / MONTH,
}


def role_paths(pin_value, path, name):
    candidate = Path(pin_value["path"])
    need(candidate.is_relative_to(path) and candidate.resolve() == candidate and candidate.name == name,
         "WAVE32_FOREIGN_SOURCE_OR_RECEIPT:" + name)
    return at_path(pin_value, candidate)


def historical_fiscal(inode, day_month, cross, running):
    # Preserve original native and formal child checks. After the joint post,
    # verify the old event bytes as a prefix and the unchanged fiscal index.
    original = V.Q.fiscal31_actual
    source = inspect.getsource(original)
    marker = "    live = {name: pin(C.CONTROL / name) for name in C.BOOK_NAMES}"
    end = '    return {"status": "ACTUAL_WAVE31_FISCAL138_SAME_INODE_AND_THREE_BOOKS_VERIFIED",'
    start, ending = source.index(marker), source.index(end)
    body = """    live = final["formal_books"]
    raw = (C.CONTROL / C.EVENTS).read_bytes()
    before = day_month["formal_books"][C.EVENTS]
    fiscal_events = raw[:live[C.EVENTS]["bytes"]]
    prefix, event_tail = fiscal_events[:before["bytes"]], fiscal_events[before["bytes"]:]
    index = exact(live[C.INDEX])
    need(len(fiscal_events) == live[C.EVENTS]["bytes"] and sha256(fiscal_events).hexdigest() == live[C.EVENTS]["sha256"]
         and len(prefix) == before["bytes"] and sha256(prefix).hexdigest() == before["sha256"]
         and [json.loads(line) for line in event_tail.splitlines()] == [event]
         and formal["formal_index"] == live[C.INDEX]
         and event["standalone_recovery"] == index["pairs"][F31_SCOPE]["recovery"]
         and pin(F31_FINAL) == final_ref, "WAVE32_FISCAL138_ORIGINAL_SINGLE_EVENT_PREFIX_REQUIRED")
"""
    env = vars(V.Q).copy()
    exec(compile(source[:start] + body + source[ending:], original.__code__.co_filename, "exec"), env)
    V.Q.fiscal31_actual = env["fiscal31_actual"]
    try:
        report, code = V.final_custody(inode, day_month, cross, running)
    finally:
        V.Q.fiscal31_actual = original
    need(code == 0, "WAVE32_NO_ACTUAL_FISCAL138_SUCCESS")
    return report


def check_append(base, books, entries):
    need(len(entries) == 2 and [event["slots"] for event in entries] == [[MONTH], [DAY]]
         and [event["event"] for event in entries] ==
         ["MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"],
         "WAVE32_EXACT_JOINT_EVENTS_AND_ORDER_REQUIRED")
    need((entries[0]["evidence"]["formal_keys"], entries[0]["evidence"]["independent_samples"]) ==
         (PAIR_KEYS[1], PAIR_SAMPLES[1]) and (entries[1]["keys"], entries[1]["samples"]) ==
         (PAIR_KEYS[0], PAIR_SAMPLES[0]), "WAVE32_EXACT_JOINT_FORMAL_KEY_SCOPE_REQUIRED")
    with (C.CONTROL / C.EVENTS).open("rb") as stream:
        end = base[C.EVENTS]["bytes"]
        prefix = stream.read(end)
        tail = stream.read(2**20)
        need(not stream.read(1), "WAVE32_EVENT_SUFFIX_TOO_LARGE")
    need(len(prefix) == end and sha256(prefix).hexdigest() == base[C.EVENTS]["sha256"]
         and tail == b"".join((json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n").encode() for row in entries)
         and books[C.INDEX] == base[C.INDEX], "WAVE32_POSTED_BOOKS_OR_EXACT_EVENT_SUFFIX_DRIFT")


def lane_receipt(lane, role, ref, name):
    need(lane in PAIR_STATES and role in ("compute", "check"), "WAVE32_UNKNOWN_JOINT_LANE_OR_PHASE")
    path = PAIR_STATES[lane] / f"{role}-001" / name
    need(ref["path"] == str(path) and path.resolve() == path,
         f"WAVE32_WRONG_JOINT_ORIGINAL_OWNER_PATH:{lane}:{role}:{name}")
    return at_path(ref, path)


def joint_lane(lane, phase, observed):
    expected = {"daily": (57936, 72), "month": (27206, 1464)}
    keys, samples = expected[lane]
    roles = ("compute", "check")
    need(set(phase["exits"]) == set(roles) and phase["receipt"] == observed["receipt"]
         and [phase["exits"][role] for role in roles] == observed["exits"]
         and observed["coverage"] == {"structure": {"mode": "full", "expected": keys, "checked": keys, "differences": 0},
                                      "numeric": {"mode": "prespecified_sample", "expected": samples,
                                                  "checked": samples, "differences": 0}},
         "WAVE32_ORIGINAL_JOINT_A_B_COUNTS_DRIFT:" + lane)
    for role in roles:
        child = lane_receipt(lane, role, phase["exits"][role], "exit.json")
        need(child["phase"] == role and zero(child["native_exit"]) and zero(child["supervisor_exit"]),
             "WAVE32_WRONG_JOINT_PHASE_TERMINAL:" + lane + ":" + role)
    lane_receipt(lane, "check", phase["receipt"], "receipt.json")


def joint_native(native_ref, fiscal_ref, inode):
    board = PAIR_BOARD
    native = at_path(native_ref, board / "NATIVE_TERMINAL_READBACK.json")
    wait_ref = native["actual_parent_wait"]
    wait = at_path(wait_ref, board / "WAIT.json")
    launch = at_path(wait["launch"], board / "LAUNCH.json")
    release_ref = native["same_inode_release"]
    release = at_path(release_ref, board / "SAME_INODE_RELEASE.json")
    result = at_path(native["original_result"], board / "RESULT.json")
    acquired = at_path(result["acquisition"], board / "LOCK_ACQUIRED.json")
    slot = at_path(pin(board / "JOINT_SLOT.json"), board / "JOINT_SLOT.json")
    request = at_path(slot["request"], board / "REQUEST.json")
    controller = Path(launch["argv"][4])
    need(native["status"] == "ACTUAL_PAIR_DAY06_MONTH31_RELEASED"
         and native["pair"] == [DAY, MONTH] and native["formal_write"] is False
         and wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
         and wait["pid"] == launch["pid"] == slot["controller_pid"] == acquired["pid"] == request["pid"]
         and wait["controller_result"] == native["original_result"]
         and controller == board.parent.parent / "controller.py"
         and launch["argv"][:8] == [str(V.VENV), "-I", "-B", "-u", str(controller), "parent", "--job", board.name]
         and slot["pair"] == request["pair"] == [DAY, MONTH] and slot["issuer_chat"] == C.ISSUER
         and slot["controller_identity"] == request["identity"]
         and slot["shared_lock"] == inode and slot["fiscal_formal"] == fiscal_ref
         and (acquired["lock"], acquired["device"], acquired["inode"]) == (inode["path"], inode["device"], inode["inode"])
         and V.O.closure(release, inode) and release["parent_actual_wait"] == wait_ref
         and release["pair_result"] == native["original_result"] and result["shared_fd_closed"] is True
         and wait["stdout"] == pin(board / "parent.stdout") and wait["stderr"] == pin(board / "parent.stderr"),
         "WAVE32_ACTUAL_JOINT_PARENT_OR_RELEASE_MISMATCH")
    V.O.parent(wait)
    need(set(native["original_A_B_phases"]) == set(result["business"]) == set(PAIR_STATES),
         "WAVE32_ORIGINAL_JOINT_LANE_SET_CHANGED")
    for lane in PAIR_STATES:
        joint_lane(lane, native["original_A_B_phases"][lane], result["business"][lane])
    return native, wait, launch, acquired, release


def joint_actual(document_ref, fiscal, cross, inode):
    final = role_paths(document_ref, PAIR_HOME, "FINAL_READBACK.json")
    joint_home = Path(document_ref["path"]).parent
    need(joint_home.name == "adoption_candidate", "WAVE32_WRONG_JOINT_ADOPTION_OWNER")
    native_ref = final["native_readback"]
    native, wait, launch, acquired, release = joint_native(native_ref, fiscal["formal"], inode)
    wait_ref, release_ref = native["actual_parent_wait"], native["same_inode_release"]
    post_ref = final["post_wait"]
    formal_wait = role_paths(post_ref, joint_home, "POST_WAIT.json")
    post_board = Path(post_ref["path"]).parent
    post_launch = at_path(formal_wait["launch"], post_board / "POST_LAUNCH.json")
    intent = at_path(post_launch["intent"], post_board / "POST_INTENT.json")
    stdout = C.pinned_raw(formal_wait["stdout"], post_board / "post.stdout")
    C.pinned_raw(formal_wait["stderr"], post_board / "post.stderr")
    reply = json.loads(stdout.strip().splitlines()[-1])
    formal = at_path(final["formal_post"], joint_home / "FORMAL_POST.json")
    grant = role_paths(final["formal_grant"], joint_home, Path(final["formal_grant"]["path"]).name)
    role_paths(grant["adoption_release"], joint_home, "RELEASE.json")
    need(grant["admission_source"] == pin(joint_home / "adopt.py"), "WAVE32_WRONG_JOINT_FORMAL_ADMISSION")
    entries, books = final["formal_events"], final["formal_books"]
    need(final["status"] == formal["status"] == reply["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
         and final["scope"] == formal["scope"] == grant["pair"] == [DAY, MONTH] and formal["formal_write"] is True
         and final["counts"] == formal["counts"] == dict(zip((C.DAY_AXIS, C.MONTH_AXIS), AFTER, strict=True))
         and (final["key_total_this_pair"], final["sample_total_this_pair"], final["repeat_added"]) ==
         (sum(PAIR_KEYS), sum(PAIR_SAMPLES), 0)
         and final["fiscal_final"] == fiscal["formal"] and final["native_wait"] == formal["parent_actual_wait"] == wait_ref
         and final["same_inode_release"] == formal["same_inode_release"] == release_ref
         and final["native_result"] == formal["pair"] == native["original_result"]
         and all(final["cross_predecessor"][key] == cross[key] for key in
                 ("parent_wait", "terminal", "release", "native_phases", "independent_readback"))
         and grant["issuer_chat"] == C.ISSUER and grant["books"] == fiscal["books"] == grant["evidence"]["formal_three_books_before"]
         and intent["grant"] == final["formal_grant"]
         and formal_wait["source"] == "ACTUAL_PARENT_WAIT" and zero(formal_wait["native_exit"])
         and post_launch["source"] == "ACTUAL_CHILD_LAUNCH" and formal_wait["pid"] == post_launch["pid"]
         and reply["formal_post"] == final["formal_post"] and zero(reply["repeat_added"])
         and final["at"] == formal_wait["at"] and entries == formal["events"],
         "WAVE32_EXACT_JOINT_ORIGINAL_FORMAL_PARENT_REQUIRED")
    V.O.timestamps(exact(cross["release"])["closed_at"], launch["at"], acquired["at"], wait["at"],
                   release["acquired_at"], release["closed_at"], intent["at"], post_launch["at"],
                   *[entry["at"] for entry in entries], formal_wait["at"])
    live = {name: pin(C.CONTROL / name) for name in C.BOOK_NAMES}
    need(live == books, "WAVE32_LIVE_JOINT_THREE_BOOKS_DIFFER")
    check_append(fiscal["books"], live, entries)
    progress = at_path(live[C.PROGRESS], C.CONTROL / C.PROGRESS)
    axes = [(progress[name]["accepted_bucket_years"], progress[name]["accepted_keys"]) for name in (C.DAY_AXIS, C.MONTH_AXIS)]
    fiscal_axis = progress[C.AXIS]
    need([list(axis) for axis in axes] == AFTER and
         (len(fiscal_axis["accepted_periods"]), fiscal_axis["accepted_keys"]) == (138, 53643870)
         and live == {name: pin(C.CONTROL / name) for name in C.BOOK_NAMES}, "WAVE32_EXACT_138_909_667_REQUIRED")
    return {"formal": document_ref, "formal_books": live, "post_wait": post_ref,
            "actual_native": native_ref, "actual_native_wait": wait_ref, "actual_same_inode_release": release_ref,
            "formal_at": final["at"]}


def selected():
    # Missing upstreams are a wait. Entries supplied early are never consumed.
    wait = V.Q.fiscal31_pending()
    if wait:
        return {"status": wait[0]["status"], "wave31": wait[0]}, wait[1]
    fiscal_ref, fiscal, cross_ref, cross, release, inode = C.upstream()
    earlier_cross = V.Q.actual_cross(fiscal_ref, fiscal, cross_ref, cross, release, inode)
    old_pair = V.Q.current_pair_and_books(fiscal_ref, fiscal, cross, release, inode, after_fiscal=True)
    running = V.retry003(old_pair["formal_books"], inode, old_pair, earlier_cross)
    accepted_fiscal = historical_fiscal(inode, old_pair, earlier_cross, running)
    paths = {role: M.CROSS_ATTEMPT / name for role, name in
             (("parent_wait", "WAIT.json"), ("terminal", "NATIVE_TERMINAL_READBACK.json"), ("release", "SAME_INODE_RELEASE.json"))}
    if paths["parent_wait"].is_file():
        parent = at_path(pin(paths["parent_wait"]), paths["parent_wait"])
        need(parent["source"] == "ACTUAL_PARENT_WAIT" and (parent["scope"], parent["segment"]) == (V.SCOPE, V.SEGMENT)
             and zero(parent["native_exit"]), "WAVE32_ACTUAL_CROSS080_FAILED_PRESERVE")
    missing = {name: str(path) for name, path in paths.items() if not path.is_file()}
    if missing:
        return {"status": "WAIT_ACTUAL_CROSS080_NATIVE_TERMINAL", "missing": missing, "fiscal138": accepted_fiscal}, 75
    if not INPUT.is_file():
        return {"status": "WAIT_ORIGINAL_JOINT_909_667_AND_CONTROLLER_EVIDENCE_LOCATOR",
                "expected_locator": str(INPUT), "fiscal138": accepted_fiscal}, 75
    located = pin(INPUT)
    source = at_path(located, INPUT)
    need(set(source) == {"cross_independent", "joint_final"} and Path(source["joint_final"]["path"]).is_relative_to(PAIR_HOME),
         "WAVE32_EVIDENCE_LOCATOR_ONLY_NO_SIGNING_FIELDS")
    indep = source["cross_independent"]
    cross_readback, rc = M.cross_receipts(accepted_fiscal, paths, Path(indep["path"]), indep["sha256"])
    need(rc == 0 and cross_readback["independent_readback"] == indep, "WAVE32_ORIGINAL_CROSS_INDEPENDENT_REQUIRED")
    joint = joint_actual(source["joint_final"], accepted_fiscal, cross_readback, inode)
    need(pin(INPUT) == located, "WAVE32_LOCATOR_MOVED_DURING_READBACK")
    return {"status": "ACTUAL_SELECTED_FISCAL138_CROSS080_JOINT909_667_VERIFIED", "locator": located,
            "fiscal138": accepted_fiscal, "cross080": cross_readback, "joint": joint, "same_inode": inode}, 0


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "WAVE32_REQUIRE_ISOLATION")
    sys.addaudithook(C.safe_io)
    try:
        result, code = selected()
    except (AssertionError, KeyError, OSError, ValueError, TypeError, IndexError) as error:
        result, code = {"status": "WAVE32_REFUSED_PREDECESSOR_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(result | {"scope": SCOPE, "production_started": False, "production_lock_opened": False,
                              "issued": False, "formal_written": False}, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
