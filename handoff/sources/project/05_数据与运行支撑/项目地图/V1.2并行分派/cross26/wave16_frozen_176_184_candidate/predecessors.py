"""Require the actual technical twin and Fiscal122 three-book transaction before Cross176."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys

import preflight as frozen


HERE, TECH, FISCAL = frozen.HERE, frozen.TECH, frozen.WAVE23
ADOPTION = FISCAL / "adoption_candidate"
FINAL = ADOPTION / "FINAL_READBACK.json"
NATIVE = FISCAL / "attempt-001"
BOARD = NATIVE / "controller_launch"
RUN = NATIVE / "run-001"
FISCAL_SCOPE = "fiscal162.201912.202001"
EXPECTED = {"201912": 389286, "202001": 390582}
FISCAL_AFTER = (122, 46961532)
KEYS, SAMPLES = sum(EXPECTED.values()), 5832
EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
RELEASE = "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
PROBE = HERE / "probe.py"
TAG = "CROSS176_ORIGINAL_READBACK "
BOOKS = ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")
JOURNAL = frozen.FACTOR / "本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"


class Waiting(ValueError):
    pass


def need(value, label):
    if not value:
        raise ValueError(label)


def pin_required(path, reason):
    if not path.is_file():
        raise Waiting(reason)
    return frozen.pin(path)


def exact(path, ref):
    need(ref["path"] == str(path), "ORIGINAL_RECEIPT_ROLE_MISMATCH:" + path.name)
    return frozen.doc(ref)


def pin_doc(path, message):
    ref = pin_required(path, message)
    return ref, exact(path, ref)


def clock(val):
    at = datetime.fromisoformat(val)
    need(at.utcoffset() is not None, "ORIGINAL_RECEIPT_TIMEZONE_REQUIRED")
    return at


def ordered(*times):
    moments = list(map(clock, times))
    need(moments == sorted(moments), "CROSS176_TECHNICAL_FISCAL_PREDECESSOR_CLOCK_DRIFT")


def zero(value):
    return type(value) is int and value == 0


def inode(row):
    return {name: row[name] for name in ("path", "device", "inode")}


def exclusive(row, lock, wait, result, wait_at, *, result_field):
    need(inode(row) == lock and row["source"] == RELEASE and row["acquired"] is row["closed"] is True
         and row["native_parent_wait"] == wait and row[result_field] == result,
         "REAL_SAME_INODE_PREDECESSOR_RELEASE_REQUIRED")
    ordered(wait_at, row["acquired_at"], row["closed_at"])
    return row["closed_at"]


def original(role):
    reply = subprocess.run([sys.executable, "-I", "-B", str(PROBE), role], cwd=frozen.PROJECT,
                           capture_output=True, text=True, timeout=170, check=False)
    need(reply.returncode == 0, "ORIGINAL_PREDECESSOR_READBACK_REFUSED:" + reply.stderr.strip()[-2200:])
    lines = [line[len(TAG):] for line in reply.stdout.splitlines() if line.startswith(TAG)]
    need(len(lines) == 1, "ORIGINAL_PREDECESSOR_REPLAY_MISSING_OR_AMBIGUOUS")
    return json.loads(lines[0])


def technical(prior_cross):
    board = TECH / "controller_launch"
    wait_ref, wait = pin_doc(board / "NATIVE_WAIT.json", "WAITING_FOR_196483_196547_ACTUAL_PARENT")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"]),
         "TECHNICAL196483_196547_ORIGINAL_PARENT_FAILED_PRESERVE")
    summary_ref, summary = pin_doc(board / "SUPPLEMENT_RESULT.json", "WAITING_FOR_196483_196547_INDEPENDENT_SUPPLEMENTS")
    release_ref, row = pin_doc(board / "SAME_INODE_RELEASE.json", "WAITING_FOR_196483_196547_SAME_INODE_RELEASE")
    need(summary["status"] == "PASS_BOTH_SUPPLEMENTS" and summary["native_wait"] == wait_ref
         and summary["same_inode_release"] == release_ref and summary["formal_credit_delta"] == 0
         and [item["native"] for item in summary["checks"]] == [196483, 196547]
         and all(zero(item["exit"]) for item in summary["checks"]),
         "ORIGINAL_TWIN_TECHNICAL_SUPPLEMENTS_NOT_SUCCESSFUL")
    lock = prior_cross["same_inode"]
    closed = exclusive(row, lock, wait_ref, summary["native_result"], wait["at"], result_field="native_result")
    observed = original("technical")
    state = observed["clock"]
    need(observed["cross"] == prior_cross and observed["technical"]["supplement"] == summary_ref
         and observed["technical"]["release"] == release_ref and observed["technical"]["proof"]["wait"] == wait_ref
         and state["lock"] == lock and state["natives"] == [196483, 196547]
         and state["released"] == closed and len(state["exits"]) == 5 and all(map(zero, state["exits"])),
         "TECHNICAL_SCOPE_OR_ORIGINAL_REPLAY_DRIFT")
    ordered(prior_cross["latest_at"], state["launched"], state["waited"], state["checked"], closed, state["finished"])
    phases = observed["actual_phases"]
    need([lane["native"] for lane in phases] == [196483, 196547]
         and all(len(lane["exits"]) == 7 for lane in phases), "TWIN_6_PLUS_B_ORIGINAL_TECHNICAL_PHASES_REQUIRED")
    return observed["technical"], state, phases


def native_fiscal(tech, technical_state):
    wait_ref, wait = pin_doc(BOARD / "WAIT.json", "WAITING_FOR_WAVE23_ORIGINAL_PARENT")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == FISCAL_SCOPE and zero(wait["native_exit"]),
         "ORIGINAL_WAVE23_PARENT_FAILED_PRESERVE")
    launch = exact(BOARD / "LAUNCH.json", wait["launch"])
    stage = exact(NATIVE / "STAGING.json", launch["staged"])
    order = exact(NATIVE / "CONTROLLER_ORDER.json", launch["order"])
    verify_ref, proof = pin_doc(NATIVE / "VERIFICATION.json", "WAITING_FOR_WAVE23_ORIGINAL_NUMERICAL_PROOF")
    release_ref, released = pin_doc(BOARD / "SAME_INODE_RELEASE.json", "WAITING_FOR_WAVE23_ORIGINAL_INODE_RELEASE")
    terminal_ref, terminal = pin_doc(BOARD / "NATIVE_TERMINAL_READBACK.json", "WAITING_FOR_WAVE23_NATIVE_FINAL_READBACK")
    lock = technical_state["lock"]
    closed = exclusive(released, lock, wait_ref, verify_ref, wait["at"], result_field="production_verification")
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
         and stage["scope"] == proof["scope"] == terminal["scope"] == terminal["wave23_scope"] == FISCAL_SCOPE
         and stage["periods"] == list(EXPECTED) and stage["predecessors"]["technical"] == tech
         and stage["predecessors"]["clocks"][2] == technical_state
         and stage["shared_lock"] == order["shared_lock"] == proof["shared_lock"] == terminal["published_under_same_inode"] == lock
         and terminal["release"] == release_ref and terminal["production_verification"] == verify_ref
         and terminal["parent_actual_wait"] == wait_ref and terminal["staging"] == launch["staged"]
         and terminal["order"] == launch["order"] and zero(terminal["parent_exit_code"])
         and terminal["keys"] == proof["keys"] == KEYS and terminal["fixed_samples"] == proof["prespecified_samples"] == SAMPLES
         and proof["verification_published_under_shared_flock"] is True and zero(proof["prespecified_differences"])
         and {month: stats["keys"] for month, stats in proof["structure"].items()} == EXPECTED
         and set(proof["independent_month_reports"]) == set(EXPECTED)
         and all(item["independent_cases"] == 2916 and zero(item["difference_count"])
                 for item in proof["independent_month_reports"].values())
         and set(proof["native"]) == {"compute", "check"} and terminal["native"] == proof["native"],
         "WAVE23_NATIVE_ACTUAL_PREDECESSOR_COUNTS_OR_LOCK_DRIFT")
    for role in ("compute", "check"):
        actual = proof["native"][role]
        row = exact(RUN / f"{role}.exit.json", actual["wait"])
        need(row["source"] == "OWN_SUBPROCESS_WAIT" and zero(row["exit_code"]) and zero(actual["exit_code"])
             and actual["ppid"] == wait["pid"] and actual["pid"] == row["pid"],
             "ORIGINAL_WAVE23_" + role.upper() + "_FAILED_OR_MISMATCHED")
    ordered(technical_state["finished"], launch["at"], proof["native"]["compute"]["started"],
            proof["native"]["compute"]["exited"], proof["native"]["check"]["started"],
            proof["native"]["check"]["exited"], wait["at"], closed)
    need(original("fiscal") == terminal_ref, "WAVE23_ORIGINAL_PHYSICAL_TERMINAL_REPLAY_DIFFERS")
    return {"wait": wait_ref, "release": release_ref, "verification": verify_ref, "terminal": terminal_ref,
            "closed_at": closed, "lock": lock}

def formal_books(final, native, formal):
    active = JOURNAL / "active.json"
    if active.exists():
        raise Waiting("WAVE23_FORMAL_THREE_BOOK_TRANSACTION_ACTIVE")
    refs = {name: frozen.pin(frozen.CONTROL / name) for name in BOOKS}
    need(refs == final["formal_books"] and refs[BOOKS[2]] == formal["formal_index"],
         "WAVE23_CURRENT_ORIGINAL_THREE_BOOKS_DO_NOT_MATCH_FINAL_READBACK")
    progress = exact(frozen.CONTROL / BOOKS[0], refs[BOOKS[0]])
    index = exact(frozen.CONTROL / BOOKS[2], refs[BOOKS[2]])
    events_path = frozen.CONTROL / BOOKS[1]
    events = events_path.read_bytes()
    rows = [row for line in events.splitlines()
            if FISCAL_SCOPE.encode() in line and (row := json.loads(line)).get("task_id") == FISCAL_SCOPE
            and row.get("event") == EVENT]
    need(len(rows) == 1 and rows[0] == final["formal_event"], "WAVE23_EXACTLY_ONE_ORIGINAL_FORMAL_EVENT_REQUIRED")
    row = rows[0]
    fiscal = progress["FISCAL162_formal_axis_current"]
    accepted = index["pairs"][FISCAL_SCOPE]
    need((len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == FISCAL_AFTER
         and (row["accepted_keys"], row["added_keys"], row["prespecified_numeric_cases"]) == (FISCAL_AFTER[1], KEYS, SAMPLES)
         and (accepted["structure_keys"], accepted["prespecified_numeric_cases"]) == (KEYS, SAMPLES)
         and row["periods"] == list(EXPECTED) == list(accepted["months"])
         and set(EXPECTED) <= set(fiscal["accepted_periods"])
         and {month: value["keys"] for month, value in accepted["months"].items()} == EXPECTED
         and all(value["prespecified_numeric_cases"] == 2916 for value in accepted["months"].values())
         and row["standalone_recovery"] == accepted["recovery"]
         and accepted["recovery"]["verification"] == native["verification"] and row["effects"] is False
         and frozen.SCOPE not in progress["OTHER39_cross26_formal_state_axis_current"]["accepted_scopes"]
         and refs == {name: frozen.pin(frozen.CONTROL / name) for name in BOOKS}
         and not active.exists(), "WAVE23_FORMAL122_COUNTS_ACTUAL_EVENT_OR_INDEX_DRIFT")
    return refs, row


def actual_post(final, formal_ref, process_identity):
    posts = [ADOPTION / attempt / "POST_WAIT.json" for attempt in ("post-001", "post-002")]
    for path in posts:
        if path.parent.exists() and not path.is_file():
            raise Waiting("ORIGINAL_WAVE23_FORMAL_POST_WAIT_PENDING_PRESERVE")
    candidates = [(path, exact(path, frozen.pin(path))) for path in posts if path.is_file()]
    successful = [(path, wait) for path, wait in candidates
                  if wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["exit"])]
    need(len(successful) == 1, "EXACTLY_ONE_ORIGINAL_WAVE23_FORMAL_PARENT_EXIT_ZERO_REQUIRED")
    path, wait = successful[0]
    if path == posts[1]:
        need(posts[0].is_file() and len(candidates) == 2 and candidates[0][1]["source"] == "ACTUAL_PARENT_WAIT"
             and type(candidates[0][1]["exit"]) is int and candidates[0][1]["exit"] != 0,
             "WAVE23_FORMAL_RECOVERY_MUST_PRESERVE_FIRST_ACTUAL_FAILURE")
    wait_ref = final["post_wait"]
    need(wait_ref == frozen.pin(path) and wait["scope"] == FISCAL_SCOPE and wait["role"] == "FORMAL_FISCAL_POST",
         "FINAL_WAVE23_FORMAL_WAIT_REF_OR_ROLE_MISMATCH")
    launch = exact(path.with_name("POST_LAUNCH.json"), wait["launch"])
    intent = exact(path.with_name("POST_INTENT.json"), wait["intent"])
    expected = [sys.executable, "-B", str(ADOPTION / "adopt.py"), "attempt-001", "post",
                final["adoption_binding"]["sha256"], final["independent_review"]["sha256"]]
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["pid"] == launch["pid"]
         and launch["identity"][0] == wait["pid"] and process_identity(wait["pid"]) != tuple(launch["identity"])
         and launch["scope"] == intent["scope"] == FISCAL_SCOPE and launch["role"] == intent["role"] == wait["role"]
         and launch["intent"] == wait["intent"] and launch["argv"] == intent["argv"] == expected
         and intent["binding"] == final["adoption_binding"] and intent["review"] == final["independent_review"]
         and intent["native_readback"] == final["native_readback"]
         and wait["stdout"] == frozen.pin(path.with_name("post.stdout"))
         and wait["stderr"] == frozen.pin(path.with_name("post.stderr")),
         "WAVE23_FORMAL_ACTUAL_CHILD_OR_NATIVE_OWNER_BINDING_DRIFT")
    out = path.with_name("post.stdout")
    lines = out.read_bytes().strip().splitlines()
    need(bool(lines) and frozen.pin(out) == wait["stdout"], "WAVE23_ORIGINAL_FORMAL_POST_OUTPUT_MISSING")
    response = json.loads(lines[-1])
    need(response == formal_ref or isinstance(response, dict) and response.get("receipt") == formal_ref,
         "WAVE23_FORMAL_PARENT_DID_NOT_RETURN_THE_ORIGINAL_FORMAL_RECEIPT")
    ordered(intent["at"], launch["at"], wait["at"], final["at"])
    return wait_ref, wait["at"]


def fiscal_formal(native, process_identity):
    ref, final = pin_doc(FINAL, "WAITING_FOR_WAVE23_FORMAL122_FINAL_READBACK")
    formal_ref = final["formal_receipt"]
    formal = exact(ADOPTION / "FORMAL_ACCEPTANCE.json", formal_ref)
    review = exact(ADOPTION / "INDEPENDENT_REVIEW.json", final["independent_review"])
    binding = exact(ADOPTION / "ADOPTION_BINDING.json", final["adoption_binding"])
    adopted = exact(ADOPTION / "NATIVE_TERMINAL_READBACK.json", formal["actual_native_terminal"])
    review_wait_ref, review_wait = pin_doc(ADOPTION / "REVIEW_PROCESS_WAIT.json",
                                          "WAITING_FOR_WAVE23_ACTUAL_INDEPENDENT_REVIEW_WAIT")
    marker = exact(ADOPTION / "REVIEW_INVOCATION.json", review_wait["invocation"])
    expected_review = [sys.executable, "-B", str(ADOPTION / "adopt.py"), "attempt-001", "review"]
    need(review_wait["source"] == "ACTUAL_PARENT_WAIT" and zero(review_wait["native_exit"])
         and marker["argv"] == expected_review and review_wait["stdout"] == frozen.pin(ADOPTION / "review.stdout")
         and review_wait["stderr"] == frozen.pin(ADOPTION / "review.stderr"),
         "WAVE23_ORIGINAL_INDEPENDENT_REVIEW_PARENT_WAIT_REQUIRED")
    need(final["status"] == "WAVE23_FISCAL122_READBACK"
         and final["scope"] == formal["scope"] == formal["task"] == FISCAL_SCOPE
         and formal["status"] == "PASS_FISCAL_201912_202001_OFFICIAL" and formal["added"] == [FISCAL_SCOPE]
         and zero(formal["repeat_added"]) and (formal["official_months"], formal["official_keys"]) == FISCAL_AFTER
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (KEYS, SAMPLES)
         and final["native_readback"] == native["terminal"] and final["native_wait"] == native["wait"]
         and final["same_inode_release"] == native["release"]
         and adopted["parent_actual_wait"] == native["wait"] and adopted["production_verification"] == native["verification"]
         and adopted["release"] == native["release"]
         and review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE23_EVIDENCE"
         and review["scope"] == binding["task_id"] == FISCAL_SCOPE and review["binding"] == final["adoption_binding"]
         and review["driver"] == frozen.pin(ADOPTION / "adopt.py")
         and review["original_terminals"] == formal["actual_native_terminal"] and zero(review["official_added"])
         and formal["original_journal_review"] == final["independent_review"]
         and binding["verification"] == native["verification"] and binding["terminal"] == formal["actual_native_terminal"],
         "EXACT_WAVE23_NATIVE_REVIEW_AND_FORMAL122_RECEIPT_REQUIRED")
    actual_wait, posted = actual_post(final, formal_ref, process_identity)
    refs, event = formal_books(final, native, formal)
    ordered(native["closed_at"], marker["at"], review_wait["at"], event["at"], formal["at"], posted, final["at"])
    return {"final": ref, "formal": formal_ref, "actual_review_wait": review_wait_ref,
            "actual_formal_wait": actual_wait, "formal_books": refs,
            "formal_event": event, "native": native, "coordinator_start_after": final["at"]}


def ready(prior_cross, process_identity):
    tech, technical_state, phases = technical(prior_cross)
    # A missing formal receipt is a wait, even when actual Wave23 A/B and release already exist.
    # Native failures are preserved as soon as the actual native wait file appears.
    if not FINAL.is_file():
        wait = BOARD / "WAIT.json"
        if wait.is_file():
            row = exact(wait, frozen.pin(wait))
            need(row["source"] == "ACTUAL_PARENT_WAIT" and zero(row["native_exit"]),
                 "ORIGINAL_WAVE23_PARENT_FAILED_PRESERVE")
        raise Waiting("WAITING_FOR_WAVE23_FORMAL122_FINAL_READBACK")
    native = native_fiscal(tech, technical_state)
    formal = fiscal_formal(native, process_identity)
    code = {path.name: frozen.pin(path) for path in (Path(__file__).resolve(), PROBE)}
    return {"technical": tech, "technical_native_phases": phases, "fiscal": formal, "lock": native["lock"],
            "handoff_code": code,
            "coordinator_start_after": formal["coordinator_start_after"]}
