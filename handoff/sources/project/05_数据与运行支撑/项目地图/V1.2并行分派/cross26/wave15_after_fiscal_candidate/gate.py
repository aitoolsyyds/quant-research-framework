"""Read-only custody checks for the Wave22 fiscal predecessor and Cross26 frozen next segment."""

from datetime import datetime
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
WAVE14 = HERE.with_name("wave14")
LANES = HERE.parents[1]
FISCAL = LANES / "fiscal/wave22_controller"
ADOPT = FISCAL / "adoption_candidate"
READ_ONLY = LANES / "selection/frozen_scope_progress_reaudit_candidate"
SCOPE, SEGMENT = "cross26.00.2016", "160_168"
TASK = f"{SCOPE}.segment.{SEGMENT}"
FISCAL_SCOPE = "fiscal162.201910.201911"
ORDER = [FISCAL_SCOPE, TASK]
OFFSETS, KEYS, SAMPLES = [160, 168], 16640, 14
PREFIX_KEYS, PREFIX_SAMPLES = 161226, 190
BOOK_NAMES = ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")

sys.path.insert(0, str(WAVE14))
try:
    import close_after_cross as previous_close
finally:
    sys.path.remove(str(WAVE14))
board, base, prior = previous_close.board, previous_close.board.base, previous_close.board.prior
need, pin, doc, publish = board.need, board.pin, board.doc, board.publish
clock, adapt = board.previous.clock, board.previous.adapt


def lock_shape(row):
    return {name: row[name] for name in ("path", "device", "inode")}


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def present(path, label):
    if not path.is_file():
        raise prior.NotReady(label)
    return pin(path)


def exact(path, ref):
    need(path.resolve() == path and ref == pin(path), f"CANONICAL_RECEIPT_DRIFT:{path.name}")
    result = doc(ref)
    need(ref == pin(path), f"RECEIPT_CHANGED_WHILE_READING:{path.name}")
    return result


def zero(value):
    return type(value) is int and value == 0


def close_proof(ref, expected, wait_ref, proof_ref, wait_at, field="verification"):
    closed = doc(ref)
    need(lock_shape(closed) == expected and closed["native_parent_wait"] == wait_ref and closed[field] == proof_ref
         and closed["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and closed["acquired"] is closed["closed"] is True
         and clock(wait_at) <= clock(closed["acquired_at"]) <= clock(closed["closed_at"]),
         "ACTUAL_EXCLUSIVE_SAME_INODE_CLOSE_REQUIRED")
    return closed["closed_at"]


def latest_wave14():
    lock, wait, wait_ref, output_ref = previous_close.read_success(WAVE14, board.TASK, board.KEYS, board.SAMPLES)
    closed = present(previous_close.RELEASE, "WAIT_FOR_WAVE14_ACTUAL_SAME_INODE_CLOSE")
    closed_at = close_proof(closed, lock, wait_ref, output_ref, wait["at"])
    result = doc(output_ref)
    need(result["isolated_combined_keys"] == PREFIX_KEYS and result["isolated_combined_state_samples"] == PREFIX_SAMPLES
         and result["formal_credit"] == result["finite_numeric_samples"] == 0 and not result["whole_year_complete"],
         "WRONG_WAVE14_FROZEN_PREFIX")
    return result, {"result": output_ref, "wait": wait_ref, "release": closed,
                    "lock": lock, "closed_at": closed_at}


def formal_shape(formal, repeat):
    need(formal["status"] == "PASS_FISCAL_201910_201911_OFFICIAL"
         and formal["scope"] == formal["task"] == FISCAL_SCOPE and formal["added"] == [FISCAL_SCOPE]
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (779868, 5832)
         and (formal["official_months"], formal["official_keys"]) == (120, 46181664)
         and (repeat["official_months"], repeat["official_keys"]) == (120, 46181664)
         and zero(formal["repeat_added"]) and zero(repeat["repeat_added"]) and repeat["added"] == []
         and repeat["read_back_three_books"] is True, "EXACT_WAVE22_FISCAL120_FORMAL_SCOPE_REQUIRED")


def active_fiscal_attempt():
    attempts = ("attempt-001", "attempt-002")
    finals = [name for name in attempts if (FISCAL / f"{name}-finish/FINAL_READBACK.json").is_file()]
    if not finals:
        for attempt in attempts:
            board = FISCAL / "native_candidate" / attempt / "controller_launch"
            if (board / "WAIT.json").is_file() and not (FISCAL / "native_candidate/attempt-002").exists():
                wait = doc(pin(board / "WAIT.json"))
                if not zero(wait["native_exit"]):
                    raise prior.NotReady("PRESERVE_NONZERO_WAVE22_NATIVE_ATTEMPT_AWAIT_AUTHORIZED_RECOVERY")
        raise prior.NotReady("WAIT_FOR_WAVE22_ACTUAL_FINAL_FISCAL120_READBACK")
    need(len(finals) == 1, "MULTIPLE_WAVE22_FORMAL_ATTEMPT_OWNERS")
    return finals[0]


def post_wait(diary, attempt, formal_ref):
    parent = diary / "POST_WAIT.json"
    parent_ref = present(parent, "WAIT_FOR_WAVE22_ACTUAL_FORMAL_PARENT_WAIT")
    wait = exact(parent, parent_ref)
    launch = exact(diary / "POST_LAUNCH.json", wait["launch"])
    intent = exact(diary / "POST_INTENT.json", wait["intent"])
    binding, review = pin(ADOPT / "ADOPTION_BINDING.json"), pin(ADOPT / "INDEPENDENT_REVIEW.json")
    expected = [sys.executable, "-B", str(ADOPT / "adopt.py"), attempt, "post", binding["sha256"], review["sha256"]]
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["exit"]) and wait["pid"] == launch["pid"]
         and launch["intent"] == wait["intent"] and intent["argv"] == expected
         and clock(intent["at"]) <= clock(launch["at"]) <= clock(wait["at"])
         and wait["stdout"] == pin(diary / "post.stdout") and wait["stderr"] == pin(diary / "post.stderr"),
         "WAVE22_EXACT_SUCCESSFUL_FORMAL_CHILD_WAIT_REQUIRED")
    raw = (diary / "post.stdout").read_bytes()
    need(sha256(raw).hexdigest() == wait["stdout"]["sha256"], "WAVE22_FORMAL_CHILD_OUTPUT_CHANGED")
    result = json.loads(raw.strip().splitlines()[-1])
    need(result == formal_ref or result.get("receipt") == formal_ref, "WAVE22_FORMAL_CHILD_OUTPUT_WRONG_RECEIPT")
    return parent_ref, wait["at"]


def check_books(formal, proof):
    journal = prior.FACTOR / "本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work/active.json"
    if journal.exists():
        raise prior.NotReady("WAIT_FOR_ACTIVE_FORMAL_THREE_BOOK_TRANSACTION")
    paths = {name: prior.OFFICIAL / name for name in BOOK_NAMES}
    refs = {name: pin(path) for name, path in paths.items()}
    progress, index = [exact(paths[name], refs[name]) for name in (BOOK_NAMES[0], BOOK_NAMES[2])]
    event_path = paths[BOOK_NAMES[1]]
    events = event_path.read_bytes()
    need(sha256(events).hexdigest() == refs[BOOK_NAMES[1]]["sha256"], "FORMAL_EVENT_BOOK_DRIFT")
    row, = [entry for line in events.splitlines()
            if (entry := json.loads(line)).get("event") == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
            and entry.get("task_id") == FISCAL_SCOPE]
    fiscal = progress["FISCAL162_formal_axis_current"]
    indexed = index["pairs"][FISCAL_SCOPE]
    need(formal["formal_index"] == refs[BOOK_NAMES[2]] and len(fiscal["accepted_periods"]) == 120
         and fiscal["accepted_keys"] == 46181664 and row["accepted_keys"] == 46181664
         and row["added_keys"] == indexed["structure_keys"] == 779868
         and row["prespecified_numeric_cases"] == indexed["prespecified_numeric_cases"] == 5832
         and row["periods"] == list(indexed["months"]) == ["201910", "201911"]
         and all(m["keys"] == 389934 and m["prespecified_numeric_cases"] == 2916 for m in indexed["months"].values())
         and indexed["recovery"] == row["standalone_recovery"]
         and indexed["recovery"]["verification"] == proof["verification"]
         and SCOPE not in progress[prior.AXIS]["accepted_scopes"]
         and refs == {name: pin(path) for name, path in paths.items()} and not journal.exists(),
         "WAVE22_FORMAL120_THREE_BOOKS_OR_CROSS_SCOPE_DRIFT")
    return refs, row


def fiscal_custody():
    attempt = active_fiscal_attempt()
    native = FISCAL / "native_candidate" / attempt
    diary = FISCAL / f"{attempt}-finish"
    final_path = diary / "FINAL_READBACK.json"
    final_ref = pin(final_path)
    final = exact(final_path, final_ref)
    formal_ref = final["formal_receipt"]
    formal = exact(ADOPT / "FORMAL_ACCEPTANCE.json", formal_ref)
    formal_shape(formal, final["repeat"])
    custody = load(ADOPT / "custody.py", "_cross160_wave22_custody")
    proof = custody.native_chain(custody.Scope(native))
    adopted_terminal = exact(ADOPT / "NATIVE_TERMINAL_READBACK.json", formal["actual_native_terminal"])
    need(final["status"] == "WAVE22_FISCAL120_READBACK" and final["scope"] == FISCAL_SCOPE
         and final["repeat"]["receipt"] == formal_ref and final["parent_wait"] == proof["wait"]
         and final["terminal"] == proof["native_readback"]
         and adopted_terminal["parent_actual_wait"] == proof["wait"]
         and adopted_terminal["production_verification"] == proof["verification"]
         and adopted_terminal["release"] == proof["release"], "WAVE22_FINAL_FORMAL_AND_NATIVE_OWNER_DRIFT")
    wait_ref, posted_at = post_wait(diary, attempt, formal_ref)
    refs, event = check_books(formal, proof)
    held = doc(proof["release"])
    need(clock(held["closed_at"]) <= clock(event["at"]) <= clock(formal["at"]) <= clock(posted_at),
         "WAVE22_FORMAL_EVENTS_PRECEDED_RELEASE_OR_FOLLOWED_PARENT_WAIT")
    return {"fiscal_scope": FISCAL_SCOPE, "attempt": attempt, "final": final_ref, "formal": formal_ref,
            "actual_formal_wait": wait_ref, "native": proof, "lock": lock_shape(held),
            "formal_books": refs, "formal_event": event, "coordinator_start_after": posted_at}


def availability(expected, live, allowed=()):
    need(lock_shape(live) == expected, "ORIGINAL_SHARED_PRODUCTION_INODE_REPLACED")
    if set(live["observed_open_pids"]) - set(allowed):
        raise prior.NotReady("WAIT_FOR_EXISTING_PRODUCTION_DESCRIPTOR_OWNER")
    return live


def predecessors(allow_self=False):
    fiscal = fiscal_custody()
    _, retained = latest_wave14()
    native_wait = doc(fiscal["native"]["wait"])
    need(retained["lock"] == fiscal["lock"] and clock(retained["closed_at"]) < clock(native_wait["at"]),
         "WAVE14_AND_WAVE22_ACTUAL_INODE_OR_TIME_CHAIN_DRIFT")
    live = availability(fiscal["lock"], prior.lock_state(), {os.getpid()} if allow_self else ())
    return {"prior_cross": retained, "fiscal": fiscal, "coordinator_start_after": fiscal["coordinator_start_after"]}, live


def preflight(owner):
    audit = load(READ_ONLY / "audit.py", "_cross160_original_read_only_candidate")
    progress = doc(pin(prior.OFFICIAL / BOOK_NAMES[0]))
    actual = audit.next_cross(progress[prior.AXIS])
    sealed = doc(pin(READ_ONLY / "NEXT_BATCH.json"))
    need(all(actual[k] == sealed[k] for k in actual) and actual["candidate"] == TASK
         and actual["candidate_keys"] == KEYS and actual["candidate_state_samples"] == SAMPLES,
         "EXACT_CROSS160_FROZEN_PROOF_DRIFT")
    origin = doc(actual["original_plan"])
    return base.rebind(origin, owner), actual


def prefix():
    result, _ = latest_wave14()
    return board.prefix() + [(doc(result["queue"])["jobs"][-1], result["completion"])]


def validate_prefix(queue, rows):
    need(rows == prefix() and len(rows) == 10, "EXACT_TEN_SUCCESSFUL_CROSS_SEGMENTS")
    proofs = board.validate_prefix(queue, rows[:-1])
    job, completion = rows[-1]
    group = doc(completion)["validated_group"]
    current = base.ORIGINAL.validated_job(queue, job, group)
    result, _ = latest_wave14()
    report = doc(current["partial_check"])
    need(current["pairs"] == result["files"] and current["keys"] == 16640 and report["differences"] == 0
         and report["independent_samples"] == 16 and report["states"] == {"HELD": 16640},
         "TENTH_ACTUAL_CROSS_SEGMENT_NATIVE_OR_FROZEN_STATES_DRIFT")
    proofs.append((group, current))
    need([offset for _, row in proofs for offset in row["offsets"]] == list(range(0, 160, 8))
         and sum(row["keys"] for _, row in proofs) == PREFIX_KEYS
         and sum(job["sample_count"] for job, _ in rows) == PREFIX_SAMPLES, "CROSS160_TEN_SEGMENT_TOTALS_DRIFT")
    return proofs
