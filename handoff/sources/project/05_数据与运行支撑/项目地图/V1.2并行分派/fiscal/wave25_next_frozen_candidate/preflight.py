"""Readonly D111/202004+202005 scope replay using the accepted Wave24 native preflight."""
from contextlib import closing
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sqlite3
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
W24 = HERE.with_name("wave24_readonly_candidate")
W24_PREFLIGHT_SHA = "096c32ae64c950d8702e42f5f6da3e353910a758728828a617be8329a6a48bee"
W24_RESULT_SHA = "1ceb4e3575010d90cb74e2c7b79e92328dae7b9bc3cff81e974ae82048afbd44"
spec = spec_from_file_location("_original_wave24_fiscal_readonly", W24 / "preflight.py")
older = module_from_spec(spec)
spec.loader.exec_module(older)
P, require, bound = older.P, older.P.require, older.bound
require(P.pin(W24 / "preflight.py")["sha256"] == W24_PREFLIGHT_SHA, "EXACT_PRIOR_READONLY_ENTRY_REQUIRED")
BASE = W24 / "adoption_candidate"
RUN = W24 / "attempt-001/run-001"
BOARD = W24 / "attempt-001/controller_launch"
GOAL = P.FACTOR / "Goal接手推进_2026-12-03"
QUEUE = GOAL / "fiscal_queue_v2"
OLD_ORACLE = GOAL / "fiscal_annual_overlap_full_audit"
CONTROL = older.CONTROL
SCOPE, PERIODS = "fiscal162.202004.202005", ["202004", "202005"]
PRIOR, NEXT = older.SCOPE, "fiscal162.202006.202007"
ID = "3ad5abbc5f4bae01cecf88e1e145989b74fef8570ffb7742d4acdb485d261a9f"
OLD_ID = "8d3a962d8322221e2bb3bb9f8dc433aaeef282c25873f74f37003999d74fc406"
MONTH = {"202004": (389610, "2020-04-30", "2020-05-01T20:00:01+00:00"),
         "202005": (389286, "2020-05-29", "2020-06-01T20:00:01+00:00")}
KEYS, SAMPLES = sum(item[0] for item in MONTH.values()), 5832
BASE_COUNTS = {"months": 124, "keys": 47742696}


def guard(event, args):
    P.guard(event, args)
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        require(path.suffix not in {".parquet", ".gz", ".npy"} or
                path.name == "qualification_axis.parquet" or "public_metadata_checkpoint" in path.parts,
                f"PREPARED_NUMERIC_OR_ORACLE_BODY_FORBIDDEN:{path}")
    if event == "subprocess.Popen":
        require(args[1] == ["lsof", "-nP", "-Fp", str(P.LOCK)],
                "ONLY_REAL_LOCK_DESCRIPTOR_OBSERVATION_SUBPROCESS")


def books_and_prior():
    require(not (older.JOURNAL / "active.json").exists(), "FORMAL_JOURNAL_ACTIVE_RETRY_READ")
    refs = {name: P.pin(CONTROL / name) for name in older.BOOKS}
    axis = bound(refs[older.BOOKS[0]])["FISCAL162_formal_axis_current"]
    accepted = axis["accepted_periods"]
    index = bound(refs[older.BOOKS[2]])
    count = {"months": len(accepted), "keys": axis["accepted_keys"]}
    require(count == BASE_COUNTS and len(set(accepted)) == count["months"],
            "FISCAL_BASELINE_NO_LONGER_EXACTLY_124")
    final_ref = P.pin(BASE / "FINAL_READBACK.json")
    final = bound(final_ref)
    formal = P.exact(BASE / "FORMAL_ACCEPTANCE.json", final["formal_receipt"])
    native = P.exact(BASE / "NATIVE_TERMINAL_READBACK.json", formal["actual_native_terminal"])
    controller_native = P.exact(BOARD / "NATIVE_TERMINAL_READBACK.json", final["native_readback"])
    launch = P.exact(BOARD / "LAUNCH.json", native["original_launch"])
    wait = P.exact(BOARD / "WAIT.json", final["native_wait"])
    release = P.exact(BOARD / "SAME_INODE_RELEASE.json", final["same_inode_release"])
    verified = P.exact(W24 / "attempt-001/VERIFICATION.json", native["production_verification"])
    reviewed = P.exact(BASE / "INDEPENDENT_REVIEW.json", final["independent_review"])
    posted = P.exact(BASE / "post-001/POST_WAIT.json", final["post_wait"])
    independent = bound(verified["check_report"])
    current_events = [row for line in (CONTROL / older.BOOKS[1]).read_bytes().splitlines()
                      if (row := json.loads(line)).get("task_id") in {PRIOR, SCOPE}
                      and row["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"]
    require(final["status"] == "WAVE24_FISCAL124_READBACK"
         and formal["status"] == "PASS_FISCAL_202002_202003_OFFICIAL"
         and final["scope"] == formal["scope"] == native["scope"] == reviewed["scope"] == verified["scope"] == PRIOR
         and (formal["official_months"], formal["official_keys"]) == (count["months"], count["keys"])
         and wait["source"] == posted["source"] == "ACTUAL_PARENT_WAIT"
         and type(wait["native_exit"]) is type(posted["exit"]) is int
         and wait["native_exit"] == posted["exit"] == native["parent_exit_code"] == 0
         and launch["pid"] == wait["pid"] and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and native["parent_actual_wait"] == release["native_parent_wait"] == final["native_wait"]
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["closed"] is release["acquired"] is True
         and release["production_verification"] == native["production_verification"]
         and native["release"] == final["same_inode_release"]
         and all(native[key] == controller_native[key] for key in (
             "scope", "parent_actual_wait", "production_verification", "native", "keys", "fixed_samples", "release"))
         and formal["original_journal_review"] == final["independent_review"]
         and verified["keys"] == formal["keys_this_pair"] == older.KEYS
         and verified["prespecified_samples"] == formal["samples_this_pair"] == SAMPLES
         and verified["prespecified_differences"] == 0 and independent["scope"] == PRIOR
         and set(independent["results"]) == {"202002", "202003"}
         and formal["strict_publication_pit_verified"] is False and verified["strict_publication_PIT_verified"] is False
         and current_events == [final["formal_event"]]
         and current_events[0]["accepted_keys"] == count["keys"] and current_events[0]["added_keys"] == older.KEYS
         and PRIOR in index["pairs"] and SCOPE not in index["pairs"] and set(PERIODS).isdisjoint(accepted),
         "EXACT_ACTUAL_WAVE24_A_B_OFFICIAL124_CHAIN_REQUIRED")
    phase_waits = {}
    for role in ("compute", "check"):
        info = native["native"][role]
        phase_wait = P.exact(RUN / (role + ".exit.json"), info["wait"])
        phase_launch = P.exact(RUN / (role + ".launch.json"), info["launch"])
        phase_identity = P.exact(RUN / (role + ".identity.json"), info["identity"])
        require(phase_wait["source"] == "OWN_SUBPROCESS_WAIT" and type(phase_wait["exit_code"]) is int
             and phase_wait["exit_code"] == info["exit_code"] == 0
             and phase_wait["pid"] == phase_launch["pid"] == phase_identity["pid"] == info["pid"]
             and phase_identity["ppid"] == info["ppid"] == wait["pid"]
             and phase_wait["argv_sha256"] == phase_launch["argv_sha256"], "WRONG_ACTUAL_WAVE24_NATIVE_PHASE")
        phase_waits[role] = {"pid": info["pid"], "wait": info["wait"], "exit": 0}
    sequence = [launch["at"], native["native"]["compute"]["exited"], native["native"]["check"]["exited"],
                wait["at"], release["closed_at"], posted["at"], final["at"]]
    times = [datetime.fromisoformat(value) for value in sequence]
    require(sorted(times) == times and all(value.utcoffset() is not None for value in times),
            "WAVE24_ACTUAL_COMPUTE_CHECK_POST_ORDER_DRIFT")
    return {"official": count, "books": refs, "months": set(accepted), "wave24_actual": {
        "final": final_ref, "formal": final["formal_receipt"], "native": final["native_readback"],
        "parent_wait": final["native_wait"], "compute_and_check": phase_waits, "post_wait": final["post_wait"],
        "same_inode_release": final["same_inode_release"], "formal_event": current_events[0],
        "intervening_book_digests_changed": [name for name in refs if refs[name] != final["formal_books"][name]]},
        "verification": verified, "lock": {k: release[k] for k in ("path", "device", "inode")}}


def original_queue(accepted):
    ready_ref = P.pin(QUEUE / "READY.json")
    ready = bound(ready_ref)
    current, original = (bound(ready[name]) for name in ("config", "original_config"))
    changed = ready["changed79"]
    order = [item["id"] for item in current["tasks"] if item["id"] in changed]
    old_order = [item["id"] for item in original["tasks"] if item["id"] in changed]
    first = next((key for key in order if set(key.split(".")[1:]).isdisjoint(accepted)), None)
    require(len(order) == len(set(order)) == 79 and order == old_order and order[44:47] == [PRIOR, SCOPE, NEXT]
         and first == SCOPE and all(set(item.split(".")[1:]) <= accepted for item in order[:45])
         and changed[SCOPE] == {"old": OLD_ID, "new": ID}, "EXACT_D111_NEXT_UNACCEPTED_QUEUE_GROUP_REQUIRED")
    task, = [item for item in current["tasks"] if item["id"] == SCOPE]
    with closing(sqlite3.connect((P.LIVE / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        row = dict(db.execute("SELECT * FROM tasks WHERE id=?", (SCOPE,)).fetchone())
    output, = map(Path, task["outputs"])
    orig_attempt = P.LIVE / "attempts" / SCOPE
    require((row["identity"], row["state"], row["phase"]) == (ID, "pending", "compute")
         and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
         and all(row[key] is None for key in ("pid", "claim_token", "receipt", "result_identity"))
         and task["resume_policy"] == "fresh_only" and task["max_attempts"] == 1 and task["dependencies"] == []
         and output == P.ADAPTER / "runs" / SCOPE and orig_attempt.resolve() == orig_attempt
         and output.resolve() == output and not output.exists() and not orig_attempt.exists(),
         "EXACT_FRESH_ORIGINAL_SCHEDULER_OWNER_REQUIRED")
    pins = [P.pin(Path(item["path"])) for item in task["inputs"]]
    require(all(item.items() <= pin.items() for item, pin in zip(task["inputs"], pins, strict=True)),
            "ORIGINAL_D111_INPUT_PIN_DRIFT")
    prior = P.pin(QUEUE / "ALL79_PREFLIGHT.json")
    result, = [r for r in bound(prior)["results"] if r["scope"] == SCOPE]
    require(result["keys"] == KEYS and result["ready"] == dict.fromkeys(PERIODS, pins[-1]),
            "PRIOR_ALL79_METADATA_PREFLIGHT_MISMATCH")
    return {"revision": ready_ref, "original_config": ready["original_config"], "fixed_config": ready["config"],
            "zero_based_index": 45, "queue_ordinal": 46, "adjacent_pairs": [PRIOR, SCOPE, NEXT],
            "first_not_formally_accepted": first, "native_task": task, "scheduler_row": row,
            "superseded_identity": OLD_ID, "metadata_inputs": pins, "original_attempt": str(orig_attempt),
            "original_output": str(output), "prior_all79_metadata": prior, "prior_all79_selected": result}


def historical_scope():
    # Compare production-owner paths and the original annual B candidate explicitly.
    # This pass only lists metadata and never opens historical Parquet or expected rows.
    day = OLD_ORACLE / "slice_202004_202006"
    files = sorted(entry.name for entry in day.iterdir())
    generated = P.pin(OLD_ORACLE / "202004_202006.native.json")
    old_phase = bound(generated)
    expected = P.pin(day / "expected_candidate/READY.json")
    old_b = bound(expected)
    require(files == ["NATIVE_DONE.json", "expected_candidate"]
         and old_b["status"] == "INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE"
         and old_phase["exit"] == 0 and old_b["pid"] == old_phase["pid"]
         and old_b["producer_result_opens"] == 0, "OLD_EXPECTATION_SCOPE_CLASSIFICATION_CHANGED")
    roots = (P.ADAPTER / "runs", P.LIVE / "attempts", P.FACTOR / "V1.2全量验收", HERE.parent, GOAL)
    hits = sorted({str(candidate) for folder in roots for candidate in folder.glob("*202004*") if candidate.is_dir()})
    hits += sorted({str(candidate) for folder in roots for candidate in folder.glob("*202005*")
                    if candidate.is_dir() and str(candidate) not in hits})
    require(not hits, "EXACT_WAVE25_OUTPUT_NAMED_OWNER_CANDIDATE_REQUIRES_REVIEW:" + repr(hits))
    return {"searched_direct_owner_roots": [str(root) for root in roots], "matching_output_owner_paths": hits,
            "old_annual_slice": str(day), "old_slice_contents": files, "old_B_native": generated,
            "old_B_state": expected, "old_B_PRODUCER_read_count": old_b["producer_result_opens"],
            "separate_annual_oracle_reused": True, "actual_pair_A_or_B_output_found": False}


def native():
    evidence_ref = P.pin(W24 / "FROZEN_PREFLIGHT.json")
    require(evidence_ref["sha256"] == W24_RESULT_SHA, "WAVE24_READSET_RESULT_CHANGED")
    earlier = bound(evidence_ref)
    anchor = bound(earlier["frozen_anchor"])
    params = {"SCOPE": SCOPE, "PERIODS": PERIODS, "KEYS": KEYS, "MONTH": MONTH}
    def rebind(fn):
        return FunctionType(fn.__code__, fn.__globals__ | params)
    licenses = rebind(older.license_refs)(earlier["B_metadata"]["approved_c119"])
    source = rebind(older.original_preflight)(anchor)
    require(source["A_metadata"]["frozen_members"] == earlier["A_metadata"]["frozen_members"]
         and source["B_metadata"] == earlier["B_metadata"]
         and source["A_metadata"]["source_body_reads"] == source["B_metadata"]["oracle_body_reads"] == 0,
         "SAME_WAVE24_D111_AND_ORIGINAL_2020_LICENSED_SOURCE_SET_REQUIRED")
    return evidence_ref, licenses, source


def main():
    sys.dont_write_bytecode = True
    sys.addaudithook(guard)
    previous = books_and_prior()
    queue = original_queue(previous.pop("months"))
    history = historical_scope()
    source_ref, licenses, source = native()
    observed = previous["verification"]["observed_approved_io"]
    ledger_ref = observed["compute_ledger"]
    ledger_records = [r for line in Path(ledger_ref["path"]).read_bytes().splitlines()
                      if (r := json.loads(line))["event"] == "PREPARED_RETURNED"]
    actual_members = {r["path"]: {key: r[key] for key in ("path", "bytes", "sha256")} for r in ledger_records}
    require(len(ledger_records) == len(actual_members) == 709
         and actual_members == {r["path"]: r for r in source["A_metadata"]["frozen_members"]}
         and P.pin(Path(ledger_ref["path"])) == ledger_ref
         and (observed["compute_prepared"], observed["compute_prepared_bytes"]) == (709, 350760923)
         and observed["raw_original_inputs"] == observed["compute_kernel_oracle_reads"] == 0,
         "ACTUAL_WAVE24_READ_LEDGER_DOES_NOT_MATCH_FROZEN_NEXT_PAIR")
    require(previous["books"] == {key: P.pin(CONTROL / key) for key in older.BOOKS}
         and not (older.JOURNAL / "active.json").exists(), "CURRENT_SHARED_BOOKS_MOVED_DURING_READ_RETRY")
    inode = older.check_inode(previous["lock"])
    print(json.dumps({"status": "WAVE25_READ_ONLY_NATIVE_PREFLIGHT_PASSED_NO_ISSUANCE",
                      "scope": SCOPE, "periods": PERIODS, "queue": queue, "history": history,
                      "official": previous["official"], "formal_books": previous["books"],
                      "wave24_actual": previous["wave24_actual"], "w24_actual_read_ledger": ledger_ref,
                      "w24_same_709_original_prepared_members": len(actual_members), "wave24_frozen_readback": source_ref,
                      "approved_existing_data": licenses, "shared_inode_observation": inode, "scope_keys": KEYS,
                      "fixed_samples": SAMPLES, "if_future_formal_acceptance": {"months": 126, "keys": 47742696 + KEYS},
                      "strict_publication_pit_confirmed": False, "current_vendor_subscription_verified": False,
                      "authorization_issued": False, "production_started": False, "formal_written": False,
                      "production_lock_opened": False, **source}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    require(__debug__ and len(sys.argv) == 1, "READ_ONLY_NO_ARGS")
    main()
