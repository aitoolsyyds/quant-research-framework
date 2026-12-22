"""Validate real split native receipts and rehearse the unchanged ledger writer on a copy."""
from copy import deepcopy
from pathlib import Path
from tempfile import mkdtemp
import json
import sys

from check_batch import (HERE, ORDER, PIPE, SEGMENTS, Scope, checked, digest, doc,
                         exit_readback, module, need, pin, save)

PUBLISHER = PIPE / "validation/month61_annual_posting_v2/post.py"
PUBLISHER_SHA = "cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f"


def publisher():
    entry = checked({"path": str(PUBLISHER), "sha256": PUBLISHER_SHA})
    return module("_unchanged_annual_publisher", entry)


def native_exit(path, node, phase, attempt, mode):
    e = doc(path)
    need((e["phase"], e["attempt"], e["mode"], e["reconciled_orphan"]) ==
         (phase, attempt, mode, False), f"Unexpected native exit identity: {path}")
    actual = exit_readback(path, node, "command" if phase == "compute" else "check_command")
    return {"exit": actual["receipt"], "pid": actual["adapter_pid"], "wall_seconds": actual["seconds"]}


def build_record(s, writer):
    pre = doc(s.local / "PRECHECK.json")
    verified = doc(s.local / "VERIFIED.json")
    retained = pre["retained"]
    old = doc(checked(retained["original_node"]))
    runtime = doc(checked(retained["historical_runtime_node"]))
    node = doc(s.local / "NODE.json")
    binding = node["binding"]
    checked(binding["adapter"])
    need(node["identity"] == digest(binding)
         and binding["old_logical_identity"] == old["identity"]
         and binding["old_compute"] == retained["retained_compute_exit"]["receipt"]
         and binding["retained_node"] == retained["historical_runtime_node"]
         and binding["task"] == node["task"] and binding["check_attempt"] == s.check
         and node["task"]["id"] == old["task"]["id"] == s.id
         and node["task"]["outputs"] == old["task"]["outputs"] == [str(s.output)]
         and node["execution_scope"] == old["execution_scope"]
         and node["check_resource"] == runtime["check_resource"], "Wrong private runtime binding")

    compute = native_exit(s.compute_receipt, runtime, "compute", s.compute, s.mode)
    check = native_exit(s.receipts / "exit.json", node, "check", s.check, s.mode)
    receipt_pin = pin(s.receipts / "receipt.json")
    r = doc(checked(receipt_pin))
    full_ready = retained["production_ready"]
    need(verified["status"] == "PASS" and verified["B_raw_receipt"] == receipt_pin
         and verified["new_exit"]["receipt"] == check["exit"]
         and verified["retained_product"] == full_ready and checked(full_ready) == s.ready
         and not (s.prior / "receipt.json").exists() and not (s.prior / "exit.json").exists(),
         "Final independent check and exact historical layout disagree")

    inv, inv_pin = writer.shared.doc(writer.shared.INVENTORY, writer.shared.INV_SHA)
    row, = (x for x in inv["rows"] if (x["bucket"], x["year"]) == (s.bucket, s.year))
    need(row["route"] == "WAIT_B101_EXPECTATION_AND_ADOPTION" and row["overlay_keys"] == 0
         and not row["official_receipts"], "Unexpected frozen authorization or prior receipt")
    counts = {
        "structure": {"mode": "full", "checked": row["keys"], "expected": row["keys"], "differences": 0},
        "numeric": {"mode": "prespecified_sample", "checked": row["source_expectation_keys"],
                    "expected": row["source_expectation_keys"], "differences": 0},
    }
    scope = r["scope"]
    need(r["status"] == "passed" and r["complete"] is True and r["task_id"] == s.id
         and r["task_identity"] == old["identity"] and r["observed"]["counts"] == counts
         and (scope["family"], scope["bucket"], scope["year"]) == ("MONTH61", s.bucket, s.year)
         and scope["stage"] == "calculation_correctness_only" and scope["efficacy_authorized"] is False
         and scope["full_key_sha256"] == row["full_key_sha256"]
         and scope["sample_key_sha256"] == row["source_expectation_keys_sha256"]
         and r["comparison"]["passed"] is True
         and (r["comparison"]["abs"], r["comparison"]["rel"]) == (1e-12, 1e-10),
         "Independent receipt differs from frozen scope, coverage or tolerances")
    evidence = {str(checked(ref)): ref["sha256"] for ref in r["observed"]["pins"] + r["artifacts"]}
    for ref in (full_ready, compute["exit"]):
        need(evidence.get(ref["path"]) == ref["sha256"], "B receipt is missing production evidence")

    record = {
        "scope": s.id, "formal_keys": row["keys"], "independent_samples": row["source_expectation_keys"],
        "acceptance": receipt_pin, "inventory": inv_pin, "receipt": receipt_pin,
        "native": {"compute": compute, "check": check},
        "full_key_sha256": scope["full_key_sha256"], "sample_key_sha256": scope["sample_key_sha256"],
        "all_keys_independent_arithmetic": False, "effects": False,
    }
    if s.mode != "checkpoint":
        return record

    initial = doc(checked(retained["original_failed_attempts"]))
    old_failures = []
    for ref in initial["old_native_exits"]:
        e = doc(checked(ref))
        need(e["phase"] == "compute" and e["native_exit"] != 0, "Unexpected successful retained-prefix attempt")
        old_failures.append({"index": e["attempt"], "native_exit": e["native_exit"], "reason": e["reason"],
                             "seconds": e["wall_seconds"], "exit": ref})
    segments = retained["compute_segments"]
    need(segments[-1]["native"][0] == compute["exit"] and segments[-1]["ready"] == full_ready
         and [a["index"] for a in segments] == list(range(2, s.compute + 1))
         and initial["keys"] + sum(a["new_keys"] for a in segments) == row["keys"],
         "Segmented producer lineage does not cover the entire retained product")
    for segment in segments:
        for ref in segment["native"]:
            checked(ref)
    return record | {
        "native": {"compute_segments": segments, "check": check},
        "logical_compute_budget": retained["logical_compute_budget"],
        "original_failed_attempts": old_failures,
        "gc_runtime_binding": {
            "runtime_identity": runtime["identity"], "logical_identity": old["identity"],
            "initial_retained_keys": initial["keys"], "segmented_new_keys": sum(a["new_keys"] for a in segments),
            "terminal_compute": compute, "node": retained["historical_runtime_node"],
            "code_release": pin(SEGMENTS / "CODE_RELEASE.json"),
            "legacy_scheduler_status_changed": False,
        },
    }


def rehearse(writer, records, folder):
    shared, ledger = writer.shared, writer.L
    before = shared.snapshot(shared.CTL)
    ctl, journal = folder / "ledger_copy", folder / "transaction"
    ctl.mkdir()
    for name in ledger.NAMES:
        (ctl / name).write_bytes(before["raw"][name])
    scopes = [r["scope"] for r in records]
    initial = json.loads(before["raw"][ledger.PROGRESS])
    need(writer.changes(ctl, before, records)[0] == scopes, "Candidate already present or stale")
    interrupted = "WAVE5_COPY_AFTER_EVENTS_BEFORE_PROGRESS"

    def stop(name):
        if name == ledger.PROGRESS:
            raise RuntimeError(interrupted)

    try:
        writer.publish(ctl, records, work=journal, hook=stop)
    except RuntimeError as e:
        need(str(e) == interrupted and (journal / "active.json").is_file(), "Wrong copy-only interruption")
    else:
        raise AssertionError("Expected copy interruption")
    need((ctl / ledger.EVENTS).read_bytes() != before["raw"][ledger.EVENTS]
         and (ctl / ledger.PROGRESS).read_bytes() == before["raw"][ledger.PROGRESS], "Wrong copy commit boundary")

    recovered = writer.publish(ctl, records, work=journal)
    settled = shared.snapshot(ctl)
    need(recovered["added"] == [] and recovered["recovered"] == scopes and not (journal / "active.json").exists(),
         "Original journal did not recover requested batch")
    replay = writer.publish(ctl, records, work=journal)
    need(replay["added"] == [] and shared.snapshot(ctl) == settled, "Repeat changed copied ledger")
    for record in records:
        faulty = deepcopy(record)
        faulty["sample_key_sha256"] = "0" * 64
        try:
            writer.publish(ctl, [faulty], work=journal)
        except ValueError as exc:
            need(str(exc) == "ANNUAL_PRIOR_EVIDENCE_DRIFT", "Wrong conflicting record rejection")
        else:
            raise AssertionError("Changed evidence accepted")
        need(shared.snapshot(ctl) == settled, "Conflict changed the copied ledger")

    event_bytes = settled["raw"][ledger.EVENTS]
    old_events = before["raw"][ledger.EVENTS]
    need(event_bytes.startswith(old_events), "Old events changed on copy")
    events = [json.loads(line) for line in event_bytes[len(old_events):].splitlines()]
    need([e["evidence"] for e in events] == records and [e["slots"] for e in events] == [[s] for s in scopes]
         and all(e["event"] == writer.EVENT for e in events), "Readback event differs from candidate evidence")
    final = json.loads(settled["raw"][ledger.PROGRESS])
    axis0, axis1 = initial[shared.AXIS], final[shared.AXIS]
    need(axis1["accepted_bucket_years"] == axis0["accepted_bucket_years"] + len(records)
         and axis1["accepted_keys"] == axis0["accepted_keys"] + sum(r["formal_keys"] for r in records)
         and settled["raw"][ledger.INDEX] == before["raw"][ledger.INDEX]
         and {k:v for k,v in final.items() if k != shared.AXIS} == {k:v for k,v in initial.items() if k != shared.AXIS},
         "Monthly rollup or unrelated fields changed incorrectly")
    need(shared.snapshot(shared.CTL) == before, "Live snapshot changed during copy exercise")
    return {
        "formal_write": False, "source_before_after_equal": True, "exact_copy_readback": True,
        "original_journal_recovered": scopes, "replay_added": [], "conflict_rejection": "ANNUAL_PRIOR_EVIDENCE_DRIFT",
        "conflict_tested": scopes, "initial": axis0, "copied": axis1,
        "source_before_sha256": {name: ledger.sha(raw) for name, raw in before["raw"].items()},
        "settled_copy": {name: pin(ctl / name) for name in ledger.NAMES},
        "other_axes_and_index_unchanged": True, "publisher": pin(PUBLISHER),
    }


def main():
    args = sys.argv[1:]
    need(args and args[0] in {"record", "rehearse"}, "Use record or rehearse with optional explicit scopes")
    scopes = args[1:] or list(ORDER)
    need(len(scopes) == len(set(scopes)) and all(s in ORDER for s in scopes), "Use distinct known bucket-years")
    writer = publisher()
    records = [build_record(Scope(s), writer) for s in scopes]
    if args[0] == "record":
        print(json.dumps(records, ensure_ascii=False, sort_keys=True, indent=2))
        return
    folder = Path(mkdtemp(prefix="ledger-rehearsal-", dir=HERE))
    candidates = folder / "CANDIDATE_RECORDS.json"
    save(candidates, records)
    proof = rehearse(writer, records, folder)
    need([build_record(Scope(s), writer) for s in scopes] == records, "Candidate records are not reproducible")
    proof_file = folder / "TRANSACTION_PROOF.json"
    save(proof_file, proof | {"candidates": pin(candidates)})
    print(json.dumps({"candidates": pin(candidates), "proof": pin(proof_file)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
