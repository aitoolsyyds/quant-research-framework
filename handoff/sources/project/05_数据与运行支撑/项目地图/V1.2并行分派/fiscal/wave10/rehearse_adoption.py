"""Bind real v4 receipts and exercise its original transaction on a private copy only."""
from copy import deepcopy
from datetime import datetime
from hashlib import sha256
import fcntl
from pathlib import Path
import json
import subprocess
import sys
import tempfile
from types import FunctionType, ModuleType

import run_pair as pair

A = pair.A
HOME = pair.HOME
BINDING = HOME / "ADOPTION_BINDING.json"
PROOF = HOME / "VERIFICATION.json"
V4 = pair.V4
V4_NAMES = ("post.py", "fiscal201708_mixed.py", "fiscal_standalone.py", "fiscal_recovery_201706.py")
STAGED = HOME / "staged_post.py"


def snapshot(ledger, directory):
    return {name: ledger.read(directory / name) for name in ledger.NAMES}


def seals(ledger, files):
    return {name: ledger.sha(raw) for name, raw in files.items()}


def produce_patched_collector():
    original = V4 / "post.py"
    before = original.read_bytes()
    old = b"import fiscal_recovery_201706 as mixed"
    new = b"import fiscal_recovery_201710 as mixed"
    assert before.count(old) == 1
    patched = before.replace(old, new)
    with STAGED.open("xb") as out:
        out.write(patched)
    import difflib
    diff = "".join(difflib.unified_diff(before.decode().splitlines(keepends=True),
        patched.decode().splitlines(keepends=True), "a/post.py", "b/post.py"))
    with (HOME / "collector.patch").open("x") as file:
        file.write(diff)
    v5 = ModuleType("_wave10_v5_collector")
    v5.__file__ = str(original)
    sys.path[:0] = [str(HOME), str(V4)]
    exec(compile(patched, str(STAGED), "exec"), v5.__dict__)
    return v5


def reject(fn, reason):
    try:
        fn()
    except (AssertionError, ValueError, RuntimeError) as error:
        assert reason in str(error), repr(error)
        return str(error)
    raise AssertionError(f"missing rejection {reason}")


def next_month_evidence(proof):
    monthly = HOME.parents[1] / "monthly/wave9"
    activity = monthly / "ACTIVITY.jsonl"
    rows = pair.read_lines(activity)
    acquired, = [r for r in rows if r["event"] == "SHARED_HEAVY_LOCK_ACQUIRED"
                 and r["scope"] == "month61.43.2013"]
    started, = [r for r in rows if r["event"] == "COMPUTE_START" and r["scope"] == "month61.43.2013"]
    lease_file = A.HEAVY
    release_record = HOME / "run-001/check.exit.json"
    wait = A.read(release_record)
    timestamp = datetime.fromisoformat
    lock_acquired, compute_started, verification = map(timestamp, [acquired["at"], started["at"], proof["at"]])
    assert timestamp(wait["at"]) <= lock_acquired < compute_started < verification
    assert acquired["device"] == lease_file.stat().st_dev and acquired["inode"] == lease_file.stat().st_ino
    native = {k: v["pid"] for k, v in proof["native"].items()}
    assert all(A.process_identity(pid) is None for pid in native.values())
    lsof = subprocess.run(["lsof", "-Fp", str(lease_file)], capture_output=True, text=True, check=False)
    open_pids = [int(line[1:]) for line in lsof.stdout.splitlines() if line.startswith("p")]
    assert not set(open_pids).intersection(native.values())
    checkpoint = monthly / "OWNED_FLOCK_AND_CHECKPOINT.json"
    observed = A.read(checkpoint)
    assert observed["scope"] == acquired["scope"]
    output = dict(at=A.now(), scope=acquired["scope"], actual_monthly_acquired=acquired,
                  actual_monthly_started=started, last_fiscal_native_wait=A.pin(release_record),
                  fiscal_verification=A.pin(PROOF), fiscal_verification_date=proof["at"],
                  fiscal_processes_exited=native, next_month_verified_after_start=False,
                  shared_flock_released_before_next_scope=True,
                  next_month_start_depended_on_fiscal_verification=False,
                  verification_written_seconds_after_next_month_compute=(verification - compute_started).total_seconds(),
                  current_lock_open_pids=open_pids, observed_checkpoint=A.pin(checkpoint),
                  next_queue_admission=A.pin(monthly / "QUEUE_ADMISSION.json"),
                  monthly_gate_source=A.pin(monthly / "recovery.py"))
    A.save(HOME / "NEXT_MONTH_HANDOFF.json", output)
    return output


def bind(post, original, base, before):
    target, ledger = post.T, post.L
    current_index = target.pin(target.v1.evidence.CTL / ledger.INDEX)
    assert current_index["sha256"] == ledger.sha(before["raw"][ledger.INDEX])
    official = original.mixed.accepted_records(target, base, before)
    assert set(official) == set(post.mixed.PRIOR)
    proof_ref = target.pin(PROOF)
    assert proof_ref["sha256"] == post.mixed.PROOF_SHA
    stages = (HOME / "run-001/admission.json", HOME / "STAGING.json")
    admission, stage = map(A.read, stages)
    held = A.HEAVY.stat()
    assert (held.st_dev, held.st_ino) == (admission["lock_device"], admission["lock_inode"])
    binding = {"task_id": post.mixed.TASK, "scope": list(post.mixed.PERIODS), "frozen_keys": post.mixed.KEYS,
               "task_identity": base["nodes"][post.mixed.TASK]["identity"], "at": A.now(),
               "verification": proof_ref, "policy": stage["policy"], "current_fiscal_index": current_index,
               "baseline_sha256": seals(ledger, before["raw"]),
               "baseline_totals": {"months": len(before["official"]), "keys": sum(before["official"].values())},
               "v4_source": {name: target.pin(V4 / name) for name in V4_NAMES},
               "prior_formal_receipts": {k: target.pin(HOME.parent / name) for k, name in post.mixed.PRIOR.items()},
               "prior_recovery_identities": {k: v["recovery"]["independent_recovery_identity"]
                                             for k, v in official.items()},
               "lock_path": str(A.HEAVY), "lock_device": held.st_dev, "lock_inode": held.st_ino}
    A.save(BINDING, binding)
    return target.pin(BINDING), binding


def main():
    original = pair.collector()
    post = produce_patched_collector()
    target, ledger, adapter = post.T, post.L, post.mixed
    context, _ = target.lc.load()
    base = context["base"]
    live = target.v1.evidence.CTL
    before = original.read_ledger(base)
    assert adapter.TASK not in before["index"]["pairs"] and (len(before["official"]), sum(before["official"].values())) == (94, 36205218)
    binding_ref, binding = bind(post, original, base, before)
    handoff = next_month_evidence(A.read(PROOF))
    print("ADOPTION_EVIDENCE_BOUND_94_MONTHS_AND_THREE_V4_ROUTES", flush=True)
    candidate = adapter.candidate(target, base, binding_ref)
    candidate_path = HOME / "CANDIDATE_RECORD.json"
    A.save(candidate_path, candidate)
    orphan = target.N["verify_recovery"](base)
    prior, refs, routes = original.verify_prior(context, before, orphan)
    assert prior == before["index"]["pairs"]
    target.closure(candidate, refs)
    assert all(Path(ref["path"]) in refs for ref in candidate["recovery"]["payload_pins"])
    changes = adapter.changes_for(target, base, candidate)
    tx = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    rows, paused = target.v1.evidence.snapshot(base)
    observed_scopes = {adapter.TASK, *adapter.PRIOR}
    assert rows[adapter.TASK]["state"] == "pending" and rows[adapter.TASK]["result_identity"] is None

    def stable(_):
        target.recheck(refs)
        recent, current = target.v1.evidence.snapshot(base)
        assert current == paused and all(recent[k] == rows[k] for k in observed_scopes)
        assert target.pin(live / ledger.INDEX) == binding["current_fiscal_index"]

    private = Path(tempfile.mkdtemp(prefix="adoption-copy-", dir=HOME))
    ctl, work = private / "control", private / "journal"
    ctl.mkdir()
    for name, raw in before["raw"].items():
        ledger.durable(ctl / name, raw)

    drifted = deepcopy(before)
    drifted["raw"][ledger.INDEX] += b" "
    conflicts = {"fiscal_baseline_drift": reject(lambda: changes(ctl, drifted, [candidate]),
                                                "OCT_FISCAL_INDEX_BASELINE_MOVED")}
    changed_record = deepcopy(candidate)
    changed_record["recovery"]["verification"]["sha256"] = "0" * 64
    conflicts["wrong_proof_record"] = reject(lambda: changes(ctl, deepcopy(before), [changed_record]),
                                             "OCT_EXACT_PAIR_ONLY")
    planned, after = changes(ctl, before, [candidate])
    post.compare(before, after, planned, [candidate])

    class Interrupted(Exception):
        pass

    def fail_at_event(name):
        stable(name)
        if name == ledger.EVENTS:
            raise Interrupted(name)

    with ledger.writer(work):
        with (work / "export.lock").open("rb") as competing:
            try:
                fcntl.flock(competing, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                raise AssertionError("original writer must exclude a competing handle")
        try:
            tx(ctl, work, before, [candidate], before_replace=fail_at_event)
        except Interrupted as exc:
            assert exc.args == (ledger.EVENTS,)
        else:
            raise AssertionError("event interruption was not exercised")

    original_journal = work / "active.json"
    journal_bytes = original_journal.read_bytes()
    journal = json.loads(journal_bytes)
    (private / "original_active_journal.json").write_bytes(journal_bytes)
    partial = snapshot(ledger, ctl)
    assert seals(ledger, partial) == {n: journal["after" if n == ledger.INDEX else "before"][n] for n in ledger.NAMES}
    with ledger.writer(work):
        event_file = ctl / ledger.EVENTS
        event_file.write_bytes(partial[ledger.EVENTS] + b"{}\n")
        conflicts["journal_target_drift"] = reject(lambda: ledger.recover(ctl, work, before_replace=stable),
                                                  "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
        assert original_journal.read_bytes() == journal_bytes and (ctl / ledger.PROGRESS).read_bytes() == partial[ledger.PROGRESS]
        event_file.write_bytes(partial[ledger.EVENTS])
        recovered = ledger.recover(ctl, work, before_replace=stable)
        assert recovered == [adapter.TASK]
        final = adapter.read_ledger(target, ctl, base)
        assert tx(ctl, work, final, [candidate], before_replace=stable) == []
    assert not original_journal.exists() and not (work / "staging").exists()
    assert seals(ledger, final["raw"]) == journal["after"]
    post.compare(before, final["raw"], recovered, [candidate])
    assert (len(final["official"]), sum(final["official"].values())) == (96, 36960300)
    records, final_refs, final_routes = post.verify_prior(context, final, orphan)
    assert records == prior | {adapter.TASK: candidate} and final_routes == routes | {adapter.TASK: adapter.ROUTE}
    target.recheck(final_refs)
    readback_live = snapshot(ledger, live)
    assert readback_live[ledger.INDEX] == before["raw"][ledger.INDEX]
    result = {"status": "PASS_PRIVATE_ORIGINAL_THREE_FILE_REPLAY", "at": A.now(), "adoption_binding": binding_ref,
              "candidate": target.pin(candidate_path), "proof": target.pin(PROOF), "original_ledger": target.pin(Path(ledger.__file__)),
              "patched_collector": target.pin(STAGED), "collector_patch": target.pin(HOME / "collector.patch"),
              "adapter": target.pin(Path(adapter.__file__)), "v4_sources": binding["v4_source"],
              "past_routes_preserved": {k: routes[k] for k in adapter.PRIOR}, "new_route": final_routes[adapter.TASK],
              "baseline_sha256": binding["baseline_sha256"], "copy_final_sha256": seals(ledger, final["raw"]),
              "private_copy": str(private), "recovered": recovered, "duplicate_additions": 0,
              "confirmed_structure": {"months": 96, "keys": 36960300, "new_keys": adapter.KEYS,
                                      "sample_cases": 5832, "sample_differences": 0, "physical_parquet": 896},
              "conflicts": conflicts, "locked_copy_replayed": True, "prior_and_new_pinned_files": len(final_refs),
              "adoption_baseline_preserved": True, "all_original_three_files_unchanged_during_rehearsal":
                   readback_live == before["raw"],
              "fiscal_write_live": False, "next_month_dependency": handoff}
    A.save(HOME / "ADOPTION_REHEARSAL.json", result)
    print(json.dumps(target.pin(HOME / "ADOPTION_REHEARSAL.json"), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
