"""Verify the December–January pair and commit it with the project's existing journal."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType

import run_pair as pair

original = pair.collector()
import fiscal_recovery_201712 as adapter

HOME = pair.HOME
OUT = HOME / "moderator_acceptance"
BINDING = HOME / "ADOPTION_BINDING.json"
T, L = original.T, original.L
CONTROL, JOURNAL = T.v1.evidence.CTL, T.v1.previous.WORK
BASELINE = (96, 36_960_300)
EXPECTED = (98, 37_713_762)


def record(path, body):
    with path.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(body, ensure_ascii=False, indent=2) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    assert T.doc(path) == body
    return T.pin(path)


def totals(state):
    return len(state["official"]), sum(state["official"].values())


def bind(base, before):
    old = adapter.previous.accepted_records(T, base, before)
    proof = T.pin(HOME / "VERIFICATION.json")
    terminal = T.pin(HOME / "DAILY6_FISCAL_TERMINAL.json")
    independent = T.pin(HOME / "MODERATOR_TWO_MONTH_INDEPENDENT_READBACK.json")
    assert proof["sha256"] == adapter.PROOF_SHA
    locked = pair.A.HEAVY.stat()
    stage = T.doc(HOME / "STAGING.json")
    admission = T.doc(HOME / "run-001/admission.json")
    assert (locked.st_dev, locked.st_ino) == (admission["lock_device"], admission["lock_inode"])
    assert totals(before) == BASELINE and set(old) == set(adapter.PRIOR)
    index = T.pin(CONTROL / L.INDEX)
    assert index == stage["baseline"]["fiscal_index"]
    assert index["sha256"] == L.sha(before["raw"][L.INDEX])
    fields = {"task_id": adapter.TASK, "task_identity": base["nodes"][adapter.TASK]["identity"],
              "scope": list(adapter.PERIODS), "frozen_keys": adapter.KEYS,
              "verification": proof, "terminal": terminal, "controller_readback": independent,
              "current_fiscal_index": index, "policy": stage["policy"],
              "lock_device": locked.st_dev, "lock_inode": locked.st_ino,
              "prior_formal_receipts": {task: T.pin(HOME.parent / path) for task, path in adapter.PRIOR.items()},
              "prior_recovery_identities": {task: row["recovery"]["independent_recovery_identity"]
                                            for task, row in old.items()}}
    if BINDING.exists():
        assert T.doc(BINDING) == fields
        return T.pin(BINDING)
    return record(BINDING, fields)


def load(bound, base):
    candidate = adapter.candidate(T, base, bound)
    changes = adapter.changes_for(T, base, candidate)
    return candidate, FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes})


def verified_state(context, state, candidate):
    orphan = T.N["verify_recovery"](context["base"])
    prior, pins, _ = adapter.verify_prior(T, context, state, orphan)
    assert prior == state["index"]["pairs"]
    T.closure(candidate, pins)
    T.recheck(pins)
    return pins


def review(context, before, candidate, transact, bound):
    assert adapter.TASK not in before["index"]["pairs"]
    pins = verified_state(context, before, candidate)
    trials = []
    for label, boundary in (("event", L.EVENTS), ("progress", L.PROGRESS)):
        folder = OUT / label
        control, journal = folder / "control", folder / "journal"
        control.mkdir(parents=True)
        for name, content in before["raw"].items():
            L.durable(control / name, content)
        child = subprocess.run([sys.executable, "-B", __file__, "interrupt",
                                str(control), str(journal), boundary], check=False)
        assert child.returncode == 86
        active = T.doc(journal / "active.json")
        assert active["tasks"] == [adapter.TASK]
        expected = active["before"] | {name: active["after"][name]
                                        for name in L.NAMES[:L.NAMES.index(boundary)]}
        assert {name: L.sha(L.read(control / name)) for name in L.NAMES} == expected
        with L.writer(journal):
            assert L.recover(control, journal) == [adapter.TASK]
            final = adapter.read_ledger(T, control, context["base"])
            original.compare(before, final["raw"], [adapter.TASK], [candidate])
            assert totals(final) == EXPECTED
            assert transact(control, journal, final, [candidate], before_replace=lambda _: None) == []
            assert {name: L.read(control / name) for name in L.NAMES} == final["raw"]
            verified_state(context, final, candidate)
        trials.append({"boundary": boundary, "native_interruption_exit": child.returncode,
                       "recovered": [adapter.TASK], "repeat_added": 0})
    T.recheck(pins)
    return record(OUT / "independent_review.json", {
        "status": "PASS_ORIGINAL_JOURNAL_INTERRUPTION_AND_REPLAY", "binding": bound,
        "pins": len(pins), "trials": trials,
        "baseline": {name: L.sha(content) for name, content in before["raw"].items()}})


def formal(context, candidate, transact, bound):
    review_doc = T.doc(OUT / "independent_review.json")
    assert review_doc["binding"] == bound and len(review_doc["trials"]) == 2
    base = context["base"]
    with L.writer(JOURNAL):
        recovered = []
        if (JOURNAL / "active.json").exists():
            assert T.doc(JOURNAL / "active.json")["tasks"] == [adapter.TASK]
            recovered = L.recover(CONTROL, JOURNAL)
        before = adapter.read_ledger(T, CONTROL, base)
        pins = verified_state(context, before, candidate)
        if adapter.TASK not in before["index"]["pairs"]:
            assert review_doc["baseline"] == {name: L.sha(blob) for name, blob in before["raw"].items()}
        added = transact(CONTROL, JOURNAL, before, [candidate], before_replace=lambda _: T.recheck(pins))
        final = adapter.read_ledger(T, CONTROL, base)
        if added:
            original.compare(before, final["raw"], added, [candidate])
        assert totals(final) == EXPECTED and final["index"]["pairs"][adapter.TASK] == candidate
        assert transact(CONTROL, JOURNAL, final, [candidate], before_replace=lambda _: None) == []
        assert {name: L.read(CONTROL / name) for name in L.NAMES} == final["raw"]
        assert not (JOURNAL / "active.json").exists()
        verified_state(context, final, candidate)
        return record(OUT / "FORMAL_ACCEPTANCE.json", {
            "status": "PASS_FISCAL_201712_201801_OFFICIAL", "at": datetime.now(timezone.utc).isoformat(),
            "task": adapter.TASK, "added": added or recovered, "keys_this_pair": adapter.KEYS,
            "samples_this_pair": 5832, "repeat_added": 0, "official_months": EXPECTED[0],
            "official_keys": EXPECTED[1], "formal_index": T.pin(CONTROL / L.INDEX),
            "independent_review": T.pin(OUT / "independent_review.json"),
            "strict_publication_pit_verified": False, "all_keys_independent_arithmetic": False})


def main():
    mode = sys.argv[1]
    context, _ = T.lc.load()
    base = context["base"]
    if mode == "review":
        OUT.mkdir()
        with L.writer(JOURNAL):
            assert not (JOURNAL / "active.json").exists()
            before = adapter.previous.read_ledger(T, CONTROL, base)
            bound = bind(base, before)
        candidate, transact = load(bound, base)
        return review(context, before, candidate, transact, bound)
    bound = T.pin(BINDING)
    candidate, transact = load(bound, base)
    if mode == "interrupt":
        control, journal = map(Path, sys.argv[2:4])
        boundary = sys.argv[4]
        assert control.parent == journal.parent and control.parent.parent == OUT and control != CONTROL
        with L.writer(journal):
            before = adapter.read_ledger(T, control, base)

            def stop(name):
                if name == boundary:
                    os._exit(86)

            transact(control, journal, before, [candidate], before_replace=stop)
        raise AssertionError("transaction did not reach the requested interruption")
    assert mode == "formal"
    return formal(context, candidate, transact, bound)


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False))
