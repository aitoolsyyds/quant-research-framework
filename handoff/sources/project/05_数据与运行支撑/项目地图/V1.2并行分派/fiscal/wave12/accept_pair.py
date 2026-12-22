"""Adopt only the verified February/March attempt via the original fiscal ledger."""
from datetime import datetime, timezone
from functools import cache
import json
import os
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace

import run_pair as pair

HOME = pair.HOME
OUT = HOME / "moderator_acceptance"
BINDING = HOME / "ADOPTION_BINDING.json"
OBSERVER = HOME / "observer/FINAL_VERIFICATION.json"
TASK, PERIODS, KEYS = pair.SCOPE, tuple(pair.PERIODS), pair.KEYS
BASELINE, EXPECTED = (98, 37_713_762), (100, 38_468_358)

original = pair.collector()
T, L = original.T, original.L
CONTROL, JOURNAL = T.v1.evidence.CTL, T.v1.previous.WORK
sys.path.insert(0, str(HOME.parent / "wave11"))
import fiscal_recovery_201712 as previous
import importlib.util

prior_spec = importlib.util.spec_from_file_location("_prior_controller_review", HOME.parent / "wave11/accept_pair.py")
prior_wrapper = importlib.util.module_from_spec(prior_spec)
prior_spec.loader.exec_module(prior_wrapper)
record, totals = prior_wrapper.record, prior_wrapper.totals
PRIOR = previous.PRIOR | {previous.TASK: "wave11/moderator_acceptance/FORMAL_ACCEPTANCE.json"}


def verified_observation():
    observed_pin = T.pin(OBSERVER)
    observed = T.doc(OBSERVER)
    proof_pin = T.pin(HOME / "VERIFICATION.json")
    proof = T.doc(HOME / "VERIFICATION.json")
    assert observed["status"] == "PASS_NATIVE_TERMINAL_AND_READONLY_VERIFICATION"
    assert observed["scope"] == TASK and observed["production_verification"] == proof_pin
    assert observed["native"] == proof["native"]
    assert all(x["exit_code"] == 0 for x in observed["native"].values())
    assert observed["this_attempt_released_shared_lock"] and observed["committed_buckets"] == dict.fromkeys(PERIODS, 64)
    assert observed["keys"] == KEYS and observed["prespecified_differences"] == 0 and observed["parquet_files"] == 896
    assert all(x["keys"] == 2916 and x["actual_b_differences"] == 0
               for x in observed["fixed_sample_readback"].values())
    return observed_pin, proof_pin


def adapter_for(observed_pin, proof_pin):
    base_module = previous.previous
    scope = base_module.__dict__.copy()
    scope.update(previous=previous, home=lambda _: HOME, TASK=TASK, PERIODS=PERIODS, KEYS=KEYS,
                 PRIOR=PRIOR, PROOF_SHA=proof_pin["sha256"],
                 ROUTE="ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_201802_201803")
    prior_body = cache(FunctionType(base_module.verified_body.__wrapped__.__code__, scope))

    def verified_body(target, core_key, wire):
        closure = prior_body(target, core_key, wire)
        _, binding, proof, *_ = closure
        assert binding["verification"] == proof_pin and binding["terminal"] == observed_pin
        actual = base_module.common.read_ref(target, observed_pin)
        assert actual["native"] == proof["native"] and actual["keys"] == proof["keys"]
        return closure

    scope["verified_body"] = verified_body
    methods = ("pinned_read", "native_phase", "candidate", "accepted_records", "read_ledger", "verify_prior", "changes_for")
    for name in methods:
        scope[name] = FunctionType(getattr(base_module, name).__code__, scope)
    return SimpleNamespace(TASK=TASK, **{name: scope[name] for name in methods})


def review_tools(adapter):
    shared = prior_wrapper.__dict__ | dict(adapter=adapter, HOME=HOME, OUT=OUT, EXPECTED=EXPECTED,
                                           __file__=__file__, original=original)
    for name in ("load", "verified_state"):
        shared[name] = FunctionType(getattr(prior_wrapper, name).__code__, shared)
    shared["review"] = FunctionType(prior_wrapper.review.__code__, shared)
    return SimpleNamespace(**{name: shared[name] for name in ("load", "verified_state", "review")})


def prepare_binding(base, before, observed_pin, proof_pin):
    old = previous.accepted_records(T, base, before)
    stage = T.doc(HOME / "STAGING.json")
    admission = T.doc(HOME / "run-001/admission.json")
    live_at_admission = admission["readback"]
    assert live_at_admission == T.doc(HOME / "run-001/final_live_readback.json")
    assert live_at_admission == T.doc(OBSERVER)["official_baseline_from_runner"]
    assert live_at_admission["prior_pair_formal"]
    assert (live_at_admission["official_months"], live_at_admission["official_keys"]) == BASELINE
    held = pair.A.HEAVY.stat()
    assert (held.st_dev, held.st_ino) == (admission["lock_device"], admission["lock_inode"])
    assert totals(before) == BASELINE and set(old) == set(PRIOR)
    index = T.pin(CONTROL / L.INDEX)
    assert index == live_at_admission["fiscal_index"] and index["sha256"] == L.sha(before["raw"][L.INDEX])
    return dict(task_id=TASK, task_identity=base["nodes"][TASK]["identity"], scope=list(PERIODS),
                frozen_keys=KEYS, verification=proof_pin, terminal=observed_pin,
                current_fiscal_index=index, policy=stage["policy"], lock_device=held.st_dev, lock_inode=held.st_ino,
                prior_formal_receipts={k: T.pin(HOME.parent / path) for k, path in PRIOR.items()},
                prior_recovery_identities={k: v["recovery"]["independent_recovery_identity"] for k, v in old.items()})


def post(base, context, adapter, tools, candidate, transact, bound):
    review = T.doc(OUT / "independent_review.json")
    assert review["binding"] == bound and len(review["trials"]) == 2
    with L.writer(JOURNAL):
        recovered = []
        if (JOURNAL / "active.json").exists():
            assert T.doc(JOURNAL / "active.json")["tasks"] == [TASK]
            recovered = L.recover(CONTROL, JOURNAL)
        before = adapter.read_ledger(T, CONTROL, base)
        sources = tools.verified_state(context, before, candidate)
        if TASK not in before["index"]["pairs"]:
            assert review["baseline"] == {name: L.sha(blob) for name, blob in before["raw"].items()}
        added = transact(CONTROL, JOURNAL, before, [candidate], before_replace=lambda _: T.recheck(sources))
        final = adapter.read_ledger(T, CONTROL, base)
        if added:
            original.compare(before, final["raw"], added, [candidate])
        assert totals(final) == EXPECTED and final["index"]["pairs"][TASK] == candidate
        assert not transact(CONTROL, JOURNAL, final, [candidate], before_replace=lambda _: None)
        assert {name: L.read(CONTROL / name) for name in L.NAMES} == final["raw"]
        assert not (JOURNAL / "active.json").exists()
        tools.verified_state(context, final, candidate)
        return record(OUT / "FORMAL_ACCEPTANCE.json", dict(
            status="PASS_FISCAL_201802_201803_OFFICIAL", at=datetime.now(timezone.utc).isoformat(), task=TASK,
            added=added or recovered, keys_this_pair=KEYS, samples_this_pair=5832, repeat_added=0,
            official_months=EXPECTED[0], official_keys=EXPECTED[1], formal_index=T.pin(CONTROL / L.INDEX),
            independent_review=T.pin(OUT / "independent_review.json"), strict_publication_pit_verified=False,
            all_keys_independent_arithmetic=False))


def main():
    mode = sys.argv[1]
    context, _ = T.lc.load()
    base = context["base"]
    if mode == "preflight":
        state = previous.read_ledger(T, CONTROL, base)
        fiscal = base["nodes"][TASK]
        assert totals(state) == BASELINE and TASK not in state["index"]["pairs"]
        assert (fiscal["task"]["id"], sum(base["months"][m]["total_keys"] for m in PERIODS)) == (TASK, KEYS)
        return dict(status="PASS_READONLY_FORMAL_BASELINE", scope=TASK, baseline=BASELINE, projected=EXPECTED,
                    original_observer_terminal_available=OBSERVER.exists(),
                    formal_index=T.pin(CONTROL / L.INDEX), formal_written=False)
    if not OBSERVER.is_file():
        print("WAIT_FOR_ORIGINAL_FISCAL_TERMINAL_AND_OBSERVER_READBACK_WITHOUT_FORMAL_WRITE", file=sys.stderr)
        raise SystemExit(75)
    observed_pin, proof_pin = verified_observation()
    adapter = adapter_for(observed_pin, proof_pin)
    tools = review_tools(adapter)
    if mode == "review":
        with L.writer(JOURNAL):
            assert not (JOURNAL / "active.json").exists()
            before = adapter.read_ledger(T, CONTROL, base)
            fields = prepare_binding(base, before, observed_pin, proof_pin)
            OUT.mkdir()
            bound = record(BINDING, fields)
        candidate, transact = tools.load(bound, base)
        return tools.review(context, before, candidate, transact, bound)
    bound = T.pin(BINDING)
    candidate, transact = tools.load(bound, base)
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
        raise AssertionError("Transaction did not reach the requested copy interruption")
    assert mode == "post"
    return post(base, context, adapter, tools, candidate, transact, bound)


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False))
