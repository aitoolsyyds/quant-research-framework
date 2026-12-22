"""Reopen the two real envelopes and verify scope, time, and handoff rejection."""
from copy import deepcopy
from pathlib import Path
import json
import sys

from shared import WAVE, checked, need, read, sha, write
from trajectory import ActiveCache
from active_cache import CacheMiss


def rejects(store, expected, **args):
    try:
        store.read(**args)
    except CacheMiss as error:
        need(str(error) == expected, f"Expected {expected}, received {error}")
        return str(error)
    raise ValueError(f"Cache must refuse {expected}")


def main():
    name, = sys.argv[1:]
    run = WAVE / name
    need(run.parent == WAVE and run.name.startswith("run_"), "Exact private run")
    cases = (122988, 641950)
    snapshots = {}
    for native in cases:
        handoff = read(run / str(native) / "trajectory/HANDOFF.json")
        path = checked(handoff["snapshot"])
        with path.open("rb") as stream:
            header = json.loads(stream.readline(64 * 1024 + 1))
        snapshots[native] = handoff, path, header
    evidence = {}
    for native, (handoff, path, header) in snapshots.items():
        original = header["identity"]
        store = ActiveCache(run / str(native) / "trajectory", original)
        anchor = handoff["anchor"]
        phase0 = read(run / "receipts" / f"{native}_hot_00.json")
        original_commit, = phase0["new_blocks"]
        actual = read(checked(original_commit["candidate"]))
        need(store.active == path and anchor["through"] == actual["dates"][-1]
             and anchor["commit_sha256"] == original_commit["candidate"]["sha256"], "Anchor is the real private commit")
        next_day = phase0["boundary"]["coverage_end"]
        need(next_day == anchor["through"], "Explicit equality boundary")
        earlier = ("2010-12-27" if native == 122988 else "2025-12-29")
        verified, payload = store.read(verify_anchor=lambda a: a == anchor and earlier < a["through"],
                                       expected_sha256=handoff["snapshot"]["sha256"])
        need(verified == header and sha(payload) == header["payload_sha256"], "Real cache reopen")
        same_cutoff = rejects(store, "CACHE_ANCHOR_NOT_COMMITTED",
            verify_anchor=lambda a: a == anchor and next_day < a["through"],
            expected_sha256=handoff["snapshot"]["sha256"])
        wrong_handoff = rejects(store, "CACHE_HANDOFF_SHA_DRIFT",
            verify_anchor=lambda a: a == anchor, expected_sha256="0" * 64)
        other = next(n for n in cases if n != native)
        alternate = deepcopy(snapshots[other][2]["identity"])
        # Leave the physical envelope path pinned and submit the other authentic
        # identity, exercising the actual in-envelope scope comparison.
        store.identity = alternate
        other_axis = rejects(store, "CACHE_WRONG_ACTIVE_SCOPE_OR_VERSION",
            verify_anchor=lambda a: a == anchor, expected_sha256=handoff["snapshot"]["sha256"])
        checked(handoff["snapshot"], path)
        evidence[native] = dict(accepted_prior_cutoff=earlier, equal_cutoff_rejected=same_cutoff,
                                other_secur_year_rejected=other_axis, wrong_sha_rejected=wrong_handoff,
                                source_commit=original_commit["candidate"], snapshot=handoff["snapshot"])
    write(run / "CACHE_BOUNDARIES.json", dict(status="PASS", axes=evidence))


if __name__ == "__main__":
    main()
