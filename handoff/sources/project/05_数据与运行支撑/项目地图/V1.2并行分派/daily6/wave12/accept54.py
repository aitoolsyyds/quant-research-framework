"""Verify the actual paired Daily54 result and publish via the original journal."""
from collections import Counter
from datetime import datetime, timezone
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import FunctionType

import launch54 as launch


HERE = Path(__file__).resolve().parent
TASK, S, H = launch.TASK, launch.S, launch.H
KEYS, SAMPLES = 66312, 72
OUT = HERE / "moderator_54_acceptance"
CANDIDATE, REVIEW = (OUT / name for name in ("CANDIDATE.json", "REVIEW.json"))
PAIR = S.PARALLEL / "monthly/wave23/controller_runs/mp43_dp54_20261208_1515"
ROUTE = launch.W.ROUTE
BASE = (892, 53142054)
EXPECTED = (893, 53208366)


def write(path, body):
    with path.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(body, ensure_ascii=False, indent=2) + "\n")
    assert S.read(path) == body
    return S.pin(path)


def actual_candidate():
    outer = S.read(PAIR / "RESULT.json")
    waited = S.read(PAIR / "daily.exit.json")
    assert outer["status"] == "PASS_PAIR" and outer["shared_fd_closed"]
    assert outer["drain"]["all_other_openers_gone"] and not outer["formal_write"]
    assert waited == outer["waits"]["daily"] and waited["native_exit"] == 0
    assert waited["source"] == "OWN_SUBPROCESS_WAIT" and not waited["interruption"]
    assert launch.W.checked(waited["stdout"]) == S.pin(launch.RESULT)
    result = S.read(launch.RESULT)
    assert result["status"] == "PASS" and result["scope_id"] == TASK and not result["formal_writes"]
    ready, proof = (launch.W.checked(result[name]) for name in ("ready", "receipt"))
    assert ready["scope"]["bucket"] == 54 and ready["scope"]["year"] == "2023" and ready["origin"] == "REAL"
    assert ready["keys"] == KEYS and len(ready["partitions"]) == 48
    assert proof["task_id"] == TASK and proof["status"] == "passed" and proof["complete"]
    assert proof["observed"]["counts"] == outer["business"]["daily"]["coverage"]
    assert proof["observed"]["counts"] == {
        "structure": {"checked": KEYS, "expected": KEYS, "differences": 0, "mode": "full"},
        "numeric": {"checked": SAMPLES, "expected": SAMPLES, "differences": 0, "mode": "prespecified_sample"},
    }
    assert outer["business"]["daily"]["receipt"] == result["receipt"]
    assert not proof["efficacy_authorized"] and not proof["effects"]
    S.verify_pins(proof["observed"]["pins"])
    internal_exits = []
    for phase in ("compute", "check"):
        native = result["native"][phase]
        done = launch.W.checked(native["exit"])
        assert done["native_exit"] == done["supervisor_exit"] == 0 and not done["reconciled_orphan"]
        assert done["phase"] == phase and done["reason"] is None
        S.verify_pins([native["worker_log"], *done["proofs"].values()])
        internal_exits.append(native["exit"])
    assert outer["business"]["daily"]["exits"] == internal_exits
    manifest = result["partitions"]
    assert manifest == [part["pin"] for part in ready["partitions"]]
    files = {Path(ref["path"]) for ref in manifest}
    assert files == set(launch.OUT.glob("native=*.jsonl.gz"))
    grid, states, digest = set(), Counter(), sha256()
    shape = None
    for part in ready["partitions"]:
        S.match(part["pin"])
        count = 0
        with gzip.open(part["pin"]["path"], "rt", encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(row[field] for field in ("period_id", "native_security_id", "source_id", "component_id"))
                assert key not in grid and key[1] == part["native"] and row["origin"] == "REAL" and not row["effects"]
                if shape is None:
                    shape = sorted(row)
                assert sorted(row) == shape
                grid.add(key)
                digest.update((json.dumps(key, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
                states[row["state"]] += 1
                count += 1
        assert count == part["keys"]
    assert len(grid) == KEYS and states == ready["states"] == proof["observed"]["states"]
    assert digest.hexdigest() == ready["canonical_key_sha256"]
    return {
        "status": "CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", "provenance_route": ROUTE,
        "task_id": TASK, "keys": KEYS, "samples": SAMPLES, "identity": proof["task_identity"],
        "calculate_only": True, "efficacy_authorized": False, "effects": False,
        "all_keys_independent_arithmetic": False, "states": dict(states), "columns": shape,
        "canonical_key_sha256": digest.hexdigest(), "pair": S.pin(PAIR / "RESULT.json"),
        "outer_wait": S.pin(PAIR / "daily.exit.json"), "native_exits": internal_exits,
        "result": S.pin(launch.RESULT), "B_receipt": result["receipt"],
        "manifest": result["ready"], "partitions": manifest,
        "frozen": S.pin(S.FROZEN / "ALL_SCOPE_READY.json"),
    }


def axis(raw, legacy):
    return json.loads(raw[legacy.PROGRESS])[S.AXIS]


def totals(progress):
    return progress["accepted_bucket_years"], progress["accepted_keys"]


def compare(before, after, legacy):
    assert before[legacy.INDEX] == after[legacy.INDEX]
    assert after[legacy.EVENTS].startswith(before[legacy.EVENTS])
    assert len(after[legacy.EVENTS][len(before[legacy.EVENTS]):].splitlines()) == 1
    first, last = map(json.loads, (before[legacy.PROGRESS], after[legacy.PROGRESS]))
    assert totals(first.pop(S.AXIS)) == BASE and totals(last.pop(S.AXIS)) == EXPECTED
    assert first == last


def transaction(ref):
    adapter = S.load("daily54_original_candidate_binder", HERE.parent / "wave2/adopt49.py")
    original = adapter.ledger_tools()
    legacy = original.L
    bound = FunctionType(adapter.changes_for.__code__, adapter.changes_for.__globals__ | {
        "TASK": TASK, "KEYS": KEYS, "SAMPLES": SAMPLES, "ROUTE": ROUTE, "CANDIDATE": CANDIDATE,
    })
    writer = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes": bound(legacy, ref)})
    return original, legacy, writer


def hashes(legacy, raw):
    return {name: legacy.sha(data) for name, data in raw.items()}


def review():
    OUT.mkdir()
    ref = write(CANDIDATE, actual_candidate())
    original, legacy, writer = transaction(ref)
    before = original.S.snapshot(S.CTL)
    raw = before["raw"]
    assert totals(axis(raw, legacy)) == BASE
    assert launch.formal_position()["current_earliest"] == TASK
    path, journal = OUT / "ledger_copy", OUT / "journal_copy"
    path.mkdir()
    for name, value in raw.items():
        legacy.durable(path / name, value)
    with legacy.writer(journal):
        assert writer(path, journal, before, [ref], before_replace=lambda _: None) == [TASK]
        after = original.S.snapshot(path)
        compare(raw, after["raw"], legacy)
        assert writer(path, journal, after, [ref], before_replace=lambda _: None) == []
        assert original.S.snapshot(path) == after and original.S.snapshot(S.CTL) == before
    return write(REVIEW, {"status": "PASS_ORIGINAL_LEDGER_PRIVATE_REPLAY", "candidate": ref,
                          "baseline": hashes(legacy, raw), "before": list(BASE), "after": list(EXPECTED),
                          "repeat_added": 0, "official_write": False})


def publish():
    assert actual_candidate() == S.read(CANDIDATE)
    ref = S.pin(CANDIDATE)
    approval = S.read(REVIEW)
    assert approval["status"] == "PASS_ORIGINAL_LEDGER_PRIVATE_REPLAY" and approval["candidate"] == ref
    original, legacy, writer = transaction(ref)
    journal = original.S.WORK
    with legacy.writer(journal):
        before = original.S.snapshot(S.CTL)
        assert approval["baseline"] == hashes(legacy, before["raw"])
        assert not (journal / "active.json").exists()
        assert writer(S.CTL, journal, before, [ref], before_replace=lambda _: None) == [TASK]
        after = original.S.snapshot(S.CTL)
        compare(before["raw"], after["raw"], legacy)
        assert writer(S.CTL, journal, after, [ref], before_replace=lambda _: None) == []
        assert original.S.snapshot(S.CTL) == after and not (journal / "active.json").exists()
    return write(OUT / "FORMAL_ACCEPTANCE.json", {
        "status": "PASS_DAILY6_54_2023_OFFICIAL", "at": datetime.now(timezone.utc).isoformat(),
        "task": TASK, "candidate": ref, "review": S.pin(REVIEW), "added": [TASK],
        "progress": axis(after["raw"], legacy), "repeat_added": 0,
        "other_axes_and_fiscal_index_unchanged": True,
    })


if __name__ == "__main__":
    assert sys.argv[1] in ("review", "publish")
    print(review() if sys.argv[1] == "review" else publish())
