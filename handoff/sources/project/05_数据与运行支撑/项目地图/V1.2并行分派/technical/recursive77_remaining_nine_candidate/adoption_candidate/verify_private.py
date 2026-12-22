"""Replay the original transaction in private copies and exercise refusal branches."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

import adopt
import native_proof as native
from inventory import ELEVEN, PROJECT, read


def safe():
    def gate(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path == native.LOCK or path == adopt.WORK / "export.lock":
                raise AssertionError("TEST_ATTEMPTED_TO_OPEN_PRODUCTION_LOCK")
            if path.is_relative_to(PROJECT) and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
                assert path.is_relative_to(adopt.HERE), "TEST_ATTEMPTED_TO_WRITE_SHARED_PROJECT"
    sys.addaudithook(gate)


def refusal(callback, reason):
    try:
        callback()
    except (ValueError, RuntimeError, KeyError) as ex:
        assert reason in str(ex), ex
        return str(ex)
    raise AssertionError("Expected refusal: " + reason)


def fake_baseline(ledger, actual):
    progress = json.loads(actual[adopt.PROGRESS])
    axis = progress[adopt.AXIS]
    fixed = [i for i in range(64) if i not in adopt.PIECES]
    axis.update(accepted_buckets=fixed, accepted_keys=243960, accepted_natives=2280,
                independent_numeric_cases=4060, independent_nonfinite_cases=500,
                latest_receipts=list(axis["latest_receipts"]))
    progress[adopt.AXIS] = axis
    source = [line for line in actual[adopt.CONTROL_EVENTS].splitlines(keepends=True)
              if json.loads(line).get("task_id") not in adopt.BASE_TASKS]
    old = [{"event": adopt.EVENT, "task_id": task, "accepted_keys": keys, "fixed_endpoint_only": True,
            "fixture_only": True} for task, keys in zip(adopt.BASE_TASKS, (228338, 243960), strict=True)]
    old_bytes = b"".join(ledger.wire(row).replace(b"\n", b" ") + b"\n" for row in old)
    private = dict(actual)
    private[adopt.PROGRESS] = ledger.wire(progress)
    private[adopt.CONTROL_EVENTS] = b"".join(source) + old_bytes
    return private


def fixture_proof(case):
    spec = read(ELEVEN)[1]
    wanted = {row["bucket"]: row for row in spec["buckets"]}
    rows = []
    for k in adopt.PIECES:
        expected = wanted[k]
        n = expected["target_natives"]
        rows.append({"bucket": k, "keys": expected["keys"], "natives": n, "finite": n + 1, "nonfinite": n - 1,
                     "commit": {"path": str(case / f"stub_{k:02}_commit.json")},
                     "independent": {"path": str(case / f"stub_{k:02}_B.json")}})
    return {"fixture_only": True, "rows": rows} | native.summarize(rows)


def run_private(case, mode):
    # The subprocess accepts no path outside this candidate's own fixture tree.
    assert case.resolve() == case and case.parent == adopt.HERE and case.name.startswith("private-nine-")
    ledger = adopt.load_ledger()
    ctl, work, seed = (case / name for name in ("control", "work", "baseline"))
    base = adopt.snapshot(ledger, seed)
    proof = fixture_proof(case)
    target, event = adopt.projected(ledger, base, proof, "2026-12-09T00:00:00+00:00")

    def stop(name):
        if mode == "fail-before-event" and name == adopt.CONTROL_EVENTS:
            os._exit(79)
        if mode == "fail-before-progress" and name == adopt.PROGRESS:
            os._exit(81)

    with ledger.writer(work):
        return adopt.transact(ledger, ctl, work, base, target, event, before_replace=stop)


def fixture_native_gate(case):
    want = {"bucket": 4, "target_natives": 1, "keys": 107, "frozen_key_sha256": "test-key-sha",
            "d74": {"prepared_parts": [{}]}, "bytes_planned_first_consumer_pass": 8}
    report = {"bucket": 4, "status": native.STATE, "natives": 1, "keys": 107, "sources": 77,
              "independent_numeric_cases": 1, "independent_nonfinite_cases": 1, "states": {"FINITE": 107},
              "ordered_leaf_positions": 109, "fullhistory": False, "effects": False, "all77_independent_arithmetic": False}
    home = case / "artifact-fixture"
    out = home / "run1"
    out.mkdir(parents=True)
    for name in ("window.parquet", "window_manifest.json", "phase0_oracles.json", "read_ledger.jsonl",
                 "cache_receipt.json", "started.json", "4.jsonl.gz"):
        (out / name).write_bytes(b"private byte-shape fixture\n")
    gzip_member = out / "4.jsonl.gz"
    result = {"pid": 71, "planned_scope": "2020-12-31", "keys": 107, "key_sha256": want["frozen_key_sha256"],
              "source_count": 77, "components": 107, "native_count": 1, "states": report["states"],
              "ordered_exact_leaf_count": 109, "original_source_reads": 0, "effect_calls": 0, "differences": [],
              "parent_cache": {"mode": "PREPARED_WINDOW_ONE_PASS", "body_opens": 1, "bytes": 8},
              "outputs": [{"native": 4, "keys": 107, "path": str(gzip_member)} | native.digest(gzip_member)]}
    (out / "result.json").write_text(json.dumps(result), encoding="utf-8")
    order = {"sha256": "test-order-sha"}
    rec = {"bucket": 4, "status": "COMPLETE_MATCH", "authority": order["sha256"], "output_dir": str(out), "keys": 107,
           "result": native.digest(out / "result.json"), "members": {p.name: native.digest(p) for p in out.iterdir()}}
    (home / "bucket_commit.json").write_text(json.dumps(rec), encoding="utf-8")
    assert native.bounded_samples(report, want) == (1, 1)
    native.output_refs(home, want, [4], report, order, 71)
    gzip_member.write_bytes(b"artifact changed after readback\n")
    wrong_artifact = refusal(lambda: native.output_refs(home, want, [4], report, order, 71), "PRICE77_ADOPT_MEMBER_BYTES_DRIFT")
    bad_samples = refusal(lambda: native.bounded_samples(report | {"independent_nonfinite_cases": 2}, want),
                          "PRICE77_ADOPT_EXACT_INDEPENDENT_EMA_RSI_SAMPLE_COUNTS")
    same = {"path": "private fixture", "device": 1, "inode": 17}
    terminal = {"same_inode": same, "parent_wait": "fixture", "accepted": ["fixture"]}
    base = "2026-12-09T00:00:00+00:00"
    released = same | {"source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True,
                       "native_parent_wait": "fixture", "accepted": ["fixture"],
                       "acquired_at": "2026-12-09T00:01:00+00:00", "closed_at": "2026-12-09T00:02:00+00:00"}
    native.check_release(released, terminal, {"at": base}, base)
    wrong_release = refusal(lambda: native.check_release(released | {"inode": 18}, terminal, {"at": base}, base),
                            "PRICE77_ADOPT_WRONG_ORDERED_INODE_RELEASE")
    old_release = refusal(lambda: native.check_release(released, terminal, {"at": base}, "2026-12-09T00:10:00+00:00"),
                          "PRICE77_PRIORITY_CHAIN_CLOCK_DRIFT")
    return [wrong_artifact, bad_samples, wrong_release, old_release]


def verify():
    ledger = adopt.load_ledger()
    actual = adopt.snapshot(ledger, adopt.CONTROL)
    case = Path(mkdtemp(prefix="private-nine-", dir=adopt.HERE)).resolve()
    ctl, work, seed = (case / name for name in ("control", "work", "baseline"))
    ctl.mkdir()
    seed.mkdir()
    base = fake_baseline(ledger, actual)
    for name, raw in base.items():
        ledger.durable(ctl / name, raw)
        ledger.durable(seed / name, raw)
    results = {}
    for phase, wanted in [("fail-before-event", 79), ("fail-before-progress", 81), ("recover", 0), ("replay", 0)]:
        proc = subprocess.run([sys.executable, "-B", __file__, "_private", str(case), phase],
                              capture_output=True, text=True, timeout=30, check=False)
        assert proc.returncode == wanted, proc.stderr
        current = adopt.snapshot(ledger, ctl)
        active = work / "active.json"
        if wanted:
            assert active.is_file() and current[adopt.PROGRESS] == base[adopt.PROGRESS]
            assert (current[adopt.CONTROL_EVENTS] == base[adopt.CONTROL_EVENTS]) is (wanted == 79)
        else:
            done = json.loads(proc.stdout)
            assert done["recovered"] is (phase == "recover") and done["repeat_added"] == 0 and not active.is_file()
            assert len(adopt.selected_events(current, {adopt.TASK})) == 1
        results[phase] = {"exit": wanted, "journal_active": active.is_file(), "events_bytes": len(current[adopt.CONTROL_EVENTS])}
    old, before_axis = adopt.axis_state(base, adopt.BEFORE)
    new, after_axis = adopt.axis_state(current, adopt.AFTER)
    proof = fixture_proof(case)
    assert after_axis["independent_numeric_cases"] - before_axis["independent_numeric_cases"] == proof["finite"] == 319
    assert after_axis["independent_nonfinite_cases"] - before_axis["independent_nonfinite_cases"] == proof["nonfinite"] == 301
    assert current[adopt.LATEST] == actual[adopt.LATEST]
    assert all(old[key] == new[key] for key in old if key not in {adopt.AXIS, "at"})
    assert current[adopt.CONTROL_EVENTS].startswith(base[adopt.CONTROL_EVENTS])
    assert not after_axis["all_dates_complete"] and not after_axis["all77_independent_arithmetic"]
    tamper = fixture_native_gate(case)
    tamper.append(refusal(lambda: native.summarize(proof["rows"][:-1] + [proof["rows"][0]]),
                          "PRICE77_ADOPT_EXACT_NINE_KEYS_AND_620_INDEPENDENT_CASES_REQUIRED"))

    target, event = adopt.projected(ledger, base, proof, "2026-12-09T00:00:00+00:00")
    foreign = work / "active.json"
    bad_bytes = ledger.wire({"tasks": ["foreign"], "before": adopt.hashes(ledger, base), "after": adopt.hashes(ledger, target)})
    ledger.durable(foreign, bad_bytes)
    tamper.append(refusal(lambda: adopt.transact(ledger, ctl, work, base, target, event),
                          "PRICE77_ADOPT_FOREIGN_ACTIVE_JOURNAL_PRESERVED"))
    assert foreign.read_bytes() == bad_bytes and adopt.snapshot(ledger, ctl) == current
    result = {"status": "PASS_PRICE77_NINE_ORIGINAL_PRIVATE_RECOVERY_REPLAY_AND_REFUSALS", "fixture_only": True,
              "stages": results, "before": adopt.BEFORE, "after": adopt.AFTER, "added_keys": proof["keys"],
              "fixture_samples": {"finite": proof["finite"], "nonfinite": proof["nonfinite"]},
              "refusals": tamper, "foreign_journal_preserved": True, "exactly_one_private_event": True,
              "untouched_private_fiscal_index_bytes": True, "untouched_private_other_progress_axes": True,
              "live_shared_books_unchanged_across_observations": actual == adopt.snapshot(ledger, adopt.CONTROL),
              "live_formal_written": False, "live_production_lock_opened": False, "fixture": str(case)}
    return result


if __name__ == "__main__":
    safe()
    if len(sys.argv) == 4 and sys.argv[1] == "_private":
        value = run_private(Path(sys.argv[2]), sys.argv[3])
    else:
        value = verify()
    print(json.dumps(value, ensure_ascii=False, indent=2))
