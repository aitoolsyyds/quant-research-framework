"""Verify the exact 51/2023 candidate and exercise the original writer on a private copy."""
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
from tempfile import mkdtemp
from types import FunctionType

import continue51 as W

S, R = W.S, W.R
RESULT = W.HERE / "RESULT.json"
KEY_COLUMNS = ("period_id", "native_security_id", "source_id", "component_id")


def verify():
    result, candidate = map(S.read, (RESULT, W.CANDIDATE))
    ref = S.pin(W.CANDIDATE)
    assert candidate["original_result"] == S.pin(RESULT) and candidate["task_id"] == result["scope_id"] == W.TASK
    assert candidate["keys"] == W.KEYS and candidate["samples"] == W.SAMPLES and result["status"] == "PASS"
    assert candidate["B_receipt"] == result["receipt"] and candidate["computed"] == result["ready"]
    assert candidate["admission"] == result["admission"] and candidate["board_registration"] == S.pin(W.REGISTERED)
    assert candidate["parts"] == result["partitions"] and candidate["native"] == result["native"]
    admit = W.checked(result["admission"])
    assert admit["task"] == W.TASK and W.same_ident(admit, R.LOCK.stat())
    actual = admit["earlier"]
    assert all(actual[k]["ready"] for k in ("technical", "board_successor", "board_fiscal", "monthly"))
    phases = {phase: W.checked(record["exit"]) for phase, record in candidate["native"].items()}
    assert all(body["native_exit"] == body["supervisor_exit"] == 0 and not body["reconciled_orphan"]
               for body in phases.values())
    assert W.checked(candidate["original_scheduler"])["native_exit"] == 0
    assert (W.HERE / "cutover-board-recovered.exit").read_text().strip() == "0"
    S.verify_pins([*candidate["parts"], *(record["exit"] for record in result["native"].values())])
    for phase, body in phases.items():
        assert body["phase"] == phase
        S.verify_pins(body["proofs"].values())
    preparation = {}
    for phase in ("projection", "expected", "producer_preflight", "production_plan"):
        path = W.RUN / "native" / f"{phase}.exit.json"
        assert S.read(path)["native_exit"] == 0
        preparation[phase] = S.pin(path)
    ready, receipt = map(W.checked, (candidate["computed"], candidate["B_receipt"]))
    assert ready["version"] == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"
    assert receipt["status"] == "passed" and receipt["complete"] and receipt["task_identity"] == candidate["identity"]
    assert receipt["observed"]["counts"] == {
        "structure": dict(checked=W.KEYS, expected=W.KEYS, differences=0, mode="full"),
        "numeric": dict(checked=W.SAMPLES, expected=W.SAMPLES, differences=0, mode="prespecified_sample"),
    }
    assert ready["partitions"] and [part["pin"] for part in ready["partitions"]] == candidate["parts"]
    keys, shapes, states = set(), Counter(), Counter()
    digest = sha256()
    for part in ready["partitions"]:
        count = 0
        with gzip.open(part["pin"]["path"], "rt") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(row[name] for name in KEY_COLUMNS)
                assert row["native_security_id"] == part["native"] and row["origin"] == "REAL" and not row["effects"]
                assert key not in keys
                keys.add(key)
                digest.update((json.dumps(key, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode())
                count += 1
                shapes[tuple(sorted(row))] += 1
                states[row["state"]] += 1
        assert count == part["keys"]
    columns, = shapes
    serial = receipt["scope"]["serial"]
    assert len(keys) == ready["keys"] == W.KEYS and len({part["native"] for part in ready["partitions"]}) == len(candidate["parts"])
    assert digest.hexdigest() == ready["canonical_key_sha256"] == candidate["canonical_key_sha256"]
    assert states == ready["states"] == receipt["observed"]["states"]
    assert serial["year"] == "2023" and serial["bucket"] == 51
    release, = [r for r in W.lines(W.HERE / "ACTIVITY.jsonl") if r["event"] == "SHARED_HEAVY_RELEASED"]
    assert release["candidate"] == ref and release["result"] == S.pin(RESULT)
    admitted_pids = {admit["pid"], *(p["pid"] for p in phases.values())}
    assert not admitted_pids.intersection(map(int, R.process_snapshot()["openers"]))
    return dict(candidate=ref, output_keys=len(keys), partitions=len(candidate["parts"]), columns=list(columns),
                states=states, canonical_key_sha256=digest.hexdigest(), original_native=tuple(candidate["native"].values()),
                calculation_preparation=preparation, independent_samples=W.SAMPLES, differences=0,
                lease_release=release)


def replay(ref):
    legacy, changes = W.changes_for(ref)
    ledger = W.S
    original = W.S.load("daily51_copy_original_daily_post", W.S.ORIGINAL_POST)
    before = original.S.snapshot(ledger.CTL)
    axis_before = json.loads(before["raw"][legacy.PROGRESS])[ledger.AXIS]
    control = Path(mkdtemp(prefix="private-51-replay-", dir=W.HERE)) / "control"
    journal = control.parent / "journal"
    assert control.resolve().is_relative_to(W.HERE) and ledger.CTL not in control.parents
    control.mkdir()
    for name, blob in before["raw"].items():
        legacy.durable(control / name, blob)
    commit = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes": changes})
    with legacy.writer(journal):
        assert commit(control, journal, original.S.snapshot(control), [ref], before_replace=lambda _: None) == [W.TASK]
        copied = original.S.snapshot(control)
        assert commit(control, journal, copied, [ref], before_replace=lambda _: None) == []
        assert original.S.snapshot(control) == copied
    assert copied["raw"][legacy.INDEX] == before["raw"][legacy.INDEX]
    progress, prior = (json.loads(data["raw"][legacy.PROGRESS]) for data in (copied, before))
    axis = progress.pop(ledger.AXIS)
    prior.pop(ledger.AXIS)
    assert progress == prior and axis["accepted_bucket_years"] == axis_before["accepted_bucket_years"] + 1
    assert axis["accepted_keys"] == axis_before["accepted_keys"] + W.KEYS
    suffix = copied["raw"][legacy.EVENTS][len(before["raw"][legacy.EVENTS]):]
    event = json.loads(suffix)
    assert event["task_id"] == W.TASK and event["slots"] == [W.TASK] and event["evidence"] == ref
    assert event["keys"] == W.KEYS and event["samples"] == W.SAMPLES
    official = original.S.snapshot(ledger.CTL)
    assert json.loads(official["raw"][legacy.PROGRESS])[ledger.AXIS] == axis_before
    return dict(formal_axis=axis_before, projected_axis=axis, replay_added=0, event=event,
                exact_original_writer=S.pin(Path(legacy.__file__)), copy={name: S.pin(control / name) for name in legacy.NAMES})


if __name__ == "__main__":
    proof = verify()
    proof["private_transaction"] = replay(proof["candidate"])
    path = W.HERE / "DAILY51_FINAL_READBACK.json"
    W.write(path, dict(at=R.now(), status="PASS_DAILY51_NATIVE_CANDIDATE_AND_PRIVATE_REPLAY",
                      scope=W.TASK, **proof))
    print(json.dumps(S.pin(path), ensure_ascii=False))
