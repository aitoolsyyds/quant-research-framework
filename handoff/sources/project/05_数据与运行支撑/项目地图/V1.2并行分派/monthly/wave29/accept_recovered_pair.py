"""Post the two independently verified Wave29 bucket-years through their existing ledgers."""
import importlib.util
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import FunctionType


WAVE = Path(__file__).resolve().parent
LANES = WAVE.parents[1]
RUN = WAVE / "pair_controller_candidate_v2"
JOB = RUN / "controller_runs/moderator-20261208-2133-recovery"
MONTH = "month61.43.2016"
DAY = "other39-daily6.60.2023"
DAY_ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
DAY_EVENT = "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"
DAY_CANDIDATE = WAVE / "MODERATOR_DAILY60_ACCEPTANCE_CANDIDATE.json"
MONTH_CANDIDATE = WAVE / "MODERATOR_MONTH43_ACCEPTANCE_CANDIDATE.json"
REHEARSAL = WAVE / "MODERATOR_RECOVERED_PAIR_PRIVATE_POST.json"
FORMAL = WAVE / "MODERATOR_RECOVERED_PAIR_FORMAL_POST.json"


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def checked(ref):
    path = Path(ref["path"])
    assert pin(path) == ref
    return read(path)


def save(path, value):
    if path.exists():
        assert read(path) == value
    else:
        with path.open("x") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
    return pin(path)


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


def candidate_records():
    pair = read(JOB / "RESULT.json")
    parent = read(JOB / "WAIT.json")
    release_path = WAVE / "MODERATOR_V2_SAME_INODE_RELEASE.json"
    release = read(release_path)
    assert pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"]
    assert parent["native_exit"] == 0 and checked(parent["controller_result"]) == pair
    assert release["parent_actual_wait"] == pin(JOB / "WAIT.json")
    assert release["acquired"] and release["closed"]
    assert release["inode"] == checked(pair["acquisition"])["inode"]
    records = {}
    for role, scope, keys, samples, name in (
        ("daily", DAY, 70614, 72, "MODERATOR_DAILY60_PHYSICAL_AND_SAMPLE_READBACK.json"),
        ("month", MONTH, 25681, 1464, "MODERATOR_MONTH43_PHYSICAL_AND_SAMPLE_READBACK.json"),
    ):
        proof_path = WAVE / name
        proof = read(proof_path)
        business = pair["business"][role]
        wait = checked(pin(JOB / f"{role}.exit.json"))
        assert wait == pair["waits"][role] and wait["native_exit"] == 0
        assert (proof["keys"], proof["samples"]) == (keys, samples)
        assert proof["release"] == pin(release_path)
        receipt = checked(proof["receipt"])
        assert proof["receipt"] == business["receipt"] and receipt["task_id"] == scope
        assert receipt["status"] == "passed" and receipt["complete"]
        for axis, total in (("structure", keys), ("numeric", samples)):
            count = business["coverage"][axis]
            assert count == receipt["observed"]["counts"][axis]
            assert (count["checked"], count["expected"], count["differences"]) == (total, total, 0)
        phase_proofs = {}
        for phase, ref in zip(("compute", "check"), business["exits"], strict=True):
            ended = checked(ref)
            assert ended["phase"] == phase and ended["native_exit"] == ended["supervisor_exit"] == 0
            phase_proofs[phase] = {"exit": ref, "pid": ended["pid"]}
            if "wall_seconds" in ended:
                phase_proofs[phase]["wall_seconds"] = ended["wall_seconds"]
        if role == "month":
            record = {"scope": scope, "formal_keys": keys, "independent_samples": samples,
                      "acceptance": proof["receipt"], "receipt": proof["receipt"], "native": phase_proofs,
                      "inventory": proof["inventory"], "full_key_sha256": proof["full_key_sha256"],
                      "sample_key_sha256": proof["sample_key_sha256"],
                      "all_keys_independent_arithmetic": False, "effects": False}
            checked(record["inventory"])
        else:
            native = checked(proof["native_result"])
            checked(proof["manifest"])
            for ref in native["partitions"]:
                assert pin(Path(ref["path"])) == ref
            record = {"status": "CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", "task_id": scope,
                      "keys": keys, "samples": samples, "provenance_route": DAY_ROUTE,
                      "calculate_only": True, "effects": False, "efficacy_authorized": False,
                      "receipt": proof["receipt"], "native": phase_proofs, "manifest": proof["manifest"],
                      "canonical_key_sha256": proof["canonical_key_sha256"], "product": pin(proof_path),
                      "outer_wait": pin(JOB / "daily.exit.json"), "pair": pin(JOB / "RESULT.json"),
                      "lock_release": pin(release_path), "all_keys_independent_arithmetic": False}
        records[role] = record
    return records


def totals(snapshot, ledger, month_axis, day_axis):
    progress = json.loads(snapshot["raw"][ledger.PROGRESS])
    return {
        axis: [progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]]
        for axis in (month_axis, day_axis)
    }


def main(mode):
    assert mode in ("rehearse", "post")
    records = candidate_records()
    month_ref = save(MONTH_CANDIDATE, records["month"])
    day_ref = save(DAY_CANDIDATE, records["daily"])
    wrappers = LANES / "monthly/wave28/formal_receive_candidate"
    sys.path.insert(0, str(wrappers))
    from rehearse import writer
    month = writer()
    ledger = month.L
    day = module("_existing_daily_adoption", LANES / "daily6/wave2/adopt49.py")
    changes_for = day.changes_for
    changes = FunctionType(changes_for.__code__, changes_for.__globals__ | {
        "TASK": DAY, "KEYS": 70614, "SAMPLES": 72, "CANDIDATE": DAY_CANDIDATE, "ROUTE": DAY_ROUTE,
    })(ledger, day_ref)
    commit = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    commit.__kwdefaults__ = ledger.commit.__kwdefaults__
    ctl = month.shared.CTL
    start = month.shared.snapshot(ctl)
    month_axis, day_axis = month.shared.AXIS, day.S.AXIS
    assert totals(start, ledger, month_axis, day_axis) == {month_axis: [656, 18913538], day_axis: [898, 53565864]}
    expected = {month_axis: [657, 18939219], day_axis: [899, 53636478]}
    if mode == "rehearse":
        test = Path(mkdtemp(prefix="private-wave29-post-", dir=WAVE))
        control, journal = test / "control", test / "journal"
        control.mkdir()
        for name, raw in start["raw"].items():
            (control / name).write_bytes(raw)
    else:
        previous = read(REHEARSAL)
        assert previous["before_hashes"] == {name: sha256(raw).hexdigest() for name, raw in start["raw"].items()}
        assert previous["daily_candidate"] == day_ref and previous["monthly_candidate"] == month_ref
        assert previous["after"] == expected and previous["repeated_additions"] == []
        control, journal = ctl, month.shared.WORK

    monthly = month.publish(control, [records["month"]], work=journal)
    assert monthly["added"] == [MONTH] and not monthly["recovered"]
    with ledger.writer(journal):
        before_day = month.shared.snapshot(control)
        entries = list(map(json.loads, before_day["raw"][ledger.EVENTS].splitlines()))
        current_daily = checked(records["daily"]["product"])
        day_native = checked(current_daily["native_result"])
        sequence = checked(day_native["formal_readback"]["queue"])["tasks"]
        daily_events = [e for e in entries if e.get("event") == DAY_EVENT]
        booked = {e["task_id"] for e in daily_events}
        assert next(task for task in sequence if task not in booked) == DAY
        assert daily_events[-1] == day_native["formal_readback"]["previous_event"]
        assert commit(control, journal, before_day, [day_ref]) == [DAY]
        settled = month.shared.snapshot(control)
        assert commit(control, journal, settled, [day_ref]) == []
    monthly_repeat = month.publish(control, [records["month"]], work=journal)
    assert not monthly_repeat["added"] and not monthly_repeat["recovered"]
    assert month.shared.snapshot(control) == settled
    raw, after = start["raw"], settled["raw"]
    assert after[ledger.INDEX] == raw[ledger.INDEX] and after[ledger.EVENTS].startswith(raw[ledger.EVENTS])
    appended = list(map(json.loads, after[ledger.EVENTS][len(raw[ledger.EVENTS]):].splitlines()))
    assert [e["slots"] for e in appended] == [[MONTH], [DAY]]
    assert appended[0]["evidence"] == records["month"] and appended[1]["evidence"] == day_ref
    old_progress, progress = map(json.loads, (raw[ledger.PROGRESS], after[ledger.PROGRESS]))
    assert {k: v for k, v in old_progress.items() if k not in expected} == {
        k: v for k, v in progress.items() if k not in expected}
    assert totals(settled, ledger, month_axis, day_axis) == expected
    if mode == "rehearse":
        assert month.shared.snapshot(ctl) == start
    dest = REHEARSAL if mode == "rehearse" else FORMAL
    return save(dest, {"status": "PASS_WAVE29_PRIVATE_POST" if mode == "rehearse" else "PASS_WAVE29_FORMAL_POST",
                       "before_hashes": {name: sha256(value).hexdigest() for name, value in raw.items()},
                       "after_hashes": {name: sha256(value).hexdigest() for name, value in after.items()},
                       "daily_candidate": day_ref, "monthly_candidate": month_ref, "after": expected,
                       "events": appended, "repeated_additions": [], "formal_written": mode == "post"})


if __name__ == "__main__":
    result = main(sys.argv[1])
    print(json.dumps(result, ensure_ascii=False))
