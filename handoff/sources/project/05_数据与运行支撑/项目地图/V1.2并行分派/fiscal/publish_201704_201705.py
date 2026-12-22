"""Adopt the independently verified April–May 2017 pair with the original fiscal writer."""
from datetime import datetime, timezone
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
from shutil import copyfile
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
FISCAL_HOME = ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03"
V2 = FISCAL_HOME / "fiscal_future56_post_candidate_v2"
V3 = FISCAL_HOME / "fiscal_future56_post_candidate_v3"
WAVE = HERE / "wave7"
APRIL = "fiscal162.201704.201705"
BETWEEN = "fiscal162.201706.201707"
AUGUST = "fiscal162.201708.201709"


def read(path):
    return json.loads(path.read_bytes())


def check_ref(ref):
    path = Path(ref["path"])
    assert path.resolve() == path and sha256(path.read_bytes()).hexdigest() == ref["sha256"], path


def install_collector(field_proof):
    references = field_proof["collector"]
    for key in ("v2_source", "patched_source", "original_ledger"):
        check_ref(references[key])
    record = read(WAVE / "RESULT.json")
    for ref in record["deliverables"]:
        check_ref(ref)
    old_hashes = read(V2 / "V1.2_LIVE_READBACK.json")["collector_hashes"]
    for name, digest in old_hashes.items():
        check_ref({"path": str(V2 / name), "sha256": digest})
    files = {"post.py": WAVE / "staged/post.py", "fiscal_standalone.py": WAVE / "fiscal_standalone.py",
             "fiscal201708_mixed.py": V2 / "fiscal201708_mixed.py", "follow.py": V2 / "follow.py"}
    original = (V2 / "post.py").read_bytes()
    assert original.count(b"import fiscal201708_mixed as mixed") == 1
    assert original.replace(b"import fiscal201708_mixed as mixed", b"import fiscal_standalone as mixed") == files["post.py"].read_bytes()
    if not V3.exists():
        with TemporaryDirectory(dir=FISCAL_HOME) as staging:
            candidate = Path(staging) / V3.name
            candidate.mkdir()
            for name, value in files.items():
                compile(value.read_bytes(), str(value), "exec")
                copyfile(value, candidate / name)
            candidate.rename(V3)
    assert all((V3 / key).read_bytes() == source.read_bytes() for key, source in files.items())
    sys.path.insert(0, str(V3))
    return import_module("post")


def os_stopped():
    raw = subprocess.check_output(["ps", "-p", "54806,67237,67240", "-o", "pid=,ppid=,stat="], text=True)
    rows = {int(pid): (int(parent), state) for pid, parent, state in map(str.split, raw.splitlines())}
    assert set(rows) == {54806, 67237, 67240} and all(state.startswith("T") for _, state in rows.values())
    assert rows[67237][0] == rows[67240][0] == 54806
    return {str(pid): {"parent": parent, "state": state} for pid, (parent, state) in rows.items()}


def publish(proof_path):
    field_proof = read(proof_path)
    assert field_proof["status"] == "PASS" and field_proof["copy"]["journal_tasks"] == [APRIL]
    assert field_proof["copy"]["duplicate_additions"] == 0 and field_proof["copy"]["august_event_prefix_unchanged"]
    post = install_collector(field_proof)
    target, spec, ledger = post.T, post.mixed, post.L
    ctl, work = target.v1.evidence.CTL, target.v1.previous.WORK
    os_before = os_stopped()
    with ledger.writer(work):
        assert not (work / "active.json").exists(), "EXISTING_FISCAL_JOURNAL_REQUIRES_ITS_OWN_REVIEW"
        context, raw_state = target.lc.load()
        base = context["base"]
        before = post.read_ledger(base)
        assert before["raw"] == raw_state["raw"]
        old_rows, old_pause = target.v1.evidence.snapshot(base)
        orphan = target.N["verify_recovery"](base)
        prior, pins, routes = post.verify_prior(context, before, orphan)
        candidate = spec.april_candidate(target, base)
        assert candidate["recovery"]["independent_recovery_identity"] == field_proof["collector"]["april_identity"]
        assert routes[AUGUST] == spec.august.ROUTE and BETWEEN not in prior
        assert candidate["structure_keys"] == 754596 and candidate["prespecified_numeric_cases"] == 5832
        target.closure(candidate, pins)

        def stable_sources(_name):
            target.recheck(pins)
            latest, paused = target.v1.evidence.snapshot(base)
            assert paused is old_pause and all(latest[key] == old_rows[key] for key in (APRIL, BETWEEN, AUGUST))
            assert os_stopped() == os_before

        changes = spec.april_changes(target, base, candidate)
        tx = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
        planned, contents = changes(ctl, before, [candidate])
        post.compare(before, contents, planned, [candidate])
        added = tx(ctl, work, before, [candidate], before_replace=stable_sources)
        assert added == planned
        final = post.read_ledger(base)
        found, new_pins, new_routes = post.verify_prior(context, final, orphan)
        assert found == prior | {APRIL: candidate} == final["index"]["pairs"]
        assert new_routes[APRIL] == spec.APR_ROUTE and new_routes[AUGUST] == spec.august.ROUTE
        assert len(final["official"]) == len(before["official"]) + (2 if added else 0)
        assert sum(final["official"].values()) == sum(before["official"].values()) + (754596 if added else 0)
        target.recheck(new_pins)
        if added:
            actual = final["raw"][ledger.EVENTS][len(before["raw"][ledger.EVENTS]):].splitlines()
            event, = map(json.loads, actual)
            assert event["task_id"] == APRIL and event["standalone_recovery"] == candidate["recovery"]
        assert tx(ctl, work, final, [candidate], before_replace=stable_sources) == []
        assert post.read_ledger(base)["raw"] == final["raw"] and not (work / "active.json").exists()
    return {"status": "FORMAL_FISCAL_APRIL_MAY_ACCEPTED", "at": datetime.now(timezone.utc).isoformat(),
            "added": added, "replay_added": 0, "official_periods": len(final["official"]),
            "official_keys": sum(final["official"].values()), "standalone_prior_routes": {k: new_routes[k] for k in (APRIL, AUGUST)},
            "old_processes": os_before, "old_sqlite_pause_setting": old_pause, "original_check_exit_observed": False,
            "candidate_identity": candidate["recovery"]["independent_recovery_identity"],
            "collector": {f.name: target.pin(f) for f in V3.glob("*.py")},
            "proof": target.pin(proof_path), "after": {k: ledger.sha(raw) for k, raw in final["raw"].items()}}


if __name__ == "__main__":
    proof, = sys.argv[1:]
    result = publish(Path(proof).resolve())
    path = HERE / "formal_201704_201705_acceptance.json"
    if not path.exists():
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(result, ensure_ascii=False))
