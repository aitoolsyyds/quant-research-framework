"""Rehearse or publish the June–July 2017 pair using the native three-file transaction."""
import argparse
from datetime import datetime, timezone
import fcntl
from importlib import import_module
import json
from pathlib import Path
from shutil import copyfile
import sys
from tempfile import TemporaryDirectory, mkdtemp
from types import FunctionType


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
GOAL = ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03"
V3 = GOAL / "fiscal_future56_post_candidate_v3"
V4 = GOAL / "fiscal_future56_post_candidate_v4"
PROOF = HERE.parent / "wave8/VERIFICATION.json"
REHEARSAL = HERE / "rehearsal.json"


def collector(install):
    if install and not V4.exists():
        with TemporaryDirectory(dir=GOAL) as temporary:
            path = Path(temporary) / V4.name
            path.mkdir()
            original = (V3 / "post.py").read_text()
            old = "import fiscal_standalone as mixed"
            assert original.count(old) == 1
            (path / "post.py").write_text(original.replace(old, "import fiscal_recovery_201706 as mixed"))
            for name in ("fiscal_standalone.py", "fiscal201708_mixed.py", "follow.py"):
                copyfile(V3 / name, path / name)
            copyfile(HERE / "fiscal_recovery_201706.py", path / "fiscal_recovery_201706.py")
            path.rename(V4)
    if install:
        assert (V4 / "fiscal_recovery_201706.py").read_bytes() == (HERE / "fiscal_recovery_201706.py").read_bytes()
        for name in ("fiscal_standalone.py", "fiscal201708_mixed.py", "follow.py"):
            assert (V4 / name).read_bytes() == (V3 / name).read_bytes()
        assert (V4 / "post.py").read_bytes() == (V3 / "post.py").read_bytes().replace(
            b"import fiscal_standalone as mixed", b"import fiscal_recovery_201706 as mixed")
    sys.path.insert(0, str(V4 if install else V3))
    post = import_module("post")
    adapter = post.mixed if install else import_module("fiscal_recovery_201706")
    return post, adapter


def read_raw(ledger, ctl):
    return {name: (ctl / name).read_bytes() for name in ledger.NAMES}


def seals(ledger, raw):
    return {name: ledger.sha(body) for name, body in raw.items()}


def exclusive(path):
    with path.open("rb") as rival:
        try:
            fcntl.flock(rival, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
    raise AssertionError("Original writer lock was not exclusive")


def prepare(post, adapter):
    target, ledger = post.T, post.L
    context, recorded = target.lc.load()
    base = context["base"]
    live = target.v1.evidence.CTL
    before = adapter.read_ledger(target, live, base)
    assert before["raw"] == recorded["raw"]
    candidate = adapter.candidate(target, base, target.pin(PROOF))
    prior, refs, routes = adapter.verify_prior(target, context, before, target.N["verify_recovery"](base))
    assert prior == before["index"]["pairs"]
    target.closure(candidate, refs)
    changes = adapter.changes_for(target, base, candidate)
    tx = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    planned, contents = changes(live, before, [candidate])
    post.compare(before, contents, planned, [candidate])
    rows, pause = target.v1.evidence.snapshot(base)

    def stable(_name):
        target.recheck(refs)
        latest, current = target.v1.evidence.snapshot(base)
        assert current is pause and latest[adapter.TASK] == rows[adapter.TASK]

    return context, before, candidate, tx, stable, routes


def write_receipt(path, result):
    with path.open("x") as output:
        output.write(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    assert json.loads(path.read_text()) == result


def rehearse():
    post, adapter = collector(False)
    target, ledger = post.T, post.L
    live = target.v1.evidence.CTL
    context, before, candidate, tx, stable, routes = prepare(post, adapter)
    base = context["base"]
    assert adapter.TASK not in before["index"]["pairs"] and len(before["official"]) == 92
    shadow = Path(mkdtemp(dir=HERE, prefix="private_rehearsal_"))
    ctl, work = shadow / "control", shadow / "journal"
    ctl.mkdir(parents=True)
    for name, raw in before["raw"].items():
        ledger.durable(ctl / name, raw)

    class Interrupted(Exception):
        pass

    def interrupt(name):
        stable(name)
        if name == ledger.EVENTS:
            raise Interrupted(name)

    with ledger.writer(work):
        exclusive(work / "export.lock")
        try:
            tx(ctl, work, before, [candidate], before_replace=interrupt)
        except Interrupted as exc:
            assert exc.args == (ledger.EVENTS,)
        else:
            raise AssertionError("Rehearsal did not exercise original recovery journal")
    journal = json.loads((work / "active.json").read_text())
    assert seals(ledger, read_raw(ledger, ctl)) == {
        name: journal["after" if name == ledger.INDEX else "before"][name] for name in ledger.NAMES}
    with ledger.writer(work):
        assert ledger.recover(ctl, work, before_replace=stable) == [adapter.TASK]
        after = adapter.read_ledger(target, ctl, base)
        assert tx(ctl, work, after, [candidate], before_replace=stable) == []
    assert not (work / "active.json").exists()
    post.compare(before, after["raw"], [adapter.TASK], [candidate])
    assert len(after["official"]) == 94 and sum(after["official"].values()) == 36205218
    found, refs, new_routes = adapter.verify_prior(target, context, after, target.N["verify_recovery"](base))
    assert found[adapter.TASK] == candidate and new_routes == routes | {adapter.TASK: adapter.ROUTE}
    target.recheck(refs)
    assert read_raw(ledger, live) == before["raw"]
    result = {"status":"PASS", "recovered":[adapter.TASK], "duplicate_additions":0, "periods":94, "keys":36205218,
              "at":datetime.now(timezone.utc).isoformat(), "proof":target.pin(PROOF),
              "adapter":target.pin(HERE / "fiscal_recovery_201706.py"), "baseline":seals(ledger,before["raw"]),
              "rehearsal_copy":str(shadow)}
    write_receipt(REHEARSAL, result)
    print(json.dumps(result))


def apply():
    post, adapter = collector(True)
    target, ledger = post.T, post.L
    live, work = target.v1.evidence.CTL, target.v1.previous.WORK
    proof = json.loads(REHEARSAL.read_text())
    assert proof["status"] == "PASS" and proof["recovered"] == [adapter.TASK] and proof["duplicate_additions"] == 0
    assert proof["proof"] == target.pin(PROOF) and proof["adapter"] == target.pin(HERE / "fiscal_recovery_201706.py")
    with ledger.writer(work):
        assert not (work / "active.json").exists(), "Existing shared journal requires an explicit readback"
        context, before, candidate, tx, stable, routes = prepare(post, adapter)
        base = context["base"]
        if adapter.TASK not in before["index"]["pairs"]:
            assert proof["baseline"] == seals(ledger, before["raw"])
        added = tx(live, work, before, [candidate], before_replace=stable)
        after = adapter.read_ledger(target, live, base)
        post.compare(before, after["raw"] if added else {}, added, [candidate])
        found, refs, new_routes = adapter.verify_prior(target, context, after, target.N["verify_recovery"](base))
        assert found == before["index"]["pairs"] | {adapter.TASK: candidate}
        assert new_routes == routes | {adapter.TASK: adapter.ROUTE}
        assert tx(live, work, after, [candidate], before_replace=stable) == []
        target.recheck(refs)
        assert read_raw(ledger, live) == after["raw"] and not (work / "active.json").exists()
    result = {"status":"FORMAL_FISCAL_JUNE_JULY_ACCEPTED", "added":added, "duplicate_additions":0,
              "official_periods":len(after["official"]), "official_keys":sum(after["official"].values()),
              "at":datetime.now(timezone.utc).isoformat(), "proof":target.pin(PROOF), "rehearsal":target.pin(REHEARSAL),
              "old_scheduler_exit_observed":False, "standalone_routes":{k:v for k,v in new_routes.items() if k in
              {adapter.TASK,"fiscal162.201704.201705","fiscal162.201708.201709"}}, "ledger_sha256":seals(ledger,after["raw"])}
    receipt = HERE.parent / "formal_201706_201707_acceptance.json"
    if not receipt.exists():
        write_receipt(receipt, result)
    print(json.dumps(result))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("rehearse", "apply"))
    if parser.parse_args().mode == "apply":
        apply()
    else:
        rehearse()
