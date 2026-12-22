"""Execute both unchanged frozen candidates under one exclusive shared lease."""
from datetime import datetime
import os
from pathlib import Path
import sys
import traceback
from zoneinfo import ZoneInfo

import launch

prior = launch.prior
E = launch.E
WORK = launch.WORK
WAVE2 = WORK.parent / "wave2"


def stamp():
    return datetime.now(ZoneInfo("Australia/Melbourne")).isoformat()


def verify_prior():
    result = prior.read(WAVE2 / "RESULT.json")
    assert result["status"] == "PASS" and result["new_produced_keys"] == result["new_formal_keys"] == 0
    for ref in result["delivered"]:
        assert prior.pin(Path(ref["path"])) == ref
    for native in launch.CANDIDATES:
        previous = WAVE2 / f"2010_03_{native}"
        assert not any((previous / name).exists() for name in
                       ("native", "runs", "READBACK.json", f"CHECK_{native}.json"))
        launch.duplicate_gate(native)
    latest = WORK.parents[1] / "monthly/wave2/RESULT.json"
    assert prior.read(latest)["status"] == "PASS"
    return dict(wave2=prior.pin(WAVE2 / "RESULT.json"),
                prior_monthly_terminal=prior.pin(latest), wave2_product_absent=True)


def stage():
    lineage = verify_prior()
    item, context = launch.context()
    prepared = []
    for native in launch.CANDIDATES:
        run = WORK / f"2010_03_{native}"
        if not run.exists():
            launch.stage(native, item, context)
        manifest = launch.check_manifest(native)
        baseline = prior.read(WAVE2 / run.name / "PREFLIGHT.json")
        fields = ("native", "scope", "original_controls", "price_parts", "target_days",
                  "component_keys", "prespecified_keys", "blocks", "qualification_array",
                  "qualification_index", "expected", "ordered_dependencies",
                  "max_new_blocks_per_phase", "phase_rss_cap_bytes")
        assert all(manifest[k] == baseline[k] for k in fields)
        assert all(prior.pin(run / name)["sha256"] ==
                   prior.pin(WAVE2 / run.name / name)["sha256"] for name in prior.CONTROLS)
        prepared.append(dict(native=native, manifest=prior.pin(run / "PREFLIGHT.json"),
                             matched_wave2=prior.pin(WAVE2 / run.name / "PREFLIGHT.json"),
                             component_keys=manifest["component_keys"],
                             samples=len(manifest["prespecified_keys"])))
    evidence = dict(at=stamp(), lineage=lineage, prepared=prepared,
                    official_ledger_before=launch.ledger(), inherited_formulas_unchanged=True,
                    launch_adapter=prior.pin(Path(launch.__file__).resolve()),
                    preparation_command=list(sys.orig_argv))
    prior.write(WORK / "STARTUP_PREFLIGHT.json", evidence)
    print(f"{stamp()} staged 176451 and 123907 with unchanged frozen controls", flush=True)


def append(event, **fields):
    import json
    with (WORK / "SUPERSESSION.jsonl").open("a", encoding="utf-8") as receipt:
        receipt.write(json.dumps(dict(at=stamp(), event=event, **fields), ensure_ascii=False) + "\n")
        receipt.flush()
        os.fsync(receipt.fileno())


def one(lease, native):
    launch.duplicate_gate(native)
    manifest = launch.check_manifest(native)
    run = prior.RUN
    previous = WAVE2 / run.name
    assert not any((previous / name).exists() for name in ("native", "runs", "READBACK.json"))
    (run / "tmp").mkdir(exist_ok=True)
    append("CANDIDATE_START", native=native)
    for i in range(1, manifest["compute_phases_at_most"] + 1):
        task = f"{native}_segment{i:03d}"
        launch.phase_or_reuse(lease, "compute", task)
        summary = prior.read(run / "segments" / (task + ".json"))["result"]
        native_exit = prior.pin(run / "native" / task / "compute.exit.json")
        append("COMPUTE_PHASE_EXIT", native=native, task=task, exit=native_exit,
               complete=summary["complete"], published_blocks=summary["published"])
        print(f"{stamp()} {task} published {summary['published']} blocks, exit 0", flush=True)
        if summary["complete"]:
            break
    assert summary["complete"], "INCOMPLETE_AFTER_FROZEN_PHASE_COUNT"
    launch.phase_or_reuse(lease, "check", str(native))
    append("CHECK_PHASE_EXIT", native=native,
           exit=prior.pin(run / "native" / str(native) / "check.exit.json"))
    launch.readback(native)
    result = prior.read(run / "READBACK.json")
    append("READBACK_COMPLETE", native=native, evidence=prior.pin(run / "READBACK.json"),
           keys=result["record"]["keys"], samples=result["record"]["samples"])
    print(f"{stamp()} {native} checked {result['record']['keys']} keys and {result['record']['samples']} samples", flush=True)


def run():
    assert (WORK / "STARTUP_PREFLIGHT.json").is_file()
    with launch.compute_lease() as lease:
        stat = os.fstat(lease.fileno())
        current = prior.LOCK.stat()
        assert (stat.st_dev, stat.st_ino) == (current.st_dev, current.st_ino)
        append("LOCK_ACQUIRED", path=str(prior.LOCK), device=stat.st_dev, inode=stat.st_ino,
               pid=os.getpid(), identity=prior.process_identity(os.getpid()),
               command=list(sys.orig_argv))
        try:
            for native in launch.CANDIDATES:
                one(lease, native)
            append("ALL_CANDIDATES_READ_BACK")
        except BaseException as error:
            append("TERMINAL_ERROR", error=repr(error), trace=traceback.format_exc(), native=native)
            raise
        finally:
            append("LEAVING_LOCK_CONTEXT")


if __name__ == "__main__":
    func, = sys.argv[1:]
    {"stage": stage, "run": run}[func]()
