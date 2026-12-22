"""Summarize actual production and cold-read receipts without running formulas."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import launch

WORK = launch.WORK
prior = launch.prior


def phase_summary(run):
    phases = []
    for path in sorted((run / "native").glob("*/*.launch.json")):
        launch_receipt = prior.read(path)
        exit_path = path.with_name(path.name.replace(".launch.", ".exit."))
        exit_receipt = prior.read(exit_path) if exit_path.exists() else None
        if exit_receipt is not None:
            assert exit_receipt["pid"] == launch_receipt["pid"]
            assert exit_receipt["identity"] == launch_receipt["identity"]
            assert exit_receipt["source"] == "OWN_SUBPROCESS_WAIT"
        assert launch_receipt["shared_lock"] == str(prior.LOCK)
        assert launch_receipt["lock_fd_inherited"] is True
        logfile = path.with_name(path.name.replace(".launch.json", ".log"))
        phases.append(dict(kind=path.name.split(".")[0], task=path.parent.name,
                           pid=launch_receipt["pid"], actual_command=launch_receipt["argv"],
                           launch=prior.pin(path), exit=prior.pin(exit_path) if exit_receipt else None,
                           native_exit=exit_receipt["native_exit"] if exit_receipt else None,
                           reason=exit_receipt["reason"] if exit_receipt else None,
                           peak_sampled_rss=exit_receipt["peak_sampled_rss"] if exit_receipt else None,
                           log=prior.pin(logfile) if logfile.exists() else None))
    return phases


def batch(n):
    run = WORK / f"2010_03_{n}"
    manifest = prior.read(run / "PREFLIGHT.json")
    phases = phase_summary(run)
    states, dates, commits = Counter(), set(), []
    for path in sorted((run / "runs" / str(n) / str(n)).glob("block_*/COMMIT.json")):
        c = prior.read(path)
        assert c["native"] == n and c["binding"]["input"] == manifest["production_binding"]
        assert c["keys"] == 316 * len(c["dates"]) and not dates.intersection(c["dates"])
        assert set(c["dates"]).issubset(manifest["target_days"])
        for ref in c["tables"].values():
            assert prior.pin(Path(ref["path"])) == ref
        commits.append(dict(commit=prior.pin(path), files=list(c["tables"].values())))
        dates.update(c["dates"])
        states.update(c["states"])
    assert sum(states.values()) == 316 * len(dates)
    receipt_path = run / "READBACK.json"
    checked = receipt_path.is_file()
    check = prior.read(receipt_path) if checked else None
    if checked:
        producer = [p for p in phases if p["kind"] == "compute"]
        independent, = (p for p in phases if p["task"] == f"{n}_isolated_check")
        preserved = [p for p in phases if p["kind"] == "check" and p is not independent]
        assert len(producer) == (manifest["blocks"] + 11) // 12
        assert all(p["native_exit"] == 0 and p["reason"] is None for p in [*producer, independent])
        assert not preserved or (n == 176451 and len(preserved) == 1 and preserved[0]["native_exit"] == 1)
        rec = check["record"]
        assert len(dates) * 316 == rec["keys"] == manifest["component_keys"]
        assert len(commits) == manifest["blocks"] and check["states"] == dict(states)
        assert rec["samples"] == len(manifest["prespecified_keys"])
        assert check["structure_differences"] == check["numeric_differences"] == 0
        assert check["producer_formula_calls"] == 0 and check["original_comparator_and_tolerance"] is True
        assert set(map(tuple, check["sampled_keys"])) == set(map(tuple, manifest["prespecified_keys"]))
        assert rec["ready"] == prior.pin(run / "runs" / str(n) / "READY.json")
        assert prior.pin(Path(check["checker_code"]["path"])) == check["checker_code"]
    status = "PASS" if checked else "PARTIAL_PRODUCTION" if commits else "NO_COMMITTED_OUTPUT"
    return dict(native=n, state=status, frozen_preflight=prior.pin(run / "PREFLIGHT.json"),
                targets=len(manifest["target_days"]), target_keys=manifest["component_keys"],
                target_blocks=manifest["blocks"], committed_dates=len(dates),
                verified_commits=len(commits), committed_keys=sum(states.values()),
                state_counts=dict(states), produced_and_independently_checked_keys=check["record"]["keys"] if checked else 0,
                independent_numeric_samples=check["record"]["samples"] if checked else 0,
                numeric_differences=0 if checked else None, full_structure_differences=0 if checked else None,
                readback=prior.pin(receipt_path) if checked else None, phases=phases,
                existing_product_before_launch=False, block_artifacts=commits, formal_credit=0)


def finalize():
    journal_path = WORK / "SUPERSESSION.jsonl"
    journal = [json.loads(l) for l in journal_path.read_bytes().splitlines()]
    assert journal[0]["event"] == "LOCK_ACQUIRED"
    assert journal[-1]["event"] == "LEAVING_LOCK_CONTEXT", "RUN_SUPERVISOR_HAS_NOT_TERMINATED"
    start = prior.read(WORK / "STARTUP_PREFLIGHT.json")
    lock = journal[0]
    lock_events = [e for e in journal if e["event"] in ("LOCK_ACQUIRED", "LOCK_ACQUIRED_FOR_RECOVERY")]
    for lease in lock_events:
        assert prior.process_identity(lease["pid"]) != tuple(lease["identity"]), "SUPERVISOR_STILL_ACTIVE"
        assert (prior.LOCK.stat().st_dev, prior.LOCK.stat().st_ino) == (lease["device"], lease["inode"])
    results = [batch(n) for n in launch.CANDIDATES]
    after = launch.ledger()
    assert after["complete_bucket_year_already_posted"] is False
    complete = all(result["state"] == "PASS" for result in results)
    assert not complete or any(e["event"] == "ALL_CANDIDATES_READ_BACK" for e in journal)
    assert prior.pin(Path(start["lineage"]["wave2"]["path"])) == start["lineage"]["wave2"]
    assert prior.pin(Path(start["lineage"]["prior_monthly_terminal"]["path"])) == start["lineage"]["prior_monthly_terminal"]
    status = "PASS" if complete else "ISSUES" if any(r["committed_keys"] for r in results) else "BLOCKED"
    total_ready = sum(r["produced_and_independently_checked_keys"] for r in results)
    checks = sum(r["independent_numeric_samples"] for r in results)
    start_ref = prior.pin(WORK / "STARTUP_PREFLIGHT.json")
    control_pins = [prior.pin(p) for p in sorted(WORK.rglob("*"))
                    if p.is_file() and p.name != "RESULT.json"]
    result = dict(
        status=status, status_scope="PRICE265 original frozen single-native production and independent sample validation",
        at=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        task_keys=["F03-03", "02:F03-03"], clickup_task_id="14znrcgtw53",
        working_directory=str(prior.ROOT),
        shared_lock=dict(leases=lock_events, same_lock_inode=True,
                         separate_recovery_acquisition_preserved=len(lock_events)>1,
                         observed_terminal=journal[-1]),
        wave2_input=start["lineage"]["wave2"], monthly_terminal=start["lineage"]["prior_monthly_terminal"],
        startup_preflight=start_ref, native_supervisor_journal=prior.pin(journal_path),
        execution_commands=dict(preflight=start["preparation_command"],
                                supervisor_commands=[r["command"] for r in lock_events],
                                readback_phase_commands=[p["actual_command"] for r in results for p in r["phases"]
                                                         if p["kind"] == "check"],
                                finalize=list(sys.orig_argv)),
        terminal_errors=[e for e in journal if e["event"] == "TERMINAL_ERROR"],
        verifier_recovery="Frozen original CLI rejected the out-of-tree READY path. Its failure was retained. An isolated cold checker read the authorized output with the original compact decoder and numerical comparator. No shared input rules or production formulas were modified.",
        frozen_definitions=265, components=316, produced_keys=sum(r["committed_keys"] for r in results),
        newly_independently_checked_keys=total_ready, independent_numeric_samples=checks,
        candidate_results=results, outputs=control_pins,
        same_observed_formal_control_hashes=after["source_pins"] == start["official_ledger_before"]["source_pins"],
        official_ledger_readback=after, formal_keys_added=0, official_write=False,
        not_verified=["All-key arithmetic", "forecast efficacy", "actual market-data availability clock",
                      "the rest of 2010 bucket 03 and entire PRICE265 history",
                      "moderator acceptance and any subsequent shared ledger reconciliation"],
    )
    prior.write(WORK / "RESULT.json", result)
    stored = prior.read(WORK / "RESULT.json")
    assert stored["status"] == status and stored["independent_numeric_samples"] == checks
    print(json.dumps(dict(status=status, checked_keys=total_ready, samples=checks,
                          result_sha256=prior.pin(WORK / "RESULT.json")["sha256"])))
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(finalize())
