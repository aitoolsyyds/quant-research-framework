"""Read actual native terminals and hash every accepted block in the wave4 output."""
from collections import Counter
import json
from pathlib import Path
import sys

import launch
from run_wave4 import now, verify_inherited

prior, E, WORK = launch.prior, launch.E, launch.WORK
N, RUN, OUT = launch.NATIVE, launch.RUN, launch.OUT


def phase_evidence():
    phases = []
    for path in sorted((RUN/"native").glob("*/*.launch.json")):
        actual = prior.read(path)
        f = path.with_name(path.name.replace(".launch.", ".exit."))
        exit_info = prior.read(f) if f.exists() else None
        assert actual["shared_lock"] == str(prior.LOCK) and actual["lock_fd_inherited"]
        if exit_info is not None:
            assert exit_info["pid"] == actual["pid"] and exit_info["identity"] == actual["identity"]
            assert exit_info["source"] == "OWN_SUBPROCESS_WAIT"
        log = path.with_name(path.name.replace(".launch.json", ".log"))
        phases.append(dict(task=path.parent.name, kind=path.name.split(".")[0], pid=actual["pid"],
                           argv=actual["argv"], launch=prior.pin(path), exit=prior.pin(f) if exit_info else None,
                           native_exit=exit_info["native_exit"] if exit_info else None,
                           reason=exit_info["reason"] if exit_info else None,
                           rss_cap=actual["rss_cap"],
                           peak_sampled_rss=exit_info["peak_sampled_rss"] if exit_info else None,
                           log=prior.pin(log) if log.exists() else None))
    return phases


def observed_blocks(man):
    inherited = {Path(r["isolated"]["path"]): r["isolated"] for r in man["reused_commits"]}
    all_keys = 0
    produced = 0
    states, dates = Counter(), set()
    checked = []
    for path in sorted((OUT/str(N)).glob("block_*/COMMIT.json")):
        doc = prior.read(path)
        ref = prior.pin(path)
        assert doc["native"] == N and doc["binding"]["input"] == man["production_binding"]
        assert doc["binding"]["schedule"] == man["schedule_sha256"]
        assert doc["keys"] == len(doc["dates"])*316 and not dates.intersection(doc["dates"])
        assert set(doc["dates"]).issubset(man["target_days"])
        assert len(doc["tables"]) == 7
        for name, pin in doc["tables"].items():
            member = path.parent / (name + ".parquet")
            assert prior.pin(member) == pin
        if path in inherited:
            assert inherited[path] == ref
        else:
            produced += doc["keys"]
        all_keys += doc["keys"]
        states.update(doc["states"])
        dates.update(doc["dates"])
        checked.append(dict(commit=ref, inherited=path in inherited, dates=doc["dates"],
                            keys=doc["keys"], tables=list(doc["tables"].values())))
    assert sum(states.values()) == all_keys and all_keys == produced + man["inherited_keys"]
    return checked, produced, all_keys, dict(states)


def evidence():
    man = verify_inherited()
    original = man["original_cold_read"]
    journal_file = WORK/"TRIALS.jsonl"
    journal = [json.loads(l) for l in journal_file.read_bytes().splitlines()]
    assert journal[0]["event"] == "LOCK_ACQUIRED" and journal[-1]["event"] == "LEAVING_LOCK_CONTEXT"
    lock = journal[0]
    assert prior.process_identity(lock["pid"]) != tuple(lock["identity"])
    after = launch.validate_owners()
    blocks, new, all_keys, states = observed_blocks(man)
    phases = phase_evidence()
    segments = [prior.read(p) for p in sorted((RUN/"segments").glob("*.json"))]
    complete = (RUN/"READBACK.json").exists()
    check = prior.read(RUN/"READBACK.json") if complete else None
    raw_reads = sum(r["original_prepared_part_reads"] for r in segments)
    assert raw_reads == 0 and all(not r["result"]["opens"] for r in segments)
    annual_audit_log = [p for p in sorted(OUT.glob("RUN_*.jsonl"))]
    source_open_events = 0
    for p in annual_audit_log:
        rows = [json.loads(line) for line in p.read_bytes().splitlines()]
        assert rows and rows[0]["event"] == "START"
        source_open_events += sum(row["event"] in ("BEFORE_OPEN", "VERIFIED_BUFFER_AND_FOOTER",
                                                  "NATIVE_FRAME_COMMITTED") for row in rows)
    assert source_open_events == 0
    fresh_checks = []
    if complete:
        assert len(phases) == 5 and all(p["native_exit"] == 0 and p["reason"] is None for p in phases)
        assert len(blocks) == 63 and new == 54352 and all_keys == 79632
        assert [r["prior_committed_blocks"] for r in segments] == [20, 32, 44, 56]
        assert [r["new_blocks"] for r in segments] == [12, 12, 12, 7]
        assert check["record"]["ready"] == prior.pin(OUT/"READY.json")
        assert check["record"]["keys"] == all_keys and check["states"] == states
        assert check["numeric_differences"] == check["structure_differences"] == 0
        assert check["producer_formula_calls"] == 0 and check["original_comparator_and_tolerance"]
        assert set(map(tuple, check["sampled_keys"])) == set(map(tuple, man["prespecified_keys"]))
        fresh_checks = [k for k in check["sampled_keys"] if k not in original["checked_numeric_samples"]]
        assert len(fresh_checks) == 8 and len(check["sampled_keys"]) == 12
        assert {tuple(r) for r in fresh_checks} == {tuple(r) for r in original["uncovered_numeric_samples"]}
    delta = [{
        "path": row["path"], "changed_during_task": row != next(
            before for before in man["original_state_before"]["source_pins"] if before["path"] == row["path"]
        ),
    } for row in after["source_pins"]]
    outputs = [prior.pin(p) for p in sorted(WORK.rglob("*")) if p.is_file() and p.name != "RESULT.json"]
    result = dict(
        status="PASS" if complete else ("ISSUES" if new else "BLOCKED"),
        scope="PRICE265 SHARADAR:114563 2010 per-native isolated continuation and independent readback",
        at=now(), task_keys=["F03-03", "02:F03-03"], clickup_task_id="14znrcgtw53",
        native=N, year=prior.YEAR, bucket=prior.BUCKET, lock=lock, scope_id=prior.SCOPE_ID,
        terminal_state=journal[-1], phase_evidence=phases, termination_errors=[r for r in journal if r["event"]=="ERROR"],
        execution_commands=dict(preflight=man["preparation_command"], runtime=lock["command"], finalize=list(sys.orig_argv)),
        preflight=prior.pin(RUN/"PREFLIGHT.json"), native_journal=prior.pin(journal_file),
        readback=prior.pin(RUN/"READBACK.json") if complete else None,
        original_production_binding=man["production_binding"], input_controls=man["original_controls"],
        original_oracle_exit=man["original_oracle_exit"], qualification_array=man["qualification_array"],
        qualification_index=man["qualification_index"], quote_parts=man["quote_parts"],
        old_immutable_commit_count=20, inherited_keys=man["inherited_keys"],
        newly_produced_keys=new, total_complete_and_checked_keys=all_keys if complete else 0,
        unique_committed_keys_at_terminal=all_keys, state_counts=states,
        independent_numeric_samples=len(check["sampled_keys"]) if complete else 0,
        independent_numeric_samples_in_new_blocks=len(fresh_checks),
        full_structure_differences=0 if complete else None, numeric_differences=0 if complete else None,
        prepared_price_parts_reopened=raw_reads, frozen_source_frame_reused=True,
        old_native_wait_exit_unknown_preserved=True,
        independently_verified_blocks=blocks, run_file_hashes=outputs,
        official_write=False, formal_keys_added=0, post_run_formal_readback=after,
        observed_shared_file_changes=delta,
        remaining=["Moderator independent adoption and single-entry reconciliation",
                   "Whole-bucket and PRICE265 all-history readiness",
                   "Independent all-key arithmetic, predictive efficacy, and actual publication or availability times"],
    )
    prior.write(WORK/"RESULT.json", result)
    stored = prior.read(WORK/"RESULT.json")
    assert stored["status"] == result["status"] and stored["newly_produced_keys"] == new
    print(json.dumps(dict(status=stored["status"], new_keys=new, historic_keys=man["inherited_keys"],
                          verified_keys=stored["total_complete_and_checked_keys"],
                          numeric_samples=stored["independent_numeric_samples"],
                          result=prior.pin(WORK/"RESULT.json"))))
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(evidence())
