"""Read back each isolated candidate, count frozen samples and keep formal credit at zero."""
from collections import Counter
import json
from pathlib import Path
import sys

import launch
from run_wave5 import no_overlap, now

prior, WORK = launch.prior, launch.WORK


def phases(run):
    result=[]
    for p in sorted((run/"native").glob("*/*.launch.json")):
        start=prior.read(p)
        end=p.with_name(p.name.replace(".launch.",".exit."))
        assert start["shared_lock"]==str(prior.LOCK) and start["lock_fd_inherited"] is True
        observed=prior.read(end) if end.is_file() else None
        if observed is not None:
            assert observed["pid"]==start["pid"] and observed["identity"]==start["identity"]
            assert observed["source"]=="OWN_SUBPROCESS_WAIT"
        result.append(dict(task=p.parent.name,mode=p.name.split(".")[0],pid=start["pid"],
            command=start["argv"],launch=prior.pin(p),exit=prior.pin(end) if observed else None,
            native_exit=observed["native_exit"] if observed else None,
            limit_reason=observed["reason"] if observed else None))
    return result


def batch(native):
    run=launch.configure(native)
    plan=prior.read(run/"PREFLIGHT.json")
    child=phases(run)
    produced,counter,dates,blocks=0,Counter(),set(),[]
    for path in sorted((run/"runs"/str(native)/str(native)).glob("block_*/COMMIT.json")):
        record=prior.read(path)
        assert record["native"]==native and record["binding"]["input"]==plan["production_binding"]
        assert record["keys"]==316*len(record["dates"]) and not dates.intersection(record["dates"])
        assert set(record["dates"]).issubset(plan["target_days"])
        assert len(record["tables"])==7
        for field,ref in record["tables"].items():
            assert prior.pin(path.parent/(field+".parquet"))==ref
        dates.update(record["dates"])
        produced+=record["keys"]
        counter.update(record["states"])
        blocks.append(dict(commit=prior.pin(path),tables=list(record["tables"].values())))
    assert sum(counter.values())==produced
    output=run/"READBACK.json"
    complete=output.is_file()
    proof=prior.read(output) if complete else None
    cases=Counter()
    if complete:
        assert all(p["native_exit"]==0 and p["limit_reason"] is None for p in child)
        assert len([p for p in child if p["mode"]=="compute"])==plan["compute_phases_at_most"]
        assert len([p for p in child if p["task"]==f"{native}_isolated_check"])==1
        assert produced==plan["component_keys"]==proof["record"]["keys"] and len(blocks)==plan["blocks"]
        assert proof["states"]==dict(counter) and proof["structure_differences"]==0
        assert proof["numeric_differences"]==0 and proof["producer_formula_calls"]==0
        assert proof["record"]["ready"]==prior.pin(run/"runs"/str(native)/"READY.json")
        all_expected=prior.read(run/"EXPECTED_READY.json")
        samples={tuple(r["key"]):r for r in all_expected["expected_rows"]+all_expected["stc_expected_rows"]
                 if r["key"][1]==f"SHARADAR:{native}"}
        assert samples.keys()==set(map(tuple,proof["sampled_keys"]))
        assert samples.keys()==set(map(tuple,plan["prespecified_keys"]))
        cases.update(r["state"] for r in samples.values())
    parts=0
    segments=[prior.read(p) for p in sorted((run/"segments").glob("*.json"))]
    for index,r in enumerate(segments):
        assert r["result"]["opens"]==(plan["price_parts"] if index==0 else [])
        parts+=len(r["result"]["opens"])
    if complete:
        assert parts==12 and sum(r["result"]["published"] for r in segments)==plan["blocks"]
    return dict(native=native,target_keys=plan["component_keys"],committed_keys=produced,
        state="PASS" if complete else ("PARTIAL" if produced else "NOT_RUN"),
        independently_checked_keys=proof["record"]["keys"] if complete else 0,
        independently_checked_sample_states=dict(cases), original_samples_checked=sum(cases.values()),
        numeric_differences=0 if cases else None, full_structure_differences=0 if complete else None,
        committed_blocks=len(blocks), output_states=dict(counter), original_prepared_parts_opened=parts,
        original_price_archive_reads=0, original_prepared_parts_reopened_after_first=0,
        launch_preflight=prior.pin(run/"PREFLIGHT.json"), readback=prior.pin(output) if complete else None,
        native_phases=child, block_artifacts=blocks, formal_credit=0)


def finalize():
    startup=prior.read(WORK/"STARTUP.json")
    journal_file=WORK/"TRIALS.jsonl"
    journal=[json.loads(line) for line in journal_file.read_bytes().splitlines()]
    assert journal[0]["event"]=="LOCK_ACQUIRED" and journal[-1]["event"]=="LEAVING_LOCK_CONTEXT"
    lock=journal[0]
    assert prior.process_identity(lock["pid"])!=tuple(lock["identity"])
    current=prior.LOCK.stat()
    assert (current.st_dev,current.st_ino)==(lock["device"],lock["inode"])
    for n in launch.CANDIDATES:
        no_overlap(n)
    candidates=[batch(n) for n in launch.CANDIDATES]
    new_total=sum(r["committed_keys"] for r in candidates)
    verified_new=sum(r["independently_checked_keys"] for r in candidates)
    full=all(r["state"]=="PASS" for r in candidates)
    verified_prior=startup["current_verified"]
    verified=verified_prior|{str(r["native"]):r for r in candidates if r["state"]=="PASS"}
    all_inputs=prior.read(Path(startup["frozen_keeper"]["path"]))["targets"]
    missing=sorted(set(all_inputs)-set(verified),key=int)
    local_total=sum(len(all_inputs[n])*316 for n in verified)
    assert len(all_inputs)==38
    expected=prior.read(Path(startup["expected"]["path"]))
    samples=expected["expected_rows"]+expected["stc_expected_rows"]
    sample_states=Counter(r["state"] for r in samples if r["key"][1].split(":")[-1] in verified)
    new_samples=Counter()
    for r in candidates:new_samples.update(r["independently_checked_sample_states"])
    if full:
        assert verified_new==164952 and new_total==verified_new
        assert len(missing)==31 and len(verified)==7 and sum(sample_states.values())==56
        assert dict(new_samples)=={"SOURCE_NULL":8,"FINITE":4}
    official=launch.ledger()
    assert official["complete_bucket_year_already_posted"] is False
    outcome=dict(
        status="PASS" if full else ("ISSUES" if new_total else "BLOCKED"),
        scope="2010/03 PRICE265 three isolated per-native targets and local coverage reconciliation",
        task_keys=["F03-03","02:F03-03"],clickup_task_id="14znrcgtw53",at=now(),
        frozen_definitions=265,output_components=316,scope_id=prior.SCOPE_ID,
        execution_commands=dict(preflight=startup["preflight_command"],runtime=lock["launch_command"],
                                finalizer=list(sys.orig_argv)),
        shared_lock=lock,terminal_state=journal[-1],
        native_journal=prior.pin(journal_file),
        errors=[e for e in journal if e["event"]=="ERROR"],
        startup=prior.pin(WORK/"STARTUP.json"),
        source_control=dict(frozen_target=startup["frozen_keeper"],frozen_expected=startup["expected"],
                            released_prepared_parts=startup["prepared_input_parts"],
                            prior_wave_evidence=startup["previous_wave_evidence"]),
        candidates=candidates,new_produced_keys=new_total,independently_checked_new_keys=verified_new,
        independently_checked_new_original_sample_states=dict(new_samples),
        existing_scope_already_verified=verified_prior,
        local_coverage=dict(verified_natives=sorted(map(int,verified)),verified_keys=local_total,
            target_natives=len(all_inputs),target_keys=startup["qualification_keys"],
            missing_natives=list(map(int,missing)),missing_keys=startup["qualification_keys"]-local_total,
            original_prespecified_samples_checked=sum(sample_states.values()),original_sample_target=56,
            original_samples_by_expected_state=dict(sample_states)),
        whole_bucket_year_complete=False,formal_bucket_years_added=0,formal_keys_added=0,official_write=False,
        post_run_ledger=official,
        original_archive_read_count=0,
        output_hashes=[prior.pin(p) for p in sorted(WORK.rglob("*")) if p.is_file() and p.name!="RESULT.json"],
        pending=["Moderator independent readback and coordination",
                 "Uncomputed 2010/03 eligible securities and overall PRICE265 historical coverage",
                 "Independent all-key arithmetic, research efficacy and measured actual availability"],
    )
    prior.write(WORK/"RESULT.json",outcome)
    actual=prior.read(WORK/"RESULT.json")
    assert actual["status"]==outcome["status"] and actual["formal_keys_added"]==0
    print(json.dumps(dict(status=actual["status"],new_keys=new_total,local_verified_keys=local_total,
                         scope_sample_count=sum(sample_states.values()),
                         result_sha256=prior.pin(WORK/"RESULT.json")["sha256"])))
    return 0 if full else 1


if __name__=="__main__":
    sys.exit(finalize())
