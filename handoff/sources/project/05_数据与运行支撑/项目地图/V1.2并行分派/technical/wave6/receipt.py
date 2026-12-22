"""Read back canonical bucket coverage and final native-produced evidence."""
from collections import Counter
import json
from pathlib import Path
import sys

import launch
from run_wave6 import gate, now

prior,E,WORK=launch.prior,launch.E,launch.WORK
sys.path.append(str(WORK.parent/"wave5"))
from finalize import batch


def canonical():
    frozen=prior.read(WORK/"STARTUP.json")
    target_ref=frozen["expected_target"]
    p=E.checked(target_ref)
    target=prior.read(p)
    full_ref=prior.pin(prior.GOAL/"technical_full_history_scope_v1"/"BUCKET_YEAR_SCOPE.json")
    partition,=(x for x in prior.read(Path(full_ref["path"]))["rows"] if x["scope_id"]==prior.SCOPE_ID)
    year=E.original.doc(partition["year_scope"])
    jobs={str(r["native"]):r for r in year["jobs"] if r["native"]%64==prior.BUCKET}
    assert set(jobs)==set(target["targets"]) and len(jobs)==partition["native_years"]==38
    rows=[]
    samples=Counter()
    for r in frozen["inventory"]:
        key=str(r["native"])
        days=target["targets"][key]
        job=jobs[key]
        assert r["qualification_keys"]==316*len(days)==job["component_keys"]
        assert len(days)==job["observations"] and E.digest(days)==job["observation_dates_sha256"]
        for sample in r["original_sample_keys"]:
            assert sample[0] in days and sample[1]==f"SHARADAR:{key}"
            samples[tuple(sample)]+=1
        rows.append(dict(native=r["native"],days=len(days),dates_sha256=job["observation_dates_sha256"],
                         keys=job["component_keys"],prespecified_sample_count=len(r["original_sample_keys"]),
                         status="MISSING" if r["needs_production"] else "PREVIOUSLY_VERIFIED"))
    oracle=E.original.doc(frozen["original_expected"])
    original={tuple(r["key"]):r["state"] for r in oracle["expected_rows"]+oracle["stc_expected_rows"]}
    assert samples.keys()==original.keys() and all(n==1 for n in samples.values())
    assert sum(r["keys"] for r in rows)==partition["keys"]==2877496
    assert sum(r["keys"] for r in rows if r["status"]=="MISSING")==2468592
    assert len([r for r in rows if r["status"]=="MISSING"])==31
    assert sum(r["prespecified_sample_count"] for r in rows if r["status"]=="MISSING")==0
    prior.write(WORK/"CANONICAL_CLOSURE.json",dict(
        at=now(),scope_id=prior.SCOPE_ID,qualification_matches=38,qualification_differences=0,
        frozen_partition=partition,frozen_partition_index=full_ref,
        original_expected=frozen["original_expected"],frozen_target=target_ref,
        qualification_keys=partition["keys"],eligible_natives=38,previously_checked_keys=408904,
        originally_prespecified_samples=len(original),original_samples_by_state=dict(Counter(original.values())),
        prior_sample_coverage=56,remaining_native_years=31,remaining_qualification_keys=2468592,
        status="BUCKET_NOT_COMPLETE",native_years=rows))
    print("38 exact date projections, 56 original samples already covered, 31 native-years to produce")


def result():
    start=prior.read(WORK/"STARTUP.json")
    canonical_ref=prior.pin(WORK/"CANONICAL_CLOSURE.json")
    closure=prior.read(Path(canonical_ref["path"]))
    journal=WORK/"TRIALS.jsonl"
    rows=[json.loads(a) for a in journal.read_bytes().splitlines()]
    wait,=(r for r in rows if r["event"]=="LOCK_WAIT")
    lease,=(r for r in rows if r["event"]=="LOCK_ACQUIRED")
    assert lease["pid"]==wait["pid"] and prior.process_identity(lease["pid"])!=tuple(lease["identity"])
    assert rows[-1]["event"]=="LEAVING_LOCK_CONTEXT"
    st=prior.LOCK.stat()
    assert (st.st_dev,st.st_ino)==(lease["device"],lease["inode"])
    cases=[batch(n) for n in launch.CANDIDATES]
    produced=sum(r["committed_keys"] for r in cases)
    verified=sum(r["independently_checked_keys"] for r in cases)
    complete=all(r["state"]=="PASS" for r in cases)
    assert all(r["original_samples_checked"]==0 for r in cases)
    if complete:
        assert produced==verified==159264
        assert all(r["committed_blocks"]==63 and r["full_structure_differences"]==0 for r in cases)
        assert any(r["event"]=="ALL_READ_BACK" for r in rows)
    for n in launch.CANDIDATES:
        gate(n)
    accepted=start["current_verified"]|{
        str(c["native"]):dict(keys=c["independently_checked_keys"],original_samples=0,readback=c["readback"])
        for c in cases if c["state"]=="PASS"
    }
    missing=[r for r in closure["native_years"] if str(r["native"]) not in accepted]
    total=sum(r["keys"] for r in accepted.values())
    assert total+sum(r["keys"] for r in missing)==closure["qualification_keys"]
    assert len(accepted)+len(missing)==closure["eligible_natives"]
    assert sum(r["original_samples"] for r in accepted.values())==56
    ledger=launch.ledger()
    assert ledger["complete_bucket_year_already_posted"] is False
    prior.write(WORK/"RESULT.json",dict(
        status="PASS" if complete else ("ISSUES" if produced else "BLOCKED"),at=now(),
        scope="PRICE265 2010 bucket 03 two isolated native-years with no original numeric samples",
        task_keys=["F03-03","02:F03-03"],clickup_task_id="14znrcgtw53",
        scope_id=prior.SCOPE_ID,
        startup=prior.pin(WORK/"STARTUP.json"),canonical_before=canonical_ref,
        prior_wave5=start["wave5"],original_expected=start["original_expected"],
        approved_prepared_parts=start["approved_prepared_parts"],
        waiting=wait,exclusive_lease=lease,terminal=rows[-1],journal=prior.pin(journal),
        run_commands=dict(preflight=start["preflight_command"],supervisor=lease["launch_command"],finalizer=list(sys.orig_argv)),
        terminal_errors=[r for r in rows if r["event"]=="ERROR"],
        checked_candidates=cases,new_produced_keys=produced,new_checked_keys=verified,
        new_original_samples_checked=0,new_raw_archive_opens=0,
        local_coverage=dict(verified_keys=total,verified_natives=sorted(map(int,accepted)),
                            published_scope_target_keys=closure["qualification_keys"],
                            eligible_natives=closure["eligible_natives"],
                            remaining_native_years=len(missing),remaining_keys=sum(r["keys"] for r in missing),
                            remaining_natives=[r["native"] for r in missing],
                            earlier_checked_frozen_samples=56,new_original_samples_checked=0,
                            previous_sample_states=closure["original_samples_by_state"],
                            all_frozen_sample_keys_covered=True),
        current_formal_ledger_readback=ledger,formal_bucket_years_added=0,formal_keys_added=0,
        own_official_write=False,whole_bucket_complete=False,
        outputs=[prior.pin(p) for p in sorted(WORK.rglob("*")) if p.is_file()],
        remaining=["Moderator readback of wave6 isolated receipts",
                   "Produce and structurally validate the remaining 2010 bucket 03 native-years",
                   "All-key independent arithmetic, measured availability clock, and efficacy beyond the frozen contract"],
    ))
    summary=prior.read(WORK/"RESULT.json")
    assert summary["formal_bucket_years_added"]==0
    print(json.dumps(dict(status=summary["status"],checked=verified,local=total,
                         remaining=len(missing),result_sha256=prior.pin(WORK/"RESULT.json")["sha256"])))
    return 0 if complete else 1


if __name__=="__main__":
    mode,=sys.argv[1:]
    sys.exit({"canonical":canonical,"result":result}[mode]())
