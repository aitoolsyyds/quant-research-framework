"""Reconcile every formal MONTH61 bucket-year, keeping candidate and accepted states distinct."""
from collections import Counter
import json
from pathlib import Path

from controls import A92,A97,B101,B108,CTL,HERE,NUM,PIPE,WAVE,bound,doc,need,publish


GROUPS=[
    ([0],480924,["A96最后三年B91及桶00完整年度中控限定验收_v1.json"]),
    ([8],557540,["A90恢复2013_B79独验中控限定验收_v1.json"]),
    ([1,2],1000339,["A103月度61桶01与02全16年完整生产及独验中控验收_v1.json"]),
    ([3,4],886452,[]),
    ([5,6],834785,["A110_B128月度61桶05与06完整波中控限定验收_v1.json"]),
    ([7,9],892186,["A114_B136月度61桶07与09完整波中控限定验收_v1.json"]),
    ([10,11],1004304,["A116_B140月度61桶10与11完整波中控限定验收_v1.json"]),
    ([35,44],949404,[]),
]
A122_INDEX=CTL/"A122月度61桶12与13全16年实际演算放行索引_v1.json"
PAUSED_PRODUCT=WAVE/"runs/a122_b12_b13_2010_2025"
PAUSED_PLAN=WAVE/"waves/b12_b13_2010_2025/a122_b12_b13_2010_2025/native"


def job_id(s):
    a,b=s.split("_")
    return int(a),int(b)


def approvals(axis,official):
    found={}
    receipts=[]
    for group,count,names in GROUPS:
        slots={(b,y) for b in group for y in range(2010,2026)}
        need(sum(axis[s]["output_rows"] for s in slots)==count,"OFFICIAL_GROUP_KEY_COUNT")
        direct={}
        refs=[]
        if group==[3,4]:
            names=[p.name for p in CTL.glob("A106_B118月度61*中控限定验收_v1.json")]
            for name in names:
                item,pin=doc(CTL/name)
                for label,details in item["jobs"].items():
                    slot=job_id(label)
                    need(slot in slots and slot not in direct and details["keys"]==axis[slot]["output_rows"],
                         "03_04_ACCEPTED_ANNUAL_KEY_MISMATCH")
                    direct[slot]=pin
                refs.append(pin)
            item,pin=doc(CTL/"B124_A108月度61桶03_2020恢复中控限定验收_v1.json")
            need(item["full_keys"]==axis[(3,2020)]["output_rows"] and (3,2020) not in direct,"03_2020_RECOVERY")
            direct[3,2020]=pin
            refs.append(pin)
            need(set(direct)==slots,"03_04_RECEIPT_COVERAGE")
        elif group==[35,44]:
            names=[p.name for p in CTL.glob("A98首波*中控限定验收_v1.json")]
            for name in names:
                item,pin=doc(CTL/name)
                refs.append(pin)
            # A98's final closeout records the official cumulative total, including the two already accepted full buckets.
            end,_=doc(CTL/"A98首波最后六年B104及32年全部中控限定验收_v1.json")
            need(len(refs)>=6 and end["cumulative_after"]==1987868 and 1987868-557540-480924==count,
                 "35_44_CLOSEOUT_CUMULATIVE")
        else:
            for name in names:
                item,pin=doc(CTL/name)
                if group==[0]:
                    n=item["bucket00_total_keys"]
                elif group==[8]:
                    n=item["all16_bucket08_keys"]
                elif group==[7,9]:
                    n=item["full_keys"]
                else:
                    n=item["keys"]
                need(n==count,"ROOT_ACCEPTED_WAVE_TOTAL")
                refs.append(pin)
        receipts.extend(refs)
        for slot in slots:
            need(slot not in found,"DUPLICATE_ACCEPTED_WAVE")
            found[slot]=[direct[slot]] if direct else refs
    need(len(found)==official["accepted_bucket_years"]==224 and
         sum(axis[s]["output_rows"] for s in found)==official["accepted_keys"]==6605934,"OFFICIAL_ACCEPTED_AXIS")
    return found,receipts


def old_complete(axis,index_ref,index):
    candidates={}
    for archive in sorted(PAUSED_PRODUCT.glob("job_*")):
        ready_ref=archive/"RESULT_READY.json"
        if not ready_ref.is_file():
            continue
        ready,ready_pin=doc(ready_ref)
        ticket,ticket_pin=doc(archive/"comparison_ticket.json")
        result=bound(ready["result"])
        native,pid_pin=doc(PAUSED_PLAN/f"exit_{archive.name.removeprefix('job_')}.json")
        manifest=bound(ready["manifest"])
        row,=result["batches"]
        slot=row["bucket"],int(row["year"])
        q=axis[slot]
        need((ticket["bucket"],int(ticket["years"][0]["year"]))==slot and slot[0] in {12,13} and
             row["actual_keys"]==q["output_rows"] and row["key_sha256"]==q["canonical_key_sha256"] and
             ticket["production_release_index"]==index_ref and ready["status"]=="PRODUCED_AWAITING_INDEPENDENT_COMPARISON"
             and all(x["path"]!=str(ready_ref) for x in manifest["files"]),"CANDIDATE_LEGACY_CLOSURE")
        code=native.get("exit",native.get("exit_code",native.get("native_exit")))
        need(code==0 and len(ticket["commits"])>0,"CANDIDATE_LEGACY_FINISHED_NATIVE")
        commits=[bound(x) for x in ticket["commits"]]
        need(sum(x["keys"] for x in commits)==q["output_rows"] and len({x["part"] for x in commits})==len(commits)
             and all(x["identity"]==row["identity"] for x in commits),"CANDIDATE_LEGACY_COMMIT_AXIS")
        candidates[slot]=dict(compute_exit=pid_pin,ready=ready_pin,ticket=ticket_pin,plan=row["plan"],
            producer_summary=ready["result"],commits=ticket["commits"],run_root=row["run_path"],
            independent_expected_ready=index["bucket_independent_expected_ready"][str(slot[0])],
            production_complete=True,normalization_or_numeric_body_reads=0,root_acceptance=False)
    return candidates


def main():
    axis_file=NUM/"C_正式MONTH61资格批次轴_v79/batch_summaries_1024.json"
    full,axis_pin=doc(axis_file,"3cefd2d76b231c016cf52428457b5b672c7a1ef877ff7aeeb934bbfc3d6dd8da")
    axis={(r["bucket"],int(r["year"])):r for r in full}
    need(set(axis)=={(b,y) for b in range(64) for y in range(2010,2026)}
         and sum(x["output_rows"] for x in full)==29870297,"OFFICIAL_AXIS")
    progress,progress_pin=doc(CTL/"阶段进度百分比_当前.json")
    official=progress["MONTH61_formal_axis_current"]
    accepted,old_receipts=approvals(axis,official)
    a97_ready,a97_pin=doc(A97/"PLAN_READY.json")
    scheduled=bound(a97_ready["schedule"])
    need(sum(cfg["readset"]["bytes"] for cfg in scheduled["buckets"]) <= 24*2**20,
         "A97_ANNUAL_SAMPLE_CONTROL_BUDGET")
    samples={}
    for cfg in scheduled["buckets"]:
        readset=bound(cfg["readset"])
        need(readset["bucket"]==cfg["bucket"] and
             sum(x["sample_keys"] for x in readset["years"])==cfg["sample_keys"],
             "A97_ANNUAL_SAMPLE_TOTAL")
        for row in readset["years"]:
            samples[cfg["bucket"],row["year"]]=(row["sample_keys"],row["sample_keys_sha256"])
    jobs={(job["bucket"],job["year"]): (cfg,job) for cfg in scheduled["buckets"] for job in cfg["year_jobs"]}
    need(set(samples)==set(jobs),"A97_MISSING_SAMPLE_KEY_SCOPE")
    need(len(jobs)==992 and len(scheduled["source_ids"])==61,"A97_SCHEDULE_AXIS")
    index,idx=doc(A122_INDEX)
    produced=old_complete(axis,idx,index)
    legacy={}
    for path in sorted(PAUSED_PLAN.glob("native_*.log")):
        b,y=job_id(path.stem.removeprefix("native_"))
        root=A92/f"run_bucket{b:02}_{y}_a101_b12_b13_2010_2025"
        year_plan,plan_pin=doc(PAUSED_PLAN.parents[1]/f"bucket{b:02}_{y}_plan.json")
        phases=year_plan["phase_keys"]
        expected={f'{half}_{node["sequence"]:02d}':node for half,part in phases.items()
                  for node in part["microbatches"]}
        commits={}
        for commit_path in sorted((root/"baseline").glob("*/commit.json")):
            commit,ref=doc(commit_path)
            part=commit_path.parent.name
            node=expected[part]
            need(commit["part"]==part and commit["keys"]==node["keys"]
                 and commit["key_sha256"]==node["expected_canonical_key_sha256"]
                 and commit["complete_wire_match"] is True,"LEGACY_COMMITTED_SCOPE")
            commits[part]=(commit,ref)
        need(len({commit["identity"] for commit,_ in commits.values()}) <= 1,"LEGACY_COMMITTED_IDENTITY")
        legacy[b,y]=dict(log_path=str(path),run_root=str(root),plan=plan_pin,
            committed_keys=sum(x["keys"] for x,_ in commits.values()),required_parts=len(expected),
            committed_parts=len(commits),commit_pins=[ref for _,ref in commits.values()],
            native_completion_record_present=(PAUSED_PLAN/f"exit_{b:02}_{y}.json").is_file())
    need(not set(produced)&set(accepted),"UNBOOKED_COMPLETION_NOT_ACCEPTED")
    _,old_policy=doc(PIPE/"adapters/preview_v10/adoption_candidate.json")
    old_document=bound(old_policy)
    need(set(old_document["month_inputs"])=={"10"} and old_document["month_inputs"]["10"]["years"]==[] and
         old_document["execution_enabled"] is False,"D_OLD_PREVIEW_DOES_NOT_ENABLE_FULL_AXIS")
    rows=[]
    for (b,y), formal in sorted(axis.items()):
        cfg,j=jobs.get((b,y),(None,None))
        if j:
            need((j["expected_keys"],j["expected_key_sha256"])==(formal["output_rows"],formal["canonical_key_sha256"]),
                 "A97_KEY_SCOPE_DIFF")
        overlays=j["overlay_keys"] if j else 0
        route="WAIT_B101_EXPECTATION_AND_ADOPTION"
        if (b,y) in accepted:
            route="ACCEPTED_EXISTING_NO_RECOMPUTE"
        elif (b,y) in produced:
            route="UNBOOKED_COMPLETE_ARCHIVE_CANDIDATE"
        elif b in (12,13):
            route="HELD_OLD_PAUSED_WAVE"
        elif overlays:
            route="HELD_OVERLAY_ORDINARY_INPUT"
        rows.append(dict(bucket=b,year=y,keys=formal["output_rows"],full_key_sha256=formal["canonical_key_sha256"],
            route=route,source_expectation_keys=samples.get((b,y),(None,None))[0],
            source_expectation_keys_sha256=samples.get((b,y),(None,None))[1],overlay_keys=overlays,
            readiness=(j["readiness_route"] if j else "EXISTING_DIVERSE_LEGACY_PROOF"),
            missing_history_keys=(j["cached_no_observation_by_endpoint_keys"] if j else None),
            prepared_bound_upper=(j["base_encoded_plus_decoded_upper_bytes"] if j else None),
            source_readset=(cfg["readset"] if cfg else None),
            official_receipts=accepted.get((b,y),[]),
            unbooked_producer=produced.get((b,y)),legacy_start_evidence=legacy.get((b,y))))
    categories=Counter(x["route"] for x in rows)
    counts=Counter()
    for x in rows:counts[x["route"]]+=x["keys"]
    need(sum(categories.values())==1024 and sum(counts.values())==29870297,"COMPLETE_PARTITION")
    overlays=[x for x in rows if x["overlay_keys"]]
    need(len(overlays)==4 and sum(x["overlay_keys"] for x in overlays)==2318,"EXACT_OVERLAY_DEFICIT")
    publish(HERE/"inventory_v2.json",dict(formal_axis=axis_pin,progress=progress_pin,a97_ready=a97_pin,
        a97_schedule=a97_ready["schedule"],d_old_preview_policy=old_policy,status="METADATA_ONLY_NO_PRODUCTION",
        legacy_paused_release_index=idx,formal_source_ids=scheduled["source_ids"],accepted_receipts=old_receipts,
        rows=rows,route_bucket_years=dict(categories),route_keys=dict(counts),old_processes_resumed=0,
        real_ohlcv_and_output_body_opens=0))
    print(json.dumps(dict(categories=categories,keys=counts,started=sorted(legacy)),ensure_ascii=False))


if __name__=="__main__":
    main()
