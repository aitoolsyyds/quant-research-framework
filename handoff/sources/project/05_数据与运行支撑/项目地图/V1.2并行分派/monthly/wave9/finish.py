"""Read back both Wave 9 deliverables and build the next protected B record."""
from datetime import datetime
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from zoneinfo import ZoneInfo

import recovery
from compatibility import PUBLISHER, publisher, rehearse

HERE=Path(__file__).resolve().parent


def command(t,file,args):
    return f'.venv-qlib/bin/python -B "{HERE.relative_to(t["ROOT"])}/{file}" {args}'


def evidence(t):
    doc,pin,checked,need=t["doc"],t["pin"],t["checked"],t["need"]
    d=t["RUN"]
    own=doc(d/"VERIFIED.json")
    node=doc(checked(doc(HERE/"QUEUED.json")["recovery_node"]))
    year=doc(checked(own["year_readset"]))
    b_target=year["frozen_B_states"]
    need(t["digest"](node["isolated_binding"])==node["identity"] and
         node["isolated_binding"]["year_readset"]==own["year_readset"],"Native identity is not the queued exact readset")
    c=t["exit_readback"](checked(own["native_compute"]["receipt"]),node,"command")
    b=t["exit_readback"](checked(own["native_B"]["receipt"]),node,"check_command")
    need(c==own["native_compute"] and b==own["native_B"],"Successful native exits changed")
    raw=doc(checked(own["B_receipt"]))
    comp=doc(checked(own["B_report"]))
    ready=doc(checked(own["ready"]))
    summary=comp["years"][str(t["YEAR"])]
    need(t["verify_retained"](year,ready)==own["parts"] and len(own["parts"])==len(year["expected_parts"])
         and ready["input_io"]["pid"]==c["adapter_pid"] and comp["pid"]==b["adapter_pid"]
         and raw["complete"] is True and raw["status"]=="passed" and raw["task_identity"]==node["identity"]
         and raw["task_id"]==t["SCOPE"] and summary==own["B_summary"]
         and summary["differences"]=={"structure":0,"sample":0}
         and summary["sample_states"]==b_target["states"] and summary["sample_keys"]==b_target["sample_keys"]
         and summary["full_keys"]==b_target["full_keys"]==ready["key_count"]
         and raw["scope"]["full_key_sha256"]==b_target["full_key_sha256"]
         and raw["scope"]["sample_key_sha256"]==b_target["sample_keys_sha256"]
         and (raw["comparison"]["abs"],raw["comparison"]["rel"])==(1e-12,1e-10)
         and ready["input_io"]["original_quote_opens"]==0
         and all(not comp[k] for k in ("raw_market_opens","A73_quote_payload_opens",
                                       "not_released_results_opened","labels_or_effects")),
         "Frozen B sample, state, scope, resource or output readback differs")
    for ref in raw["observed"]["pins"]+raw["artifacts"]:
        checked(ref)
    v=publisher()
    _,inv=v.shared.doc(v.shared.INVENTORY,v.shared.INV_SHA)
    record={"scope":t["SCOPE"],"formal_keys":summary["full_keys"],"independent_samples":summary["sample_keys"],
            "acceptance":own["B_receipt"],"inventory":inv,"receipt":own["B_receipt"],
            "native":{phase:{"exit":rc["receipt"],"pid":rc["adapter_pid"],"wall_seconds":rc["seconds"]}
                      for phase,rc in (("compute",c),("check",b))},
            "full_key_sha256":b_target["full_key_sha256"],"sample_key_sha256":b_target["sample_keys_sha256"],
            "all_keys_independent_arithmetic":False,"effects":False}
    return own,record


def run_logs(t):
    doc,pin,need=t["doc"],t["pin"],t["need"]
    entries=[]
    for p in sorted(HERE.glob("production_run*.exit")):
        entries.append({"exit":int(p.read_text()),"exit_marker":pin(p),"log":pin(p.with_suffix(".log"))})
    need(any(e["exit"]==0 for e in entries),"No recorded successful invocation")
    events=[json.loads(line) for line in (HERE/"ACTIVITY.jsonl").read_bytes().splitlines()]
    acquired=[r for r in events if r["event"]=="SHARED_HEAVY_LOCK_ACQUIRED"]
    first=doc(HERE/"OWNED_FLOCK_AND_CHECKPOINT.json")
    initial=doc(HERE/"QUEUE_ADMISSION.json")
    need(first["holder"]==acquired[0] and first["commits"]
         and all(f"p{p}\n" in first["descriptors"] for p in first["own_pids"])
         and initial["existing_holder"]["inode"]==first["holder"]["inode"]
         and any("/fiscal/wave10/" in x for x in initial["existing_holder"]["processes"]),
         "Queue wait or inherited shared lock evidence differs")
    lock=HERE/"LOCK_AND_NATIVE_CHECKPOINT.json"
    proof={"activity_snapshot":events,"before_wait":pin(HERE/"QUEUE_ADMISSION.json"),
           "actual_waiter":pin(HERE/"QUEUED.json"),"initial_commit_and_hold":pin(HERE/"OWNED_FLOCK_AND_CHECKPOINT.json")}
    if lock.exists():
        need(doc(lock)==proof,"Lock observation changed after the first readback")
    else:
        t["save"](lock,proof)
    return entries,pin(lock)


def report(t):
    doc,pin,need,save=t["doc"],t["pin"],t["need"],t["save"]
    s=doc(HERE/"A_SUPPLEMENT_READBACK.json")
    scan=doc(HERE/"EXISTING_PRODUCTION_AUDIT.json")
    need(s["status"]=="PASS" and s["A_only"]==488 and s["distinct_union"]==1952
         and not scan["read_only_adoption_candidates"] and scan["status_counts"]=={"INCOMPLETE_CHECKPOINT_SET":19},
         "Wave 9 accepted scope or fallback screening differs")
    own,record=evidence(t)
    wraps,locks=run_logs(t)
    v=publisher()
    before=v.shared.snapshot(v.shared.CTL)
    eligible,after=v.changes(v.shared.CTL,before,[record])
    need(eligible==[t["SCOPE"]],"Original writer eligibility changed")
    record_path=HERE/"CANDIDATE_RECORD.json"
    if record_path.exists():
        need(doc(record_path)==record,"Annual B record changed after the first readback")
    else:
        save(record_path,record)
    folder=Path(mkdtemp(prefix="ledger-copy-",dir=HERE))
    proof_path=folder/"TRANSACTION_PROOF.json"
    proof=rehearse(v,[record],folder)
    save(proof_path,proof | {"candidate":pin(record_path)})
    pre,post=(json.loads(s[v.L.PROGRESS])[v.shared.AXIS] for s in (before["raw"],after))
    return {
        "status":"PASS","scope":"MONTH61 Wave 9","clickup_task_keys":["02:F03-03"],
        "A_29_2018":{"receipt":pin(HERE/"A_SUPPLEMENT_READBACK.json"),"additional":s["A_only"],
                     "A_B_union":s["distinct_union"],"result":s["A_summary"],"native":s["native_phases"]},
        "existing_complete_audit":pin(HERE/"EXISTING_PRODUCTION_AUDIT.json"),
        "B_43_2013":{"verification":pin(t["RUN"]/"VERIFIED.json"),"record":pin(record_path),
                     "native_compute":own["native_compute"],"native_check":own["native_B"],
                     "native_B_receipt":own["B_receipt"],"B_summary":own["B_summary"],"production_ready":own["ready"],
                     "output_pieces":len(own["parts"]),"exact_year_readset":own["year_readset"],
                     "lock_proof":locks,"wrapper_runs":wraps,"recovery":pin(HERE/"recovery.py"),
                     "execution_command":command(t,"recovery.py","run 2400")},
        "publisher":pin(PUBLISHER),"copy_only_posting_proof":pin(proof_path),
        "formal_progress_at_readback":{"bucket_years":pre["accepted_bucket_years"],"keys":pre["accepted_keys"]},
        "formal_progress_if_adopted":{"bucket_years":post["accepted_bucket_years"],"keys":post["accepted_keys"]},
        "boundary":{"formal_write":False,"clickup_write":False,"old_scheduler_resumed":False,
                    "raw_market_payload_opens":0,"full_key_arithmetic":False},
        "remaining":["中控独验原 A 补充回执，以及 43/2013 原 B 检验与登记候选。"],
        "at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
    }


if __name__=="__main__":
    t=recovery.adapter()
    mode,=sys.argv[1:]
    if mode=="record":
        print(json.dumps(evidence(t)[1],ensure_ascii=False,indent=2))
    else:
        t["need"](mode=="write","Use write or record")
        p=HERE/"RESULT.json"
        t["save"](p,report(t))
        print(json.dumps(t["pin"](p),ensure_ascii=False))
