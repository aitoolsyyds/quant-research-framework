"""Return true native 29/2018 B evidence without writing the official registry."""
from datetime import datetime
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
WAVE8=HERE.parent
MONTHLY=WAVE8.parent
sys.path.insert(0,str(WAVE8))
import next_recovery as next_job
from compatibility import PUBLISHER, publisher, rehearse


def native_contract(task):
    scope=task["SCOPE"]
    verified=task["doc"](task["RUN"]/"VERIFIED.json")
    node=task["doc"](task["NODE"])
    checked,pin,need=task["checked"],task["pin"],task["need"]
    readset=task["doc"](checked(verified["year_readset"]))
    frozen=readset["frozen_B_states"]
    need(task["digest"](node["isolated_binding"])==node["identity"]
         and node["isolated_binding"]["year_readset"]==pin(task["READSET"])
         and node["isolated_binding"]["adapter"]==pin(WAVE8/"next_entry.py"),
         "Exact annual native binding differs")
    producer=task["exit_readback"](checked(verified["native_compute"]["receipt"]),node,"command")
    check=task["exit_readback"](checked(verified["native_B"]["receipt"]),node,"check_command")
    ready=task["doc"](checked(verified["ready"]))
    comparison=task["doc"](checked(verified["B_report"]))
    receipt=task["doc"](checked(verified["B_receipt"]))
    full=verified["B_summary"]
    phases={"compute":producer,"check":check}
    source=task["doc"](checked({"path":str(WAVE8/"RESULT.json"),
                               "sha256":"651dac49c109c839b71c7a9cd95ed5ae3f3774ba6cc4305432b4f32285782cbb"}))
    target=source["next_candidate"]
    need(ready["key_count"]==frozen["full_keys"]==full["full_keys"]==target["expected_structure_keys"]
         and ready["input_io"]["pid"]==producer["adapter_pid"] and ready["input_io"]["original_quote_opens"]==0
         and comparison["pid"]==check["adapter_pid"] and full==comparison["years"][str(task["YEAR"])]
         and len(verified["parts"])==len(ready["commits"])==target["expected_output_parts"]
         and full["differences"]=={"structure":0,"sample":0}
         and full["sample_states"]==frozen["states"]
         and full["sample_keys"]==frozen["sample_keys"]==target["B_fixed_samples"],
         "Genuine isolated compute or frozen B comparison differs")
    need(receipt["task_id"]==scope and receipt["task_identity"]==node["identity"]
         and receipt["status"]=="passed" and receipt["complete"] is True
         and receipt["scope"]["full_key_sha256"]==frozen["full_key_sha256"]
         and receipt["scope"]["sample_key_sha256"]==frozen["sample_keys_sha256"]
         and (receipt["comparison"]["abs"],receipt["comparison"]["rel"])==(1e-12,1e-10)
         and not any(comparison[k] for k in ("raw_market_opens","A73_quote_payload_opens",
                                            "not_released_results_opened","labels_or_effects")),
         "Independent comparison scope, tolerances or data limits differ")
    for ref in receipt["observed"]["pins"]+receipt["artifacts"]:
        checked(ref)
    need(task["verify_retained"](readset,ready)==verified["parts"],"Production commits do not read back")
    native,full_b=task["ATTEMPTS"],verified["B_receipt"]
    attempts=[]
    for path in sorted(native.glob("compute-*/exit.json")):
        raw=task["doc"](path)
        if raw["native_exit"]!=0 or raw["supervisor_exit"]!=0:
            attempts.append({"attempt":raw["attempt"],"reason":raw["reason"],"native_exit":raw["native_exit"],
                             "wall_seconds":raw["wall_seconds"],"exit":pin(path)})

    v=publisher()
    _, inventory=v.shared.doc(v.shared.INVENTORY,v.shared.INV_SHA)
    record={
        "scope":scope,"formal_keys":full["full_keys"],"independent_samples":full["sample_keys"],
        "acceptance":full_b,"inventory":inventory,"receipt":full_b,
        "native":{phase:{"exit":n["receipt"],"pid":n["adapter_pid"],"wall_seconds":n["seconds"]} for phase,n in phases.items()},
        "full_key_sha256":frozen["full_key_sha256"],"sample_key_sha256":frozen["sample_keys_sha256"],
        "all_keys_independent_arithmetic":False,"effects":False,
    }
    if attempts:
        record["previous_isolated_compute_failures"]=attempts
    return verified,phases,record


def activity_proof(task, phases):
    full_log=[] 
    for line in (WAVE8/"ACTIVITY.jsonl").read_bytes().splitlines():
        row=json.loads(line)
        if row["scope"]==task["SCOPE"]:
            full_log.append(row)
    acquired=[r for r in full_log if r["event"]=="SHARED_HEAVY_LOCK_ACQUIRED"]
    task["need"](bool(acquired),"Missing real shared flock receipt")
    f=task["LOCK"].stat()
    task["need"](all((r["device"],r["inode"])==(f.st_dev,f.st_ino) for r in acquired),"Shared flock inode differed")
    direct=task["doc"](HERE/"OWNED_FLOCK_AND_CHECKPOINT.json")
    pids=direct["own_pids"]
    task["need"](direct["holder"]==acquired[0] and pids[0]==str(acquired[0]["pid"])
                 and all("p"+p+"\n" in direct["descriptors"] for p in pids) and direct["commits"],
                 "Native adapter descriptor and real checkpoint were not observed together")
    queue=[]
    for logfile in sorted(HERE.glob("run*.log")):
        for line in logfile.read_bytes().splitlines():
            if line.startswith(b"{"):
                queue.append(json.loads(line))
    task["need"](any(q["event"]=="EARLIER_TECH_WAITER_OBSERVED" for q in queue)
                 and any(q["event"] in {"EARLIER_TECH_FLOCK_ACQUIRED","EARLIER_TECH_WAITER_EXITED"} for q in queue),
                 "Earlier technical waiter was not honored")
    p=HERE/"LOCK_AND_SCOPE_PROOF.json"
    task["save"](p,{"scope":task["SCOPE"],"activity":full_log,"earlier_queue":queue,
                    "inherited_native_descriptor":task["pin"](HERE/"OWNED_FLOCK_AND_CHECKPOINT.json"),
                    "native_compute_pid":phases["compute"]["adapter_pid"],
                    "native_B_check_pid":phases["check"]["adapter_pid"]})
    return task["pin"](p)


def result(task):
    verified,phases,record=native_contract(task)
    pin,doc,need,save=task["pin"],task["doc"],task["need"],task["save"]
    audit=doc(HERE/"EXISTING_PRODUCTION_AUDIT.json")
    partial=doc(HERE/"LEGACY_PARTIAL_READBACK.json")
    need(not audit["read_only_adoption_candidates"] and len(audit["other_retained_partial_controls"])==19
         and len(partial["rows"])==2 and all(not r["read_only_adoption"] for r in partial["rows"]),
         "Recorded older production screening differs")
    logs=[]
    for code in sorted(HERE.glob("run*.exit")):
        logs.append({"exit":int(code.read_text()),"exit_file":pin(code),"log":pin(code.with_suffix(".log"))})
    need(any(r["exit"]==0 for r in logs),"Actual recovery wrapper has no successful exit")
    proof=activity_proof(task,phases)
    v=publisher()
    live=v.shared.snapshot(v.shared.CTL)
    _,change=v.changes(v.shared.CTL,live,[record])
    before=json.loads(live["raw"][v.L.PROGRESS])[v.shared.AXIS]
    after=json.loads(change[v.L.PROGRESS])[v.shared.AXIS]
    target=HERE/"CANDIDATE_RECORD.json"
    save(target,record)
    ledger=Path(mkdtemp(prefix="ledger-copy-",dir=HERE))
    transaction=ledger/"TRANSACTION_PROOF.json"
    save(transaction,rehearse(v,[record],ledger) | {"record":pin(target)})
    return {
        "status":"PASS","scope":task["SCOPE"],"clickup_task_keys":["02:F03-03"],
        "as_of":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "production":{"new_keys":verified["new_keys"],"retained_keys":verified["retained_keys"],
                      "commits":verified["parts"],"ready":verified["ready"],"runtime_marker":verified["lifecycle"]},
        "native_phases":phases,"B_fixed_comparison":verified["B_summary"],"B_receipt":verified["B_receipt"],
        "B_report":verified["B_report"],"full_key_sha256":record["full_key_sha256"],
        "sample_key_sha256":record["sample_key_sha256"],"verified":pin(task["RUN"]/"VERIFIED.json"),
        "exact_year_readset":verified["year_readset"],"node":pin(task["NODE"]),"queue_and_lock":proof,
        "actual_wrapper_runs":logs,"recovery_entry":pin(WAVE8/"next_recovery.py"),"queue_entry":pin(HERE/"queue.py"),
        "source_inventory":record["inventory"],"existing_production_screen":pin(HERE/"EXISTING_PRODUCTION_AUDIT.json"),
        "close_legacy_controls_readback":pin(HERE/"LEGACY_PARTIAL_READBACK.json"),
        "registration":{"B_record":pin(target),"publisher":pin(PUBLISHER),"copy_transaction":pin(transaction),
              "live":{"bucket_years":before["accepted_bucket_years"],"keys":before["accepted_keys"]},
              "if_posted":{"bucket_years":after["accepted_bucket_years"],"keys":after["accepted_keys"]}},
        "boundary":{"original_market_payload_opens":0,"old_paused_process_resumed":False,
                    "formal_ledger_written":False,"clickup_written":False,"all_keys_arithmetic":False},
        "remaining":["中控独验并决定正式登记。其余旧桶年局部产物不能用纯读直接采纳。"],
    }


if __name__=="__main__":
    t=next_job.adapter()
    mode,=sys.argv[1:]
    if mode=="record":
        print(json.dumps(native_contract(t)[2],ensure_ascii=False,indent=2))
    elif mode=="write":
        out=HERE/"RESULT.json"
        t["save"](out,result(t))
        print(json.dumps(t["pin"](out),ensure_ascii=False))
    else:
        raise SystemExit("Use write or record")
