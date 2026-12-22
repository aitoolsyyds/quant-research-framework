"""Revalidate both independently produced comparisons and the copied-ledger rehearsal."""
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import hashlib
import json
import subprocess
import sys

from b_compatibility import HERE, OUT, PRIVATE, SCOPE, build_record, writer
from check_retained import B_HOME, LOCK, PIPE, ROOT, checked, doc, pin, need, save
from finalize import exit_readback

A = HERE / "native_A"
PHASES = ("input","expected","readback","compare")
RECORDER = HERE/"b_compatibility.py"
A_ENTRY = HERE/"a_supplement.py"


def key_digest(keys):
    body = json.dumps(sorted(keys),sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False)
    return hashlib.sha256(body.encode()).hexdigest()


def a_readback():
    need((HERE/"a_run.exit").read_text().strip()=="0","A wrapper exit disagrees")
    frozen = doc(HERE/"A_SUPPLEMENT_PLAN.json")
    p = doc(checked(frozen["original_A_plan"]))
    b = doc(checked(frozen["original_B_scope_preserved"]))
    a_keys = {(month,n,key,"raw") for month,natives in p["independent_sample"]["by_month"].items()
              for n in natives for key in p["exact_scope"]["source_ids"]}
    b_keys = {tuple(key) for key in b["years"]["2012"]["sample"]}
    additional = a_keys - b_keys
    need(set(map(tuple,frozen["keys"]))==additional and len(a_keys)==len(b_keys)==1464
         and len(additional)==671 and len(a_keys&b_keys)==793 and len(a_keys|b_keys)==2135,
         "Frozen A minus B set drift")
    for ref in frozen["exact_prepared_parts"]:
        checked(ref)
    proof = doc(A/"VERIFIED.json")
    row = proof["summary"]
    result = doc(checked(proof["result"]))
    readset = doc(checked(proof["readset"]))
    ready = doc(checked(proof["expectation"]))
    for k in ("oracle","readback","selection"):
        checked(ready[k])
    need(row == result["years"]["2012"] and row["sample_keys"]==671 and row["full_keys"]==25437
         and row["differences"]=={"structure":0,"sample":0} and
         sum(row["sample_states"].values())==671 and
         readset["exact_scope"]["sample_sha"]==key_digest(additional) and
         readset["fixed_tolerance"]=={"abs":1e-12,"rel":1e-10},
         "A numeric or structural comparison drift")
    need(all(result[k]==0 for k in ("raw_market_opens","A73_quote_payload_opens",
                                    "not_released_results_opened","labels_or_effects")), "Unexpected data access")
    for ref in result["real_output_and_oracle_read_events"]:
        checked(ref)
    qa_path = A/"bucket_49/verified_input_v1/input_receipt.json"
    qa=doc(qa_path)
    checked(qa["sample"])
    need(qa["status"]=="PASS_INPUT_ONLY" and qa["selected_natives"]==3
         and qa["bytes"]["payload"]==sum(r["bytes"] for r in frozen["exact_prepared_parts"])==56650329
         and qa["actual_market_opens"]==0 and qa["production_result_opens"]==0, "Original QA budget drift")
    env = doc(HERE/"A_ENTRY_BINDING.json")
    need(pin(A_ENTRY)["sha256"]==env["new_sha256"] and
         pin(Path(env["previous_scope_adapter"]))["sha256"]==env["previous_sha256"] and
         env["global_heavy_lock_used"] is False, "Executed A entry binding drift")
    phases = {}
    for phase in PHASES:
        exit_path=A/phase/"state/attempts"/SCOPE/"compute-001/exit.json"
        task = {"command":[str(ROOT/".venv-qlib/bin/python"),"-B","-u",str(A_ENTRY),"child",phase]}
        phases[phase]=exit_readback(exit_path,{"task":task},"command")
    need(max(x["peak_group_rss_sampled"] for x in phases.values())<=1<<30,"Independent stage resource cap")
    return phases, {
        "scope_counts":frozen["scope_counts"],"additional_count":len(additional),
        "additional_sha256":key_digest(additional),"unique_union_sha256":key_digest(a_keys|b_keys),
        "summary":row,"independent_output":proof["result"],"readset":proof["readset"],
        "frozen_plan":pin(HERE/"A_SUPPLEMENT_PLAN.json"),"input_qa":pin(qa_path),
        "encoded_prepared_input_bytes":qa["bytes"]["payload"],"original_vendor_data_reopened":False,
        "frozen_output_recomputed":False,
    }


def b_readback():
    handshake = HERE/"RESULT.json"
    if handshake.exists():
        report_path = checked(doc(handshake)["copied_ledger_rehearsal"])
    else:
        report_path, = HERE.glob("b-copy-*/TRANSACTION_PROOF.json")
    report = doc(report_path)
    expect = doc(checked(report["candidate"]))
    need(build_record()==expect and (HERE/"b_rehearse.exit").read_text().strip()=="0",
         "Read-only B record no longer regenerates")
    for item in report["settled_copy_pins"].values():
        checked(item)
    v=writer()
    live=v.shared.snapshot(v.shared.CTL)["raw"]
    last_events=[json.loads(line) for line in live[v.L.EVENTS].splitlines()]
    current=[event for event in last_events
             if SCOPE in (event.get("slots") or []) or event.get("task_id")==SCOPE]
    if current:
        need(len(current)==1 and current[0]["event"]==v.EVENT and current[0]["evidence"]==expect,
             "Formal MONTH61 event conflicts with original verified evidence")
    if not handshake.exists():
        need(not current and {k:v.L.sha(raw) for k,raw in live.items()}==report["source_before_sha256"],
             "Live ledger changed after the copied rehearsal")
    return report, expect, pin(report_path), "ADOPTED_SAME_RECORD" if current else "UNPOSTED"


def main():
    phases,a_status=a_readback()
    rehearsal,record,report_pin,live_scope=b_readback()
    lock=subprocess.check_output(["lsof","-Fnpc",str(LOCK)],text=True)
    need(not any(f'p{r["supervisor_pid"]}\n' in lock or f'p{r["adapter_pid"]}\n' in lock
                 for r in phases.values()), "A subprocess unexpectedly holds production lock")
    program=str(ROOT/".venv-qlib/bin/python")
    answer = {
        "status":"PASS","scope":SCOPE,"as_of":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "clickup_task_keys":["02:F03-03"],"a_native_phases":phases,"a_verified":a_status,
        "b_formal_record":rehearsal["candidate"],"b_formal_samples":record["independent_samples"],
        "b_real_native_receipts":record["native"],"b_immutable_signed_receipt":record["receipt"],
        "copied_ledger_rehearsal":report_pin,
        "ledger_baseline":rehearsal["initial"],"ledger_copy_after_one_event":rehearsal["after_one_addition"],
        "production_ledger_unchanged":True,"old_suspended_scheduler_resumed":False,"formal_credit":0,
        "reproduce":{
            "verify_retained":[program,"-B",str(Path(__file__))],
            "regenerate_B_record":[program,"-B",str(RECORDER),"record"],
            "rehearse_B_transaction":[program,"-B",str(RECORDER),"rehearse"],
            "fresh_A_run_in_existing_scope_workdir":[
                [program,"-B",str(HERE/"make_a_entry.py"),"rerun_A02"],
                [program,"-B",str(HERE/"a_supplement_rerun_A02.py"),"preflight"],
                [program,"-B",str(HERE/"a_supplement_rerun_A02.py"),"run"],
            ],
        },
        "controller_adoption":{
            "build":"from b_compatibility import build_record, writer",
            "verify":"record = build_record(); v = writer()",
            "native_dry_check":"v.changes(v.shared.CTL, v.shared.snapshot(v.shared.CTL), [record])",
            "authorized_controller_only_original_commit":"v.publish(v.shared.CTL, [record])",
            "required_readback":"Check unique slot and record equality, projected counter, source digests and unchanged unrelated axes.",
            "constraints":"Synchronize the original shared writer and recover any pending journal before deciding. Match live baseline and stop on conflicts. Supplementary A evidence travels separately to retain B's original sample count and standard event shape.",
        },
        "abnormalities":["Prior stopped check-001 has no native exit or receipt. Formal B evidence on this run uses the actual old compute-001 and the actual isolated check-002."],
        "deliverables":[pin(p) for p in sorted(HERE.rglob("*")) if p.is_file() and p.name != "RESULT.json"],
    }
    result=HERE/"RESULT.json"
    if result.exists():
        earlier=doc(result)
        need(earlier["a_verified"]==a_status and earlier["b_formal_record"]==rehearsal["candidate"],
             "Prior handoff payload mismatch")
        for item in earlier["deliverables"]:
            checked(item)
    else:
        save(result,answer)
    print(json.dumps({"status":"PASS","result":pin(result),
                      "A_additional":a_status["additional_count"],"B":record["independent_samples"],
                      "union":a_status["scope_counts"]["union"],
                      "current_formal_scope":live_scope},ensure_ascii=False))


if __name__ == "__main__":
    main()
