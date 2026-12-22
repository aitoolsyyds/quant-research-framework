"""Generate ledger-compatible annual evidence, or deliver the verified lock queue state."""
from datetime import datetime
import json
from pathlib import Path
from tempfile import mkdtemp
import sys
from zoneinfo import ZoneInfo

from run import (ATTEMPTS, HERE, INVENTORY, NODE, OUT, READSET, ROOT, RUN, SCOPE, YEAR,
                 checked, digest, doc, exit_readback, lock_status, need, pin, reconcile, save)
sys.path.insert(0,str(HERE.parent/"wave5"))
from compatibility import PUBLISHER, publisher, rehearse

PYTHON=".venv-qlib/bin/python -B"


def cmd(file,args):
    rel=HERE.relative_to(ROOT)
    return f'{PYTHON} "{rel}/{file}" {args}'


def annual_record(v):
    """Adapt exact native evidence to the unchanged writer's normal B record."""
    verified=doc(RUN/"VERIFIED.json")
    node=doc(NODE)
    need(digest(node["isolated_binding"])==node["identity"],"Private annual node identity changed")
    inventory,inv_pin=v.shared.doc(v.shared.INVENTORY,v.shared.INV_SHA)
    row,=(r for r in inventory["rows"] if (r["bucket"],r["year"])==(34,YEAR))
    checked(verified["ready"])
    compute=exit_readback(checked(verified["native_compute"]["receipt"]),node,"command")
    check=exit_readback(checked(verified["native_B"]["receipt"]),node,"check_command")
    need(compute==verified["native_compute"] and check==verified["native_B"],"Native exits do not regenerate")
    rp=verified["B_receipt"]
    r=doc(checked(rp))
    summary=verified["B_summary"]
    scope=r["scope"]
    need(r["status"]=="passed" and r["complete"] is True and r["task_id"]==SCOPE
         and r["task_identity"]==node["identity"] and scope["stage"]=="calculation_correctness_only"
         and scope["efficacy_authorized"] is False and (scope["bucket"],scope["year"])==(34,YEAR)
         and summary["full_keys"]==row["keys"] and summary["sample_keys"]==row["source_expectation_keys"]
         and summary["differences"]=={"structure":0,"sample":0}
         and scope["full_key_sha256"]==row["full_key_sha256"]
         and scope["sample_key_sha256"]==row["source_expectation_keys_sha256"],"B acceptance scope mismatch")
    for ref in r["observed"]["pins"]+r["artifacts"]:
        checked(ref)
    def native(raw):
        return {"exit":raw["receipt"],"pid":raw["adapter_pid"],"wall_seconds":raw["seconds"]}
    record={
        "scope":SCOPE,"formal_keys":row["keys"],"independent_samples":row["source_expectation_keys"],
        "acceptance":rp,"inventory":inv_pin,"receipt":rp,"native":{"compute":native(compute),"check":native(check)},
        "full_key_sha256":scope["full_key_sha256"],"sample_key_sha256":scope["sample_key_sha256"],
        "all_keys_independent_arithmetic":False,"effects":False,
    }
    prefix=[]
    for p in sorted(ATTEMPTS.glob("compute-*/exit.json")):
        if str(p)==compute["receipt"]["path"]:
            continue
        e=doc(p)
        need(e["native_exit"]!=0 or e["supervisor_exit"]!=0,"Duplicate successful production attempts")
        prefix.append({"attempt":e["attempt"],"reason":e["reason"],"native_exit":e["native_exit"],
                       "wall_seconds":e["wall_seconds"],"exit":pin(p)})
    if prefix:
        record["original_failed_attempts"]=prefix
    return record


def file_log(path):
    return pin(path) if path.is_file() else None


def current_terminal():
    v=publisher()
    _,baseline=reconcile(SCOPE,doc(INVENTORY))
    queue=lock_status()
    plan=doc(READSET)
    node=doc(NODE)
    need(checked(node["isolated_binding"]["year_readset"])==READSET
         and digest(node["isolated_binding"])==node["identity"],"Frozen private node no longer matches annual readset")
    note_files=[p for p in (HERE/"run.exit",HERE/"retry.exit") if p.is_file()]
    attempts=[{"exit":int(p.read_text()),"log":file_log(p.with_suffix(".log")),"exit_receipt":pin(p)} for p in note_files]
    started=[pin(p) for p in sorted(ATTEMPTS.glob("*/exit.json"))]
    checkpoints=[pin(p) for p in sorted((OUT/"baseline").glob("*/commit.json"))]
    verified=RUN/"VERIFIED.json"
    evidence={}
    if verified.exists():
        record=annual_record(v)
        before=v.shared.snapshot(v.shared.CTL)
        can,projected=v.changes(v.shared.CTL,before,[record])
        need(can==[SCOPE],"Original publisher does not consider annual evidence eligible")
        axis=json.loads(projected[v.L.PROGRESS])[v.shared.AXIS]
        record_file=HERE/"CANDIDATE_RECORD.json"
        if record_file.exists():
            need(doc(record_file)==record,"Persisted formal candidate changed")
        else:
            save(record_file,record)
        copy=Path(mkdtemp(prefix="ledger-rehearsal-",dir=HERE))
        proof=rehearse(v,[record],copy)
        proof_path=copy/"TRANSACTION_PROOF.json"
        save(proof_path,proof | {"candidate":pin(record_file)})
        evidence={
            "copy_rehearsal":pin(proof_path),"verified":pin(verified),"compatible_record":pin(record_file),"publisher":pin(PUBLISHER),
            "potential_posting":{
                "eligible":can,"bucket_years":axis["accepted_bucket_years"],"keys":axis["accepted_keys"],
            },
        }
        state="PASS"
    elif attempts and attempts[-1]["exit"]==75 and not started and queue["acquisition_denied"]:
        state="BLOCKED"
    else:
        state="ISSUES"
    return {
        "status":state,"scope":SCOPE,"clickup_task_keys":["02:F03-03"],
        "observed_at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "formal_baseline":{"bucket_years":baseline["axis"]["accepted_bucket_years"],
                           "keys":baseline["axis"]["accepted_keys"],"events":baseline["events"]},
        "screening":pin(HERE/"SCREENING.json"),
        "first_checkpoint_readback":file_log(RUN/"FIRST_CHECKPOINT_READBACK.json"),
        "selection":pin(RUN/"SELECTION.json"),"year_readset":pin(READSET),"native_node":pin(NODE),
        "runner":pin(HERE/"run.py"),"isolated_entry":pin(HERE/"entry.py"),"handoff_program":pin(Path(__file__)),
        "commands":{
            "preflight":cmd("run.py","preflight"),"try_acquire_and_run":cmd("run.py","run 0"),
            "executed_bounded_wait":cmd("run.py","run 90"),"readback":cmd("run.py","verify"),
            "B_record":cmd("handoff.py","record"),
        },
        "frozen_output_target":{
            "keys":plan["frozen_B_states"]["full_keys"],"B_samples":plan["frozen_B_states"]["sample_keys"],
            "parts_expected":len(plan["expected_parts"]),"annual_natives":len(plan["native_date_caps"]),
            "prepared_parts":len(plan["prepared_payloads"]),"prepared_frames":len(plan["prepared_frames"]),
            "full_key_sha256":plan["frozen_B_states"]["full_key_sha256"],
            "sample_key_sha256":plan["frozen_B_states"]["sample_keys_sha256"],
        },
        "scope_attempts":attempts,"native_exits":started,"part_checkpoints":checkpoints,"evidence":evidence,
        "queue_probe":queue,"event_log":pin(HERE/"ACTIVITY.jsonl"),
        "preflight":{
            "completed_log":pin(HERE/"preflight.log"),"completed_exit":pin(HERE/"preflight.exit"),
            "earlier_field_shape_error":pin(HERE/"preflight-first.log"),
        },
        "writes":{"old_scheduler_resumed":False,"legacy_product_written":False,"clickup_written":False,
                  "formal_ledger_written":False,"raw_market_payload_read":False},
        "remaining":(["中控独验真实生产与 B 索引回执后按原事务采纳。"] if state=="PASS" else
                     ["共享重算锁释放后，以同一隔离任务再次申请。",
                      "按隔离原生回执处理剩余生产或 B 验收，正式采纳由中控。"]),
    }


if __name__=="__main__":
    action,=sys.argv[1:]
    if action=="record":
        print(json.dumps(annual_record(publisher()),ensure_ascii=False,indent=2))
    else:
        need(action=="result","Use result or record")
        p=HERE/"RESULT.json"
        save(p,current_terminal())
        print(json.dumps(pin(p),ensure_ascii=False))
