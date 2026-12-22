"""Reconstruct the next exact monthly control path using the original annual binder."""
import ast
import json
import os
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent
SCOPE="month61.33.2013"
BUCKET,YEAR=33,2013

sys.path.insert(0,str(MONTHLY/"wave10"))
import recovery
import select_earliest as ranking


def stat_reference(ref):
    file=Path(ref["path"])
    recovery.need(file.is_file() and file.stat().st_size==ref["bytes"],
                  "Original payload pointer or size changed: "+str(file))


def audit_event(event,args):
    if event!="open" or isinstance(args[0],int):
        return
    name,mode,flags=args
    p=Path(os.fsdecode(name)).resolve()
    if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
        recovery.need(p.is_relative_to(HERE) or p==Path("/dev/null"),"WRITE_OUTSIDE_WAVE16 "+str(p))
    exact_axis=p==recovery.ROOT/("因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/"
                                "A_正式月度61网格与列式原型_v66/eligibility_axes.npz")
    if p.suffix.lower() in {".parquet",".zip",".gz",".arrow",".feather",".sqlite",".sqlite3",".db",".zst",".npz"}:
        recovery.need(exact_axis,"PAYLOAD_BODY_OUTSIDE_CONTROL_SCOPE "+str(p))
    recovery.need(p!=recovery.LOCK,"PRODUCTION_LOCK_ACCESS_FORBIDDEN")


def controlled_readset(wave7, node, row, run, isolated_entry):
    source=wave7.read_text()
    func,=(x for x in ast.parse(source).body if isinstance(x,ast.FunctionDef) and x.name=="exact_readset")
    body=ast.get_source_segment(source,func)
    marker="for ref in parts+refs+b_payloads:\n        checked(ref)"
    recovery.need(body.count(marker)==1,"Original readset stage changed")
    body=body.replace(marker,"for ref in parts+refs+b_payloads:\n        stat_reference(ref)")
    ns={"checked":recovery.checked,"doc":recovery.doc,"need":recovery.need,"stat_reference":stat_reference,
        "Path":Path,"entry":isolated_entry,"SCOPE":SCOPE,"BUCKET":BUCKET,"YEAR":YEAR,"RUN":run}
    exec(compile(body,str(wave7)+":control_only", "exec"),ns)
    return ns["exact_readset"](node,row)


def main():
    sys.addaudithook(audit_event)
    recovery.SCOPE=SCOPE
    ranking.SCOPE,ranking.YEAR_LIMIT=SCOPE,YEAR
    selected=ranking.run()
    recovery.need(selected["chosen"]["scope"]==SCOPE and selected["official_totals"]["accepted_bucket_years"]==648
                  and selected["official_totals"]["accepted_keys"]==18694975,"Earliest lawful formal boundary moved")
    owner=recovery.target_ownership(SCOPE)
    run=HERE/SCOPE
    recovery.need((not run.exists() or (run.is_dir() and not any(run.iterdir())))
                  and not any(path.exists() for path in recovery.historical_paths(SCOPE)),
                  "MONTH33_2013_ALREADY_HAS_OWNER_OR_OUTPUT")
    from resume_monthly import prepare, save
    pinned_source=recovery.doc(recovery.HERE/"RESULT.json")["isolated_entry"]
    code=recovery.checked(pinned_source)
    bound_entry=HERE/"next_entry.py"
    if not bound_entry.exists():
        with bound_entry.open("xb") as out:
            out.write(code.read_bytes())
    recovery.need(recovery.pin(bound_entry)["sha256"]==pinned_source["sha256"],"Existing candidate adapter changed")
    sys.path.insert(0,str(MONTHLY/"wave7"))
    import entry as isolated
    node,row,pre=prepare(run,SCOPE,owner,persist=False)
    runner=recovery.checked(recovery.doc(MONTHLY/"wave7/RESULT.json")["runner"])
    readset=controlled_readset(runner,node,row,run,isolated)
    readset["native_date_caps"]={str(k):v for k,v in readset["native_date_caps"].items()}
    recovery.need(sum(x["keys"] for x in readset["expected_parts"].values())==31598
                  and readset["frozen_B_states"]["sample_keys"]==1464
                  and readset["frozen_B_states"]["states"]=={"FINITE":1093,"HELD":24,"SOURCE_NULL":347},
                  "EXACT_2013_KEY_OR_SAMPLE_COUNT_CHANGED")
    run.mkdir(exist_ok=True)
    year_file=run/"YEAR_READSET.json"
    save(year_file,readset)
    argv={label:node["task"][label][:3]+[str(bound_entry),str(run),phase,SCOPE]
          for label,phase in (("command","compute"),("check_command","check"))}
    task=node["task"] | argv
    bind=node["isolated_binding"] | {"task":task,"adapter":recovery.pin(bound_entry),
                                      "year_readset":recovery.pin(year_file)}
    from contracts import digest
    node=node | {"task":task,"isolated_binding":bind,"identity":digest(bind)}
    control=run/f"{SCOPE}.native_plan.json"
    save(control,node)
    save(HERE/"MONTHLY_PRIORITY.json",selected)
    save(HERE/"MONTHLY_CONTROL.json",{
        "status":"NEXT_MONTHLY_EXACT_CONTROL_READY_NO_BODY_REHASH_OR_NATIVE_LAUNCH","scope":SCOPE,
        "native_task_identity":node["identity"],"owner":str(run),"planned_state":str(run/"native_state"),
        "planned_output":task["outputs"][0],"node":recovery.pin(control),"year_readset":recovery.pin(year_file),
        "candidate_adapter":recovery.pin(bound_entry),"historical_router":selected["chosen"],
        "owner_evidence":owner,"prepared_parts":len(readset["prepared_payloads"]),
        "prepared_frames":len(readset["prepared_frames"]),"produced_parts_expected":len(readset["expected_parts"]),
        "encoded_plus_decoded_upper_bytes":readset["exact_annual_row"]["base_encoded_plus_decoded_upper_bytes"],
        "structure_keys":31598,"B_fixed_count":1464,"B_scope":readset["frozen_B_states"],
        "actual_resource":{"produce":node["work_resource"],"check":node["check_resource"],"phase_seconds":task["timeout_seconds"]},
        "frozen_eligibility_control_used":True,"market_or_B_payload_bodies_opened":False,
        "before_activation_rehash_explicit_year_input_body_pins":True,"production_lock_opened":False,
        "formal_write":False,"native_start":False,
    })
    print(json.dumps(recovery.pin(HERE/"MONTHLY_CONTROL.json"),ensure_ascii=False))


if __name__=="__main__":
    main()
