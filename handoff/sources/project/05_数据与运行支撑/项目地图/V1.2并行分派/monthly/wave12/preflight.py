"""Bind the already authorized control identities and sandbox runtime source hashes."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent
LANES=MONTHLY.parent
sys.path.insert(0,str(MONTHLY/"wave5"))
from check_batch import NATIVE, PIPE, checked, digest, doc, need, pin, save


def snapshot():
    archived=MONTHLY/"wave10/RESULT.json"
    candidate=MONTHLY/"wave11/RESULT.json"
    month=doc(archived)
    node=doc(checked(month["exact_isolated_node"]))
    selection=doc(checked(month["ready_only_preflight"]))
    m_bind=node["isolated_binding"]
    need(node["task"]["id"]==month["scope"]=="month61.33.2012"
         and node["identity"]==digest(m_bind) and selection["node"]==month["exact_isolated_node"]
         and m_bind["year_readset"]==month["year_readset"],"Prior monthly control identity changed")
    published_release=doc(checked(m_bind["frozen_code_release"]))
    source_paths=[NATIVE,PIPE/"scheduler_v2/processes.py"]
    month_code=[]
    for path in source_paths:
        ref,=(p for p in published_release["pins"] if p["path"]==str(path))
        checked(ref)
        month_code.append(ref)

    registration=LANES/"daily6/wave5/REGISTRATION.json"
    d=doc(registration)
    dry=d["dry_runs"]["51_policy_exact"]
    doctor=doc(checked(dry["exit"]))
    body=doc(checked(dry["log"]))
    planned,=body["tasks"]
    need(d["scope"]==planned["id"]=="other39-daily6.51.2023" and body==dry["body"] and body["dry_run"] is True
         and doctor["native_exit"]==0 and body["versions"]["config_sha256"]==d["provisional_config"]["sha256"]
         and body["versions"]["policy_sha256"]==d["policy"]["sha256"],"Exact approved daily control plan changed")
    for ref in (d["provisional_config"],d["policy"],d["entry"]):
        checked(ref)
    dir_board=Path(d["board_root"])
    live_controls={tag:(dir_board/tag).is_file() for tag in ("EXPECTED_READY.json","ORACLE_ROOT_ACCEPTANCE.json","config.json")}
    live_controls["state_dir"]=(dir_board/"state").is_dir()
    daily_code=[]
    for path in (PIPE/"scheduler_v2/pipeline.py",PIPE/"scheduler_v2/contracts.py",LANES/"daily6/wave3/run50.py"):
        ref,=(p for p in d["original_programs"] if p["path"]==str(path))
        checked(ref)
        daily_code.append(ref)
    events=LANES/"daily6/wave6/ACTIVITY.jsonl"
    raw=events.read_bytes()
    if not raw.endswith(b"\n"):
        raw=raw[:raw.rindex(b"\n")+1]
    observations=[item for item in map(json.loads,raw.splitlines()) if item["event"]=="ACTUAL_PREDECESSOR_STATE"]
    last=observations[-1]
    latest={k:{field:last[k].get(field) for field in ("ready","pending","staged_only")}
            for k in ("technical","cross26","fiscal","monthly")}
    latest["at"]=last["at"]
    latest["source"]={"path":str(events),"bytes":len(raw),"sha256":sha256(raw).hexdigest()}
    approve=doc(candidate)
    changed={Path(x["candidate"]["path"]).name:x for x in approve["candidate"]["modules"]}
    modules=("pipeline.py","processes.py","contracts.py","state.py")
    locked_sources={x:pin(PIPE/"scheduler_v2"/x) for x in modules}
    patched={}
    for x in modules:
        p=MONTHLY/"wave11/sandbox/scheduler_v2"/x
        patched[x]=pin(p)
        if x in changed:
            need(patched[x]==changed[x]["candidate"] and locked_sources[x]==changed[x]["original"],"V11 scheduler pins drift")
        else:
            need(patched[x]["sha256"]==locked_sources[x]["sha256"],"Unrelated candidate file differs")
    fixtures={fn:pin(MONTHLY/"wave11/sandbox/validation"/fn) for fn in
              ("acceptance.py","synthetic_adapter.py","validate.py")}
    versions={
        "kind":"SYNTHETIC_INTEGRATION_VERSION_SET",
        "legacy-serial":{"modules":locked_sources,"monthly_phase_supervisor":month_code[0],"handoff":"legacy"},
        "inherited-pair":{"modules":patched,"monthly_phase_supervisor":month_code[0],"handoff":"inherited"},
        "fixture":fixtures,"candidate_evidence":pin(candidate),"production_started":False,
    }
    control={
        "status":"PASS_READBACK_OF_AUTHORIZED_CONTROL_IDENTITIES",
        "at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "monthly":{"scope":month["scope"],"runtime_task_identity":node["identity"],"registered_isolated_node":month["exact_isolated_node"],
                   "year_readset":month["year_readset"],"previous_release":m_bind["frozen_code_release"],
                   "code_pin_chain":month_code,"configured_native_files_not_created":not (Path(node["task"]["cwd"])/"native_state").exists(),
                   "planned_keys":32086,"B_samples":1464,"expected_parts":18,"current_lifecycle":month["operational_state"]},
        "daily":{"scope":d["scope"],"registered_control_plan_task_identity":planned["identity"],
                 "registered_identity_kind":"Original scheduler dry-run control plan only; production identity is assigned from the final Board config and pinned materialized oracle",
                 "scope_identity":body["versions"]["scope_sha256"],"registration":pin(registration),
                 "provisional_config":d["provisional_config"],"policy":d["policy"],"native_plan_exit":dry["exit"],"native_plan_log":dry["log"],
                 "code_pin_chain":daily_code,"current_board_controls":live_controls,
                 "current_predecessors":latest,"planned_keys":63930,"B_samples":72},
        "boundaries":{"prepared_payloads_opened":0,"monthly_year_readset_body_opened":False,
                      "production_lock_opened":False,"formal_queue_changed":False,"formal_state_written":False},
    }
    return control,versions


if __name__=="__main__":
    args=sys.argv[1:]
    need(not args or (len(args)==1 and re.fullmatch(r"[A-Z][A-Z0-9_]{0,30}",args[0])),"Expected an optional new report tag")
    suffix=f"_{args[0]}" if args else ""
    artifacts=[HERE/f"{stem}{suffix}.json" for stem in ("REAL_CONTROL_IDENTITIES","VERSION_CATALOG")]
    need(not any(path.exists() for path in artifacts),"Use a new report tag to preserve prior readbacks")
    control,versions=snapshot()
    for path,row in zip(artifacts,(control,versions)):
        save(path,row)
        print(json.dumps(pin(path),ensure_ascii=False))
