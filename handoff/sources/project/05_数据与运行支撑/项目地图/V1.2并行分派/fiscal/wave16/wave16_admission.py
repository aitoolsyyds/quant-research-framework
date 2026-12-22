"""Use the formal Wave15 route to admit the next authorized fiscal pair after Cross26."""
from datetime import datetime
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys

import cross_predecessor as cross
from wave15_admission import MODERATOR,OFFICIAL_APPENDS

HOME=Path(__file__).resolve().parent
PRIOR=HOME.with_name("wave15")
BASE=(106,40_761_630)
DENOMINATOR=(192,79_327_674)


def exact_module(alias,path,digest):
    assert sha256(path.read_bytes()).hexdigest()==digest,path
    spec=spec_from_file_location(alias,path)
    module=module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@cache
def previous():
    parent=PRIOR/"formal_post_candidate"
    old={name:sys.modules.get(name) for name in ("run_pair","native_receipt")}
    try:
        prior=exact_module("_wave16_wave15_driver",PRIOR/"run_pair.py","3c8a49baa026aa34ed0681d110cf093a89378d1a66abca5a3f2c8db5326e8126")
        sys.modules["run_pair"]=prior
        native=exact_module("_wave16_wave15_terminal",parent/"native_receipt.py",
            "a6ce491e03e96288023187af26c5ef7c9796d772700d84cd1369f331f7c7cd35")
        sys.modules["native_receipt"]=native
        return exact_module("_wave16_wave15_acceptance",parent/"accept_pair.py",
            "016224cd25423d2a082b3cf9445120ec7e4b27cd6ebcc798fde0c775371cc635")
    finally:
        for name,value in old.items():
            if value is None:
                sys.modules.pop(name,None)
            else:
                sys.modules[name]=value


def live(r):
    a=r.A
    prior=previous()
    assert prior.native.FINAL==PRIOR/"formal_post_candidate/NATIVE_TERMINAL_READBACK.json"
    observed_pin=a.pin(prior.native.FINAL)
    observed=a.read(a.checked(observed_pin))
    proof_pin=observed["production_verification"]
    proof=a.read(a.checked(proof_pin))
    assert observed["status"]=="PASS_ACTUAL_WAVE15_NATIVE_PUBLICATION_TERMINAL_AND_READBACK"
    assert observed["scope"]==proof["scope"]==r.PREVIOUS and observed["same_inode_wave15_closed"]
    assert observed["parent_exit_code"]==0 and proof["verification_published_under_shared_flock"]
    assert observed["published_under_same_inode"]==r.lock_ref()==proof["shared_lock"]
    assert observed["native"]==proof["native"] and all(p["exit_code"]==0 for p in observed["native"].values())
    parent=a.read(a.checked(observed["parent_actual_wait"]))
    assert parent["native_exit"]==0 and parent["source"]=="ACTUAL_PARENT_WAIT"
    adapter=prior.adapter_for(observed_pin,proof_pin)
    base=prior.T.lc.load()[0]["base"]
    official=adapter.read_ledger(prior.T,prior.CONTROL,base)
    totals=(len(official["official"]),sum(official["official"].values()))
    assert totals==BASE and (len(base["months"]),sum(row["total_keys"] for row in base["months"].values()))==DENOMINATOR
    recovered=adapter.accepted_records(prior.T,base,official)
    accepted=recovered[r.PREVIOUS]["recovery"]
    assert accepted["verification"]==proof_pin
    files={name:a.pin(prior.CONTROL/name) for name in prior.L.NAMES}
    assert {name:ref["sha256"] for name,ref in files.items()}=={name:prior.L.sha(raw) for name,raw in official["raw"].items()}
    marker=files[prior.L.INDEX]
    formal_path=PRIOR/"formal_post_candidate/FORMAL_ACCEPTANCE.json"
    formal=a.read(formal_path)
    assert formal["status"]=="PASS_FISCAL_201808_201809_OFFICIAL" and formal["added"]==[r.PREVIOUS]
    assert formal["formal_index"]==marker and formal["actual_native_terminal"]==observed_pin
    assert (formal["official_months"],formal["official_keys"])==BASE
    assert (formal["keys_this_pair"],formal["samples_this_pair"],formal["repeat_added"])==(770796,5832,0)
    review=a.read(a.checked(formal["original_journal_review"]))
    assert review["tested_original_scope"]==r.PREVIOUS and review["real_candidate_binding"]==accepted["adoption_binding"]
    repost_path=formal_path.with_name("moderator_idempotent_repost.json")
    repost=a.read(repost_path)
    assert repost["exit_code"]==0 and json.loads(repost["stdout"])==a.pin(formal_path)
    control,policy,_,_=r.frozen_controls()
    missing=sorted(k for k in base["nodes"] if k.startswith("fiscal162.")
                   and k.split(".")[1:] in policy["fiscal_pairs"] and set(k.split(".")[1:]).isdisjoint(official["official"]))
    assert missing and missing[0]==r.SCOPE
    state=a.scheduler_capture()["tasks"][r.SCOPE]
    node=base["nodes"][r.SCOPE]
    task=node["task"]
    assert state["identity"]==node["identity"] and state["state"]=="pending"
    assert state["compute_attempts"]==state["check_attempts"]==0
    assert all(state[k] is None for k in ("pid","claim_token","receipt","result_identity"))
    assert task["resume_policy"]=="fresh_only" and task["max_attempts"]==1
    assert task["command"][6:8]==[control["path"],control["sha256"]]
    output,attempt=Path(task["outputs"][0]),a.LIVE/"attempts"/r.SCOPE
    assert not output.exists() and not attempt.exists()
    assert not {path for path in HOME.glob("run-*") if path!=r.RUN}
    assert sum(base["months"][month]["total_keys"] for month in r.PERIODS)==r.KEYS
    ps=subprocess.check_output(["/bin/ps","-ww","-axo","pid=,stat=,command="],text=True,timeout=6)
    for row in ps.splitlines():
        _, status, command=row.strip().split(maxsplit=2)
        assert r.SCOPE not in command or status.startswith("Z") or "Python" not in command.split(maxsplit=1)[0]
    old=a.read(HOME.parent/"wave5/LIVE_READBACK.json")
    group={str(k):v for k,v in a.ps_members({54806,67237,67240}).items()}
    assert group==old["observed_process_members"] and all(group[p]["os_state"].startswith("T") for p in ("54806","67237","67240"))
    return {"official_months":totals[0],"official_keys":totals[1],"fiscal_index":marker,"planned_months":DENOMINATOR[0],
        "planned_keys":DENOMINATOR[1],"remaining_keys":DENOMINATOR[1]-totals[1],"prior_parent_wait":observed["parent_actual_wait"],
        "prior_same_lock_release":observed_pin,"fiscal_transaction_files":files,"fiscal_events":files[prior.L.EVENTS]["path"],
        "prior_pair_formal":True,"prior_formal_receipt":a.pin(formal_path),"prior_terminal_readback":observed_pin,
        "prior_idempotent_repost":a.pin(repost_path),"prior_pair_formal_identity":accepted["independent_recovery_identity"],
        "previously_accepted":{k:v["recovery"]["independent_recovery_identity"] for k,v in recovered.items()},
        "task_identity":node["identity"],"original_state":state["state"],"original_attempts":0,
        "original_output":str(output),"original_attempt":str(attempt),"old_processes":group,
        "earliest_frozen_candidates":missing[:5]}


def cache_witness(r,prepared):
    a=r.A
    old=PRIOR/"STAGING.json"
    closure=PRIOR/"VERIFICATION.json"
    prior=a.read(closure)
    prior_stage=a.read(old)
    assert prior["scope"]==r.PREVIOUS and prior["staged"]==a.pin(old)
    assert prepared==prior_stage["prepared_manifest"] and prior_stage["policy"]==r.frozen_controls()[0]
    trace=prior["observed_approved_io"]["compute_ledger"]
    observed=[{k:row[k] for k in ("path","bytes","sha256")} for row in r.read_lines(a.checked(trace))
              if row["event"]=="PREPARED_RETURNED"]
    assert {s["path"]:s for s in observed}=={s["path"]:s for s in prepared}
    assert len(observed)==len(prepared)==709 and sum(s["bytes"] for s in observed)==350760923
    return {"prior_stage":a.pin(old),"prior_actual_io":trace,"prior_original_verification":a.pin(closure),
            "same_exact_prepared_pins":709,"same_read_once_bytes":350760923,
            "source_read_at_preflight":False,"new_period_reuses_old_values":False}


def controller_order(r,path,staged,baseline):
    a=r.A
    assert path==HOME/"CONTROLLER_ORDER.json"
    if not path.is_file():
        print("WAIT_FOR_ACTUAL_CONTROLLER_ORDER_NO_LOCK_ATTEMPT")
        return None
    ref=a.pin(path)
    order=a.read(a.checked(ref))
    assert order["issuer_chat"]==MODERATOR and order["status"]=="RELEASED_FOR_THIS_SCOPE"
    assert order["scope"]==r.SCOPE and order["staging"]==a.pin(r.STAGING)
    assert order["formal_index"]==baseline["fiscal_index"]
    assert order["prior_fiscal_formal_receipt"]==baseline["prior_formal_receipt"]
    assert order["prior_fiscal_same_lock_release"]==baseline["prior_same_lock_release"]
    assert order["shared_lock"]==staged["shared_lock"]==r.lock_ref()
    assert order["cross26_predecessor"]==cross.TASK
    assert order["cross26_attempt"]==staged["cross26_attempt"] and order["cross26_terminal"]==staged["cross26_terminal"]
    assert a.checked(order["cross26_terminal"])==cross.TERMINAL
    closed=cross.read(r,order["cross26_attempt"])
    assert closed is not None and closed==a.read(cross.TERMINAL)
    wait=a.read(a.checked(closed["original_parent_wait"]))
    start,end,now=map(datetime.fromisoformat,(order["start_at"],order["end_at"],a.now()))
    assert datetime.fromisoformat(wait["at"])<=start
    if not start<=now<end:
        print("CONTROLLER_WINDOW_NOT_CURRENT_NO_LOCK_ATTEMPT")
        return None
    return {"ready":True,"controller_order_receipt":ref,
            "cross26_terminal":order["cross26_terminal"],"cross26_parent_wait":closed["original_parent_wait"]}
