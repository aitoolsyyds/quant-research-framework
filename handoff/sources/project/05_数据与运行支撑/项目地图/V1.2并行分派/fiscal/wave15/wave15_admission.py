"""Read the officially recorded June/July predecessor and the next frozen August/September scope."""
from datetime import datetime
from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys
from publication_baseline import DAILY_EVENT,TECH_EVENT

HOME=Path(__file__).resolve().parent
PREVIOUS=HOME.with_name("wave14")
MODERATOR="REF_REDACTED"
TECHNICALS={"SHARADAR:192707/2010":{
    "transaction_sha256":"8224ec9c98d0fd20380cdea90bfc2c2269bc1581117eee9311dc09e141824a84",
    "acceptance_sha256":"89eb4226af948061133e2ff2094fc0b76331390155aeef958c9ad14fbdebf969"}}
OFFICIAL_APPENDS={
    TECH_EVENT:TECHNICALS,
    DAILY_EVENT:{"other39-daily6.56.2023":{
        "formal_path":"daily6/wave14/acceptance56/MODERATOR_FORMAL_ACCEPTANCE.json",
        "acceptance_sha256":"0da76e1b9cc58db041e0c9238f56520142313a8a715db2611f9fed94d12570fb",
        "transaction_sha256":"58f0682fb1e3d861a88e4e5310899036834d4f874e0a45560a8d45b856b8793d",
        "verifier_sha256":"908f4e37dc8f435c1f967474b853e16aaf64c4c06861f23401f871e2e026c5c8",
        "frozen_matrix_sha256":"20e6dd944e1ffdbf27e936b84e1798d07732d970b752952395ce55315768d093",
        "journal_reference_transaction_sha256":TECHNICALS["SHARADAR:192707/2010"]["transaction_sha256"]}},
}


def load(name,path):
    spec=spec_from_file_location(name,path)
    module=module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@cache
def previous():
    current=sys.modules.get("run_pair")
    prior=load("_wave15_wave14_original_driver",PREVIOUS/"run_pair.py")
    sys.modules["run_pair"]=prior
    try:
        return load("_wave15_wave14_original_formal_route",PREVIOUS/"adoption/accept_pair.py")
    finally:
        if current is None:
            del sys.modules["run_pair"]
        else:
            sys.modules["run_pair"]=current


def live(r):
    a=r.A
    prior=previous()
    refs=prior.native_evidence()
    adapter=prior.adapter_for(*refs)
    base=prior.T.lc.load()[0]["base"]
    official=adapter.read_ledger(prior.T,prior.CONTROL,base)
    totals=(len(official["official"]),sum(official["official"].values()))
    assert totals==(104,39_990_834)
    assert (len(base["months"]),sum(row["total_keys"] for row in base["months"].values()))==(192,79_327_674)
    present=adapter.accepted_records(prior.T,base,official)
    fiscal_files={name:a.pin(prior.CONTROL/name) for name in prior.L.NAMES}
    assert {name:prior.L.sha(body) for name,body in official["raw"].items()}=={
        name:ref["sha256"] for name,ref in fiscal_files.items()}
    formal_path=PREVIOUS/"adoption/FORMAL_ACCEPTANCE.json"
    formal=a.read(formal_path)
    assert formal["status"]=="PASS_FISCAL_201806_201807_OFFICIAL" and formal["added"]==[r.PREVIOUS]
    assert (formal["official_months"],formal["official_keys"])==totals
    assert formal["task"]==r.PREVIOUS and formal["formal_index"]==fiscal_files[prior.L.INDEX]
    assert formal["keys_this_pair"]==765450 and formal["samples_this_pair"]==5832 and formal["repeat_added"]==0
    review=a.read(a.checked(formal["original_journal_review"]))
    old_recovery=present[r.PREVIOUS]["recovery"]
    assert review["scope"]==r.PREVIOUS and old_recovery["verification"]==refs[1]
    release_path=PREVIOUS/"moderator_fiscal_custody_1606/ACTUAL_FAILED_PARENT_SAME_LOCK_RELEASE.json"
    release=a.read(release_path)
    terminal=a.read(a.checked(release["validated_result"]))
    wait=a.read(a.checked(release["native_parent_wait"]))
    assert release["validated_result"]==refs[0]
    assert release["parent_exit_preserved"]==wait["native_exit"]==terminal["parent_native_exit"]==1
    assert wait["pid"]==terminal["parent_identity"]["pid"]
    assert a.process_identity(wait["pid"])!=tuple(terminal["parent_identity"]["identity"])
    assert release["status"]=="NATIVE_FAILURE_RETREATED_SAME_LOCK_CONFIRMED" and release["acquired"] and release["closed"]
    assert {key:release[key] for key in r.lock_ref()}==r.lock_ref()
    policy_ref,policy,_,_=r.frozen_controls()
    missing=sorted(key for key in base["nodes"] if key.startswith("fiscal162.")
                   and key.split(".")[1:] in policy["fiscal_pairs"]
                   and set(key.split(".")[1:]).isdisjoint(official["official"]))
    assert missing[0]==r.SCOPE
    node=base["nodes"][r.SCOPE]
    row=a.scheduler_capture()["tasks"][r.SCOPE]
    task=node["task"]
    assert node["identity"]==row["identity"] and row["state"]=="pending"
    assert row["compute_attempts"]==row["check_attempts"]==0
    assert all(row[k] is None for k in ("pid","claim_token","receipt","result_identity"))
    assert task["resume_policy"]=="fresh_only" and task["max_attempts"]==1
    assert task["command"][6:8]==[policy_ref["path"],policy_ref["sha256"]]
    output,attempt=Path(task["outputs"][0]),a.LIVE/"attempts"/r.SCOPE
    assert not output.exists() and not attempt.exists() and not {p for p in HOME.glob("run-*") if p!=r.RUN}
    ps=subprocess.check_output(["/bin/ps","-ww","-axo","pid=,stat=,command="],text=True,timeout=6)
    for line in ps.splitlines():
        _, status, cmd=line.strip().split(maxsplit=2)
        assert r.SCOPE not in cmd or status.startswith("Z") or "Python" not in cmd.split(maxsplit=1)[0]
    old=a.read(HOME.parent/"wave5/LIVE_READBACK.json")
    group={str(k):v for k,v in a.ps_members({54806,67237,67240}).items()}
    assert group==old["observed_process_members"] and all(group[p]["os_state"].startswith("T")
           for p in ("54806","67237","67240"))
    return {"official_months":totals[0],"official_keys":totals[1],"fiscal_index":fiscal_files[prior.L.INDEX],
        "planned_months":192,"planned_keys":79_327_674,"remaining_keys":79_327_674-totals[1],
        "prior_parent_wait":release["native_parent_wait"],"prior_same_lock_release":a.pin(release_path),
        "fiscal_transaction_files":fiscal_files,"fiscal_events":fiscal_files[prior.L.EVENTS]["path"],
        "prior_pair_formal":True,"prior_formal_receipt":a.pin(formal_path),"prior_terminal_readback":refs[0],
        "prior_pair_formal_identity":old_recovery["independent_recovery_identity"],
        "previously_accepted":{k:v["recovery"]["independent_recovery_identity"] for k,v in present.items()},
        "task_identity":row["identity"],"original_state":"pending","original_attempts":0,
        "original_output":str(output),"original_attempt":str(attempt),"old_processes":group,
        "earliest_frozen_candidates":missing[:5]}


def cache_witness(r,prepared):
    a=r.A
    stage=PREVIOUS/"STAGING.json"
    closure=PREVIOUS/"observer/RECOVERED_VERIFICATION.json"
    previous_stage=a.read(stage)
    previous_proof=a.read(closure)
    trace=previous_proof["observed_approved_io"]["compute_ledger"]
    assert previous_proof["scope"]==r.PREVIOUS and previous_proof["staged"]==a.pin(stage)
    assert previous_stage["policy"]==r.frozen_controls()[0] and prepared==previous_stage["prepared_manifest"]
    records=[{k:row[k] for k in ("path","bytes","sha256")} for row in r.read_lines(a.checked(trace))
             if row["event"]=="PREPARED_RETURNED"]
    assert {p["path"]:p for p in prepared}=={p["path"]:p for p in records} and len(records)==len(prepared)==709
    return {"prior_stage":a.pin(stage),"prior_actual_io":trace,"prior_recovered_verification":a.pin(closure),
            "same_exact_prepared_pins":len(records),"same_read_once_bytes":sum(p["bytes"] for p in records),
            "source_read_at_preflight":False,"new_period_reuses_old_values":False}


def controller_order(r,path,staged,baseline):
    a=r.A
    assert path==HOME/"CONTROLLER_ORDER.json"
    if not path.is_file():
        return None
    ref=a.pin(path)
    order=a.read(a.checked(ref))
    assert order["issuer_chat"]==MODERATOR and order["status"]=="RELEASED_FOR_THIS_SCOPE"
    assert order["scope"]==r.SCOPE and order["staging"]==a.pin(r.STAGING)
    assert order["formal_index"]==baseline["fiscal_index"] and order["prior_fiscal_formal_receipt"]==baseline["prior_formal_receipt"]
    assert order["prior_fiscal_same_lock_release"]==baseline["prior_same_lock_release"]
    assert order["shared_lock"]==staged["shared_lock"]==r.lock_ref()
    start,end,now=map(datetime.fromisoformat,(order["start_at"],order["end_at"],a.now()))
    if not start<=now<end:
        return None
    # The sole scheduling owner binds the latest actual predecessor receipts in its order.
    assert order["observed_native_predecessors"]
    for proof in order["observed_native_predecessors"]:
        a.checked(proof)
    return {"ready":True,"controller_order_receipt":ref,
            "observed_native_predecessors":order["observed_native_predecessors"]}
