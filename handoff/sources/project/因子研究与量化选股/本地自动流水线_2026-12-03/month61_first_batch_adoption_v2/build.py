"""Bind the corrected entry without changing any of the already reviewed 19 task nodes."""
from stage import (HOME,STATE,SUPERVISOR,V1,V1_SHA,bound,doc,ensure_frozen_v1,need,previous,publish,read)
from pathlib import Path


def main():
    ensure_frozen_v1()
    first,first_pin,parent,proof,core,_=previous.checked_bundle(V1_SHA)
    old,_,prior,_=core.load_plan(Path(parent["config"]["path"]),
        Path(parent["registry"]["path"]),verify_inputs=False)
    new,limits,combined,versions=core.load_plan(Path(first["config"]["path"]),
        Path(first["registry"]["path"]),verify_inputs=False)
    need(old==new==STATE and len(prior)==13 and len(combined)==19 and all(combined[k]==v for k,v in prior.items()) and
         versions==proof["versions"] and limits==proof["resource_limits"],"ALL_REVIEWED_TASK_IDENTITIES")
    plan=publish(HOME/"identity_and_limits.json",dict(all_nineteen_nodes_original=True,original_13_unchanged=True,
        config=first["config"],registry=first["registry"],original_19_identity_proof=first["identity_diff"],
        scopes=proof["formal_scope"],limits=limits,prior={k:v["identity"] for k,v in prior.items()},
        next={k:v["identity"] for k,v in combined.items()},new_execution_started=False,effects=False))
    needs=publish(HOME/"native_parent_evidence_contract.json",dict(required_final_event=str(SUPERVISOR/"real_once/010_recovery_verified.json"),
        exact_parent_binding=first["parent"],required_events=["001_started","002_old_nine_settled","008_resume_scheduler_launched",
        "009_resume_scheduler_terminal","010_recovery_verified"],requires_child_real_exit=0,
        older_nonchild_exit_expectation=None,requires_parent_identity_and_original_13_native_receipts=True,
        first_batch_adoption_path=first["future_adoption"],requires_second_manual_approval=False,
        terminal_present_now=(SUPERVISOR/"real_once/010_recovery_verified.json").is_file(),effects=False))
    print(publish(HOME/"binding.json",dict(status="MONTH61_FIRST_BATCH_V2_CANDIDATE_ONLY",effect=False,state=str(STATE),
        previous=first_pin,parent=first["parent"],config=first["config"],registry=first["registry"],
        identity_proof=plan,native_parent_evidence=needs,entry=read(HOME/"stage.py")[0])))


if __name__=="__main__":
    main()
