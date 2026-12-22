"""Read back and freeze the owned candidate scope and its isolated evidence."""
import json
from pathlib import Path

from bundle import HERE, control_bytes, document, require, write


def main():
    _,base=document(HERE/"binding.json")
    _,config=document(HERE/"config.json")
    _,registry=document(HERE/"registry.json")
    diff,proof=document(HERE/"control_diff.json")
    additions,add_pin=document(HERE/"additional_profile_verification.json")
    regression,checkpoint=document(HERE/"checkpoint_v1/synthetic_checkpoint_verification.json")
    native,native_pin=document(HERE/"synthetic_acceptance.json")
    fiscal,fiscal_pin=document(HERE/"checkpoint_v1/fiscal_frozen_contract_preflight.json")
    require(diff["fiscal_nodes_unchanged"]==9 and len(diff["ordered_tasks"])==10
            and native["actual_outputs_started"]==0 and additions["state_writer_calls"]==0
            and len(regression["cases"])==5 and fiscal["observed_numeric_opens"]==0,"PHASE6_OWNED_EVIDENCE")
    checkpoint_failure=list((HERE/"checkpoint_v1").glob("synthetic_checkpoint_*/compute/state/attempts/*/compute-001/exit.json"))
    failures=[control_bytes(x)[1] for x in checkpoint_failure]
    execs=write(HERE/"native_evidence.json",dict(
        multicase=dict(tool_session=7474,chunk="a267b0",actual_exit=0,verification=native_pin),
        programs=dict(chunk="87d1b7",actual_exit=0,verification=add_pin),
        checkpoints=dict(tool_session=3033,chunk="8d6a60",actual_exit=0,verification=checkpoint),
        exact_fiscal_control=dict(chunk="86ccbe",actual_exit=0,verification=fiscal_pin),
        retained_issues=[
            dict(chunk="3ae068",reason="Synthetic expectation used wrong pause reason. Actual exit -15; scheduler records OPERATOR_STOP.",evidence=failures),
            dict(chunk="ac1397",reason="Additive plan rendering initially iterated the mapping keys when it needed items.",evidence="program_validation_candidate/initial_plan_failure.json"),
        ],
        authentic_price_program_validation_started=False,actual_new_production_started=False,
        full_pipeline_accepted=False))
    dirs=[HERE,HERE/"checkpoint_v1",*(HERE/x for x in ("program_validation_candidate",
          "program_validation_gc_candidate","program_validation_all_candidate"))]
    skip={"delivery_manifest.json","MULTIFAMILY_CANDIDATE_READY.json"}
    files=[control_bytes(p)[1] for folder in dirs for p in sorted(folder.iterdir())
           if p.is_file() and p.name not in skip and p.suffix in {".py",".json",".md"}]
    files.extend(failures)
    require(all(control_bytes(x["path"])[1]==x for x in files),"FROZEN_OWNED_CANDIDATE_READBACK")
    manifest=write(HERE/"delivery_manifest.json",dict(
        status="MULTIFAMILY_AND_CHECKPOINT_CANDIDATE_FROZEN_NO_ACTIVATION",files=files,member_count=len(files),
        code_state="candidate",formal_scope={"definitions":527,"components":578,"work_units":1928},
        unique_runtime_state=diff["state_dir"],existing_fiscal_identities_unchanged=9,
        native_verification=execs,recovery_protocol_not_adopted_into_old_ids=True,
        real_production_calls=0,efficacy_calls=0,full_pipeline_accepted=False))
    entry=write(HERE/"MULTIFAMILY_CANDIDATE_READY.json",dict(
        status="CONTROL_AND_ISOLATED_BEHAVIOR_VERIFIED_PENDING_CONTROLLER_ADOPTION",
        manifest=manifest,base_binding=base,config=config,registry=registry,control_diff=proof,
        gc_binding=document(HERE/"program_validation_gc_candidate/binding.json")[1],
        commands=document(HERE/"candidate_controls.json")[1],
        checkpoint_verification=checkpoint,actual_real_production_started=False,
        full_pipeline_accepted=False,efficacy_started=False))
    print(json.dumps(dict(ready=entry,manifest=manifest,members=len(files)),ensure_ascii=False))


if __name__=="__main__":
    main()
