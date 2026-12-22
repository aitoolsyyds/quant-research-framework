"""Read back the candidate and preserve independent readiness and resource proofs."""
from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
import sys

from pipeline import binding,first_takeover,plan
from scheduling import COMPARE_RSS
from upstream import BASE,FISCAL_TASK,HERE,MOM_TASK,STATE,bundle_tools


def main():
    tools=bundle_tools()
    active,binding_ref=binding(tools)
    cfg=tools.checked(active["config"])
    proof=tools.checked(active["identity_diff"])
    native,native_pin=tools.document(HERE/"synthetic_resource_verification.json")
    fiscal=tools.checked(active["fiscal_preflight"])
    expected,plan_pin=tools.document(HERE/"combined_plan.json")
    core=tools.load_core(active["upstream"])
    old=inspect.getsource(core.execute)
    from scheduling import enable
    new=old.replace("            for task_id, node in plan.items():",
                    "            for task_id, node in _multifamily_check_first(plan, rows):")
    assert old!=new and len(old.splitlines())==len(new.splitlines())
    delta=tools.write(HERE/"dispatch_delta.json",dict(
        frozen_scheduler=tools.checked(active["upstream"]["scheduler_ready"])["entry"],
        compiled_execute_source_before_sha256=sha256(old.encode()).hexdigest(),
        compiled_execute_source_for_adoption_sha256=sha256(new.encode()).hexdigest(),
        only_replaced_line_in_execute={"before":"for task_id, node in plan.items():",
          "after":"for task_id, node in _multifamily_check_first(plan, rows):"},
        pre_admission_compare_reservation_bytes=COMPARE_RSS,core_file_replaced=False,
        candidate_unchanged_old_task_nodes=9))
    assert native["all_passed"]==4 and native["max_observed_reserved_rss_bytes"]<=9*(1<<30)
    assert [x["id"] for x in expected["tasks"]]==proof["planned_iteration"] and len(cfg["tasks"])==13
    assert fiscal["full_bucket_count"]==128 and sum(x["sample_keys"] for x in fiscal["expected"])==5832
    python=str(BASE.parents[1]/".venv-qlib/bin/python")
    prefix=[python,"-B","-u",str(HERE/"pipeline.py")]
    checks=tools.write(HERE/"candidate_controls.json",dict(stage="calculation_correctness_only",
        exact_binding=binding_ref,owner_state=str(STATE),full_pipeline_accepted=False,old_scheduler_changed=False,
        plan=prefix+["plan"],status=prefix+["status"],
        adopt_after_old_native_exit_and_no_activity=prefix+["run","--adopt-bundle-sha256",binding_ref["sha256"]],
        explicit_resume_if_paused_after_adoption=prefix+["resume","--adopt-bundle-sha256",binding_ref["sha256"]],
        code_release_still_required=expected["input_release_status"],real_copy_migration_started=False,
        scope_recovery_test_task=FISCAL_TASK,one_mom_checkpoint_task=MOM_TASK,partial_output_migrated=False))
    evidence=tools.write(HERE/"native_evidence.json",dict(
        assembly=dict(tool_session=64585,finish_chunk="bc0d10",exit=0,fiscal_preflight_pid=fiscal["pid"],
                      numeric_body_opens=0),
        combined_plan=dict(tool_chunk="a3c739",exit=0),
        artificial_reservations=dict(tool_session=8754,finish_chunk="94fd49",exit=0,pin=native_pin),
        fiscal_recovery_actual_calls=0,other_real_additions_actual_calls=0,live_state_opens=0,
        no_native_pause_or_cutover_attempted=True))
    files=[tools.control_bytes(p)[1] for p in sorted(HERE.iterdir()) if p.is_file() and
           p.suffix in {".json",".py",".md"} and p.name not in {"delivery_manifest.json","MULTIFAMILY_V2_READY.json"}]
    assert all(tools.control_bytes(pin["path"])[1]==pin for pin in files)
    manifest=tools.write(HERE/"delivery_manifest.json",dict(
        status="V2_SINGLE_LEDGER_CANDIDATE_ONLY",members=files,count=len(files),conditional_C_release=expected["input_release_status"],
        same_fiscal_nine_task_identities=True,active_sqlite_never_opened_by_this_work=True,
        actual_real_recovery_proven=False,full_pipeline_accepted=False,efficacy_started=False))
    top=tools.write(HERE/"MULTIFAMILY_V2_READY.json",dict(
        status="V2_CONTROL_AND_ARTIFICIAL_SCHEDULING_READY_NOT_ADOPTED",
        manifest=manifest,binding=binding_ref,native_verification=evidence,combined_plan=plan_pin,
        formal_definitions=527,configured_tasks=13,fiscal_preflight=active["fiscal_preflight"],
        commands=checks,dispatch_delta=delta,real_pair_recovery_yet_to_be_tested=True,full_pipeline_accepted=False,
        real_queue_cutover_started=False,effects=False))
    print(json.dumps(dict(ready=top,manifest=manifest,members=len(files)),ensure_ascii=False))


if __name__=="__main__":
    main()
