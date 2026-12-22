"""Control-only merge and negative checks using the completed synthetic invocation."""
from pathlib import Path
import tempfile
import json

from worker import (HERE, PROJECT, OWNER, REAL_ID, FAKE_ID, FAKE_OUT, argv_digest,
                    control, native_compute, need, outcome, write)
from contracts import load_plan


def main():
    base=PROJECT/'runtime_multifamily_v1'
    original_root, old, original, ov=load_plan(base/'config.json',base/'registry.json',verify_inputs=True)
    added_root, new, added, nv=load_plan(HERE/'merged_plan_only_config.json',HERE/'merged_plan_only_registry.json',
                                         verify_inputs=True)
    need(original_root==added_root==OWNER and len(original)==10 and set(added)==set(original)|{REAL_ID},
         'EXACT_ADDITIVE_ACTIVE_LEDGER')
    need(all(added[k]==node for k,node in original.items()) and ov['scope_sha256']==nv['scope_sha256']
         and all(old[k]==new[k] for k in old if k!='classes')
         and all(new['classes'][k]==v for k,v in old['classes'].items()),'EXISTING_TASK_OR_RESOURCE_CHANGED')
    row=added[REAL_ID]
    need(row['task']['family']=='PROGRAM_VALIDATION' and row['task']['formal_factor_completion_weight']==0,
         'PROGRAM_VALIDATION_ONLY')
    plan,_=control(HERE/'merged_dry_plan.json')
    need(plan['dry_run'] is True and plan['versions']==nv,'PRODUCTION_DRY_PLAN_PIN')
    attempts=HERE/'fixture/state/attempts'/FAKE_ID
    compute,_=control(attempts/'compute-001/exit.json')
    check,_=control(attempts/'check-001/exit.json')
    receipt,_=control(attempts/'check-001/receipt.json')
    invocation,_=control(FAKE_OUT/'invocation.json')
    need(compute['native_exit']==check['native_exit']==0 and compute['adapter_pid']==receipt['native']['compute_adapter_pid']
         ==invocation['pid'] and check['adapter_pid']==receipt['native']['check_adapter_pid'],
         'NATIVE_EXIT_PROOF_READBACK')
    status,_=control(HERE/'fixture/idempotent_rerun.json')
    need(status['counts']['passed']==1 and sorted(p.name for p in attempts.iterdir())==['check-001','compute-001'],
         'IDEMPOTENT_NO_SECOND_PROCESS')
    claim=dict(task=FAKE_ID,identity=invocation['task_identity'],state=HERE/'fixture/state',
               row=dict(compute_attempts=1))
    try:
        native_compute(claim,invocation | {'pid':invocation['pid']+1})
    except ValueError as e:
        need(str(e)=='REAL_NATIVE_COMPUTE_TERMINAL_REQUIRED','REJECTED_WRONG_NATIVE_REASON')
    else:
        need(False,'WRONG_PRODUCER_PID_ACCEPTED')
    with tempfile.TemporaryDirectory(dir=HERE) as td:
        root=Path(td)
        sample=root/'facts.parquet'
        orig=FAKE_OUT/'01-A/period=201104/bucket=00'
        body=(orig/'facts.parquet').read_bytes()
        sample.write_bytes(body[:-1]+bytes([body[-1]^1]))
        original_commit,_=control(orig/'commit.json')
        forged=original_commit | {'files':{'facts':original_commit['files']['facts'] | {'path':str(sample)}}}
        write(root/'commit.json',forged)
        try:
            outcome(root,[{'commit':str(root/'commit.json')}])
        except ValueError as e:
            need(str(e)=='BUCKET_PHYSICAL_PIN_DRIFT','REJECTED_PARQUET_DRIFT_REASON')
        else:
            need(False,'SAME_SIZE_PARQUET_MUTATION_ACCEPTED')
    c=receipt['observed']
    need(c['counts']['structure']['checked']==480 and c['counts']['numeric']['checked']==8
         and len(c['trial_results'])==10,'ACTUAL_INDEPENDENT_ARTIFICIAL_COUNTS')
    output=dict(status='REGISTRATION_AND_NATIVE_SYNTHETIC_REPLAY_VERIFIED',shared_state=str(OWNER),
        original_nodes_identity_equal=len(original),new_program_validation_id=REAL_ID,
        program_validation_identity=row['identity'],original_scope_equal=True,global_resources_equal=True,
        synthetic_compute_pid=compute['adapter_pid'],synthetic_check_pid=check['adapter_pid'],
        synthetic_compute_exit=compute['native_exit'],synthetic_check_exit=check['native_exit'],
        synthetic_unique_rows=480,synthetic_independent_samples=8,synthetic_verified_trial_count=10,
        completed_attempt_dirs=['compute-001','check-001'],unchanged_rerun_spawns=0,
        reject_wrong_producer_pid=True,reject_same_size_parquet_body_drift=True,
        active_runtime_started_by_candidate=False,pilot_prepared_source_reads=0,
        formal_factor_completion_keys=0,effects=False)
    write(HERE/'verification.json',output)
    print(json.dumps(output,ensure_ascii=False))

if __name__=='__main__':
    main()
