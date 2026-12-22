"""Prepared independent input/calculation entry; producer comparison NOT_BOUND.

Real entry is locked until the controller's exact C-QA receipt and a frozen
producer manifest/comparison adapter are present. No producer path inference.
"""
import argparse,hashlib,json,sys
from pathlib import Path
P=Path(__file__).resolve().parent


def check_plan():
    c=json.loads((P/'read_plan.json').read_text())
    assert len(c['monthly_buffers'])==64
    assert sum(x['bytes'] for x in c['monthly_buffers'])==57458366
    assert c['producer_comparison']['status']=='NOT_BOUND_WAIT_FROZEN_D_MANIFEST'
    assert all(Path(x['path']).is_relative_to(P.parent/'C_V16月度完整性与有界数值QA_v1/buffers')for x in c['monthly_buffers'])
    return c


def require_real_binding(binding):
    """Only metadata before any body read. Explicit missing producer fail-closed."""
    if not binding or not binding.get('controller_QA_authorization'):
        raise PermissionError('WAIT_CONTROLLER_EXACT_C_QA_AUTHORIZATION; data opens=0')
    if not binding.get('producer_manifest') or not binding.get('comparison_files') or not binding.get('comparison_schema_adapter'):
        raise PermissionError('WAIT_FROZEN_PRODUCER_COMPARISON_CONTRACT; data opens=0')
    # Actual controller receipt shape and producer adapter will be pinned in a
    # new execution overlay. This preparation must not invent either contract.
    raise PermissionError('EXECUTION_OVERLAY_NOT_ADOPTED; data opens=0')


def calculate_from_verified_batches(batches,target_ids,signal_at,calendar_clock=None):
    """Reusable pure orchestrator; caller owns accepted, guarded batch reader.

    No A18/D mathematics is imported. Physical ordinal is attached by the
    whitelisted byte-identical C buffer reader before invoking this function.
    """
    from reference import Census,age_output,fam_output
    census=Census(target_ids,calendar_clock=calendar_clock)
    for batch in batches:
        for row in batch:census.consume(row)
    age=age_output(census,target_ids,signal_at=signal_at)
    diag=age_output(census,[107345,108317,108939],tag='separate_diagnostic',signal_at=signal_at)
    fam,rank=fam_output(census,target_ids,signal_at=signal_at)
    return dict(age=age,diagnostics=diag,fam=fam,rank=rank,input_rows=census.rows,input_classes=len(census.seen),retained_cells=len(census.cells),calendar_validation='BOUND_CALLER_CALENDAR'if calendar_clock is not None else'ARTIFICIAL_ONLY_CALENDAR_NOT_BOUND')


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--plan-check',action='store_true');parser.add_argument('--execution-binding');args=parser.parse_args()
    plan=check_plan()
    if args.plan_check:
        print(json.dumps({'status':'PREPARED_ORACLE_AND_STREAMING_ORCHESTRATOR_PRODUCER_NOT_BOUND','monthly_files':64,'monthly_bytes':57458366,'real_data_opens':0,'comparison_ready':False}),flush=True)
    else:
        binding=json.loads(Path(args.execution_binding).read_text())if args.execution_binding else None
        require_real_binding(binding)
