"""Recover just the missing parts of the frozen MONTH61 07/2016 year."""

from argparse import ArgumentParser
from collections import Counter
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import fcntl
import json
import os
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CTL = HERE.parents[2] / '中控/新中控接手_2026-12-01'
A108 = HERE.parent / 'A_MONTH61桶03_2020资源恢复准备_v108/recover.py'
A108_SHA = 'c752b614a250f6f0306eec9be54ed15ff780d64140d26ff9170a7a8cc7f29767'
PLAN_SHA = 'b2ed5b4b05ff93878350636bf0a868c5f572dfcb543089751dfa687851a696dc'
RELEASE_NAME = 'A117月度61桶07_2016分段恢复实际放行_v1.json'
STATUS = 'RELEASED_A117_BUCKET07_2016_SEGMENTED_RECOVERY'


def require(condition, why):
    if not condition:
        raise ValueError(why)


def plan_view(plan, allowed):
    """Filter only the producer's output partition loop; leave the full scope intact."""
    allowed = set(allowed)
    phases = {}
    actual = set()
    for label, phase in plan['phase_keys'].items():
        nodes = []
        for node in phase['microbatches']:
            tag = f'{label}_{node["sequence"]:02d}'
            if tag in allowed:
                nodes.append(node)
                actual.add(tag)
        phases[label] = dict(phase, microbatches=nodes)
    require(actual == allowed, 'A117_OUT_OF_SCOPE_SEGMENT')
    return dict(plan, phase_keys=phases)


def attach_segment(module, expected_plan, existing, part):
    """Keep the exact full-axis identity and let A92 verify every existing commit."""
    original_run = module.run_phase
    original_axis = module.staged_phase_axis
    require(part not in existing, 'A117_EXISTING_PART_WOULD_RECOMPUTE')
    view = plan_view(expected_plan, {*existing, part})

    def run_phase(root, phase, rx, engine, plan, *args):
        require(plan == expected_plan and phase == 'baseline', 'A117_FULL_SCOPE_OR_PHASE_DRIFT')
        present = {p.name for p in (root / 'baseline').iterdir()}
        require(present == set(existing), 'A117_UNEXPECTED_COMMITTED_PARTS')
        full_axis = original_axis(plan)

        def verify_axis(incoming):
            require(incoming is view, 'A117_RESTRICTED_VIEW_NOT_BOUND')
            return full_axis

        module.staged_phase_axis = verify_axis
        try:
            return original_run(root, phase, rx, engine, view, *args)
        finally:
            module.staged_phase_axis = original_axis

    module.run_phase = run_phase


def load_inputs():
    manifest = json.loads((HERE / 'delivery_manifest.json').read_bytes())
    a108_ref = manifest['A108_reused_entry']
    raw = A108.read_bytes()
    require(sha256(raw).hexdigest()==A108_SHA and
            a108_ref == {'path':str(A108),'bytes':len(raw),'sha256':A108_SHA},
            'A117_FROZEN_A108_ENTRY')
    base = ModuleType('_a117_frozen_a108_reused')
    base.__file__ = str(A108)
    exec(compile(raw, str(A108), 'exec'), vars(base))
    base.HERE = HERE
    data, plan_ref = base.read(HERE / 'recovery_plan.json', PLAN_SHA)
    plan = json.loads(data)
    require(plan['scope']=={'bucket':7,'year':2016,'phase':'baseline'} and
            plan['formal_keys']==plan['known_prefix_keys']+plan['remaining_keys']==26779 and
            len(plan['ordered_fresh_process_segments'])==14 and
            sorted(plan['ordered_fresh_process_segments'])==plan['remaining_microbatches'] and
            plan['resource_proposal']['peak_rss']==2*2**30 and
            plan['read_ceiling']['encoded_prepared_plus_decoded_plus_public_upper']<=256*2**20,
            'A117_FORMAL_SCOPE')
    contract_ref = next(r for r in manifest['files'] if Path(r['path']).name=='execution_contract.json')
    contract = base.ref_doc(contract_ref)
    require(contract['plan']==plan_ref and contract['runtime_identity']==plan['checkpoint_runtime_config'] and
            contract['tool_ready_for_approval_only'] is True, 'A117_EXECUTION_CONTRACT')
    return base, plan, plan_ref, contract_ref


def bind_release(base, plan, plan_ref, contract_ref, path, digest):
    require(path==CTL/RELEASE_NAME and path.resolve()==path and type(digest)is str and len(digest)==64,
            'A117_EXACT_CONTROLLER_DECISION_PATH')
    raw, pin = base.read(path, digest)
    demand = base.ref_doc(plan['original_annual_release']) | dict(
        status=STATUS, run_path=plan['fresh_run'],
        original_annual_release=plan['original_annual_release'],
        recovery_plan=plan_ref, recovery_execution_contract=contract_ref,
        recovery_wrapper=base.read(Path(__file__).resolve())[1],
        prefix_wire_identity=plan['original_wire_identity'],
        peak_rss_cap_bytes=2*2**30, released_phases=['baseline'],
        real_factor_execution_released=True, stop_before_efficacy=True, efficacy_started=False)
    data = json.loads(raw)
    require(all(data.get(k)==v for k,v in demand.items()), 'A117_EXACT_RECOVERY_DECISION_CONTENT')
    return data, pin


def work(base, plan, plan_ref, release, release_path, release_ref, part):
    ordered = plan['ordered_fresh_process_segments']
    require(part in ordered, 'A117_UNKNOWN_SEGMENT')
    earlier = ordered[:ordered.index(part)]
    fresh = Path(plan['fresh_run'])
    provenance = dict(actual_recovery_plan=plan_ref, controller_release=release_ref,
                      checkpoint_identity_runtime=plan['checkpoint_runtime_config'],
                      segment=part, rss_bytes=2*2**30, threads=2)
    expected_prefix = base.ref_doc(plan['formal_batch_plan'])
    seed = json.loads((fresh/'recovery_prefix_stage.json').read_bytes())
    require(seed['execution']['controller_release']==release_ref and
            seed['source_identity']==plan['original_wire_identity'], 'A117_STAGED_PREFIX_BINDING')
    segment_plan = dict(plan, exact_prepared_frames_by_missing_part={
        part: plan['exact_prepared_frames_by_missing_part'][part]})
    io = plan['segment_io'][part]
    options = dict(peak_process_rss_cap_bytes=2*2**30,
                   prepared_encoded_plus_decoded_cap_bytes=io['encoded_bytes']+io['provisional_arrow_budget'],
                   disk_reserve_bytes=8*2**30, output_cap_bytes=64*2**20)
    for path in io['cache_part_paths']:
        footer = plan['footer_only_plan_evidence'][path]
        require(tuple(footer['stat'])==base.identity(Path(path)), 'A117_PREPARED_CACHE_STAT')
    module, count = base.reuse_a92(segment_plan, options, provenance)
    attach_segment(module, expected_prefix, [*plan['expected_existing_commits'],*earlier], part)
    os.environ['A73_FIRST_YEAR_RELEASE_SHA256'] = release_ref['sha256']
    sys.argv=[module.__file__,'--real','--phase','baseline','--bucket','7','--year','2016',
              '--batch-plan',release['batch_plan']['path'],'--prepared-manifest',release['prepared_manifest']['path'],
              '--run-dir',str(fresh),'--release',str(release_path)]
    print(json.dumps(dict(stage='A117_SEGMENT_NATIVE_START', pid=os.getpid(), segment=part)), flush=True)
    module.main()
    inv_path = fresh / f'invocation_baseline_{os.getpid()}.json'
    raw, inv = base.read(inv_path)
    result = json.loads(raw)
    complete, scheduled = count()
    skipped = plan['known_prefix_keys']+sum(plan['segment_io'][q]['keys'] for q in earlier)
    require(complete==scheduled and result['identity']==plan['original_wire_identity']
            and result['counts']['new_keys']==io['keys'] and result['counts']['skipped_existing_keys']==skipped
            and result['peak_rss_bytes']<result['peak_rss_cap_bytes']==2*2**30
            and result['owned_cache_encoded_bytes']==io['encoded_bytes']
            and result['owned_cache_arrow_bytes']<=io['provisional_arrow_budget']
            and result['reference_cache_bytes']==plan['read_ceiling']['public_references_per_segment']
            and result['original_quote_opens']==0, 'A117_EXACT_SEGMENT_OUTPUT_OR_RESOURCE_READBACK')
    final = fresh/'baseline'/part/'commit.json'
    actual = {'pid':os.getpid(),'part':part,'keys':io['keys'],'verified_existing_keys':skipped,
              'commit':base.read(final)[1],'invocation':inv,
              'meter':{k:result[k] for k in ('peak_rss_bytes','owned_cache_encoded_bytes','owned_cache_arrow_bytes',
                                             'reference_cache_bytes','checkpoint_control_read_bytes',
                                             'checkpoint_owned_read_bytes','control_bytes','original_quote_opens')},
              'controller_release':release_ref}
    print(json.dumps(base.publish(fresh/f'segment_{part}.json',base.dump(actual))),flush=True)


def dispatch(base, plan, plan_ref, path, release_ref):
    fresh=Path(plan['fresh_run'])
    require(fresh.parent==HERE and shutil.disk_usage(HERE).free>=8*2**30+64*2**20,
            'A117_OUTPUT_AND_DISK_BOUNDS')
    original_index=base.ref_doc(plan['original_wave_release'])
    wave_plan=Path(original_index['wave_plan']['path'])
    archive=original_index['archive']
    original_control=wave_plan.parents[2]/'runs'/archive
    scheduler=wave_plan.parent/archive/'native'/'scheduler_result.json'
    original_exit=json.loads(base.read(original_control/'outer_exit.json')[0])
    annual=json.loads(base.read(scheduler)[0])
    require(len(annual['results'])==32 and annual['max_concurrent_children']==2 and
            any(x['year']=='07_2016' and x['pid']==87546 and x['exit']==1 for x in annual['results']) and
            type(original_exit['native_exit']) is int,
            'A117_WAIT_FOR_ORIGINAL_DUAL_WORKER_WAVE_TO_FINISH')
    with (HERE/'.recovery.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        seed=base.stage_prefix(plan, base.prepare_prefix(plan),
             dict(controller_release=release_ref, recovery_plan=plan_ref, sequential_processes=True))
        total=Counter()
        notes=[]
        for part in plan['ordered_fresh_process_segments']:
            argv=[sys.executable,'-B','-u',str(Path(__file__).resolve()),'worker',
                  '--release',str(path),'--release-sha256',release_ref['sha256'],'--segment',part]
            with subprocess.Popen(argv) as p:
                print(json.dumps(dict(stage='A117_WORKER_DISPATCH', part=part, pid=p.pid)), flush=True)
                native_exit=p.wait()
                receipt=dict(part=part,pid=p.pid,native_exit=native_exit)
            base.publish(fresh/f'worker_{part}_exit.json',base.dump(receipt))
            require(native_exit==0, ('A117_NATIVE_SEGMENT_FAILURE_RETAINED', receipt))
            detail=json.loads((fresh/f'segment_{part}.json').read_bytes())
            require(detail['pid']==receipt['pid'] and detail['part']==part, 'A117_WORKER_EXIT_BINDING')
            total.update({k:v for k,v in detail['meter'].items() if k!='peak_rss_bytes'})
            notes.append(detail)
            require(sum(total[x] for x in ('owned_cache_encoded_bytes','owned_cache_arrow_bytes','reference_cache_bytes'))
                    <=plan['read_ceiling']['encoded_prepared_plus_decoded_plus_public_upper'],
                    'A117_CUMULATIVE_PREPARED_READS')
        require(sum(n['keys'] for n in notes)==plan['remaining_keys'] and
                {p.name for p in (fresh/'baseline').iterdir()}==
                set(plan['expected_existing_commits'])|set(plan['ordered_fresh_process_segments']),
                'A117_COMPLETE_YEAR_UNION')
        for rel,pin in seed['rebased_copy_pins'].items():
            base.read(fresh/rel,pin)
        record=dict(status='A117_RECOVERY_PRODUCED_WAITING_INDEPENDENT_REVIEW',
                    native_pid=os.getpid(),original_identity=plan['original_wire_identity'],
                    reused_keys=plan['known_prefix_keys'],new_keys=plan['remaining_keys'],complete_keys=plan['formal_keys'],
                    full_key_sha256=plan['formal_key_sha256'],worker_receipts=notes,
                    source_read_totals=dict(total),peak_worker_rss=max(n['meter']['peak_rss_bytes'] for n in notes),
                    original_prefix_control=seed['rebased_copy_pins'],controller_release=release_ref,effects=False)
        print(json.dumps(base.publish(fresh/'recovery_completed.json',base.dump(record))),flush=True)


def main():
    ap=ArgumentParser()
    ap.add_argument('mode', choices=['check','run','worker'])
    ap.add_argument('--release',type=Path)
    ap.add_argument('--release-sha256')
    ap.add_argument('--segment')
    args=ap.parse_args()
    base, plan, plan_ref, contract_ref=load_inputs()
    if args.mode=='check':
        require(args.release is args.release_sha256 is args.segment is None,'A117_PUBLIC_CHECK_NO_RELEASE')
        _, binary, marks=base.prepare_prefix(plan)
        print(json.dumps(dict(plan=plan_ref,prefix_parquet_objects=len(binary),prefix_markers=len(marks),
                              prepared_body_reads=0,existing_result_body_reads=0,formula_calls=0)),flush=True)
        return
    require(args.release is not None and (args.mode=='worker')==(args.segment is not None),
            'A117_RELEASE_AND_EXACT_MODE')
    release, release_ref=bind_release(base,plan,plan_ref,contract_ref,args.release,args.release_sha256)
    if args.mode=='worker':
        work(base,plan,plan_ref,release,args.release,release_ref,args.segment)
    else:
        dispatch(base,plan,plan_ref,args.release,release_ref)


if __name__=='__main__':
    main()
