"""Bind A117's segmented year to the frozen B122/B108 comparison engine."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parent.parent/'中控'/'新中控接手_2026-12-01'
A117=NUM/'A_MONTH61桶07_2016分段恢复准备_v117'
B122=NUM/'B_A108桶03_2020恢复独验接入_v122'/'compare_recovery.py'
B134=NUM/'B_桶07_2016分段恢复独验公开接入_v134'
INDEX=dict(path=str(CTL/'A114月度61桶07与09全16年实际演算放行索引_v2.json'),bytes=15846,
           sha256='85727433e26a8ee454fd53c6520c7a85cb215f75581d36388a1a8d461124493f')
RELEASE=dict(path=str(CTL/'A117月度61桶07_2016分段恢复实际放行_v1.json'),bytes=5569,
             sha256='405442a4cadc5e9cd8cdf56c8f65e0222ec63cd97cd08630b2c4f72085687f88')
EXPECTED='a90d719dbbeffd4cef8f44a86b138212400d79b18ecc42492c2b61b209790314'
SAMPLE_DIGEST='722274d0d101f5cc52ec2438a8626b903c0052012433a217ec0d15d99da73c1c'
JOB='07_2016_A117'
READ_STATUS='ROOT_RELEASED_B135_A117_RECOVERED_07_2016_COMPARISON_ONLY'
YEAR=2016
CARRY=3538
NEW=23241
KEYS=26779
ORIG_PID=87546
PROD_RSS=2<<30
METER=('owned_cache_encoded_bytes','owned_cache_arrow_bytes','reference_cache_bytes',
       'checkpoint_control_read_bytes','checkpoint_owned_read_bytes','control_bytes','original_quote_opens')


def require(ok,why):
    if not ok: raise ValueError(why)


def prior_kernel():
    buf=B122.read_bytes()
    require(len(buf)==9030 and sha256(buf).hexdigest()=='08564cd6c89623947838d786e6f70f8e51f2d007192adb42d5bfc2bfcf548ea5',
            'EXACT_B122_FROZEN_BRIDGE')
    mod=ModuleType('_b135_b122')
    mod.__file__=str(B122)
    exec(compile(buf,str(B122),'exec'),vars(mod))
    core,size=mod.original_kernel()
    return core,len(buf)+size


def linked(w,c,ref,path=None):
    p=w.ref_path(ref)
    require(path is None or p==path,'EXACT_CONTROL_LOCATION')
    return c.json(p,ref)


def active_record(w,c):
    ctx=w.freeze_inputs(c,INDEX,7,YEAR,EXPECTED)
    base=ctx['annual']
    a=linked(w,c,RELEASE,Path(RELEASE['path']))
    contract=linked(w,c,a['recovery_execution_contract'],A117/'execution_contract.json')
    plan=linked(w,c,a['recovery_plan'],A117/'recovery_plan.json')
    proof=linked(w,c,a['cumulative_io_proof'])
    fproof=linked(w,c,a['independent_footer_io_proof'])
    adoption=linked(w,c,a['controller_adoption'])
    static=a['recovery_wrapper']
    original=base['release']
    fresh=Path(a['run_path'])
    same=set(original)-{'run_path'}
    require(all(a[k]==original[k] for k in same) and a['original_annual_release']==base['release_ref']
            and a['status']=='RELEASED_A117_BUCKET07_2016_SEGMENTED_RECOVERY'
            and fresh==A117/'run_07_2016_segmented_v117' and fresh.resolve()==fresh
            and fresh!=Path(original['run_path']) and a['run_path']==plan['fresh_run']
            and w.ref_path(static)==A117/'recover.py' and contract['wrapper']==static
            and contract['plan']==a['recovery_plan'] and contract['prior_original_wave_release']==INDEX
            and contract['prior_annual_release']==a['original_annual_release']
            and plan['checkpoint_runtime_config']['sha256']==original['runtime_config_sha256']
            and a['prefix_wire_identity']==plan['original_wire_identity']==contract['atlas_id']
            and plan['formal_batch_plan']==a['batch_plan'] and plan['original_independent_ready']==ctx['expected']
            and plan['original_sample_key_sha256']==ctx['summary']['sample_sha']==SAMPLE_DIGEST
            and plan['formal_key_sha256']==ctx['summary']['full_sha']==a['batch_key_sha256']
            and ctx['summary']['full_keys']==a['expected_keys']==plan['formal_keys']==KEYS
            and ctx['summary']['sample_keys']==a['independent_numeric_samples']==plan['original_sample_keys']==1464,
            'EXACT_A117_BUILD_DATA_ORACLE_AND_SEPARATE_RUN')
    ordered=plan['ordered_fresh_process_segments']
    prefix=plan['expected_existing_commits']
    require(len(ordered)==len(set(ordered))==14 and ordered==plan['remaining_microbatches']
            and set(ordered)==set(plan['segment_io']) and set(prefix).isdisjoint(ordered)
            and list(prefix)==['H1_01','H1_02'] and ctx['summary']['parts']==len(ordered)+len(prefix)
            and all(w.ref_path(ref)==Path(original['run_path'])/'baseline'/part/'commit.json'
                    for part,ref in prefix.items())
            and plan['known_prefix_keys']==CARRY and plan['remaining_keys']==NEW
            and sum(x['keys'] for x in plan['segment_io'].values())==NEW
            and contract['resource_caps']['recovery_workers_concurrent']==1 and a['peak_rss_cap_bytes']==PROD_RSS
            and adoption['proved_combined_upper']==proof['proved_global_combined_upper']==262169689
            and adoption['independent_tighter_combined_upper']==fproof['combined_upper']==238661733
            and fproof['plan_sha256']==a['recovery_plan']['sha256']
            and adoption['cap']==proof['original_combined_cap']==fproof['original_limit']==256<<20,
            'EXACT_SEGMENT_PLAN_AND_ROOT_ADOPTED_IO')
    ctx['annual']=base|dict(release=a,release_ref=RELEASE)
    return ctx,plan,proof


def safe_note(w,c,path,h):
    require(path.parent==CTL and path==path.resolve() and path.suffix=='.json','CONTROLLER_ONLY')
    note_ref=dict(path=str(path),bytes=path.stat().st_size,sha256=h)
    require(note_ref['bytes']<=1<<20,'BOUNDED_CONTROLLER_NOTE')
    note=linked(w,c,note_ref,path)
    require(note['status']==READ_STATUS and note['efficacy'] is False and note['bucket']==7
         and note['original_wave']==INDEX and note['recovery_release']==RELEASE
         and note['independent_expected_ready_sha256']==EXPECTED
         and note['years']==[dict(bucket=7,year=YEAR,job_id=JOB)],'EXACT_ONE_A117_YEAR_RELEASE')
    return note


def worker_check(part,record,exit_record,inv,release,plan,skipped):
    io=plan['segment_io'][part]
    pid=record['pid']
    require(type(pid) is int and pid>0 and pid!=ORIG_PID and exit_record==dict(part=part,pid=pid,native_exit=0)
         and record['part']==part and record['controller_release']==RELEASE
         and record['keys']==io['keys'] and record['verified_existing_keys']==skipped
         and inv['identity']==plan['original_wire_identity'] and inv['counts']['new_keys']==io['keys']
         and inv['counts']['skipped_existing_keys']==skipped
         and inv['peak_rss_bytes']==record['meter']['peak_rss_bytes']<release['peak_rss_cap_bytes']==PROD_RSS
         and all(type(record['meter'][k]) is int and record['meter'][k]>=0
                 and inv[k]==record['meter'][k] for k in METER)
         and record['meter']['owned_cache_encoded_bytes']==io['encoded_bytes']
         and record['meter']['owned_cache_arrow_bytes']<=io['provisional_arrow_budget']
         and record['meter']['reference_cache_bytes']==plan['read_ceiling']['public_references_per_segment']
         and record['meter']['original_quote_opens']==0,'EXACT_SEGMENT_EXIT_COUNTS_AND_METER:'+part)
    return pid


def old_exit(w,c,note,ctx):
    original=ctx['wave'].parent/'a114_b07_b09_2010_2025'
    out=ctx['wave'].parents[2]/'runs'/'a114_b07_b09_2010_2025'
    fail=linked(w,c,note['original_failed_exit'],original/'native'/'exit_07_2016.json')
    terminal=linked(w,c,note['original_outer_exit'],out/'outer_exit.json')
    scheduler=linked(w,c,note['original_scheduler'],original/'native'/'scheduler_result.json')
    results=scheduler['results']; years={r['year'] for r in results}
    require((fail['pid'],fail['year'],fail['exit'])==(ORIG_PID,'07_2016',1)
         and fail['release_sha256']==ctx['annual']['release']['original_annual_release']['sha256']
         and len(results)==len(years)==32
         and years=={f'{b:02}_{y}' for b in (7,9) for y in range(2010,2026)}
         and all(type(r['exit']) is int for r in results)
         and sum(r['year']=='07_2016' and r['pid']==ORIG_PID and r['exit']==1 for r in results)==1
         and type(terminal['native_exit']) is int and scheduler['max_concurrent_children']==2,
         'ORIGINAL_WAVE_TERMINAL_AND_FAILURE_NOT_ERASED')


def bound_workers(w,c,note,ctx,plan,proof):
    a=ctx['annual']['release']
    ordered=plan['ordered_fresh_process_segments']
    fresh=Path(a['run_path'])
    complete=linked(w,c,note['completed'],fresh/'recovery_completed.json')
    ep=w.ref_path(note['native_exit'])
    require(ep.parent==CTL or ep.parent==fresh,'EXACT_ADOPTED_OUTER_NATIVE_NOTE')
    terminal=linked(w,c,note['native_exit'])
    pid=terminal['pid']
    new_argv=[str(NUM.parents[2]/'.venv-qlib/bin/python'),'-B','-u',a['recovery_wrapper']['path'],'run',
              '--release',RELEASE['path'],'--release-sha256',RELEASE['sha256']]
    require(type(pid) is int and pid>0 and pid!=ORIG_PID and terminal['exit']==0
         and terminal['completed']==note['completed'] and terminal['recovery_release']==RELEASE
         and terminal['argv']==new_argv and terminal['effects'] is False
         and complete['native_pid']==pid and complete['controller_release']==RELEASE
         and complete['status']=='A117_RECOVERY_PRODUCED_WAITING_INDEPENDENT_REVIEW'
         and complete['original_identity']==plan['original_wire_identity']
         and (complete['reused_keys'],complete['new_keys'],complete['complete_keys'])==(CARRY,NEW,KEYS)
         and complete['full_key_sha256']==ctx['summary']['full_sha'] and complete['effects'] is False,
         'NEW_OUTER_ACTUAL_EXIT_AND_COMPLETE_ANNUAL_RESULT')
    refs=note['worker_exits']; detail_pins=note['segment_receipts']; records=complete['worker_receipts']
    require(len(refs)==len(detail_pins)==len(records)==len(ordered),'EXACT_FOURTEEN_NATIVE_WORKERS')
    total=Counter(); maxrss=0; workers=set(); skipped=CARRY
    for part,ref,dr,record in zip(ordered,refs,detail_pins,records):
        e=linked(w,c,ref,fresh/f'worker_{part}_exit.json')
        detail=linked(w,c,dr,fresh/f'segment_{part}.json')
        require(record==detail and w.ref_path(record['commit'])==fresh/'baseline'/part/'commit.json',
                'SEGMENT_RECEIPT_AND_COMMIT_IDENTITY')
        inv=linked(w,c,record['invocation'],fresh/f'invocation_baseline_{record["pid"]}.json')
        worker=worker_check(part,record,e,inv,a,plan,skipped)
        require(worker not in workers and worker!=pid,'UNIQUE_DISTINCT_WORKER_PID')
        workers.add(worker)
        skipped+=record['keys']
        total.update({k:record['meter'][k] for k in METER})
        maxrss=max(maxrss,record['meter']['peak_rss_bytes'])
    require(skipped==KEYS and dict(total)==complete['source_read_totals'] and maxrss==complete['peak_worker_rss']
         and total['owned_cache_encoded_bytes']==proof['encoded_exact_all_stages']
         and total['reference_cache_bytes']==proof['encoded_public_ref_total']
         and total['owned_cache_arrow_bytes']<=proof['proved_global_arrow_upper']
         and sum(total[k] for k in METER[:3])<=proof['proved_global_combined_upper'],
         'MEASURED_CUMULATIVE_SEGMENT_BUDGET_NO_SOURCE_REREAD')
    return complete,pid


def product_binding(w,v,c,note,ctx,plan,complete,pid):
    a=ctx['annual']; r=a['release']; s=ctx['summary']
    root=Path(r['run_path'])
    ip=w.ref_path(note['inventory'])
    require(ip.parent==CTL or ip.parent==root,'EXACT_ADOPTED_RECOVERY_INVENTORY_PATH')
    doc=linked(w,c,note['inventory'])
    require(doc['status']=='A117_RECOVERY_RESULT_INVENTORY' and doc['effects'] is False
           and doc['completed']==note['completed'] and doc['native_exit']==note['native_exit']
           and doc['release']==RELEASE and doc['identity']==complete['original_identity']
           and doc['pid']==pid and doc['run_path']==str(root)
           and doc['key_sha256']==s['full_sha'] and doc['full_keys']==KEYS,'EXACT_FINISHED_INVENTORY')
    parts={x['part']:x for x in doc['commits']}
    require(len(parts)==len(doc['commits'])==s['parts'] and
           set(parts)==set(plan['expected_existing_commits'])|set(plan['ordered_fresh_process_segments'])
           and all(parts[x['part']]['commit']==x['commit'] for x in complete['worker_receipts']),
           'EXACT_PREFIX_AND_NEW_COMMIT_INVENTORY')
    old=Path(plan['original_run']); carried=complete['original_prefix_control']
    require(set(carried)=={str(Path(p).relative_to(old)) for p in plan['existing_artifact_pins']},
            'EXACT_ORIGINAL_PREFIX_RELATIVE_PATH_SET')
    output_pins={p['path']:p for p in doc['output_pins']}
    for rel,ref in carried.items():
        require(w.ref_path(ref)==root/rel and output_pins[str(root/rel)]==ref,'EXACT_REBASED_PREFIX_MEMBER')
        was=plan['existing_artifact_pins'][str(old/rel)]
        if rel.endswith('.parquet'):
            require((ref['bytes'],ref['sha256'])==(was['bytes'],was['sha256']),'PREFIX_PARQUET_BYTES_CHANGED')
    product=dict(bucket=7,year=YEAR,job_id=JOB,run_path=str(root),native_exit=0,pid=pid,identity=doc['identity'],
        key_sha256=s['full_sha'],exact_planned_keys=True,actual_keys=KEYS,expected_keys=KEYS,
        plan=r['batch_plan'],prepared_input=r['prepared_manifest'],release=RELEASE,
        commits=doc['commits'],output_pins=doc['output_pins'],output_pinned_bytes=doc['output_pinned_bytes'],
        phase_keys=doc['phase_keys'],states=doc['states'])
    bound=v.check_product(product,a,s,YEAR)
    for member in (*bound[1],*bound[2]):
        path=w.ref_path(member)
        require(path.is_relative_to(root) and path.stat().st_size==member['bytes'],'ONLY_ADOPTED_RECOVERY_OUTPUTS')
    return product,bound


def compare(path,h):
    w,code=prior_kernel()
    prior=w.load_engine().prior_binding()
    _,v=prior.setup()
    _,ax,boot=v.load_b72()
    c=ax.Control()
    note=safe_note(w,c,path,h)
    ctx,plan,proof=active_record(w,c)
    old_exit(w,c,note,ctx)
    complete,pid=bound_workers(w,c,note,ctx,plan,proof)
    base,v=w.engine_for(ctx)
    bound=product_binding(w,v,c,note,ctx,plan,complete,pid)
    next_boot=v.load_b72
    def owned_controls():
        x,axis,n=next_boot()
        axis.Control=lambda:c
        return x,axis,n+boot+code
    v.load_b72=owned_controls
    v.H=HERE/'annual_engine'
    v.source_controls=lambda cc,ax:(ctx['refs'],w.build_pins(base,v,cc,ctx['annual']['release']),
                                   {YEAR:ctx['summary']},{YEAR:ctx['annual']})
    v.approved_product=lambda cc,item,record,summary,year:bound
    require(shutil.disk_usage(HERE).free>=w.RESERVE,'ORIGINAL_COMPARISON_DISK_RESERVE')
    return v.compare_released(path,h,HERE/f'run_07_2016_{h[:12]}')


if __name__=='__main__':
    for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[key]='2'
    require(len(sys.argv)==3,'compare_segmented.py EXACT_CONTROLLER_READSET SHA')
    raise SystemExit(compare(Path(sys.argv[1]),sys.argv[2]))
