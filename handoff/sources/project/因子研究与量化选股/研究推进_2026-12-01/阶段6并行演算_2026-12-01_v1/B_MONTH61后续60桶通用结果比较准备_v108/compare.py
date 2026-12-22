"""One-year result binding for A97 base buckets, with the frozen B93/B76 comparison engine."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A97=NUM/'A_MONTH61余62桶正式排程_v97'
A101=NUM/'A_MONTH61后续60桶通用生产准备_v101'
B101=NUM/'B_MONTH61后续60桶通用独立预期准备_v101'
B93=NUM/'B_月度61首波35与44比较准备_v93'
B93_SHA='b786161c12eda9247c034000260885f8ba4109852f7e33d7c669e4fdf93c75c8'
A97_SHA='d4865aeb9370606c488da2662e6d8b01062d226875c08c7342277fb3ce659db3'
YEARS=range(2010,2026)
BUCKETS=set(range(64))-{0,8,35,44}
OVERLAY={(27,2024),(27,2025),(30,2024),(30,2025)}
MIB=2**20
CAPS=dict(encoded=32*MIB,arrow=256*MIB,control=64*MIB,rss=1024*MIB,output=64*MIB)
RESERVE=8*2**30
WAITING='PRODUCED_AWAITING_INDEPENDENT_COMPARISON'
PASS='PASS_A97_SCOPED_ANNUAL_RESULT'
TOLERANCE={'abs':1e-12,'rel':1e-10}
READ_STATUS='B108_EXACT_ANNUAL_RESULT_READ_RELEASED'

def need(ok,why):
    if not ok:
        raise ValueError(why)

def canonical(obj):
    return json.dumps(obj,ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':')).encode()

def digest(raw):
    return sha256(raw).hexdigest()

def pin(p,raw=None):
    p=Path(p)
    raw=p.read_bytes() if raw is None else raw
    return dict(path=str(p),bytes=len(raw),sha256=digest(raw))

def ref_path(ref):
    need(type(ref) is dict and set(ref)=={'path','bytes','sha256'}
         and type(ref['bytes']) is int and ref['bytes']>0 and
         re.fullmatch(r'[0-9a-f]{64}',ref['sha256']) is not None,'EXACT_OBJECT_PIN')
    p=Path(ref['path'])
    need(p.is_absolute() and p==p.resolve() and 'dependency_windows' not in p.name,'EXACT_CANONICAL_PATH')
    return p

def read(path,ref):
    p=ref_path(ref)
    need(Path(path)==p and ref['bytes']<=CAPS['control'],'SMALL_CONTROL_ONLY')
    raw=p.read_bytes()
    need(pin(p,raw)==ref,'FROZEN_CONTROL_PIN:'+p.name)
    return raw

def adopt(p,h):
    p=Path(p)
    need(p.parent==CTL and p==p.resolve() and re.fullmatch('[0-9a-f]{64}',h)
         and p.stat().st_size<=MIB,'ROOT_CONTROLLER_READSET_PATH')
    raw=p.read_bytes()
    need(digest(raw)==h,'ROOT_CONTROLLER_READSET_HASH')
    return json.loads(raw)

def identity(check):
    need(check.get('status')==READ_STATUS and check.get('efficacy') is False,
         'CONTROLLER_RELEASE_EXPLICIT_NUMERICAL_ONLY')
    entries=check['years']
    need(isinstance(entries,list) and len(entries)==1,'ONE_ANNUAL_PRODUCT_PER_PROCESS')
    item=entries[0]
    b,y=check['bucket'],item['year']
    need(type(b) is int and b in BUCKETS and type(y) is int and y in YEARS
         and (b,y) not in OVERLAY,'A97_BASE_ONLY_SUPPORTED_BUCKET_YEAR')
    tag=f'{b:02}_{y}'
    need(item['bucket']==b and item['job_id']==tag,'EXACT_BUCKET_YEAR_LABEL')
    need(re.fullmatch(r'[0-9a-f]{64}',check['independent_expected_ready_sha256']) is not None,
         'EXACT_INDEPENDENT_EXPECTED_READY_ID')
    control=ref_path(check['production_release_index'])
    need(control.parent==CTL,'PRODUCTION_INDEX_MUST_BE_CONTROLLER_METADATA')
    members=[ref_path(item[k]) for k in ('result_ready','manifest','production_result')]
    root=members[0].parent
    need(root.is_relative_to(NUM) and root.name=='job_'+tag
         and members==[root/f for f in ('RESULT_READY.json','delivery_manifest.json','production_result.json')],
         'EXACT_ONE_ANNUAL_ENVELOPE_LOCATION')
    return b,y,item

def file_map(doc,root):
    entries={str(ref_path(p).relative_to(root)):p for p in doc['files']}
    need(len(entries)==len(doc['files']),'NO_REPEATED_PIN')
    return entries

def planned_identity(plan,pick,annual,job,b,y,source_ids):
    s=plan['exact_scope']
    need(s['bucket']==b and s['year']==y and s['source_ids']==source_ids and len(source_ids)==61
         and set(s['native_ids'])=={n for ns in s['membership'].values() for n in ns}
         and all(type(n) is int and n%64==b for n in s['native_ids']),
         'EXACT_A97_MEMBERSHIP_AND_SOURCE_AXIS')
    full=sorted((p,n,f,'raw') for p,ns in s['membership'].items() for n in ns for f in source_ids)
    keys=set(full)
    sample=set(map(tuple,pick['sample']))
    expected_annual_samples=1525 if (b,y)==(21,2013) else 1464
    need(len(keys)==len(full)==s['keys']==job['expected_keys']==annual['full_keys']
         and digest(canonical(full))==s['canonical_keys_sha256']==job['expected_key_sha256']==annual['full_key_sha256']
         and len(sample)==len(pick['sample'])==annual['sample_keys']==job['oracle_anchor_count']==expected_annual_samples
         and sample<=keys and sum(annual['states'].values())==len(sample)
         and digest(canonical(sorted(sample)))==pick['sample_key_sha256']==annual['sample_keys_sha256']==job['oracle_anchor_sha256'],
         'FULL_ANNUAL_AND_PREDECLARED_SAMPLE_KEYS')
    viewed=set()
    part_count=0
    for phase,p in plan['phase_keys'].items():
        for item in p['microbatches']:
            subset=sorted(k for k in keys if k[0] in p['periods'] and k[1] in item['native_ids'])
            need(0<len(subset)==item['keys']<=2048 and viewed.isdisjoint(subset)
                 and digest(canonical(subset))==item['expected_canonical_key_sha256'],'EXACT_ANNUAL_PART_KEYS')
            viewed.update(subset)
            part_count+=1
    need(viewed==keys and part_count==job['microbatches'] and
         {p:f['keys'] for p,f in plan['phase_keys'].items()}==job['phase_keys'],'COMPLETE_ORDERED_MICROBATCH_PARTITION')
    axes=pick['monthly_axis']
    need(set(axes)==set(s['scheduled_clocks'])==set(s['membership']),'MONTH_AXIS')
    for month,at in s['scheduled_clocks'].items():
        t=axes[month]
        need(tuple(at[f] for f in ('observation_endpoint','signal_available_at','qualification_model_clock','observation_ready_at'))
             ==tuple(t[f] for f in ('observation_endpoint','score_at','qualification_model_at','baseline_B53_at'))
             and t['actual_qualification_published_at'] is None
             and datetime.fromisoformat(t['baseline_B53_at'])+timedelta(seconds=1)==datetime.fromisoformat(t['score_at']),
             'EXACT_CLOSE_PLUS_ONE_AND_ACTUAL_UNKNOWN')
    return dict(full_keys=len(keys),sample_keys=len(sample),full_sha=annual['full_key_sha256'],
                sample_sha=annual['sample_keys_sha256'],parts=part_count),dict(sample=sample,
                full_sha=annual['full_key_sha256'],axes=axes,membership=s['membership'],sample_states=annual['states'])



def freeze_inputs(c,index_ref,b,y,expected_ready_sha):
    index=c.json(ref_path(index_ref),index_ref)
    need(index['status']=='A101_EXACT_WAVE_JOBS_RELEASED' and index['baseline_A92_unchanged'] is True
         and index['effect_authorized'] is False,'EXACT_PRODUCTION_CONTROL_SCOPE')
    wave_ref=index['wave_plan']
    wp=ref_path(wave_ref)
    need(wp.name=='wave_plan.json' and wp.parent.parent==A101/'waves','A101_PRODUCTION_WAVE')
    wave=c.json(wp,wave_ref)
    need(wave['status']=='A101_METADATA_ONLY_UNRELEASED' and wp.parent.name==wave['wave_id'] and
         wave['config']==index['wave_config'] and wave['A97_schedule_sha256']==A97_SHA and
         wave['prepared_body_opens']==wave['factor_effect_calls']==0,'EXACT_A101_PUBLIC_PLAN')
    c.json(ref_path(wave['config']),wave['config'])
    jobs=[p for p in wave['ordered_jobs'] if (p['bucket'],p['year'])==(b,y)]
    rows=[p for p in index['releases'] if (p['bucket'],p['year'])==(b,y)]
    need(len(jobs)==len(rows)==1,'EXACT_ONE_RELEASED_ANNUAL_PLAN')
    job,row=jobs[0],rows[0]
    tag=f'{b:02}_{y}'
    need(job['job_id']==tag and job['route']=='D74_BASE_A92' and job['overlay_keys']==0
         and row['keys']==job['expected_keys'],'A101_BASE_WITHOUT_OVERLAY_SUBSTITUTION')
    rr={k:row[k] for k in ('path','bytes','sha256')}
    need(ref_path(rr).parent==CTL,'ANNUAL_PRODUCTION_RELEASE_ROOT')
    rel=c.json(ref_path(rr),rr)
    e=index['bucket_independent_expected_ready'][str(b)]
    input_ref=index['bucket_independent_input_acceptance'][str(b)]
    home=ref_path(e).parent
    need(e['sha256']==expected_ready_sha and ref_path(e).name=='EXPECTED_READY.json'
         and home.is_relative_to(B101) and home.name==f'bucket_{b:02}'
         and ref_path(input_ref)==home/'verified_input_v1/input_receipt.json','FROZEN_B101_EXPECTED_AND_INPUT_PAIR')
    expected=c.json(ref_path(e),e)
    refs=file_map(expected,home)
    need(expected['status']=='EXPECTED_READY' and expected['bucket']==b and str(y) in expected['years']
         and expected['original_source_opens']==expected['production_result_opens']==0 and expected['effects'] is False
         and y not in expected['pending_overlay_years'] and refs['verified_input_v1/input_receipt.json']==input_ref
         and refs['expected_v1/readback_receipt.json']==expected['readback']
         and refs['prespecified_scope.json']==expected['scope'],
         'FROZEN_EXPECTATION_RELEASE_AND_READBACK')
    rb=c.json(ref_path(expected['readback']),expected['readback'])
    need(rb['status']=='PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES' and
         rb['keys']==expected['independent_samples'] and rb['scope']==expected['scope'] and
         rb['release_sha256']==expected['release_sha256'],'VALIDATED_OWN_EXPECTATIONS')
    scope=c.json(ref_path(expected['scope']),expected['scope'])
    need(scope['status']=='A97_PREQUOTE_SCOPE_LOCKED' and scope['bucket']==b and
         scope['source_readset']==wave['oracle_metadata_by_bucket'][str(b)] and scope['labels_or_effects']==0,
         'EXACT_A97_PRESPECIFIED_SAMPLE_BINDING')
    authority=c.json(ref_path(scope['source_readset']),scope['source_readset'])
    need(authority['bucket']==b and scope['sources']==authority['source_ids'] and
         scope['base_input_manifest']==authority['base_input_manifest'],'EXACT_A97_BASE_INPUT')
    native_index=c.json(ref_path(authority['input_index']),authority['input_index'])
    carriers=native_index['source_carriers']
    need(native_index['blocking_input_issues'] is False and
         native_index['base_clock_inconsistency_rows']==native_index['duplicate_native_date_rows']==0
         and set(carriers)=={f'1:{i}' for i in range(len(authority['base_readset']['parts']))},
         'CLEAN_D74_BASE_CARRIER_AXIS')
    ranges=[[carriers[f'1:{i}'][k] for k in ('start','rows')] for i in range(len(carriers))]
    need(ranges and ranges[0][0]==0 and all(n>0 for _,n in ranges) and
         all(a+n==z for (a,n),(z,_) in zip(ranges,ranges[1:])),'CONTIGUOUS_CARRIER_AXIS')
    inp=c.json(ref_path(input_ref),input_ref)
    op_ref=refs['expected_v1/oracle_receipt.json']
    oracle=c.json(ref_path(op_ref),op_ref)
    need(inp['status']=='PASS_INPUT_ONLY' and oracle['status']=='INDEPENDENT_EXPECTATIONS_COMPUTED'
         and inp['scope']==oracle['scope']==expected['scope'] and inp['release_sha256']==oracle['release_sha256']==expected['release_sha256']
         and inp['D75_manifest_sha256']==scope['base_input_manifest']['sha256']
         and oracle['keys']==expected['independent_samples'] and set(oracle['source_contracts'])==set(scope['sources'])
         and oracle['fixed_tolerance']==TOLERANCE,'FROZEN_SOURCE_VERSIONS_UNITS_AND_TOLERANCE')
    local=inp['public_reference_checkpoints']
    originals=authority['base_readset']['public_reference_pins']
    need(set(local)==set(originals) and len(local)==3 and
         all({k:p[k] for k in ('bytes','sha256')}=={k:originals[n][k] for k in ('bytes','sha256')}
             and refs['verified_input_v1/'+n]==p for n,p in local.items())
         and sum(p['bytes'] for p in local.values())==301548,'EXACT_PUBLIC_CALENDAR_FF3_AND_RF_BINDING')
    template=job['release_template']|dict(real_factor_execution_released=True,
         independent_expectations_sha256=e['sha256'],independent_input_acceptance_sha256=input_ref['sha256'])
    need(all(rel.get(k)==v for k,v in template.items()) and rel['stop_before_efficacy'] is True
         and rel['efficacy_started'] is False and rel['independent_expectations_path']==e['path']
         and rel['independent_numeric_samples']==job['oracle_anchor_count'] and rel['released_phases']==['baseline']
         and not rel.get('unavailable_ordinary_overlay_ids') and rel['prepared_manifest']==scope['base_input_manifest'],
         'PRODUCTION_RELEASE_IS_EXACT_COPIED_TEMPLATE')
    pp=rel['batch_plan']
    need(ref_path(pp)==wp.parent/f'bucket{tag}_plan.json','EXACT_PRODUCTION_ANNUAL_PLAN_PATH')
    plan=c.json(ref_path(pp),pp)
    summary,profile=planned_identity(plan,scope['years'][str(y)],expected['years'][str(y)],job,b,y,scope['sources'])
    return dict(home=home,expected=e,refs=refs,rows=inp['prepared_sample_rows'],sample_total=oracle['keys'],
         ranges=ranges,wave=wp,job=job,bucket=b,year=y,annual=dict(plan=plan,release=rel,release_ref=rr,profile=profile),
         summary=summary|dict(plan_sha=pp['sha256'],release_sha=rr['sha256']))

def native_refs(ready,manifest,product,item,wave_path,record):
    b,y=item['bucket'],item['year']
    tag=item['job_id']
    data=item['production_result']
    need(ready==dict(status=WAITING,result=data,manifest=item['manifest']) and manifest['status']==WAITING
         and manifest['raw_copies']==0 and len(manifest['files'])==3,'EXACT_A102_READY_AND_MANIFEST')
    refs={ref_path(p):p for p in manifest['files']}
    prod=ref_path(data)
    exits=[p for p in refs if p.name==f'exit_{tag}.json']
    logs=[p for p in refs if p.name==f'native_{tag}.log']
    need(len(refs)==3 and refs.get(prod)==data and len(exits)==len(logs)==1
         and exits[0].parent==logs[0].parent and exits[0].parent.name=='native'
         and exits[0].parent.parent.parent==wave_path.parent and exits[0].parent.parent.name==prod.parent.parent.name,
         'EXACT_NATIVE_RECEIPT_AND_LOG_SIBLINGS')
    need(product['status']==WAITING and product['independent_numerical_acceptance'] is False and
         product['efficacy_started'] is False and
         product['independent_expectations_sha256']==record['release']['independent_expectations_sha256']
         and len(product['batches'])==1,'PRODUCT_IS_READY_WITH_SAME_FROZEN_ORACLE')
    batch=product['batches'][0]
    need((batch['bucket'],batch['year'],batch['job_id'])==(b,y,tag)
         and batch['release']==record['release_ref'] and batch['native_exit']==0
         and batch['native_scheduler_receipt']==refs[exits[0]],'EXACT_ONE_SUCCESSFUL_PRODUCTION_YEAR')
    return batch,refs[exits[0]],refs[logs[0]]

def check_native(note, batch, expected, rr, tag):
    argv=list(expected['argv_after_release'])
    argv[-1]=rr['path']
    need(note['year']==tag and note['exit']==0 and note['argv']==argv
         and note['release']==rr['path'] and note['release_sha256']==rr['sha256']
         and note['pid']==batch['pid'] and type(note['pid']) is int and note['pid']>0,
         'EXACT_A102_NATIVE_EXIT_AND_ARGV')

def load_engine():
    path=B93/'compare_wave.py'
    raw=path.read_bytes()
    need(digest(raw)==B93_SHA,'EXACT_FROZEN_B93_COMPARISON_MODULE')
    engine=ModuleType('_b108_frozen_b93')
    engine.__file__=str(path)
    exec(compile(raw,str(path),'exec'),vars(engine))
    return engine

def build_pins(module,v,c,release):
    baseline=v.listed(c.json(module.A92/'delivery_manifest.json',module.A92_MAN),module.A92)
    for name in ('thinrunner.py','batch_axis.py','commit_guard.py','runtime_config.json'):
        c.get(module.A92/name,baseline[name])
    need(release['batch_axis_code_sha256']==baseline['batch_axis.py']['sha256'] and
         release['verifier_sha256']==baseline['commit_guard.py']['sha256'] and
         release['launcher_sha256']==baseline['thinrunner.py']['sha256'] and
         release['runtime_config_sha256']==baseline['runtime_config.json']['sha256'] and
         release['checkpoint_schema_version']=='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
         'EXACT_FROZEN_A92_BUILD_SHA')
    return dict(commit_verifier_sha256=release['verifier_sha256'],
         checkpoint_launcher_sha256=release['launcher_sha256'],
         checkpoint_runtime_config_sha256=release['runtime_config_sha256'],
         commit_schema_version=release['checkpoint_schema_version'])



def engine_for(ctx):
    bno=ctx['bucket']
    engine=load_engine()
    engine.BUCKETS={bno:(ctx['expected']['sha256'],ctx['rows'],ctx['summary']['full_keys'])}
    def geometry(bucket,x,c):
        need(bucket==bno,'OWN_CARRIER_BUCKET')
        geo,_=x.canonical_geometry(c)
        geo['carrier_ranges']={'1':ctx['ranges'],'2':[[0,1]]}
        return geo
    engine.geometry=geometry
    base,v=engine.setup(bno)
    source=base.B76/'annual_compare.py'
    raw=engine.prior_binding().pinned_delivery(base.B76,base.B76_MAN,source.name)
    # A different year controls the bucket, scope, and previously frozen receipt
    # counts only. Decoder, comparison tolerances, and one-buffer reads are unchanged.
    base.patched(vars(v),source,raw,{
        'load_expectations':{45450:ctx['rows'],20008:ctx['sample_total']},
        'compare_released':{'B75_expected_ready_sha256':'independent_expected_ready_sha256',
                            'PASS_A87_RELEASED_ANNUAL_RESULTS':PASS},
    })
    need(v.CAPS==CAPS,'ORIGINAL_COMPARISON_RESOURCE_LIMITS')
    v.H=HERE/'annual_engine'
    v.B75=ctx['home']
    v.B75_READY=ctx['expected']['sha256']
    v.YEARS=(ctx['year'],)
    return base,v

def open_product(c,v,ctx,item,record,summary,year):
    need(year==ctx['year'],'ONE_YEAR_ONLY')
    def doc(k):
        return c.json(ref_path(item[k]),item[k])
    ready=doc('result_ready')
    manifest=doc('manifest')
    product=doc('production_result')
    batch,exit_ref,_=native_refs(ready,manifest,product,item,ctx['wave'],record)
    check_native(c.json(ref_path(exit_ref),exit_ref),batch,ctx['job'],record['release_ref'],item['job_id'])
    bound=v.check_product(batch,record,summary,year)
    for p in (*bound[1],*bound[2]):
        path=ref_path(p)
        need(path.stat().st_size==p['bytes'],'FROZEN_PRODUCTION_MEMBER_STAT')
    return batch,bound

def output_location(bucket,year,h):
    return HERE/f'run_{bucket:02}_{year}_{h[:12]}'

def compare(path,hs):
    doc=adopt(path,hs)
    b,y,item=identity(doc)
    owner=output_location(b,y,hs)
    need(not owner.exists() and shutil.disk_usage(HERE).free>=RESERVE,'FRESH_RESULT_AND_DISK_RESERVE')
    # Preflight uses only root and versioned public control JSON.
    engine=load_engine()
    b0=engine.prior_binding()
    f,v0=b0.setup()
    _,axis,preflight_bytes=v0.load_b72()
    controls=axis.Control()
    ctx=freeze_inputs(controls,doc['production_release_index'],b,y,doc['independent_expected_ready_sha256'])
    base,v=engine_for(ctx)
    next_boot=v.load_b72
    def reuse_controls():
        x,a,n=next_boot()
        a.Control=lambda:controls
        return x,a,n+preflight_bytes+Path(path).stat().st_size
    v.load_b72=reuse_controls
    v.source_controls=lambda c,ax:(ctx['refs'],build_pins(base,v,c,ctx['annual']['release']),
                                    {y:ctx['summary']},{y:ctx['annual']})
    v.approved_product=lambda c,i,r,s,y:open_product(c,v,ctx,i,r,s,y)
    return v.compare_released(path,hs,owner)

def queued(index):
    need(index['status']=='B108_SCOPED_SINGLE_YEAR_COMPARISONS'
         and index['parallel_comparators']==1 and index['efficacy'] is False
         and isinstance(index['readsets'],list) and len(index['readsets'])>0,'SEQUENTIAL_ONE_YEAR_INDEX')
    used=set()
    queue=[]
    for ref in index['readsets']:
        p=ref_path(ref)
        need(p.parent==CTL and p.stat().st_size==ref['bytes'],'EXACT_INDEX_READSET_PIN')
        b,y,_=identity(adopt(p,ref['sha256']))
        need((b,y) not in used,'NO_REPEAT_BUCKET_YEAR_IN_ONE_COMMAND')
        used.add((b,y))
        queue.append((b,y,p,ref['sha256']))
    return queue

def batch(path,hs):
    status=[]
    queue=queued(adopt(path,hs))
    print(json.dumps(dict(wrapper_pid=os.getpid(),requested=len(queue),parallel=1)),flush=True)
    for b,y,p,h in queue:
        own=output_location(b,y,h)
        prev=list(HERE.glob(f'run_{b:02}_{y}_*'))
        if prev:
            result=own/'result.json'
            terminal=json.loads(result.read_bytes()) if result.is_file() else {}
            done=result.is_file() and terminal.get('status')==PASS and terminal.get('readset_sha256')==h
            print(json.dumps(dict(bucket=b,year=y,status='ALREADY_VERIFIED' if done else 'PREVIOUS_ATTEMPT_PRESERVED')),flush=True)
            status.append(0 if done else 1)
            continue
        proc=subprocess.Popen([sys.executable,'-B',str(HERE/'compare.py'),'--compare',str(p),h])
        print(json.dumps(dict(bucket=b,year=y,pid=proc.pid,output=str(own)),ensure_ascii=False),flush=True)
        code=proc.wait()
        status.append(code)
        print(json.dumps(dict(bucket=b,year=y,pid=proc.pid,exit=code)),flush=True)
    return int(any(status))

def main():
    sys.dont_write_bytecode=True
    for k in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[k]='2'
    need(len(sys.argv)==4 and sys.argv[1] in ('--compare','--batch'),
         'compare.py --compare READSET SHA | --batch INDEX SHA')
    return compare(Path(sys.argv[2]),sys.argv[3]) if sys.argv[1]=='--compare' else batch(Path(sys.argv[2]),sys.argv[3])

if __name__=='__main__':
    raise SystemExit(main())

