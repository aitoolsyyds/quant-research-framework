"""A98 result scope bindings over the immutable B85/B81/B76/B72 comparisons."""
import ast
from datetime import datetime,timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import ModuleType

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A98=N/'A_MONTH61首波35与44生产准备_v98'
A99=N/'A_MONTH61首波35与44实际核算_v99'
NATIVE=A98/'native_wave_v99'
B85=N/'B_桶00余13年批量比较准备_v85'
B92=N/'B_月度61首波35与44独立预期_v92'
A98_INDEX='1336ff31c46b23b876ff06acf4d78cf3323c6cbadf349b5cf5e743c22ec17f60'
A98_MANIFEST='50e7f1d7242e87a4de768b74021b8939029e7fec0f6ca760a8bf15164c639f28'
B85_MANIFEST='4a0f1ea0d46ceae2b45e3d9991d370e3d4f51d639d04ffb606c683c7492b91d5'
WAVE_READY='9d923fe9a473cc2fe90ffe1d5c575b153faa0c874ffe4c97afa68918265643d8'
BUCKETS={35:('0813d65484bc1fd88ad99db4422a8c270055842bf5556033fc20a09f2f72e0dd',85363,526613),
         44:('94d41ebb3e5f7778af9b41771bf66ee16b5202eaf1ee6d85fefda3e25fcdcfc3',67786,422791)}
YEARS=tuple(range(2010,2026))
EARLY={35:set(),44:{('201906',634092),('202010',634220)}}


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def read(p,h):
    data=p.read_bytes();need(sha256(data).hexdigest()==h,'FROZEN_SHA:'+str(p))
    return data


def prior_binding():
    raw=read(B85/'delivery_manifest.json',B85_MANIFEST)
    ref,=[p for p in json.loads(raw)['files'] if p['relative_path']=='compare_a96.py']
    path=B85/ref['relative_path'];code=read(path,ref['sha256'])
    need(len(code)==ref['bytes'],'EXACT_B85_CODE_BYTES')
    adapter=ModuleType('_b93_b85');adapter.__file__=str(path)
    exec(compile(code,str(path),'exec'),vars(adapter))
    return adapter


def setup(bucket):
    ready,rows,_=BUCKETS[bucket]; a=prior_binding();a.YEARS=YEARS
    b,v=a.setup();base=b.B76/'annual_compare.py'
    body=a.pinned_delivery(b.B76,b.B76_MAN,base.name)
    b.patched(vars(v),base,body,{
         'check_product':{8:bucket},'load_expectations':{45450:rows,20008:23424},
         'compare_released':{'B75_expected_ready_sha256':'B92_expected_ready_sha256',
                            'PASS_A87_RELEASED_ANNUAL_RESULTS':'PASS_A98_FIRST_WAVE_ANNUAL_RESULTS'},
    })
    # B81's outer product path was A96-specific. Restore only the original
    # metadata opener, not the independently verified product checks it calls.
    t,=[t for t in ast.parse(body).body if getattr(t,'name','')=='approved_product']
    exec(compile(ast.Module(body=[t],type_ignores=[]),str(base),'exec'),vars(v))
    raw=v.approved_product
    old=v.load_b72
    def load():
        x,axis,count=old()
        native=Path(x.__file__);source=a.pinned_delivery(native.parent,v.B72_MANIFEST,native.name)
        b.patched(vars(x),native,source,{'audit_batch':{8:bucket}})
        x.prepared_geometry=lambda c:geometry(bucket,x,c)
        return x,axis,count+len(source)
    v.load_b72=load
    v.B75=B92/f'bucket_{bucket:02}';v.B75_READY=ready
    v.source_controls=lambda c,ax: controls(bucket,b,v,c,ax)
    v.approved_product=lambda c,item,record,summary,year: product(bucket,v,raw,c,item,record,summary,year)
    return b,v


def geometry(bucket,x,c):
    geo,_=x.canonical_geometry(c)
    q=B92/f'bucket_{bucket:02}'
    s=c.json(B92/'WAVE_EXPECTED_READY.json',WAVE_READY)
    item=next(p for p in s['buckets'] if p['bucket']==bucket)
    expected=c.json(q/'EXPECTED_READY.json',item['expected_ready'])
    authority=expected['source_readset']
    scheduled=c.json(Path(authority['path']),authority)
    p=scheduled['input_index']; index=c.json(Path(p['path']),p);g=index['source_carriers']
    need(set(g)=={f'1:{i}' for i in range(expected['prepared_input_reads'])} and
         index['blocking_input_issues'] is False and index['base_clock_inconsistency_rows']==index['duplicate_native_date_rows']==0,
         'CLEAN_D74_BASE_CARRIER_AXIS')
    a=[[g[f'1:{i}'][k] for k in ('start','rows')] for i in range(len(g))]
    need(a[0][0]==0 and all(a0+n==a1 for (a0,n),(a1,_) in zip(a,a[1:])),'CONTIGUOUS_CARRIER_AXIS')
    geo['carrier_ranges']={'1':a,'2':[[0,1]]}
    return geo


def controls(bucket,b,v,c,ax):
    p=B92/f'bucket_{bucket:02}'; ready_hash,_,formal=BUCKETS[bucket]
    idx=c.json(CTL/'A98首波35与44实际演算放行索引_v1.json',A98_INDEX)
    need(idx['status']=='A98_WAVE35_44_EXACT_JOBS_RELEASED' and idx['effect_authorized'] is False and idx['baseline_A92_unchanged'] is True and
         idx['keys']==949404 and idx['samples']==46848 and len(idx['releases'])==32,'EXACT_A98_WAVE_RELEASE')
    wave=c.json(B92/'WAVE_EXPECTED_READY.json',idx['B92_wave_ready'])
    wm={q['bucket']:q for q in wave['buckets']}
    need(idx['B92_wave_ready']['sha256']==WAVE_READY and set(wm)==set(BUCKETS) and wm[bucket]['expected_ready']['sha256']==ready_hash,
         'EXACT_TWO_INDEPENDENT_B92_EXPECTATIONS')
    ar=v.listed(c.json(A98/'delivery_manifest.json',idx['A98_manifest']),A98)
    need(idx['A98_manifest']['sha256']==A98_MANIFEST,'FROZEN_A98_PLAN_MANIFEST')
    launch=c.json(A98/'wave_plan.json',ar['wave_plan.json'])
    jobs={(q['bucket'],q['year']):q for q in launch['ordered_jobs']}
    want_rows={(u,y) for u in BUCKETS for y in YEARS}
    need(len(jobs)==32 and set(jobs)=={(r['bucket'],r['year']) for r in idx['releases']}==want_rows,
         'EXACT_A98_32_BUCKET_YEAR_JOBS')
    manifest=v.listed(c.json(p/'delivery_manifest.json',wm[bucket]['manifest']),p)
    exp=c.json(p/'EXPECTED_READY.json',wm[bucket]['expected_ready'])
    refs=v.listed(exp,p)
    need(exp['status']=='B92_A97_BUCKET_EXPECTATIONS_FROZEN_BEFORE_PRODUCTION' and exp['production_output_opens']==0 and
         exp['effects_started'] is False and set(exp['years'])==set(map(str,YEARS)) and
         exp['independent_samples']==23424 and all(manifest[k]==q for k,q in refs.items()),'FROZEN_B92_METADATA')
    selection=c.json(p/'prespecified_scope.json',refs['prespecified_scope.json'])
    authority=c.json(Path(exp['source_readset']['path']),exp['source_readset'])
    inherited=c.json(Path(authority['input_index']['path']),authority['input_index'])
    need(authority['bucket']==selection['bucket']==exp['bucket']==bucket and authority['overlay'] is None and
         authority['source_ids']==selection['sources'] and len(selection['sources'])==61,'EXACT_61_BASE_ONLY_CONTRACT')
    source=c.json(Path(exp['source_contracts']['path']),exp['source_contracts'])
    rec=c.json(p/'expected_v1/oracle_receipt.json',refs['expected_v1/oracle_receipt.json'])
    need(source['source_contracts']==rec['source_contracts'] and set(rec['source_contracts'])==set(selection['sources']) and
         source['tolerance']==rec['fixed_tolerance']=={'abs':1e-12,'rel':1e-10},'FROZEN_UNITS_PARAMETERS_AND_TOLERANCE')
    accepted=c.json(Path(authority['input_acceptance']['path']),authority['input_acceptance'])
    need(bool(accepted),'D77_QA_PIN')
    a92=v.listed(c.json(b.A92/'delivery_manifest.json',b.A92_MAN),b.A92)
    for code in ('thinrunner.py','batch_axis.py','commit_guard.py','runtime_config.json'):
        c.get(b.A92/code,a92[code])
    patches={}
    for name,h in (('supply_a89.py','d7ca7c5972b3a8fa95a07a76232c006be14ecb91878dceb1c4fe158eb26258dc'),
                   ('scoped_a89.py','fc4bf46ccd65c524e96ece742b66bf0f1576505af63f18ec1404a520d7080464')):
        path=b.A89/name;patches[name]=dict(path=str(path),bytes=len(c.get(path,h)),sha256=h)
    builds=dict(commit_schema_version='A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
        commit_verifier_sha256=a92['commit_guard.py']['sha256'],checkpoint_launcher_sha256=a92['thinrunner.py']['sha256'],
        checkpoint_runtime_config_sha256=a92['runtime_config.json']['sha256'])
    stats={};record={};early=set()
    for row in (r for r in idx['releases'] if r['bucket']==bucket):
        y=row['year']; yy=str(y);job=jobs[bucket,y]; e=exp['years'][yy];pick=selection['years'][yy]
        r0={k:row[k] for k in ('path','bytes','sha256')}; rel=c.json(Path(r0['path']),r0)
        template=dict(job['release_template'],real_factor_execution_released=True,independent_expectations_sha256=ready_hash)
        need(all(rel.get(k)==x for k,x in template.items()) and
             rel['status']=='A98_WAVE35_44_BUCKET_YEAR_REAL_VALUES_RELEASED' and
             rel['independent_expectations_path']==str(p/'EXPECTED_READY.json') and
             rel['independent_input_acceptance_sha256']==authority['input_acceptance']['sha256'] and
             rel['prepared_manifest']==authority['base_input_manifest'] and rel['empty_history_unit_members']==patches and
             rel['batch_axis_code_sha256']==a92['batch_axis.py']['sha256'] and
             rel['verifier_sha256']==builds['commit_verifier_sha256'] and rel['launcher_sha256']==builds['checkpoint_launcher_sha256'] and
             rel['runtime_config_sha256']==builds['checkpoint_runtime_config_sha256'] and rel['checkpoint_schema_version']==builds['commit_schema_version'] and
             rel['run_path']==str(b.A92/f'run_bucket{bucket:02}_{y}_a98') and
             rel['efficacy_started'] is False and rel['stop_before_efficacy'] is True,'EXACT_A98_JOB_IDENTITY')
        pp=A98/f'bucket{bucket:02}_{y}_plan.json';pref=rel['batch_plan']
        need(pref['path']==str(pp) and all(pref[k]==ar[pp.name][k] for k in ('bytes','sha256')),'EXACT_MATERIALIZED_A98_PLAN')
        pl=c.json(pp,pref);s=pl['exact_scope']; allkeys=ax.key_array(s['membership'],s['source_ids']);keys=set(allkeys)
        samples=set(map(tuple,pick['sample']))
        need(s['bucket']==bucket and s['year']==y and s['source_ids']==selection['sources'] and
             len(keys)==len(allkeys)==e['full_keys']==row['keys']==rel['expected_keys'] and
             b.digest(b.canonical(allkeys))==e['full_key_sha256']==rel['batch_key_sha256']==s['canonical_keys_sha256'] and
             len(pick['sample'])==len(samples)==e['sample_keys']==rel['independent_numeric_samples']==1464 and samples<=keys and
             b.digest(b.canonical(sorted(samples)))==e['sample_key_sha256']==job['independent_sample_key_sha256'],'EXACT_ANNUAL_KEYS_AND_1464_SAMPLE')
        seen=set();parts=0
        for phase in pl['phase_keys'].values():
            for node in phase['microbatches']:
                kk={k for k in keys if k[0] in phase['periods'] and k[1] in node['native_ids']}
                need(seen.isdisjoint(kk) and len(kk)==node['keys']<=2048 and
                     b.digest(b.canonical(sorted(kk)))==node['expected_canonical_key_sha256'],'EXACT_PART_KEYS')
                seen.update(kk);parts+=1
        need(seen==keys and parts==job['microbatches'] and
             set(s['scheduled_clocks'])==set(pick['monthly_axis']),'EXACT_COMPLETE_PART_UNION')
        for month,t in s['scheduled_clocks'].items():
            u=pick['monthly_axis'][month]
            need([t[k] for k in ('observation_endpoint','signal_available_at','qualification_model_clock','observation_ready_at')]==
                 [u[k] for k in ('observation_endpoint','score_at','qualification_model_at','baseline_B53_at')] and
                 datetime.fromisoformat(u['score_at'])==datetime.fromisoformat(u['baseline_B53_at'])+timedelta(seconds=1),
                 'EXACT_A98_MODELED_CLOCK')
            for native in s['membership'][month]:
                need(native%64==bucket,'NO_CROSS_BUCKET_KEYS')
                if not any(w['day_start']<=u['observation_endpoint'] for w in inherited['observations'].get(str(native),{'windows':[]})['windows']):
                    early.add((month,native))
                    need((month,native) in EARLY[bucket] and all((month,native,k,'raw') in samples for k in s['source_ids']),
                         'EARLY_HISTORY_ALL_61_IN_SAMPLE')
        stats[y]=dict(full_keys=len(keys),sample_keys=len(samples),full_sha=e['full_key_sha256'],
             sample_sha=e['sample_key_sha256'],plan_sha=pref['sha256'],release_sha=r0['sha256'],parts=parts)
        record[y]=dict(plan=pl,release=rel,release_ref=r0,profile=dict(sample=samples,full_sha=e['full_key_sha256'],
             axes=pick['monthly_axis'],membership=s['membership'],sample_states=e['states']))
    need(set(stats)==set(YEARS) and early==EARLY[bucket] and sum(x['full_keys'] for x in stats.values())==formal and
         sum(x['sample_keys'] for x in stats.values())==23424,'EXACT_BUCKET_TOTALS')
    return refs,builds,stats,record


def envelope_paths(bucket,year):
    label=f'{bucket:02}_{year}'
    folder=A99/f'job_{label}'
    return folder/'delivery_manifest.json',folder/'production_result.json',NATIVE/f'exit_{label}.json',NATIVE/f'native_{label}.log'


def declared_members(doc,product_path,bucket,year):
    """Normalize exactly the three A99 members; sibling receipts remain declarations."""
    _,actual,exit_note,log_note=envelope_paths(bucket,year)
    refs=doc['files']
    need(doc['status']=='PRODUCED_AWAITING_B92_INDEPENDENT_COMPARISON' and isinstance(refs,list) and
         len(refs)==3 and all(type(r['bytes']) is int and r['bytes']>0 and len(r['sha256'])==64 and
         all(c in '0123456789abcdef' for c in r['sha256']) for r in refs),'EXACT_DELIVERY_MEMBER_SCHEMA')
    paths={Path(r['path']):r for r in refs}
    need(set(paths)=={actual,exit_note,log_note} and product_path==actual,'EXACT_PRODUCT_AND_NATIVE_SIBLING_PINS')
    return {actual.name:paths[actual]}


def product(bucket,v,original,c,item,record,summary,year):
    p,q,_,_=envelope_paths(bucket,year)
    need(item['manifest']['path']==str(p) and item['production_result']['path']==str(q),'ONLY_PINNED_A99_YEAR_ENVELOPE')
    source=c.json(q,item['production_result'])
    need(source['status']=='PRODUCED_AWAITING_B92_INDEPENDENT_COMPARISON' and source['labels_ic_effects_started'] is False and
         source['independent_expectations_sha256']==BUCKETS[bucket][0],'ENVELOPE_MUST_BIND_CURRENT_EXPECTATIONS')
    bins=source['batches']
    need(len(bins)==1 and bins[0]['bucket']==bucket and bins[0]['year']==year and bins[0]['job_id']==f'{bucket:02}_{year}',
         'ONE_EXACT_BUCKET_YEAR_ENVELOPE')
    base=v.listed
    v.listed=lambda doc,path:declared_members(doc,q,bucket,year) if path==p.parent else base(doc,path)
    try:
        return original(c,item,record,summary,year)
    finally:
        v.listed=base


def validate_readset(d):
    entries=d['years']
    need(isinstance(entries,list) and 0<len(entries)<=2,'ONE_OR_TWO_FROZEN_ANNUAL_ENVELOPES')
    bucket=d.get('bucket',entries[0].get('bucket'))
    need(type(bucket) is int and bucket in BUCKETS,'RESULT_BUCKET_35_OR_44_ONLY')
    ready=BUCKETS[bucket][0]
    need(d['B92_expected_ready_sha256']==ready and d['efficacy'] is False and
         d.get('status')!='METADATA_INVENTORY_NOT_A_READ_AUTHORITY','EXACT_PINNED_B92_RESULT_READ_SCOPE')
    years=[r['year'] for r in entries]
    need(len(set(years))==len(years) and set(years)<=set(YEARS),'UNIQUE_FROZEN_YEARS')
    for r in entries:
        y=r['year'];p,q,_,_=envelope_paths(bucket,y)
        need(r.get('bucket',bucket)==bucket and r.get('job_id',f'{bucket:02}_{y}')==f'{bucket:02}_{y}' and
             r['manifest']['path']==str(p) and r['production_result']['path']==str(q),'EXACT_FROZEN_YEAR_PRODUCT_LOCATION')
    return bucket,years


def readset(p,h):
    need(p==p.resolve() and p.parent==CTL,'RESULT_AUTHORITY_IS_CONTROLLER_DOCUMENT')
    data=read(p,h); return (*validate_readset(json.loads(data)),len(data))


def batch(index,digest):
    need(index==index.resolve() and index.parent==CTL,'CONTROLLER_INDEX_PATH')
    d=json.loads(read(index,digest))
    need(d['efficacy'] is False and d.get('parallel_comparators',1)==1 and d['readsets'],'SEQUENTIAL_RESULT_COMPARISON')
    queued=[];seen=set()
    for p in d['readsets']:
        ref=Path(p['path']);b,ys,sz=readset(ref,p['sha256'])
        keys={(b,y) for y in ys}
        need(sz==p['bytes'] and seen.isdisjoint(keys),'NO_ORDERED_BATCH_REPLAY')
        queued.append((b,ys,ref,p['sha256']));seen.update(keys)
    exit_codes=[]
    for b,ys,ref,h in queued:
        prefix=f'B_A98实际独验_v93_{b:02}_';label='_'.join(map(str,ys))
        out=N/f'{prefix}{label}_{h[:12]}'
        previous=[p for p in N.glob(prefix+'*') if p.is_dir() and set(map(str,ys))&set(p.name[len(prefix):].split('_')[:-1])]
        if previous or out.exists():
            saved=json.loads((out/'result.json').read_bytes()) if (out/'result.json').is_file() else {}
            completed=saved.get('readset_sha256')==h and saved.get('status')=='PASS_A98_FIRST_WAVE_ANNUAL_RESULTS' and set(saved['years'])==set(map(str,ys))
            print(json.dumps(dict(bucket=b,years=ys,status='ALREADY_VERIFIED' if completed else 'EXISTING_RESULT_DO_NOT_REPLAY')),flush=True)
            exit_codes.append(0 if completed else 1)
            continue
        task=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'--compare',str(ref),h,str(out)])
        print(json.dumps(dict(bucket=b,years=ys,pid=task.pid,output=str(out)),ensure_ascii=False),flush=True)
        exit_codes.append(task.wait())
    return int(any(exit_codes))


def main():
    for var in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[var]='2'
    sys.dont_write_bytecode=True
    if len(sys.argv)==4 and sys.argv[1]=='--batch':
        return batch(Path(sys.argv[2]),sys.argv[3])
    need(len(sys.argv)==5 and sys.argv[1]=='--compare','EXACT_READSET_REQUIRED')
    p,h,out=Path(sys.argv[2]),sys.argv[3],Path(sys.argv[4])
    bucket,_,_=readset(p,h)
    need(out==out.resolve() and out.parent==N and not out.exists() and shutil.disk_usage(N).free>=8*2**30,'FRESH_OUTPUT_AND_DISK_RESERVE')
    _,v=setup(bucket)
    return v.compare_released(p,h,out)


if __name__=='__main__':
    raise SystemExit(main())
