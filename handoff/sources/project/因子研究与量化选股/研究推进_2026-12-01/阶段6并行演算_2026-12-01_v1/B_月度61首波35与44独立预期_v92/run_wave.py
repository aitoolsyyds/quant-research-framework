"""A97 buckets over the frozen B84/B80 input verifier and B71 oracle."""
import ast
from collections import Counter,defaultdict
from datetime import datetime,timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback
from types import ModuleType

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A97=N/'A_MONTH61余62桶正式排程_v97'
B84=N/'B_桶00余13年独立预期_v84'
RELEASE=CTL/'B92月度61首波35与44独立预期准备放行_v1.json'
RELEASE_SHA='c70fea1ec9344b6b1204ee0eac5415ec1ebbc9c9942225a3bbb3bada4b3fa5aa'
B84_SHA='8371f3035585b2412e3d81b703c1e24a0a33bf259bedc010398b7cd4519bd6cc'
YEARS=tuple(range(2010,2026))
BUCKETS=(35,44)
MIB=2**20


def need(ok,why):
    if not ok:
        raise ValueError(why)


def pin(p,data=None):
    if data is None:
        data=p.read_bytes()
    return dict(path=str(p),bytes=len(data),sha256=sha256(data).hexdigest())


def prepare(bucket):
    p=B84/'delivery_manifest.json'; raw=p.read_bytes();need(sha256(raw).hexdigest()==B84_SHA,'FROZEN_B84_MANIFEST')
    ref=next(x for x in json.loads(raw)['files'] if x['relative_path']=='run_b84.py')
    q=B84/ref['relative_path']; code=q.read_bytes();actual=pin(q,code)
    need(all(actual[k]==ref[k] for k in ('bytes','sha256')),'FROZEN_B84_BOOTSTRAP')
    m=ModuleType('_b92_b84');m.__file__=str(q);exec(compile(code,str(q),'exec'),vars(m))
    own=H/f'bucket_{bucket:02}';m.H=own
    b,f,oracle,headers=m.bootstrap()
    # B84's original assembly validated the body in B80. The scalar gates below
    # carry A97's bucket/readset budgets. The Arrow decode and formula code are unchanged.
    source_ref=next(x for x in headers if x['path'].endswith('/run_bucket00.py'))
    bp=Path(source_ref['path']);bt=bp.read_bytes();need(pin(bp,bt)==source_ref,'FROZEN_B80_BODY')
    src=ast.get_source_segment(bt.decode(),next(x for x in ast.parse(bt).body if isinstance(x,ast.FunctionDef) and x.name=='input_pass'))
    for old,new in (
        ('len(caps)<=48','len(caps)==B92_NATIVES'),('n%64==0','n%64==B92_BUCKET'),
        ('room(f,32*MIB-sum(t.stat().st_size for t in H.rglob(\'*\') if t.is_file()))','room(f)'),
        ('len(groups)==12','len(groups)==B92_FILES'),("r.bytes['payload']==54817381","r.bytes['payload']==B92_BYTES"),
        ("archive='D75_BUCKET00'","archive=f'D75_BUCKET{B92_BUCKET:02}'"),
    ):
        need(src.count(old)==1,'EXACT_B80_SCALAR_PATCH_POINT:'+old)
        src=src.replace(old,new)
    exec(compile(src,str(bp),'exec'),vars(b))
    # Undo B80's 31 MiB result writer wrapper for this larger authorized write.
    op=Path(oracle.__file__); oraw=op.read_bytes()
    need(pin(op,oraw) in headers,'FROZEN_ORACLE_BODY')
    defs=next(a for a in ast.parse(oraw).body if isinstance(a,ast.FunctionDef) and a.name=='oracle_definitions')
    exec(compile(ast.Module([defs],type_ignores=[]),str(op),'exec'),vars(oracle))
    for target in ('compute','readback'):
        block=next(a for a in ast.parse(oraw).body if isinstance(a,ast.FunctionDef) and a.name==target)
        text=ast.get_source_segment(oraw.decode(),block)
        if target=='compute':
            need(text.count('63*MIB')==2,'EXACT_ORACLE_ENCODED_RESOURCE_GATES')
            text=text.replace('63*MIB','B92_OUTPUT_LIMIT')
        exec(compile(text,str(op),'exec'),vars(oracle))
    return own,b,f,oracle,[pin(p,raw),actual,*headers]


def licensed(r):
    rel=r.json(RELEASE,RELEASE_SHA)
    need(rel['status']=='B92_FIRST_WAVE_INDEPENDENT_EXPECTATIONS_IMPLEMENT_AND_EXECUTE' and tuple(rel['buckets'])==BUCKETS and
         tuple(rel['years'])==YEARS and rel['source_count']==61 and rel['prespecified_sample_keys']==46848 and
         rel['expected_structural_keys']==949404 and rel['oracle_encoded_upper_bytes']==104593825 and
         rel['max_parallel_processes']==1 and rel['threads']==2 and rel['rss_cap']==2*2**30 and
         rel['output_cap']==256*MIB and rel['reserve_bytes']==8*2**30 and
         rel['once_per_bucket_input_load'] is rel['freeze_before_production'] is rel['public_adapter_test_before_body'] is True and
         rel['original_source_opens'] is rel['effects'] is False,'EXACT_FIRST_WAVE_AUTHORITY')
    return rel


def original_metadata(r,bucket,payload):
    base=N/'D_其余63桶价量共享缓存准备_v74'/f'bucket_{bucket:02}_input_v1'
    mr=payload['base_input_manifest']; need(mr['path']==str(base/'INPUT_DATA_MANIFEST.json'),'BUCKET_MANIFEST_PATH')
    m=r.json(mr['path'],mr); comp=r.json(base/'INPUT_COMPLETE.json',m['input_complete'])
    keys={Path(ref['path']).name:ref for ref in comp['controls']}
    need(keys['native_index.json']==payload['input_index'],'EXACT_A97_NATIVE_INDEX')
    i=r.json(base/'native_index.json',keys['native_index.json'])
    ledger=r.json(base/'source_read_ledger.json',keys['source_read_ledger.json'])
    contract=r.json(base/'input_contract.json',keys['input_contract.json'])
    need(m['contract']=='D74_SHARED_BASE_QUOTE_INPUT_V1' and m['schema']=='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1' and
         m['bucket']==comp['bucket']==bucket and m['run_id']==comp['run_id']==i['run_id']==ledger['run_id'] and
         m['status']==comp['status']=='D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA' and m['no_fallback_to_source'] is True and
         m['prepared_observation_rows']==comp['observations'] and comp['native_coverage_unresolved']==[] and
         comp['formula_calls']==ledger['formula_calls']==0 and i['blocking_input_issues'] is False and
         i['base_clock_inconsistency_rows']==i['duplicate_native_date_rows']==i['unknown_assumed_clocks']==0 and
         i['natives_without_observations']==comp['natives_without_observations'] and
         contract['actual_published_at'] is contract['actual_available_at'] is None and contract['base_only'] is True,
         'EXACT_BASE_ONLY_QUALITY_CLOCK_AND_LIFECYCLE')
    p=payload['base_readset']; actual=[x['facts'] for x in comp['source_groups']]
    need(p['parts']==actual and p['oracle_selected_part_ordinals']==list(range(len(actual))) and
         sum(x['bytes'] for x in actual)==p['oracle_full_once_prepared_bytes'] and
         sum(x['rows'] for x in comp['source_groups'])==comp['observations'] and comp['public_references']==p['public_reference_pins'],
         'EXACT_APPROVED_PART_AND_REFERENCE_INVENTORY')
    for j,k in enumerate(actual):
        path=Path(k['path'])
        need(path==base/'parts'/f'source_rg{j:02}.parquet' and path==path.resolve() and path.stat().st_size==k['bytes'],
             'EXACT_APPROVED_CACHE_STAT')
    return dict(cache_facts=actual),m,comp,i,contract


def schedule_controls(r,rel):
    m=r.json(A97/'delivery_manifest.json',rel['basis'])
    d=r.json(A97/'month61_remaining_schedule.json',rel['full_schedule'])
    owned={x['path']:x for x in m['files']}
    refs={int(Path(x['path']).stem.split('_')[-1]):x for x in rel['exact_bucket_readsets']}
    need(d['status']=='METADATA_ONLY_NO_RELEASE' and d['prepared_numeric_body_opens']==d['original_source_opens']==0 and
         tuple(refs)==BUCKETS and all(owned[x['path']]==x for x in (*refs.values(),rel['full_schedule'])),'A97_SCOPE_IS_FROZEN')
    row={x['bucket']:x for x in d['buckets'] if x['bucket'] in BUCKETS}
    need(all(row[k]['readset']==refs[k] for k in BUCKETS) and sum(v['keys'] for v in row.values())==949404 and
         sum(v['oracle_encoded_upper_bytes'] for v in row.values())==104593825,'FIRST_WAVE_SUMMARY_TOTALS')
    return refs,row,d['source_ids']


def lock_bucket(b,f,r,rel,bucket,own):
    refs,rows,sources=schedule_controls(r,rel);ref=refs[bucket]
    q=r.json(A97/f'bucket_{bucket:02}.json',ref)
    accept=Path(q['input_acceptance']['path'])
    need(accept.parent==CTL and q['input_acceptance_scope']=='INDEPENDENT_FRAME_HASH_SCHEMA_AND_MODEL_CLOCK','A97_BASE_QA_RECEIPT')
    r.json(accept,q['input_acceptance'])
    _,_,_,index,_=original_metadata(r,bucket,q)
    plan=q['base_readset']; part=plan['parts']; bypath={x['path']:j for j,x in enumerate(part)}
    need(q['bucket']==bucket and q['overlay'] is None and q['source_ids']==sources and len(sources)==61
         and tuple(v['year'] for v in q['years'])==YEARS and not plan['explicit_base_no_observations'],'EXACT_BUCKET_16_YEAR_AXIS')
    all_frames={};year_map={};caps={}
    for y in q['years']:
        year=y['year']; slot=y['picks'];picked=y['sampled_native_ids_by_month']
        need(not y['missing_second_slots'] and not y['overlay_cases'] and len(slot)==12 and
             list(slot)==[f'{year}{m:02}' for m in range(1,13)],'FROZEN_NO_OVERLAY_TWO_SEAT_YEAR')
        keys=f.scope_keys(picked,sources)
        need(len(keys)==len({tuple(k) for k in keys})==y['sample_keys']==1464 and
             b.sha(f.wire(keys))==y['sample_keys_sha256'],'EXACT_A97_PRESPECIFIED_SAMPLE')
        month_axes=y['reference_monthly_axes']; annual_caps={}; early=[]
        for mo,t in slot.items():
            a=month_axes[mo];end=t['observation_endpoint']
            need(not t['additional'] and sorted([t['control']['native'],t['stress']['native']])==picked[mo] and
                 t['observation_endpoint']==a['observation_endpoint'] and t['score_at']==a['score_at']==a['qualification_model_at'] and
                 a['actual_qualification_published_at'] is None and
                 datetime.fromisoformat(a['baseline_B53_at'])+timedelta(seconds=1)==datetime.fromisoformat(a['score_at']),'A97_SAMPLE_AND_MODEL_CLOCK')
            for choice in (t['control'],t['stress']):
                native=choice['native'];need(native%64==bucket,'EXACT_NATIVE_BUCKET')
                k=str(native);annual_caps[k]=max(annual_caps.get(k,''),end);caps[k]=max(caps.get(k,''),end)
                starts=[w['day_start'] for w in index['observations'][k]['windows'] if w['day_start']<=end]
                first=min(starts,default=None)
                need(first==choice['earliest_observation_in_prefix'],'A97_EARLIEST_PROVEN_OBSERVATION')
                if first is None:early.append(choice)
        need(annual_caps==y['selected_native_caps'] and sorted(early,key=lambda a:(a['period_id'],a['native']))==
             sorted(y['early_no_history_cases'],key=lambda a:(a['period_id'],a['native'])),'A97_EARLY_KEYS_AND_ALL_NATIVE_CAPS')
        local=defaultdict(list)
        for native,lim in annual_caps.items():
            for w in index['observations'][native]['windows']:
                if w['day_start']<=lim:
                    p=w['path'];g=w['cache_row_group']
                    record=[int(native),bypath[p],g,w['rows'],w['day_start'],w['day_end'],w['hash']]
                    need(part[bypath[p]]['sha256']==w['part_sha256'] and all_frames.setdefault((bypath[p],g),record)==record,
                         'A97_FRAME_SOURCE_AND_IDENTITY')
                    local[p].append(dict(native=int(native),cap=lim,row_group=g,
                                         rows_before_clipping=w['rows'],frame_hash=w['hash']))
        exact=[dict(pin=part[bypath[p]],exact_row_groups=sorted(v,key=lambda z:z['row_group'])) for p,v in sorted(local.items())]
        year_map[str(year)]=dict(full_keys=y['full_keys'],full_key_sha256=y['full_key_sha256'],sample=keys,sample_keys=len(keys),
            sample_key_sha256=y['sample_keys_sha256'],picks=slot,selected_native_caps=annual_caps,monthly_axis=month_axes,
            exact_parts=exact,early_no_history_cases=early)
    ords=plan['oracle_frame_ordinals'];available=plan['production_union_frames']
    desired={(available[j][1],available[j][2]):available[j] for j in ords}
    need(ords==sorted(set(ords)) and all_frames==desired and len(ords)==len(desired)==rows[bucket]['oracle_frames'] and
         sum(v[3] for v in desired.values())==plan['oracle_rows_preclip']==rows[bucket]['oracle_rows_preclip'] and caps==plan['oracle_native_caps'],
         'EXACT_A97_FRAME_ORDINALS_WITHOUT_PAYLOAD')
    formal=sum(y['full_keys'] for y in year_map.values())
    need(formal==rows[bucket]['keys'] and sum(y['sample_keys'] for y in year_map.values())==23424,'A97_BUCKET_TOTALS')
    scope=dict(status='A97_PREQUOTE_SCOPE_LOCKED',bucket=bucket,years=year_map,sources=sources,distinct_sample_natives=len(caps),
        full_structure_keys=formal,independent_samples=23424,source_readset=ref,expected_read_bytes=plan['oracle_full_once_prepared_bytes'],
        expected_frame_rows=plan['oracle_rows_preclip'],expected_frame_count=len(ords),expected_file_count=len(part),
        D75_prepared_parquet_opens=0,original_market_opens=0,executed_result_opens=0,formula_calls=0,labels_or_effects=0)
    return scope


def save(f,path,value):
    data=f.wire(value)+b'\n'
    room(f,len(data))
    with path.open('xb') as dest:
        dest.write(data)
    return pin(path,data)


def room(f,extra=0,arrow=0):
    size=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    need(size+extra<=256*MIB and shutil.disk_usage(H).free>=8*2**30+extra and
         f.rss()<=2*2**30 and arrow<=256*MIB,'B92_OUTPUT_INVENTORY_ARROW_RSS_DISK_RESERVE')


def owned_selection(b,f,scope):
    def get(_):
        per=defaultdict(list); wanted=set()
        for year,q in scope['years'].items():
            month_native={}
            for month,p in q['picks'].items():
                natives=[p['control']['native'],p['stress']['native']]
                month_native[month]=natives
                for native in natives:
                    per[native].append(dict(period_id=month,observation_endpoint=p['observation_endpoint'],score_at=p['score_at']))
            keys=f.scope_keys(month_native,scope['sources'])
            need(q['sample']==keys and b.sha(f.wire(keys))==q['sample_key_sha256'] and len(keys)==1464,'UNCHANGED_SAMPLE_COORDS')
            wanted.update(map(tuple,keys))
        need(len(wanted)==scope['independent_samples']==23424 and len(per)==scope['distinct_sample_natives'],'EXACT_BUCKET_SAMPLE_KEYS')
        return scope,per,wanted
    return get


def valid_code(r):
    ready_path=H/'CODE_READY.json'
    ready=r.json(ready_path,sys.argv[3])
    need(ready['status']=='PASS_PUBLIC_ADAPTER_AND_SCOPE_READY_BEFORE_PRIVATE_BODY','B92_PUBLIC_BEFORE_BODY')
    p=H/'run_wave.py'; raw=p.read_bytes();need(pin(p,raw)==ready['adapter'],'B92_ADAPTER_BYTES_UNCHANGED')
    return ready


def main():
    phase=sys.argv[1];bucket=int(sys.argv[2])
    need(bucket in BUCKETS and phase in {'public','input','expected','readback'},'EXACT_B92_PHASE_AND_BUCKET')
    own,b,f,oracle,boot=prepare(bucket);own.mkdir(exist_ok=True)
    b.pa.set_cpu_count(2);b.pa.set_io_thread_count(2)
    b.room=room;oracle.resource_ok=lambda arrow=0:room(f,arrow=arrow)
    oracle.B92_OUTPUT_LIMIT=256*MIB-sum(p.stat().st_size for p in H.rglob('*') if p.is_file() and not p.is_relative_to(own))
    r=f.Reader();re=licensed(r); state=Counter(); result={}; start=time.monotonic()
    print(f'B92 {phase} bucket={bucket} PID={os.getpid()} own={own}',flush=True)
    try:
        room(f)
        if phase=='public':
            scope=lock_bucket(b,f,r,re,bucket,own)
            get=owned_selection(b,f,scope); _,_,all_keys=get(None)
            need(len(all_keys)==23424 and r.bytes['payload']==0,'PUBLIC_SCOPE_ONLY')
            result=dict(status='PASS_PUBLIC_SCOPE_AND_A97_INPUT_VALIDATION',scope=save(f,own/'prespecified_scope.json',scope),
                selected_natives=scope['distinct_sample_natives'],formal_keys=scope['full_structure_keys'],
                sample_keys=scope['independent_samples'],planned_files=scope['expected_file_count'],
                planned_rows=scope['expected_frame_rows'],planned_frames=scope['expected_frame_count'],
                planned_encoded_bytes=scope['expected_read_bytes'],
                early_cases=[(j['period_id'],j['native']) for y in scope['years'].values() for j in y['early_no_history_cases']])
        else:
            ready=valid_code(r); control=ready['scopes'][str(bucket)]
            scope=r.json(own/'prespecified_scope.json',control['scope'])
            need(scope['bucket']==bucket and scope['status']=='A97_PREQUOTE_SCOPE_LOCKED' and
                 scope['D75_prepared_parquet_opens']==0 and scope['source_readset'] in re['exact_bucket_readsets'],'FROZEN_A97_PREBODY_SCOPE')
            oracle.scope=owned_selection(b,f,scope)
            if phase=='input':
                q=r.json(Path(scope['source_readset']['path']),scope['source_readset'])
                b.d75_controls=lambda reader:original_metadata(reader,bucket,q)
                b.B92_BUCKET=bucket; b.B92_NATIVES=control['selected_natives']; b.B92_FILES=control['planned_files']
                b.B92_BYTES=control['planned_encoded_bytes'];b.D75_MAN=q['base_input_manifest']['sha256']
                result=b.input_pass(f,oracle,r,state)
                need(state['full_hash_frames']==control['planned_frames'] and state['decoded_rows']==control['planned_rows'],'A97_EXACT_ACTUAL_FRAMES')
            else:
                p=r.json(own/'verified_input_v1/input_receipt.json',sys.argv[4])
                need(p['status']=='PASS_INPUT_ONLY' and p['bytes']['payload']==control['planned_encoded_bytes'] and
                     p['stats']['full_hash_frames']==control['planned_frames'] and p['formula_calls']==0,'JUST_OWN_INPUT_CHECKPOINT')
                if phase=='expected':
                    result=oracle.compute(r,p,state)
                    result['independent_scope']='A97 predeclared 16-year 384 security-months, 61 source keys each'
                else:
                    result=oracle.readback(r,p,sys.argv[5],state)
                    result['status']='PASS_B92_23424_INDEPENDENT_EXPECTED_ROWS_AND_DEPENDENCIES'
    except Exception:
        result.update(status='FAIL',error=traceback.format_exc());print(result['error'],flush=True);raise
    finally:
        relname={'public':'public_receipt.json','input':'verified_input_v1/input_receipt.json',
                 'expected':'expected_v1/oracle_receipt.json','readback':'expected_v1/readback_receipt.json'}[phase]
        path=own/relname;path.parent.mkdir(exist_ok=True)
        result.update(pid=os.getpid(),phase=phase,bucket=bucket,wall_seconds=time.monotonic()-start,peak_rss_bytes=f.rss(),
          bytes=dict(r.bytes),stats=dict(state),bootstrap_reads=boot,reads=list(r.reads.values()),original_source_opens=0,
          other_bucket_body_opens=0,production_result_opens=0,labels_or_effects=0,formula_calls=result.get('keys',0) if phase=='expected' else 0)
        save(f,path,result)
    print(json.dumps({k:result[k] for k in ('status','pid','phase','bucket','scope','keys','prepared_sample_rows','planned_encoded_bytes',
        'planned_frames','planned_rows','stats','bytes','peak_rss_bytes','wall_seconds') if k in result}),flush=True)


if __name__=='__main__':
    main()
