"""A94 coordinates over B80's frozen D75 input reader and B71's numerical oracle."""
import ast
from collections import Counter,defaultdict
import json
import os
from pathlib import Path
import sys
import time
import traceback
from types import ModuleType

H=Path(__file__).resolve().parent
N=H.parent
B80=N/'B_桶00三年独立预期_v80'
B83=N/'B_HISTORY2参考子池订阅模型复核_v83'
A94=N/'A_MONTH61桶00余13年计划与事前抽样_v94'
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
B80_MAN='214a9754231358a92abe1dbf31ae7d53bdecd4cf0242130611a4b3c98a2ba1c0'
LOCK='a7fff8529644107bde1f0e2e9f0d818ce4ed006e065ef370f7fdeb78e43d5dd8'
RELEASE='e9bf0a245e80dd9281770b8e117b71d35541f9bb40547a3132608bd99067dae6'
YEARS=tuple(str(y) for y in range(2010,2026) if y not in (2010,2015,2025))


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def bootstrap():
    from hashlib import sha256
    manifest=B80/'delivery_manifest.json'
    raw=manifest.read_bytes();need(sha256(raw).hexdigest()==B80_MAN,'FROZEN_B80_MANIFEST')
    ref,=[r for r in json.loads(raw)['files'] if r['relative_path']=='run_bucket00.py']
    path=B80/ref['relative_path']; body=path.read_bytes()
    need(len(body)==ref['bytes'] and sha256(body).hexdigest()==ref['sha256'],'FROZEN_B80_CODE')
    b=ModuleType('_b84_exact_b80');b.__file__=str(path)
    exec(compile(body,str(path),'exec'),vars(b))
    b.H=H
    tree=ast.parse(body)
    method,=[t for t in tree.body if isinstance(t,ast.FunctionDef) and t.name=='input_pass']
    check,=[t for t in ast.walk(method) if isinstance(t,ast.Compare) and ast.unparse(t)=='len(caps) <= 48']
    check.ops=[ast.Eq()]
    check.comparators=[ast.Name(id='B84_EXPECTED_NATIVE_COUNT',ctx=ast.Load())]
    exec(compile(ast.fix_missing_locations(ast.Module(body=[method],type_ignores=[])),str(path),'exec'),vars(b))
    f,oracle,headers=b.bootstrap()
    return b,f,oracle,[b.file_pin(manifest,raw),b.file_pin(path,body),*headers]


def adopted(b,r):
    rel=r.json(CTL/'B84桶00余13年独立预期输入准读_v1.json',RELEASE)
    need(rel['status']=='B84_BUCKET00_REMAINING13_PREDECLARED_EXPECTATION_INPUTS_RELEASED' and
         rel['A94_manifest_sha256']=='dc2654ea9db6a0a47479f5424d5c20292744176a625694d43ebc01100f009932' and
         rel['input_readset_reuse']==str(b.RELEASE) and rel['effects'] is False and
         rel['scope']['path']==str(A94/'prespecified_scope.json') and rel['sample_keys']==19032 and rel['formal_keys']==392596 and
         all(b.CAPS[k]==v for k,v in rel['caps'].items()),'EXACT_B84_REAL_INPUT_RELEASE')
    return rel


def coordinate_scope(b,f,r):
    release=adopted(b,r)
    lock=r.json(B83/'bucket00_coordinate_lock.json',LOCK)
    direct=r.json(A94/'prespecified_scope.json',release['scope'])
    need(tuple(direct['years'])==YEARS and lock['sample_keys']==direct['independent_sample_keys']==19032 and
         lock['full_keys']==direct['production_keys']==392596 and lock['cache_body_opens']==direct['real_numeric_body_reads']==0,
         'EXACT_A94_PREQUOTED_SCOPE_AND_B83_LOCK')
    _,_,comp,idx,_=b.d75_controls(r)
    group_by_path={z['facts']['path']:z['facts'] for z in comp['source_groups']}
    output={}; all_frames={}; natives=set()
    for y,v in direct['years'].items():
        signed=lock['years'][y]
        need(v['full_key_sha256']==signed['full_sha'] and v['sample_keys_sha256']==signed['sample_sha'] and
             len(v['sample'])==1464 and b.sha(f.wire(v['sample']))==signed['sample_sha'],'A94_FROZEN_SAMPLE_BYTES')
        frames=defaultdict(list)
        for n,cap in v['selected_native_caps'].items():
            natives.add(int(n))
            for w in idx['observations'].get(n,{'windows':[]})['windows']:
                if w['day_start']>cap:
                    continue
                file=w['path']; key=(file,w['cache_row_group'])
                entry=dict(native=int(n),cap=cap,rows_before_clipping=w['rows'],frame_hash=w['hash'],
                           row_group=w['cache_row_group'],source_group=w['source_group'])
                frames[file].append(entry)
                prior=all_frames.get(key)
                if prior is not None:
                    need(all(entry[k]==prior[k] for k in entry if k!='cap'),'A94_SHARED_FRAME_SAME_ID')
                if prior is None or cap>prior['cap']:
                    all_frames[key]=entry
        parts=[dict(pin=group_by_path[p],exact_row_groups=sorted(vv,key=lambda t:t['row_group'])) for p,vv in sorted(frames.items())]
        output[y]=dict(v,monthly_axis=v['reference_monthly_axes'],sample_key_sha256=signed['sample_sha'],exact_parts=parts)
    expected={(p['pin']['path'],g['row_group']):g for p in direct['exact_union_prepared_parts'] for g in p['exact_row_groups']}
    need(expected==all_frames and len(all_frames)==direct['exact_union_frame_count']==700 and
         direct['quote_plus_reference_upper_bytes']==55118929 and direct['prepared_cache_encoded_upper_bytes']==54817381,
         'EXACT_A94_UNION_OF_700_SELECTED_RICH_FRAMES')
    out=dict(status='A94_COORDINATES_FROZEN_BEFORE_D75_BODY',bucket=0,years=output,sources=direct['source_ids'],
             distinct_sample_natives=len(natives),actual_vendor_publication=None,coverage={'sample_keys':19032,'full_keys':392596},
             B84_authority=RELEASE,A94_scope=release['scope'],B83_lock=LOCK,
             D75_prepared_parquet_opens=0,original_market_opens=0,formula_calls=0,labels_or_effects=0)
    ref=b.save(f,H/'prespecified_scope.json',out)
    return dict(status='B84_PREQUOTE_READY',frozen_scope=ref,formal_keys=392596,sample_keys=19032,selected_natives=len(natives),
                selected_frames=700,predeclared_empty_history=lock['confirmed_no_historical_observation'])


def frozen_scope(b,f,r,ready):
    d=r.json(H/'prespecified_scope.json',ready['frozen_scope'])
    need(d['status']=='A94_COORDINATES_FROZEN_BEFORE_D75_BODY' and d['B84_authority']==RELEASE and
         d['D75_prepared_parquet_opens']==0 and tuple(d['years'])==YEARS,'EXACT_B84_PREINPUT_COORDINATES')
    per=defaultdict(list); wanted=set()
    for y,q in d['years'].items():
        membership={}
        for period,v in q['picks'].items():
            selected=[x['native'] for x in (v['control'],v['stress'],*v['additional'])]
            membership[period]=selected
            for n in selected:
                per[n].append(dict(period_id=period,observation_endpoint=v['observation_endpoint'],score_at=v['score_at']))
        want=f.scope_keys(membership,d['sources'])
        need(want==q['sample'] and b.sha(f.wire(want))==q['sample_key_sha256'],'B84_SAME_1464_YEAR_KEYS')
        wanted.update(map(tuple,want))
    need(len(per)==ready['selected_natives'] and len(wanted)==19032,'ONLY_B84_PREDECLARED_ANNUAL_KEYS')
    return d,per,wanted


def main():
    phase=sys.argv[1];need(phase in {'freeze','input','expected','readback'},'B84_MODE')
    b,f,oracle,boot=bootstrap();b.pa.set_cpu_count(2);b.pa.set_io_thread_count(2)
    r=f.Reader();start=time.monotonic();metrics=Counter();result={}
    print(f'B84 {phase} PID={os.getpid()}',flush=True)
    try:
        b.room(f)
        if phase=='freeze':
            result=coordinate_scope(b,f,r)
        else:
            adopted(b,r)
            p=r.json(H/'SAMPLE_FROZEN.json',sys.argv[2]);need(p['status']=='B84_PREQUOTE_READY','B84_PREQUOTE_UNCHANGED')
            b.B84_EXPECTED_NATIVE_COUNT=p['selected_natives']
            oracle.scope=lambda reader:frozen_scope(b,f,reader,p)
            if phase=='input':
                result=b.input_pass(f,oracle,r,metrics)
            else:
                inp=r.json(H/'verified_input_v1/input_receipt.json',sys.argv[3])
                need(inp['status']=='PASS_INPUT_ONLY' and inp['bytes']['payload']==54817381 and inp['stats']['full_hash_frames']==700 and
                     inp['formula_calls']==inp['actual_market_opens']==0,'B84_INTERNAL_CHECKPOINT_ONLY')
                if phase=='expected':
                    result=oracle.compute(r,inp,metrics)
                    result['independent_scope']='A94 predeclared 312 eligible security-months, each 61 source keys'
                else:
                    result=oracle.readback(r,inp,sys.argv[4],metrics)
                    result['status']='PASS_B84_19032_INDEPENDENT_EXPECTED_ROWS_AND_DEPENDENCIES'
    except Exception:
        result.update(status='FAIL',error=traceback.format_exc());print(result['error'],flush=True);raise
    finally:
        name={'freeze':'SAMPLE_FROZEN.json','input':'verified_input_v1/input_receipt.json',
              'expected':'expected_v1/oracle_receipt.json','readback':'expected_v1/readback_receipt.json'}[phase]
        dest=H/name;dest.parent.mkdir(exist_ok=True)
        result.update(pid=os.getpid(),phase=phase,wall_seconds=time.monotonic()-start,peak_rss_bytes=f.rss(),
                      bytes=dict(r.bytes),stats=dict(metrics),reads=list(r.reads.values()),bootstrap_reads=boot,
                      actual_market_opens=0,other_cache_opens=0,new_factor_result_opens=0,labels_or_effects=0,
                      formula_calls=result.get('keys',0) if phase=='expected' else 0)
        b.save(f,dest,result)
    print(json.dumps({k:result[k] for k in ('status','pid','keys','prepared_sample_rows','stats','bytes','peak_rss_bytes') if k in result}),flush=True)


if __name__=='__main__':
    main()
