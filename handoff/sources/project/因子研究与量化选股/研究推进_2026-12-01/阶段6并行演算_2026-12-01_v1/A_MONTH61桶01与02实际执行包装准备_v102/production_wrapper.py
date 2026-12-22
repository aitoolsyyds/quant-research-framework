"""Bind B106 evidence and supervise the existing A101 production dispatcher."""
import argparse
from collections import Counter
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import traceback


HERE=Path(__file__).resolve().parent
NUM=HERE.parent
A101=NUM/'A_MONTH61后续60桶通用生产准备_v101'
CTL=HERE.parents[2]/'中控/新中控接手_2026-12-01'
WAVE=A101/'waves/b01_b02_2010_2025'
WAVE_SHA='b033d8ce994b566a2167467e1d840a4807ed7e3e1b5a7f7824f797c7f025d3a5'
ADAPTER_SHA='ce4252122211bc175fe4ff3b5287911807450f3d5c9e2298f86084f6882cb8c4'
COLLECTOR_SHA='c8f4439aa9350e11987a4f2f7925c4c1c56bfdc67ad9ae64f390f9b77f26e39a'
RELEASE_B106_SHA='3a60e713967c429cbc2ca657ee014e6ceab0ae46d04aa76e1f6a9dc2792fd86b'
BUCKET_KEYS={1:498004,2:502335}
YEARS=set(range(2010,2026))
RESERVE=8*2**30
OUT_PER_ANNUAL=64*2**20
PHASE='baseline'


def pin(path,raw=None):
    p=Path(path)
    raw=p.read_bytes() if raw is None else raw
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())


def read(path,expected):
    p=Path(path)
    raw=p.read_bytes()
    binding=pin(p,raw)
    assert (binding['sha256']==expected if type(expected) is str else binding==expected),p
    return raw,binding


def doc(path,expected):
    return json.loads(read(path,expected)[0])


def save(path,value):
    raw=json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()+b'\n'
    with path.open('xb') as output:
        output.write(raw)
    return pin(path,raw)


def components():
    sys.path.insert(0,str(A101))
    modules={}
    for name,digest in (('wave_adapter',ADAPTER_SHA),('collect_archive',COLLECTOR_SHA)):
        p=A101/f'{name}.py'
        raw,_=read(p,digest)
        spec=importlib.util.spec_from_file_location(name,p)
        module=importlib.util.module_from_spec(spec)
        sys.modules[name]=module
        exec(compile(raw,str(p),'exec'),vars(module))
        modules[name]=module
    return modules['wave_adapter'],modules['collect_archive']


def scope_contracts():
    b106=CTL/'B106月度61桶01与02事前独立预期放行索引_v1.json'
    release,release_pin=read(b106,RELEASE_B106_SHA)
    info=json.loads(release)
    assert info['parallel_processes']==1 and info['effects'] is False
    assert info['full_structure_keys']==1000339 and info['total_samples']==46848
    wave=doc(WAVE/'wave_plan.json',WAVE_SHA)
    assert wave['buckets']==[1,2] and set(wave['years'])==YEARS and len(wave['ordered_jobs'])==32
    assert (wave['expected_keys'],wave['oracle_sample_keys'])==(1000339,46848)
    assert (wave['process_limit'],wave['threads_per_process'],wave['rss_cap'])==(2,2,2*2**30)
    assert (wave['year_output_cap'],wave['cache_encoded_and_decoded_cap'],wave['reserve_disk'])==(OUT_PER_ANNUAL,256*2**20,RESERVE)
    by_bucket={}
    for release_ref in info['releases']:
        rel=doc(release_ref['path'],release_ref)
        b=rel['bucket']
        assert b in BUCKET_KEYS and b not in by_bucket and rel['effects'] is False
        assert rel['production_result_opens'] is False and rel['original_source_opens'] is False
        scope=doc(rel['scope']['path'],rel['scope'])
        assert scope['bucket']==b and scope['full_structure_keys']==BUCKET_KEYS[b]
        assert scope['independent_samples']==23424 and set(scope['years'])=={str(x) for x in YEARS}
        assert scope['source_readset']==wave['oracle_metadata_by_bucket'][str(b)]
        annual=[j for j in wave['ordered_jobs'] if j['bucket']==b]
        assert {x['year'] for x in annual}==YEARS
        for j in annual:
            s=scope['years'][str(j['year'])]
            assert (s['full_keys'],s['full_key_sha256'],s['sample_keys'],s['sample_key_sha256'])==(
                j['expected_keys'],j['expected_key_sha256'],j['oracle_anchor_count'],j['oracle_anchor_sha256'])
            assert j['release_template']['prepared_manifest']==scope['base_input_manifest']
            assert j['release_template']['released_phases']==[PHASE] and j['release_template']['real_factor_execution_released'] is False
        by_bucket[b]=dict(scope=rel['scope'],release=release_ref,annual=annual,expected_path=str(Path(rel['scope']['path']).with_name('EXPECTED_READY.json')))
    assert set(by_bucket)=={1,2}
    return wave,by_bucket,release_pin


def validate_ready(ready_pin,contract):
    path=Path(ready_pin['path'])
    assert path.resolve()==path and str(path)==contract['expected_path'],path
    ready=doc(path,ready_pin)
    assert ready['status']=='EXPECTED_READY' and ready['bucket']==contract['annual'][0]['bucket']
    assert ready['scope']==contract['scope'] and ready['release_sha256']==contract['release']['sha256']
    assert ready['pending_overlay_years']==[] and ready['effects'] is False
    assert ready['production_result_opens']==ready['original_source_opens']==0
    assert ready['independent_samples']==23424 and set(ready['years'])=={str(x) for x in YEARS}
    for job in contract['annual']:
        y=ready['years'][str(job['year'])]
        assert (y['full_keys'],y['full_key_sha256'],y['sample_keys'],y['sample_keys_sha256'])==(
            job['expected_keys'],job['expected_key_sha256'],job['oracle_anchor_count'],job['oracle_anchor_sha256'])
        assert sum(y['states'].values())==y['sample_keys']
    rb=ready['readback']
    assert Path(rb['path'])==path.parent/'expected_v1/readback_receipt.json' and rb in ready['files']
    verified=doc(rb['path'],rb)
    assert verified['status']=='PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES'
    assert verified['keys']==ready['independent_samples'] and verified['scope']==ready['scope']
    assert verified['release_sha256']==ready['release_sha256']
    return dict(expected_ready=ready_pin,readback=rb,verified_annual_count=16,sample_keys=ready['independent_samples'])


def preflight(adapter,index,index_sha):
    assert index.resolve()==index and index.parent==CTL,index
    release=doc(index,index_sha)
    wave,oracle,_=scope_contracts()
    assert release['wave_plan']==pin(WAVE/'wave_plan.json') and release['wave_config']==wave['config']
    ready=release['bucket_independent_expected_ready']
    assert set(ready)=={'1','2'}
    completed={str(b):validate_ready(ready[str(b)],oracle[b]) for b in (1,2)}
    root,jobs=adapter.read_releases(index,index_sha)
    expected={(b,y) for b in (1,2) for y in YEARS}
    assert root==WAVE and {(j['bucket'],j['calendar_year']) for j in jobs}==expected and len(jobs)==32
    assert shutil.disk_usage(HERE).free>=RESERVE+2*OUT_PER_ANNUAL
    return jobs,completed,wave


def publish_annual(out,phase_archive,job,plan,collect,helper):
    label=job['year']
    receipt=phase_archive/'native'/f'exit_{label}.json'
    if not receipt.is_file():
        return None
    try:
        native=json.loads(receipt.read_bytes())
    except json.JSONDecodeError:
        return None
    assert native['year']==label and native['argv']==job['argv']
    cache=helper['collect'](job)
    result=helper['envelope'](cache)
    if native['exit']==0:
        result['early_history_readback']=collect.verify_early(helper,plan,result)
    ready_sha=doc(job['release'],job['release_sha256'])['independent_expectations_sha256']
    status='PRODUCED_AWAITING_INDEPENDENT_COMPARISON' if not native['exit'] else 'NATIVE_FAILURE_PREFIX_RETAINED'
    archive=out/f'job_{label}'
    archive.mkdir()
    product=save(archive/'production_result.json',dict(status=status,batches=[result],
                      independent_expectations_sha256=ready_sha,independent_numerical_acceptance=False,efficacy_started=False))
    manifest=save(archive/'delivery_manifest.json',dict(status=status,files=[
        product,pin(receipt),pin(phase_archive/'native'/f'native_{label}.log')],raw_copies=0))
    save(archive/'candidate_result_readset.json',dict(status='METADATA_INVENTORY_NOT_A_READ_AUTHORITY',
        independent_expected_ready_sha256=ready_sha,efficacy=False,years=[
            dict(bucket=job['bucket'],year=job['calendar_year'],job_id=label,production_result=product,manifest=manifest)]))
    frozen=save(archive/'RESULT_READY.json',dict(status=status,result=product,manifest=manifest))
    print(json.dumps(dict(job_id=label,native_exit=native['exit'],ready=frozen),ensure_ascii=False),flush=True)
    return dict(result=result,receipt=pin(receipt),envelope=frozen)


def execute(index,index_sha,label):
    assert re.fullmatch('[a-z0-9_]{3,36}',label)
    adapter,collect=components()
    jobs,ready,wave=preflight(adapter,index,index_sha)
    planned={j['job_id']:j for j in wave['ordered_jobs']}
    stage=WAVE/label
    assert not stage.exists(),stage
    out=HERE/'runs'/label
    out.parent.mkdir(exist_ok=True)
    out.mkdir()
    save(out/'preflight.json',dict(index=dict(path=str(index),sha256=index_sha),jobs=jobs,
        expected_ready=ready,prepared_body_opens_by_wrapper=0,efficacy=False))
    helper=collect.support(stage)
    command=[sys.executable,'-B','-u',str(A101/'wave_adapter.py'),'dispatch','--index',str(index),
             '--index-sha256',index_sha,'--archive',label]
    child=subprocess.Popen(command,cwd=A101)
    save(out/'outer_start.json',dict(pid=child.pid,argv=command,phase_archive=str(stage)))
    completed={}
    issues={}
    def collect_exited():
        for job in jobs:
            k=job['year']
            if k in completed or k in issues:
                continue
            try:
                result=publish_annual(out,stage,job,planned[k],collect,helper)
            except (AssertionError,KeyError,TypeError,ValueError,OSError) as problem:
                info=save(out/f'readback_issue_{k}.json',dict(job_id=k,error=type(problem).__name__,
                    traceback=traceback.format_exc(limit=12)))
                issues[k]=info
                print(json.dumps(dict(job_id=k,readback_issue=info),ensure_ascii=False),flush=True)
            else:
                if result is not None:
                    completed[k]=result
    while child.poll() is None:
        collect_exited()
        time.sleep(3)
    result=child.wait()
    collect_exited()
    native_path=stage/'native/scheduler_result.json'
    native=pin(native_path) if native_path.is_file() else None
    states=Counter()
    for item in completed.values():
        states.update(item['result']['states'])
    expected_count=sum(x['expected_keys'] for x in planned.values())
    actual_count=sum(x['result']['actual_keys'] for x in completed.values())
    ok=(result==0 and not issues and len(completed)==len(jobs) and actual_count==expected_count)
    save(out/'outer_exit.json',dict(actual_dispatch_pid=child.pid,native_exit=result,frozen_jobs=len(completed),
          scheduler_result=native,issues=issues,missing_jobs=sorted(set(planned)-completed.keys()-issues.keys())))
    package=save(out/'production_summary.json',dict(status='PRODUCED_AWAITING_INDEPENDENT_COMPARISON' if ok
        else 'FAILED_OR_PARTIAL_NATIVE_RUN_RETAINED',native_dispatch_exit=result,
        expected_keys=expected_count,actual_validated_keys=actual_count,states=dict(states),
        annual={k:v['envelope'] for k,v in sorted(completed.items())},issues=issues,
        production_numeric_independent_acceptance=False,effect_calls=0))
    save(out/'RESULT_READY.json',dict(result=package,outer_exit=pin(out/'outer_exit.json')))
    return 0 if ok else (result or 1)


def main():
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=('check','run'))
    p.add_argument('--index',type=Path,required=True)
    p.add_argument('--index-sha256',required=True)
    p.add_argument('--archive',default='a102_month61_first_wave')
    a=p.parse_args()
    if a.mode=='check':
        adapter,_=components()
        jobs,ready,_=preflight(adapter,a.index,a.index_sha256)
        print(json.dumps(dict(jobs=len(jobs),bucket_expected_ready=ready,actual_formula_calls=0),ensure_ascii=False))
    else:
        raise SystemExit(execute(a.index,a.index_sha256,a.archive))


if __name__=='__main__':
    main()
