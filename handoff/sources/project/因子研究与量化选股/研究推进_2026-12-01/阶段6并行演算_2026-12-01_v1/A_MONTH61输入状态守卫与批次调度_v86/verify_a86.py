"""Public/metadata guard checks and a real PTY exercise with fake payloads only."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from dispatch_bucket08 import A85, A85_SHA, check_release, dispatch
from thinrunner import HERE, Inputs, frozen_context, prepared_metadata, require_d74_usable_metadata


def read(p,expected=None):
    b=p.read_bytes()
    if expected is not None:
        assert sha256(b).hexdigest()==expected
    return json.loads(b)


def reject(fn,needle):
    try:
        fn()
    except ValueError as e:
        assert needle in str(e),(needle,str(e))
    else:
        raise AssertionError(needle)


def guard_test(legacy):
    rx=Inputs()
    _,_,p,_,_,rich=frozen_context(rx)
    handoff=HERE.parent/'D_桶00全价量缓存实际准备_v75'/'consumer_handoff.json'
    h=read(handoff,'588c5336bb2d93ff3d0f03eed5f2ada3d770494181b061645632239d9f023354')
    binding=h['cache_manifest']
    a84=HERE.parent/'A_MONTH61预检与全价量缓存接入_v84'
    scope=read(a84/'bucket00_2010_plan.json')['exact_scope']
    allow=set()
    complete,index,_,storage=prepared_metadata(rx,binding,scope,p.SCHEMA,rich,allow)
    assert storage.equals(rich,check_metadata=True) and allow
    manifest=rx.json(Path(binding['path']),binding)
    flagged='D74_BUCKET_PREPARED_WITH_INPUT_ISSUES'
    changes=[
        (dict(manifest,status=flagged),complete,index,'D74_INPUT_STATUS_REQUIRES'),
        (manifest,dict(complete,status=flagged),index,'D74_INPUT_STATUS_REQUIRES'),
        (manifest,complete,dict(index,blocking_input_issues=True),'D74_BLOCKING_INPUT_ISSUES_REQUIRE'),
        (manifest,complete,dict(index,base_clock_inconsistency_rows=1),'base_clock_inconsistency_rows=1'),
        (manifest,complete,dict(index,duplicate_native_date_rows=1),'duplicate_native_date_rows=1'),
        (manifest,complete,dict(index,base_clock_inconsistency_rows=False),'base_clock_inconsistency_rows=False'),
    ]
    for m,c,i,answer in changes:
        reject(lambda:require_d74_usable_metadata(m,c,i),answer)
    unknown=dict(index,unknown_assumed_clocks=3,field_missing_count=4)
    require_d74_usable_metadata(manifest,complete,unknown)
    assert unknown['unknown_assumed_clocks']==3 and unknown['field_missing_count']==4

    item=legacy['serialized_year_plans'][0]
    scope=read(Path(item['release_fields']['batch_plan']['path']))['exact_scope']
    allow08=set()
    _,_,_,legacy_schema=prepared_metadata(rx,legacy['shared_prepared_input'],scope,p.SCHEMA,rich,allow08)
    assert allow08 and legacy_schema.equals(rich,check_metadata=True)
    return dict(actual_D75_metadata_selected_parts=len(allow),unchanged_bucket08_selected_parts=len(allow08),
                blocked_variants=len(changes),kept_unknown_assumed_clocks=3)


def scheduler_test(plan):
    sample=plan['serialized_year_plans'][0]
    example=deepcopy(sample['release_fields'])
    example['independent_expectations_sha256']='1'*64
    check_release(sample,example)
    reject(lambda:check_release(sample,dict(example,expected_keys=2)),'expected_keys')
    reject(lambda:check_release(sample,dict(example,independent_expectations_sha256='z'*64)),
           'missing independent expectation SHA')
    jobs=[dict(year=year,argv=[sys.executable,'-c',
          'import os,time,sys; print("SYNTHETIC",os.isatty(1)); time.sleep(0.15); sys.exit(int(sys.argv[1]))',
          str(3 if year==2013 else 0)],cwd=str(HERE),env={})
          for year in (2011,2012,2013,2014,2016)]
    result=dispatch(jobs,HERE/'synthetic_ptys_v1')
    assert len(result['results'])==5 and result['max_concurrent_children']==2
    assert [x['exit'] for x in result['results']]==[0,0,3,0,0]
    assert len({x['pid'] for x in result['results']})==5 and result['automatic_retries']==0
    assert all('SYNTHETIC True' in Path(x['log']).read_text() for x in result['results'])
    return result


if __name__=='__main__':
    plan=read(A85,A85_SHA)
    result=dict(status='A86_D74_METADATA_AND_TWO_PTY_SCHEDULER_PASS',pid=os.getpid(),
                guard=guard_test(plan),scheduler=scheduler_test(plan),
                real_caches_opened=0,real_calls_started=0,actual_controller_releases_generated=0,effects_started=False)
    target=HERE/'verification.json'
    with target.open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps({k:v for k,v in result.items() if k!='scheduler'}),flush=True)
