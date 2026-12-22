"""No REAL data. Test exact D93 output partition and artificial D92 loader through its frozen kernels."""
from argparse import Namespace
from collections import Counter
import gzip
import json
from pathlib import Path
import os,sys
from types import ModuleType

from run_buckets import H,authorize,Budget,execute_buckets,key_digest,keys_for,layout,obj,pin,pinned,release_contract


def test(b):
    d92=b.d92
    base=H/'artificial_run_v1'
    base.mkdir()
    checks=[]
    subject=ModuleType('_d93_pinned_D92_fixture')
    fp=b.manifest['test_public.py']
    subject.__file__=fp['path']
    old=sys.modules.get('runner')
    sys.modules['runner']=d92
    try:
        exec(compile(pinned(fp),fp['path'],'exec'),subject.__dict__)
    finally:
        if old is None:sys.modules.pop('runner',None)
        else:sys.modules['runner']=old
    p=subject.synthetic(b.plan,base/'input')
    io=[]
    inputs=[p['reference_snapshot'],*p['prepared_reads']['parts'][0]['files'].values()]
    reader=d92.PreparedReader(inputs,lambda e:io.append(e),sum(q['bytes'] for q in inputs))
    stack=d92.stack(p)
    data=d92.load_pool(p,reader,stack,'ARTIFICIAL',b.caps['rss_bytes'])
    assert len(reader.seen)==5 and len(io)==10
    checks.append('REAL_PREPARED_READER_PATH_ARTIFICIAL_ONLY_SAME_BUFFER_ONCE')
    written=base/'success'
    written.mkdir()
    events=[]
    commits,counts,digest=execute_buckets(written,p,data,stack,d92,'ARTIFICIAL',events.append,
                                            Budget(written,b.caps,d92))
    assert len(commits)==3 and sum(counts.values())==84 and digest==key_digest(keys_for(p,p['targets']))
    assert len({obj(q)['input_context']['provider_identity'] for q in commits})==1
    assert sum(e['event']=='BUCKET_COMMITTED' for e in events)==3
    checks.append('THREE_ATOMIC_BUCKETS_SAME_PROVIDER_IDENTITY_84_EXACT_KEYS')
    values=[]
    for c in commits:
        doc=obj(c)
        with gzip.open(doc['payload']['path'],'rb') as fp:
            content=[json.loads(line) for line in fp]
        assert len(content)==28 and pin(Path(doc['payload']['path']))==doc['payload']
        values.extend(content)
    pick={(r['source_id'].split(':')[-1],r['security_id']):r for r in values}
    assert pick['GPlag','SHARADAR:101']['raw_exact']=='2'
    assert pick['AssetGrowth','SHARADAR:101']['raw_exact']=='1/5'
    assert sum(r['state']=='HELD' for r in values if r['security_id']=='SHARADAR:303')==28
    checks.append('D60_D51_PATH_GPLAG_ASSETGROWTH_LITERAL_AND_MISSING_CATALOG')
    fail=base/'failure'
    fail.mkdir()
    stopped=[]
    fixed=list(layout(p))
    second=fixed[1]
    def fault(batch,k,provider,origin,emit):
        def wrong(n,rows):
            if int(n.split(':')[1])%64==second:
                raise ValueError('ARTIFICIAL_FAILURE_AFTER_FIRST_BUCKET')
            emit(n,rows)
        return d92.calculate_pool(batch,k,provider,origin,wrong)
    try:
        execute_buckets(fail,p,data,stack,d92,'ARTIFICIAL',stopped.append,Budget(fail,b.caps,d92),calculation=fault)
    except ValueError as err:
        assert str(err)=='ARTIFICIAL_FAILURE_AFTER_FIRST_BUCKET'
    else:
        raise AssertionError('expected bucket failure')
    assert len(list(fail.glob('*.commit.json')))==1 and len(list(fail.glob('*.failed.json')))==1
    assert len(list(fail.glob('*.pending')))==1 and not any(
         e['event']=='BUCKET_STARTED' and e['bucket']==fixed[2] for e in stopped)
    assert len(reader.seen)==5 and len(io)==10
    checks.append('FAILED_BUCKET_RETAINS_STAGED_FILE_AND_FIRST_COMMIT_WITHOUT_REREAD')
    try:
        authorize(b,Namespace(release=None,release_sha256=None))
    except ValueError as err:
        assert str(err)=='D93_NO_PREPARED_READ_BEFORE_EXTERNAL_RELEASE'
    else:
        raise AssertionError('No receipt was allowed')
    checks.append('REAL_STAGE_FAILS_BEFORE_PREPARED_OPEN_WITHOUT_RELEASE')
    d92.write_json(H/'artificial_result.json',dict(status='D93_PUBLIC_ARTIFICIAL_ONLY_PASS',pid=os.getpid(),
        checks=checks,successful_output_keys=84,opened_artificial_files=5,inputs_real=0,formula_real=0,label_effect=0))
    groups=[dict(bucket=i,native_count=len(ns),keys=len(ns)*28,key_sha256=key_digest(keys_for(b.plan,ns)),
                 native_ids=ns) for i,ns in b.parts.items()]
    d92.write_json(H/'bucket_plan.json',dict(status='D93_COMPLETE_FIXED_KEYS_NOT_EXECUTION',period=b.plan['period'],
       signal=b.plan['decision_at'],bucket_groups=groups,expected_keys=72520,expected_global_key_sha256=
       key_digest(keys_for(b.plan,b.plan['targets'])),prepared_inputs=709,prepared_bytes=350760923))
    r=release_contract(b)
    r.update(D93_manifest={'path':str(H/'delivery_manifest.json'),'bytes':'<actual stat>','sha256':'<actual SHA256>'},
             independent_expectations_readiness={'path':'<absolute B96 frozen *READY.json metadata file>',
                  'bytes':'<actual stat>','sha256':'<actual SHA256>'})
    with (H/'release_schema.json').open('x') as out:
        json.dump(r,out,ensure_ascii=False,indent=2);out.write('\n')
    print('D93_PUBLIC_PASS',os.getpid(),len(checks),sum(counts.values()),len(commits),flush=True)
