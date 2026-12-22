"""Read committed codec outputs against pre-existing independent expectations."""
from datetime import datetime
from hashlib import sha256
import json
import math
import os
from pathlib import Path

from annual import HERE, STAGE, FULL, need, obj, pin


def check(req,out):
    from annual import module
    codec=module(req['code']['codec'],'_prepared_year_readback_codec')
    ready_path=out/'READY.json'
    ready=pin(ready_path)
    result=obj(ready)
    gold=obj(req['independent_expected'])
    need(gold['status']=='FROZEN_INDEPENDENT_PRICE_EXPECTED' and gold['mode']==req['mode'] and
         gold['year']==req['year'] and gold['bucket']==req['bucket'] and gold['component_count']==FULL
         and gold['seed_profile']=='C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1'
         and gold['before_production'] is True,'INDEPENDENT_EXPECTATION_IDENTITY')
    need(result['scope']==req['mode'] and result['effects'] is False and
         result['input_manifest_sha256']==req['input_manifest_sha256'],'COMMITTED_PRODUCER_SCOPE')
    need(result['expected']==sum(len(x) for x in result['targets'].values())*FULL
         and sum(result['observed'].values())==result['expected'],'ACTUAL_COMPONENT_DENOMINATOR')
    samples={}
    for x in gold['expected_rows']:
        k=tuple(x['key'])
        need(k not in samples,'DUPLICATE_INDEPENDENT_SAMPLE')
        samples[k]=x
    need(bool(samples),'NO_INDEPENDENT_NUMERIC_SAMPLE')
    checks=set()
    statuses={}
    seen={}
    config=obj(req['component_catalog'])
    axes={(x['source_id'],c) for x in config['sources'] for c in x['components']}
    bits={x:1<<i for i,x in enumerate(sorted(axes))}
    full=(1<<FULL)-1
    need(len(bits)==FULL,'EXACT_APPROVED_COMPONENT_REGISTRY')
    require_target={int(k):set(v) for k,v in result['targets'].items()}
    groups={}
    for f in result['files']:
        p=Path(f['path'])
        need(p.is_relative_to(out),'NONOWNED_CODEC_ARTIFACT')
        if p.name=='window.parquet':
            groups[int(p.parent.name)]=f
    commits=0
    total=0
    last_native=None
    window=None
    for f in result['files']:
        p=Path(f['path'])
        if p.name=='window.parquet':
            continue
        need(p.name=='COMMIT.json' and p.parent.name.startswith('block_'),'EXACT_OWNED_BLOCK_COMMIT')
        d=obj(f)
        native=int(p.parent.parent.name)
        need(groups[native]==d['window'] and d['input']==req['input_manifest_sha256'],'BLOCK_WINDOW_OR_SOURCE_IDENTITY')
        need(all(Path(q['path'])==p.parent/(k+'.parquet') for k,q in d['tables'].items()),'BLOCK_TABLE_OWNERSHIP')
        tables,window=codec.verify_payload(d,req['codec_cap'],locators=window if native==last_native else None)
        last_native=native
        count=0
        for row in codec.decode(tables,window):
            key=(row['period_id'],row['security_id'],row['source_id'],row['component_id'])
            idx=(native,key[0])
            slot=bits.get(key[2:],0)
            need(slot and not seen.get(idx,0)&slot and key[1]==f'SHARADAR:{native}' and key[0] in require_target[native] and
                 key[2:] in axes and row['actual_available_at'] is row['actual_published_at'] is None,
                 'CROSS_BUCKET_DATE_VERSION_OR_COMPONENT')
            latest=row['latest_input_available_at']
            if latest is not None:
                need(datetime.fromisoformat(latest)<=datetime.fromisoformat(row['signal_available_at']),'FUTURE_QUOTE_LEAF')
            seen[idx]=seen.get(idx,0)|slot
            z=row['status']
            statuses[z]=statuses.get(z,0)+1
            if key in samples:
                x=samples[key]
                value=row['raw']
                expected=x['expected']
                need(z==x['state'] and (value is None if expected is None else
                     isinstance(value,(float,int)) and math.isclose(value,expected,rel_tol=1e-12,abs_tol=1e-12)),
                     'INDEPENDENT_SAMPLE_DIFFERENCE')
                checks.add(key)
            count+=1
        need(count==d['keys'],'BLOCK_KEY_COUNT')
        commits+=1
        total+=count
        del tables
    need(checks==samples.keys() and total==result['expected'] and statuses==result['observed']
         and len(seen)==sum(map(len,require_target.values())) and all(x==full for x in seen.values()),
         'COMPLETE_BATCH_AND_ORACLE_COVERAGE')
    report=dict(schema_version=1,task_id=req['task_id'],task_identity=os.environ.get('PIPELINE_TASK_IDENTITY','0'*64),
        status='passed',complete=True,scope=dict(year=req['year'],bucket=req['bucket'],family=req['family'],
            mode=req['mode'],stage=STAGE,efficacy_authorized=False),
        observed=dict(counts=dict(structure=dict(mode='full',checked=total,expected=result['expected'],differences=0),
             numeric=dict(mode='prespecified_sample',checked=len(checks),expected=len(samples),differences=0),committed_blocks=commits),
             versions={'schema':codec.VERSION,'seed':gold['seed_profile']},pins=[ready,req['independent_expected']]),
        comparison=dict(mode='tolerance',passed=True),
        limitations=['历史前缀回放，不导入算法寄存器。','仅事前算术样本精确绑定，其余验证完整提交和逐值可逆。'],
        artifacts=[{k:ready[k] for k in ('path','sha256')}])
    receipt=os.environ.get('PIPELINE_RECEIPT')
    if receipt:
        p=Path(receipt)
        need(p.is_absolute() and p.resolve()==p and p.is_relative_to(HERE) and report['task_id']==os.environ['PIPELINE_TASK_ID'],
             'OWNED_CHECK_RECEIPT')
        with p.open('x') as f:
            json.dump(report,f,ensure_ascii=False,sort_keys=True);f.write('\n');f.flush();os.fsync(f.fileno())
    print(json.dumps(report,ensure_ascii=False,sort_keys=True),flush=True)
