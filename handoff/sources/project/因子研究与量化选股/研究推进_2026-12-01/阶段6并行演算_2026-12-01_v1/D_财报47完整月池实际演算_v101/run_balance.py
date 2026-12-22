"""Bind D96's 47 sources to the frozen D98 prepared/atomic bucket execution."""
import argparse
import ast
import hashlib
import json
from pathlib import Path
import sys
from types import ModuleType,SimpleNamespace

H=Path(__file__).resolve().parent
B=H.parent
D96=B/'D_财报47余额增长完整月池准备_v96'
D98=B/'D_财报8年季混合内存预算恢复_v98'
C102=B/'C_财报47余额增长事前独立预期_v102'
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
P=CTL/'D101财报47完整月池实际计算放行_v1.json'
D98_SHA='0fe5f32616d58fa100214a39364bf861244ccd06dca9b4ecad42abc9e31ade18'
D96_SHA='41e1d692fd451a879ae85aa2b212c6d6cde46c58bc0729b7c98cb5558f928ef1'


def require(value,reason):
    if not value:
        raise ValueError(reason)


def pin(p,raw):
    return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def bound(p):
    path=Path(p['path'])
    body=path.read_bytes()
    require(path==path.resolve() and pin(path,body)==p,'D101_EXACT_PIN:'+path.name)
    return body


def control_manifest(folder,sha):
    p=folder/'delivery_manifest.json'
    raw=p.read_bytes()
    desc=pin(p,raw)
    require(desc['sha256']==sha,'D101_MANIFEST_DRIFT')
    return desc,json.loads(raw),len(raw)


def adapt_executor():
    desc,receipt,n=control_manifest(D98,D98_SHA)
    p=receipt['own_members']['run_recovery.py']
    data=bound(p)
    d98=ModuleType('_d101_bound_d98')
    d98.__file__=__file__
    exec(compile(data,p['path'],'exec'),d98.__dict__)
    m,d97members,pre=d98.wrapper()
    m.B99=C102
    p=d97members['run_mixed.py']
    src=bound(p).decode()
    fn,=[x for x in ast.parse(src).body if isinstance(x,ast.FunctionDef) and x.name=='run']
    body=ast.get_source_segment(src,fn)
    edits={
        'stack=x.loader.adapt_stack(b,p)':'stack=b.stack(p)',
        "data=b.ns['load_pool'](p,reader,stack,'REAL',caps['rss_bytes'])":"data=b.load_pool(p,reader,stack,'REAL',caps['rss_bytes'])",
        "progress,budget,\n                calculation=partial(x.loader.calculate_mixed,d92=d92))":"progress,budget)",
        'D97_FULL_MIXED8_READY_FOR_INDEPENDENT_COMPARISON':'D101_FULL_BALANCE47_READY_FOR_INDEPENDENT_COMPARISON',
    }
    for before,after in edits.items():
        require(body.count(before)==1,'D101_EXACT_EXECUTOR_BINDING')
        body=body.replace(before,after)
    exec(compile(body.replace('D97_','D101_'),p['path']+':D101_SCOPE_ADAPTER','exec'),m.__dict__)
    return m,desc,pre+n+len(data)+p['bytes']


def authorize(path,sha):
    require(path==P and path.resolve()==path,'D101_EXACT_CONTROLLER_RELEASE_PATH')
    m,d98,pre=adapt_executor()
    audit=m.ReadAudit(C102/'EXPECTED_READY.json')
    sys.addaudithook(audit)
    release,r=m.file_obj(path)
    require(release['sha256']==sha and r['status']=='ROOT_RELEASED_FISCAL47_202012_CORRECTNESS_ONLY'
          and Path(r['output_directory'])==H,'D101_RELEASE_SCOPE')
    d96,raw,_=control_manifest(D96,D96_SHA)
    files=raw['members']
    require(d96==r['source_manifest'] and files['execution_plan.json']==r['execution_plan'],'D101_SOURCE_PLAN_PIN')
    plan=json.loads(bound(r['execution_plan']))
    p=files['balance.py']
    loader=ModuleType('_d101_d96_balance')
    loader.__file__=p['path']
    exec(compile(bound(p),p['path'],'exec'),loader.__dict__)
    b=loader.setup()
    require(all(plan[k]==v for k,v in b.plan.items() if k not in ('status','scope_limits'))
          and plan['status']==b.plan['status'] and plan['scope_limits'][1:]==b.plan['scope_limits'][1:]
          and plan['scope_limits'][0]=='D90/D91 prepared data remain unopened in this public run.',
          'D101_LOADER_PLAN_EQUAL')
    caps=r['caps']
    fixed=dict(plan['prospective_caps'],rss_bytes=4<<30,parallel_producers=1)
    require(caps=={k:v for k,v in fixed.items() if k!='wall_observe_seconds'},'D101_UNCHANGED_RESOURCE_SCOPE')
    require(r['sources']==len(plan['sources'])==47 and r['natives']==len(plan['targets'])==2590
          and r['keys']==plan['expected_keys']==121730 and r['period']==plan['period']
          and r['decision_at']==plan['decision_at'] and r['prepared_passes']==1
          and r['original_table_or_zip_reads']==0 and r['effects'] is False
          and r['independent_value_body_access'] is False,'D101_EXACT_CONTROL_COUNTS')
    plan=dict(plan,prospective_caps=dict(plan['prospective_caps'],rss_bytes=caps['rss_bytes']))
    keys=b.bucket.keys_for(plan,plan['targets'])
    require(len(keys)==121730 and len(b.bucket.layout(plan))==64 and
          b.bucket.key_digest(keys)==plan['expected_keys_sha256'],'D101_EXACT_TOTAL_KEYS')
    pins=[plan['reference_snapshot'],*(z for p in plan['prepared_reads']['parts'] for z in p['files'].values())]
    audit.prepared={Path(x['path']) for x in pins}
    require(len(pins)==len(audit.prepared)==r['prepared_objects']==709 and
          sum(z['bytes'] for z in pins)==r['prepared_bytes']==350760923,'D101_EXACT_INPUT_PINSET')
    rp=r['independent_ready']
    require(Path(rp['path'])==audit.ready and rp['bytes']<65536,'D101_INDEPENDENT_METADATA_ONLY')
    ready=json.loads(bound(rp))
    root=json.loads(bound(r['root_oracle_receipt']))
    impact=json.loads(bound(r['overlap_impact_receipt']))
    require(ready['status']=='INDEPENDENT_EXPECTATIONS_FROZEN_BEFORE_PRODUCER_OUTPUT'
          and ready['keys']==root['keys']==impact['scope_keys']==r['independent_key_count']==846
          and ready['source_count']==47 and ready['sample_natives']==18
          and ready['period']==plan['period'] and ready['decision_at']==plan['decision_at']
          and root['status']=='READY_FOR_PRODUCER_COMPARISON_NOT_ARITHMETIC_ACCEPTANCE'
          and impact['status']=='PASS_SPECIFIC_OVERLAP_DEFECT_NOT_PRESENT','D101_FIXED_EXPECTATIONS_ONLY')
    audit.control_bytes+=pre
    audit.control_opens+=4
    require(audit.control_bytes<=caps['control_bytes'],'D101_CONTROL_BUDGET')
    x=SimpleNamespace(b=b,plan=plan,release=release,pins=pins,audit=audit,
        meta=dict(r,independent_expectations_readiness=rp),frozen_native_wrapper=d98,
        artificial_pin=files['test_public.py'])
    return m,x


def artificial(x):
    name='balance'
    old=sys.modules.get(name)
    alias=ModuleType(name)
    alias.setup=lambda: x.b
    sys.modules[name]=alias
    try:
        p=x.artificial_pin
        m=ModuleType('_d101_d96_fixture')
        exec(compile(bound(p),p['path'],'exec'),m.__dict__)
    finally:
        if old is None:sys.modules.pop(name)
        else:sys.modules[name]=old
    m.main(H/'artificial_v1')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    mode=p.add_mutually_exclusive_group(required=True)
    mode.add_argument('--execute',action='store_true')
    mode.add_argument('--artificial',action='store_true')
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--release-sha256',required=True)
    p.add_argument('--code-manifest-sha256')
    a=p.parse_args()
    m,x=authorize(a.release,a.release_sha256)
    if a.artificial:
        artificial(x)
    else:
        require(a.code_manifest_sha256,'D101_FROZEN_NATIVE_ENTRY_SHA_REQUIRED')
        m.run(x,m.preflight(x,a.code_manifest_sha256))


if __name__=='__main__':
    main()
