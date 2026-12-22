"""Bind the frozen native bucket run to the released D99 75-source scope."""
import argparse
import json
from pathlib import Path
import sys
from types import CodeType,ModuleType,SimpleNamespace

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D101=B/'D_财报47完整月池实际演算_v101'
D99=B/'D_财报75严格四季流量完整月池准备_v99'
C104=B/'C_财报75严格四季流量事前独立预期_v104'
PATH=CTL/'D103财报75完整月池实际计算放行_v1.json'
D101_SHA='48987ccb0e51b8727b4939da22990f5cf140bdf8f631a948f7819e3e3bd59da7'
D99_SHA='aa95c3630820a8232e4481a00e4d0e5505c1e30d2586af833ac549d9e5bb3bcb'


def require(x,msg):
    if not x:
        raise ValueError(msg)


def metadata(path,sha):
    import hashlib
    raw=path.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==sha,'D103_FROZEN_VERSION:'+path.name)
    return json.loads(raw),len(raw)


def relabel(code):
    table={'D101_REAL_START':'D103_REAL_START','D101_NATIVE_PROVIDER_LOADED':'D103_NATIVE_PROVIDER_LOADED',
           'D101_PREMATH_COMMITTED':'D103_PREMATH_COMMITTED','D101_BUCKET_COMMITTED':'D103_BUCKET_COMMITTED',
           'D101_FULL_BALANCE47_READY_FOR_INDEPENDENT_COMPARISON':'D103_FULL_FLOW75_READY_FOR_INDEPENDENT_COMPARISON',
           'D101_COMPLETE':'D103_COMPLETE','D101_FAILURE_RETAINED':'D103_FAILURE_RETAINED'}
    return code.replace(co_consts=tuple(relabel(x) if isinstance(x,CodeType)
             else table.get(x,x) if isinstance(x,str) else x for x in code.co_consts))


def executor():
    mf=D101/'delivery_manifest.json'
    old,n=metadata(mf,D101_SHA)
    pin=old['own_members']['run_balance.py']
    p=Path(pin['path'])
    require(p==D101/'run_balance.py','D103_FIXED_D101_WRAPPER')
    import hashlib
    raw=p.read_bytes()
    require(len(raw)==pin['bytes'] and hashlib.sha256(raw).hexdigest()==pin['sha256'],'D103_D101_RUNNER_BYTES')
    d101=ModuleType('_d103_d101')
    d101.__file__=__file__
    exec(compile(raw,pin['path'],'exec'),d101.__dict__)
    native,base,pre=d101.adapt_executor()
    native.B99=C104
    native.run.__code__=relabel(native.run.__code__)
    return native,pre+n+len(raw)


def authorize(path,sha):
    require(path==PATH and path.resolve()==path,'D103_EXACT_RELEASE_PATH')
    m,boot=executor()
    audit=m.ReadAudit(C104/'EXPECTED_READY.json')
    sys.addaudithook(audit)
    rel,r=m.file_obj(path)
    require(rel['sha256']==sha and r['status']=='ROOT_RELEASED_FISCAL75_202012_CORRECTNESS_ONLY'
            and Path(r['output_directory'])==H,'D103_CONTROLLER_SCOPE')
    ds=r['source_manifest']
    require(Path(ds['path'])==D99/'delivery_manifest.json' and ds['sha256']==D99_SHA,'D103_EXACT_D99_PIN')
    members=json.loads(m.bound(ds))['members']
    require(r['execution_plan']==members['execution_plan.json'],'D103_EXACT_D99_PLAN')
    plan=json.loads(m.bound(r['execution_plan']))
    pin=members['flow.py']
    provider=ModuleType('_d103_d99_flow')
    provider.__file__=pin['path']
    exec(compile(m.bound(pin),pin['path'],'exec'),provider.__dict__)
    b=provider.setup()
    desc='public and artificial only'
    require(all(v==plan[k] for k,v in b.plan.items() if k not in ('status','scope_limits'))
            and plan['status']=='D99_COMPLETE_PUBLIC_PLAN_REAL_RUN_PENDING_RELEASE'
            and plan['scope_limits']==[desc,*b.plan['scope_limits'][1:]],'D103_PROVIDER_PLAN_SCOPE')
    caps=dict(plan['prospective_caps'],rss_bytes=4<<30,parallel_producers=1)
    require(r['caps']=={k:v for k,v in caps.items() if k!='wall_observe_seconds'},'D103_EXACT_RESOURCES')
    require(r['sources']==len(plan['sources'])==75 and r['natives']==len(plan['targets'])==2590
            and r['keys']==plan['expected_keys']==194250 and len(plan['numeric_fields'])==25
            and r['period']==plan['period'] and r['decision_at']==plan['decision_at']
            and r['prepared_passes']==1 and r['original_table_or_zip_reads']==0 and r['effects'] is False
            and r['independent_value_body_access'] is False,'D103_EXACT_NATIVE_COUNTS')
    plan=dict(plan,prospective_caps=dict(plan['prospective_caps'],rss_bytes=r['caps']['rss_bytes']))
    keys=b.bucket.keys_for(plan,plan['targets'])
    require(len(keys)==194250 and len(b.bucket.layout(plan))==64 and
          b.bucket.key_digest(keys)==plan['expected_keys_sha256'],'D103_EXACT_KEYS')
    pins=[plan['reference_snapshot'],*(z for p in plan['prepared_reads']['parts'] for z in p['files'].values())]
    audit.prepared={Path(p['path']) for p in pins}
    require(len(pins)==len(audit.prepared)==r['prepared_objects']==709
            and sum(p['bytes'] for p in pins)==r['prepared_bytes']==350760923,'D103_ONCE_ONLY_PREPARED_INPUT')
    readiness=r['independent_ready']
    require(Path(readiness['path'])==audit.ready and readiness['bytes']<65536,'D103_SCOPE_READY_METADATA')
    o=json.loads(m.bound(readiness))
    root=json.loads(m.bound(r['root_oracle_receipt']))
    require(o['status']=='C104_INDEPENDENT_FIXED_SAMPLE_EXPECTATIONS_READY'
            and o['keys']==r['independent_key_count']==1350 and o['source_count']==75
            and o['sample_native_count']==18 and o['period']==plan['period'] and o['decision_at']==plan['decision_at']
            and root.get('keys')==1350 and not root['effects'],'D103_PREDECLARED_INDEPENDENT_SET')
    audit.control_bytes+=boot
    audit.control_opens+=6
    require(audit.control_bytes<=r['caps']['control_bytes'],'D103_PROJECT_CONTROL_CAP')
    x=SimpleNamespace(b=b,plan=plan,release=rel,pins=pins,audit=audit,
         meta=dict(r,independent_expectations_readiness=readiness),artificial_pin=members['test_public.py'],
         provider=provider)
    return m,x


def artificial(m,x):
    prior=sys.modules.get('flow')
    module=ModuleType('flow')
    vars(module).update(H=H,setup=lambda:x.b,bound=x.provider.bound)
    sys.modules['flow']=module
    try:
        a=ModuleType('_d103_bound_d99_fixture')
        exec(compile(m.bound(x.artificial_pin),x.artificial_pin['path'],'exec'),a.__dict__)
    finally:
        if prior is None:sys.modules.pop('flow')
        else:sys.modules['flow']=prior
    a.main(H/'artificial_v1')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    mode=p.add_mutually_exclusive_group(required=True)
    mode.add_argument('--artificial',action='store_true')
    mode.add_argument('--execute',action='store_true')
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--release-sha256',required=True)
    p.add_argument('--code-manifest-sha256')
    args=p.parse_args()
    m,x=authorize(args.release,args.release_sha256)
    if args.artificial:
        artificial(m,x)
    else:
        require(args.code_manifest_sha256,'D103_FROZEN_CODE_SHA_REQUIRED')
        m.run(x,m.preflight(x,args.code_manifest_sha256))


if __name__=='__main__':
    main()
