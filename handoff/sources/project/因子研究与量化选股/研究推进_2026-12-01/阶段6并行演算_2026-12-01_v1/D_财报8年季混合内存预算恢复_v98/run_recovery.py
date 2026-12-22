"""Run the frozen D97 paths under only the explicitly authorized D98 RSS change."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

H=Path(__file__).resolve().parent
D97=H.parent/'D_财报8年季混合完整月池实际演算_v97'
OLD_MANIFEST='9d6cb538aa3be39b0bb71bf34babc2b65fb9bb605ff850bc204874e97f053e2e'
RSS_CAP=4<<30
STATUS='D98_MIXED8_SAME_SCOPE_RETRY_WITH_4GIB_RSS_RELEASED'


def require(condition,reason):
    if not condition:
        raise ValueError(reason)


def wrapper():
    path=D97/'delivery_manifest.json'
    raw=path.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==OLD_MANIFEST,'D98_ORIGINAL_D97_FREEZE')
    members=json.loads(raw)['members']
    p=members['run_mixed.py']
    body=Path(p['path']).read_bytes()
    require(Path(p['path'])==D97/'run_mixed.py' and len(body)==p['bytes'] and
            hashlib.sha256(body).hexdigest()==p['sha256'],'D98_ORIGINAL_D97_RUNNER')
    src=body.decode()
    original="rss_cap=c['rss_bytes']"
    require(src.count(original)==1,'D98_EXACT_RSS_OVERRIDE_SITE')
    src=src.replace(original,'rss_cap=RSS_CAP')
    for event in ('REAL_START','PREMATH_COMMITTED','BUCKET_COMMITTED','COMPLETE','FAILURE_RETAINED',
                  'NATIVE_PROVIDER_LOADED','FULL_MIXED8_READY_FOR_INDEPENDENT_COMPARISON'):
        src=src.replace('D97_'+event,'D98_'+event)
    m=ModuleType('_d98_bound_d97')
    m.__file__=__file__
    m.RSS_CAP=RSS_CAP
    exec(compile(src,p['path']+':D98_RESOURCE_ADAPTER','exec'),m.__dict__)
    m.STATUS=STATUS
    m.RELEASE_PATH=m.CTL/'D98财报8同范围4GiB内存预算恢复放行_v1.json'
    return m,members,len(body)+len(raw)


def authorize(path,sha):
    m,members,boot_bytes=wrapper()
    x=m.authorize(path,sha)
    r=x.meta
    prior=json.loads(m.bound(r['prior_release']))
    failure=json.loads(m.bound(r['prior_failure']))
    require(r['prior_failure']==members['failure_readback.json'],'D98_PRIOR_FAILURE_PIN')
    same=set(prior)-{'status','rss_cap','output_directory','requirements'}
    require(all(prior[k]==r[k] for k in same),'D98_UNCHANGED_SCOPE')
    require(r['resource_change_only'] and r['additional_full_prepared_pass_allowed']
         and r['no_append_remaining_only_claim'] and not r['original_source_reopens']
         and r['previous_rss_cap']==prior['rss_cap']==x.plan['prospective_caps']['rss_bytes']==2<<30
         and r['rss_cap']==RSS_CAP and r['additional_prepared_read_cap']==r['prepared_bytes']==350760923
         and r['prior_prepared_read_bytes']==failure['prepared_returned_bytes']==265132739
         and failure['runtime']['exit']==1 and failure['emitted_result_keys']==0
         and r['prospective_total_prepared_read_bytes']==615893662
         and r['prior_prepared_read_bytes']+r['additional_prepared_read_cap']==615893662,
         'D98_EXACT_RESOURCE_RELEASE')
    plan=dict(x.plan,prospective_caps=dict(x.plan['prospective_caps'],rss_bytes=RSS_CAP))
    require(set(k for k in plan['prospective_caps'] if plan['prospective_caps'][k]!=x.plan['prospective_caps'][k])
            =={'rss_bytes'},'D98_NON_RSS_PLAN_DRIFT')
    x.plan=plan
    x.audit.control_bytes+=boot_bytes
    x.audit.control_opens+=2
    require(x.audit.control_bytes<=m.CONTROL_CAP,'D98_CONTROL_CAP')
    return m,x,members


def artificial(path,sha):
    m,x,members=authorize(path,sha)
    f=members['check_artificial.py']
    fixture=ModuleType('_d98_d97_artificial')
    alias=ModuleType('run_mixed')
    vars(alias).update(H=H,authorize=lambda *_:x,bound=m.bound,need=m.need)
    old=sys.modules.get('run_mixed')
    sys.modules['run_mixed']=alias
    try:
        exec(compile(m.bound(f),f['path'],'exec'),fixture.__dict__)
    finally:
        if old is None:
            sys.modules.pop('run_mixed')
        else:
            sys.modules['run_mixed']=old
    fixture.sys=SimpleNamespace(argv=['artificial',str(path),sha],modules=sys.modules,addaudithook=sys.addaudithook)
    fixture.main()
    with (H/'artificial_scope.json').open('x') as out:
        json.dump(dict(status='D98_SAME_KERNEL_ARTIFICIAL_SCOPE_PASS',rss_cap=x.plan['prospective_caps']['rss_bytes'],
            prior_prepared_bytes=x.meta['prior_prepared_read_bytes'],new_prepared_cap=x.meta['additional_prepared_read_cap'],
            real_body_reads=0,shape=x.plan['expected_keys']),out)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    modes=p.add_mutually_exclusive_group(required=True)
    modes.add_argument('--artificial',action='store_true')
    modes.add_argument('--execute',action='store_true')
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--release-sha256',required=True)
    p.add_argument('--code-manifest-sha256')
    a=p.parse_args()
    if a.artificial:
        artificial(a.release,a.release_sha256)
    else:
        require(a.code_manifest_sha256,'D98_EXPLICIT_WRAPPER_SHA')
        m,x,_=authorize(a.release,a.release_sha256)
        m.run(x,m.preflight(x,a.code_manifest_sha256))


if __name__=='__main__':
    main()
