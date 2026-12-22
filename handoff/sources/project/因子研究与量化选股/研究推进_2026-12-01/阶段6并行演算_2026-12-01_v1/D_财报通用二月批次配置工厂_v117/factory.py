"""Configure isolated two-month runs using the frozen D111 implementation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType, SimpleNamespace

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
CTL=BASE.parents[1]/'中控'/'新中控接手_2026-12-01'
D111=BASE/'D_财报162前两月统一批次准备_v111'
D111_READY_SHA='bc4c48df5ceb419b58332b3cc6e7bfe031925c2b817b58e2512aac885ae5bec7'
C119=BASE/'C_财报188月逐年独立预期实际执行_v119'/'monthly_handoff_index.json'
C119_SHA='b409e7bb5700543847adb606fea0cf33c6e76cbab386da9cb642ab8fce6a8e1a'
C119_ACCEPTANCE=CTL/'C119财报剩余188月独立预期全批中控限定验收_v1.json'
C119_ACCEPTANCE_SHA='d2932eb47300a98da0daef78c1df2ee096a7894c0d271be95418fca061fef539'
FACTORY='D117_TWO_MONTH_FACTORY_FROZEN_D111_V1'
STATUS='ROOT_RELEASED_D117_EXACT_TWO_MONTH_CORRECTNESS_ONLY'


def need(ok,why):
    if not ok:
        raise ValueError(why)


def pin(path, expected=None):
    p=Path(path)
    need(p.resolve()==p,'D117_CANONICAL_PATH')
    raw=p.read_bytes()
    actual=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    if expected is not None:
        need(expected==actual or expected==actual['sha256'],'D117_PIN_CHANGED:'+p.name)
    return actual,raw


def read_pin(d):
    return json.loads(pin(d['path'],d)[1])


def write(path,obj):
    with path.open('x') as f:
        json.dump(obj,f,ensure_ascii=False,indent=2)
        f.write('\n')


def d111():
    ready,raw=pin(D111/'CODE_READY.json',D111_READY_SHA)
    p=read_pin(json.loads(raw)['manifest'])['members']['batch.py']
    m=ModuleType('_d117_frozen_d111')
    m.__file__=p['path']
    raw=pin(p['path'],p)[1]
    exec(compile(raw,p['path'],'exec'),vars(m))
    return m,ready,p


def load_handoff():
    receipt,raw=pin(C119_ACCEPTANCE,C119_ACCEPTANCE_SHA)
    status=json.loads(raw)
    need(status['status']=='ACCEPTED_ALL188_NEW_MONTH_INDEPENDENT_EXPECTATIONS_ONLY'
         and status['months']==188 and status['keys']==548208 and status['effects'] is False
         and status['not_fullpool_production'] is True,'D117_C119_ACCEPTANCE_SCOPE')
    handoff,raw=pin(C119,C119_SHA)
    need(status['monthly_handoff']==handoff,'D117_INDEX_NOT_ADOPTED')
    content=json.loads(raw)
    need(content['status']=='C119_INDEPENDENT_EXPECTATIONS_READY_FOR_CONTROLLER'
         and content['effects'] is False and content['new_months']==188
         and len(content['years'])==16,'D117_INDEX_SCOPE')
    return receipt,handoff,content


def independent_map(batch,runtime,plans,index):
    years={y['year']:y for y in index['years']}
    result={}
    loaded={}
    for month,p in plans.items():
        entry=index['months'].get(month)
        year=years.get(month[:4])
        need(entry is not None and year is not None and year['exit']==0,
             'D117_UNADOPTED_INDEPENDENT_MONTH:'+month)
        ready=year['ready']
        path=Path(ready['path'])
        need(path.is_relative_to(BASE) and path.name=='READY.json' and ready['bytes']<65536,
             'D117_READY_IS_NOT_EXACT_METADATA')
        if path not in loaded:
            loaded[path]=read_pin(ready)
        spec=loaded[path]
        need(spec['status']=='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY'
             and spec['effects'] is False and month in spec['months'],'D117_READY_MONTH_SCOPE')
        value=spec['months'][month]
        digest=batch.sample_digest(runtime,p)
        need(entry['keys']==value['keys']==2916 and value['source_count']==162 and value['native_count']==18
             and entry['decision_at']==value['decision_at']==p['decision_at']
             and entry['expected_key_sha256']==value['expected_key_sha256']==digest
             and entry['states']==value['states'] and sum(entry['states'].values())==2916
             and entry['output']==value['expected_rows'],'D117_READY_BINDING_SCOPE_'+month)
        result[month]=ready
    return result


def controls(periods):
    need(len(periods)==2 and list(periods)==sorted(set(periods)),'D117_EXPLICIT_ASCENDING_PAIR')
    receipt,handoff,index=load_handoff()
    # Validate new periods from the accepted C119 index before considering the
    # data provider. The four existing output months are not added to a batch.
    need(set(periods)<=set(index['months']) and not {'201001','201002','201003','202012'}.intersection(periods),
         'D117_TWO_NEW_ADOPTED_MONTHS')
    batch,d111_ready,entry=d111()
    old,rt,plans,inputs=batch.setup(tuple(periods))
    bplan=batch.plan_summary(old,rt,plans,inputs)
    ready=independent_map(batch,rt,plans,index)
    config=dict(version=FACTORY,periods=list(periods),factory_d111_code=d111_ready,frozen_d111_entry=entry,
         c119_handoff=handoff,c119_acceptance=receipt,independent_ready=ready,calculation_plan=bplan,
         effects=False)
    return batch,old,rt,plans,inputs,config


def factory_manifest():
    p=HERE/'delivery_manifest.json'
    m,raw=pin(p)
    spec=json.loads(raw)
    need(spec['status']=='D117_FACTORY_PUBLIC_FROZEN','D117_PUBLIC_FACTORY_UNFROZEN')
    for d in spec['members'].values():
        pin(d['path'],d)
    return m


def batch_name(periods):
    return 'b'+'_'.join(periods)+'_v1'


def configure(args):
    need(args.batch.is_absolute() and args.batch.resolve()==args.batch and
         args.batch.parent==HERE/'batches' and args.batch.name==batch_name(args.period),
         'D117_PUBLIC_DIRECT_CHILD_BATCH')
    m=factory_manifest()
    _,_,_,_,_,config=controls(args.period)
    args.batch.mkdir()
    write(args.batch/'plan.json',config)
    p=pin(args.batch/'plan.json')[0]
    code=dict(status='D117_BATCH_PUBLIC_ONLY_NOT_RELEASED',version=FACTORY,
         factory_manifest=m,plan=p,months=config['periods'],
         keys=config['calculation_plan']['month_keys'],effects=False)
    write(args.batch/'CODE_READY.json',code)
    return pin(args.batch/'CODE_READY.json')[0],config


def bound_batch(path):
    need(path.is_absolute() and path.resolve()==path and path.parent==HERE/'batches',
         'D117_BATCH_CANONICAL_PATH')
    ready,raw=pin(path/'CODE_READY.json')
    active=json.loads(raw)
    need(active['status']=='D117_BATCH_PUBLIC_ONLY_NOT_RELEASED' and active['version']==FACTORY
         and path.name==batch_name(active['months']),'D117_EXACT_BATCH_CODE_SCOPE')
    need(active['factory_manifest']==factory_manifest(),'D117_BATCH_FACTORY_DRIFT')
    plan=active['plan']
    need(Path(plan['path'])==path/'plan.json','D117_BATCH_PLAN_PATH')
    supplied=read_pin(plan)
    batch,old,rt,plans,inputs,expected=controls(active['months'])
    need(supplied==expected and active['keys']==expected['calculation_plan']['month_keys'],
         'D117_FROZEN_BATCH_PLAN_DRIFT')
    return SimpleNamespace(batch=batch,old=old,runtime=rt,plans=plans,inputs=inputs,
                          ready=ready,plan=plan,config=supplied)


def release_fields(v,out,prepared_passes=1,prior=None):
    return dict(status=STATUS,code_ready=v.ready,plan=v.plan,periods=v.config['periods'],
         keys=v.config['calculation_plan']['month_keys'],caps=v.old.CAPS,out=str(out),
         c119_handoff=v.config['c119_handoff'],c119_acceptance=v.config['c119_acceptance'],
         independent_ready=v.config['independent_ready'],prepared_passes=prepared_passes,prior=prior,effects=False)


def authorized(args,v):
    need(args.release is not None and args.release.parent==CTL and args.release_sha256
         and args.out is not None and args.out.parent==args.batch and args.out.resolve()==args.out
         and not args.out.exists(),'D117_CANONICAL_RELEASE_AND_NEW_OUTPUT')
    rp,raw=pin(args.release,args.release_sha256)
    r=json.loads(raw)
    verify_payload(v,args.out,r)
    return rp,r,v.plan


def verify_payload(v,out,r):
    need(r['prepared_passes'] in (0,1) and type(r['prepared_passes']) is int,'D117_READ_PASSES_SCOPE')
    need(r['prior'] is not None or r['prepared_passes']==1,'D117_FRESH_SCOPE_NEEDS_ONE_PASS')
    need(r==release_fields(v,out,r['prepared_passes'],r['prior']),'D117_BIND_EXACT_RELEASE')


def run_real(args,v):
    # Change only the release/canonical-directory boundary. The original
    # D111 real function still owns the provider, writer, commit and ledger.
    authority=authorized(args,v)
    clone=v.runtime.provider.d92.clone
    prior=clone(v.batch.collect_prior,HERE=args.batch)
    execute=clone(v.batch.real,HERE=args.batch,collect_prior=prior,
                  authorize=lambda *unused:authority)
    execute(args,v.old,v.runtime,v.plans,v.inputs)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('configure','verify','release-template','inspect','real'))
    p.add_argument('--batch',required=True,type=Path)
    p.add_argument('--period',action='append')
    p.add_argument('--out',type=Path)
    p.add_argument('--release',type=Path)
    p.add_argument('--release-sha256')
    args=p.parse_args()
    if args.mode=='configure':
        need(args.period is not None,'D117_CONFIGURE_EXPLICIT_PERIODS')
        d,config=configure(args)
        print(json.dumps(dict(code_ready=d,periods=config['periods'],keys=config['calculation_plan']['month_keys']),
                         ensure_ascii=False))
        return
    need(args.period is None,'D117_USE_FROZEN_PERIODS_AFTER_CONFIGURE')
    v=bound_batch(args.batch)
    if args.mode=='real':
        run_real(args,v)
        return
    if args.mode=='release-template':
        out=args.out or args.batch/'real_v1'
        need(out.parent==args.batch and out.resolve()==out and not out.exists(),'D117_FUTURE_DIRECT_CHILD_OUTPUT')
        print(json.dumps(dict(draft_only=True,controller_issued=False,
                              candidate=release_fields(v,out)),ensure_ascii=False,indent=2))
        return
    if args.mode=='inspect':
        need(args.out is not None and args.out.parent==args.batch and args.out.resolve()==args.out,
             'D117_EXACT_INSPECTION_OUTPUT')
        report=v.batch.inspect_run(v.old,v.runtime,v.plans,args.out,'REAL')
    else:
        report=dict(status='D117_PUBLIC_PREFLIGHT_ONLY',periods=list(v.plans),
              keys=v.config['calculation_plan']['month_keys'],code_ready=v.ready,ready=v.config['independent_ready'],
              free_bytes=shutil.disk_usage(args.batch).free,reserve=v.old.CAPS['disk_reserve_bytes'],
              output_cap=v.old.CAPS['output_bytes'],prepared_body_reads=0,answer_body_reads=0)
    print(json.dumps(report,ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
