"""Verify the frozen D60 artificial chain and additional independent boundary cases."""
from copy import deepcopy
from datetime import date, datetime
from hashlib import sha256
import ast
import json
import os
from pathlib import Path
import resource
import sys
from time import monotonic
import traceback
from types import ModuleType
from zoneinfo import ZoneInfo

import pyarrow as pa

H=Path(__file__).resolve().parent
N=H.parent
D=N/'D_财报原生版本证据修复_v60'
BEFORE=N/'B_D58财报供给独立验收_v59'
R59=N/'D_财报162四锚点计算接入_v59'
R58=N/'D_财报162真实供给候选_v58'
D60_SHA='9d2ff29b653065de1d8c09c3df61c13d3ae9b62b55dabe78a908ea7c60e2aa66'
ROOT=N.parents[2]
CAP=32<<20
READ=0
CHECKS=[]
DETAIL=[]
R=None
original_hook=None


def ck(name,ok):
    if not ok:
        raise AssertionError(name)
    CHECKS.append(name)


def sha(b):
    return sha256(b).hexdigest()


def snd(path,pin):
    global READ
    byte_count=path.stat().st_size
    ck('control bound before open:'+path.name,READ+byte_count<=CAP)
    data=path.read_bytes()
    actual=sha(data)
    if isinstance(pin,dict):
        ck('frozen input pin:'+path.name,(len(data),actual)==(pin['bytes'],pin['sha256']))
    else:
        ck('frozen input hash:'+path.name,actual==pin)
    READ+=len(data)
    return data


def load(name,raw,path,file=None):
    m=ModuleType(name)
    m.__file__=str(path if file is None else file)
    sys.modules[name]=m
    exec(compile(raw,str(path),'exec'),vars(m))
    return m


def cap_guard(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(ROOT):
        return
    if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC):
        if not p.is_relative_to(H):
            raise ValueError('B61_WRITE_OUTSIDE_EXCLUSIVE_ROOT')
    else:
        if p.is_relative_to(D) and p not in {D/'delivery_manifest.json',D/'native_supply.py',D/'runner.py',D/'bridge.py',D/'replay_public.py'}:
            raise ValueError('D60_PRODUCER_RESULT_OR_DATA_READ:'+str(p))
        if p.is_relative_to(N) and p.suffix.lower() in {'.parquet','.arrow','.xlsx','.npz'}:
            raise ValueError('B61_REAL_NUMERICAL_BODY_READ:'+str(p))


def reject(label,fn,text):
    try:
        fn()
    except ValueError as e:
        ck(label,text in str(e))
    else:
        raise AssertionError('expected rejection: '+label)


def independent(n,fixture,d51,bridge):
    f,q,c,e,s=fixture.fixture()
    k=('SHARADAR:101','ARY',date(2019,12,31))
    unit=dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis=n.DECIMAL_BASIS)
    bind=lambda facts=f, quality=q, clocks=c, ev=e:n.bind_tables(facts,quality,clocks,ev,s,origin='ARTIFICIAL')
    def get(rows,day,field='assets',notices=()):
        at=datetime.fromisoformat(day) if 'T' in day else fixture.dt(day)
        return n.visible_field(rows,field,unit,at,d51.select_with_clearance,notices)
    def change(t,key,value):
        rows=t.to_pylist()
        i=next(i for i,r in enumerate(rows) if r[n.ORD]==2)
        rows[i][key]=value
        return pa.Table.from_pylist(rows,schema=t.schema)
    def mutated(field=None,d=None):
        ea=deepcopy(e)
        row=next(x for x in ea if x[n.ORD]==2)
        if field:
            row[field]=d
        return ea,row
    ea,row=mutated()
    row['candidate_native_states'][0]['snapshot_currency']=None
    eb,_=mutated('source_key_context_equal',False)
    attacks=[
        ('native_key_state_OTHER',change(f,'native_key_state','OTHER'),e,'HELD_NATIVE_REPORT_ENTITY_SCOPE'),
        ('snapshot_currency_unknown',f,ea,'HELD_SNAPSHOT_CURRENCY_UNBOUND'),
        ('source_key_conflict',f,eb,'HELD_FACT_AND_KEY_LEXEME_CONFLICT'),
    ]
    for name,ff,ee,why in attacks:
        ix,_=bind(ff,ev=ee)
        pre=get(ix[k],'2020-11-06T20:59:59+00:00')
        at=get(ix[k],'2020-11-06T21:00:00+00:00')
        future=get(ix[k],'2021-01-07T21:00:00+00:00')
        ck('valid older only strictly before model clock:'+name,
           pre['version_ordinals']==[1] and pre['state']=='VALID' and pre['value'] is not None)
        ck('latest bound uncertainty blocks old at exact model clock:'+name,
           at['state']=='HELD_UNKNOWN' and at['reason']==why and at['version_ordinals']==[2] and at['value'] is None)
        ver,=at['version_evidence']
        ck('uncertain version physical evidence and exact model clock:'+name,
           ver['ordinal']==2 and ver['locator']=='D57:2:assets' and
           datetime.fromisoformat(ver['model_clock'])==fixture.dt('2020-11-06')
           and datetime.fromisoformat(at['selection_clock'])==fixture.dt('2020-11-06')
           and not ver['entity_boundary']['historical_currency_claim'] and not ver['entity_boundary']['historical_entity_claim'])
        ck('a genuinely later healthy filing supersedes prior hold:'+name,
           future['state']=='VALID' and future['version_ordinals']==[3])
        reports,_=bridge.grouped_index(n,(ff,q,c),ee,s,'ARTIFICIAL')
        cx=bridge.context_class(n,d51)(k[0],fixture.dt('2020-11-06'),reports[k[0]],s,{'assets':unit},'ARTIFICIAL',(),())
        result=cx._cell(k[1],k[2].isoformat(),'assets')
        ck('exact D60 bridge uses held newest no fallback:'+name,
           result['state']=='HELD_UNKNOWN' and [x['ordinal'] for x in result['source_rows']]==[2]
           and result['version_evidence'][0]['locator']=='D57:2:assets')
        DETAIL.append(dict(name=name,pre=pre['version_ordinals'],at=at['version_ordinals'],reason=at['reason'],
                           binding_clock=ver['model_clock'],locator=ver['locator']))

    for badtype,replacements in [(pa.bool_(),[False]*len(f)),(pa.float64(),[float(o) for o in f[n.ORD].to_pylist()]),
                                 (pa.int32(),f[n.ORD].to_pylist())]:
        t=f.set_column(f.schema.get_field_index(n.ORD),n.ORD,pa.array(replacements,type=badtype))
        reject('reject non-int64 ordinal '+str(badtype),lambda:bind(t),'FACT_QUALITY_CLOCK_ORDINAL_REQUIRES_INT64')
    for val in (None,-1):
        ee,row=mutated(n.ORD,val)
        reject('reject invalid int64 ordinal '+str(val),lambda:bind(change(f,n.ORD,val),change(q,n.ORD,val),change(c,n.ORD,val),ee),
               'INVALID_FACT_QUALITY_CLOCK_ORDINAL')
    for val in (True,2.0,None,-1):
        ee,row=mutated(n.ORD,val)
        reject('reject malformed evidence ordinal '+repr(val),lambda:bind(ev=ee),'INVALID_CANDIDATE_EVIDENCE_ORDINAL')
    ec,row=mutated()
    row['candidate_native_states'].append(deepcopy(row['candidate_native_states'][0]))
    reject('same evidence duplicate native claim explicitly rejected',lambda:bind(ev=ec),'DUPLICATE_NESTED_NATIVE_TARGET')
    indx,_=bind()
    valid=get(indx[k],'2020-11-08')
    ck('same-ticker cross-native never enters target index',
       all(v['ordinal']!=4 for v in indx[k]) and valid['version_ordinals']==[2])
    ck('normal field provenance explicit with known conditional currency and no actual publication',
       valid['origin']=='ARTIFICIAL' and valid['currency']=='USD' and
       valid['entity_boundary']['currency_basis']==n.DECIMAL_BASIS and
       valid['entity_boundary']['historical_entity_claim'] is False and
       valid['actual_published_at'] is valid['actual_available_at'] is None)
    mixed=[dict(indx[k][0],origin='REAL'),*indx[k][1:]]
    reject('reject artificial mixed marker at the low-level selector',lambda:get(mixed,'2020-11-08'),'MIXED_FIELD_INPUT_ORIGIN')
    mr,_=mutated('origin','REAL')
    reject('reject inconsistent candidate-enclosure origin',lambda:bind(ev=mr),'MIXED_CANDIDATE_INPUT_ORIGIN')
    ee,badrow=mutated('source_key_context_equal',False)
    badrow['source_key_locator']={'k1':'ARY','k3':'2018-12-31'}
    idx,_=bind(ev=ee)
    plausible=('SHARADAR:101','ARY',date(2018,12,31))
    ck('unknown scope confined exactly to two plausible report keys',
       {key for key,rows in idx.items() if any(row['ordinal']==2 for row in rows)}=={k,plausible}
       and get(idx[plausible],'2020-11-08')['state']=='HELD_UNKNOWN'
       and get(idx[('SHARADAR:101','ARQ',date(2021,3,27))],'2021-04-27')['version_ordinals']==[5])
    broken=dict(report_field_key=k+('assets',),locator='ARTIFICIAL:B61:NOTICE',
                available_at=fixture.dt('2020-11-12').isoformat(),resolution_locator='D57:999:assets')
    res=get(indx[k],'2021-01-07',notices=(broken,))
    ck('missing located correction cannot clear active D51 notice',
       res['state']=='REJECTED_NONRELIANCE' and res['notice_locators']==[broken['locator']])
    ck('notice field scope remains local',get(indx[k],'2021-01-07',field='cor',notices=(broken,))['state']=='VALID')


def main():
    global R,original_hook
    t=monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    sys.addaudithook(cap_guard)
    try:
        members={str((D/x['path']).resolve()):x for x in json.loads(snd(D/'delivery_manifest.json',D60_SHA))['files']}
        bb,rr,pp=[D/p for p in ('bridge.py','runner.py','replay_public.py')]
        bridge=load('bridge',snd(bb,members[str(bb)]),bb)
        runner_raw=snd(rr,members[str(rr)])
        R=load('runner',runner_raw,rr)
        # Only the output destination and its paths in the audit are adapted.
        # Production runner files or executable formula code are never patched.
        original_hook=R.permit_hook
        def permit(event,args):
            if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
                p=Path(os.fsdecode(args[0])).resolve()
                if p.is_relative_to(H):
                    return
            return original_hook(event,args)
        R.permit_hook=permit
        R.ALLOWED.update((D/'delivery_manifest.json',D/'native_supply.py',R58/'test_native_shape.py',
                          R59/'delivery_manifest.json',R59/'public_test.py'))
        raw=snd(pp,members[str(pp)])
        replay=load('_independent_frozen_replay',raw,pp,H/'replay_public.py')
        bootstrap=R.bootstrap
        active=bootstrap(members)
        n,d51,contract,contract_sha=active
        sys.modules['native_supply']=n
        ck('runtime actual new native/bridge/runner paths',Path(n.__file__)==D/'native_supply.py' and
           Path(bridge.__file__)==bb and Path(R.__file__)==rr and R.bridge is bridge)
        ck('released runner binds adopted native and receipt before body reads',
           runner_raw.index(b'native,d51,contract,contract_sha=bootstrap(m60)')<
           runner_raw.index(b'receipt_gate(json.loads(receipt)')<
           runner_raw.index(b'packets={Path(pin'))
        reject('old D59 or mismatched release cannot enter actual receipt gate',
               lambda:R.receipt_gate({'status':'D59_FISCAL162_REAL_PILOT_RELEASED'},D60_SHA,contract_sha),
               'D60_REAL_SCOPE_REQUIRES_EXACT_CONTROLLER_ADOPTION')
        R.bootstrap=lambda *args: active
        replay.main()
        outcome=json.loads((H/'replay_result.json').read_text())
        ck('original18 and original810 complete numerical artificial chain passed with new dispatch',
           outcome['selection_count']==18 and outcome['full_key_count']==810 and outcome['full_check_count']==28
           and outcome['real_formula_calls']==0)
        fb=R58/'test_native_shape.py'
        fixture_raw=next(r for r in json.loads((R58/'delivery_manifest.json').read_bytes())['files'] if r['path']==str(fb))
        fixture=load('_b61_frozen_original_fixture',R.signed_bytes(fb,fixture_raw),fb)
        independent(n,fixture,d51,bridge)
        result=dict(status='PASS_D60_INDEPENDENT_BOUNDED_ARTIFICIAL_RECHECK',
                    b60_expectation_manifest='089ca67bb438c6ccb9ea392bac2344f5db4817be2840f33e6420b469c4ccb439',
                    d60_manifest=D60_SHA,original_selection_checks=18,original_full_call_checks=28,
                    original_full_call_keys=810,independent_details=DETAIL,
                    adopted_paths={name:str(p) for name,p in [('native',Path(n.__file__)),('bridge',bb),('runner',rr)]},
                    actual_real_input_open=0,actual_real_formulas=0,real_scope_release_created=False)
    except BaseException:
        result=dict(status='FAILED',exception=traceback.format_exc())
    result.update(pid=os.getpid(),assertions=CHECKS,elapsed_seconds=monotonic()-t,
        local_time=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
        stage_read_bytes=READ,public_runtime_control_bytes=R.READ_BYTES if R else 0,
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cpu_threads=pa.cpu_count(),io_threads=pa.io_thread_count())
    with (H/'b61_result.json').open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps({k:result[k] for k in ('status','pid','stage_read_bytes','public_runtime_control_bytes','peak_rss_bytes')},ensure_ascii=False))
    if result['status']=='FAILED':
        raise SystemExit(result['exception'])
    assert result['stage_read_bytes']+result['public_runtime_control_bytes']<=CAP
    assert result['peak_rss_bytes']<=1<<30


if __name__=='__main__':
    main()
