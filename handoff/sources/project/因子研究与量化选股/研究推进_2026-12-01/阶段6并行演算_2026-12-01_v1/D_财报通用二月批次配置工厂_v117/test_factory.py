"""Verify D117 authority metadata and compare shared vs D109 single-month artificial output."""
from copy import deepcopy
from datetime import date
import json
import os
from pathlib import Path
import sys
from types import ModuleType,SimpleNamespace

import pyarrow as pa

import factory as f

D112=f.BASE/'D_D111财报同申报时钟修订独立增量_v112'
D112_SHA='20d9643082d62601da0edccc2fa115f6cb004aade3976c307a97455fb10e1eaf'


def tie_fixture():
    _,raw=f.pin(D112/'delivery_manifest.json',D112_SHA)
    p=json.loads(raw)['members']['probe.py']
    src=f.pin(p['path'],p)[1]
    m=ModuleType('_d117_artificial_ties')
    m.__file__=p['path']
    exec(compile(src,p['path'],'exec'),vars(m))
    m.FILING=date(2010,5,4) # Later than 201004 score, earlier than 201005 score.
    return m


def main(out):
    b,old,rt,plans,_,cfg=f.controls(('201004','201005'))
    _,_,index=f.load_handoff()
    no_open={p['path'] for p in rt.pins}|{m['output']['path'] for m in index['months'].values() if 'output' in m}
    attempts=[]
    def gate(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in no_open:
            attempts.append(os.fsdecode(args[0]))
            raise ValueError('D117_PUBLIC_NO_REAL_PREPARED_OR_ANSWER')
    sys.addaudithook(gate)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    out.mkdir()
    checks=[]
    def test(ok,name):
        assert ok,name
        checks.append(name)
    def reject(fn,pattern,label):
        try:
            fn()
        except ValueError as err:
            test(str(err).startswith(pattern),label)
        else:
            raise AssertionError(label)

    test(cfg['calculation_plan']['month_keys']==831546 and cfg['calculation_plan']['targets_union']==2581,
         'first_exact_april_may_pool')
    p=cfg['independent_ready']['201004']
    path=Path(p['path'])
    test(p==cfg['independent_ready']['201005'] and path.parts[-3]=='runs'
         and path.name=='READY.json' and path.parent.name=='year_2010_v1','canonical_deep_C119_year_READY')
    mock=SimpleNamespace(ready={'path':'ARTIFICIAL_BATCH_CONTROL'},plan={'path':'ARTIFICIAL_PLAN'},
                         config=cfg,old=old)
    new=out/'synthetic_output_fresh'
    r=f.release_fields(mock,new)
    f.verify_payload(mock,new,r)
    bad=deepcopy(r)
    bad['independent_ready']['201004']['path']=str(out/'READY.json')
    reject(lambda:f.verify_payload(mock,new,bad),'D117_BIND_EXACT_RELEASE','reject_unindexed_ready_even_if_named_READY')
    bad=deepcopy(r);bad['independent_ready']['201004']['sha256']='0'*64
    reject(lambda:f.verify_payload(mock,new,bad),'D117_BIND_EXACT_RELEASE','reject_forged_deep_ready_hash')
    bad=deepcopy(r);bad['c119_handoff']['sha256']='0'*64
    reject(lambda:f.verify_payload(mock,new,bad),'D117_BIND_EXACT_RELEASE','reject_wrong_C119_handoff_pin')
    bad=deepcopy(r);bad['caps']['rss_bytes']=6<<30
    reject(lambda:f.verify_payload(mock,new,bad),'D117_BIND_EXACT_RELEASE','reject_unreleased_resource_expansion')
    wrong=deepcopy(index)
    wrong['months']['201005']['decision_at']='2010-06-02T20:00:01+00:00'
    reject(lambda:f.independent_map(b,rt,plans,wrong),'D117_READY_BINDING_SCOPE_201005','reject_clock_drift')
    wrong=deepcopy(index)
    wrong['months']['201005']['expected_key_sha256']='0'*64
    reject(lambda:f.independent_map(b,rt,plans,wrong),'D117_READY_BINDING_SCOPE_201005','reject_sample_digest_drift')
    reject(lambda:f.controls(('201003','201004')),'D117_TWO_NEW_ADOPTED_MONTHS','existing_month_not_recomputed')
    _,_,_,_,_,across=f.controls(('201012','201101'))
    test(across['independent_ready']['201012']['path']!=across['independent_ready']['201101']['path'],
         'cross_year_uses_each_exact_year_ready')

    d92=rt.provider.d92
    c=tie_fixture()
    typed=out/'typed'
    typed.mkdir()
    template,parts,ties,_=c.materialize(old,rt,typed)
    for order in (parts,parts[::-1]):
        turn=order[0]['part_id']
        common=dict(template,prepared_reads={'parts':order})
        synthetic={
            m:dict(common,period=m,decision_at=plans[m]['decision_at'],
                   targets=[c.NATIVE,'SHARADAR:303'] if m=='201004' else [c.NATIVE],
                   expected_keys=324 if m=='201004' else 162)
            for m in plans
        }
        rt.sample_by_month={m:[c.NATIVE] for m in synthetic}
        pins=old.prepared_pins(common)
        size=sum(p['bytes'] for p in pins)
        reader=lambda:d92.PreparedReader(pins,lambda _:None,size)
        baseline={}
        for m,p in synthetic.items():
            one=old.prepare(rt,p,reader(),'ARTIFICIAL',1<<30)
            expected=[json.loads(d92.jsonline(row)) for n in p['targets']
                      for row in old.calculate_native(rt,p,one,'ARTIFICIAL',n)]
            baseline[m]={rt.codec.key(x):rt.codec.line(x) for x in expected}
        destination=out/turn
        destination.mkdir()
        rr=reader()
        results=b.execute(old,rt,synthetic,rr,'ARTIFICIAL',destination,lambda _:None)
        test(len(rr.seen)==9 and rr.bytes==size,'one_shared_prepared_pass_'+turn)
        for m,level in results.items():
            outrows=[]
            for item in level['buckets']:
                folder=Path(item['commit']['path']).parent
                outrows.extend(rt.codec.Decoder(rt.codec.read_tables(folder)).rows())
            found={rt.codec.key(x):rt.codec.line(x) for x in outrows}
            test(len(outrows)==len(found)==len(baseline[m]) and found==baseline[m],
                 'all_full_rows_same_dependency_order_'+m+'_'+turn)
            cash=next(x for x in outrows if x['security_id']==c.NATIVE and x['source_id']=='JKP153:cash_at')
            if m=='201004':
                test(cash['state']=='FINITE' and cash['raw_exact']=='1/5' and not c.used_ties(cash,ties)
                     and all(x['state']=='HELD' for x in outrows if x['security_id']=='SHARADAR:303'),
                     'earlier_cutoff_and_missing_identity_'+turn)
            else:
                test(cash['state']=='HELD' and cash['raw_exact'] is None and sorted(set(c.used_ties(cash,ties)))==ties,
                     'later_cutoff_same_clock_three_revisions_'+turn)
    test(not attempts,'zero_prepared_and_independent_answer_body_opens')
    f.write(out/'public_result.json',dict(status='D117_ARTIFICIAL_AND_CONTROL_BOUNDARIES_PASS',checks=checks,
      pid=os.getpid(),exact_artificial_rows=972,scope_months=list(plans),prepared_body_opens=0,answer_body_opens=0,
      production_runs=0,effects=0))
    print('D117_PUBLIC',os.getpid(),len(checks),972,flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
