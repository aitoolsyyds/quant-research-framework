"""B59 literal counterexamples and D60 supply/model boundary probes."""
import argparse
import ast
from copy import deepcopy
from datetime import date,datetime
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
from pathlib import Path
from types import MappingProxyType, SimpleNamespace

import pyarrow as pa

H=Path(__file__).resolve().parent
B=H.parent
D58=B/'D_财报162真实供给候选_v58'
D49=B/'D_财报162跨日期人工输入适配_v49'
D51=B/'D_财报非依赖通知解除修复_v51'
B59=B/'B_D58财报供给独立验收_v59'
PINS={
 B59:'732172210ddc9c62b84d866a248b9d10472501fc3b63d01c9f4af6bcbf64e254',
 D58:'e6976a1824ccc5f895ae4615256e69633ed4db9212eaa816c7ed3a32107befdc',
 D49:'355de1f9b00d575198498d73c26651c7249cbf89c2dd0649aaa83f24bdc872bd',
 D51:'6be28f7cbae737c796087a6bcba12cb466a47199b9739b1861878679f7517f98',
}
READS=[]

def signed(folder,name):
    path=folder/'delivery_manifest.json'
    raw=path.read_bytes()
    READS.append((str(path),len(raw)))
    if folder in PINS:
        assert hashlib.sha256(raw).hexdigest()==PINS[folder],path
    source=folder/name
    pin=next(r for r in json.loads(raw)['files']
        if (folder/r.get('path',r.get('relative_path',''))).resolve()==source)
    data=source.read_bytes()
    READS.append((str(source),len(data)))
    assert len(data)==pin['bytes'] and hashlib.sha256(data).hexdigest()==pin['sha256']
    return data

def load(path,data):
    spec=importlib.util.spec_from_file_location('d60_probe_native',path)
    mod=importlib.util.module_from_spec(spec)
    exec(compile(data,str(path),'exec'),mod.__dict__)
    return mod

def extract(raw,names,scope):
    tree=ast.parse(raw)
    body=[f for f in tree.body if isinstance(f,ast.FunctionDef) and f.name in names]
    assert {f.name for f in body}==set(names)
    exec(compile(ast.Module(body=body,type_ignores=[]),'<read-only signed source excerpts>','exec'),scope)
    return scope

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--baseline',action='store_true')
    arg=ap.parse_args()
    pa.set_cpu_count(2); pa.set_io_thread_count(2)
    path=(D58 if arg.baseline else H)/'native_supply.py'
    n=load(path,signed(D58,path.name) if arg.baseline else path.read_bytes())
    # Exercise the frozen D49/D51 selectors themselves without loading all
    # numerical components or running a formula during the before/after probes.
    scope=extract(signed(D49,'adapter.py'),['_visible_cell'],dict(
        D31=SimpleNamespace(aware=datetime.fromisoformat),MappingProxyType=MappingProxyType))
    selection=extract(signed(D51,'adapter.py'),['select_with_clearance'],
       dict(original_select=scope['_visible_cell'],aware=datetime.fromisoformat,MappingProxyType=MappingProxyType))
    selector=selection['select_with_clearance']
    fixture=extract(signed(B59,'qa.py'),['day','time','payload','change'],dict(
        date=date,datetime=datetime,Decimal=Decimal,ORD=n.ORD,pa=pa,n=n))
    f,q,c,e,s=fixture['payload']()
    edit=fixture['change']
    tm=fixture['time']
    k=('SHARADAR:101','ARY',date(2019,12,31))
    unit=dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis=n.DECIMAL_BASIS)
    results={}
    checks={}
    def bind(facts=f,quality=q,clock=c,evidence=e):
        return n.bind_tables(facts,quality,clock,evidence,s,origin='ARTIFICIAL')
    def get(rows,at,field='assets',notices=()):
        return n.visible_field(rows,field,unit,at,selector,notices)
    def small(v):
        return {name:v.get(name) for name in ('state','reason','version_ordinals','notice_locators',
            'selection_clock','origin','currency','entity_boundary','version_evidence')}|{'value':str(v['value'])}
    def rejects(name,job,token):
        try:job()
        except ValueError as exc:
            results[name]=str(exc)
            checks[name]=token in str(exc)
        else:
            results[name]='ACCEPTED'
            checks[name]=False

    mod=deepcopy(e)
    mod[-1]['candidate_native_states'][0]['snapshot_currency']=None
    idx,diag=bind(evidence=mod)
    before=get(idx[k],tm('2020-10-06',20))
    after=get(idx[k],tm('2020-10-06'))
    results['latest_same_native_currency_missing']={'before':small(before),'after':small(after)}
    checks['latest_same_native_currency_missing']=(before['value']==Decimal(120) and
      after['state']=='HELD_UNKNOWN' and after['version_ordinals']==[15] and
      after['selection_clock']==tm('2020-10-06').isoformat())
    en=deepcopy(e); en[0][n.ORD]=None
    def null_ord():
        idx,_=bind(edit(f,0,n.ORD,None),edit(q,0,n.ORD,None),edit(c,0,n.ORD,None),en)
        results['baseline_null_value']=small(get(idx[k],tm('2020-02-06')))
    rejects('null_ordinal',null_ord,'ORDINAL')
    ed=deepcopy(e); ed[0]['candidate_native_states']*=2
    def duplicate():
        idx,_=bind(evidence=ed)
        results['baseline_duplicate_value']=small(get(idx[k],tm('2020-02-06')))
    rejects('duplicate_native_claim',duplicate,'DUPLICATE_NESTED_NATIVE_TARGET')

    for label,forged_f,forged_e,reason in (
         ('key_context_conflict',f,dict(source_key_context_equal=False),'HELD_FACT_AND_KEY_LEXEME_CONFLICT'),
         ('native_key_state_unknown',edit(f,3,'native_key_state','OTHER'),{},'HELD_NATIVE_REPORT_ENTITY_SCOPE')):
        ev=deepcopy(e); ev[-1].update(forged_e)
        idx,_=bind(forged_f,q,c,ev)
        early=get(idx[k],tm('2020-10-06',20))
        v=get(idx[k],tm('2020-10-06'))
        checks[label]=(early['value']==Decimal(120) and v['state']=='HELD_UNKNOWN' and
             v['version_ordinals']==[15] and v['selection_clock']==tm('2020-10-06').isoformat()
             and v['reason']==reason)
        results[label]=small(v)
    if not arg.baseline:
        # A conflicting key can affect the two named report envelopes, but
        # must not silently mark other fiscal periods or a different native.
        scoped=deepcopy(e)
        scoped[-1]['source_key_context_equal']=False
        scoped[-1]['source_key_locator']={'k1':'ARY','k3':'2018-12-31'}
        scoped[2]['source_key_context_equal']=False
        scoped[2]['source_key_locator']={'k1':'ARY','k3':'2017-12-31'}
        limited,_=bind(evidence=scoped)
        alt=(k[0],'ARY',date(2018,12,31))
        checks['lexeme_conflict_retains_only_two_same_native_report_keys']=(set(limited)=={k,alt}
             and [r['ordinal'] for r in limited[alt]]==[15]
             and get(limited[alt],tm('2020-10-06'))['state']=='HELD_UNKNOWN')
        prior=deepcopy(e)
        prior[1]['candidate_native_states'][0]['snapshot_currency']=None
        old_issue,_=bind(evidence=prior)
        later=get(old_issue[k],tm('2020-10-06'))
        checks['old_unknown_vintage_does_not_poison_strictly_later_good_version']=(later['value']==Decimal(170)
               and later['version_ordinals']==[15] and later['state']=='VALID')
        fk=edit(f,3,'native_security_id',None)
        ek=deepcopy(e); ek[-1]['decoded_native_id']=None
        x,_=bind(fk,q,c,ek)
        v=get(x[k],tm('2020-10-06'))
        checks['unbound_fact_native_cannot_erase_competing_latest']=(v['state']=='HELD_UNKNOWN' and
              v['version_ordinals']==[15] and v['reason']=='HELD_DECODED_NATIVE_DIFFERS_OR_UNRESOLVED')
        for label,axis in [('bool',pa.bool_()),('float',pa.float64()),('int32',pa.int32())]:
            def invalid_type(axis=axis,label=label):
                values=[True,False,True,False] if label=='bool' else [12,13,14,15]
                a=pa.array(values,type=axis)
                bind(f.set_column(f.schema.get_field_index(n.ORD),n.ORD,a),q,c,e)
            rejects('typed_'+label,invalid_type,'ORDINAL')
        neg=deepcopy(e); neg[0][n.ORD]=-1
        rejects('negative_ordinals',lambda:bind(edit(f,0,n.ORD,-1),edit(q,0,n.ORD,-1),edit(c,0,n.ORD,-1),neg),'ORDINAL')
        forged=deepcopy(e); forged[0][n.ORD]=12.0
        rejects('invalid_evidence_type',lambda:bind(evidence=forged),'ORDINAL')
        forged=deepcopy(e); forged[0][n.ORD]=True
        rejects('bool_evidence',lambda:bind(evidence=forged),'ORDINAL')
        idx,_=bind()
        normal=idx[k]
        base=get(normal,tm('2020-02-06'))
        bad=get(normal,tm('2020-06-02'),'cor')
        checks['decimal_quality_and_other_native_not_polluted']=(base['value']==Decimal('723456789012345.000000000000000031') and
          get(normal,tm('2020-06-02'))['version_ordinals']==[13] and bad['state']=='REJECTED_QUALITY')
        checks['result_preserves_origin_entity_and_currency_conditionality']=(base['origin']=='ARTIFICIAL' and
              base['currency']=='USD' and base['entity_boundary']['historical_entity_claim'] is False and
              base['entity_boundary']['historical_currency_claim'] is False)
        rejects('mixed_input_origins',lambda:get([normal[0],dict(normal[1],origin='REAL')],tm('2020-10-06')),
              'MIXED_FIELD_INPUT_ORIGIN')
        notice=dict(report_field_key=k+('assets',),locator='D60:NOTICE:UNKNOWN_CORRECTION',
             available_at=tm('2020-06-02').isoformat(),resolution_locator='D57:unavailable:assets')
        v=get(normal,tm('2020-10-06'),notices=[notice])
        checks['unproved_correction_never_clears_notice']=(v['state']=='REJECTED_NONRELIANCE' and
              v['notice_locators']==[notice['locator']])

    failed=[k for k,v in checks.items() if not v]
    report=dict(pid=os.getpid(),version='D58_BASELINE' if arg.baseline else 'D60_ACTIVE',
       status='ISSUES' if failed else 'PASS_BOUNDARY',checks=checks,failed=failed,evidence=results,
       scoped_public_reads=READS,control_bytes=sum(n for p,n in READS),
       real_data_reads=0,formula_calls=0)
    (H/('baseline_result.json' if arg.baseline else 'boundary_result.json')).write_text(
        json.dumps(report,ensure_ascii=False,indent=2,default=str)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k not in ('evidence','scoped_public_reads')},ensure_ascii=False),flush=True)
    raise SystemExit(2 if failed else 0)

if __name__=='__main__':
    main()
