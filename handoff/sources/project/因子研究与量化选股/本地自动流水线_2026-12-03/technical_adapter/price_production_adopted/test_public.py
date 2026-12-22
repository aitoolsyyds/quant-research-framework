"""Exercise the D74-shaped Parquet producer and C140 readback without real data."""
from datetime import date, timedelta
from fractions import Fraction
import json
import math
import os
from pathlib import Path
from sys import argv, path

import pyarrow.parquet as pq

from production import (HERE, OLD, STC_PROFILE, calculate, digest, frozen_base,
                        require, SYNTH_BOUNDARY, REAL_PROFILE, anchor, clip, recursive_dispatch)


def main(out):
    path.insert(0, str(OLD))
    from seed_candidate import fixture, NATIVE

    base = frozen_base()
    req = json.loads((OLD/'mock_request_v3.json').read_bytes())
    req.update(year='2010', bucket=NATIVE%64, disk_reserve=8<<30, rss_cap=1<<30,
               output_cap=32<<20, endpoint_block=2, stc_profile=STC_PROFILE)
    batch, codec, rt, frame = base.runtime(req)
    core, _, api, _, checkpoint, _ = rt
    raw, calendar, apps, _ = fixture(api.origin, constant=True)
    first=calendar[0]['date']
    extra=[]
    for n in range(1,130):
        d=date.fromisoformat(first)-timedelta(days=n)
        if d.weekday()<5:
            extra.append(d.isoformat())
    for d,next_d in zip(sorted(extra), sorted(extra)[1:]+[first]):
        extra_slot=dict(date=d,close_at=d+'T21:00:00+00:00',ready_at=next_d+'T21:00:00+00:00')
        calendar.append(extra_slot)
    calendar.sort(key=lambda r:r['date'])
    days=[x['observation_session'] for x in apps][1:]
    targets={NATIVE:days}
    req['target_sha256']=digest({str(NATIVE):days})
    out.mkdir()
    parts=[]
    windows=[]
    for i, values in enumerate((raw[:60],raw[60:])):
        d=out/f'part_{i}'
        d.mkdir()
        checkpoint.save(d,{NATIVE:values},{'only':'invented'})
        part=base.pin(d/'window.parquet')
        parts.append(part)
        with pq.ParquetFile(part['path']) as reader:
            t=reader.read_row_group(0)
        windows.append(dict(path=part['path'], part_sha256=part['sha256'], cache_row_group=0,rows=len(t),
            day_start=str(values[0]['date']),day_end=str(values[-1]['date']),hash=frame.frame_digest(t)))
    put=lambda f,x:core.put(out/f,core.wire(x))
    req.update(parts=parts, native_index=put('native_index.json',dict(accepted_range=[calendar[0]['date'],calendar[-1]['date']],
        observations={str(NATIVE):{'windows':windows}},natives_without_observations=[],
        native_coverage_unresolved=[],blocking_input_issues=False,duplicate_native_date_rows=0)),
        calendar=put('calendar.json',dict(calendar=calendar)),input_complete=put('INPUT_COMPLETE.json',{'artificial':True}))
    req['input_manifest_sha256']=digest([*parts,req['native_index'],req['calendar'],req['input_complete']])
    from readback import check
    literal={}
    oracle_rows=[]
    oracle_stc=[]
    oracle_paths=[]
    by_app={x['observation_session']:x for x in apps[1:]}
    model_qualification={r['date']:r['ready_at'] for r in calendar}
    for d in days:
        closes=[Fraction.from_float(r['close']) for r in raw if r['date']<=date.fromisoformat(d)]
        require(len(closes)>50 and set(closes)=={100}, 'LITERAL_CONSTANT_CASE')
        for name,value in {'EMA':100.0,'RSI':50.0,'SMA':100.0,'STC':0.0}.items():
            sid=f'TALIB::{name}'
            literal[d,sid]=value
            physical=[r for r in raw if str(r['date'])<=d]
            selected=physical[-30:] if name=='SMA' else physical
            ordered=[[str(r['date']),f"B54_FIXTURE:P:{r['original_row_group']}:{r['original_row_offset']}:{r['source_row_id']}:close",
                      r['assumed_available_at'].isoformat(),'FINITE'] for r in selected]
            key=[d,f'SHARADAR:{NATIVE}',sid,'outReal']
            oracle_paths.append(dict(key=key,ordered_close_role_dependencies=ordered))
            case=dict(key=key,state='FINITE',expected=value,reason_code=None,
                      signal_available_at=by_app[d]['score_at'],qualification_asof_at=model_qualification[d],
                      latest_input_available_at=ordered[-1][2],ordered_dependency_sha256=digest(ordered),
                      dependency_count=len(ordered),seed_date=str(physical[0]['date']),
                      prefix_bars=len(physical),profile=REAL_PROFILE)
            if name=='STC':
                oracle_stc.append(case | dict(state='PENDING_CERTIFICATE_NUMERIC_INDEPENDENT',
                                             profile=STC_PROFILE,expected=None))
            else:
                oracle_rows.append(case)
    dependencies=put('expected_dependencies_before_calculate.json',oracle_paths)
    expected=dict(origin=api.origin,expected_rows=oracle_rows,stc_boundary_and_certificate_only=oracle_stc,
                  ordered_dependencies=dependencies,tolerance={'abs':1e-12,'rel':1e-12},stc_independent_finite_value_count=0)
    expected_pin=put('expected_before_calculate.json', expected)
    req['component_keys']=632
    req['component_catalog']=base.pin(batch.PLAN)
    plan=base.obj(req['component_catalog'])
    spec=dict(targets={str(NATIVE):days},appointments=by_app,true_no_history_pairs=[],
              catalog_components=[list(t) for t in sorted((rr['source_id'],c)
                  for rr in plan['sources'] for c in rr['components'])])
    # A missing first observation on one endpoint and a stale C127 pin both
    # fail/resolve locally, with the C131 module's original validation intact.
    from production import D74Boundary
    from dataclasses import replace
    pins='1'*64
    day=calendar[0]['date']
    witness=D74Boundary(api.origin,NATIVE,1,day,days[-1],SYNTH_BOUNDARY,
                        f'{SYNTH_BOUNDARY}:{pins}:{NATIVE}',pins,pins,pins,pins,str(raw[0]['date']))
    hidden,slots,seen,_=clip(witness,calendar,{raw[0]['date']:{}},{},[],day)
    require(hidden.earliest_observed_date is None and not seen and anchor(api,hidden,slots,seen,dict(origin=api.origin)) is None,
            'NO_FUTURE_FIRST_OBSERVATION')
    for bad in (replace(hidden,reference='C127_OWNED_CHECKPOINT:'+pins), replace(hidden,namespace=2),
                replace(hidden,earliest_observed_date=day)):
        try:
            anchor(api,bad,slots,seen,dict(origin=api.origin))
        except ValueError:
            pass
        else:
            raise AssertionError('BAD_D74_BOUNDARY_ACCEPTED')
    require(recursive_dispatch(base).__globals__['boundary_anchor'] is anchor,'LOCAL_ADAPTER_ONLY')
    published=out/'produced'
    ready=calculate(req,published,appointments=apps[1:],targets=targets)
    receipt_dir=out/'attempts'/req['task_id']/'check-001'
    receipt_dir.mkdir(parents=True)
    receipt=receipt_dir/'receipt.json'
    os.environ.update(PIPELINE_RECEIPT=str(receipt),PIPELINE_TASK_ID=req['task_id'],
                      PIPELINE_TASK_IDENTITY='5'*64,PIPELINE_ATTEMPT='1')
    integrated=check(req,spec,expected,expected_pin,published)
    require(integrated['status']=='passed' and integrated['observed']['counts']['numeric']['checked']==6
            and json.loads(receipt.read_bytes())==integrated and not receipt.with_suffix('.pending').exists(),
            'SAME_REGISTERED_STRUCTURAL_CHECKER_AND_ATOMIC_RECEIPT')
    keys=[]
    independent=0
    certs=0
    for ref in ready['files']:
        p=Path(ref['path'])
        if p.name!='COMMIT.json':
            continue
        cm=json.loads(p.read_bytes())
        payload=cm.get('payload',cm)
        wb=codec.Window(codec.table_from_pin(base.pin(published/str(NATIVE)/'window.parquet'),'window',32<<20))
        tabs,wb=codec.verify_payload(payload,32<<20,locators=wb)
        for r in codec.decode(tabs,wb):
            k=r['period_id'],r['security_id'],r['source_id'],r['component_id']
            keys.append(k)
            want=literal.get((k[0],k[2]))
            if want is not None:
                require(r['status']=='FINITE' and math.isclose(r['raw'],want,abs_tol=1e-12,rel_tol=1e-12),
                        'INDEPENDENT_CONSTANT_LITERAL '+repr(k))
                independent+=1
            if k[2]=='TALIB::STC':
                require(r['certificate']['enclosure']['scale_power2']==256 and r['certificate']['export_certificate']['raw']==0,
                        'STC_256_EXPLICIT')
                certs+=1
            if 'candidate_boundary' in r:
                b=r['candidate_boundary']
                require(b['status']==SYNTH_BOUNDARY and b['earliest_observed_date']==str(raw[0]['date']) and
                        b['coverage_end']==k[0] and 'checkpoint_sha256' not in b
                        and r['seed_boundary_is_ipo'] is False and r['actual_available_at'] is None,
                        'EXACT_D74_WITNESS_NO_C127_FIELDS')
    require(len(keys)==len(set(keys))==632 and independent==8 and certs==2,'FULL_WIRE_AND_LITERALS')
    result=dict(native_pid=os.getpid(),keys=len(keys),source_count=len({k[2] for k in keys}),
                independent_literals=independent,certificates_256=certs,peak_rss=ready['peak_rss'],
                registered_checker_structural_rows=integrated['observed']['counts']['structure']['checked'],
                rejected_bad_boundaries=3, prepared_files=len(ready['prepared_once']),fixture_bytes=sum(p['bytes'] for p in parts),
                produced_bytes=core.footprint(published),real_quote_reads=0,effect_calls=0)
    put('result.json',result)
    print(result,flush=True)


if __name__=='__main__':
    main(Path(argv[1]))
