"""Compare exact output and a narrow warm A/B without opening prepared production data."""
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
import hashlib
import json
import os
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace

import pyarrow as pa

from field_cache import with_field_cache

H=Path(__file__).resolve().parent
D113=H.parent/'D_财报共享批次性能核查_v113'
D112=H.parent/'D_D111财报同申报时钟修订独立增量_v112'
sys.path.insert(0,str(D113))
from profile_artificial import fixture,run


def load_tie_probe():
    path=D112/'probe.py'
    manifest=json.loads((D112/'delivery_manifest.json').read_bytes())
    d=manifest['members']['probe.py']
    raw=path.read_bytes()
    assert len(raw)==d['bytes'] and hashlib.sha256(raw).hexdigest()==d['sha256']
    loader=spec_from_file_location('_d116_artificial_tie',path)
    m=module_from_spec(loader)
    exec(compile(raw,str(path),'exec'),vars(m))
    return m


def main():
    old,rt,_,_=run.setup()
    d92=rt.provider.d92
    candidate,counts=with_field_cache(rt)
    observed=[]
    forbidden={p['path'] for p in rt.pins}
    def guard(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in forbidden:
            observed.append(os.fsdecode(args[0]))
            raise ValueError('D116_REAL_INPUT_FORBIDDEN')
    sys.addaudithook(guard)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    plans,pins,_=fixture(rt)
    check=[]
    def test(ok,name):
        assert ok,name
        check.append(name)
    def prepare(spec,pinlist):
        return run.prepare(old,rt,spec,d92.PreparedReader(
               pinlist,lambda _:None,sum(p['bytes'] for p in pinlist)),'ARTIFICIAL')
    data=prepare(plans,pins)

    def rows(runtime,spec,common):
        out=[]
        for p in spec.values():
            for n in p['targets']:
                view=run.month_view(old,p,common,n)
                out.extend(old.calculate_native(runtime,p,view,'ARTIFICIAL',n))
        return out

    def exact(a,b):
        return [d92.jsonline(x) for x in a]==[d92.jsonline(x) for x in b]

    baseline=rows(rt,plans,data)
    trial=rows(candidate,plans,data)
    test(len(baseline)==len(trial)==486 and exact(baseline,trial),'486_exact_full_rows')
    test(sum(r['state']=='HELD' for r in trial)>=162 and any(r['state']=='SOURCE_NULL' for r in trial)
         and any(r['state']=='FINITE' for r in trial),'missing_report_and_explicit_source_null_separate')
    test(all((a['unit_basis'],a['source_version'],a['project_version'],a['parameters'])==
             (b['unit_basis'],b['source_version'],b['project_version'],b['parameters']) for a,b in zip(baseline,trial)),
         'exact_162_source_parameters_units_and_versions')

    t=load_tie_probe()
    with TemporaryDirectory(prefix='synthetic_tie_',dir=H) as dr:
        template,parts,ties,_=t.materialize(old,rt,Path(dr))
        for order in (parts,parts[::-1]):
            q=dict(template,targets=[t.NATIVE],expected_keys=162,prepared_reads=dict(parts=order))
            early=dict(q,period='201002',decision_at='2010-03-01T21:00:01+00:00')
            late=dict(q,period='201003',decision_at='2010-04-01T20:00:01+00:00')
            two={p['period']:p for p in [early,late]}
            c=prepare(two,old.prepared_pins(q))
            a,b=rows(rt,two,c),rows(candidate,two,c)
            test(len(a)==len(b)==324 and exact(a,b),'tie_full_rows_and_order_'+order[0]['part_id'])
            held=next(r for r in b if r['source_id']=='JKP153:cash_at' and r['period_id']=='201003')
            test(held['state']=='HELD' and held['raw_value'] is None
                 and sorted(set(t.used_ties(held,ties)))==ties,'same_clock_three_revisions_held_'+order[0]['part_id'])

    p=plans['201002']
    sid='SHARADAR:101'
    spec=run.month_view(old,p,data,sid)
    base=rt.stack
    units={f:base.d51.base.UNIT_FIELDS for f in p['numeric_fields']}
    clock=datetime.fromisoformat(p['decision_at'])
    args=(sid,clock,spec.reports[sid],spec.sessions)
    def make(k,units):
        return k.bridge.context_class(k.native,k.d51)(*args,units,'ARTIFICIAL',(),())
    normal=make(base,units)
    cache=make(candidate.stack,units)
    key=('ARQ','2009-11-30')
    field='cashneq'
    cell=cache.select((field,))[key]
    res=lambda:cache.cells(cell,*key,(field,),anchor=None)[field]
    first=res()
    source=first['refs'][0]['source_ref']['used_versions'][0]
    source['source_key_locator']['part_id']='MUTATED_CALLER_COPY'
    source['issuer_currency_basis']['application_identity']='MUTATED_CALLER_COPY'
    look_again=res()
    true=normal.cells(normal.select((field,))[key],*key,(field,),anchor=None)[field]
    test(look_again==true and first!=look_again,'first_and_returned_cells_do_not_share_nested_refs')

    bad_units=dict(units)
    bad_units[field]=dict(units[field],consumer_scale_power10=1)
    u0=make(base,bad_units)
    u1=make(candidate.stack,bad_units)
    result0=u0.cells(u0.select((field,))[key],*key,(field,),anchor=None)[field]
    result1=u1.cells(u1.select((field,))[key],*key,(field,),anchor=None)[field]
    test(result0==result1 and result1['state']=='REJECTED_QUALITY' and result1['value'] is None,
         'same_report_under_rejected_unit_is_not_reused')

    def measured(r):
        t0=perf_counter()
        result=rows(r,plans,data)
        dt=perf_counter()-t0
        assert len(result)==486 and exact(result,baseline)
        return dt
    samples={'baseline':[],'candidate':[]}
    for trial in range(5):
        order=(('baseline',rt),('candidate',candidate))
        if trial%2:
            order=order[::-1]
        for n,r in order:
            samples[n].append(measured(r))
    test(counts['hits']>0 and counts['misses']>0,'cache_observed_both_hits_and_misses')
    test(not observed,'no_real_prepared_open_or_effects')
    stats={k:dict(median_s=median(s),min_s=min(s),max_s=max(s),runs=s) for k,s in samples.items()}
    target_improvement=stats['baseline']['median_s']-stats['candidate']['median_s']
    result=dict(status='D116_ARTIFICIAL_CANDIDATE_ONLY',pid=os.getpid(),exact_rows=486+2*324,
            checks=check,kernel_only_artificial_time=stats,cache_work=dict(counts),
            artificial_candidate_median_difference_seconds=target_improvement,production_speedup_validated=False,
            proposed_disposition='DO_NOT_ADOPT_ARTIFICIAL_SLOWER' if target_improvement<=0 else 'VERIFY_BEFORE_ADOPTION',
            prepared_body_opens=observed,effects=0)
    run.save(H/'candidate_result.json',result)
    print(json.dumps(dict(pid=result['pid'],checks=len(check),rows=result['exact_rows'],
          time=stats,cache_work=dict(counts),decision=result['proposed_disposition']),ensure_ascii=False))


if __name__=='__main__':
    main()
