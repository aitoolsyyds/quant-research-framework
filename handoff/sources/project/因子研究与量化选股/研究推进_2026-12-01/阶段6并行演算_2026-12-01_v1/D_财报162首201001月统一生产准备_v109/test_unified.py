"""Public native-shaped end-to-end checks. All reports and notices are artificial."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import gzip
import json
import os
from pathlib import Path
import sys

import pyarrow as pa

import unified_month as u


def calendar():
    days = {}
    d = date(1997, 12, 31)
    while d <= date(2011, 4, 1):
        if d.weekday() < 5:
            days[d]=datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
        d += timedelta(days=1)
    return days


def material(runtime, dest, case):
    plan=runtime.plan
    fields=plan['numeric_fields']

    def amounts(mult):
        b={f:Decimal(i+9)*mult for i,f in enumerate(fields)}
        b.update(assets=Decimal(100)*mult,cashneq=Decimal(20)*mult,assetsc=Decimal(70)*mult)
        return b

    def records(_):
        for yr in range(2002,2010):
            mult=Decimal(yr-2000)
            yield 'ARY',date(yr,6,30),date(yr,8,2),f'{yr}-FY',amounts(mult),set()
            for q,(m,d) in enumerate(((2,28),(5,31),(8,31),(11,30)),1):
                if case=='gap' and yr==2009 and q==3:
                    continue
                rp=date(yr,m,d)
                yield 'ARQ',rp,rp+timedelta(days=30),f'{yr}-Q{q}',amounts(mult),set()
        if case=='future':
            yield 'ARQ',date(2009,11,30),date(2010,3,2),'2009-Q4',amounts(Decimal(999)),{'cashneq'}

    p, raw = u.pin(u.D96/'test_public.py','5cc61778105bb115dae18f9761c06e2facdfb2ee4c52e201854926dc273c203f')
    m = u.ModuleType('_d109_public_fixture')
    m.__file__=p['path']
    old=sys.modules.get('balance')
    sys.modules['balance']=u.SimpleNamespace(setup=lambda:None)
    try:
        exec(compile(raw,p['path'],'exec'),vars(m))
    finally:
        if old is None:
            sys.modules.pop('balance',None)
        else:
            sys.modules['balance']=old
    original=runtime.provider.d92.clone(m.materialize,calendar=calendar,reports=records)
    fixture=u.SimpleNamespace(d92=runtime.provider.d92,plan=plan)
    out=original(fixture,dest,case)
    if case in ('future','notice_before','notice_future'):
        ref=Path(out['reference_snapshot']['path'])
        control=json.loads(gzip.decompress(ref.read_bytes()))
        nd={'future':'2010-03-04','notice_future':'2011-05-04','notice_before':'2010-01-11'}[case]
        control['notices']['selected']=[dict(snapshot_notice_native_id='SHARADAR:101',
            source_csv_record_number=12,source_fields={'filing_date':nd})]
        ref.write_bytes(gzip.compress(runtime.provider.d92.jsonline(control),mtime=0))
        out['reference_snapshot']=u.pin(ref)[0]
    return out


def calculate_separate(runtime, plan, data, native):
    all_rows={}
    k=runtime.stack
    d92=runtime.provider.d92
    for lane in u.COUNTS:
        ids=[c['source_id'] for c in plan['operator_cards'] if c['group']==lane]
        p=dict(plan,sources=ids,targets=[native])
        def emit(n,rows):
            all_rows.update({r['source_id']:r for r in rows})
        if lane=='B_OSAP_MIXED_QUARTER':
            runtime.mixed.calculate_mixed(p,u.mixed_stack(runtime),data,'ARTIFICIAL',emit,d92)
        else:
            reports=data
            if lane=='A_ARY_ONLY':
                reports=u.annual_view(k,data,native,datetime.fromisoformat(plan['decision_at']))
            d92.calculate_pool(p,k,reports,'ARTIFICIAL',emit)
    return all_rows


def main(out):
    rt=u.setup()
    forbidden={str(p['path']) for p in rt.pins}
    body_opens=[]
    def audit(e,args):
        if e=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in forbidden:
            body_opens.append(os.fsdecode(args[0]))
            raise RuntimeError('D109_PUBLIC_NO_REAL_BODY')
    sys.addaudithook(audit)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    out.mkdir()
    rt.samples=['SHARADAR:101']
    d92=rt.provider.d92
    checks=[]
    def check(ok,name):
        assert ok,name
        checks.append(name)

    def test_case(case):
        p=material(rt,out/case,case)
        pins=u.prepared_pins(p)
        events=[]
        reader=d92.PreparedReader(pins,events.append,sum(f['bytes'] for f in pins))
        d=u.prepare(rt,p,reader,'ARTIFICIAL',1<<30)
        check(len(pins)==len(reader.seen)==5 and len(events)==10,case+'_one_typed_provider_pass')
        rows=u.calculate_native(rt,p,d,'ARTIFICIAL','SHARADAR:101')
        return p,d,{r['source_id']:r for r in rows}

    p,d,base=test_case('baseline')
    compare=calculate_separate(rt,p,d,'SHARADAR:101')
    check(len(compare)==len(base)==162 and all(d92.jsonline(compare[s])==d92.jsonline(base[s]) for s in base),
          'all_162_fields_match_five_sequential_frozen_calls')
    check(base['JKP153:cash_at']['raw_exact']=='1/5','independent_cash_at_fraction_1_5')
    check(sum(r['state']=='FINITE' for r in base.values())>0,'nonconstant_early_month_finite')
    check(all(r['state']=='HELD' for r in u.calculate_native(rt,p,d,'ARTIFICIAL','SHARADAR:303')),
          'eligible_target_missing_native_history_is_held_not_zero_or_absence')

    for case in ('future','notice_future'):
        _,future_input,future=test_case(case)
        if case=='future':
            check(future_input.pruned_future['diagnostic_rows']==1,'future_filing_removed_after_exact_bind')
        check(all(d92.jsonline(base[s])==d92.jsonline(future[s]) for s in base),
              case+'_all_162_fields_before_cutoff')
    _,_,active=test_case('notice_before')
    check(active['JKP153:cash_at']['state']=='HELD' and active['JKP153:cash_at']['raw_exact'] is None
          and any(ref.get('source_ref',{}).get('notice_locators') for ref in active['JKP153:cash_at']['used']),
          'known_before_cutoff_notice_preserves_field_uncertainty')
    _,_,gap=test_case('gap')
    check(any(r['state']=='HELD' for s,r in gap.items() if s in {
          c['source_id'] for c in p['operator_cards'] if c['strict_four_quarters']}),
          'strict_four_quarters_keep_gap_held')

    alternate=dict(p,decision_at='2010-04-01T21:00:01+00:00')
    try:
        u.calculate_native(rt,alternate,d,'ARTIFICIAL','SHARADAR:101')
    except ValueError as failure:
        check(str(failure)=='D109_WRONG_SCORE_CACHE','cross_cutoff_cache_rejected')
    else:
        raise AssertionError('wrong score cache was reused')
    later_p = material(rt,out/'later','future')
    later_p['decision_at']=alternate['decision_at']
    later_pin=u.prepared_pins(later_p)
    later_reader=d92.PreparedReader(later_pin,lambda e:None,sum(f['bytes'] for f in later_pin))
    later_d=u.prepare(rt,later_p,later_reader,'ARTIFICIAL',1<<30)
    check(later_d.pruned_future.get('diagnostic_rows',0)==0 and
          any(r['filing']==date(2010,3,2) for r in later_d.diagnostics['SHARADAR:101']),
          'later_cutoff_reuses_raw_versions_but_rebuilds_selection')

    columnar=out/'columnar'
    columnar.mkdir()
    events=[]
    r=u.write_output(rt,p,d,'ARTIFICIAL',columnar,events.append)
    check(r['keys']==324 and len(r['buckets'])==2 and
          not any(x.name.endswith('.jsonl.gz') for x in columnar.rglob('*')),
          'two_buckets_324_keys_roundtrip_no_duplicate_raw_output')
    (columnar/'bucket=62.pending').mkdir()
    inspect=u.inspect_run(columnar)
    check(inspect['committed_keys']==324 and len(inspect['pending'])==1 and
          inspect['prepared_reads']==inspect['payloads_decoded']==0,'interrupted_bucket_inspection_without_reread')
    try:
        u.write_output(rt,p,d,'ARTIFICIAL',columnar,events.append)
    except ValueError as e:
        check(str(e)=='D109_EXCLUSIVE_BUCKET','blind_restart_cannot_rewrite_a_verified_bucket')
    else:
        raise AssertionError('existing commit was reopened')
    check(not body_opens,'zero_real_prepared_and_effect_reads')
    result=dict(status='D109_PUBLIC_TYPED_CROSS_DATE_AND_WRITER_CHECKS_PASS',pid=os.getpid(),
        checks=checks,keys=324,canonical_typed_sha256=r['typed_rows_sha256'],states=r['states'],
        real_prepared_opens=body_opens,actual_real_calculations=0,release_present=u.RELEASE_PATH.exists())
    d92.write_json(out/'summary.json',result)
    print('D109_PUBLIC',os.getpid(),len(checks),r['keys'],flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
