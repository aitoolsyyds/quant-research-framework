"""Artificial quarter-window, precision and revision tests for the four frozen kernels."""
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
import gzip
import json
import os
from pathlib import Path
import sys
from types import ModuleType

import pyarrow as pa

from statistics_lane import H,bound,setup


def calendar():
    d=date(2013,1,1)
    out={}
    while d<=date(2021,2,1):
        if d.weekday()<5 and d not in (date(2020,12,25),date(2021,1,1)):
            out[d]=datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
        d+=timedelta(days=1)
    return out


def reports(case):
    md={1:(11,30),2:(2,28),3:(5,31),4:(8,31)}
    first=2018 if case=='short' else 2017 if case in ('min_count','min_n','too_few_pairs','min_surprise') else 2015 if case=='min_annual' else 2014
    for year in range(first,2021):
        j=year-2015
        a=dict(assets=1000,cor=250,gp=200,ncfo=100,revenue=500)
        if case not in ('min_count','min_n','too_few_pairs','min_surprise'):
            yield 'ARY',date(year,7,31),date(year,10,12),f'{year}-FY',{k:Decimal(v) for k,v in a.items()},set()
        for q,(m,d) in md.items():
            if case=='min_annual' or (case=='min_surprise' and year==2017 and q<4):
                continue
            if case=='missing_quarter' and year==2020 and q==2:
                continue
            rp=date(year-(q==1),m,d)
            filing=rp+timedelta(days=25)
            sales=Decimal(200+20*j+2*q+(j*j if case!='constant' else 0))
            cor=sales/(2 if year==2015 else 4)
            assets=Decimal(200+20*j+q)
            ncfo=sales*Decimal('.1' if case=='constant' or q%2 else '.3')
            if case in ('min_n','too_few_pairs') and (year<2019 or (case=='too_few_pairs' and year==2019 and q==1)):
                sales=None
                ncfo=None
            if case=='zero_current' and year==2020:
                sales=Decimal(0)
            v=dict(assets=assets,cor=cor,gp=Decimal(17),ncfo=ncfo,revenue=sales)
            yield 'ARQ',rp,filing,f'{year}-Q{q}',v,set()
            if year==2020 and q==4:
                if case=='same_month_conflict':
                    yield 'ARQ',date(2020,8,30),filing,f'{year}-Q{q}',v,set()
                if case in ('future','bad_visible'):
                    day=date(2021,1,6) if case=='future' else date(2020,12,22)
                    yield 'ARQ',rp,day,f'{year}-Q{q}',dict(v,revenue=Decimal(999)),{'revenue'}


def fixture(b):
    shim=ModuleType('balance')
    shim.setup=setup
    old=sys.modules.get('balance')
    sys.modules['balance']=shim
    try:
        m=ModuleType('_d102_d96_fixture')
        m.__file__=b.fixture_pin['path']
        exec(compile(bound(b.fixture_pin),m.__file__,'exec'),m.__dict__)
    finally:
        if old is None:sys.modules.pop('balance')
        else:sys.modules['balance']=old
    m.reports=reports
    m.calendar=calendar
    return m.materialize


def decimal(raw):
    v=Fraction(raw)
    return Decimal(v.numerator)/Decimal(v.denominator)


def main(dest):
    b=setup()
    blocked={b.plan['reference_snapshot']['path']}
    blocked.update(x['path'] for p in b.plan['prepared_reads']['parts'] for x in p['files'].values())
    consumer=b.independent_input_interface(b.plan)
    blocked.update(consumer[x]['path'] for x in ('rows','reference'))
    attempts=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in blocked:
            attempts.append(os.fsdecode(args[0]))
            raise RuntimeError('D102_PUBLIC_ONLY')
    sys.addaudithook(audit)
    dest.mkdir()
    stack=b.stack(b.plan)
    make=fixture(b)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    checks=[]
    cases={}
    def check(ok,label):
        assert ok,label
        checks.append(label)
    def run(case):
        p=make(b,dest/(case+'_input'),case)
        pins=[p['reference_snapshot'],*p['prepared_reads']['parts'][0]['files'].values()]
        events=[]
        reader=b.d92.PreparedReader(pins,events.append,sum(x['bytes'] for x in pins))
        data=b.load_pool(p,reader,stack,'ARTIFICIAL',1<<30)
        out=dest/(case+'_output')
        out.mkdir()
        commits,states,digest=b.bucket.execute_buckets(out,p,data,stack,b.d92,'ARTIFICIAL',lambda _:None,
            b.bucket.Budget(out,p['prospective_caps'],b.d92))
        rows=[]
        for c in commits:
            payload=b.bucket.obj(c)['payload']
            rows.extend(map(json.loads,gzip.decompress(b.bucket.pinned(payload)).splitlines()))
        assert len(rows)==8 and len(reader.seen)==5 and len(events)==10
        assert all(r['actual_published_at'] is r['actual_available_at'] is None for r in rows)
        cases[case]=dict(states=states,keys=len(rows),key_sha=digest)
        return {x['source_id'].rsplit(':',1)[-1]:x for x in rows if x['security_id']=='SHARADAR:101'}
    base=run('base')
    gpoa=Fraction(990,304)-Fraction(410,204)
    check(base['gmar_ch5']['raw_exact']=='1/4' and Fraction(base['gpoa_ch5']['raw_exact'])==gpoa,
          'TWO_INDEPENDENT_FIVE_YEAR_FRACTIONS')
    with localcontext() as dc:
        dc.prec=100
        sd=(Decimal(4)/375).sqrt()
        su=Decimal('1.5')/Decimal(2).sqrt()
        check(abs(decimal(base['ocfq_saleq_std']['raw_exact'])-sd)<Decimal('1e-77'),
              'INDEPENDENT_DDOF1_16_PAIRS')
        check(abs(decimal(base['saleq_su']['raw_exact'])-su)<Decimal('1e-77'),
              'INDEPENDENT_DDOF1_SURPRISE_8_DELTAS')
    check(base['ocfq_saleq_std']['details']['branches']['ARY']['state']=='SOURCE_NULL'
          and base['saleq_su']['details']['branches']['ARY']['state']=='SOURCE_NULL','ANNUAL_STATISTICS_EXPLICIT_NULL')
    early=run('short')
    check(all(r['state']=='HELD' and 'CACHE_CALENDAR_HISTORY_NOT_ABOVE_' in r['reason'] for r in early.values()),
          'SHORTEST_HISTORY_HOLDS_BEFORE_WINDOW')
    minimum=run('min_count')
    check(minimum['ocfq_saleq_std']['raw_exact']==base['ocfq_saleq_std']['raw_exact'],
          'EXACT_46_MONTHS_ON_16_QUARTER_GRID')
    shortest_surprise=run('min_surprise')
    check(shortest_surprise['saleq_su']['raw_exact']==base['saleq_su']['raw_exact'],
          'EXACT_37_MONTHS_FOR_SALES_SURPRISE')
    shortest_annual=run('min_annual')
    check(all(shortest_annual[f]['raw_exact']=='0' and
              shortest_annual[f]['details']['required_branches']==['ARY'] for f in ('gmar_ch5','gpoa_ch5')),
          'EXACT_61_MONTHS_WITH_TWO_VALID_ANNUAL_ENDPOINTS')
    n=run('min_n')
    with localcontext() as dc:
        dc.prec=100
        check(abs(decimal(n['ocfq_saleq_std']['raw_exact'])-(Decimal(2)/175).sqrt())<Decimal('1e-77'),
              'EXACTLY_8_PAIRS_PASS_WITH_SAMPLE_VARIANCE')
    nfail=run('too_few_pairs')
    check(nfail['ocfq_saleq_std']['state']=='SOURCE_NULL' and
          'N_LT8' in nfail['ocfq_saleq_std']['reason'],'SEVEN_PAIRS_SOURCE_NULL')
    missing=run('missing_quarter')
    check(missing['gmar_ch5']['state']=='HELD' and 'STRICT_FOUR_QUARTER' in missing['gmar_ch5']['reason']
          and missing['ocfq_saleq_std']['state']=='FINITE','FOUR_QUARTER_GAP_VERSUS_SINGLE_QUARTER_TOLERANCE')
    bad=run('same_month_conflict')
    check(all(r['state']=='HELD' and r['reason']=='CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH' for r in bad.values()),
          'SAME_MONTH_AMBIGUITY_HOLDS')
    constant=run('constant')
    check(constant['ocfq_saleq_std']['raw_exact']=='0' and
          constant['saleq_su']['state']=='SOURCE_NULL' and 'SD_ZERO' in constant['saleq_su']['reason'],
          'CONSTANT_STD_ZERO_AND_SURPRISE_NULL')
    zero=run('zero_current')
    check(zero['gmar_ch5']['details']['branches']['ARQ']['state']=='SOURCE_NULL' and
          'DEN_NOT_POSITIVE' in zero['gmar_ch5']['details']['branches']['ARQ']['reason'],
          'CURRENT_ZERO_DENOMINATOR')
    later=run('future')
    check(all((r['raw_exact'],r['used'],r['state'])==(later[n]['raw_exact'],later[n]['used'],later[n]['state'])
              for n,r in base.items()),'FUTURE_REVISION_NO_LOOKBACK')
    late_bad=run('bad_visible')
    check(all(r['state']=='HELD' and 'REJECTED_QUALITY' in r['reason'] for r in late_bad.values()),
          'VISIBLE_BAD_INPUT_NO_OLDER_SUCCESS')
    b.d92.write_json(dest/'result.json',dict(status='D102_FOUR_STATISTICS_PUBLIC_PATH_PASS',pid=os.getpid(),
      checks=checks,cases=cases,baseline_independent=dict(gmar_ch5='1/4',gpoa_ch5=str(gpoa),
      ocfq_saleq_std='sqrt(4/375)',saleq_su='1.5/sqrt(2)'),watched_paths=len(blocked),real_body_opens=attempts,
      real_formula_calls=0,effects=0))
    print('D102_TEST',os.getpid(),len(checks),sum(x['keys'] for x in cases.values()),flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
