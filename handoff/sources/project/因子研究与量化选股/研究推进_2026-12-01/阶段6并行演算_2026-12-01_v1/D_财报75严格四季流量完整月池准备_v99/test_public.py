"""Exercise all 75 frozen flow operators through the real prepared-input interface."""
from collections import Counter
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from fractions import Fraction
import gzip
import json
import os
from pathlib import Path
import sys
from types import ModuleType

import pyarrow as pa

from flow import H,setup,bound


def calendar():
    day=date(2013,1,1)
    rows={}
    while day<=date(2021,2,1):
        if day.weekday()<5 and day not in (date(2020,12,25),date(2021,1,1)):
            rows[day]=datetime(day.year,day.month,day.day,21,tzinfo=timezone.utc)
        day+=timedelta(days=1)
    return rows


def amounts(y,q):
    t=y-2010
    return dict(assets=200+(y-2015)*20+q,assetsc=90+t+q,liabilitiesc=60+t+q,
        cor=50+5*t+q,depamor=3+t+q,ebit=10+t+q,ebitda=20+t+q,ebt=8+t+q,
        gp=300+t+q,intexp=2+q,inventory=20+(y-2015)*2+q,
        ncfcommon=3+t+q,ncfdebt=6+t+q,ncfdiv=-1-t-q,ncff=8+t+q,ncfo=8+2*t+q,
        opex=25+t+q,payables=25+(y-2015)*2+q,ppnenet=40+t+q,receivables=30+(y-2015)*3+q,
        revenue=100+10*t+q,rnd=4+t+q,sgna=16+t+q,taxexp=2+t+q,workingcapital=41+t+q)


def reports(case):
    md={1:(11,30),2:(2,28),3:(5,31),4:(8,31)}
    for y in range(2014,2021):
        ar=amounts(y,4)
        ar.update(assets=1000,ebitda=400,ebt=300,taxexp=90,revenue=500,cor=250,ncfo=225)
        r=date(y,8,31) if case=='annual_tie' else date(y,7,31)
        yield 'ARY',r,date(y,10,12),f'{y}-FY',{k:Decimal(v) for k,v in ar.items()},set()
        for q,(m,d) in md.items():
            if y==2020 and q==2 and case=='missing_q2':
                continue
            r=date(y-(q==1),m,d)
            if y==2020 and q==2 and case=='fiscal_shift':
                r=date(2020,1,31)
            f=r+timedelta(days=25)
            v={k:Decimal(v) for k,v in amounts(y,q).items()}
            bad=set()
            if y==2020 and q==3:
                if case=='q4_ytd':
                    v['ncfo']=None
                if case=='quarter_gp_proxy':
                    bad.add('gp')
            yield 'ARQ',r,f,f'{y}-Q{q}',v,bad
            if y==2020 and q==4 and case in ('future_revision','bad_visible'):
                d=date(2021,1,6) if case=='future_revision' else date(2020,12,22)
                yield 'ARQ',r,d,f'{y}-Q{q}',dict(v,ncfo=Decimal('999')),{'ncfo'} if case=='bad_visible' else set()


def fixture(b):
    shim=ModuleType('balance')
    shim.setup=setup
    old=sys.modules.get('balance')
    sys.modules['balance']=shim
    try:
        m=ModuleType('_d99_d96_art_fixture')
        m.__file__=b.fixture_pin['path']
        exec(compile(bound(b.fixture_pin),m.__file__,'exec'),m.__dict__)
    finally:
        if old is None:
            sys.modules.pop('balance')
        else:
            sys.modules['balance']=old
    m.reports=reports
    m.calendar=calendar
    return m.materialize


def main(dest):
    b=setup()
    protected={b.plan['reference_snapshot']['path']}
    protected.update(f['path'] for p in b.plan['prepared_reads']['parts'] for f in p['files'].values())
    attempts=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and (p:=os.fsdecode(args[0])) in protected:
            attempts.append(p)
            raise RuntimeError('D99_ARTIFICIAL_SCOPE_ONLY')
    sys.addaudithook(audit)
    dest.mkdir()
    stack=b.stack(b.plan)
    make=fixture(b)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    checks=[]
    cases={}
    def check(ok,name):
        assert ok,name
        checks.append(name)
    def run(case):
        p=make(b,dest/(case+'_input'),case)
        pins=[p['reference_snapshot'],*p['prepared_reads']['parts'][0]['files'].values()]
        events=[]
        reader=b.d92.PreparedReader(pins,events.append,sum(z['bytes'] for z in pins))
        supply=b.load_pool(p,reader,stack,'ARTIFICIAL',1<<30)
        d=dest/(case+'_output')
        d.mkdir()
        commits,states,key_sha=b.bucket.execute_buckets(d,p,supply,stack,b.d92,'ARTIFICIAL',lambda _: None,
            b.bucket.Budget(d,p['prospective_caps'],b.d92))
        out=[]
        for c in commits:
            out.extend(json.loads(line) for line in gzip.decompress(
                b.bucket.pinned(b.bucket.obj(c)['payload'])).splitlines())
        assert len(out)==150 and len(reader.seen)==5 and len(events)==10
        assert all(r['actual_published_at'] is r['actual_available_at'] is None for r in out)
        check(all(r['state']=='HELD' for r in out if r['security_id']=='SHARADAR:303'),case+'_UNKNOWN_NATIVE')
        cases[case]=dict(states=states,output_keys=len(out),key_sha256=key_sha,synthetic_inputs=5)
        return {r['source_id'].rsplit(':',1)[-1]:r for r in out if r['security_id']=='SHARADAR:101'}
    x=run('base')
    independent={
       'ebitda_at':Fraction(130,304),'ebit_sale':Fraction(90,810),'gp_sale':Fraction(400,810),
       'saleq_gr1':Fraction(204,194)-1,'sale_gr1':Fraction(810,770)-1,
       'tax_pi':Fraction(58,82),'ocf_at':Fraction(122,304),'inv_turnover':Fraction(410,33),
       'inv_days':Fraction(365*33,410),'op_at':Fraction(130+66,304),
       'netis_at':Fraction(62+74,304),'opex_at':Fraction(410+150,304)}
    check(all(x[n]['state']=='FINITE' and Fraction(x[n]['raw_exact'])==v for n,v in independent.items()),
          'TWELVE_LITERAL_FRACTIONS')
    check(all(x[n]['details']['required_branches']==['ARQ'] for n in independent),'NEWER_QUARTER')
    check(all(v['state']=='FINITE' for v in x.values()),'ALL_75_FINITE_MAIN_PATH')
    check(x['inv_days']['unit_basis']=='DAYS' and x['inv_turnover']['unit_basis']!='DAYS','DISTINCT_DAYS_UNIT')
    qonly=run('missing_q2')
    check(qonly['ebitda_at']['state']=='HELD' and 'STRICT_FOUR_QUARTER' in qonly['ebitda_at']['reason'],
          'MISSING_INTERIOR_QUARTER')
    check(qonly['saleq_gr1']['raw_exact']==x['saleq_gr1']['raw_exact'],'SINGLE_QUARTER_EXPLICIT_EXCEPTION')
    changed=run('fiscal_shift')
    check(changed['ocf_at']['state']=='HELD' and 'STRICT_FOUR_QUARTER' in changed['ocf_at']['reason'],
          'REPORTED_FISCAL_YEAR_SHIFT_BLOCKS_AGGREGATE')
    q4=run('q4_ytd')
    check(q4['ocf_at']['state']=='HELD' and 'YTD_FALLBACK_UNBOUND' in q4['ocf_at']['reason'],
          'Q4_YTD_FALLBACK_NOT_SYNTHESIZED')
    corrected=run('bad_visible')
    check(corrected['ocf_at']['state']=='HELD' and 'REJECTED_QUALITY' in corrected['ocf_at']['reason']
          and corrected['ebitda_at']['raw_exact']==x['ebitda_at']['raw_exact'],
          'VISIBLE_BAD_VERSION_AND_FIELD_LOCALITY')
    future=run('future_revision')
    check(all((r['raw_exact'],r['state'],r['used'])==(future[n]['raw_exact'],future[n]['state'],future[n]['used'])
          for n,r in x.items()),'FUTURE_REVISION_NO_LOOKBACK')
    gp=run('quarter_gp_proxy')
    check(gp['gp_sale']['raw_exact']==x['gp_sale']['raw_exact'] and
          {r['field'] for r in gp['gp_sale']['used'] if r['field'] is not None}=={'cor','revenue'},
          'QUARTER_GP_COMPUTED_FROM_REVENUE_MINUS_COST')
    annual=run('annual_tie')
    check(annual['ebitda_at']['raw_exact']=='2/5' and annual['ebitda_at']['details']['required_branches']==['ARY']
          and annual['saleq_gr1']['raw_exact']==x['saleq_gr1']['raw_exact'],'ANNUAL_DIRECT_TIE_AND_QUARTER_EXCEPTION')
    assert not attempts and len(protected)==709
    b.d92.write_json(dest/'result.json',dict(status='D99_ALL75_ARTIFICIAL_KERNEL_PATHS_PASS',pid=os.getpid(),
      checks=checks,artificial_cases=cases,independent_fractions={k:str(v) for k,v in independent.items()},
      real_opens=attempts,protected_real_paths=len(protected),formula_real_runs=0,labels_effects=0))
    print('D99_ARTIFICIAL',os.getpid(),len(checks),sum(c['output_keys'] for c in cases.values()),flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
