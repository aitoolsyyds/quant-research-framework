"""Exercise the frozen typed loader and all 47 registered artificial calls."""
from collections import Counter
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import gzip
import json
import os
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from balance import setup

ORD='parquet_physical_ordinal'
QUARTER=dict(assets=200,assetsc=130,cashneq=20,intangibles=7,inventory=30,investmentsc=16,
    investmentsnc=12,liabilities=80,liabilitiesc=50,payables=14,ppnenet=40,receivables=25,workingcapital=None)
ANNUAL=dict(QUARTER,assets=400,cashneq=80,assetsc=180,inventory=48,liabilities=120,liabilitiesc=70)
LITERALS={'cash_at':'1/10','inv_act':'3/13','rec_act':'5/26','at_gr1':'1','at_gr3':'3',
    'ap_gr3a':'21/400','fna_gr1a':'7/100','oa_gr1a':'21/50','nwc_at':'2/5','aliq_at':'67/50','ca_cl':'13/5'}


def calendar():
    d=date(2016,12,1)
    days={}
    while d<=date(2021,2,1):
        if d.weekday()<5 and d not in (date(2020,12,25),date(2021,1,1)):
            days[d]=datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
        d+=timedelta(days=1)
    return days


def reports(case):
    for dim,now in (('ARY',ANNUAL),('ARQ',QUARTER)):
        if case=='quarter_only' and dim=='ARY':
            continue
        month='08-31' if dim=='ARQ' or case=='tie' else '07-31'
        for year,divisor in ((2017,4),(2019,2),(2020,1)):
            rp=date.fromisoformat(f'{year}-{month}')
            if dim=='ARQ' and year!=2020 and case=='gap':
                rp=date(year,7,31)
            filing=date(year,10,12)
            label=f'{year}-'+('FY' if dim=='ARY' else 'Q3')
            values={f:Decimal(x)/divisor if x is not None else None for f,x in now.items()}
            if year==2020 and dim=='ARQ' and case=='raw_vs_helper':
                values['assetsc']=None
            if case=='denominators':
                values['liabilities']=-values['liabilities']
                values['liabilitiesc']=-values['liabilitiesc']
            yield dim,rp,filing,label,values,set()
            if dim=='ARQ' and year==2020 and case in ('future','late_bad'):
                later=date(2021,1,6) if case=='future' else date(2020,12,22)
                yield dim,rp,later,label,dict(values,assets=Decimal('999')),{'assets'} if case=='late_bad' else set()


def materialize(b,dest,case):
    dest.mkdir()
    days=calendar()
    ref=dest/'reference.json.gz'
    ref.write_bytes(gzip.compress(b.d92.jsonline(dict(origin='REFERENCE_SNAPSHOT_ONLY',
        qualification_asserted=False,report_catalog_complete=False,
        calendar=[(d.isoformat(),c.isoformat()) for d,c in days.items()],notices=dict(selected=[]))),mtime=0))
    facts=[];quality=[];keys=[];contexts=[]
    for i,(dim,rp,filing,label,amounts,bad) in enumerate(reports(case)):
        k=dict(k0='SYNTHETIC',k1=dim,k2=filing.isoformat(),k3=rp.isoformat())
        state='PRESERVED_'+dim
        keys.append(dict(k,**{ORD:i,'d90_selection_state':state,'source_key_context_equal':True}))
        facts.append(dict(amounts,**{ORD:i,'ticker':'SYNTHETIC','date':filing,'public_date':filing,
            'dimension':dim,'reportperiod':rp,'fiscalperiod':label,'revision_state':'AR',
            'history_use_restriction':0,'row_issue_mask':0,'native_security_id':101,
            'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME','source_row_group':7,'source_row_offset':i}))
        q={n:0 for n in b.d92.report_quality_columns(b.plan['numeric_fields'])}
        q[ORD]=i
        for n,value in amounts.items():
            q[n]=int(value is None)
            q['domain__'+n]=int(n in bad)
        quality.append(q)
        clk=days[next(x for x in days if x>filing)]
        contexts.append({ORD:i,'report_origin':'ARTIFICIAL_TYPED_PREPARED_ONLY','selection_state':state,
          'actual_published_at':None,'actual_available_at':None,'research_assumed_available_at':clk.isoformat(),
          'availability_model_status':'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION',
          'qualification_asserted':False,'report_catalog_complete':False,'decoded_native_id':'SHARADAR:101',
          'source_key_context_equal':True,'source_key_locator':dict(k,part_id='ARTIFICIAL_JKP47'),
          'candidate_native_states':[dict(requested_native_id='SHARADAR:101',current_snapshot_ticker_match=True,
              relation_state='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY',
              snapshot_currency='CAD',snapshot_cik_candidate=None)]})
    table=pa.Table.from_pylist(facts)
    for field in b.plan['numeric_fields']:
        table=table.set_column(table.schema.get_field_index(field),field,
              pa.array([r[field] for r in facts],type=pa.decimal256(76,18)))
    pins={}
    for name,t in (('facts',table),('quality',pa.Table.from_pylist(quality)),('keys',pa.Table.from_pylist(keys))):
        p=dest/(name+'.parquet')
        pq.write_table(t,p)
        pins[name]=b.d92.raw_pin(p)[0]
    p=dest/'report_context.jsonl.gz'
    p.write_bytes(gzip.compress(b''.join(map(b.d92.jsonline,contexts)),mtime=0))
    pins['report_context']=b.d92.raw_pin(p)[0]
    return dict(b.plan,targets=['SHARADAR:101','SHARADAR:303'],reference_snapshot=b.d92.raw_pin(ref)[0],
        prepared_reads=dict(parts=[dict(part_id='ARTIFICIAL_JKP47',rows=len(facts),files=pins)]))


def main(dest):
    b=setup()
    stack=b.stack(b.plan)
    real_paths={b.plan['reference_snapshot']['path']}
    real_paths.update(r['path'] for p in b.plan['prepared_reads']['parts'] for r in p['files'].values())
    attempted=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and (p:=os.fsdecode(args[0])) in real_paths:
            attempted.append(p)
            raise RuntimeError('D96_PUBLIC_ONLY')
    sys.addaudithook(audit)
    dest.mkdir()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    cases={}
    checks=[]
    def check(ok,name):
        assert ok,name
        checks.append(name)
    def exercise(case):
        p=materialize(b,dest/(case+'_input'),case)
        pins=[p['reference_snapshot'],*p['prepared_reads']['parts'][0]['files'].values()]
        events=[]
        r=b.d92.PreparedReader(pins,events.append,sum(f['bytes'] for f in pins))
        data=b.load_pool(p,r,stack,'ARTIFICIAL',1<<30)
        out=dest/(case+'_output')
        out.mkdir()
        commits,states,kdigest=b.bucket.execute_buckets(out,p,data,stack,b.d92,'ARTIFICIAL',lambda _:None,
            b.bucket.Budget(out,p['prospective_caps'],b.d92))
        rows={}
        for c in commits:
            record=b.bucket.obj(c)
            for line in gzip.decompress(b.bucket.pinned(record['payload'])).splitlines():
                rr=json.loads(line)
                assert rr['actual_published_at'] is rr['actual_available_at'] is None
                rows[rr['source_id'].split(':')[-1],rr['security_id']]=rr
        assert len(rows)==94 and len(commits)==2 and len(r.seen)==5 and len(events)==10
        check(all(v['state']=='HELD' and v['raw_exact'] is None for (_,n),v in rows.items()
                  if n=='SHARADAR:303'),case+'_UNPROVED_NATIVE_NOT_SOURCE_NULL')
        b.d92.write_json(dest/(case+'_reads.json'),events)
        cases[case]=dict(keys=len(rows),data_files=len(r.seen),states=states,keys_sha256=kdigest)
        return {s:r for (s,n),r in rows.items() if n=='SHARADAR:101'}

    a=exercise('baseline')
    check(all(a[n]['raw_exact']==v for n,v in LITERALS.items()),'ELEVEN_INDEPENDENT_FRACTIONS')
    check(all(a[n]['details']['required_branches']==['ARQ'] for n in LITERALS),'FRESHER_QUARTER_BRANCH')
    check(all(r['latest_input_available_at']=='2021-01-04T21:00:00+00:00'
              for r in a.values() if r['state']=='FINITE'),'BOTH_CLOCKS_MODEL_AT_NEXT_CLOSE')
    alt=exercise('tie')
    check(alt['cash_at']['raw_exact']=='1/5' and alt['cash_at']['details']['required_branches']==['ARY'],
          'SAME_FISCAL_MONTH_FAVORS_NON_NULL_ANNUAL')
    fut=exercise('future')
    check(all((r['raw_exact'],r['state'],r['latest_input_available_at'],r['used'])==
              (fut[n]['raw_exact'],fut[n]['state'],fut[n]['latest_input_available_at'],fut[n]['used'])
              for n,r in a.items()),'FUTURE_REVISION_DOES_NOT_MUTATE_EARLY_VINTAGE')
    bad=exercise('late_bad')
    check(bad['cash_at']['state']=='HELD' and bad['cash_at']['raw_exact'] is None and
          any(v['domain']==1 for ref in bad['cash_at']['used'] for v in ref['source_ref'].get('used_versions',[])),
          'VISIBLE_BAD_FRESHER_QUARTER_BLOCKS_STALE_ANNUAL')
    check(bad['rec_act']['raw_exact']=='5/26','BAD_ASSETS_DO_NOT_POISON_RAW_ACT_RATIO')
    gap=exercise('gap')
    check(all(gap[n]['state']=='HELD' and gap[n]['raw_exact'] is None and 'CACHE_EXACT' in gap[n]['reason']
              for n in ('at_gr1','at_gr3','ap_gr3a')),'EXACT_LAG_12_AND_36_NO_REPORT_COMPRESSION')
    check(gap['cash_at']['raw_exact']=='1/10','NO_LAG_RATIO_INDEPENDENT')
    sh=exercise('raw_vs_helper')
    check(sh['rec_act']['details']['branches']['ARQ']['state']=='SOURCE_NULL' and
          sh['rec_act']['state']=='FINITE' and sh['ca_cl']['state']=='HELD','RAW_NULL_VERSUS_UNBOUND_CA_HELPER')
    div=exercise('denominators')
    check(div['cash_lt']['raw_exact']=='-1/4' and div['cash_cl']['state']=='SOURCE_NULL',
          'DISTINCT_NEGATIVE_DENOMINATOR_RULES')
    only=exercise('quarter_only')
    check(only['cash_at']['raw_exact']=='1/10' and only['cash_at']['details']['required_branches']==['ARQ'],
          'NATIVE_QUARTER_ONLY_BRANCH_REUSES_ADOPTED_FALLBACK')
    check(not attempted and len(real_paths)==709,'NO_REAL_PREPARED_PATH_OPENS')
    b.d92.write_json(dest/'artificial_result.json',dict(status='D96_ARTIFICIAL_LOADER_TO_47_KERNELS_PASS',
        pid=os.getpid(),checks=checks,public_cases=cases,literal_fractions=LITERALS,real_path_count=len(real_paths),
        real_input_open_attempts=attempted,threads=[pa.cpu_count(),pa.io_thread_count()],
        real_formula_calls=0,labels_effects=0))
    print('D96_PUBLIC',os.getpid(),len(checks),sum(x['keys'] for x in cases.values()),flush=True)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
