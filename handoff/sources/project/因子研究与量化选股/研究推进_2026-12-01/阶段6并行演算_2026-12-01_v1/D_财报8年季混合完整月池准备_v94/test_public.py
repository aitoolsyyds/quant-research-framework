"""Prepared-file synthetic cases for all eight accepted mixed-quarter kernels."""
from collections import Counter
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import gzip
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq

from mixed import H,adapt_stack,calculate_mixed,setup

ORD='parquet_physical_ordinal'


def calendar():
    d=date(2018,1,1)
    days={}
    while d<=date(2021,1,15):
        if d.weekday()<5:
            days[d]=datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
        d+=timedelta(days=1)
    return days


def fixture(b,child,*,gap=False,late=False,annual=True,ttm=False,too_late=False):
    d92=b.d92
    child.mkdir()
    cal=calendar()
    clist=sorted(cal)
    notes=[dict(snapshot_notice_native_id='SHARADAR:101',source_csv_record_number=9,
            source_fields=dict(filing_date='2022-05-01'))] if late else []
    ref=child/'reference.json.gz'
    ref.write_bytes(gzip.compress(d92.jsonline(dict(origin='REFERENCE_SNAPSHOT_ONLY',qualification_asserted=False,
                     report_catalog_complete=False,calendar=[(d.isoformat(),t.isoformat()) for d,t in cal.items()],
                     notices=dict(selected=notes))),mtime=0))
    specs=[
      ('ARQ','ARQ','2019-09-30','2020-05-20' if too_late else '2019-10-21','2019-Q3',
          dict(assets='80',revenue='200',rnd='10',cor='80',sgna='10',taxexp='4')),
      ('ARQ','ARQ','2020-03-31','2020-05-01','2020-Q1',dict(assets='77')),
      ('ARQ','ARQ','2020-09-30','2020-10-20','2020-Q3',
          dict(assets='120',revenue='300',rnd='20',sgna='30',cor='100',taxexp='24')),
      ('ARY','ARY','2019-06-30','2019-09-01','2019-FY',dict(assets='100'))]
    if annual:specs.append(('ARY','ARY','2020-06-30','2020-09-01','2020-FY',dict(assets=None)))
    if not gap:specs.append(('ARQ','ARQ','2020-06-30','2020-08-04','2020-Q2',dict(assets='100')))
    if late:specs.append(('ARQ','ARQ','2020-09-30','2021-01-06','2020-Q3',
           dict(assets='999',revenue='999',rnd='999',sgna='999',cor='999',taxexp='999')))
    if ttm:specs.append(('ART','ARQ','2020-06-30','2020-08-04','2020-Q2',dict(assets='400')))
    f=[];q=[];keys=[];context=[]
    for i,(typed,archival,report,filing,fy,values) in enumerate(specs):
        rd=date.fromisoformat(report);fd=date.fromisoformat(filing)
        amounts={n:Decimal(values.get(n,'17')) if values.get(n,'17') is not None else None
                 for n in b.plan['numeric_fields']}
        one=dict(amounts,**{ORD:i,'ticker':'SYNTHETIC','date':fd,'public_date':fd,'dimension':typed,
          'reportperiod':rd,'fiscalperiod':fy,'revision_state':'AR','history_use_restriction':0,
          'row_issue_mask':0,'native_security_id':101,'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
          'source_row_group':6,'source_row_offset':i})
        qu={n:0 for n in d92.report_quality_columns(b.plan['numeric_fields'])}
        qu[ORD]=i
        for n in b.plan['numeric_fields']:
            if one[n] is None:qu[n]=1
        key=dict(k0='SYNTHETIC',k1=archival,k2=filing,k3=report)
        match=typed==archival
        state='PRESERVED_'+typed if match else 'PRESERVED_KEY_CONFLICT'
        keys.append(dict(key,**{ORD:i,'d90_selection_state':state,'source_key_context_equal':match}))
        f.append(one);q.append(qu)
        clock=cal[next(d for d in clist if d>fd)] if match else None
        context.append({ORD:i,'report_origin':'ARTIFICIAL_TYPED_PREPARED_ONLY','selection_state':state,
         'actual_published_at':None,'actual_available_at':None,
         'research_assumed_available_at':clock.isoformat() if clock else None,
         'availability_model_status':'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION' if clock else 'AR_SOURCE_ROLE_NOT_ELIGIBLE',
         'qualification_asserted':False,'report_catalog_complete':False,'decoded_native_id':'SHARADAR:101',
         'source_key_context_equal':match,'source_key_locator':dict(key,part_id='ARTIFICIAL_OSAP8'),
         'candidate_native_states':[dict(requested_native_id='SHARADAR:101',current_snapshot_ticker_match=match,
            relation_state='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY' if match else 'HELD_FACT_AND_KEY_LEXEME_CONFLICT',
            snapshot_currency='CAD' if match else None,snapshot_cik_candidate=None)]})
    t=pa.Table.from_pylist(f)
    for n in b.plan['numeric_fields']:
        t=t.set_column(t.schema.get_field_index(n),n,pa.array([r[n] for r in f],pa.decimal256(76,18)))
    artifacts={}
    for name,tab in (('facts',t),('quality',pa.Table.from_pylist(q)),('keys',pa.Table.from_pylist(keys))):
        path=child/(name+'.parquet')
        pq.write_table(tab,path)
        artifacts[name]=d92.raw_pin(path)[0]
    path=child/'report_context.jsonl.gz'
    path.write_bytes(gzip.compress(b''.join(d92.jsonline(r) for r in context),mtime=0))
    artifacts['report_context']=d92.raw_pin(path)[0]
    return dict(b.plan,targets=['SHARADAR:101','SHARADAR:303'],reference_snapshot=d92.raw_pin(ref)[0],
          prepared_reads=dict(parts=[dict(part_id='ARTIFICIAL_OSAP8',rows=len(f),files=artifacts)]))


def main():
    b=setup()
    k=adapt_stack(b,b.plan)
    d92=b.d92
    root=H/f'artificial_cases_{os.getpid()}'
    root.mkdir()
    cases={}
    checks=[]
    def check(ok,name):
        assert ok,name
        checks.append(name)
    def work(name,**opts):
        p=fixture(b,root/name,**opts)
        pins=[p['reference_snapshot'],*p['prepared_reads']['parts'][0]['files'].values()]
        events=[]
        r=d92.PreparedReader(pins,events.append,sum(p['bytes'] for p in pins))
        supply=b.ns['load_pool'](p,r,k,'ARTIFICIAL',2<<30)
        out=root/(name+'_buckets');out.mkdir()
        events_out=[]
        commits,states,_=b.bucket.execute_buckets(out,p,supply,k,d92,'ARTIFICIAL',events_out.append,
             b.bucket.Budget(out,b.plan['prospective_caps'],d92),
             calculation=lambda pp,kk,dd,origin,emit:calculate_mixed(pp,kk,dd,origin,emit,d92))
        rows={}
        for c in commits:
            payload=b.bucket.obj(c)['payload']
            for line in gzip.decompress(b.bucket.pinned(payload)).splitlines():
                n=json.loads(line)
                rows[n['source_id'].split(':')[-1],n['security_id']]=n
        assert len(rows)==16 and len(commits)==2 and len(r.seen)==5 and len(events)==10
        cases[name]=dict(keys=len(rows),states=states,artificial_inputs=len(r.seen))
        return rows
    raw=work('baseline')
    literal=dict(AssetGrowth_q='1/2',CapTurnover_q='3',ChTax='1/5',GPlag_q='2',OPLeverage_q='13/12',
                 OperProfRDLagAT_q='19/10',rd_sale_q='1/20',sgr_q='1/2')
    check(all(raw[n,'SHARADAR:101']['raw_exact']==v for n,v in literal.items()),
          'INDEPENDENT_EIGHT_LITERAL_FRACTIONS')
    for n in literal:
        check(raw[n,'SHARADAR:303']['state']=='HELD','UNPROVED_CATALOG_KEY_RETAINED_'+n)
    tax=raw['ChTax','SHARADAR:101']
    refs=tax['used']
    check(sum(x.get('requested_field')=='ROW_MEMBERSHIP_ONLY' and x.get('field') is None for x in refs)==1
          and sum(x.get('requested_field')=='assets' and x.get('requested_calendar_lag')==12 for x in refs)==1,
          'CHTAX_CURRENT_ANNUAL_MEMBERSHIP_ONLY_WITH_NULL_CURRENT_ASSET')
    sham=work('missing_annual',annual=False)
    check(sham['ChTax','SHARADAR:101']['state']!='FINITE'
          and all(sham[n,'SHARADAR:101']['raw_exact']==literal[n] for n in literal if n!='ChTax'),
          'MISSING_ARY_REPORT_DOES_NOT_BLOCK_SEVEN_QUARTER_ONLY')
    late=work('future_revision',late=True)
    check(all((raw[n]['raw_exact'],raw[n]['state'],raw[n]['used'])==
              (late[n]['raw_exact'],late[n]['state'],late[n]['used']) for n in raw),
          'LATE_QUARTER_REVISION_AND_KNOWN_FUTURE_NOTICE_NO_LOOKBACK')
    broken=work('missing_quarter',gap=True)
    check(all(broken[n,'SHARADAR:101']['state']=='HELD' and
              'NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED' in broken[n,'SHARADAR:101']['reason']
              for n in ('GPlag_q','CapTurnover_q','OperProfRDLagAT_q'))
          and broken['AssetGrowth_q','SHARADAR:101']['raw_exact']=='1/2',
          'EXACT_LAG_3_GAP_NO_COMPRESSION_LAG_12_INDEPENDENT')
    broken=work('ttm_is_not_quarter',gap=True,ttm=True)
    check(all(broken[n,'SHARADAR:101']['state']!='FINITE' for n in ('GPlag_q','CapTurnover_q'))
          and all(x.get('dimension')!='ART' for r in broken.values() for x in r['used']),
          'TTM_CONFLICT_NEVER_NUMERIC_QUARTER_OR_DIVIDED4')
    proxy=work('filing_delay_over_six',too_late=True)
    check(all(proxy[n,'SHARADAR:101']['state']=='HELD' for n in ('sgr_q','AssetGrowth_q','ChTax')),
          'LATE_PROXY_FILING_GT6_MONTHS_EXCLUDED_NOT_BACKDATED')
    check(all(r['actual_published_at'] is r['actual_available_at'] is None for r in raw.values()),
          'ACTUAL_PUBLICATION_UNKNOWN_AND_EXACT_CLOCK')
    d92.write_json(H/'artificial_result.json',dict(status='D94_PUBLIC_PREPARED_LOADER_TO_ALL8_KERNELS_ARTIFICIAL_PASS',
       pid=os.getpid(),checks=checks,independent_fixture_literals=literal,public_cases=cases,
       real_financial_body_opens=0,financial_formula_real=0,labels_effects=0))
    print('D94_PUBLIC_PASS',os.getpid(),len(checks),len(cases),flush=True)

if __name__=='__main__':
    main()
