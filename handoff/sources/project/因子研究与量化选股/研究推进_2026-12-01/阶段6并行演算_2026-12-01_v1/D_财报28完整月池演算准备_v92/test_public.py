"""Exact prepared loader to production D60/D51 numerical stack using only artificial files."""
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import gzip
import json
import os
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from runner import H,ORD,PreparedReader,calculate_pool,jsonline,load_pool,raw_pin,report_quality_columns,write_json


def days():
    now=date(2015,1,1)
    d={}
    while now<=date(2021,1,15):
        if now.weekday()<5:
            d[now]=datetime(now.year,now.month,now.day,21,tzinfo=timezone.utc)
        now+=timedelta(days=1)
    return d


def synthetic(plan,root,*,append_future=False,notice=None):
    root.mkdir()
    sessions=days()
    native1,native2,native3='SHARADAR:101','SHARADAR:202','SHARADAR:303'
    notes=[] if notice is None else [dict(snapshot_notice_native_id=native1,source_csv_record_number=92,
                                           source_fields=dict(filing_date=notice))]
    reference=root/'reference.json.gz'
    reference.write_bytes(gzip.compress(jsonline(dict(origin='REFERENCE_SNAPSHOT_ONLY',qualification_asserted=False,
            report_catalog_complete=False,calendar=[[d.isoformat(),t.isoformat()] for d,t in sessions.items()],
            notices=dict(selected=notes))),mtime=0))
    reports=[]
    for year in range(2016,2021):
        for sid in (101,202):
            reports.append((sid,year,date(year,9,14),False))
    if append_future:
        reports.append((101,2020,date(2021,1,6),True))
    f=[];q=[];ks=[];ctx=[]
    for i,(sid,y,filing,revision) in enumerate(reports):
        dim='ARY'
        rp=date(y,6,30)  # Noncalendar fiscal year.
        name='SYNTH'+str(sid)
        row={a:Decimal('10.25') for a in plan['numeric_fields']}
        row.update(assets=Decimal(100+(20 if y==2020 else 0)),cor=Decimal(100),
                   revenue=Decimal(300) if sid==101 else None,
                   cashneq=Decimal(0),rnd=None,assetsc=Decimal(20),liabilitiesc=Decimal(10))
        if revision:
            row.update(revenue=Decimal(999),assets=Decimal(999))
        raw=dict(row,**{ORD:i,'ticker':name,'dimension':dim,'date':filing,'reportperiod':rp,
               'fiscalperiod':str(y)+'-FY','public_date':filing,'revision_state':'AR','history_use_restriction':0,
               'row_issue_mask':0,'native_security_id':sid,'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
               'source_row_group':12,'source_row_offset':i})
        qual={k:0 for k in report_quality_columns(plan['numeric_fields'])}
        qual[ORD]=i
        for k in plan['numeric_fields']:
            if raw[k] is None:qual[k]=1
        clock=sessions[min(d for d in sessions if d>filing)]
        key=dict(k0=name,k1=dim,k2=filing.isoformat(),k3=rp.isoformat())
        label='PRESERVED_ARY'
        keys=dict(key,**{ORD:i,'d90_selection_state':label,'source_key_context_equal':True})
        nat='SHARADAR:'+str(sid)
        evidence={ORD:i,'selection_state':label,'report_origin':'ARTIFICIAL_TYPED_PREPARED_ONLY',
          'qualification_asserted':False,'report_catalog_complete':False,'actual_published_at':None,'actual_available_at':None,
          'research_assumed_available_at':clock.isoformat(),'availability_model_status':'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION',
          'decoded_native_id':nat,'source_key_context_equal':True,'source_key_locator':dict(key,part_id='ARTIFICIAL_PART'),
          'candidate_native_states':[dict(requested_native_id=nat,
               relation_state='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY',
               current_snapshot_ticker_match=True,snapshot_currency='CAD',snapshot_cik_candidate='ARTIFICIAL_CIK')]}
        f.append(raw);q.append(qual);ks.append(keys);ctx.append(evidence)
    facts=pa.Table.from_pylist(f)
    for x in plan['numeric_fields']:
        facts=facts.set_column(facts.schema.get_field_index(x),x,pa.array([r[x] for r in f],pa.decimal256(76,18)))
    paths={}
    for name,t in (('facts',facts),('quality',pa.Table.from_pylist(q)),('keys',pa.Table.from_pylist(ks))):
        p=root/(name+'.parquet')
        pq.write_table(t,p)
        paths[name]=raw_pin(p)[0]
    p=root/'context.jsonl.gz'
    p.write_bytes(gzip.compress(b''.join(map(jsonline,ctx)),mtime=0))
    paths['report_context']=raw_pin(p)[0]
    return dict(plan,targets=[native1,native2,native3],reference_snapshot=raw_pin(reference)[0],
                prepared_reads=dict(parts=[dict(part_id='ARTIFICIAL_PART',rows=len(ks),files=paths)]))


def go(plan,k):
    top=H/('public_fixture_'+str(os.getpid()))
    top.mkdir()
    all_checks=[]
    def check(ok,name):
        assert ok,name
        all_checks.append(name)
    def activate(case,**opts):
        fixture=synthetic(plan,top/case,**opts)
        pins=[fixture['reference_snapshot'],*fixture['prepared_reads']['parts'][0]['files'].values()]
        events=[]
        reader=PreparedReader(pins,events.append,sum(p['bytes'] for p in pins))
        p=load_pool(fixture,reader,k,'ARTIFICIAL',2<<30)
        rows=[]
        states=calculate_pool(fixture,k,p,'ARTIFICIAL',lambda sid,out:rows.extend(out))
        assert len(rows)==84 and len(reader.seen)==5 and len(events)==10
        assert set(x['origin'] for x in rows)=={'ARTIFICIAL'} and sum(states.values())==84
        return {(x['source_id'].split(':')[-1],x['security_id']):x for x in rows},states
    a,counts=activate('literal')
    g=a['GPlag','SHARADAR:101']
    growth=a['AssetGrowth','SHARADAR:101']
    check(g['state']=='FINITE' and g['raw_exact']=='2'
          and growth['state']=='FINITE' and growth['raw_exact']=='1/5',
          'INDEPENDENT_FRACTIONS_GPLAG_2_AND_ASSET_GROWTH_1_OVER_5')
    check(all(x['source_version'] and x['project_version'] and x['unit_basis']=='DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO'
              and x['actual_available_at'] is x['actual_published_at'] is None for x in a.values()),
          'ALL28_KERNELS_REACHED_AND_EXACT_OUTPUT_ENVELOPES')
    check(a['GPlag','SHARADAR:202']['state']=='SOURCE_NULL' and a['GPlag','SHARADAR:202']['raw_exact'] is None,
          'SOURCE_NULL_FIELD_STAYS_SOURCE_NULL')
    miss=[x for x in a.values() if x['security_id']=='SHARADAR:303']
    check(len(miss)==28 and all(x['state']=='HELD' and x['reason']=='NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED'
                                for x in miss),'ABSENT_CATALOG_HELD_ALL_28_KEYS')
    late,_=activate('future',append_future=True,notice='2021-12-31')
    check(all((a[x]['state'],a[x]['raw_exact'],a[x]['used'])==
             (late[x]['state'],late[x]['raw_exact'],late[x]['used']) for x in a),
          'FUTURE_FILING_AND_UNMAPPED_FUTURE_NOTICE_LEAVE_ALL_EARLIER_KEYS_UNCHANGED')
    unknown,_=activate('unknown_notice',notice='UNKNOWN')
    check(unknown['GPlag','SHARADAR:101']['state']=='HELD' and
          unknown['GPlag','SHARADAR:202']['state']=='SOURCE_NULL',
          'UNTIMED_NOTICE_HELD_LOCALLY_NO_CROSS_NATIVE_EFFECT')
    mapped,_=activate('mapped_notice',notice='2020-11-01')
    check(mapped['GPlag','SHARADAR:101']['state']=='HELD' and
          any('D55:NOTICE:92' in x['source_ref']['notice_locators'] for x in mapped['GPlag','SHARADAR:101']['used']),
          'KNOWN_MAPPED_NOTICE_PRIOR_FIELD_HELD_WITH_LOCATOR')
    check(g['signal_available_at']=='2021-01-04T21:00:01+00:00' and
          g['latest_input_available_at']<=g['signal_available_at'],
          'EXACT_NEXT_SESSION_DECISION_CLOCK_DEPENDENCY_BOUND')
    write_json(H/'artificial_result.json',dict(status='D92_PREPARED_LOADER_TO_REAL_PRODUCTION_KERNEL_ARTIFICIAL_ONLY_PASS',
        pid=os.getpid(),checks=all_checks,scoped_outputs_in_each_fixture=len(a),fixtures=4,
        distinct_sources=len(plan['sources']),states=counts,prepared_real_financial_payload_reads=0,
        real_formula_calls=0,future_label_or_effect_calls=0,uses_D60_exact_input_binding_and_D51_selector=True))
    print('D92_PUBLIC_PASS',os.getpid(),len(all_checks),counts,flush=True)
