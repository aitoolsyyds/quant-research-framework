"""Entire new boundary on 14 artificial fields and physically guarded Parquet chunks."""
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
import io
import gzip
import os
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from build_plan import H, digest, load, write
from prepare_bucket import (START, END, a73_components, projection_components, check_footer,
                            read_bounded_group, audit_and_select, make_index, need, settings,
                            exact_reads, checked_release, exact_calendar, read_pin)
from prepare_atoms import cache_blocks, pool, with_market, inline_module


def fixture(p):
    test_date = date(2025,12,30)
    end_at=datetime(2026,1,2,21,tzinfo=timezone.utc)
    next_close=datetime(2025,12,31,21,tzinfo=timezone.utc)
    d=[date(1997,12,30),START,test_date,END,test_date,END,END,None,END,date(2026,1,2)]
    ids=[69,69,69,69,261,133,70,197,None,69]
    first_available=datetime(1998,1,2,21,tzinfo=timezone.utc)
    clocks=[None,first_available,next_close,end_at,next_close,None,end_at,None,end_at,None]
    x={f:pa.array([float(i+10) for i in range(10)],pa.float64()) for f in p.PRICES}
    x['volume']=pa.array([1.,-0.,0.,15.,30.,None,40.,2.,43.,44.],pa.float64())
    return pa.table(dict(ticker=['SYN']*len(d),date=pa.array(d,pa.date32()),permaticker=pa.array(ids,pa.int64()),
        source_row_id=pa.array(range(len(d)),pa.int64()),
        field_issue_mask=pa.array([0,0,1,16,0,0,0,0,0,0],pa.uint16()),
        lastupdated=pa.array([date(2026,2,2)]*len(d),pa.date32()),available_at=pa.array(clocks,p.UTC),
        **x,open=pa.array([100.,-0.,None,-1.,31.,15.,40.,20.,41.,42.],pa.float64())))


def main():
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--out',type=Path,default=H/'fixture')
    args=parser.parse_args()
    settings()
    out=args.out.resolve()
    need(out.parent==H and not out.exists(),'EXCLUSIVE_ARTIFICIAL_OUTPUT')
    out.mkdir()
    plan=json.loads((H/'market_plan.json').read_bytes())
    a,rx=a73_components(plan,out,2**20,2**20)
    c=rx.import_member('_d74_test_range',a.A66,'local_io.py')
    p,g2,desc,schema=projection_components(a,rx)
    g2.spec={'source_row_group_prefix':[0,5,10],'source':{'source_rows':10}}
    raw=fixture(p)
    cols=plan['columns']
    assert raw.column_names==cols and len(cols)==14
    sink=pa.BufferOutputStream()
    pq.write_table(raw,sink,row_group_size=5)
    data=sink.getvalue().to_pybytes()
    md, footer = c.parquet_footer(c.RangeFile(io.BytesIO(data),len(data),2**20,0))
    footprint=[]
    for i in range(2):
        f=md.row_group(i)
        footprint.append(dict(row_group=i,rows=f.num_rows,file_row_start=i*5,
            chunks={k:list(c.chunk(f,k,j,footer)) for j,k in enumerate(cols)}))
    meta=dict(pin=dict(row_groups=2,rows=10),source_identity=dict(footer_span=dict(start=footer,
         bytes=len(data)-8-footer,sha256=digest(data[footer:-8]))),groups=footprint)
    log=dict(footer_bytes=0,body_bytes=0,events=[])
    meter=a.open_meter(c,io.BytesIO(data),len(data),log)
    bad_args=(a.open_meter(c,io.BytesIO(data),len(data),dict(footer_bytes=0,body_bytes=0,events=[])),
              dict(meta,source_identity=dict(footer_span=dict(meta['source_identity']['footer_span'],sha256='0'*64))))
    checks=[]
    def check(flag,name):
        need(flag,name)
        checks.append(name)
    try:
        check_footer(c,*bad_args,cols)
    except ValueError as err:
        check(str(err)=='EXACT_PREBODY_FOOTER' and bad_args[0].record['body_bytes']==0,'BAD_FOOTER_PREBODY')
    else:
        raise AssertionError('bad footer accepted')
    md2,phys=check_footer(c,meter,meta,cols)
    check(a.schema_for_source(p,phys,cols)['open']=='double','EXACT14_SOURCE_SCHEMA')
    bogus = [dict(phase='body',offset=0,bytes=2),dict(phase='body',offset=0,bytes=2)]
    check(not exact_reads([(0,4)],bogus),'EQUAL_BYTES_DUPLICATE_REJECTED')
    counts=Counter()
    census=defaultdict(Counter)
    date_seen=defaultdict(set)
    ords=set()
    catalog={}
    facts=[]
    windows=defaultdict(list)
    calendar={START:datetime(1998,1,2,21,tzinfo=timezone.utc),
              date(2025,12,30):datetime(2025,12,31,21,tzinfo=timezone.utc),
              END:datetime(2026,1,2,21,tzinfo=timezone.utc)}
    with pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md2,pre_buffer=False) as reader:
        for o, g in enumerate(footprint):
            block=read_bounded_group(reader,meter,g,cols)
            check(block.equals(raw.slice(o*5,5)),f'RG_{o}_EXACT_PHYSICAL_READ')
            t,positions=audit_and_select(p,block,5,{69,133,197},census,counts)
            f=a.convert(p,g2,desc,schema,t,positions,o,g['file_row_start'])
            facts.append(f)
            a.classify(f,calendar,counts,date_seen,ords)
            dest=out/f'part{o}.parquet'
            case=a.write_native_groups(p,schema,f,dest,'ARTIFICIAL',o)
            catalog[o]=case['facts']|{'rows':case['rows']}
            for n,w in case['records'].items():
                windows[n].append(dict(w,source_group=o,path=str(dest),part_sha256=case['facts']['sha256']))
    ready=pa.concat_tables(facts)
    check(log['body_bytes']==sum(e-l for f in footprint for l,e,_ in f['chunks'].values()),'ALL28_EXACT_CHUNKS')
    check(ready['native_security_id'].to_pylist()==[69,69,69,261,133],'ALL_VALID_NATIVE_BARS_PROVIDER_ONLY_INCLUSIVE')
    check(counts['date_IN_RANGE']==7 and counts['date_BEFORE']==counts['date_AFTER']==counts['date_UNKNOWN_DATE']==1,'DATE_CENSUS')
    check(census[261]['PROVIDER_ONLY_OUTSIDE_A66:IN_RANGE']==1 and census[70]['WRONG_BUCKET:IN_RANGE']==1
          and census[None]['UNBOUND_NATIVE:IN_RANGE']==1 and census[197]['CANONICAL_A66:UNKNOWN_DATE']==1,'OFF_AXIS_AND_UNKNOWN_CENSUS')
    check(counts['unresolved_in_research_date_or_date_unknown']==3,'UNBOUND_IN_RANGE_NOT_SOURCE_ABSENCE')
    check(ready['source_row_id'].to_pylist()==ready['carrier_physical_ordinal'].to_pylist()==[1,2,3,4,5]
          and ready['carrier_row_offset'].to_pylist()==[1,2,3,4,0]
          and ready['original_row_group'].to_pylist()==[0,0,0,0,1]
          and ready['original_row_offset'].to_pylist()==[1,2,3,4,0], 'ROOT_AND_CARRIER_LOCATORS')
    check(ready['field_issue_mask'].to_pylist()==[0,1,16,0,0],'RAW_QUALITY_MASK')
    check(ready['open_domain_ready'].to_pylist()==[False,None,False,True,True]
           and ready['open_purpose_quality_ready'].to_pylist()==[True,False,True,True,True]
           and ready['close_purpose_quality_ready'].to_pylist()==[True]*5,
           'OPEN_LOCAL_BAD_NULL_AND_CLOSE_STAYS_READY')
    check(ready['volume'].to_pylist()==[-0.,0.,15.,30.,None]
          and np.signbit(ready['volume'][0].as_py())
          and ready['volume_domain_ready'].to_pylist()==[True,True,True,True,None]
          and ready['volume_purpose_quality_ready'].to_pylist()==[True,True,False,True,True],
           'VOLUME_SIGNED_ZERO_TRUE_NULL_AND_FIELD_MASK')
    check(ready['published_at'].null_count==ready['available_at'].null_count==5
          and ready['ordinary_observation_ready'].null_count==5
          and ready['assumed_available_at'][2].as_py()==calendar[END]
          and ready['assumed_available_at'][4].as_py() is None,
           'ACTUAL_NULL_NEXT_CLOSE_20260102_AND_UNKNOWN')
    check(counts['assumed_next_close_exact']==4 and counts['assumed_clock_unknown']==1,'SOURCE_CLOCK_MATCH_COUNTS')
    ix=make_index('ARTIFICIAL',{69,133,197},{69},counts,windows,footprint)
    check(set(ix['observations'])=={'69','133'} and set(ix['provider_only_observations'])=={'261'}
          and ix['natives_without_observations']==[] and ix['native_coverage_unresolved']==[197]
          and ix['blocking_input_issues'],'NO_UNKNOWN_AS_EMPTY_NATIVE')
    ok=counts.copy()
    ok['unresolved_in_research_date_or_date_unknown']=0
    good=make_index('ARTIFICIAL',{69,133,197},{69},ok,windows,footprint)
    check(good['natives_without_observations']==[197] and not good['blocking_input_issues'],'COMPLETE_TYPED_BASE_EXPLICIT_ABSENCE')
    bogus_clock=ok.copy()
    bogus_clock['assumed_clock_nonmatching_calendar']=1
    check(make_index('ARTIFICIAL',{69,133,197},{69},bogus_clock,windows,footprint)['blocking_input_issues'],
          'INCONSISTENT_RAW_MODEL_CLOCK_NOT_CONSUMABLE')
    try:
        checked_release(out/'fake.json','0'*64,'D74_EXACT_ONE_BUCKET_BASE_INPUT_RELEASED')
    except ValueError as err:
        check(str(err)=='EXACT_CONTROLLER_PATH','NO_EXACT_RELEASE_NO_ORIGINAL_ACCESS')
    else:
        raise AssertionError('local fixture release passed')

    d67=with_market(plan)
    # Exercise the actual frozen D67 tape function through the new same-buffer cache reader.
    names=['1997-12-31','1998-01-02','2025-12-30','2025-12-31','2026-01-02']
    times=['1997-12-31T21:00:00+00:00','1998-01-02T21:00:00+00:00','2025-12-30T21:00:00+00:00',
           '2025-12-31T21:00:00+00:00','2026-01-02T21:00:00+00:00']
    dates=[dict(session_date=d,close=t) for d,t in zip(names,times,strict=True)]
    literal_clock=gzip.compress(('session_date,close\n'+'\n'.join(d+','+t for d,t in zip(names,times,strict=True))+'\n').encode())
    check(exact_calendar(literal_clock)[END]==datetime(2026,1,2,21,tzinfo=timezone.utc),
          'CALENDAR_TERMINAL_FOLLOWS_NEXT_SESSION')
    try:
        exact_calendar(gzip.compress(b'session_date,close\n2025-12-31,2025-12-31T21:00:00+00:00\n2026-01-05,2026-01-05T21:00:00+00:00\n'))
    except ValueError as err:
        check(str(err)=='MODEL_NEXT_SESSION_THROUGH_2026_01_02','WRONG_TERMINAL_MODEL_SESSION_REJECTED')
    else:
        raise AssertionError('wrong terminal model session accepted')
    geo={'buckets':{'5':dict(candidate_ids=[69,133,197],monthly_reference_union=[69],
                            daily_bounds=[['2025-12-30','2025-12-31',[69,133]]])}}
    use,month,bounds,cut = pool({'anchors':{'a':dict(score_at='2026-01-02T21:00:01+00:00')}},
                               5,geo,good,dict(natives_without_observations=[197]))
    check(use=={69,133,197,261} and month=={69} and bounds[0][2]=={69,133},'DISTINCT_TARGET_MONTH_AND_FULL_PROVIDER_DOMAIN')
    control=json.loads(read_pin(plan['d67_readset']))
    k=inline_module('_d74_fixture_v16',control['public_code_pins']['input_kernel.py'])
    ledger=[]
    dest=out/'atoms'
    dest.mkdir()
    result=d67.prepare_tapes(cache_blocks(list(catalog.values()),d67,ledger,out,2**20),k,dates,cut,
                              use,month,bounds,dest)
    daily=pq.read_table(dest/'daily_quote_atoms.parquet')
    tail=pq.read_table(dest/'beta_post2020_daily_atoms.parquet')
    months=pq.read_table(dest/'monthly_observed_atoms.parquet')
    check(len(ledger)==2 and sum(q['bytes'] for q in ledger)==sum(x['bytes'] for x in catalog.values()),
          'ONLY_TWO_SCHEMA_CHECKED_PREPARED_FILES_READ')
    check(set(daily['permaticker'].to_pylist())=={69,133} and set(tail['permaticker'].to_pylist())=={69,133,261}
          and set(months['permaticker'].to_pylist())=={69},'D67_ATOMS_PROVIDER_ONLY_KEPT_AS_MARKET_NOT_OUTPUT')
    check(daily['published_at'].null_count==daily['available_at'].null_count==len(daily),'D67_ACTUAL_CLOCKS_NULL')
    check(result['noncanonical_raw_dated_rows']==0,'NO_PROVIDER_ROWS_SILENTLY_FILTERED')
    write(out/'artificial_result.json',dict(status='ARTIFICIAL_PASS_WAIT_INDEPENDENT_QA',pid=os.getpid(),
          actual_arrow_cpu=pa.cpu_count(),actual_arrow_io=pa.io_thread_count(),checks=checks,physical_fixture_rows=10,
          retained_fixture_rows=len(ready),original_source_files_opened=0,original_footer_reads=0,original_body_bytes=0,
          d67_atoms_count=dict(daily=len(daily),market_candidate=len(tail),monthly=len(months)),
          no_formula_calls=True))
    print('ARTIFICIAL_PASS',os.getpid(),len(checks),len(ready),flush=True)


if __name__=='__main__':
    main()
