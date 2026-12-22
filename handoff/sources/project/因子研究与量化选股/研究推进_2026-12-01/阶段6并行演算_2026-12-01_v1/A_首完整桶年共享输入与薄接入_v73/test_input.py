"""Artificial OPEN/quality/schema/filter/range boundaries before the real open."""
from datetime import date, datetime, timezone
import io
import json
import os
import pyarrow as pa
import pyarrow.parquet as pq

from prepare_bucket import (H, Inputs, convert, frozen_context, need, save, schema_for_source, scope, write_native_groups)


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    rx=Inputs()
    _,c,p,g2,desc,schema=frozen_context(rx)
    _,columns,natives,ever,_,_,first=scope(rx)
    n=123080
    dates=[date(1997,12,30),date(1997,12,31),date(2010,1,4),date(2010,1,5),date(2010,1,6),date(2026,1,2)]
    at=datetime(2010,1,6,21,tzinfo=timezone.utc)
    o=pa.array([123.,-0.0,None,-2.,11.,240.],pa.float64())
    tb=pa.table(dict(
       ticker=['SYN']*6,date=pa.array(dates,pa.date32()),permaticker=pa.array([n,n,n,n,n,641563],pa.int64()),
       source_row_id=pa.array(range(6),pa.int64()),field_issue_mask=pa.array([0,0,1,128,512,0],pa.uint16()),
       lastupdated=pa.array(dates,pa.date32()),available_at=pa.array([at,at,None,at,at,at],p.UTC),
       **{f:pa.array([1.,0.0,2.,3.,4.,5.] if f=='volume' else [1.,2.,3.,4.,5.,6.],pa.float64()) for f in p.PRICES},
       open=o))
    assert tuple(tb.column_names)==columns
    schema_for_source(p,tb.schema,columns)
    try:
        bad=tb.set_column(tb.schema.get_field_index('open'),'open',pa.array([0]*len(tb),pa.int32()))
        schema_for_source(p,bad.schema,columns)
    except ValueError as err:
        assert 'OPEN_PHYSICAL_ARROW_DOUBLE_REQUIRED' in str(err)
    else:
        raise ValueError('BAD_OPEN_DTYPE_ACCEPTED')
    filtered,positions=p.select(tb,{n:date(2010,12,31)})
    need(positions.to_pylist()==[1,2,3,4] and len(filtered)==4,'DATE_NATIVE_AND_OVERLAY_EXCLUSION')
    out=convert(p,g2,desc,schema,filtered,positions,0,0)
    need(out['open_purpose_quality_ready'].to_pylist()==[True,False,False,False] and
         out['open_domain_ready'].to_pylist()==[False,None,False,True],'OPEN_STATE_QUALITY')
    t=out['open'].combine_chunks().view(pa.uint64()).to_pylist()
    need(t[0]==2**63 and t[1] is None and out['volume'][0].as_py()==0.0,'RAW_NULL_IEEE_SIGN_AND_ZERO_VOLUME')
    need(out['published_at'].null_count==out['available_at'].null_count==4 and
         out['assumed_available_at'].null_count==1 and out['ordinary_observation_ready'].null_count==4,
         'ACTUAL_VS_ASSUMED_CLOCKS')
    need(out['source_row_id'].to_pylist()==out['carrier_row_offset'].to_pylist()==[1,2,3,4],'LOCATOR_ROUND_TRIP')
    fixture=H/'input_artificial'
    fixture.mkdir()
    pack=write_native_groups(p,schema,out,fixture/'rows.parquet','ARTIFICIAL_A73',0)
    need(pack['rows']==4 and pack['records'][str(n)]['rows']==4 and pack['typed_roundtrip'],'OWNED_NATIVE_INDEX')
    sink=pa.BufferOutputStream()
    pq.write_table(tb,sink,row_group_size=3)
    bb=sink.getvalue().to_pybytes()
    bounded=c.RangeFile(io.BytesIO(bb),len(bb),2**20,len(bb))
    md,footer=c.parquet_footer(bounded)
    grp=md.row_group(0)
    limits=[c.chunk(grp,col,i,footer)[:2] for i,col in enumerate(columns)]
    bounded.enable_body(limits)
    q=pq.ParquetFile(pa.PythonFile(bounded,mode='r'),metadata=md,pre_buffer=False)
    need(q.read_row_group(0,columns=list(columns),use_threads=False).equals(tb.slice(0,3))
         and bounded.counts['body']==sum(b-a for a,b in limits),'ARTIFICIAL_EXACT_COLUMN_SCOPE')
    need(rx.count['references']==0 and all(e['category']=='control' for e in rx.ledger),'NO_REAL_QUOTE_OR_PUBLIC_BODY_IN_FIXTURE')
    result=dict(status='A73_INPUT_ARTIFICIAL_PASS',pid=os.getpid(),real_source_opens=0,fixture_rows=4,
       checks=['schema', 'signed zero', 'true NULL', 'invalid open', 'zero volume', 'guarded ranges',
               'ordinary candidate designation isolated', 'actual and assumed clocks separated', 'carrier and original ordinals'],
       scenario_candidate_count=len(natives),ever_qualified=len(ever),first_key_digest=first['exact_scope']['canonical_keys_sha256'],
       owned_fixture=pack,controls=rx.ledger)
    save(H/'input_artificial_result.json',result)
    print(json.dumps(dict(stage=result['status'],pid=os.getpid(),checks=len(result['checks']),real_source_opens=0)),flush=True)


if __name__=='__main__':
    main()
