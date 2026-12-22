"""Small independent artificial parser/projection regression. Opens no real input."""
from datetime import date, datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

import materialize as m

def main():
    with TemporaryDirectory() as location:
        path=Path(location)/'artificial.parquet'
        actual=Decimal('12978364235617823.000000000000000001')
        pq.write_table(pa.table({'dec':pa.array([Decimal(3),actual,None],type=pa.decimal256(76,18)),
                               m.ORD:pa.array([0,1,2]),'excluded':[100,101,102]}),path)
        meta=pq.ParquetFile(path).metadata
        rg=meta.row_group(0)
        p=path.stat()
        h=int.from_bytes(path.read_bytes()[-8:-4],'little')
        idx=[1,0]
        spans=[]
        for k in idx:
            c=rg.column(k)
            spans.append([min(c.dictionary_page_offset,c.data_page_offset),
                          c.total_compressed_size,c.total_uncompressed_size])
        e=dict(source_pin=dict(path=path.name,bytes=p.st_size,mtime_ns=p.st_mtime_ns),kind='facts',
               footer_reference=dict(offset_to_footer=p.st_size-h-8,footer_body_bytes=h),
               columns=[m.ORD,'dec'],required_ordinal_count=2,
               groups=[dict(row_group=0,rows=3,spans_by_column=spans,selected_ordinals=[1,2])])
        meter=m.Meter()
        table,n=m.scan_role(path,e,{},meter)
        assert n==3 and table['dec'].to_pylist()==[actual,None] and table.column_names==[m.ORD,'dec']
        assert len(meter.pages)==2 and meter.body==sum(v[1] for v in spans)
        assert all([e[3],e[4]] in [s[:2] for s in spans] for e in meter.pages)
    fact={m.ORD:1,'ticker':'A','dimension':'ARQ','date':date(2021,1,8),'reportperiod':date(2020,12,31),
          'public_date':date(2021,1,8),'revision_state':'AR','history_use_restriction':0,'native_security_id':12,
          'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'}
    quality={f:0 for n in ('date','reportperiod','dimension') for f in (n,'domain__'+n)}
    days=[date(2021,1,8),date(2021,1,11)]
    clocks=[datetime(2021,1,8,21,tzinfo=timezone.utc),datetime(2021,1,11,21,tzinfo=timezone.utc)]
    loc=dict(k0='A',k1='ARQ',k2='2021-01-08',k3='2020-12-31',
             candidate_security_ids=['SHARADAR:13'])
    evidence={'SHARADAR:13':{'master_rows':[]}}
    result=m.identity_report(fact,quality,loc,evidence,[],days,clocks)
    assert result['decoded_native_id']=='SHARADAR:12'
    assert result['candidate_native_states'][0]['relation_state']=='HELD_DECODED_NATIVE_DIFFERS'
    assert result['research_assumed_available_at']=='2021-01-11T21:00:00+00:00'
    assert result['actual_published_at'] is None and result['actual_available_at'] is None
    assert m.next_model(fact,dict(quality,date=1),days,clocks)[0] is None
    assert m.next_model(dict(fact,revision_state='MR'),quality,days,clocks)[0] is None
    print('D57 ARTIFICIAL PASS',os.getpid(),flush=True)

if __name__=='__main__':
    main()
