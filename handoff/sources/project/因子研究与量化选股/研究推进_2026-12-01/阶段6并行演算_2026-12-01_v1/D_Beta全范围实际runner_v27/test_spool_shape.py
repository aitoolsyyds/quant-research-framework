"""One max-size artificial RG across277months; no real prices/returns."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import date,datetime,timezone
import random,tempfile,json,struct
import pyarrow as pa,pyarrow.parquet as pq
from support import HERE,SpoolReader
from runtime import Memory
rng=random.Random(27001);rows=[]
for i in range(65536):
    native=i//7756+1;j=i%7756;month=j//28;year=1997+(11+month)//12;mo=(11+month)%12+1
    rows.append({'permaticker':native,'date':date(year,mo,j%28+1),'price_index_return':rng.uniform(-.99,1),'return_status':0,'field_issue_mask':0,'assumed_available_at':datetime(year,mo,28,21,tzinfo=timezone.utc),'v16_file_ordinal':i})
schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_file_ordinal',pa.uint64())]);t=pa.Table.from_pylist(rows,schema=schema);memory=Memory({'RSS':1073741824,'Arrow_pool':67108864,'active':67108864,'history':67108864});memory.sample('artificial_RG65536',t);groups={}
for i,r in enumerate(rows):groups.setdefault(r['date'].strftime('%Y-%m'),[]).append(i)
with tempfile.TemporaryDirectory(dir=HERE)as d:
    path=Path(d)/'spool.parquet'
    with pq.ParquetWriter(path,t.schema,compression='zstd',write_statistics=False,column_encoding={'v16_file_ordinal':'DELTA_BINARY_PACKED'},use_dictionary=['permaticker','date','return_status','field_issue_mask','assumed_available_at'])as w:
        for month,ix in sorted(groups.items()):w.write_table(t.take(pa.array(ix,type=pa.int64())),row_group_size=len(ix))
    reader=SpoolReader([path],metadata_cap=134217728);md=reader.metadata(path);n=0
    for g in range(md.num_row_groups):
        for b in reader.batches(path,g):n+=b.num_rows;memory.sample('artificial_monthbatch',b)
    assert n==65536 and md.num_row_groups==277
    assert all(md.row_group(g).column(0).statistics is None for g in range(md.num_row_groups))
    result={'status':'PASS','artificial_rows':n,'month_RGs':277,'spool_bytes':path.stat().st_size,'footer_bytes_once':reader.metadata_bytes,'65536row_table_nbytes':t.nbytes,'memory':{'RSS':memory.peak_RSS,'Arrow_pool':memory.peak_Arrow_pool,'tables':memory.max_table},'metadata_cache_cap':134217728,'scaled576_file_bytes_for_this_artificial_entropy_only':path.stat().st_size*576,'not_real_compression_upper_bound':True,'real_data_reads':0}
    (HERE/'spool_shape_result.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
