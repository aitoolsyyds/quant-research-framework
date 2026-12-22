"""Repair only derived timestamps from already normalized dates;never reread stocks source."""
import hashlib,json,os,time
from pathlib import Path
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from build_daily import atomic,CAL
OUT=Path(__file__).resolve().parent
start=time.time()
cal=pd.read_csv(CAL);days=pd.to_datetime(cal.session_date).to_numpy(dtype='datetime64[D]').astype('int64')
closes=pd.to_datetime(cal['close'],utc=True).dt.as_unit('ns').astype('int64').to_numpy()
caldates=pa.array([pd.Timestamp(x).date() for x in pd.to_datetime(cal.session_date)],type=pa.date32())
receipts=[]
for folder in [OUT/'sample_store',OUT/'store']:
 p=folder/'manifest.json';m=json.loads(p.read_text());production=folder.name=='store'
 if production:
  assert m['status']=='INCOMPLETE_TIMESTAMP_REPAIR' and not m['data_complete']
 rows=0;files=sorted(folder.glob('bucket_*.parquet'))+list(folder.glob('quarantine.parquet'))
 for path in files:
  src=pq.ParquetFile(path);temp=path.with_suffix('.repair.parquet')
  writer=pq.ParquetWriter(temp,src.schema_arrow,compression='zstd',compression_level=3,use_dictionary=['ticker','permaticker'],write_statistics=True)
  for batch in src.iter_batches(batch_size=65536):
   tab=pa.Table.from_batches([batch]);dayint=pc.fill_null(pc.cast(tab['date'],pa.int32()),-2**31).to_numpy().astype('int64')
   idx=pc.index_in(tab['date'],value_set=caldates);bar=pc.take(pa.array(closes,type=pa.timestamp('ns','UTC')),idx)
   pos=np.searchsorted(days,dayint,side='right');bad=(dayint==-2**31)|(pos>=len(days))
   available=pa.array(closes[np.minimum(pos,len(days)-1)],mask=bad,type=pa.timestamp('ns','UTC'))
   fixed=tab.set_column(tab.schema.get_field_index('bar_close_at'),'bar_close_at',bar)
   fixed=fixed.set_column(fixed.schema.get_field_index('available_at'),'available_at',available)
   for col in tab.column_names:
    if col not in ['bar_close_at','available_at']:assert tab[col].equals(fixed[col])
   writer.write_table(fixed,row_group_size=65536);rows+=len(tab)
  writer.close();assert pq.ParquetFile(temp).metadata.num_rows==src.metadata.num_rows
  del src
  os.replace(temp,path)
  if production:
   m['timestamp_repair_progress']={'files_done':files.index(path)+1,'files_total':len(files),'rows':rows};atomic(p,m)
 for part in m['partitions']:
  file=Path(part['path']);foot=pq.ParquetFile(file);part.update(bytes=file.stat().st_size,row_groups=foot.num_row_groups)
 m['output_bytes']=sum(x['bytes'] for x in m['partitions'])
 m['timestamp_repair']={'status':'PASS','rows':rows,'files':len(files),'source_stock_rows_reread':0,'non_time_columns_equal_each_batch':True,
  'units':'calendar explicitly converted to ns before Arrow timestamp(ns,UTC)','repair_code_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
 if production:
  m['status']='COMPLETE';m['data_complete']=True
  m['code_sha256']={str(x):hashlib.sha256(x.read_bytes()).hexdigest() for x in [OUT/'build_daily.py',OUT/'daily_store.py',Path(__file__)]}
 atomic(p,m);receipts.append({'folder':str(folder),**m['timestamp_repair']})
result={'status':'PASS','elapsed_seconds':round(time.time()-start,2),'repairs':receipts,'source_full_scans':1,'additional_source_stock_scan':False}
atomic(OUT/'timestamp_repair_receipt.json',result);print(json.dumps(result),flush=True)
