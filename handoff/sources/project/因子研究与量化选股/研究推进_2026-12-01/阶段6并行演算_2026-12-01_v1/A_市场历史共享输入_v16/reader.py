"""Whitelist-only bounded consumer; no glob or source reload."""
from pathlib import Path
import json
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent

def read_inputs(kind,bucket,columns,*,allow_partial=False,limit=10000,max_bytes=16*1024**2):
 if kind not in ['daily','monthly','source']:raise ValueError('UNKNOWN_INPUT_KIND')
 if not columns or limit<1 or max_bytes<1:raise ValueError('EXPLICIT_COLUMNS_AND_FINITE_LIMITS_REQUIRED')
 state=json.loads((H/'production/state.json').read_text())
 if not state.get('complete')and not allow_partial:raise RuntimeError('CACHE_NOT_COMPLETE')
 item=state['buckets'].get(str(bucket))
 if item is None or item['state']!='COMPLETE':raise RuntimeError('BUCKET_NOT_COMMITTED_COMPLETE')
 refs=item['source_parts']if kind=='source'else[item[kind]];tables=[];nr=0;nb=0
 for ref in refs:
  p=Path(ref['path']);s=p.stat()
  if(s.st_size,s.st_mtime_ns)!=(ref['bytes'],ref['mtime_ns']):raise RuntimeError('COMMITTED_PART_STAT_DRIFT')
  pf=pq.ParquetFile(p)
  for b in pf.iter_batches(batch_size=min(limit,4096),columns=columns,use_threads=False):
   t=pa.Table.from_batches([b]);take=min(t.num_rows,limit-nr);t=t.slice(0,take)
   if nb+t.nbytes>max_bytes:raise RuntimeError('READ_MATERIALIZATION_BYTES_LIMIT')
   tables.append(t);nr+=t.num_rows;nb+=t.nbytes
   if nr>=limit:return pa.concat_tables(tables)
 return pa.concat_tables(tables)if tables else pa.table({k:[]for k in columns})
