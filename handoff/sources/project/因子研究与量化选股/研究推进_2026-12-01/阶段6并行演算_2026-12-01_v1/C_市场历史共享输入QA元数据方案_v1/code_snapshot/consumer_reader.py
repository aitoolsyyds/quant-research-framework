"""Current public input-QA reader. Actual publication clocks remain unknown NULL."""
from pathlib import Path
import json,hashlib,importlib.util
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('v16_bounded_whitelist_reader',H/'reader.py');base=importlib.util.module_from_spec(s);s.loader.exec_module(base)
VERSION='SHARED_NATIVE_HISTORY_INPUT_PREPARATION_v16'

def read_inputs(kind,bucket,columns,*,purpose='input_QA_only',version=VERSION,allow_partial=False,limit=10000,max_bytes=16*1024**2):
 if purpose!='input_QA_only':raise ValueError('PREDICTOR_OR_EFFECTS_CONSUMPTION_NOT_OPEN')
 if version!=VERSION:raise ValueError('INPUT_VERSION_REJECT')
 state=json.loads((H/'production/state.json').read_text())
 if hashlib.sha256((H/'contract.json').read_bytes()).hexdigest()!=state['contract_sha256']:raise ValueError('CONTRACT_CHANGED')
 virtual={'published_at','available_at'};mapped=[]
 for name in columns:
  if name in virtual:continue
  q='available_at'if kind=='source'and name in ['assumed_available_at','source_assumed_available_at']else name
  if q not in mapped:mapped.append(q)
 if not mapped:mapped=['permaticker']
 t=base.read_inputs(kind,bucket,mapped,allow_partial=allow_partial,limit=limit,max_bytes=max_bytes);result={}
 for name in columns:
  if name in virtual:result[name]=pa.nulls(t.num_rows,type=pa.timestamp('ns',tz='UTC'))
  elif kind=='source'and name in ['assumed_available_at','source_assumed_available_at']:result[name]=t['available_at']
  else:result[name]=t[name]
 out=pa.table(result)
 if out.nbytes>max_bytes:raise ValueError('VIRTUAL_COLUMN_OUTPUT_BYTES_LIMIT')
 return out

def resolve_raw(bucket,typed_bucket_physical_ordinal):
 state=json.loads((H/'production/state.json').read_text())
 if not state['complete']:raise ValueError('CACHE_NOT_COMPLETE')
 rows=state['buckets'][str(bucket)]['source_parts'];plan=json.loads(Path(json.loads((H/'contract.json').read_text())['source_plan']['path']).read_text());part=next(p for p in plan['parts']if p['bucket']==bucket);offset=0
 for g in part['row_groups']:
  if offset<=typed_bucket_physical_ordinal<offset+g['rows']:
   ref=next(x for x in rows if x['source_RG']==g['row_group']);t=pq.ParquetFile(ref['path']).read();hits=pc.filter(t,pc.equal(t['typed_bucket_physical_ordinal'],typed_bucket_physical_ordinal));r=hits.to_pylist()
   if not r:return {'status':'NOT_RETAINED_HISTORICAL_INPUT','reason':'Ordinal outside retained1997..2020 scope; no future payload loaded fromsource','source_body_reads':0}
   assert len(r)==1;raw=r[0];raw['assumed_available_at']=raw.pop('available_at');raw['published_at']=raw['available_at']=None
   return {'status':'RESOLVED_FROM_COMMITTED_INPUT_COPY','raw_source_values':raw,'source_table':'stocks','source_snapshot':'sharadar-full-history-2026-12-01-fixed-snapshot','typed_path':part['path'],'typed_row_group':g['row_group'],'typed_row_offset':typed_bucket_physical_ordinal-offset,'parent_string_parquet_physical_ordinal':raw['source_row_id'],'csv_logical_ordinal':None,'source_body_reads':0,'unit_basis':'Existing accepted typed closeadj index and closeunadj nominal, no extraadjustment'}
  offset+=g['rows']
 raise ValueError('ORDINAL_NOT_IN_BOUND_SOURCE')
