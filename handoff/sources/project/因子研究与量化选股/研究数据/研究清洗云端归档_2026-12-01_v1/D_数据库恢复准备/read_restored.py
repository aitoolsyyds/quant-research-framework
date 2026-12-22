"""Small explicit projection through the unchanged restored Stage5Reader."""
import argparse,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--restored',type=Path,required=True);ap.add_argument('--table',required=True);ap.add_argument('--fields',required=True);ap.add_argument('--max-rows',type=int,default=3);ap.add_argument('--max-bytes',type=int,default=8*1024**2);ap.add_argument('--duckdb-site',type=Path);a=ap.parse_args()
if not 1<=a.max_rows<=1000:raise ValueError('bounded rows 1..1000 required')
if a.duckdb_site:sys.path.append(str(a.duckdb_site.resolve()))
folder=a.restored.resolve()/'project/因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(folder))
from reader import Stage5Reader
r=Stage5Reader()
if a.table=='stocks':raise ValueError('stocks requires explicit native/date domain query; see probe_current.py; do not guess ordinal filters')
fields=a.fields.split(',')
b=r.read_facts(a.table,fields,max_rows=a.max_rows,max_bytes=a.max_bytes,max_batch_rows=a.max_rows,filters=[('parquet_physical_ordinal','<',a.max_rows)])
print(json.dumps({'table':a.table,'schema':str(b.schema),'values':b.to_pylist(),'scope':'NORMALIZED_PROJECTION_NOT_PIT_OR_FACTOR_ACCEPTANCE'},ensure_ascii=False,indent=2,default=str))
