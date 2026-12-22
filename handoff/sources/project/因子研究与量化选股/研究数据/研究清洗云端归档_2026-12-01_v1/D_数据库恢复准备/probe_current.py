"""Bounded recovery queries through unchanged Stage5Reader; no source body scan."""
import sys,json,traceback
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
root=Path(sys.argv[1]).resolve();project=root/'project';board=project/'因子研究与量化选股';stage=board/'研究推进_2026-12-01/阶段5顺序数据验收'
# Reuse installed packages on this machine, not frozen virtualenv binaries.
original=json.loads((P/'dependency_manifest.json').read_text())['original_project_root']
sys.path.append(str(Path(original)/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/environment/.venv/lib/python3.12/site-packages'))
sys.path.insert(0,str(stage/'A_阶段5统一入口收尾_v1'))
from reader import Stage5Reader
r=Stage5Reader()
import pyarrow.parquet as pq
results=[]
for t,e in r.catalog['tables'].items():
 try:
  contracts=r.field_contracts(t);names=[x['source_field']for x in contracts]
  if t=='stocks':
   cols=['ticker','date','closeunadj','native_security_id','published_at','available_at']
   b=r.read_facts(t,cols,max_rows=2,max_bytes=1024**2,start='2020-01-02',end='2020-01-03',native_keys=[199059],max_batch_rows=2)
  else:
   cols=names+['parquet_physical_ordinal','published_at','available_at']
   b=r.read_facts(t,cols,max_rows=3,max_bytes=8*1024**2,max_batch_rows=3,filters=[('parquet_physical_ordinal','<=',2)])
  assert 0<len(b)<=3
  assert b['published_at'].null_count==len(b) and b['available_at'].null_count==len(b)
  results.append({'table':t,'status':'PASS','rows':len(b),'columns':len(cols),'schema':str(b.schema),'metadata':{k.decode():v.decode()for k,v in(b.schema.metadata or{}).items()},'rows_data':b.to_pylist(),'scope':'NORMALIZED_VALUE_READABILITY_NOT_HISTORICAL_SIGNAL_ELIGIBILITY'})
 except Exception as ex:
  results.append({'table':t,'status':'FAIL','error':str(ex),'traceback':traceback.format_exc()});break
out={'status':'PASS'if len(results)==14 and all(x['status']=='PASS'for x in results)else'ISSUES','results':results,'source_body_read':0,'raw_rows_read':0,'current_normalized_bounded_projection':True}
(root/'current_arrow_query_proof.json').write_text(json.dumps(out,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps({'status':out['status'],'tables':[(x['table'],x['status'],x.get('rows'),x.get('error'))for x in results]},ensure_ascii=False))
if out['status']!='PASS':raise SystemExit(1)
