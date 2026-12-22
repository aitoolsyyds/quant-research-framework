from pathlib import Path
from hashlib import sha256
import importlib.util,json,sys,os
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;SOURCE=GOAL/'technical_stream_encode_candidate_v1'
def main():
 assert sys.argv[1:]==['diagnose','true316.difference'];plan=json.loads((SOURCE/'PLAN.json').read_bytes());sys.path.insert(0,str(SOURCE));from stream_encode import records,closure,pin
 for ref in plan['source_pins']:assert pin(ref['path'])==ref
 p=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py';sp=importlib.util.spec_from_file_location('_original_diagnostic_codec',p);c=importlib.util.module_from_spec(sp);sp.loader.exec_module(c);c.pa.set_cpu_count(2);c.pa.set_io_thread_count(2)
 oldfacts=c.pq.read_table(SOURCE/'baseline/encoded/facts.parquet',use_threads=False);keys={tuple(x[k]for k in c.KEY)for x in oldfacts.select(list(c.KEY)).to_pylist()};del oldfacts
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));source=closure(plan['source'],plan['expected']);tables,canonical=c.encode(records(c,source,plan['expected'],keys),window);assert canonical==plan['expected']['canonical']
 diffs=[]
 for name,t in tables.items():
  old=c.pq.read_table(SOURCE/'baseline/encoded'/(name+'.parquet'),use_threads=False);first=None;columns=[]
  for col in t.column_names:
   a=t[col].to_pylist();b=old[col].to_pylist();found=None
   for i,(x,y)in enumerate(zip(a,b,strict=True)):
    if x!=y:
     found=dict(index=i,stream_type=type(x).__name__,baseline_type=type(y).__name__,stream_value_hash=sha256(c.wire(x)if not isinstance(x,bytes)else x).hexdigest(),baseline_value_hash=sha256(c.wire(y)if not isinstance(y,bytes)else y).hexdigest());break
   columns.append(dict(column=col,all_values_equal=found is None,first_value_difference=found))
   if found is not None and first is None:first=dict(column=col,**found)
   del a,b
  diffs.append(dict(table=name,strict_table_equal=t.equals(old,check_metadata=True),strict_schema_equal=t.schema.equals(old.schema,check_metadata=True),stream_schema=str(t.schema),persisted_baseline_schema=str(old.schema),stream_nbytes=t.nbytes,baseline_nbytes=old.nbytes,stream_rows=t.num_rows,baseline_rows=old.num_rows,columns=columns,first_value_difference=first))
 result=dict(status='STRICT_SCHEMA_AND_ALL_COLUMN_CELL_DIFFERENCE_DIAGNOSTIC_ONLY',pid=os.getpid(),canonical=canonical,differences=diffs,new_factor_calls=0,v1_modified=False)
 with(HERE/'DIFFERENCES.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
 print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
