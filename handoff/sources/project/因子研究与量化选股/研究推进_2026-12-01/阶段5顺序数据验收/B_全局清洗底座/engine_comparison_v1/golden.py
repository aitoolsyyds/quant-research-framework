"""Exact Python Decimal oracle overcachedinputs;originalsource isneverreopened."""
import time,json
from pathlib import Path
import pyarrow as pa,pyarrow.ipc as ipc
from prepare import OUT,put,sha
from converters import reference,scalar_number,scalar_other

def main():
 m=json.loads((OUT/'input_cache_manifest.json').read_text());(OUT/'golden').mkdir(exist_ok=True);receipts=[]
 for ds in m['datasets']:
  start=time.perf_counter();raw=ipc.open_file(ds['path']).read_all();table,wide=reference(raw,m['schemas'][ds['name']]);path=OUT/'golden'/(ds['name']+'.arrow')
  with pa.OSFile(str(path),'wb')as sink:
   with ipc.new_file(sink,table.schema)as writer:writer.write_table(table)
  assert table.equals(ipc.open_file(str(path)).read_all())
  stats={}
  for spec in m['schemas'][ds['name']]:
   name=spec['name'];counts=table['q_'+name].to_pylist();stats[name]={'flags':{str(k):counts.count(k)for k in set(counts)},'wide_valid_cells':int(wide.get(name,[]).sum()) if name in wide else 0}
  receipts.append({'name':ds['name'],'rows':len(table),'input_sha256':ds['sha256'],'oracle_path':str(path),'oracle_sha256':sha(path),'oracle_bytes':path.stat().st_size,'seconds_not_benchmark':time.perf_counter()-start,'field_stats':stats})
 # Hand assertions independentofengines/oracleimplementation.
 assert scalar_number('-0',0)[0].is_zero() and not scalar_number('-0',0)[0].is_signed()
 assert scalar_number('1e-24',6)[0]==__import__('decimal').Decimal('1e-18')
 assert scalar_number('1.2345678901234567891',0)[1]==5
 assert scalar_number('123456789012345678901234567890.125',0)[2]
 assert scalar_other('2021-02-29','date')[1]==9 and scalar_other('2035-12-31','date')[1]==0
 assert scalar_other('2020-01-01T00:00:00','clock')[1]==10
 assert scalar_other('NA','text')==('NA',0)
 put('golden_manifest.json',{'status':'PASS_PYTHON_EXACT_ORACLE_AND_HAND_BOUNDARIES','original_rowgroup_reads_added':0,'datasets':receipts,'decimal_context_precision':200,'hand_boundaries_pass':True,'oracle_is_not_performance_baseline_run':True})
 print({'oracle_datasets':len(receipts),'rows':sum(r['rows']for r in receipts)})
if __name__=='__main__':main()
