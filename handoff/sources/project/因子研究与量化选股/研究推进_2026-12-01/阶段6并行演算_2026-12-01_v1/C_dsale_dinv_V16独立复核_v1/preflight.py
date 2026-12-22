"""Real registered Stage5 consumption guard; no financial cache body access."""
from pathlib import Path
import dataclasses,datetime,hashlib,importlib.util,json,sys
H=Path(__file__).resolve().parent;B=H.parents[2];D=H.parent/'D_dsale_dinv真实有限分支_v16';STAGE=B/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def guard():
 c=json.loads((D/'batch_contract.json').read_text());sys.path.insert(0,str(STAGE));s=importlib.util.spec_from_file_location('C_V16_accepted_stage5_reader',STAGE/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity()
 previous=json.loads((D/'actual_guard_evidence.json').read_text())['identity'];assert identity==previous
 approval=B/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';results=[]
 for role in c['sources'][0]['role_bindings']:
  result=reader.read_for_use('JKP153:dsale_dinv',role['input'],purpose='stage6_numeric_validation',**identity,binding={'fields':role['actual_fields']},stage5_approval={'path':str(approval),'sha256':bind(approval)['sha256']})
  assert result.allowed;results.append(dataclasses.asdict(result))
 return dict(status='PASS_REAL_STAGE5_GUARD_BEFORE_CACHE_DECODE',source_id='JKP153:dsale_dinv',identity=identity,decisions=results,stage5_reader=bind(STAGE/'reader.py'),guard_binding=bind(STAGE/'guard_binding.json'),approval=bind(approval),at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),financial_cache_decoded_yet=False)
if __name__=='__main__':
 result=guard();(H/'preflight_actual.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 import pyarrow.parquet as pq
 c=json.loads((D/'batch_contract.json').read_text())
 for k in ['input_cache','quality_cache']:
  f=pq.ParquetFile(c[k]['path']);print(k,f.metadata.num_rows,f.metadata.num_row_groups,[(x.name,str(x.type))for x in f.schema_arrow if x.name in ['ticker','date','reportperiod','fiscalperiod','dimension','lastupdated','inventory','revenue','parquet_physical_ordinal','domain__inventory','domain__revenue']])
 print('REAL_GUARD_PASS; footer_only no cachebody')
