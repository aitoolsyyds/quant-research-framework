"""Read only completed delayed-clock vendor snapshot diagnostics."""
import sys,json,hashlib,importlib.util
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent
GUARD=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/B_数据适配/size_adapter_v1_1/adapter.py')
def exact(value):
 spec=importlib.util.spec_from_file_location('delayed_size_native_guard',GUARD);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m.exact_native_integer(value)
def read_delayed_size(period_id,*,permaticker=None,as_of=None,columns=None,root=OUT):
 root=Path(root);state=json.loads((root/'run_manifest.json').read_text())
 if state.get('status')!='COMPLETE' or not state.get('data_complete') or not state.get('source_scan_complete'):raise RuntimeError('Incomplete delayed size input cannot be consumed')
 for filename,field in [('clock_delta_proof.json','clock_delta_sha256'),('policy.json','policy_sha256')]:
  if hashlib.sha256((root/filename).read_bytes()).hexdigest()!=state[field]:raise RuntimeError('Clock/policy binding changed')
 validation=root/'validation.json'
 if hashlib.sha256(validation.read_bytes()).hexdigest()!=state['validation_sha256']:raise RuntimeError('Validation binding changed')
 path=root/'vendor_size_delayed_panel.parquet'
 if hashlib.sha256(path.read_bytes()).hexdigest()!=state['panel_sha256']:raise RuntimeError('Panel hash changed')
 if path.stat().st_size!=state['panel_bytes'] or pq.ParquetFile(path).metadata.num_rows!=489677:raise RuntimeError('Panel size/footer changed')
 month=exact(period_id)
 if month%100 not in range(1,13) or len(str(month))!=6:raise ValueError('period must be valid YYYYMM')
 clocks=json.loads((root/'clock_delta_proof.json').read_text())['periods'];meta=next((r for r in clocks if r['score_month']==month),None)
 if meta is None:raise ValueError('period outside bound192clocks')
 if as_of is not None:
  clock=pd.Timestamp(as_of)
  if pd.isna(clock) or clock.tzinfo is None or clock.tz_convert('UTC')!=pd.Timestamp(meta['delayed_score_at']):raise ValueError('as_of must equal bound actual delayed score clock')
 filters=[('score_month','=',month)]
 if permaticker is not None:filters.append(('permaticker','=',exact(permaticker)))
 result=pq.read_table(path,filters=filters,columns=columns).to_pandas();result.attrs.update(purpose='vendor snapshot diagnostics only',strict_PIT_vintage=False,clock=meta['delayed_score_at'],version=state['version']);return result
