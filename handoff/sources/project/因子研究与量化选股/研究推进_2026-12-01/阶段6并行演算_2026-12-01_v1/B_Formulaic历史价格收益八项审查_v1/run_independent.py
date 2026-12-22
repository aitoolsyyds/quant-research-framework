"""Execute B-only manual formulas on bounded local checkpoint; no cache rescans."""
from pathlib import Path
import json,sys,time,resource,hashlib
from fractions import Fraction as F
from collections import Counter
sys.dont_write_bytecode=True
import numpy as np,pyarrow.parquet as pq
from manual_eight import compute
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic历史价格变化率八项_v6'
def main():
 start=time.monotonic();receipt=json.loads((H/'projection_receipt.json').read_text());p=Path(receipt['checkpoint']['path']);assert p.stat().st_size==receipt['checkpoint']['bytes']and hashlib.sha256(p.read_bytes()).hexdigest()==receipt['checkpoint']['sha256'];d=np.load(p,allow_pickle=False);mats={f:d[f]for f in receipt['fields']};pids=d['pids'].tolist();cfg=json.loads((C/'contract.json').read_text());sc=json.loads((C/'pool_schedule.json').read_text());dates=receipt['dates'];pools=[sc['historical_pools'].get(day,[])for day in dates];assert set(pids)==set(sc['raw_request_union'])and len(pools[-1])==2590
 answer,trace=compute(mats,pids,pools);print('B_MANUAL_EIGHT_COMPLETE',flush=True)
 outputs=pq.read_table(C/'runs/eight_price_return_fullpool_20201231_v6/raw_outputs.parquet').to_pylist();assert len(outputs)==20720
 counts={};diffs=[];maxdiff=0;exact=0;keys=set()
 for row in outputs:
  sid=row['source_id'].split(':')[-1];pid=row['native_security_id'];assert(sid,pid)not in keys;keys.add((sid,pid));a=answer[sid][pid];actual=row['raw'];ok=(a is None)==(actual is None)
  counts.setdefault(sid,Counter());counts[sid]['valid'if a is not None else'invalid']+=1
  if a is not None and actual is not None:
   diff=abs(float(a)-actual);maxdiff=max(maxdiff,diff);ok=ok and diff<=1e-12+1e-10*abs(float(a))
   if isinstance(a,F):exact+=1;ok=ok and row['raw_exact_fraction']==str(a)
  assert row['return_version']==cfg['operator_profile']['return_version']and row['not_total_wealth_return']is True and row['strict_known_at_proven']is False and row['signal_available_at']==cfg['time_policy']['signal']
  assert row['value_status']==('INVALID'if actual is None else'VALID')
  if not ok:diffs.append(dict(sid=sid,native=pid,actual=actual,expected=str(a),raw_fraction=row['raw_exact_fraction']))
 assert all({p for s,p in keys if s==sid}==set(pools[-1])for sid in answer)
 result=dict(status='PASS_B_INDEPENDENT20720'if not diffs else'ISSUES',comparisons=len(outputs),issues=diffs,counts={s:dict(c)for s,c in counts.items()},max_abs_diff=maxdiff,exact_fraction_comparisons=exact,literal029_trace=trace,code_imports='manual_eight only; no C kernel/helper/oracle',cache_body_scans=0,checkpoint_read=True,source_raw_reads=0,elapsed_seconds=time.monotonic()-start,Darwin_RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 (H/'independent_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['issues','literal029_trace']}),flush=True)
 if diffs:sys.exit(2)
if __name__=='__main__':main()

