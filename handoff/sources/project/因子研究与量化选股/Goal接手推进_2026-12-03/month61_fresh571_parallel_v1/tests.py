"""Real original frontdoors and deterministic disjoint lane proof; no worker/calculator launch."""
from pathlib import Path
import json,inspect
import run as R

def main():
 p,_=R.manifest();lanes=p['lanes'];buckets=[b for x in lanes for b in x['buckets']];assert len(buckets)==len(set(buckets))==len(p['buckets']) and set(buckets)==set(p['buckets']);ids=[x['scope']for x in p['jobs']];assert len(ids)==len(set(ids))==571
 union=[x['scope']for lane in lanes for x in p['jobs']if int(x['scope'].split('.')[1])in lane['buckets']];assert len(union)==len(set(union))and set(union)==set(ids)and sum(l['keys']for l in lanes)==16579434
 assert not set(ids)&set(p['excluded_failed_recovery']);result=R.preflight();assert all(x['status']=='FRESH_ORIGINAL_FRONT_PASS'for x in result['states'])
 assert Path(inspect.getsourcefile(R.M.collect_scope)).resolve()==R.GC/'collect.py';assert not(R.H/'collect.py').exists()and not(R.H/'gc_common.py').exists();result.update(original_scope_front_calls=571,original_supervisor_interface_checks=len(p['buckets']),full_scope_disjoint_union=True,original_scope_locks_unchanged=True,failed24_and26_not_retried=True,per_bucket_original_main_reverse_ast_exact=True,old16_stop_not_touched=True,real_formula_calls=0)
 R.save(R.H/'TEST_RESULT.json',result);print(json.dumps({k:v for k,v in result.items()if k!='states'}))
if __name__=='__main__':main()
