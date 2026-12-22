"""Read-only completed-native collection independent of optional verified markers."""
from shared import *
from evidence import prepare_proof,batch_proof,reuse12
from collections import Counter
import argparse

def collect():
 plan=verify();first=reuse12();counts=Counter(first['counts']);keys={tuple(k)for k in first['keys']};records=[];waiting=[];errors=[]
 for scope in plan['buckets']:
  b=scope['bucket'];root=H/'runs'/f'bucket_{b:02d}'
  if not(root/'PREPARED_BUCKET.json').exists():waiting.append(dict(bucket=b,phase='prepare'));continue
  if not(H/'native'/task(b)/'prepare.exit.json').exists():waiting.append(dict(bucket=b,phase='prepare_native_wait'));continue
  try:native(H,task(b),'prepare');prepare_proof(b,scope)
  except Exception as e:errors.append(dict(bucket=b,phase='prepare',error=str(e)));continue
  for i,n in enumerate(scope['batch_counts']):
   f=root/f'batch_{i:02d}';name=task(b,i)
   if not(f/'CHECK.json').exists()or not all((H/'native'/name/(p+'.exit.json')).exists()for p in ['expected','produce','check']):waiting.append(dict(bucket=b,batch=i));continue
   try:
    proofs={p:native(H,name,p)for p in ['expected','produce','check']};record=batch_proof(b,i,n)
    c=doc(f/'CHECK.json')
    batchkeys=set()
    for row in rows(c['output']):
     k=row['native'],row['month'];need(k not in keys and k not in batchkeys,'COLLECTION_FULL_KEY_DUPLICATE');batchkeys.add(k)
    keys.update(batchkeys)
    counts.update(record['counts']);records.append(dict(bucket=b,batch=i,native=proofs,**record))
   except Exception as e:errors.append(dict(bucket=b,batch=i,error=str(e)))
 complete=not errors and not waiting and len(keys)==489677 and len(records)==sum(len(r['batch_counts'])for r in plan['buckets'])
 return dict(status='FULL_OWN_BOUND_CANDIDATE_EVIDENCE_COLLECTED_WAIT_ROOT'if complete else'PARTIAL_CANDIDATE_COLLECTION',complete=complete,keys=len(keys),counts=dict(counts),records=records,reused12=first,waiting=waiting,errors=errors,source_row_samples_newly_recomputed=0,finite_arithmetic_cases=0,formal_credit=0,final_factor_certified=False,official_write=False)
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('action',choices=['plan']);p.add_argument('--output',default='COLLECTION_PLAN.json');a=p.parse_args();need(Path(a.output).name==a.output,'OWN_DIRECTORY_ONLY');r=collect();save(H/a.output,r);print(json.dumps({k:v for k,v in r.items()if k not in['records','reused12','waiting','errors']}))
