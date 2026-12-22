"""One-shot full original-state collection. No formula/prefix/lag recomputation."""
from collections import Counter
from final_common import *
def main():
 plan=verify();owner=doc(Q/'LAUNCH.json');need(owner['pid']==66390 and owner['keys']==489677,'EXACT_RECORDED_QUEUE_OWNER')
 started=Q/'attempts/1796331771034266000_66390/STARTED.json';s=doc(started);need(s['pid']==owner['pid']and s['identity']==owner['identity'],'EXACT_QUEUE_STARTED_IDENTITY')
 terminal=started.with_name('TERMINAL.json');need(terminal.exists(),'QUEUE_NOT_TERMINAL_WAIT_NO_COLLECTION')
 done=doc(terminal);need(done['status']=='ALL64_BUCKET_OWN_STATE_CANDIDATES_CHECKED_NOT_FINAL_FACTOR'and done['keys']==489677 and done['batches']==525 and done['formal_credit']==0 and done['final_factor_certified']is False,'REAL_COMPLETE_QUEUE_TERMINAL')
 # Use the existing native/artifact helpers, including original ROOT first batch.
 first=E.reused_first(plan['buckets'][0]);records=[];prepares=[];counts=Counter();keys=0
 for scope in plan['buckets']:
  b=scope['bucket'];E.prepared(b,scope)
  prep=E.native(E.FIRST,E.TASK0,'prepare')if b==0 else E.native(Q,E.task(b),'prepare');prepares.append(prep)
  for i,n in enumerate(scope['batch_counts']):
   native=({p:E.native(E.FIRST,E.TASK0,p)for p in ['expected','produce','check']}if(b,i)==(0,0)else{p:E.native(Q,E.task(b,i),p)for p in ['expected','produce','check']})
   found=E.batch(b,i,n);folder=C/'runs'/f'bucket_{b:02d}/batch_{i:02d}';exp=doc(folder/'EXPECTED_READY.json');made=doc(folder/'PRODUCED.json');prepdoc=doc(folder/'PREPARED.json')
   records.append(dict(bucket=b,batch=i,keys=n,counts=found['counts'],native=native,artifacts=found['artifacts'],expected=exp['expected'],candidate=made['output'],inputs=prepdoc['inputs']))
   counts.update(found['counts']);keys+=n
 need(keys==489677 and len(records)==525 and dict(counts)==done['counts'],'COMPLETE_DISJOINT_BATCH_COUNTS')
 save(H/'COLLECTION.json',dict(status='ALL525_ORIGINAL_BATCHES_NATIVE_AND_FROZEN_EXPECTATIONS_VERIFIED',keys=keys,buckets=64,batches=525,counts=dict(counts),records=records,prepare_natives=prepares,queue_terminal=pin(terminal),queue_started=pin(started),queue_launch=pin(Q/'LAUNCH.json'),first_root_acceptance=first['root'],source_queue_release=pin(Q/'RELEASE.json'),source_context_release=pin(C/'RELEASE.json'),finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,source_row_samples_newly_recomputed=0,formal_credit=0,efficacy_authorized=False))
if __name__=='__main__':main()
