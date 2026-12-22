"""Serial original-bounded phases; evidence-only resume; failed bucket stops."""
from shared import *
from evidence import prepare_proof,batch_proof,reuse12
from collections import Counter
import ast,fcntl,os,signal,time,argparse

def supervisor():
 p=G/'fiscal_partial_recovery/supervise.py';m=load('_momvol_full_original_native_supervisor',p);m.HERE=H
 n,=[n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(p.read_text(),n);old="cap=(3 if kind=='compute' else 2)*(1<<30)";need(code.count(old)==1,'ORIGINAL_RESOURCE_PARAMETER')
 exec(compile(code.replace(old,'cap=1<<30'),str(p)+':momvol_oneGiB','exec'),vars(m));need(callable(m.process_identity)and callable(m.phase),'ACTUAL_NATIVE_INTERFACES');return m

def artifact(b,i,phase):return H/'runs'/f'bucket_{b:02d}'/('PREPARED_BUCKET.json'if phase=='prepare'else f'batch_{i:02d}/'+{'expected':'EXPECTED_READY.json','produce':'PRODUCED.json','check':'CHECK.json'}[phase])
def proof(b,i,phase,r):
 p=artifact(b,i,phase);d=doc(p)
 if phase=='prepare':prepare_proof(b,r)
 elif phase=='check':batch_proof(b,i,r['batch_counts'][i])
 elif phase=='expected':checked(d['expected']);need(d['prepared']==pin(p.parent/'PREPARED.json'),'EXPECTED_PREPARED')
 else:checked(d['output']);need(d['expected_ready']==pin(p.parent/'EXPECTED_READY.json'),'PRODUCT_EXPECTED')
 return pin(p)
def step(m,b,i,phase,r):
 verify();name=task(b,i);f=H/'native'/name;ep=f/(phase+'.exit.json');verified=f/(phase+'.verified.json');p=artifact(b,i,phase)
 if verified.exists():
  old=doc(verified);need(old['native']==native(H,name,phase)and old['artifact']==proof(b,i,phase,r),'VERIFIED_EVIDENCE_DRIFT');return 'REUSED'
 if ep.exists():native(H,name,phase);need(p.exists(),'EXIT0_WITHOUT_ARTIFACT')
 elif p.exists()or(f.exists()and any(f.glob(phase+'.*'))):raise RuntimeError('PARTIAL_NATIVE_PRESERVED_NO_RETRY')
 else:m.phase(name,phase)
 a=proof(b,i,phase,r);save(verified,dict(native=native(H,name,phase),artifact=a));return 'EXECUTED_OR_VERIFIED_EXIT0_RECOVERY'

def main():
 parser=argparse.ArgumentParser();parser.add_argument('action',choices=['run']);parser.add_argument('--max-new-batches',type=int);args=parser.parse_args();need(args.max_new_batches is None or args.max_new_batches>0,'POSITIVE_BOUNDED_BATCH_LIMIT');plan=verify();first=reuse12()
 for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
 with (H/'queue.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m=supervisor();a=H/'attempts'/f'{time.time_ns()}_{os.getpid()}';a.mkdir(parents=True);save(a/'STARTED.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),release=pin(H/'RELEASE.json')))
  def stop(s,f):raise KeyboardInterrupt('OWN_QUEUE_STOPPED')
  for s in [signal.SIGTERM,signal.SIGINT]:signal.signal(s,stop)
  completed=[];counts=Counter(first['counts']);keys=12;new_batches=0
  try:
   for r in plan['buckets']:
    b=r['bucket'];need(not(H/'failed'/f'bucket_{b:02d}.json').exists(),'OLD_FAILURE_PRESERVED')
    step(m,b,None,'prepare',r)
    for i,n in enumerate(r['batch_counts']):
     changed=False
     for phase in ['expected','produce','check']:changed=step(m,b,i,phase,r)!='REUSED'or changed
     found=batch_proof(b,i,n);counts.update(found['counts']);keys+=n;completed.append(dict(bucket=b,batch=i,**found));tmp=H/'PROGRESS.next.json';tmp.write_text(json.dumps(dict(completed_batches=len(completed),keys=keys,counts=dict(counts),reused_keys=12,formal_credit=0),indent=2));os.replace(tmp,H/'PROGRESS.json')
     if changed:new_batches+=1
     if args.max_new_batches is not None and new_batches>=args.max_new_batches:
      save(a/'BOUNDED_STOP.json',dict(status='BOUNDED_VERIFIED_BATCH_LIMIT_REACHED_NOT_FULL_SCOPE',new_batches=new_batches,verified_keys=keys,records=completed,reused12=first,formal_credit=0,final_factor_certified=False));return
   need(keys==489677,'COMPLETE_SCOPE_KEYS');save(a/'TERMINAL.json',dict(status='ALL64_MOMVOL_OWN_BOUND_CANDIDATES_NATIVE_CHECKED_NOT_FINAL_FACTOR',keys=keys,counts=dict(counts),records=completed,reused12=first,formal_credit=0,final_factor_certified=False))
  except BaseException as e:
   (H/'failed').mkdir(exist_ok=True);p=H/'failed'/f'bucket_{b:02d}.json'
   if not p.exists():save(p,dict(bucket=b,error=str(e),no_auto_retry=True))
   save(a/'TERMINAL_FAILED.json',dict(status='FAILURE_PRESERVED_REMAINING_UNSTARTED',error=str(e),formal_credit=0));raise
if __name__=='__main__':main()
