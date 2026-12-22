"""One serial bounded queue; immutable failure, evidence-only resume, no post."""
from pathlib import Path
from collections import Counter
import ast,importlib.util,os,fcntl,json,sys,time,signal
from evidence import *

def supervisor():
 source=G/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_momrev_queue_original_supervisor',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
 node,=[n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'];code=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";need(code.count(old)==1,'EXACT_ORIGINAL_RESOURCE_BINDING')
 exec(compile(code.replace(old,'cap=1<<30'),str(source)+':momrev_oneGiB','exec'),vars(m));return m

def evidence_for(bucket,index,phase,plan):
 p=phase_artifact(bucket,index,phase);d=doc(p)
 if phase=='prepare':details=prepared(bucket,plan)
 else:
  folder=p.parent;pre=doc(folder/'PREPARED.json')
  if phase=='expected':need(d['inputs']==pre['inputs'],'EXPECTED_INPUT_BINDING');checked(d['expected']);details=dict(artifact=pin(p),expected=d['expected'])
  elif phase=='produce':need(d['expected_ready']==pin(folder/'EXPECTED_READY.json'),'PRODUCTION_EXPECTED_BINDING');checked(d['output']);details=dict(artifact=pin(p),output=d['output'])
  else:details=batch(bucket,index,plan['batch_counts'][index])
 return dict(artifact=pin(p),details=details)

def step(m,bucket,index,phase,plan):
 verify_release();name=task(bucket,index);folder=H/'native'/name;ep=folder/(phase+'.exit.json');proof=folder/(phase+'.verified.json');artifact=phase_artifact(bucket,index,phase)
 if proof.exists():
  old=doc(proof);need(old['native']==native(H,name,phase)and old['evidence']==evidence_for(bucket,index,phase,plan),'VERIFIED_EVIDENCE_DRIFT');return 'VERIFIED_REUSED'
 if ep.exists():
  # Crash after real child.wait before publishing proof: adopt only real exit0
  # and exact target artifacts. Never replay formula/overwrite original logs.
  native(H,name,phase);need(artifact.exists(),'PASSED_EXIT_WITHOUT_ARTIFACT')
 elif folder.exists()and any(folder.glob(phase+'.*'))or artifact.exists():
  raise RuntimeError('PARTIAL_OR_UNOWNED_PHASE_PRESERVED_NO_RETRY:'+name+':'+phase)
 else:m.phase(name,phase)
 ev=evidence_for(bucket,index,phase,plan);receipt=native(H,name,phase);save(proof,dict(status='REAL_NATIVE_AND_TARGET_ARTIFACT_VERIFIED',native=receipt,evidence=ev));return 'EXECUTED_OR_EXIT0_RECOVERED'

def preflight():
 plan=verify_release();first=reused_first(plan['buckets'][0]);return dict(status='EXACT64_BUCKET_PLAN_AND_FIRST_REUSE_VERIFIED_NOT_STARTED',keys=plan['keys'],buckets=64,batches=sum(len(r['batch_counts'])for r in plan['buckets']),first_reuse=first,formal_credit=0,official_write=False)

def main():
 need(sys.argv[1:]in[['preflight'],['run']],'EXACT_CLI')
 if sys.argv[1]=='preflight':r=preflight();(H/'PREFLIGHT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps({k:v for k,v in r.items()if k!='first_reuse'}));return
 plan=verify_release()
 for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
 with (H/'queue.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m=supervisor();first=reused_first(plan['buckets'][0]);run_id=f'{time.time_ns()}_{os.getpid()}';attempt=H/'attempts'/run_id;attempt.mkdir(parents=True)
  save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),scope='64_BUCKET_489677_OWN_STATE_CANDIDATE_NOT_FINAL',release=pin(H/'RELEASE.json')))
  def interrupt(signum,frame):raise KeyboardInterrupt('STOP_REQUESTED_QUEUE_DOES_NOT_RESUME')
  signal.signal(signal.SIGTERM,interrupt);signal.signal(signal.SIGINT,interrupt)
  complete=[];counts=Counter()
  try:
   for r in plan['buckets']:
    b=r['bucket'];failure=H/'failed'/f'bucket_{b:02d}.json';need(not failure.exists(),'PRIOR_BUCKET_FAILURE_PRESERVED_STOP')
    if b==0:
     if not(H/'FIRST_REUSED.json').exists():save(H/'FIRST_REUSED.json',dict(evidence=first))
     need(doc(H/'FIRST_REUSED.json')['evidence']==first,'FIRST_REUSE_DRIFT')
    else:step(m,b,None,'prepare',r)
    for i,n in enumerate(r['batch_counts']):
     if (b,i)!=(0,0):
      for phase in ['expected','produce','check']:step(m,b,i,phase,r)
     result=batch(b,i,n);counts.update(result['counts']);complete.append(dict(bucket=b,batch=i,**result))
     temp=H/'PROGRESS.next.json';temp.write_text(json.dumps(dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),completed_batches=len(complete),keys=sum(x['keys']for x in complete),counts=dict(counts),last=[b,i],formal_credit=0,final_factor_certified=False),indent=2));os.replace(temp,H/'PROGRESS.json')
   need(sum(x['keys']for x in complete)==489677,'FULL_PLAN_KEY_COUNT');save(attempt/'TERMINAL.json',dict(status='ALL64_BUCKET_OWN_STATE_CANDIDATES_CHECKED_NOT_FINAL_FACTOR',keys=489677,batches=len(complete),counts=dict(counts),records=complete,formal_credit=0,final_factor_certified=False))
  except BaseException as exc:
   (H/'failed').mkdir(exist_ok=True);f=H/'failed'/f'bucket_{b:02d}.json'
   if not f.exists():save(f,dict(bucket=b,error_type=type(exc).__name__,error=str(exc),completed_batches=len(complete),failure_preserved=True,no_automatic_retry=True))
   save(attempt/'TERMINAL_FAILED.json',dict(status='STOPPED_WITH_FAILURE_OR_INTERRUPT_REMAINING_UNSTARTED',bucket=b,error=str(exc),formal_credit=0));raise
if __name__=='__main__':main()
