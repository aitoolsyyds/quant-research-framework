"""Explicit single native, same 1GiB supervisor and <=12 blocks per subprocess."""
import sys,os,fcntl,json
import production as p
def main():
 action,bucket,year,mode,*tail=sys.argv[1:];bucket=int(bucket);own=p.scope_path(bucket,year,mode)
 if action=='prepare':
  p.need(not tail,'EXACT_PREPARE');print(json.dumps(p.prepare(bucket,year,mode)));return
 for ref in p.doc(own/'PRODUCTION_RELEASE.json')['pins']:p.checked(ref)
 p.need(action=='native'and len(tail)==1,'EXPLICIT_NATIVE_ONLY');native=int(tail[0]);queue=p.doc(own/'QUEUE.json');job=next(x for x in queue['jobs']if x['native']==native)
 p.need(not(own/f'CHECK_{native}.json').exists(),'DO_NOT_RECOMPUTE_CHECKED_NATIVE')
 with(own/'owner.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
  sys.path.insert(0,str(p.GENERIC))
  original=p.load(p.GENERIC/'run.py','_production_original_supervisor')
  for segment in range(1,job['maximum_native_segments']+1):
   task=f'{native}_segment{segment:03d}';p.need(not(own/'native'/task/'compute.launch.json').exists(),'EXISTING_PHASE_REQUIRES_ROOT_RESUME_REVIEW')
   original.phase(own,task,'compute');result=p.doc(own/'segments'/(task+'.json'));p.need(result['result']['published']<=12,'MAX12_NEW_BLOCKS')
   if result['result']['complete']:break
  p.need(result['result']['complete'],'COMPLETE_BEFORE_CHECK');original.phase(own,str(native),'check')
  print(json.dumps(dict(native=native,receipt=p.pin(own/f'CHECK_{native}.json'),formal_increment=0)))
if __name__=='__main__':main()
