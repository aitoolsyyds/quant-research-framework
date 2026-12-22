"""Same-process original parent supervisor; only ROOT-selected69 and independent94."""
from pathlib import Path
import sys,json,time,fcntl,os,subprocess,importlib.util
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import bridge as B
s=importlib.util.spec_from_file_location('_controlled_exact_pair_phase',H/'run.py');M=importlib.util.module_from_spec(s);s.loader.exec_module(M)
sys.path.insert(0,str(B.G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def main():
 cfg,p=B.release();r=B.doc(H/'ROOT_SELECTION.json');assert r['stages']==['partial69','inspect94'],'EXACT_TWO_PHASE_AUTHORIZATION_ONLY';B.selection('partial69');B.selection('inspect94')
 original=Path(cfg['original_day']);assert not(original/'native').exists()and not(original/'DAY_ACCEPTED.json').exists()and not(H/'attempts').exists(),'NO_PRIOR_NATIVE_OR_RETRY'
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
 with(H/'pair.lock').open('a')as lock,(B.Q/'queue.lock').open('r')as oldlock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(oldlock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  windows=[]
  while True:
   v=[]
   for i in range(3):
    v.append(sum(float(x)for x in subprocess.check_output(['ps','-axo','%cpu='],text=True).split()))
    if i<2:time.sleep(5)
   windows.append(dict(at=time.time(),cpu=v,allowed=max(v)<=1650));(H/'CPU_WINDOWS.json').write_text(json.dumps(windows,indent=2)+'\n')
   if max(v)<=1650:break
   time.sleep(15)
  used=B.guard(p);assert used==B.total_bytes(p)and used<256<<20
  allocation=B.remaining(B.stage_scope('partial69'),p,'compute');assert allocation['original_block']=='block_236'and allocation['remaining_seconds']<=7200
  B.save(H/'PAIR_STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.orig_argv),release=B.pin(H/'RELEASE.json'),pair_code=B.pin(H/'PAIR_RELEASE.json'),selection=B.pin(H/'ROOT_SELECTION.json'),scope=cfg['original_day'],scope_keys=107,planned_partial_keys=94,annual_bytes_before=used,annual_headroom_before=(256<<20)-used,original_compute_allocation=allocation,first69_or_full107_success_not_claimed=True))
  try:
   M.phase('partial69');M.phase('inspect94');inspection=B.native('inspect94','inspect','INSPECTION.json');B.save(H/'PAIR_TERMINAL.json',dict(status='CONTROLLED_PARTIAL69_NATIVE0_AND_INDEPENDENT94_NATIVE0_WAIT_ROOT_NOT_FULL107',inspection=inspection,partial=B.native('partial69','compute','PARTIAL_RESULT.json'),original_remaining_compute=B.remaining(B.stage_scope('partial69'),p,'compute'),original_remaining_storage=B.remaining(B.stage_scope('inspect94'),p,'inspect'),annual_bytes_after=B.guard(p),remaining8_not_started=True,full107_complete=False,formal_credit=0))
  except BaseException as e:B.save(H/'PAIR_FAILED.json',dict(error=repr(e),no_auto_retry=True,remaining8_not_started=True,formal_credit=0));raise
if __name__=='__main__':main()
