from pathlib import Path
import sys,json,os,time,subprocess,shutil,fcntl
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import api
assert Path(api.__file__).resolve()==H/'api.py'
sys.path.insert(0,str(api.G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def resource():
 rows=subprocess.check_output(['ps','-axo','pid=,%cpu=,rss=,command='],text=True).splitlines();parsed=[r.strip().split(None,3)for r in rows];cpu=sum(float(r[1])for r in parsed);research=sum(int(r[2])*1024 for r in parsed if '/Users/LOCAL_USER/Documents/项目/量化研究/'in r[3]);pressure=int(subprocess.check_output(['sysctl','-n','kern.memorystatus_vm_pressure_level'],text=True));free=shutil.disk_usage(H).free
 return dict(at=time.time(),cpu=cpu,research_rss=research,pressure=pressure,disk_free=free)
def admission(limits):
 while True:
  values=[]
  for i in range(3):
   values.append(resource())
   if i<2:time.sleep(5)
  good=all(v['cpu']<=limits['cpu_launch_gate_percent']and v['research_rss']+limits['technical_process_tree_rss_bytes']<=limits['research_aggregate_rss_admission_bytes']and v['pressure']==1 and v['disk_free']>=limits['min_disk_free_bytes']for v in values)
  with(H/'ADMISSION.jsonl').open('a')as f:f.write(json.dumps(dict(allowed=good,values=values))+'\n')
  if good:return values
  time.sleep(15)
def main():
 mode=sys.argv[1];assert mode in ['preflight','run'];cfg,p,l=api.release();ns,_,proof=api.bound();allocation=api.remaining(api.scope(),p,'compute');assert ns['guard'].budget_metadata.output_cap==1<<30 and p['rss_cap']==2<<30 and len(p['sources'])==77
 if mode=='preflight':print(json.dumps(dict(status='FULL77_ORIGINAL_MATH_PROFILE_WIRED_NOT_YET_COMPUTED',resources=l,time=allocation,profile=cfg['resource_profile'],proof=proof,formula_calls=0)));return
 api.selection('compute',p);api.selection('storage',p)
 with(H/'execution.lock').open('a')as lock,(api.Q/'queue.lock').open('r')as old:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(old,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not api.scope().exists()and not(Path(cfg['original_day'])/'native').exists(),'NO_RETRY_OR_CONCURRENT_ORIGINAL'
  window=admission(l);api.guard(p);own=api.scope();own.mkdir();ref=api.pin(H/'recover.py');(own/'recover.py').write_text("from pathlib import Path\nimport sys,hashlib,importlib.util\nr="+repr(ref)+"\np=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']\nsys.path.insert(0,str(p.parent))\ns=importlib.util.spec_from_file_location('_profile_exact_native_recover',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.main(Path(__file__).resolve().parent)\n")
  api.save(H/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.orig_argv),release=api.pin(H/'RELEASE.json'),profile=cfg['resource_profile'],resources=l,admission=window,original_remaining=allocation))
  phase=api.make_phase()
  try:
   phase(own,p,'compute');compute=api.native('compute','NUMERICAL_RESULT.json');phase(own,p,'storage');storage=api.native('storage','STORAGE_RESULT.json');r=api.doc(own/'STORAGE_RESULT.json');assert r['keys']==107
   api.save(H/'TERMINAL.json',dict(status='ORIGINAL_FULL77_107_NEW_PROFILE_COMPUTE_AND_COLD0_WAIT_ROOT_NOT_FULL265',compute=compute,storage=storage,profile=cfg['resource_profile'],resources=l,remaining_compute=api.remaining(own,p,'compute'),remaining_storage=api.remaining(own,p,'storage'),annual_bytes=api.guard(p),keys=107,formal_credit=0))
  except BaseException as e:api.save(H/'FAILED.json',dict(error=repr(e),retry=False,profile=cfg['resource_profile']));raise
if __name__=='__main__':main()
