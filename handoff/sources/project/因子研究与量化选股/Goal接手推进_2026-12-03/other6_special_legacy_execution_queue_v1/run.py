"""Original bounded oracle, scheduler, checker and shared ledger, one frozen job at a time."""
from pathlib import Path
import json,hashlib,subprocess,fcntl,os,datetime,sqlite3,shutil,sys
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PREP=BASE/'other6_full_history_preparation_v1';PIPE=BASE.parent/'本地自动流水线_2026-12-03';PYTHON=str(Path(sys.executable));ORIGINAL_POST=BASE/'other6_full_history_smoke_v1/post.py'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
def call(task,phase,argv):
 out=HERE/'native'/task;out.mkdir(parents=True,exist_ok=True);save(out/(phase+'.launch.json'),dict(argv=argv,parent_pid=os.getpid(),at=datetime.datetime.now(datetime.timezone.utc).isoformat(),effects=False))
 with (out/(phase+'.log')).open('x') as log:c=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT);code=c.wait()
 save(out/(phase+'.exit.json'),dict(pid=c.pid,native_exit=code,source='OWN_SUBPROCESS_WAIT',effects=False));assert code==0,(task,phase,code)
def main():
 with (HERE/'writer.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  files=[PREP/n for n in ['ALL_SCOPE_READY.json','recover_special_legacy_v1.py','run_special_legacy_oracle_v1.py','build_ordinary_production_v1.py','oracle_job.py']]+[ORIGINAL_POST,Path(__file__).resolve()];pins=[pin(p) for p in files];save(HERE/'RELEASE.json',dict(pins=pins,effects=False))
  def verify():
   for r in pins:assert pin(Path(r['path']))==r,'EXECUTION_QUEUE_CODE_DRIFT'
   assert shutil.disk_usage(BASE).free>8*(1<<30),'MIN_FREE_DISK'
  jobs=json.loads((PREP/'ALL_SCOPE_READY.json').read_bytes())['records'];done=[]
  accepted={'other39-daily6.44.2010','other39-daily6.00.2010','other39-daily6.00.2012','other39-daily6.00.2020'}
  jobs=[j for j in jobs if j['bucket'] in {27,30} and int(j['year'])<2024 and j['task'] not in accepted]
  save(HERE/'QUEUE.json',dict(tasks=[j['task'] for j in jobs],keys=sum(json.loads(Path(j['scope']['path']).read_bytes())['keys'] for j in jobs),previously_accepted=sorted(accepted),special_contract_buckets_excluded=[],effects=False))
  for job in jobs:
   verify();task=job['task'];own=PREP/task/'execution_v1';assert (own/'READY.json').is_file(),'SCOPE_NOT_PREPARED_YET';assert pin(Path(job['scope']['path']))==job['scope'];frozen=json.loads(Path(job['scope']['path']).read_bytes())
   call(task,'oracle',[PYTHON,'-B',str(PREP/'run_special_legacy_oracle_v1.py'),task]);verify()
   call(task,'bind',[PYTHON,'-B',str(PREP/'build_ordinary_production_v1.py'),task]);verify()
   b,y=task.split('.')[-2:];dest=BASE/('other6_native_'+b+'_'+y+'_v1');cfg=dest/'config.json';policy=dest/'policy.json';base=[PYTHON,'-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',str(cfg),'--policy',str(policy)]
   call(task,'compile',base+['plan']);call(task,'scheduler',base+['run'])
   c=sqlite3.connect((dest/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True);row=c.execute('select id,state from tasks').fetchall();c.close();assert row==[(task,'passed')],'NATIVE_SCHEDULER_TASK_NOT_PASSED'
   source=ORIGINAL_POST.read_text();assert "TASK='other39-daily6.00.2010'" in source;source=source.replace("TASK='other39-daily6.00.2010'",'TASK='+repr(task)).replace('70410',str(frozen['keys']));(dest/'post.py').write_text(source)
   call(task,'post',[PYTHON,'-B',str(dest/'post.py')]);call(task,'duplicate_noop',[PYTHON,'-B',str(dest/'post.py')]);posted=json.loads((dest/'POSTED.json').read_bytes());assert posted['added']==[]
   done.append(dict(task=task,keys=frozen['keys'],samples=frozen['sample_count'],acceptance=pin(dest/'ROOT_ACCEPTANCE.json'),post=pin(dest/'POSTED.json')))
   temp=HERE/'PROGRESS.tmp';temp.write_text(json.dumps(done,ensure_ascii=False,indent=2));temp.replace(HERE/'PROGRESS.json')
  save(HERE/'TERMINAL.json',dict(status='SPECIAL_BUCKETS_PRE2024_QUEUE_CALCULATED_CHECKED_POSTED',jobs=len(done),keys=sum(x['keys'] for x in done),all_keys_independent_arithmetic=False,efficacy_authorized=False,effects=False))
if __name__=='__main__':
 try:main()
 except BaseException as e:
  save(HERE/'FAILURE.json',dict(status='STOPPED_WITH_REAL_FAILURE',exception=repr(e),effects=False));raise
