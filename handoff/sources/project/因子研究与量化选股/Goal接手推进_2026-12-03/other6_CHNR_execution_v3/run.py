"""Single original scheduler lane; original oracle phase and scheduler own true receipts; no post."""
from pathlib import Path
import sys,os,json,time,fcntl,subprocess,sqlite3,shutil,inspect,importlib.util
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;G=H.parent;P=G/'other6_CHNR_delta_preparation_v1';PIPE=G.parent/'本地自动流水线_2026-12-03';PY=G.parents[1]/'.venv-qlib/bin/python'
sys.path.insert(0,str(H));import build as B
s=importlib.util.spec_from_file_location('_CHNR_original_bounded_oracle',G/'fiscal_partial_recovery/supervise.py');O=importlib.util.module_from_spec(s);sys.modules[s.name]=O;s.loader.exec_module(O);text=inspect.getsource(O.phase);text=text.replace("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30');ns=vars(O)|dict(HERE=H);exec(compile(text,str(O.__file__)+':same1GiB_serial_oracle','exec'),ns)
def save(p,r):p.write_text(json.dumps(r,indent=2))
def gate(y):
 deadline=time.monotonic()+21600
 while True:
  cpu=[]
  for i in range(3):
   cpu.append(sum(map(float,subprocess.check_output(['ps','-axo','%cpu='],text=True).split())))
   if i<2:time.sleep(5)
  rss=0
  for row in subprocess.check_output(['ps','-axo','rss=,command='],text=True).splitlines():
   if 'python'in row.lower():
    n,*_=row.strip().split(maxsplit=1);rss+=int(n)*1024
  pressure=subprocess.run(['sysctl','-n','kern.memorystatus_vm_pressure_level'],capture_output=True,text=True);normal=pressure.returncode==0 and pressure.stdout.strip()=='1';disk=shutil.disk_usage(G).free;ok=max(cpu)<=1650 and rss+(1<<30)<=18<<30 and disk>=40<<30 and normal
  save(H/'RESOURCE_CURRENT.json',dict(year=y,cpu=cpu,python_rss_conservative=rss,reserved_native=1<<30,disk_free=disk,memory_pressure=pressure.stdout.strip(),admitted=ok))
  if ok:return
  assert time.monotonic()<deadline,'RESOURCE_ADMISSION_WAIT_LIMIT';time.sleep(30)
def call(y,phase,argv):
 root=H/'driver_native'/y;root.mkdir(parents=True,exist_ok=True);p=subprocess.Popen(argv,stdout=(root/(phase+'.log')).open('x'),stderr=subprocess.STDOUT);save(root/(phase+'.launch.json'),dict(pid=p.pid,identity=O.process_identity(p.pid),argv=argv));code=p.wait();save(root/(phase+'.exit.json'),dict(pid=p.pid,native_exit=code,source='OWN_SUBPROCESS_WAIT'));assert code==0,(y,phase,code)
def main():
 with(H/'queue.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'STARTED.json',dict(pid=os.getpid(),identity=O.process_identity(os.getpid()),at=datetime.now(timezone.utc).isoformat(),kind='SINGLE_CHNR_DELTA_LANE_NO_POST'));done=json.loads((G/'other6_CHNR_execution_v2/PROGRESS.json').read_text())['completed'];assert len(done)==1 and done[0]['year']=='2010';proof=json.loads((G/'other6_CHNR_2010_plan_alias_review_v1/REVIEW.json').read_text());assert proof['keys']==1512 and proof['inverse_restores_old_exact']and proof['expected_values_unchanged'];save(H/'REUSED_2010.json',dict(owner=str(G/'other6_CHNR_execution_v2/years/2010'),review=B.pin(G/'other6_CHNR_2010_plan_alias_review_v1/REVIEW.json'),record=done[0],recomputed=False))
  try:
   for y in map(str,range(2011,2026)):
    gate(y);dest=H/'years'/y
    if y!='2010':
     task='other6.CHNR.oracle.'+y
     for phase in ['projection','expected']:ns['phase'](task,phase)
     B.build(y,P/'years'/y/'EXPECTED_CANDIDATE_EXECUTION_V2.json',(H/'native'/task,'projection'),(H/'native'/task,'expected'))
    call(y,'preflight',[str(PY),'-B',str(H/'production_entry.py'),str(dest),'preflight']);base=[str(PY),'-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',str(dest/'config.json'),'--policy',str(dest/'policy.json')];call(y,'compile',base+['plan']);call(y,'scheduler',base+['run'])
    with sqlite3.connect((dest/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True)as db:states=db.execute('select id,state from tasks').fetchall()
    assert states==[('other39-daily6.CHNR.'+y,'passed')],('ORIGINAL_SCHEDULER_NOT_PASSED',states)
    r=json.loads((dest/'outputs/real_first/RESULT_READY.json').read_text());assert r['keys']==len(json.loads((P/'years'/y/'TARGETS_DELTA.json').read_text())['dates'])*6;done.append(dict(year=y,task=states[0][0],keys=r['keys'],result=B.pin(dest/'outputs/real_first/RESULT_READY.json'),states=r['states'],scope='ONLY_CHNR_DELTA_NOT_WHOLE_BUCKET'));save(H/'PROGRESS.json',dict(completed=done,keys=sum(x['keys']for x in done),formal_credit=0))
   save(H/'TERMINAL.json',dict(status='ALL16_CHNR_DELTA_ORIGINAL_SCHEDULER_CHECK_PASSED_WAIT_ROOT_NO_POST',records=done,keys=sum(x['keys']for x in done),formal_credit=0))
  except BaseException as e:save(H/'FAILED.json',dict(error=repr(e),no_auto_retry=True));raise
if __name__=='__main__':main()
