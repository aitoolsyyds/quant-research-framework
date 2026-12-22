"""Wait on the real first special task, then use original scheduler/checker/post transaction."""
from pathlib import Path
import sys,json,subprocess,sqlite3,time,os,hashlib,fcntl
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PREP=BASE/'other6_full_history_preparation_v1';PIPE=BASE.parent/'本地自动流水线_2026-12-03';PYTHON=sys.executable
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
def run(task,phase,argv):
 with (HERE/(task+'.'+phase+'.log')).open('x') as log:p=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT);code=p.wait()
 save(HERE/(task+'.'+phase+'.exit.json'),dict(pid=p.pid,argv=argv,native_exit=code,source='OWN_SUBPROCESS_WAIT',effects=False));assert code==0,(task,phase,code)
def post(task):
 b,y=task.split('.')[-2:];dest=BASE/('other6_native_'+b+'_'+y+'_v1');plan=json.loads((PREP/task/'execution_v1/PLAN.json').read_bytes());source=(BASE/'other6_full_history_smoke_v1/post.py').read_text().replace("TASK='other39-daily6.00.2010'",'TASK='+repr(task)).replace('70410',str(plan['output_keys'])).replace('checked=72','checked=84').replace('expected=72','expected=84').replace('samples=72','samples=84').replace('AND72','AND84')
 with (dest/'post.py').open('x') as f:f.write(source)
 run(task,'formal_post',[PYTHON,'-B',str(dest/'post.py')]);run(task,'formal_duplicate',[PYTHON,'-B',str(dest/'post.py')]);return pin(dest/'ROOT_ACCEPTANCE.json')
def main():
 with (HERE/'finish_four_v2.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);first=BASE/'other6_native_27_2024_v1';launch=json.loads((first/'NATIVE_LAUNCH.json').read_bytes());identity=process_identity(launch['pid']);save(HERE/'FIRST_NATIVE_WAIT_v2.json',dict(pid=launch['pid'],identity=identity,launch=pin(first/'NATIVE_LAUNCH.json'),effects=False));start=time.monotonic()
  while True:
   c=sqlite3.connect((first/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True);row=c.execute('select state,reason from tasks').fetchone();c.close()
   if row[0]=='passed':break
   assert row[0] in {'running','pending','checking'} and process_identity(launch['pid'])==identity and identity is not None and time.monotonic()-start<7500,('FIRST_SPECIAL_NATIVE_NOT_SUCCESSFUL',row)
   time.sleep(2)
  receipts=[post('other39-daily6.27.2024')]
  for task in ['other39-daily6.27.2025','other39-daily6.30.2024','other39-daily6.30.2025']:
   assert (PREP/task/'execution_v1/SPECIAL_ORACLE_TERMINAL.json').is_file();run(task,'bind_production',[PYTHON,'-B',str(PREP/'build_special_production_v1.py'),task]);b,y=task.split('.')[-2:];dest=BASE/('other6_native_'+b+'_'+y+'_v1');argv=[PYTHON,'-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',str(dest/'config.json'),'--policy',str(dest/'policy.json')];run(task,'compile',argv+['plan']);run(task,'scheduler',argv+['run']);c=sqlite3.connect((dest/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True);assert c.execute('select state from tasks').fetchall()==[('passed',)];c.close();receipts.append(post(task))
  save(HERE/'FOUR_PRODUCTION_TERMINAL.json',dict(status='ALL_FOUR_SPECIAL_BUCKET_YEAR_NATIVE_COMPUTE_CHECK_AND_POST_PASSED',samples=336,acceptance=receipts,all_keys_independent_arithmetic=False,efficacy_authorized=False,effects=False))
if __name__=='__main__':
 try:main()
 except BaseException as e:save(HERE/'FOUR_PRODUCTION_FAILURE_v2.json',dict(exception=repr(e),effects=False));raise
