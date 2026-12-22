"""Original scheduler over isolated state; then original future318 loop, no model polling."""
import fcntl,subprocess,sqlite3,time
from daily6_recovery_context import *

def command(action):return [doc(H/'config.json')['tasks'][0]['command'][0],'-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',str(H/'config.json'),'--policy',str(H/'policy.json'),action]
def verified():
 failed_prefix();db=sqlite3.connect((H/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True);rows=db.execute('select id,state,identity from tasks').fetchall();db.close();assert len(rows)==1 and rows[0][:2]==(TASK,'passed')
 root=H/'state/attempts'/TASK;native={}
 for phase in ['compute','check']:
  f=root/(phase+'-001');e,l,ad,c=[doc(f/n)for n in['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json']];assert e['native_exit']==e['supervisor_exit']==c['native_exit']==0 and e['reason']is None and e['pid']==e['adapter_pid']==ad['adapter_pid']==c['adapter_pid']
  for k in['pid','pgid','start_identity','claim_token','argv_sha256']:assert l[k]==ad[k]==c[k]
  native[phase]=pin(f/'exit.json')
 r=doc(root/'check-001/receipt.json');assert r['status']=='passed'and r['complete']is True and r['task_identity']==rows[0][2]and r['observed']['counts']==dict(structure=dict(mode='full',checked=56640,expected=56640,differences=0),numeric=dict(mode='prespecified_sample',checked=72,expected=72,differences=0))and r['comparison']==dict(mode='tolerance',passed=True,abs=1e-12,rel=1e-12)
 ready=doc(OUT/'RESULT_READY.json');assert ready['pid']==doc(root/'compute-001/exit.json')['pid']and ready['keys']==56640 and len(ready['partitions'])==38 and ready['recovery']['retained_keys']==20208 and ready['recovery']['new_keys']==36432
 for item in ready['partitions']:checked(item['pin'])
 for item in doc(H/'PLAN.json')['retained']:checked(item['source'])
 return dict(status='RECOVERY_FULL56640_STRUCTURE_AND72_ORIGINAL_SAMPLES_WAIT_ROOT',task=TASK,identity=rows[0][2],keys=56640,samples=72,native=native,receipt=pin(root/'check-001/receipt.json'),ready=pin(OUT/'RESULT_READY.json'),prefix_qa=ready['recovery']['prefix_check'],old_failed_native=doc(H/'PLAN.json')['failed_exit'],retained_keys=20208,new_keys=36432,retained_native_count=14,new_native_count=24,all_keys_independent_arithmetic=False,formal_posted=False)

def continue_original():
 p=doc(H/'PLAN.json');source=G/'other6_ordinary_execution_queue_v1/run.py';m=load(source,'_original_daily6_future318_queue');raw=source.read_text();fn=next(x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef)and x.name=='main');sites=[n for n in fn.body if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='jobs'for t in n.targets)and isinstance(n.value,ast.ListComp)];assert len(sites)==1
 fn.body.insert(fn.body.index(sites[0])+1,ast.parse("jobs=[j for j in jobs if j['task']in FUTURE_TASKS]\nassert [j['task']for j in jobs]==FUTURE_TASK_ORDER").body[0]);fn.body.insert(fn.body.index(sites[0])+2,ast.parse("assert [j['task']for j in jobs]==FUTURE_TASK_ORDER").body[0]);ast.fix_missing_locations(fn);folder=H/'future318';folder.mkdir();save(H/'CONTINUATION_BINDING.json',dict(pid=os.getpid(),private_run=pin(H/'run.py'),code_release=pin(H/'CODE_RELEASE.json'),original_queue=pin(source),future_tasks=p['future_tasks'],new_queue_directory=str(folder),original_math_scheduler_checker_and_post_unchanged=True));ns=vars(m)|dict(HERE=folder,FUTURE_TASKS=set(p['future_tasks']),FUTURE_TASK_ORDER=p['future_tasks']);ns['call']=FunctionType(m.call.__code__,ns);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source)+':exact_future318_projection_only','exec'),ns);ns['main']()

def main():
 assert len(sys.argv)==2 and sys.argv[1]in['preflight','recover','recover_then_continue'];mode=sys.argv[1];failed_prefix()
 if mode=='preflight':subprocess.run([sys.executable,'-B',str(H/'entry.py'),'preflight',str(OUT)],check=True);return
 with(H/'recovery.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);assert not(H/'LAUNCH.json').exists(),'NO_RETRY';sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
  save(H/'LAUNCH.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.argv),code_release=pin(H/'CODE_RELEASE.json')))
  # Original scheduler emits actual native launch/wait and checks resource/policy, not driver0.
  for action in ['plan','run']:
   with(H/('scheduler_'+action+'.log')).open('x')as log:
    child=subprocess.Popen(command(action),stdout=log,stderr=subprocess.STDOUT);code=child.wait();save(H/('scheduler_'+action+'.exit.json'),dict(pid=child.pid,native_exit=code,source='OWN_SUBPROCESS_WAIT'));assert code==0
  save(H/'VERIFIED_RECOVERY.json',verified())
  if mode=='recover_then_continue':continue_original()
if __name__=='__main__':main()
