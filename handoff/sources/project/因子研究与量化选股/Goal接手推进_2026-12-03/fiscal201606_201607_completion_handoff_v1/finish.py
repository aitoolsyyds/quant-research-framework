"""Thin completed-recovery evidence/plan and original56 scheduler handoff; no action on import."""
from pathlib import Path
from types import SimpleNamespace
from contextlib import closing
import hashlib,importlib.util,json,os,sqlite3,subprocess,sys,time
H=Path(__file__).resolve().parent;REC=H.parent/'fiscal201606_201607_recovery_v1';PIPE=H.parents[1]/'本地自动流水线_2026-12-03';TASK='fiscal162.201606.201607';PYTHON='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python'
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',REC/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==REC/'binding.py'
v=b.load_file(REC/'verify.py','_fiscal606607_verify_v1');bridge=b.load_file(REC/'posting_bridge.py','_fiscal606607_posting_bridge_v1');restore=b.load_file(REC/'state_restore.py','_fiscal606607_state_restore_v1');state=restore.state

def pin(p):
 p=Path(p);body=p.read_bytes();return dict(path=str(p),bytes=len(body),sha256=hashlib.sha256(body).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'PIN_DRIFT';return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,j):
 with Path(p).open('x')as f:json.dump(j,f,indent=2);f.write('\n')
 return pin(p)

def preflight():
 plan=doc(H/'PLAN.json')
 for r in plan['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 # Only read frozen release pins; never touch currently-held scheduler owner/conductor locks.
 for r in doc(checked(plan['recovery_release']))['pins']:checked(r)
 assert plan['source_task']==TASK and plan['candidate_ids']==[r['id']for r in doc(REC/'STATE_RESTORE_PLAN.json')['candidates']]
 return plan

def dependency():
 preflight();return restore.recovery_dependency()

def evidence_and_plan():
 dep=dependency();ctl=doc(REC/'RECOVERY_PLAN.json');out=Path(ctl['tasks'][TASK]['new_output']);evidence=H/'EVIDENCE.json'
 if not evidence.exists():
  paths=[REC/'RECOVERY_PLAN.json',REC/'CODE_PINS.json',REC/'CODE_RELEASE.json',out/'RECOVERY_INDEPENDENT_CHECK.json',out/'RECOVERY_PRODUCED.json',REC/'posting_bridge.py',H/'finish.py',H/'CODE_RELEASE.json']
  for phase in ['compute','check']:paths.extend(REC/'native'/TASK/(phase+x)for x in ['.launch.json','.exit.json'])
  paths.extend(Path(p)for p in doc(REC/'CODE_PINS.json'));refs={str(p):pin(p)for p in paths};save(evidence,dict(status='FISCAL201606_201607_COMPLETED_NATIVE_EVIDENCE_FROZEN_NOT_POSTED',task=TASK,pins=refs,original_scheduler_state_preserved=True,effects=False))
 frozen=doc(evidence);assert frozen['task']==TASK
 for r in frozen['pins'].values():checked(r)
 # Reuse exact original transaction functions; only HERE points to this evidence/plan directory.
 ns=bridge.original_transaction();ns['HERE']=H;report=ns['plan']()
 assert report['official_write']is False and report['added_recovery_keys']==765450 and not report['exceptions']
 result=dict(status='ACTUAL_COMPLETED_RECOVERY_ORIGINAL_TRANSACTION_PLAN_ONLY',dependency=dep,evidence=pin(evidence),original_plan=report,official_write=False)
 target=H/'POSTING_PLAN.json'
 if target.exists():assert doc(target)==result,'PLAN_DRIFT'
 else:save(target,result)
 return result

def rows_readonly(root):
 with sqlite3.connect((Path(root)/'pipeline.sqlite3').as_uri()+'?mode=ro',uri=True)as db:
  db.row_factory=sqlite3.Row;return{r['id']:dict(r)for r in db.execute('SELECT * FROM tasks')}

def post_apply_readback():
 p=doc(REC/'STATE_RESTORE_PLAN.json');complete=doc(REC/'STATE_APPLY_COMPLETE.json');assert complete['status']=='EXACT56_ORIGINAL_UPDATE_RESTORED_NO_QUEUE_STARTED'and complete['dependency']==dependency()
 checked(complete['journal']);journal=doc(complete['journal']['path']);assert journal['candidates']==p['candidates']
 expected={r['id']:r for r in complete['changed']};assert len(expected)==56 and set(expected)=={r['id']for r in p['candidates']}
 rows=rows_readonly(p['root']);assert all(rows[k]==r and r['state']=='pending'for k,r in expected.items())
 for r in p['protected_rows']:assert rows[r['id']]==r,'PROTECTED_SOURCE_ROWS_CHANGED'
 return p,rows

def scheduler_argv():
 p=doc(REC/'STATE_RESTORE_PLAN.json');return[PYTHON,'-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',p['config']['path'],'--policy',p['registry']['path'],'run']

def continue_after_adoption():
 plan=preflight();dep=dependency();posted_plan=doc(H/'POSTING_PLAN.json');assert posted_plan['dependency']==dep
 selection=doc(H/'ROOT_CONTINUE_SELECTION.json');assert selection['status']=='ROOT_APPROVED_EXACT56_RESTORE_AND_ORIGINAL_SCHEDULER_NEW_OWNER'and selection['plan']==pin(H/'PLAN.json')and selection['code_release']==pin(H/'CODE_RELEASE.json')and selection['posting_plan']==pin(H/'POSTING_PLAN.json')and selection['recovery_adoption']==dep['root_adoption']
 assert not(H/'SCHEDULER_LAUNCH.json').exists(),'NO_BLIND_OWNER_RESTART'
 # This original script itself acquires owner+conductor, rechecks exact original56 rows and appends original transitions.
 if not(REC/'STATE_APPLY_COMPLETE.json').exists():
  argv=[PYTHON,'-B',str(REC/'state_restore.py'),'apply'];log=H/'STATE_APPLY.log'
  with log.open('x')as f:child=subprocess.Popen(argv,stdout=f,stderr=subprocess.STDOUT,start_new_session=True);code=child.wait()
  save(H/'STATE_APPLY_WAIT.json',dict(argv=argv,pid=child.pid,native_exit=code,source='OWN_SUBPROCESS_WAIT',log=pin(log)))
  assert code==0,'ORIGINAL_STATE_RESTORE_FAILED_PRESERVE'
 p,before=post_apply_readback();argv=scheduler_argv();assert TASK not in plan['candidate_ids']
 with(H/'SCHEDULER.log').open('x')as log:
  child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,start_new_session=True);identity=v.process_identity(child.pid);save(H/'SCHEDULER_LAUNCH.json',dict(argv=argv,pid=child.pid,identity=identity,state_apply=pin(REC/'STATE_APPLY_COMPLETE.json'),dependency=dep))
  code=child.wait()
 save(H/'SCHEDULER_EXIT.json',dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',log=pin(H/'SCHEDULER.log')))
 after=rows_readonly(p['root']);candidate={r['id']:after[r['id']]for r in p['candidates']};protected={r['id']:after[r['id']]for r in p['protected_rows']}
 assert all(protected[r['id']]==r for r in p['protected_rows']),'PROTECTED_ROWS_CHANGED_DURING_SCHEDULER'
 passed=[k for k,r in candidate.items()if r['state']=='passed'];assert len(passed)==56,('FUTURE56_NOT_ALL_PASSED',len(passed),code)
 # The unchanged89-task scheduler can return1 because its original3failed/2blocked are deliberately preserved.
 assert code in [0,1],'ORIGINAL_SCHEDULER_NATIVE_ERROR'
 save(H/'TERMINAL.json',dict(status='EXACT56_PASSED_ORIGINAL_SCHEDULER_EXIT_PRESERVED_WAIT_ROOT_COLLECTOR',scheduler_exit=pin(H/'SCHEDULER_EXIT.json'),actual_scheduler_native_exit=code,new56_passed=passed,protected_rows_unchanged=True,original_failed_not_forged_passed=True,official_post=False))

def main():
 assert len(sys.argv)==2 and sys.argv[1]in ['preflight','freeze-plan','continue'];mode=sys.argv[1]
 if mode=='preflight':preflight();print('HANDOFF_SOURCE_METADATA_PREFLIGHT_ONLY_NO_LOCK_OR_FORMULA');return
 if mode=='freeze-plan':print(json.dumps(evidence_and_plan()));return
 continue_after_adoption()
if __name__=='__main__':main()
