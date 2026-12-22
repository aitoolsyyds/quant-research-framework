"""Dry-run by default; narrowly restore56 original stale-path rows only after adopted mixed recovery."""
from pathlib import Path
import json,sys,sqlite3,importlib.util
from contextlib import closing
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
v=b.load_file(H/'verify.py','_fiscal606607_verify_v1');PIPE=v.PIPE;pin=v.pin;checked=v.checked;no_pipeline_owner=v.no_pipeline_owner;phase_evidence=v.phase_evidence
sys.path.insert(0,str(PIPE/'scheduler_v2'));b.guard_original_imports();state=b.load_file(PIPE/'scheduler_v2/state.py','_fiscal606607_scheduler_state_v1');load_plan=b.load_file(PIPE/'scheduler_v2/contracts.py','_fiscal606607_contracts_v1').load_plan


def validate_rows(rows,candidates,protected,nodes):
 assert not[r for r in rows.values()if r['state']in ['running','checking']],'NO_ACTIVE_TASKS'
 assert set(rows)=={r['id']for r in candidates+protected},'TASK_SET_DRIFT'
 for expected in candidates:
  row=rows[expected['id']];assert row==expected,'EXACT_OLD_ROW_REASON_IDENTITY_REQUIRED'
  assert row['state']=='blocked'and row['reason'].startswith('NONCANONICAL_PATH ')and row['phase']=='compute'and row['compute_attempts']==0 and row['identity']==nodes[row['id']]['identity']
  assert row['pid']is row['pgid']is row['start_identity']is None
  for path in json.loads(row['outputs']):assert Path(path).resolve()==Path(path)and not Path(path).exists(),'ONLY_CANONICAL_FRESH_OUTPUTS'
 for expected in protected:assert rows[expected['id']]==expected,'PROTECTED_FAILED_EXISTING_OUTPUT_PASSED_ROW_DRIFT'

def collect():
 p=json.loads((H/'STATE_RESTORE_PLAN.json').read_text());checked(p['config']);checked(p['registry']);root,_,nodes,versions=load_plan(Path(p['config']['path']),Path(p['registry']['path']),verify_inputs=False);assert str(root)==p['root']and versions==p['versions'];rows={r['id']:r for r in no_pipeline_owner()};validate_rows(rows,p['candidates'],p['protected_rows'],nodes)
 assert len(p['candidates'])==56
 return p,root,nodes,rows

def recovery_dependency():
 c=phase_evidence('compute');k=phase_evidence('check');t=json.loads((H/'TERMINAL.json').read_text());assert t['status']=='RECOVERY_COMPUTE_CHECK_NATIVE0_WAIT_ROOT_NOT_POSTED'and t['compute']==c and t['check']==k
 adopted=json.loads((H/'ROOT_RECOVERY_ACCEPTANCE.json').read_text());assert adopted['status']=='ROOT_ADOPTED_FISCAL_201606_201607_MIXED_NATIVE0_BEFORE_FUTURE56'and adopted['compute']==c and adopted['check']==k and adopted['terminal']==pin(H/'TERMINAL.json')and adopted['plan']==pin(H/'RECOVERY_PLAN.json')and adopted['code_release']==pin(H/'CODE_RELEASE.json')
 return dict(compute=c,check=k,terminal=pin(H/'TERMINAL.json'),root_adoption=pin(H/'ROOT_RECOVERY_ACCEPTANCE.json'))

def restore_one(db,expected):
 # Original update appends its own transitions and commits. Old row/reason is in the immutable apply journal.
 rows=state.records(db);assert rows[expected['id']]==expected,'ROW_CHANGED_DURING_RESTORE'
 reason='CANONICAL_PATH_REVALIDATED_AFTER_MIXED_RECOVERY; ORIGINAL_REASON='+expected['reason']
 state.update(db,expected['id'],'pending',reason,previous='blocked')
 after=state.records(db)[expected['id']];assert after==expected|dict(state='pending',reason=reason),'UNRELATED_FIELDS_CHANGED'
 return after

def main():
 assert len(sys.argv)==2 and sys.argv[1]in ['dry-run','apply'];p,root,nodes,rows=collect()
 if sys.argv[1]=='dry-run':
  report=dict(status='DRY_RUN56_EXACT_ROWS_ONLY_NO_SQL_WRITE',count=56,candidates=[dict(id=r['id'],identity=r['identity'],old_reason=r['reason'],outputs=json.loads(r['outputs']))for r in p['candidates']],protected_states={s:sum(r['state']==s for r in p['protected_rows'])for s in ['passed','failed','blocked']},dependency_met=(H/'ROOT_RECOVERY_ACCEPTANCE.json').exists(),apply=False)
  target=H/'STATE_DRY_RUN.json'
  if target.exists():assert json.loads(target.read_text())==report,'DRY_RUN_DRIFT'
  else:target.write_text(json.dumps(report,indent=2)+'\n')
  print(json.dumps(dict(status=report['status'],count=56,apply=False)));return
 dependency=recovery_dependency()
 # Hold scheduler ownership as well as startup/recovery conductor so no task can claim between checks/updates.
 with state.owner(root),state.conductor(root),closing(state.connect(root))as db:
  no_pipeline_owner();actual=state.records(db);validate_rows(actual,p['candidates'],p['protected_rows'],nodes)
  journal=H/'STATE_APPLY_STARTED.json';assert not journal.exists(),'NO_BLIND_RETRY_PARTIAL_APPLY'
  journal.write_text(json.dumps(dict(status='BEFORE_EXACT56_ORIGINAL_STATE_UPDATE',before=actual,candidates=p['candidates'],plan=pin(H/'STATE_RESTORE_PLAN.json'),dependency=dependency),indent=2)+'\n')
  changed=[]
  try:
   for expected in p['candidates']:changed.append(restore_one(db,expected))
   after=state.records(db)
   for expected in p['protected_rows']:assert after[expected['id']]==expected
   state.snapshot(db,root)
   (H/'STATE_APPLY_COMPLETE.json').write_text(json.dumps(dict(status='EXACT56_ORIGINAL_UPDATE_RESTORED_NO_QUEUE_STARTED',changed=changed,protected_unchanged=True,journal=pin(journal),dependency=dependency),indent=2)+'\n')
  except BaseException as exc:
   (H/'STATE_APPLY_FAILED.json').write_text(json.dumps(dict(status='PARTIAL_APPLY_PRESERVED_NO_AUTORETRY',error=repr(exc),changed_ids=[r['id']for r in changed],journal=pin(journal)),indent=2)+'\n');raise
if __name__=='__main__':main()
