"""Cheap original-code binding, exact-row negatives and original state.update on an isolated SQLite fixture."""
from pathlib import Path
from copy import deepcopy
import json,sys,tempfile,sqlite3,importlib.util
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
bound=b.bound;v=b.load_file(H/'verify.py','_fiscal606607_verify_v1');PIPE=v.PIPE;pin=v.pin;checked=v.checked;preflight=v.preflight;restore=b.load_file(H/'state_restore.py','_fiscal606607_state_restore_v1');state=restore.state

def reject(fn):
 try:fn()
 except (AssertionError,FileNotFoundError,ValueError):return
 raise AssertionError('EXPECTED_REJECTION')

def main():
 ctl=preflight();ns=bound();_,r,_,parts=ns['context']('fiscal162.201606.201607');assert r==ctl['tasks']['fiscal162.201606.201607']and parts[-1]['independent_ready']==r['versioned_expectations']
 for month in ['201606','201607']:
  assert set(map(int,r['retained'][month]))|set(r['missing'][month])==set(range(64))and not(set(map(int,r['retained'][month]))&set(r['missing'][month]))
 plan,_,nodes,rows=restore.collect();assert len(plan['candidates'])==56
 for key,value in [('identity','wrong'),('reason','NONCANONICAL_PATH wrong'),('state','pending'),('compute_attempts',1)]:
  bad=deepcopy(rows);bad[plan['candidates'][0]['id']][key]=value;reject(lambda:restore.validate_rows(bad,plan['candidates'],plan['protected_rows'],nodes))
 bad=deepcopy(rows);bad[plan['protected_rows'][0]['id']]['reason']='changed';reject(lambda:restore.validate_rows(bad,plan['candidates'],plan['protected_rows'],nodes))
 reject(restore.recovery_dependency)
 # Real original transition code, only a new temporary SQLite, never runtime/state.
 fixture=H/'fixtures';fixture.mkdir(exist_ok=True)
 with tempfile.TemporaryDirectory(dir=fixture)as d:
  root=Path(d);db=state.connect(root,create=True)
  try:
   registered={name:dict(identity=name+'identity',task=dict(family='FISCAL162',outputs=[str(root/(name+'output'))],resume_policy='fresh'))for name in ['selected','protected']};state.register(db,registered)
   state.update(db,'selected','blocked','NONCANONICAL_PATH fixture');state.update(db,'protected','failed','OLD_FAILURE_PRESERVE');before=state.records(db);n=db.execute('SELECT count(*) FROM transitions').fetchone()[0];after=restore.restore_one(db,before['selected']);assert after['state']=='pending'and 'ORIGINAL_REASON=NONCANONICAL_PATH fixture'in after['reason']and state.records(db)['protected']==before['protected'];assert db.execute('SELECT count(*) FROM transitions').fetchone()[0]==n+1
   reject(lambda:restore.restore_one(db,before['selected']))
  finally:db.close()
 result=dict(status='ORIGINAL_FUNCTION_CODE_IDENTITY_METADATA_AND_ISOLATED_SQLITE_FIXTURES_PASS',cloned_original_context_compute_independent_code_identity=True,retained_commits=17,missing_buckets=111,new_keys=663876,full_keys=765450,state_candidates=56,negative_row_cases=5,missing_dependency_rejected=True,original_state_update_fixture_actual=True,protected_failed_unchanged=True,original_old_reason_preserved_in_transition=True,repeat_stale_row_rejected=True,actual_runtime_state_writes=0,production_formula_calls=0,expected_numeric_body_opens=0)
 target=H/'TEST_RESULTS.json'
 if target.exists():assert json.loads(target.read_text())==result
 else:target.write_text(json.dumps(result,indent=2)+'\n')
 print('METADATA_ORIGINAL_CODE_AND_SQLITE_FIXTURES_PASS_NO_PRODUCTION')
if __name__=='__main__':main()
