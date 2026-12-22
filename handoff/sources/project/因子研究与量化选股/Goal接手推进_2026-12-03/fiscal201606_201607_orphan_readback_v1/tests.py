"""Source/rejection/namespace fixtures; no actual checker, table readback, state or ledger transaction."""
from pathlib import Path
import importlib.util,json,tempfile,sys,subprocess,sqlite3
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_fiscal606607_orphan_api_test',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
def reject(fn):
 try:fn()
 except (AssertionError,FileNotFoundError):return
 raise AssertionError('EXPECTED_REJECTION')
def main():
 a.preflight();a.independent_function();state=b=a.b.load_file(H/'state_restore.py','_fiscal606607_orphan_state_test');ns=state.namespace();assert ns['recovery_dependency']is state.a.state_dependency
 post=a.b.load_file(H/'posting.py','_fiscal606607_orphan_post_test');post.namespace()
 # Artificial nonparent admission truth table; all files isolated and no producer math.
 saved=(a.H,a.REC,a.OBS,a.preflight,a.v.process_identity)
 with tempfile.TemporaryDirectory(dir=H)as d:
  root=Path(d);a.H=root;a.REC=root/'rec';a.OBS=root/'obs';a.OBS.mkdir();identity=[29543,'fixture'];p=dict(target_identity=identity,compute_launch={},observer_lease={},observer_dispatch={});a.preflight=lambda:p
  a.v.process_identity=lambda _:tuple(identity);reject(a.disappeared)
  a.v.process_identity=lambda _:None;reject(a.disappeared)
  terminal=dict(status='EXACT_ORPHAN_DISAPPEARANCE_OBSERVED_EXIT_UNKNOWN',target_pid=29543,target_identity=identity,native_exit=None,exit_observed=False,source='NONPARENT_OBSERVATION_NOT_WAIT',signal_requested=False)
  target=a.OBS/'ORPHAN_TERMINAL.json';target.write_text(json.dumps(terminal));got=a.disappeared();assert got['native_exit']is None and got['exit_observed']is False
  for key,val in [('native_exit',0),('exit_observed',True),('target_identity',[29543,'reused']),('source','OWN_SUBPROCESS_WAIT')]:target.write_text(json.dumps(terminal|{key:val}));reject(a.disappeared)
  target.write_text(json.dumps(terminal));old=a.REC/'native'/a.TASK;old.mkdir(parents=True);(old/'compute.exit.json').write_text('{}');reject(a.disappeared)
 a.H,a.REC,a.OBS,a.preflight,a.v.process_identity=saved
 # Real subprocess rejects because old producer remains live or terminal/full output/adoption missing.
 results=[]
 for file,args in [('run.py',['check']),('state_restore.py',['apply']),('posting.py',['freeze-evidence'])]:
  r=subprocess.run([sys.executable,'-B',str(H/file),*args],capture_output=True,text=True);assert r.returncode!=0 and('WAIT_EXACT_PRODUCER_STILL_LIVE'in r.stderr or 'ORPHAN_TERMINAL.json'in r.stderr or 'RECOVERY_PRODUCED.json'in r.stderr),(file,r.stdout,r.stderr);results.append(dict(program=file,returncode=r.returncode))
 assert not list(H.glob('native/*/*.launch.json'))and not(H/'STATE_APPLY_STARTED.json').exists()and not(H/'EVIDENCE.json').exists()
 result=dict(status='ORPHAN_SOURCE_AST_STATE_NAMESPACE_AND_NONPARENT_NEGATIVES_PASS_NO_EXECUTION',unknown_not_zero=True,negative_truth_cases=7,original_comparison_only_report_path_site_changed=True,original_state_transition_code_objects_unchanged=True,original_transaction_inverse_AST_pass=True,actual_front_doors_rejected=results,real_checker_started=False,state_applied=False,official_write=False)
 target=H/'TEST_RESULTS.json'
 if target.exists():assert json.loads(target.read_text())==result
 else:
  with target.open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 print('ORPHAN_COMPAT_SOURCE_AND_GUARD_TESTS_PASS_NO_CHECK_APPLY_POST')
if __name__=='__main__':main()
