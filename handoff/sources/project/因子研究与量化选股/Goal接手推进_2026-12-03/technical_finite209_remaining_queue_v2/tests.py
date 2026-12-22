"""Metadata/AST/receipt/own-new-raw lifecycle fixtures only, never numerical evaluation."""
from pathlib import Path
import ast,copy,json,subprocess,sys,tempfile
import api
import run as queue
H=Path(__file__).resolve().parent

def rejected(fn):
 try:fn()
 except (AssertionError,FileNotFoundError):return True
 raise AssertionError('NEGATIVE_FIXTURE_NOT_REJECTED')
def main():
 p=api.control_checks();days=[d for b in p['blocks']for d in b['pending_days']];assert len(days)==len(set(days))==246 and not set(days).intersection(p['adopted_finite_days'])and sum(b['new_finite_keys']for b in p['blocks'])==51414
 assert p['blocks'][0]['offset']==244 and p['blocks'][-1]['offset']==0 and p['blocks'][-1]['pending_days']==['2024-01-05','2024-01-04']
 assert p['blocks'][-1]['recursive_days_not_changed']==['2024-01-05','2024-01-04','2024-01-03']
 proofs=[]
 for b in p['blocks']:
  ns,proof=api.bound(H/'scopes'/b['id']);proofs.append(proof)
  assert 'base'not in ns['compute'].__code__.co_names or 'runtime'not in ns['compute'].__code__.co_names
 # Real source review fixture: runtime once in block, original perday call not widened.
 tree=ast.parse((H/'recover.py').read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='compute');calls=[ast.unparse(n.func)for n in ast.walk(fn)if isinstance(n,ast.Call)];assert calls.count('base.runtime')==1 and calls.count('rt[3].cache_rows')==1
 assert 'SHARED_RUNTIME'in ns['compute'].__code__.co_names
 # Metadata gate must reject before any native receipt; no prepare/formula invocation.
 r=subprocess.run([sys.executable,str(H/'run.py'),'pilot'],capture_output=True,text=True);assert r.returncode!=0 and 'ROOT_SELECTION.json'in r.stderr and not list(H.glob('scopes/*/native/*/*.launch.json'))
 fixture=H/'fixtures';fixture.mkdir(exist_ok=True)
 with tempfile.TemporaryDirectory(dir=fixture)as d:
  root=Path(d);task='fixture';api.save(root/'PLAN.json',dict(task=task));native=root/'native'/task;native.mkdir(parents=True);pid=99999999;argv=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(root/'recover.py'),'compute',task]
  e=dict(pid=pid,identity=[pid,'fixture'],native_exit=0,source='OWN_SUBPROCESS_WAIT',reason=None);l=dict(pid=pid,identity=e['identity'],argv=argv,rss_cap=1<<30);api.save(root/'NUMERICAL_RESULT.json',dict(pid=pid));api.save(native/'compute.exit.json',e);api.save(native/'compute.launch.json',l)
  api.phase_evidence(root,'compute','NUMERICAL_RESULT.json')
  for key,value in [('native_exit',-15),('source','STATE_ONLY'),('pid',99999998),('reason','RESOURCE_OR_TIME_LIMIT')]:
   bad=dict(e,**{key:value});(native/'compute.exit.json').write_text(json.dumps(bad));rejected(lambda:api.phase_evidence(root,'compute','NUMERICAL_RESULT.json'))
  (native/'compute.exit.json').write_text(json.dumps(e));(native/'compute.launch.json').write_text(json.dumps(dict(l,argv=['wrong'])));rejected(lambda:api.phase_evidence(root,'compute','NUMERICAL_RESULT.json'))
  # Cleanup only this new scope's exact day GROUP; old/evidence paths rejected.
  day='2024-12-25';(root/'days'/day).mkdir(parents=True);raw=root/'days'/day/'GROUP.jsonl';raw.write_bytes(b'fixture-not-factor\n');foreign=root/'foreign-original';foreign.write_bytes(b'preserve\n');stored=root/'STORAGE_RESULT.json';stored.write_text(json.dumps(dict(days=[day],raw_refs=[api.pin(foreign)])))
  original=queue.accepted;queue.accepted=lambda _:dict(fixture_only=True)
  try:
   rejected(lambda:queue.cleanup(root));assert foreign.read_bytes()==b'preserve\n'and raw.exists()
   stored.write_text(json.dumps(dict(days=[day],raw_refs=[api.pin(raw)])));queue.cleanup(root);assert not raw.exists()and foreign.exists();queue.cleanup(root)
  finally:queue.accepted=original
 result=dict(status='METADATA_AST_AND_LIFECYCLE_FIXTURES_PASS_NO_FORMULA',scopes=62,finite_days=246,finite_keys=51414,reverse_AST_all=proofs,original_runtime_per_block_once=True,original_per_day200_not_widened=True,missing_ROOT_rejected=True,receipt_negative_cases=5,cleanup_foreign_rejected_and_own_exact_idempotent=True,formula_calls=0,production_pass=False)
 target=H/'TEST_RESULTS_FROZEN_SOURCE.json'
 if target.exists():assert api.doc(target)==result,'STATIC_RESULT_DRIFT'
 else:api.save(target,result)
 print('ALL_STATIC_AND_LIFECYCLE_FIXTURES_PASS_NO_FORMULA')
if __name__=='__main__':main()
