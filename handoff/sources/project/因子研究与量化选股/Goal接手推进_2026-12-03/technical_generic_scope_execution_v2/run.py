"""Explicit one scope expectation or one native; no 960-job execution command."""
from pathlib import Path
import json,sys,ast,importlib.util,os,fcntl
import generic as g
HERE=Path(__file__).resolve().parent
def phase(own,task,kind):
 source=g.GOAL/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_generic_original_phase',source);s=importlib.util.module_from_spec(sp);sp.loader.exec_module(s);s.HERE=own;raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;exec(compile(code.replace(old,'cap=1<<30'),str(source)+':generic_exact1GiB','exec'),vars(s));s.phase(task,kind)
 receipt=json.loads((own/'native'/task/(kind+'.exit.json')).read_bytes());assert receipt['source']=='OWN_SUBPROCESS_WAIT' and receipt['native_exit']==0 and receipt['reason'] is None
 return receipt

def main():
 assert len(sys.argv) in [4,5] and sys.argv[1] in ['bind','expected','native'],'EXPLICIT_SCOPE_ACTION_REQUIRED';action=sys.argv[1];bucket=int(sys.argv[2]);year=sys.argv[3];g.release();plan=json.loads((HERE/'PLAN.json').read_bytes());item=next(x for x in plan['scopes'] if x['bucket']==bucket and x['year']==year);own=Path(item['write_path'])
 if action=='bind':assert len(sys.argv)==4;print(g.bind(bucket,year));return
 assert own.is_dir(),'METADATA_BIND_REQUIRED_FIRST';g.verify_binding(own)
 with (own/'owner.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
  if action=='expected':
   assert len(sys.argv)==4 and not any((own/x).exists() for x in ['QUOTE_READ_STARTED.json','EXPECTED_READY.json','PRODUCTION_RELEASE.json']),'FRESH_EXPECTED_ONLY'
   receipt=phase(own,'scope','expected');e=json.loads((own/'EXPECTED_READY.json').read_bytes());s=json.loads((own/'SCOPE_READY.json').read_bytes());p=json.loads((own/'PRESPECIFIED_READY.json').read_bytes());t=json.loads((own/'TARGETS.json').read_bytes())
   assert e['year']==year and e['bucket']==bucket and e['prespecified']==s['prespecified'] and e['target_sha256']==t['target_sha256'] and len(e['expected_rows'])+len(e['stc_expected_rows'])==p['sample_cases']
   refs=json.loads((own/'EXPECTED_RELEASE.json').read_bytes())['pins']+[g.pin(own/x) for x in ['EXPECTED_READY.json','ordered_sample_dependencies.json','read_ledger.json','EXPECTED_RELEASE.json']]
   g.save(own/'PRODUCTION_RELEASE.json',dict(status='EXPECTED_NATIVE0_BOUND_NOT_PRODUCTION_PASS',pins=refs,expected_exit=g.pin(own/'native/scope/expected.exit.json'),efficacy_authorized=False,effects=False));print(json.dumps(dict(expected_native_exit=receipt['native_exit'],samples=p['sample_cases'],production_started=False)))
  else:
   assert len(sys.argv)==5;native=int(sys.argv[4]);target=json.loads((own/'TARGETS.json').read_bytes());assert str(native) in target['targets'] and not (own/f'CHECK_{native}.json').exists(),'EXACT_NATIVE_NOT_ALREADY_CHECKED'
   assert (own/'PRODUCTION_RELEASE.json').is_file(),'EXPECTED_NATIVE0_REQUIRED';e=json.loads((own/'native/scope/expected.exit.json').read_bytes());assert e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None
   blocks=(len(target['targets'][str(native)])+3)//4
   for segment in range(1,(blocks+11)//12+1):
    task=f'{native}_segment{segment:03d}';phase(own,task,'compute');r=json.loads((own/'segments'/(task+'.json')).read_bytes())
    if r['result']['complete']:break
   assert r['result']['complete'],'INCOMPLETE_AFTER_BOUNDED_SEGMENTS';phase(own,str(native),'check');print(json.dumps(dict(native=native,check=g.pin(own/f'CHECK_{native}.json'),formal_increment=0)))
if __name__=='__main__':main()
