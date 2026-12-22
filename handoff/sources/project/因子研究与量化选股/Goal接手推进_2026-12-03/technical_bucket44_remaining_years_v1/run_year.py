"""Future explicit one-year pipeline; not executed during preparation."""
from pathlib import Path
import sys,json,ast,importlib.util,fcntl,os,hashlib
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def verify():
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for r in release['pins']:assert pin(Path(r['path']))==r,'PREPARATION_RELEASE_DRIFT'
def main():
 assert len(sys.argv)==3 and sys.argv[1]=='run' and sys.argv[2] in map(str,range(2012,2026)),'EXPLICIT_YEAR_RUN_REQUIRED';verify();own=HERE/sys.argv[2]
 with (own/'writer.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
  assert not (own/'native').exists() and not (own/'EXPECTED_READY.json').exists() and not (own/'runs').exists(),'FRESH_SCOPE_ONLY_NO_AUTOMATIC_FAILED_RETRY'
  source=GOAL/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_year_phase',source);s=importlib.util.module_from_spec(sp);sp.loader.exec_module(s);s.HERE=own;raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':year44_1GiB','exec'),vars(s))
  s.phase('scope','expected')
  receipt=json.loads((own/'native/scope/expected.exit.json').read_bytes());assert receipt['source']=='OWN_SUBPROCESS_WAIT' and receipt['native_exit']==0 and receipt['reason'] is None
  expected=json.loads((own/'EXPECTED_READY.json').read_bytes());scope=json.loads((own/'SCOPE_READY.json').read_bytes());pre=json.loads((own/'PRESPECIFIED_READY.json').read_bytes());assert expected['year']==own.name and expected['prespecified']==scope['prespecified'] and len(expected['expected_rows'])+len(expected['stc_expected_rows'])==pre['sample_cases'] and expected['target_sha256']==pre['target_sha256']
  base=json.loads((own/'EXPECTED_RELEASE.json').read_bytes())['pins'];add=[pin(own/x) for x in ['EXPECTED_READY.json','ordered_sample_dependencies.json','read_ledger.json','adapter.py']]
  with (own/'PRODUCTION_RELEASE.json').open('x') as f:json.dump(dict(status='EXPECTED_NATIVE0_BOUND_ORIGINAL_PRODUCTION_CODE_NOT_PRODUCTION_PASS',pins=base+add,effects=False),f,indent=2)
  jobs=json.loads((own/'QUEUE.json').read_bytes())['jobs'];progress=[]
  for job in jobs:
   native=job['native'];assert not (own/f'CHECK_{native}.json').exists(),'DO_NOT_REPEAT_PASSED_CHECK';blocks=(job['dates']+3)//4
   for segment in range(1,(blocks+11)//12+1):
    task=f'{native}_segment{segment:03d}';s.phase(task,'compute');result=json.loads((own/'segments'/(task+'.json')).read_bytes())
    if result['result']['complete']:break
   assert result['result']['complete'],'INCOMPLETE_AFTER_BOUNDED_SEGMENTS';s.phase(str(native),'check');check=json.loads((own/f'CHECK_{native}.json').read_bytes());assert check['counts']['structure']['checked']==job['keys']
   progress.append(dict(native=native,keys=job['keys'],check=pin(own/f'CHECK_{native}.json')))
   (own/'PROGRESS.json').write_text(json.dumps(progress,indent=2)+'\n')
  with (own/'TERMINAL.json').open('x') as f:json.dump(dict(status='YEAR_NATIVE_EXPECTED_PRODUCED_CHECKED_NOT_POSTED',year=own.name,keys=sum(x['keys'] for x in progress),natives=len(progress),formal_increment=0,efficacy_authorized=False,effects=False),f,indent=2)
if __name__=='__main__':main()
