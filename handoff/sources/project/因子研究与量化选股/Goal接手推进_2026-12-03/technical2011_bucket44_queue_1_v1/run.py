from pathlib import Path
import json,sys,ast,fcntl,importlib.util,hashlib
HERE=Path(__file__).resolve().parent;META=HERE.parent/'technical2011_bucket44_v1'
sys.path.insert(0,str(META));from adapter import verify,pin
def main():
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);release=json.loads((HERE/'RELEASE.json').read_text())
  for ref in release['pins']:assert pin(Path(ref['path']))==ref,'QUEUE_RELEASE_DRIFT'
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_original_exact1GiB2011queue',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':exact1GiB2011queue','exec'),vars(s))
  progress=[];jobs=json.loads((HERE/'QUEUE.json').read_text())['jobs'];locks=META/'native_leases';locks.mkdir(exist_ok=True)
  for job in jobs:
   native=job['native'];verify();assert not (META/f'CHECK_{native}.json').exists(),'DO_NOT_REPEAT_PASSED_CHECK'
   with (locks/f'{native}.lock').open('a') as native_lease:
    fcntl.flock(native_lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
    blocks=(job['dates']+3)//4
    for segment in range(1,(blocks+11)//12+1):
     verify();task=f'{native}_segment{segment:03d}';s.phase(task,'compute');result=json.loads((HERE/'segments'/(task+'.json')).read_text())
     if result['result']['complete']:break
    assert result['result']['complete'],'NATIVE_INCOMPLETE_AFTER_FIXED_SEGMENTS'
    s.phase(str(native),'check');check=json.loads((META/f'CHECK_{native}.json').read_text());assert check['counts']['structure']['checked']==job['keys']
    progress.append(dict(native=native,keys=job['keys'],samples=check['counts']['numeric']['checked'],check=pin(META/f'CHECK_{native}.json')))
    (HERE/'PROGRESS.json').write_text(json.dumps(progress,ensure_ascii=False,indent=2)+'\n')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='OWNED_2011_NATIVE_QUEUE_COMPUTED_CHECKED_NOT_POSTED',natives=len(progress),keys=sum(x['keys'] for x in progress),samples=sum(x['samples'] for x in progress),efficacy_authorized=False,effects=False),f,indent=2)
if __name__=='__main__':main()
