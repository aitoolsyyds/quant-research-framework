from pathlib import Path
import json,ast,fcntl,importlib.util,hashlib
HERE=Path(__file__).resolve().parent;PLAN=HERE.parent/'cross26_next_buckets_plan_v1'
def pin(f):
 raw=f.read_bytes();return dict(path=str(f),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for ref in json.loads((HERE/'EXECUTION_RELEASE.json').read_text())['pins']:assert pin(Path(ref['path']))==ref
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_original_oneGiB_expected_queue',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':oneGiB_remaining_expected','exec'),vars(s));progress=[]
  for job in json.loads((HERE/'QUEUE.json').read_text())['jobs']:
   task=f"bucket_{job['bucket']:02d}";folder=PLAN/task;assert not (folder/'EXPECTED_CANDIDATE.json').exists(),'DO_NOT_REPEAT_EXISTING_EXPECTED'
   s.phase(task,'expected');s.phase(task,'check');witness=json.loads((folder/'ROOT_ACCEPTANCE.json').read_text());assert witness['samples']==312 and witness['finite_arithmetic_cases']==0 and witness['reference_unknowns_preserved']
   progress.append(dict(bucket=job['bucket'],samples=312,finite_arithmetic_cases=0,expected=pin(folder/'EXPECTED_CANDIDATE.json'),witness=pin(folder/'ROOT_ACCEPTANCE.json')));(HERE/'PROGRESS.json').write_text(json.dumps(progress,ensure_ascii=False,indent=2)+'\n')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='60_REMAINING_INDEPENDENT_AST_EXPECTATIONS_AND_WITNESSES_NATIVE_PASSED_NO_PRODUCTION',buckets=60,samples=18720,formal_credit=0,efficacy_authorized=False,effects=False),f,indent=2)
