from pathlib import Path
import json,ast,fcntl,importlib.util,hashlib
HERE=Path(__file__).resolve().parent
def pin(f):
 raw=f.read_bytes();return dict(path=str(f),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);release=json.loads((HERE/'RELEASE.json').read_text())
  for ref in release['pins']:assert pin(Path(ref['path']))==ref
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_bounded_own_gate_queue',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':oneGiB_own_gate_queue','exec'),vars(s))
  progress=[]
  for bucket in range(1,64):
   s.phase(f'fam.pre_rank.bucket{bucket:02d}','compute');folder=HERE/'runs'/f'bucket_{bucket:02d}';result=json.loads((folder/'RESULT.json').read_text());assert result['qcut_calls']==result['momentum_calls']==result['null_zero_fill_calls']==result['final_factor_values_computed']==result['formal_credit']==0
   progress.append(dict(bucket=bucket,keys=result['keys'],counts=result['counts'],reasons=result['reasons'],result=pin(folder/'RESULT.json')));(HERE/'PROGRESS.json').write_text(json.dumps(progress,ensure_ascii=False,indent=2)+'\n')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='63_REMAINING_BUCKET_OWN_PRE_FILTER_CANDIDATES_CHECKED_NOT_FINAL_FACTOR',buckets=63,keys=sum(x['keys'] for x in progress),formal_credit=0,efficacy_authorized=False,effects=False),f,indent=2)
