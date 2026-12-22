from pathlib import Path
import sys,json,importlib.util,fcntl,ast
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'technical2011_bucket44_v1'))
from adapter import verify
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);verify()
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_2011_native_supervision',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':exact_oneGiB','exec'),vars(s))
  s.phase('122988_segment001','compute');result=json.loads((HERE/'segments/122988_segment001.json').read_text());assert result['result']['complete']
  s.phase('122988','check')
  with (HERE/'TRIAL_TERMINAL.json').open('x') as f:json.dump(dict(status='2011_BOUND_SINGLE_NATIVE_REAL_COMPUTE_CHECK_PASSED_NOT_POSTED',native=122988,keys=948,scope='tech265.44.2011',full_bucket_complete=False,efficacy_authorized=False,effects=False),f,indent=2)
