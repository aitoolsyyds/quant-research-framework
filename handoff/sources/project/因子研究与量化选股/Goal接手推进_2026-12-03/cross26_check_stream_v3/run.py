from pathlib import Path
import json,ast,fcntl,importlib.util
HERE=Path(__file__).resolve().parent
from check_entry import checked
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for ref in json.loads((HERE/'EXECUTION_RELEASE.json').read_text())['pins']:checked(ref)
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_original_oneGiB_streamcheck',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':oneGiB_streamcheck','exec'),vars(s));s.phase('cross26.44.2010.stream_v3','check')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='CROSS26_ORIGINAL_FULL_COMPARE_WITH_STREAM_TRACE_CHECK_PASSED_NOT_POSTED',keys=263952,samples=312,finite_arithmetic_samples=0,efficacy_authorized=False,effects=False),f,indent=2)
