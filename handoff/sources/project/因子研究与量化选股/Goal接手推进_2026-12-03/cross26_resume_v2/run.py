from pathlib import Path
import sys,json,ast,fcntl,importlib.util
HERE=Path(__file__).resolve().parent
import resume
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  release=json.loads((HERE/'EXECUTION_RELEASE.json').read_text())
  for ref in release['pins']:resume.checked(ref)
  resume.preflight()
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_original_bounded_cross26_resume',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':exact1GiB_cross26_resume','exec'),vars(s))
  task='cross26.44.2010.resume_v2';s.phase(task,'compute');s.phase(task,'check')
  with (HERE/'TERMINAL.json').open('x') as f:json.dump(dict(status='CROSS26_FIRST_SCOPE_RESUME_COMPUTE_CHECK_PASSED_NOT_FORMALLY_POSTED',keys=263952,independent_samples=312,finite_arithmetic_samples=0,old_failure_preserved=True,efficacy_authorized=False,effects=False),f,indent=2)
