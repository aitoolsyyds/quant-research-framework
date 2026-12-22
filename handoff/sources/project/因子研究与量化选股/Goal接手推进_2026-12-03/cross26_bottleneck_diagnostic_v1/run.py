from pathlib import Path
import json,ast,fcntl,importlib.util,hashlib
HERE=Path(__file__).resolve().parent
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
   raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_bounded_original_cpu_diagnostic',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1 and code.count('>7200')==1;code=code.replace(needle,'cap=1<<30').replace('>7200','>600');exec(compile(code,str(source)+':bounded_cpu_diagnostic','exec'),vars(s));s.phase('cross26.bucket35.day1.profile','profile')
