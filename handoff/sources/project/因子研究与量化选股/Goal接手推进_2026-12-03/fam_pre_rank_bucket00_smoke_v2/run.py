from pathlib import Path
import json,ast,fcntl,importlib.util,hashlib
HERE=Path(__file__).resolve().parent
if __name__=='__main__':
 with (HERE/'writer.lock').open('a') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
   raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
  source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_bounded_real_fam_own_gate',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(needle)==1;exec(compile(code.replace(needle,'cap=1<<30'),str(source)+':oneGiB_own_gate','exec'),vars(s));s.phase('fam.bucket00.own_pre_rank','compute')
