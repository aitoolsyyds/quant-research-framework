"""Resolve the paused Windows Portal configuration without importing any business modules."""
import ast,sys,json,hashlib,subprocess
from pathlib import Path
root=Path(sys.argv[1]).resolve(strict=True)
config=json.loads((root/'local-paths.json').read_text())
paths={k:Path(v) for k,v in config.items()}
for k,p in paths.items():
 if not p.is_relative_to(root) or k!='python' and not p.resolve(strict=True).is_relative_to(root):raise ValueError(k)
portal=paths['results']/'Windows-MVP/Framework/portal.py'
volume=paths['project']/'tools/quant_results_volume.py'
def check(p,h):
 if p.resolve()!=p or hashlib.sha256(p.read_bytes()).hexdigest()!=h:raise ValueError(p)
check(portal,'9c3885c23790ec68684b581dddf11050d368254ad40e45fc5ae5462fd34e6d6b')
check(volume,'6935e8a0388426832f95a46c1cd5f0cb1def8eab706508ea55a845cd45d9e1aa')
ns={'Path':Path,'__file__':str(portal),'__builtins__':{}}
for node in ast.parse(portal.read_bytes()).body:
 if isinstance(node,ast.Assign) and isinstance(node.targets[0],ast.Name) and node.targets[0].id in ('HERE','ROOT','OS','ARCHIVE'):
  exec(compile(ast.Module([node],[]),str(portal),'exec'),ns)
if ns['ROOT']!=paths['results'] or ns['OS']!=paths['project']/'Investment_OS_2.0' or not ns['ARCHIVE'].is_relative_to(paths['results']):raise ValueError('Portal root mismatch')
r=subprocess.run([sys.executable,'-I','-B',volume,'--help'],capture_output=True,text=True,check=True)
if '--output' not in r.stdout:raise ValueError('entrypoint')
print('PAUSED configuration OK',json.dumps({k:str(ns[k].relative_to(root)) for k in ['HERE','ROOT','OS','ARCHIVE']},ensure_ascii=False),'volume --help OK, hardware guard unchanged')
