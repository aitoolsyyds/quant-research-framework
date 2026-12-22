from pathlib import Path
import json,hashlib,journal
journal.check()
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
p='../Data/A02-文件盘点-v2.json'
pin='eff73b0e4210bce4c9a449a5ba8a80fc726e64c9a69ed39eea9b66de49259b18'
assert sha(p)==pin
x=json.load(open(p))
deps={k.split('Framework/')[1]:v['sha256'] for k,v in x['dependencies'].items() if k.startswith('results/Windows-MVP/Framework/')}
print(len(deps),set(str(Path(k).parent) for k in deps))
assert all(not Path(k).is_absolute() and Path(k).resolve()==Path.cwd()/k and Path(k).parent in (Path('.'),Path('events'),Path('events/versions')) and '..' not in Path(k).parts for k in deps)
bad=[k for k,v in deps.items() if sha(k)!=v]
print(bad)
assert x['receipt']==sha('01-handback-69ef066daa04efba.json') and x['scope_01']==sha('01-b04-6230bee1d52232dc.json')
assert x['signal'] is False and x['B05']==0 and sha(p)==pin
data=dict(source=pin,metadata_only=True,dependencies=len(deps),mismatches=bad,old=sha('A02-文件盘点-v15.md'),new=sha('A02-文件盘点-v16.md'),**{k:x[k] for k in ['scope_01','receipt','B04','B05','checklist','paired_as_of']})
path=Path('01-inventory-counter-eff73b0e4210bce4.json')
if not path.exists():
    with path.open('x') as f:json.dump(data,f,indent=2)
assert json.loads(path.read_bytes())==data
print(sha(path))
