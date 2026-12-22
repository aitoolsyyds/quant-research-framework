"""Bind accepted kernel sources and demonstrate the numerical dispatch block is unchanged."""
from pathlib import Path
import ast,hashlib,json
H=Path(__file__).resolve().parent
old=H.parent/'B_阶段6统一调用_v3/technical_adapter.py';new=H/'technical_rows_adapter.py'
def valid_block(p):
 tree=ast.parse(p.read_text());nodes=[n for n in ast.walk(tree)if isinstance(n,ast.If)and ast.unparse(n.test)=="state == 'VALID'" and any(isinstance(x,ast.Assign)and any(isinstance(z,ast.Name)and z.id=='columns'for z in x.targets)for x in n.body)];assert len(nodes)==1;return ast.dump(nodes[0],include_attributes=False)
a,b=valid_block(old),valid_block(new);assert a==b
pins=json.loads((H/'technical_runtime_pins.json').read_text());count=0
for group,values in pins['groups'].items():
 for p in values:
  path=Path(p['path']);assert hashlib.sha256(path.read_bytes()).hexdigest()==p['sha256'];count+=1
result=dict(status='PASS_EXACT_NUMERIC_DISPATCH_AST_AND_RUNTIME_PINS',old_source=str(old),new_source=str(new),numeric_AST_sha256=hashlib.sha256(a.encode()).hexdigest(),runtime_pin_checks=count,changes=['supplied prepared rows instead of fixed paid packet','per-context declared calendar length and IDs','ARTIFICIAL IDs preserved','explicit short candle calendar hold before unchanged native dispatch'],not_claimed='All137 new artificial values independently rederived; source math acceptance is reused')
(H/'math_reuse_verification.json').write_text(json.dumps(result,indent=2)+'\n');print(result['status'],count)
