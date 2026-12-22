"""Copy only named pure definitions from pinned old sources, without importing them."""
import ast, hashlib, json
from pathlib import Path
HERE=Path(__file__).resolve().parent
OLD=HERE.parents[2]/'研究框架'
selected={'framework.py':['KEYS','SOURCE_FILES','ContractError','validate_months','score_factor'],
          'sharadar_wealth.py':['SIMPLE_METADATA','POLICY','wealth_candidates','apply_verified_cash_rights']}
parts=['"""Pinned unchanged pure legacy definitions. No source readers or old entrypoints."""\nimport numpy as np\nimport pandas as pd\n']
refs=[]
previous=json.loads((HERE/'legacy_source_receipts.json').read_text()) if (HERE/'legacy_source_receipts.json').exists() else []
pinned={r['path']:r['sha256'] for r in previous}
for filename,names in selected.items():
 p=OLD/filename; source=p.read_text(); nodes=ast.parse(source).body
 if str(p) in pinned and hashlib.sha256(p.read_bytes()).hexdigest()!=pinned[str(p)]:
  raise ValueError('legacy source version drift: '+str(p))
 for name in names:
  node=next(n for n in nodes if getattr(n,'name',None)==name or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id==name for t in n.targets))
  parts.append(ast.get_source_segment(source,node)+'\n')
  refs.append({'path':str(p),'sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'name':name,'lines':[node.lineno,node.end_lineno]})
(HERE/'legacy_kernels.py').write_text('\n'.join(parts))
(HERE/'legacy_source_receipts.json').write_text(json.dumps(refs,ensure_ascii=False,indent=2)+'\n')
