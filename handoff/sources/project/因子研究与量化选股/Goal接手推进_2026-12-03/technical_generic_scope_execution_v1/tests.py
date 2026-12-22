"""Artificial scope bindings only: no oracle/annual calls, no quote payload."""
from pathlib import Path
import tempfile,json,importlib.util
import generic as g
HERE=g.HERE
plan=json.loads((HERE/'PLAN.json').read_bytes());assert len(plan['scopes'])==960 and len({(x['bucket'],x['year']) for x in plan['scopes']})==960 and len({x['write_path'] for x in plan['scopes']})==960
assert {x['bucket'] for x in plan['scopes']}==set(range(64))-{8,27,30,44};assert sum(x['keys'] for x in plan['scopes'])==3036356152
checks=[]
for bucket,year in [(0,'2010'),(63,'2025')]:
 with tempfile.TemporaryDirectory(dir=HERE,prefix='synthetic_binding_') as name:
  own=Path(name);(own/'SCOPE_READY.json').write_text(json.dumps(dict(year=year,bucket=bucket)))
  expected=g.bound('expected',own);adapter=g.bound('adapter',own)
  assert expected.HERE==adapter.HERE==own and expected.YEAR==adapter.YEAR==year and expected.BUCKET==adapter.BUCKET==bucket
  assert len(expected.PARAMETER_CHANGES)==2 and len(adapter.PARAMETER_CHANGES)==4
  assert expected.main.__globals__['YEAR']==year and adapter.basis.__globals__['BUCKET']==bucket
  sp=importlib.util.spec_from_file_location('_baseline_adapter',g.SOURCE/'adapter.py');base=importlib.util.module_from_spec(sp);sp.loader.exec_module(base)
  for f in ['compute','check']:
   original=getattr(base,f).__code__;bound=getattr(adapter,f).__code__;assert original.co_code==bound.co_code and original.co_consts==bound.co_consts
  checks.append(dict(bucket=bucket,year=year,expected_changes=2,adapter_basis_changes=4,compute_and_check_code_identical=True))
for p in HERE.glob('*.py'):compile(p.read_text(),str(p),'exec')
result=dict(status='GENERIC_SCOPE_METADATA_AND_ARTIFICIAL_BINDING_TESTS_PASSED',scopes=960,excluded=[8,27,30,44],unique_writers=960,keys=3036356152,boundary_fixtures=checks,oracle_calls=0,annual_calls=0,quote_reads=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
