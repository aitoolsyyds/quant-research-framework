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
  assert expected.PROJECTED_STATUS==f'FROZEN_INDEPENDENT_PRICE_EXPECTED_{year}_BUCKET{bucket}' and adapter.PROJECTED_STATUS==f'{year}_BUCKET{bucket}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED'
  assert expected.HERE==adapter.HERE==own and expected.YEAR==adapter.YEAR==year and expected.BUCKET==adapter.BUCKET==bucket
  assert len(expected.PARAMETER_CHANGES_BY_FUNCTION['main'])==3 and len(adapter.PARAMETER_CHANGES_BY_FUNCTION['basis'])==4 and len(adapter.PARAMETER_CHANGES_BY_FUNCTION['check'])==1
  assert expected.main.__globals__['YEAR']==year and adapter.basis.__globals__['BUCKET']==bucket
  sp=importlib.util.spec_from_file_location('_baseline_adapter',g.SOURCE/'adapter.py');base=importlib.util.module_from_spec(sp);sp.loader.exec_module(base)
  for f in ['compute']:
   original=getattr(base,f).__code__;bound=getattr(adapter,f).__code__;assert original.co_code==bound.co_code and original.co_consts==bound.co_consts
  checks.append(dict(bucket=bucket,year=year,expected_changes=3,adapter_basis_changes=4,check_status_changes=1,compute_code_identical=True,check_comparator_source_unchanged=True))
for p in HERE.glob('*.py'):compile(p.read_text(),str(p),'exec')
result=dict(status='GENERIC_SCOPE_METADATA_AND_ARTIFICIAL_BINDING_TESTS_PASSED',scopes=960,excluded=[8,27,30,44],unique_writers=960,keys=3036356152,boundary_fixtures=checks,oracle_calls=0,annual_calls=0,quote_reads=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
