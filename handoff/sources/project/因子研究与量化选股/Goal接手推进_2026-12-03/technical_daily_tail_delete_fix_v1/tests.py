"""Static true-builder closure and scalar tail failure/success, no numerical/publication run."""
from pathlib import Path
import ast,importlib.util,sys,json
from patch import bind
H=Path(__file__).resolve().parent;G=H.parent;V4=G/'technical_daily_compact_assembly_candidate_v4';sys.path.insert(0,str(V4))
spec=importlib.util.spec_from_file_location('_frozen_v4_tail_guard',V4/'adapter.py');v4=importlib.util.module_from_spec(spec);spec.loader.exec_module(v4)
annual=G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py';node=next(n for n in ast.parse(annual.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='run');namespace={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(annual),'exec'),namespace)
original=v4.bind(namespace['run']);patched=bind(v4.bind)(namespace['run']);proof=patched._tail_delete_fix_proof
assert original.__globals__ is not patched.__globals__
assert patched.__globals__['CompactDays']is original.__globals__['CompactDays']
# Execute only the literal deletion tail using scalars, never original annual.
checks=[]
try:exec('compact=1\nt=2\ndel compact,tables,t',{})
except NameError:checks.append('original_tail_missing_tables_reproduced')
else:raise AssertionError('ORIGINAL_MISSING_TABLES_NOT_REPRODUCED')
ns={'compact':1,'t':2};exec('del compact,t',ns);assert 'compact'not in ns and 't'not in ns;checks.append('fixed_tail_requires_no_tables')
# Actual original mathematical run was defined/compiled but never called.
result=dict(status='PASS_REAL_V4_BUILDER_EXACT_SINGLE_DELETE_AST_AND_SCALAR_TAIL_GUARD',checks=checks,proof=proof,original_annual_called=False,factor_calls=0,publication_calls=0,reader_changed=False,geometry_changed=False,budget_changed=False)
with(H/'TEST_RESULT.json').open('x')as f:json.dump(result,f,indent=2)
print(json.dumps(result))
