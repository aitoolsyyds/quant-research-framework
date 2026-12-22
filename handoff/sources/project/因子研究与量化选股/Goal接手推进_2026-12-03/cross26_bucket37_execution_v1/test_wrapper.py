"""No data preparation. Test relocation and sequential failure semantics with fake phase."""
from pathlib import Path
import ast,json
import supplement as s
HERE=Path(__file__).resolve().parent;FROZEN=HERE.parent/'cross26_bucket37_supplement_v1'
assert s.prepare_data.__globals__['HERE']==HERE
assert s.context.__globals__['HERE']==FROZEN
plan=s.context();assert plan['request']['path']==str(FROZEN/'REQUEST.json')
assert (HERE/'PLAN.json').read_bytes()==(FROZEN/'PLAN.json').read_bytes()
b=(HERE/'build_expected.py').read_text();expected=(FROZEN/'build_expected.py').read_text().replace("SCOPE=HERE;MARKET=HERE/'shared_market'",f"SCOPE=Path({str(FROZEN)!r});MARKET=HERE/'shared_market'");assert b==expected
source=HERE.parent/'fiscal_partial_recovery/supervise.py';raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);assert code.count("cap=(3 if kind=='compute' else 2)*(1<<30)")==1
# Wrapper's ordered loop stops synchronously at a phase exception.
run=ast.parse((HERE/'run.py').read_text());main=next(n for n in run.body if isinstance(n,ast.FunctionDef) and n.name=='main');loop=next(n for n in ast.walk(main) if isinstance(n,ast.For) and isinstance(n.target,ast.Name) and n.target.id=='kind');calls=[]
class Fake:
 def phase(self,task,kind):
  calls.append(kind)
  if kind=='expected':raise RuntimeError('synthetic native failure')
# Extract only original call; receipt access is irrelevant once fake raises.
call=ast.Module(body=[ast.For(target=loop.target,iter=loop.iter,body=[loop.body[0]],orelse=[])],type_ignores=[]);ast.fix_missing_locations(call)
try:exec(compile(call,'synthetic_sequence','exec'),dict(s=Fake(),TASK='synthetic'))
except RuntimeError:pass
assert calls==['prepare','expected']
result=dict(status='WRAPPER_SYNTHETIC_TESTS_PASSED',cases=['frozen context remains frozen','artifact output relocated exclusively','plan byte-identical','builder single directory-binding replacement','supervisor phase cap edit is unique','phase failure prevents verify'],real_prepare_executed=False,formula_execution=False,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
