"""Read-only adopted result projection and static adapter tests. No actual cold/producers."""
from pathlib import Path
import json,ast,dis,types,builtins
import binding,compare,probe
cache=binding.cache

def must_fail(fn):
 try:fn()
 except (AssertionError,ValueError):return
 raise AssertionError('DID_NOT_REJECT')
def main():
 p=probe.metadata();old=compare.doc(binding.BASELINE/'baseline/EXACT_STATE.json');names=[r['native']for r in old['rows']];assert names==p['baseline_output_names'];assert compare.derived_rows(old,old['rows'],names)==old['rows']
 # Constructing the callable only compiles exact private adapter; no execute invocation.
 fn=binding.execute(lambda:p,lambda *a:None);assert callable(fn)
 changed=old|dict(full_state=cache.pack(dict(op={},ctx={})));must_fail(lambda:compare.derived_rows(changed,old['rows'],names));must_fail(lambda:fn('baseline'))
 # Complete original checker projection sites are audited structurally, without executing a producer/check.
 source=Path(p['original_checker']['path']).read_text();tree=ast.parse(source);assert sum(isinstance(n,ast.Compare)and ast.unparse(n)=="result['sources'] == 26"for n in ast.walk(tree))==1
 code,changes=compare.checker_code(source);assert len(changes)==5
 pipeline=Path(p['original_checker']['path']).parent;__import__('sys').path.insert(0,str(pipeline));original=binding.load(pipeline/'check.py','_prepare_partial_original_check');ns=vars(original)|dict(PARTIAL_DAY=p['day']);exec(code,ns)
 def checkglobals(c):
  for inst in dis.get_instructions(c):
   if inst.opname=='LOAD_GLOBAL':assert inst.argval in ns or hasattr(builtins,inst.argval),inst.argval
  for sub in c.co_consts:
   if isinstance(sub,types.CodeType):checkglobals(sub)
 checkglobals(ns['compare'].__code__)
 assert p['output_names']!=names and not set(names)&set(p['output_names']);eq=compare.doc(p['equivalence']['path']);assert eq['carrier_native_columns_exact']and eq['carrier_shape_exact']
 print(json.dumps(dict(status='ADOPTED39_ROW_NODE_DERIVATION_AND_COLD_ONLY_AST_METADATA_PASSED',adopted_rows_checked=len(names),new_target_count=len(p['output_names']),real_node_math_calls=0,real_crossbucket_cold_executed=False,independent_finite_arithmetic_cases=0),ensure_ascii=False))
if __name__=='__main__':main()
