"""Original serial input queue; only fixed3year terminal label changes."""
from pathlib import Path
import json,sys,os,fcntl,ast
import entry as E
H,G,P=E.H,E.G,E.P
ORIGINAL=E.load(G/'cross26_2011_input_execution_v1/run.py','_original_input_phase_source3')
PHASES=('metadata','prepare','input_qa')
ns=globals().copy();tree=ast.parse((E.Q/'run.py').read_text())
for node in tree.body:
 if isinstance(node,ast.FunctionDef):
  class Label(ast.NodeTransformer):
   def visit_Constant(self,n):
    if n.value=='ALL11_ORIGINAL_YEAR_INPUTS_NATIVE_QA_COMPLETE_NOT_FACTOR':return ast.copy_location(ast.Constant('ALL3_2021_2023_ORIGINAL_YEAR_INPUTS_NATIVE_QA_COMPLETE_NOT_FACTOR'),n)
    return n
  node=Label().visit(node);ast.fix_missing_locations(node);exec(compile(ast.Module(body=[node],type_ignores=[]),str(E.Q/'run.py')+':new_three_year_owner_only','exec'),ns)
def preflight():
 for r in E.doc(H/'RELEASE.json')['pins']:E.checked(r)
 for y in E.YEARS:
  E.geometry(y);E.need(not E.owner(y).exists() and not E.native_root(y).joinpath('native').exists(),'NEW_METADATA_FRESH_OWNER_NO_RETRY')
 return dict(status='THREE_ORIGINAL_INPUT_YEARS_STATIC_READY_NOT_INPUT_PASS',years=list(E.YEARS),source_queue_failed_preserved=(E.Q/'FAILED.json').exists(),prepare_calls=0,factor_calls=0)
if __name__=='__main__':
 if sys.argv[1:]==['preflight']:print(json.dumps(preflight()))
 else:ns['main']()
