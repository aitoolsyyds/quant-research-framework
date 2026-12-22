"""Bind typed constants in the original collector; never substitute numeric prefixes."""
from pathlib import Path
import sys,json,ast
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;task=sys.argv[1];b,y=task.split('.')[-2:];assert int(b) in {27,30} and int(y) in {2024,2025};dest=BASE/('other6_native_'+b+'_'+y+'_v1');plan=json.loads((BASE/'other6_full_history_preparation_v1'/task/'execution_v1/PLAN.json').read_bytes());keys=plan['output_keys'];source=BASE/'other6_full_history_smoke_v1/post.py'
class Bind(ast.NodeTransformer):
 def visit_Constant(self,n):
  if type(n.value) is int and n.value in {70410,72}:return ast.copy_location(ast.Constant(keys if n.value==70410 else 84),n)
  if n.value=='other39-daily6.00.2010':return ast.copy_location(ast.Constant(task),n)
  if n.value=='ROOT_DAILY6_BUCKETYEAR_STRUCTURE_AND72_SAMPLES_ACCEPTED':return ast.copy_location(ast.Constant('ROOT_DAILY6_BUCKETYEAR_STRUCTURE_AND84_SAMPLES_ACCEPTED'),n)
  return n
body=ast.fix_missing_locations(Bind().visit(ast.parse(source.read_text())));wire=ast.unparse(body)+'\n';out=dest/'post_typed_v3.py'
if out.exists():assert out.read_text()==wire
else:out.write_text(wire)
assert keys in [n.value for n in ast.walk(body) if isinstance(n,ast.Constant) and type(n.value) is int];assert 84546 not in [n.value for n in ast.walk(body) if isinstance(n,ast.Constant) and type(n.value) is int];print(out)
