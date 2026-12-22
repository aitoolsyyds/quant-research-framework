"""Original main, isolated progress/terminal/failure paths; all original scope locks retained."""
from pathlib import Path
import sys,ast,copy,importlib.util,json,hashlib,os
CONTROL=Path(__file__).resolve().parent;SOURCE=CONTROL.parent
sys.path.insert(0,str(SOURCE))
s=importlib.util.spec_from_file_location('_frozen_recursive_original_main',SOURCE/'run.py')
m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
raw=(SOURCE/'run.py').read_text();tree=ast.parse(raw);fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');before=ast.dump(fn);sites=[]
class MoveControl(ast.NodeTransformer):
 def visit_BinOp(self,n):
  self.generic_visit(n)
  if isinstance(n.op,ast.Div)and isinstance(n.left,ast.Name)and n.left.id=='H':
   text=ast.unparse(n.right)
   if 'PROGRESS_'in text or 'PILOT_TERMINAL.json'in text or text=="'FAILED.json'":
    n.left.id='CONTROL';sites.append(text)
  return n
fn=MoveControl().visit(fn);assert len(sites)==4,sites
class Undo(ast.NodeTransformer):
 def visit_Name(self,n):
  if n.id=='CONTROL':n.id='H'
  return n
assert ast.dump(Undo().visit(copy.deepcopy(fn)))==before
ast.fix_missing_locations(fn);ns=vars(m)|dict(CONTROL=CONTROL)
exec(compile(ast.Module(body=[fn],type_ignores=[]),str(__file__)+':four_control_paths_only','exec'),ns)
assert sys.argv[1:]==['continue']
release=json.loads((CONTROL/'RELEASE.json').read_text())
for ref in release['pins']:
 p=Path(ref['path']);assert p.name!='dependency_windows.json';b=p.read_bytes()
 assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256']
with(CONTROL/'STARTED.json').open('x')as f:json.dump(dict(pid=os.getpid(),argv=sys.argv,changed_control_paths=sites,original_main_reverse_AST_exact=True,all_original_scope_locks_and_native_functions_retained=True),f,indent=2)
ns['main']()
