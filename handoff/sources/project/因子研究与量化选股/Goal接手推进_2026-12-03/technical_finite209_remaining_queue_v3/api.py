"""V3 exact original local api restoration; original v2 arithmetic/checks retained."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,json
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;V2=GOAL/'technical_finite209_remaining_queue_v2'
s=importlib.util.spec_from_file_location('_frozen_finite209_v2_api',V2/'api.py');OLD=importlib.util.module_from_spec(s);s.loader.exec_module(OLD)
for n,v in vars(OLD).items():
 if not n.startswith('__') and n not in ['HERE','GOAL']:globals()[n]=v
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent

def clone(fn,extra):
 f=FunctionType(fn.__code__,fn.__globals__|extra,fn.__name__,fn.__defaults__,fn.__closure__);f.__kwdefaults__=fn.__kwdefaults__;return f

def bound(scope):
 tree=ast.parse(Path(OLD.__file__).read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='bound');hits=[]
 class Local(ast.NodeTransformer):
  def visit_Constant(self,n):
   if n.value==' batch,codec,rt,frame,provenance,obs,opening=SHARED_RUNTIME\n':hits.append(1);return ast.copy_location(ast.Constant(n.value+' api=rt[2]\n'),n)
   return n
 fn=Local().visit(fn);assert len(hits)==1,'EXACT_ONE_SHARED_RUNTIME_REPLACEMENT_STRING';ast.fix_missing_locations(fn);ns=vars(OLD).copy();exec(compile(ast.Module(body=[fn],type_ignores=[]),str(OLD.__file__)+':restore_original_api_local','exec'),ns);result,proof=ns['bound'](scope)
 reuse=Path(scope)/'PREPARE_REUSE.json'
 if reuse.exists():result['COMMON_PREPARE_EXIT']=Path(doc(reuse)['native']['exit']['path'])
 assert 'api' in result['compute'].__code__.co_varnames+result['compute'].__code__.co_cellvars,'API_MUST_BE_ORIGINAL_LOCAL_NOT_GLOBAL_INJECTION'
 return result,proof

def phase_evidence(scope,kind,result_name):
 reuse=Path(scope)/'PREPARE_REUSE.json'
 if kind=='prepare' and reuse.exists():
  r=doc(reuse);assert r['status']=='EXACT_V2_ORIGINAL_PREPARE0_REUSED_NO_NEW_PREPARE_NATIVE'
  for ref in r['pins']:checked(ref)
  evidence=OLD.phase_evidence(Path(r['original_scope']),kind,result_name);assert evidence==r['native'],'EXACT_OLD_OWNER_PREPARE_CHAIN'
  for item in r['day_metadata']:assert pin(item['new_path'])['sha256']==item['source']['sha256'] and pin(item['new_path'])['bytes']==item['source']['bytes']
  return evidence
 return OLD.phase_evidence(scope,kind,result_name)
control_checks=clone(OLD.control_checks,dict(HERE=HERE))
