"""Parameter-only private binding of frozen fiscal orphan observer; no fiscal owner lease."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,json,sys
H=Path(__file__).resolve().parent;SOURCE=H.parent/'fiscal29543_orphan_observer_v1/observe.py'
def bound(scope):
 scope=Path(scope);s=importlib.util.spec_from_file_location('_original_orphan_observer_'+scope.name,SOURCE);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);ns=dict(vars(m),H=scope)
 for name,value in vars(m).items():
  if isinstance(value,FunctionType)and value.__globals__ is vars(m):
   clone=FunctionType(value.__code__,ns,value.__name__,value.__defaults__,value.__closure__);clone.__kwdefaults__=value.__kwdefaults__;ns[name]=clone
 source=SOURCE.read_text();tree=ast.parse(source);proof={}
 for name,edits in [('modules',[("root=Path(plan['scheduler_root']);directory=root.parents[1]/'scheduler_v2'","root=Path(plan['scheduler_root']);directory=Path(plan['scheduler_code'])")]),('preflight',[("launch['pid']==p['pid']==29543","launch['pid']==p['pid']"),("launch['rss_cap']==p['rss_cap']==3*(1<<30)","launch['rss_cap']==p['rss_cap']==1<<30")])]:
  node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);original=ast.get_source_segment(source,node);changed=original
  for old,new in edits:assert changed.count(old)==1;changed=changed.replace(old,new)
  reverse=changed
  for old,new in reversed(edits):assert reverse.count(new)==1;reverse=reverse.replace(new,old)
  assert ast.dump(ast.parse(reverse),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
  exec(compile(changed,str(SOURCE)+':cross_scope_parameters_only','exec'),ns);proof[name]=dict(reverse_AST_exact=True,sites=len(edits))
 for name in ['main','elapsed','limit_reason','footprint','released']:assert ns[name].__code__ is getattr(m,name).__code__
 return ns,proof

def main():
 assert len(sys.argv)==3 and sys.argv[1]in ['preflight','watch'];scope=H/'scopes'/sys.argv[2];assert sys.argv[2]in ['33948','36859'],'ONLY_SELECTED_LIVE_AT_BINDING_GONE_OTHERS_NOT_SIGNALLED';ns,_=bound(scope);sys.argv=[str(scope/'observe.py'),sys.argv[1]];ns['main']()
if __name__=='__main__':main()
