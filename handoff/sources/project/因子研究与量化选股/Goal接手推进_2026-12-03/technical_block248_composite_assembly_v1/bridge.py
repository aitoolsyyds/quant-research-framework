"""Reuse frozen daily.finish/cleanup and genuine generated publication/resume AST."""
from pathlib import Path
from types import FunctionType
import ast,copy,builtins,importlib.util,sys,gzip,hashlib
H=Path(__file__).resolve().parent;G=H.parent;D=G/'technical_daily_compact_assembly_candidate_v4'
sys.path.insert(0,str(D));from assembly import CompactDays

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
class IteratorDays(CompactDays):
 def add_records(self,day,records):
  c=self.codec;c.need(day not in self.parts,'UNIQUE_DAY');path=self.spool/(day+'.jsonl.gz');count=0;keys=set()
  with path.open('xb')as f:
   with gzip.GzipFile(fileobj=f,mode='wb',mtime=0)as z:
    def consume():
     nonlocal count
     previous=None
     for row in records:
      key=tuple(row[k]for k in c.KEY);c.need(key[0]==day and key not in self.keys and(previous is None or previous<key),'SORTED_DISJOINT_DAY_KEYS');previous=key;self.keys.add(key);keys.add(key);line=c.fiscal.line(row);z.write(line);count+=1;yield row
    tables,digest=c.encode(consume(),self.window)
  c.need(count==len(keys)==316,'EXACT_FULL316_DAY');self.spool_refs[path.name]=(path.stat().st_size,hashlib.sha256(path.read_bytes()).hexdigest());self.parts[day]=self.book.pack(tables)
  return dict(day=day,keys=count,canonical=digest)

def branches(original_annual_path):
 frozen=load(D/'adapter.py','_composite_frozen_daily_builder');patch=load(G/'technical_daily_tail_delete_fix_v1/patch.py','_composite_frozen_tail_patch');tree=ast.parse(Path(original_annual_path).read_text());node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='run');ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(original_annual_path),'exec'),ns);captured=[]
 def capture(node,*args,**kwargs):captured.append(copy.deepcopy(node));return builtins.compile(node,*args,**kwargs)
 builder=FunctionType(frozen.bind.__code__,dict(frozen.bind.__globals__,compile=capture),frozen.bind.__name__,frozen.bind.__defaults__,frozen.bind.__closure__);bound=patch.bind(builder)(ns['run']);assert len(captured)==1
 generated=captured[0].body[0];branch=next(n for n in ast.walk(generated)if isinstance(n,ast.If)and ast.unparse(n.test)=='dest.exists()');start=next(i for i,n in enumerate(branch.orelse)if isinstance(n,ast.Assign)and ast.unparse(n).startswith("temporary = folder /"));tail=copy.deepcopy(branch.orelse[start:]);guard=next(n for n in generated.body if isinstance(n,ast.FunctionDef)and n.name=='guard')
 # Numeric statements are excluded. All actual publish/readback/COMMIT/rename statements are original generated tail.
 assert all('recalc('not in ast.unparse(n)and 'NativePrefix('not in ast.unparse(n)for n in tail)
 return tail,copy.deepcopy(branch.body),copy.deepcopy(guard),bound._tail_delete_fix_proof,tree

def execute(statements,namespace,label):
 fn=ast.FunctionDef(name='exercise',args=ast.arguments(posonlyargs=[],args=[ast.arg(arg=n)for n in ['compact','published','resumed','commit']],kwonlyargs=[],kw_defaults=[],defaults=[]),body=copy.deepcopy(statements)+ast.parse('return k,hit,commit').body,decorator_list=[]);ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),__file__+':'+label,'exec'),namespace);return namespace['exercise'](namespace.get('compact'),namespace.get('published',0),namespace.get('resumed',0),namespace.get('commit'))
