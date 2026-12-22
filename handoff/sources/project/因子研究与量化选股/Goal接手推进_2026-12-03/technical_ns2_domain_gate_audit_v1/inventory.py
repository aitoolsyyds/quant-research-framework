"""Pinned source AST guard inventory, including dormant public entrypoints, no imports."""
from pathlib import Path
import ast,json,hashlib,re
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def generate():
 b=doc(NUM/'B_递归77共享上下文_v28/bindings.json');refs=b['public_code_pins']+doc(NUM/'C_有限窗口135共享上下文_v39/runtime_bindings.json')['closure']+doc(NUM/'C_蜡烛61共享上下文_v41/runtime_additions.json')
 paths={};
 for r in refs:
  p=Path(r['path']);
  if p.suffix=='.py':assert pin(p)==r;paths[str(p)]=p
 explicit=[PIPE/'technical_adapter'/x for x in['price265_full_native_adapter_v1/annual.py','incremental_recursive_candidate_v2/candidate.py','incremental_recursive_candidate_v2/compare.py','price_production_adopted/production.py','price_production_real/annual.py','price_production/batch.py','price265_full_native_adapter_v1/entry.py','price265_full_native_adapter_v1/compact.py','price_production_adopted_stc/readback.py']]
 explicit +=[NUM/x for x in['C_技术77原生起点出处绑定修复_v131/adapter.py','B_PRICE265真实拼接修复_v56/price_native.py','A_PRICE265跨日期人工供给_v62/scoped.py','B_递归77共享上下文_v28/component.py','C_技术265六日固定参考边界修复_v127/calibrate.py','C_REAL价格265共享接入_v44/bridge.py','C_蜡烛61共享上下文_v41/component.py','C_PRICE188正式首批准备_v92/bridge.py','C_PRICE188桶00恢复演算_v94/checkpoint.py','C_D77两桶缓存独验准备_v89/verify_frame.py','C_技术265列式有界对照入口_v140/codec.py']]
 explicit +=[GOAL/'technical_ns2_adapter_candidate_v1'/x for x in['context.py','private.py','checkpoint.py']]+[PIPE/'tech265_capacity_checkpoint_wire_v2/wire_book.py']
 for p in explicit:paths[str(p)]=p
 guards=[];sourcepins=[];namespace_sites=[]
 for p in sorted(paths.values()):
  assert p.name!='dependency_windows.json';sourcepins.append(pin(p));text=p.read_text();tree=ast.parse(text)
  class Visit(ast.NodeVisitor):
   def __init__(self):self.stack=[]
   def visit_ClassDef(self,n):self.stack.append(n.name);self.generic_visit(n);self.stack.pop()
   def visit_FunctionDef(self,n):self.stack.append(n.name);self.generic_visit(n);self.stack.pop()
   def visit_If(self,n):
    # All raise-bearing branches, not only branches whose text contains namespace.
    if any(isinstance(x,ast.Raise)for stmt in n.body for x in ast.walk(stmt)):
     guards.append(dict(source=str(p),line=n.lineno,owner='.'.join(self.stack),kind='if_raise',test=ast.unparse(n.test),reasons=[ast.unparse(x.exc)for stmt in n.body for x in ast.walk(stmt)if isinstance(x,ast.Raise)]))
    self.generic_visit(n)
   def visit_Assert(self,n):guards.append(dict(source=str(p),line=n.lineno,owner='.'.join(self.stack),kind='assert',test=ast.unparse(n.test),reason=ast.unparse(n.msg)if n.msg else None));self.generic_visit(n)
   def visit_Call(self,n):
    if isinstance(n.func,ast.Name)and n.func.id in['need','require','check']and n.args:guards.append(dict(source=str(p),line=n.lineno,owner='.'.join(self.stack),kind=n.func.id,test=ast.unparse(n.args[0]),reason=ast.unparse(n.args[1])if len(n.args)>1 else None))
    self.generic_visit(n)
  Visit().visit(tree)
  for i,line in enumerate(text.splitlines(),1):
   if 'namespace'in line.lower():namespace_sites.append(dict(source=str(p),line=i,text=line.strip()))
 out=dict(status='SOURCE_GUARD_INVENTORY_NOT_DYNAMIC_ALL_ROUTE_ACCEPTANCE',sources=sourcepins,source_count=len(sourcepins),guards=guards,guard_count=len(guards),namespace_sites=namespace_sites,forbidden_body_read=False,quote_reads=0,formula_calls=0)
 return out
if __name__=='__main__':
 x=generate();out=HERE/'SOURCE_GUARD_INVENTORY.json';assert not out.exists();out.write_text(json.dumps(x,ensure_ascii=False,indent=2));print(json.dumps(dict(sources=x['source_count'],guards=x['guard_count'],namespace_sites=len(x['namespace_sites']))))
