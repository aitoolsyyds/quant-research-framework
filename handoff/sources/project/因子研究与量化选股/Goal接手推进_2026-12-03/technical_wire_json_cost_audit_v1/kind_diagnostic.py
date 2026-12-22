"""One untimed per-kind duplicate-wire count; reuse same pinned source bench setup."""
from pathlib import Path
import ast,json,sys
p=Path(__file__).with_name('bench.py');tree=ast.parse(p.read_text());nodes=[]
for n in tree.body:
 if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='a'for t in n.targets):break
 nodes.append(n)
ns=dict(__file__=str(p),__name__='isolated_kind_setup');exec(compile(ast.Module(body=nodes,type_ignores=[]),str(p)+':preflight_only','exec'),ns)
counts={}
class Tracking(ns['ReuseRawBook']):
 def add_encoded(self,kind,value,raw):
  x=counts.setdefault(kind,dict(calls=0,bytes=0));x['calls']+=1;x['bytes']+=len(raw);return super().add_encoded(kind,value,raw)
ns['run'](Tracking);print(json.dumps(dict(status='ONE_UNTIMED_DUPLICATE_WIRE_KIND_DIAGNOSTIC',kind=counts,peak_rss=ns['rss'](),factor_calls=0)))
