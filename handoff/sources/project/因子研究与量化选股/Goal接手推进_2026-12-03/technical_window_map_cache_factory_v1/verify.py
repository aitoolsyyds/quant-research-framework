"""Existing948/632 wire conversion only; never timing or factor recomputation."""
from pathlib import Path
import ast,json,sys,resource
from hashlib import sha256
from factory import CodecProxy
H=Path(__file__).resolve().parent;G=H.parent
# Reuse original pinned setup before a benchmark ever starts.
source=G/'technical_wire_json_cost_audit_v1/bench.py';nodes=[]
for node in ast.parse(source.read_text()).body:
 if isinstance(node,ast.Assign)and any(isinstance(x,ast.Name)and x.id=='a'for x in node.targets):break
 nodes.append(node)
ns=dict(__file__=str(source),__name__='bounded_source_setup_only');exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source)+':no_benchmark','exec'),ns);codec=ns['codec'];WireBook=ns['WireBook'];parts=ns['parts'];guard=ns['guard'];proxy=CodecProxy(codec)

def roundtrip(active,inputparts,table):
 window=active.Window(table);book=WireBook(active);result=[];keys=0
 for commit,tables,_ in inputparts:
  rows=list(active.decode(tables,window));tabs,digest=active.encode(rows,window);assert digest==commit['canonical'];packed=book.pack(tabs);expanded=book.expand(dict(packed));h=sha256();n=0
  for row in active.decode(expanded,window):h.update(active.fiscal.line(row));n+=1
  assert n==commit['keys']and h.hexdigest()==digest;keys+=n;result.append((digest,packed));guard()
 return result,keys

def compare(inputparts,table):
 aa,n=roundtrip(codec,inputparts,table);bb,m=roundtrip(proxy,inputparts,table);assert n==m
 for (ha,ta),(hb,tb)in zip(aa,bb,strict=True):
  assert ha==hb and set(ta)==set(tb)
  for key in ta:assert ta[key].equals(tb[key]),key
 return n

fixture=codec.window({'SHARADAR:1':['B54_REAL:P:0:1:2:close'],'SHARADAR:2':['B54_REAL:NS2:P:2:2:0:0:0:0:0:0:close']});w=proxy.Window(fixture);checks=[]
def reject(name,fn):
 try:fn()
 except(ValueError,TypeError,AttributeError):checks.append(name)
 else:raise AssertionError(name)
for name in ['coordinates','ids','_sealed']:
 reject('ordinary_del_blocked:'+name,lambda name=name:delattr(w,name));reject('ordinary_reassignment_blocked:'+name,lambda name=name:setattr(w,name,None))
reject('cell_edit_blocked',lambda:w.coordinates[0].__setitem__('locator','MUTATED'))
for native,index in [('SHARADAR:1',0),('SHARADAR:2',1)]:
 value=w.expand(native,[index],[1]);value[0]='MUTATED';assert w.expand(native,[index],[1])[0]!='MUTATED';checks.append('list_alias_not_cached:'+native)
 spans=w.spans(native,[w.coordinates[index]['locator']]);assert isinstance(spans,tuple)and all(type(v)is tuple for v in spans)
for name,fn in [('crossnative',lambda:w.expand('SHARADAR:2',[0],[1])),('bool',lambda:w.expand('SHARADAR:1',[False],[1])),('negative',lambda:w.expand('SHARADAR:1',[-1],[1])),('mismatch',lambda:w.expand('SHARADAR:1',[0],[])),('unknown',lambda:w.spans('SHARADAR:1',['NOT_IN_WINDOW']))]:reject(name,fn)
assert proxy._original is codec and codec.Window is not proxy.Window
windowref=parts[0][0]['window'];main=compare(parts,codec.table_from_pin(windowref,'window',128<<20));assert main==948
# Exact already accepted NS2 block, including full envelope/null/raw bit conversion.
import pyarrow.parquet as pq
own=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns2';ready=json.loads((own/'runs/641563/641563/READY.json').read_bytes());ref=ready['blocks'][0];assert ns['pin'](Path(ref['path']))==ref;commit=json.loads(Path(ref['path']).read_bytes());table=codec.table_from_pin(commit['window'],'window',16<<20);tabs={}
for name,pin in commit['tables'].items():
 assert ns['pin'](Path(pin['path']))==pin;reader=pq.ParquetFile(pin['path'],pre_buffer=False);tabs[name]=reader.read(use_threads=False);reader.close()
book=WireBook(codec);book.import_assets(tabs['shared'].to_pylist());expanded=book.expand(dict(tabs));aux=compare([(commit,expanded,None)],table);assert aux==632
rows=list(codec.decode(expanded,codec.Window(table)));assert all(r['source_namespace_id']==2 and r['input_namespace_profile']and r['source_role_audit_sha256']for r in rows);nulls=sum(r['status']!='FINITE'for r in rows)
print(json.dumps(dict(status='PURE_FACTORY_948_AND632_CANONICAL_ALL_ARROW_EQUIVALENCE_AND_MUTATION_GUARDS_PASSED',main_keys=main,aux_ns2_keys=aux,aux_ns2_null_or_held=nulls,differences=0,checks=checks,source_window=windowref,ns2_commit=ref,peak_rss=ns['rss'](),retained_entry_estimate_cap=4<<20,items_cap=128,benchmark_runs=0,factor_calls=0,new_quote_reads=0,effects=False)))
