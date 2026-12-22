"""At most3 A/B948-row roundtrips; only immutable coordinate mappings are cached."""
from pathlib import Path
from types import MappingProxyType
from collections import OrderedDict
from statistics import median
from time import perf_counter,process_time
from hashlib import sha256
import ast,json,sys,gc,resource
HERE=Path(__file__).resolve().parent;OLD=HERE.parent/'technical_wire_json_cost_audit_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
release=json.loads((OLD/'RELEASE.json').read_bytes())
for ref in release['pins']:assert pin(Path(ref['path']))==ref
# Reuse original pinned source setup/preflight, stopping before any benchmark run.
source=OLD/'bench.py';tree=ast.parse(source.read_text());nodes=[]
for node in tree.body:
 if isinstance(node,ast.Assign)and any(isinstance(x,ast.Name)and x.id=='a'for x in node.targets):break
 nodes.append(node)
ns=dict(__file__=str(source),__name__='frozen_input_preflight_only');exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source)+':source_preflight_only','exec'),ns)
codec=ns['codec'];WireBook=ns['WireBook'];compact=ns['compact'];parts=ns['parts'];guard=ns['guard'];windowref=parts[0][0]['window'];assert all(c['window']==windowref for c,_,_ in parts)
windowtable=codec.table_from_pin(windowref,'window',128<<20)
def weight(x):
 return sys.getsizeof(x)+(sum(weight(v)for v in x)if type(x)is tuple else 0)
class CachedWindow(codec.Window):
 MAX_BYTES=4<<20;MAX_ITEMS=128
 def __setattr__(self,name,value):
  if getattr(self,'_sealed',False)and name in['coordinates','ids','_sealed']:raise TypeError('IMMUTABLE_NATIVE_COORDINATES')
  object.__setattr__(self,name,value)
 def __init__(self,table):
  super().__init__(table);self.coordinates=tuple(MappingProxyType(x)for x in self.coordinates);self.ids=MappingProxyType(self.ids);self.cache=OrderedDict();self.cache_bytes=0;self.max_cache_bytes=0;self.stats={};self._sealed=True
 def count(self,key,n=1):self.stats[key]=self.stats.get(key,0)+n
 def retain(self,key,value):
  size=weight(key)+weight(value)+256
  if size>self.MAX_BYTES:return
  while self.cache and(len(self.cache)>=self.MAX_ITEMS or self.cache_bytes+size>self.MAX_BYTES):
   _,(_,removed)=self.cache.popitem(last=False);self.cache_bytes-=removed;self.count('evictions')
  self.cache[key]=(value,size);self.cache_bytes+=size;self.max_cache_bytes=max(self.max_cache_bytes,self.cache_bytes)
 def spans(self,sid,locators):
  locators=tuple(locators);self.count('spans_calls');self.count('spans_atoms',len(locators))
  if type(sid)is not str:return super().spans(sid,locators)
  key=('S',sid,locators)
  if key in self.cache:
   self.cache.move_to_end(key);self.count('spans_hits');self.count('spans_atoms_not_rebuilt',len(locators));return self.cache[key][0]
  result=super().spans(sid,locators);self.count('spans_misses');self.retain(key,result);return result
 def expand(self,sid,starts,lengths):
  starts=tuple(starts);lengths=tuple(lengths);self.count('expand_calls')
  # Original strict span bounds/types run on EVERY call, including cache hit.
  for start,length in zip(starts,lengths,strict=True):codec.need(type(start)is type(length)is int and 0<=start<start+length<=len(self.coordinates),'EXACT_ORDERED_SPAN_BOUND')
  self.count('expand_atoms',sum(lengths))
  if type(sid)is not str:return super().expand(sid,starts,lengths)
  key=('E',sid,starts,lengths)
  if key in self.cache:
   self.cache.move_to_end(key);self.count('expand_hits');self.count('expand_atoms_not_rebuilt',sum(lengths));return list(self.cache[key][0])
  result=super().expand(sid,starts,lengths);self.count('expand_misses');self.retain(key,tuple(result));return result

def pipeline(cls,inputparts=parts,table=windowtable,preexpanded=False):
 # One new Window per run/native lifecycle, matching original annual native loop.
 # Cache starts cold each run and never survives a native/window/process.
 window=cls(table);book=WireBook(codec);packedout=[];rows_count=0
 for commit,tabs,_ in inputparts:
  rows=list(codec.decode(tabs,window));encoded,canonical=codec.encode(rows,window);assert canonical==commit['canonical'];packed=book.pack(encoded);expanded=book.expand(dict(packed));h=sha256();count=0
  for row in codec.decode(expanded,window):h.update(codec.fiscal.line(row));count+=1
  assert count==commit['keys']and h.hexdigest()==canonical;rows_count+=count;packedout.append((canonical,packed));guard()
 return packedout,window,rows_count

a,_,n=pipeline(codec.Window);b,cw,n2=pipeline(CachedWindow);assert n==n2==948
for (ha,ta),(hb,tb)in zip(a,b):
 assert ha==hb and set(ta)==set(tb)
 for k in ta:assert ta[k].equals(tb[k]),k
stats=dict(cw.stats);stats['max_cache_bytes']=cw.max_cache_bytes
# Adversarial typed coordinate/native/cache isolation fixtures, no factor math.
fixture=codec.window({'SHARADAR:1':['B54_REAL:P:0:1:2:close'],'SHARADAR:2':['B54_REAL:NS2:P:2:2:0:0:0:0:0:0:close']});w=CachedWindow(fixture);checks=[]
for sid in['SHARADAR:1','SHARADAR:2']:
 i=w.ids[sid,w.coordinates[0 if sid.endswith(':1')else 1]['locator']];v=w.expand(sid,[i],[1]);v[0]='MUTATED';assert w.expand(sid,[i],[1])[0]!='MUTATED';checks.append('returned_list_cannot_poison_cache:'+sid)
for label,fn in[('cross_native',lambda:w.expand('SHARADAR:2',[0],[1])),('bool_ordinal',lambda:w.expand('SHARADAR:1',[False],[1])),('negative',lambda:w.expand('SHARADAR:1',[-1],[1])),('length_mismatch',lambda:w.expand('SHARADAR:1',[0],[])),('unknown_atom',lambda:w.spans('SHARADAR:1',['NOT_IN_WINDOW']))]:
 try:fn()
 except(ValueError,AssertionError):checks.append(label)
 else:raise AssertionError(label)
try:w.coordinates[0]['locator']='MUTATED'
except TypeError:checks.append('coordinate_cells_frozen')
else:raise AssertionError()
try:w.coordinates=[]
except TypeError:checks.append('coordinate_view_not_reassignable')
else:raise AssertionError()
# Additional already accepted NS2 output block: functional equivalence only,
# not included in benchmark denominator or added performance sample size.
V3=HERE.parent/'technical_ns2_production_candidate_v3';own=V3/'scopes/bucket_27/2024/ns2';collected=json.loads((own/'COLLECTED.json').read_bytes());assert collected['keys']==51192 and collected['samples']==8
ready=json.loads((own/'runs/641563/641563/READY.json').read_bytes());commitref=ready['blocks'][0];assert pin(Path(commitref['path']))==commitref;commit=json.loads(Path(commitref['path']).read_bytes());coord=codec.table_from_pin(commit['window'],'window',16<<20);original_window=codec.Window(coord)
import pyarrow as pa,pyarrow.parquet as pq
compacttabs={}
for k,ref in commit['tables'].items():
 assert pin(Path(ref['path']))==ref;reader=pq.ParquetFile(ref['path'],pre_buffer=False);compacttabs[k]=reader.read(use_threads=False);reader.close()
inputbook=WireBook(codec);inputbook.import_assets(compacttabs['shared'].to_pylist());tabs=inputbook.expand(dict(compacttabs));aux=[(commit,tabs,original_window)]
aa,_,auxn=pipeline(codec.Window,aux,coord);bb,_,auxn2=pipeline(CachedWindow,aux,coord);assert auxn==auxn2
for (ha,ta),(hb,tb)in zip(aa,bb):
 assert ha==hb
 for k in ta:assert ta[k].equals(tb[k]),k
ns2rows=list(codec.decode(tabs,original_window));assert all(r['source_namespace_id']==2 and r['input_namespace_profile']and r['source_role_audit_sha256']for r in ns2rows);checks.append('accepted_NS2_actual_envelope_and_raw_bits_preserved')
# Exactly three pairs; no profiler or wire optimization mixed into timing.
timings=[]
for repetition in range(3):
 for label,cls in[('A',codec.Window),('B',CachedWindow)]:
  gc.collect();wall=perf_counter();cpu=process_time();out,win,count=pipeline(cls);timings.append(dict(side=label,repetition=repetition,wall_seconds=perf_counter()-wall,cpu_seconds=process_time()-cpu,keys=count,errors=0));del out,win;guard()
summary={side:dict(runs=3,wall_median=median(x['wall_seconds']for x in timings if x['side']==side),wall_range=[min(x['wall_seconds']for x in timings if x['side']==side),max(x['wall_seconds']for x in timings if x['side']==side)],cpu_median=median(x['cpu_seconds']for x in timings if x['side']==side))for side in['A','B']}
print(json.dumps(dict(status='ISOLATED_IMMUTABLE_COORDINATE_CACHE_AUDIT',source_release=pin(OLD/'RELEASE.json'),window=windowref,main_keys=948,aux_NS2_keys=auxn,aux_NS2_commit=commitref,stats=stats,typed_checks=checks,same_all_Arrow_and_canonical_wire=True,timings=timings,summary=summary,peak_rss=ns['rss'](),cache_cap=CachedWindow.MAX_BYTES,cache_items_cap=CachedWindow.MAX_ITEMS,factor_calls=0,new_quote_reads=0,production_changes=0)))
