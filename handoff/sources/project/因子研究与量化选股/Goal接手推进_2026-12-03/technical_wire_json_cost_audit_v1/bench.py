"""Frozen accepted948-row wire benchmark, no factor computation or production edits."""
from pathlib import Path
from time import perf_counter,process_time
from hashlib import sha256
from statistics import median
import json,sys,ast,importlib.util,resource,os,cProfile,pstats,gc
HERE=Path(__file__).resolve().parent;BASE=HERE.parent.parent;PIPE=BASE/'本地自动流水线_2026-12-03';ANNUAL=PIPE/'technical_adapter/price265_full_native_adapter_v1';WIRE=PIPE/'tech265_capacity_checkpoint_wire_v2'
SOURCE=PIPE/'technical_adapter/price_capacity_probe/real_2010_44_capacity_v1';CAND=HERE.parent/'technical_ns2_adapter_candidate_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def load(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
def guard():
 if rss()>512<<20:raise MemoryError('512MIB_LIMIT')
sys.path.insert(0,str(ANNUAL));sys.path.insert(0,str(WIRE));from wire_book import WireBook
import compact
ref=json.loads((CAND/'SOURCE_PINS.json').read_bytes())['codec'];assert pin(Path(ref['path']))==ref;codec=load(Path(ref['path']),'_wire_bench_frozen_codec')
# Proposed single-site elimination of fallback JSON re-encoding. Same raw bytes,
# same identity/pending/groups; no new retained cache and no change to codec.
class ReuseRawBook(WireBook):
 def add_encoded(self,kind,value,raw):
  ref=compact.identity(kind,raw)
  if ref not in self.items:
   self.items[ref]=(kind,raw);self.pending.append(dict(id=ref,kind=kind,wire=raw))
   if type(value)is list:self.groups.setdefault((kind,self.stamp(kind,value)),[]).append(ref)
  return ref
raw=(WIRE/'wire_book.py').read_text();node=next(n for cl in ast.parse(raw).body if isinstance(cl,ast.ClassDef)and cl.name=='WireBook'for n in cl.body if isinstance(n,ast.FunctionDef)and n.name=='prefix');text=ast.get_source_segment(raw,node);old='self.add(kind,seq)';assert text.count(old)==1;text=text.replace(old,'self.add_encoded(kind,seq,raw)');ns=dict(identity=compact.identity);exec(compile(text,str(HERE/'bench.py')+':isolated_candidate_prefix','exec'),ns);ReuseRawBook.prefix=ns['prefix']
preflight=[];parts=[]
for i in range(3):
 folder=SOURCE/'computed/122988'/f'block_{i:03d}';commit=json.loads((folder/'COMMIT.json').read_bytes());assert commit['keys']==316
 tabs,window=codec.verify_payload(commit,128<<20);rows=list(codec.decode(tabs,window));assert sha256(b''.join(codec.fiscal.line(r)for r in rows)).hexdigest()==commit['canonical'];guard()
 parts.append((commit,tabs,window));preflight.append(dict(commit=pin(folder/'COMMIT.json'),tables=list(commit['tables'].values()),window=commit['window'],arrow_bytes=sum(t.nbytes for t in tabs.values())))
# Descending date is the actual annual publication order.
parts.sort(key=lambda item:next(codec.decode(item[1],item[2]))['period_id'],reverse=True)
def run(cls,wire_codec=codec):
 book=cls(wire_codec);output=[];keys=0
 for commit,tabs,window in parts:
  rows=list(codec.decode(tabs,window));encoded,canonical=codec.encode(rows,window);assert canonical==commit['canonical'];packed=book.pack(encoded);expanded=book.expand(dict(packed));h=sha256()
  count=0
  for row in codec.decode(expanded,window):h.update(codec.fiscal.line(row));count+=1
  assert count==316 and h.hexdigest()==commit['canonical'];keys+=count;output.append((canonical,packed));guard()
 assert keys==948;return output
# Equality outside measured region includes every Arrow table/schema/value,
# all shared asset bytes/references, canonical JSON and factor raw bits/status.
a=run(WireBook);b=run(ReuseRawBook)
for (ha,ta),(hb,tb)in zip(a,b):
 assert ha==hb and set(ta)==set(tb)
 for name in ta:assert ta[name].equals(tb[name]),name
class CountCodec:
 def __init__(self):self.calls=0;self.bytes=0
 def __getattr__(self,k):return getattr(codec,k)
 def wire(self,value):
  raw=codec.wire(value);self.calls+=1;self.bytes+=len(raw);return raw
ca=CountCodec();cb=CountCodec();run(WireBook,ca);run(ReuseRawBook,cb)
prof=cProfile.Profile();prof.enable();run(WireBook);prof.disable();prof.dump_stats(str(HERE/'baseline_profile.pstats'))
stats=pstats.Stats(prof);hot=sorted([dict(file=k[0],line=k[1],function=k[2],calls=v[1],self_seconds=v[2],cumulative_seconds=v[3])for k,v in stats.stats.items()],key=lambda x:x['self_seconds'],reverse=True)[:15]
# Five each, alternating; GC before each side. Both use existing production
# serializer/cache limits and identical warm source tables, no profiler/counter.
times=[]
for repetition in range(5):
 for label,cls in[('A',WireBook),('B',ReuseRawBook)]:
  gc.collect();wall=perf_counter();cpu=process_time();result=run(cls);elapsed=perf_counter()-wall;cpu_elapsed=process_time()-cpu;times.append(dict(side=label,repetition=repetition,wall_seconds=elapsed,cpu_seconds=cpu_elapsed,keys=948,errors=0));del result;guard()
summary={}
for side in['A','B']:
 q=[x for x in times if x['side']==side];summary[side]=dict(wall_median=median(x['wall_seconds']for x in q),wall_min=min(x['wall_seconds']for x in q),wall_max=max(x['wall_seconds']for x in q),cpu_median=median(x['cpu_seconds']for x in q),runs=len(q))
print(json.dumps(dict(status='ISOLATED_FROZEN_WIRE_ROUNDTRIP_BENCHMARK',keys=948,source=preflight,pins=[pin(WIRE/'wire_book.py'),pin(ANNUAL/'compact.py'),ref,pin(HERE/'bench.py')],same_all_arrow_tables_and_canonical_bytes=True,counters=dict(baseline_calls=ca.calls,candidate_calls=cb.calls,baseline_wire_bytes=ca.bytes,candidate_wire_bytes=cb.bytes,eliminated_calls=ca.calls-cb.calls,eliminated_bytes=ca.bytes-cb.bytes),profile_top=hot,timings=times,summary=summary,peak_rss=rss(),rss_cap=512<<20,factor_calls=0,production_changes=0)))
