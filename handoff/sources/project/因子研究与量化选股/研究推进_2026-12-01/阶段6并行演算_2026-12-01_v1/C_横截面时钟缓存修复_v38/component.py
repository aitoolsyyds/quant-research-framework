"""C36 clock-only overlay. Frozen source mathematics and all input/pool guards remain."""
from pathlib import Path
import importlib.util,sys,json,hashlib
HERE=Path(__file__).resolve().parent
BASE=HERE.parent/'C_横截面34共享上下文_v36'

def verified(pin):
 p=Path(pin['path']);b=p.read_bytes()
 if len(b)!=pin['bytes']or hashlib.sha256(b).hexdigest()!=pin['sha256']:raise ValueError('FROZEN_C36_DEPENDENCY_DRIFT')
 return p

def load_frozen():
 ready_bytes=(BASE/'CODE_READY.json').read_bytes()
 if hashlib.sha256(ready_bytes).hexdigest()!='98b1aead2123aa7f3dc1e5eb43d5e10a285265420f7fbcb816f3d17ecff4ca70':raise ValueError('FROZEN_C36_READY_DRIFT')
 ready=json.loads(ready_bytes);manifest=json.loads(verified(ready['code_manifest']).read_text())
 # Only public executable/schema files; never open C36 numerical outputs or any REAL data.
 for pin in manifest['files']:verified(pin)
 spec=importlib.util.spec_from_file_location('c36_isolated_for_clock_v38',BASE/'component.py');m=importlib.util.module_from_spec(spec)
 sys.path.insert(0,str(BASE))
 try:spec.loader.exec_module(m)
 finally:sys.path.remove(str(BASE))
 return m

frozen=load_frozen()
clock=frozen.clock

def ranked_isolated(self,label,t,fn,ranker=None):
 ctx=self.ctx;key=label,t
 if t<0 or t>=len(ctx.cal):
  ctx.known_nulls.add('STRUCTURAL_PREHISTORY');return {p:None for p in ctx.ids}
 if key not in self.ranks:
  before=len(ctx.unknown)
  oldrefs=ctx.refs;oldmax=ctx.max_clock;oldlimit=ctx.ref_limit
  ctx.refs={};ctx.max_clock=None
  ctx.ref_limit=min(ctx.signal,clock(ctx.cal[t]['input_ready_at']))if oldlimit is None else min(oldlimit,clock(ctx.cal[t]['input_ready_at']))
  try:
   pool=ctx.pool(t)
   # Qualification timing is a node dependency, not the prior output's local data.
   ctx.max_clock=clock(ctx.dto['pools'][t]['known_at'])
   values={p:fn(p)for p in pool};held=ctx.unknown[before:]
   vals={p:None for p in pool}if held else(ranker(values)if ranker else frozen.BASE.rank(values,pool))
   self.ranks[key]=vals
   self.traces[key]=(list(held),ctx.refs.copy(),ctx.max_clock)
   self.node_stats.append({'node':label,'index':t,'expected_denominator':len(ctx.dto['pools'][t]['expected_members']),'full_denominator':len(pool),'valid_denominator':0 if held else sum(v is not None for v in values.values()),'status':'HELD'if held else'COMPUTED','held_reasons':sorted(set(held))})
  finally:
   oldrefs.update(ctx.refs);ctx.refs=oldrefs;ctx.ref_limit=oldlimit
   node_max=ctx.max_clock
   ctx.max_clock=max(v for v in(oldmax,node_max)if v is not None)if oldmax is not None or node_max is not None else None
 else:
  held,refs,node_max=self.traces[key];ctx.unknown.extend(held);ctx.refs.update(refs)
  if node_max is not None and(ctx.max_clock is None or node_max>ctx.max_clock):ctx.max_clock=node_max
 return self.ranks[key]

# Only this independently loaded module instance changes in memory. No old files,
# shared registry, formula kernels, pool membership or clock limits are edited.
frozen.Access.ranked=ranked_isolated
frozen.EXECUTION_VERSION='S05_SUPPLIED_ARTIFICIAL_CONTEXT_CLOCK_ISOLATED_2'
request=frozen.request
calculate=frozen.calculate
Context=frozen.Context
