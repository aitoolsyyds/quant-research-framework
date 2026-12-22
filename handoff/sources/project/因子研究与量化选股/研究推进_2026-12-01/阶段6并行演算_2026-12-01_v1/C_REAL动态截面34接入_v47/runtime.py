"""REAL C38 context adapter. Frozen source operators retained; compact cached trace links."""
from pathlib import Path
from fractions import Fraction
from datetime import datetime
import importlib.util,sys,json,hashlib,ast,copy,re
H=Path(__file__).resolve().parent;P=H.parent;PLAN=json.loads((H/'readset_plan.json').read_text());VERSION=PLAN['version']
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m

def aware(s):
 if type(s) is not str:raise ValueError('EXPLICIT_AWARE_ISO_CLOCK')
 d=datetime.fromisoformat(s.replace('Z','+00:00'))
 if d.tzinfo is None:raise ValueError('AWARE_CLOCK_REQUIRED')
 return d

def digest(refs):
 h=hashlib.sha256()
 for k,v in sorted(refs.items()):h.update((repr(k)+':'+repr(v)+'\n').encode())
 return h.hexdigest()

def trace_root(refs):
 groups={};parents=[];counts=[]
 for k,v in refs.items():
  if k[0]=='NODE':parents.append(v)
  elif k[0]=='LEAF':groups.setdefault((k[3],k[1]),[]).append(k[2])
  elif k[0]=='COUNT':counts.append(dict(native_id=k[1],index=k[2],locator=v))
 leaves={}
 for (field,native),indices in sorted(groups.items()):
  ranges=[]
  for i in sorted(set(indices)):
   if ranges and i==ranges[-1][1]+1:ranges[-1][1]=i
   else:ranges.append([i,i])
  leaves.setdefault(field,[]).append([native,ranges])
 return dict(leaf_ranges=leaves,parent_node_ids=sorted(set(parents)),count_locators=counts,dedup_rule='Unique(native,index,field); inclusive integer ranges; nodeIDs set, parent graph expansion uses set union',version='C47_RECOVERABLE_TRACE_V1')

def expand_trace(root,nodes):
 out=set();seen=set()
 def add(r):
  for f,records in r['leaf_ranges'].items():
   for p,ranges in records:
    for a,b in ranges:
     for t in range(a,b+1):out.add((p,t,f))
  for nid in r['parent_node_ids']:
   if nid not in seen:seen.add(nid);add(nodes[nid]['direct_dependencies'])
 add(root);return out

def ranked_compact(self,label,t,fn,ranker=None):
 ctx=self.ctx;key=label,t
 if t<0 or t>=len(ctx.cal):ctx.known_nulls.add('STRUCTURAL_PREHISTORY');return {p:None for p in ctx.ids}
 if key not in self.ranks:
  before=len(ctx.unknown);oldrefs=ctx.refs;oldmax=ctx.max_clock;oldlimit=ctx.ref_limit;ctx.refs={};ctx.max_clock=None
  ctx.ref_limit=min(ctx.signal,ctx.clock(ctx.cal[t]['input_ready_at'])) if oldlimit is None else min(oldlimit,ctx.clock(ctx.cal[t]['input_ready_at']))
  try:
   pool=ctx.pool(t);ctx.max_clock=ctx.clock(ctx.dto['pools'][t]['known_at']);values={p:fn(p) for p in pool};held=ctx.unknown[before:]
   vals={p:None for p in pool} if held else (ranker(values) if ranker else ctx.runtime.c.BASE.rank(values,pool));self.ranks[key]=vals
   trace_hash=digest(ctx.refs);trace=f'{VERSION}|{ctx.current_source_id}|{ctx.freq}|{label}|{ctx.cal[t]["period_id"]}';self.traces[key]=(list(held),trace,ctx.max_clock)
   children=[dict(node=k[1],index=k[2],digest=v) for k,v in ctx.refs.items() if k[0]=='NODE']
   ctx.trace_nodes[trace]=dict(node=label,index=t,local_trace_atoms=len(ctx.refs),local_trace_sha256=trace_hash,direct_dependencies=trace_root(ctx.refs),leaf_locator_resolution='NativeID/index -> prepared_<phase>.npz ordinals; field names map source columns; knownabsent ordinal<0 retained. Dataset/calendar/sourcefile bindings in prepared input manifest.',children=children,latest_required_clock=None if ctx.max_clock is None else ctx.max_clock.isoformat(),held_reasons=sorted(set(held)),qualified_reference_n=len(pool),qualification_source=ctx.dto['pools'][t].get('source_binding'))
   self.node_stats.append(dict(node=label,index=t,expected_denominator=len(ctx.dto['pools'][t]['expected_members']),full_denominator=len(pool),valid_denominator=0 if held else sum(v is not None for v in values.values()),status='HELD' if held else 'COMPUTED',held_reasons=sorted(set(held)),trace_sha256=trace))
  finally:
   node_max=ctx.max_clock;ctx.refs=oldrefs;ctx.ref_limit=oldlimit;ctx.max_clock=max(v for v in [oldmax,node_max] if v is not None) if oldmax is not None or node_max is not None else None
  if key in self.traces:ctx.refs['NODE',label,t]=self.traces[key][1]
 else:
  held,trace,node_max=self.traces[key];ctx.unknown.extend(held);ctx.refs['NODE',label,t]=trace
  if node_max is not None and (ctx.max_clock is None or node_max>ctx.max_clock):ctx.max_clock=node_max
 return self.ranks[key]

class Runtime:
 def __init__(self):
  for r in PLAN['public_metadata_pins']:
   b=Path(r['path']).read_bytes()
   if len(b)!=r['bytes'] or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('PUBLIC_METADATA_DRIFT')
  self.overlay=load('_C47_C38',P/'C_横截面时钟缓存修复_v38/component.py');self.c=self.overlay.frozen
  assert set(self.c.SPECS)==set(PLAN['source_ids'])
  self.c.Access.ranked=ranked_compact;self.c.trace_root=trace_root;self.c.Context=lambda x:x if isinstance(x,RealContext) else (_ for _ in ()).throw(ValueError('EXPLICIT_REAL_PREPARED_CONTEXT_ONLY'))
  self.c.EXECUTION_VERSION=VERSION
  # Only origin/scope output boundary literals change in frozen calculate AST.
  src=P/'C_横截面34共享上下文_v36/component.py';tree=ast.parse(src.read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='calculate');original=ast.dump(fn)
  class Boundary(ast.NodeTransformer):
   def visit_Dict(self,node):
    self.generic_visit(node);names=[k.value if isinstance(k,ast.Constant) else None for k in node.keys]
    if 'origin' in names and 'raw' in names and 'source_id' in names:node.keys.append(ast.Constant('dependency_trace_root'));node.values.append(ast.parse('trace_root(ctx.refs)',mode='eval').body)
    return node
   def visit_Constant(self,n):
    if n.value=='ARTIFICIAL':return ast.copy_location(ast.Constant('REAL'),n)
    if n.value=='ARTIFICIAL_ONLY_NOT_REAL_OR_GENERAL_AST_ENGINE':return ast.copy_location(ast.Constant('REAL_FIXED202012_DYNAMIC34_ONLY'),n)
    return n
  fn=Boundary().visit(fn);ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(src)+':REAL_BOUNDARY','exec'),self.c.__dict__)
  self.origin_scope_boundary_only=True
 def calculate(self,sid,ctx,*,baseline_trace=False):
  if sid not in PLAN['source_ids']:raise ValueError('EXACT34_SOURCE_ONLY')
  ctx.runtime=self;ctx.trace_nodes={};ctx.current_source_id=sid
  if baseline_trace and not ctx.test_only:raise ValueError('BASELINE_TRACE_PUBLIC_FIXTURES_ONLY')
  self.c.Access.ranked=self.overlay.ranked_isolated if baseline_trace else ranked_compact
  try:z=self.c.calculate(self.c.request(sid),ctx)
  finally:self.c.Access.ranked=ranked_compact
  for r in z['rows']:
   r.update(test_only=ctx.test_only,native_security_id=int(r['security_id'].split(':')[1]),research_score_period='202012',actual_published_at=None,actual_available_at=None,strict_historical_known_at_proven=False,source_snapshot_ids=ctx.snapshots,reference_pool_role=ctx.reference_role,output_pool_role=ctx.output_role,qualification_limit='Approved conditional historical reconstruction; unknown identity/transition assumptions retained in pool evidence, not strictPIT',input_manifest_refs=ctx.input_refs,scalar_kind='float64',dependency_trace_atom_count=r.pop('reference_count'),trace_count_definition='Local leaf atoms plus cached-node links, not flattened unique leaf count')
  z['trace_nodes']=ctx.trace_nodes;return z

class RealContext:
 def __init__(self,ids,calendar,pools,schedule,freq,*,test_only=False,snapshots=None,input_refs=None):
  if not ids or len(ids)!=len(set(ids)) or any(type(p) is not str or re.fullmatch(r'SHARADAR:[1-9][0-9]*',p) is None for p in ids):raise ValueError('REAL_NATIVE_CLASS_KEYS')
  self.ids=ids;self.index={p:i for i,p in enumerate(ids)};self.cal=calendar;self.freq=freq;self.test_only=test_only;self.snapshots=snapshots or [];self.input_refs=input_refs or []
  self.dto=dict(origin='REAL',pools=pools);self.schedules={schedule['period_id']:schedule};self.runtime=None;self.clock=aware;self.reference_role='BAR_DATE_PER_NODE_HISTORICAL_ELIGIBILITY' if freq=='daily' else 'DECISION202012_FULL_QUALIFIED_REFERENCE';self.output_role='BAR_DATE20201231' if freq=='daily' else 'DECISION20210104';self.trace_nodes={}
  if freq not in ['daily','monthly'] or len(pools)!=len(calendar):raise ValueError('EXACT_FREQUENCY_AND_POOL_CALENDAR')
  if type(schedule['asof_index']) is not int or not 0<=schedule['asof_index']<len(calendar) or schedule['period_id']!=calendar[schedule['asof_index']]['period_id'] or len(schedule['output_ids'])!=len(set(schedule['output_ids'])) or not set(schedule['output_ids'])<=set(ids):raise ValueError('EXACT_OUTPUT_SCHEDULE_NATIVE_PERIOD')
  for c in calendar:
   if aware(c['close_at'])>=aware(c['input_ready_at']):raise ValueError('STRICT_READY_CLOCK')
  self.leaf_provider=None;self.count_provider=None
 def reset(self,period):
  self.schedule=self.schedules[period];self.signal=self.clock(self.schedule['signal_available_at']);self.unknown=[];self.known_nulls=set();self.refs={};self.max_clock=None;self.ref_limit=None
  if self.clock(self.schedule['eligibility_known_at'])>self.signal:raise ValueError('OUTPUT_ELIGIBILITY_FUTURE')
 def mark(self,why):self.unknown.append(why)
 def pool(self,t):
  if not 0<=t<len(self.cal):return []
  p=self.dto['pools'][t]
  if not p.get('bound',False):self.mark('MISSING_BOUND_REFERENCE_POOL:'+str(t));return []
  if set(p['members'])!=set(p['expected_members']) or p.get('unknown_candidates'):self.mark('INCOMPLETE_OR_UNRESOLVED_REFERENCE_POOL:'+str(t))
  if self.clock(p['known_at'])>self.clock(self.cal[t]['input_ready_at']):self.mark('FUTURE_POOL_KNOWLEDGE:'+str(t))
  return p['members']
 def leaf(self,p,t,field):
  if not 0<=t<len(self.cal):self.known_nulls.add('STRUCTURAL_PREHISTORY');return None
  v,state,at,locator=self.leaf_provider(p,t,field)
  self.refs['LEAF',p,t,field]=locator
  if state not in ['VALID','SOURCE_NULL','KNOWN_DOMAIN_INVALID']:self.mark(state+':'+p+':'+str(t)+':'+field);return None
  if at is None:self.mark('UNKNOWN_CLOCK:'+p+':'+str(t)+':'+field);return None
  a=self.clock(at);limit=self.signal if self.ref_limit is None else min(self.signal,self.ref_limit)
  if a<self.clock(self.cal[t]['input_ready_at']) or a>limit:self.mark('INPUT_CLOCK_NOT_READY:'+p+':'+str(t)+':'+field);return None
  self.max_clock=max(a,self.max_clock) if self.max_clock else a
  if state!='VALID':self.known_nulls.add(state);return None
  if v is None or not isinstance(v,(float,int)) or not __import__('math').isfinite(v) or v<0 or field not in ['volume','monthly_volume'] and v==0:self.known_nulls.add('KNOWN_DOMAIN_INVALID');return None
  return Fraction.from_float(float(v))
 def count_gate(self,p,t):
  low,upper,at,loc=self.count_provider(p,t);self.refs['COUNT',p,t]=loc
  if at is None:self.mark('COUNT_CLOCK_UNKNOWN');return None
  if self.clock(at)>self.signal:self.mark('COUNT_NOT_YET_AVAILABLE');return None
  a=self.clock(at);self.max_clock=max(a,self.max_clock) if self.max_clock else a
  if low is not None and low>=24:return True
  if upper is not None and upper<24:return False
  self.mark('UNKNOWN_OBSERVATION_AGE_NOT_IPO');return None
