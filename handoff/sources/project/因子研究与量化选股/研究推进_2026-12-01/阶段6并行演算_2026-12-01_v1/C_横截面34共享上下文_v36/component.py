"""S05 thin artificial supplied-context adapters. Source math is imported, not copied."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,json,hashlib,sys
from context import Context,clock
HERE=Path(__file__).resolve().parent
SPECS={x['source_id']:x for x in json.loads((HERE/'exact34_specs.json').read_text())}
EXECUTION_VERSION='S05_SUPPLIED_ARTIFICIAL_CONTEXT_1'
def load_pin(pin):
 p=Path(pin['path']);b=p.read_bytes()
 if len(b)!=pin['bytes']or hashlib.sha256(b).hexdigest()!=pin['sha256']:raise ValueError('PURE_KERNEL_BINDING_DRIFT')
 name='s05_'+pin['sha256'];s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
# Every imported family, including transitive C7/018, is a member of this exact source set.
PINS={r['binding']['kernel_reuse_refs']['operator']['path']:r['binding']['kernel_reuse_refs']['operator']for r in SPECS.values()}
MODS={p:load_pin(pin)for p,pin in PINS.items()}
def module(suffix):return next(m for p,m in MODS.items()if suffix in p)
BASE=module('C_横截面时序组合计算_v2/');NINE=module('C_Formulaic九项横截面组合_v4/');EIGHT=module('C_Formulaic历史价格变化率八项_v6/');FIVE=module('C_Formulaic五项时序计算_v3/');ROOTS=module('C_Formulaic018_037计算_v5/');FIX37=module('C_037独立分量修订_v6/');CORE33=module('C_033完整横截面真实计算_v1/');QCUT=module('A_完整总体与市场余项_v9/')
def request(source_id):
 r=SPECS[source_id];return {'source_id':source_id,'source_version':r['source_version'],**{k:r['binding'][k]for k in ['project_version','input_basis','parameters','variant_key']},'execution_version':EXECUTION_VERSION}
def validate_request(req):
 if type(req)is not dict or req.get('source_id')not in SPECS or req!=request(req['source_id']):raise ValueError('EXACT_SOURCE_VERSION_VARIANT_PARAMETERS_REQUIRED_NO_FALLBACK')
 return req['source_id']
class Access:
 def __init__(self,ctx):
  self.ctx=ctx;self.pools=[p['members']for p in ctx.dto['pools']];self.ranks={};self.node_stats=[];self.traces={};self.sums={};self.prices={};self.index={p:i for i,p in enumerate(ctx.ids)}
 def get(self,p,t,field):return self.ctx.leaf(p,t,field)
 def ranked(self,label,t,fn,ranker=None):
  ctx=self.ctx;key=label,t
  if t<0 or t>=len(ctx.cal):ctx.known_nulls.add('STRUCTURAL_PREHISTORY');return {p:None for p in ctx.ids}
  if key not in self.ranks:
   before=len(ctx.unknown);oldrefs=ctx.refs;ctx.refs={};oldlimit=ctx.ref_limit
   ctx.ref_limit=min(ctx.signal,clock(ctx.cal[t]['input_ready_at'])) if oldlimit is None else min(oldlimit,clock(ctx.cal[t]['input_ready_at']))
   try:
    pool=ctx.pool(t);values={p:fn(p)for p in pool};held=ctx.unknown[before:]
    vals={p:None for p in pool}if held else (ranker(values)if ranker else BASE.rank(values,pool))
    self.ranks[key]=vals;self.traces[key]=(list(held),ctx.refs.copy(),ctx.max_clock)
    self.node_stats.append({'node':label,'index':t,'expected_denominator':len(ctx.dto['pools'][t]['expected_members']),'full_denominator':len(pool),'valid_denominator':0 if held else sum(v is not None for v in values.values()),'status':'HELD'if held else'COMPUTED','held_reasons':sorted(set(held))})
   finally:
    oldrefs.update(ctx.refs);ctx.refs=oldrefs;ctx.ref_limit=oldlimit
  else:
   held,refs,mx=self.traces[key];ctx.unknown.extend(held);ctx.refs.update(refs)
   if mx is not None and(ctx.max_clock is None or mx>ctx.max_clock):ctx.max_clock=mx
  return self.ranks[key]
 def node_rank(self,label,t,fn):return self.ranked(label,t,fn)
 def r(self,label,t,fn):return self.ranked(label,t,fn)
class Seven(Access,BASE.Production):pass
class Nine(Access,NINE.Production):
 def scale_rank(self,label,t,fn):
  # Re-evaluate source L1 wrapper: its cached result otherwise loses held provenance.
  self.ranks.pop((label+'_L1',t),None)
  return NINE.Production.scale_rank(self,label,t,fn)
class Five(Access,FIVE.Production):pass
class Eight(Access,EIGHT.Production):
 def __init__(self,ctx):
  super().__init__(ctx)
  class ShapeOnly:shape=(len(ctx.ids),len(ctx.cal))
  self.mats={'close':ShapeOnly()}
 def get(self,p,t,field):
  if field=='returns':return EIGHT.Production.get(self,p,t,field)
  return super().get(p,t,field)
 def outer029(self,p,t):
  # Source monotone log/L1 identity remains intact, with the same outer rank guard.
  def produce(q):return self.min029(q,t)
  values=self.ranked('029_log_L1_rank_identity_safe',t,produce,lambda vals:BASE.rank(vals,list(vals))if any(v is not None and v!=1 for v in vals.values())else{p:None for p in vals})
  return values.get(p)
 def summ(self,p,t,n,field):
  # No leaf-sum cache: replaying it without its input-clock/unknown trace is unsafe.
  xs=self.win(p,t,n,field);return sum(xs)if all(v is not None for v in xs)else None
class Special(Access):
 def component018(self,p,t):
  o=[self.get(p,k,'open')for k in range(t-9,t+1)];c=[self.get(p,k,'close')for k in range(t-9,t+1)]
  return None if any(v is None for v in o+c)else ROOTS.component018(o,c)
 def hist037(self,p,t):
  o=[self.get(p,k,'open')for k in range(t-200,t)];c=[self.get(p,k,'close')for k in range(t-200,t+1)]
  return None if any(v is None for v in o+c)else FIX37.history_component(o,c)
 def current037(self,p,t):
  o=self.get(p,t,'open');c=self.get(p,t,'close');return None if o is None or c is None else FIX37.current_component(o,c)
 def value(self,sid,p,t):
  if sid=='018':return self.ranked('018_exact_root_rank',t,lambda q:self.component018(q,t),lambda vs:ROOTS.rank018(vs)[0]).get(p)
  if sid=='037':
   a=self.r('037_first_history_only',t,lambda q:self.hist037(q,t)).get(p);b=self.r('037_second_current_only',t,lambda q:self.current037(q,t)).get(p)
   return None if a is None or b is None else a+b
  if sid=='033':
   def ratio(q):
    o=self.get(q,t,'open');c=self.get(q,t,'close');return None if o is None or c is None else (o,c)
   def source_rank(vs):
    # Private bijection meets the old arithmetic core's key grammar. It conveys NO
    # native security/REAL identity: keys are immediately mapped back to ARTIFICIAL.
    keys={q:'SHARADAR:'+str(i+1)for i,q in enumerate(sorted(vs))}
    rows=[{'security_id':keys[q],'open':None if v is None else float(v[0]),'close':None if v is None else float(v[1]),'input_ready':v is not None,'invalid_reason':'KNOWN_UNDEFINED'if v is None else None}for q,v in vs.items()]
    out=CORE33.calculate(rows,list(keys.values()));reverse={v:k for k,v in keys.items()}
    return {reverse[r['security_id']]:None if r['rank_fraction']is None else F(r['rank_fraction'])for r in out}
   return self.ranked('033_exact_ratio_rank',t,ratio,source_rank).get(p)
  raise ValueError('SPECIAL_EXACT_ID')
def daily(ctx,sid,t):
 short=sid.split(':')[-1]
 cls=Seven if short in BASE.IDS else Nine if short in NINE.IDS else Eight if short in EIGHT.IDS else Five if short in FIVE.IDS else Special
 return cls(ctx),short
class Monthly(Access):
 def momentum(self,p,t,start,end):
  xs=[self.get(p,k,'price_index')for k in range(t-start,t-end+1)]
  # Full strict index chain, not a missing-observation author-ret zero substitution.
  return None if any(x is None for x in xs)else xs[-1]/xs[0]-1
 def meanvol(self,p,t):
  xs=[self.get(p,k,'monthly_volume')for k in range(t-5,t+1)];vs=[x for x in xs if x is not None]
  return sum(vs)/len(vs)if len(vs)>=5 else None
 def quantile(self,label,t,fn,q):
  def cut(vs):
   if not any(v is not None for v in vs.values()):return {p:None for p in vs}
   codes,_=QCUT.source([None if x is None else float(x)for x in vs.values()],q)
   return dict(zip(vs,codes))
  return self.ranked(label,t,fn,cut)
 def value(self,sid,p,t):
  if sid.endswith('MomRev'):
   a=self.quantile('MomRev_Q5_short',t,lambda p:self.momentum(p,t,6,1),5).get(p);b=self.quantile('MomRev_Q5_long',t,lambda p:self.momentum(p,t,37,13),5).get(p)
   return 1 if(a,b)==(5,1)else 0 if(a,b)==(1,5)else None
  a=self.quantile('MomVol_Q10_short',t,lambda p:self.momentum(p,t,6,1),10).get(p);b=self.quantile('MomVol_Q3_meanvol6_min5',t,lambda p:self.meanvol(p,t),3).get(p)
  age=self.ctx.count_gate(p,t)
  return a if age is True and b==3 else None

def calculate(req,context,period_ids=None):
 sid=validate_request(req);ctx=Context(context)
 if (ctx.freq=='daily')!=sid.startswith('FORMULAIC101:'):raise ValueError('INPUT_FREQUENCY_NOT_SCORE_SAMPLING')
 periods=list(ctx.schedules)if period_ids is None else period_ids
 if len(periods)!=len(set(periods))or any(p not in ctx.schedules for p in periods):raise ValueError('EXACT_SCORE_PERIOD_LIST')
 rows=[];diagnostics=[]
 for period in periods:
  ctx.reset(period);t=ctx.schedule['asof_index'];op,short=daily(ctx,sid,t)if ctx.freq=='daily'else(Monthly(ctx),sid)
  for p in ctx.schedule['output_ids']:
   ctx.unknown=[];ctx.refs={};ctx.max_clock=None;ctx.known_nulls=set()
   try:raw=op.value(short,p,t)
   except ValueError as e:
    if str(e)!='UNPROVEN_DISTINCT_ROOT_ORDER':raise
    ctx.mark(str(e));raw=None
   held=sorted(set(ctx.unknown));raw=None if held else raw
   rows.append({'origin':'ARTIFICIAL','source_id':sid,'source_version':req['source_version'],'project_version':req['project_version'],'execution_version':EXECUTION_VERSION,'security_id':p,'period_id':period,'input_frequency':ctx.freq,'signal_available_at':ctx.schedule['signal_available_at'],'latest_input_available_at':None if ctx.max_clock is None else ctx.max_clock.isoformat(),'raw':None if raw is None else float(raw),'exact_fraction':str(raw)if isinstance(raw,F)else None,'status':'HELD'if held else'NULL'if raw is None else'VALID','reasons':held if held else sorted(ctx.known_nulls)if raw is None else[],'known_undefined_reason':'SOURCE_OR_MATH_UNDEFINED_OR_NOT_IN_RANK_POOL'if raw is None and not held else None,'reference_count':len(ctx.refs),'score':None,'adoption_or_order':False})
  diagnostics.append({'period_id':period,'output_ids':ctx.schedule['output_ids'],'nodes':op.node_stats})
 return {'rows':rows,'diagnostics':diagnostics,'scope':'ARTIFICIAL_ONLY_NOT_REAL_OR_GENERAL_AST_ENGINE'}
