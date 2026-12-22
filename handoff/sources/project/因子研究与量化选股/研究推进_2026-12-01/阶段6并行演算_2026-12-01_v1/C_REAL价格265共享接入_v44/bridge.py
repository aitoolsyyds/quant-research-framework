"""REAL typed preparation/emission; existing pure evaluators retain all mathematics."""
from pathlib import Path
from datetime import date,datetime
from dataclasses import dataclass
from types import SimpleNamespace
import json,hashlib,importlib.util,sys,math,copy
H=Path(__file__).resolve().parent;P=H.parent
PLAN=json.loads((H/'plan.json').read_text());VERSION=PLAN['version'];FIELDS=['open','high','low','close','volume','closeadj','closeunadj']
def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def validate_public():
 for r in PLAN['public_pins']:
  b=Path(r['path']).read_bytes()
  if len(b)!=r['bytes'] or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('PUBLIC_CODE_DRIFT:'+r['path'])

class Runtime:
 def __init__(self):
  validate_public()
  self.f=load('_C44_FINITE',P/'C_有限窗口135共享上下文_v39/component.py')
  self.c=load('_C44_CANDLE',P/'C_蜡烛61共享上下文_v41/component.py')
  self.r=load('_C44_RECURSIVE',P/'B_递归77共享上下文_v28/component.py');self.rb=self.r.data();self.rr=self.r.Runtime(self.rb)
  self.kinds=json.loads((P/'B_有限窗口135统一接入_v27/bindings.json').read_text())['records']
  self.f.emit=self.emit;self.c.frozen.emit=self.emit;self.c.candle_emit=self.emit;self.r.emit=self.rec_emit
  self.f.quick=self.quick
  self._Context=self.f.Context
 def emit(self,route,ctx,value,state,component=None,unit='bound source units'):
  sid=route['_sid'];component=component or sid
  kind='integer' if PLAN['records'][sid]['group']=='S02' else {'float':'float64','integer':'integer'}[self.kinds[sid]['component_kinds'][component]]
  return self.row(sid,route,ctx,value,state,component,kind,unit)
 def row(self,sid,route,ctx,value,state,component,kind,unit,**extras):
  if value is not None and (type(value) is bool or not isinstance(value,(int,float)) or not math.isfinite(value) or kind=='integer' and type(value) is not int):value=None;state='HELD_NONFINITE_OR_DECLARED_TYPE'
  # C39 uses float binary64 output for numeric float profiles. No NULL or integer coercion.
  if value is not None and kind=='float64' and type(value) is int:value=float(value)
  status='HELD' if ctx.held or state.startswith(('HELD','HOLD','UNCERTIFIED')) else 'FINITE' if value is not None else 'SOURCE_NULL'
  return dict(source_id=sid,source_version=PLAN['records'][sid]['source_version'],project_version=route['project_version'],registration_scope_project_version=PLAN['records'][sid]['project_version'],route_id=route['route_id'],parameters=copy.deepcopy(route['parameters']),variant_key=route.get('variant_key'),execution_version=VERSION,origin='REAL',security_id=ctx.p,native_security_id=int(ctx.p.split(':')[1]),period_id=ctx.q['period_id'],component_id=component,raw=value,scalar_kind=kind,status=status,reason_codes=sorted(set(ctx.held)) or ([state] if value is None else []),known_missing_diagnostics=sorted(set(ctx.nulls)),signal_available_at=ctx.q['signal_at'],latest_input_available_at=None if ctx.latest is None else ctx.latest.isoformat(),input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute',input_unit_basis={f:self.f.UNITS[f] for f,i in ctx.refs},output_unit=unit,dependency_locators=list(ctx.refs.values()),input_packet_sha256=PLAN['packet']['sha256'],source_snapshot_ids=ctx.snapshots,actual_published_at=None,actual_available_at=None,availability_basis='ACCEPTED_FIXED_SNAPSHOT_ASSUMED_NEXT_SESSION_CLOSE',score=None,test_only=ctx.test_only,**extras)
 def rec_emit(self,rec,ctx,seed,value,state,component,unit='bound source units',certificate=None):
  route=rec['accepted_route'];identity=dict(source_id=rec['source_id'],native_id=ctx.p,seed_date=ctx.cal[seed]['date'],seed_index=seed,snapshot=ctx.snapshots,parameters=route['parameters'],no_reset=True)
  return self.row(rec['source_id'],route,ctx,value,state,component,rec['declared_types'][component],unit,seed_identity=identity,prefix_bars=ctx.q['index']-seed+1,minimum_prefix_bars=rec['minimum_prefix_bars'],certificate=certificate)
 def quick(self,route,ctx):
  # Reuse the exact existing bound arithmetic with a REAL slice type; never instantiate ArtificialPacket.
  sid=route['_sid'];n=2 if sid=='FORMULAIC101:012' else 1;t=ctx.q['index'];fields=['close','volume'] if n==2 else ['open','close'] if sid=='QLIB::KMID' else ['open','high','low','close'];ii=list(range(t-n+1,t+1));ctx.leafs({f:ii for f in fields})
  if ctx.held or ctx.nulls:return [self.emit(route,ctx,None,'HELD_TYPED_DEPENDENCY' if ctx.held else 'KNOWN_MISSING_REQUIRED_FIELD')]
  m=self.f.named('quick');obj=object.__new__(m.Calculator);obj.policy=json.loads(self.f.checked(self.f.B['named']['quick_policy']).read_text());obj.helpers=SimpleNamespace(aware=self.f.CLOCK,day=date.fromisoformat)
  rows=tuple(dict(origin='REAL',security_id=ctx.p,session_date=ctx.cal[i]['date'],snapshot=ctx.x['snapshot'],bar_close_at=ctx.cal[i]['close_at'],assumed_available_at=ctx.cal[i]['ready_at'],values={f:ctx.get(f,i,False) for f in fields},valid={f:ctx.get(f,i,False) is not None for f in fields}) for i in ii)
  p=RealSlice(rows,tuple(ctx.cal[i]['date'] for i in ii),tuple(ctx.cal[i]['close_at'] for i in ii),tuple(ctx.cal[i]['ready_at'] for i in ii),(ctx.p,),ctx.x['snapshot'],'ACCEPTED_FIXED_SNAPSHOT_NEXT_SESSION_CLOSE',obj.policy['price_unit'],obj.policy['volume_unit'])
  z=obj._calculate_bound(obj.request(sid),p,n)[-1]
  if z['origin']!='REAL':raise ValueError('REAL_ORIGIN_MUST_SURVIVE_PURE_CALL')
  return [self.emit(route,ctx,z['raw'],z['reason'] or 'VALID')]
 def context(self,records,*,test_only=False):return RealContext(self,records,test_only=test_only)
 def execute(self,sid,ctx):
  if sid not in PLAN['source_ids']:raise ValueError('NOT_THIS265')
  out=[];group=PLAN['records'][sid]['group']
  for q in ctx.x['schedules']:
   for p in q['output_ids']:
    ctx.reset(p,q)
    if group=='S03':
     rec=self.rb['records'][sid];route=rec['accepted_route'];seed=route.get('registered_seed_start')
     if sid=='TALIB::RSI':seed='2018-01-02'
     if sid=='TALIB::STC':seed='1997-12-31'
     if not seed:raise ValueError('UNRESOLVED_SEED:'+sid)
     si=next(i for i,d in enumerate(ctx.cal) if d['date']==seed)
     if rec['effective_project_version']!=PLAN['records'][sid]['project_version']:raise ValueError('REGISTERED_COMPONENT_PROFILE_MISMATCH:'+sid)
     if route['project_version']!=rec['source_fixed_project_reference']:raise ValueError('UNDERLYING_MATH_PROFILE_MISMATCH:'+sid)
     out.extend(self.r.evaluate(rec,ctx,si,self.rr))
    else:
     core=self.f if group=='S01' else self.c.frozen;route=core.ROUTES[sid]
     if route['route_id']!=PLAN['records'][sid]['selected_route_id'] or route['parameters']!=PLAN['records'][sid]['parameters']:raise ValueError('EXACT_A44_ROUTE_MISMATCH:'+sid)
     out.extend(core.evaluate(route,ctx))
  return out

@dataclass(frozen=True)
class RealSlice:
 rows:tuple;calendar:tuple;closes:tuple;availability:tuple;security_ids:tuple;snapshot:str;model_id:str;price_unit:str;volume_unit:str;origin:str='REAL';pool_manifest:object=None

class RealContext:
 # Reuse proven field/clock/leaf/null semantics; constructor and legacy projection explicitly REAL.
 def __init__(self,rt,records,test_only=False):
  self.rt=rt;self.test_only=test_only;self.ids=['SHARADAR:'+str(i) for i in PLAN['ids']];self.cal=[];self.rows={};self.snapshots=sorted(set(r['source_snapshot_id'] for r in records if r['source_observation_present']))
  if not records or any(r['origin']!='REAL' for r in records):raise ValueError('REAL_TYPED_ORIGIN')
  days=sorted(set(r['session_date'].date().isoformat() for r in records));idx={d:i for i,d in enumerate(days)}
  if len(records)!=len(days)*3:raise ValueError('FULL_NATIVE3_GRID_NO_COMPRESSION')
  for d in days:
   r=next(r for r in records if r['session_date'].date().isoformat()==d);self.cal.append(dict(date=d,close_at=r['calendar_bar_close_at'].isoformat(),ready_at=r['calendar_assumed_available_at'].isoformat()))
  for a,b in zip(self.cal,self.cal[1:]):
   if rt.f.CLOCK(a['ready_at'])!=rt.f.CLOCK(b['close_at']):raise ValueError('CALENDAR_CHAIN')
  for ordinal,r in enumerate(records):
   p=r['security_id'];i=idx[r['session_date'].date().isoformat()];obs=r['source_observation_present']
   if p not in self.ids or type(obs) is not bool or r['native_security_id']!=int(p.split(':')[1]) or (p,i) in self.rows:raise ValueError('EXACT_NATIVE_KEYS')
   if r['published_at'] is not None or r['available_at'] is not None:raise ValueError('UNPROVED_ACTUAL_PUBLICATION')
   fields={}
   for f in FIELDS:
    v=r[f];q=r[f+'_purpose_quality_ready'];mask=r['field_issue_mask'];at=r['assumed_available_at'];state='SOURCE_NULL' if not obs else 'UNKNOWN' if r['native_key_state'] not in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS'] or type(q) is not bool or type(mask) is not int else 'KNOWN_INVALID' if not q or mask&PLAN['mask'][f] else 'SOURCE_NULL' if v is None else 'VALID' if type(v) is float and math.isfinite(v) else 'UNKNOWN'
    fields[f]=dict(value=v if state!='SOURCE_NULL' else None,state=state,source_field='stocks.'+f,unit=rt.f.UNITS[f],available_at=(at.isoformat() if at is not None else self.cal[i]['ready_at'] if not obs else None),locator=[ordinal,f])
   self.rows[p,i]=dict(security_id=p,index=i,observed=obs,fields=fields)
  self.x=dict(origin='REAL',snapshot=PLAN['packet']['sha256'],calendar_id='ACCEPTED_XNAS_FIXED_GRID',ids=self.ids,calendar=self.cal,schedules=[dict(period_id=PLAN['period'],index=len(days)-1,signal_at=PLAN['score'],output_ids=self.ids)],rows=None)
  if not test_only and (len(days)!=5789 or days[0]!='1997-12-31' or days[-1]!='2020-12-31'):raise ValueError('EXACT_ACCEPTED_CALENDAR_SCOPE')
 def reset(self,*a):return self.rt._Context.reset(self,*a)
 def get(self,*a):return self.rt._Context.get(self,*a)
 def leafs(self,*a):return self.rt._Context.leafs(self,*a)
 def legacy(self,n):
  rr=self.rt._Context.legacy(self,n)
  for r in rr:r.update(origin='REAL',source_snapshot_ids=self.snapshots)
  return rr
