"""REAL typed preparation of frozen C37 selection/math, single-buffer public sources."""
from pathlib import Path
from datetime import date,datetime,timezone
import ast,json,hashlib,importlib.util,sys,io,csv,gzip,copy,math
H=Path(__file__).resolve().parent;P=H.parent;PLAN=json.loads((H/'readset_plan.json').read_text());VERSION=PLAN['version']
def load(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def clock(v):
 d=datetime.fromisoformat(v) if isinstance(v,str) else v
 if d is None or d.tzinfo is None:raise ValueError('AWARE_CLOCK_REQUIRED')
 return d
class Runtime:
 def __init__(self):
  for r in PLAN['public_pins']:
   b=Path(r['path']).read_bytes()
   if len(b)!=r['bytes'] or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('PUBLIC_PIN_DRIFT')
  self.c=load('_C46_C37',P/'C_参考日期RF五项共享上下文_v37/component.py');self.guard=load('_C46_FAMILY',P/'C_市场日度公共输入支持核验_v1/family_guard_v2/interface.py');self.wrapper=load('_C46_MASK_WRAPPER',P/'C_公共市场日期mask用途增量_v1/mask_wrapper.py')
  self.time=self.c.module('completed_period');self.original_request=self.c.request;self.c.request=self.request;self.c.EXECUTION=VERSION;self.c.PURPOSE='stage6_real_completed_period_retrospective_numeric_validation'
  # Reuse frozen calculation body; change output boundary literals/add time diagnostics only.
  p=P/'C_参考日期RF五项共享上下文_v37/component.py';tree=ast.parse(p.read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='calculate');changes=[];original_ast=ast.dump(fn,include_attributes=False)
  class Boundary(ast.NodeTransformer):
   def visit_Dict(self,node):
    self.generic_visit(node);names=[k.value if isinstance(k,ast.Constant) else None for k in node.keys]
    if 'origin' in names and 'raw' in names and 'source_id' in names:
     node.values[names.index('origin')]=ast.Constant('REAL');changes.append('output origin literal ARTIFICIAL->REAL, not input relabel')
     for key,expr in [('economic_dependency_end',"gate.get('economic_dependency_end')"),('research_use_not_before',"gate.get('research_use_not_before')")]:node.keys.append(ast.Constant(key));node.values.append(ast.parse(expr,mode='eval').body)
    if 'scope' in names and any(isinstance(v,ast.Constant) and v.value=='ARTIFICIAL_ONLY_NO_REAL_ROLE_DELTA_EXPANSION' for v in node.values):node.values[names.index('scope')]=ast.Constant('REAL_FIXED3_RETROSPECTIVE5_ONLY');changes.append('return scope literal only')
    return node
  fn=Boundary().visit(fn);ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(p)+':C46_REAL_BOUNDARY','exec'),self.c.__dict__)
  self.ast_changes=changes
  class Normalize(ast.NodeTransformer):
   def visit_Dict(self,node):
    self.generic_visit(node);names=[k.value if isinstance(k,ast.Constant) else None for k in node.keys]
    if 'origin' in names and 'raw' in names and 'source_id' in names:
     node.values[names.index('origin')]=ast.Constant('ARTIFICIAL');pairs=[(k,v) for k,v in zip(node.keys,node.values) if not isinstance(k,ast.Constant) or k.value not in ['economic_dependency_end','research_use_not_before']];node.keys=[k for k,v in pairs];node.values=[v for k,v in pairs]
    if 'scope' in names and any(isinstance(v,ast.Constant) and v.value=='REAL_FIXED3_RETROSPECTIVE5_ONLY' for v in node.values):node.values[names.index('scope')]=ast.Constant('ARTIFICIAL_ONLY_NO_REAL_ROLE_DELTA_EXPANSION')
    return node
  self.ast_numeric_constants_unchanged=ast.dump(Normalize().visit(copy.deepcopy(fn)),include_attributes=False)==original_ast
  if not self.ast_numeric_constants_unchanged:raise ValueError('UNEXPECTED_MATHEMATICAL_AST_CHANGE')
  self.c._old_reset=self.c.Context.reset;self.c._old_mark=self.c.Context.mark;self.c._old_mask=self.c.Context.mask;self.c._old_value=self.c.Context.value;self.c._old_rf=self.c.Context.rf_daily_proxy
  self.c.Context=lambda obj:obj if isinstance(obj,RealContext) else (_ for _ in ()).throw(ValueError('EXPLICIT_REAL_PREPARED_CONTEXT_REQUIRED'))
 def request(self,sid):
  q=copy.deepcopy(self.original_request(sid));q.update(origin='REAL',purpose='stage6_real_completed_period_retrospective_numeric_validation',execution_version=VERSION);return q
 def parse(self,ffbuf,monthbuf,calbuf):
  ff=self.guard.read_public_archive(io.BytesIO(ffbuf),'daily');monthly=self.guard.read_public_archive(io.BytesIO(monthbuf),'monthly')
  if self.guard.family_of(ff)!='FF3' or self.guard.family_of(monthly)!='FF3':raise ValueError('FF3_ONLY_BOTH_DISTINCT_FREQUENCIES')
  rows=list(csv.DictReader(io.StringIO(gzip.decompress(calbuf).decode())));sessions=[]
  for r in rows:
   d=date.fromisoformat(r['session_date'])
   if date(1997,12,31)<=d<=date(2026,12,31):sessions.append((d,clock(r['close'])))
  if [d for d,c in sessions]!=sorted(set(d for d,c in sessions)):raise ValueError('BOUND_CALENDAR_ORDER')
  return ff,monthly,sessions
 def prepare(self,price,ff,monthly,sessions,*,test_only=False):
  self.test_only=test_only
  if ff['frequency']!='daily' or monthly['frequency']!='monthly':raise ValueError('NO_DAILY_RF_MONTHLY_RF_FALLBACK')
  if self.guard.family_of(ff)!='FF3' or self.guard.family_of(monthly)!='FF3':raise ValueError('FAMILY_MISMATCH')
  self.time.load_sessions=lambda path=None:(sessions,None)
  # Use exact accepted lookup API with prevalidated single-buffer FF3/calendar memo;
  # its lazy path reader is not invoked and no repeated archive/calendar hashing occurs.
  mask=object.__new__(self.wrapper.FF3DateValidity);mask.time=self.time;mask.guard=self.guard;mask.parsed=ff;mask.source=PLAN['payload'][0];mask.contract={}
  self.ctx=RealContext(self,price,monthly,mask,sessions);return self
 def calculate(self,sid,*,purpose='stage6_retrospective_numeric_only'):
  if purpose!='stage6_retrospective_numeric_only':raise ValueError('NO_LIVE_OR_STRICT_HISTORICAL_PIT_USE')
  if sid not in PLAN['source_ids']:raise ValueError('EXACT5_ONLY')
  z=self.c.calculate(self.request(sid),self.ctx)
  for r in z['rows']:
   r.update(test_only=self.test_only,availability_basis='MODELED_COMPLETED_PERIOD_RESEARCH_ONLY_NOT_PUBLICATION',signal_is_research_clock_only=True,actual_historical_publication_at=None,actual_historical_available_at=None,market_role='FF3_BOOL_DATE_MASK_ONLY_NO_MARKET_VALUE',RF_input_role='MONTHLY_RF_PERCENT_SAME_MONTH_DIV100_DIV21',input_packet_sha256=PLAN['payload'][3]['sha256'],source_snapshot_ids=self.ctx.snapshots,output_unit='DIMENSIONLESS_PRICE_RATIO' if sid.endswith('prc_highprc_252d') else 'MILLION_USD_NORMALIZED_ABSOLUTE_PRICE_RETURN_IMPACT' if sid.endswith('ami_126d') else 'DIMENSIONLESS_RETURN_VOL_RATIO' if sid.endswith('rmax5_rvol_21d') else 'DECIMAL_DAILY_PRICE_INDEX_RETURN')
   r['legacy_artificial_general_permission_flag']=r.pop('real_permission')
   r['latest_required_assumed_or_modeled_at']=r['latest_dependency_available_at']
  return z
class RealContext:
 def __init__(self,rt,price,monthly,mask,sessions):
  self.rt=rt;self.time=rt.time;ids=['SHARADAR:'+str(i) for i in PLAN['ids']];self.snapshots=sorted(set(r['source_snapshot_id'] for r in price if r['source_observation_present']));snap='|'.join(self.snapshots)
  if not price or any(r['origin']!='REAL' or r['security_id'] not in ids or r['native_security_id']!=int(r['security_id'].split(':')[1]) or r['published_at'] is not None or r['available_at'] is not None for r in price):raise ValueError('REAL_PRICE_IDENTITY_AND_ACTUAL_TIME_NULL')
  selected=[r for r in price if '2019-12-31'<=str(r['session_date'])[:10]<='2020-12-31'];dates=sorted(set(str(r['session_date'])[:10] for r in selected));first={}
  for r in selected:first.setdefault(str(r['session_date'])[:10],r)
  self.sessions=[dict(date=d,close_at=first[d]['calendar_bar_close_at'].isoformat(),input_ready_at=first[d]['calendar_assumed_available_at'].isoformat()) for d in dates];self.dates=dates;self.index={d:i for i,d in enumerate(dates)};self.rows={};self.raw_locator_index={}
  if len(selected)!=len(dates)*len(ids):raise ValueError('FULL3_CALENDAR_GRID_NOT_COMPRESSED')
  for a,b in zip(self.sessions,self.sessions[1:]):
   if clock(a['input_ready_at'])!=clock(b['close_at']):raise ValueError('CALENDAR_READY_CHAIN')
  masks=dict(price_index=800,price_split=776,volume=784);fields=dict(price_index='closeadj',price_split='close',volume='volume')
  for r in selected:
   d=str(r['session_date'])[:10];key=r['security_id'],d
   if key in self.rows:raise ValueError('DUPLICATE_GRID')
   cs={};obs=r['source_observation_present']
   for role,f in fields.items():
    v=r[f];q=r[f+'_purpose_quality_ready'];m=r['field_issue_mask'];state='SOURCE_NULL' if not obs else 'UNKNOWN' if type(q) is not bool or type(m) is not int or r['native_key_state'] not in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS'] else 'KNOWN_INVALID' if not q or m&masks[role] else 'VALID' if type(v) is float and math.isfinite(v) else 'UNKNOWN'
    loc=f'REAL_OHLCV:{r["native_security_id"]}:{d}:{f}';at=r['assumed_available_at'] or r['calendar_assumed_available_at'];cs[role]=dict(value=v if state!='SOURCE_NULL' else None,state=state,source_field=rt.c.UNITS[role][0],unit=rt.c.UNITS[role][1],snapshot_id=snap,assumed_available_at=at.isoformat(),locator=loc)
    self.raw_locator_index[loc]={k:r.get(k) for k in ['source_snapshot_id','source_file_id','native_security_id','security_id','parquet_physical_ordinal','source_row_group','source_row_offset','session_date','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','availability_model_id']}
   self.rows[key]=dict(security_id=r['security_id'],date=d,fields=cs)
  checked=mask.lookup(dates,PLAN['signal'],purpose=rt.wrapper.PURPOSE,route_id=rt.wrapper.ROUTE,source_family='FF3');gate=rt.time.evaluate_time(dates,PLAN['signal'],purpose=rt.time.PURPOSE,route_id=rt.time.ROUTE);monthready={p['original_RF_month']:p['research_use_not_before'] for p in gate['periods']};self.time_summary=gate
  self.ff={r['observation_date']:dict(date=r['observation_date'],state='KNOWN',market_nonmissing=r['market_nonmissing'],assumed_available_at=monthready[r['observation_date'][:7].replace('-','')],locator=f'REAL_FF3_BOOL:{r["source_member"]}:{r["source_line"]}') for r in checked['rows']};self.rf={}
  for mo,at in monthready.items():
   r=monthly['rows'].get(mo)
   if r is None:self.rf[mo]=dict(month=mo,state='UNKNOWN',value=None,assumed_available_at=at,locator='REAL_FF_MONTH_MISSING:'+mo)
   else:self.rf[mo]=dict(month=mo,state='VALID' if r['values']['RF'] is not None else 'SOURCE_NULL',value=float(r['raw']['RF']) if r['values']['RF'] is not None else None,assumed_available_at=at,locator=f'REAL_FF_MONTH_PERCENT:{monthly["member"]}:{r["source_line"]}')
  self.dto=dict(origin='REAL',snapshot_id=snap,ids=ids);self.scores=[dict(period_id=PLAN['period'],score_at=PLAN['signal'],output_ids=ids)]
 def reset(self,q):return self.rt.c._old_reset(self,q)
 def known(self,r,key,minclock=None):
  if r is None:self.mark('MISSING_REFERENCE_OR_INPUT:'+key);return False
  if not r['locator'].startswith('REAL_'):self.mark('UNBOUND_REAL_LOCATOR:'+key);return False
  if r['assumed_available_at'] is None:self.mark('UNKNOWN_CLOCK:'+key);return False
  a=clock(r['assumed_available_at']);self.refs[key]=r['locator']
  if a>self.signal or minclock is not None and a<minclock:self.mark('INPUT_CLOCK_REJECT:'+key);return False
  self.latest=max(a,self.latest) if self.latest else a;return True
 def mark(self,*a):return self.rt.c._old_mark(self,*a)
 def mask(self,*a):return self.rt.c._old_mask(self,*a)
 def value(self,*a):return self.rt.c._old_value(self,*a)
 def rf_daily_proxy(self,*a):return self.rt.c._old_rf(self,*a)
