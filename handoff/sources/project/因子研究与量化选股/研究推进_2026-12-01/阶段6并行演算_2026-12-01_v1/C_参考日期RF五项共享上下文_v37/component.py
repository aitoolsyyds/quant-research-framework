"""Five exact JKP artificial supplied-context adapters. No REAL source readers."""
from pathlib import Path
from datetime import date,datetime,timezone
import calendar,hashlib,importlib.util,json,ast,re,sys,math
from collections import Counter
HERE=Path(__file__).resolve().parent
BINDINGS=json.loads((HERE/'dependency_bindings.json').read_text())
SPECS={r['source_id']:r for r in json.loads((HERE/'five_specs.json').read_text())}
EXECUTION='S09_SUPPLIED_ARTIFICIAL_REFERENCE_RF_CONTEXT_1'
PURPOSE='stage6_artificial_completed_period_numeric_validation'
MASK_ROUTE='PROJECT_FF3_DATE_VALIDITY_FIXED202609_RETROSPECTIVE_NUMERIC_V1'
RF_ROUTE='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609'
UNITS={'price_index':('stocks.closeadj','VENDOR_SPLIT_DISTRIBUTION_ADJUSTED_USD_INDEX'),'price_split':('stocks.close','USD_PER_SNAPSHOT_SPLIT_SHARE'),'volume':('stocks.volume','SNAPSHOT_SPLIT_SHARES')}

def verified(name):
 r=BINDINGS[name];p=Path(r['path']);b=p.read_bytes()
 if len(b)!=r['bytes']or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('PIN_DRIFT:'+name)
 return p,b

def module(name):
 p,_=verified(name);s=importlib.util.spec_from_file_location('s09_'+name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
MATH=module('daily_math');CLOCK=module('clock_validator').clock

def month(s):
 if type(s)is not str or not re.fullmatch(r'[0-9]{6}',s):raise ValueError('ASCII_CANONICAL_MONTH')
 d=date(int(s[:4]),int(s[4:]),1);return d.year*12+d.month-1

def day(s):
 if type(s)is not str or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',s):raise ValueError('ASCII_CANONICAL_DAY')
 return date.fromisoformat(s)

def ids(xs):
 if type(xs)is not list or not xs or len(xs)!=len(set(xs))or any(type(p)is not str or not re.fullmatch(r'ARTIFICIAL:[A-Za-z0-9_]+',p)for p in xs):raise ValueError('EXACT_UNIQUE_ARTIFICIAL_IDS')

def request(sid):
 s=SPECS[sid]
 return {'source_id':sid,'source_version':s['source_version'],**{k:s['binding'][k]for k in['project_version','input_basis','parameters','variant_key']},'execution_version':EXECUTION,'origin':'ARTIFICIAL','purpose':PURPOSE,'input_frequency':'daily','scoring_frequency':'completed_calendar_month','mask_route':MASK_ROUTE,'mask_family':'FF3','RF_route':RF_ROUTE,'P_adj_field':'stocks.close','apply_adjfct':False}

class Context:
 def __init__(self,dto):
  if set(dto)!={'origin','calendar_id','snapshot_id','ids','sessions','rows','ff3','rf','schedules'}or dto['origin']!='ARTIFICIAL':raise ValueError('EXACT_ARTIFICIAL_CONTEXT_NO_LABELS')
  if not dto['calendar_id'].startswith('ARTIFICIAL_')or not dto['snapshot_id'].startswith('ARTIFICIAL_'):raise ValueError('ARTIFICIAL_CALENDAR_SNAPSHOT')
  ids(dto['ids']);self.dto=dto;self.sessions=dto['sessions'];self.dates=[]
  if len(self.sessions)*len(dto['ids'])>4096:raise ValueError('ARTIFICIAL_GRID_CAP4096')
  for c in self.sessions:
   if set(c)!={'date','close_at','input_ready_at'}:raise ValueError('SESSION_SCHEMA')
   self.dates.append(c['date']);day(c['date'])
   if CLOCK(c['close_at'])>=CLOCK(c['input_ready_at']):raise ValueError('STRICT_NEXT_READY')
  if self.dates!=sorted(set(self.dates)):raise ValueError('UNIQUE_ORDERED_COMPLETE_LOGICAL_SESSIONS')
  for a,b in zip(self.sessions,self.sessions[1:]):
   if CLOCK(a['input_ready_at'])!=CLOCK(b['close_at']):raise ValueError('NEXT_LOGICAL_SESSION_READY_BINDING')
  self.index={d:i for i,d in enumerate(self.dates)};self.rows={}
  for r in dto['rows']:
   if set(r)!={'security_id','date','fields'}or r['security_id']not in dto['ids']or r['date']not in self.index:raise ValueError('GRID_NAMESPACE_ROLE_SCHEMA')
   k=r['security_id'],r['date']
   if k in self.rows:raise ValueError('DUPLICATE_SECURITY_DATE')
   if not set(r['fields'])<=set(UNITS):raise ValueError('SOURCE_FIELD_ROLE_WHITELIST')
   for c in r['fields'].values():
    if set(c)!={'value','state','source_field','unit','snapshot_id','assumed_available_at','locator'}or c['state']not in{'VALID','SOURCE_NULL','KNOWN_INVALID','UNKNOWN'}:raise ValueError('CELL_SCHEMA_STATE')
    if c['state']=='VALID'and(type(c['value'])is not float or not math.isfinite(c['value'])):raise ValueError('FINITE_FLOAT64_REQUIRED')
    if c['state']=='SOURCE_NULL'and c['value']is not None:raise ValueError('EXPLICIT_SOURCE_NULL')
    if not c['locator'].startswith('ARTIFICIAL:'):raise ValueError('ARTIFICIAL_LOCATOR')
    if c['assumed_available_at']is not None:CLOCK(c['assumed_available_at'])
   self.rows[k]=r
  f=dto['ff3']
  if set(f)!={'family','route_id','value_kind','rows'}or f['family']!='FF3'or f['route_id']!=MASK_ROUTE or f['value_kind']!='BOOL_DATE_VALIDITY_ONLY':raise ValueError('FF3_BOOLEAN_DATE_ROLE_NOT_MARKET_RETURNS')
  self.ff={}
  for r in f['rows']:
   if set(r)!={'date','state','market_nonmissing','assumed_available_at','locator'}or r['state']not in{'KNOWN','UNKNOWN'}or type(r['market_nonmissing'])is not bool:raise ValueError('BOOLEAN_DATE_RECORD_ONLY')
   day(r['date'])
   if r['date']in self.ff:raise ValueError('DUPLICATE_REFERENCE_DATE')
   self.ff[r['date']]=r
  rf=dto['rf']
  if set(rf)!={'route_id','frequency','unit','rows'}or rf['route_id']!=RF_ROUTE or rf['frequency']!='monthly'or rf['unit']!='PERCENT_PER_MONTH':raise ValueError('MONTHLY_PERCENT_DIV100_DIV21_ONLY_NO_RF_FALLBACK')
  self.rf={}
  for r in rf['rows']:
   if set(r)!={'month','state','value','assumed_available_at','locator'}or r['state']not in{'VALID','SOURCE_NULL','UNKNOWN'}:raise ValueError('RF_RECORD_SCHEMA')
   month(r['month'])
   if r['month']in self.rf:raise ValueError('DUPLICATE_RF_MONTH')
   if r['state']=='VALID'and(type(r['value'])is not float or not math.isfinite(r['value'])):raise ValueError('RF_FINITE_PERCENT_FLOAT64')
   if r['state']=='SOURCE_NULL'and r['value']is not None:raise ValueError('RF_SOURCE_NULL_NOT_ZERO')
   self.rf[r['month']]=r
  self.scores=[]
  for q in dto['schedules']:
   if set(q)!={'period_id','score_at','output_ids'}:raise ValueError('SCHEDULE_SCHEMA')
   month(q['period_id']);CLOCK(q['score_at']);ids(q['output_ids'])
   if not set(q['output_ids'])<=set(dto['ids'])or any(q['period_id']==x['period_id']for x in self.scores):raise ValueError('SCORE_ID_PERIOD_KEYS')
   self.scores.append(q)
  # Actual accepted function API, but with an explicitly injected artificial session
  # dependency. No load_sessions file/CSV call and no historical exchange claim.
  self.time=module('completed_period')
  supplied=[(day(c['date']),CLOCK(c['close_at']))for c in self.sessions]
  self.time.load_sessions=lambda path=None:(supplied,None)
 def reset(self,q):self.q=q;self.signal=CLOCK(q['score_at']);self.held=[];self.excluded=[];self.refs={};self.latest=None
 def mark(self,why):self.held.append(why)
 def known(self,r,key,minclock=None):
  if r is None:self.mark('MISSING_REFERENCE_OR_INPUT:'+key);return False
  if not str(r['locator']).startswith('ARTIFICIAL:'):self.mark('UNBOUND_LOCATOR:'+key);return False
  a=r['assumed_available_at']
  if a is None:self.mark('UNKNOWN_CLOCK:'+key);return False
  a=CLOCK(a);self.refs[key]=r['locator']
  if a>self.signal or minclock is not None and a<minclock:self.mark('INPUT_CLOCK_REJECT:'+key);return False
  self.latest=max(a,self.latest)if self.latest is not None else a
  return True
 def mask(self,d):
  r=self.ff.get(d)
  if not self.known(r,'FF3:'+d,self.month_ready.get(d[:7].replace('-',''))):return None
  if r['state']!='KNOWN':self.mark('UNKNOWN_MASK:'+d);return None
  return r['market_nonmissing']
 def value(self,p,d,f):
  r=self.rows.get((p,d));c=None if r is None else r['fields'].get(f)
  if not self.known(c,p+':'+d+':'+f,CLOCK(self.sessions[self.index[d]]['input_ready_at'])):return None
  if(c['source_field'],c['unit'])!=UNITS[f]or c['snapshot_id']!=self.dto['snapshot_id']:self.mark('FIELD_UNIT_BASIS_REJECT:'+f+':'+d);return None
  if c['state']=='UNKNOWN':self.mark('UNKNOWN_QUALITY:'+f+':'+d);return None
  if c['state']!='VALID':return None
  x=c['value']
  if x<0 or f!='volume'and x==0:return None
  return x
 def rf_daily_proxy(self,d):
  r=self.rf.get(d[:7].replace('-',''))
  if not self.known(r,'RF:'+d[:7],self.month_ready.get(d[:7].replace('-',''))):return None
  if r['state']=='UNKNOWN':self.mark('UNKNOWN_RF_MONTH:'+d[:7]);return None
  if r['state']=='SOURCE_NULL':return None
  # Exact declared role conversion, never French daily RF or monthly decimal fallback.
  return r['value']/100/21

def price_to_high(base):
 # Reuse the very same frozen public source expression used by A13; do not call
 # SignedGate.read/authorize or inherit its three-native REAL field-role approval.
 p,b=verified('public_aux');tree=ast.parse(b);names={'_guard_constant','prc_to_high'}
 runtime=HERE.parent.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
 sys.path.insert(0,str(runtime))
 try:import polars as pl
 finally:sys.path.remove(str(runtime))
 env={'pl':pl,'col':pl.col,'CONSTANT_MAX_ZERO_FRAC':.9}
 for n in tree.body:
  if isinstance(n,ast.FunctionDef)and n.name in names:exec(compile(ast.Module([n],type_ignores=[]),str(p),'exec'),env)
 usable=[r for r in base if r['price']is not None]
 if len(base)<120 or len(usable)<120:return None
 frame=pl.DataFrame({'id_int':[1]*len(usable),'group_number':[0]*len(usable),'date':[r['original_date']for r in usable],'prc_adj':[r['price']for r in usable]}).lazy()
 out=env['prc_to_high'](frame,'_252d',120).collect().to_dicts()
 return out[0]['prc_highprc_252d']if out else None

def calculate(req,dto):
 sid=req.get('source_id')if type(req)is dict else None
 if sid not in SPECS or json.dumps(req,sort_keys=True,allow_nan=False)!=json.dumps(request(sid),sort_keys=True,allow_nan=False):raise ValueError('EXACT_FIVE_SOURCE_VERSION_ROLE_REQUEST_REQUIRED')
 ctx=Context(dto);short=sid.split(':')[-1];out=[]
 width=1 if short in{'rmax1_21d','rmax5_21d'}else 6 if short=='ami_126d'else 12
 for q in ctx.scores:
  end=month(q['period_id']);start=end-width+1
  positions=[i for i,d in enumerate(ctx.dates)if start<=day(d).year*12+day(d).month-1<=end]
  dependencies=sorted({ctx.dates[i]for i in positions}|{ctx.dates[i-1]for i in positions if i>0})
  # The source statistic works in calendar-month groups. Re-label only its private
  # group key to canonical2020-12, preserving all original dates in diagnostics.
  for pid in q['output_ids']:
   ctx.reset(q);gate=ctx.time.evaluate_time(dependencies,q['score_at'],purpose=ctx.time.PURPOSE,route_id=ctx.time.ROUTE)if dependencies else{'status':'EMPTY_INPUT'}
   ctx.month_ready={p['original_RF_month']:CLOCK(p['research_use_not_before'])for p in gate.get('periods',[])}
   if gate['status']!='ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY':ctx.mark('COMPLETED_PERIOD_GATE:'+gate['status'])
   if not positions or positions[0]==0:ctx.mark('MISSING_CALENDAR_PREFIX')
   presentmonths={day(ctx.dates[i]).year*12+day(ctx.dates[i]).month-1 for i in positions}
   if presentmonths!=set(range(start,end+1)):ctx.mark('MISSING_REQUIRED_CALENDAR_MONTH')
   selected=[]
   for i in positions:
    if i==0:continue
    d,prev=ctx.dates[i],ctx.dates[i-1]
    mprev=ctx.mask(prev);mask=ctx.mask(d)
    if mask is None or mprev is None:continue
    if not mask:ctx.excluded.append({'date':d,'reason':'FF3_DATE_MASK_FALSE_NOT_ZERO_RETURN'});continue
    a=ctx.value(pid,d,'price_index');b=ctx.value(pid,prev,'price_index');rf=ctx.rf_daily_proxy(d)
    if a is None or b is None or rf is None:ctx.excluded.append({'date':d,'reason':'KNOWN_MISSING_OR_HELD_RETURN_RF'});continue
    if(day(d)-day(prev)).days>14:ctx.excluded.append({'date':d,'reason':'CALENDAR_GAP_GT14_NO_COMPRESSED_RETURN'});continue
    ret=a/b-1;excess=ret-rf;prc=vol=None
    if short in{'prc_highprc_252d','ami_126d'}:prc=ctx.value(pid,d,'price_split')
    if short=='ami_126d':vol=ctx.value(pid,d,'volume')
    offset=day(d).year*12+day(d).month-1-end;canonical=2020*12+11+offset;cy,cm=divmod(canonical,12)
    selected.append({'date':f'{cy:04d}-{cm+1:02d}-01','original_date':d,'ret':ret,'ret_exc':excess,'dolvol':None if prc is None or vol is None else prc*vol,'price':prc})
   zeros=Counter(r['original_date'][:7]for r in selected if r['ret']==0)
   base=[r for r in selected if zeros[r['original_date'][:7]]<10]
   for r in selected:
    if zeros[r['original_date'][:7]]>=10:ctx.excluded.append({'date':r['original_date'],'reason':'PROJECT_MONTHLY_ZERO_OBS_GE10'})
   raw=None;counts={}
   if not ctx.held:
    if short=='prc_highprc_252d':raw=price_to_high(base);counts={'ret_exc':len(base),'valid_price':sum(r['price']is not None for r in base)}
    else:
     values=MATH.calculate(base);raw=values[short];counts=values['counts']
   # RF/FF3 modeled period availability participates even if stock data is early.
   if gate.get('research_use_not_before'):
    g=CLOCK(gate['research_use_not_before']);ctx.latest=max(ctx.latest,g)if ctx.latest is not None else g
   out.append({'origin':'ARTIFICIAL','source_id':sid,'source_version':req['source_version'],'project_version':req['project_version'],'execution_version':EXECUTION,'security_id':pid,'period_id':q['period_id'],'signal_available_at':q['score_at'],'latest_dependency_available_at':None if ctx.latest is None else ctx.latest.isoformat(),'raw':raw,'status':'HELD'if ctx.held else'NULL'if raw is None else'VALID','held_reasons':sorted(set(ctx.held)),'known_null_reason':'SOURCE_MINOBS_CONSTANT_OR_KNOWN_MISSING'if raw is None and not ctx.held else None,'input_frequency':'daily','statistic_window_calendar_months':width,'counts':counts,'selected_rows':len(base),'zero_count_by_month':dict(zeros),'excluded':ctx.excluded,'dependency_locators':ctx.refs,'FF3_is_boolean_only':True,'RF_role':RF_ROUTE,'actual_published_available_at':None,'strict_PIT_proven':False,'score':None,'real_permission':False})
 return {'rows':out,'scope':'ARTIFICIAL_ONLY_NO_REAL_ROLE_DELTA_EXPANSION'}
