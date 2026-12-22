"""REAL monthly/economic preparation; imported approved kernels own factor arithmetic."""
from pathlib import Path
from datetime import date,datetime
from collections import defaultdict
from fractions import Fraction
import importlib.util,sys,json,hashlib,math,re
H=Path(__file__).resolve().parent;P=H.parent;PLAN=json.loads((H/'plan.json').read_text());VERSION=PLAN['version']
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
def pincheck():
 for r in PLAN['public_pins']:
  b=Path(r['path']).read_bytes()
  if len(b)!=r['bytes'] or hashlib.sha256(b).hexdigest()!=r['sha256']:raise ValueError('PUBLIC_PIN_DRIFT:'+r['path'])
def aware(s):
 d=datetime.fromisoformat(s) if isinstance(s,str) else s
 if d is None or d.tzinfo is None:raise ValueError('AWARE_CLOCK_REQUIRED')
 return d
def security(s):
 if type(s) is not str or not re.fullmatch('SHARADAR:[1-9][0-9]*',s):raise ValueError('NATIVE_REAL_CLASS_REQUIRED')
 return s
class Engine:
 def __init__(self):
  pincheck();self.m=load('_C45_D29',P/'D_月窗48共享上下文适配_v29/context.py');self.m.security=security;self.m.result=self.result
  self.hl=load('_C45_ECON_HL',P/'A_市场66与月窗组件_v8/local_volume_HL_project_v1/components.py');self.mom=load('_C45_MOMENTS',P/'A_市场66与月窗组件_v8/OSAP_daily_max_skew_components_v1/moments.py')
 def result(self,spec,sid,month,state,raw,reason,deps,extra=None):
  return self.emit(spec['source_id'],sid,raw,state,reason,deps,extra or {},units=spec['unit'])
 def emit(self,sid,security_id,value,state,reason,deps,detail,units='bound project units'):
  if value is not None and (type(value) not in [int,float] or not math.isfinite(value)):value=None;state='HELD';reason='NONFINITE_OUTPUT'
  return dict(source_id=sid,source_version=PLAN['mapping'][sid]['source_version'],project_version=(PLAN['monthly48'][sid].get('accepted_input_project_version') or 'OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P') if sid in PLAN['monthly48'] else PLAN['economic8'][sid]['project_version'],registration_scope_project_version=PLAN['mapping'][sid]['selected_project_version'],parameters=PLAN['monthly48'][sid]['parameters'] if sid in PLAN['monthly48'] else PLAN['economic8'][sid]['parameters'],execution_version=VERSION,origin='REAL',test_only=getattr(self,'test_only',True),security_id=security_id,native_security_id=int(security_id.split(':')[1]),period_id=PLAN['period'],raw=value,status=state,reason=reason,scalar_kind='float64',signal_available_at=PLAN['signal'],latest_input_available_at=max((str(d['assumed_available_at']) for d in deps),key=aware) if deps else None,dependency_locators=[d['locator'] for d in deps],dependency_states=[d.get('state','VALID') for d in deps],unit=units,input_basis='closeadj vendor price index; High52 split close; economic8 exact roles as separately declared',actual_published_at=None,actual_available_at=None,score=None,details=detail)
 def prepare(self,base,long,*,test_only=False):
  self.test_only=test_only;self.daily={};self.cal=sorted(set(str(r['session_date'])[:10] for r in base));self.ends={d[:7]:d for d in self.cal};self.rowlookup={};self.monthly={};self.raw_refs={}
  for r in base:
   if r['origin']!='REAL' or r['native_security_id'] not in PLAN['ids'] or r['security_id']!='SHARADAR:'+str(r['native_security_id']):raise ValueError('BASE_REAL_IDENTITY')
   if r['published_at'] is not None or r['available_at'] is not None:raise ValueError('ACTUAL_CLOCK_CLAIM')
   self.add(r)
  for k,r in enumerate(long):
   if r['native_security_id']!=PLAN['long_id'] or r['security_id']!='SHARADAR:'+str(PLAN['long_id']):raise ValueError('LONG_NATIVE_SCOPE')
   self.add(dict(r,origin='REAL',source_snapshot_id=r['snapshot_id'],native_key_state='EXACT_ACCEPTED_LONG_INPUT',closeadj_purpose_quality_ready=not bool(r['field_issue_mask']&800)),long=True)
  if not test_only and (len(base)!=17367 or len(long)!=5789 or len(self.cal)!=5789):raise ValueError('EXACT_TWO_ACCEPTED_INPUT_SCOPES')
  self.mc=object.__new__(self.m.MonthlyContext);self.mc.rows={};self.mc.origins={};self.pc=object.__new__(self.m.DailyPContext);self.pc.rows={}
  for sid,seq in self.daily.items():
   seq.sort(key=lambda r:str(r['session_date']));observed=[r for r in seq if r['source_observation_present']]
   if not observed:raise ValueError('NO_OBSERVED_CLASS_IN_ACCEPTED_SCOPE')
   first=str(observed[0]['session_date'])[:7];start=self.m.month_number(first);target=self.m.month_number(PLAN['month']);self.mc.origins[sid]=start;months=[]
   for mi in range(start,target+1):
    mo=self.m.month_string(mi);d=self.ends.get(mo);pmo=self.m.month_string(mi-1);pd=self.ends.get(pmo);now=self.rowlookup.get((sid,d));prev=self.rowlookup.get((sid,pd));deps=[self.dep(r,'closeadj') for r in [prev,now] if r is not None];state='HELD';value=None;why='MISSING_EXACT_CALENDAR_ENDPOINT'
    if mi==start:why='LEFT_CENSORED_PROJECT_FIRST_RETURN'
    elif now is not None and prev is not None and self.good(now,'closeadj') and self.good(prev,'closeadj'):state='VALID';value=now['closeadj']/prev['closeadj']-1;why=None
    row=dict(security_id=sid,month=mo,value=value,state=state,reason=why,origin='REAL',unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',locator=f'REAL_MONTH:{sid}:{mo}',assumed_available_at=max((r['assumed_available_at'] for r in deps),key=aware) if deps else PLAN['signal'],dependencies=deps)
    self.mc.rows[sid,mi]=row;months.append(row)
   self.monthly[sid]=months
   if int(sid.split(':')[1]) in PLAN['ids']:
    for r in observed:
     d=str(r['session_date'])[:10];dep=self.dep(r,'close');v=r['close'];mask=r['field_issue_mask'];proof=v is None and type(mask) is int and mask&8 and not mask&(776^8)
     state='VALID' if self.good(r,'close') else 'PROVED_SOURCE_NULL' if proof else 'HELD'
     self.pc.rows[sid,d]=dict(dep,security_id=sid,date=d,state=state,value=v if state=='VALID' else None,origin='REAL',null_proof='REAL_ARROW_NULL_AND_ONLY_MISSING_P_FLAG' if proof else None)
  return self
 def add(self,r,long=False):
  sid=security(r['security_id']);d=str(r['session_date'])[:10];k=(sid,d)
  if k in self.rowlookup:raise ValueError('DUPLICATE_CLASS_DATE')
  if d not in self.cal:raise ValueError('OUTSIDE_ACCEPTED_SHARED_CALENDAR')
  r=dict(r,_locator=('LONG' if long else 'OHLCV')+':'+sid+':'+d)
  if r['published_at'] is not None or r['available_at'] is not None:raise ValueError('UNPROVEN_ACTUAL_TIME')
  if r['assumed_available_at'] is not None and aware(r['assumed_available_at'])>aware(PLAN['signal']):r['_future']=True
  self.daily.setdefault(sid,[]).append(r);self.rowlookup[k]=r;self.raw_refs[r['_locator']]={f:r.get(f) for f in ['source_snapshot_id','snapshot_id','parquet_physical_ordinal','source_row_group','source_row_offset','accepted_small_cache_row_ordinal','native_security_id','security_id','session_date','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at']}
 def good(self,r,f):
  return bool(r and r['source_observation_present'] and r.get(f+'_purpose_quality_ready') is True and type(r['field_issue_mask']) is int and not r['field_issue_mask']&PLAN['masks'][f] and type(r.get(f)) in [int,float] and math.isfinite(r[f]) and (r[f]>=0 if f=='volume' else r[f]>0) and r['assumed_available_at'] is not None and not r.get('_future') and r.get('native_key_state') in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS','EXACT_ACCEPTED_LONG_INPUT'])
 def dep(self,r,f):
  at=r['assumed_available_at'] or r.get('calendar_assumed_available_at') or PLAN['signal']
  return dict(locator=r['_locator']+':'+f,assumed_available_at=str(at),state='VALID' if self.good(r,f) else 'HELD' if r['source_observation_present'] else 'KNOWN_ABSENT_OBSERVATION',field=f)
 def calculate(self,sid,native):
  security_id='SHARADAR:'+str(native)
  if sid not in PLAN['source_ids']:raise ValueError('NOT_THIS56')
  if native==PLAN['long_id'] and sid not in PLAN['long11']:raise ValueError('ALXN_ONLY_SIGNED_LONG11')
  if sid in PLAN['monthly48']:
   return self.pc.calculate(security_id,PLAN['month'],PLAN['signal']) if PLAN['monthly48'][sid]['group']=='HIGH52' else self.mc.calculate(sid,security_id,PLAN['month'],PLAN['signal'])
  seq=self.daily[security_id];obs=[r for r in seq if r['source_observation_present']];deps=[];detail={};value=None;state='SOURCE_NULL';reason='MISSING_REQUIRED_INPUT'
  if sid in ['OSAP:2026.10:Price','JKP153:prc']:
   r=self.rowlookup[security_id,self.cal[-1]];deps=[self.dep(r,'closeunadj')]
   if self.good(r,'closeunadj'):value=math.log(r['closeunadj']) if sid.endswith(':Price') else abs(r['closeunadj']);state='FINITE';reason='VALID_NOMINAL_ENDPOINT'
   elif r['source_observation_present']:state='HELD';reason='UNRESOLVED_NOMINAL_ENDPOINT'
  elif sid in ['OSAP:2026.10:MaxRet','OSAP:2026.10:ReturnSkew']:
   ix=[i for i,d in enumerate(self.cal) if d.startswith(PLAN['month'])];values=[];bad=False
   for i in ix:
    a=self.rowlookup[security_id,self.cal[i]];b=self.rowlookup.get((security_id,self.cal[i-1])) if i else None
    for rr in [a,b]:
     if rr is not None:deps.append(self.dep(rr,'closeadj'));bad|=rr['source_observation_present'] and not self.good(rr,'closeadj')
    values.append(a['closeadj']/b['closeadj']-1 if self.good(a,'closeadj') and self.good(b,'closeadj') else None)
   mx,sk,reason=self.mom.calculate(values,sum(self.rowlookup[security_id,self.cal[i]]['source_observation_present'] for i in ix));value=mx if sid.endswith(':MaxRet') else sk;state='HELD' if bad else 'FINITE' if value is not None else 'SOURCE_NULL';value=None if bad else value;detail=dict(valid_returns=sum(v is not None for v in values),source_observed_days=sum(self.rowlookup[security_id,self.cal[i]]['source_observation_present'] for i in ix),return_basis='strict-consecutive-cache-session closeadj ratio; no distributions added')
  elif sid.endswith(':VolumeTrend'):
   monthly=defaultdict(list)
   for r in obs:monthly[str(r['session_date'])[:7]].append(r)
   vols=[(m,math.fsum(r['volume'] for r in rr) if all(self.good(r,'volume') for r in rr) else None) for m,rr in sorted(monthly.items())]
   z=self.hl.volume_trend(vols,PLAN['month']);used=set(z.get('ols_months',[])+z.get('mean_months',[]));used=used or {m for m,v in vols[-60:]};needed=[r for m,rr in monthly.items() if m in used for r in rr];deps=[self.dep(r,'volume') for r in needed];bad=any(not self.good(r,'volume') for r in needed);value=z['raw'];state='HELD' if bad else 'FINITE' if value is not None else 'SOURCE_NULL';value=None if bad else value;reason='UNRESOLVED_OBSERVED_MONTH_VOLUME' if bad else z['status'];detail=z
  else:
   fields=['high','low','close','volume'];deps=[self.dep(r,f) for r in obs for f in fields];bad=any(not self.good(r,f) for r in obs for f in fields)
   if bad:state='HELD';reason='UNRESOLVED_REQUIRED_OBSERVED_HL';z={}
   else:
    z=self.hl.cs_hl([dict(date=str(r['session_date'])[:10],**{f:r[f] for f in fields}) for r in obs],PLAN['month']);value=z['sigma'] if sid=='JKP-EXT251:rvolhl_21d' else z['spread'];reason=z['status']
    if sid=='OSAP:2026.10:BidAskSpread' and z['spread_count']<12:value=None;reason='INSUFFICIENT_SOURCE_N1'
    state='FINITE' if value is not None else 'SOURCE_NULL'
   detail={k:v for k,v in z.items() if k!='daily'}
  return self.emit(sid,security_id,value,state,reason,deps,detail)
