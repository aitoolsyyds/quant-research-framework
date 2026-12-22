"""135 exact ARTIFICIAL case bindings. Shared pure kernels; no provider or B API writes."""
from pathlib import Path
from datetime import datetime,date
from types import SimpleNamespace
import json,hashlib,importlib.util,sys,re,ast,math,copy
from collections import defaultdict
H=Path(__file__).resolve().parent;P=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
SPEC=json.loads((H/'routes135.json').read_text());ROUTES={r['_sid']:r for r in SPEC['routes']};B=json.loads((H/'runtime_bindings.json').read_text());PINS={p['path']:p for p in B['closure']};CACHE={}
VERSION='S01_SUPPLIED_ARTIFICIAL_135_EXACT_CASES_v1'
UNITS={f:'USD_PER_SNAPSHOT_SPLIT_SHARE'for f in['open','high','low','close']};UNITS.update(volume='SNAPSHOT_SPLIT_SHARES',closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',closeunadj='USD_PER_EVENT_DATE_SHARE')
def checked(pin):
 p=Path(pin['path']);raw=p.read_bytes()
 if len(raw)!=pin['bytes']or hashlib.sha256(raw).hexdigest()!=pin['sha256']:raise ValueError('PUBLIC_RUNTIME_BINDING_DRIFT')
 return p

for _pin in B['closure']:checked(_pin)

def module(name,path):
 p=Path(path).resolve()
 if str(p)not in PINS:raise ValueError('UNPINNED_CODE:'+str(p))
 checked(PINS[str(p)])
 if str(p)not in CACHE:
  s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);CACHE[str(p)]=m
 m=CACHE[str(p)];sys.modules[name]=m
 if p.name=='consumer.py'and hasattr(m,'C'):m.C=dict(m.C,score_at=ACTIVE_SIGNAL)
 return m

def named(name):return module('_s01_'+name,checked(B['named'][name]))
CLOCK=named('clock').clock
ACTIVE_SIGNAL='2000-01-01T00:00:00Z'

def request(sid):
 r=ROUTES[sid]
 return copy.deepcopy({'source_id':sid,'source_version':r['_source_version'],'route_id':r['route_id'],'project_version':r['project_version'],'input_basis':r['input_basis'],'parameters':r['parameters'],'variant_key':r.get('variant_key'),'execution_version':VERSION,'origin':'ARTIFICIAL','purpose':'stage6_artificial_numeric_only'})

class Context:
 def __init__(self,x):
  if set(x)!={'origin','snapshot','calendar_id','ids','calendar','rows','schedules'}or x['origin']!='ARTIFICIAL':raise ValueError('ARTIFICIAL_ONLY_EXACT_SCHEMA_NO_LABELS')
  if not x['snapshot'].startswith('ARTIFICIAL_')or not x['calendar_id'].startswith('ARTIFICIAL_'):raise ValueError('ARTIFICIAL_SNAPSHOT_CALENDAR')
  self.x=x;self.ids=x['ids'];self.cal=x['calendar'];self.rows={}
  if not self.ids or len(self.ids)!=len(set(self.ids))or any(not re.fullmatch(r'ARTIFICIAL:[A-Za-z0-9_]+',p)for p in self.ids)or len(self.ids)*len(self.cal)>4096:raise ValueError('ASCII_IDS_GRID_CAP4096')
  ds=[]
  for c in self.cal:
   if set(c)!={'date','close_at','ready_at'}or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',c['date']):raise ValueError('CALENDAR_SCHEMA_DATE')
   date.fromisoformat(c['date']);ds.append(c['date'])
   if CLOCK(c['close_at'])>=CLOCK(c['ready_at']):raise ValueError('STRICT_READY_CLOCK')
  if ds!=sorted(set(ds))or any(CLOCK(a['ready_at'])!=CLOCK(b['close_at'])for a,b in zip(self.cal,self.cal[1:])):raise ValueError('FULL_UNCOMPRESSED_LOGICAL_SESSION_CHAIN')
  for r in x['rows']:
   if set(r)!={'security_id','index','observed','fields'}or type(r['observed'])is not bool or r['security_id']not in self.ids or type(r['index'])is not int or not 0<=r['index']<len(self.cal):raise ValueError('ROW_SCHEMA_NAMESPACE')
   k=r['security_id'],r['index']
   if k in self.rows:raise ValueError('DUPLICATE_GRID_KEY')
   if not set(r['fields'])<=set(UNITS):raise ValueError('FIELD_ROLE_WHITELIST')
   for f,c in r['fields'].items():
    if set(c)!={'value','state','source_field','unit','available_at','locator'}or c['state']not in{'VALID','SOURCE_NULL','UNKNOWN','KNOWN_INVALID'}:raise ValueError('EXACT_TYPED_CELL')
    if c['state']=='VALID'and(type(c['value'])is not float or not math.isfinite(c['value'])):raise ValueError('FINITE_FLOAT64_NOT_BOOL_FLOAT32')
    if c['state']=='SOURCE_NULL'and c['value']is not None:raise ValueError('EXPLICIT_NULL_NOT_DEFAULT_ZERO')
    if not c['locator'].startswith('ARTIFICIAL:'):raise ValueError('ARTIFICIAL_LOCATOR')
   self.rows[k]=r
  seen=set()
  for q in x['schedules']:
   if set(q)!={'period_id','index','signal_at','output_ids'}or type(q['index'])is not int or not 0<=q['index']<len(self.cal):raise ValueError('SCHEDULE_SCHEMA')
   if q['period_id']!=self.cal[q['index']]['date'][:7].replace('-','')or q['period_id']in seen:raise ValueError('UNIQUE_MONTHLY_SCORE_SAMPLING_DAILY_INPUT')
   if len(q['output_ids'])!=len(set(q['output_ids']))or not set(q['output_ids'])<=set(self.ids)or CLOCK(q['signal_at'])<CLOCK(self.cal[q['index']]['ready_at']):raise ValueError('OUTPUT_KEYS_OR_SIGNAL_BEFORE_READY')
   seen.add(q['period_id'])
 def reset(self,p,q):self.p=p;self.q=q;self.held=[];self.nulls=[];self.refs={};self.latest=None
 def get(self,f,i,record=True):
  if i<0:self.nulls.append('STRUCTURAL_PREHISTORY');return None
  r=self.rows.get((self.p,i));c=None if r is None else r['fields'].get(f)
  if not record:
   return c['value']if r and r['observed']and c and c['state']=='VALID'and c['unit']==UNITS[f]and c['source_field']=='stocks.'+f else None
  if c is None:self.held.append('CACHE_GAP:'+f+':'+str(i));return None
  self.refs[f,i]=c['locator']
  if c['source_field']!='stocks.'+f or c['unit']!=UNITS[f]:self.held.append('ROLE_UNIT_REJECT:'+f);return None
  if c['available_at']is None:self.held.append('UNKNOWN_CLOCK:'+f);return None
  at=CLOCK(c['available_at'])
  if at<CLOCK(self.cal[i]['ready_at'])or at>CLOCK(self.q['signal_at']):self.held.append('DEPENDENCY_CLOCK_REJECT:'+f+':'+str(i));return None
  self.latest=max(at,self.latest)if self.latest else at
  if c['state']=='UNKNOWN':self.held.append('UNKNOWN_QUALITY:'+f);return None
  if not r['observed']or c['state']!='VALID':self.nulls.append('KNOWN_'+('NO_SOURCE_ROW'if not r['observed']else c['state']));return None
  v=c['value']
  if v<0 or f!='volume'and v==0:self.nulls.append('KNOWN_DOMAIN_INVALID:'+f);return None
  return v
 def leafs(self,dep):
  for f,idxs in dep.items():
   for i in sorted(set(idxs)):self.get(f,i)
 def legacy(self,n):
  rows=[]
  for i in range(n):
   r=self.rows.get((self.p,i));c=self.cal[i]
   rows.append(dict(native_security_id=self.p,session_date=date.fromisoformat(c['date']),**{f:self.get(f,i,False)for f in UNITS},source_observation_present=bool(r and r['observed']),field_issue_mask=0,assumed_available_at=CLOCK(c['ready_at']),published_at=None,available_at=None,bar_close_at=CLOCK(c['close_at'])))
  return rows

def qdeps(formula,t):
 tree=ast.parse(re.sub(r'\$([a-z]+)',lambda m:m[1].upper(),formula),mode='eval');out=defaultdict(set)
 def visit(n,offset=0):
  if isinstance(n,ast.Name):out[n.id.lower()].add(t-offset);return
  if isinstance(n,ast.Call):
   name=n.func.id
   if name=='Ref':
    k=int(ast.literal_eval(n.args[1]));visit(n.args[0],t if k==0 else offset+k);return
   windows={'Mean','Std','Rank','Sum','Max','Min','Slope','Resi','Rsquare','Quantile','IdxMax','IdxMin','Corr'}
   if name in windows:
    ni=2 if name=='Corr'else 1;k=int(ast.literal_eval(n.args[ni]));size=t+1 if k==0 else k
    for a in n.args[:ni]:
     for d in range(size):visit(a,offset+d)
    return
   if name not in {'Greater','Less','Abs','Log'}:raise ValueError('UNBOUND_DEPENDENCY_OPERATOR:'+name)
   for a in n.args:visit(a,offset)
   return
  for child in ast.iter_child_nodes(n):visit(child,offset)
 visit(tree);return dict(out)

def emit(route,ctx,value,state,component=None,unit='bound source units'):
 if value is not None and(type(value)is bool or not isinstance(value,(int,float))or not math.isfinite(value)):value=None;state='HELD_NONFINITE_OR_UNSUPPORTED_SCALAR'
 return {'source_id':route['_sid'],'source_version':route['_source_version'],'route_id':route['route_id'],'project_version':route['project_version'],'execution_version':VERSION,'variant_key':route.get('variant_key'),'parameters':route['parameters'],'origin':'ARTIFICIAL','security_id':ctx.p,'period_id':ctx.q['period_id'],'component_id':component or route['_sid'],'raw':value,'scalar_kind':'integer'if type(value)is int else'float64','status':'HELD'if ctx.held or state.startswith('HELD')else'VALID'if value is not None else'NULL','reason_codes':sorted(set(ctx.held))or([state]if value is None else[]),'known_null_diagnostics':sorted(set(ctx.nulls)),'signal_available_at':ctx.q['signal_at'],'latest_input_available_at':None if ctx.latest is None else ctx.latest.isoformat(),'input_frequency':'daily','score_frequency':'monthly_sampling_not_monthly_recompute','output_unit':unit,'dependency_locators':list(ctx.refs.values()),'score':None,'REAL_permission':False}

def technical(route,ctx):
 global ACTIVE_SIGNAL
 ACTIVE_SIGNAL=ctx.q['signal_at'];g=SPEC['groups'][route['group']];d=route['source_entry'];n=d.get('container_bars',d.get('window_container_bars'));end=ctx.q['index'];start=end-n+1;comps=route.get('outputs')or[route['_sid']]
 if start<0:return[emit(route,ctx,None,'INSUFFICIENT_MINIMUM_HISTORY',k)for k in comps]
 if route['kind']=='technical17':
  kernel=named('ta17_requirements');positions={'close':kernel.required_positions(d['function'].upper(),n)}
 elif g['technical_kind']=='v3':positions=module('dependencies',Path(g['folder'])/'dependencies.py').positions(d,n)
 else:positions={f:range(n)for f in d.get('fields',['close'])}
 ctx.leafs({f:[start+i for i in ix]for f,ix in positions.items()})
 if ctx.held:return[emit(route,ctx,None,'HELD_TYPED_DEPENDENCY',k)for k in comps]
 seq=ctx.legacy(end+1);window=seq[-n:]
 if route['kind']=='technical17':
  state=kernel.usable_window(d['function'].upper(),window,CLOCK(ctx.q['signal_at']));value=None
  if state=='VALID':
   native=module('_ta17',checked(g['operator']));begin,values=native.call(d['function'].upper(),[r['close']for r in window],route['parameters']);assert begin==n-1 and len(values)==1;value=values[0]
  return[emit(route,ctx,value,state,unit=d['output_units'])]
 adapter=named('technical_rows')
 c={'fixed_IDs':[ctx.p],'score_at':ctx.q['signal_at'],'expected_sessions':len(seq),'endpoint':ctx.cal[end]['date']}
 def callback(rt,c,pid,value,state,reason=(),available=None,component=None,unit='bound units'):return emit(rt,ctx,value,state,component,unit)
 return adapter.calculate_prepared_rows(g,c,[route],seq,module=module,row=callback,checked=checked,NUM=P)

def quick(route,ctx):
 m=named('quick');sid=route['_sid'];n=2 if sid=='FORMULAIC101:012'else 1;t=ctx.q['index'];fields=['close','volume']if n==2 else['open','close']if sid=='QLIB::KMID'else['open','high','low','close'];indices=list(range(t-n+1,t+1));ctx.leafs({f:indices for f in fields})
 if ctx.held:return[emit(route,ctx,None,'HELD_TYPED_DEPENDENCY')]
 if min(indices)<0:return[emit(route,ctx,None,'INSUFFICIENT_MINIMUM_HISTORY')]
 obj=object.__new__(m.Calculator);obj.policy=json.loads(checked(B['named']['quick_policy']).read_text());obj.helpers=SimpleNamespace(aware=CLOCK,day=date.fromisoformat)
 rr=[]
 for i in indices:
  cal=ctx.cal[i];rr.append({'origin':'ARTIFICIAL','security_id':'SHARADAR:1','session_date':cal['date'],'snapshot':ctx.x['snapshot'],'bar_close_at':cal['close_at'],'assumed_available_at':cal['ready_at'],'values':{f:ctx.get(f,i,False)for f in fields},'valid':{f:ctx.get(f,i,False)is not None for f in fields}})
 packet=m.ArtificialPacket(tuple(rr),tuple(ctx.cal[i]['date']for i in indices),tuple(ctx.cal[i]['close_at']for i in indices),tuple(ctx.cal[i]['ready_at']for i in indices),('SHARADAR:1',),ctx.x['snapshot'],'ARTIFICIAL_ONLY',obj.policy['price_unit'],obj.policy['volume_unit'])
 ans=obj._calculate_bound(obj.request(sid),packet,n)[-1];return[emit(route,ctx,ans['raw'],ans['reason']or'VALID')]

def evaluate(route,ctx):
 kind=route['kind'];sid=route['_sid'];t=ctx.q['index']
 if kind.startswith('technical'):return technical(route,ctx)
 if kind=='quick3':return quick(route,ctx)
 if kind in{'qlib26','close_series','rsqr'}:
  if sid.startswith('QLIB'):
   formula=route['parameters']['formula'];dep=qdeps(formula,t)
  else:
   # Frozen Formulaic definitions in this group: explicit complete source spans.
   span={'009':6,'024':200,'046':21,'049':21,'051':21}[sid[-3:]];dep={'close':list(range(t-span+1,t+1))}
  ctx.leafs(dep)
  if ctx.held:return[emit(route,ctx,None,'HELD_TYPED_DEPENDENCY')]
  fields=set(dep);inputs={f:[ctx.get(f,i,False)for i in range(t+1)]for f in fields};floatvalues=[float('nan')if v is None else v for v in inputs.get('close',[])]
  if kind=='rsqr':raw=named('rsqr').point(inputs['close'],route['parameters']['parameter'])['raw']
  elif kind=='close_series':
   core=named('close');raw=(core.qlib_series(route['parameters'],floatvalues)if sid.startswith('QLIB')else core.formulaic_series(sid,floatvalues))[-1]
   if sid == 'QLIB::STD' and route['parameters']['formula'] == 'Std($close, 5)/$close' and raw is not None and math.isfinite(raw):
    closes = inputs['close'][-5:]
    if len(closes) == 5 and closes[-1] is not None and math.isfinite(closes[-1]) and closes[-1] > 0 and all(value == closes[-1] for value in closes):
     raw = 0.0
  elif sid=='QLIB::WVMA'and 'WVMA_EXACT'in route['project_version']:raw=named('wvma').evaluate(inputs,route['parameters']['parameter'])[-1]
  else:
   raw,_=named('qlib26').evaluate(route['parameters']['formula'],{f:[float('nan')if v is None else v for v in xs]for f,xs in inputs.items()},stable_corr='STABLE_CORR'in route['project_version']);raw=raw[-1]
  if sid in{'QLIB::IMAX','QLIB::IMIN','QLIB::IMXD'}and t+1<route['parameters']['parameter']:return[emit(route,ctx,None,'HELD_ARGEXTREMA_RESEARCH_WINDOW')]
  return[emit(route,ctx,raw,'SOURCE_DEFINED_UNDEFINED'if raw is None else'VALID')]
 if kind=='price'or sid=='JKP153:prc':
  v=ctx.get('closeunadj',t);raw=None if v is None else math.log(v)if kind=='price'else abs(v)
  return[emit(route,ctx,raw,'HELD_TYPED_DEPENDENCY'if ctx.held else'SOURCE_NULL',unit='log(nominal USD/share)'if kind=='price'else'nominal USD/share')]
 if route['group']=='momroc':
  dep={'close':[t-10,t]};ctx.leafs(dep)
  if ctx.held:return[emit(route,ctx,None,'HELD_TYPED_DEPENDENCY')]
  if t<10:return[emit(route,ctx,None,'INSUFFICIENT_FIXED_GRID')]
  core=module('_momroc',checked(SPEC['groups']['momroc']['operator']));ans=core.project_endpoint(sid,ctx.legacy(t+1)[-11:],10,CLOCK(ctx.q['signal_at']));return[emit(route,ctx,ans['raw'],ans['status'])]
 current=ctx.cal[t]['date'][:7]
 if route['group']=='moments':
  ix=[i for i,c in enumerate(ctx.cal[:t+1])if c['date'][:7]==current];need=sorted(set(ix+[i-1 for i in ix]));ctx.leafs({'closeadj':need})
  returns=[]
  for i in ix:
   a=ctx.get('closeadj',i,False);b=ctx.get('closeadj',i-1,False)if i else None;returns.append(a/b-1 if a is not None and b is not None else None)
  mx,sk,reason=named('moments').calculate(returns,sum(bool(ctx.rows.get((ctx.p,i),{}).get('observed'))for i in ix));raw=mx if sid.endswith(':MaxRet')else sk
  return[emit(route,ctx,None if ctx.held else raw,'HELD_TYPED_DEPENDENCY'if ctx.held else reason)]
 if kind=='volume_hl':
  trend=sid.endswith(':VolumeTrend');fields=['volume']if trend else['high','low','close','volume'];ix=list(range(t+1));ctx.leafs({f:ix for f in fields})
  if ctx.held:return[emit(route,ctx,None,'HELD_TYPED_DEPENDENCY')]
  if ctx.nulls:return[emit(route,ctx,None,'KNOWN_MISSING_INPUT_NO_ZERO_FILL')]
  core=named('volumeHL')
  if trend:
   buckets=defaultdict(list)
   for i in ix:
    if ctx.rows[ctx.p,i]['observed']:buckets[ctx.cal[i]['date'][:7]].append(ctx.get('volume',i,False))
   ans=core.volume_trend([(k,math.fsum(vs))for k,vs in sorted(buckets.items())],current);raw,state=ans['raw'],ans['status']
  else:
   ans=core.cs_hl([{'date':ctx.cal[i]['date'],**{f:ctx.get(f,i,False)for f in fields}}for i in ix],current);raw=ans['sigma'if sid=='JKP-EXT251:rvolhl_21d'else'spread'];state=ans['status']
   if sid=='OSAP:2026.10:BidAskSpread'and ans['spread_count']<12:raw=None;state='INSUFFICIENT_SOURCE_N1'
  return[emit(route,ctx,raw,state)]
 raise ValueError('NO_PREFIX_FALLBACK:'+sid)

def calculate(req,dto):
 sid=req.get('source_id')if type(req)is dict else None
 if sid not in ROUTES or json.dumps(req,sort_keys=True,allow_nan=False)!=json.dumps(request(sid),sort_keys=True,allow_nan=False):raise ValueError('EXACT_DEFAULT_CASE_ONLY_NO_FAMILY_PARAMETER_FALLBACK')
 ctx=Context(dto);out=[]
 for q in dto['schedules']:
  for p in q['output_ids']:
   ctx.reset(p,q);out.extend(evaluate(ROUTES[sid],ctx))
 return {'rows':out,'scope':'135_ARTIFICIAL_SELECTED_CASES_NOT_ALL_PARAMETER_FAMILIES','REAL':False}
