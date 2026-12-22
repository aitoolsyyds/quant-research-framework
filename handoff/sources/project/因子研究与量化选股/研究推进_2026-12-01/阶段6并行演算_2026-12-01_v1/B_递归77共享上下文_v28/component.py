"""Selected77 recursive ARTIFICIAL supplied context. Frozen kernels own all math."""
from pathlib import Path
from contextlib import contextmanager
import json,sys,hashlib,importlib.util,copy,threading,math,ctypes
H=Path(__file__).resolve().parent;VERSION='ARTIFICIAL_RECURSIVE77_SELECTED_PROFILES_V1';LOCK=threading.RLock()
ALIASES=('context','component','api','native','stable_project','stable_fosc','dependencies','consumer','input_checks','rickshaw_project','frozen_dependencies','phase_domain_v19','interval_export')
def canon(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def data():return json.loads((H/'bindings.json').read_text())
def checked(r):
 p=Path(r['path']).resolve()
 # Task-forbidden body is rejected before even loading the public pin catalog.
 if p.name=='dependency_windows.json':raise ValueError('FORBIDDEN_OLD_WINDOWS')
 allow={str(Path(x['path']).resolve()):x for x in data()['public_code_pins']}
 expected=allow.get(str(p))
 if expected is None:raise ValueError('NOT_AN_EXPLICIT_PUBLIC_CODE_OR_CONTRACT')
 if r['bytes']!=expected['bytes']or r['sha256']!=expected['sha256']:raise ValueError('PUBLIC_PIN_REFERENCE_MISMATCH')
 b=p.read_bytes()
 if len(b)!=expected['bytes']or hashlib.sha256(b).hexdigest()!=expected['sha256']:raise ValueError('PUBLIC_DEPENDENCY_DRIFT')
 return p
@contextmanager
def isolated():
 paths=sys.path[:];old={k:sys.modules.pop(k,None)for k in ALIASES}
 try:yield
 finally:
  sys.path[:]=paths
  for k,v in old.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v

def request(sid):
 r=data()['records'][sid];return copy.deepcopy(dict(source_id=sid,source_version=r['source_version'],source_project_reference=r['source_fixed_project_reference'],project_version=r['effective_project_version'],source_route_id=r['accepted_route']['route_id'],parameters=r['accepted_route']['parameters'],seed_policy=r['seed_policy'],execution_version=VERSION,origin='ARTIFICIAL',purpose='stage6_artificial_recursive_numeric_only'))
class Runtime:
 def __init__(self,b):
  self.b=b;self.pins={r['path']:r for r in b['public_code_pins']};self.modules={};self.ht_cache={};self.cert_cache={}
  for p in self.pins.values():checked(p)
  self.context_provider=self.named('context_provider');self.adapter=self.named('technical_adapter')
 def module(self,name,path):
  p=Path(path).resolve();r=self.pins.get(str(p))
  if r is None:raise ValueError('UNPINNED_PURE_CODE:'+str(p))
  checked(r)
  if str(p)not in self.modules:
   spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);self.modules[str(p)]=m
  m=self.modules[str(p)];sys.modules[name]=m
  if p.name=='consumer.py'and hasattr(m,'C'):m.C=dict(m.C,score_at=self.signal)
  return m
 def named(self,key):return self.module('_B28_'+key,checked(self.b['named'][key]))
 def ht(self,values,kind,key):
  key=(kind,key,tuple(values))
  if key not in self.ht_cache:
   self.module('frozen_dependencies',checked(self.b['named']['HT_frozen']));self.module('phase_domain_v19',checked(self.b['named']['HT_domain']));op=self.named('HT_full');self.ht_cache[key]=op.compute(values,kind)
  return self.ht_cache[key]
 def stc(self,values,parameters,key):
  key=(key,tuple(values),canon(parameters))
  if key not in self.cert_cache:
   op=self.named('STC_kernel');z=op.certified(values,**parameters,bits=256);self.module('interval_export',checked(self.b['named']['STC_interval']));export=self.named('STC_export');self.cert_cache[key]=export.endpoint(z)
  return self.cert_cache[key]
 def rsi(self,values):
  if not hasattr(self,'rsi_oracle'):self.rsi_oracle=self.named('RSI_reference').PinnedRSIOracle(self.b['RSI_policy'])
  n=len(values);inputs=(ctypes.c_double*n)(*values);outputs=(ctypes.c_double*n)();begin=ctypes.c_int();count=ctypes.c_int();code=self.rsi_oracle.lib.rsi(0,n-1,inputs,14,ctypes.byref(begin),ctypes.byref(count),outputs)
  if code!=0 or begin.value!=14 or count.value!=n-14:raise ValueError('PINNED_RSI_RETURN_SHAPE')
  return outputs[count.value-1]

def emit(rec,ctx,seed,value,state,component,unit='bound source units',certificate=None):
 kind=rec['declared_types'][component]
 if value is not None:
  if kind=='integer'and type(value)is not int or kind=='float64'and type(value)is not float or not math.isfinite(value):value=None;state='HELD_NONFINITE_OR_DECLARED_TYPE'
 status='HELD'if ctx.held or state.startswith(('HELD','HOLD','UNCERTIFIED'))else'VALID'if value is not None else'NULL'
 reason=sorted(set(ctx.held))or([state]if value is None else[])
 identity=dict(security_id=ctx.p,snapshot=ctx.x['snapshot'],calendar=ctx.x['calendar_id'],source_id=rec['source_id'],source_version=rec['source_version'],parameters=rec['accepted_route']['parameters'],seed_index=seed,seed_date=ctx.cal[seed]['date'],policy=rec['seed_policy'])
 return dict(source_id=rec['source_id'],source_version=rec['source_version'],source_project_reference=rec['source_fixed_project_reference'],project_version=rec['effective_project_version'],execution_version=VERSION,source_route_id=rec['accepted_route']['route_id'],parameters=rec['accepted_route']['parameters'],origin='ARTIFICIAL',security_id=ctx.p,period_id=ctx.q['period_id'],component_id=component,raw=value,scalar_kind=kind,status=status,reason_codes=reason,known_null_diagnostics=sorted(set(ctx.nulls)),signal_available_at=ctx.q['signal_at'],latest_input_available_at=None if ctx.latest is None else ctx.latest.isoformat(),seed_identity=identity,seed_identity_sha256=hashlib.sha256(canon(identity).encode()).hexdigest(),prefix_bars=ctx.q['index']-seed+1,minimum_prefix_bars=rec['minimum_prefix_bars'],input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute',unit=unit,dependency_locators=list(ctx.refs.values()),certificate=certificate,actual_published_at=None,actual_available_at=None,score=None,REAL_permission=False)

def evaluate(rec,ctx,seed,rt):
 end=ctx.q['index'];n=end-seed+1;components=rec['outputs'];ctx.leafs({f:range(seed,end+1)for f in rec['fields']})
 if ctx.held:return[emit(rec,ctx,seed,None,'HELD_REQUIRED_PREFIX',c)for c in components]
 if ctx.nulls:return[emit(rec,ctx,seed,None,'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET',c)for c in components]
 if n<rec['minimum_prefix_bars']:return[emit(rec,ctx,seed,None,'INSUFFICIENT_DECLARED_SEED_WARMUP',c)for c in components]
 seq=ctx.legacy(end+1)[seed:];values=[r['close']for r in seq];kind=rec['kind'];rt.signal=ctx.q['signal_at']
 if kind=='TECHNICAL_PREFIX':
  route=copy.deepcopy(rec['accepted_route']);route['registered_seed_start']=ctx.cal[seed]['date'];g=rt.b['groups'][route['group']];configuration=dict(fixed_IDs=[ctx.p],score_at=ctx.q['signal_at'],expected_sessions=len(seq),endpoint=ctx.cal[end]['date'])
  def callback(rt_unused,c,pid,value,state,reason=(),available=None,component=None,unit='bound units'):
   return emit(rec,ctx,seed,value,'HELD_SOURCE_NONFINITE'if value is not None and not math.isfinite(value)else state,component,unit)
  return rt.adapter.calculate_prepared_rows(g,configuration,[route],seq,module=rt.module,row=callback,checked=checked,NUM=H.parent)
 if kind=='RSI_C':return[emit(rec,ctx,seed,rt.rsi(values),'VALID','outReal',unit='dimensionless RSI points; flat50, period14, fixed seed')]
 cachekey=(ctx.p,ctx.x['snapshot'],ctx.x['calendar_id'],seed,end)
 if kind=='STC_CERTIFIED':
  value,state,proof=rt.stc(values,rec['accepted_route']['parameters'],cachekey);return[emit(rec,ctx,seed,value,state,'outReal',unit='dimensionless STC rational-unity oscillator',certificate=proof)]
 fullkind='MAMA'if rec['source_id']=='TALIB::MAMA'else'HT';z=rt.ht(values,fullkind,cachekey);key='MAMA'if fullkind=='MAMA'else rec['source_id'].split('::')[-1];last=z['outputs'][-1][key]
 return[emit(rec,ctx,seed,c['raw'],'VALID'if c['status']in ['CERTIFIED','CERTIFIED_INTEGER']else'HELD_'+c['status'],component,unit='integer trend flag'if rec['source_id']=='TALIB::HT_TRENDMODE'else'bound full-state source units',certificate=c)for component,c in zip(components,last)]

def calculate_batch(requests,supplied):
 b=data()
 if type(requests)is not list or not requests or len(requests)>77:raise ValueError('EXACT77_REQUEST_COUNT')
 ids=[q.get('source_id')for q in requests]
 if len(ids)!=len(set(ids)):raise ValueError('UNIQUE_SOURCES')
 for q,sid in zip(requests,ids):
  if sid not in b['records']or canon(q)!=canon(request(sid)):raise ValueError('EXACT_SELECTED_SOURCE_VERSION_SEED_PROFILE_PARAMETERS')
 if type(supplied)is not dict or set(supplied)!={'origin','context','seed'}or supplied['origin']!='ARTIFICIAL':raise ValueError('ARTIFICIAL_PREFIX_CONTEXT_ONLY')
 seedinfo=supplied['seed']
 if type(seedinfo)is not dict or set(seedinfo)!={'policy','indices'}or seedinfo['policy']!='DECLARED_CONTEXT_SEED_NO_RESET':raise ValueError('EXPLICIT_NO_RESET_SEED')
 wire=canon(supplied).encode()
 if len(wire)>8*1024*1024:raise ValueError('ARTIFICIAL_PACKET_8MIB')
 with LOCK,isolated():
  rt=Runtime(b);ctx=rt.context_provider.Context(supplied['context'])
  if set(seedinfo['indices'])!=set(ctx.ids)or any(type(i)is not int or not 0<=i<len(ctx.cal)for i in seedinfo['indices'].values()):raise ValueError('ONE_VALID_EXPLICIT_SEED_PER_ENTITY')
  rows=[];expected=set()
  for sid in ids:
   rec=b['records'][sid]
   for q in ctx.x['schedules']:
    for p in q['output_ids']:
     seed=seedinfo['indices'][p]
     if seed>q['index']:raise ValueError('SEED_AFTER_OUTPUT_CUTOFF')
     ctx.reset(p,q);rows.extend(evaluate(rec,ctx,seed,rt));expected.update((sid,p,q['period_id'],c)for c in rec['outputs'])
  keys=[(r['source_id'],r['security_id'],r['period_id'],r['component_id'])for r in rows]
  if len(keys)!=len(set(keys))or set(keys)!=expected:raise ValueError('EXACT_COMPLETE_RECURSIVE_KEYS')
  return dict(rows=rows,scope='ARTIFICIAL77_SELECTED_PREFIX_PROFILES_NOT_ALL_PARAMETER_FAMILIES',execution_version=VERSION,input_logical_sha256=hashlib.sha256(wire).hexdigest(),input_rows=len(ctx.x['rows']),input_bytes=len(wire),numeric_cache_entries=dict(HT_MAMA=len(rt.ht_cache),STC=len(rt.cert_cache)),mathematics_reimplemented=False,REAL=False,score=None)

def calculate(req,supplied):return calculate_batch([req],supplied)
