"""One process per component group; pure existing kernels, frozen inputs, FeatureRow output."""
from pathlib import Path
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
from collections import defaultdict
from dataclasses import asdict
import calendar,hashlib,importlib.util,json,math,os,resource,sys,time
sys.dont_write_bytecode=True
from api import Registry,checked,canonical,types,FROZEN
sys.path.append(str(FROZEN))
H=Path(__file__).resolve().parent;NUM=H.parent;RUN=NUM.parent;BOARD=RUN.parent
READS=[];GUARDS=[];PROOFS=[];EVENTS=[]
def module(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def read_parquet(pin,columns=None):
 import pyarrow.parquet as pq
 p=checked(pin);table=pq.read_table(p,columns=columns);READS.append(dict(path=str(p),columns=columns,decoded_rows=table.num_rows,file_bytes=p.stat().st_size));return table
def read_json(pin):
 p=checked(pin);x=json.loads(p.read_text());READS.append(dict(path=str(p),json=True,file_bytes=p.stat().st_size));return x
def guards(route,reader):
 identity=reader.guard_identity();approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';ap=dict(path=str(approval),sha256=hashlib.sha256(approval.read_bytes()).hexdigest())
 if route.get('guard_kind')in ['SIGNED_PRCHIGH_DELTA','SIGNED_PRC_DELTA','V20_ADOPTED_ROLE_DELTA']:
  import pre_guards
  return pre_guards.signed(route,reader,ap,module=module,checked=checked,GUARDS=GUARDS,NUM=NUM)
 for b in route['role_bindings']:
  binding=b.get('binding')or dict(fields=b['actual_fields'])
  out=reader.read_for_use(route['_sid'],b['input'],purpose='stage6_numeric_validation',**identity,binding=binding,stage5_approval=ap)
  if not out.allowed:raise ValueError('STAGE5_ROLE_GUARD_REJECT:'+route['_sid']+':'+b['input']+':'+out.code)
  GUARDS.append(dict(source_id=route['_sid'],role=b['input'],fields=b['actual_fields'],code=out.code,before_body=True))
def row(route,c,security,value,status,reason=(),available=None,component=None,unit='bound component contract',period=None):
 if isinstance(value,Fraction):
  with localcontext()as ctx:ctx.prec=80;value=Decimal(value.numerator)/Decimal(value.denominator)
 kind='decimal'if isinstance(value,Decimal)else'integer'if isinstance(value,int)else'float'
 if isinstance(value,float)and not math.isfinite(value)or isinstance(value,Decimal)and not value.is_finite():value=None;status='HELD_NONFINITE_SOURCE_OUTPUT';reason=tuple(reason)+('NONFINITE_RAW_RETAINED_AS_HELD',)
 signal=c.get('decision_at',c.get('score_at'));assert datetime.fromisoformat(signal).tzinfo is not None
 if available is not None:
  available=available.isoformat()if isinstance(available,datetime)else available
  if datetime.fromisoformat(available)>datetime.fromisoformat(signal):raise ValueError('OUTPUT_AFTER_SIGNAL')
 sid=route['_sid'];original=route['_source_version'];original=original if isinstance(original,str)else canonical(original)
 return asdict(types().FeatureRow(sid,route['project_version'],original,c['version']if'version'in c else route['project_version'],'NATIVE_PROJECT_VARIANT',hashlib.sha256(canonical(route['parameters']).encode()).hexdigest(),route['_input_manifest_sha256'],component or sid,security,period or c.get('period',c.get('endpoint','')[:7].replace('-','')),c.get('period_convention','YYYYMM'),signal,available,c.get('availability_basis','APPROVED_ASSUMED_CLOCK_FIXED_CASE'),c.get('availability_model_id','EXACT_BOUND_INPUT_CONTRACT'),value,kind,unit,status,tuple(reason),'unified:'+route['route_id'],None))

def finance(group,c,routes):
 """Reuse D NativeCache and purpose contexts; no new accounting formulas/cleaning store."""
 import pandas as pd
 folder=Path(group['folder']);sys.path.insert(0,str(folder))
 sys.path.append(str(NUM/'D_JKP共享余额算子_v5'))
 if group.get('context_style')=='statistics':module('flow_context',folder/'flow_context.py');context=module('_stat_context',checked(group['context']))
 else:context=module('flow_context',checked(group['context']))
 op=sys.modules['operators_v5_1']if Path(checked(group['operator'])).stem=='operators_v5_1'else module('_financial_component',checked(group['operator']))
 nc=module('_existing_native_cache',NUM/'D_财报真实适配_v2/real_run_v1/native_cache.py')
 fields=sorted({f for r in routes for f in r['source_entry']['numeric_fields']})
 frame=read_parquet(c['input_cache']).to_pandas();frame=frame.loc[frame.dimension.isin(['ARY','ARQ'])].copy()
 quality={r['parquet_physical_ordinal']:r for r in read_parquet(c['quality_cache']).to_pylist()};refs={int(r['parquet_physical_ordinal']):r for r in read_json(c['source_refs'])}
 for f in ['date','reportperiod','lastupdated']:frame[f]=frame[f].map(lambda v:pd.Timestamp(v).date().isoformat()if pd.notna(v)else'')
 for f in fields:frame[f]=frame[f].map(lambda v:str(v)if v is not None and pd.notna(v)else'')
 meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
 master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False)
 sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'})
 notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False)
 overlay=json.loads((meta/'KHC_Assets_original_correction_overlay.json').read_text())
 index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
 native=nc.NativeCache(frame,master,sessions,notices,overlay,index,refs)
 month=lambda d:date.fromisoformat(str(d)).year*12+date.fromisoformat(str(d)).month-1
 clock=datetime.fromisoformat(c['decision_at']);target=month(c['period'][:4]+'-'+c['period'][4:]+'-01');prepared={}
 for pid in c['fixed_native_ids']:
  security='SHARADAR:'+str(pid);identity=master.loc[master.security_id.eq(security)];assert len(identity)==1
  currency=identity.currency.iloc[0];local=frame.loc[frame.ticker.eq(identity.ticker.iloc[0])]
  requests=[dict(request_id=dim+':'+end,security_id=security,dimension=dim,decision_at=clock.isoformat(),fields=fields,history_count=1,expected_reportperiod=end,expected_currency=currency)for dim,end in sorted(set(zip(local.dimension,local.reportperiod)))]
  results={x['request_id']:x for x in native.read(requests)['results']};packet={}
  for dim in ['ARY','ARQ']:
   periods={month(end):end for end in sorted(set(local.loc[local.dimension.eq(dim),'reportperiod']))};records={}
   for mm,end in periods.items():
    leaves={};facts=results[dim+':'+end]['records']
    for f in fields:
     rec=next((x for x in facts if x['field']==f),None)
     if rec is None:leaves[f]=dict(value=None,state='CACHE_NATIVE_FACT_NOT_AVAILABLE',refs=());continue
     ordinal=rec['source_ref']['parquet_physical_ordinal'];q=quality[ordinal];code,bits=q[f],q['domain__'+f]
     for control in ['ticker','dimension','date','reportperiod','fiscalperiod']:assert q[control]==q['domain__'+control]==0
     state='REJECTED_FIELD_QUALITY_'+str(code)if code>=4 else'REJECTED_FIELD_DOMAIN_'+str(bits)if bits else'SOURCE_MISSING'if rec['status']=='missing_source'and code in [1,2,3]else'REJECTED_NATIVE_'+rec['status']if rec['status']!='valid_native_fact'else'VALID'
     pointer=dict(source_ref=rec['source_ref'],native_assumed_available_at=rec['available_at'],field=f)
     leaves[f]=dict(value=Fraction(Decimal(rec['value']))if state=='VALID'else None,state=state,refs=(pointer,))
    records[mm]=leaves
   raw=records
   labels={mm:local.loc[local.dimension.eq(dim)&local.reportperiod.eq(end),'fiscalperiod'].iloc[0]for mm,end in periods.items()}
   if dim=='ARQ'and group.get('context_style')!='balance':records,_=context.strict_four_quarters(records,labels)
   packet[dim]=dict(records=records,raw=raw,periods=periods)
  prepared[security]=packet
 out=[]
 for route in routes:
  source=route['source_entry']
  for security,packet in prepared.items():
   branches={};ats=[]
   for dim,p in packet.items():
    active=[m for m in p['periods']if m+4<=target<=m+18];value=None;state='MISSING_CACHE_DEPENDENCY';reason='NO_ACTIVE_CACHED_REPORT';report=None
    if active:
     mm=max(active);report=p['periods'][mm];y,mo=divmod(mm+4,12);at=native.model_clock(date(y,mo+1,calendar.monthrange(y,mo+1)[1]).isoformat());ats.append(datetime.fromisoformat(at))
     ctx=context.PurposeContext(p['records'],mm)if group.get('context_style')=='balance'else context.PurposeContext(p['raw']if source.get('single_quarter')else p['records'],mm,dim)
     try:value=op.calculate(source['name'],ctx,mm-min(p['periods'])+1);state='VALID_PROJECT_DIRECT_BRANCH';reason=None
     except context.InputIssue as exc:
      reason=exc.code;state='HELD_HELPER_BRANCH'if reason.startswith('HELD_')else'REJECTED_INPUT'if reason.startswith('REJECTED_')else'MISSING_CACHE_DEPENDENCY'if reason.startswith(('CACHE_','UNBOUND_'))else'SOURCE_DEFINED_NULL'
     ats += [datetime.fromisoformat(x['native_assumed_available_at'])for x in ctx.used if x.get('native_assumed_available_at')]
    branches[dim]=dict(value=value,dimension=dim,reportperiod=report,state=state,reason=reason)
   chosen,merge_reason=context.merge(branches['ARY'],branches['ARQ']);value=chosen['value'];state='VALID_PROJECT_VARIANT'if value is not None else chosen['state'];reasons=[merge_reason]+[dim+':'+str(b['reason'])for dim,b in branches.items()if b['reason']]
   unit='days; original365day coefficient; nativeissuer snapshot, noFX'if source['name']in ['cash_conversion','inv_days','rec_days','ap_days']else'dimensionless sameissuer snapshot units; bound native project'
   out.append(row(route,c,security,value,state,reasons,max(ats)if ats else None,source['name'],unit))
 return out

def price_inputs(c):
 pin=c.get('input_packet')or c['packet']
 cols=['native_security_id','session_date','closeadj','closeunadj','high','low','close','volume','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
 # Long projection has only the already accepted subset.
 import pyarrow.parquet as pq
 names=pq.ParquetFile(pin['path']).schema_arrow.names;cols=[x for x in cols if x in names]
 return read_parquet(pin,columns=cols).to_pylist()
def checked_price(r,c,fields,masks):
 if not r['source_observation_present']:return 'MISSING_SOURCE'
 if r['published_at']is not None or r['available_at']is not None:return 'UNREGISTERED_ACTUAL_PUBLICATION_CLAIM'
 if r['parquet_physical_ordinal']is None:return 'MISSING_ORDINAL'
 if r['assumed_available_at']is None or r['assumed_available_at'].tzinfo is None or r['assumed_available_at']>datetime.fromisoformat(c['score_at']):return 'ASSUMED_TIME_UNAVAILABLE'
 for f in fields:
  if r[f]is None or not math.isfinite(r[f])or r[f]<0 or(f!='volume'and r[f]==0):return 'UNKNOWN_OR_INVALID_'+f
  if r['field_issue_mask']is None or int(r['field_issue_mask'])&masks[f]:return 'PURPOSE_MASK_'+f
 return 'VALID'

def monthly(group,c,routes):
 folder=Path(group['folder']);long=group['kind']=='monthly_long';jkp=group['kind']=='monthly_jkp'
 if group['kind']=='monthly_osap':allmonths=read_json(c['monthly_inputs'])['rows']
 else:
  rows=price_inputs(c);byid=defaultdict(list)
  for r in rows:byid[r['native_security_id']].append(r)
  allmonths=[]
  for pid,grid in byid.items():
   grid.sort(key=lambda r:r['session_date']);observed=[r for r in grid if r['source_observation_present']]
   first=min(str(r['session_date'])[:7]for r in observed);bucket=defaultdict(list)
   for r in grid:
    if first<=str(r['session_date'])[:7]<=c['endpoint'][:7]:bucket[str(r['session_date'])[:7]].append(r)
   local=[]
   for key,rr in sorted(bucket.items()):
    end=rr[-1];status=checked_price(end,c,['closeadj'],{'closeadj':800});price=end['closeadj']if status=='VALID'else None;prev=local[-1]if local else None
    ret=price/prev['price']-1 if price is not None and prev and prev['price']is not None else None
    local.append(dict(native_security_id=pid,month=key,price=price,ret=ret,exact_endpoint_source=end))
   allmonths+=local
 out=[];mods={}
 for route in routes:
  if long:
   entry=route['source_entry'];op_path=checked(entry['kernel']);name=entry['parent_group'];isjkp=route['_sid'].startswith('JKP')
  else:op_path=checked(group['operator']);isjkp=jkp
  if str(op_path)not in mods:mods[str(op_path)]=module('_monthly_kernel_'+str(len(mods)),op_path)
  op=mods[str(op_path)]
  for pid in sorted({x['native_security_id']for x in allmonths}):
   months=sorted([r for r in allmonths if r['native_security_id']==pid],key=lambda r:r['month']);a=op.calculate(months,route['parameters']);t=len(months)-1
   if isjkp:
    used=set(a.get('return_months',[]));deps={x for i,m in enumerate(months)if m['month']in used for x in [i,i-1]if x>=0}
   else:deps={x for lag in route['parameters']['lags']for x in [t-lag,t-lag-1]if x>=0}
   ats=[m['exact_endpoint_source']['assumed_available_at']for i,m in enumerate(months)if i in deps and m['exact_endpoint_source']['assumed_available_at']is not None]
   ats=[datetime.fromisoformat(x)if isinstance(x,str)else x for x in ats]
   out.append(row(route,c,'SHARADAR:'+str(pid),a['raw'],a['status'],()if a['status']=='VALID'else(a['status'],),max(ats)if ats else None,unit='dimensionless vendor adjusted-price index arithmetic; not certified wealth'))
 return out

def market(group,c,routes):
 rows=price_inputs(c);out=[];cs_cache={};op=module('_market_component',checked(group['operator']))if'operator'in group else None
 for pid in c.get('fixed_IDs',c.get('IDs',[])):
  grid=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);obs=[r for r in grid if r['source_observation_present']]
  for route in routes:
   sid=route['_sid']
   if group['kind']=='price':
    target=[r for r in grid if str(r['session_date'])[:10]==c['endpoint']];assert len(target)==1;r=target[0];status=checked_price(r,c,['closeunadj'],{'closeunadj':c['quality_mask']});v=math.log(r['closeunadj'])if status=='VALID'else None;at=r['assumed_available_at']
   else:
    fields=['volume']if sid.endswith(':VolumeTrend')else['high','low','close','volume'];bad=[checked_price(r,c,fields,c['field_masks'])for r in obs];at=max((r['assumed_available_at']for r in obs),default=None)
    if any(x!='VALID'for x in bad):status='INPUT_PURPOSE_HOLD';v=None
    elif sid.endswith(':VolumeTrend'):
     buckets=defaultdict(list)
     for r in obs:buckets[str(r['session_date'])[:7]].append(r)
     sums=[(k,float(sum((Fraction(r['volume'])for r in rr),Fraction(0))))for k,rr in sorted(buckets.items())];a=op.volume_trend(sums,c['endpoint'][:7]);status,v=a['status'],a['raw']
    else:
     if pid not in cs_cache:
      rr=[dict(date=str(r['session_date'])[:10],**{f:r[f]for f in fields})for r in obs];cs_cache[pid]=op.cs_hl(rr,c['endpoint'][:7])
     a=cs_cache[pid];status=a['status'];v=a['spread'if sid in ['JKP153:bidaskhl_21d','OSAP:2026.10:BidAskSpread']else'sigma']
     if sid=='OSAP:2026.10:BidAskSpread'and a['spread_count']<12:status='INSUFFICIENT_SOURCE_N1';v=None
   out.append(row(route,c,'SHARADAR:'+str(pid),v,status,()if status=='VALID'else(status,),at,unit='log(nominal price / (1 USD/share))'if group['kind']=='price'else'dimensionless OLS monthly-volume trend / calendar mean monthly-volume'if sid.endswith(':VolumeTrend')else'dimensionless CorwinSchultz spread estimate'if sid in ['JKP153:bidaskhl_21d','OSAP:2026.10:BidAskSpread']else'dimensionless CorwinSchultz sigma estimate'))
 PROOFS.append(dict(shared_CS_calculations=len(cs_cache),alias_is_shared_result=True))
 return out

def technical17(group,c,routes):
 folder=Path(group['folder']);native=module('_TA17_native',checked(group['operator']));kernel=module('_TA17_requirements',folder/'kernel.py')
 rows=read_parquet(c['packet'],columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal','bar_close_at']).to_pylist()
 assert len(rows)==2268;score=datetime.fromisoformat(c['score_at']);out=[]
 for pid in c['IDs']:
  seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(seq)==756 and str(seq[-1]['session_date'])[:10]==c['endpoint']
  for route in routes:
   d=route['source_entry'];name=route['_sid'].split('::')[1];window=seq[-d['window_container_bars']:];status=kernel.usable_window(name,window,score)
   deps=[window[i]for i in kernel.required_positions(name,len(window))];value=None
   if status=='VALID':
    begin,values=native.call(name,[r['close']for r in window],route['parameters']);assert begin==len(window)-1 and len(values)==1
    value=values[0]
   available=max((r['assumed_available_at']for r in deps if r['assumed_available_at']is not None),default=None)
   out.append(row(route,c,'SHARADAR:'+str(pid),value,status,()if status=='VALID'else(status,),available,unit=d['output_units']))
 return out

def cross037(group,c,routes):
 import numpy as np,csv
 cp=read_json(group['checkpoint_interface']);p=checked(cp['checkpoint'])
 expected=read_json(cp['bindings']['expected_pool'])['native_ids']
 calendar=list(csv.DictReader(checked(cp['time']['calendar']).open()))
 assert [x['session_date']for x in calendar]==cp['source_dates']and len(calendar)==201
 with np.load(p,allow_pickle=False)as z:arrays={k:z[k]for k in z.files}
 assert set(arrays)=={'O','CL','ordinal','units','pids'}
 for d in cp['fields']:
  a=arrays[d['name']];assert list(a.shape)==d['shape']and str(a.dtype)==d['dtype']and a.nbytes==d['array_bytes']
  if d['finite_count']is not None:assert int(np.isfinite(a).sum())==d['finite_count']
 o=arrays['O'];cl=arrays['CL'];pids=arrays['pids'].tolist();assert pids==expected
 assert np.isnan(o[arrays['ordinal']<0]).all()and np.isnan(cl[arrays['ordinal']<0]).all()
 assert np.isnan(o[~arrays['units']]).all()and np.isnan(cl[~arrays['units']]).all()
 signal=cp['time']['score_at'];assert cp['time']['all_observed_bar_close_matches_calendar']and cp['time']['all_observed_assumed_available_matches_calendar']
 READS.append(dict(path=str(p),file_bytes=p.stat().st_size,decoded_rows=len(pids),matrix_shapes={k:list(v.shape)for k,v in arrays.items()}))
 op=module('_C81_037_component',checked(group['operator']));answer=op.calculate(o,cl,pids)
 cfg=dict(version=op.VERSION,score_at=signal,endpoint=cp['source_dates'][-1]);out=[]
 for route in routes:
  for pid in pids:
   value=answer['raw'][pid];status='VALID'if value is not None else'INVALID'
   out.append(row(route,cfg,'SHARADAR:'+str(pid),value,status,()if value is not None else('BOUND_CHECKPOINT_DEPENDENCY_OR_DOMAIN_INVALID;detailed_mask_not_retained',),signal,unit='dimensionless sum of two independent cross-sectional average ranks'))
 return out

def main():
 start=time.monotonic();request=json.load(sys.stdin);assert set(request)=={'registry','group','calls'},'EXACT_WORKER_REQUEST_KEYS';registry=Registry(request['registry']);g=registry.data['groups'][request['group']];manifest=json.loads(checked(g['input_manifest_binding']).read_text())
 if g['kind']=='new8_shared':raise ValueError('REAL_NEW8_INPUT_NOT_YET_ADOPTED_NO_DATA_READ')
 from dependency_kinds import kind as dependency_kind
 for dependency in manifest['dependencies']:
  if dependency_kind(dependency['path'])in ['SOURCE_CODE','METADATA']:checked(dependency)
 EVENTS.append(dict(phase='METADATA_CODE_PINS_VERIFIED'))
 c=json.loads(checked(g['contract']).read_text());routes=[]
 for call in request['calls']:
  assert set(call)=={'source_id','source_version','route_id','project_version','input_basis','parameters','variant_key','purpose'},'EXACT_CALL_KEYS'
  clean=registry.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']});assert clean['route_id']==call['route_id']
  r=next(x for x in registry.routes(call['source_id'])if x['route_id']==call['route_id']);assert r['group']==g['group'];routes.append(dict(r,_sid=call['source_id'],_source_version=call['source_version'],_input_manifest_sha256=g['input_manifest_binding']['sha256']))
 entry=RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(entry.parent));rd=module('_existing_Stage5Reader',entry).Stage5Reader()
 for r in routes:guards(r,rd)
 if g['kind']=='volume_hl'and any(not r['_sid'].endswith(':VolumeTrend')for r in routes):
  if any(r['_sid']=='OSAP:2026.10:BidAskSpread'for r in routes):
   guards(dict(_sid='JKP153:bidaskhl_21d',role_bindings=[dict(input=f,actual_fields=['stocks.'+f])for f in ['high','low','close']]),rd)
  guards(dict(_sid='OSAP:2026.10:VolumeTrend',role_bindings=[dict(input='vol',actual_fields=['stocks.volume'])]),rd)
 EVENTS.append(dict(phase='ALL_PURPOSE_ROLE_VERSION_DELTA_GUARDS_PASSED',guards=len(GUARDS)))
 if g['kind']=='stc_certified':
  import stc_adapter
  stc_adapter.public_bindings();EVENTS.append(dict(phase='SIGNED_STC_ENDPOINT_EXPORT_PATCH_VERIFIED_BEFORE_DATA',engineering_version=stc_adapter.ENGINEERING_VERSION))
 for dependency in manifest['dependencies']:
  if dependency_kind(dependency['path'])=='DATA':
   EVENTS.append(dict(phase='DATA_CONTENT_HASH_START',path=dependency['path']));checked(dependency)
 EVENTS.append(dict(phase='ALL_DATA_HASHES_VERIFIED_BEFORE_DECODE'))
 if g['kind']=='stc_certified':
  import stc_adapter
  out=stc_adapter.calculate(g,c,routes,module=module,read_parquet=read_parquet,row=row,checked=checked,NUM=NUM,PROOFS=PROOFS)
 elif g['kind']=='asset_native':
  import asset_adapter
  out=asset_adapter.calculate(g,c,routes,module=module,read_json=read_json,read_parquet=read_parquet,row=row,checked=checked,NUM=NUM,BOARD=BOARD,RUN=RUN,PROOFS=PROOFS)
 elif g['kind']=='tail_market':
  import tail_adapter
  out=tail_adapter.calculate(g,c,routes,module=module,read_json=read_json,read_parquet=read_parquet,row=row,checked=checked,READS=READS,NUM=NUM,BOARD=BOARD)
 elif g['kind']=='osap_finance':
  import osap_finance_adapter
  out=osap_finance_adapter.calculate(g,c,routes,module=module,read_json=read_json,read_parquet=read_parquet,row=row,checked=checked,NUM=NUM,BOARD=BOARD,RUN=RUN)
 elif g['kind']in ['cross018','cross033','close_series','rsqr','qlib26','quick3']:
  import other_C81_adapter
  out=other_C81_adapter.calculate(g,c,routes,module=module,read_json=read_json,read_parquet=read_parquet,row=row,checked=checked,READS=READS,NUM=NUM)
 elif g['kind']=='cross_formula':
  import cross_adapter
  out=cross_adapter.calculate(g,c,routes,module=module,read_json=read_json,read_parquet=read_parquet,row=row,checked=checked,READS=READS)
 elif g['kind']=='technical_bulk':
  import technical_adapter
  out=technical_adapter.calculate(g,c,routes,module=module,read_parquet=read_parquet,row=row,checked=checked,NUM=NUM)
 elif g['kind']=='technical17':out=technical17(g,c,routes)
 elif g['kind']=='cross037':out=cross037(g,c,routes)
 elif g['kind']=='finance':out=finance(g,c,routes)
 elif g['kind'].startswith('monthly'):out=monthly(g,c,routes)
 elif g['kind']in ['price','volume_hl']:out=market(g,c,routes)
 else:raise ValueError('ADAPTER_NOT_IMPLEMENTED')
 receipt=dict(group=g['group'],PID=os.getpid(),call_count=len(routes),output_rows=len(out),guards=GUARDS,reads=READS,proofs=PROOFS,events=EVENTS,seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,source_original_reads=0,exit=0)
 print(json.dumps(dict(rows=out,receipt=receipt),default=str,ensure_ascii=False,allow_nan=False))
if __name__=='__main__':main()
