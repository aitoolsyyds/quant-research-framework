from pathlib import Path
from datetime import datetime
from fractions import Fraction
import json,math,csv,hashlib

def momentum_vectors(c,*,NUM,read_parquet):
 """Approved precomponents, with two missing new classes recomputed from typed endpoints."""
 full=json.loads((NUM/'A_完整总体与市场余项_v9/MomRev_full_decision_population_v1/contract.json').read_text())
 frame=read_parquet(full['partial_vectors']).to_pandas();population=read_parquet(full['complete_target_population']).to_pandas();assert len(frame)==len(population)==2590 and set(frame.permaticker)==set(population.permaticker)
 packet=read_parquet(full['new_typed_packet']).to_pylist();calendar=[r['session_date']for r in csv.DictReader(Path(full['calendar']['path']).open())];score=datetime.fromisoformat(full['rank_reference_clock'])
 import pandas as pd
 for pid in full['new_class_ids']:
  rr={str(r['session_date'])[:10]:r for r in packet if r['native_security_id']==pid}
  for col,months in [('Mom6m_raw_value',pd.period_range('2020-06','2020-11',freq='M').astype(str).tolist()),('Mom36m_raw_value',pd.period_range('2017-11','2019-11',freq='M').astype(str).tolist())]:
   selected=[rr[max(d for d in calendar if d.startswith(m))]for m in months];valid=all(r['source_observation_present']and r['input_status']=='VALID_OBSERVATION'and r['closeadj']is not None and math.isfinite(r['closeadj'])and r['closeadj']>0 and not(int(r['field_issue_mask'])&800)and r['assumed_available_at']is not None and r['assumed_available_at']<=score for r in selected)
   assert all(r['published_at']is None and r['available_at']is None for r in selected)
   frame.loc[frame.permaticker.eq(pid),col]=selected[-1]['closeadj']/selected[0]['closeadj']-1 if valid else None
 return frame

def calculate(g,c,routes,*,module,read_parquet,read_json,row,checked,READS,NUM,BOARD):
 kind=g['tail_style'];out=[];__import__('sys').path.insert(0,g['folder']);op=module('_existing_tail_kernel',checked(g['operator']))
 if kind=='rsi_real':
  launch=read_json(g['launch_metadata'])['actual_argv'];paths={name:launch[launch.index(flag)+1]for name,flag in [('input_receipt','--input-receipt'),('entry_receipt','--entry-receipt'),('run_authorization','--run-authorization')]}
  pin=lambda p:dict(path=str(p),bytes=Path(p).stat().st_size,sha256=hashlib.sha256(Path(p).read_bytes()).hexdigest());refs={name:pin(p)for name,p in paths.items()};refs['input_manifest']=json.loads(Path(paths['input_receipt']).read_text())['input_manifest'];events=[]
  values=op.calculate_real(on_progress=events.append,**refs)
  for event in events:
   if event['stage']=='REAL_PACKET_READ_START':READS.append(dict(path=event['path'],declared_rows=event['declared_rows'],real_existing_entry=True))
  for rt in routes:
   for x in values:out.append(row(rt,dict(version=rt['project_version'],score_at=x['signal_available_at'],period=x['period_id']),x['security_id'],x['raw_value'],x['value_status'],()if x['value_status']=='VALID'else(x['value_status'],),x['latest_input_available_at'],component=x['component_id'],unit='dimensionless RSI percentage points; fixedseed20180102, no gap reset'))
  return out
 if kind=='prc_high':
  import ast,sys
  lineage,evidence=op.SignedGate().read(c['request'],c['receipt']['sha256']);READS.append(dict(path=c['request']['input']['path'],file_bytes=c['request']['input']['bytes'],structured_input='accepted selected_base+price_dependencies; no quote store decode',signed_guard=evidence))
  sys.path.insert(0,c['allowed_fixture_only_polars_runtime']);import polars as pl
  env={'pl':pl,'col':pl.col,'CONSTANT_MAX_ZERO_FRAC':.9}
  for node in ast.parse(checked(c['source']).read_text()).body:
   if isinstance(node,ast.FunctionDef)and node.name in ['_guard_constant','prc_to_high']:exec(compile(ast.Module(body=[node],type_ignores=[]),c['source']['path'],'exec'),env)
  req=c['request'];signal=req['score_at'];score=datetime.fromisoformat(signal)
  for pid in req['native_ids']:
   security=next(x for x in lineage['securities']if x['native_security_id']==pid);prices={str(x['session_date'])[:10]:x for x in security['price_dependencies']};base=sorted([x for x in security['selected_base']if'2020-01'<=x['date'][:7]<='2020-12'],key=lambda x:x['date']);usable=[];bad=[];details=[]
   for x in base:
    d=prices[x['date']];v=d['close'];ready=d['source_observation_present']and d['field_issue_mask']is not None and not(int(d['field_issue_mask'])&776)and d['assumed_available_at']is not None and datetime.fromisoformat(d['assumed_available_at'])<=score and d['published_at']is None and d['available_at']is None
    if not ready:bad.append(x['date']);continue
    if v is not None:
     if not isinstance(v,(int,float))or not math.isfinite(v)or v<=0:bad.append(x['date']);continue
     assert v==x['price_splitadj'];usable.append((x['date'],v))
    details.append(d)
   count_ret=sum(x['ret_exc']is not None for x in base);count_price=len(usable);value=None;state='VALID'
   if bad:state='HOLD_LOCAL_PRICE_OR_TIME_QUALITY'
   elif count_ret<c['min_ret_exc']:state='INSUFFICIENT_RET_EXC_MIN120'
   elif count_price<c['min_price']:state='INSUFFICIENT_PRICE_MIN120'
   else:
    df=pl.DataFrame(dict(id_int=[pid]*count_price,group_number=[0]*count_price,date=[d for d,v in usable],prc_adj=[v for d,v in usable])).lazy();records=env['prc_to_high'](df,'_252d',c['min_price']).collect().to_dicts();value=records[0]['prc_highprc_252d']if records else None
    if value is None:state='SOURCE_CONSTANT_PRICE_NULL'
   at=max((d['assumed_available_at']for d in details),default=None)
   for rt in routes:out.append(row(rt,dict(version=req['project_version'],endpoint='2020-12-31',score_at=signal),'SHARADAR:'+str(pid),value,state,()if state=='VALID'else(state,),at,unit='dimensionless split-adjusted close / source12calendar max; apply_adjfct=False'))
  return out
 if kind=='jkp_ff':
  old=c['old_contract'];mask=module('_current_fixed_FF3_mask',checked(old['bindings']['FF3_mask_wrapper'])).FF3DateValidity();prior=read_json(c['FF3_mask_result']);dates=[x['observation_date']for x in prior['rows']];current=mask.lookup(dates,old['score_at'],purpose=old['mask_purpose'],route_id=old['mask_route'],source_family='FF3');assert current['rows']==prior['rows']
  time=module('_current_RF21_time_gate',checked(old['bindings']['RF_time_gate'])).evaluate_time(dates,old['score_at'],purpose=old['RF_time_purpose'],route_id=old['RF_time_route']);assert time['status']=='ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY'
  lineage=read_json(c['lineage']);cfg=dict(version=old['version'],endpoint=old['endpoint'],score_at=old['score_at'])
  for security in lineage['securities']:
   base=security['selected_base'];deps={str(x['session_date'])[:10]:x for x in security['price_dependencies']}
   for x in base:
    d=deps[x['date']];assert d['published_at']is None and d['available_at']is None and datetime.fromisoformat(d['assumed_available_at'])<=datetime.fromisoformat(old['score_at'])
    assert x['price_splitadj']==d['close']and x['volume_splitadj']==d['volume'];assert x['dolvol']is None or d['close']*d['volume']==x['dolvol']
   answer=op.calculate(base)
   for rt in routes:
    value=answer[rt['_sid'].split(':')[-1]];state='VALID'if value is not None else'INSUFFICIENT_OR_SOURCE_CONSTANT_GUARD';out.append(row(rt,cfg,'SHARADAR:'+str(security['native_security_id']),value,state,('FIXED202609_RETROSPECTIVE_FF3_BOOL_MASK_AND_MONTHLY_RF_DIV21_ONLY',)+( ()if value is not None else(state,)),old['score_at'],unit='dimensionless raw return/volatility ratio'if rt['_sid'].endswith('rmax5_rvol_21d')else'abs decimal return / USD dollarvolume *1e6'if rt['_sid'].endswith('ami_126d')else'decimal raw return'))
  return out
 if kind in ['momrev','momvol']:
  frame=momentum_vectors(c,NUM=NUM,read_parquet=read_parquet);mom=[None if __import__('pandas').isna(v)else float(v)for v in frame.Mom6m_raw_value];signal=c['output_eligibility_clock'];cfg=dict(version=c['version'],endpoint='2020-12-31',score_at=signal)
  if kind=='momrev':
   long=[None if __import__('pandas').isna(v)else float(v)for v in frame.Mom36m_raw_value];a,_=op.source(mom,5);b,_=op.source(long,5);values=[1 if x==5 and y==1 else 0 if x==1 and y==5 else None for x,y in zip(a,b)];states=['VALID_SOURCE_RULE_FINITE'if v is not None else'SOURCE_RULE_NULL'for v in values]
  else:
   table=read_parquet(dict(path=str(Path(g['folder'])/'monthly_volume_inputs_REAL.parquet'),sha256=g['monthly_inputs']['sha256']));monthly=table.to_pylist();bykey={(x['native_security_id'],x['month']):x for x in monthly};assert len(bykey)==len(monthly)==15540;means=[]
   for pid in frame.permaticker:
    rr=[bykey[int(pid),month]for month in c['volume_months']]
    for x in rr:
     assert len(x['source_ordinals'])==x['source_rows']
     if x['volume']is not None:assert x['status']=='VALID_STRICT_MONTH'and x['all_source_volume_values_finite_nonnegative']and x['purpose784_clear']and x['calendar_source_coverage_complete']and x['source_rows']==x['expected_session_rows']
     if x['max_dependency_assumed_available']is not None:assert x['max_dependency_assumed_available']<=datetime.fromisoformat(c['rank_reference_clock'])
    valid=[x['volume']for x in rr if x['volume']is not None];means.append(math.fsum(valid)/len(valid)if len(valid)>=5 else None)
   a,_=op.source(mom,10);b,_=op.source(means,3);indices={int(x['permaticker']):x for x in csv.DictReader(checked(c['source_index']).open())};values=[];states=[]
   for i,r in frame.iterrows():
    first=indices.get(int(r.permaticker),{}).get('source_min_date');upper=None
    if first:y,m=map(int,first[:7].split('-'));upper=max(0,(2020-y)*12+12-m+1)
    # All2020 observed months <=12. Only the accepted finite LR24strict component
    # can prove >=24 here; no invented exact historical month count.
    lower_proves=not __import__('pandas').isna(r.Mom36m_raw_value);gate=True if lower_proves else False if upper is not None and upper<24 else None
    if b[i]!=3 or a[i]is None:value,state=None,'SOURCE_RULE_NULL'
    elif gate is False:value,state=None,'SOURCE_OBS_COUNT_LT24'
    elif gate is None:value,state=None,'HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE'
    else:value,state=a[i],'VALID_PROJECT_RAW'
    values.append(value);states.append(state)
  for rt in routes:
   for pid,value,state in zip(frame.permaticker,values,states):out.append(row(rt,cfg,'SHARADAR:'+str(int(pid)),value,state,('RANK_REFERENCE_CLOCK='+c['rank_reference_clock'],'OUTPUT_ELIGIBILITY_CLOCK='+c['output_eligibility_clock'])+(()if value is not None else(state,)),c['rank_reference_clock'],unit='source binary condition'if kind=='momrev'else'source momentum decile conditional on volume tercile and obs24 proof'))
  return out
 rows=read_parquet(c.get('packet',c.get('input'))).to_pylist();signal=c['score_at'];cfg=dict(version=c.get('version',c.get('execution_version','BOUND_TAIL')),endpoint=c['endpoint'],score_at=signal);score=datetime.fromisoformat(signal)
 ids=c.get('IDs',c.get('fixed_IDs'))
 for pid in ids:
  seq=sorted([x for x in rows if x['native_security_id']==pid],key=lambda x:x['session_date'])
  for rt in routes:
   sid=rt['_sid'];value=None;state='VALID';available=None
   if kind=='momroc':
    window=seq[-11:];result=op.project_endpoint(sid,window,10,score);value,state=result['raw'],result['status'];available=max((x['assumed_available_at']for x in [window[0],window[-1]]if x['assumed_available_at']is not None),default=None);unit=c['sources'][sid]['output_unit']
   elif kind=='prc':
    end=[x for x in seq if str(x['session_date'])[:10]==c['endpoint']];assert len(end)==1;x=end[0];state=op.row_status(x);value=abs(x['closeunadj'])if state=='VALID'else None;available=x['assumed_available_at'];unit=c['unit']
   elif kind=='high52':
    observed=[x for x in seq if'2020-01-01'<=str(x['session_date'])[:10]<=c['endpoint']and x['source_observation_present']];bad=any((x['close']is not None and(not math.isfinite(x['close'])or x['close']<=0))or x['field_issue_mask']is None or(int(x['field_issue_mask'])&c['quality_mask'])or(x['close']is not None and(x['assumed_available_at']is None or x['assumed_available_at']>score))for x in observed)
    result=dict(raw=None,status='INPUT_PURPOSE_HOLD')if bad else op.calculate([dict(date=str(x['session_date'])[:10],P=x['close'])for x in observed],'2020-12');value,state=result['raw'],result['status'];available=max((x['assumed_available_at']for x in observed if x['assumed_available_at']is not None),default=None);unit='dimensionless adjusted P / rolling12-calendar-month max P, no second cfacpr'
   elif kind=='moments':
    window=[x for x in seq if'2020-11-30'<=str(x['session_date'])[:10]<='2020-12-31'];assert len(window)==23;bad=any(not x['source_observation_present']or x['closeadj']is None or not math.isfinite(x['closeadj'])or x['closeadj']<=0 or x['field_issue_mask']is None or(int(x['field_issue_mask'])&c['quality_mask'])or x['assumed_available_at']is None or x['assumed_available_at']>score for x in window)
    if bad:value,state=None,'INPUT_PURPOSE_HOLD'
    else:
     returns=[cur['closeadj']/prev['closeadj']-1 for prev,cur in zip(window,window[1:])];maximum,skew,reason=op.calculate(returns,sum(x['source_observation_present']for x in window[1:]));value=maximum if sid.endswith(':MaxRet')else skew;state='VALID'if value is not None else reason
    available=max((x['assumed_available_at']for x in window if x['assumed_available_at']is not None),default=None);unit='decimal adjusted-price-index daily maximum return'if sid.endswith(':MaxRet')else'dimensionless population daily-return skew'
   else:raise ValueError('UNBOUND_TAIL')
   out.append(row(rt,cfg,'SHARADAR:'+str(pid),value,state,()if state=='VALID'else(state,),available,unit=unit))
 return out
