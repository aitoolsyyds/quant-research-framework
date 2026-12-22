from pathlib import Path
import os,sys,json,hashlib,importlib.util,time,resource,traceback
from copy import deepcopy
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime
from fixture import fixture,label,reference,tail_x
H=Path(__file__).resolve().parent;D=H.parent/'D_原生月龄与尾部Beta三项共享上下文_v39';start=time.monotonic();checks=[];events=[];calls=[];literals=[];rejections=[]
def canon(x):return json.dumps(x,sort_keys=True,separators=(',',':'),allow_nan=False)
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
def audit(e,a):
 if e=='open' and isinstance(a[0],(str,bytes)):
  p=Path(os.fsdecode(a[0])).resolve()
  if p.is_relative_to(H.parent):events.append(dict(path=str(p),mode=str(a[1]),flags=a[2]))
sys.addaudithook(audit)
def check(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
def reject(n,f):
 try:f()
 except (ValueError,KeyError,TypeError) as e:checks.append(n);rejections.append(dict(name=n,type=type(e).__name__,message=str(e)));return
 raise AssertionError('NOT_REJECTED:'+n)
try:
 pre=json.loads((H/'precheck.json').read_text())
 check('manifest_pin',hashlib.sha256((D/'delivery_manifest.json').read_bytes()).hexdigest()==pre['manifest_sha256']=='a09fab04291dc837668c37951939695e2312533b1c3d31b26a47c3e9b17a2cf7')
 beforemods=set(sys.modules);beforepath=sys.path[:];beforebyte=sys.dont_write_bytecode;beforeevents=len(events)
 sp=importlib.util.spec_from_file_location('_C43_D39',D/'component.py');c=importlib.util.module_from_spec(sp);sys.modules[sp.name]=c;sp.loader.exec_module(c)
 imports=events[beforeevents:];check('import_no_project_writes',not any(any(ch in e['mode'] for ch in 'wa+') or e['flags']&3 for e in imports));check('import_no_payload_pages',not any(Path(e['path']).suffix in ['.parquet','.csv','.zip','.npz','.arrow','.duckdb'] or Path(e['path']).name=='dependency_windows.json' for e in imports))
 put('import_observation.json',dict(events=imports,sys_path_unchanged=sys.path==beforepath,dont_write_bytecode_before=beforebyte,dont_write_bytecode_after=sys.dont_write_bytecode,added_modules=sorted(set(sys.modules)-beforemods),note='Named sys.modules registrations are actual side effects; no claim of zero module mutation. No REAL runner imported.'))
 dto=fixture();original=canon(dto);ctx=c.Context(dto);sources=list(c.SPECS);check('three_exact_sources',set(sources)=={'OSAP:2026.10:FirmAge','OSAP:2026.10:FirmAgeMom','OSAP:2026.10:BetaTailRisk'})
 put('new_artificial_input.json',dto)
 def calc(s,d=None,name=''):
  z=c.calculate(c.request(s),ctx if d is None else d);calls.append(dict(name=name or s,source_id=s,rows=z['rows']));return z
 baseline={s:calc(s) for s in sources}
 check('input_unchanged',canon(dto)==original)
 observed=[i for i in range(130) if i not in [13,62]];lookup={(r['security_id'],r['month']):r for r in dto['monthly']}
 # Independent centered Fraction covariance/variance, not production's raw-sum expression.
 def ols(pairs):
  mx=sum(x for x,y in pairs)/len(pairs);my=sum(y for x,y in pairs)/len(pairs)
  return sum((x-mx)*(y-my) for x,y in pairs)/sum((x-mx)**2 for x,y in pairs)
 for s,z in baseline.items():
  check('six_target_keys:'+s,len(z['rows'])==6 and len({(r['security_id'],r['period_id']) for r in z['rows']})==6)
  for r in z['rows']:
   sid=r['security_id'];j=dto['namespace'].index(sid);i=next(i for i in [128,129] if label(i).replace('-','')==r['period_id']);oi=observed.index(i);exp=None
   if s.endswith('FirmAge'):exp=12+20*j+oi;check('age_observed_not_calendar:'+sid+str(i),r['raw_value']==exp and r['value_kind']=='integer' and r['value_status']=='FINITE')
   elif s.endswith('FirmAgeMom'):
    if j<2:
     exp=F(1)
     for lag in range(1,6):exp*=1+F(lookup[(sid,label(i-lag))]['monthly_price_index_return_last_observed'])
     exp-=1;check('FAM_Fraction:'+sid+str(i),r['value_status']=='FINITE' and abs(r['raw_value']-float(exp))<=1e-12+1e-10*abs(float(exp)))
    else:check('FAM_fullpool_quintile_not_outputpool',r['raw_value'] is None and r['value_status']=='SOURCE_NULL')
   else:
    win=[k for k in observed if k<=i][-120:];pairs=[(F(tail_x(k)),F(lookup[(sid,label(k))]['monthly_price_index_return_last_observed'])) for k in win];exp=ols(pairs)
    check('Beta_centered_Fraction:'+sid+str(i),r['value_status']=='FINITE' and abs(r['raw_value']-float(exp))<=1e-12+1e-10*abs(float(exp)))
    detail=next(d['detail']['beta'] for d in z['diagnostics'] if d['security_id']==sid and d['period_id']==label(i));check('Beta_exact_fraction_diagnostic:'+sid+str(i),detail['exact_beta']==str(exp) and detail['window_observed_rows']==120 and detail['valid_pairs']==120)
   if exp is not None:literals.append(dict(source_id=s,security_id=sid,period_id=r['period_id'],answer=str(exp),actual=r['raw_value']))
   check('actual_times_NULL:'+s+sid+str(i),r['actual_published_at'] is None and r['actual_available_at'] is None)
   check('clock_not_future:'+s+sid+str(i),datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']))
   check('synthetic_locators:'+s+sid+str(i),all(p.startswith('ARTIFICIAL:') for p in r['input_locators']))
 # All 121 distinct tail months used by two endpoints, separately known closed-form ln2.
 tails=next(z for s,z in baseline.items() if s.endswith('BetaTailRisk'))['diagnostics'];alltails={m:t for d in tails for m,t in d['detail']['tail_months'].items()}
 for m,t in alltails.items():
  i=next(i for i in range(130) if label(i)==m)
  with localcontext() as dc:dc.prec=120;expected=Decimal(2).ln()*Decimal(1+i%3)/2
  check('tail_closed_ln2:'+m,abs(Decimal(t['value'])-expected)<Decimal('1e-95') and t['population_rows']==40 and t['valid_rows']==40 and t['n']==2)
 put('independent_answers.json',dict(scalar_records=literals,tail_months=len(alltails),tail_formula='mean(ln(2^(1+i%3)),ln1)=(1+i%3)/2 ln2',tolerance='atol1e-12+rtol1e-10 for float output; tail Decimal abs<1e-95, not adjusted after results'))
 age='OSAP:2026.10:FirmAge';fam='OSAP:2026.10:FirmAgeMom';beta='OSAP:2026.10:BetaTailRisk'
 def one():
  d=deepcopy(dto);d['schedules']=[d['schedules'][-1]];d['schedules'][0]['output_members']=d['namespace'][:1];return d
 def target(d):return next(r for r in d['monthly'] if r['security_id']==d['namespace'][0] and r['month']==label(129))
 def state(n,s,d,w):
  z=calc(s,d,n);r=z['rows'][0];check(n,r['value_status']==w and (w=='FINITE' or r['raw_value'] is None));return z
 # Explicit request/identity/schema rejection; no fallback.
 for field,v in [('source_version','UNKNOWN'),('project_version','UNKNOWN'),('unit','WRONG'),('purpose','IC')]:
  q=c.request(age);q[field]=v;reject('request_'+field,lambda q=q:c.calculate(q,ctx))
 d=one();d['origin']='REAL';reject('REAL_tag_on_new_artificial_packet',lambda:c.Context(d))
 d=one();d['namespace'].append(d['namespace'][0]);reject('duplicate_namespace',lambda:c.Context(d))
 d=one();d['monthly'].append(deepcopy(d['monthly'][0]));reject('duplicate_month',lambda:c.Context(d))
 d=one();d['daily'].append(deepcopy(d['daily'][0]));reject('duplicate_daily',lambda:c.Context(d))
 d=one();d['schedules'][0]['pool']['members'].append(d['namespace'][0]);reject('duplicate_pool',lambda:c.calculate(c.request(age),d))
 d=one();target(d)['vendor_observed_month_count']=True;state('bool_count_HELD',age,d,'HELD')
 d=one();target(d)['units']['age']='CALENDAR_MONTH';state('wrong_age_unit_HELD',age,d,'HELD')
 d=one();target(d)['vendor_history_origin']='1997-12-31';target(d)['vendor_left_censored']=True;state('left_censor_excluded',age,d,'SOURCE_NULL')
 d=one();target(d)['nominal_price_quality_ready']=False;target(d)['monthly_return_status']=99;state('age_independent_of_unneeded_price_return',age,d,'FINITE')
 d=one();target(d)['assumed_available_at']='2099-01-01T00:00:00+00:00';state('age_future_clock',age,d,'HELD')
 d=one();d['monthly']=[r for r in d['monthly'] if (r['security_id'],r['month'])!=(d['namespace'][0],label(129))];state('age_true_no_observation',age,d,'SOURCE_NULL');d['monthly_history_complete'][d['namespace'][0]]=False;state('age_cache_unknown',age,d,'HELD')
 # Rank pool unchanged when output is one member. Altering old, unneeded lag does not poison it.
 z=calc(fam,one(),'FAM_output_subset');check('FAM_subset_keeps_full_rank_denominator',z['rows'][0]['raw_value']==baseline[fam]['rows'][3]['raw_value'])
 d=one();d['monthly']=[r for r in d['monthly'] if (r['security_id'],r['month'])!=(d['namespace'][0],label(127))];state('FAM_calendar_gap_not_previous_observed',fam,d,'SOURCE_NULL')
 d=one();lag=next(r for r in d['monthly'] if r['security_id']==d['namespace'][0] and r['month']==label(128));lag['monthly_return_status']=2;lag['monthly_price_index_return_last_observed']=None;state('FAM_derived_missing_not_fill0',fam,d,'HELD')
 d=one();lag=next(r for r in d['monthly'] if r['security_id']==d['namespace'][-1] and r['month']==label(128));lag['assumed_available_at']='2099-01-01T00:00:00+00:00';state('FAM_unused_old_rank_group_lag_local',fam,d,'FINITE')
 d=one();target(d)['last_observed_closeunadj']=4.;state('FAM_nominal_prefilter',fam,d,'SOURCE_NULL')
 d=one();target(d)['vendor_observed_month_count']=11;target(d)['nominal_price_quality_ready']=False;state('FAM_known_young_exclusion_no_price_needed',fam,d,'SOURCE_NULL')
 # Complete reference census separate from output and monthly qualification.
 d=one();d['references'][-1]['candidate_keys'].pop();state('Beta_missing_candidate_census_HELD',beta,d,'HELD')
 d=one();d['references'][-1]['known_at']='2099-01-01T00:00:00+00:00';state('Beta_own_reference_qualification_clock',beta,d,'HELD')
 d=one();d['daily'][-1]['return_status']=99;state('Beta_unknown_enum_HELD',beta,d,'HELD')
 d=one();d['daily'][-1]['unit']='MONTHLY_RETURN';state('Beta_wrong_daily_unit_HELD',beta,d,'HELD')
 d=one();d['daily'][-1]['field_issue_mask']=800;state('Beta_quality_contradiction_HELD',beta,d,'HELD')
 d=one();d['daily'][-1]['return_status']=2;state('Beta_rejected_enum_nonNULL_HELD',beta,d,'HELD')
 d=one();d['daily'][-1]['return_status']=2;d['daily'][-1]['price_index_return']=None;z=state('Beta_known_exclusion_kept',beta,d,'FINITE');last=z['diagnostics'][0]['detail']['tail_months'][label(129)];check('Beta_exclusion_census40_valid39',last['population_rows']==40 and last['valid_rows']==39 and len(last['census'])==40 and any(x['state']=='KNOWN_EXCLUDED' for x in last['census']))
 d=one();d['daily'][-1]['assumed_available_at']='2099-01-01T00:00:00+00:00';z=state('Beta_future_daily_excluded_at_own_reference',beta,d,'FINITE');last=z['diagnostics'][0]['detail']['tail_months'][label(129)];check('future_row_not_backfilled_using_target_clock',last['valid_rows']==39)
 # Only last120 OBSERVED positions; exactly49 rejects gives71 and48 gives72.
 sid=dto['namespace'][0];window=[r['month'] for r in dto['monthly'] if r['security_id']==sid][-120:]
 for n,w in [(49,'SOURCE_NULL'),(48,'FINITE')]:
  d=one()
  for r in d['monthly']:
   if r['security_id']==sid and r['month'] in window[:n]:r['monthly_return_status']=2;r['monthly_price_index_return_last_observed']=None
  z=state('Beta_120_then_pair_filter_'+str(n),beta,d,w);de=z['diagnostics'][0]['detail']['beta'];check('Beta_pair_count_'+str(n),de['window_observed_rows']==120 and de['pairs']==120-n)
 d=one()
 for r in d['daily']:
  if r['security_id']==d['namespace'][0] and r['date'].endswith('-05'):r['price_index_return']=-.25
 state('Beta_singular_constant_x',beta,d,'HELD')
 d=one();target(d)['monthly_return_status']=99;state('Beta_unknown_monthly_not_pairdrop',beta,d,'HELD')
 # Supplied Context and returned objects own their copies.
 d=one();cc=c.Context(d);d['monthly'][0]['vendor_observed_month_count']=False;check('Context_owns_copy',cc.dto['monthly'][0]['vendor_observed_month_count'] is not False)
 a=c.calculate(c.request(age),cc);a['rows'][0]['raw_value']=-999;check('returned_output_owns_copy',c.calculate(c.request(age),cc)['rows'][0]['raw_value']!=-999)
 put('calls.json',calls);put('checks.json',checks);put('rejections.json',rejections)
 result=dict(status='PASS_INDEPENDENT_NATIVE3_ARTIFICIAL_COMPONENT',PID=os.getpid(),exit_code=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,checks=len(checks),actual_calls=len(calls),saved_rows=sum(len(z['rows']) for z in calls),baseline_rows=18,independent_scalar_records=len(literals),closed_form_tail_months=len(alltails),REAL_or_old_paid_body_reads=0,effects=0,math_count_added=0,API_count_added=0)
 put('result.json',result);put('read_audit.json',events);print(json.dumps(result),flush=True)
except BaseException:
 put('failure.json',dict(PID=os.getpid(),checks_completed=checks,traceback=traceback.format_exc(),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));put('read_audit_failure.json',events);raise
