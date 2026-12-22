"""Independent targeted type regression; reuse completed B23 numerical adapter QA."""
from pathlib import Path
from datetime import datetime,timedelta,timezone
from copy import deepcopy
import json,hashlib,sys,os,importlib.util,time,resource,traceback
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_有限窗口整数空值类型修复_v40';B=N/'B_C39有限窗口135独立QA_v23';OUT=H/'artificial_run1';OUT.mkdir(exist_ok=False);checks=[];events=[];beg=time.monotonic()
def check(s,x):
 assert x,s;checks.append(s)
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();w=isinstance(a[1],str)and any(z in a[1]for z in'wa+')or isinstance(a[2],int)and a[2]&3
 if p.is_relative_to(N)and p.suffix in['.parquet','.csv','.zip','.npz','.npy','.arrow','.duckdb']:raise RuntimeError('REAL_BODY_FORBIDDEN')
 if w and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('NO_OTHER_WRITES')
 if p.is_relative_to(N):events.append(dict(path=str(p),writing=bool(w)))
sys.addaudithook(audit)
try:
 check('C40_manifest_matches_controller',pin(C/'delivery_manifest.json')['sha256']=='100ca6d3535a57f4fcb0be0a4d18812c3656408ad3c3f77766ec6695f368313e')
 before=[]
 for folder in [C,N/'C_有限窗口135共享上下文_v39']:
  for ref in json.loads((folder/'delivery_manifest.json').read_text())['files']:
   a=pin(Path(ref['path']));check('frozen_pin:'+str(Path(ref['path']).relative_to(folder)),a['sha256']==ref['sha256']and a['bytes']==ref['bytes']);before.append(a)
 prior=json.loads((B/'qa_run1/result.json').read_text());meta=json.loads((B/'metadata_result.json').read_text());oldoutputs=json.loads((B/'qa_run1/outputs_ARTIFICIAL.json').read_text());check('prior135_624_saved_complete',prior['source_count']==135 and prior['outputs']==624 and prior['source_finite_count']==135 and len(oldoutputs)==135 and sum(len(x['rows'])for x in oldoutputs.values())==624);check('prior_exit_and_bindings_saved',prior['exit_code']==0 and prior['producer_before_after_equal']);check('metadata135_42_saved',meta['exact_A21_S01_135']and meta['expression_leaf_checks']==42 and meta['registered_route_total']==548)
 s=importlib.util.spec_from_file_location('_B25_C40_ONLY',C/'component.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);old=m.frozen
 expected={('TALIB::FRACTAL','outSwingHigh'),('TALIB::FRACTAL','outSwingLow'),('TALIB::SQZMOM','outSqueeze')};check('exact_three_route_declared_integer_components',{(s,k)for s in ['TALIB::FRACTAL','TALIB::SQZMOM']for k,t in zip(old.ROUTES[s]['source_entry']['outputs'],old.ROUTES[s]['source_entry']['output_types'])if t=='int'}==expected);check('overlay_maps_only_exact_components',set(m.DECLARED_KINDS)=={(old.ROUTES[s]['route_id'],k)for s,k in expected}and set(m.DECLARED_KINDS.values())=={'integer'})
 def fixture(shape):
  cal=[];rows=[];p='ARTIFICIAL:B25_NEW'
  for i in range(40):
   d=datetime(2013,1,1,20,tzinfo=timezone.utc)+timedelta(days=i);cal.append(dict(date=d.date().isoformat(),close_at=d.isoformat(),ready_at=(d+timedelta(days=1)).isoformat()))
   vals=dict(high=103.+i*.125+(i%5),low=97.+i*.125-(i%3),close=100.+i*.125+(i%7)*.25)
   if shape=='constant_zero':vals=dict(high=102.,low=98.,close=100.)
   if shape=='pivot100'and i==37:vals['high']=200.;vals['low']=50.
   rows.append(dict(security_id=p,index=i,observed=True,fields={f:dict(value=float(v),state='VALID',source_field='stocks.'+f,unit=old.UNITS[f],available_at=cal[i]['ready_at'],locator=f'ARTIFICIAL:B25:{i}:{f}')for f,v in vals.items()}))
  q=dict(period_id=cal[-1]['date'][:7].replace('-',''),index=39,signal_at=cal[-1]['ready_at'],output_ids=[p]);x=dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_B25_SNAPSHOT',calendar_id='ARTIFICIAL_B25_LOGICAL',ids=[p],calendar=cal,rows=rows,schedules=[q])
  if shape=='unknown_HELD':x['rows'][-1]['fields']['high']['state']='UNKNOWN'
  if shape=='short_NULL':x['schedules']=[dict(q,index=1,period_id=cal[1]['date'][:7].replace('-',''),signal_at=cal[1]['ready_at'])]
  return x
 paired=[];changed=0;zero_checks=0;hist={}
 for shape in ['ordinary_finite','constant_zero','pivot100','unknown_HELD','short_NULL']:
  for sid in ['TALIB::FRACTAL','TALIB::SQZMOM']:
   dto=fixture(shape);request=m.request(sid);check('request_unchanged:'+shape+sid,request==old.request(sid));a=old.calculate(request,dto);b=m.calculate(request,dto);check('top_level_unchanged:'+shape+sid,{k:v for k,v in a.items()if k!='rows'}=={k:v for k,v in b.items()if k!='rows'})
   check('complete_same_component_keys:'+shape+sid,[(r['component_id'],r['security_id'],r['period_id'])for r in a['rows']]==[(r['component_id'],r['security_id'],r['period_id'])for r in b['rows']])
   for orig,new in zip(a['rows'],b['rows']):
    key=(sid,new['component_id']);check('non_type_fields_exact:'+shape+str(key),{k:v for k,v in orig.items()if k!='scalar_kind'}=={k:v for k,v in new.items()if k!='scalar_kind'});want='integer'if key in expected else'float64';check('declared_type_independent_value:'+shape+str(key),new['scalar_kind']==want)
    if key in expected:
     hist.setdefault(str(key),set()).add(new['status']);changed+=orig['scalar_kind']!=new['scalar_kind']
     if shape=='constant_zero'and sid=='TALIB::FRACTAL':check('finite_zero_remains_zero_integer:'+new['component_id'],new['raw']==0 and new['status']=='VALID'and new['scalar_kind']=='integer');zero_checks+=1
     if shape=='pivot100'and sid=='TALIB::FRACTAL':check('finite_pivot100_integer:'+new['component_id'],new['raw']==100 and new['status']=='VALID')
     if shape=='unknown_HELD':check('unknown_NOT_zero:'+str(key),new['status']=='HELD'and new['raw']is None)
     if shape=='short_NULL':check('short_NULL_NOT_zero:'+str(key),new['status']=='NULL'and new['raw']is None)
    paired.append(dict(shape=shape,source_id=sid,old=orig,new=new))
 check('three_components_all_valid_NULL_HELD',all(x=={'VALID','NULL','HELD'}for x in hist.values()));check('six_old_NULL_HELD_type_drifts_fixed',changed==6);check('two_literal_zero_components',zero_checks==2)
 after=[]
 for p in before:a=pin(Path(p['path']));check('postflight:'+Path(p['path']).name,a==p);after.append(a)
 result=dict(status='INDEPENDENT_PASS_C39_SELECTED135_ADAPTER_WITH_C40_TYPE_ONLY_OVERLAY',PID=os.getpid(),exit_code=0,checks=checks,check_count=len(checks),targeted_rows=len(paired),integer_components=3,actual_scalar_kind_changes=changed,non_type_differences=0,reused_prior_sources=135,reused_prior_rows=624,reused_metadata_leaf_formulas=42,new_full135_replays=0,REAL_paid_or_old_realvalue_trace_Beta_reads=0,effects=0,new_math_count=0,seconds=time.monotonic()-beg,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 (OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(OUT/'paired_type_cases.json').write_text(json.dumps(paired,ensure_ascii=False,indent=2)+'\n');(OUT/'before_after_pins.json').write_text(json.dumps(dict(before=before,after=after),ensure_ascii=False,indent=2)+'\n');(OUT/'open_audit.json').write_text(json.dumps(events,ensure_ascii=False,separators=(',',':'))+'\n');print(json.dumps({k:v for k,v in result.items()if k!='checks'},ensure_ascii=False))
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise
