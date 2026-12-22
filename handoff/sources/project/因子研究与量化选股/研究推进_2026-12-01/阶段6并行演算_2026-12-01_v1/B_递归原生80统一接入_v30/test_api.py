from pathlib import Path
from copy import deepcopy
from dataclasses import asdict
from decimal import Decimal,localcontext
from fractions import Fraction as F
from collections import Counter
import api,json,sys,os,time,resource,traceback
from native_fixtures import fixture as native_fixture
H=Path(__file__).resolve().parent;N=H.parent;OUT=H/'artificial_run2';OUT.mkdir(exist_ok=False);checks=[];events=Counter();start=time.monotonic()
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=__import__('hashlib').sha256(b).hexdigest())
def check(n,x):
 assert x,n;checks.append(n)
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();w=isinstance(a[1],str)and any(z in a[1]for z in'wa+')or isinstance(a[2],int)and a[2]&3
 if p.name=='dependency_windows.json'or p.name in['incident_command_excerpt.txt','read_scope_incident.json']or p.is_relative_to(N)and p.suffix in['.parquet','.npz','.csv','.zip','.npy','.duckdb']:raise RuntimeError('PRIVATE_OLD_REAL_OR_WINDOW_BODY_FORBIDDEN')
 if w and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('ONLY_OWN_RUN_WRITES')
 if p.is_relative_to(N):events[str(p),bool(w)]+=1
sys.addaudithook(audit)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError,TypeError):checks.append(n);return
 raise AssertionError('NOT_REJECTED:'+n)
def bykey(rows):return{(r.source_id,r.security_id,r.period_id,r.component_id):asdict(r)for r in rows}
try:
 writer=api.module('_B30_OUTPUTROOT',ref(N/'B_阶段6统一调用_v18/output_handling.py'));sink=writer.OutputRoot(OUT,16*1024*1024)
 R=api.Registry()
 with api.isolated():fx=api.module('_B30_PUBLIC_REC_FIXTURE',ref(N/'B_递归77共享上下文_v28/fixtures.py'));recursive=fx.fixture()
 native=native_fixture();packet=dict(RECURSIVE77=recursive,NATIVE3=native);headers={k:dict(origin='ARTIFICIAL',dto='B28_DECLARED_PREFIX_RECURSIVE'if k=='RECURSIVE77'else'D39_NATIVE_MONTHLY_FULL_REFERENCE')for k in packet};before=api.canon(packet);aliases={k:sys.modules.get(k)for k in api.ALIASES};paths=sys.path[:];bytecode=sys.dont_write_bytecode;loads=[]
 print(json.dumps(dict(stage='START80',PID=os.getpid(),sources=len(R.data['records']))),flush=True)
 rows,receipt=api.calculate_supplied([R.request(s)for s in R.data['records']],lane='NEW80',context_headers=headers,load_payload=lambda:(loads.append(1)or packet))
 sink.write_bytes('main_checkpoint_ARTIFICIAL.json',(json.dumps(dict(rows=[asdict(x)for x in rows],receipt=receipt),default=str,ensure_ascii=False,separators=(',',':'))+'\n').encode());print(json.dumps(dict(stage='CHECKPOINT80',rows=len(rows),states=dict(Counter(x.value_status for x in rows)))),flush=True)
 check('actual80_sources',len({x.source_id for x in rows})==80);check('complete458_unique_keys',len(rows)==len(bykey(rows))==receipt['expected_keys']==receipt['actual_keys']==458);check('one_loader_original_packet_unchanged',loads==[1]and before==api.canon(packet));check('combined4014rows_under_budget',receipt['input_rows']==4014);check('all_paths_aliases_bytecode_policy_restored',sys.path==paths and sys.dont_write_bytecode==bytecode and all(sys.modules.get(k)is v for k,v in aliases.items()));check('all_directions_None',all(r.direction is None for r in rows))
 # API projection exactly preserves actual component results, not historical saved answers.
 component_rows={};count=0
 for sid,out in receipt['component_diagnostics'].items():
  rec=R.data['records'][sid]
  for raw in out['rows']:
   name=raw['component_id']if rec['lane']=='RECURSIVE77'else rec['components'][0];component_rows[sid,raw['security_id'],raw['period_id'],name]=raw
 for feature in rows:
  q=component_rows[feature.source_id,feature.security_id,feature.period_id,feature.component_id];rec=R.data['records'][feature.source_id];raw=q['raw']if rec['lane']=='RECURSIVE77'else q['raw_value'];check('exact_value_kind_clock:'+feature.evidence_ref,feature.raw_value==raw and feature.value_kind==rec['kinds'][feature.component_id]and feature.signal_available_at==q['signal_available_at']and feature.latest_input_available_at==q['latest_input_available_at']);count+=4
 # Independent EMA30 and RSI14 recurrence on first artificial class, last period.
 ctx=recursive['context'];p=ctx['ids'][0];vals=[F.from_float(next(r for r in ctx['rows']if r['security_id']==p and r['index']==i)['fields']['close']['value'])for i in range(len(ctx['calendar']))];ema=sum(vals[:30])/30
 for v in vals[30:]:ema+=(v-ema)*F(2,31)
 gain=sum(max(vals[i]-vals[i-1],F(0))for i in range(1,15))/14;loss=sum(max(vals[i-1]-vals[i],F(0))for i in range(1,15))/14
 for i in range(15,len(vals)):
  d=vals[i]-vals[i-1];gain=(gain*13+max(d,F(0)))/14;loss=(loss*13+max(-d,F(0)))/14
 period=ctx['schedules'][-1]['period_id']
 for sid,want in [('TALIB::EMA',ema),('TALIB::RSI',100*gain/(gain+loss)if gain+loss else F(50))]:
  actual=next(r.raw_value for r in rows if r.source_id==sid and r.security_id==p and r.period_id==period);check('literal_recursive:'+sid,abs(actual-float(want))<=1e-12+1e-10*abs(float(want)))
 # Lifetime observed count, not IPO/calendar count; independent count of supplied months + explicit prefix.
 for r in rows:
  if r.source_id=='OSAP:2026.10:FirmAge':
   if r.security_id=='ARTIFICIAL:5':check('known_censor_NULL:'+r.period_id,r.raw_value is None and r.value_kind=='integer')
   else:
    m=r.period_id[:4]+'-'+r.period_id[4:];observed=sum(x['security_id']==r.security_id and x['month']<=m for x in native['monthly']);check('literal_observed_age:'+r.security_id+r.period_id,r.raw_value==native['synthetic_observed_prefix_before_201001'][r.security_id]+observed and type(r.raw_value)is int)
  if r.source_id=='OSAP:2026.10:FirmAgeMom'and r.security_id=='ARTIFICIAL:1':
   m=int(r.period_id[:4])*12+int(r.period_id[4:])-1;want=F(1)
   for k in range(1,6):
    y,mo=divmod(m-k,12);label=f'{y:04d}-{mo+1:02d}';v=next(x['monthly_price_index_return_last_observed']for x in native['monthly']if x['security_id']==r.security_id and x['month']==label);want*=1+F.from_float(v)
   check('literal_FAM_product:'+r.period_id,abs(r.raw_value-float(want-1))<=1e-12)
  if r.source_id=='OSAP:2026.10:BetaTailRisk'and r.security_id in['ARTIFICIAL:1','ARTIFICIAL:2']:check('literal_tailBeta:'+r.security_id+r.period_id,r.raw_value==(.25 if r.security_id.endswith(':1')else .5))
 check('full_reference_not_output_pool',receipt['native_tail_cache_months']==121)
 # Source/param/type/time negative metadata checks do not invoke loader.
 denied=[];q=R.request('TALIB::EMA');q['component_request']['parameters']={'optInTimePeriod':31};reject('wrong_recursive_params_before_loader',lambda:api.calculate_supplied([q],lane='NEW80',context_headers={},load_payload=lambda:denied.append(1)));q=R.request('OSAP:2026.10:FirmAge');q['component_request']['source_version']='old';reject('wrong_native_source_before_loader',lambda:api.calculate_supplied([q],lane='NEW80',context_headers={},load_payload=lambda:denied.append(1)));q=R.request('OSAP:2026.10:BetaTailRisk');q['roles']['daily_return']='TOTAL_WEALTH_RETURN';reject('wrong_return_role_before_loader',lambda:api.calculate_supplied([q],lane='NEW80',context_headers={},load_payload=lambda:denied.append(1)));check('metadata_zero_loader',not denied)
 nheader={'NATIVE3':headers['NATIVE3']}
 def nativecall(sid,dto):return api.calculate_supplied([R.request(sid)],lane='NEW80',context_headers=nheader,load_payload=lambda:{'NATIVE3':dto})[0]
 # Unknown remains None; real legitimate zero remains numeric0. Tiny output subsets keep full reference.
 zero=deepcopy(native)
 for r in zero['monthly']:
  if r['security_id']=='ARTIFICIAL:2':r['monthly_price_index_return_last_observed']=0.
 for schedule in zero['schedules']:schedule['output_members']=['ARTIFICIAL:2']
 rr=nativecall('OSAP:2026.10:BetaTailRisk',zero);check('legitimate_Beta_zero_not_NULL',all(r.raw_value==0. and r.value_status=='FINITE'for r in rr))
 missing=deepcopy(native);missing['monthly_history_complete']['ARTIFICIAL:1']=False;rr=nativecall('OSAP:2026.10:FirmAge',missing);check('unknown_age_HELD_not0',all(r.raw_value is None and r.value_kind=='integer'and r.value_status=='HELD'for r in rr if r.security_id=='ARTIFICIAL:1'))
 censored=deepcopy(native);censored['monthly']=[r for r in censored['monthly']if not(r['security_id']=='ARTIFICIAL:1'and r['month']=='2020-01')];rr=nativecall('OSAP:2026.10:FirmAge',censored);check('known_unobserved_age_NULL',next(r for r in rr if r.security_id=='ARTIFICIAL:1'and r.period_id=='202001').value_status=='SOURCE_NULL')
 future=deepcopy(native);future['references'][-1]['known_at']='2099-01-01T00:00:00+00:00';rr=nativecall('OSAP:2026.10:BetaTailRisk',future);check('future_reference_HELD',all(r.value_status=='HELD'and r.raw_value is None for r in rr if r.period_id=='202001'))
 incomplete=deepcopy(native);incomplete['references'][-1]['candidate_keys'].pop();rr=nativecall('OSAP:2026.10:BetaTailRisk',incomplete);check('reference_census_incomplete_HELD',all(r.value_status=='HELD'for r in rr if r.period_id=='202001'))
 # Native data unit/type and no month-gap compression are handled by the accepted component, not silently sanitized.
 bad=deepcopy(native);target=next(r for r in bad['monthly']if r['security_id']=='ARTIFICIAL:1'and r['month']=='2020-01');target['vendor_observed_month_count']=True;rr=nativecall('OSAP:2026.10:FirmAge',bad);check('bool_age_not_int',next(r for r in rr if r.security_id=='ARTIFICIAL:1'and r.period_id=='202001').value_status=='HELD')
 bad=deepcopy(native);bad['origin']='REAL';reject('REAL_body_never_admitted',lambda:nativecall('OSAP:2026.10:FirmAge',bad))
 # Old deepcopy and representative cross group order retained; no447 full replay.
 registry=api.Registry135();safe=registry.request('TALIB::SMA');untouched=deepcopy(safe);safe['component_request']['parameters']['optInTimePeriod']=999;check('old_B29_deepcopy_preserved',registry.request('TALIB::SMA')==untouched)
 # New simple source calls before/after old39; immutable FeatureRows including clock match.
 sq=[R.request('OSAP:2026.10:FirmAge')];nr,_=api.calculate_supplied(sq,lane='NEW80',context_headers=nheader,load_payload=lambda:{'NATIVE3':native})
 with api.isolated():
  sys.path.insert(0,str(N/'C_横截面34共享上下文_v36'));cfx=api.module('_B30_PUBLIC_CS_FIXTURE',ref(N/'C_横截面34共享上下文_v36/artificial_fixtures.py'));cs=cfx.fixture(nids=4,nperiods=260)
 cr,_=api.calculate_supplied([api.Registry39().request('FORMULAIC101:033')],lane='CS_RF39',context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:{'CS_DAILY':cs});check('old_daily_type_period_unchanged',len(cr)==8 and all(r.period_convention=='YYYY-MM-DD'and type(r.original_definition_version)is str for r in cr));nr2,_=api.calculate_supplied(sq,lane='NEW80',context_headers=nheader,load_payload=lambda:{'NATIVE3':native});check('new_old_new_order_exact',bykey(nr)==bykey(nr2));check('final_aliases_and_bytecode_restored',sys.path==paths and sys.dont_write_bytecode==bytecode and all(sys.modules.get(k)is v for k,v in aliases.items()))
 # Save compact final feature file; large proof packet already in single checkpoint, not duplicated.
 sink.write_bytes('feature_rows_ARTIFICIAL.json',(json.dumps([asdict(r)for r in rows],default=str,ensure_ascii=False,separators=(',',':'))+'\n').encode())
 result=dict(status='EXECUTOR_PASS_NEW80_UNIFIED_ARTIFICIAL_API',PID=os.getpid(),exit_code=0,checks=checks,sources=80,rows=458,states=dict(Counter(r.value_status for r in rows)),kinds=dict(Counter(r.value_kind for r in rows)),input_rows=receipt['input_rows'],input_bytes=receipt['input_bytes'],loader_calls=1,actual_component_field_comparisons=count,native_reference_months=121,old447_full_replays=0,old_representative_rows=8,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_paid_or_oldrealvalue_trace_dependencywindow_Beta_result_reads=0,new_math_count=0,effects=0)
 sink.write_json('result.json',result);sink.write_json('open_audit.json',[dict(path=p,writing=w,open_events=n)for (p,w),n in list(events.items())]);print('PASS_B30',len(checks),os.getpid(),len(rows),sink.used())
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise
