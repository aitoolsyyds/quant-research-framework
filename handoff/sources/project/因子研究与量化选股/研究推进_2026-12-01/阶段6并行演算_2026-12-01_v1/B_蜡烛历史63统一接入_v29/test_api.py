from pathlib import Path
from dataclasses import asdict
from copy import deepcopy
from decimal import Decimal,localcontext
from collections import Counter
from fractions import Fraction
import api,json,sys,os,time,resource,traceback
H=Path(__file__).resolve().parent;N=H.parent;OUT=H/'artificial_run1';OUT.mkdir(exist_ok=False);checks=[];events=[];start=time.monotonic()
def ref(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=__import__('hashlib').sha256(b).hexdigest())
def check(n,x):
 assert x,n;checks.append(n)
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes)):return
 p=Path(os.fsdecode(a[0])).resolve();w=isinstance(a[1],str)and any(z in a[1]for z in'wa+')or isinstance(a[2],int)and a[2]&3
 if p.name=='dependency_windows.json'or p.name in['incident_command_excerpt.txt','read_scope_incident.json']or p.is_relative_to(N)and p.suffix in['.parquet','.npz','.csv','.zip','.npy','.duckdb']:raise RuntimeError('FORBIDDEN_OLD_REAL_OR_INCIDENT_BODY')
 if w and p.is_relative_to(N)and not p.is_relative_to(OUT):raise RuntimeError('ONLY_OWN_RUN_WRITES')
 if p.is_relative_to(N):events.append(dict(path=str(p),writing=bool(w)))
sys.addaudithook(audit)
def reject(n,fn):
 try:fn()
 except(ValueError,KeyError,TypeError):checks.append(n);return
 raise AssertionError('NOT_REJECTED:'+n)
def features_bykey(rows):return{(x.source_id,x.security_id,x.period_id,x.component_id):asdict(x)for x in rows}
try:
 with api.isolated():
  cfx=api.module('_B29_PUBLIC_CANDLES',ref(N/'C_蜡烛61共享上下文_v41/fixtures.py'));dfx=api.module('_B29_PUBLIC_HISTORY',ref(N/'D_历史截面均秩与RD两项共享上下文_v38/artificial_fixtures.py'))
 candle=cfx.packet(cfx.columns(96));p=candle['ids'][0];p2='ARTIFICIAL:CANDLE_SECOND_NEW';more=[]
 for r in candle['rows']:
  rr=deepcopy(r);rr['security_id']=p2
  for field in rr['fields'].values():field['value']*=1.125;field['locator']=field['locator']+':SECOND'
  more.append(rr)
 candle['rows']+=more;candle['ids'].append(p2);candle['schedules']=[dict(period_id=candle['calendar'][t]['date'][:7].replace('-',''),index=t,signal_at=candle['calendar'][t]['ready_at'],output_ids=candle['ids'][:])for t in [59,95]]
 history=dfx.fixture('RD');pack=dict(CANDLE61=candle,HISTORICAL_CS2=history);headers={k:dict(origin='ARTIFICIAL',dto='C41_DAILY_OHLC_CANDLES'if k=='CANDLE61'else'D38_ARY_HISTORICAL_REFERENCE_COHORTS')for k in pack};R=api.Registry();calls=[R.request(s)for s in R.data['records']];loads=[];before=api.canon(pack);aliases={k:sys.modules.get(k)for k in api.ALIASES};paths=sys.path[:]
 rows,receipt=api.calculate_supplied(calls,lane='NEW63',context_headers=headers,load_payload=lambda:(loads.append(1)or pack));check('actual63_sources',len({r.source_id for r in rows})==63);check('one_loader_and_untouched_input',loads==[1]and api.canon(pack)==before);check('complete268_keys',len(rows)==receipt['expected_keys']==receipt['actual_keys']==268 and len(features_bykey(rows))==268);check('shared_historical_context_used',receipt['shared_historical_context']and receipt['shared_memo_counts']['RDcohort']>0);check('types_by_source_not_None',all(r.value_kind==('integer'if R.data['records'][r.source_id]['lane']=='CANDLE61'else'decimal')for r in rows));check('no_scores_and_alias_restore',all(r.direction is None for r in rows)and sys.path==paths and all(sys.modules.get(k)is v for k,v in aliases.items()))
 # All final API fields follow the current actual component return, not historical answers.
 comparisons=0;targets={}
 for sid,out in receipt['component_diagnostics'].items():
  for rr in out['rows']:
   component=rr['component_id']if R.data['records'][sid]['lane']=='CANDLE61'else sid.split(':')[-1];targets[sid,rr['security_id'],rr['period_id'],component]=rr
 for f in rows:
  rr=targets[f.source_id,f.security_id,f.period_id,f.component_id]
  if f.value_kind=='integer':check('integer_exact:'+f.evidence_ref,f.raw_value==rr['raw']and(f.raw_value is None or type(f.raw_value)is int));comparisons+=1
  else:
   expected=None if rr['raw_value']is None else Decimal(rr['raw_value']);check('decimal_tuple_exact:'+f.evidence_ref,f.raw_value is None if expected is None else type(f.raw_value)is Decimal and f.raw_value.as_tuple()==expected.as_tuple());comparisons+=1
  check('clock_exact:'+f.evidence_ref,f.signal_available_at==rr['signal_available_at']and f.latest_input_available_at==rr['latest_input_available_at']);comparisons+=2
 # Literal historical ordinal: tied growth within parity sorts by numeric ID; all5 annual ranks same.
 for f in rows:
  j=int(f.security_id.split(':')[1])if f.source_id.startswith('OSAP:2026.10:MeanRank')or f.source_id.endswith(':RDAbility')else None
  if f.source_id.endswith(':MeanRankRevGrowth'):
   expected=j//2 if j%2==0 else 3+(j+1)//2;check('literal_ordinal_rank:'+f.security_id+f.period_id,f.raw_value==Decimal(expected))
  if f.source_id.endswith(':RDAbility')and j>=5:
   with localcontext()as ctx:ctx.prec=80;error=abs(f.raw_value-Decimal(1 if j%2 else 2))
   check('literal_RD_linear_slope:'+f.security_id+f.period_id,error<=Decimal('1e-60'))
 # Exact public engulfing codes, original ABI integer declaration.
 engulf=next(s for s in R.data['records']if s.endswith('CDLENGULFING'));q=R.request(engulf)
 for equal,bear,want in [(False,False,100),(True,False,80),(False,True,-100)]:
  dto=cfx.packet(cfx.engulf(equal=equal,bear=bear));rr,_=api.calculate_supplied([q],lane='NEW63',context_headers={'CANDLE61':headers['CANDLE61']},load_payload=lambda dto=dto:{'CANDLE61':dto});check('literal_engulf:'+str(want),len(rr)==1 and rr[0].raw_value==want and type(rr[0].raw_value)is int)
 bad=deepcopy(candle);last=95
 for r in bad['rows']:
  if r['security_id']==p and r['index']==last:r['fields']['close']['available_at']='2099-01-01T00:00:00Z'
 rr,_=api.calculate_supplied([q],lane='NEW63',context_headers={'CANDLE61':headers['CANDLE61']},load_payload=lambda:{'CANDLE61':bad});check('future_candle_clock_local_HELD',any(r.security_id==p and r.value_status=='HELD'and r.raw_value is None for r in rr)and all(r.value_status=='FINITE'for r in rr if r.security_id==p2))
 badh=deepcopy(history);badh['snapshots'][-1]['pool']['complete']=False;hq=R.request('OSAP:2026.10:MeanRankRevGrowth');rr,_=api.calculate_supplied([hq],lane='NEW63',context_headers={'HISTORICAL_CS2':headers['HISTORICAL_CS2']},load_payload=lambda:{'HISTORICAL_CS2':badh});check('incomplete_historical_pool_HELD',all(r.value_status=='HELD'and r.raw_value is None for r in rr if r.period_id=='202112'))
 nullh=deepcopy(history)
 for snapshot in nullh['snapshots']:
  for r in snapshot['histories']['ARTIFICIAL:1']['facts']:r['cells']['revenueusd']['state']='SOURCE_NULL';r['cells']['revenueusd']['value']=None
 rr,_=api.calculate_supplied([hq],lane='NEW63',context_headers={'HISTORICAL_CS2':headers['HISTORICAL_CS2']},load_payload=lambda:{'HISTORICAL_CS2':nullh});check('legitimate_None_not_zero_decimal',all(r.value_kind=='decimal'and r.raw_value is None and r.value_status=='SOURCE_NULL'for r in rr if r.security_id=='ARTIFICIAL:1'))
 # Old shallow request alias: reproduce corruption, but fresh old calculator still denies before loader.
 with api.isolated():old=api.module('_B29_UNPATCHED_B27',R.data['base_api'])
 reg=old.Registry();oq=reg.request('TALIB::SMA');oq['component_request']['parameters']['optInTimePeriod']=999;check('old_registry_nested_alias_reproduced',reg.request('TALIB::SMA')['component_request']['parameters']['optInTimePeriod']==999);denied=[]
 reject('old_fresh_calculator_still_rejects_tamper',lambda:old.calculate_135_supplied([oq],context_headers={},load_payload=lambda:denied.append(1)));check('old_mutation_was_not_loader_bypass',denied==[])
 safe=api.Registry135();fresh=safe.request('TALIB::SMA');frozen=deepcopy(fresh);fresh['component_request']['parameters']['optInTimePeriod']=999;fresh['roles'].clear();fresh['components'].append('BAD');check('new_same_registry_deepcopy_isolation',safe.request('TALIB::SMA')==frozen);nested=R.request(engulf);nested['component_request']['parameters']['BAD']=1;check('new63_request_deepcopy',R.request(engulf)!=nested)
 # Keep existing135/249 scope; small representatives after new63 only.
 with api.isolated():
  b27=api.base();base26=b27.base();base24=base26.base();old21=base24.patched21();meta=old21.Registry().data;fxref=next(v for v in [] )if False else None
  # Existing public finite fixture, imported through its original loader (exact public source only).
  f=old21.module('_B29_C39_PUBLIC_FIXTURE',dict(path=str(N/'C_有限窗口135共享上下文_v39/fixtures.py'),**{k:v for k,v in ref(N/'C_有限窗口135共享上下文_v39/fixtures.py').items()if k!='path'}));finite=f.fixture(36)
 finite_header=dict(origin='ARTIFICIAL',input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute');fq=api.Registry135().request('TALIB::SMA');a,_=api.calculate_supplied([fq],lane='FINITE135',context_headers=finite_header,load_payload=lambda:finite)
 with api.isolated():
  sys.path.insert(0,str(N/'C_横截面34共享上下文_v36'));csfx=api.module('_B29_PUBLIC_CS_FIXTURE',ref(N/'C_横截面34共享上下文_v36/artificial_fixtures.py'));cs=csfx.fixture(nids=4,nperiods=260)
 cq=api.Registry39().request('FORMULAIC101:033');cr,_=api.calculate_supplied([cq],lane='CS_RF39',context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:{'CS_DAILY':cs});check('old39_daily_protocol_preserved',len(cr)==8 and all(r.period_convention=='YYYY-MM-DD'and type(r.original_definition_version)is str for r in cr));a2,_=api.calculate_supplied([fq],lane='FINITE135',context_headers=finite_header,load_payload=lambda:finite);check('finite_after_history_candle_CS_order_same',features_bykey(a)==features_bykey(a2));check('all_final_aliases_restored',sys.path==paths and all(sys.modules.get(k)is v for k,v in aliases.items()))
 writer=api.module('_B29_OUTPUTROOT',ref(N/'B_阶段6统一调用_v18/output_handling.py'));sink=writer.OutputRoot(OUT,16*1024*1024);sink.write_bytes('feature_rows_ARTIFICIAL.json',(json.dumps([asdict(x)for x in rows],default=str,ensure_ascii=False,separators=(',',':'))+'\n').encode());sink.write_json('component_receipt_ARTIFICIAL.json',receipt)
 result=dict(status='EXECUTOR_PASS_NEW63_ARTIFICIAL_API_WITH_REQUEST_DEEPCOPY',PID=os.getpid(),exit_code=0,checks=checks,source_count=63,rows=len(rows),states=dict(Counter(r.value_status for r in rows)),kinds=dict(Counter(r.value_kind for r in rows)),input_rows=receipt['input_rows'],input_bytes=receipt['input_bytes'],loader_calls=1,actual_component_comparisons=comparisons,old384_full_replays=0,cross_old_representative_rows=12,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,REAL_paid_oldrealvalue_trace_dependencywindow_Beta_reads=0,new_math_count=0,effects=0)
 sink.write_json('result.json',result);sink.write_json('open_audit.json',events);print('PASS_B29',len(checks),os.getpid(),len(rows),sink.used())
except BaseException:
 (OUT/'failure.txt').write_text(traceback.format_exc());(OUT/'checks_completed.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n');raise
