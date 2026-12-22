"""Isolated source-component group; metadata guards before artificial packet hash/decode."""
import os
for k in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[k]='2'
from pathlib import Path
from datetime import datetime,date
from dataclasses import asdict
from decimal import Decimal
from fractions import Fraction
import json,sys,hashlib,time,resource,math
from api import H,Registry,canonical
from new8_dispatch import preflight,month_clock,next_clock
import new8_components as comp
from worker_binding import current_worker
worker=current_worker('_B15_exact_numeric_row_worker')
start=time.monotonic();q=json.load(sys.stdin);r=Registry(q['registry']);routes,m,out,guard=preflight(q['calls'],q['scope'],q['input_manifest'],q['execution'],r);scope=q['scope'];group=scope['component_group'];score=datetime.fromisoformat(scope['signal_at']);p=Path(m['packet']['path']);raw=p.read_bytes();assert len(raw)==m['packet']['bytes']and hashlib.sha256(raw).hexdigest()==m['packet']['sha256'];ctx=json.loads(raw)
sys.stderr.write(json.dumps(dict(event='ARTIFICIAL_PACKET_SHA_DECODE_COMPLETED',bytes=len(raw),file=str(p)))+'\n')
if ctx.get('origin')!='ARTIFICIAL':raise ValueError('ARTIFICIAL_PACKET_ONLY')
source_ids=[t['_sid']for t in routes];answers=[];proofs=[]
def emit(t,security,value,state,unit,component,available,extra=None):
 answers.append(worker.row(t,dict(version=t['engineering_version'],period=scope['period_id'],score_at=scope['signal_at'],availability_basis='ARTIFICIAL_PREPARED_SOURCE_MODEL_ONLY',availability_model_id='DECLARED_ARTIFICIAL_COMPONENT_CONTEXT'),security,value,state,()if value is not None else(state,),available,component=component,unit=unit));proofs.append(dict(source_id=t['_sid'],security_id=security,component=component,evidence=extra))
if group=='HT_MAMA_SHARED_FULL_STATE_V19':
 if set(ctx)!={'origin','security_id','seed_start','dates','close','observed','field_masks','assumed_available_at','actual_published_at','unit','calendar_model'}or not ctx['security_id'].startswith('ARTIFICIAL:')or ctx['unit']!='USD_PER_FIXED_SNAPSHOT_SPLIT_SHARE':raise ValueError('EXACT_ARTIFICIAL_HT_FIELDS_UNIT')
 if any(rt['registered_seed_start']!=ctx['seed_start']for rt in routes):raise ValueError('HT_REGISTERED_CALL_SEED_MISMATCH')
 n=len(ctx['close']);assert n==m['rows']==len(ctx['dates'])==len(ctx['observed'])==len(ctx['field_masks'])==len(ctx['assumed_available_at']);assert ctx['dates']==sorted(set(ctx['dates']))and ctx['dates'][0]==ctx['seed_start']and ctx['seed_start']in ['1997-12-31','2018-01-02'];assert ctx['actual_published_at']is None
 if ctx['calendar_model']!='ARTIFICIAL_WEEKDAY_GRID_ONLY'or ctx['dates'][-1][:7].replace('-','')!=scope['period_id']:raise ValueError('DECLARED_ARTIFICIAL_CALENDAR_ENDPOINT')
 from datetime import timedelta
 day=date.fromisoformat(ctx['seed_start']);end=date.fromisoformat(ctx['dates'][-1]);expected_dates=[]
 while day<=end:
  if day.weekday()<5 and str(day)not in scope['clock_profile']['closed_dates']:expected_dates.append(str(day))
  day+=timedelta(days=1)
 if ctx['dates']!=expected_dates:raise ValueError('NO_COMPRESSED_ARTIFICIAL_PREFIX_CALENDAR')
 ats=[datetime.fromisoformat(x)for x in ctx['assumed_available_at']]
 if ats!=[next_clock(date.fromisoformat(day),scope['clock_profile'])for day in ctx['dates']]:raise ValueError('HT_INPUT_MODEL_CLOCK_MISMATCH')
 assert all(x.tzinfo is not None and x<=score for x in ats)
 valid=all(type(v)is bool and v for v in ctx['observed'])and all(type(v)is int and not v&776 for v in ctx['field_masks']);z=comp.ht_components(ctx['close']if valid else[None],source_ids)
 for t in routes:
  sid=t['_sid'];record=z[sid];outputs=next(c['scope_profile']['outputs']for c in json.loads((H/'new8_contracts'/(group+'.json')).read_text())['records']if c['source_id']==sid);parts=record['components']
  for j,label in enumerate(outputs):
   part=parts[j]if parts else dict(raw=None,status=record['state']);unit='USD_PER_FIXED_SNAPSHOT_SPLIT_SHARE'if sid=='TALIB::MAMA'else'degrees'if sid=='TALIB::HT_DCPHASE'else'dimensionless';emit(t,ctx['security_id'],part['raw'],part['status'],unit,label,max(ats),part)
elif group=='D26_SHARED_MONTHLY_TARGET_CONTEXT':
 if set(ctx)!={'origin','rows','targets','month'}or len(ctx['rows'])!=m['rows']:raise ValueError('EXACT_ARTIFICIAL_MONTHLY_CONTEXT')
 if len(set(ctx['targets']))!=len(ctx['targets'])or any(type(v)is not int or v<1 for v in ctx['targets']):raise ValueError('EXACT_ARTIFICIAL_NATIVE_KEYS')
 if ctx['month'].replace('-','')!=scope['period_id']:raise ValueError('MONTHLY_PERIOD_CONTEXT_MATCH')
 rows=[]
 for rr in ctx['rows']:
  rr=dict(rr);rr['vendor_history_origin']=date.fromisoformat(rr['vendor_history_origin']);rr['assumed_available_at']=datetime.fromisoformat(rr['assumed_available_at'])
  if rr['assumed_available_at']>score or rr['assumed_available_at']!=month_clock(rr['month'].replace('-',''),scope['clock_profile']):raise ValueError('MONTHLY_INPUT_MODEL_CLOCK_MISMATCH_OR_FUTURE')
  rows.append(rr)
 z=comp.monthly_components(rows,ctx['targets'],ctx['month'],score)
 for t in routes:
  for item in z[t['_sid']]:
   at=item.get('latest_input_assumed_available_at',item.get('assumed_available_at'));at=datetime.fromisoformat(at)if isinstance(at,str)else at;emit(t,'ARTIFICIAL:'+str(item['permaticker']),item['value'],item['status'],'vendor_observed_month_count'if t['_sid'].endswith(':FirmAge')else'dimensionless_native_price_index_momentum',t['_sid'].split(':')[-1],at,item)
elif group=='D24_SHARED_NATIVE_COHORT_INDEX':
 if set(ctx)!={'origin','vintages','pools','clock_by_month'}or sum(len(v)for v in ctx['vintages'].values())!=m['rows']:raise ValueError('EXACT_ARTIFICIAL_FISCAL_COHORT_CONTEXT')
 folder=comp.N/'D_收入研发真实计算runner_v24';sys.path.insert(0,str(folder));index_module=comp.load('_B15_original_prepared_index',folder/'prepared_index.py')
 class ArtificialNormalizedIndex(index_module.PreparedIndex):
  def __init__(self,data):self.data=data;self.special={};self.selection_calls=0
 index=ArtificialNormalizedIndex(ctx['vintages'])
 for sid,records in index.data.items():
  if not sid.startswith('ARTIFICIAL:')or not sid.split(':')[1].isascii()or not sid.split(':')[1].isdecimal():raise ValueError('ARTIFICIAL_NATIVE_COHORT_ID')
  for record in records:
   if record['security_id']!=sid or record['dimension']!='ARY'or record['field']not in ['revenue','revenueusd','rnd']:raise ValueError('EXACT_FISCAL_ROLE')
   if record['value']is not None:
    if type(record['value'])is not str or len(record['value'])>160:raise ValueError('EXACT_BOUNDED_DECIMAL_STRING')
    number=Decimal(record['value'])
    if not number.is_finite()or len(number.as_tuple().digits)>76 or abs(number.as_tuple().exponent)>76:raise ValueError('EXACT_DECIMAL256_ARTIFICIAL_INPUT_DOMAIN')
 required_labels={'201412','201512','201612','201712','201812','201912'}|{f'2020{mo:02d}'for mo in range(1,13)}
 if set(ctx['pools'])!=required_labels:raise ValueError('EXACT_D24_HISTORICAL_POOLS_REQUIRED')
 required_indices={int(label[:4])*12+int(label[4:])-1 for label in required_labels};clocks={int(k):v for k,v in ctx['clock_by_month'].items()}
 if set(clocks)!=required_indices:raise ValueError('EXACT_D24_HISTORICAL_CLOCK_KEYS')
 for mm,at in clocks.items():
  year,mo=divmod(mm,12);expected=month_clock(f'{year:04d}{mo+1:02d}',scope['clock_profile'])
  if datetime.fromisoformat(at)!=expected or expected>score:raise ValueError('D24_HISTORICAL_MODEL_CLOCK_MISMATCH_OR_FUTURE')
 for pool in ctx['pools'].values():
  if len(pool)!=len(set(pool)):raise ValueError('DUPLICATE_D24_POOL_ID')
 def clock(m):
  at=clocks[m]
  if datetime.fromisoformat(at)>score:raise ValueError('MODEL_CLOCK_AFTER_SIGNAL')
  return at
 z=comp.fiscal_components(index,{k:set(v)for k,v in ctx['pools'].items()},clock)
 for t in routes:
  for item in z[t['_sid']]:
   value=item['value'];state=item['state'];emit(t,item['security_id'],value,state,'weightedordinalrank'if t['_sid'].endswith('MeanRankRevGrowth')else'log-sales-growth perlogRDintensity slope',t['_sid'].split(':')[-1],item['latest_input_available_at'],item)
else:raise ValueError('UNKNOWN_NEW8_GROUP')
expected=set()
for route in routes:
 sid=route['_sid']
 if group=='HT_MAMA_SHARED_FULL_STATE_V19':
  entry=next(c for c in json.loads((H/'new8_contracts'/(group+'.json')).read_text())['records']if c['source_id']==sid);expected.update((sid,ctx['security_id'],scope['period_id'],label)for label in entry['scope_profile']['outputs'])
 else:
  securities=['ARTIFICIAL:'+str(i)for i in ctx['targets']]if group=='D26_SHARED_MONTHLY_TARGET_CONTEXT'else ctx['pools']['202012'];expected.update((sid,security,scope['period_id'],sid.split(':')[-1])for security in securities)
keys=[(a['source_id'],a['security_id'],a['period_id'],a['component_id'])for a in answers];assert len(keys)==len(set(keys))and set(keys)==expected,'EXACT_NEW8_EXPECTED_OUTPUT_KEYS';receipt=dict(status='ARTIFICIAL_NEW8_COMPONENT_SMOKE_NOT_REAL_INTEGRATION_ACCEPTANCE',PID=os.getpid(),group=group,guards=guard,rows=len(answers),keys=keys,packet_opens=1,packet_file_bytes=len(raw),decoded_rows=m['rows'],paid_body_reads=0,actual_worker_file=str(Path(__file__).resolve()),proofs=proofs,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,limits='D24 artificial prepared-vintage provider only; real must construct original PreparedIndex with notices/maxclock pipeline; not approved real')
print(json.dumps(dict(rows=answers,receipt=receipt),default=str,ensure_ascii=False,allow_nan=False))
