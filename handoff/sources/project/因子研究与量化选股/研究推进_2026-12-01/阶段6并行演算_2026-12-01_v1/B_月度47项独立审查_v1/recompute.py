"""Independent monthly endpoint selector and exact arithmetic; no A math imports."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
from datetime import datetime
from collections import defaultdict,Counter
import hashlib,json,math,os,re,resource,sys,time
import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent;A=H.parent/'A_市场66与月窗组件_v8'
J=A/'JKP31_monthly_price_index_components_v1';O=A/'OSAP16_monthly_operator_components_v1'
def load(p):return json.loads(Path(p).read_text())
def ref(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def write(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def mm(s):return int(s[:4])*12+int(s[5:7])-1
def key(n):return f'{n//12:04d}-{n%12+1:02d}'
def exacttext(v):return str(v)if v is not None else None
def close(a,b):
 if a is None or b is None:return a is None and b is None
 with localcontext()as ctx:
  ctx.prec=100;want=D(b.numerator)/D(b.denominator)if isinstance(b,F)else D(b);return abs(D.from_float(a)-want)<=D('1e-12')+D('1e-10')*abs(want)

def jkp_spec(sid):
 name=sid.split(':')[-1]
 if name.startswith('ret_'):
  j,i=map(int,name.split('_')[1:]);return dict(kind='RET_RI_RATIO',i=i,j=j,minimum_count=j+1)
 s,e,part=re.fullmatch(r'seas_(\d+)_(\d+)(an|na)',name).groups();s,e=int(s),int(e)
 return dict(kind='SEASONAL_SUM',s=s,e=e,part=part,all_lags=list(range(12*(s-1),12*e)),annual_lags=list(range(12*s-1,12*e,12)),minimum_count=12*e)

def jkp_answer(months,spec):
 n=len(months);t=n-1
 if n<spec['minimum_count']:return None,'INSUFFICIENT_MONTH_COUNT',[]
 if spec['kind']=='RET_RI_RATIO':
  i,j=spec['i'],spec['j'];needed=list(range(t-j+1,t-i+1))
  if any(months[k]['ret']is None for k in needed)or months[t-i]['ret']is None:return None,'MISSING_REQUIRED_MONTHLY_RETURN',[]
  return F(months[t-i]['price'])/F(months[t-j]['price'])-1,'VALID',needed
 needed=[t-l for l in (spec['annual_lags']if spec['part']=='an'else spec['all_lags'])]
 if any(months[k]['ret']is None for k in needed):return None,'MISSING_REQUIRED_MONTHLY_RETURN',[]
 # Nonannual direct disjoint sum is independent of producer sum(all)-sum(annual).
 lags=spec['annual_lags']if spec['part']=='an'else sorted(set(spec['all_lags'])-set(spec['annual_lags']))
 return sum((F(months[t-l]['ret'])for l in lags),F(0))/len(lags),'VALID',needed

def osap_spec(sid):
 name=sid.split(':')[-1];fixed={'Mom12m':list(range(1,12)),'Mom6m':list(range(1,6)),'IntMom':list(range(7,13)),'LRreversal':list(range(13,37)),'MRreversal':list(range(13,19)),'Mom12mOffSeason':list(range(1,11)),'STreversal':[0],'MomSeasonShort':[11]}
 if name in fixed:lags=fixed[name]
 else:
  bounds={'MomOffSeason':(12,60),'MomOffSeason06YrPlus':(60,120),'MomOffSeason11YrPlus':(120,180),'MomOffSeason16YrPlus':(180,240),'MomSeason':(23,60),'MomSeason06YrPlus':(71,120),'MomSeason11YrPlus':(131,180),'MomSeason16YrPlus':(191,240)}
  start,end=bounds[name];lags=[l for l in range(start,end)if (l+1)%12!=0]if name.startswith('MomOff')else list(range(start,end,12))
 kind='COMPOUND'if name in ['Mom12m','Mom6m','IntMom','LRreversal','MRreversal']else'SINGLE'if name in ['STreversal','MomSeasonShort']else'MEAN_SKIP_STRUCTURAL_MISSING'
 return dict(lags=lags,kind=kind,MR_all_original_missing_guard=name=='MRreversal')

def osap_answer(months,spec):
 t=len(months)-1;values=[];states=[]
 for lag in spec['lags']:
  k=t-lag
  if k<0:values.append(None);states.append('STRUCTURAL_PROJECT_BOUNDARY');continue
  m=months[k];state=m.get('operator_state','VALID'if m['ret']is not None else'UNKNOWN_RETURN');states.append(state)
  values.append(F(0)if state=='PROVED_SOURCE_NULL'else F(m['ret'])if m['ret']is not None else None)
 if 'UNKNOWN_RETURN'in states:return None,'UNKNOWN_RETURN_INPUT_HOLD',states
 if spec['MR_all_original_missing_guard']and 'VALID'not in states:return None,'ALL_ORIGINAL_LAGS_MISSING',states
 valid=[v for v in values if v is not None]
 if spec['kind']=='COMPOUND':
  if len(valid)!=len(values):return None,'MISSING_REQUIRED_LAGS',states
  z=F(1)
  for v in values:z*=1+v
  return z-1,'VALID',states
 if spec['kind']=='SINGLE':return values[0],'VALID'if values[0]is not None else'MISSING_REQUIRED_LAGS',states
 return (sum(valid,F(0))/len(valid),'VALID',states)if valid else(None,'ALL_LAGS_STRUCTURALLY_MISSING',states)

def main():
 start=time.monotonic();pa.set_cpu_count(2)
 paths=[p for folder in [J,O] for p in folder.iterdir()if p.is_file()];before={str(p):ref(p)for p in paths};counts=[]
 for folder in [J,O]:
  assert ref(folder/'delivery_manifest.json')==load(folder/'DELIVERY_READY.json')['manifest'];manifest=load(folder/'delivery_manifest.json')
  for b in manifest['files']:assert ref(b['path'])==b
  counts.append(len(manifest['files']))
 jc,oc=load(J/'contract.json'),load(O/'contract.json');assert len(jc['source_scope'])==31 and len(oc['source_scope'])==16
 for item in jc['source_scope']:
  own=jkp_spec(item['source_id']);assert all(item['parameters'][k]==v for k,v in own.items())
 for item in oc['source_scope']:
  own=osap_spec(item['source_id']);assert all(item[k]==v for k,v in own.items());assert ref(item['source']['path'])==item['source']
 assert ref(jc['source']['path'])==jc['source'];cache=Path(jc['input_packet']['path']);assert ref(cache)==jc['input_packet']==oc['packet']
 declared=load(J/'monthly_input_lineage.json')['rows'];declared={(r['native_security_id'],r['month']):r for r in declared}
 cols=['native_security_id','session_date','closeadj','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
 tab=pq.read_table(cache,columns=cols);rows=tab.to_pylist();assert len(rows)==17367
 score=datetime.fromisoformat(jc['score_at']);monthly={};monthly_checks=[]
 for pid in jc['fixed_IDs']:
  grid=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(grid)==5789 and len({r['session_date']for r in grid})==5789
  buckets=defaultdict(list)
  for r in grid:buckets[str(r['session_date'])[:7]].append(r)
  first=min(mm(str(r['session_date']))for r in grid if r['source_observation_present']);months=[]
  for m in range(first,mm(jc['endpoint'])+1):
   mk=key(m);bucket=buckets[mk];r=bucket[-1];p=r['closeadj'];state='VALID_ENDPOINT'
   if not r['source_observation_present']:state='MISSING_EXACT_SESSION_ENDPOINT'
   elif p is None or not math.isfinite(p)or p<=0:state='INVALID_OR_UNKNOWN_PRICE_INDEX'
   elif r['field_issue_mask']is None or int(r['field_issue_mask'])&jc['quality_mask']:state='PURPOSE_MASK_HOLD'
   elif r['assumed_available_at']is None or r['assumed_available_at'].tzinfo is None or r['assumed_available_at']>score:state='ASSUMED_TIME_UNAVAILABLE'
   elif r['published_at']is not None or r['available_at']is not None:state='UNEXPECTED_ACTUAL_TIME_CLAIM'
   price=p if state=='VALID_ENDPOINT'else None;prev=months[-1]if months else None
   ret=price/prev['price']-1 if price is not None and prev and prev['price']is not None else None
   row=dict(month=mk,price=price,ret=ret,endpoint_state=state,at=r['assumed_available_at'],ordinal=r['parquet_physical_ordinal'])
   a=declared[pid,mk];assert a['price']==price and a['ret']==ret and a['endpoint_state']==state and a['month_count_from_project_source_start']==len(months)+1
   assert a['exact_endpoint_source']['parquet_physical_ordinal']==r['parquet_physical_ordinal'] and str(a['exact_endpoint_source']['session_date'])[:10]==str(r['session_date'])[:10]
   assert a['grid_session_rows']==len(bucket) and a['observed_rows_in_month']==sum(x['source_observation_present']for x in bucket)
   assert datetime.fromisoformat(a['exact_endpoint_source']['assumed_available_at'])==r['assumed_available_at'] if r['assumed_available_at']is not None else a['exact_endpoint_source']['assumed_available_at']is None
   assert a['original_source_NULL_proved']is False and a['not_a_wealth_return']is True
   monthly_checks.append(dict(native=pid,**row,match=True));months.append(row)
  monthly[pid]=months
 assert len(declared)==len(monthly_checks)
 answers=[];summaries=[]
 for lane,folder,contract in [('JKP',J,jc),('OSAP',O,oc)]:
  actual={(r['source_id'],r['native_security_id']):r for r in load(folder/'raw_results.json')};assert len(actual)==len(contract['source_scope'])*3
  for item in contract['source_scope']:
   sid=item['source_id'];status_counter=Counter();finiteids=[]
   for pid,months in monthly.items():
    if lane=='JKP':
     want,status,used=jkp_answer(months,jkp_spec(sid));dep={idx for k in used for idx in [k,k-1]if idx>=0}
     # JKP insufficient/NULL early exit emits no formula dependencies in this delivery.
    else:
     spec=osap_spec(sid);want,status,states=osap_answer(months,spec);t=len(months)-1;dep={idx for lag in spec['lags']for idx in [t-lag,t-lag-1]if idx>=0}
    a=actual[sid,pid];assert a['status']==status and close(a['raw'],want),(sid,pid,a['status'],status,a['raw'],want)
    if want is not None:assert a['Fraction_oracle']==str(want);finiteids.append(pid)
    dependency_months=sorted(months[k]['month']for k in dep);assert a['dependency_months']==dependency_months
    ats=[months[k]['at']for k in dep if months[k]['at']is not None and (lane=='OSAP'or months[k]['price']is not None)]
    expected_at=max(ats)if ats else None
    assert (datetime.fromisoformat(a['max_dependency_assumed_available'])if a['max_dependency_assumed_available']else None)==expected_at
    assert expected_at is None or expected_at<=score
    assert a['published_at']is None and a['available_at']is None
    status_counter[status]+=1
    answers.append(dict(lane=lane,source_id=sid,native=pid,status=status,exact_rational=exacttext(want),dependency_months=dependency_months,dependency_ordinals=[months[k]['ordinal']for k in sorted(dep)],max_assumed_at=expected_at,match=True))
   summaries.append(dict(source_id=sid,lane=lane,fixed_configurations=3,real_finite_cases=len(finiteids),finite_native_ids=finiteids,status_counts=dict(status_counter),no_finite_case=len(finiteids)==0))
 after={str(p):ref(p)for p in paths};assert before==after
 for name,data in [('bindings_before.json',before),('bindings_after.json',after),('monthly_endpoint_checks.json',monthly_checks),('independent_141_answers.json',answers),('per_ID_finite_summary.json',summaries)]:write(name,data)
 result={'status':'PASS_141_SCOPED_CONFIGURATIONS_NOT47_FINITE_DEFINITIONS','configurations':len(answers),'per_lane':{lane:dict(configurations=sum(x['lane']==lane for x in answers),finite=sum(x['lane']==lane and x['exact_rational']is not None for x in answers),finite_source_IDs=sum(x['lane']==lane and x['real_finite_cases']>0 for x in summaries))for lane in ['JKP','OSAP']},'source_IDs_with_any_real_finite_case':sum(x['real_finite_cases']>0 for x in summaries),'source_IDs_without_real_finite_case':[x['source_id']for x in summaries if x['no_finite_case']],'monthly_input_rows_checked':len(monthly_checks),'manifest_files':counts,'cache':ref(cache),'cache_decodes':1,'decoded_rows':17367,'projected_columns':cols,'Arrow_bytes':tab.nbytes,'original_source_table_reads':0,'A_math_imports':0,'external_calls':0,'effects':0,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'pid':os.getpid(),'python':sys.version,'exit':0}
 write('result.json',result);print(json.dumps(result,ensure_ascii=False))

if __name__=='__main__':main()
