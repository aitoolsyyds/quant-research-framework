"""Gated long-history extension. Reuse frozen B47 exact oracle; never import A math."""
from pathlib import Path
from datetime import datetime
from collections import defaultdict
import argparse,csv,hashlib,importlib.util,json,math,os,resource,sys,time
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;A=H.parent/'A_市场66与月窗组件_v8'
N=A/'long_seasonal_numeric_v1';I=A/'long_seasonal_input_v1'
B47=H.parent/'B_月度47项独立审查_v1/recompute.py'
def load(p):return json.loads(Path(p).read_text())
def ref(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def write(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def main():
 arg=argparse.ArgumentParser();arg.add_argument('--input-acceptance',required=True);args=arg.parse_args()
 receipt=Path(args.input_acceptance);accepted=load(receipt)
 assert 'CONTROLLER'in accepted.get('status','')and 'ACCEPT'in accepted.get('status',''),'INPUT_CONTROLLER_ACCEPTANCE_REQUIRED'
 start=time.monotonic();before={str(p):ref(p)for q in [I,N]for p in q.iterdir()if p.is_file()}
 manifests=[]
 for q in [I,N]:
  assert ref(q/'delivery_manifest.json')==load(q/'DELIVERY_READY.json')['manifest'];m=load(q/'delivery_manifest.json')
  for b in m['files']:assert ref(b['path'])==b
  manifests.append(len(m['files']))
 c=load(N/'contract.json');assert c['native_security_id']==197642 and len(c['scope_register'])==11
 assert ref(c['packet']['path'])==c['packet']
 spec=importlib.util.spec_from_file_location('B47_frozen_independent_math',B47);b=importlib.util.module_from_spec(spec);spec.loader.exec_module(b)
 pa.set_cpu_count(2);cols=['native_security_id','session_date','closeadj','field_issue_mask','source_observation_present','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
 tab=pq.read_table(c['packet']['path'],columns=cols);rows=tab.to_pylist();assert len(rows)==5789
 with Path(c['calendar']['path']).open()as f:calendar=[str(r['session_date'])[:10]for r in csv.DictReader(f)]
 calendar=[d for d in calendar if '1997-12-31'<=d<=c['endpoint']]
 assert [str(r['session_date'])[:10]for r in rows]==calendar and len(calendar)==len(set(calendar))==5789
 score=datetime.fromisoformat(c['score_at']);groups=defaultdict(list)
 for r in rows:
  assert r['native_security_id']==197642 and r['source_observation_present']
  assert r['closeadj']is not None and math.isfinite(r['closeadj'])and r['closeadj']>0
  assert r['field_issue_mask']is not None and not int(r['field_issue_mask'])&800
  assert r['assumed_available_at']is not None and r['assumed_available_at'].tzinfo is not None and r['assumed_available_at']<=score
  assert r['published_at']is None and r['available_at']is None and r['parquet_physical_ordinal']is not None
  groups[str(r['session_date'])[:7]].append(r)
 months=[];actualmonths=load(N/'monthly_input_lineage.json')['rows'];assert len(actualmonths)==277
 for name,rr in sorted(groups.items()):
  r=rr[-1];price=r['closeadj'];ret=price/months[-1]['price']-1 if months else None
  out=dict(month=name,price=price,ret=ret,ordinal=r['parquet_physical_ordinal'],at=r['assumed_available_at'],date=str(r['session_date'])[:10],observed_sessions=len(rr))
  old=actualmonths[len(months)];assert old['month']==name and old['price']==price and old['ret']==ret
  assert old['exact_endpoint_source']['parquet_physical_ordinal']==out['ordinal']and str(old['exact_endpoint_source']['session_date'])[:10]==out['date']
  assert datetime.fromisoformat(old['exact_endpoint_source']['assumed_available_at'])==out['at']
  assert old['observed_rows_in_month']==old['grid_session_rows']==len(rr)
  months.append(out)
 assert [b.mm(x['month'])for x in months]==list(range(b.mm('1997-12'),b.mm('2020-12')+1))
 actual={r['source_id']:r for r in load(N/'raw_results.json')};answers=[]
 for entry in c['scope_register']:
  sid=entry['source_id'];parent=load(entry['parent_contract']['path'])
  parentrow=next(s for s in parent['source_scope']if s['source_id']==sid)
  assert parentrow==entry['source_spec']
  if sid.startswith('JKP'):
   own=b.jkp_spec(sid);assert all(entry['source_spec']['parameters'][k]==v for k,v in own.items())
   want,status,needed=b.jkp_answer(months,own)
   used=[months[k]['month']for k in needed];assert actual[sid]['details']['return_months']==used
   assert actual[sid]['details']['fixed_denominator']==(len(own['annual_lags'])if own['part']=='an'else len(own['all_lags'])-len(own['annual_lags']))
   required=needed
  else:
   own=b.osap_spec(sid);assert all(entry['source_spec'][k]==v for k,v in own.items())
   want,status,states=b.osap_answer(months,own);required=[len(months)-1-lag for lag in own['lags']]
   selected=actual[sid]['details']['selected'];assert [x[0]for x in selected]==own['lags']and [x[2]for x in selected]==states
  assert status==actual[sid]['status']=='VALID'and want is not None
  assert b.close(actual[sid]['raw'],want)and actual[sid]['Fraction_oracle']==str(want)
  deps=sorted({idx for k in required for idx in [k,k-1]if idx>=0})
  maximum=max(months[k]['at']for k in deps);assert maximum<=score
  answers.append(dict(source_id=sid,native=197642,status=status,exact_rational=str(want),required_return_months=[months[k]['month']for k in required],dependency_months=[months[k]['month']for k in deps],dependency_ordinals=[months[k]['ordinal']for k in deps],max_dependency_assumed_at=maximum,score_at=score,actual_published_available=None,match=True))
 after={str(p):ref(p)for q in [I,N]for p in q.iterdir()if p.is_file()};assert before==after
 for n,x in [('bindings_before.json',before),('bindings_after.json',after),('monthly_endpoint_checks.json',months),('independent_11_answers.json',answers)]:write(n,x)
 result=dict(status='PASS_LONG11_SCOPED_NUMERICS_AFTER_ROOT_INPUT_ACCEPTANCE',input_acceptance=ref(receipt),reused_B47=ref(B47),native_security_id=197642,configurations=11,finite_source_IDs=11,monthly_slots=277,observed_daily_sessions=5789,manifest_files=manifests,cache=ref(c['packet']['path']),cache_reads=1,decoded_rows=5789,Arrow_bytes=tab.nbytes,original_source_RG_reads=0,old94086packet_reads=0,A_math_imports=0,external_calls=0,effects=0,PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,exit=0)
 write('result.json',result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
