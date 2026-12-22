"""Explicit prepare/compute/check phases; no scheduler, factor or rank calls."""
from pathlib import Path
from datetime import datetime
from collections import defaultdict,Counter
import argparse,json,gzip,hashlib,importlib.util
import oracle
HERE=Path(__file__).resolve().parent;BASE=HERE.parent

def pin(path):
 path=Path(path).resolve();h=hashlib.sha256()
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1048576),b''):h.update(block)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(ref):
 assert pin(ref['path'])==ref,('PIN_DRIFT',ref['path']);return Path(ref['path'])
def lines(ref):
 with gzip.open(checked(ref),'rt')as stream:
  for line in stream:yield json.loads(line)
def write(p,obj):
 with p.open('x')as f:json.dump(obj,f,ensure_ascii=False,allow_nan=False,default=str);f.write('\n')
 return pin(p)
def packed(p,rows):
 with p.open('xb')as raw:
  with gzip.GzipFile(fileobj=raw,mode='wb',mtime=0)as z:
   for row in rows:z.write((json.dumps(row,ensure_ascii=False,allow_nan=False,default=str)+'\n').encode())
 return pin(p)
def verify_release():
 for ref in doc(HERE/'RELEASE.json')['pins'].values():checked(ref)
def prepare(bucket,limit,folder):
 import pyarrow.parquet as pq
 full=doc(BASE/'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json')
 ownroot=doc(BASE/'fam_pre_rank_full_collection_v1/FINAL_ROOT_ACCEPTANCE.json')
 firmroot=doc(BASE/'firmage_real_context_v2/ROOT_ACCEPTANCE.json')
 assert full['buckets']==64 and ownroot['keys']==firmroot['keys']==489677
 integrity=doc(BASE/'other4_monthly_preparation_v1/EXISTING_PREFIX_INTEGRITY.json')
 bounds=next(r['month_bounds']for r in integrity['records']if r['bucket']==bucket)
 assert min(x[0]for x in bounds)=='1997-12' and max(x[1]for x in bounds)=='2020-12'
 rec=next(r for r in full['records']if r['bucket']==bucket);ready=doc(checked(rec['ready']))
 ownrec=next(r for r in ownroot['records']if r['bucket']==bucket)
 targets=[r for r in lines(ownrec['candidates'])if r['pre_filter_decision']=='PASS']
 targets.sort(key=lambda r:(r['month'],r['native']));total=len(targets);targets=targets[:limit]
 factready=doc(BASE/'firmage_real_context_v2/output/RESULT_READY.json')
 factref=next(r['pin']for r in factready['parts']if r['bucket']==bucket)
 assert factref in firmroot['partitions']
 facts={(r['native'],r['month']):r for r in lines(factref)}
 selected={r['native']for r in targets};by=defaultdict(list)
 for kind in ['prefix','monthly_extension']:
  path=checked(ready[kind])
  for row in pq.read_table(path,use_threads=False).to_pylist():
   if row['permaticker']in selected:by[row['permaticker']].append(row)
 bundles=[]
 for own in targets:
  n,T=own['native'],own['month'];fact=facts[n,T];signal=datetime.fromisoformat(own['signal_available_at'])
  assert n%64==bucket and fact['input_bundle']==rec['ready'] and fact['prefix_complete']is True
  assert fact['source_id']=='OSAP:2026.10:FirmAge' and fact['context_version']=='REAL_FIRMAGE_OWN_ELIGIBILITY_AND_COMPLETE_NATIVE_OBSERVATION_PREFIX_V2'
  assert fact['source_version']==own['source_version'] and fact['month']==T
  assert fact['signal_available_at']==own['signal_available_at']
  observed=sorted((r for r in by[n]if r['month']<=T),key=lambda r:r['month'])
  assert len(observed)==len({r['month']for r in observed})
  h=hashlib.sha256();origin=None;clock=None;lookup={}
  for count,row in enumerate(observed,1):
   if origin is None:origin=row['first_observed_date']
   assert type(row['vendor_observed_month_count'])is int and row['vendor_observed_month_count']==count and row['vendor_history_origin']==origin
   assert type(row['endpoint_source_row_id'])is int and row['endpoint_source_row_id']>=0
   at=datetime.fromisoformat(str(row['assumed_available_at']));assert at.tzinfo is not None and at<=signal
   clock=max(clock,at)if clock else at
   h.update(json.dumps([row['month'],row['endpoint_source_row_id'],count,str(row['first_observed_date']),str(row['assumed_available_at'])],separators=(',',':')).encode()+b'\n')
   # Source-presence row follows accepted A16 all-observed reader, not output eligibility.
   lookup[row['month']]=dict(row,source_observed_month_row=True)
  assert len(observed)==fact['observed_prefix_count'] and h.hexdigest()==fact['prefix_observation_sha256']
  assert fact['target_observation']=='OBSERVED' and lookup[T]['endpoint_source_row_id']==fact['target_input_ordinal']
  proofat=datetime.fromisoformat(fact['latest_input_available_at']);assert proofat<=signal and clock<=proofat
  prefix=dict(native=n,target_month=T,source_version=own['source_version'],snapshot_id=rec['ready']['sha256'],complete=True,lookup_complete=True,unique_native_months=True,row_retention='ALL_OBSERVED_NATIVE_MONTHS_NOT_OUTPUT_FILTERED',coverage_start_month='1997-12',coverage_end_month=T,prefix_asof_month=T,known_at=proofat.isoformat(),observed_count_through_target=len(observed),count_chain_verified=True,count_chain_known_at=proofat.isoformat(),prefix_observation_sha256=h.hexdigest(),current_fact_pin=factref,input_pins={k:ready[k]for k in ['prefix','monthly_extension']})
  bundles.append(dict(own=own,prefix=prefix,rows=[[lookup[L]]if L in lookup else[]for L in [oracle.lagmonth(T,j)for j in range(1,6)]]))
 # Expected is frozen before any gate import/output. Same input adapter, independent state logic.
 expected=[oracle.expected(x)for x in bundles]
 exp=write(folder/'EXPECTED.json',dict(cases=expected,gate_imported=False,gate_outputs_opened=False,formal_credit=0))
 inputs=packed(folder/'INPUTS.jsonl.gz',bundles)
 write(folder/'PREPARED.json',dict(bucket=bucket,selected=len(bundles),available_own_pass=total,limit=limit,expected=exp,inputs=inputs,input_ready=rec['ready'],fact=factref,own=ownrec['candidates'],final_factor_certified=False,formal_credit=0))
def compute(folder):
 prep=doc(folder/'PREPARED.json');checked(prep['expected']);checked(prep['inputs'])
 path=BASE/'fam_calendar_lag_gate_v1/lag_gate.py';spec=importlib.util.spec_from_file_location('frozen_lag_gate',path);gate=importlib.util.module_from_spec(spec);spec.loader.exec_module(gate)
 results=[]
 for b in lines(prep['inputs']):
  own=b['own'];ev=[gate.classify_lag(own['native'],own['month'],j,own['signal_available_at'],b['prefix'],rows)for j,rows in enumerate(b['rows'],1)]
  results.append(gate.aggregate(own,ev))
 output=packed(folder/'CANDIDATES.jsonl.gz',results)
 write(folder/'COMPUTED.json',dict(output=output,prepared=pin(folder/'PREPARED.json'),expected=prep['expected'],keys=len(results),formal_credit=0,final_factor_certified=False))
def check(folder):
 made=doc(folder/'COMPUTED.json');checked(made['prepared']);wants=doc(checked(made['expected']))['cases'];got=list(lines(made['output']));assert len(got)==len(wants)==made['keys']
 for r,w in zip(got,wants,strict=True):
  assert (r['native'],r['month'],r['state_candidate'])==(w['native'],w['month'],w['state_candidate'])
  assert [x['status']for x in r['all_five_lag_diagnostics']]==w['lag_statuses']
  assert r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0 and not r['final_factor_certified']
 write(folder/'CHECK.json',dict(status='CANDIDATE_STATE_AND_ALL_FIVE_LAGS_MATCH_INDEPENDENT_PREFROZEN_EXPECTED',keys=len(got),counts=dict(Counter(r['state_candidate']for r in got)),final_factor_certified=False,formal_credit=0,expected=made['expected'],output=made['output']))
def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['prepare','compute','check']);p.add_argument('--bucket',required=True,type=int);p.add_argument('--max-targets',type=int,default=100);p.add_argument('--run-id',required=True);a=p.parse_args()
 assert 0<=a.bucket<64 and 1<=a.max_targets<=20000 and a.run_id.replace('_','').replace('-','').isalnum()
 verify_release();folder=HERE/'runs'/a.run_id
 if a.phase=='prepare':folder.mkdir(parents=True,exist_ok=False);prepare(a.bucket,a.max_targets,folder)
 else:
  prep=doc(folder/'PREPARED.json');assert prep['bucket']==a.bucket and prep['limit']==a.max_targets
  (compute if a.phase=='compute'else check)(folder)
if __name__=='__main__':main()
