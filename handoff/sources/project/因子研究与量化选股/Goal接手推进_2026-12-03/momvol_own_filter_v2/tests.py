"""Synthetic integer/buffer fixtures only; never evaluate real target facts."""
from pathlib import Path
from datetime import datetime,timezone
from hashlib import sha256
import json,copy
import gate,oracle,interface as i
HERE=Path(__file__).resolve().parent;signal='2026-01-05T21:00:01+00:00'
def fact(n=9,m='2025-12',low=23):return dict(native=n,month=m,source_id='OSAP:2026.10:FirmAge',source_version=gate.old.SOURCE,context_version=gate.old.FIRMAGE,signal_available_at=signal,latest_input_available_at=signal,observed_prefix_count=low,prefix_complete=True,target_observation='OBSERVED')
def upper(f,first):
 u=None
 if first:
  y,m=map(int,f['month'].split('-'));a,b=map(int,first[:7].split('-'));u=max(0,12*(y-a)+m-b+1)
 return dict(native=f['native'],month=f['month'],source_version=gate.old.SOURCE,project_version=gate.old.PROJECT,upper=u,coverage_model_at=signal)
cases=[]
for low,first,n,want in [(24,None,9,'PENDING_REFERENCE'),(23,'2024-02-01',9,'SOURCE_NULL'),(23,'1997-12-31',9,'HELD'),(20,'2024-05-13',641563,'SOURCE_NULL'),(18,'2024-07-17',641950,'SOURCE_NULL'),(20,None,641563,'HELD'),(24,'2024-02-01',9,'HELD')]:
 f=fact(n=n,low=low);u=upper(f,first);got=gate.classify(f,fact_pin_verified=True,prefix_binding_verified=True,upper_proof=u,upper_binding_verified=True);expected=oracle.expected(low,first,f['month'],current_observed=True,prefix_verified=True,known_at=signal,cutoff=signal,upper_coverage_verified=True);assert got['state_candidate']==expected==want;assert got['qcut_calls']==got['momentum_calls']==got['return_zero_fill_calls']==got['formal_credit']==0 and not got['final_factor_certified'];cases.append([low,first,n,want])
f=fact(low=24);assert gate.classify(f,fact_pin_verified=True,prefix_binding_verified=True)['state_candidate']=='PENDING_REFERENCE'
for edit in [dict(latest_input_available_at='2026-01-06T21:00:00+00:00'),dict(signal_available_at='2026-01-05T21:00:01'),dict(source_version='drift'),dict(target_observation='CONFIRMED_NO_OBSERVATION')]:
 assert gate.classify(f|edit,fact_pin_verified=True,prefix_binding_verified=True)['state_candidate']=='HELD'
# Reproduce raw prefix digest from supplied admitted buffers. NULL/negative values do not remove a month.
rows=[]
for j in range(24):
 y,m=2019+j//12,j%12+1;rows.append(dict(permaticker=9,month=f'{y}-{m:02}',source_observed_month_row=True,first_observed_date=f'{y}-{m:02}-02',vendor_history_origin='2019-01-02',vendor_observed_month_count=j+1,assumed_available_at=datetime(y,m,28,21,tzinfo=timezone.utc),endpoint_source_row_id=j,close=None,volume=-1))
h=sha256()
for count,row in enumerate(rows,1):h.update(json.dumps([row['month'],row['endpoint_source_row_id'],count,str(row['first_observed_date']),str(row['assumed_available_at'])],separators=(',',':')).encode()+b'\n')
f=fact(m='2020-12',low=24)|dict(prefix_observation_sha256=h.hexdigest(),input_bundle={'test':'fixture'},target_input_ordinal=23,value=None,state='SOURCE_NULL',left_censored=True)
scope=dict(targets={'9':['2020-12']},clocks={'2020-12':signal},source_inputs={'monthly_input_ready':{'test':'fixture'}});origin=dict(native=9,first_project_source_date='2019-01-02',namespaces=[1],source_pins=[])
assert i.producer_case(f,rows,scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)['state_candidate']=='PENDING_REFERENCE'
assert i.oracle_case(f,rows,scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)['state_candidate']=='PENDING_REFERENCE'
assert i.producer_case(f,rows,scope,origin|dict(first_project_source_date=None),artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)['state_candidate']=='PENDING_REFERENCE'
def reject(call):
 try:call()
 except ValueError:return
 raise AssertionError('Invalid buffer admission accepted')
for altered in [rows+[rows[-1]], [r|dict(endpoint_source_namespace_id=2) if k==0 else r for k,r in enumerate(rows)]]:reject(lambda:i.producer_case(f,altered,scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True))
reject(lambda:i.producer_case(f,[row|dict(source_observed_month_row=False) if j==0 else row for j,row in enumerate(rows)],scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True))
reject(lambda:i.producer_case(f|dict(target_input_ordinal=99),rows,scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True));reject(lambda:i.producer_case(f,rows,scope,origin,artifact_pins_verified=False,complete_native_bundle_verified=True));reject(lambda:i.producer_case(f,rows,scope,origin|dict(first_project_source_date='2018-01-01'),artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True))
# Positive namespace2 buffer admission retains genuine observed rows and proves earlyNULL.
for native,first,size in [(641563,'2024-05-13',20),(641950,'2024-07-17',18)]:
 y0,m0=map(int,first[:7].split('-'));nsrows=[]
 for j in range(size):
  y=y0+(m0-1+j)//12;m=(m0-1+j)%12+1;nsrows.append(dict(permaticker=native,month=f'{y}-{m:02}',source_observed_month_row=True,first_observed_date=first if j==0 else f'{y}-{m:02}-02',vendor_history_origin=first,vendor_observed_month_count=j+1,assumed_available_at=datetime(y,m,28,21,tzinfo=timezone.utc),endpoint_source_row_id=j,endpoint_source_namespace_id=2))
 digest=sha256()
 for j,row in enumerate(nsrows,1):digest.update(json.dumps([row['month'],row['endpoint_source_row_id'],j,str(row['first_observed_date']),str(row['assumed_available_at'])],separators=(',',':')).encode()+b'\n')
 nf=fact(n=native,low=size)|dict(prefix_observation_sha256=digest.hexdigest(),input_bundle={'test':'namespace2'},target_input_ordinal=size-1);nscope=dict(targets={str(native):['2025-12']},clocks={'2025-12':signal},source_inputs={'monthly_input_ready':{'test':'namespace2'}});no=dict(native=native,first_project_source_date=first,namespaces=[1,2],source_pins=[])
 assert i.oracle_case(nf,nsrows,nscope,no,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)['state_candidate']=='SOURCE_NULL'
 assert i.producer_case(nf,nsrows,nscope,no,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)['state_candidate']=='SOURCE_NULL'
plan=json.loads((HERE/'INPUT_PLAN.json').read_bytes());assert len(plan['records'])==64 and sum(x['targets'] for x in plan['records'])==489677 and len({x['future_output'] for x in plan['records']})==64
result=dict(status='ARTIFICIAL_MOMVOL_BOUND_LAW_AND_ADMISSION_TESTS_PASSED',integer_cases=cases,lower24_passes_without_upper=True,left1997_low23_unknown_not_false_null=True,namespace2_base_empty_not_zero=True,namespace2_complete_raw_buffer_positive_cases=2,source_null_values_still_count_rows=True,wrong_namespace_duplicate_ordinal_origin_or_missing_admission_rejected=True,source_obs24_after_qcut_output_only=True,reference_membership_never_filtered=True,buckets=64,keys=489677,real_targets_evaluated=0,quote_payload_reads=0,qcut_calls=0,formal_credit=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
