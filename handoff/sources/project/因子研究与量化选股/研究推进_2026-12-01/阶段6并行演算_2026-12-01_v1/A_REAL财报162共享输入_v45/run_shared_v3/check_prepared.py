"""Input-only semantic checks on the newly owned projection. No factors."""
from pathlib import Path
import sys,json,os,time,resource,hashlib
Q=Path(__file__).resolve().parent;sys.path.insert(0,str(Q.parent))
from prepared_reader import PreparedReader
r=PreparedReader();checks=[];contexts=[];start=time.monotonic()
def check(name,ok):assert ok,name;checks.append(name)
check('219_all_rows_retained',len(r.facts)==219)
check('exact_30_Decimal256',all(str(r.facts.schema.field(f).type)=='decimal256(76, 18)'for f in r.manifest['fields']))
check('all_219_direct_native_not_issuer',all(x['native_security_id']==r.manifest['targets'][x['ticker']]and x['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'for x in r.facts.to_pylist()))
for name in ['ticker','dimension','date','reportperiod','fiscalperiod']:
 check('quality_control_'+name,all(q[name]==q['domain__'+name]==0 for q in r.quality.values()))
cache={}
for native in r.manifest['targets'].values():
 for dim in ('ARY','ARQ'):
  c=r.history(security_id='SHARADAR:'+str(native),dimension=dim,fields=r.manifest['fields'],decision_at='2021-01-04T21:00:00Z',required_periods=2 if dim=='ARY'else 4);contexts.append(c);cache[(native,dim)]=c
  check('actual_unknown_clocks_'+str(native)+dim,all(x['published_at']is None and x['available_at']is None for x in c['facts']))
  check('asof_'+str(native)+dim,all(x['assumed_available_at']<='2021-01-04T21:00:00+00:00'for x in c['facts']))
# Accepted assets overlay remains narrowly scoped; no expected numeric result from an old run.
khc=[]
for clock in ('2018-03-01T22:00:00Z','2019-05-07T22:00:00Z','2019-06-10T22:00:00Z'):
 c=r.history(security_id='SHARADAR:165518',dimension='ARY',fields=['assets'],decision_at=clock);khc.append(c)
 selected=[x for x in c['facts']if x['reportperiod']=='2017-12-30'];check('KHC_period_present_'+clock,len(selected)==1)
 x=selected[0]
 if clock.startswith('2018'):check('KHC_original_overlay',x['value']==str(r.overlay['original_assets'])and 'primary_original_assets_overlay'in x['qualifiers'])
 elif clock.startswith('2019-05'):check('KHC_nonreliance_no_old_fallback',x['value']is None and x['status']=='known_dependent_asset_nonreliance')
 else:check('KHC_corrected_overlay',x['value']==str(r.overlay['corrected_assets'])and 'primary_corrected_assets_overlay'in x['qualifiers'])
for kwargs in (dict(security_id='SHARADAR:1'),dict(dimension='ART'),dict(fields=['unprepared_field']),dict(decision_at='2021-01-05T21:00:00Z'),dict(decision_at='2021-01-04')):
 base=dict(security_id='SHARADAR:199059',dimension='ARY',fields=['assets'],decision_at='2021-01-04T21:00:00Z');base.update(kwargs)
 try:r.history(**base)
 except ValueError:checks.append('rejected_'+str(kwargs))
 else:raise AssertionError('expected reject')
req=json.loads((Q.parent/'requests162_targets5.json').read_text());coverage=[]
for x in req['requests']:
 dimstats={}
 for dim in ('ARY','ARQ'):
  c=cache[(int(x['security_id'].split(':')[-1]),dim)];relevant=[v for v in c['facts']if v['field']in x['required_fields']]
  dimstats[dim]=dict(fact_cells=len(relevant),valid=sum(v['status']=='valid_native_fact'for v in relevant),source_NULL=sum(v['source_quality_state']=='SOURCE_NULL'for v in relevant),other_held=sum(v['status']!='valid_native_fact'and v['source_quality_state']!='SOURCE_NULL'for v in relevant),structural_history=c['history_status'])
 coverage.append({**x,'state':'SHARED_INPUT_GENERATED_FORMULA_SPECIFIC_WINDOW_AND_ROLE_ACCEPTANCE_NOT_DONE','native_identity_validated_from_facts':True,'prepared_input_version':'A45.G5_PREPARED_NATIVE_FACTS.1','input_dimension_diagnostics':dimstats})
check('162_exact_sources_810_requests',len(coverage)==810 and len({x['source_id']for x in coverage})==162)
for name,data in [('input_contexts.json',contexts),('KHC_input_semantics.json',khc),('request_coverage162.json',dict(source_count=162,request_count=810,requests=coverage))]:
 (Q/name).write_text(json.dumps(data,ensure_ascii=False,indent=2,default=str)+'\n')
prior=json.loads((Q/'run_result.json').read_text())['cumulative_charged_bytes'];total=prior+sum(x['bytes']for x in r.reads)+sum((Q.parent/n).stat().st_size for n in ['requests162_targets5.json'])
check('cumulative_with_owned_consumer_read_cap',total<=469762048)
result=dict(status='PASS_INPUT_SEMANTIC_SELF_CHECKS_NOT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),checks=len(checks),names=checks,prepared_input_read_bytes=sum(x['bytes']for x in r.reads),cumulative_charged_bytes_after_check=total,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,seconds=time.monotonic()-start,contexts=len(contexts),KHC_contexts=len(khc),source_raw_body_reads=0,new_G5_body_reads=0,factor_runs=0,read_ledger=r.reads)
(Q/'input_check_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ('read_ledger','names')},ensure_ascii=False),flush=True)
