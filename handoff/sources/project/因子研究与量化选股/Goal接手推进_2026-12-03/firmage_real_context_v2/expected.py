"""Reuse original independent Census/age_output; parameterize dates and retain fixed sample cells only."""
from pathlib import Path
from datetime import date,datetime,timezone
from types import SimpleNamespace
import json,hashlib,importlib.util,sys,ast,collections,copy
import numpy as np
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;BOARD=BASE.parent;SCOPE=BASE/'other4_monthly_preparation_v1';REFERENCE=BOARD/'中控/新中控接手_2026-12-01/AgeFAM完整池中控独立核验_v1/reference.py';SID='OSAP:2026.10:FirmAge'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def module(name):
 s=importlib.util.spec_from_file_location(name,REFERENCE);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
original=module('_age_original_independent');ref=module('_age_parameterized_independent');tree=ast.parse(REFERENCE.read_text());cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='Census');fn=next(n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name=='consume');text=ast.get_source_segment(REFERENCE.read_text(),fn);changes={"datetime(2021,1,4,21,tzinfo=timezone.utc)":'self.maximum_clock',"if sid in self.needed and month(TARGET)-5<=m<=month(TARGET):":"if sid in self.needed and (sid,row['month']) in self.sample_keys:"}
for a,b in changes.items():assert text.count(a)==1;text=text.replace(a,b)
env=dict(vars(ref));exec(compile(text,str(REFERENCE)+':date_and_retention_only','exec'),env);ref.Census.consume=env['consume']
# Explicitly share only this parameterized module's TARGET with its consume globals.
def target(m):ref.TARGET=m;env['TARGET']=m
# Original202012 regression on nonconstant observed/gap, boundary and target-absence fixtures.
fixture=[]
for n,start,end in [(7000001,(2019,1),(2020,12)),(7000002,(1997,12),(2020,12)),(7000003,(2019,1),(2020,11))]:
 months=[];y,m=start
 while (y,m)<=end:
  if not (n==7000001 and (y,m)==(2019,4)):months.append((y,m))
  y,m=(y+1,1) if m==12 else (y,m+1)
 origin=date(1997,12,31) if n==7000002 else date(start[0],start[1],2)
 for count,(y,m) in enumerate(months,1):
  d=origin if count==1 else date(y,m,2);fixture.append(dict(permaticker=n,month=f'{y:04d}-{m:02d}',assumed_available_at=datetime(y,m,28,21,tzinfo=timezone.utc),first_observed_date=d,last_observed_date=d,vendor_history_origin=origin,vendor_left_censored=n==7000002,vendor_observed_month_count=count,endpoint_source_row_id=n+count))
target('2020-12');a=original.Census([7000001,7000002,7000003],diagnostics=());b=ref.Census([7000001,7000002,7000003],diagnostics=());b.maximum_clock=datetime(2021,1,4,21,tzinfo=timezone.utc);b.sample_keys={(n,'2020-12') for n in [7000001,7000002,7000003]}
for row in fixture:a.consume(row);b.consume(row)
old=original.age_output(a,[7000001,7000002,7000003],tag='EXPLICIT_ARTIFICIAL_REGRESSION',signal_at='2021-01-04T21:00:00+00:00');new=ref.age_output(b,[7000001,7000002,7000003],tag='EXPLICIT_ARTIFICIAL_REGRESSION',signal_at='2021-01-04T21:00:00+00:00');assert old==new and [x['raw_value'] for x in new]==[23,None,None]
(HERE/'PARAMETERIZATION_REGRESSION.json').write_text(json.dumps(dict(status='ORIGINAL202012_INDEPENDENT_CENSUS_AND_AGE_OUTPUT_EXACTLY_PRESERVED',cases=3,observed_gap_count=23,left_boundary_value=None,known_absent_target_value=None,only_changes=changes,original_reference=pin(REFERENCE),producer_math_imports=False,real_acceptance=False,effects=False),ensure_ascii=False,indent=2)+'\n')
full=json.loads((BASE/'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json').read_bytes());scope=json.loads((SCOPE/'SCOPE_READY.json').read_bytes());meta={r['month']:r for r in scope['monthly']};samples=[r for r in json.loads((SCOPE/'PRESPECIFIED_SAMPLES.json').read_bytes())['samples'] if r['key'][2]==SID];assert len(samples)==2304;keys={(r['key'][1],r['key'][0][:4]+'-'+r['key'][0][4:]) for r in samples}
with np.load(SCOPE/'MONTHLY_QUALIFICATION.npz',allow_pickle=False) as z:axis=z['native'].copy();qstates=z['state'].copy();qmonths=z['months'].tolist()
selected={int(n) for n,yes in zip(axis,(qstates==1).any(axis=0),strict=True) if yes};input_files=[];rows_checked=0;gold=[];calref=json.loads((BOARD/'本地自动流水线_2026-12-03/other39_production/FIRST_BUCKET_PLAN.json').read_bytes())['calendar'];calmodref=json.loads((BOARD/'本地自动流水线_2026-12-03/other39_production/FIRST_BUCKET_PLAN.json').read_bytes())['code']['calendar'];s=importlib.util.spec_from_file_location('_pinned_calendar',calmodref['path']);calmod=importlib.util.module_from_spec(s);s.loader.exec_module(calmod);assert pin(Path(calref['path']))==calref and pin(Path(calmodref['path']))==calmodref;cal=calmod.as_sessions(Path(calref['path']).read_bytes());calendar_clock=ref.calendar_clock_lookup([dict(session_date=r['date'],close_at=r['close_at']) for r in cal]);maximum=datetime.fromisoformat(meta['202512']['qualification_node']['asof_at'])
for bucket_record in full['records']:
 ready_ref=bucket_record['ready'];assert pin(Path(ready_ref['path']))==ready_ref;ready=json.loads(Path(ready_ref['path']).read_bytes());bucket=bucket_record['bucket'];ids={n for n in selected if n%64==bucket};raw=[]
 for kind in ['prefix','monthly_extension']:
  r=ready[kind];assert pin(Path(r['path']))==r;input_files.append(r);raw.extend(x for x in pq.read_table(r['path'],use_threads=False).to_pylist() if x['permaticker'] in ids)
 raw.sort(key=lambda r:(r['permaticker'],r['month']));target('2025-12');c=ref.Census([n for n,m in keys if n in ids],diagnostics=(),calendar_clock=calendar_clock);c.maximum_clock=maximum;c.sample_keys=keys
 for row in raw:
  assert row['source_observed_month_row'] is True and row['source_daily_rows']>=1;c.consume(row);rows_checked+=1
 for sample in [s for s in samples if s['key'][1] in ids]:
  period,n,_,_=sample['key'];i=qmonths.index(period);j=int(np.flatnonzero(axis==n)[0]);assert qstates[i,j]==1;month=period[:4]+'-'+period[4:];target(month);clock=meta[period]['qualification_node']['asof_at'];out=ref.age_output(c,[n],signal_at=clock)[0];value=out['raw_value'];state='FINITE' if value is not None else 'SOURCE_NULL';reason='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED' if out['reason']=='EXCLUDED_NATIVE_VENDOR_LEFT_BOUNDARY' else out['reason'];assert value is None or type(value) is int and value>=1;gold.append(dict(key=sample['key'],state=state,value=value,reason=reason,signal_available_at=clock,latest_input_available_at=meta[period]['qualification_node']['known_at_model'],own_qualification='ELIGIBLE',reference_other_candidates_not_a_dependency=True,known_absence_basis=ready_ref if value is None and out['reason']=='NO_OBSERVED_TARGET_MONTH' else None,independent_detail=out))
assert len(gold)==2304 and {tuple(r['key']) for r in gold}=={tuple(r['key']) for r in samples} and rows_checked==full['reused_prefix_rows']+full['new_extension_rows']==857207
report=dict(status='FIRMAGE_REAL_CONTEXT_V2_INDEPENDENT_EXPECTED_CANDIDATE_BEFORE_PRODUCTION',source_id=SID,source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=ref.AGE,sample_count=2304,values=sorted(gold,key=lambda r:r['key']),states=dict(collections.Counter(r['state'] for r in gold)),full_observed_month_rows_independently_counted=rows_checked,reference=pin(REFERENCE),wrapper=pin(Path(__file__).resolve()),parameterization_regression=pin(HERE/'PARAMETERIZATION_REGRESSION.json'),input_files=input_files,source_input_acceptance=pin(BASE/'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json'),sample_plan=pin(SCOPE/'PRESPECIFIED_SAMPLES.json'),full_candidate_axis=21052,old_D53_HELD_expectations_preserved=True,producer_math_imported=False,production_results_opened=False,strict_historical_pit=False,efficacy_authorized=False,effects=False)
with (HERE/'EXPECTED_CANDIDATE.json').open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps(dict(samples=2304,states=report['states'],observed_month_rows_counted=rows_checked,producer_math_imported=False)))
