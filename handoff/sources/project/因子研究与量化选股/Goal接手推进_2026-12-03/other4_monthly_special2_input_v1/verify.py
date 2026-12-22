"""Independent raw bridge, observed-count, return and monthly-volume readback; no factor formula."""
from pathlib import Path
from contextlib import ExitStack
from datetime import date,datetime
from fractions import Fraction
from math import isfinite,fsum,isclose
import json,hashlib,importlib.util,sys,collections,struct
import pyarrow.parquet as pq
PACKAGE=Path(__file__).resolve().parent;phase,task=sys.argv[1:];assert phase=='check';bucket=int(task.removeprefix('bucket'));HERE=PACKAGE/'runs'/task;BASE=PACKAGE.parent;PIPE=BASE.parent/'本地自动流水线_2026-12-03'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def exact(a,b):return a is b if a is None or b is None else struct.pack('>d',float(a))==struct.pack('>d',float(b))
ready=json.loads((HERE/'INPUT_READY.json').read_bytes());exit=json.loads((PACKAGE/'native'/task/'prepare.exit.json').read_bytes());assert exit['native_exit']==0 and exit['reason'] is None
for k in ['prefix','monthly_extension','monthly_volume']:assert pin(Path(ready[k]['path']))==ready[k]
ids=[r['native'] for r in ready['native_summary']];prefix=pq.read_table(ready['prefix']['path'],use_threads=False).to_pylist();last={}
for r in prefix:
 if r['permaticker'] in ids:last[r['permaticker']]=r
extension=pq.read_table(ready['monthly_extension']['path'],use_threads=False).to_pylist();by=collections.defaultdict(list)
for r in extension:by[r['permaticker']].append(r)
volume=json.loads(Path(ready['monthly_volume']['path']).read_bytes())['rows'];volby=collections.defaultdict(dict)
for r in volume:assert r['month'] not in volby[r['native']];volby[r['native']][r['month']]=r
cat=json.loads((BASE/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json').read_bytes());cache=next(r for r in cat['records'] if r['bucket']==bucket);index=json.loads(Path(cache['native_index']['path']).read_bytes());baseplan=json.loads((PIPE/'other39_production/FIRST_BUCKET_PLAN.json').read_bytes());framesmod=load(PIPE/'technical_adapter/price_production_real/annual.py','_integrity_frames');frame=load(Path(baseplan['code']['frame']['path']),'_frame_hash');calmod=load(Path(baseplan['code']['calendar']['path']),'_public_calendar');cal=calmod.as_sessions(Path(cache['calendar']['path']).read_bytes());daily={r['date']:r for r in cal};sessions=collections.defaultdict(list)
for r in cal:
 if '2009-07-01'<=r['date']<='2025-12-31':sessions[r['date'][:7]].append(r['date'])
bridges=0;monthly_cases=0;volume_cases=0;finite_returns=0;finite_volumes=0
with ExitStack() as stack:
 frames=framesmod.Frames(dict(parts=cache['parts'],prepared_encoded_cap=sum(r['bytes'] for r in cache['parts'])),index,stack,frame,64*(1<<20))
 for n in ids:
  raw=frames.native(n,'2025-12-31');rawby={r['date']:r for r in raw};assert len(rawby)==len(raw)
  old=last.get(n)
  if old:
   q=rawby[old['last_observed_date']];assert q['source_row_id']==old['endpoint_source_row_id'] and q['carrier_physical_ordinal']==old['endpoint_typed_bucket_physical_ordinal'] and q['field_issue_mask']==old['endpoint_field_issue_mask'] and q['assumed_available_at']==old['assumed_available_at'];assert exact(q['closeadj'],old['last_observed_closeadj']) and exact(q['closeunadj'],old['last_observed_closeunadj']);bridges+=1
  future=collections.defaultdict(list)
  for q in raw:
   if q['date']>=date(2021,1,1):future[q['date'].isoformat()[:7]].append(q)
  assert [r['month'] for r in by[n]]==sorted(future);count=old['vendor_observed_month_count'] if old else 0;prev=old
  for r in by[n]:
   qs=future[r['month']];q=qs[-1];ns=2 if n in {641563,641950} else 1;assert q['source_namespace_id']==r['endpoint_source_namespace_id']==ns;assert r['endpoint_carrier_physical_ordinal']==q['carrier_physical_ordinal'] and r['endpoint_carrier_row_group']==q['carrier_row_group'] and r['endpoint_carrier_row_offset']==q['carrier_row_offset'];assert r['endpoint_typed_bucket_physical_ordinal']==(None if ns==2 else q['carrier_physical_ordinal']);assert r['endpoint_field_issue_mask']==q['field_issue_mask'];assert r['last_price_is_calendar_final_session']==(r['last_observed_date'].isoformat()==sessions[r['month']][-1]);nom=r['last_observed_closeunadj'];nom_ok=nom is not None and isfinite(nom) and nom>0 and not r['endpoint_field_issue_mask']&832 and r['assumed_available_at']==datetime.fromisoformat(daily[r['last_observed_date'].isoformat()]['ready_at']);assert r['nominal_price_quality_ready']==nom_ok;count+=1;assert r['vendor_observed_month_count']==count and r['source_daily_rows']==len(qs);assert r['last_observed_date']==q['date'] and r['first_observed_date']==qs[0]['date'];assert exact(r['last_observed_closeadj'],q['closeadj']) and exact(r['last_observed_closeunadj'],q['closeunadj']);assert r['endpoint_source_row_id']==q['source_row_id'];assert r['assumed_available_at']==q['assumed_available_at'];assert r['vendor_history_origin']==(old['vendor_history_origin'] if old else by[n][0]['first_observed_date']);assert r['vendor_left_censored']==(r['vendor_history_origin']==date(1997,12,31))
   expected=1 if prev is None else 2 if (int(r['month'][:4])*12+int(r['month'][5:7]))!=(int(prev['month'][:4])*12+int(prev['month'][5:7])+1) else 0
   if expected==0:
    a,b=r['last_observed_closeadj'],prev['last_observed_closeadj'];expected=6 if a is None or b is None or not isfinite(a) or not isfinite(b) or a<=0 or b<=0 else 0
    def clock_ok(x):return x['assumed_available_at']==datetime.fromisoformat(daily[x['last_observed_date'].isoformat()]['ready_at'])
    if not clock_ok(r) or not clock_ok(prev):expected=5
    if prev['endpoint_field_issue_mask']&800:expected=4
    if r['endpoint_field_issue_mask']&800:expected=3
   assert r['monthly_return_status']==expected
   if expected==0:
    e=float(Fraction.from_float(r['last_observed_closeadj'])/Fraction.from_float(prev['last_observed_closeadj'])-1);assert isclose(r['monthly_price_index_return_last_observed'],e,rel_tol=1e-12,abs_tol=1e-14);finite_returns+=1
   else:assert r['monthly_price_index_return_last_observed'] is None
   monthly_cases+=1;prev=r
  rawmonths=collections.defaultdict(list)
  for q in raw:
   d=q['date'].isoformat()
   if '2009-07-01'<=d<='2025-12-31':rawmonths[d[:7]].append(q)
  assert set(volby[n])==set(sessions)
  for month,days in sessions.items():
   qs=rawmonths.get(month,[]);r=volby[n][month];assert r['locators']==[q['source_row_id'] for q in qs] and r['source_rows']==len(qs) and r['expected_sessions']==len(days);cutoff=datetime.fromisoformat(r['cutoff']);held=any(q['assumed_available_at'] is None or q['assumed_available_at']>cutoff for q in qs);valid=bool(qs) and [q['date'].isoformat() for q in qs]==days and all(q['volume'] is not None and isfinite(q['volume']) and q['volume']>=0 and not q['field_issue_mask']&784 for q in qs);state='HELD' if held else 'VALID' if valid else 'SOURCE_NULL';assert r['state']==state
   if valid and not held:assert isclose(r['value'],float(sum(Fraction.from_float(q['volume']) for q in qs)),rel_tol=1e-12,abs_tol=1e-9);finite_volumes+=1
   else:assert r['value'] is None
   volume_cases+=1
assert monthly_cases==ready['extension_rows'] and volume_cases==ready['volume_rows']==len(ids)*len(sessions)
record=dict(status='SPECIAL_BUCKET_ORIGINAL_RAW_BRIDGES_FULL_EXTENSION_COUNTS_RETURNS_AND_VOLUMES_INDEPENDENTLY_VERIFIED',prefix_bridge_natives=bridges,extension_rows=monthly_cases,finite_monthly_return_cases=finite_returns,volume_rows=volume_cases,finite_volume_cases=finite_volumes,input=pin(HERE/'INPUT_READY.json'),native_exit=pin(PACKAGE/'native'/task/'prepare.exit.json'),factor_values_computed=0,efficacy_authorized=False,effects=False);(HERE/'ROOT_INPUT_ACCEPTANCE.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n');print(json.dumps(record,ensure_ascii=False))
