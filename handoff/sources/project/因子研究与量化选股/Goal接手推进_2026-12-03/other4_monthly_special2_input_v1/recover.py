"""Reuse A16 monthly prefix, derive only post2020 extension and missing strict month volumes."""
from pathlib import Path
from contextlib import ExitStack
from datetime import date,datetime
import json,hashlib,importlib.util,sys,collections,io
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
PACKAGE=Path(__file__).resolve().parent;phase,task=sys.argv[1:];bucket=int(task.removeprefix('bucket'));assert bucket in {27,30} and 0<=bucket<64;HERE=PACKAGE/'runs'/task;BASE=PACKAGE.parent;BOARD=BASE.parent;NUM=BOARD/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';PIPE=BOARD/'本地自动流水线_2026-12-03';SCOPE=BASE/'other4_monthly_preparation_v1'
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
def doc(ref):assert pin(Path(ref['path']))==ref;return json.loads(Path(ref['path']).read_bytes())
if phase=='check':
 import runpy
 runpy.run_path(str(PACKAGE/'verify.py'),run_name='__main__');raise SystemExit(0)
assert phase=='prepare';HERE.mkdir(parents=True);release=json.loads((PACKAGE/'RELEASE.json').read_bytes())
for ref in release['pins']:assert pin(Path(ref['path']))==ref
A16=NUM/'A_市场历史共享输入_v16';kernel=load(A16/'input_kernel.py','_original_A16_monthly_extension');volume=load(NUM/'C_D67资格与月量消费修复_v86/consumer.py','_original_C86_monthly_volume');frames_module=load(PIPE/'technical_adapter/price_production_real/annual.py','_original_native_frames');baseplan=json.loads((PIPE/'other39_production/FIRST_BUCKET_PLAN.json').read_bytes());frame=load(Path(baseplan['code']['frame']['path']),'_frozen_frame_digest');calmodule=load(Path(baseplan['code']['calendar']['path']),'_original_public_calendar')
cat=json.loads((BASE/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json').read_bytes());cache=next(r for r in cat['records'] if r['bucket']==bucket);index=doc(cache['native_index']);cal=calmodule.as_sessions(Path(cache['calendar']['path']).read_bytes());days=np.asarray([np.datetime64(r['date'],'D').astype(np.int64) for r in cal]);closes=np.asarray([int(datetime.fromisoformat(r['close_at']).timestamp()*10**9) for r in cal],dtype=np.int64);calrows={r['date']:r for r in cal};expected=collections.defaultdict(list)
for r in cal:
 if '2009-07-01'<=r['date']<='2025-12-31':expected[r['date'][:7]].append(r['date'])
with np.load(SCOPE/'MONTHLY_QUALIFICATION.npz',allow_pickle=False) as q:ids=sorted(int(n) for n,s in zip(q['native'],(q['state']==1).any(axis=0),strict=True) if s and int(n)%64==bucket)
prefix_manifest=json.loads((SCOPE/'EXISTING_PREFIX_INTEGRITY.json').read_bytes());prefix_ref=next(r['monthly'] for r in prefix_manifest['records'] if r['bucket']==bucket);assert pin(Path(prefix_ref['path']))==prefix_ref;prefix=pq.read_table(prefix_ref['path'],use_threads=False);prefix=prefix.filter(pc.is_in(prefix['permaticker'],value_set=pa.array(ids,pa.int64())));oldrows=prefix.to_pylist();last={}
for r in oldrows:
 n=r['permaticker'];assert r['month']<='2020-12';assert n not in last or last[n]['month']<r['month'];last[n]=r
source_schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('closeadj',pa.float64()),('closeunadj',pa.float64()),('source_row_id',pa.int64()),('field_issue_mask',pa.uint16()),('available_at',pa.timestamp('ns',tz='UTC')),('typed_bucket_physical_ordinal',pa.int64())])
newrows=[];volumes=[];readrefs=[];native_summary=[];maxclock=int(datetime.fromisoformat('2026-01-05T23:59:59+00:00').timestamp()*10**9)
req=dict(parts=cache['parts'],prepared_encoded_cap=sum(r['bytes'] for r in cache['parts']))
with ExitStack() as stack:
 frames=frames_module.Frames(req,index,stack,frame,64*(1<<20))
 for n in ids:
  seen=str(n) in index['observations'];absent=n in index['natives_without_observations'];assert seen!=absent;rows=frames.native(n,'2025-12-31');assert all(r['source_namespace_id']==(2 if n in {641563,641950} else 1) and r['published_at'] is r['available_at'] is None for r in rows)
  if n not in last:assert not any(r['date']<=date(2020,12,31) for r in rows),'OBSERVED_PRE2021_NATIVE_MISSING_ACCEPTED_PREFIX'
  future=[dict(permaticker=n,date=r['date'],closeadj=r['closeadj'],closeunadj=r['closeunadj'],source_row_id=r['source_row_id'],field_issue_mask=r['field_issue_mask'],available_at=r['assumed_available_at'],typed_bucket_physical_ordinal=r['carrier_physical_ordinal']) for r in rows if r['date']>=date(2021,1,1)]
  old=last.get(n)
  if old and future:
   bridge=dict(permaticker=n,date=old['last_observed_date'],closeadj=old['last_observed_closeadj'],closeunadj=old['last_observed_closeunadj'],source_row_id=old['endpoint_source_row_id'],field_issue_mask=old['endpoint_field_issue_mask'],available_at=old['assumed_available_at'],typed_bucket_physical_ordinal=old['endpoint_typed_bucket_physical_ordinal']);future.insert(0,bridge)
  extension=[]
  if future:
   source=pa.Table.from_pylist(future,schema=source_schema);_,monthly,_=kernel.derive(source,days,closes,maxclock);extension=[r for r in monthly.to_pylist() if r['month']>='2021-01']
   if old:
    for r in extension:r['vendor_observed_month_count']=old['vendor_observed_month_count']+r['vendor_observed_month_count']-1;r['vendor_history_origin']=old['vendor_history_origin'];r['vendor_left_censored']=old['vendor_left_censored']
   assert [r['vendor_observed_month_count'] for r in extension]==list(range((old['vendor_observed_month_count'] if old else 0)+1,(old['vendor_observed_month_count'] if old else 0)+len(extension)+1))
   rawloc={q['date']:q for q in rows}
   for r in extension:
    ep=rawloc[r['last_observed_date']];ns=ep['source_namespace_id'];r.update(endpoint_source_namespace_id=ns,endpoint_carrier_physical_ordinal=ep['carrier_physical_ordinal'],endpoint_carrier_row_group=ep['carrier_row_group'],endpoint_carrier_row_offset=ep['carrier_row_offset'])
    if ns==2:r['endpoint_typed_bucket_physical_ordinal']=None
   newrows.extend(extension)
  bymonth=collections.defaultdict(list)
  for r in rows:
   d=r['date'].isoformat()
   if '2009-07-01'<=d<='2025-12-31':bymonth[d[:7]].append(dict(date=d,source_row_id=r['source_row_id'],volume=r['volume'],field_issue_mask=r['field_issue_mask'],assumed_available_at=r['assumed_available_at'],available_at=None,published_at=None))
  for month,sessions in expected.items():
   cutoff=calrows[sessions[-1]]['ready_at'];result=volume.strict_volume(bymonth.get(month,[]),sessions,full_coverage=seen or absent,cutoff=cutoff);result['model_at']=result['model_at'].isoformat() if result['model_at'] is not None else None;volumes.append(dict(native=n,month=month,cutoff=cutoff,**result))
  native_summary.append(dict(native=n,prefix_rows=sum(r['permaticker']==n for r in oldrows),extension_rows=len(extension),observed_daily_rows=len(rows)))
 readrefs=frames.reads
out=HERE/'monthly_extension.parquet';pq.write_table(pa.Table.from_pylist(newrows,schema=prefix.schema.append(pa.field('endpoint_source_namespace_id',pa.uint8())).append(pa.field('endpoint_carrier_physical_ordinal',pa.int64())).append(pa.field('endpoint_carrier_row_group',pa.int32())).append(pa.field('endpoint_carrier_row_offset',pa.int64()))),out,compression='zstd');back=pq.read_table(out,use_threads=False);assert back.num_rows==len(newrows);assert back.to_pylist()==newrows
with (HERE/'MONTHLY_VOLUME.json').open('x') as f:json.dump(dict(rows=volumes,actual_available_at=None,actual_published_at=None,effects=False),f,ensure_ascii=False,separators=(',',':'))
record=dict(status='SPECIAL_BUCKET_MONTHLY_PREFIX_REUSED_POST2020_EXTENSION_AND_STRICT_VOLUME_PREPARED_NOT_FACTOR_PRODUCTION',bucket=bucket,selected_natives=len(ids),full_reference_membership_preserved_in_scope=True,prefix=prefix_ref,prefix_rows=len(oldrows),monthly_extension=pin(out),extension_rows=len(newrows),monthly_volume=pin(HERE/'MONTHLY_VOLUME.json'),volume_rows=len(volumes),volume_states=dict(collections.Counter(r['state'] for r in volumes)),native_summary=native_summary,quote_cache_reads=readrefs,original_archives_reopened=0,accepted_prefix_recomputed=False,source_modified=False,internal_A16_available_at_role='modeled assumed clock only;actual timestamp columns remain NULL',factor_formula_calls=0,efficacy_authorized=False,effects=False)
(HERE/'INPUT_READY.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in record.items() if k not in ['native_summary','quote_cache_reads']},ensure_ascii=False))
