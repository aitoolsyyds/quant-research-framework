from pathlib import Path
from contextlib import ExitStack
from datetime import date,datetime
from collections import defaultdict,Counter
import json,hashlib,importlib.util,sys,csv,math
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;G=H.parent;BOARD=G.parent;PIPE=BOARD/'本地自动流水线_2026-12-03'
def pin(p):
 p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):p=Path(r['path']);assert pin(p)=={k:r[k]for k in ['path','bytes','sha256']};return p
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
base=doc(PIPE/'other39_production/FIRST_BUCKET_PLAN.json');frames=load(PIPE/'technical_adapter/price_production_real/annual.py','_CHNR_independent_source_frames');frame=load(Path(base['code']['frame']['path']),'_CHNR_frozen_digest');calm=load(Path(base['code']['calendar']['path']),'_CHNR_exact_calendar');cat=doc(G/'other6_bucket08_input_audit_v1/CACHE64_WITH_VERIFIED_BUCKET08.json');cache=next(r for r in cat['records']if r['bucket']==15);index=doc(checked(cache['native_index']));cal=calm.as_sessions(checked(cache['calendar']).read_bytes());nextclose={r['date']:datetime.fromisoformat(cal[i+1]['close_at'])for i,r in enumerate(cal[:-1])};r=doc(H/'runs/bucket15/INPUT_READY.json');extension=pq.read_table(checked(r['monthly_extension']),use_threads=False).to_pylist();prefix=pq.read_table(checked(r['prefix']),filters=[('permaticker','=',119247)],use_threads=False).to_pylist();assert len(prefix)==277 and len(extension)==60
with ExitStack()as stack:
 f=frames.Frames(dict(parts=cache['parts'],prepared_encoded_cap=sum(p['bytes']for p in cache['parts'])),index,stack,frame,64<<20);raw=f.native(119247,'2025-12-31');reads=f.reads
 assert len(raw)==7044 and all(x['source_namespace_id']==1 and x['published_at']is x['available_at']is None for x in raw)
 for x in raw:assert x['assumed_available_at']==nextclose[x['date'].isoformat()]
 by=defaultdict(list)
 for x in raw:
  if x['date']>=date(2021,1,1):by[x['date'].isoformat()[:7]].append(x)
 assert set(by)=={x['month']for x in extension};last=prefix[-1];counts=Counter()
 for count,x in enumerate(extension,278):
  rr=by[x['month']];a,z=rr[0],rr[-1];assert x['permaticker']==119247 and x['source_observed_month_row']is True and x['vendor_observed_month_count']==count and x['vendor_history_origin']==date(1997,12,31)and x['vendor_left_censored']is True
  assert x['source_daily_rows']==len(rr)and x['first_observed_date']==a['date']and x['last_observed_date']==z['date']and x['endpoint_source_row_id']==z['source_row_id']and x['endpoint_typed_bucket_physical_ordinal']==z['carrier_physical_ordinal']and x['endpoint_field_issue_mask']==z['field_issue_mask']
  assert x['last_observed_closeadj']==z['closeadj']and x['last_observed_closeunadj']==z['closeunadj']and x['assumed_available_at']==z['assumed_available_at']
  assert x['nominal_price_quality_ready']==(math.isfinite(z['closeunadj'])and z['closeunadj']>0 and z['field_issue_mask']&832==0)
  if x['monthly_return_status']==0:assert x['monthly_price_index_return_last_observed']==z['closeadj']/last['last_observed_closeadj']-1
  else:assert x['monthly_price_index_return_last_observed']is None
  counts[x['monthly_return_status']]+=1;last=x
 uppermeta=doc(G/'momvol_own_filter_v2/UPPER_ORIGINS.json');idx=checked(uppermeta['source_index']);source=next(x for x in csv.DictReader(idx.open())if x['permaticker']=='119247');assert source['bucket']=='15'and source['source_min_date']=='1997-12-31'and prefix[0]['first_observed_date']==date(1997,12,31)
 upper=dict(status='SOURCE_INDEX_PROJECT_POSSIBLE_MAX_BINDING_ONLY_NOT_IPO_OR_EXACT_ISSUER_AGE',native=119247,namespaces=[1],first_project_source_date=source['source_min_date'],source_index=uppermeta['source_index'],D74_index=cache['native_index'],prefix=r['prefix'],extension=r['monthly_extension'],proof_clock_policy=uppermeta['proof_clock_policy'],actual_available_at=None,actual_published_at=None,upper_rule='For month m, maximum calendar months since1997-12; use original interface.upper_for with exact scope/modelclock; no SOURCE_NULL from leftcensored observed count',not_formal_qualification=True)
 (H/'UPPER_ORIGIN_BINDING.json').write_text(json.dumps(upper,indent=2))
 out=dict(status='PASS_SINGLE_NATIVE60_EXTENSION_DIRECT_SOURCE_VALUE_NAMESPACE_CLOCK_AND_COUNT_QA',native=119247,months=60,daily_rows=len(raw),source_reads=reads,checks=dict(namespace=1,actual_clocks_null=True,strict_next_session_model_clock=True,endpoint_values_units='EXACT_EXISTING_CLOSEADJ_INDEX_AND_CLOSEUNADJ_NOMINAL_NO_NEW_ADJUSTMENT',count_start=278,count_end=337,left_censored_preserved=True,return_statuses=dict(counts)),input_ready=pin(H/'runs/bucket15/INPUT_READY.json'),upper_binding=pin(H/'UPPER_ORIGIN_BINDING.json'),facts_produced=0,factor_calls=0,old_sources_modified=False,formal_credit=0)
 (H/'CHECK.json').write_text(json.dumps(out,indent=2));print(json.dumps({k:v for k,v in out.items()if k!='source_reads'}))
