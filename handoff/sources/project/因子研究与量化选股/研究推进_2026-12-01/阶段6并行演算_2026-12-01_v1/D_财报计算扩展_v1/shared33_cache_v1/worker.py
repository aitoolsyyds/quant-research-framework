"""One authorized41-column passthrough cache. No formula/ratio/score operations."""
import sys,io,os,json,hashlib,resource,bisect
from pathlib import Path
from datetime import date,datetime,timezone
from dataclasses import asdict
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;EXT=P.parent;RUN=EXT.parents[1];BOARD=RUN.parent;STAGE=RUN/'阶段5顺序数据验收';PROD=STAGE/'全局公共清洗有界扩展_v2/production';AUTH=BOARD/'中控/新中控接手_2026-12-01/财报33字段共享缓存一次取数中控授权_v1.json'
sha=lambda f:hashlib.sha256(Path(f).read_bytes()).hexdigest()
def bind(f):f=Path(f);return {'path':str(f),'bytes':f.stat().st_size,'sha256':sha(f)}
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
auth=json.loads(AUTH.read_text());assert auth['status']=='CONTROLLER_AUTHORIZE_ONCE_SHARED_33_FINANCIAL_NUMERIC_FIELD_CACHE';assert sha(P/'approved_projection_plan.json')==auth['request']['sha256'];assert sha(EXT/'new_fields_footer_groups.json')==auth['footer_plan_sha256']
plan=json.loads((P/'approved_projection_plan.json').read_text())['options'][auth['option']];assert plan['fields']==auth['fields'];fields=auth['fields'];assert len(fields)==41
if(P/'selected33.parquet').exists():raise FileExistsError('no replay/overwrite ofsharedsourcepass')
parent_manifest=json.loads((EXT/'manifest.json').read_text())
for b in parent_manifest['files']:assert sha(b['path'])==b['sha256']
sys.path.insert(0,str(STAGE/'A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
reader=Stage5Reader();entry=reader.entry('fundamentals');guard=reader.use_guard().facts_readonly();assert guard.allowed
import bounded_store
spec,state=bounded_store.whitelist(PROD,'complete_facts');state_pin=bind(PROD/'state.json');spec_pin=bind(PROD/'spec.json');assert state['committed_rows']==3240442 and state['status']=='COMPLETE'
metadata=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(metadata/'security_master_native.csv',dtype=str,keep_default_na=False);native_ids=['SHARADAR:'+str(i)for i in auth['selection']['native_ids']];chosen=master.loc[master.security_id.isin(native_ids)];assert len(chosen)==3
ticker_map={r.ticker:{'security_id':r.security_id,'currency_snapshot':r.currency}for r in chosen.itertuples()};assert all(master.loc[master.ticker.eq(t),'security_id'].nunique()==1 for t in ticker_map)
schedule=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=schedule.session_date.astype(str).tolist();closes=pd.to_datetime(schedule['close'],utc=True).tolist();decision=datetime.fromisoformat(auth['selection']['decision_at']);cutoff=decision.date();dims=auth['selection']['dimensions'];budgets=auth['budgets']
units=reader.field_contracts('fundamentals',[f for f in fields if f not in ['parquet_physical_ordinal','row_issue_mask']]);write('field_contracts.json',{'status':'FROZEN_TYPES_UNITS_PASSTHROUGH_NO_AUTHOR_MAPPING_UPGRADE','contracts':units,'unit_changes':0,'FX_conversions':0,'SQL_route':'Arrow exact; no silentDecimal256 DOUBLE conversion'})
counters={'physical_decoded_rows':0,'actual_fact_file_read_bytes':0,'source_parts_opened':0,'source_RGs_opened':0,'selected_rows':0,'max_RSS_bytes':0,'max_Arrow_batch_buffer_bytes':0};selected=[];refs=[];reads=[];source_stats={};prefix_schemas={};newfieldbody=0
class Counted(io.RawIOBase):
 def __init__(self,path):self.f=open(path,'rb',buffering=0);self.n=0
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,o,w=0):return self.f.seek(o,w)
 def read(self,n=-1):
  if n<0:raise ValueError('unbounded sourcefile-read forbidden')
  if counters['actual_fact_file_read_bytes']+n>budgets['actual_file_read_cap']:raise MemoryError('file-readcap pregate')
  b=self.f.read(n);self.n+=len(b);counters['actual_fact_file_read_bytes']+=len(b);return b
 def readinto(self,b):
  v=self.read(len(b));b[:len(v)]=v;return len(v)
 def close(self):
  if not self.closed:self.f.close()
  super().close()
def enforce():
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024;counters['max_RSS_bytes']=max(counters['max_RSS_bytes'],rss)
 assert counters['max_RSS_bytes']<=budgets['RSS_cap'],'RSScap'
 assert counters['actual_fact_file_read_bytes']<=budgets['actual_file_read_cap'],'file-readcap'
 assert counters['physical_decoded_rows']<=budgets['physical_rows_cap'],'physicalrowcap'
 assert counters['selected_rows']<=budgets['cache_output_rows_cap'],'selectedrowcap'
log(status='START_AUTHORIZED_SHARED33_ONCE',PID=os.getpid(),authorization=str(AUTH),columns=41,numeric_fields=33,source_parts=177,guard=asdict(guard),formula_production_allowed=False)
enforce()
for part in state['committed_parts']:
 path=PROD/part['facts']['path'];st=path.stat();assert(st.st_size,st.st_mtime_ns)==(part['facts']['bytes'],part['facts']['mtime_ns']);source_stats[str(path)]=(st.st_size,st.st_mtime_ns)
 with Counted(path)as stream:
  with pq.ParquetFile(pa.PythonFile(stream,mode='r'))as f:
   schema=pa.schema([f.schema_arrow.field(name)for name in fields]);prefix_schemas[part['part_id']]=str(schema)
   for rg in range(f.num_row_groups):
    counters['source_RGs_opened']+=1
    for batch in f.iter_batches(batch_size=8192,row_groups=[rg],columns=fields,use_threads=False):
     t=pa.Table.from_batches([batch]);assert len(t)<=8192;counters['physical_decoded_rows']+=len(t);counters['max_Arrow_batch_buffer_bytes']=max(counters['max_Arrow_batch_buffer_bytes'],t.get_total_buffer_size())
     identity=pc.and_(pc.is_in(t['ticker'],value_set=pa.array(list(ticker_map))),pc.is_in(t['dimension'],value_set=pa.array(dims)))
     # Unknownsource date is retained with explicit unavailability; knownfuturedates
     # are not part ofthis fixeddecision cache. No missingdate->publication invention.
     time=pc.or_kleene(pc.is_null(t['date']),pc.less_equal(t['date'],pa.scalar(cutoff)));mask=pc.and_kleene(identity,time);out=t.filter(pc.fill_null(mask,False));counters['selected_rows']+=len(out)
     if len(out):
      assert out.schema==schema;selected.append(out)
      for r in out.select(['ticker','dimension','date','reportperiod','fiscalperiod','parquet_physical_ordinal','row_issue_mask']).to_pylist():
       ordinal=r['parquet_physical_ordinal'];source=[x for x in part['source_ranges']if x['ordinal_start']<=ordinal<x['ordinal_start']+x['rows']];assert len(source)==1;s=source[0]
       if r['date']is None:at=None;time_status='MISSING_SOURCE_DATE_UNUSABLE_AT_DECISION'
       else:
        i=bisect.bisect_right(days,str(r['date']));at=closes[i].isoformat()if i<len(days)else None;time_status='APPROVED_ASSUMED_AR_AVAILABLE_BY_DECISION'if at and datetime.fromisoformat(at)<=decision else'CACHED_NOT_USABLE_AT_DECISION'
       quality={k:{**part[k],'path':str(PROD/part[k]['path'])}for k in ['quality','errors','keys','qc']}
       refs.append({**r,**ticker_map[r['ticker']],'typed_fact_path':str(path),'typed_fact_sha256_fromacceptedstate':part['facts']['sha256'],'typed_RG':rg,'original_source_path':spec['source_path'],'original_source_file_id':spec['source_file_id'],'original_source_RG':s['rg'],'original_source_RG_offset':s['offset']+ordinal-s['ordinal_start'],'quality_sidecars':quality,'quality_materialization':'source row_issue_mask preserved; field-specific sparse reason sidecars not read thispass; exact pointers retained, neverall-valid/zero-imputed claim','published_at':None,'available_at':None,'assumed_available_at':at,'availability_model_id':'D5_FINANCIAL_NEXT_SESSION_CLOSE_1_1','time_status':time_status,'entity_scope':'native_reported_entity_attached_to_directclass;notper-share/classallocation','dimension_scope':'ARY/ARQ/ART distinct; nofinancialflowquarterization orTTMsum performed','consumer_note':'normalization cache, not nativeauthorfeatures; nonreliance and perfieldpurpose gate required downstream'})
     enforce()
   reads.append({'path':str(path),'bytes_read':stream.n,'open_count':1,'RGs':f.num_row_groups})
 counters['source_parts_opened']+=1
 if counters['source_parts_opened']%10==0 or counters['source_parts_opened']==177:
  write('progress.json',{'status':'READING_SHARED33_ONCE','PID':os.getpid(),**counters});log(status='READING_SHARED33_ONCE',**counters)
assert counters['physical_decoded_rows']==3240442 and counters['source_RGs_opened']==528 and len(reads)==177
cache=pa.concat_tables(selected);assert cache.num_columns==41 and len(cache)<=10000;ordinals=cache['parquet_physical_ordinal'].to_pylist();assert len(set(ordinals))==len(ordinals) and all(type(i)is int for i in ordinals)
pq.write_table(cache,P/'selected33.parquet');reload=pq.read_table(P/'selected33.parquet');assert cache.equals(reload,check_metadata=True)
# Compare common accepted9-column ARY/ARQ rows. This reads only the old60rowcache.
prior=EXT.parent/'D_财报真实适配_v2/real_run_v1';old=pq.read_table(prior/'selected_facts.parquet');subset=cache.filter(pc.and_(pc.is_in(cache['dimension'],value_set=pa.array(['ARY','ARQ'])),pc.is_valid(cache['date']))).select(old.column_names);assert old.sort_by('parquet_physical_ordinal').equals(subset.sort_by('parquet_physical_ordinal'),check_metadata=False)
for path,stats in source_stats.items():s=Path(path).stat();assert(s.st_size,s.st_mtime_ns)==stats
assert bind(PROD/'state.json')==state_pin and bind(PROD/'spec.json')==spec_pin
write('source_refs.json',refs)
summary=[]
for name in fields[8:]:
 col=cache[name];values=col.to_pylist();finite=[v for v in values if v is not None];assert all(v.is_finite()for v in finite);summary.append({'field':name,'Arrow_type':str(col.type),'rows':len(values),'NULL':col.null_count,'zero':sum(v==0 for v in finite),'negative':sum(v<0 for v in finite),'scope':'parse/type status only; negativeflow notautomaticallyinvalid; sourceNULLcause needs boundsidecar when required'})
write('selected_field_summary.json',summary);enforce()
receipt={'status':'COMPLETE_ONCE_SHARED33_CACHE_PENDING_CONTROLLER','authorization':bind(AUTH),'approved_request_bytes':bind(P/'approved_projection_plan.json'),'current_request_annotations_differ':'request_binding_failure.json; exact approvedbytes SHA recovered; nosource/budgetchange','state':state_pin,'spec':spec_pin,'counters':counters,'Arrow_CPU_threads':pa.cpu_count(),'Arrow_IO_threads':pa.io_thread_count(),'per_file_reads':reads,'each_fact_file_opened_once':True,'cache':bind(P/'selected33.parquet'),'selected_schema':str(cache.schema),'common_old60rows_all9fields_exact':True,'schema_and_value_roundtrip_exact':True,'rawstring_ZIP_reads':0,'field_quality_sidecar_body_reads':0,'field_quality_preservation':'row_issue_mask untouched + perrow boundquality/errors/keys/QC pointers; nofieldreasoncauseinvented','actual_publication_clocks':None,'assumed_AR_clocks':'separate source_refs after sourceDate; lastupdated notavailability','original_author_formula_values_computed':0,'NIQ_mapping_gap_closed':False,'formula_production_allowed_before_controller_acceptance':False,'no_scores_returns_IC_labels':True}
write('read_receipt.json',receipt);write('progress.json',{'status':receipt['status'],'active_PID':None,**counters});log(status=receipt['status'],**counters,old60_exact=True)
