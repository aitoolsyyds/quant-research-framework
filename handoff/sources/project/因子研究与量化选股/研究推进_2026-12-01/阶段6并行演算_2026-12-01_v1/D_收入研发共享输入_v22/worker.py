"""One authorized input-only facts/quality union pass, typed exact amounts untouched."""
import bisect,collections,csv,hashlib,io,json,os,resource,sys,time
from datetime import datetime,timezone,date
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent
from signed_input_gate import require
C=json.loads((P/'input_contract.json').read_text());B=C['budgets'];COUNT={'facts_physical_rows':0,'quality_physical_rows':0,'facts_read_bytes':0,'quality_read_bytes':0,'eligibility_physical_rows':0,'eligibility_read_bytes':0,'selected_ARY_rows':0,'max_RSS_bytes':0,'fact_opens':0,'quality_opens':0,'fact_RGs':0,'quality_RGs':0,'eligibility_opens':0};OPENED=[];OUTPUTS=[]
def sha(f):return hashlib.sha256(Path(f).read_bytes()).hexdigest()
def pin(f):f=Path(f);return dict(path=str(f),bytes=f.stat().st_size,sha256=sha(f))
def write(n,x):
 q=P/n;tmp=q.with_suffix(q.suffix+'.tmp');tmp.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n');tmp.replace(q)
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
def enforce():
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024;COUNT['max_RSS_bytes']=max(COUNT['max_RSS_bytes'],rss)
 assert rss<=B['RSS_bytes'],'RSS budget'
 assert COUNT['facts_read_bytes']+COUNT['quality_read_bytes']<=B['actual_fact_plus_quality_read_bytes_cap']
 assert COUNT['facts_physical_rows']<=B['physical_fact_rows_cap']and COUNT['quality_physical_rows']<=B['physical_quality_rows_cap']
 assert COUNT['eligibility_physical_rows']<=C['eligibility_budget']['physical_rows_cap']and COUNT['selected_ARY_rows']<=B['selected_ARY_rows_cap']
 assert sum(x['bytes']for x in OUTPUTS)<=B['cache_on_disk_bytes_cap']
class Counted(io.RawIOBase):
 def __init__(self,path,kind):
  self.f=open(path,'rb',buffering=0);self.kind=kind;self.n=0;OPENED.append({'path':str(path),'kind':kind,'status':'OPEN','bytes_read':0});self.receipt=OPENED[-1]
 def readable(self):return True
 def seekable(self):return True
 def tell(self):return self.f.tell()
 def seek(self,o,w=0):return self.f.seek(o,w)
 def read(self,n=-1):
  if n<0:raise RuntimeError('unbounded read forbidden')
  cap=B['actual_fact_plus_quality_read_bytes_cap']if self.kind!='eligibility'else C['eligibility_budget']['projected_compressed_bytes_cap']
  used=COUNT['facts_read_bytes']+COUNT['quality_read_bytes']if self.kind!='eligibility'else COUNT['eligibility_read_bytes']
  if used+n>cap:raise MemoryError('readcap before request')
  b=self.f.read(n);self.n+=len(b);COUNT[self.kind+'_read_bytes']+=len(b);self.receipt['bytes_read']=self.n;return b
 def close(self):
  if not self.closed:self.f.close();self.receipt['status']='CLOSED';super().close()
def checkpoint(status,part=None):write('checkpoint.json',{'status':status,'PID':os.getpid(),'last_part':part,'counters':COUNT,'source_opens':OPENED,'outputs':OUTPUTS,'auto_resume':False,'recovery':'do not repeat committedsource reads; report exactremaining boundary tocontroller'})
# Absolute ordering: actual qualification + exact adoption BEFORE runtime/cache hashes or source body.
G=require(C);write('actual_guard_first.json',G);log(status=G['status'],PID=os.getpid())
if '--guard-only' in sys.argv:raise SystemExit(0)
if(P/'data_started.json').exists():raise FileExistsError('no replay; preserve previous source pass')
for x in json.loads((P/'pre_execution_manifest.json').read_text())['files']:assert pin(x['path'])==x
plan=json.loads(Path(C['plan']['path']).read_text());assert plan['numeric_fields']==C['numeric_fields']
for k in ['state','spec']:assert pin(plan[k]['path'])==plan[k]
state=json.loads(Path(plan['state']['path']).read_text());assert state['status']=='COMPLETE'and len(state['committed_parts'])==177
assert [p['part_id']for p in state['committed_parts']]==[p['part_id']for p in plan['files']]
for part in plan['files']:
 for kind in ['facts','quality']:
  a=part[kind];s=Path(a['path']).stat();assert(s.st_size,s.st_mtime_ns)==(a['bytes'],a['mtime_ns'])
write('data_started.json',{'PID':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'guard':G['status'],'pre_execution_manifest':pin(P/'pre_execution_manifest.json')})
(P/'facts').mkdir();(P/'quality').mkdir()
canonical=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json';interface=json.loads(canonical.read_text());eligpath=Path(interface['datasets']['eligibility']);eligstat=(eligpath.stat().st_size,eligpath.stat().st_mtime_ns)
E=json.loads((P/'eligibility_plan.json').read_text());assert E['path']==str(eligpath)and E['bytes']==eligstat[0]and E['mtime_ns']==eligstat[1]
months=C['months'];pool=set();permonth={m:collections.Counter()for m in months};members={m:set()for m in months};writer=None
with Counted(eligpath,'eligibility')as stream:
 with pq.ParquetFile(pa.PythonFile(stream,mode='r'),pre_buffer=False)as f:
  COUNT['eligibility_opens']+=1
  for batch in f.iter_batches(batch_size=B['batch_rows'],columns=E['columns'],use_threads=False):
   t=pa.Table.from_batches([batch]);COUNT['eligibility_physical_rows']+=len(t);out=t.filter(pc.is_in(t['score_month'],value_set=pa.array(months,pa.int64())))
   if len(out):
    if writer is None:writer=pq.ParquetWriter(P/'qualification_reference.parquet',out.schema,compression='zstd')
    writer.write_table(out,row_group_size=B['batch_rows'])
    for r in out.select(['score_month','security_id','eligible','eligibility_unknown','venue_has_paired_history_events','unconditional_current_exchange_backfill']).to_pylist():
     k=permonth[r['score_month']];k['all_reference_keys']+=1;k['eligible']+=bool(r['eligible']);k['unknown']+=bool(r['eligibility_unknown']);k['paired_eligible']+=bool(r['eligible']and r['venue_has_paired_history_events']);k['current_exchange_backfill']+=bool(r['unconditional_current_exchange_backfill'])
     if r['eligible']or r['eligibility_unknown']:pool.add(r['security_id']);members[r['score_month']].add(r['security_id'])
   enforce()
if writer:writer.close();OUTPUTS.append(pin(P/'qualification_reference.parquet'))
assert COUNT['eligibility_physical_rows']==E['rows']and (eligpath.stat().st_size,eligpath.stat().st_mtime_ns)==eligstat
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=list(csv.DictReader((meta/'security_master_native.csv').open()));ticker_candidates=collections.defaultdict(list)
for r in master:ticker_candidates[r['ticker']].append(r)
ticker_map={t:rs[0]for t,rs in ticker_candidates.items()if len(rs)==1};ambiguous={t for t,rs in ticker_candidates.items()if len(rs)!=1};unknown_tickers=collections.Counter();mapped_seen=set();summary=collections.Counter();quality_counts={f:collections.Counter()for f in ['ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated']+C['numeric_fields']}
schedule=list(csv.DictReader((BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').open()))if False else None
import gzip
with gzip.open(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz','rt')as f:schedule=list(csv.DictReader(f))
days=[r['session_date']for r in schedule];closes=[r['close']for r in schedule]
source_map=[]
for number,part in enumerate(plan['files']):
 ordinals=set();factwriter=None;qualitywriter=None;selected=0;qselected=0
 with Counted(part['facts']['path'],'facts')as stream:
  with pq.ParquetFile(pa.PythonFile(stream,mode='r'),pre_buffer=False)as f:
   COUNT['fact_opens']+=1
   for rg in range(f.num_row_groups):
    COUNT['fact_RGs']+=1
    for batch in f.iter_batches(batch_size=B['batch_rows'],row_groups=[rg],columns=plan['facts_columns'],use_threads=False):
     t=pa.Table.from_batches([batch]);COUNT['facts_physical_rows']+=len(t);mask=pc.and_(pc.equal(t['dimension'],'ARY'),pc.and_kleene(pc.or_kleene(pc.is_null(t['date']),pc.less_equal(t['date'],pa.scalar(date(2020,12,31)))),pc.or_kleene(pc.is_null(t['reportperiod']),pc.less_equal(t['reportperiod'],pa.scalar(date(2020,12,31))))));out=t.filter(pc.fill_null(mask,False));keep=[];sids=[];identity=[];curr=[];ats=[]
     for r in out.select(['ticker','date','native_security_id']).to_pylist():
      m=ticker_map.get(r['ticker']);sid=m['security_id']if m else None
      # Unknown/ambiguous sourcekeys retained; never use current exchange tofilter.
      take=sid in pool or sid is None;keep.append(take)
      if not take:continue
      status='DIRECT_UNIQUE_NATIVE_TICKER'if m else'AMBIGUOUS_NATIVE_TICKER'if r['ticker']in ambiguous else'UNRESOLVED_NATIVE_TICKER'
      if m and r['native_security_id']not in (None,'',sid):status='TYPED_NATIVE_ID_MISMATCH';summary['native_id_mismatch']+=1
      sids.append(sid);identity.append(status);curr.append(m['currency']if m else None)
      i=bisect.bisect_right(days,str(r['date']))if r['date']is not None else len(days);ats.append(closes[i]if i<len(days)else None)
      if sid:mapped_seen.add(sid)
      else:unknown_tickers[r['ticker']]+=1
      summary[status]+=1
     out=out.filter(pa.array(keep,pa.bool_()))
     if len(out):
      assert out.num_rows==len(sids);out=out.append_column('resolved_security_id',pa.array(sids,pa.string())).append_column('identity_resolution',pa.array(identity,pa.string())).append_column('currency_snapshot',pa.array(curr,pa.string())).append_column('native_assumed_available_at',pa.array(ats,pa.string())).append_column('source_part_index',pa.array([number]*len(out),pa.int32()))
      new=out['parquet_physical_ordinal'].to_pylist();assert not ordinals.intersection(new)and len(set(new))==len(new);ordinals.update(new);selected+=len(out);COUNT['selected_ARY_rows']+=len(out)
      for r in out.select(['public_date','date']).to_pylist():assert r['public_date']==r['date'],'public_date must retain AR filingDAY notNULL/intraday claim'
      if factwriter is None:factwriter=pq.ParquetWriter(P/'facts'/('%03d.parquet'%number),out.schema,compression='zstd')
      factwriter.write_table(out,row_group_size=B['batch_rows'])
     enforce()
 if factwriter:factwriter.close();OUTPUTS.append(pin(P/'facts'/('%03d.parquet'%number)))
 checkpoint('FACTS_PART_COMPLETE_BEFORE_QUALITY',number)
 with Counted(part['quality']['path'],'quality')as stream:
  with pq.ParquetFile(pa.PythonFile(stream,mode='r'),pre_buffer=False)as f:
   COUNT['quality_opens']+=1
   for rg in range(f.num_row_groups):
    COUNT['quality_RGs']+=1
    for batch in f.iter_batches(batch_size=B['batch_rows'],row_groups=[rg],columns=plan['quality_columns'],use_threads=False):
     t=pa.Table.from_batches([batch]);COUNT['quality_physical_rows']+=len(t);out=t.filter(pc.is_in(t['parquet_physical_ordinal'],value_set=pa.array(sorted(ordinals),pa.int64())))
     if len(out):
      qselected+=len(out)
      if qualitywriter is None:qualitywriter=pq.ParquetWriter(P/'quality'/('%03d.parquet'%number),out.schema,compression='zstd')
      qualitywriter.write_table(out,row_group_size=B['batch_rows'])
      for field in quality_counts:
       for code,dom in zip(out[field].to_pylist(),out['domain__'+field].to_pylist()):quality_counts[field][str(code)+':'+str(dom)]+=1
     enforce()
 if qualitywriter:qualitywriter.close();OUTPUTS.append(pin(P/'quality'/('%03d.parquet'%number)))
 assert qselected==selected
 source_map.append({'source_part_index':number,'part_id':part['part_id'],'selected_rows':selected,'selected_quality_rows':qselected,'facts':part['facts'],'quality':part['quality'],'original_source_ranges':part['source_ranges']})
 checkpoint('COMMITTED_INPUT_PART',number)
 if(number+1)%10==0 or number==176:log(status='READING_SHARED_INPUT',part=number+1,**COUNT)
assert COUNT['facts_physical_rows']==COUNT['quality_physical_rows']==3240442 and COUNT['fact_RGs']==COUNT['quality_RGs']==528 and COUNT['fact_opens']==COUNT['quality_opens']==177
for part in plan['files']:
 for kind in ['facts','quality']:
  a=part[kind];s=Path(a['path']).stat();assert(s.st_size,s.st_mtime_ns)==(a['bytes'],a['mtime_ns'])
for k in ['state','spec']:assert pin(plan[k]['path'])==plan[k]
assert sum(x['bytes']for x in OUTPUTS)<=B['cache_on_disk_bytes_cap'];enforce()
write('source_parts.json',source_map);write('qualification_pool.json',{'months':permonth,'union_reference_eligible_or_unknown_IDs':len(pool),'mapped_financial_IDs':len(mapped_seen),'unmapped_or_ambiguous_tickers':unknown_tickers,'identity_summary':summary,'by_month_input_presence':{m:{'reference_pool_IDs':len(ids),'financial_history_present':len(ids&mapped_seen),'no_selected_financial_history':len(ids-mapped_seen)}for m,ids in members.items()},'population_is_not_current_survivor_filter':True,'no_factor_NULL_or_score_filter':True});write('field_quality_counts.json',{f:dict(c)for f,c in quality_counts.items()})
write('cache_files.json',{'files':OUTPUTS,'source_body_rehashes':0,'partial_prefixes_not_silently_accepted':False});write('read_receipt.json',{'status':'COMPLETE_SHARED_INPUT_WAIT_INDEPENDENT_INPUT_ACCEPTANCE','PID':os.getpid(),'counters':COUNT,'source_file_opens':OPENED,'source_stat_pins_before_after_unchanged':True,'state_spec_before_after_unchanged':True,'each_facts_quality_file_opened_once':True,'actual_publication_timestamp':None,'public_date_meaning':'source ARfilingday date32 only','native_assumed_available_at':'strict nextXNASclose, assumption notactualtimestamp; model6m applied only whenconsumer selects cohort','all_vintages_retained_for_per_clock_selection':True,'noMR_orART_orARQ_in_cache':True,'formula_values':0,'notices_and_assets_overlay':'perfieldnonreliance required downstream; assets-only overlay notappliedtoRevenueRND','selection_does_not_use_values_or_futurelabels':True})
checkpoint('COMPLETE_INPUT_EXTRACTION');log(status='COMPLETE_INPUT_EXTRACTION_WAIT_POSTCHECK',**COUNT)
