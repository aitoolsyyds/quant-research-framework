"""Bounded input-only comparison: one accepted small cache RG; no factor computation."""
from pathlib import Path
import bisect,csv,datetime as dt,gzip,hashlib,importlib.util,io,json,math,resource,sys,time
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;PAR=H.parent;B=H.parents[2]
A=PAR/'A_市场66与月窗组件_v8/long_seasonal_input_v1'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def main():
 start=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
 c=read(A/'selection_and_input_contract.json');m=read(A/'input_manifest.json');old=Path(c['existing_small_packet']['path']);out=Path(m['output']['path']);oldm=Path(c['source_manifest']['path']);idx=Path(c['index']['path']);cal=B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
 udir=B/'研究推进_2026-12-01/C_程序规则/delayed_universe_v1';up=udir/'universe.py'
 paths=[p for p in sorted(A.iterdir())if p.is_file()]+[old,oldm,idx,cal,up,udir/'legacy_v2_rule.py',Path(c['source_acceptance']['path']),B/'中控/新中控接手_2026-12-01/B_全源日线接口中控验收.json',B/'研究推进_2026-12-01/B_数据适配/full_daily_v1/daily_store.py',B/'研究推进_2026-12-01/B_数据适配/full_daily_v1/build_daily.py']
 before=[bind(p)for p in paths]
 for field in ['source_manifest','index','source_acceptance']:
  pin=c[field];assert bind(Path(pin['path']))['sha256']==pin['sha256']
 assert bind(old)['sha256']==c['existing_small_packet']['sha256'];assert bind(out)==m['output']
 assert read(A/'DELIVERY_READY.json')['manifest']==bind(A/'delivery_manifest.json')
 for n,pin in read(A/'READY.json')['core_files'].items():assert bind(A/n)['sha256']==pin['sha256']
 for pin in read(A/'delivery_manifest.json')['files']:assert bind(Path(pin['path']))==pin
 om=read(oldm);ids=set(om['representative_ids']);assert len(ids)==21 and om['real_input_copy']['sha256']==c['existing_small_packet']['sha256']
 with idx.open()as f:meta=[r for r in csv.DictReader(f)if int(r['permaticker'])in ids]
 candidates=sorted([r for r in meta if r['source_min_date']<='2000-12-29'and r['source_max_date']>='2020-12-31'],key=lambda r:int(r['permaticker']))
 assert len(meta)==21 and candidates[0]==c['selected'] and candidates==c['selection_candidates_from_accepted_index']
 save('selection_check.json',dict(status='PASS_COVERAGE_AND_MIN_ID_RULE',representative_IDs=sorted(ids),candidate_count=len(candidates),candidates=candidates,selected=197642,rule_uses_only=['source_min_date','source_max_date','numeric_native_ID'],effects_or_returns_used=False,purpose='case-window coverage only,not investment stock selection',limits='fixedsnapshot ex-post coverage metadata,not historical as-published selection or market-universe evidence'))
 # Independent metadata-only replay of approved conditional eligibility; no quote source.
 sys.path.insert(0,str(udir));spec=importlib.util.spec_from_file_location('alxn_approved_universe_readonly',up);um=importlib.util.module_from_spec(spec);spec.loader.exec_module(um)
 universe=um.HistoricalUniverse();qual_pins=[bind(Path(p))for p in universe.source_paths];qual=universe.query_at(c['score_at'],period_id='202012',security_ids=['SHARADAR:197642']).to_dict('records')
 assert qual==read(A/'qualification_actual.json')['rows']
 q=qual[0];assert q['eligible']and not q['strict_known_at_proven']and q['venue_evidence_basis']=='LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION'
 save('qualification_check.json',dict(status='PASS_EXACT_CONDITIONAL_QUERY_MATCH',rows=qual,source_code=bind(up),source_metadata_bindings=qual_pins,strict_known_at=False,not_all_warmup_dates_requalified=True))
 # One bounded accepted-cache projection and the derived output; no original raw/typed read.
 payload=old.read_bytes();assert hashlib.sha256(payload).hexdigest()==c['existing_small_packet']['sha256']
 pf=pq.ParquetFile(pa.BufferReader(payload));assert pf.metadata.num_rows==94086 and pf.metadata.num_row_groups==1
 columns=c['requested_columns'];t=pf.read_row_group(0,columns=columns);t=t.append_column('small_cache_row_ordinal',pa.array(range(t.num_rows),type=pa.int64()))
 selected=t.filter(pc.and_(pc.equal(t['permaticker'],197642),pc.and_(pc.greater_equal(t['date'],dt.date(1997,12,31)),pc.less_equal(t['date'],dt.date(2020,12,31)))))
 selected=selected.take(pc.sort_indices(selected,sort_keys=[('date','ascending')]))
 actual=pq.read_table(out);assert selected.num_rows==actual.num_rows==5789
 mapping={'permaticker':'native_security_id','date':'session_date','closeadj':'closeadj','field_issue_mask':'field_issue_mask','available_at':'assumed_available_at','source_row_id':'parquet_physical_ordinal','small_cache_row_ordinal':'accepted_small_cache_row_ordinal','security_id':'security_id','snapshot_id':'snapshot_id'}
 for source,dest in mapping.items():
  reference=selected[source].cast(pa.string())if source in ['security_id','snapshot_id']else selected[source]
  assert reference.equals(actual[dest]),(source,dest)
 rows=actual.to_pylist();dates=[r['session_date']for r in rows];assert len(set(dates))==len(rows)and dates==sorted(dates)
 assert all(r['native_security_id']==197642 and r['security_id']=='SHARADAR:197642' and r['snapshot_id']==om['snapshot_id']for r in rows)
 assert all(r['source_observation_present']is True and r['published_at']is None and r['available_at']is None for r in rows)
 assert len({r['parquet_physical_ordinal']for r in rows})==5789
 assert all(r['closeadj']is not None and math.isfinite(r['closeadj'])and r['closeadj']>0 and r['field_issue_mask']is not None and not (r['field_issue_mask']&800)for r in rows)
 with gzip.open(cal,'rt')as f:calendar=list(csv.DictReader(f))
 days=[dt.date.fromisoformat(r['session_date'])for r in calendar];closes=[dt.datetime.fromisoformat(r['close'])for r in calendar]
 expected=[d for d in days if dt.date(1997,12,31)<=d<=dt.date(2020,12,31)];assert dates==expected
 score=dt.datetime.fromisoformat(c['score_at'])
 for r in rows:
  i=bisect.bisect_right(days,r['session_date']);assert i<len(days)
  assert r['assumed_available_at']==closes[i]and r['assumed_available_at']<=score
 maxclock=max(r['assumed_available_at']for r in rows);assert maxclock==score
 # Count valid monthly input endpoints only, never compute returns or the11 factors.
 end_by_month={d.strftime('%Y-%m'):d for d in expected};assert len(end_by_month)==277
 actualdates=set(dates);assert all(d in actualdates for d in end_by_month.values())
 save('value_clock_comparison.json',dict(status='PASS_ALL5789_INPUT_ROWS',rows=5789,source_projection_RG_reads=1,source_projection_physical_rows=94086,source_projection_columns=columns,compared_columns=mapping,compared_cells=5789*len(mapping),all_numeric_time_values_and_locators_equal=True,text_values_equal=True,explicit_lossless_text_type_conversions={'security_id':['large_string','string'],'snapshot_id':['large_string','string']},date_range=[str(dates[0]),str(dates[-1])],calendar_expected_rows=len(expected),duplicate_native_dates=0,source_ordinal_unique=True,all_closeadj_positive_finite=True,purpose_mask=800,purpose_bits={'closeadj_invalid':32,'non_session':256,'missing_assumed_availability':512},purpose_clean_rows=5789,actual_published_or_available_nonNULL=0,all5789_assumed_clocks_equal_first_strict_next_session_close=True,max_assumed_clock=maxclock.isoformat(),score_at=score.isoformat(),monthly_input_endpoint_count=277,monthly_returns_or_factors_computed=0,unit='fixedsnapshot split+cash-dividend+spinoff adjusted USD/share;price-index,notcompletewealth'))
 after=[bind(p)for p in paths];assert before==after
 assert qual_pins==[bind(Path(p))for p in universe.source_paths]
 save('input_bindings.json',dict(files=before,after_equal=True,original_large_source_or_typed_buckets_read=False))
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024
 save('execution_result.json',dict(status='PASS_BOUNDED_INPUT_COMPARISON_ONLY',seconds=time.monotonic()-start,peak_RSS_bytes=rss,python=sys.executable,pyarrow=pa.__version__,accepted_small_cache_bytes=len(payload),accepted_small_cache_RG_decodes=1,new_output_RG_decodes=pq.ParquetFile(out).metadata.num_row_groups,source_rows_decoded=94086,selected_rows=5789,original_stock_sources_decoded=0,factor_values=0,labels_effects=0,new_models=0,C_total_cache_RG_decodes_including_attempt2_failure=2,A_read_claim='A code hasone smallpacket RG0 read;Areceipt/log recordszero originalsource reads. No independent OS syscall audit of historical Aprocess.',limitations=['conditional venue metadata backcast,notstrictPIT','qualificationcheckedonlytargetclock,notallwarmupdates','vendorpriceindexnotauthorRI/rightswealth','sourcecoverageinitiationnotIPO'],at_utc=dt.datetime.now(dt.timezone.utc).isoformat()))
 print(json.dumps(dict(status='PASS_INPUT_ONLY',rows=5789,compared_cells=52101,RG=1,qualification='exactconditionalmatch',factor_calculations=0,RSS_bytes=rss),ensure_ascii=False),flush=True)
if __name__=='__main__':main()
