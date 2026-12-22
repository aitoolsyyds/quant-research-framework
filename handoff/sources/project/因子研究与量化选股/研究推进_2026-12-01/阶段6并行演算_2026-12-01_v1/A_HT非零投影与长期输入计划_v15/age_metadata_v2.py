from pathlib import Path
import csv,json,hashlib
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent.parent;I=P/'B_数据适配/full_daily_v1/store/security_index.csv';S=P/'阶段5顺序数据验收/B_行情资格规模/quote_span_coverage.csv';rows=list(csv.DictReader(I.open()));spans=list(csv.DictReader(S.open()));by={};sby={}
for r in rows:by.setdefault(int(r['permaticker']),[]).append(r)
for r in spans:sby.setdefault(int(r['permaticker']),[]).append(r)
left=min(r['source_min_date']for r in rows if r['source_min_date'] and int(r['source_rows'])>0)
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
proof=[]
for pid in [107345,108317,108939]:
 a=by[pid];b=sby[pid];assert len(a)==len(b)==1;assert a[0]['source_min_date']==b[0]['source_min_date'];assert int(b[0]['gap_count_within_source_span'])==0 and int(a[0]['source_rows'])==int(b[0]['expected_sessions_within_source_span']);y,m=map(int,a[0]['source_min_date'][:7].split('-'));elapsed=(2020-y)*12+12-m;proof.append({'native_security_id':pid,'full_vendor_index_row':a[0],'accepted_span_QA_row':b[0],'complete_source_snapshot_first_observed_date':a[0]['source_min_date'],'left_censored_by_dataset_start':a[0]['source_min_date']<=left,'source_span_contains_target':a[0]['source_min_date']<='2020-12-31'<=a[0]['source_max_date'],'observed_vendor_months_at202012_given_gapfree_span':elapsed+1,'elapsed_calendar_months_since_vendor_first_observation':elapsed,'proof_scope':'Full frozen source snapshot; not first-ever economic history/IPO/issuerhistory/originalCRSP history','future_metadata_used_as_QA_not_as_signal':True})
T=H.parent/'A_完整总体与市场余项_v9/decision_202012_20210104_eligible.parquet';pf=pq.ParquetFile(T);assert 'permaticker'in pf.schema_arrow.names;ids=pf.read(columns=['permaticker']).column(0).to_pylist();counts={};amb=[]
for pid in ids:
 r=by.get(int(pid),[]);q=sby.get(int(pid),[])
 if len(r)!=1 or len(q)!=1:state='MISSING_OR_MULTIPLE_SOURCE_TICKER_INTERVALS';amb.append({'native_security_id':pid,'index_rows':len(r),'span_rows':len(q)})
 elif not r[0]['source_min_date']<='2020-12-31'<=r[0]['source_max_date']:state='SOURCE_SPAN_NOT_COVER_TARGET'
 elif int(q[0]['gap_count_within_source_span'])!=0:state='NONZERO_SESSION_GAPS_NEED_MONTH_DISTINCT_PROJECTION'
 elif r[0]['source_min_date']<=left:state='OBSERVED_START_AT_DATA_LEFT_BOUNDARY'
 else:state='ONE_INTERVAL_GAPFREE_VENDOR_ORIGIN_PROVABLE_WITHIN_SNAPSHOT'
 counts[state]=counts.get(state,0)+1
report={'targetscore_pool':pin(T),'pool_count':len(ids),'dataset_observed_start':left,'metadata_inputs':[pin(I),pin(S),pin(I.parent/'manifest.json')],'fixed3_proof':proof,'full_pool_metadata_route_counts':counts,'multiple_or_missing_examples':amb[:20],'source_quote_body_reads':0,'age_factor_new_values_generated':0,'age_definition_adoption':False,'issuer_bridge_resolved':False,'conclusion':'Fixed3 observed-age component now has independent complete-vendor-origin/span evidence. This proves vendor coverage only, not full sourceage definitions. No adoption or counter change.','controller_signoff':None};(H/'vendor_age_origin_metadata_evidence_v2.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'source_start':left,'fixed3':proof,'full_pool_counts':counts},ensure_ascii=False),flush=True)
