"""Eligibility/calendar metadata and price footers only. No price body."""
from pathlib import Path
import json,hashlib,sys
import pandas as pd,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;BOARD=H.parents[2]
S5=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收'
ENTRY=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def main():
 e=json.loads(ENTRY.read_text());cols=['score_month','permaticker','security_id','ticker_canonical','last_month_session','eligible','eligibility_reason','membership_policy','type_policy','venue_evidence_basis','venue_has_paired_history_events','life_start_date','life_start_evidence']
 q=pq.read_table(e['datasets']['eligibility'],columns=cols,filters=[('score_month','=',202012),('eligible','=',True)]).to_pandas()
 assert q.permaticker.is_unique;selected=q.sort_values('permaticker',kind='stable').head(3);assert selected.permaticker.tolist()==[107345,108317,108939]
 put('selected_eligibility_rows.json',selected.to_dict('records'))
 put('selection_proof.json',dict(month=202012,eligible_count=len(q),rule='eligible native IDs numerical ascending,first3; no replacement bycoverage or futureeffects',first10_sorted_native_ids=q.permaticker.sort_values().head(10).tolist(),source_path=e['datasets']['eligibility'],source_stat=dict(bytes=Path(e['datasets']['eligibility']).stat().st_size,mtime_ns=Path(e['datasets']['eligibility']).stat().st_mtime_ns),entry=bind(ENTRY),read_scope='one montheligibilityprojection,notprices',quote_body_reads=0))
 cal=pd.read_csv(e['calendar']['path']);cal['session_date']=pd.to_datetime(cal.session_date);cal['close_at']=pd.to_datetime(cal['close'],utc=True)
 end=pd.Timestamp('2020-12-31');start=pd.Timestamp('2018-01-02');score=cal.loc[cal.session_date.gt(end),'close_at'].iloc[0]
 assert score==pd.Timestamp('2021-01-04T21:00:00Z')
 expected=cal.loc[cal.session_date.between(start,end),['session_date','close_at']].copy()
 expected['assumed_available_at']=expected.session_date.map(dict(zip(cal.session_date,cal.close_at.shift(-1))))
 assert len(expected)<=800 and expected.assumed_available_at.notna().all()
 expected.to_csv(H/'expected_sessions.csv',index=False)
 descpath=S5/'G2_既有行情注册适配_v1/source_descriptor.json';desc=json.loads(descpath.read_text());buckets={int(p)%64 for p in selected.permaticker}
 targetparts=[p for p in desc['parts'] if p['kind']=='typed' and p['bucket'] in buckets]
 probes=[];selection={};total_rows=0;total_bytes=0
 for part in targetparts:
  path=Path(part['path']);f=pq.ParquetFile(path);candidate=[];details=[]
  for rg in range(f.metadata.num_row_groups):
   rm=f.metadata.row_group(rg);stats={}
   for name in ['permaticker','date']:
    ci=f.schema_arrow.names.index(name);s=rm.column(ci).statistics
    stats[name]=None if s is None or not s.has_min_max else dict(min=s.min,max=s.max)
   local=[int(p) for p in selected.permaticker if int(p)%64==part['bucket']]
   possible=(stats['permaticker'] is None or any(stats['permaticker']['min']<=p<=stats['permaticker']['max'] for p in local))
   if stats['date'] is not None:possible=possible and pd.Timestamp(stats['date']['min'])<=end and pd.Timestamp(stats['date']['max'])>=start
   if possible:candidate.append(rg);total_rows+=rm.num_rows;total_bytes+=rm.total_byte_size
   details.append(dict(rg=rg,rows=rm.num_rows,uncompressed_all_columns_bytes=rm.total_byte_size,possible=possible,stats=stats))
  selection[path.name]=candidate
  probes.append(dict(path=str(path),bucket=part['bucket'],rows=part['rows'],candidate_rowgroups=candidate,footer_rows=details))
 put('reader_io_preflight.json',dict(status='WAIT_READER_SOURCE_BUDGET_INTERPRETATION_BEFORE_PRICE_BODY',selected_native_ids=selected.permaticker.tolist(),start=str(start.date()),endpoint=str(end.date()),score_at_utc=score.isoformat(),expected_sessions_per_native=len(expected),logical_price_return_cap_per_native=800,total_logical_price_return_cap=2400,output_cap_bytes=16*1024**2,legacy_purpose_reader='missing-prices-overlay-v1 ordinary_prices_asof',legacy_internal_overlay_price_rows_per_call=1234,legacy_base_projection='read_security predicates native/date butno internal physical decode cap',current_unified_reader='Stage5Reader -> approved G2 LegacyStocks projection pluspurpose_field_quality',unified_projected_candidate_typed_rows_upper=total_rows,uncompressed_all_columns_candidate_upper_bytes=total_bytes,unified_rowgroup_selection=selection,footer_probes=probes,source_price_body_reads=0,raw_archive_reads=0,raw_source_hashes_recomputed=0,issue='800/native resultcap is possible, but physicaltypeddecoderow cap2400 not supported by signedreaders; need explicitbudgetinterpretation orscopedreaderpreflight authorization'))
 put('preflight_inputs.json',[bind(p) for p in [ENTRY,descpath,S5/'G2_既有行情注册适配_v1/legacy_stocks.py',S5/'B_行情资格规模/missing_prices_increment_v1/reader.py',S5/'A_阶段5统一入口收尾_v1/reader.py',BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json']])
 print(json.dumps(dict(status='METADATA_PREFLIGHT_ONLY',IDs=selected.permaticker.tolist(),expected_per_ID=len(expected),score_at=score.isoformat(),candidate_physical_rows=total_rows,candidate_all_columns_uncompressed_bytes=total_bytes,quote_body_reads=0)))
if __name__=='__main__':main()
