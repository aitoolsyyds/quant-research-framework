from pathlib import Path
from datetime import datetime
import json,hashlib,os,time,resource
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;P=H.parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');R=ROOT/'因子研究与量化选股'
SOURCES=[dict(path=str(P/'D_收入研发共享输入_v22/qualification_reference.parquet'),bytes=6625688,sha256='52d0f46ff1832b8393ff241d379c4db6fd5652fb6b2508f2e19c62012339eb2d',filter_month=202012),dict(path=str(P/'A_完整总体与市场余项_v9/decision_202012_20210104_eligible.parquet'),bytes=164743,sha256='4246dd6c91f78b5fb8f4ddb31895ad684e2daf2f0595a23531127fee300adc57')]
ALLOWED=['score_month','security_id','permaticker','ticker_canonical','eligible','eligibility_unknown','eligibility_reason','eligibility_asof_utc','eligibility_asof_session','event_time_precision','venue_has_paired_history_events','venue_evidence_basis','membership_policy','type_policy','unconditional_current_exchange_backfill','exchange_reconstructed','category_snapshot','life_start_evidence','venue_date_precision','sic_reconstructed','life_start_date','last_trade_exit_date','last_trade_session_inclusive','label_availability_filters_membership','period_id','decision_date','decision_at','clock_precision','known_at_status','strict_known_at_proven','venue_has_valid_paired_history_events','known_unpaired_venue_event_history','paired_subset_eligible','transition_adjacent_session_uncertainty','transition_window_start','transition_window_end','transition_source_events','exchange_interval_start','exchange_interval_end_inclusive','exchange_interval_source_line','sic_interval_start','sic_interval_end_exclusive','sic_interval_source_line','life_source_line','legacy_reason_name_context']
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def stat(p):s=p.stat();return dict(bytes=s.st_size,mtime_ns=s.st_mtime_ns,dev=s.st_dev,inode=s.st_ino)
def main():
 assert not (H/'read_ledger.json').exists(),'No repeat of authorized input opens; recover local projections'
 pa.set_cpu_count(1);pa.set_io_thread_count(1);start=time.monotonic();ledger=[];data=[];log=(H/'run.log').open('x')
 def say(o):s=json.dumps(o,default=str);print(s,flush=True);log.write(s+'\n');log.flush()
 save('started.json',dict(PID=os.getpid(),command=str(ROOT/'.venv-qlib/bin/python')+' -B '+str(Path(__file__).resolve()),source_cap_bytes=6790431,only_qualification=True))
 for i,e in enumerate(SOURCES):
  p=Path(e['path']);before=stat(p);assert before['bytes']==e['bytes']
  with p.open('rb')as f:b=f.read(e['bytes']+1)
  assert len(b)==e['bytes']and hashlib.sha256(b).hexdigest()==e['sha256'];after=stat(p);assert before==after
  f=pq.ParquetFile(pa.BufferReader(b));cols=[c for c in f.schema_arrow.names if c in ALLOWED];parts=[];offset=0;rgs=[]
  for rg in range(f.num_row_groups):
   md=f.metadata.row_group(rg);take=True
   if 'filter_month'in e:
    col=f.schema_arrow.names.index('score_month');ss=md.column(col).statistics
    if ss is not None and ss.has_min_max:take=ss.min<=e['filter_month']<=ss.max
   if take:
    t=f.read_row_group(rg,columns=cols,use_threads=False);n=len(t);t=t.append_column('_cache_physical_ordinal',pa.array(range(offset,offset+n),pa.int64())).append_column('_cache_row_group',pa.array([rg]*n,pa.int32())).append_column('_cache_row_offset',pa.array(range(n),pa.int64()))
    if 'filter_month'in e:t=t.filter(pc.equal(t['score_month'],e['filter_month']))
    if len(t):parts.append(t)
    rgs.append(dict(row_group=rg,decoded_rows=n,selected_rows=len(t)))
   offset+=md.num_rows
  t=pa.concat_tables(parts);pq.write_table(t,H/f'owned_qualification_projection_{i}.parquet',compression='zstd');rows=t.to_pylist();data.append(rows)
  ledger.append(dict(**e,before=before,after=after,opens=1,samebuffer_SHA_parse=True,columns=cols,source_physical_rows=f.metadata.num_rows,decoded_row_groups=rgs,selected_rows=len(t),source_hash=e['sha256']));save('read_ledger.json',ledger);say(dict(stage='QUALIFICATION_INPUT',input=i,source_bytes=len(b),selected_rows=len(t),decoded_RGs=len(rgs)));del b
 d,a=data;assert len(d)==21052 and len(a)==2590 and all(r['eligible']for r in a)
 dr={r['security_id']:r for r in d};ar={r['security_id']:r for r in a};assert len(dr)==21052 and len(ar)==2590
 ds={k for k,r in dr.items()if r['eligible']};aset=set(ar);onlyd=sorted(ds-aset);onlya=sorted(aset-ds);assert len(ds)==len(aset)==2590
 save('pool_comparison.json',dict(D24_monthend_eligible=2590,D26_decision_eligible=2590,common=len(ds&aset),D24_only=onlyd,D26_only=onlya,exact_same_set=ds==aset,identical_count_is_not_identical_set=True,all_D22_202012_rows=len(d),D22_asof_values=sorted({str(r.get('eligibility_asof_utc'))for r in d}),A9_asof_values=sorted({str(r.get('decision_at'))for r in a}),D22_rule_values={k:sorted({str(r.get(k))for r in d})for k in ['membership_policy','type_policy','unconditional_current_exchange_backfill']}))
 save('four_class_differences.json',[dict(security_id=k,D22_monthend=dr.get(k),A9_decision=ar.get(k),A9_missing_reason='File contains eligible target subset only; excluded decision row not included. Do not infer exact reason without existing bound evidence.'if k not in ar else None)for k in sorted(set(onlyd+onlya))])
 save('exact_eligible_sets.json',dict(D22_monthend=sorted(ds),A9_decision=sorted(aset)))
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;result=dict(exit=0,PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=rss,input_bytes=sum(e['bytes']for e in ledger),input_opens=2,new_original_or_other_bodies=0,factors=0,effects=0);save('run_result.json',result);say(dict(stage='COMPLETE',**result));log.close()
if __name__=='__main__':main()
