"""Derived-only QA: frozen old packets and committed whitelist; no source reopen."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,hashlib,csv,datetime
from fractions import Fraction as F
from decimal import Decimal,localcontext
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from consumer_reader import read_inputs,resolve_raw
H=Path(__file__).resolve().parent;P=H.parent

def main():
 state=json.loads((H/'production/state.json').read_text());assert state['complete']and state['completed_buckets']==64
 metadata=[];age_origins={int(r['permaticker']):r['source_min_date']for r in csv.DictReader((P.parent/'B_数据适配/full_daily_v1/store/security_index.csv').open())};monthly_rows=0;classes=0
 for k,entry in state['buckets'].items():
  assert entry['state']=='COMPLETE'
  for kind,refs in [('source',entry['source_parts']),('daily',[entry['daily']]),('monthly',[entry['monthly']])]:
   for ref in refs:
    p=Path(ref['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns)==(ref['bytes'],ref['mtime_ns']);f=pq.ParquetFile(p);assert f.metadata.num_rows==ref['rows'];metadata.append({'kind':kind,'path':str(p),'rows':f.metadata.num_rows})
    if kind in ['source','daily']and f.metadata.num_rows:
     ix=f.schema_arrow.names.index('date')
     for g in range(f.metadata.num_row_groups):st=f.metadata.row_group(g).column(ix).statistics;assert str(st.max)<='2020-12-31'and str(st.min)>='1997-12-31'
  t=pq.read_table(entry['monthly']['path'],columns=['permaticker','month','vendor_observed_month_count','vendor_history_origin','vendor_left_censored']);ids=t['permaticker'].to_numpy();counts=t['vendor_observed_month_count'].to_numpy();assert (ids%64==int(k)).all();first=np.r_[True,ids[1:]!=ids[:-1]];assert (counts[first]==1).all();assert (counts[~first]-np.roll(counts,1)[~first]==1).all();orig=t['vendor_history_origin'].to_pylist()
  for i in np.flatnonzero(first):assert str(orig[i])==age_origins[int(ids[i])]
  monthly_rows+=t.num_rows;classes+=int(first.sum())
 # Project only3 fixed native classes from our committed input slices.
 targets=[107345,108317,108939];selected=[];daily=[];monthly=[]
 for pid in targets:
  e=state['buckets'][str(pid%64)]
  for ref in e['source_parts']:
   t=pq.ParquetFile(ref['path']).read();t=pc.filter(t,pc.equal(t['permaticker'],pid));selected.extend(t.to_pylist())
  for kind,out in [('daily',daily),('monthly',monthly)]:
   t=pq.read_table(e[kind]['path']);t=pc.filter(t,pc.equal(t['permaticker'],pid));out.extend(t.to_pylist())
 old=P/'A_共享价格计算组_v2/shared_OHLCV_cache_v1/OHLCV_grid_REAL.parquet';t=pq.read_table(old,columns=['native_security_id','session_date','closeadj','closeunadj','source_observation_present','field_issue_mask','assumed_available_at','parquet_physical_ordinal']);obs=[r for r in t.to_pylist()if r['source_observation_present']];key=lambda r:(r['permaticker'],str(r['date'])[:10]);dmap={key(r):r for r in selected};assert len(dmap)==len(selected)==len(obs)==1766
 for r in obs:
  q=dmap[(r['native_security_id'],str(r['session_date'])[:10])]
  for a,b in [('closeadj','closeadj'),('closeunadj','closeunadj'),('source_row_id','parquet_physical_ordinal'),('field_issue_mask','field_issue_mask'),('available_at','assumed_available_at')]:assert q[a]==r[b],(a,q,r)
 returns={key(r):r for r in daily};numeric=0;month_numeric=0
 for pid in targets:
  rows=sorted([r for r in selected if r['permaticker']==pid],key=lambda r:r['date'])
  for i,r in enumerate(rows):
   d=returns[key(r)]
   if not i:assert d['price_index_return']is None and d['return_status']==1;continue
   exact=F(r['closeadj'])/F(rows[i-1]['closeadj'])-1
   with localcontext()as ctx:ctx.prec=120;q=Decimal(exact.numerator)/Decimal(exact.denominator);assert abs(Decimal(d['price_index_return'])-q)<=Decimal('1e-12')+Decimal('1e-10')*abs(q)
   assert d['previous_source_row_id']==rows[i-1]['source_row_id'];numeric+=1
  groups={}
  for r in rows:groups.setdefault(str(r['date'])[:7],[]).append(r)
  ends=[groups[k][-1]for k in sorted(groups)];mrows=sorted([r for r in monthly if r['permaticker']==pid],key=lambda r:r['month']);assert len(ends)==len(mrows)
  for j,(e,m)in enumerate(zip(ends,mrows)):
   assert m['vendor_observed_month_count']==j+1 and m['endpoint_source_row_id']==e['source_row_id']and m['last_observed_date']==e['date'];assert m['last_observed_closeunadj']==e['closeunadj']and m['last_observed_closeadj']==e['closeadj']
   if not j:assert m['monthly_price_index_return_last_observed']is None;continue
   ex=F(e['closeadj'])/F(ends[j-1]['closeadj'])-1;assert abs(F(m['monthly_price_index_return_last_observed'])-ex)<=F(1,10**12)+F(1,10**10)*abs(ex);month_numeric+=1
 # One independent already-accepted fullnamespace2020 bucket, not all64cache parts.
 cp=P/'C_全命名空间2020共享行情缓存_v1/facts/bucket_11.parquet';oldc=pq.read_table(cp,columns=['native_security_id','date','closeadj','field_issue_mask','parquet_physical_ordinal','assumed_available_at']).to_pylist();known=[r for r in oldc if r['native_security_id']is not None];ours={}
 for ref in state['buckets']['11']['source_parts']:
  t=pq.read_table(ref['path'],columns=['permaticker','date','closeadj','field_issue_mask','source_row_id','available_at']);t=pc.filter(t,pc.and_(pc.greater_equal(t['date'],pa.scalar(datetime.date(2020,1,1))),pc.less_equal(t['date'],pa.scalar(datetime.date(2020,12,31)))));ours.update({key(r):r for r in t.to_pylist()})
 assert len(ours)==len(known)
 for r in known:
  q=ours[(r['native_security_id'],str(r['date'])[:10])];assert(q['closeadj'],q['source_row_id'],q['field_issue_mask'],q['available_at'])==(r['closeadj'],r['parquet_physical_ordinal'],r['field_issue_mask'],r['assumed_available_at'])
 probe=read_inputs('source',11,['permaticker','closeadj','assumed_available_at','published_at','available_at'],limit=4);assert probe['published_at'].null_count==probe.num_rows==probe['available_at'].null_count
 try:read_inputs('daily',11,['date'],purpose='FAM_qcut')
 except ValueError:blocked=True
 else:raise AssertionError('predictor purpose opened')
 resolved=resolve_raw(11,selected[-1]['typed_bucket_physical_ordinal'])if selected[-1]['permaticker']%64==11 else resolve_raw(11,next(r['typed_bucket_physical_ordinal']for r in selected if r['permaticker']%64==11));assert resolved['source_body_reads']==0 and resolved['csv_logical_ordinal']is None
 result={'status':'DERIVED_ONLY_QA_PASS_PENDING_CONTROLLER','committed_file_footers':len(metadata),'monthly_rows_checked':monthly_rows,'native_origins_checked':classes,'old_shared_packet_observations_equal':1766,'independent_daily_Fraction_checks':numeric,'independent_monthly_Fraction_checks':month_numeric,'independent_C2020_bucket11_rows_equal':len(known),'unknown_actual_timestamps_NULL':True,'predictor_purpose_rejected':blocked,'raw_resolver_from_committed_copy':True,'original_typed_source_reopens':0,'old_Ccache_parts_read':1,'controller_signoff':None};(H/'derived_input_QA.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result),flush=True)
if __name__=='__main__':main()
