"""Read back NEW cache only, reuse root-accepted golden small cache. No old stock body."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import json,csv,hashlib,sys,math,time
sys.dont_write_bytecode=True
import pyarrow.parquet as pq,pyarrow.compute as pc,pyarrow as pa,numpy as np
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 result=json.loads((H/'result.json').read_text());assert result['status']=='COMPLETE_SHARED_NAMESPACE2020_INPUT_PENDING_CONTROLLER'and result['actual_exit']==0
 cfg=json.loads((H/'contract.json').read_text());desc=json.loads(Path(cfg['descriptor']['path']).read_text());prefix=np.asarray(desc['source_row_group_prefix'],dtype='int64');nsource=desc['source']['source_rows'];native={int(r['native_security_id'])for r in csv.DictReader((H/'namespace.csv').open())};cal={r['session_date']:r for r in csv.DictReader((H/'calendar.csv').open())};assert len(native)==21052 and len(cal)==253
 rows=0;perdate=Counter();pernative=Counter();selected={};parts=[];quality={f:{'purpose_rejected':0,'domain_rejected':0}for f in ['open','high','low','close','closeadj','volume']};columns=['date','native_security_id','security_id','source_file_id','parquet_physical_ordinal','source_row_group','source_row_offset','published_at','available_at','assumed_available_at','bar_close_at','origin','field_issue_mask']+[x for f in quality for x in [f,f+'_purpose_quality_ready',f+'_finite_domain_ready']];t0=time.monotonic()
 for item in result['parts']:
  p=Path(item['path']);assert p.stat().st_size==item['bytes']and sha(p)==item['sha256'];pf=pq.ParquetFile(p);assert pf.metadata.num_rows==item['rows'];seen=set();pr=0;bucket=int(p.stem.split('_')[-1])
  for batch in pf.iter_batches(columns=columns,batch_size=8192,use_threads=False):
   t=pa.Table.from_batches([batch]);assert t['published_at'].null_count==len(t)and t['available_at'].null_count==len(t)
   ids=t['native_security_id'].to_pylist();days=[str(x)for x in t['date'].to_pylist()];ordinals=np.asarray(t['parquet_physical_ordinal'].to_pylist(),dtype='int64');rg=np.searchsorted(prefix,ordinals,side='right')-1
   assert np.all((0<=ordinals)&(ordinals<nsource));assert rg.tolist()==t['source_row_group'].to_pylist();assert (ordinals-prefix[rg]).tolist()==t['source_row_offset'].to_pylist();assert set(t['source_file_id'].to_pylist())=={desc['source']['source_file_id']};assert set(t['origin'].to_pylist())=={'REAL'}
   bar=t['bar_close_at'].to_pylist();avail=t['assumed_available_at'].to_pylist()
   for i,(pid,d,sid)in enumerate(zip(ids,days,t['security_id'].to_pylist())):
    assert pid in native and pid%64==bucket and d in cal and sid=='SHARADAR:'+str(pid)
    assert bar[i]==datetime.fromisoformat(cal[d]['close'])and avail[i]==datetime.fromisoformat(cal[d]['assumed_available_at'])
    k=pid,d;assert k not in seen;seen.add(k)
    if pid in [107345,108317,108939]:selected[k]={f:t[f][i].as_py()for f in quality}|{'ordinal':int(ordinals[i])}
   for f in quality:
    bits={'open':0,'high':1,'low':2,'close':3,'volume':4,'closeadj':5};mask=(1<<8)|(1<<9)|(1<<bits[f])
    if f in ['open','high','low']:mask|=1<<7
    expect=pc.fill_null(pc.equal(pc.bit_wise_and(t['field_issue_mask'],pa.scalar(mask,pa.uint16())),0),False);domain=pc.fill_null(pc.and_(pc.is_finite(t[f]),pc.greater_equal(t[f],0)if f=='volume'else pc.greater(t[f],0)),False)
    assert expect.combine_chunks().equals(t[f+'_purpose_quality_ready'].combine_chunks())and domain.combine_chunks().equals(t[f+'_finite_domain_ready'].combine_chunks())
    quality[f]['purpose_rejected']+=len(t)-pc.sum(expect).as_py();quality[f]['domain_rejected']+=len(t)-pc.sum(domain).as_py()
   perdate.update(days);pernative.update(ids);rows+=len(t);pr+=len(t)
  assert pr==item['rows'];parts.append({'name':p.name,'rows':pr,'SHA_match':True})
 coverage=json.loads((H/'coverage.json').read_text());assert rows==coverage['observed_rows']and dict(sorted(perdate.items()))==coverage['per_date']and {str(k):v for k,v in pernative.items()}==coverage['per_native'];assert quality==json.loads((H/'quality_counts.json').read_text())
 # Golden comparison uses only previously root-accepted small 3-ID packet, not original quote source.
 acceptance=H.parents[2]/'中控/新中控接手_2026-12-01/共享OHLCV真实输入中控验收_v1.json';a=json.loads(acceptance.read_text());rp=Path(a['read_result']);assert sha(rp)==a['read_result_sha256'];assert sha(Path(a['packet']['path']))==a['packet']['sha256'];gold=pq.ParquetFile(a['packet']['path']).read().to_pylist();cells=0;goldrows=0
 for x in gold:
  day=str(x['session_date'])[:10];pid=x['native_security_id']
  if day<'2020-01-02'or day>'2020-12-31'or not x['source_observation_present']:continue
  got=selected[pid,day];assert got['ordinal']==x['parquet_physical_ordinal']
  for f in quality:assert got[f]==x[f],(pid,day,f,got[f],x[f]);cells+=1
  goldrows+=1
 assert goldrows==len(selected)
 out={'status':'PASS_NEW_CACHE_READBACK_PENDING_ROOT','new_cache_rows_read':rows,'new_cache_parts':len(parts),'all_source_keys_dates_locators_masks_preserved':True,'quality_counts_match':True,'perdate_pernative_counts_match':True,'all_new_part_hashes_match':True,'golden_existing_accepted_rows':goldrows,'golden_existing_accepted_numeric_cells':cells,'golden_matches':True,'old_stock_source_body_reads':0,'factor_values':0,'seconds':time.monotonic()-t0,'parts':parts};(H/'cache_validation.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in out.items()if k!='parts'},ensure_ascii=False))
if __name__=='__main__':main()
