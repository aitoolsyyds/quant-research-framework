import json,hashlib,gzip,csv,io,os,time
from pathlib import Path
from datetime import datetime,timezone
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
C=Path(__file__).resolve().parent
B=C.parent.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
D=B/'D_其余63桶价量共享缓存准备_v74'
rawbytes=0

def bound(p):
 global rawbytes
 raw=Path(p['path']).read_bytes();rawbytes+=len(raw)
 assert len(raw)==p['bytes'] and hashlib.sha256(raw).hexdigest()==p['sha256'],p['path']
 return raw

def arr(t,n,typ=None):
 a=t[n].combine_chunks()
 if typ:a=a.cast(typ)
 return a.to_numpy(zero_copy_only=False)

t0=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
m=json.loads((B/'D_桶00全价量缓存实际准备_v75/delivery_manifest.json').read_text())
for p in m['members'].values():bound(p)
manifest=json.loads(bound(m['source_cache_manifest']));complete=json.loads(bound(manifest['input_complete']))
assert manifest['contract']=='D74_SHARED_BASE_QUOTE_INPUT_V1' and complete['formula_calls']==0
controls={Path(p['path']).name:json.loads(bound(p)) for p in complete['controls']}
idx=controls['native_index.json'];contract=controls['input_contract.json']
assert contract['actual_available_at'] is None and contract['actual_published_at'] is None and contract['base_only']
plan=json.loads((D/'market_plan.json').read_text());required=plan['buckets']['0']
cal=list(csv.DictReader(io.StringIO(gzip.decompress(bound(plan['calendar'])).decode())))
days=np.array([np.datetime64(x['session_date'],'D').astype('int64') for x in cal]);closes=np.array([int(datetime.fromisoformat(x['close']).timestamp())*10**9 for x in cal])
schema=json.loads((D/'prepared_contract.json').read_text())['storage']['exact_schema']
maskbits={'open':897,'high':898,'low':900,'close':776,'closeadj':800,'closeunadj':832,'volume':784}
count=0;zero=0;native=set();pairs=set();ordinals=set();carriers=set();numgroups=0
for g in complete['source_groups']:
 commit=json.loads(bound(g['commit']));blob=bound(g['facts']);pf=pq.ParquetFile(pa.BufferReader(blob));t=pf.read(use_threads=False)
 assert [dict(name=f.name,type=str(f.type),nullable=f.nullable) for f in t.schema]==schema
 assert len(t)==g['rows']==commit['rows']
 assert pf.num_row_groups==len(commit['records'])
 n=arr(t,'native_security_id');dt=arr(t,'date',pa.int32());src=arr(t,'source_row_id');car=arr(t,'carrier_physical_ordinal')
 assert np.all(n%64==0) and set(map(int,n))<=set(required['candidate_ids'])
 assert np.all((dt>=np.datetime64('1997-12-31','D').astype(int))&(dt<=np.datetime64('2025-12-31','D').astype(int)))
 keys=set(zip(map(int,n),map(int,dt)));ss=set(map(int,src));cc=set(map(int,car))
 assert len(keys)==len(ss)==len(cc)==len(t) and not pairs.intersection(keys) and not ordinals.intersection(ss) and not carriers.intersection(cc)
 pairs.update(keys);ordinals.update(ss);carriers.update(cc);native.update(map(int,n))
 assert np.all(arr(t,'source_namespace_id')==1) and np.all(arr(t,'carrier_row_group')==commit['source_group'])
 for f in ['published_at','available_at','ordinary_observation_ready']:assert t[f].null_count==len(t)
 p=np.searchsorted(days,dt);assert np.array_equal(days[p],dt)
 assert np.array_equal(arr(t,'assumed_available_at',pa.int64()),closes[p+1])
 mask=t['field_issue_mask']
 for f,bit in maskbits.items():
  assert t[f+'_purpose_quality_ready'].equals(pc.equal(pc.bit_wise_and(mask,pa.scalar(bit,pa.uint16())),0))
  assert t[f+'_domain_ready'].equals(pc.and_kleene(pc.is_finite(t[f]),pc.greater_equal(t[f],0) if f=='volume' else pc.greater(t[f],0)))
 zero+=pc.sum(pc.equal(t['volume'],0)).as_py() or 0
 for ns,ref in commit['records'].items():
  q=pf.read_row_group(ref['cache_row_group'],use_threads=False);a=arr(q,'date',pa.int32())
  assert len(q)==ref['rows'] and set(q['native_security_id'].to_pylist())=={int(ns)} and np.all(np.diff(a)>0)
  assert any(w['source_group']==commit['source_group'] and w['cache_row_group']==ref['cache_row_group'] and w['hash']==ref['hash'] for w in idx['observations'][ns]['windows'])
  numgroups+=1
 count+=len(t)
assert count==manifest['prepared_observation_rows']==704361 and zero==26478 and len(native)==322
assert native|set(complete['natives_without_observations'])==set(required['candidate_ids'])
r={'at':datetime.now(timezone.utc).isoformat(),'status':'PASS_PREPARED_CACHE_STRUCTURE_FIELD_QUALITY_AND_MODEL_CLOCK_ONLY','rows':count,'native_observed':len(native),'native_frames':numgroups,'observed_zero_volume':zero,'unique_security_dates':len(pairs),'unique_source_ordinals':len(ordinals),'unique_carrier_ordinals':len(carriers),'encoded_bytes_read':rawbytes,'original_source_body_bytes':0,'elapsed_seconds':time.monotonic()-t0,'pid':os.getpid(),'full_source_to_output_value_recomparison':False,'frame_hash_recomputation':False,'factor_consumer_integration_accepted':False,'strict_PIT':False,'efficacy':False}
p=C/'D75共享缓存结构质量与时钟中控独验_v1.json';p.write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False))
