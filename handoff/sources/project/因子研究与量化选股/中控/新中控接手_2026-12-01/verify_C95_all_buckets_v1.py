from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction
from collections import Counter
import json,hashlib,gzip,math,time,os
import pyarrow as pa
import pyarrow.parquet as pq
C=Path(__file__).resolve().parent
B=C.parent.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
H=B/'C_PRICE188其余63桶实际演算_v95'
S=B/'C_PRICE188正式首批准备_v92'
readbytes=0

def bound(path,e):
 global readbytes
 raw=path.read_bytes();readbytes+=len(raw)
 assert len(raw)==e['bytes'] and hashlib.sha256(raw).hexdigest()==e['sha256'],str(path)
 return raw

t0=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
manifest=json.loads((H/'delivery_manifest.json').read_text())
for n,e in manifest['files'].items():bound(H/n,e)
plan=json.loads((S/'scope_and_readplan.json').read_text());catalog={s['source_id']:s for s in plan['sources']}
bybucket={r['bucket']:r for r in plan['cache_buckets']};score=datetime.fromisoformat(plan['date_axis']['signal_at'])
allstates=Counter();nkeys=0;P=absent=0;smafinite=smanull=0;maxerr=0;allnatives=set();summaries=[]
for bucket,pin in sorted(manifest['bucket_manifests'].items(),key=lambda x:int(x[0])):
 b=int(bucket);root=Path(pin['path']).parent;m=json.loads(bound(Path(pin['path']),pin));buffers={n:bound(root/n,e) for n,e in m['files'].items()}
 r=json.loads(buffers['result.json']);assert r['status']=='COMPLETE_MATCH' and not r['differences'] and r['original_source_reads']==r['effect_calls']==0
 phase=json.loads(buffers['phase0_oracles.json']);win=pq.read_table(pa.BufferReader(buffers['window.parquet'])).to_pylist();cells={(x['native_security_id'],x['date'].isoformat()):x for x in win}
 ords={(x['original_row_group'],x['original_row_offset'],x['source_row_id']):x for x in win};assert len(cells)==len(ords)==len(win)
 targets={t['native'] for t in bybucket[b]['targets']};assert not allnatives.intersection(targets);allnatives.update(targets)
 expected={(n,s['source_id'],comp) for n in targets for s in plan['sources'] for comp in s['components']};seen=set();smas={};states=Counter()
 for name,blob in buffers.items():
  if not name.endswith('.jsonl.gz'):continue
  for line in gzip.decompress(blob).splitlines():
   row=json.loads(line);n=row['native_security_id'];sid=row['source_id'];key=(n,sid,row['component_id']);assert key not in seen;seen.add(key)
   src=catalog[sid];assert row['source_version']==src['source_version'] and row['project_version']==src['project_version'] and row['parameters']==src['parameters']
   assert row['origin']=='REAL' and row['signal_available_at']==plan['date_axis']['signal_at'] and n%64==b
   if row['latest_input_available_at'] is not None:assert datetime.fromisoformat(row['latest_input_available_at'])<score
   states[row['status']]+=1
   if row['status']=='FINITE':assert type(row['raw']) in (int,float) and math.isfinite(row['raw'])
   else:assert row['status'] in ('HELD','SOURCE_NULL') and row['raw'] is None
   if sid=='TALIB::SMA':smas[n]=row
   for loc in row['dependency_locators']:
    s=loc.split(':')
    if s[1]=='P':
     assert s[0]=='B54_REAL' and len(s)==6;w=ords[tuple(map(int,s[2:5]))];assert w['native_security_id']==n and s[-1] in ('open','high','low','close','closeadj','closeunadj','volume') and w['assumed_available_at']<score;P+=1
    else:assert s[1]=='ABSENT';absent+=1
 assert seen==expected and len(seen)==r['keys']==bybucket[b]['expected_key_count'] and states==r['states']
 assert {v['native'] for v in phase['refs']}==targets
 for stock in phase['refs']:
  n=stock['native'];ref=next(x for x in stock['refs'] if x['source_id']=='TALIB::SMA');valid=[];unavailable=0
  assert len(ref['cells'])==30
  for q in ref['cells']:
   w=cells.get((n,q['date']))
   if q['state']=='NO_SOURCE_ROW':assert w is None;unavailable+=1;continue
   assert q['state']=='VALID' and w is not None
   value=float.fromhex(q['value_hex']);assert w['close']==value and q['locator']==[w['source_namespace_id'],w['original_row_group'],w['original_row_offset'],w['source_row_id']]
   valid.append(Fraction.from_float(value))
  if unavailable:
   assert ref['expected'] is None and smas[n]['raw'] is None;smanull+=1
  else:
   exact=sum(valid,Fraction())/30;assert exact==Fraction(*ref['expected']) and smas[n]['status']=='FINITE';err=abs(smas[n]['raw']-float(exact));assert err<=1e-12+1e-10*abs(float(exact));maxerr=max(maxerr,err);smafinite+=1
 nkeys+=len(seen);allstates.update(states);summaries.append({'bucket':b,'keys':len(seen),'targets':len(targets),'states':dict(states)})
 print(json.dumps({'bucket':b,'done_keys':nkeys}),flush=True)
assert len(summaries)==63 and len(allnatives)==2550 and nkeys==532950 and allstates=={'FINITE':528604,'SOURCE_NULL':4345,'HELD':1} and smafinite+smanull==2550
result={'at':datetime.now(timezone.utc).isoformat(),'status':'PASS_C95_ALL532950_KEYS_VERSIONS_CLOCKS_LOCATORS_AND_ROOT2550_SMA_CASES','buckets':63,'keys':nkeys,'targets':2550,'sources':188,'components':209,'states':dict(allstates),'root_SMA_finite_cases':smafinite,'root_SMA_missing_history_cases':smanull,'root_SMA_max_abs_error':maxerr,'physical_leaf_occurrences_checked':P,'absent_leaf_occurrences':absent,'root_original_or_parent_cache_reads':0,'owned_result_and_window_bytes_read':readbytes,'all188_independent_arithmetic_claim':False,'combined_with_C94_single_endpoint_keys':541310,'allhistory_or_all527_complete':False,'efficacy':False,'root_pid':os.getpid(),'elapsed_seconds':time.monotonic()-t0,'per_bucket':summaries}
(C/'C95技术188全日完整池中控独立验收_v1.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k!='per_bucket'},ensure_ascii=False))
