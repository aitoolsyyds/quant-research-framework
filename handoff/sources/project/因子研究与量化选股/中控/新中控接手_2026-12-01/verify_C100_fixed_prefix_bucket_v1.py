import sys
import json,gzip,csv,hashlib,math,datetime
from pathlib import Path
from decimal import Decimal,localcontext
from collections import defaultdict,Counter
import pyarrow.parquet as pq
r=Path.cwd();n=r/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';c=r/'因子研究与量化选股/中控/新中控接手_2026-12-01';bucket_id=int(sys.argv[1]);receipt_path=c/f'C100递归77桶{bucket_id:02d}中控独立验收_v1.json';assert not receipt_path.exists(), 'RESULT_ALREADY_EXISTS_NO_BODY_READ'
p=n/'C_递归77双路读取入口修复_v100'/f'buckets/bucket_{bucket_id:02d}';s=json.loads((n/'C_技术77递归完整池准备_v96/scope_and_readplan.json').read_text());m=json.loads((p/'bucket_commit.json').read_text()); assert m['status']=='COMPLETE_MATCH'; expected_bucket=next(b for b in s['buckets'] if b['bucket']==bucket_id); expected_natives={v['native'] for v in expected_bucket['targets']}
for name,pin in m['members'].items():
 b=(p/'run1'/name).read_bytes();assert len(b)==pin['bytes'] and hashlib.sha256(b).hexdigest()==pin['sha256'],name
res=json.loads((p/'run1/result.json').read_text());assert {v['native'] for v in res['outputs']}==expected_natives;obs=defaultdict(dict)
for row in pq.read_table(p/'run1/window.parquet').to_pylist():
 native=row['native_security_id'];day=row['date'].isoformat();assert day not in obs[native];obs[native][day]=row
cal=list(csv.DictReader(gzip.open(s['date_axis']['calendar_pin']['path'],'rt')));end=s['date_axis']['observation'];meta={a['source_id']:a for a in s['sources']};grids={a['prefix_seed_date']:[d['session_date'] for d in cal if a['prefix_seed_date']<=d['session_date']<=end] for a in s['sources']};counts=Counter();seen=set();leaves=0;num=nonfinite=0;maxerr=0
for out in res['outputs']:
 native=out['native'];o=obs[native];locmap={}
 for start,days in grids.items():
  assert len(days) in (756,5789)
  for field in {f for a in s['sources'] if a['prefix_seed_date']==start for f in a['actual_dependency_fields']}:
   locmap[start,field]=['B54_REAL:ABSENT:'+str(native)+':'+d+':'+field if d not in o else 'B54_REAL:P:'+':'.join(str(o[d][v]) for v in ('original_row_group','original_row_offset','source_row_id'))+':'+field for d in days]
 rows=[json.loads(line) for line in gzip.open(out['path'],'rt')];assert len(rows)==107
 with localcontext() as ctx:
  ctx.prec=90;prices=[];valid=True
  for day in grids['2018-01-02']:
   z=o.get(day);v=z['close'] if z else None
   if z is None or v is None or not math.isfinite(v) or v<=0 or z['field_issue_mask']&776:valid=False;continue
   assert z['assumed_available_at'] is not None and z['assumed_available_at']<=datetime.datetime.fromisoformat(s['date_axis']['signal_at'])
   prices.append(Decimal.from_float(v))
  expected={}
  if valid:
   ema=sum(prices[:30])/30
   for price in prices[30:]:ema+=(price-ema)*2/31
   changes=[a-b for a,b in zip(prices[1:],prices[:-1])];gain=sum((max(x,Decimal(0)) for x in changes[:14]),Decimal(0))/14;loss=sum((max(-x,Decimal(0)) for x in changes[:14]),Decimal(0))/14
   for change in changes[14:]:gain=(gain*13+max(change,0))/14;loss=(loss*13+max(-change,0))/14
   expected={'TALIB::EMA':float(ema),'TALIB::RSI':float(Decimal(50) if gain+loss==0 else gain*100/(gain+loss))}
  for row in rows:
   a=meta[row['source_id']];key=(native,row['source_id'],row['component_id']);assert key not in seen;seen.add(key)
   assert row['component_id'] in a['components'] and row['origin']=='REAL' and row['native_security_id']==native
   for field in ['source_version','project_version','parameters','route_id']:assert row[field]==a[field]
   assert row['period_id']==end and row['signal_available_at']==s['date_axis']['signal_at'];assert row['actual_published_at'] is None and row['actual_available_at'] is None
   start=a['prefix_seed_date'];assert row['seed_identity']['seed_date']==start and row['prefix_bars']==a['prefix_sessions']
   wanted=[x for field in a['actual_dependency_fields'] for x in locmap[start,field]];assert wanted==row['dependency_locators'];leaves+=len(wanted);counts[row['status']]+=1
   if row['source_id'] in ('TALIB::EMA','TALIB::RSI'):
    if valid:
     v=expected[row['source_id']];assert row['status']=='FINITE';err=abs(v-row['raw']);assert err<=1e-12+1e-12*abs(v);maxerr=max(maxerr,err);num+=1
    else:assert row['status']=='SOURCE_NULL' and row['raw'] is None;nonfinite+=1
assert len(seen)==expected_bucket['expected_keys'] and counts==res['states'] and leaves==res['ordered_exact_leaf_count'] and num+nonfinite==2*len(expected_natives)
out=dict(status='PASS_FULL_BUCKET_KEYS_ORDERED_DEPENDENCIES_AND_INDEPENDENT_EMA_RSI_ONLY',keys=len(seen),sources=77,natives=len(expected_natives),bucket=bucket_id,states=counts,ordered_leaf_positions=leaves,independent_numeric_cases=num,independent_nonfinite_cases=nonfinite,max_abs_error=maxerr,all77_independent_arithmetic=False,fullhistory=False,effects=False)
with receipt_path.open('x') as receipt_file:
 receipt_file.write(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(out))
